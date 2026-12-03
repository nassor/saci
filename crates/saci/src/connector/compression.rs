//! Transparent stream compression (`.gz`, `.zst`, `.br`) for file and object connectors.

use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::{Arc, Mutex, PoisonError};

use serde::Deserialize;

use crate::error::SaciError;

/// Default ceiling on the bytes one decompressed file may expand to: 16 GiB.
pub const DEFAULT_MAX_DECOMPRESSED_BYTES: u64 = 17_179_869_184;

/// Compression mode applied to local files and object-store objects.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileCompression {
    /// Read and write raw uncompressed bytes.
    #[default]
    None,
    /// Infer compression from file/object extension (`.gz`, `.zst`, `.br`) or
    /// magic bytes on read, and from path/suffix extension on write.
    Auto,
    /// Gzip compression (`.gz`).
    #[serde(alias = "gz")]
    Gzip,
    /// Zstandard compression (`.zst`).
    #[serde(alias = "zst")]
    Zstd,
    /// Brotli compression (`.br`).
    #[serde(alias = "brotli")]
    Br,
}

impl FileCompression {
    /// Detect compression from a path or suffix extension.
    #[must_use]
    pub fn detect_from_path(path: &str) -> Option<Self> {
        let lower = path.to_ascii_lowercase();
        if lower.ends_with(".gz") || lower.ends_with(".gzip") {
            Some(Self::Gzip)
        } else if lower.ends_with(".zst") || lower.ends_with(".zstd") {
            Some(Self::Zstd)
        } else if lower.ends_with(".br") {
            Some(Self::Br)
        } else {
            None
        }
    }

    /// Detect compression from leading magic bytes (`gzip` or `zstd`).
    #[must_use]
    pub fn detect_from_magic(head: &[u8]) -> Option<Self> {
        if head.len() >= 2 && head[0] == 0x1f && head[1] == 0x8b {
            Some(Self::Gzip)
        } else if head.len() >= 4 && head[..4] == [0x28, 0xb5, 0x2f, 0xfd] {
            Some(Self::Zstd)
        } else {
            None
        }
    }

    /// Resolve effective compression algorithm (`None` means uncompressed).
    #[must_use]
    pub fn resolve(self, path_hint: Option<&str>, magic: Option<&[u8]>) -> Option<Self> {
        match self {
            Self::None => None,
            Self::Gzip | Self::Zstd | Self::Br => Some(self),
            Self::Auto => path_hint
                .and_then(Self::detect_from_path)
                .or_else(|| magic.and_then(Self::detect_from_magic)),
        }
    }

    /// Canonical extension (without leading dot) for this compression mode.
    #[must_use]
    pub fn extension(self) -> Option<&'static str> {
        match self {
            Self::None | Self::Auto => None,
            Self::Gzip => Some("gz"),
            Self::Zstd => Some("zst"),
            Self::Br => Some("br"),
        }
    }
}

/// A `std::io::Write` handle onto a shared byte buffer.
///
/// `Codec::open_writer` takes ownership of the handle and
/// `BatchWriter::finish` consumes the writer, so the caller keeps a second
/// handle on the same bytes to read the finished document back out.
#[derive(Clone, Default)]
pub(crate) struct SharedBuffer(Arc<Mutex<Vec<u8>>>);

impl SharedBuffer {
    /// Encoded bytes accumulated so far.
    #[cfg(feature = "connector-s3")]
    pub(crate) fn len(&self) -> usize {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).len()
    }

    /// Drain the buffer, leaving it empty for the next document.
    pub(crate) fn take(&self) -> Vec<u8> {
        let mut inner = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        std::mem::take(&mut *inner)
    }
}

impl Write for SharedBuffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let mut inner = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        inner.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Decompress `file` into a seekable handle if `mode` resolves to a compressed
/// format; otherwise rewind and return `file` directly without copying.
///
/// At most `max_bytes` come out of the decoder: a compressed file that expands
/// past it is an error rather than a full disk.
///
/// # Errors
///
/// Returns [`SaciError::Generic`] if reading, peeking, or decompressing fails,
/// or when the decompressed size passes `max_bytes`.
pub fn decompress_file(
    mut file: std::fs::File,
    mode: FileCompression,
    path_hint: Option<&str>,
    max_bytes: u64,
) -> Result<std::fs::File, SaciError> {
    if mode == FileCompression::None {
        file.rewind()
            .map_err(|e| SaciError::generic(format!("compression: rewind failed: {e}")))?;
        return Ok(file);
    }

    let mut head = [0u8; 4];
    let n = file
        .read(&mut head)
        .map_err(|e| SaciError::generic(format!("compression: peek failed: {e}")))?;
    file.seek(SeekFrom::Start(0))
        .map_err(|e| SaciError::generic(format!("compression: rewind failed: {e}")))?;

    let Some(effective) = mode.resolve(path_hint, Some(&head[..n])) else {
        return Ok(file);
    };

    let mut out = tempfile::tempfile()
        .map_err(|e| SaciError::generic(format!("compression: temp file failed: {e}")))?;
    // One byte past the ceiling is enough to tell "exactly at it" from "over".
    let limit = max_bytes.saturating_add(1);
    let copied = match effective {
        FileCompression::Gzip => {
            let decoder = flate2::read::MultiGzDecoder::new(file);
            std::io::copy(&mut decoder.take(limit), &mut out)
                .map_err(|e| SaciError::generic(format!("compression: gzip decode failed: {e}")))?
        }
        FileCompression::Zstd => {
            let decoder = zstd::stream::read::Decoder::new(file)
                .map_err(|e| SaciError::generic(format!("compression: zstd init failed: {e}")))?;
            std::io::copy(&mut decoder.take(limit), &mut out)
                .map_err(|e| SaciError::generic(format!("compression: zstd decode failed: {e}")))?
        }
        FileCompression::Br => {
            let decoder = brotli::Decompressor::new(file, 4096);
            std::io::copy(&mut decoder.take(limit), &mut out).map_err(|e| {
                SaciError::generic(format!("compression: brotli decode failed: {e}"))
            })?
        }
        FileCompression::None | FileCompression::Auto => {
            // `resolve` returned an algorithm, never `None` or `Auto`.
            return Ok(file);
        }
    };
    if copied > max_bytes {
        return Err(SaciError::generic(format!(
            "compression: {} expands past max_decompressed_bytes={max_bytes}",
            path_hint.unwrap_or("input"),
        )));
    }
    out.flush()
        .map_err(|e| SaciError::generic(format!("compression: flush failed: {e}")))?;
    out.rewind()
        .map_err(|e| SaciError::generic(format!("compression: rewind failed: {e}")))?;
    Ok(out)
}

/// Compress `bytes` using `mode` (or inferred from `path_hint` under `Auto`),
/// returning them untouched when `mode` resolves to no algorithm.
///
/// # Errors
///
/// Returns [`SaciError::Generic`] if compression fails.
pub fn compress_bytes(
    bytes: Vec<u8>,
    mode: FileCompression,
    path_hint: Option<&str>,
) -> Result<Vec<u8>, SaciError> {
    let Some(effective) = mode.resolve(path_hint, None) else {
        return Ok(bytes);
    };
    let mut out = Vec::new();
    compress_stream(&mut bytes.as_slice(), &mut out, effective)?;
    Ok(out)
}

/// Compress the whole of `src` into `dst` with the concrete algorithm
/// `algorithm`, and return `dst` rewound to its start.
///
/// The encoder is finished explicitly, so a trailer that cannot be written is
/// an error rather than a silently truncated file.
///
/// # Errors
///
/// Returns [`SaciError::Generic`] if reading, compressing or writing fails.
pub fn compress_file(
    src: &mut std::fs::File,
    mut dst: std::fs::File,
    algorithm: FileCompression,
) -> Result<std::fs::File, SaciError> {
    src.rewind()
        .map_err(|e| SaciError::generic(format!("compression: rewind failed: {e}")))?;
    compress_stream(src, &mut dst, algorithm)?;
    dst.flush()
        .map_err(|e| SaciError::generic(format!("compression: flush failed: {e}")))?;
    dst.rewind()
        .map_err(|e| SaciError::generic(format!("compression: rewind failed: {e}")))?;
    Ok(dst)
}

/// Stream `src` through the encoder for `algorithm` into `dst`; `None` and
/// `Auto` copy the bytes unchanged.
fn compress_stream(
    src: &mut dyn Read,
    dst: &mut dyn Write,
    algorithm: FileCompression,
) -> Result<(), SaciError> {
    match algorithm {
        FileCompression::Gzip => {
            let mut encoder = flate2::write::GzEncoder::new(dst, flate2::Compression::default());
            std::io::copy(src, &mut encoder)
                .map_err(|e| SaciError::generic(format!("compression: gzip encode failed: {e}")))?;
            encoder
                .finish()
                .map(drop)
                .map_err(|e| SaciError::generic(format!("compression: gzip finish failed: {e}")))
        }
        FileCompression::Zstd => {
            let mut encoder = zstd::stream::write::Encoder::new(dst, 3)
                .map_err(|e| SaciError::generic(format!("compression: zstd init failed: {e}")))?;
            std::io::copy(src, &mut encoder)
                .map_err(|e| SaciError::generic(format!("compression: zstd encode failed: {e}")))?;
            encoder
                .finish()
                .map(drop)
                .map_err(|e| SaciError::generic(format!("compression: zstd finish failed: {e}")))
        }
        FileCompression::Br => {
            let mut encoder = brotli::CompressorWriter::new(
                RememberError {
                    inner: dst,
                    error: None,
                },
                4096,
                5,
                22,
            );
            std::io::copy(src, &mut encoder).map_err(|e| {
                SaciError::generic(format!("compression: brotli encode failed: {e}"))
            })?;
            encoder.flush().map_err(|e| {
                SaciError::generic(format!("compression: brotli finish failed: {e}"))
            })?;
            // `into_inner` writes the final block and throws away that write's
            // error; the wrapper kept it.
            match encoder.into_inner().error {
                Some(e) => Err(SaciError::generic(format!(
                    "compression: brotli finish failed: {e}"
                ))),
                None => Ok(()),
            }
        }
        FileCompression::None | FileCompression::Auto => std::io::copy(src, dst)
            .map(drop)
            .map_err(|e| SaciError::generic(format!("compression: copy failed: {e}"))),
    }
}

/// A writer that remembers the first error its inner writer returned, for an
/// encoder that swallows the error of its final write.
struct RememberError<'a> {
    inner: &'a mut dyn Write,
    error: Option<std::io::Error>,
}

impl RememberError<'_> {
    fn note(&mut self, e: &std::io::Error) {
        self.error
            .get_or_insert_with(|| std::io::Error::new(e.kind(), e.to_string()));
    }
}

impl Write for RememberError<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let written = self.inner.write(buf);
        if let Err(e) = &written {
            self.note(e);
        }
        written
    }

    fn flush(&mut self) -> std::io::Result<()> {
        let flushed = self.inner.flush();
        if let Err(e) = &flushed {
            self.note(e);
        }
        flushed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NO_LIMIT: u64 = DEFAULT_MAX_DECOMPRESSED_BYTES;

    #[test]
    fn gzip_zstd_and_brotli_round_trip_through_temp_file() {
        let payload = b"id,name\n1,alice\n2,bob\n".repeat(32);
        for (mode, ext) in [
            (FileCompression::Gzip, "data.csv.gz"),
            (FileCompression::Zstd, "data.csv.zst"),
            (FileCompression::Br, "data.csv.br"),
        ] {
            let compressed = compress_bytes(payload.clone(), mode, None).expect("compress");
            assert!(compressed.len() < payload.len());

            let mut tmp = tempfile::tempfile().expect("tmp");
            tmp.write_all(&compressed).expect("write");
            tmp.rewind().expect("rewind");

            let mut decompressed = decompress_file(tmp, FileCompression::Auto, Some(ext), NO_LIMIT)
                .expect("decompress");
            let mut out = Vec::new();
            decompressed.read_to_end(&mut out).expect("read");
            assert_eq!(out, payload);
        }
    }

    #[test]
    fn auto_detects_gzip_and_zstd_by_magic_bytes_without_extension() {
        let payload = b"magic byte detection test payload".repeat(16);
        for mode in [FileCompression::Gzip, FileCompression::Zstd] {
            let compressed = compress_bytes(payload.clone(), mode, None).expect("compress");
            let mut tmp = tempfile::tempfile().expect("tmp");
            tmp.write_all(&compressed).expect("write");
            tmp.rewind().expect("rewind");

            let mut decompressed =
                decompress_file(tmp, FileCompression::Auto, Some("blob.bin"), NO_LIMIT)
                    .expect("decompress");
            let mut out = Vec::new();
            decompressed.read_to_end(&mut out).expect("read");
            assert_eq!(out, payload);
        }
    }

    #[test]
    fn compress_file_matches_compress_bytes_and_leaves_the_handle_rewound() {
        let payload = b"line of text\n".repeat(500);
        for mode in [
            FileCompression::Gzip,
            FileCompression::Zstd,
            FileCompression::Br,
        ] {
            let mut src = tempfile::tempfile().expect("src");
            src.write_all(&payload).expect("write");
            let dst = tempfile::tempfile().expect("dst");
            let mut compressed = compress_file(&mut src, dst, mode).expect("compress");
            let mut bytes = Vec::new();
            compressed.read_to_end(&mut bytes).expect("read back");
            assert_eq!(bytes, compress_bytes(payload.clone(), mode, None).unwrap());
        }
    }

    #[test]
    fn decompression_bomb_is_refused() {
        let zeros = vec![0u8; 1 << 20];
        let gz = compress_bytes(zeros, FileCompression::Gzip, None).expect("compress");
        let mut tmp = tempfile::tempfile().expect("tmp");
        tmp.write_all(&gz).expect("write");
        tmp.rewind().expect("rewind");
        let err = decompress_file(tmp, FileCompression::Auto, Some("bomb.gz"), 1000)
            .expect_err("1 MiB of zeros expands past 1000 bytes");
        assert_eq!(err.category(), "generic");
        assert!(err.message().contains("bomb.gz"), "{err}");
        assert!(
            err.message().contains("max_decompressed_bytes=1000"),
            "{err}"
        );

        // Exactly at the ceiling is fine.
        let gz = compress_bytes(vec![7u8; 1000], FileCompression::Gzip, None).expect("compress");
        let mut tmp = tempfile::tempfile().expect("tmp");
        tmp.write_all(&gz).expect("write");
        tmp.rewind().expect("rewind");
        decompress_file(tmp, FileCompression::Auto, Some("ok.gz"), 1000).expect("at the limit");
    }

    #[test]
    fn an_uncompressed_input_is_returned_untouched() {
        let payload = b"plain".to_vec();
        assert_eq!(
            compress_bytes(payload.clone(), FileCompression::None, None).unwrap(),
            payload
        );
        assert_eq!(
            compress_bytes(payload.clone(), FileCompression::Auto, Some("a.csv")).unwrap(),
            payload
        );
    }

    /// Accepts writes until it is flushed, then fails every write: the final
    /// block brotli writes when the encoder is taken apart.
    struct FailsAfterFlush(bool);

    impl Write for FailsAfterFlush {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            if self.0 {
                return Err(std::io::Error::other("disk full"));
            }
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            self.0 = true;
            Ok(())
        }
    }

    #[test]
    fn a_brotli_final_block_that_cannot_be_written_is_an_error() {
        let mut dst = FailsAfterFlush(false);
        let err = compress_stream(&mut &b"some payload"[..], &mut dst, FileCompression::Br)
            .expect_err("the final block's write error must not be swallowed");
        assert_eq!(err.category(), "generic");
        assert!(err.message().contains("brotli finish failed"), "{err}");
        assert!(err.message().contains("disk full"), "{err}");
    }
}
