//! Transparent stream compression (`.gz`, `.zst`, `.br`) for file and object connectors.

use std::io::{Read, Seek, SeekFrom, Write};

use serde::Deserialize;

use crate::error::SaciError;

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

/// Decompress `file` into a seekable handle if `mode` resolves to a compressed
/// format; otherwise rewind and return `file` directly without copying.
///
/// # Errors
///
/// Returns [`SaciError::Generic`] if reading, peeking, or decompressing fails.
pub fn decompress_file(
    mut file: std::fs::File,
    mode: FileCompression,
    path_hint: Option<&str>,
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
    match effective {
        FileCompression::Gzip => {
            let mut decoder = flate2::read::MultiGzDecoder::new(file);
            std::io::copy(&mut decoder, &mut out)
                .map_err(|e| SaciError::generic(format!("compression: gzip decode failed: {e}")))?;
        }
        FileCompression::Zstd => {
            let mut decoder = zstd::stream::read::Decoder::new(file)
                .map_err(|e| SaciError::generic(format!("compression: zstd init failed: {e}")))?;
            std::io::copy(&mut decoder, &mut out)
                .map_err(|e| SaciError::generic(format!("compression: zstd decode failed: {e}")))?;
        }
        FileCompression::Br => {
            let mut decoder = brotli::Decompressor::new(file, 4096);
            std::io::copy(&mut decoder, &mut out).map_err(|e| {
                SaciError::generic(format!("compression: brotli decode failed: {e}"))
            })?;
        }
        FileCompression::None | FileCompression::Auto => unreachable!(),
    }
    out.flush()
        .map_err(|e| SaciError::generic(format!("compression: flush failed: {e}")))?;
    out.rewind()
        .map_err(|e| SaciError::generic(format!("compression: rewind failed: {e}")))?;
    Ok(out)
}

/// Compress `bytes` using `mode` (or inferred from `path_hint` under `Auto`).
///
/// # Errors
///
/// Returns [`SaciError::Generic`] if compression fails.
pub fn compress_bytes(
    bytes: &[u8],
    mode: FileCompression,
    path_hint: Option<&str>,
) -> Result<Vec<u8>, SaciError> {
    let Some(effective) = mode.resolve(path_hint, None) else {
        return Ok(bytes.to_vec());
    };
    match effective {
        FileCompression::Gzip => {
            let mut encoder =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            encoder
                .write_all(bytes)
                .map_err(|e| SaciError::generic(format!("compression: gzip encode failed: {e}")))?;
            encoder
                .finish()
                .map_err(|e| SaciError::generic(format!("compression: gzip finish failed: {e}")))
        }
        FileCompression::Zstd => zstd::encode_all(bytes, 3)
            .map_err(|e| SaciError::generic(format!("compression: zstd encode failed: {e}"))),
        FileCompression::Br => {
            let mut out = Vec::new();
            {
                let mut encoder = brotli::CompressorWriter::new(&mut out, 4096, 5, 22);
                encoder.write_all(bytes).map_err(|e| {
                    SaciError::generic(format!("compression: brotli encode failed: {e}"))
                })?;
            }
            Ok(out)
        }
        FileCompression::None | FileCompression::Auto => Ok(bytes.to_vec()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gzip_zstd_and_brotli_round_trip_through_temp_file() {
        let payload = b"id,name\n1,alice\n2,bob\n".repeat(32);
        for (mode, ext) in [
            (FileCompression::Gzip, "data.csv.gz"),
            (FileCompression::Zstd, "data.csv.zst"),
            (FileCompression::Br, "data.csv.br"),
        ] {
            let compressed = compress_bytes(&payload, mode, None).expect("compress");
            assert!(compressed.len() < payload.len());

            let mut tmp = tempfile::tempfile().expect("tmp");
            tmp.write_all(&compressed).expect("write");
            tmp.rewind().expect("rewind");

            let mut decompressed =
                decompress_file(tmp, FileCompression::Auto, Some(ext)).expect("decompress");
            let mut out = Vec::new();
            decompressed.read_to_end(&mut out).expect("read");
            assert_eq!(out, payload);
        }
    }

    #[test]
    fn auto_detects_gzip_and_zstd_by_magic_bytes_without_extension() {
        let payload = b"magic byte detection test payload".repeat(16);
        for mode in [FileCompression::Gzip, FileCompression::Zstd] {
            let compressed = compress_bytes(&payload, mode, None).expect("compress");
            let mut tmp = tempfile::tempfile().expect("tmp");
            tmp.write_all(&compressed).expect("write");
            tmp.rewind().expect("rewind");

            let mut decompressed =
                decompress_file(tmp, FileCompression::Auto, Some("blob.bin")).expect("decompress");
            let mut out = Vec::new();
            decompressed.read_to_end(&mut out).expect("read");
            assert_eq!(out, payload);
        }
    }
}
