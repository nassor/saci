//! Chunked authenticated stream encryption and decryption for byte-stream codecs.
//!
//! A stream is a 25-byte header, `SACS`(4) | version `2`(1) | chunk_size u32
//! BE(4) | stream_id(16 random bytes), then one frame per chunk: a u32 BE
//! prefix whose bit 31 marks the final chunk and whose low 31 bits give the
//! envelope length, then the sealed envelope. Chunk `i` is sealed against
//! `b"saci:chunk:"` | header | `i` u64 BE | final byte, so a chunk is valid only
//! at its own index, in its own stream, with its own finality.

use std::io::{Read, Write};
use std::sync::Arc;

use ring::rand::{SecureRandom as _, SystemRandom};

use crate::crypto::envelope::{Cipher, MAX_ENVELOPE_OVERHEAD, Sealer};
use crate::error::SaciError;

/// Stream magic header.
const STREAM_MAGIC: [u8; 4] = *b"SACS";
/// Stream format version.
const STREAM_VERSION: u8 = 2;
/// Length of the random per-stream id.
const STREAM_ID_LEN: usize = 16;
/// Stream header length: magic(4) + version(1) + chunk_size(4) + stream_id(16).
const HEADER_LEN: usize = 4 + 1 + 4 + STREAM_ID_LEN;
/// Default plaintext chunk size (64 KiB).
const DEFAULT_CHUNK_SIZE: usize = 64 * 1024;
/// Maximum allowed chunk frame size (64 MiB) to guard against corrupt length prefixes.
const MAX_FRAME_LEN: usize = 64 * 1024 * 1024;
/// Largest plaintext chunk whose sealed envelope still fits [`MAX_FRAME_LEN`].
const MAX_CHUNK_LEN: usize = MAX_FRAME_LEN - MAX_ENVELOPE_OVERHEAD;
/// Bit 31 of a frame's length prefix: set on the final chunk of a stream.
const FINAL_FLAG: u32 = 1 << 31;

type Header = [u8; HEADER_LEN];

/// Streaming AEAD writer that frames plaintext into indexed, authenticated chunks.
///
/// Each chunk binds `(header, chunk_index: u64, is_final: u8)` into its AEAD
/// AAD, and the header carries a random stream id, so header tampering, chunk
/// reordering, duplication, a chunk spliced in from another stream, or silent
/// stream truncation is detected on decryption.
///
/// The key is resolved, and the header written, with the first chunk, so a
/// key provider or random generator failure surfaces as that write's error.
pub struct EncryptingWriter<W: Write + Send> {
    out: ChunkWriter<W>,
    chunk_size: usize,
    buf: Vec<u8>,
    finished: bool,
}

/// The sealed side of an [`EncryptingWriter`]: everything a chunk needs once
/// its plaintext is in hand.
struct ChunkWriter<W> {
    inner: W,
    cipher: Arc<Cipher>,
    /// A sealer resolved before the stream starts, taken by the first chunk in place of
    /// one drawn from `cipher`.
    ready: Option<Sealer>,
    chunk_size: usize,
    /// `None` until the first chunk starts the stream.
    stream: Option<StreamState>,
    /// One frame at a time, reused: length prefix, then envelope.
    frame: Vec<u8>,
    chunk_index: u64,
}

struct StreamState {
    header: Header,
    sealer: Sealer,
}

impl<W: Write> ChunkWriter<W> {
    /// Draw the stream id and sealer, and write the header.
    fn start(&mut self) -> std::io::Result<()> {
        if self.stream.is_some() {
            return Ok(());
        }
        let sealer = match self.ready.take() {
            Some(sealer) => sealer,
            None => self
                .cipher
                .sealer()
                .map_err(|e| std::io::Error::other(e.to_string()))?,
        };
        let mut header = [0u8; HEADER_LEN];
        header[..4].copy_from_slice(&STREAM_MAGIC);
        header[4] = STREAM_VERSION;
        // `chunk_size` is at most `MAX_CHUNK_LEN`, so it always fits a u32.
        header[5..9].copy_from_slice(&(self.chunk_size as u32).to_be_bytes());
        SystemRandom::new()
            .fill(&mut header[9..])
            .map_err(|_| std::io::Error::other("crypto: OS random number generator failed"))?;
        self.inner.write_all(&header)?;
        self.stream = Some(StreamState { header, sealer });
        Ok(())
    }

    fn write_chunk(&mut self, data: &[u8], is_final: bool) -> std::io::Result<()> {
        self.start()?;
        let Some(state) = self.stream.as_mut() else {
            return Err(std::io::Error::other("encrypted stream was not started"));
        };
        let aad = chunk_aad(&state.header, self.chunk_index, is_final);
        self.frame.clear();
        self.frame.extend_from_slice(&[0; 4]);
        state
            .sealer
            .seal_into(data, &aad, &mut self.frame)
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        let envelope_len = self.frame.len() - 4;
        debug_assert!(envelope_len <= MAX_FRAME_LEN);
        let prefix = envelope_len as u32 | if is_final { FINAL_FLAG } else { 0 };
        self.frame[..4].copy_from_slice(&prefix.to_be_bytes());
        self.inner.write_all(&self.frame)?;
        self.chunk_index = self
            .chunk_index
            .checked_add(1)
            .ok_or_else(|| std::io::Error::other("encrypted stream chunk index overflow"))?;
        Ok(())
    }
}

impl<W: Write + Send> EncryptingWriter<W> {
    /// Wrap `inner` with chunked AEAD encryption using the default 64 KiB chunk size.
    pub fn new(inner: W, cipher: Arc<Cipher>) -> Self {
        Self::with_chunk_size(inner, cipher, DEFAULT_CHUNK_SIZE)
    }

    /// Wrap `inner` with an explicit plaintext `chunk_size`.
    ///
    /// The size is clamped to `1..=` the largest plaintext whose sealed chunk
    /// still fits a 64 MiB frame, which is what a reader accepts.
    pub fn with_chunk_size(inner: W, cipher: Arc<Cipher>, chunk_size: usize) -> Self {
        let chunk_size = chunk_size.clamp(1, MAX_CHUNK_LEN);
        Self {
            out: ChunkWriter {
                inner,
                cipher,
                ready: None,
                chunk_size,
                stream: None,
                frame: Vec::new(),
                chunk_index: 0,
            },
            chunk_size,
            buf: Vec::with_capacity(chunk_size),
            finished: false,
        }
    }

    /// Wrap `inner` with the default chunk size, sealing with `sealer`, which the caller has
    /// already drawn from `cipher` so a key provider failure surfaces as its own error.
    pub(crate) fn with_sealer(inner: W, cipher: Arc<Cipher>, sealer: Sealer) -> Self {
        let mut writer = Self::new(inner, cipher);
        writer.out.ready = Some(sealer);
        writer
    }

    /// Flush any buffered plaintext as a non-final encrypted chunk and flush `inner`.
    pub(crate) fn flush_chunk(&mut self) -> std::io::Result<()> {
        if self.finished {
            return Ok(());
        }
        if !self.buf.is_empty() {
            self.out.write_chunk(&self.buf, false)?;
            self.buf.clear();
        }
        self.out.inner.flush()
    }

    /// Seal the final authenticated chunk and flush the underlying writer.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Generic`] if writing or sealing fails.
    pub fn finish(mut self) -> Result<W, SaciError> {
        self.finish_in_place()
            .map_err(|e| SaciError::generic(format!("crypto: finishing encrypted stream: {e}")))?;
        Ok(self.out.inner)
    }

    pub(crate) fn finish_in_place(&mut self) -> std::io::Result<()> {
        if self.finished {
            return Ok(());
        }
        self.out.write_chunk(&self.buf, true)?;
        self.buf.clear();
        self.finished = true;
        self.out.inner.flush()
    }
}

impl<W: Write + Send> Write for EncryptingWriter<W> {
    fn write(&mut self, mut src: &[u8]) -> std::io::Result<usize> {
        if self.finished {
            return Err(std::io::Error::other(
                "cannot write to an already-finished EncryptingWriter",
            ));
        }
        let total = src.len();
        while !src.is_empty() {
            if self.buf.is_empty() && src.len() >= self.chunk_size {
                // A whole chunk with nothing buffered ahead of it seals straight from `src`.
                let (chunk, rest) = src.split_at(self.chunk_size);
                self.out.write_chunk(chunk, false)?;
                src = rest;
                continue;
            }
            let take = (self.chunk_size - self.buf.len()).min(src.len());
            self.buf.extend_from_slice(&src[..take]);
            src = &src[take..];
            if self.buf.len() == self.chunk_size {
                self.out.write_chunk(&self.buf, false)?;
                self.buf.clear();
            }
        }
        Ok(total)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.flush_chunk()
    }
}

fn chunk_aad(header: &Header, chunk_index: u64, is_final: bool) -> [u8; 45] {
    let mut aad = [0u8; 45];
    aad[..11].copy_from_slice(b"saci:chunk:");
    aad[11..36].copy_from_slice(header);
    aad[36..44].copy_from_slice(&chunk_index.to_be_bytes());
    aad[44] = u8::from(is_final);
    aad
}

/// Read one stream header whose first byte, when `first` is set, was already consumed.
fn read_header<R: Read>(src: &mut R, first: Option<u8>) -> Result<Header, SaciError> {
    let mut header = [0u8; HEADER_LEN];
    let read_from = match first {
        Some(byte) => {
            header[0] = byte;
            1
        }
        None => 0,
    };
    src.read_exact(&mut header[read_from..])
        .map_err(|e| SaciError::generic(format!("crypto: reading encrypted stream header: {e}")))?;
    if header[..4] != STREAM_MAGIC {
        return Err(SaciError::generic(
            "crypto: invalid encrypted stream magic header",
        ));
    }
    if header[4] != STREAM_VERSION {
        return Err(SaciError::generic(format!(
            "crypto: unsupported stream version {}",
            header[4]
        )));
    }
    let chunk_size = u32::from_be_bytes([header[5], header[6], header[7], header[8]]) as usize;
    if chunk_size == 0 || chunk_size > MAX_CHUNK_LEN {
        return Err(SaciError::generic(format!(
            "crypto: invalid encrypted stream chunk size {chunk_size}"
        )));
    }
    Ok(header)
}

/// The next byte of `src`, `None` at end of input.
fn read_first_byte<R: Read>(src: &mut R) -> Result<Option<u8>, SaciError> {
    let mut first = [0u8; 1];
    loop {
        match src.read(&mut first) {
            Ok(0) => return Ok(None),
            Ok(_) => return Ok(Some(first[0])),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => {
                return Err(SaciError::generic(format!(
                    "crypto: reading encrypted chunk length: {e}"
                )));
            }
        }
    }
}

/// Decrypt every stream in `src` into `dst`, checking header, chunk order, and finality.
///
/// `src` holds one stream, or several written back to back, as a single-file
/// sink that appends produces: after a stream's final chunk, end of input
/// finishes the read and a new `SACS` header starts the next stream. Chunks
/// are opened one at a time and written to `dst` as they authenticate, so a
/// failure part way leaves the plaintext of the chunks before it in `dst`.
///
/// # Errors
///
/// Returns [`SaciError::Generic`] when
///
/// - the input is not a well-formed stream: bad magic, a version other than 2,
///   an invalid chunk size or frame length, bytes after a final chunk that do
///   not start a new stream, or a read or write failure;
/// - a stream ends, or a new one starts, before its final chunk, naming the
///   byte offset where it stopped;
/// - a chunk fails authentication: it was altered, moved, duplicated, dropped,
///   taken from another stream, or sealed under another key.
///
/// An error from the [`KeyProvider`](crate::crypto::KeyProvider) itself (an
/// unknown `key_id`, a key service outage) is returned unchanged, so a
/// retryable one stays retryable.
pub fn decrypt_stream<R: Read, W: Write>(
    src: &mut R,
    dst: &mut W,
    cipher: &Cipher,
) -> Result<(), SaciError> {
    let unfinished = |offset: u64| {
        SaciError::generic(format!(
            "crypto: encrypted stream at byte {offset} ended without its final chunk"
        ))
    };
    let mut opener = cipher.opener();
    let mut header = read_header(src, None)?;
    // Bytes of `src` consumed so far.
    let mut offset = HEADER_LEN as u64;
    let mut chunk_index = 0u64;
    // Whether the current stream still awaits its final chunk.
    let mut open = true;
    let mut envelope = Vec::new();
    let mut plain = Vec::new();
    loop {
        let Some(first) = read_first_byte(src)? else {
            if open {
                return Err(unfinished(offset));
            }
            return dst.flush().map_err(|e| {
                SaciError::generic(format!("crypto: flushing decrypted stream bytes: {e}"))
            });
        };
        // A frame prefix starts with 0x00..=0x04 or 0x80..=0x84, never `S`.
        if first == STREAM_MAGIC[0] {
            if open {
                return Err(unfinished(offset));
            }
            header = read_header(src, Some(first))?;
            offset += HEADER_LEN as u64;
            chunk_index = 0;
            open = true;
            continue;
        }
        if !open {
            return Err(SaciError::generic(
                "crypto: unexpected trailing data after final encrypted chunk",
            ));
        }

        let mut prefix = [first, 0, 0, 0];
        src.read_exact(&mut prefix[1..]).map_err(|e| {
            SaciError::generic(format!(
                "crypto: truncated encrypted chunk length prefix: {e}"
            ))
        })?;
        let prefix = u32::from_be_bytes(prefix);
        let is_final = prefix & FINAL_FLAG != 0;
        let len = (prefix & !FINAL_FLAG) as usize;
        if len == 0 || len > MAX_FRAME_LEN {
            return Err(SaciError::generic(format!(
                "crypto: invalid encrypted chunk frame length {len}"
            )));
        }
        envelope.resize(len, 0);
        src.read_exact(&mut envelope).map_err(|e| {
            SaciError::generic(format!("crypto: reading encrypted chunk body: {e}"))
        })?;

        opener.open_into(
            &envelope,
            &chunk_aad(&header, chunk_index, is_final),
            &mut plain,
        )?;
        dst.write_all(&plain).map_err(|e| {
            SaciError::generic(format!("crypto: writing decrypted stream bytes: {e}"))
        })?;
        offset += 4 + len as u64;
        chunk_index = chunk_index
            .checked_add(1)
            .ok_or_else(|| SaciError::generic("crypto: encrypted stream chunk index overflow"))?;
        open = !is_final;
    }
}

/// Decrypt a [`crate::codec::ReadInput`] while preserving seekability (`Memory` or unlinked temp `File`).
#[cfg(feature = "codec-api")]
pub(crate) fn decrypt_read_input(
    mut input: crate::codec::ReadInput,
    cipher: &Cipher,
) -> Result<crate::codec::ReadInput, SaciError> {
    use std::io::{Seek, SeekFrom};

    match &mut input {
        crate::codec::ReadInput::Memory(_) => {
            let mut plain = Vec::new();
            decrypt_stream(&mut input, &mut plain, cipher)?;
            Ok(crate::codec::ReadInput::from(plain))
        }
        crate::codec::ReadInput::File(_) => {
            let mut tmp = tempfile::tempfile().map_err(|e| {
                SaciError::generic(format!("crypto: cannot create decryption temp file: {e}"))
            })?;
            decrypt_stream(&mut input, &mut tmp, cipher)?;
            tmp.seek(SeekFrom::Start(0)).map_err(|e| {
                SaciError::generic(format!("crypto: cannot rewind decrypted temp file: {e}"))
            })?;
            Ok(crate::codec::ReadInput::File(tmp))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;
    use crate::crypto::keys::{KeyMaterial, StaticKeyProvider};

    fn test_cipher() -> Arc<Cipher> {
        let provider =
            Arc::new(StaticKeyProvider::single("k1", KeyMaterial::generate().unwrap()).unwrap());
        Arc::new(Cipher::aes_256_gcm(provider))
    }

    #[test]
    fn stream_round_trip_empty_exact_and_multi_chunk() {
        let cipher = test_cipher();
        for payload in [
            Vec::new(),
            vec![42u8; 64],
            vec![7u8; 1024],
            (0..200_000u32).map(|i| (i % 251) as u8).collect(),
        ] {
            let mut writer = EncryptingWriter::with_chunk_size(Vec::new(), cipher.clone(), 1024);
            writer.write_all(&payload).unwrap();
            let encrypted = writer.finish().unwrap();

            let mut out = Vec::new();
            decrypt_stream(&mut Cursor::new(&encrypted), &mut out, &cipher).unwrap();
            assert_eq!(out, payload);
        }
    }

    #[test]
    fn truncated_and_reordered_streams_are_rejected() {
        let cipher = test_cipher();
        let mut writer = EncryptingWriter::with_chunk_size(Vec::new(), cipher.clone(), 16);
        writer.write_all(&[9u8; 40]).unwrap();
        let encrypted = writer.finish().unwrap();

        // Chop off at every prefix shorter than the full stream -> must fail.
        for cutoff in 0..encrypted.len() {
            let mut out = Vec::new();
            assert!(
                decrypt_stream(&mut Cursor::new(&encrypted[..cutoff]), &mut out, &cipher).is_err(),
                "truncation at byte {cutoff} must fail"
            );
        }

        // Flip any byte of the stream header (magic, version, chunk_size, stream id).
        for pos in 0..HEADER_LEN {
            let mut bad = encrypted.clone();
            bad[pos] ^= 0x01;
            let mut out = Vec::new();
            assert!(
                decrypt_stream(&mut Cursor::new(&bad), &mut out, &cipher).is_err(),
                "header flip at byte {pos} must fail"
            );
        }

        // Trailing 1, 2, 3, and 4+ bytes after the final chunk must all fail.
        for trailing in [vec![0u8], vec![1, 2], vec![1, 2, 3], vec![1, 2, 3, 4]] {
            let mut with_tail = encrypted.clone();
            with_tail.extend_from_slice(&trailing);
            let mut out = Vec::new();
            assert!(
                decrypt_stream(&mut Cursor::new(&with_tail), &mut out, &cipher).is_err(),
                "trailing {} byte(s) must fail",
                trailing.len()
            );
        }

        // Chunk reordering / duplication / omission detection.
        let (header, ranges) = split_frames(&encrypted);
        let frames: Vec<&[u8]> = ranges.iter().map(|r| &encrypted[r.clone()]).collect();
        assert!(frames.len() >= 3);

        // Swap chunks 0 and 1.
        let mut swapped = encrypted[..header].to_vec();
        swapped.extend_from_slice(frames[1]);
        swapped.extend_from_slice(frames[0]);
        for f in &frames[2..] {
            swapped.extend_from_slice(f);
        }
        assert!(decrypt_stream(&mut Cursor::new(&swapped), &mut Vec::new(), &cipher).is_err());

        // Duplicate chunk 0.
        let mut dup = encrypted[..header].to_vec();
        dup.extend_from_slice(frames[0]);
        for f in &frames {
            dup.extend_from_slice(f);
        }
        assert!(decrypt_stream(&mut Cursor::new(&dup), &mut Vec::new(), &cipher).is_err());

        // Drop middle chunk 1.
        let mut dropped = encrypted[..header].to_vec();
        dropped.extend_from_slice(frames[0]);
        for f in &frames[2..] {
            dropped.extend_from_slice(f);
        }
        assert!(decrypt_stream(&mut Cursor::new(&dropped), &mut Vec::new(), &cipher).is_err());
    }

    #[test]
    fn chunk_boundaries_flush_and_post_finish_write_refusal() {
        let cipher = test_cipher();
        let chunk_size = 64usize;
        for len in [
            0usize,
            1,
            chunk_size - 1,
            chunk_size,
            chunk_size + 1,
            2 * chunk_size + 7,
        ] {
            let payload: Vec<u8> = (0..len).map(|i| (i % 253) as u8).collect();
            let mut writer =
                EncryptingWriter::with_chunk_size(Vec::new(), cipher.clone(), chunk_size);
            if !payload.is_empty() {
                let mid = payload.len() / 2;
                writer.write_all(&payload[..mid]).unwrap();
                writer.flush().unwrap();
                writer.write_all(&payload[mid..]).unwrap();
            }
            writer.finish_in_place().unwrap();
            assert!(
                writer.write_all(b"after-finish").is_err(),
                "writes after finish must fail"
            );
            let encrypted = writer.finish().unwrap();
            let mut out = Vec::new();
            decrypt_stream(&mut Cursor::new(&encrypted), &mut out, &cipher).unwrap();
            assert_eq!(out, payload);
        }
    }

    /// Header length and frame byte ranges of a stream, so a test can cut and
    /// splice it.
    fn split_frames(stream: &[u8]) -> (usize, Vec<std::ops::Range<usize>>) {
        let header_len = HEADER_LEN;
        let mut frames = Vec::new();
        let mut pos = header_len;
        while pos < stream.len() {
            let prefix = u32::from_be_bytes(stream[pos..pos + 4].try_into().unwrap());
            let len = (prefix & 0x7FFF_FFFF) as usize;
            frames.push(pos..pos + 4 + len);
            pos += 4 + len;
        }
        (header_len, frames)
    }

    /// `chunks` full 16-byte chunks plus the empty final chunk.
    fn chunked_stream(cipher: &Arc<Cipher>, chunks: u8) -> Vec<u8> {
        let mut writer = EncryptingWriter::with_chunk_size(Vec::new(), Arc::clone(cipher), 16);
        for i in 0..chunks {
            writer.write_all(&[i; 16]).unwrap();
        }
        writer.finish().unwrap()
    }

    #[test]
    fn a_final_frame_from_another_stream_cannot_truncate_a_stream() {
        let cipher = test_cipher();
        let a = chunked_stream(&cipher, 3);
        let b = chunked_stream(&cipher, 3);
        let (_, frames_a) = split_frames(&a);
        let (_, frames_b) = split_frames(&b);

        let mut spliced = a[..frames_a[3].start].to_vec();
        spliced.extend_from_slice(&b[frames_b[3].clone()]);
        let mut out = Vec::new();
        assert!(
            decrypt_stream(&mut Cursor::new(&spliced), &mut out, &cipher).is_err(),
            "stream B's final frame must not close stream A"
        );
    }

    #[test]
    fn a_chunk_from_another_stream_cannot_replace_the_same_index() {
        let cipher = test_cipher();
        let a = chunked_stream(&cipher, 3);
        let b = chunked_stream(&cipher, 3);
        let (_, frames_a) = split_frames(&a);
        let (_, frames_b) = split_frames(&b);

        let mut mixed = a[..frames_a[1].start].to_vec();
        mixed.extend_from_slice(&b[frames_b[1].clone()]);
        mixed.extend_from_slice(&a[frames_a[2].start..]);
        assert!(decrypt_stream(&mut Cursor::new(&mixed), &mut Vec::new(), &cipher).is_err());
    }

    #[test]
    fn streams_written_back_to_back_decrypt_as_their_concatenation() {
        let cipher = test_cipher();
        let mut bytes = Vec::new();
        let mut expected = Vec::new();
        for payload in [vec![1u8; 40], Vec::new(), vec![3u8; 7]] {
            let mut writer = EncryptingWriter::with_chunk_size(Vec::new(), cipher.clone(), 16);
            writer.write_all(&payload).unwrap();
            bytes.extend_from_slice(&writer.finish().unwrap());
            expected.extend_from_slice(&payload);
        }
        let mut out = Vec::new();
        decrypt_stream(&mut Cursor::new(&bytes), &mut out, &cipher).unwrap();
        assert_eq!(out, expected);
    }

    #[test]
    fn a_stream_cut_before_its_final_chunk_is_not_closed_by_the_next_stream() {
        let cipher = test_cipher();
        let a = chunked_stream(&cipher, 3);
        let b = chunked_stream(&cipher, 2);
        let (_, frames_a) = split_frames(&a);
        let cut = frames_a[3].start;

        let mut bytes = a[..cut].to_vec();
        bytes.extend_from_slice(&b);
        let err = decrypt_stream(&mut Cursor::new(&bytes), &mut Vec::new(), &cipher).unwrap_err();
        assert!(
            err.message().contains(&format!(
                "encrypted stream at byte {cut} ended without its final chunk"
            )),
            "got: {err}"
        );
    }

    /// Checks every decrypted byte as it arrives instead of buffering 64 MiB.
    struct AllSevens(usize);

    impl Write for AllSevens {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            assert!(buf.iter().all(|b| *b == 7));
            self.0 += buf.len();
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_chunk_size_above_the_frame_cap_still_reads_back() {
        let cipher = test_cipher();
        let mut writer =
            EncryptingWriter::with_chunk_size(Vec::new(), cipher.clone(), MAX_FRAME_LEN);
        writer.write_all(&vec![7u8; MAX_FRAME_LEN]).unwrap();
        let encrypted = writer.finish().unwrap();

        let mut out = AllSevens(0);
        decrypt_stream(&mut Cursor::new(&encrypted), &mut out, &cipher).unwrap();
        assert_eq!(out.0, MAX_FRAME_LEN);
    }

    #[test]
    fn the_largest_chunk_fills_a_frame_exactly_and_reads_back() {
        // A 64-byte key id makes the envelope as large as it gets.
        let provider = Arc::new(
            StaticKeyProvider::single("k".repeat(64), KeyMaterial::generate().unwrap()).unwrap(),
        );
        let cipher = Arc::new(Cipher::aes_256_gcm(provider));
        let mut writer =
            EncryptingWriter::with_chunk_size(Vec::new(), cipher.clone(), MAX_CHUNK_LEN);
        writer.write_all(&vec![7u8; MAX_CHUNK_LEN]).unwrap();
        let encrypted = writer.finish().unwrap();

        let (_, frames) = split_frames(&encrypted);
        assert_eq!(frames[0].len() - 4, MAX_FRAME_LEN);
        let mut out = AllSevens(0);
        decrypt_stream(&mut Cursor::new(&encrypted), &mut out, &cipher).unwrap();
        assert_eq!(out.0, MAX_CHUNK_LEN);
    }

    #[test]
    fn a_keyring_without_the_writers_key_reports_the_unknown_key_id() {
        let writer_cipher = test_cipher();
        let stream = chunked_stream(&writer_cipher, 1);
        let reader_provider =
            Arc::new(StaticKeyProvider::single("k2", KeyMaterial::generate().unwrap()).unwrap());
        let reader = Cipher::aes_256_gcm(reader_provider);

        let err = decrypt_stream(&mut Cursor::new(&stream), &mut Vec::new(), &reader).unwrap_err();
        assert!(err.message().contains("unknown key_id 'k1'"), "got: {err}");
    }

    #[test]
    fn a_key_provider_outage_keeps_its_retryable_class_while_decrypting() {
        use crate::crypto::keys::probe::ProbeProvider;

        let provider = Arc::new(ProbeProvider::new("k1", KeyMaterial::generate().unwrap()));
        let cipher = Arc::new(Cipher::aes_256_gcm(provider.clone()));
        let stream = chunked_stream(&cipher, 2);

        provider.set_down(true);
        let err = decrypt_stream(&mut Cursor::new(&stream), &mut Vec::new(), &cipher).unwrap_err();
        assert!(
            err.is_retryable(),
            "a KMS outage must stay retryable: {err}"
        );

        provider.set_down(false);
        decrypt_stream(&mut Cursor::new(&stream), &mut Vec::new(), &cipher).unwrap();
    }

    #[test]
    fn a_stream_of_another_version_is_refused_by_name() {
        let cipher = test_cipher();
        let mut stream = chunked_stream(&cipher, 1);
        stream[4] = 1;

        let err = decrypt_stream(&mut Cursor::new(&stream), &mut Vec::new(), &cipher).unwrap_err();
        assert!(
            err.message().contains("unsupported stream version 1"),
            "got: {err}"
        );
    }
}
