//! The message surface: [`MessageShape`] and [`MessageDecoder`].
//!
//! A message transport carries discrete payloads rather than one stream with an
//! end: a TCP frame, a Kafka record. Decoding a window of them into one
//! [`RecordBatch`] is the codec's job; deciding
//! what a window is remains the connector's.

use arrow_array::RecordBatch;

use crate::error::SaciError;
pub use crate::io::CorruptRecord;

/// How [`Codec::encode_messages`](crate::codec::Codec::encode_messages)
/// splits a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageShape {
    /// One message per row. A transport may key each message off a column.
    PerRow,
    /// One message per batch.
    PerBatch,
}

/// Decode a window of discrete message payloads into one batch.
///
/// `flush` resets the decoder, so one decoder serves a connection or a
/// consumer for its whole life.
pub trait MessageDecoder: Send {
    /// Feed one payload. Errors name the payload that failed, and the caller
    /// adds its own transport coordinates.
    ///
    /// # Errors
    ///
    /// Returns the format's decode error for this payload.
    fn push(&mut self, payload: &[u8]) -> Result<(), SaciError>;

    /// Produce the batch for everything pushed since the last flush, `None`
    /// when that was no rows, then reset.
    ///
    /// # Errors
    ///
    /// Returns the format's error from finishing the window, such as a failed
    /// concatenation of per-payload batches.
    fn flush(&mut self) -> Result<Option<RecordBatch>, SaciError>;

    /// Enable or disable per-payload corrupt-record isolation. When enabled, a
    /// malformed payload is recorded rather than failing `push`.
    fn set_skip_corrupt(&mut self, _skip: bool) {}

    /// Drain malformed payloads isolated since the previous call.
    ///
    /// A record need not belong to the payload pushed last: a format that
    /// checks rows in groups (Avro casts a batch onto the declared schema when
    /// it banks it) isolates a payload on a later `push` or at `flush`. A
    /// caller that maps records back to payloads matches them by
    /// [`CorruptRecord::payload`], not by position.
    fn drain_corrupt(&mut self) -> Vec<CorruptRecord> {
        Vec::new()
    }
}
