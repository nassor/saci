//! [`CsvCodec`]: the `csv` format, both surfaces.

use std::io::{BufRead, BufReader, BufWriter, Write};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_csv::{ReaderBuilder, WriterBuilder};
use arrow_schema::Schema;
use arrow_select::concat::concat_batches;
use regex::Regex;

use crate::codec::registry::reject_unknown_options;
use crate::codec::{
    BatchReader, BatchWriter, Codec, CodecFactory, ConfigValue, CorruptRecord, MessageDecoder,
    MessageShape, ReadInput,
};
use crate::error::SaciError;

/// Whether a header row is read and written by default.
const DEFAULT_HAS_HEADERS: bool = true;
/// Default field delimiter.
const DEFAULT_DELIMITER: u8 = b',';
/// Default quote byte.
const DEFAULT_QUOTE: u8 = b'"';

/// The `csv` byte format.
///
/// CSV carries no schema, so reading needs a declared one and the declared
/// types govern the columns whatever the text looks like.
///
/// `has_headers` governs the **stream** surface alone: it skips a first row of
/// column names while reading and emits one while writing. The message surface
/// has no header row at all, in either direction, whatever the option says. A
/// payload is one record, which leaves no room for a line of column names, and
/// [`open_message_decoder`](Codec::open_message_decoder) is handed the
/// declared schema, so it needs none.
///
/// Additional dialect options (`delimiter`, `quote`, `escape`, `comment`,
/// `null_value`, `null_regex`, `truncated_rows`) apply consistently across both
/// surfaces.
#[derive(Debug, Clone)]
pub struct CsvCodec {
    has_headers: bool,
    delimiter: u8,
    quote: u8,
    escape: Option<u8>,
    comment: Option<u8>,
    null_value: Option<String>,
    null_regex: Option<Regex>,
    truncated_rows: bool,
}

impl CsvCodec {
    /// Build the format with standard comma-separated defaults and a header row.
    pub fn new() -> Self {
        Self {
            has_headers: DEFAULT_HAS_HEADERS,
            delimiter: DEFAULT_DELIMITER,
            quote: DEFAULT_QUOTE,
            escape: None,
            comment: None,
            null_value: None,
            null_regex: None,
            truncated_rows: false,
        }
    }

    /// Set whether the first row is column names (default `true`). It applies
    /// to the stream surface only.
    pub fn has_headers(mut self, has_headers: bool) -> Self {
        self.has_headers = has_headers;
        self
    }

    /// Set the single-byte field delimiter (default `b','`).
    pub fn delimiter(mut self, delimiter: u8) -> Self {
        self.delimiter = delimiter;
        self
    }

    /// Set the single-byte quote character (default `b'"'`).
    pub fn quote(mut self, quote: u8) -> Self {
        self.quote = quote;
        self
    }

    /// Set the optional single-byte escape character.
    pub fn escape(mut self, escape: u8) -> Self {
        self.escape = Some(escape);
        self
    }

    /// Set the optional single-byte comment line prefix character.
    pub fn comment(mut self, comment: u8) -> Self {
        self.comment = Some(comment);
        self
    }

    /// Set the string literal used for null values on write (and on read when
    /// `null_regex` is unset).
    pub fn null_value(mut self, null_value: impl Into<String>) -> Self {
        self.null_value = Some(null_value.into());
        self
    }

    /// Set a compiled regular expression matching null fields on read.
    pub fn null_regex(mut self, null_regex: Regex) -> Self {
        self.null_regex = Some(null_regex);
        self
    }

    /// Allow rows with fewer columns than the declared schema on read (filling
    /// trailing nullable columns with null).
    pub fn truncated_rows(mut self, allow: bool) -> Self {
        self.truncated_rows = allow;
        self
    }

    fn effective_null_regex(&self) -> Option<Regex> {
        if let Some(re) = &self.null_regex {
            return Some(re.clone());
        }
        self.null_value.as_ref().and_then(|val| {
            let pat = format!("^{}$", regex::escape(val));
            Regex::new(&pat).ok()
        })
    }

    fn reader_builder(&self, schema: Arc<Schema>, with_header: bool) -> ReaderBuilder {
        let mut builder = ReaderBuilder::new(schema)
            .with_header(with_header)
            .with_delimiter(self.delimiter)
            .with_quote(self.quote)
            .with_truncated_rows(self.truncated_rows);
        if let Some(escape) = self.escape {
            builder = builder.with_escape(escape);
        }
        if let Some(comment) = self.comment {
            builder = builder.with_comment(comment);
        }
        if let Some(re) = self.effective_null_regex() {
            builder = builder.with_null_regex(re);
        }
        builder
    }

    fn writer_builder(&self, with_header: bool) -> WriterBuilder {
        let mut builder = WriterBuilder::new()
            .with_header(with_header)
            .with_delimiter(self.delimiter)
            .with_quote(self.quote);
        if let Some(escape) = self.escape {
            builder = builder.with_escape(escape);
        }
        if let Some(null_value) = &self.null_value {
            builder = builder.with_null(null_value.clone());
        }
        builder
    }
}

impl Default for CsvCodec {
    fn default() -> Self {
        Self::new()
    }
}

impl Codec for CsvCodec {
    fn format(&self) -> &'static str {
        "csv"
    }

    fn open_reader(
        &self,
        input: ReadInput,
        declared: Option<Arc<Schema>>,
    ) -> Result<Box<dyn BatchReader>, SaciError> {
        let schema = declared.ok_or_else(|| {
            SaciError::configuration("csv: reading needs a declared schema; add 'field' entries")
        })?;
        Ok(Box::new(CsvBatchReader {
            state: Some(CsvReaderState::Unstarted(input)),
            schema,
            codec: self.clone(),
            skip_corrupt: false,
            corrupt: Vec::new(),
        }))
    }

    fn open_writer(
        &self,
        output: Box<dyn Write + Send>,
        schema: Arc<Schema>,
    ) -> Result<Box<dyn BatchWriter>, SaciError> {
        let _ = schema;
        let writer = self
            .writer_builder(self.has_headers)
            .build(BufWriter::new(output));
        Ok(Box::new(CsvBatchWriter {
            writer,
            has_headers: self.has_headers,
        }))
    }

    /// Open a decoder for discrete payloads, one record apiece.
    ///
    /// The header setting stops at the stream surface: this decoder never
    /// treats a payload's first row as column names, because `schema` already
    /// names every column and a one-record payload has no line to spare.
    fn open_message_decoder(
        &self,
        schema: Arc<Schema>,
    ) -> Result<Box<dyn MessageDecoder>, SaciError> {
        let decoder = self
            .reader_builder(Arc::clone(&schema), false)
            .build_decoder();
        Ok(Box::new(CsvMessageDecoder {
            decoder,
            codec: self.clone(),
            schema,
            pending: Vec::new(),
            skip_corrupt: false,
            corrupt: Vec::new(),
        }))
    }

    /// Encode one payload per row: one CSV record, no header line and no
    /// record terminator.
    ///
    /// Each row is written through its own writer rather than splitting one
    /// encoding of the batch on newlines, because a quoted field may carry a
    /// newline of its own and a split would cut the record in half.
    fn encode_messages(&self, batch: &RecordBatch) -> Result<Vec<Vec<u8>>, SaciError> {
        let mut payloads = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let mut writer = self.writer_builder(false).build(Vec::with_capacity(64));
            writer
                .write(&batch.slice(row, 1))
                .map_err(|e| SaciError::generic(format!("csv: encode error: {e}")))?;
            let mut payload = writer.into_inner();
            // The writer terminates every record it writes; a payload is one
            // record and the transport delimits it, so the terminator comes
            // back off. `WriterBuilder`'s default terminator is `LF`.
            if payload.last() == Some(&b'\n') {
                payload.pop();
            }
            payloads.push(payload);
        }
        Ok(payloads)
    }

    fn message_shape(&self) -> Option<MessageShape> {
        Some(MessageShape::PerRow)
    }

    fn media_type(&self) -> Option<&'static str> {
        Some(if self.delimiter == b'\t' {
            "text/tab-separated-values"
        } else {
            "text/csv"
        })
    }
}

/// Factory for [`CsvCodec`].
///
/// `config`:
/// - `has_headers` (bool, optional, default `true`), stream surface only.
/// - `delimiter` (string, optional, default `","`): single ASCII byte or `"tab"`/`"\\t"`.
/// - `quote` (string, optional, default `"\""`): single ASCII byte.
/// - `escape` (string, optional): single ASCII byte.
/// - `comment` (string, optional): single ASCII byte.
/// - `null_value` (string, optional): literal string representing null.
/// - `null_regex` (string, optional): regex matching null values on read.
/// - `truncated_rows` (bool, optional, default `false`): allow short rows on read.
pub struct CsvCodecFactory;

const CSV_OPTIONS: &[&str] = &[
    "has_headers",
    "delimiter",
    "quote",
    "escape",
    "comment",
    "null_value",
    "null_regex",
    "truncated_rows",
];

fn parse_single_ascii_byte(
    option: &str,
    value: &ConfigValue,
    allow_tab_alias: bool,
) -> Result<u8, SaciError> {
    let raw = value.as_str().ok_or_else(|| {
        SaciError::configuration(format!("csv: option '{option}' must be a string"))
    })?;
    if allow_tab_alias && (raw.eq_ignore_ascii_case("tab") || raw == "\\t") {
        return Ok(b'\t');
    }
    let bytes = raw.as_bytes();
    if bytes.len() != 1 || !bytes[0].is_ascii() {
        return Err(SaciError::configuration(format!(
            "csv: option '{option}' must be a single ASCII byte, got '{raw}'"
        )));
    }
    Ok(bytes[0])
}

impl CodecFactory for CsvCodecFactory {
    fn format_name(&self) -> &'static str {
        "csv"
    }

    fn build(&self, options: &ConfigValue) -> Result<Arc<dyn Codec>, SaciError> {
        reject_unknown_options("csv", options, CSV_OPTIONS)?;
        let mut codec = CsvCodec::new();
        if let Some(value) = options.get("has_headers") {
            codec = codec.has_headers(value.as_bool().ok_or_else(|| {
                SaciError::configuration("csv: option 'has_headers' must be a boolean")
            })?);
        }
        if let Some(value) = options.get("delimiter") {
            codec = codec.delimiter(parse_single_ascii_byte("delimiter", value, true)?);
        }
        if let Some(value) = options.get("quote") {
            codec = codec.quote(parse_single_ascii_byte("quote", value, false)?);
        }
        if let Some(value) = options.get("escape") {
            codec = codec.escape(parse_single_ascii_byte("escape", value, false)?);
        }
        if let Some(value) = options.get("comment") {
            codec = codec.comment(parse_single_ascii_byte("comment", value, false)?);
        }
        if let Some(value) = options.get("null_value") {
            let null_val = value.as_str().ok_or_else(|| {
                SaciError::configuration("csv: option 'null_value' must be a string")
            })?;
            codec = codec.null_value(null_val);
        }
        if let Some(value) = options.get("null_regex") {
            let pattern = value.as_str().ok_or_else(|| {
                SaciError::configuration("csv: option 'null_regex' must be a string")
            })?;
            let re = Regex::new(pattern).map_err(|e| {
                SaciError::configuration(format!(
                    "csv: option 'null_regex' is not a valid regex: {e}"
                ))
            })?;
            codec = codec.null_regex(re);
        }
        if let Some(value) = options.get("truncated_rows") {
            codec = codec.truncated_rows(value.as_bool().ok_or_else(|| {
                SaciError::configuration("csv: option 'truncated_rows' must be a boolean")
            })?);
        }
        Ok(Arc::new(codec))
    }
}

enum CsvReaderState {
    Unstarted(ReadInput),
    Fast(Box<arrow_csv::Reader<ReadInput>>),
    SafeLines {
        reader: BufReader<ReadInput>,
        header_pending: bool,
        eof: bool,
    },
}

struct CsvBatchReader {
    state: Option<CsvReaderState>,
    schema: Arc<Schema>,
    codec: CsvCodec,
    skip_corrupt: bool,
    corrupt: Vec<CorruptRecord>,
}

fn has_unclosed_quote(raw: &[u8], quote: u8, escape: Option<u8>) -> bool {
    let mut in_quote = false;
    let mut i = 0;
    while i < raw.len() {
        let b = raw[i];
        if let Some(esc) = escape
            && b == esc
            && (esc != quote || in_quote)
        {
            i += 2;
            continue;
        }
        if b == quote {
            in_quote = !in_quote;
        }
        i += 1;
    }
    in_quote
}

impl CsvBatchReader {
    fn decode_csv_bytes(&self, bytes: &[u8]) -> Result<Option<RecordBatch>, SaciError> {
        let mut decoder = self
            .codec
            .reader_builder(Arc::clone(&self.schema), false)
            .build_decoder();
        let mut rem = bytes;
        while !rem.is_empty() {
            let read = decoder
                .decode(rem)
                .map_err(|e| SaciError::generic(format!("csv: decode: {e}")))?;
            if read == 0 {
                return Err(SaciError::generic("csv: incomplete CSV record"));
            }
            rem = &rem[read..];
        }
        decoder
            .flush()
            .map_err(|e| SaciError::generic(format!("csv: flush: {e}")))
    }

    fn next_safe_batch(
        &mut self,
        reader: &mut BufReader<ReadInput>,
        header_pending: &mut bool,
        eof: &mut bool,
    ) -> Result<Option<RecordBatch>, SaciError> {
        if *eof {
            return Ok(None);
        }
        while *header_pending {
            let mut hdr = Vec::new();
            let n = reader
                .read_until(b'\n', &mut hdr)
                .map_err(|e| SaciError::generic(format!("csv: read error: {e}")))?;
            if n == 0 {
                *eof = true;
                return Ok(None);
            }
            while matches!(hdr.last(), Some(b'\n' | b'\r')) {
                hdr.pop();
            }
            if hdr.is_empty() || self.codec.comment.is_some_and(|c| hdr.first() == Some(&c)) {
                continue;
            }
            *header_pending = false;
        }
        let mut valid_batches = Vec::new();
        let mut collected_rows = 0usize;
        while collected_rows < 1024 && !*eof {
            let mut lines: Vec<Vec<u8>> = Vec::with_capacity(64);
            let mut joined = Vec::new();
            for _ in 0..64 {
                let mut raw = Vec::new();
                loop {
                    let prev_len = raw.len();
                    let n = reader
                        .read_until(b'\n', &mut raw)
                        .map_err(|e| SaciError::generic(format!("csv: read error: {e}")))?;
                    if n == 0 {
                        *eof = true;
                        break;
                    }
                    if prev_len == 0 && self.codec.comment.is_some_and(|c| raw.first() == Some(&c))
                    {
                        break;
                    }
                    // Keep reading across embedded newlines while inside an
                    // unclosed quoted CSV field so multiline quoted records stay whole.
                    if !has_unclosed_quote(&raw, self.codec.quote, self.codec.escape)
                        || raw.len() == prev_len
                    {
                        break;
                    }
                }
                if raw.is_empty() && *eof {
                    break;
                }
                while matches!(raw.last(), Some(b'\n' | b'\r')) {
                    raw.pop();
                }
                if raw.is_empty() || self.codec.comment.is_some_and(|c| raw.first() == Some(&c)) {
                    continue;
                }
                joined.extend_from_slice(&raw);
                joined.push(b'\n');
                lines.push(raw);
            }
            if lines.is_empty() {
                break;
            }
            if let Ok(maybe_batch) = self.decode_csv_bytes(&joined) {
                if let Some(batch) = maybe_batch
                    && batch.num_rows() > 0
                {
                    collected_rows += batch.num_rows();
                    valid_batches.push(batch);
                }
            } else {
                for line in lines {
                    let mut one = Vec::with_capacity(line.len() + 1);
                    one.extend_from_slice(&line);
                    one.push(b'\n');
                    match self.decode_csv_bytes(&one) {
                        Ok(Some(batch)) if batch.num_rows() > 0 => {
                            collected_rows += batch.num_rows();
                            valid_batches.push(batch);
                        }
                        Ok(_) => {}
                        Err(e) => {
                            self.corrupt.push(CorruptRecord {
                                format: "csv",
                                payload: line,
                                error: e.to_string(),
                            });
                        }
                    }
                }
            }
        }

        if valid_batches.is_empty() {
            Ok(None)
        } else if valid_batches.len() == 1 {
            Ok(valid_batches.pop())
        } else {
            let merged = concat_batches(&self.schema, &valid_batches)
                .map_err(|e| SaciError::generic(format!("csv: concatenating batches: {e}")))?;
            Ok(Some(merged))
        }
    }
}

impl BatchReader for CsvBatchReader {
    fn schema(&self) -> Arc<Schema> {
        Arc::clone(&self.schema)
    }

    fn set_skip_corrupt(&mut self, skip: bool) {
        self.skip_corrupt = skip;
    }

    fn drain_corrupt(&mut self) -> Vec<CorruptRecord> {
        std::mem::take(&mut self.corrupt)
    }

    fn next_batch(&mut self) -> Result<Option<RecordBatch>, SaciError> {
        if let Some(CsvReaderState::Unstarted(_)) = &self.state {
            let Some(CsvReaderState::Unstarted(input)) = self.state.take() else {
                unreachable!()
            };
            if self.skip_corrupt {
                self.state = Some(CsvReaderState::SafeLines {
                    reader: BufReader::new(input),
                    header_pending: self.codec.has_headers,
                    eof: false,
                });
            } else {
                let reader = self
                    .codec
                    .reader_builder(Arc::clone(&self.schema), self.codec.has_headers)
                    .build(input)
                    .map_err(|e| SaciError::generic(format!("csv: reader build failed: {e}")))?;
                self.state = Some(CsvReaderState::Fast(Box::new(reader)));
            }
        }

        let mut state = self.state.take();
        let res = match state.as_mut() {
            Some(CsvReaderState::Fast(reader)) => match reader.next() {
                None => Ok(None),
                Some(Ok(batch)) => Ok(Some(batch)),
                Some(Err(e)) => Err(SaciError::generic(format!("csv: read error: {e}"))),
            },
            Some(CsvReaderState::SafeLines {
                reader,
                header_pending,
                eof,
            }) => self.next_safe_batch(reader, header_pending, eof),
            _ => Ok(None),
        };
        self.state = state;
        res
    }
}

struct CsvBatchWriter {
    writer: arrow_csv::Writer<BufWriter<Box<dyn Write + Send>>>,
    /// The header line goes out with the first batch only, so a writer
    /// reopened after that would not repeat it but a restarted one would.
    has_headers: bool,
}

impl BatchWriter for CsvBatchWriter {
    fn write_batch(&mut self, batch: &RecordBatch) -> Result<(), SaciError> {
        self.writer
            .write(batch)
            .map_err(|e| SaciError::generic(format!("csv: write error: {e}")))
    }

    // `arrow_csv::Writer::write` flushes the buffer under it after every
    // batch, so `flush` keeps its default.

    /// A header line is written once per stream; without one, a CSV record
    /// does not depend on what came before it.
    fn restartable(&self) -> bool {
        !self.has_headers
    }

    fn finish(self: Box<Self>) -> Result<(), SaciError> {
        // CSV has no trailer, but the `BufWriter` this writer owns does hold
        // bytes: recover it and flush explicitly rather than leaving the last
        // block to `Drop`, which swallows the error.
        let mut buffered = self.writer.into_inner();
        buffered
            .flush()
            .map_err(|e| SaciError::generic(format!("csv: finish error: {e}")))
    }
}

/// One CSV record per payload, folded into one batch per window.
struct CsvMessageDecoder {
    decoder: arrow_csv::reader::Decoder,
    codec: CsvCodec,
    schema: Arc<Schema>,
    pending: Vec<RecordBatch>,
    skip_corrupt: bool,
    corrupt: Vec<CorruptRecord>,
}

impl CsvMessageDecoder {
    /// Take whatever the decoder holds and park it, so a window larger than
    /// the decoder's own batch size still comes back as one batch.
    fn bank(&mut self) -> Result<(), SaciError> {
        if let Some(batch) = self
            .decoder
            .flush()
            .map_err(|e| SaciError::generic(format!("csv: flush: {e}")))?
        {
            self.pending.push(batch);
        }
        Ok(())
    }
}

impl MessageDecoder for CsvMessageDecoder {
    fn set_skip_corrupt(&mut self, skip: bool) {
        self.skip_corrupt = skip;
    }

    fn drain_corrupt(&mut self) -> Vec<CorruptRecord> {
        std::mem::take(&mut self.corrupt)
    }

    fn push(&mut self, payload: &[u8]) -> Result<(), SaciError> {
        // A record is complete only once the decoder sees its terminator, and a
        // payload carries none of its own. A producer that left one on is
        // normalised here rather than turning into a blank record, which the
        // decoder would report as the wrong number of fields.
        let body = payload.strip_suffix(b"\n").unwrap_or(payload);
        let body = body.strip_suffix(b"\r").unwrap_or(body);
        if body.is_empty() {
            if self.skip_corrupt {
                self.corrupt.push(CorruptRecord {
                    format: "csv",
                    payload: payload.to_vec(),
                    error: "csv: empty payload".to_string(),
                });
                return Ok(());
            }
            return Err(SaciError::generic("csv: empty payload"));
        }
        if self.skip_corrupt {
            let decode_one = || -> Result<Option<RecordBatch>, SaciError> {
                let mut iso = self
                    .codec
                    .reader_builder(Arc::clone(&self.schema), false)
                    .build_decoder();
                for chunk in [body, b"\n".as_slice()] {
                    let mut remaining = chunk;
                    while !remaining.is_empty() {
                        let read = iso
                            .decode(remaining)
                            .map_err(|e| SaciError::generic(format!("csv: decode: {e}")))?;
                        if read == 0 {
                            return Err(SaciError::generic(
                                "csv: payload is not a complete record",
                            ));
                        }
                        remaining = &remaining[read..];
                    }
                }
                iso.flush()
                    .map_err(|e| SaciError::generic(format!("csv: flush: {e}")))
            };
            match decode_one() {
                Ok(Some(batch)) if batch.num_rows() > 0 => self.pending.push(batch),
                Ok(_) => {}
                Err(e) => self.corrupt.push(CorruptRecord {
                    format: "csv",
                    payload: payload.to_vec(),
                    error: e.to_string(),
                }),
            }
            return Ok(());
        }
        for chunk in [body, b"\n".as_slice()] {
            let mut remaining = chunk;
            while !remaining.is_empty() {
                // The decoder stops at its batch capacity and then consumes
                // nothing, so bank the full batch and keep going: one window is
                // one batch to the connector whatever the decoder's batch size
                // is.
                if self.decoder.capacity() == 0 {
                    self.bank()?;
                }
                let read = self
                    .decoder
                    .decode(remaining)
                    .map_err(|e| SaciError::generic(format!("csv: decode: {e}")))?;
                if read == 0 {
                    return Err(SaciError::generic("csv: payload is not a complete record"));
                }
                remaining = &remaining[read..];
            }
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<Option<RecordBatch>, SaciError> {
        self.bank()?;
        match self.pending.len() {
            0 => Ok(None),
            1 => Ok(self.pending.pop()),
            _ => {
                // Every banked batch was parsed against the declared schema, so
                // they all share it.
                let folded = concat_batches(&self.schema, self.pending.iter())
                    .map_err(|e| SaciError::generic(format!("csv: concatenating batches: {e}")))?;
                self.pending.clear();
                Ok(Some(folded))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Seek;
    use std::sync::Arc;

    use arrow_array::{Float64Array, Int64Array, StringArray, UInt64Array};
    use arrow_schema::{DataType, Field};
    use tempfile::NamedTempFile;

    use super::*;

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("score", DataType::Float64, false),
        ]))
    }

    fn write_csv(header: bool, rows: &[&str]) -> NamedTempFile {
        let mut f = NamedTempFile::new().expect("temp file");
        if header {
            writeln!(f, "id,score").expect("header");
        }
        for row in rows {
            writeln!(f, "{row}").expect("row");
        }
        f.flush().expect("flush");
        f
    }

    fn read_all(codec: &CsvCodec, input: impl Into<ReadInput>) -> Vec<RecordBatch> {
        let mut reader = codec
            .open_reader(input.into(), Some(schema()))
            .expect("reader opens");
        let mut batches = Vec::new();
        while let Some(batch) = reader.next_batch().expect("read") {
            batches.push(batch);
        }
        batches
    }

    #[test]
    fn a_header_row_is_skipped_when_has_headers_is_set() {
        let f = write_csv(true, &["1,1.5", "2,2.5", "3,3.5"]);
        let batches = read_all(&CsvCodec::new(), f.reopen().expect("reopen for read"));
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    }

    #[test]
    fn every_row_is_data_when_has_headers_is_clear() {
        let f = write_csv(false, &["10,0.1", "20,0.2"]);
        let batches = read_all(
            &CsvCodec::new().has_headers(false),
            f.reopen().expect("reopen for read"),
        );
        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 2);
        let scores = batch
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("float column");
        assert!((scores.value(0) - 0.1).abs() < 1e-9);
    }

    #[test]
    fn reading_without_a_declared_schema_is_a_configuration_error() {
        let f = write_csv(true, &["1,1.5"]);
        let Err(err) = CsvCodec::default().open_reader(f.reopen().expect("reopen").into(), None)
        else {
            panic!("csv cannot infer a schema");
        };
        assert_eq!(err.category(), "configuration");
        assert!(err.message().contains("'field'"), "got: {err}");
    }

    #[test]
    fn a_write_then_read_round_trip_preserves_every_row() {
        let batch = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from_iter_values(0i64..4)),
                Arc::new(Float64Array::from(vec![1.1f64, 2.2, 3.3, 4.4])),
            ],
        )
        .expect("batch");

        let codec = CsvCodec::new();
        let mut file = NamedTempFile::new().expect("temp file");
        let mut writer = codec
            .open_writer(Box::new(file.reopen().expect("reopen for write")), schema())
            .expect("writer opens");
        writer.write_batch(&batch).expect("write");
        writer.finish().expect("finish flushes");

        file.rewind().expect("rewind");
        let batches = read_all(&codec, file.reopen().expect("reopen for read"));
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 4);
    }

    #[test]
    fn the_factory_reads_has_headers_off_its_options_table() {
        let options = crate::codec::from_kdl_str("has_headers #false").expect("parse kdl");
        let codec = CsvCodecFactory.build(&options).expect("build");
        assert_eq!(codec.format(), "csv");
        assert_eq!(CsvCodecFactory.format_name(), "csv");

        // A no-header write emits no name row, so the round trip through a
        // has_headers=#true read would lose the first record.
        let f = write_csv(false, &["7,0.7"]);
        let mut reader = codec
            .open_reader(f.reopen().expect("reopen").into(), Some(schema()))
            .expect("reader opens");
        let batch = reader.next_batch().expect("read").expect("one batch");
        assert_eq!(batch.num_rows(), 1);
    }

    #[test]
    fn a_non_boolean_has_headers_is_a_configuration_error() {
        let options = crate::codec::from_kdl_str("has_headers \"yes\"").expect("parse kdl");
        let Err(err) = CsvCodecFactory.build(&options) else {
            panic!("has_headers must be a boolean");
        };
        assert_eq!(err.category(), "configuration");
        assert!(err.message().contains("has_headers"), "got: {err}");
    }

    #[test]
    fn an_option_the_format_does_not_read_is_a_configuration_error() {
        let options = crate::codec::from_kdl_str("has_header #false").expect("parse kdl");
        let Err(err) = CsvCodecFactory.build(&options) else {
            panic!("a misspelled option must not be dropped");
        };
        assert_eq!(err.category(), "configuration");
        assert_eq!(err.message(), "csv: unknown option 'has_header'");
    }

    #[test]
    fn the_media_type_is_text_csv() {
        assert_eq!(CsvCodec::new().media_type(), Some("text/csv"));
    }

    #[test]
    fn an_in_memory_document_reads_the_same_batches_as_a_file() {
        let f = write_csv(true, &["1,1.5", "2,2.5", "3,3.5"]);
        let bytes = std::fs::read(f.path()).expect("read back");
        let codec = CsvCodec::new();

        let from_file = read_all(&codec, f.reopen().expect("reopen"));
        let from_memory = read_all(&codec, bytes);

        assert_eq!(
            from_file.iter().map(RecordBatch::num_rows).sum::<usize>(),
            3
        );
        assert_eq!(from_file, from_memory);
    }

    fn decode_window(
        codec: &CsvCodec,
        declared: Arc<Schema>,
        payloads: &[Vec<u8>],
    ) -> Option<RecordBatch> {
        let mut decoder = codec.open_message_decoder(declared).expect("decoder opens");
        for payload in payloads {
            decoder.push(payload).expect("push");
        }
        decoder.flush().expect("flush")
    }

    #[test]
    fn the_message_shape_is_one_payload_per_row() {
        assert_eq!(
            CsvCodec::default().message_shape(),
            Some(MessageShape::PerRow)
        );
    }

    #[test]
    fn encoding_emits_one_payload_per_row_carrying_no_header_and_no_terminator() {
        let batch = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from(vec![1i64, 2])),
                Arc::new(Float64Array::from(vec![1.5f64, 2.5])),
            ],
        )
        .expect("batch");
        // `has_headers` is set, and the message surface still emits none.
        let payloads = CsvCodec::new().encode_messages(&batch).expect("encode");
        assert_eq!(payloads, vec![b"1,1.5".to_vec(), b"2,2.5".to_vec()]);
    }

    #[test]
    fn a_payloads_first_row_is_data_even_when_has_headers_is_set() {
        let decoded =
            decode_window(&CsvCodec::new(), schema(), &[b"9,0.5".to_vec()]).expect("one batch");
        assert_eq!(decoded.num_rows(), 1);
        assert_eq!(
            decoded
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int column")
                .value(0),
            9
        );
    }

    #[test]
    fn a_message_round_trip_preserves_every_row_and_column_type() {
        let declared = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("label", DataType::Utf8, false),
            Field::new("total", DataType::Float64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&declared),
            vec![
                Arc::new(Int64Array::from(vec![1i64, 2, 3])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
                Arc::new(Float64Array::from(vec![3.0f64, 5.0, 7.5])),
            ],
        )
        .expect("batch");

        let codec = CsvCodec::default();
        let payloads = codec.encode_messages(&batch).expect("encode");
        assert_eq!(payloads.len(), batch.num_rows());
        let decoded = decode_window(&codec, Arc::clone(&declared), &payloads).expect("one batch");
        assert_eq!(decoded, batch);
    }

    #[test]
    fn an_unsigned_column_survives_the_message_round_trip_unwidened() {
        let declared = Arc::new(Schema::new(vec![Field::new(
            "seq",
            DataType::UInt64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&declared),
            vec![Arc::new(UInt64Array::from(vec![
                1u64,
                2,
                u64::from(u32::MAX) + 7,
            ]))],
        )
        .expect("batch");

        let codec = CsvCodec::default();
        let payloads = codec.encode_messages(&batch).expect("encode");
        let decoded = decode_window(&codec, Arc::clone(&declared), &payloads).expect("one batch");
        assert_eq!(decoded.schema_ref().field(0).data_type(), &DataType::UInt64);
        assert_eq!(decoded, batch);
    }

    #[test]
    fn an_empty_string_comes_back_null_because_csv_writes_both_as_nothing() {
        let declared = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("label", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&declared),
            vec![
                Arc::new(Int64Array::from(vec![1i64])),
                Arc::new(StringArray::from(vec![Some("")])),
            ],
        )
        .expect("batch");

        let codec = CsvCodec::default();
        let payloads = codec.encode_messages(&batch).expect("encode");
        assert_eq!(payloads, vec![b"1,".to_vec()]);
        let decoded = decode_window(&codec, Arc::clone(&declared), &payloads).expect("one batch");
        assert_eq!(
            decoded.column(1).logical_null_count(),
            1,
            "an empty CSV field is a null, whatever was written"
        );
    }

    #[test]
    fn a_payload_carrying_no_record_at_all_is_refused() {
        let mut decoder = CsvCodec::default()
            .open_message_decoder(schema())
            .expect("decoder opens");
        let Err(err) = decoder.push(b"") else {
            panic!("an empty payload carries no record");
        };
        assert!(err.message().contains("empty payload"), "got: {err}");
    }

    #[test]
    fn a_payload_carrying_its_own_terminator_decodes_to_one_row() {
        let decoded = decode_window(&CsvCodec::default(), schema(), &[b"4,0.25\r\n".to_vec()])
            .expect("one batch");
        assert_eq!(decoded.num_rows(), 1);
    }

    #[test]
    fn a_quoted_newline_stays_inside_one_payload() {
        let declared = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("label", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&declared),
            vec![
                Arc::new(Int64Array::from(vec![1i64])),
                Arc::new(StringArray::from(vec!["two\nlines"])),
            ],
        )
        .expect("batch");

        let codec = CsvCodec::default();
        let payloads = codec.encode_messages(&batch).expect("encode");
        assert_eq!(payloads.len(), 1);
        let decoded = decode_window(&codec, declared, &payloads).expect("one batch");
        assert_eq!(decoded, batch);
    }

    #[test]
    fn a_window_wider_than_the_decoders_batch_size_folds_into_one_batch() {
        let declared = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        // The decoder's default batch size is 1024, so this window spans two of
        // its internal batches.
        let payloads: Vec<Vec<u8>> = (0i64..1030).map(|i| i.to_string().into_bytes()).collect();
        let decoded = decode_window(&CsvCodec::default(), declared, &payloads).expect("one batch");
        assert_eq!(decoded.num_rows(), 1030);
        let ids = decoded
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("int column");
        assert_eq!(ids.value(0), 0);
        assert_eq!(ids.value(1029), 1029);
    }

    #[test]
    fn skip_corrupt_isolates_malformed_csv_lines_and_messages() {
        let f = write_csv(true, &["1,1.5", "bad_int,2.5", "2", "3,3.5"]);
        let mut reader = CsvCodec::new()
            .open_reader(f.reopen().expect("reopen").into(), Some(schema()))
            .expect("reader opens");
        reader.set_skip_corrupt(true);

        let mut rows = 0usize;
        while let Some(batch) = reader.next_batch().expect("read continues") {
            rows += batch.num_rows();
        }
        assert_eq!(rows, 2);
        let corrupt = reader.drain_corrupt();
        assert_eq!(corrupt.len(), 2);
        assert_eq!(corrupt[0].format, "csv");
        assert_eq!(corrupt[0].payload, b"bad_int,2.5");

        let mut decoder = CsvCodec::new()
            .open_message_decoder(schema())
            .expect("decoder");
        decoder.set_skip_corrupt(true);
        decoder.push(b"10,1.0").expect("ok");
        decoder.push(b"bad_row").expect("isolated");
        decoder.push(b"20,2.0").expect("ok");
        let batch = decoder.flush().expect("flush").expect("2 valid rows");
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(decoder.drain_corrupt().len(), 1);
    }

    #[test]
    fn csv_batch_reader_preserves_multiline_quoted_fields_under_skip_corrupt() {
        let declared = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("note", DataType::Utf8, false),
        ]));
        let f = write_csv(
            true,
            &["1,\"line one\nline two\"", "bad_int,\"oops\"", "2,\"ok\""],
        );
        let mut reader = CsvCodec::new()
            .open_reader(
                f.reopen().expect("reopen").into(),
                Some(Arc::clone(&declared)),
            )
            .expect("reader opens");
        reader.set_skip_corrupt(true);

        let mut batches = Vec::new();
        while let Some(b) = reader.next_batch().expect("read succeeds") {
            batches.push(b);
        }
        let merged = concat_batches(&declared, &batches).expect("concat");
        assert_eq!(merged.num_rows(), 2);
        let notes = merged
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(notes.value(0), "line one\nline two");
        assert_eq!(notes.value(1), "ok");
        assert_eq!(reader.drain_corrupt().len(), 1);
    }

    #[test]
    fn custom_delimiter_quote_escape_comment_and_null_value_round_trip() {
        let declared = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("note", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&declared),
            vec![
                Arc::new(Int64Array::from(vec![1i64, 2])),
                Arc::new(StringArray::from(vec![Some("hello|world"), None])),
            ],
        )
        .expect("batch");

        // Pipe-delimited with single-quote, backslash escape, comment, and \N null
        let opts = crate::codec::from_kdl_str(
            "delimiter \"|\"\nquote \"'\"\nescape \"\\\\\"\ncomment \"#\"\nnull_value \"\\\\N\"",
        )
        .expect("kdl");
        let codec = CsvCodecFactory.build(&opts).expect("build");

        let file = NamedTempFile::new().expect("temp file");
        {
            let mut writer = codec
                .open_writer(
                    Box::new(file.reopen().expect("reopen for write")),
                    Arc::clone(&declared),
                )
                .expect("writer");
            writer.write_batch(&batch).expect("write");
            writer.finish().expect("finish");
        }
        let text = std::fs::read_to_string(file.path()).expect("read utf8");
        assert!(text.contains("id|note\n"), "got: {text}");
        assert!(text.contains("2|\\N\n"), "got: {text}");

        // Prepend a comment line:
        let with_comment = format!("# ignored comment\n{text}");
        let mut reader = codec
            .open_reader(
                with_comment.into_bytes().into(),
                Some(Arc::clone(&declared)),
            )
            .expect("reader");
        let read_back = reader.next_batch().expect("read").expect("batch");
        assert_eq!(read_back, batch);

        // Message surface preserves custom delimiter & null_value
        let payloads = codec.encode_messages(&batch).expect("encode messages");
        assert_eq!(payloads[1], b"2|\\N");
        let mut decoder = codec
            .open_message_decoder(Arc::clone(&declared))
            .expect("decoder");
        for p in &payloads {
            decoder.push(p).expect("push");
        }
        let decoded = decoder.flush().expect("flush").expect("batch");
        assert_eq!(decoded, batch);
    }

    #[test]
    fn tsv_delimiter_alias_sets_tab_and_tsv_media_type() {
        let opts = crate::codec::from_kdl_str("delimiter \"\\t\"").expect("kdl");
        let codec = CsvCodecFactory.build(&opts).expect("build");
        assert_eq!(codec.media_type(), Some("text/tab-separated-values"));

        let opts2 = crate::codec::from_kdl_str("delimiter \"tab\"").expect("kdl");
        let codec2 = CsvCodecFactory.build(&opts2).expect("build");
        assert_eq!(codec2.media_type(), Some("text/tab-separated-values"));
    }

    #[test]
    fn null_regex_and_truncated_rows_decode_partial_and_sentinel_values() {
        let declared = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("score", DataType::Float64, true),
        ]));
        let opts = crate::codec::from_kdl_str("null_regex \"^(|N/A|NULL)$\"\ntruncated_rows #true")
            .expect("kdl");
        let codec = CsvCodecFactory.build(&opts).expect("build");
        let data = b"id,score\n1,N/A\n2\n3,4.5\n".to_vec();
        let mut reader = codec
            .open_reader(data.into(), Some(declared))
            .expect("reader");
        let batch = reader.next_batch().expect("read").expect("batch");
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(batch.column(1).null_count(), 2);
    }

    #[test]
    fn safelines_skips_leading_comments_and_handles_escaped_quotes() {
        let declared = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("note", DataType::Utf8, false),
        ]));
        let raw = concat!(
            "# file header comment\n",
            "id,note\n",
            "# inline comment\n",
            "1,\"hello \\\"quoted\\\"\nworld\"\n",
            "not_an_int,\"bad\"\n",
            "2,\"clean\"\n",
        );
        let mut reader = CsvCodec::new()
            .escape(b'\\')
            .comment(b'#')
            .open_reader(raw.as_bytes().to_vec().into(), Some(Arc::clone(&declared)))
            .expect("reader");
        reader.set_skip_corrupt(true);

        let mut batches = Vec::new();
        while let Some(b) = reader.next_batch().expect("next") {
            batches.push(b);
        }
        let merged = concat_batches(&declared, &batches).expect("concat");
        assert_eq!(merged.num_rows(), 2);
        let notes = merged
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(notes.value(0), "hello \"quoted\"\nworld");
        assert_eq!(notes.value(1), "clean");
        assert_eq!(reader.drain_corrupt().len(), 1);
    }
}
