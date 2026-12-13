//! [`NdjsonCodec`]: the `ndjson` format, both surfaces.

use std::io::{BufRead, BufReader, BufWriter, Cursor, Seek, Write};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_json::ReaderBuilder;
use arrow_json::writer::LineDelimitedWriter;
use arrow_schema::Schema;
use arrow_select::concat::concat_batches;

use crate::codec::registry::reject_unknown_options;
use crate::codec::{
    BatchReader, BatchWriter, Codec, CodecFactory, ConfigValue, CorruptRecord, MessageDecoder,
    MessageShape, ReadInput,
};
use crate::error::SaciError;

/// Records inspected when inferring a schema, unless `infer_max` says
/// otherwise.
const DEFAULT_INFER_MAX: usize = 1024;

/// The `ndjson` byte format: one JSON object per line.
pub struct NdjsonCodec {
    infer_max: usize,
}

impl NdjsonCodec {
    /// Build the format, inspecting 1024 records when it has to infer a schema.
    pub fn new() -> Self {
        Self {
            infer_max: DEFAULT_INFER_MAX,
        }
    }

    /// Set how many records are inspected when a schema has to be inferred
    /// (default 1024).
    pub fn infer_max(mut self, infer_max: usize) -> Self {
        self.infer_max = infer_max;
        self
    }
}

impl Default for NdjsonCodec {
    fn default() -> Self {
        Self::new()
    }
}

impl Codec for NdjsonCodec {
    fn format(&self) -> &'static str {
        "ndjson"
    }

    fn open_reader(
        &self,
        input: ReadInput,
        declared: Option<Arc<Schema>>,
    ) -> Result<Box<dyn BatchReader>, SaciError> {
        let mut buffered = BufReader::new(input);
        let schema = match declared {
            Some(schema) => schema,
            // Seeks back to the start itself, so the reader below still sees
            // the whole file.
            None => match arrow_json::reader::infer_json_schema_from_seekable(
                &mut buffered,
                Some(self.infer_max),
            ) {
                Ok((inferred, _records)) => Arc::new(inferred),
                Err(err) => {
                    let inferred =
                        infer_schema_tolerating_corrupt_lines(&mut buffered, self.infer_max)
                            .map_err(|_| {
                                SaciError::generic(format!(
                                    "ndjson: schema inference failed: {err}"
                                ))
                            })?;
                    Arc::new(inferred)
                }
            },
        };

        Ok(Box::new(NdjsonBatchReader {
            state: Some(NdjsonReaderState::Unstarted(buffered)),
            schema,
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
        Ok(Box::new(NdjsonBatchWriter {
            writer: LineDelimitedWriter::new(BufWriter::new(output)),
        }))
    }

    fn open_message_decoder(
        &self,
        schema: Arc<Schema>,
    ) -> Result<Box<dyn MessageDecoder>, SaciError> {
        let decoder = ReaderBuilder::new(Arc::clone(&schema))
            .build_decoder()
            .map_err(|e| SaciError::generic(format!("ndjson: decoder build failed: {e}")))?;
        Ok(Box::new(NdjsonMessageDecoder {
            decoder,
            schema,
            pending: Vec::new(),
            skip_corrupt: false,
            corrupt: Vec::new(),
        }))
    }

    fn encode_messages(&self, batch: &RecordBatch) -> Result<Vec<Vec<u8>>, SaciError> {
        let mut writer = LineDelimitedWriter::new(Vec::new());
        writer
            .write(batch)
            .map_err(|e| SaciError::generic(format!("ndjson: encode error: {e}")))?;
        writer
            .finish()
            .map_err(|e| SaciError::generic(format!("ndjson: encode error: {e}")))?;
        Ok(writer
            .into_inner()
            .split(|&b| b == b'\n')
            .filter(|line| !line.is_empty())
            .map(<[u8]>::to_vec)
            .collect())
    }

    fn message_shape(&self) -> Option<MessageShape> {
        Some(MessageShape::PerRow)
    }

    fn media_type(&self) -> Option<&'static str> {
        Some("application/x-ndjson")
    }
}

/// Factory for [`NdjsonCodec`].
///
/// `config`:
/// - `infer_max` (integer, optional, default `1024`): records inspected when
///   no schema is declared, written `config infer_max=4096`.
pub struct NdjsonCodecFactory;

impl CodecFactory for NdjsonCodecFactory {
    fn format_name(&self) -> &'static str {
        "ndjson"
    }

    fn build(&self, options: &ConfigValue) -> Result<Arc<dyn Codec>, SaciError> {
        reject_unknown_options("ndjson", options, &["infer_max"])?;
        let mut codec = NdjsonCodec::new();
        if let Some(value) = options.get("infer_max") {
            let raw = value.as_i64().ok_or_else(|| {
                SaciError::configuration("ndjson: option 'infer_max' must be an integer")
            })?;
            if raw < 1 {
                return Err(SaciError::configuration(
                    "ndjson: option 'infer_max' must be at least 1",
                ));
            }
            codec = codec.infer_max(raw as usize);
        }
        Ok(Arc::new(codec))
    }
}

enum NdjsonReaderState {
    Unstarted(BufReader<ReadInput>),
    Fast(arrow_json::Reader<BufReader<ReadInput>>),
    SafeLines {
        reader: BufReader<ReadInput>,
        eof: bool,
    },
}

struct NdjsonBatchReader {
    state: Option<NdjsonReaderState>,
    schema: Arc<Schema>,
    skip_corrupt: bool,
    corrupt: Vec<CorruptRecord>,
}

impl NdjsonBatchReader {
    fn decode_ndjson_bytes(&self, bytes: &[u8]) -> Result<Option<RecordBatch>, SaciError> {
        let mut decoder = ReaderBuilder::new(Arc::clone(&self.schema))
            .build_decoder()
            .map_err(|e| SaciError::generic(format!("ndjson: decoder build failed: {e}")))?;
        let mut rem = bytes;
        while !rem.is_empty() {
            let read = decoder
                .decode(rem)
                .map_err(|e| SaciError::generic(format!("ndjson: decode: {e}")))?;
            if read == 0 {
                return Err(SaciError::generic("ndjson: incomplete JSON record"));
            }
            rem = &rem[read..];
        }
        decoder
            .flush()
            .map_err(|e| SaciError::generic(format!("ndjson: flush: {e}")))
    }

    fn next_safe_batch(
        &mut self,
        reader: &mut BufReader<ReadInput>,
        eof: &mut bool,
    ) -> Result<Option<RecordBatch>, SaciError> {
        if *eof {
            return Ok(None);
        }
        let mut valid_batches = Vec::new();
        let mut collected_rows = 0usize;
        while collected_rows < 1024 && !*eof {
            let mut lines: Vec<Vec<u8>> = Vec::with_capacity(64);
            let mut joined = Vec::new();
            for _ in 0..64 {
                let mut raw = Vec::new();
                let n = reader
                    .read_until(b'\n', &mut raw)
                    .map_err(|e| SaciError::generic(format!("ndjson: read error: {e}")))?;
                if n == 0 {
                    *eof = true;
                    break;
                }
                while matches!(raw.last(), Some(b'\n' | b'\r')) {
                    raw.pop();
                }
                if raw.iter().all(u8::is_ascii_whitespace) {
                    continue;
                }
                joined.extend_from_slice(&raw);
                joined.push(b'\n');
                lines.push(raw);
            }
            if lines.is_empty() {
                break;
            }
            if let Ok(maybe_batch) = self.decode_ndjson_bytes(&joined) {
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
                    match self.decode_ndjson_bytes(&one) {
                        Ok(Some(batch)) if batch.num_rows() > 0 => {
                            collected_rows += batch.num_rows();
                            valid_batches.push(batch);
                        }
                        Ok(_) => {}
                        Err(e) => {
                            self.corrupt.push(CorruptRecord {
                                format: "ndjson",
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
                .map_err(|e| SaciError::generic(format!("ndjson: concatenating batches: {e}")))?;
            Ok(Some(merged))
        }
    }
}

impl BatchReader for NdjsonBatchReader {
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
        if let Some(NdjsonReaderState::Unstarted(_)) = &self.state {
            let Some(NdjsonReaderState::Unstarted(buf)) = self.state.take() else {
                unreachable!()
            };
            if self.skip_corrupt {
                self.state = Some(NdjsonReaderState::SafeLines {
                    reader: buf,
                    eof: false,
                });
            } else {
                let reader = ReaderBuilder::new(Arc::clone(&self.schema))
                    .build(buf)
                    .map_err(|e| SaciError::generic(format!("ndjson: reader build failed: {e}")))?;
                self.state = Some(NdjsonReaderState::Fast(reader));
            }
        }

        let mut state = self.state.take();
        let res = match state.as_mut() {
            Some(NdjsonReaderState::Fast(reader)) => match reader.next() {
                None => Ok(None),
                Some(Ok(batch)) => Ok(Some(batch)),
                Some(Err(e)) => Err(SaciError::generic(format!("ndjson: read error: {e}"))),
            },
            Some(NdjsonReaderState::SafeLines { reader, eof }) => self.next_safe_batch(reader, eof),
            _ => Ok(None),
        };
        self.state = state;
        res
    }
}

struct NdjsonBatchWriter {
    writer: LineDelimitedWriter<BufWriter<Box<dyn Write + Send>>>,
}

impl BatchWriter for NdjsonBatchWriter {
    fn write_batch(&mut self, batch: &RecordBatch) -> Result<(), SaciError> {
        self.writer
            .write(batch)
            .map_err(|e| SaciError::generic(format!("ndjson: write error: {e}")))
    }

    fn flush(&mut self) -> Result<(), SaciError> {
        self.writer
            .get_mut()
            .flush()
            .map_err(|e| SaciError::generic(format!("ndjson: flush error: {e}")))
    }

    /// Every line stands alone, so a new writer continues the file.
    fn restartable(&self) -> bool {
        true
    }

    fn finish(mut self: Box<Self>) -> Result<(), SaciError> {
        self.writer
            .finish()
            .map_err(|e| SaciError::generic(format!("ndjson: finish error: {e}")))?;
        let mut buffered = self.writer.into_inner();
        buffered
            .flush()
            .map_err(|e| SaciError::generic(format!("ndjson: finish error: {e}")))
    }
}

struct NdjsonMessageDecoder {
    decoder: arrow_json::reader::Decoder,
    schema: Arc<Schema>,
    pending: Vec<RecordBatch>,
    skip_corrupt: bool,
    corrupt: Vec<CorruptRecord>,
}

impl MessageDecoder for NdjsonMessageDecoder {
    fn set_skip_corrupt(&mut self, skip: bool) {
        self.skip_corrupt = skip;
    }

    fn drain_corrupt(&mut self) -> Vec<CorruptRecord> {
        std::mem::take(&mut self.corrupt)
    }

    fn push(&mut self, payload: &[u8]) -> Result<(), SaciError> {
        if self.skip_corrupt {
            let decode_one = || -> Result<Option<RecordBatch>, SaciError> {
                let mut iso = ReaderBuilder::new(Arc::clone(&self.schema))
                    .build_decoder()
                    .map_err(|e| {
                        SaciError::generic(format!("ndjson: decoder build failed: {e}"))
                    })?;
                for chunk in [payload, b"\n".as_slice()] {
                    let mut remaining = chunk;
                    while !remaining.is_empty() {
                        let read = iso
                            .decode(remaining)
                            .map_err(|e| SaciError::generic(format!("ndjson: decode: {e}")))?;
                        if read == 0 {
                            break;
                        }
                        remaining = &remaining[read..];
                    }
                }
                iso.flush()
                    .map_err(|e| SaciError::generic(format!("ndjson: flush: {e}")))
            };
            match decode_one() {
                Ok(Some(batch)) if batch.num_rows() > 0 => self.pending.push(batch),
                Ok(_) => {}
                Err(e) => self.corrupt.push(CorruptRecord {
                    format: "ndjson",
                    payload: payload.to_vec(),
                    error: e.to_string(),
                }),
            }
            return Ok(());
        }

        // The decoder consumes whole records, so each payload is followed by the
        // newline that terminates its object. `decode` returns the bytes it
        // took, which is why this loops rather than asserting one call is
        // enough. It takes nothing once it holds a full batch of rows, so that
        // batch moves to `pending` and the same bytes are offered again.
        for chunk in [payload, b"\n".as_slice()] {
            let mut remaining = chunk;
            while !remaining.is_empty() {
                let mut read = self.decode_some(remaining)?;
                if read == 0 {
                    self.flush_decoder()?;
                    read = self.decode_some(remaining)?;
                    if read == 0 {
                        return Err(SaciError::generic("ndjson: decoder accepted no bytes"));
                    }
                }
                remaining = &remaining[read..];
            }
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<Option<RecordBatch>, SaciError> {
        self.flush_decoder()?;
        match self.pending.len() {
            0 => Ok(None),
            1 => Ok(self.pending.pop()),
            _ => {
                let folded = concat_batches(&self.schema, &self.pending).map_err(|e| {
                    SaciError::generic(format!("ndjson: concatenating batches: {e}"))
                })?;
                self.pending.clear();
                Ok(Some(folded))
            }
        }
    }
}

impl NdjsonMessageDecoder {
    fn decode_some(&mut self, bytes: &[u8]) -> Result<usize, SaciError> {
        self.decoder
            .decode(bytes)
            .map_err(|e| SaciError::generic(format!("ndjson: decode: {e}")))
    }

    /// Moves the rows the decoder holds into `pending`.
    fn flush_decoder(&mut self) -> Result<(), SaciError> {
        if let Some(batch) = self
            .decoder
            .flush()
            .map_err(|e| SaciError::generic(format!("ndjson: flush: {e}")))?
        {
            self.pending.push(batch);
        }
        Ok(())
    }
}

fn infer_schema_tolerating_corrupt_lines<R: BufRead + Seek>(
    buffered: &mut R,
    infer_max: usize,
) -> Result<Schema, SaciError> {
    buffered
        .rewind()
        .map_err(|e| SaciError::generic(format!("ndjson: rewind failed: {e}")))?;

    let mut valid_sample = String::new();
    let mut valid_count = 0usize;
    let mut line = String::new();
    while valid_count < infer_max {
        line.clear();
        let n = buffered
            .read_line(&mut line)
            .map_err(|e| SaciError::generic(format!("ndjson: scan failed: {e}")))?;
        if n == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Ok(serde_json::Value::Object(_)) = serde_json::from_str::<serde_json::Value>(trimmed)
        {
            valid_sample.push_str(trimmed);
            valid_sample.push('\n');
            valid_count += 1;
        }
    }

    buffered
        .rewind()
        .map_err(|e| SaciError::generic(format!("ndjson: rewind failed: {e}")))?;

    if valid_count == 0 {
        return Err(SaciError::generic(
            "ndjson: schema inference found no valid JSON object records",
        ));
    }
    let mut cursor = Cursor::new(valid_sample.into_bytes());
    let (schema, _) =
        arrow_json::reader::infer_json_schema_from_seekable(&mut cursor, Some(infer_max))
            .map_err(|e| SaciError::generic(format!("ndjson: schema inference failed: {e}")))?;
    Ok(schema)
}

#[cfg(test)]
mod tests {
    use arrow_array::{Int32Array, Int64Array};
    use arrow_schema::{DataType, Field};
    use tempfile::NamedTempFile;

    use super::*;

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("val", DataType::Float64, false),
        ]))
    }

    fn write_ndjson(lines: &[&str]) -> NamedTempFile {
        let mut f = NamedTempFile::new().expect("temp file");
        for line in lines {
            writeln!(f, "{line}").expect("line");
        }
        f.flush().expect("flush");
        f
    }

    fn read_all(
        codec: &NdjsonCodec,
        input: impl Into<ReadInput>,
        declared: Option<Arc<Schema>>,
    ) -> (Arc<Schema>, Vec<RecordBatch>) {
        let mut reader = codec
            .open_reader(input.into(), declared)
            .expect("reader opens");
        let schema = reader.schema();
        let mut batches = Vec::new();
        while let Some(batch) = reader.next_batch().expect("read") {
            batches.push(batch);
        }
        (schema, batches)
    }

    #[test]
    fn a_declared_schema_governs_the_read() {
        let f = write_ndjson(&[
            r#"{"id":1,"val":1.5}"#,
            r#"{"id":2,"val":2.5}"#,
            r#"{"id":3,"val":3.5}"#,
        ]);
        let (read_schema, batches) = read_all(
            &NdjsonCodec::default(),
            f.reopen().expect("reopen"),
            Some(schema()),
        );
        assert_eq!(read_schema.fields().len(), 2);
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    }

    #[test]
    fn an_absent_schema_is_inferred_from_the_first_records() {
        let f = write_ndjson(&[r#"{"x":10}"#, r#"{"x":20}"#]);
        let (read_schema, batches) =
            read_all(&NdjsonCodec::default(), f.reopen().expect("reopen"), None);
        assert_eq!(read_schema.fields().len(), 1);
        assert_eq!(read_schema.field(0).name(), "x");
        // Inference rewinds, so no record is consumed by it.
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    }

    #[test]
    fn a_write_then_read_round_trip_preserves_every_value() {
        let one_column = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&one_column),
            vec![Arc::new(Int32Array::from_iter_values(0i32..5))],
        )
        .expect("batch");

        let codec = NdjsonCodec::default();
        let file = NamedTempFile::new().expect("temp file");
        let writer = codec
            .open_writer(
                Box::new(file.reopen().expect("reopen for write")),
                Arc::clone(&one_column),
            )
            .expect("writer opens");
        let mut writer = writer;
        writer.write_batch(&batch).expect("write");
        writer.finish().expect("finish");

        let (_, batches) = read_all(
            &codec,
            file.reopen().expect("reopen for read"),
            Some(Arc::clone(&one_column)),
        );
        let read = &batches[0];
        let column = read
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("int column");
        assert_eq!(read.num_rows(), 5);
        for i in 0i32..5 {
            assert_eq!(column.value(i as usize), i);
        }
    }

    #[test]
    fn a_window_of_messages_decodes_into_one_batch() {
        let one_column = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let codec = NdjsonCodec::default();
        let mut decoder = codec
            .open_message_decoder(Arc::clone(&one_column))
            .expect("decoder opens");

        decoder.push(br#"{"a":42}"#).expect("first message");
        decoder.push(br#"{"a":99}"#).expect("second message");
        let batch = decoder.flush().expect("flush").expect("two rows");

        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("int column");
        assert_eq!(column.value(0), 42);
        assert_eq!(column.value(1), 99);

        // `flush` resets, so the decoder serves the next window too.
        assert!(decoder.flush().expect("second flush").is_none());
    }

    #[test]
    fn a_window_wider_than_the_decoders_batch_size_folds_into_one_batch() {
        let one_column = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let mut decoder = NdjsonCodec::default()
            .open_message_decoder(one_column)
            .expect("decoder opens");
        for i in 0..2500 {
            decoder
                .push(format!(r#"{{"a":{i}}}"#).as_bytes())
                .expect("message");
        }
        let batch = decoder.flush().expect("flush").expect("rows");
        assert_eq!(batch.num_rows(), 2500);
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("int column");
        assert_eq!(column.value(2499), 2499);
    }

    #[test]
    fn a_malformed_payload_is_reported_by_push() {
        let one_column = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let mut decoder = NdjsonCodec::default()
            .open_message_decoder(one_column)
            .expect("decoder opens");
        // A syntax error surfaces where it is fed. A merely truncated object
        // does not: the decoder is a streaming one, and an unfinished record is
        // indistinguishable from a record whose rest has not arrived yet.
        let Err(err) = decoder.push(b"}{") else {
            panic!("a payload that is not JSON must be rejected");
        };
        assert!(err.message().contains("ndjson: decode"), "got: {err}");
    }

    #[test]
    fn encoding_emits_one_message_per_row() {
        let one_column = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            one_column,
            vec![Arc::new(Int64Array::from(vec![1i64, 2, 3]))],
        )
        .expect("batch");

        let codec = NdjsonCodec::default();
        assert_eq!(codec.message_shape(), Some(MessageShape::PerRow));
        let payloads = codec.encode_messages(&batch).expect("encode");
        assert_eq!(payloads.len(), 3);
        assert_eq!(payloads[0], br#"{"a":1}"#);
        assert!(
            payloads.iter().all(|p| !p.contains(&b'\n')),
            "a payload must not carry its line terminator"
        );
    }

    #[test]
    fn the_factory_reads_infer_max_off_its_options_table() {
        let options = crate::codec::from_kdl_str("infer_max 4").expect("parse kdl");
        let codec = NdjsonCodecFactory.build(&options).expect("build");
        assert_eq!(codec.format(), "ndjson");
        assert_eq!(NdjsonCodecFactory.format_name(), "ndjson");

        // Only the first four records are inspected, so a fifth-record column
        // is not in the inferred schema.
        let f = write_ndjson(&[
            r#"{"a":1}"#,
            r#"{"a":2}"#,
            r#"{"a":3}"#,
            r#"{"a":4}"#,
            r#"{"a":5,"late":true}"#,
        ]);
        let reader = codec
            .open_reader(f.reopen().expect("reopen").into(), None)
            .expect("reader opens");
        assert_eq!(reader.schema().fields().len(), 1);
    }

    #[test]
    fn a_non_integer_infer_max_is_a_configuration_error() {
        let options = crate::codec::from_kdl_str("infer_max \"lots\"").expect("parse kdl");
        let Err(err) = NdjsonCodecFactory.build(&options) else {
            panic!("infer_max must be an integer");
        };
        assert_eq!(err.category(), "configuration");
        assert!(err.message().contains("infer_max"), "got: {err}");
    }

    #[test]
    fn a_zero_infer_max_is_a_configuration_error() {
        let options = crate::codec::from_kdl_str("infer_max 0").expect("parse kdl");
        let Err(err) = NdjsonCodecFactory.build(&options) else {
            panic!("infer_max must be at least 1");
        };
        assert!(err.message().contains("at least 1"), "got: {err}");
    }

    #[test]
    fn an_option_the_format_does_not_read_is_a_configuration_error() {
        let options = crate::codec::from_kdl_str("infer_maximum 4").expect("parse kdl");
        let Err(err) = NdjsonCodecFactory.build(&options) else {
            panic!("a misspelled option must not be dropped");
        };
        assert_eq!(err.category(), "configuration");
        assert_eq!(err.message(), "ndjson: unknown option 'infer_maximum'");
    }

    #[test]
    fn the_media_type_is_x_ndjson() {
        assert_eq!(
            NdjsonCodec::new().media_type(),
            Some("application/x-ndjson")
        );
    }

    #[test]
    fn an_in_memory_document_reads_the_same_batches_as_a_file() {
        let f = write_ndjson(&[
            r#"{"id":1,"val":1.5}"#,
            r#"{"id":2,"val":2.5}"#,
            r#"{"id":3,"val":3.5}"#,
        ]);
        let bytes = std::fs::read(f.path()).expect("read back");
        let codec = NdjsonCodec::new().infer_max(8);

        // Inferred: the schema probe seeks, so the memory variant must rewind.
        let from_file = read_all(&codec, f.reopen().expect("reopen"), None);
        let from_memory = read_all(&codec, bytes.clone(), None);
        assert_eq!(from_file.0, from_memory.0);
        assert_eq!(from_file.1, from_memory.1);
        assert_eq!(
            from_file.1.iter().map(RecordBatch::num_rows).sum::<usize>(),
            3
        );

        // Declared.
        let from_file = read_all(&codec, f.reopen().expect("reopen"), Some(schema()));
        let from_memory = read_all(&codec, bytes, Some(schema()));
        assert_eq!(from_file.1, from_memory.1);
    }

    #[test]
    fn skip_corrupt_isolates_malformed_ndjson_lines_and_messages() {
        let f = write_ndjson(&[
            r#"{"id":1,"val":1.5}"#,
            r#"{not valid json"#,
            r#"{"id":2,"val":"wrong_type"}"#,
            r#"{"id":3,"val":3.5}"#,
        ]);
        let mut reader = NdjsonCodec::default()
            .open_reader(f.reopen().expect("reopen").into(), Some(schema()))
            .expect("reader opens");
        reader.set_skip_corrupt(true);

        let mut rows = 0usize;
        while let Some(batch) = reader.next_batch().expect("read continues past bad lines") {
            rows += batch.num_rows();
        }
        assert_eq!(rows, 2);
        let corrupt = reader.drain_corrupt();
        assert_eq!(corrupt.len(), 2);
        assert_eq!(corrupt[0].format, "ndjson");
        assert_eq!(corrupt[0].payload, br#"{not valid json"#);

        let mut decoder = NdjsonCodec::default()
            .open_message_decoder(schema())
            .expect("decoder");
        decoder.set_skip_corrupt(true);
        decoder.push(br#"{"id":10,"val":1.0}"#).expect("push 1");
        decoder.push(b"}{").expect("bad message isolated");
        decoder.push(br#"{"id":11,"val":2.0}"#).expect("push 3");
        let batch = decoder.flush().expect("flush").expect("2 valid rows");
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(decoder.drain_corrupt().len(), 1);
    }

    #[test]
    fn ndjson_schema_inference_tolerates_corrupt_lines_when_skip_corrupt_enabled() {
        let f = write_ndjson(&[
            r#"{corrupt line first"#,
            r#"{"id":1,"val":1.5}"#,
            r#"not json either"#,
            r#"{"id":2,"val":2.5}"#,
        ]);
        let mut reader = NdjsonCodec::default()
            .open_reader(f.reopen().expect("reopen").into(), None)
            .expect("inference succeeds past corrupt lines");
        reader.set_skip_corrupt(true);

        let mut rows = 0usize;
        while let Some(batch) = reader.next_batch().expect("valid batches read") {
            rows += batch.num_rows();
        }
        assert_eq!(rows, 2);
        assert_eq!(reader.drain_corrupt().len(), 2);
    }
}
