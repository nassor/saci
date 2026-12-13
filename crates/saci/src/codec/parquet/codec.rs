//! [`ParquetCodec`]: the `parquet` format, both surfaces.

use std::io::Write;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_cast::CastOptions;
use arrow_schema::Schema;
use arrow_select::concat::concat_batches;
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder};
use parquet::basic::{BrotliLevel, Compression, GzipLevel, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::file::reader::ChunkReader;
use parquet::schema::types::ColumnPath;

use crate::codec::registry::reject_unknown_options;
use crate::codec::{
    BatchReader, BatchWriter, Codec, CodecFactory, ConfigValue, MessageDecoder, MessageShape,
    ReadInput, one_or_many,
};
use crate::error::SaciError;
use crate::io::cast_batch;

/// Compression algorithm used by [`ParquetCodec`] when writing Parquet files.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ParquetCompression {
    /// No compression.
    Uncompressed,
    /// Snappy compression (the default).
    #[default]
    Snappy,
    /// Gzip compression.
    Gzip,
    /// Brotli compression.
    Brotli,
    /// LZ4 raw compression.
    Lz4,
    /// Zstandard compression.
    Zstd,
}

impl ParquetCompression {
    fn parse(name: &str) -> Result<Self, SaciError> {
        match name.to_ascii_lowercase().as_str() {
            "uncompressed" | "none" => Ok(Self::Uncompressed),
            "snappy" => Ok(Self::Snappy),
            "gzip" => Ok(Self::Gzip),
            "brotli" | "br" => Ok(Self::Brotli),
            "lz4" | "lz4_raw" => Ok(Self::Lz4),
            "zstd" => Ok(Self::Zstd),
            _ => Err(SaciError::configuration(format!(
                "parquet: unknown compression '{name}' (expected uncompressed, snappy, gzip, brotli, lz4, or zstd)"
            ))),
        }
    }

    fn to_parquet(self, level: Option<i32>) -> Result<Compression, SaciError> {
        match (self, level) {
            (Self::Uncompressed, None) => Ok(Compression::UNCOMPRESSED),
            (Self::Snappy, None) => Ok(Compression::SNAPPY),
            (Self::Lz4, None) => Ok(Compression::LZ4_RAW),
            (Self::Uncompressed | Self::Snappy | Self::Lz4, Some(_)) => {
                Err(SaciError::configuration(
                    "parquet: 'compression_level' is only supported for gzip, brotli, and zstd"
                        .to_string(),
                ))
            }
            (Self::Gzip, None) => Ok(Compression::GZIP(GzipLevel::default())),
            (Self::Gzip, Some(lvl)) => {
                let u = u32::try_from(lvl).map_err(|_| {
                    SaciError::configuration(format!(
                        "parquet: invalid gzip compression_level {lvl}"
                    ))
                })?;
                GzipLevel::try_new(u)
                    .map(Compression::GZIP)
                    .map_err(|e| SaciError::configuration(format!("parquet: {e}")))
            }
            (Self::Brotli, None) => Ok(Compression::BROTLI(BrotliLevel::default())),
            (Self::Brotli, Some(lvl)) => {
                let u = u32::try_from(lvl).map_err(|_| {
                    SaciError::configuration(format!(
                        "parquet: invalid brotli compression_level {lvl}"
                    ))
                })?;
                BrotliLevel::try_new(u)
                    .map(Compression::BROTLI)
                    .map_err(|e| SaciError::configuration(format!("parquet: {e}")))
            }
            (Self::Zstd, None) => Ok(Compression::ZSTD(ZstdLevel::default())),
            (Self::Zstd, Some(lvl)) => ZstdLevel::try_new(lvl)
                .map(Compression::ZSTD)
                .map_err(|e| SaciError::configuration(format!("parquet: {e}"))),
        }
    }
}

/// Page/chunk statistics granularity written by [`ParquetCodec`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParquetStatistics {
    /// Omit column statistics.
    None,
    /// Write row-group column chunk statistics only.
    Chunk,
    /// Write both chunk and page-level statistics.
    Page,
}

impl ParquetStatistics {
    fn parse(name: &str) -> Result<Self, SaciError> {
        match name.to_ascii_lowercase().as_str() {
            "none" => Ok(Self::None),
            "chunk" => Ok(Self::Chunk),
            "page" => Ok(Self::Page),
            _ => Err(SaciError::configuration(format!(
                "parquet: unknown statistics_enabled '{name}' (expected none, chunk, or page)"
            ))),
        }
    }

    fn to_parquet(self) -> EnabledStatistics {
        match self {
            Self::None => EnabledStatistics::None,
            Self::Chunk => EnabledStatistics::Chunk,
            Self::Page => EnabledStatistics::Page,
        }
    }
}

/// The `parquet` byte format: one self-contained Parquet file, whether that
/// file is a whole object or one message payload.
///
/// Defaults to Snappy compression and supports configurable `compression`
/// (`uncompressed`, `snappy`, `gzip`, `brotli`, `lz4`, `zstd`),
/// `compression_level`, `max_row_group_size`, `data_page_size_limit`,
/// `dictionary_enabled`, `bloom_filter_enabled`, `bloom_filter_fpp`,
/// `bloom_filter_ndv`, `bloom_filter_columns`, and `statistics_enabled`.
///
/// A Parquet file ends in a footer, so a payload has to be a whole file and the
/// message shape is [`MessageShape::PerBatch`]. That is the smallest unit
/// Parquet has, and it is not free: the magic bytes, the per-column page
/// headers and the Thrift footer come to about 470 bytes for a three-column
/// row type before a single row is written. That cost is paid once per batch,
/// so a message transport carrying this format wants batches, not rows.
#[derive(Debug, Clone)]
pub struct ParquetCodec {
    compression: ParquetCompression,
    compression_level: Option<i32>,
    max_row_group_size: Option<usize>,
    data_page_size_limit: Option<usize>,
    dictionary_enabled: Option<bool>,
    bloom_filter_enabled: Option<bool>,
    bloom_filter_fpp: Option<f64>,
    bloom_filter_ndv: Option<u64>,
    bloom_filter_columns: Vec<String>,
    statistics_enabled: Option<ParquetStatistics>,
}

impl Default for ParquetCodec {
    fn default() -> Self {
        Self::new()
    }
}

impl ParquetCodec {
    /// Build the format with Snappy compression and Parquet writer defaults.
    pub fn new() -> Self {
        Self {
            compression: ParquetCompression::Snappy,
            compression_level: None,
            max_row_group_size: None,
            data_page_size_limit: None,
            dictionary_enabled: None,
            bloom_filter_enabled: None,
            bloom_filter_fpp: None,
            bloom_filter_ndv: None,
            bloom_filter_columns: Vec::new(),
            statistics_enabled: None,
        }
    }

    /// Set the compression algorithm (default [`ParquetCompression::Snappy`]).
    pub fn compression(mut self, compression: ParquetCompression) -> Self {
        self.compression = compression;
        self
    }

    /// Set the compression level for `gzip`, `brotli`, or `zstd`.
    pub fn compression_level(mut self, level: i32) -> Self {
        self.compression_level = Some(level);
        self
    }

    /// Set the maximum row count per Parquet row group.
    pub fn max_row_group_size(mut self, rows: usize) -> Self {
        self.max_row_group_size = Some(rows);
        self
    }

    /// Set the target data page size limit in bytes.
    pub fn data_page_size_limit(mut self, bytes: usize) -> Self {
        self.data_page_size_limit = Some(bytes);
        self
    }

    /// Enable or disable dictionary encoding for all columns.
    pub fn dictionary_enabled(mut self, enabled: bool) -> Self {
        self.dictionary_enabled = Some(enabled);
        self
    }

    /// Enable or disable bloom filter writing for all columns. Next to a
    /// [`bloom_filter_columns`](Self::bloom_filter_columns) list, `true` means
    /// those columns and `false` is a configuration error.
    pub fn bloom_filter_enabled(mut self, enabled: bool) -> Self {
        self.bloom_filter_enabled = Some(enabled);
        self
    }

    /// Set the false-positive probability for bloom filters: of the listed
    /// columns when there are any, of every column otherwise. With no list, it
    /// switches filters on for every column unless
    /// [`bloom_filter_enabled`](Self::bloom_filter_enabled) is `false`.
    pub fn bloom_filter_fpp(mut self, fpp: f64) -> Self {
        self.bloom_filter_fpp = Some(fpp);
        self
    }

    /// Set the expected number of distinct values for bloom filters: of the
    /// listed columns when there are any, of every column otherwise. With no
    /// list, it switches filters on for every column unless
    /// [`bloom_filter_enabled`](Self::bloom_filter_enabled) is `false`.
    pub fn bloom_filter_ndv(mut self, ndv: u64) -> Self {
        self.bloom_filter_ndv = Some(ndv);
        self
    }

    /// Write bloom filters for these columns only. The false-positive and
    /// distinct-value settings then tune them, and every other column gets none.
    pub fn bloom_filter_columns(mut self, columns: Vec<String>) -> Self {
        self.bloom_filter_columns = columns;
        self
    }

    /// Set the statistics level (`none`, `chunk`, or `page`).
    pub fn statistics_enabled(mut self, stats: ParquetStatistics) -> Self {
        self.statistics_enabled = Some(stats);
        self
    }

    /// Build [`WriterProperties`] and validate every writer option.
    fn writer_properties(&self, schema: Option<&Schema>) -> Result<WriterProperties, SaciError> {
        let compression = self.compression.to_parquet(self.compression_level)?;
        let mut builder = WriterProperties::builder().set_compression(compression);

        if let Some(rows) = self.max_row_group_size {
            if rows == 0 {
                return Err(SaciError::configuration(
                    "parquet: 'max_row_group_size' must be at least 1",
                ));
            }
            builder = builder.set_max_row_group_row_count(Some(rows));
        }
        if let Some(bytes) = self.data_page_size_limit {
            if bytes == 0 {
                return Err(SaciError::configuration(
                    "parquet: 'data_page_size_limit' must be at least 1",
                ));
            }
            builder = builder.set_data_page_size_limit(bytes);
        }
        if let Some(dict) = self.dictionary_enabled {
            builder = builder.set_dictionary_enabled(dict);
        }
        if let Some(stats) = self.statistics_enabled {
            builder = builder.set_statistics_enabled(stats.to_parquet());
        }
        let fpp = match self.bloom_filter_fpp {
            Some(fpp) if !fpp.is_finite() || fpp <= 0.0 || fpp >= 1.0 => {
                return Err(SaciError::configuration(
                    "parquet: 'bloom_filter_fpp' must be strictly between 0.0 and 1.0",
                ));
            }
            other => other,
        };
        if self.bloom_filter_ndv == Some(0) {
            return Err(SaciError::configuration(
                "parquet: 'bloom_filter_ndv' must be at least 1",
            ));
        }
        let ndv = self.bloom_filter_ndv;
        if self.bloom_filter_columns.is_empty() {
            // File-wide. The false-positive and distinct-value settings switch bloom
            // filters on for every column by themselves, so an explicit `false` keeps
            // them out.
            if let Some(enabled) = self.bloom_filter_enabled {
                builder = builder.set_bloom_filter_enabled(enabled);
            }
            if self.bloom_filter_enabled != Some(false) {
                if let Some(fpp) = fpp {
                    builder = builder.set_bloom_filter_fpp(fpp);
                }
                if let Some(ndv) = ndv {
                    builder = builder.set_bloom_filter_max_ndv(ndv);
                }
            }
        } else {
            if self.bloom_filter_enabled == Some(false) {
                return Err(SaciError::configuration(
                    "parquet: bloom_filter_enabled=#false contradicts bloom_filter_columns",
                ));
            }
            // The listed columns alone get filters, each with its own settings; the
            // file-wide defaults stay untouched so no other column inherits one.
            for col in &self.bloom_filter_columns {
                if col.trim().is_empty() {
                    return Err(SaciError::configuration(
                        "parquet: 'bloom_filter_columns' entries must not be empty",
                    ));
                }
                if let Some(s) = schema
                    && s.index_of(col).is_err()
                {
                    return Err(SaciError::configuration(format!(
                        "parquet: bloom_filter_columns column '{col}' is not in schema"
                    )));
                }
                let path = ColumnPath::from(col.as_str());
                builder = builder.set_column_bloom_filter_enabled(path.clone(), true);
                if let Some(fpp) = fpp {
                    builder = builder.set_column_bloom_filter_fpp(path.clone(), fpp);
                }
                if let Some(ndv) = ndv {
                    builder = builder.set_column_bloom_filter_max_ndv(path, ndv);
                }
            }
        }
        Ok(builder.build())
    }
}

impl Codec for ParquetCodec {
    fn format(&self) -> &'static str {
        "parquet"
    }

    fn open_reader(
        &self,
        input: ReadInput,
        declared: Option<Arc<Schema>>,
    ) -> Result<Box<dyn BatchReader>, SaciError> {
        // `Bytes` takes the vector without copying it.
        match input {
            ReadInput::File(file) => open_parquet(file, declared),
            ReadInput::Memory(cursor) => open_parquet(Bytes::from(cursor.into_inner()), declared),
        }
    }

    fn open_writer(
        &self,
        output: Box<dyn Write + Send>,
        schema: Arc<Schema>,
    ) -> Result<Box<dyn BatchWriter>, SaciError> {
        // `ArrowWriter` buffers a row group of its own, so the handle arrives
        // unwrapped and `close` flushes through it.
        let props = self.writer_properties(Some(&schema))?;
        let writer = ArrowWriter::try_new(output, schema, Some(props))
            .map_err(|e| SaciError::generic(format!("parquet: writer init error: {e}")))?;
        Ok(Box::new(ParquetBatchWriter { writer }))
    }

    /// Open a decoder for discrete payloads, one whole Parquet file apiece.
    ///
    /// `schema` is the projection every payload is reduced to: a payload
    /// carrying more columns is read down to it, and one missing a column it
    /// names is refused.
    fn open_message_decoder(
        &self,
        schema: Arc<Schema>,
    ) -> Result<Box<dyn MessageDecoder>, SaciError> {
        Ok(Box::new(ParquetMessageDecoder {
            schema,
            batches: Vec::new(),
        }))
    }

    /// Encode the whole batch as one payload: a complete Parquet file, footer
    /// included.
    fn encode_messages(&self, batch: &RecordBatch) -> Result<Vec<Vec<u8>>, SaciError> {
        let props = self.writer_properties(Some(batch.schema_ref()))?;
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props))
            .map_err(|e| SaciError::generic(format!("parquet: encode: {e}")))?;
        writer
            .write(batch)
            .map_err(|e| SaciError::generic(format!("parquet: encode: {e}")))?;
        // `into_inner` writes the footer, which is what makes the payload a
        // readable file rather than a prefix of one.
        let payload = writer
            .into_inner()
            .map_err(|e| SaciError::generic(format!("parquet: encode: {e}")))?;
        Ok(vec![payload])
    }

    fn message_shape(&self) -> Option<MessageShape> {
        Some(MessageShape::PerBatch)
    }

    fn media_type(&self) -> Option<&'static str> {
        Some("application/vnd.apache.parquet")
    }
}

/// Open a reader over the Parquet file `input` holds, projecting onto
/// `declared` when it is set.
fn open_parquet<T: ChunkReader + 'static>(
    input: T,
    declared: Option<Arc<Schema>>,
) -> Result<Box<dyn BatchReader>, SaciError> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(input)
        .map_err(|e| SaciError::generic(format!("parquet: builder error: {e}")))?;
    let file_schema = Arc::clone(builder.schema());

    // Row-group metadata is already in memory: no data pages are read.
    let rows: usize = builder
        .metadata()
        .row_groups()
        .iter()
        .map(|group| group.num_rows() as usize)
        .sum();
    let estimated_rows = (rows > 0).then_some(rows);

    // A declared schema is pushed into the reader as a column projection,
    // so the pages of a column it does not name are never read.
    let (builder, schema) = match &declared {
        None => (builder, file_schema),
        Some(declared) => {
            let indices = declared
                .fields()
                .iter()
                .map(|field| {
                    file_schema.index_of(field.name()).map_err(|_| {
                        SaciError::configuration(format!(
                            "parquet: declared column '{}' is not in the file (file \
                             columns: {})",
                            field.name(),
                            render_names(&file_schema),
                        ))
                    })
                })
                .collect::<Result<Vec<usize>, SaciError>>()?;
            // Root indices, not the `columns` name form: a field name
            // carrying a `.` is one name here and one column path there.
            let mask = ProjectionMask::roots(builder.parquet_schema(), indices);
            (builder.with_projection(mask), Arc::clone(declared))
        }
    };

    let reader = builder
        .build()
        .map_err(|e| SaciError::generic(format!("parquet: reader build error: {e}")))?;
    Ok(Box::new(ParquetBatchReader {
        reader,
        schema,
        declared,
        estimated_rows,
    }))
}

/// Factory for [`ParquetCodec`].
///
/// `config` options (all optional):
/// - `compression`: `"snappy"` (default), `"zstd"`, `"gzip"`, `"lz4"`, `"brotli"`, `"uncompressed"`
/// - `compression_level`: integer compression level for `gzip`, `brotli`, or `zstd`
/// - `max_row_group_size`: positive integer row-group row limit
/// - `data_page_size_limit`: positive integer byte limit per data page
/// - `dictionary_enabled`: boolean
/// - `bloom_filter_enabled`: boolean
/// - `bloom_filter_fpp`: float in `(0.0, 1.0)`
/// - `bloom_filter_ndv`: positive integer
/// - `bloom_filter_columns`: string or array of column names; with it, only those
///   columns get filters and `bloom_filter_enabled=#false` is an error
/// - `statistics_enabled`: `"none"`, `"chunk"`, or `"page"`
pub struct ParquetCodecFactory;

const PARQUET_OPTIONS: &[&str] = &[
    "compression",
    "compression_level",
    "max_row_group_size",
    "data_page_size_limit",
    "dictionary_enabled",
    "bloom_filter_enabled",
    "bloom_filter_fpp",
    "bloom_filter_ndv",
    "bloom_filter_columns",
    "statistics_enabled",
];

impl CodecFactory for ParquetCodecFactory {
    fn format_name(&self) -> &'static str {
        "parquet"
    }

    fn build(&self, options: &ConfigValue) -> Result<Arc<dyn Codec>, SaciError> {
        reject_unknown_options("parquet", options, PARQUET_OPTIONS)?;
        let mut codec = ParquetCodec::new();
        if let Some(val) = options.get("compression") {
            let name = val.as_str().ok_or_else(|| {
                SaciError::configuration("parquet: option 'compression' must be a string")
            })?;
            codec = codec.compression(ParquetCompression::parse(name)?);
        }
        if let Some(val) = options.get("compression_level") {
            let lvl = val
                .as_i64()
                .and_then(|n| i32::try_from(n).ok())
                .ok_or_else(|| {
                    SaciError::configuration(
                        "parquet: option 'compression_level' must be an integer",
                    )
                })?;
            codec = codec.compression_level(lvl);
        }
        if let Some(val) = options.get("max_row_group_size") {
            let rows = val
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .ok_or_else(|| {
                    SaciError::configuration(
                        "parquet: option 'max_row_group_size' must be a non-negative integer",
                    )
                })?;
            codec = codec.max_row_group_size(rows);
        }
        if let Some(val) = options.get("data_page_size_limit") {
            let bytes = val
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .ok_or_else(|| {
                    SaciError::configuration(
                        "parquet: option 'data_page_size_limit' must be a non-negative integer",
                    )
                })?;
            codec = codec.data_page_size_limit(bytes);
        }
        if let Some(val) = options.get("dictionary_enabled") {
            let enabled = val.as_bool().ok_or_else(|| {
                SaciError::configuration("parquet: option 'dictionary_enabled' must be a boolean")
            })?;
            codec = codec.dictionary_enabled(enabled);
        }
        if let Some(val) = options.get("bloom_filter_enabled") {
            let enabled = val.as_bool().ok_or_else(|| {
                SaciError::configuration("parquet: option 'bloom_filter_enabled' must be a boolean")
            })?;
            codec = codec.bloom_filter_enabled(enabled);
        }
        if let Some(val) = options.get("bloom_filter_fpp") {
            let fpp = val.as_f64().ok_or_else(|| {
                SaciError::configuration("parquet: option 'bloom_filter_fpp' must be a number")
            })?;
            codec = codec.bloom_filter_fpp(fpp);
        }
        if let Some(val) = options.get("bloom_filter_ndv") {
            let ndv = val.as_u64().ok_or_else(|| {
                SaciError::configuration(
                    "parquet: option 'bloom_filter_ndv' must be a non-negative integer",
                )
            })?;
            codec = codec.bloom_filter_ndv(ndv);
        }
        if let Some(val) = options.get("bloom_filter_columns") {
            let cols = one_or_many(val).map_err(|e| {
                SaciError::configuration(format!("parquet: option 'bloom_filter_columns': {e}"))
            })?;
            codec = codec.bloom_filter_columns(cols);
        }
        if let Some(val) = options.get("statistics_enabled") {
            let name = val.as_str().ok_or_else(|| {
                SaciError::configuration("parquet: option 'statistics_enabled' must be a string")
            })?;
            codec = codec.statistics_enabled(ParquetStatistics::parse(name)?);
        }
        let _ = codec.writer_properties(None)?;
        Ok(Arc::new(codec))
    }
}

/// The column names of `schema`, comma separated, for an error that has to name
/// what a file carries.
fn render_names(schema: &Schema) -> String {
    schema
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect::<Vec<_>>()
        .join(", ")
}

/// Project `batch` onto `schema`.
///
/// Columns the batch carries and `schema` does not are dropped; a column
/// `schema` requires and the batch lacks is an error. Identical fields skip the
/// rebuild. `safe: false`: a value that does not fit the declared type is an
/// error, never a silent null.
fn project(batch: RecordBatch, schema: &Arc<Schema>) -> Result<RecordBatch, SaciError> {
    if batch.schema_ref().fields() == schema.fields() {
        return Ok(batch);
    }
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    cast_batch(&batch, schema, &options)
        .map_err(|e| SaciError::generic(format!("parquet: casting to the declared schema: {e}")))
}

struct ParquetBatchReader {
    reader: ParquetRecordBatchReader,
    /// What [`BatchReader::schema`] reports: `declared` when the config named
    /// one, the file's own otherwise.
    schema: Arc<Schema>,
    /// The projection, `None` when the file's own schema governs. The reader
    /// already dropped the columns, so this only narrows types and order.
    declared: Option<Arc<Schema>>,
    estimated_rows: Option<usize>,
}

impl BatchReader for ParquetBatchReader {
    fn schema(&self) -> Arc<Schema> {
        Arc::clone(&self.schema)
    }

    fn next_batch(&mut self) -> Result<Option<RecordBatch>, SaciError> {
        match self.reader.next() {
            None => Ok(None),
            // A projection can only change a column's type or the field order,
            // never which rows come back.
            Some(Ok(batch)) => match &self.declared {
                Some(declared) => project(batch, declared).map(Some),
                None => Ok(Some(batch)),
            },
            Some(Err(e)) => Err(SaciError::generic(format!("parquet: read error: {e}"))),
        }
    }

    fn estimated_rows(&self) -> Option<usize> {
        self.estimated_rows
    }
}

struct ParquetBatchWriter {
    writer: ArrowWriter<Box<dyn Write + Send>>,
}

impl BatchWriter for ParquetBatchWriter {
    fn write_batch(&mut self, batch: &RecordBatch) -> Result<(), SaciError> {
        self.writer
            .write(batch)
            .map_err(|e| SaciError::generic(format!("parquet: write error: {e}")))
    }

    fn finish(self: Box<Self>) -> Result<(), SaciError> {
        // Writes the footer and flushes the writer's own buffer down to the
        // handle. Without it the file has no readable metadata at all.
        self.writer
            .close()
            .map(|_metadata| ())
            .map_err(|e| SaciError::generic(format!("parquet: finish error: {e}")))
    }
}

/// One whole Parquet file per payload, folded into one batch per window.
struct ParquetMessageDecoder {
    schema: Arc<Schema>,
    batches: Vec<RecordBatch>,
}

impl MessageDecoder for ParquetMessageDecoder {
    fn push(&mut self, payload: &[u8]) -> Result<(), SaciError> {
        // `ChunkReader` needs random access inside the payload, which the
        // footer at its end forces. A payload is already whole and in memory,
        // so `Bytes` gives that with one copy and no temporary file.
        let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(payload))
            .map_err(|e| SaciError::generic(format!("parquet: file header: {e}")))?;

        // A payload carrying more columns than the declared schema projects
        // onto it, the way an object read does. A projection is pushed into
        // the reader so the extra columns' pages are never decoded; a declared
        // column the payload lacks is refused here rather than by the cast.
        let file_schema = builder.schema().clone();
        let indices = self
            .schema
            .fields()
            .iter()
            .map(|field| {
                file_schema.index_of(field.name()).map_err(|_| {
                    SaciError::generic(format!(
                        "parquet: payload's declared column '{}' is missing (payload \
                         columns: {})",
                        field.name(),
                        render_names(&file_schema),
                    ))
                })
            })
            .collect::<Result<Vec<usize>, SaciError>>()?;
        let mask = ProjectionMask::roots(builder.parquet_schema(), indices);

        let reader = builder
            .with_projection(mask)
            .build()
            .map_err(|e| SaciError::generic(format!("parquet: reader build error: {e}")))?;
        for batch in reader {
            let batch = batch.map_err(|e| SaciError::generic(format!("parquet: decode: {e}")))?;
            self.batches.push(project(batch, &self.schema)?);
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<Option<RecordBatch>, SaciError> {
        if self.batches.is_empty() {
            return Ok(None);
        }
        let batch = concat_batches(&self.schema, self.batches.iter())
            .map_err(|e| SaciError::generic(format!("parquet: concatenating batches: {e}")))?;
        self.batches.clear();
        Ok(Some(batch))
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Float64Array, Int64Array, UInt64Array};
    use arrow_schema::{DataType, Field};
    use tempfile::NamedTempFile;

    use crate::codec::ConfigMap;

    use super::*;

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("val", DataType::Float64, false),
        ]))
    }

    fn batch(rows: i64) -> RecordBatch {
        RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from_iter_values(0..rows)),
                Arc::new(Float64Array::from_iter_values(
                    (0..rows).map(|i| i as f64 * 1.5),
                )),
            ],
        )
        .expect("batch")
    }

    /// Write `rows` rows through the codec and hand back the file.
    fn written(rows: i64) -> NamedTempFile {
        written_with(schema(), &batch(rows))
    }

    /// The same, for a file whose own schema is not the two-column default.
    fn written_with(schema: Arc<Schema>, batch: &RecordBatch) -> NamedTempFile {
        let file = NamedTempFile::new().expect("temp file");
        let mut writer = ParquetCodec::new()
            .open_writer(Box::new(file.reopen().expect("reopen for write")), schema)
            .expect("writer opens");
        writer.write_batch(batch).expect("write");
        writer.finish().expect("close writes the footer");
        file
    }

    #[test]
    fn the_schema_comes_from_the_file() {
        let file = written(10);
        let reader = ParquetCodec::new()
            .open_reader(file.reopen().expect("reopen").into(), None)
            .expect("reader opens");
        let schema = reader.schema();
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(1).name(), "val");
    }

    /// The file's own three columns: one more than `schema` projects onto.
    fn wide_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("val", DataType::Float64, false),
            Field::new("extra", DataType::Int64, false),
        ]))
    }

    fn wide_batch(rows: i64) -> RecordBatch {
        RecordBatch::try_new(
            wide_schema(),
            vec![
                Arc::new(Int64Array::from_iter_values(0..rows)),
                Arc::new(Float64Array::from_iter_values(
                    (0..rows).map(|i| i as f64 * 1.5),
                )),
                Arc::new(Int64Array::from_iter_values(0..rows)),
            ],
        )
        .expect("batch")
    }

    #[test]
    fn a_declared_schema_projects_a_wider_file() {
        let file = written_with(wide_schema(), &wide_batch(5));

        let mut reader = ParquetCodec::new()
            .open_reader(file.reopen().expect("reopen").into(), Some(schema()))
            .expect("a declared schema is a projection target");
        assert_eq!(reader.schema(), schema(), "the declared schema governs");
        assert_eq!(
            reader.estimated_rows(),
            Some(5),
            "the row count stays the file's"
        );

        let projected = reader.next_batch().expect("read").expect("one batch");
        assert_eq!(projected.num_columns(), 2);
        assert_eq!(projected.schema_ref().fields(), schema().fields());
        assert!(
            projected.schema().field_with_name("extra").is_err(),
            "the unprojected column is gone"
        );
        assert_eq!(projected, batch(5), "the surviving columns are untouched");
    }

    #[test]
    fn a_declared_column_the_file_lacks_is_a_configuration_error_naming_it() {
        let declared = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("missing", DataType::Int64, false),
        ]));
        let file = written(1);

        let Err(err) =
            ParquetCodec::new().open_reader(file.reopen().expect("reopen").into(), Some(declared))
        else {
            panic!("the file carries no 'missing' column");
        };
        assert_eq!(err.category(), "configuration");
        assert!(err.message().contains("missing"), "got: {err}");
        assert!(
            err.message().contains("id, val"),
            "the error names the file's own columns: {err}"
        );
    }

    #[test]
    fn estimated_rows_comes_from_row_group_metadata() {
        let file = written(42);
        let reader = ParquetCodec::new()
            .open_reader(file.reopen().expect("reopen").into(), None)
            .expect("reader opens");
        assert_eq!(reader.estimated_rows(), Some(42));
    }

    #[test]
    fn a_write_then_read_round_trip_preserves_every_row() {
        let file = written(1_000);
        let mut reader = ParquetCodec::new()
            .open_reader(file.reopen().expect("reopen").into(), None)
            .expect("reader opens");
        let mut rows = 0;
        while let Some(batch) = reader.next_batch().expect("read") {
            rows += batch.num_rows();
        }
        assert_eq!(rows, 1_000);
    }

    #[test]
    fn the_factory_builds_the_format_and_reads_no_options() {
        let codec = ParquetCodecFactory
            .build(&ConfigValue::Object(ConfigMap::new()))
            .expect("build");
        assert_eq!(codec.format(), "parquet");
        assert_eq!(ParquetCodecFactory.format_name(), "parquet");
    }

    #[test]
    fn an_option_the_format_does_not_read_is_a_configuration_error() {
        let options = crate::codec::from_kdl_str("bogus_opt \"x\"").expect("parse kdl");
        let Err(err) = ParquetCodecFactory.build(&options) else {
            panic!("unknown option must be refused");
        };
        assert_eq!(err.category(), "configuration");
        assert_eq!(err.message(), "parquet: unknown option 'bogus_opt'");
    }

    #[test]
    fn all_parquet_compression_codecs_and_writer_options_round_trip() {
        for (kdl, expected_compression) in [
            ("compression \"uncompressed\"", Compression::UNCOMPRESSED),
            ("compression \"snappy\"", Compression::SNAPPY),
            (
                "compression \"zstd\"\ncompression_level 3",
                Compression::ZSTD(ZstdLevel::try_new(3).unwrap()),
            ),
            (
                "compression \"gzip\"\ncompression_level 6",
                Compression::GZIP(GzipLevel::try_new(6).unwrap()),
            ),
            (
                "compression \"brotli\"\ncompression_level 4",
                Compression::BROTLI(BrotliLevel::try_new(4).unwrap()),
            ),
            ("compression \"lz4\"", Compression::LZ4_RAW),
        ] {
            let full_kdl = format!(
                "{kdl}\nmax_row_group_size 100\ndata_page_size_limit 4096\ndictionary_enabled #false\nbloom_filter_enabled #true\nbloom_filter_fpp 0.01\nbloom_filter_ndv 1000\nbloom_filter_columns \"id\"\nstatistics_enabled \"chunk\""
            );
            let options = crate::codec::from_kdl_str(&full_kdl).expect("parse kdl");
            let codec = ParquetCodecFactory.build(&options).expect("build");

            let file = NamedTempFile::new().expect("temp file");
            let mut writer = codec
                .open_writer(Box::new(file.reopen().expect("reopen for write")), schema())
                .expect("writer opens");
            writer.write_batch(&batch(25)).expect("write");
            writer.finish().expect("finish");

            let builder =
                ParquetRecordBatchReaderBuilder::try_new(file.reopen().expect("reopen for meta"))
                    .expect("reader builder");
            let rg = builder.metadata().row_group(0);
            assert_eq!(
                std::mem::discriminant(&rg.column(0).compression()),
                std::mem::discriminant(&expected_compression),
                "unexpected compression variant: {:?}",
                rg.column(0).compression()
            );

            let mut reader = codec
                .open_reader(file.reopen().expect("reopen for read").into(), None)
                .expect("reader opens");
            let read_back = reader.next_batch().expect("read").expect("batch");
            assert_eq!(read_back, batch(25));
        }
    }

    #[test]
    fn invalid_parquet_options_are_configuration_errors() {
        for bad_kdl in [
            "compression \"unknown\"",
            "compression \"snappy\"\ncompression_level 3",
            "max_row_group_size 0",
            "data_page_size_limit 0",
            "bloom_filter_fpp 1.5",
            "bloom_filter_ndv 0",
            "bloom_filter_enabled #false\nbloom_filter_columns \"id\"",
            "statistics_enabled \"bogus\"",
        ] {
            let options = crate::codec::from_kdl_str(bad_kdl).expect("parse kdl");
            let Err(err) = ParquetCodecFactory.build(&options) else {
                panic!("expected configuration error for: {bad_kdl}");
            };
            assert_eq!(err.category(), "configuration");
        }
    }

    #[test]
    fn a_compression_level_out_of_its_codecs_range_is_refused() {
        for (bad_kdl, range) in [
            ("compression \"zstd\"\ncompression_level 23", "-131072..=22"),
            ("compression \"gzip\"\ncompression_level 10", "0..=9"),
            ("compression \"brotli\"\ncompression_level 12", "0..=11"),
        ] {
            let options = crate::codec::from_kdl_str(bad_kdl).expect("parse kdl");
            let Err(err) = ParquetCodecFactory.build(&options) else {
                panic!("expected a refusal for: {bad_kdl}");
            };
            assert_eq!(err.category(), "configuration");
            assert!(
                err.message()
                    .contains(&format!("valid compression range {range} exceeded")),
                "got: {err}"
            );
        }
    }

    #[test]
    fn the_media_type_is_the_apache_parquet_registration() {
        assert_eq!(
            ParquetCodec::new().media_type(),
            Some("application/vnd.apache.parquet")
        );
    }

    #[test]
    fn an_in_memory_document_reads_the_same_batches_as_a_file() {
        let file = written_with(wide_schema(), &wide_batch(1_000));
        let bytes = std::fs::read(file.path()).expect("read back");
        let codec = ParquetCodec::new();

        for declared in [None, Some(schema())] {
            let mut from_file = codec
                .open_reader(file.reopen().expect("reopen").into(), declared.clone())
                .expect("reader opens");
            let mut from_memory = codec
                .open_reader(bytes.clone().into(), declared)
                .expect("reader opens");
            assert_eq!(from_file.schema(), from_memory.schema());
            assert_eq!(from_file.estimated_rows(), from_memory.estimated_rows());
            assert_eq!(from_file.estimated_rows(), Some(1_000));
            let mut rows = 0;
            while let Some(expected) = from_file.next_batch().expect("read") {
                let actual = from_memory.next_batch().expect("read").expect("a batch");
                assert_eq!(actual, expected);
                rows += actual.num_rows();
            }
            assert!(from_memory.next_batch().expect("read").is_none());
            assert_eq!(rows, 1_000);
        }
    }

    #[test]
    fn the_message_shape_is_one_payload_per_batch() {
        assert_eq!(
            ParquetCodec::new().message_shape(),
            Some(MessageShape::PerBatch)
        );
    }

    #[test]
    fn encoding_emits_one_self_contained_file_for_the_whole_batch() {
        let payloads = ParquetCodec::new()
            .encode_messages(&batch(3))
            .expect("encode");
        assert_eq!(payloads.len(), 1);
        let payload = &payloads[0];
        assert_eq!(
            &payload[..4],
            b"PAR1",
            "a Parquet file opens with its magic"
        );
        assert_eq!(
            &payload[payload.len() - 4..],
            b"PAR1",
            "and closes with it, after the footer"
        );
    }

    #[test]
    fn a_message_round_trip_preserves_every_row_and_column_type() {
        let codec = ParquetCodec::new();
        let original = batch(500);
        let payloads = codec.encode_messages(&original).expect("encode");
        let mut decoder = codec.open_message_decoder(schema()).expect("decoder opens");
        decoder.push(&payloads[0]).expect("push");
        let decoded = decoder.flush().expect("flush").expect("one batch");
        assert_eq!(decoded, original);
    }

    #[test]
    fn every_payload_of_a_window_folds_into_one_batch() {
        let codec = ParquetCodec::new();
        let mut decoder = codec.open_message_decoder(schema()).expect("decoder opens");
        for _ in 0..3 {
            let payloads = codec.encode_messages(&batch(4)).expect("encode");
            decoder.push(&payloads[0]).expect("push");
        }
        let decoded = decoder.flush().expect("flush").expect("one batch");
        assert_eq!(decoded.num_rows(), 12);
        // The window is consumed, so a second flush has nothing to hand back.
        assert!(decoder.flush().expect("flush").is_none());
    }

    #[test]
    fn an_unsigned_column_survives_the_message_round_trip_unwidened() {
        let declared = Arc::new(Schema::new(vec![Field::new(
            "seq",
            DataType::UInt64,
            false,
        )]));
        let original = RecordBatch::try_new(
            Arc::clone(&declared),
            vec![Arc::new(UInt64Array::from(vec![1u64, 2, u64::MAX]))],
        )
        .expect("batch");

        let codec = ParquetCodec::new();
        let payloads = codec.encode_messages(&original).expect("encode");
        let mut decoder = codec.open_message_decoder(declared).expect("decoder opens");
        decoder.push(&payloads[0]).expect("push");
        let decoded = decoder.flush().expect("flush").expect("one batch");
        assert_eq!(decoded.schema_ref().field(0).data_type(), &DataType::UInt64);
        assert_eq!(decoded, original);
    }

    #[test]
    fn a_payload_carrying_extra_columns_is_projected() {
        let payloads = ParquetCodec::new()
            .encode_messages(&wide_batch(4))
            .expect("encode");
        let mut decoder = ParquetCodec::new()
            .open_message_decoder(schema())
            .expect("decoder opens");
        decoder
            .push(&payloads[0])
            .expect("a superset payload projects");
        let decoded = decoder.flush().expect("flush").expect("one batch");
        assert_eq!(decoded.schema(), schema());
        assert_eq!(decoded, batch(4), "the surviving columns are untouched");
    }

    #[test]
    fn a_payload_missing_a_declared_column_is_refused() {
        let other = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let payloads = ParquetCodec::new()
            .encode_messages(
                &RecordBatch::try_new(other, vec![Arc::new(Int64Array::from(vec![1i64]))])
                    .expect("batch"),
            )
            .expect("encode");
        let mut decoder = ParquetCodec::new()
            .open_message_decoder(schema())
            .expect("decoder opens");
        let Err(err) = decoder.push(&payloads[0]) else {
            panic!("the payload carries no 'val' column");
        };
        assert!(err.message().contains("val"), "got: {err}");
        assert!(
            err.message().contains("id"),
            "the error names the payload's own columns: {err}"
        );
    }

    #[test]
    fn a_payload_that_is_not_a_parquet_file_is_refused() {
        let mut decoder = ParquetCodec::new()
            .open_message_decoder(schema())
            .expect("decoder opens");
        let Err(err) = decoder.push(b"id,val\n1,1.5\n") else {
            panic!("only a whole Parquet file decodes");
        };
        assert!(err.message().contains("file header"), "got: {err}");
    }

    #[test]
    fn unknown_bloom_filter_column_is_rejected_before_writing() {
        let codec = ParquetCodec::new().bloom_filter_columns(vec!["no_such_col".to_string()]);
        let err = match codec.open_writer(Box::new(Vec::new()), schema()) {
            Ok(_) => panic!("expected configuration error for missing bloom_filter_columns"),
            Err(err) => err,
        };
        assert_eq!(err.category(), "configuration");
        assert!(err.message().contains("no_such_col"), "got: {err}");
    }

    /// Which columns of a file written through `codec` carry a bloom filter.
    fn bloom_filtered(codec: &ParquetCodec) -> Vec<bool> {
        let file = NamedTempFile::new().expect("temp file");
        let mut writer = codec
            .open_writer(Box::new(file.reopen().expect("reopen for write")), schema())
            .expect("writer opens");
        writer.write_batch(&batch(25)).expect("write");
        writer.finish().expect("finish");
        let builder =
            ParquetRecordBatchReaderBuilder::try_new(file.reopen().expect("reopen for meta"))
                .expect("reader builder");
        builder
            .metadata()
            .row_group(0)
            .columns()
            .iter()
            .map(|column| column.bloom_filter_offset().is_some())
            .collect()
    }

    #[test]
    fn bloom_filters_go_to_the_listed_columns_only() {
        let listed = || ParquetCodec::new().bloom_filter_columns(vec!["id".to_string()]);
        // The settings tune the listed column; they do not switch the others on.
        assert_eq!(
            bloom_filtered(&listed().bloom_filter_fpp(0.01).bloom_filter_ndv(100)),
            [true, false]
        );
        // Enabling filters beside a column list means those columns.
        assert_eq!(
            bloom_filtered(&listed().bloom_filter_enabled(true)),
            [true, false]
        );
        assert_eq!(bloom_filtered(&listed()), [true, false]);
    }

    #[test]
    fn file_wide_bloom_settings_follow_the_enabled_switch() {
        // No column list: a tuning setting alone enables every column.
        assert_eq!(
            bloom_filtered(&ParquetCodec::new().bloom_filter_fpp(0.01)),
            [true, true]
        );
        // An explicit `false` is not overridden by the tuning settings.
        assert_eq!(
            bloom_filtered(
                &ParquetCodec::new()
                    .bloom_filter_enabled(false)
                    .bloom_filter_fpp(0.01)
                    .bloom_filter_ndv(100)
            ),
            [false, false]
        );
    }

    #[test]
    fn disabling_bloom_filters_while_listing_columns_is_a_configuration_error() {
        let codec = ParquetCodec::new()
            .bloom_filter_enabled(false)
            .bloom_filter_columns(vec!["id".to_string()]);
        let Err(err) = codec.open_writer(Box::new(Vec::new()), schema()) else {
            panic!("the switch and the list contradict each other");
        };
        assert_eq!(err.category(), "configuration");
        assert_eq!(
            err.message(),
            "parquet: bloom_filter_enabled=#false contradicts bloom_filter_columns"
        );
    }
}
