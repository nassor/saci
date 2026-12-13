//! [`AvroCodec`]: the `avro` format, both surfaces.

use std::collections::HashMap;
use std::io::{BufReader, BufWriter, Write};
use std::sync::{Arc, OnceLock};

use arrow_array::{Array, BooleanArray, RecordBatch};
use arrow_avro::compression::CompressionCodec;
use arrow_avro::reader::{Decoder, ReaderBuilder};
use arrow_avro::schema::{
    AvroSchema, Fingerprint, FingerprintAlgorithm, FingerprintStrategy, SchemaStore,
};
use arrow_avro::writer::WriterBuilder;
use arrow_avro::writer::format::{AvroOcfFormat, AvroSoeFormat};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::Schema;
use arrow_select::concat::concat_batches;
use arrow_select::filter::filter_record_batch;
use uuid::Uuid;

use super::registry::{
    ApicurioIdKind, CompatibilityMode, RegistryAuth, RegistrySchemaId, SchemaRegistryClient,
    SchemaRegistryConfig, SchemaRegistryKind,
};
use crate::codec::registry::reject_unknown_options;
use crate::codec::{
    BatchReader, BatchWriter, Codec, CodecFactory, ConfigValue, CorruptRecord, MessageDecoder,
    MessageShape, ReadInput,
};
use crate::error::SaciError;
use crate::io::cast_batch;
use crate::schema::{EvolutionPolicy, evolve_batch};

/// The block compression an Avro object container file is written with.
///
/// A reader needs no setting: the codec is recorded in the file header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AvroCompression {
    /// Deflate (RFC 1951).
    Deflate,
    /// Snappy.
    Snappy,
    /// Zstandard.
    Zstd,
}

impl AvroCompression {
    /// The `arrow-avro` block codec this setting selects.
    fn block_codec(self) -> CompressionCodec {
        match self {
            Self::Deflate => CompressionCodec::Deflate,
            Self::Snappy => CompressionCodec::Snappy,
            Self::Zstd => CompressionCodec::ZStandard,
        }
    }
}

/// The `avro` byte format.
#[derive(Debug, Default)]
pub struct AvroCodec {
    compression: Option<AvroCompression>,
    schema_id: Option<u32>,
    registry_config: Option<SchemaRegistryConfig>,
    registry_client: OnceLock<Arc<SchemaRegistryClient>>,
}

impl AvroCodec {
    /// Build the format: uncompressed container files, and messages written
    /// in single-object framing.
    pub fn new() -> Self {
        Self::default()
    }

    /// Compress the blocks of the object container file the writer produces.
    /// Reading needs no setting.
    pub fn compression(mut self, compression: AvroCompression) -> Self {
        self.compression = Some(compression);
        self
    }

    /// Set the Confluent registry id: messages are written under it and, on
    /// the read side, it is the one Confluent id that resolves.
    pub fn schema_id(mut self, schema_id: u32) -> Self {
        self.schema_id = Some(schema_id);
        self
    }

    /// Attach an external schema registry configuration (Confluent, Apicurio,
    /// or AWS Glue) for dynamic writer-schema resolution and write-side
    /// schema registration.
    pub fn schema_registry(mut self, config: SchemaRegistryConfig) -> Self {
        self.registry_config = Some(config);
        self.registry_client = OnceLock::new();
        self
    }

    fn registry_client(&self) -> Result<Option<Arc<SchemaRegistryClient>>, SaciError> {
        let Some(cfg) = &self.registry_config else {
            return Ok(None);
        };
        if let Some(client) = self.registry_client.get() {
            return Ok(Some(Arc::clone(client)));
        }
        let client = Arc::new(SchemaRegistryClient::new(cfg.clone())?);
        let _ = self.registry_client.set(Arc::clone(&client));
        Ok(Some(Arc::clone(
            self.registry_client.get().unwrap_or(&client),
        )))
    }
}

impl Codec for AvroCodec {
    fn format(&self) -> &'static str {
        "avro"
    }

    fn open_reader(
        &self,
        input: ReadInput,
        declared: Option<Arc<Schema>>,
    ) -> Result<Box<dyn BatchReader>, SaciError> {
        // `build` needs `BufRead`, and it reads the container header before any
        // block.
        let reader = ReaderBuilder::new()
            .build(BufReader::new(input))
            .map_err(|e| SaciError::generic(format!("avro: reader build failed: {e}")))?;
        // The file's own schema unless the config projected onto a declared
        // one: Avro stores no column subset, so a projection is applied to
        // every decoded batch rather than to the read.
        let schema = match &declared {
            Some(declared) => Arc::clone(declared),
            None => reader.schema(),
        };
        Ok(Box::new(AvroBatchReader {
            reader,
            schema,
            declared,
            skip_corrupt: false,
            corrupt: Vec::new(),
            done: false,
        }))
    }

    fn open_writer(
        &self,
        output: Box<dyn Write + Send>,
        schema: Arc<Schema>,
    ) -> Result<Box<dyn BatchWriter>, SaciError> {
        // The container header goes out here, so a run that writes no batch
        // still leaves a valid, readable, zero-row file.
        let writer = WriterBuilder::new(schema.as_ref().clone())
            .with_compression(self.compression.map(AvroCompression::block_codec))
            .build::<_, AvroOcfFormat>(BufWriter::new(output))
            .map_err(|e| SaciError::generic(format!("avro: writer init error: {e}")))?;
        Ok(Box::new(AvroBatchWriter { writer }))
    }

    fn open_message_decoder(
        &self,
        schema: Arc<Schema>,
    ) -> Result<Box<dyn MessageDecoder>, SaciError> {
        let avro = AvroSchema::try_from(schema.as_ref()).map_err(|e| {
            SaciError::configuration(format!("avro: the declared schema has no Avro form: {e}"))
        })?;
        let registry = self.registry_client()?;
        // No decoder is built here: a consumer opens one per window, so the
        // framing that never arrives costs nothing.
        Ok(Box::new(AvroMessageDecoder {
            avro,
            schema_id: self.schema_id,
            registry,
            declared: schema,
            single_object: None,
            confluent: None,
            dynamic_id32: HashMap::new(),
            dynamic_id64: HashMap::new(),
            dynamic_uuid: HashMap::new(),
            active: None,
            pending: Vec::new(),
            retained: Retained::default(),
            skip_corrupt: false,
            corrupt: Vec::new(),
        }))
    }

    fn encode_messages(&self, batch: &RecordBatch) -> Result<Vec<Vec<u8>>, SaciError> {
        let registry_id = if let Some(client) = self.registry_client()? {
            let avro_schema = AvroSchema::try_from(batch.schema().as_ref()).map_err(|e| {
                SaciError::configuration(format!("avro: batch schema has no Avro form: {e}"))
            })?;
            Some(client.resolve_or_register_for_write(&avro_schema.json_string)?)
        } else {
            self.schema_id.map(RegistrySchemaId::Id32)
        };

        let mut builder = WriterBuilder::new(batch.schema().as_ref().clone());
        match registry_id {
            Some(RegistrySchemaId::Id32(id)) => {
                builder = builder.with_fingerprint_strategy(FingerprintStrategy::Id(id));
            }
            // Apicurio's 8-byte id is a framing arrow-avro writes itself.
            Some(RegistrySchemaId::Id64(id)) => {
                builder = builder.with_fingerprint_strategy(FingerprintStrategy::Id64(id));
            }
            Some(RegistrySchemaId::GlueUuid(_)) => {
                // Glue's 18-byte header is not a fingerprint arrow-avro writes: encode under
                // the 5-byte stand-in prefix and swap it for the header on each row.
                builder = builder.with_fingerprint_strategy(FingerprintStrategy::Id(0));
            }
            None => {}
        }
        // `AvroSoeFormat` is the only choice: an OCF format is rejected here,
        // and the prefix-free binary format has no public decoder.
        let mut encoder = builder
            .build_encoder::<AvroSoeFormat>()
            .map_err(|e| SaciError::generic(format!("avro: encoder build failed: {e}")))?;
        encoder
            .encode(batch)
            .map_err(|e| SaciError::generic(format!("avro: encode error: {e}")))?;
        let raw_rows = encoder.flush();
        match registry_id {
            Some(header @ RegistrySchemaId::GlueUuid(_)) => {
                let prefix = header.prefix_bytes();
                Ok(raw_rows
                    .iter()
                    .map(|row| {
                        let body = row.get(GLUE_STAND_IN.len()..).unwrap_or(row.as_ref());
                        let mut out = Vec::with_capacity(prefix.len() + body.len());
                        out.extend_from_slice(&prefix);
                        out.extend_from_slice(body);
                        out
                    })
                    .collect())
            }
            _ => Ok(raw_rows.iter().map(|row| row.to_vec()).collect()),
        }
    }

    fn message_shape(&self) -> Option<MessageShape> {
        Some(MessageShape::PerRow)
    }

    // The Avro specification's own HTTP media type; no IANA registration
    // exists for the container file.
    fn media_type(&self) -> Option<&'static str> {
        Some("avro/binary")
    }
}

/// Factory for [`AvroCodec`].
///
/// `config`:
/// - `compression` (string, optional, default `"null"`): the object container
///   file block codec, one of `null`, `deflate`, `snappy`, `zstd`.
/// - `schema_id` (integer, optional, default absent): a static Confluent
///   registry id, used when `registry_url` is unset. Set, messages are written
///   Confluent-framed under it and payloads carrying it decode; absent, they
///   are written with single-object encoding. Single-object payloads decode
///   either way.
/// - `registry_url` (string, optional): an external Confluent, Apicurio v2 or
///   AWS Glue registry. Writer schemas resolve by each payload's prefix
///   (`0x00` and a 4-byte id for Confluent, `0x00` and a 4- or 8-byte id for
///   Apicurio, `0x03 0x00` and a 16-byte schema version UUID for Glue), and
///   writing resolves or registers the batch's schema under `subject`.
/// - `registry_kind`, `subject`, `auto_register`, `compatibility`,
///   `apicurio_group`, `apicurio_eight_byte_id`, `apicurio_id_kind`,
///   `glue_registry_name`, `glue_schema_name`, `aws_region`,
///   `auth_basic_user`, `auth_basic_password`, `auth_bearer_token`: registry
///   settings, each refused without `registry_url`. Glue signs with AWS SigV4
///   from `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, which must be set
///   when the codec is built, and refuses the `auth_*` options.
///
/// For example `config compression="zstd" schema_id=42`.
pub struct AvroCodecFactory;

const AVRO_OPTIONS: &[&str] = &[
    "compression",
    "schema_id",
    "registry_url",
    "registry_kind",
    "subject",
    "auto_register",
    "compatibility",
    "apicurio_group",
    "apicurio_eight_byte_id",
    "apicurio_id_kind",
    "glue_registry_name",
    "glue_schema_name",
    "aws_region",
    "auth_basic_user",
    "auth_basic_password",
    "auth_bearer_token",
];

/// The options that configure the registry, each meaningless without
/// `registry_url`.
const REGISTRY_OPTIONS: &[&str] = &[
    "registry_kind",
    "subject",
    "auto_register",
    "compatibility",
    "apicurio_group",
    "apicurio_eight_byte_id",
    "apicurio_id_kind",
    "glue_registry_name",
    "glue_schema_name",
    "aws_region",
    "auth_basic_user",
    "auth_basic_password",
    "auth_bearer_token",
];

/// The HTTP authentication options, which AWS Glue's SigV4 signing replaces.
const HTTP_AUTH_OPTIONS: &[&str] = &[
    "auth_basic_user",
    "auth_basic_password",
    "auth_bearer_token",
];

/// Refuse a Glue registry when `env` lacks either AWS key, which every
/// request would otherwise fail on.
fn require_aws_keys(env: impl Fn(&str) -> Option<String>) -> Result<(), SaciError> {
    for key in ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"] {
        if env(key).is_none() {
            return Err(SaciError::configuration(format!(
                "avro: registry_kind \"glue\" signs requests with AWS SigV4; {key} is not set"
            )));
        }
    }
    Ok(())
}

fn opt_str<'a>(options: &'a ConfigValue, key: &str) -> Result<Option<&'a str>, SaciError> {
    match options.get(key) {
        None => Ok(None),
        Some(v) => v.as_str().map(Some).ok_or_else(|| {
            SaciError::configuration(format!("avro: option '{key}' must be a string"))
        }),
    }
}

fn opt_bool(options: &ConfigValue, key: &str) -> Result<Option<bool>, SaciError> {
    match options.get(key) {
        None => Ok(None),
        Some(v) => v.as_bool().map(Some).ok_or_else(|| {
            SaciError::configuration(format!("avro: option '{key}' must be a boolean"))
        }),
    }
}

impl CodecFactory for AvroCodecFactory {
    fn format_name(&self) -> &'static str {
        "avro"
    }

    fn build(&self, options: &ConfigValue) -> Result<Arc<dyn Codec>, SaciError> {
        reject_unknown_options("avro", options, AVRO_OPTIONS)?;
        let mut codec = AvroCodec::new();
        if let Some(raw) = opt_str(options, "compression")? {
            match raw {
                "null" => {}
                "deflate" => codec = codec.compression(AvroCompression::Deflate),
                "snappy" => codec = codec.compression(AvroCompression::Snappy),
                "zstd" => codec = codec.compression(AvroCompression::Zstd),
                _ => {
                    return Err(SaciError::configuration(
                        "avro: option 'compression' must be one of null, deflate, \
                         snappy, zstd",
                    ));
                }
            }
        }
        if let Some(value) = options.get("schema_id") {
            let raw = value.as_i64().ok_or_else(|| {
                SaciError::configuration("avro: option 'schema_id' must be an integer")
            })?;
            codec = codec.schema_id(u32::try_from(raw).map_err(|_| {
                SaciError::configuration("avro: option 'schema_id' must fit in a u32")
            })?);
        }

        let Some(endpoint) = opt_str(options, "registry_url")? else {
            if let Some(key) = REGISTRY_OPTIONS.iter().find(|k| options.get(k).is_some()) {
                return Err(SaciError::configuration(format!(
                    "avro: option '{key}' needs 'registry_url'"
                )));
            }
            return Ok(Arc::new(codec));
        };
        let kind = match opt_str(options, "registry_kind")? {
            Some(raw) => SchemaRegistryKind::from_name(raw)?,
            None => SchemaRegistryKind::Confluent,
        };
        let mut reg_cfg = match kind {
            SchemaRegistryKind::Confluent => SchemaRegistryConfig::confluent(endpoint),
            SchemaRegistryKind::Apicurio => SchemaRegistryConfig::apicurio(endpoint),
            SchemaRegistryKind::Glue => {
                if let Some(key) = HTTP_AUTH_OPTIONS.iter().find(|k| options.get(k).is_some()) {
                    return Err(SaciError::configuration(format!(
                        "avro: option '{key}' does not apply to registry_kind \"glue\", which \
                         signs requests with AWS SigV4"
                    )));
                }
                require_aws_keys(|key| std::env::var(key).ok())?;
                let region = opt_str(options, "aws_region")?.unwrap_or("us-east-1");
                SchemaRegistryConfig::glue(endpoint, region)
            }
        };
        if let Some(subject) = opt_str(options, "subject")? {
            reg_cfg = reg_cfg.with_subject(subject);
        }
        if let Some(auto_register) = opt_bool(options, "auto_register")? {
            reg_cfg = reg_cfg.with_auto_register(auto_register);
        }
        if let Some(compat) = opt_str(options, "compatibility")? {
            reg_cfg = reg_cfg.with_compatibility(CompatibilityMode::from_name(compat)?);
        }
        if let Some(group) = opt_str(options, "apicurio_group")? {
            reg_cfg = reg_cfg.with_apicurio_group(group);
        }
        if let Some(eight_byte) = opt_bool(options, "apicurio_eight_byte_id")? {
            reg_cfg = reg_cfg.with_apicurio_eight_byte_id(eight_byte);
        }
        if let Some(kind) = opt_str(options, "apicurio_id_kind")? {
            reg_cfg = reg_cfg.with_apicurio_id_kind(ApicurioIdKind::from_name(kind)?);
        }
        if let Some(glue_reg) = opt_str(options, "glue_registry_name")? {
            reg_cfg.glue_registry_name = glue_reg.to_string();
        }
        if let Some(glue_schema) = opt_str(options, "glue_schema_name")? {
            reg_cfg.glue_schema_name = Some(glue_schema.to_string());
        }
        if let Some(token) = opt_str(options, "auth_bearer_token")? {
            reg_cfg = reg_cfg.with_auth(RegistryAuth::Bearer {
                token: token.to_string(),
            });
        } else if let Some(user) = opt_str(options, "auth_basic_user")? {
            let password = opt_str(options, "auth_basic_password")?.unwrap_or("");
            reg_cfg = reg_cfg.with_auth(RegistryAuth::Basic {
                username: user.to_string(),
                password: password.to_string(),
            });
        }
        // Validate registry configuration eagerly at factory build time.
        let client = Arc::new(SchemaRegistryClient::new(reg_cfg.clone())?);
        codec = codec.schema_registry(reg_cfg);
        let _ = codec.registry_client.set(client);
        Ok(Arc::new(codec))
    }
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
        .map_err(|e| SaciError::generic(format!("avro: casting to the declared schema: {e}")))
}

/// The rows of `batch` that cannot be projected onto `declared`: a value its
/// declared type cannot hold, or a null in a non-nullable column. `None` when
/// no row is to blame, because a declared column is missing or no cast exists
/// between the types.
fn unprojectable_rows(batch: &RecordBatch, declared: &Schema) -> Option<Vec<bool>> {
    let lenient = CastOptions {
        safe: true,
        ..Default::default()
    };
    let mut rejected = vec![false; batch.num_rows()];
    for field in declared.fields() {
        let source = batch.column_by_name(field.name())?;
        let cast = cast_with_options(source.as_ref(), field.data_type(), &lenient).ok()?;
        for (row, flag) in rejected.iter_mut().enumerate() {
            if cast.is_null(row) && (source.is_valid(row) || !field.is_nullable()) {
                *flag = true;
            }
        }
    }
    rejected.contains(&true).then_some(rejected)
}

/// Split `batch` into the rows that project onto `declared` and the rows that
/// do not. When no row can be singled out, or the rest still does not
/// project, every row is rejected.
fn split_rejected(
    batch: &RecordBatch,
    declared: &Arc<Schema>,
) -> (Option<RecordBatch>, RecordBatch) {
    let Some(flags) = unprojectable_rows(batch, declared) else {
        return (None, batch.clone());
    };
    let keep = BooleanArray::from(flags.iter().map(|&bad| !bad).collect::<Vec<_>>());
    let Some(kept) = filter_record_batch(batch, &keep)
        .ok()
        .and_then(|rows| project(rows, declared).ok())
    else {
        return (None, batch.clone());
    };
    let reject = BooleanArray::from(flags);
    let rejected = filter_record_batch(batch, &reject).unwrap_or_else(|_| batch.clone());
    ((kept.num_rows() > 0).then_some(kept), rejected)
}

/// `batch` as an Arrow IPC stream: what a record of rejected rows keeps as its
/// payload.
fn ipc_stream(batch: &RecordBatch) -> Result<Vec<u8>, arrow_schema::ArrowError> {
    let mut writer = arrow_ipc::writer::StreamWriter::try_new(Vec::new(), batch.schema_ref())?;
    writer.write(batch)?;
    writer.into_inner()
}

struct AvroBatchReader {
    reader: arrow_avro::reader::Reader<BufReader<ReadInput>>,
    /// What [`BatchReader::schema`] reports: `declared` when the config named
    /// one, the file's own otherwise.
    schema: Arc<Schema>,
    /// The projection, `None` when the file's own schema governs.
    declared: Option<Arc<Schema>>,
    skip_corrupt: bool,
    corrupt: Vec<CorruptRecord>,
    /// A read error ended the file under `skip_corrupt`. arrow-avro cannot
    /// resynchronise past a block it failed to decode, so asking again would
    /// fail on the same bytes for ever.
    done: bool,
}

impl BatchReader for AvroBatchReader {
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
        if self.done {
            return Ok(None);
        }
        loop {
            match self.reader.next() {
                None => return Ok(None),
                // Avro widens: int8/uint8/uint16 all arrive as Int32, so a decoded
                // batch carries the types Avro has rather than the ones
                // the `field` entries declared, and may carry columns the projection
                // drops.
                Some(Ok(batch)) => {
                    let Some(declared) = &self.declared else {
                        return Ok(Some(batch));
                    };
                    if !self.skip_corrupt {
                        return project(batch, declared).map(Some);
                    }
                    match project(batch.clone(), declared) {
                        Ok(projected) => return Ok(Some(projected)),
                        Err(error) => {
                            // One bad value costs its own row, not the batch around it: the
                            // rejected rows go to the record, the rest on to the caller.
                            let (kept, rejected) = split_rejected(&batch, declared);
                            self.corrupt.push(CorruptRecord {
                                format: "avro",
                                // An unserialisable slice leaves the payload empty; the error
                                // text still says what was rejected.
                                payload: ipc_stream(&rejected).unwrap_or_default(),
                                error: error.to_string(),
                            });
                            if let Some(kept) = kept {
                                return Ok(Some(kept));
                            }
                        }
                    }
                }
                Some(Err(e)) if self.skip_corrupt => {
                    self.corrupt.push(CorruptRecord {
                        format: "avro",
                        payload: Vec::new(),
                        error: format!("avro: read error: {e}"),
                    });
                    self.done = true;
                    return Ok(None);
                }
                Some(Err(e)) => return Err(SaciError::generic(format!("avro: read error: {e}"))),
            }
        }
    }
}

struct AvroBatchWriter {
    writer: arrow_avro::writer::AvroWriter<BufWriter<Box<dyn Write + Send>>>,
}

impl BatchWriter for AvroBatchWriter {
    fn write_batch(&mut self, batch: &RecordBatch) -> Result<(), SaciError> {
        self.writer
            .write(batch)
            .map_err(|e| SaciError::generic(format!("avro: write error: {e}")))
    }

    fn flush(&mut self) -> Result<(), SaciError> {
        // `finish` here is only `BufWriter::flush`; the container has no
        // trailer.
        self.writer
            .finish()
            .map_err(|e| SaciError::generic(format!("avro: flush error: {e}")))
    }

    fn finish(mut self: Box<Self>) -> Result<(), SaciError> {
        // The container header went out at open; `finish` only flushes, and
        // `BufWriter::flush` carries the last block down to the handle.
        self.writer
            .finish()
            .map_err(|e| SaciError::generic(format!("avro: finish error: {e}")))
    }
}

/// Which prefix a payload carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Framing {
    /// `0xC3 0x01` then an 8-byte little-endian Rabin fingerprint.
    SingleObject,
    /// `0x00` then a 4-byte big-endian static registry id (`schema_id`).
    Confluent,
    /// `0x00` then a 4-byte big-endian dynamic registry id fetched from the registry.
    DynamicId32(u32),
    /// `0x00` then an 8-byte big-endian Apicurio global/content id.
    DynamicId64(u64),
    /// `0x03 0x00` then a 16-byte AWS Glue schema version UUID.
    GlueUuid(Uuid),
}

impl Framing {
    fn label(self) -> &'static str {
        match self {
            Self::SingleObject => "single-object encoded",
            Self::Confluent | Self::DynamicId32(_) => "Confluent-framed",
            Self::DynamicId64(_) => "Apicurio 8-byte framed",
            Self::GlueUuid(_) => "AWS Glue framed",
        }
    }

    fn is_registry_dynamic(self) -> bool {
        matches!(
            self,
            Self::DynamicId32(_) | Self::DynamicId64(_) | Self::GlueUuid(_)
        )
    }
}

/// The length of an AWS Glue header: `0x03 0x00` and a 16-byte schema version
/// UUID.
const GLUE_HEADER_LEN: usize = 18;

/// What stands in for the Glue header: the Confluent prefix of schema id 1,
/// which the decoder built for a Glue schema resolves.
const GLUE_STAND_IN: [u8; 5] = [0x00, 0, 0, 0, 1];

/// The payloads fed to the active decoder since it last banked, kept while
/// `skip_corrupt` is on. A decode failure leaves a decoder half-written, so it
/// is rebuilt from these, and a batch that will not adapt to the declared
/// schema is replayed from them one payload at a time to find the culprit.
#[derive(Default)]
struct Retained {
    bytes: Vec<u8>,
    /// Where each retained payload ends in `bytes`.
    ends: Vec<usize>,
}

impl Retained {
    fn push(&mut self, payload: &[u8]) {
        self.bytes.extend_from_slice(payload);
        self.ends.push(self.bytes.len());
    }

    /// Drop the payload pushed last.
    fn pop(&mut self) {
        self.ends.pop();
        self.bytes.truncate(self.ends.last().copied().unwrap_or(0));
    }

    /// Cut the payload pushed last down to its first `len` bytes.
    fn truncate_last(&mut self, len: usize) {
        let start = self.ends.len().checked_sub(2).map_or(0, |i| self.ends[i]);
        if let Some(end) = self.ends.last_mut() {
            *end = start + len;
            self.bytes.truncate(*end);
        }
    }

    fn clear(&mut self) {
        self.bytes.clear();
        self.ends.clear();
    }

    fn iter(&self) -> impl Iterator<Item = &[u8]> {
        let mut start = 0;
        self.ends.iter().map(move |&end| {
            let payload = &self.bytes[start..end];
            start = end;
            payload
        })
    }
}

/// A decoder over a mixed stream of framed Avro records.
///
/// `arrow_avro::reader::Decoder` binds one fingerprint algorithm for its whole
/// life, so this keeps one decoder per framing/schema ID, picks the framing
/// off each payload's prefix bytes, and banks + adapts the outgoing decoder's
/// rows before switching so `pending` stays in arrival order.
struct AvroMessageDecoder {
    /// The declared schema in Avro form. Each static store build clones it.
    avro: AvroSchema,
    schema_id: Option<u32>,
    registry: Option<Arc<SchemaRegistryClient>>,
    declared: Arc<Schema>,
    single_object: Option<Decoder>,
    confluent: Option<Decoder>,
    dynamic_id32: HashMap<u32, Decoder>,
    dynamic_id64: HashMap<u64, Decoder>,
    dynamic_uuid: HashMap<Uuid, Decoder>,
    /// The framing whose decoder may hold rows not yet banked.
    active: Option<Framing>,
    /// Banked batches, every one on the declared schema.
    pending: Vec<RecordBatch>,
    /// The payloads behind the active decoder's rows; empty unless `skip_corrupt`.
    retained: Retained,
    skip_corrupt: bool,
    corrupt: Vec<CorruptRecord>,
}

impl AvroMessageDecoder {
    fn framing_of(&self, payload: &[u8]) -> Result<Framing, SaciError> {
        match payload.first().copied() {
            Some(0xC3) => Ok(Framing::SingleObject),
            Some(0x03) if payload.get(1).copied() == Some(0x00) && self.registry.is_some() => {
                if payload.len() < GLUE_HEADER_LEN {
                    return Err(SaciError::generic(
                        "avro: truncated AWS Glue header (expected 18 bytes)",
                    ));
                }
                let uuid = Uuid::from_slice(&payload[2..GLUE_HEADER_LEN]).map_err(|e| {
                    SaciError::generic(format!("avro: invalid Glue schema UUID: {e}"))
                })?;
                Ok(Framing::GlueUuid(uuid))
            }
            Some(0x00) if self.registry.is_some() => {
                let reg = self.registry.as_ref().expect("checked");
                if reg.config().apicurio_eight_byte_id {
                    if payload.len() < 9 {
                        return Err(SaciError::generic(
                            "avro: truncated Apicurio 8-byte header (expected 9 bytes)",
                        ));
                    }
                    let id = u64::from_be_bytes(payload[1..9].try_into().expect("8 bytes"));
                    Ok(Framing::DynamicId64(id))
                } else {
                    if payload.len() < 5 {
                        return Err(SaciError::generic(
                            "avro: truncated Confluent header (expected 5 bytes)",
                        ));
                    }
                    let id = u32::from_be_bytes(payload[1..5].try_into().expect("4 bytes"));
                    Ok(Framing::DynamicId32(id))
                }
            }
            Some(0x00) if self.schema_id.is_some() => Ok(Framing::Confluent),
            Some(0x00) => Err(SaciError::configuration(
                "avro: payload carries the Confluent prefix; set option 'schema_id' or \
                 'registry_url'",
            )),
            Some(_) => Err(SaciError::generic(
                "avro: payload is not framed; expected single-object encoding (0xC3 0x01) or the \
                 Confluent prefix (0x00)",
            )),
            None => Err(SaciError::generic("avro: empty payload")),
        }
    }

    fn slot_mut(&mut self, framing: Framing) -> Option<&mut Decoder> {
        match framing {
            Framing::SingleObject => self.single_object.as_mut(),
            Framing::Confluent => self.confluent.as_mut(),
            Framing::DynamicId32(id) => self.dynamic_id32.get_mut(&id),
            Framing::DynamicId64(id) => self.dynamic_id64.get_mut(&id),
            Framing::GlueUuid(uuid) => self.dynamic_uuid.get_mut(&uuid),
        }
    }

    /// The decoder of the framing in use, which `push_inner` ensured.
    fn active_decoder(&mut self, framing: Framing) -> &mut Decoder {
        self.slot_mut(framing).expect("active decoder ensured")
    }

    fn set_slot(&mut self, framing: Framing, decoder: Decoder) {
        match framing {
            Framing::SingleObject => self.single_object = Some(decoder),
            Framing::Confluent => self.confluent = Some(decoder),
            Framing::DynamicId32(id) => {
                self.dynamic_id32.insert(id, decoder);
            }
            Framing::DynamicId64(id) => {
                self.dynamic_id64.insert(id, decoder);
            }
            Framing::GlueUuid(uuid) => {
                self.dynamic_uuid.insert(uuid, decoder);
            }
        }
    }

    /// A fresh decoder for `framing`, its writer schema resolved. A registry
    /// id already seen is answered from the client's cache.
    fn new_decoder(&self, framing: Framing) -> Result<Decoder, SaciError> {
        let registry = || {
            self.registry
                .as_ref()
                .expect("a registry framing is only reachable with a registry")
        };
        match framing {
            Framing::SingleObject => build_decoder(self.avro.clone(), None),
            Framing::Confluent => {
                let id = self
                    .schema_id
                    .expect("Confluent framing is only reachable with a schema id");
                build_decoder(self.avro.clone(), Some(Fingerprint::Id(id)))
            }
            Framing::DynamicId32(id) => {
                let schema = registry().fetch_schema_by_id32(id)?;
                build_decoder((*schema).clone(), Some(Fingerprint::Id(id)))
            }
            // Apicurio's 8-byte id is a fingerprint arrow-avro reads natively.
            Framing::DynamicId64(id) => {
                let schema = registry().fetch_schema_by_id64(id)?;
                build_decoder((*schema).clone(), Some(Fingerprint::Id64(id)))
            }
            // The Glue header is swapped for `GLUE_STAND_IN`, so the decoder
            // resolves id 1 whatever the UUID.
            Framing::GlueUuid(uuid) => {
                let schema = registry().fetch_schema_by_uuid(uuid)?;
                build_decoder((*schema).clone(), Some(Fingerprint::Id(1)))
            }
        }
    }

    fn ensure_decoder(&mut self, framing: Framing) -> Result<(), SaciError> {
        if self.slot_mut(framing).is_none() {
            let decoder = self.new_decoder(framing)?;
            self.set_slot(framing, decoder);
        }
        Ok(())
    }

    /// Put a decoded batch on the declared schema, so every banked batch of a
    /// window concatenates. A registry writer's schema may differ from the
    /// declared one and is evolved onto it; a plain cast is the fallback.
    fn adapt(&self, batch: RecordBatch, framing: Framing) -> Result<RecordBatch, SaciError> {
        if framing.is_registry_dynamic() {
            match evolve_batch(&batch, &self.declared, EvolutionPolicy::compatible()) {
                Ok(evolved) => Ok(evolved),
                Err(_) => project(batch, &self.declared),
            }
        } else {
            project(batch, &self.declared)
        }
    }

    /// Take what `framing`'s decoder holds and park it, adapted, so `pending`
    /// keeps arrival order.
    fn bank(&mut self, framing: Framing) -> Result<(), SaciError> {
        let flushed = match self.slot_mut(framing) {
            None => Ok(None),
            Some(decoder) => decoder
                .flush()
                .map_err(|e| SaciError::generic(format!("avro: flush: {e}"))),
        };
        let adapted =
            flushed.and_then(|batch| batch.map(|batch| self.adapt(batch, framing)).transpose());
        match adapted {
            Ok(Some(batch)) => self.pending.push(batch),
            Ok(None) => {}
            // One bad payload must not cost the batch it sits in: replay the
            // payloads one at a time to find it.
            Err(_) if self.skip_corrupt => self.isolate(framing).map_err(|e| {
                SaciError::system_execution(format!("avro: isolating a bad payload: {e}"))
            })?,
            Err(e) => return Err(e),
        }
        self.retained.clear();
        Ok(())
    }

    /// Decode the retained payloads one at a time, each against a decoder that
    /// holds nothing else: those that decode and adapt are banked, the rest
    /// become corrupt records.
    fn isolate(&mut self, framing: Framing) -> Result<(), SaciError> {
        let retained = std::mem::take(&mut self.retained);
        let mut decoder = self.new_decoder(framing)?;
        for payload in retained.iter() {
            let outcome = decode_whole(&mut decoder, framing, payload)
                .and_then(|()| {
                    decoder
                        .flush()
                        .map_err(|e| SaciError::generic(format!("avro: flush: {e}")))
                })
                .and_then(|batch| batch.map(|batch| self.adapt(batch, framing)).transpose());
            match outcome {
                Ok(Some(batch)) => self.pending.push(batch),
                Ok(None) => {}
                Err(error) => {
                    self.corrupt.push(CorruptRecord {
                        format: "avro",
                        payload: payload.to_vec(),
                        error: error.to_string(),
                    });
                    // The failed decode left the decoder half-written.
                    decoder = self.new_decoder(framing)?;
                }
            }
        }
        self.retained = retained;
        self.set_slot(framing, decoder);
        Ok(())
    }

    /// Replace the active decoder with a fresh one that holds exactly the
    /// retained payloads, after a decode failure left it half-written.
    fn rebuild(&mut self, framing: Framing) -> Result<(), SaciError> {
        let mut decoder = self.new_decoder(framing)?;
        for payload in self.retained.iter() {
            decode_whole(&mut decoder, framing, payload)?;
        }
        self.set_slot(framing, decoder);
        Ok(())
    }

    /// Decode `payload` into the active decoder, banking it whenever it fills.
    fn feed(&mut self, framing: Framing, payload: &[u8]) -> Result<(), SaciError> {
        let mut pos = match framing {
            Framing::GlueUuid(_) => open_glue(self.active_decoder(framing))?,
            _ => 0,
        };
        // Where the part of `payload` still held in `retained` starts.
        let mut kept_from = 0;
        loop {
            pos += decode_step(self.active_decoder(framing), framing, &payload[pos..])?;
            if pos == payload.len() {
                return Ok(());
            }
            // The decoder stops at its batch capacity and then consumes
            // nothing, so bank the full batch and keep going: one window is one
            // batch to the connector whatever the decoder's batch size is.
            if self.active_decoder(framing).batch_is_full() {
                if self.skip_corrupt {
                    // The rows banked now hold only the part of `payload` read since
                    // the last bank.
                    self.retained.truncate_last(pos - kept_from);
                }
                self.bank(framing)?;
                if self.skip_corrupt {
                    self.retained.push(&payload[pos..]);
                }
                kept_from = pos;
            }
        }
    }

    fn push_inner(&mut self, payload: &[u8]) -> Result<(), SaciError> {
        let framing = self.framing_of(payload)?;
        if self.active != Some(framing) {
            // Resolve the new decoder before touching the one in use, so a
            // registry failure leaves everything as it was.
            self.ensure_decoder(framing)?;
            // Bank the framing being left so `pending` keeps arrival order
            // across a switch.
            if let Some(previous) = self.active.replace(framing) {
                self.bank(previous)?;
            }
        }
        if self.active_decoder(framing).batch_is_full() {
            self.bank(framing)?;
        }
        if self.skip_corrupt {
            self.retained.push(payload);
        }
        match self.feed(framing, payload) {
            Err(error) if self.skip_corrupt => {
                self.retained.pop();
                self.rebuild(framing).map_err(|e| {
                    SaciError::system_execution(format!(
                        "avro: rebuilding the decoder after a bad payload: {e}"
                    ))
                })?;
                Err(error)
            }
            result => result,
        }
    }
}

/// A decoder for `avro` under `fingerprint`; `None` is single-object framing,
/// whose Rabin fingerprint comes from the schema itself.
fn build_decoder(avro: AvroSchema, fingerprint: Option<Fingerprint>) -> Result<Decoder, SaciError> {
    let mut store = match &fingerprint {
        None => SchemaStore::new(),
        Some(fp) => SchemaStore::new_with_type(FingerprintAlgorithm::from(fp)),
    };
    let active = match fingerprint {
        None => store.register(avro),
        Some(fp) => store.set(fp, avro),
    }
    .map_err(|e| SaciError::generic(format!("avro: schema registration failed: {e}")))?;
    ReaderBuilder::new()
        .with_writer_schema_store(store)
        .with_active_fingerprint(active)
        .build_decoder()
        .map_err(|e| SaciError::generic(format!("avro: decoder build failed: {e}")))
}

/// Open a Glue payload on `decoder` and return where its record bytes start.
/// The 18-byte Glue header is swapped for [`GLUE_STAND_IN`], fed here.
fn open_glue(decoder: &mut Decoder) -> Result<usize, SaciError> {
    decoder
        .decode(&GLUE_STAND_IN)
        .map_err(|e| SaciError::generic(format!("avro: decode: {e}")))?;
    Ok(GLUE_HEADER_LEN)
}

/// Decode the next record of `rest` into `decoder`; returns the bytes it read.
fn decode_step(decoder: &mut Decoder, framing: Framing, rest: &[u8]) -> Result<usize, SaciError> {
    let capacity = decoder.capacity();
    let read = decoder
        .decode(rest)
        .map_err(|e| SaciError::generic(format!("avro: decode: {e}")))?;
    // A prefix with no body consumes every byte, counts no record and leaves the
    // decoder waiting for the body, which the next payload would then be read as.
    if read == 0 || (read == rest.len() && decoder.capacity() == capacity) {
        return Err(SaciError::generic(format!(
            "avro: payload is not a complete {} record",
            framing.label()
        )));
    }
    Ok(read)
}

/// Decode a whole payload into `decoder`, which must have room for it.
fn decode_whole(decoder: &mut Decoder, framing: Framing, payload: &[u8]) -> Result<(), SaciError> {
    let mut pos = match framing {
        Framing::GlueUuid(_) => open_glue(decoder)?,
        _ => 0,
    };
    loop {
        pos += decode_step(decoder, framing, &payload[pos..])?;
        if pos == payload.len() {
            return Ok(());
        }
    }
}

impl MessageDecoder for AvroMessageDecoder {
    fn set_skip_corrupt(&mut self, skip: bool) {
        self.skip_corrupt = skip;
    }

    fn drain_corrupt(&mut self) -> Vec<CorruptRecord> {
        std::mem::take(&mut self.corrupt)
    }

    fn push(&mut self, payload: &[u8]) -> Result<(), SaciError> {
        match self.push_inner(payload) {
            // Bad data is isolated. An error that may clear on its own, such as
            // a registry outage, says nothing about the payload: it must reach
            // the source, which retries the window instead of moving past it.
            Err(error) if self.skip_corrupt && !error.is_retryable() => {
                self.corrupt.push(CorruptRecord {
                    format: "avro",
                    payload: payload.to_vec(),
                    error: error.to_string(),
                });
                Ok(())
            }
            result => result,
        }
    }

    fn flush(&mut self) -> Result<Option<RecordBatch>, SaciError> {
        // Only the active framing's decoder can hold rows: every switch banks
        // the one it leaves.
        if let Some(framing) = self.active {
            self.bank(framing)?;
        }
        let batch = match self.pending.len() {
            0 => return Ok(None),
            1 => self.pending.pop().expect("one banked batch"),
            _ => {
                let schema = self.pending[0].schema();
                let folded = concat_batches(&schema, self.pending.iter())
                    .map_err(|e| SaciError::generic(format!("avro: concatenating batches: {e}")))?;
                self.pending.clear();
                folded
            }
        };
        // Every banked batch is already on the declared schema.
        if batch.schema_ref().fields() == self.declared.fields() {
            Ok(Some(batch))
        } else {
            project(batch, &self.declared).map(Some)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::Duration;

    use arrow_array::{Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, StringArray};
    use arrow_schema::{DataType, Field};
    use tempfile::NamedTempFile;

    use super::super::registry::test_support::spawn_mock_server;

    use super::*;

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("total", DataType::Float64, false),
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

    /// One row carrying `id`, so an arrival order is observable.
    fn one_row(id: i64) -> RecordBatch {
        RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from_iter_values([id])),
                Arc::new(Float64Array::from_iter_values([id as f64])),
            ],
        )
        .expect("batch")
    }

    fn options(source: &str) -> ConfigValue {
        crate::codec::from_kdl_str(source).expect("parse kdl")
    }

    fn write_ocf(codec: &dyn Codec, batches: &[RecordBatch]) -> NamedTempFile {
        write_ocf_with(codec, schema(), batches)
    }

    /// The same, for a file whose own schema is not the two-column default.
    fn write_ocf_with(
        codec: &dyn Codec,
        schema: Arc<Schema>,
        batches: &[RecordBatch],
    ) -> NamedTempFile {
        let file = NamedTempFile::new().expect("temp file");
        let mut writer = codec
            .open_writer(Box::new(file.reopen().expect("reopen for write")), schema)
            .expect("writer opens");
        for batch in batches {
            writer.write_batch(batch).expect("write");
        }
        writer.finish().expect("finish flushes the last block");
        file
    }

    fn read_all(codec: &dyn Codec, file: &NamedTempFile) -> Vec<RecordBatch> {
        let mut reader = codec
            .open_reader(file.reopen().expect("reopen").into(), None)
            .expect("reader opens");
        let mut batches = Vec::new();
        while let Some(batch) = reader.next_batch().expect("read") {
            batches.push(batch);
        }
        batches
    }

    /// Every `id` then every `total`, in the order they were read.
    fn columns(batches: &[RecordBatch]) -> (Vec<i64>, Vec<f64>) {
        let mut ids = Vec::new();
        let mut totals = Vec::new();
        for batch in batches {
            ids.extend(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("id is Int64")
                    .values(),
            );
            totals.extend(
                batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .expect("total is Float64")
                    .values(),
            );
        }
        (ids, totals)
    }

    #[test]
    fn a_write_then_read_round_trip_preserves_every_row() {
        let codec = AvroCodec::default();
        let file = write_ocf(&codec, &[batch(2), batch(3)]);
        let (ids, totals) = columns(&read_all(&codec, &file));
        assert_eq!(ids, vec![0, 1, 0, 1, 2]);
        assert_eq!(totals, vec![0.0, 1.5, 0.0, 1.5, 3.0]);
    }

    #[test]
    fn the_schema_comes_from_the_file() {
        let codec = AvroCodec::default();
        let file = write_ocf(&codec, &[batch(4)]);
        let reader = codec
            .open_reader(file.reopen().expect("reopen").into(), None)
            .expect("reader opens");
        let schema = reader.schema();
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(schema.field(1).name(), "total");
        assert_eq!(schema.field(1).data_type(), &DataType::Float64);
    }

    /// The file's own three columns: one more than `schema` projects onto.
    fn wide_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("total", DataType::Float64, false),
            Field::new("note", DataType::Utf8, false),
        ]))
    }

    fn wide_batch(rows: i64) -> RecordBatch {
        let notes = StringArray::from_iter_values((0..rows).map(|i| format!("n{i}")));
        RecordBatch::try_new(
            wide_schema(),
            vec![
                Arc::new(Int64Array::from_iter_values(0..rows)),
                Arc::new(Float64Array::from_iter_values(
                    (0..rows).map(|i| i as f64 * 1.5),
                )),
                Arc::new(notes),
            ],
        )
        .expect("batch")
    }

    #[test]
    fn a_declared_schema_projects_a_wider_file() {
        let file = write_ocf_with(&AvroCodec::default(), wide_schema(), &[wide_batch(3)]);
        let mut reader = AvroCodec::default()
            .open_reader(file.reopen().expect("reopen").into(), Some(schema()))
            .expect("a declared schema is a projection target");

        assert_eq!(reader.schema(), schema(), "the declared schema governs");
        let batch = reader.next_batch().expect("read").expect("one batch");
        assert_eq!(batch.num_columns(), 2);
        assert!(
            batch.schema().field_with_name("note").is_err(),
            "the unprojected column is gone"
        );
        let (ids, totals) = columns(std::slice::from_ref(&batch));
        assert_eq!(ids, vec![0, 1, 2]);
        assert_eq!(totals, vec![0.0, 1.5, 3.0]);
    }

    #[test]
    fn a_declared_type_narrower_than_avro_is_cast_back_on_the_read_surface() {
        // `int8` travels as Avro `int`, so the file hands back an `Int32`.
        let sent = RecordBatch::try_new(
            narrow_schema(),
            vec![Arc::new(Int8Array::from(vec![1i8, 2, 3]))],
        )
        .expect("batch");
        let file = write_ocf_with(&AvroCodec::default(), narrow_schema(), &[sent]);

        let mut reader = AvroCodec::default()
            .open_reader(file.reopen().expect("reopen").into(), Some(narrow_schema()))
            .expect("reader opens");
        let batch = reader.next_batch().expect("read").expect("one batch");
        assert_eq!(batch.schema(), narrow_schema());
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int8Array>()
                .expect("id narrowed back to Int8")
                .values(),
            &[1, 2, 3]
        );
    }

    #[test]
    fn a_declared_column_the_file_lacks_is_an_error_naming_it() {
        let declared = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("missing", DataType::Int64, false),
        ]));
        let file = write_ocf(&AvroCodec::default(), &[batch(1)]);

        let mut reader = AvroCodec::default()
            .open_reader(file.reopen().expect("reopen").into(), Some(declared))
            .expect("the container opens; the projection applies per batch");
        let Err(err) = reader.next_batch() else {
            panic!("the file carries no 'missing' column");
        };
        assert!(err.message().contains("missing"), "got: {err}");
    }

    #[test]
    fn a_run_that_writes_no_batch_still_leaves_a_readable_file() {
        let codec = AvroCodec::default();
        let file = write_ocf(&codec, &[]);
        let mut reader = codec
            .open_reader(file.reopen().expect("reopen").into(), None)
            .expect("the header alone is a readable file");
        assert!(reader.next_batch().expect("read").is_none());
    }

    #[test]
    fn a_deflate_file_round_trips() {
        let codec = AvroCodec::new().compression(AvroCompression::Deflate);
        let file = write_ocf(&codec, &[batch(64)]);
        // The compression codec comes from the header, so the reader needs none of its own.
        let (ids, _) = columns(&read_all(&AvroCodec::default(), &file));
        assert_eq!(ids, (0..64).collect::<Vec<_>>());
    }

    #[test]
    fn a_snappy_file_round_trips() {
        let codec = AvroCodec::new().compression(AvroCompression::Snappy);
        let file = write_ocf(&codec, &[batch(64)]);
        let (ids, _) = columns(&read_all(&AvroCodec::default(), &file));
        assert_eq!(ids, (0..64).collect::<Vec<_>>());
    }

    #[test]
    fn a_zstd_file_round_trips() {
        let codec = AvroCodec::new().compression(AvroCompression::Zstd);
        let file = write_ocf(&codec, &[batch(64)]);
        let (ids, _) = columns(&read_all(&AvroCodec::default(), &file));
        assert_eq!(ids, (0..64).collect::<Vec<_>>());
    }

    #[test]
    fn an_in_memory_document_reads_the_same_batches_as_a_file() {
        let codec = AvroCodec::new().compression(AvroCompression::Deflate);
        let file = write_ocf(&codec, &[batch(16), batch(8)]);
        let bytes = std::fs::read(file.path()).expect("read back");

        let from_file = read_all(&AvroCodec::new(), &file);
        let mut reader = AvroCodec::new()
            .open_reader(bytes.clone().into(), None)
            .expect("reader opens");
        let mut from_memory = Vec::new();
        while let Some(batch) = reader.next_batch().expect("read") {
            from_memory.push(batch);
        }
        assert_eq!(
            from_file.iter().map(RecordBatch::num_rows).sum::<usize>(),
            24
        );
        assert_eq!(from_file, from_memory);

        // A declared schema projects the memory variant the way it does a file.
        let projected = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let mut reader = AvroCodec::new()
            .open_reader(bytes.into(), Some(Arc::clone(&projected)))
            .expect("reader opens");
        let first = reader.next_batch().expect("read").expect("one batch");
        assert_eq!(first.schema(), projected);
    }

    #[test]
    fn the_factory_reads_compression_and_schema_id_off_its_options_table() {
        let codec = AvroCodecFactory
            .build(&options("compression \"zstd\"\nschema_id 42\n"))
            .expect("build");
        assert_eq!(codec.format(), "avro");
        assert_eq!(AvroCodecFactory.format_name(), "avro");

        // The compression codec reaches the container file header.
        let file = write_ocf(codec.as_ref(), &[batch(64)]);
        let (ids, _) = columns(&read_all(&AvroCodec::default(), &file));
        assert_eq!(ids, (0..64).collect::<Vec<_>>());

        // The registry id reaches every payload's prefix.
        let payloads = codec.encode_messages(&batch(1)).expect("encode");
        assert_eq!(payloads[0][0], 0x00);
        assert_eq!(&payloads[0][1..5], &42u32.to_be_bytes());
    }

    #[test]
    fn an_unsupported_compression_is_a_configuration_error() {
        let Err(err) = AvroCodecFactory.build(&options("compression \"bzip2\"")) else {
            panic!("bzip2 is not a codec this build can write");
        };
        assert_eq!(err.category(), "configuration");
        assert!(
            err.message().contains("null, deflate, snappy, zstd"),
            "got: {err}"
        );
    }

    #[test]
    fn a_non_string_compression_is_a_configuration_error() {
        let Err(err) = AvroCodecFactory.build(&options("compression 7")) else {
            panic!("compression must be a string");
        };
        assert_eq!(err.category(), "configuration");
        assert!(err.message().contains("must be a string"), "got: {err}");
    }

    #[test]
    fn a_non_integer_schema_id_is_a_configuration_error() {
        let Err(err) = AvroCodecFactory.build(&options("schema_id \"42\"")) else {
            panic!("schema_id must be an integer");
        };
        assert_eq!(err.category(), "configuration");
        assert!(err.message().contains("must be an integer"), "got: {err}");
    }

    #[test]
    fn a_schema_id_wider_than_u32_is_a_configuration_error() {
        let Err(err) = AvroCodecFactory.build(&options("schema_id 4294967296")) else {
            panic!("a Confluent registry id is a u32");
        };
        assert_eq!(err.category(), "configuration");
        assert!(err.message().contains("fit in a u32"), "got: {err}");
    }

    #[test]
    fn an_option_the_format_does_not_read_is_a_configuration_error() {
        let Err(err) = AvroCodecFactory.build(&options("schema_ids 42")) else {
            panic!("a misspelled option must not be dropped");
        };
        assert_eq!(err.category(), "configuration");
        assert_eq!(err.message(), "avro: unknown option 'schema_ids'");
    }

    #[test]
    fn the_media_type_is_the_avro_specifications() {
        assert_eq!(AvroCodec::new().media_type(), Some("avro/binary"));
    }

    #[test]
    fn encoding_emits_one_message_per_row() {
        let codec = AvroCodec::default();
        assert_eq!(codec.message_shape(), Some(MessageShape::PerRow));
        let payloads = codec.encode_messages(&batch(3)).expect("encode");
        assert_eq!(payloads.len(), 3);
        for payload in &payloads {
            assert_eq!(&payload[..2], &[0xC3, 0x01], "single-object magic");
        }
    }

    #[test]
    fn a_window_of_messages_decodes_into_one_batch() {
        let codec = AvroCodec::default();
        let payloads = codec.encode_messages(&batch(3)).expect("encode");
        let mut decoder = codec.open_message_decoder(schema()).expect("decoder opens");
        for payload in &payloads {
            decoder.push(payload).expect("push");
        }
        let decoded = decoder.flush().expect("flush").expect("one batch");
        assert_eq!(decoded.num_rows(), 3);
        let (ids, totals) = columns(std::slice::from_ref(&decoded));
        assert_eq!(ids, vec![0, 1, 2]);
        assert_eq!(totals, vec![0.0, 1.5, 3.0]);
        assert!(
            decoder.flush().expect("flush").is_none(),
            "the window reset"
        );
    }

    #[test]
    fn a_window_wider_than_one_decoder_batch_decodes_into_one_batch() {
        let codec = AvroCodec::default();
        let payloads = codec.encode_messages(&batch(2_500)).expect("encode");
        let mut decoder = codec.open_message_decoder(schema()).expect("decoder opens");
        for payload in &payloads {
            decoder.push(payload).expect("push");
        }
        let decoded = decoder.flush().expect("flush").expect("one batch");
        assert_eq!(
            decoded.num_rows(),
            2_500,
            "the decoder's 1024-row batch must not truncate the window"
        );
        let (ids, _) = columns(std::slice::from_ref(&decoded));
        assert_eq!(ids, (0..2_500).collect::<Vec<_>>());
    }

    #[test]
    fn a_confluent_framed_payload_carries_the_schema_id() {
        let codec = AvroCodec::new().schema_id(42);
        let payloads = codec.encode_messages(&batch(2)).expect("encode");
        for payload in &payloads {
            assert_eq!(payload[0], 0x00, "Confluent magic");
            assert_eq!(&payload[1..5], &42u32.to_be_bytes());
        }
        let mut decoder = codec.open_message_decoder(schema()).expect("decoder opens");
        for payload in &payloads {
            decoder.push(payload).expect("push");
        }
        let decoded = decoder.flush().expect("flush").expect("one batch");
        let (ids, _) = columns(std::slice::from_ref(&decoded));
        assert_eq!(ids, vec![0, 1]);
    }

    #[test]
    fn a_mixed_framing_window_decodes_in_arrival_order() {
        let single_object = AvroCodec::default();
        let confluent = AvroCodec::new().schema_id(7);

        let first = single_object
            .encode_messages(&one_row(1))
            .expect("encode")
            .remove(0);
        let second = confluent
            .encode_messages(&one_row(2))
            .expect("encode")
            .remove(0);
        let third = single_object
            .encode_messages(&one_row(3))
            .expect("encode")
            .remove(0);

        let mut decoder = confluent
            .open_message_decoder(schema())
            .expect("decoder opens");
        for payload in [&first, &second, &third] {
            decoder.push(payload).expect("push");
        }
        let decoded = decoder.flush().expect("flush").expect("one batch");
        let (ids, _) = columns(std::slice::from_ref(&decoded));
        assert_eq!(ids, vec![1, 2, 3], "framing switches keep arrival order");
    }

    #[test]
    fn a_confluent_payload_without_a_schema_id_names_the_option() {
        let payload = AvroCodec::new()
            .schema_id(7)
            .encode_messages(&one_row(1))
            .expect("encode")
            .remove(0);
        let mut decoder = AvroCodec::default()
            .open_message_decoder(schema())
            .expect("decoder opens");
        let Err(err) = decoder.push(&payload) else {
            panic!("a registry id cannot be resolved without one in config");
        };
        assert_eq!(err.category(), "configuration");
        assert!(err.message().contains("schema_id"), "got: {err}");
    }

    #[test]
    fn an_unknown_confluent_id_is_a_decode_error() {
        let payload = AvroCodec::new()
            .schema_id(9)
            .encode_messages(&one_row(1))
            .expect("encode")
            .remove(0);
        let mut decoder = AvroCodec::new()
            .schema_id(7)
            .open_message_decoder(schema())
            .expect("decoder opens");
        let Err(err) = decoder.push(&payload) else {
            panic!("id 9 is not the id this decoder resolves");
        };
        assert!(err.message().contains("Unknown fingerprint"), "got: {err}");
    }

    #[test]
    fn a_payload_that_is_not_framed_is_a_decode_error() {
        let mut decoder = AvroCodec::default()
            .open_message_decoder(schema())
            .expect("decoder opens");
        let Err(err) = decoder.push(b"not avro") else {
            panic!("an unframed payload has no schema to decode against");
        };
        assert!(err.message().contains("not framed"), "got: {err}");
    }

    #[test]
    fn an_empty_payload_is_a_decode_error() {
        let mut decoder = AvroCodec::default()
            .open_message_decoder(schema())
            .expect("decoder opens");
        let Err(err) = decoder.push(b"") else {
            panic!("an empty payload carries no record");
        };
        assert!(err.message().contains("empty payload"), "got: {err}");
    }

    /// `int8` has no Avro form of its own: it travels as `int`.
    fn narrow_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int8, false)]))
    }

    #[test]
    fn a_declared_type_narrower_than_avro_is_cast_back() {
        let codec = AvroCodec::default();
        let sent = RecordBatch::try_new(
            narrow_schema(),
            vec![Arc::new(Int8Array::from(vec![1i8, 2, 3]))],
        )
        .expect("batch");
        let payloads = codec.encode_messages(&sent).expect("encode");
        let mut decoder = codec
            .open_message_decoder(narrow_schema())
            .expect("decoder opens");
        for payload in &payloads {
            decoder.push(payload).expect("push");
        }
        let decoded = decoder.flush().expect("flush").expect("one batch");
        assert_eq!(decoded.schema(), narrow_schema());
        assert_eq!(
            decoded
                .column(0)
                .as_any()
                .downcast_ref::<Int8Array>()
                .expect("id narrowed back to Int8")
                .values(),
            &[1, 2, 3]
        );
    }

    #[test]
    fn a_value_that_does_not_fit_the_declared_type_is_an_error() {
        // An Arrow `int32` and an Arrow `int8` share one Avro form, `int`, so
        // this payload's fingerprint resolves against the narrow declaration.
        let wide = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let sent =
            RecordBatch::try_new(wide, vec![Arc::new(Int32Array::from(vec![400]))]).expect("batch");
        let codec = AvroCodec::default();
        let payloads = codec.encode_messages(&sent).expect("encode");
        let mut decoder = codec
            .open_message_decoder(narrow_schema())
            .expect("decoder opens");
        for payload in &payloads {
            decoder.push(payload).expect("push");
        }
        let Err(err) = decoder.flush() else {
            panic!("400 does not fit an int8");
        };
        assert!(err.message().contains("casting"), "got: {err}");
    }

    #[test]
    fn confluent_registry_registers_and_evolves_mixed_writer_schemas_on_decode() {
        use arrow_array::Array;
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::sync::{Arc, Mutex};

        let store: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let store_srv = Arc::clone(&store);
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock registry");
        let addr = listener.local_addr().unwrap();

        std::thread::spawn(move || {
            for stream in listener.incoming().take(12) {
                let Ok(mut stream) = stream else {
                    break;
                };
                let mut buf = [0u8; 8192];
                let n = stream.read(&mut buf).unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                let req_line = req.lines().next().unwrap_or("");
                let mut parts = req_line.split_whitespace();
                let method = parts.next().unwrap_or("GET");
                let path = parts.next().unwrap_or("/");
                let body = req.split("\r\n\r\n").nth(1).unwrap_or("");

                let (status, resp_body) = if method == "POST" && path == "/subjects/ev/versions" {
                    let v: serde_json::Value = serde_json::from_str(body).unwrap();
                    let schema_str = v["schema"].as_str().unwrap().to_string();
                    let mut guard = store_srv.lock().unwrap();
                    guard.push(schema_str);
                    let id = guard.len();
                    (200, format!(r#"{{"id":{id}}}"#))
                } else if method == "GET" && path.starts_with("/schemas/ids/") {
                    let id: usize = path
                        .trim_start_matches("/schemas/ids/")
                        .parse()
                        .unwrap_or(0);
                    let guard = store_srv.lock().unwrap();
                    if let Some(s) = guard.get(id.saturating_sub(1)) {
                        (200, serde_json::json!({ "schema": s }).to_string())
                    } else {
                        (404, "{}".to_string())
                    }
                } else {
                    (404, "{}".to_string())
                };

                let reply = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                    resp_body.len()
                );
                let _ = stream.write_all(reply.as_bytes());
                let _ = stream.flush();
            }
        });

        let endpoint = format!("http://{addr}");
        let writer_v1_schema =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let writer_v2_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("note", DataType::Utf8, true),
        ]));
        let consumer_schema = Arc::clone(&writer_v2_schema);

        let writer_codec = AvroCodec::new()
            .schema_registry(SchemaRegistryConfig::confluent(&endpoint).with_subject("ev"));

        let b1 = RecordBatch::try_new(writer_v1_schema, vec![Arc::new(Int32Array::from(vec![10]))])
            .unwrap();
        let b2 = RecordBatch::try_new(
            writer_v2_schema,
            vec![
                Arc::new(Int64Array::from(vec![20])),
                Arc::new(StringArray::from(vec![Some("v2")])),
            ],
        )
        .unwrap();

        let p1 = writer_codec
            .encode_messages(&b1)
            .expect("encode v1")
            .remove(0);
        let p2 = writer_codec
            .encode_messages(&b2)
            .expect("encode v2")
            .remove(0);
        assert_eq!(&p1[..5], &[0x00, 0, 0, 0, 1]);
        assert_eq!(&p2[..5], &[0x00, 0, 0, 0, 2]);

        let consumer_codec =
            AvroCodec::new().schema_registry(SchemaRegistryConfig::confluent(endpoint));
        let mut decoder = consumer_codec
            .open_message_decoder(Arc::clone(&consumer_schema))
            .expect("decoder opens");
        decoder.push(&p1).expect("push v1");
        decoder.push(&p2).expect("push v2");
        let decoded = decoder.flush().expect("flush").expect("batch");

        assert_eq!(decoded.schema(), consumer_schema);
        assert_eq!(decoded.num_rows(), 2);
        assert_eq!(
            decoded
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
            &[10i64, 20]
        );
        let notes = decoded
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(notes.is_null(0));
        assert_eq!(notes.value(1), "v2");
    }

    #[test]
    fn avro_batch_reader_isolates_unprojectable_batch_when_skip_corrupt_enabled() {
        let writer_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let tmp = NamedTempFile::new().expect("temp file");
        let mut writer = AvroCodec::new()
            .open_writer(Box::new(tmp.reopen().unwrap()), writer_schema.clone())
            .expect("open writer");
        let bad_batch = RecordBatch::try_new(
            writer_schema,
            vec![Arc::new(StringArray::from(vec!["not-an-int"]))],
        )
        .unwrap();
        writer.write_batch(&bad_batch).unwrap();
        writer.finish().unwrap();

        let expected_int_schema =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let mut reader = AvroCodec::new()
            .open_reader(
                ReadInput::File(tmp.reopen().unwrap()),
                Some(expected_int_schema),
            )
            .expect("open reader");
        reader.set_skip_corrupt(true);
        assert!(reader.next_batch().expect("skips bad batch").is_none());
        let corrupt = reader.drain_corrupt();
        assert_eq!(corrupt.len(), 1);
        assert_eq!(corrupt[0].format, "avro");
    }

    #[test]
    fn avro_message_decoder_isolates_unprojectable_payload_at_end_of_window() {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::sync::{Arc, Mutex};

        let store: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let store_srv = Arc::clone(&store);
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock registry");
        let addr = listener.local_addr().unwrap();

        std::thread::spawn(move || {
            for stream in listener.incoming().take(10) {
                let Ok(mut stream) = stream else {
                    break;
                };
                let mut buf = [0u8; 8192];
                let n = stream.read(&mut buf).unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                let req_line = req.lines().next().unwrap_or("");
                let mut parts = req_line.split_whitespace();
                let method = parts.next().unwrap_or("GET");
                let path = parts.next().unwrap_or("/");
                let body = req.split("\r\n\r\n").nth(1).unwrap_or("");

                let (status, resp_body) = if method == "POST" && path == "/subjects/ev/versions" {
                    let v: serde_json::Value = serde_json::from_str(body).unwrap();
                    let schema_str = v["schema"].as_str().unwrap().to_string();
                    let mut guard = store_srv.lock().unwrap();
                    guard.push(schema_str);
                    let id = guard.len();
                    (200, format!(r#"{{"id":{id}}}"#))
                } else if method == "GET" && path.starts_with("/schemas/ids/") {
                    let id: usize = path
                        .trim_start_matches("/schemas/ids/")
                        .parse()
                        .unwrap_or(0);
                    let guard = store_srv.lock().unwrap();
                    if let Some(s) = guard.get(id.saturating_sub(1)) {
                        (200, serde_json::json!({ "schema": s }).to_string())
                    } else {
                        (404, "{}".to_string())
                    }
                } else {
                    (404, "{}".to_string())
                };

                let reply = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                    resp_body.len()
                );
                let _ = stream.write_all(reply.as_bytes());
                let _ = stream.flush();
            }
        });

        let endpoint = format!("http://{addr}");
        let valid_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let bad_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));

        let writer_codec = AvroCodec::new()
            .schema_registry(SchemaRegistryConfig::confluent(&endpoint).with_subject("ev"));

        let valid_batch = RecordBatch::try_new(
            Arc::clone(&valid_schema),
            vec![Arc::new(Int64Array::from(vec![42]))],
        )
        .unwrap();
        let bad_batch = RecordBatch::try_new(
            bad_schema,
            vec![Arc::new(StringArray::from(vec!["not-an-int"]))],
        )
        .unwrap();

        let valid_payload = writer_codec
            .encode_messages(&valid_batch)
            .expect("encode valid")
            .remove(0);
        let bad_payload = writer_codec
            .encode_messages(&bad_batch)
            .expect("encode bad")
            .remove(0);

        let consumer_codec =
            AvroCodec::new().schema_registry(SchemaRegistryConfig::confluent(endpoint));
        let mut decoder = consumer_codec
            .open_message_decoder(Arc::clone(&valid_schema))
            .expect("open message decoder");
        decoder.set_skip_corrupt(true);
        decoder.push(&valid_payload).expect("valid message pushes");
        decoder
            .push(&bad_payload)
            .expect("unprojectable payload must be isolated inside push");
        let out = decoder
            .flush()
            .expect("flush succeeds")
            .expect("valid batch preserved");
        assert_eq!(
            out.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
            &[42]
        );
        let corrupt = decoder.drain_corrupt();
        assert_eq!(corrupt.len(), 1);
        assert_eq!(corrupt[0].format, "avro");
    }

    /// Break the first record of the first block so it no longer decodes: its
    /// first byte becomes the zig-zag encoding of -1, which no string length
    /// is. Every block ends with the sync marker the header also carries, so
    /// the marker is read off the last 16 bytes and found again in the header.
    fn break_first_record(bytes: &mut [u8]) {
        let marker = bytes[bytes.len() - 16..].to_vec();
        let header_end = bytes
            .windows(16)
            .position(|window| window == marker.as_slice())
            .expect("the header carries the sync marker")
            + 16;
        // The block: record count and byte size, one varint byte each here, then the data.
        bytes[header_end + 2] = 0x01;
    }

    #[test]
    fn a_read_error_under_skip_corrupt_ends_the_file_with_one_corrupt_record() {
        let text = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let sent = RecordBatch::try_new(
            Arc::clone(&text),
            vec![Arc::new(StringArray::from(vec!["aa", "bb"]))],
        )
        .expect("batch");
        let file = write_ocf_with(&AvroCodec::default(), text, &[sent]);
        let mut bytes = std::fs::read(file.path()).expect("read back");
        break_first_record(&mut bytes);

        let mut strict = AvroCodec::default()
            .open_reader(bytes.clone().into(), None)
            .expect("reader opens");
        strict
            .next_batch()
            .expect_err("the broken record is a read error, not an empty file");

        let mut reader = AvroCodec::default()
            .open_reader(bytes.into(), None)
            .expect("reader opens");
        reader.set_skip_corrupt(true);
        // The loop this guards never returns, so it runs where it can be abandoned.
        let (done, outcome) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let first = reader.next_batch().map(|batch| batch.is_some());
            let corrupt = reader.drain_corrupt();
            let second = reader.next_batch().map(|batch| batch.is_some());
            let _ = done.send((first, corrupt, second));
        });
        let (first, corrupt, second) = outcome
            .recv_timeout(Duration::from_secs(3))
            .expect("next_batch must terminate on a read error");
        assert!(!first.expect("skip mode isolates the error"));
        assert_eq!(corrupt.len(), 1, "the file ends at its first read error");
        assert!(
            corrupt[0].error.starts_with("avro: read error"),
            "got: {}",
            corrupt[0].error
        );
        assert!(!second.expect("the reader stays finished"));
    }

    #[test]
    fn a_value_that_does_not_fit_costs_only_its_own_row_on_the_read_surface() {
        let file_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("qty", DataType::Int32, false),
        ]));
        let declared = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("qty", DataType::Int16, false),
        ]));
        let sent = RecordBatch::try_new(
            Arc::clone(&file_schema),
            vec![
                Arc::new(Int64Array::from(vec![10, 20, 30])),
                Arc::new(Int32Array::from(vec![1, 70_000, 3])),
            ],
        )
        .expect("batch");
        let file = write_ocf_with(&AvroCodec::default(), file_schema, &[sent]);

        let mut reader = AvroCodec::default()
            .open_reader(
                file.reopen().expect("reopen").into(),
                Some(Arc::clone(&declared)),
            )
            .expect("reader opens");
        reader.set_skip_corrupt(true);
        let batch = reader
            .next_batch()
            .expect("read")
            .expect("the valid rows of the batch survive");
        assert_eq!(batch.schema(), declared);
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id");
        let qty = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int16Array>()
            .expect("qty");
        assert_eq!(ids.values(), &[10, 30]);
        assert_eq!(qty.values(), &[1, 3]);
        assert!(reader.next_batch().expect("read").is_none());

        let corrupt = reader.drain_corrupt();
        assert_eq!(corrupt.len(), 1);
        // The payload keeps the rejected row as an Arrow IPC stream, in the file's own types.
        let mut rejected = arrow_ipc::reader::StreamReader::try_new(
            std::io::Cursor::new(corrupt[0].payload.clone()),
            None,
        )
        .expect("the payload is an IPC stream");
        let rows = rejected.next().expect("one batch").expect("decodes");
        assert_eq!(rows.num_rows(), 1);
        let id = rows
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id");
        let qty = rows
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("qty");
        assert_eq!((id.value(0), qty.value(0)), (20, 70_000));
    }

    /// A Confluent registry over loopback: `POST /subjects/{subject}/versions`
    /// numbers each schema from 1, `GET /schemas/ids/{n}` returns it.
    fn confluent_registry(subject: &'static str) -> String {
        let store: Mutex<Vec<String>> = Mutex::new(Vec::new());
        let (endpoint, _) = spawn_mock_server(move |method, path, body| {
            let mut store = store.lock().unwrap();
            if method == "POST" && path == format!("/subjects/{subject}/versions") {
                let request: serde_json::Value = serde_json::from_str(body).unwrap();
                store.push(request["schema"].as_str().unwrap().to_string());
                (200, format!(r#"{{"id":{}}}"#, store.len()))
            } else if let Some(id) = path.strip_prefix("/schemas/ids/") {
                match id.parse::<usize>().ok().and_then(|n| store.get(n - 1)) {
                    Some(schema) => (200, serde_json::json!({ "schema": schema }).to_string()),
                    None => (404, "{}".to_string()),
                }
            } else {
                (404, "{}".to_string())
            }
        });
        endpoint
    }

    #[test]
    fn a_window_mixing_single_object_and_registry_framing_concatenates() {
        let endpoint = confluent_registry("ev");
        let narrow = Arc::new(Schema::new(vec![Field::new("id", DataType::Int16, false)]));
        let sent = |value: i16| {
            RecordBatch::try_new(
                Arc::clone(&narrow),
                vec![Arc::new(Int16Array::from(vec![value]))],
            )
            .expect("batch")
        };
        let single_object = AvroCodec::default()
            .encode_messages(&sent(1))
            .expect("encode")
            .remove(0);
        let confluent = AvroCodec::new()
            .schema_registry(SchemaRegistryConfig::confluent(&endpoint).with_subject("ev"))
            .encode_messages(&sent(2))
            .expect("encode")
            .remove(0);

        let consumer = AvroCodec::new().schema_registry(SchemaRegistryConfig::confluent(endpoint));
        let mut decoder = consumer
            .open_message_decoder(Arc::clone(&narrow))
            .expect("decoder opens");
        decoder.push(&single_object).expect("push single-object");
        decoder.push(&confluent).expect("push confluent");
        let decoded = decoder
            .flush()
            .expect("both framings land on the declared schema")
            .expect("one batch");
        assert_eq!(decoded.schema(), narrow);
        let ids = decoded
            .column(0)
            .as_any()
            .downcast_ref::<Int16Array>()
            .expect("id");
        assert_eq!(ids.values(), &[1, 2]);
    }

    #[test]
    fn an_unprojectable_static_payload_is_isolated_and_the_window_survives() {
        let wide = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let sent = RecordBatch::try_new(wide, vec![Arc::new(Int32Array::from(vec![1, 400, 3]))])
            .expect("batch");
        let codec = AvroCodec::default();
        let payloads = codec.encode_messages(&sent).expect("encode");

        // 400 does not fit the declared int8.
        let mut decoder = codec
            .open_message_decoder(narrow_schema())
            .expect("decoder opens");
        decoder.set_skip_corrupt(true);
        for payload in &payloads {
            decoder
                .push(payload)
                .expect("an unprojectable payload is isolated");
        }
        let decoded = decoder.flush().expect("flush").expect("the valid rows");
        let ids = decoded
            .column(0)
            .as_any()
            .downcast_ref::<Int8Array>()
            .expect("id");
        assert_eq!(ids.values(), &[1, 3]);
        let corrupt = decoder.drain_corrupt();
        assert_eq!(corrupt.len(), 1);
        assert_eq!(corrupt[0].payload, payloads[1]);
    }

    #[test]
    fn a_bad_payload_in_a_long_window_costs_only_itself() {
        let codec = AvroCodec::default();
        let good = codec.encode_messages(&batch(2_500)).expect("encode");
        // The body stops short, which leaves a decoder mid-record.
        let truncated = good[0][..good[0].len() - 3].to_vec();
        let unframed = b"not avro".to_vec();

        let mut decoder = codec.open_message_decoder(schema()).expect("decoder opens");
        decoder.set_skip_corrupt(true);
        let mut bad = Vec::new();
        for (index, payload) in good.iter().enumerate() {
            // Bad payloads land before, inside and across the decoder's 1024-row batches.
            if index % 400 == 399 {
                for payload in [&truncated, &unframed] {
                    decoder.push(payload).expect("isolated");
                    bad.push(payload.clone());
                }
            }
            decoder.push(payload).expect("push");
        }
        let decoded = decoder.flush().expect("flush").expect("one batch");
        let (ids, _) = columns(std::slice::from_ref(&decoded));
        assert_eq!(
            ids,
            (0..2_500).collect::<Vec<_>>(),
            "every good row, in order"
        );
        let corrupt = decoder.drain_corrupt();
        assert_eq!(
            corrupt.into_iter().map(|c| c.payload).collect::<Vec<_>>(),
            bad,
            "every bad payload, once, in arrival order"
        );
    }

    #[test]
    fn a_registry_outage_under_skip_corrupt_is_an_error_not_a_corrupt_record() {
        let json = AvroSchema::try_from(schema().as_ref())
            .expect("avro form")
            .json_string;
        let (endpoint, _) = spawn_mock_server(move |method, path, _| match (method, path) {
            ("GET", "/schemas/ids/1") => (200, serde_json::json!({ "schema": json }).to_string()),
            _ => (503, "{}".to_string()),
        });
        let valid = AvroCodec::new()
            .schema_id(1)
            .encode_messages(&one_row(5))
            .expect("encode")
            .remove(0);
        let consumer = AvroCodec::new().schema_registry(SchemaRegistryConfig::confluent(endpoint));
        let mut decoder = consumer
            .open_message_decoder(schema())
            .expect("decoder opens");
        decoder.set_skip_corrupt(true);
        decoder.push(&valid).expect("a known id decodes");

        // Schema id 9 hits the outage: the window is not handled, so the error must surface.
        let err = decoder
            .push(&[0x00, 0, 0, 0, 9, 0x00])
            .expect_err("an outage is not bad data");
        assert!(err.is_retryable(), "got: {err}");
        assert!(
            decoder.drain_corrupt().is_empty(),
            "nothing is dropped or dead-lettered"
        );
        let decoded = decoder
            .flush()
            .expect("flush")
            .expect("the earlier row survives");
        let (ids, _) = columns(std::slice::from_ref(&decoded));
        assert_eq!(ids, vec![5]);
    }

    #[test]
    fn an_unknown_registry_id_under_skip_corrupt_is_a_corrupt_record() {
        let (endpoint, _) = spawn_mock_server(|_, _, _| (404, "{}".to_string()));
        let consumer = AvroCodec::new().schema_registry(SchemaRegistryConfig::confluent(endpoint));
        let mut decoder = consumer
            .open_message_decoder(schema())
            .expect("decoder opens");
        decoder.set_skip_corrupt(true);
        let payload = [0x00, 0, 0, 0, 9, 0x00];
        decoder.push(&payload).expect("an unknown id is bad data");
        let corrupt = decoder.drain_corrupt();
        assert_eq!(corrupt.len(), 1);
        assert_eq!(corrupt[0].payload, payload);
    }

    #[test]
    fn apicurio_eight_byte_messages_round_trip() {
        let json = AvroSchema::try_from(schema().as_ref())
            .expect("avro form")
            .json_string;
        let (endpoint, _) = spawn_mock_server(move |method, path, _| {
            if method == "POST" && path.contains("/artifacts") {
                (200, r#"{"globalId":9001}"#.to_string())
            } else if method == "GET" && path == "/apis/registry/v2/ids/globalIds/9001" {
                (200, json.clone())
            } else {
                (404, "{}".to_string())
            }
        });
        let codec = AvroCodec::new().schema_registry(
            SchemaRegistryConfig::apicurio(endpoint)
                .with_subject("orders")
                .with_apicurio_eight_byte_id(true),
        );
        let payloads = codec.encode_messages(&batch(3)).expect("encode");
        for payload in &payloads {
            assert_eq!(payload[0], 0x00, "Apicurio magic");
            assert_eq!(&payload[1..9], &9001u64.to_be_bytes());
        }
        let mut decoder = codec.open_message_decoder(schema()).expect("decoder opens");
        for payload in &payloads {
            decoder.push(payload).expect("push");
        }
        let decoded = decoder.flush().expect("flush").expect("one batch");
        let (ids, totals) = columns(std::slice::from_ref(&decoded));
        assert_eq!(ids, vec![0, 1, 2]);
        assert_eq!(totals, vec![0.0, 1.5, 3.0]);
    }

    #[test]
    fn glue_messages_round_trip() {
        let version = Uuid::new_v4();
        let definition: Mutex<Option<String>> = Mutex::new(None);
        let (endpoint, _) = spawn_mock_server(move |_, _, body| {
            let request: serde_json::Value = serde_json::from_str(body).unwrap_or_default();
            let mut definition = definition.lock().unwrap();
            if let Some(registered) = request["SchemaDefinition"].as_str() {
                *definition = Some(registered.to_string());
                (
                    200,
                    serde_json::json!({ "SchemaVersionId": version.to_string() }).to_string(),
                )
            } else {
                (
                    200,
                    serde_json::json!({ "SchemaDefinition": definition.clone() }).to_string(),
                )
            }
        });
        let codec = AvroCodec::new().schema_registry(
            SchemaRegistryConfig::glue(endpoint, "us-east-1")
                .with_glue_names("reg", "orders")
                .with_auth(RegistryAuth::AwsSigV4 {
                    access_key_id: Some("AKIAEXAMPLE".to_string()),
                    secret_access_key: Some("secret".to_string()),
                    session_token: None,
                    region: "us-east-1".to_string(),
                }),
        );
        let payloads = codec.encode_messages(&batch(3)).expect("encode");
        for payload in &payloads {
            assert_eq!(&payload[..2], &[0x03, 0x00], "Glue header version");
            assert_eq!(&payload[2..18], version.as_bytes());
        }
        let mut decoder = codec.open_message_decoder(schema()).expect("decoder opens");
        for payload in &payloads {
            decoder.push(payload).expect("push");
        }
        let decoded = decoder.flush().expect("flush").expect("one batch");
        let (ids, _) = columns(std::slice::from_ref(&decoded));
        assert_eq!(ids, vec![0, 1, 2]);
    }

    #[test]
    fn the_factory_passes_the_apicurio_id_kind_to_the_lookup() {
        let json = AvroSchema::try_from(schema().as_ref())
            .expect("avro form")
            .json_string;
        let (endpoint, _) = spawn_mock_server(move |method, path, _| match (method, path) {
            ("GET", "/apis/registry/v2/ids/contentIds/5") => (200, json.clone()),
            _ => (404, "{}".to_string()),
        });
        let build = |kind: &str| {
            AvroCodecFactory
                .build(&options(&format!(
                    "registry_url \"{endpoint}\"\nregistry_kind \"apicurio\"\n\
                     apicurio_id_kind \"{kind}\"\n"
                )))
                .expect("build")
        };
        // A 4-byte Apicurio payload is framed like a Confluent one.
        let payload = AvroCodec::new()
            .schema_id(5)
            .encode_messages(&one_row(1))
            .expect("encode")
            .remove(0);

        let mut decoder = build("content")
            .open_message_decoder(schema())
            .expect("decoder opens");
        decoder.push(&payload).expect("content id 5 resolves");
        let decoded = decoder.flush().expect("flush").expect("one batch");
        let (ids, _) = columns(std::slice::from_ref(&decoded));
        assert_eq!(ids, vec![1]);

        let mut decoder = build("global")
            .open_message_decoder(schema())
            .expect("decoder opens");
        decoder
            .push(&payload)
            .expect_err("no schema has globalId 5");
    }

    #[test]
    fn a_refused_or_throttled_lookup_is_retried_not_isolated() {
        // Schema id 1 is throttled, id 2 is refused for its credentials.
        let (endpoint, _) = spawn_mock_server(|_, path, _| match path {
            "/schemas/ids/1" => (429, "{}".to_string()),
            _ => (401, "{}".to_string()),
        });
        let codec = AvroCodec::new().schema_registry(SchemaRegistryConfig::confluent(endpoint));
        let mut decoder = codec.open_message_decoder(schema()).expect("decoder opens");
        decoder.set_skip_corrupt(true);
        for id in [1, 2] {
            let payload = AvroCodec::new()
                .schema_id(id)
                .encode_messages(&one_row(1))
                .expect("encode")
                .remove(0);
            let err = decoder.push(&payload).expect_err("the registry refused");
            assert!(err.is_retryable(), "id {id}: {err}");
        }
        assert!(decoder.drain_corrupt().is_empty());
    }

    #[test]
    fn a_truncated_registry_header_is_a_corrupt_record() {
        let confluent = SchemaRegistryConfig::confluent("http://127.0.0.1:1");
        for (config, payload) in [
            (confluent.clone(), vec![0x03, 0x00, 1, 2]),
            (confluent.clone(), vec![0x00, 0, 0]),
            (
                confluent.with_apicurio_eight_byte_id(true),
                vec![0x00, 0, 0, 0, 0],
            ),
        ] {
            let codec = AvroCodec::new().schema_registry(config);
            let mut decoder = codec.open_message_decoder(schema()).expect("decoder opens");
            decoder.set_skip_corrupt(true);
            decoder.push(&payload).expect("isolated");
            let corrupt = decoder.drain_corrupt();
            assert_eq!(corrupt.len(), 1, "{payload:?}");
            assert!(
                corrupt[0].error.contains("truncated"),
                "got: {}",
                corrupt[0].error
            );
        }
    }

    #[test]
    fn registry_options_need_a_registry_url() {
        for key in [
            "subject \"orders\"",
            "registry_kind \"glue\"",
            "auth_bearer_token \"t\"",
        ] {
            let Err(err) = AvroCodecFactory.build(&options(key)) else {
                panic!("{key} without registry_url must be refused");
            };
            assert_eq!(err.category(), "configuration");
            assert!(err.message().contains("needs 'registry_url'"), "got: {err}");
        }
    }

    #[test]
    fn glue_refuses_http_credentials_and_missing_aws_keys() {
        for key in [
            "auth_bearer_token \"t\"",
            "auth_basic_user \"u\"",
            "auth_basic_password \"p\"",
        ] {
            let Err(err) = AvroCodecFactory.build(&options(&format!(
                "registry_url \"http://localhost:1\"\nregistry_kind \"glue\"\n{key}\n"
            ))) else {
                panic!("{key} does not apply to glue");
            };
            assert_eq!(err.category(), "configuration");
            assert!(err.message().contains("SigV4"), "got: {err}");
        }

        let err = require_aws_keys(|key| (key == "AWS_ACCESS_KEY_ID").then(|| "ak".to_string()))
            .expect_err("no secret key");
        assert_eq!(err.category(), "configuration");
        assert!(
            err.message().contains("AWS_SECRET_ACCESS_KEY"),
            "got: {err}"
        );
        require_aws_keys(|_| Some("set".to_string())).expect("both keys set");
    }

    #[test]
    fn a_codec_debug_print_hides_the_registry_password() {
        let codec = AvroCodec::new().schema_registry(
            SchemaRegistryConfig::confluent("http://localhost:1").with_auth(RegistryAuth::Basic {
                username: "u".to_string(),
                password: "hunter2".to_string(),
            }),
        );
        let shown = format!("{codec:?}");
        assert!(!shown.contains("hunter2"), "password leaked: {shown}");
        assert!(shown.contains("[REDACTED]"), "got: {shown}");
    }

    #[test]
    fn an_unknown_apicurio_id_kind_option_is_a_configuration_error() {
        let Err(err) = AvroCodecFactory.build(&options(
            "registry_url \"http://localhost:1\"\nregistry_kind \"apicurio\"\n\
             apicurio_id_kind \"both\"\n",
        )) else {
            panic!("'both' is not an id kind");
        };
        assert_eq!(err.category(), "configuration");
        assert!(err.message().contains("global"), "got: {err}");
    }

    #[test]
    fn a_payload_holding_more_records_than_one_batch_survives_isolation() {
        let codec = AvroCodec::default();
        let int32 = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let encode = |values: Vec<i32>| {
            let sent =
                RecordBatch::try_new(Arc::clone(&int32), vec![Arc::new(Int32Array::from(values))])
                    .expect("batch");
            codec.encode_messages(&sent).expect("encode")
        };
        // 1,100 records in one payload overflow the decoder's 1,024-row batch.
        let values: Vec<i32> = (0..1_100).map(|i| i % 100).collect();
        let multi = encode(values.clone()).concat();
        // 400 does not fit the declared int8.
        let bad = encode(vec![400]).remove(0);
        let tail = encode(vec![7]).remove(0);

        let mut decoder = codec
            .open_message_decoder(narrow_schema())
            .expect("decoder opens");
        decoder.set_skip_corrupt(true);
        for payload in [&multi, &bad, &tail] {
            decoder.push(payload).expect("isolated");
        }
        let decoded = decoder.flush().expect("flush").expect("the valid rows");
        let ids = decoded
            .column(0)
            .as_any()
            .downcast_ref::<Int8Array>()
            .expect("id");
        let expected: Vec<i8> = values.iter().map(|&v| v as i8).chain([7]).collect();
        assert_eq!(ids.values().iter().copied().collect::<Vec<_>>(), expected);
        let corrupt = decoder.drain_corrupt();
        assert_eq!(corrupt.len(), 1);
        assert_eq!(corrupt[0].payload, bad);
    }

    #[test]
    fn a_payload_overflowing_the_decoder_twice_survives_isolation() {
        let codec = AvroCodec::default();
        let int32 = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        // Record 1,500 does not fit the declared int8.
        let values: Vec<i32> = (0..2_100)
            .map(|i| if i == 1_500 { 400 } else { i % 100 })
            .collect();
        let sent = RecordBatch::try_new(int32, vec![Arc::new(Int32Array::from(values.clone()))])
            .expect("batch");
        let rows = codec.encode_messages(&sent).expect("encode");
        let multi = rows.concat();
        // The decoder's batches hold 1,024 records, so the one payload is cut
        // after records 1,024 and 2,048, and the bad record is in the middle part.
        let middle_start: usize = rows[..1_024].iter().map(Vec::len).sum();
        let middle_end = middle_start + rows[1_024..2_048].iter().map(Vec::len).sum::<usize>();

        let mut decoder = codec
            .open_message_decoder(narrow_schema())
            .expect("decoder opens");
        decoder.set_skip_corrupt(true);
        decoder.push(&multi).expect("isolated");
        let decoded = decoder.flush().expect("flush").expect("the valid rows");
        let ids = decoded
            .column(0)
            .as_any()
            .downcast_ref::<Int8Array>()
            .expect("id");
        let expected: Vec<i8> = values[..1_024]
            .iter()
            .chain(&values[2_048..])
            .map(|&v| v as i8)
            .collect();
        assert_eq!(ids.values().iter().copied().collect::<Vec<_>>(), expected);
        let corrupt = decoder.drain_corrupt();
        assert_eq!(corrupt.len(), 1);
        assert_eq!(corrupt[0].payload, multi[middle_start..middle_end]);
    }

    #[test]
    fn a_payload_that_ends_after_its_prefix_is_refused_and_does_not_poison_the_next() {
        // A prefix with no body: single-object is 10 bytes, Confluent 5.
        for (codec, prefix_len) in [
            (AvroCodec::default(), 10),
            (AvroCodec::new().schema_id(7), 5),
        ] {
            let payloads = codec.encode_messages(&batch(2)).expect("encode");
            let prefix_only = &payloads[0][..prefix_len];

            let mut strict = codec.open_message_decoder(schema()).expect("decoder opens");
            strict
                .push(prefix_only)
                .expect_err("a prefix alone is not a record");

            let mut decoder = codec.open_message_decoder(schema()).expect("decoder opens");
            decoder.set_skip_corrupt(true);
            decoder.push(prefix_only).expect("isolated");
            decoder.push(&payloads[1]).expect("push");
            let decoded = decoder.flush().expect("flush").expect("the valid row");
            let (ids, _) = columns(std::slice::from_ref(&decoded));
            assert_eq!(
                ids,
                vec![1],
                "the next record is not read as the missing body"
            );
            let corrupt = decoder.drain_corrupt();
            assert_eq!(corrupt.len(), 1);
            assert_eq!(corrupt[0].payload, prefix_only);
        }
    }
}
