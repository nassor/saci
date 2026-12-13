//! External Avro schema registry clients (Confluent, Apicurio, AWS Glue),
//! compatibility checks, and thread-safe in-memory caching.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use arrow_avro::schema::AvroSchema;
use reqwest::Method;
use ring::{digest, hmac};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::error::SaciError;

/// Which schema registry wire protocol and API dialect to speak.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SchemaRegistryKind {
    /// Confluent Schema Registry REST API + 5-byte prefix (`0x00` + u32 BE).
    #[default]
    Confluent,
    /// Apicurio Registry v2 API + 5-byte or 9-byte prefix (`0x00` + u32/u64 BE).
    Apicurio,
    /// AWS Glue Schema Registry API (SigV4 JSON) + 18-byte header (`0x03 0x00` + UUID).
    Glue,
}

impl SchemaRegistryKind {
    /// Parse a registry kind string (`confluent`, `apicurio`, `glue`).
    pub(crate) fn from_name(raw: &str) -> Result<Self, SaciError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "confluent" => Ok(Self::Confluent),
            "apicurio" => Ok(Self::Apicurio),
            "glue" => Ok(Self::Glue),
            other => Err(SaciError::configuration(format!(
                "avro: unknown registry_kind '{other}'; expected confluent, apicurio or glue"
            ))),
        }
    }
}

/// Which id space an Apicurio payload carries.
///
/// Apicurio numbers the same schema twice: a `globalId` per artifact version
/// and a `contentId` per distinct content. Both start at 1, so an id alone
/// does not say which space it is in; the configuration has to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ApicurioIdKind {
    /// `globalId`, resolved at `/ids/globalIds/{id}`: what the registry
    /// returns for a registered version and what this codec writes.
    #[default]
    Global,
    /// `contentId`, resolved at `/ids/contentIds/{id}`: what the Apicurio
    /// serdes write under `use-id=contentId`.
    Content,
}

impl ApicurioIdKind {
    /// Parse an id kind string (`global`, `content`).
    pub(crate) fn from_name(raw: &str) -> Result<Self, SaciError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "global" => Ok(Self::Global),
            "content" => Ok(Self::Content),
            other => Err(SaciError::configuration(format!(
                "avro: unknown apicurio_id_kind '{other}'; expected global or content"
            ))),
        }
    }

    /// The `/ids/{segment}/{id}` path segment that resolves this kind.
    fn path_segment(self) -> &'static str {
        match self {
            Self::Global => "globalIds",
            Self::Content => "contentIds",
        }
    }

    /// The field of a registration response that carries this kind of id.
    fn response_field(self) -> &'static str {
        match self {
            Self::Global => "globalId",
            Self::Content => "contentId",
        }
    }
}

/// Avro schema compatibility guarantees checked on registration or write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CompatibilityMode {
    /// No compatibility check performed.
    #[default]
    None,
    /// New schema (reader) can read records written by the previous schema.
    Backward,
    /// New schema (reader) can read records written by all previous schemas.
    BackwardTransitive,
    /// Previous schema (reader) can read records written by the new schema.
    Forward,
    /// All previous schemas can read records written by the new schema.
    ForwardTransitive,
    /// Both backward and forward compatible against the previous schema.
    Full,
    /// Both backward and forward compatible against all previous schemas.
    FullTransitive,
}

impl CompatibilityMode {
    /// Parse a compatibility mode string.
    pub(crate) fn from_name(raw: &str) -> Result<Self, SaciError> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "NONE" => Ok(Self::None),
            "BACKWARD" => Ok(Self::Backward),
            "BACKWARD_TRANSITIVE" => Ok(Self::BackwardTransitive),
            "FORWARD" => Ok(Self::Forward),
            "FORWARD_TRANSITIVE" => Ok(Self::ForwardTransitive),
            "FULL" => Ok(Self::Full),
            "FULL_TRANSITIVE" => Ok(Self::FullTransitive),
            other => Err(SaciError::configuration(format!(
                "avro: unknown compatibility '{other}'; expected NONE, BACKWARD, BACKWARD_TRANSITIVE, \
                 FORWARD, FORWARD_TRANSITIVE, FULL, or FULL_TRANSITIVE"
            ))),
        }
    }

    /// Registry API representation of the compatibility level.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "NONE",
            Self::Backward => "BACKWARD",
            Self::BackwardTransitive => "BACKWARD_TRANSITIVE",
            Self::Forward => "FORWARD",
            Self::ForwardTransitive => "FORWARD_TRANSITIVE",
            Self::Full => "FULL",
            Self::FullTransitive => "FULL_TRANSITIVE",
        }
    }

    /// Returns `true` when every historical version must satisfy compatibility.
    #[must_use]
    pub const fn is_transitive(self) -> bool {
        matches!(
            self,
            Self::BackwardTransitive | Self::ForwardTransitive | Self::FullTransitive
        )
    }

    /// AWS Glue Schema Registry `Compatibility` enum string.
    #[must_use]
    pub const fn glue_str(self) -> &'static str {
        match self {
            Self::None => "NONE",
            Self::Backward => "BACKWARD",
            Self::BackwardTransitive => "BACKWARD_ALL",
            Self::Forward => "FORWARD",
            Self::ForwardTransitive => "FORWARD_ALL",
            Self::Full => "FULL",
            Self::FullTransitive => "FULL_ALL",
        }
    }
}

/// Authentication mechanism for an external schema registry.
///
/// `Debug` prints every password, token and AWS secret as `[REDACTED]`.
#[derive(Clone, PartialEq, Eq, Default)]
pub enum RegistryAuth {
    /// Unauthenticated HTTP(S) access.
    #[default]
    None,
    /// HTTP Basic credentials.
    Basic {
        /// Username (API key in Confluent Cloud).
        username: String,
        /// Password (API secret in Confluent Cloud).
        password: String,
    },
    /// HTTP `Authorization: Bearer <token>`.
    Bearer {
        /// Bearer token string.
        token: String,
    },
    /// AWS SigV4 request signing for Glue Schema Registry.
    AwsSigV4 {
        /// Optional static AWS access key ID; falls back to `AWS_ACCESS_KEY_ID`.
        access_key_id: Option<String>,
        /// Optional static AWS secret key; falls back to `AWS_SECRET_ACCESS_KEY`.
        secret_access_key: Option<String>,
        /// Optional STS session token; falls back to `AWS_SESSION_TOKEN`.
        session_token: Option<String>,
        /// AWS signing region (for example `us-east-1`).
        region: String,
    },
}

impl std::fmt::Debug for RegistryAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::None => f.write_str("None"),
            Self::Basic { username, .. } => f
                .debug_struct("Basic")
                .field("username", username)
                .field("password", &"[REDACTED]")
                .finish(),
            Self::Bearer { .. } => f
                .debug_struct("Bearer")
                .field("token", &"[REDACTED]")
                .finish(),
            Self::AwsSigV4 {
                access_key_id,
                secret_access_key,
                session_token,
                region,
            } => f
                .debug_struct("AwsSigV4")
                .field("access_key_id", access_key_id)
                .field(
                    "secret_access_key",
                    &secret_access_key.as_ref().map(|_| "[REDACTED]"),
                )
                .field(
                    "session_token",
                    &session_token.as_ref().map(|_| "[REDACTED]"),
                )
                .field("region", region)
                .finish(),
        }
    }
}

/// Configuration for connecting [`AvroCodec`](super::AvroCodec) to an external
/// schema registry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaRegistryConfig {
    /// Registry protocol / dialect.
    pub kind: SchemaRegistryKind,
    /// Base URL (e.g. `http://localhost:8081` or `https://glue.us-east-1.amazonaws.com`).
    pub endpoint: String,
    /// Subject or artifact ID for registration / lookup on write.
    pub subject: Option<String>,
    /// Register schemas automatically on write when absent from the registry.
    pub auto_register: bool,
    /// Compatibility check mode enforced before registration/write.
    pub compatibility: CompatibilityMode,
    /// Authentication configuration.
    pub auth: RegistryAuth,
    /// Apicurio artifact group (`"default"` by default).
    pub apicurio_group: String,
    /// When `true`, Apicurio frames 8-byte global/content IDs (`0x00` + 8-byte BE u64).
    pub apicurio_eight_byte_id: bool,
    /// Which Apicurio id space payloads carry and lookups resolve
    /// ([`ApicurioIdKind::Global`] by default).
    pub apicurio_id_kind: ApicurioIdKind,
    /// AWS Glue registry name (`"default-registry"` by default).
    pub glue_registry_name: String,
    /// AWS Glue schema name (defaults to `subject` if unset).
    pub glue_schema_name: Option<String>,
}

impl Default for SchemaRegistryConfig {
    fn default() -> Self {
        Self {
            kind: SchemaRegistryKind::Confluent,
            endpoint: String::new(),
            subject: None,
            auto_register: true,
            compatibility: CompatibilityMode::None,
            auth: RegistryAuth::None,
            apicurio_group: "default".to_string(),
            apicurio_eight_byte_id: false,
            apicurio_id_kind: ApicurioIdKind::Global,
            glue_registry_name: "default-registry".to_string(),
            glue_schema_name: None,
        }
    }
}

impl SchemaRegistryConfig {
    /// Create a Confluent Schema Registry configuration pointing at `endpoint`.
    pub fn confluent(endpoint: impl Into<String>) -> Self {
        Self {
            kind: SchemaRegistryKind::Confluent,
            endpoint: endpoint.into().trim_end_matches('/').to_string(),
            ..Self::default()
        }
    }

    /// Create an Apicurio Registry v2 configuration pointing at `endpoint`.
    pub fn apicurio(endpoint: impl Into<String>) -> Self {
        Self {
            kind: SchemaRegistryKind::Apicurio,
            endpoint: endpoint.into().trim_end_matches('/').to_string(),
            ..Self::default()
        }
    }

    /// Create an AWS Glue Schema Registry configuration in `region`.
    pub fn glue(endpoint: impl Into<String>, region: impl Into<String>) -> Self {
        Self {
            kind: SchemaRegistryKind::Glue,
            endpoint: endpoint.into().trim_end_matches('/').to_string(),
            auth: RegistryAuth::AwsSigV4 {
                access_key_id: None,
                secret_access_key: None,
                session_token: None,
                region: region.into(),
            },
            ..Self::default()
        }
    }

    /// Set the Confluent subject / Apicurio artifact ID.
    pub fn with_subject(mut self, subject: impl Into<String>) -> Self {
        self.subject = Some(subject.into());
        self
    }

    /// Control whether unseen schemas are registered automatically on write.
    pub fn with_auto_register(mut self, auto_register: bool) -> Self {
        self.auto_register = auto_register;
        self
    }

    /// Set compatibility enforcement mode.
    pub fn with_compatibility(mut self, mode: CompatibilityMode) -> Self {
        self.compatibility = mode;
        self
    }

    /// Set HTTP / AWS authentication credentials.
    pub fn with_auth(mut self, auth: RegistryAuth) -> Self {
        self.auth = auth;
        self
    }

    /// Set the Apicurio artifact group.
    pub fn with_apicurio_group(mut self, group: impl Into<String>) -> Self {
        self.apicurio_group = group.into();
        self
    }

    /// Toggle Apicurio 8-byte global/content ID wire framing.
    pub fn with_apicurio_eight_byte_id(mut self, eight_byte: bool) -> Self {
        self.apicurio_eight_byte_id = eight_byte;
        self
    }

    /// Choose the Apicurio id space payloads carry and lookups resolve.
    pub fn with_apicurio_id_kind(mut self, kind: ApicurioIdKind) -> Self {
        self.apicurio_id_kind = kind;
        self
    }

    /// Set AWS Glue registry and schema names.
    pub fn with_glue_names(
        mut self,
        registry_name: impl Into<String>,
        schema_name: impl Into<String>,
    ) -> Self {
        self.glue_registry_name = registry_name.into();
        self.glue_schema_name = Some(schema_name.into());
        self
    }
}

/// Wire identifier returned after registering or looking up an Avro schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RegistrySchemaId {
    /// 4-byte Confluent or Apicurio schema ID (`0x00` + `u32` BE).
    Id32(u32),
    /// 8-byte Apicurio global/content ID (`0x00` + `u64` BE).
    Id64(u64),
    /// AWS Glue schema version UUID (`0x03 0x00` + 16-byte UUID).
    GlueUuid(Uuid),
}

impl RegistrySchemaId {
    /// Write the framing header bytes for a single encoded payload.
    pub(crate) fn prefix_bytes(self) -> Vec<u8> {
        match self {
            Self::Id32(id) => {
                let mut out = Vec::with_capacity(5);
                out.push(0x00);
                out.extend_from_slice(&id.to_be_bytes());
                out
            }
            Self::Id64(id) => {
                let mut out = Vec::with_capacity(9);
                out.push(0x00);
                out.extend_from_slice(&id.to_be_bytes());
                out
            }
            Self::GlueUuid(uuid) => {
                let mut out = Vec::with_capacity(18);
                out.push(0x03);
                out.push(0x00);
                out.extend_from_slice(uuid.as_bytes());
                out
            }
        }
    }
}

/// Check local Avro schema compatibility between a `candidate_json` schema and
/// an `existing_json` schema under `mode`.
///
/// Follows Avro schema resolution semantics:
/// - `Backward*`: `candidate` (new reader) must decode records produced by `existing` (old writer).
/// - `Forward*`: `existing` (old reader) must decode records produced by `candidate` (new writer).
/// - `Full*`: both directions must succeed.
pub fn check_avro_compatibility(
    candidate_json: &str,
    existing_json: &str,
    mode: CompatibilityMode,
) -> Result<(), SaciError> {
    if mode == CompatibilityMode::None {
        return Ok(());
    }
    let candidate: Value = serde_json::from_str(candidate_json).map_err(|e| {
        SaciError::configuration(format!("avro registry: invalid candidate schema JSON: {e}"))
    })?;
    let existing: Value = serde_json::from_str(existing_json).map_err(|e| {
        SaciError::configuration(format!("avro registry: invalid existing schema JSON: {e}"))
    })?;

    match mode {
        CompatibilityMode::None => Ok(()),
        CompatibilityMode::Backward | CompatibilityMode::BackwardTransitive => {
            check_reader_writer_compat(&candidate, &existing, "backward")
        }
        CompatibilityMode::Forward | CompatibilityMode::ForwardTransitive => {
            check_reader_writer_compat(&existing, &candidate, "forward")
        }
        CompatibilityMode::Full | CompatibilityMode::FullTransitive => {
            check_reader_writer_compat(&candidate, &existing, "backward")?;
            check_reader_writer_compat(&existing, &candidate, "forward")
        }
    }
}

fn check_reader_writer_compat(reader: &Value, writer: &Value, dir: &str) -> Result<(), SaciError> {
    if avro_type_compatible(writer, reader) {
        return Ok(());
    }
    if let (Some(r_fields), Some(w_fields)) = (record_fields(reader), record_fields(writer)) {
        let mut w_map: HashMap<&str, &Value> = HashMap::with_capacity(w_fields.len());
        for f in w_fields {
            if let Some(name) = f.get("name").and_then(Value::as_str) {
                w_map.insert(name, f);
            }
        }
        for rf in r_fields {
            let name = rf.get("name").and_then(Value::as_str).unwrap_or("");
            let r_type = rf.get("type").unwrap_or(&Value::Null);
            let has_default = rf.get("default").is_some();
            let mut wf_match = w_map.get(name).copied();
            if wf_match.is_none()
                && let Some(aliases) = rf.get("aliases").and_then(Value::as_array)
            {
                wf_match = aliases
                    .iter()
                    .filter_map(Value::as_str)
                    .find_map(|alias| w_map.get(alias).copied());
            }
            match wf_match {
                Some(wf) => {
                    let w_type = wf.get("type").unwrap_or(&Value::Null);
                    check_reader_writer_compat(r_type, w_type, dir).map_err(|e| {
                        SaciError::configuration(format!(
                            "avro registry: {dir} incompatibility on field '{name}': {}",
                            e.message()
                        ))
                    })?;
                }
                None if has_default => {}
                None => {
                    return Err(SaciError::configuration(format!(
                        "avro registry: {dir} incompatibility on field '{name}': \
                         field missing in writer schema without a default value"
                    )));
                }
            }
        }
        return Ok(());
    }

    if avro_primitive_name(writer) == Some("enum") && avro_primitive_name(reader) == Some("enum") {
        if let (Some(wn), Some(rn)) = (unqualified_avro_name(writer), unqualified_avro_name(reader))
            && wn != rn
        {
            return Err(SaciError::configuration(format!(
                "avro registry: {dir} enum name mismatch between writer '{wn}' and reader '{rn}'"
            )));
        }
        if reader.get("default").is_none() {
            let r_syms: std::collections::HashSet<&str> = reader
                .get("symbols")
                .and_then(Value::as_array)
                .map(|arr| arr.iter().filter_map(Value::as_str).collect())
                .unwrap_or_default();
            if let Some(w_syms) = writer.get("symbols").and_then(Value::as_array) {
                for ws in w_syms.iter().filter_map(Value::as_str) {
                    if !r_syms.contains(ws) {
                        return Err(SaciError::configuration(format!(
                            "avro registry: {dir} incompatibility on enum: \
                             writer symbol '{ws}' missing in reader enum without a default"
                        )));
                    }
                }
            }
        }
        return Ok(());
    }

    if avro_primitive_name(writer) == Some("fixed") && avro_primitive_name(reader) == Some("fixed")
    {
        if let (Some(wn), Some(rn)) = (unqualified_avro_name(writer), unqualified_avro_name(reader))
            && wn != rn
        {
            return Err(SaciError::configuration(format!(
                "avro registry: {dir} fixed name mismatch between writer '{wn}' and reader '{rn}'"
            )));
        }
        if let (Some(ws), Some(rs)) = (
            writer.get("size").and_then(Value::as_u64),
            reader.get("size").and_then(Value::as_u64),
        ) && ws != rs
        {
            return Err(SaciError::configuration(format!(
                "avro registry: {dir} fixed size mismatch between writer ({ws}) and reader ({rs})"
            )));
        }
        return Ok(());
    }

    if let Some(w_union) = writer.as_array() {
        if w_union.is_empty() {
            return Err(SaciError::configuration(
                "avro registry: writer union must not be empty",
            ));
        }
        for w_branch in w_union {
            check_reader_writer_compat(reader, w_branch, dir)?;
        }
        return Ok(());
    }
    if let Some(r_union) = reader.as_array() {
        for r_branch in r_union {
            if check_reader_writer_compat(r_branch, writer, dir).is_ok() {
                return Ok(());
            }
        }
    }

    Err(SaciError::configuration(format!(
        "avro registry: {dir} type mismatch between writer {writer} and reader {reader}"
    )))
}

fn record_fields(val: &Value) -> Option<&Vec<Value>> {
    let obj = val.as_object()?;
    if obj.get("type").and_then(Value::as_str) == Some("record") {
        obj.get("fields")?.as_array()
    } else {
        None
    }
}

fn unqualified_avro_name(v: &Value) -> Option<&str> {
    let raw = v.get("name")?.as_str()?;
    Some(raw.rsplit('.').next().unwrap_or(raw))
}

fn avro_primitive_name(v: &Value) -> Option<&str> {
    if let Some(s) = v.as_str() {
        return Some(s);
    }
    if let Some(obj) = v.as_object() {
        return obj.get("type").and_then(Value::as_str);
    }
    None
}

fn avro_type_compatible(writer: &Value, reader: &Value) -> bool {
    if writer == reader {
        return true;
    }
    if let (Some(w_name), Some(r_name)) = (avro_primitive_name(writer), avro_primitive_name(reader))
    {
        if w_name == r_name && !matches!(w_name, "record" | "array" | "map" | "enum" | "fixed") {
            return true;
        }
        if matches!(
            (w_name, r_name),
            ("int", "long" | "float" | "double")
                | ("long", "float" | "double")
                | ("float", "double")
                | ("string", "bytes")
                | ("bytes", "string")
        ) {
            return true;
        }
        if w_name == "array" && r_name == "array" {
            let wi = writer.get("items").unwrap_or(&Value::Null);
            let ri = reader.get("items").unwrap_or(&Value::Null);
            return check_reader_writer_compat(ri, wi, "array").is_ok();
        }
        if w_name == "map" && r_name == "map" {
            let wv = writer.get("values").unwrap_or(&Value::Null);
            let rv = reader.get("values").unwrap_or(&Value::Null);
            return check_reader_writer_compat(rv, wv, "map").is_ok();
        }
    }
    false
}

/// How long a failed schema lookup is remembered, so a registry outage or an
/// unknown id costs one request per id rather than one per message.
const REGISTRY_NEGATIVE_TTL: Duration = Duration::from_secs(5);

/// The most failed lookups remembered at once. Ids come off the wire, so the
/// memory must not grow with them.
const NEGATIVE_CACHE_CAPACITY: usize = 1024;

/// A schema id in whichever space a payload carries it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum LookupKey {
    Id32(u32),
    Id64(u64),
    Glue(Uuid),
}

/// The current-thread Tokio runtime that drives registry requests.
///
/// A codec is dropped wherever its last owner is, often inside async code, and
/// dropping a runtime there panics, so the runtime shuts down without waiting.
#[derive(Debug)]
struct Driver(Option<tokio::runtime::Runtime>);

impl Driver {
    fn new() -> std::io::Result<Self> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map(|runtime| Self(Some(runtime)))
    }

    fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.0
            .as_ref()
            .expect("the runtime is taken only when the driver drops")
            .block_on(future)
    }
}

impl Drop for Driver {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

/// Thread-safe client communicating with Confluent, Apicurio, or AWS Glue Schema
/// Registry, with in-memory ID -> [`AvroSchema`] and schema -> ID caches.
#[derive(Debug)]
pub(crate) struct SchemaRegistryClient {
    config: SchemaRegistryConfig,
    http: reqwest::Client,
    rt: Mutex<Driver>,
    id32_cache: RwLock<HashMap<u32, Arc<AvroSchema>>>,
    id64_cache: RwLock<HashMap<u64, Arc<AvroSchema>>>,
    uuid_cache: RwLock<HashMap<Uuid, Arc<AvroSchema>>>,
    write_cache: RwLock<HashMap<String, RegistrySchemaId>>,
    /// Lookups that failed within [`REGISTRY_NEGATIVE_TTL`], with their error.
    negative: Mutex<HashMap<LookupKey, (Instant, SaciError)>>,
}

impl SchemaRegistryClient {
    /// Construct a client from `config`, installing the rustls `aws-lc-rs` provider if
    /// none is active yet.
    pub(crate) fn new(config: SchemaRegistryConfig) -> Result<Self, SaciError> {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        if config.endpoint.trim().is_empty() {
            return Err(SaciError::configuration(
                "avro registry: 'registry_url' must not be empty",
            ));
        }
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(15))
            .build()
            .map_err(|e| {
                SaciError::generic(format!("avro registry: HTTP client init failed: {e}"))
            })?;
        let rt = Driver::new()
            .map_err(|e| SaciError::generic(format!("avro registry runtime build: {e}")))?;
        Ok(Self {
            config,
            http,
            rt: Mutex::new(rt),
            id32_cache: RwLock::new(HashMap::new()),
            id64_cache: RwLock::new(HashMap::new()),
            uuid_cache: RwLock::new(HashMap::new()),
            write_cache: RwLock::new(HashMap::new()),
            negative: Mutex::new(HashMap::new()),
        })
    }

    pub(crate) fn config(&self) -> &SchemaRegistryConfig {
        &self.config
    }

    /// Run one uncached lookup behind the negative cache: a lookup that failed
    /// within [`REGISTRY_NEGATIVE_TTL`] answers with that same error and no
    /// request.
    fn lookup(
        &self,
        key: LookupKey,
        fetch: impl FnOnce() -> Result<String, SaciError>,
    ) -> Result<Arc<AvroSchema>, SaciError> {
        {
            let failures = self
                .negative
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some((at, error)) = failures.get(&key)
                && at.elapsed() < REGISTRY_NEGATIVE_TTL
            {
                return Err(error.clone());
            }
        }
        match fetch() {
            Ok(schema_json) => Ok(Arc::new(AvroSchema::new(schema_json))),
            Err(error) => {
                let mut failures = self
                    .negative
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if failures.len() >= NEGATIVE_CACHE_CAPACITY {
                    failures.retain(|_, (at, _)| at.elapsed() < REGISTRY_NEGATIVE_TTL);
                }
                if failures.len() < NEGATIVE_CACHE_CAPACITY {
                    failures.insert(key, (Instant::now(), error.clone()));
                }
                Err(error)
            }
        }
    }

    /// Fetch the Avro writer schema identified by a 32-bit registry id
    /// (Confluent `id` or Apicurio 4-byte `globalId`/`contentId`).
    pub(crate) fn fetch_schema_by_id32(&self, id: u32) -> Result<Arc<AvroSchema>, SaciError> {
        if let Ok(guard) = self.id32_cache.read()
            && let Some(cached) = guard.get(&id)
        {
            return Ok(Arc::clone(cached));
        }
        let parsed = self.lookup(LookupKey::Id32(id), || match self.config.kind {
            SchemaRegistryKind::Confluent => {
                let url = format!("{}/schemas/ids/{id}", self.config.endpoint);
                let body = self.send_json(Method::GET, &url, None, &[])?;
                let parsed: Value = serde_json::from_str(&body).map_err(|e| {
                    SaciError::generic(format!("avro registry: invalid response JSON: {e}"))
                })?;
                parsed
                    .get("schema")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .ok_or_else(|| {
                        SaciError::generic(format!(
                            "avro registry: Confluent /schemas/ids/{id} missing 'schema' field"
                        ))
                    })
            }
            SchemaRegistryKind::Apicurio => self.fetch_apicurio_raw(u64::from(id)),
            SchemaRegistryKind::Glue => Err(SaciError::configuration(
                "avro registry: AWS Glue uses 18-byte UUID headers, not 32-bit schema IDs",
            )),
        })?;
        if let Ok(mut guard) = self.id32_cache.write() {
            guard.insert(id, Arc::clone(&parsed));
        }
        Ok(parsed)
    }

    /// Fetch the Avro writer schema identified by a 64-bit Apicurio global/content ID.
    pub(crate) fn fetch_schema_by_id64(&self, id: u64) -> Result<Arc<AvroSchema>, SaciError> {
        if let Ok(guard) = self.id64_cache.read()
            && let Some(cached) = guard.get(&id)
        {
            return Ok(Arc::clone(cached));
        }
        let parsed = self.lookup(LookupKey::Id64(id), || {
            if self.config.kind != SchemaRegistryKind::Apicurio {
                return Err(SaciError::configuration(
                    "avro registry: 8-byte schema IDs require registry_kind='apicurio'",
                ));
            }
            self.fetch_apicurio_raw(id)
        })?;
        if let Ok(mut guard) = self.id64_cache.write() {
            guard.insert(id, Arc::clone(&parsed));
        }
        Ok(parsed)
    }

    /// Fetch the Avro writer schema identified by an AWS Glue schema version UUID.
    pub(crate) fn fetch_schema_by_uuid(&self, uuid: Uuid) -> Result<Arc<AvroSchema>, SaciError> {
        if let Ok(guard) = self.uuid_cache.read()
            && let Some(cached) = guard.get(&uuid)
        {
            return Ok(Arc::clone(cached));
        }
        let parsed = self.lookup(LookupKey::Glue(uuid), || {
            if self.config.kind != SchemaRegistryKind::Glue {
                return Err(SaciError::configuration(
                    "avro registry: Glue 18-byte headers require registry_kind='glue'",
                ));
            }
            let payload = json!({ "SchemaVersionId": uuid.to_string() });
            let body = self.send_glue("AWSGlue.GetSchemaVersion", &payload)?;
            let parsed: Value = serde_json::from_str(&body).map_err(|e| {
                SaciError::generic(format!("avro registry: invalid Glue response JSON: {e}"))
            })?;
            parsed
                .get("SchemaDefinition")
                .and_then(Value::as_str)
                .map(str::to_string)
                .ok_or_else(|| {
                    SaciError::generic(format!(
                        "avro registry: Glue GetSchemaVersion({uuid}) missing 'SchemaDefinition'"
                    ))
                })
        })?;
        if let Ok(mut guard) = self.uuid_cache.write() {
            guard.insert(uuid, Arc::clone(&parsed));
        }
        Ok(parsed)
    }

    /// Resolve, compatibility-check, and (when `auto_register = true`) register
    /// `schema_json` for writing messages.
    pub(crate) fn resolve_or_register_for_write(
        &self,
        schema_json: &str,
    ) -> Result<RegistrySchemaId, SaciError> {
        if let Ok(guard) = self.write_cache.read()
            && let Some(id) = guard.get(schema_json)
        {
            return Ok(*id);
        }
        let id = match self.config.kind {
            SchemaRegistryKind::Confluent => self.resolve_confluent_write(schema_json)?,
            SchemaRegistryKind::Apicurio => self.resolve_apicurio_write(schema_json)?,
            SchemaRegistryKind::Glue => self.resolve_glue_write(schema_json)?,
        };
        if let Ok(mut guard) = self.write_cache.write() {
            guard.insert(schema_json.to_string(), id);
        }
        Ok(id)
    }

    fn subject_name(&self) -> Result<&str, SaciError> {
        self.config
            .subject
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                SaciError::configuration(
                    "avro registry: 'subject' must be set to register or look up schemas on write",
                )
            })
    }

    fn fetch_apicurio_raw(&self, id: u64) -> Result<String, SaciError> {
        let url = format!(
            "{}/apis/registry/v2/ids/{}/{id}",
            self.config.endpoint,
            self.config.apicurio_id_kind.path_segment()
        );
        Ok(extract_schema_text(&self.send_json(
            Method::GET,
            &url,
            None,
            &[],
        )?))
    }

    fn resolve_confluent_write(&self, schema_json: &str) -> Result<RegistrySchemaId, SaciError> {
        let subject = url_encode(self.subject_name()?);
        if self.config.compatibility != CompatibilityMode::None {
            let mut checked_any = false;
            if self.config.compatibility.is_transitive() {
                let versions_url = format!("{}/subjects/{subject}/versions", self.config.endpoint);
                if let Ok((status, body)) = self.send_raw(Method::GET, &versions_url, None, &[])
                    && status == 200
                    && let Ok(versions) = serde_json::from_str::<Vec<u64>>(&body)
                {
                    for v in versions {
                        let ver_url =
                            format!("{}/subjects/{subject}/versions/{v}", self.config.endpoint);
                        if let Ok((st, ver_body)) = self.send_raw(Method::GET, &ver_url, None, &[])
                            && st == 200
                            && let Ok(val) = serde_json::from_str::<Value>(&ver_body)
                            && let Some(existing) = val.get("schema").and_then(Value::as_str)
                        {
                            check_avro_compatibility(
                                schema_json,
                                existing,
                                self.config.compatibility,
                            )?;
                            checked_any = true;
                        }
                    }
                }
            }
            if !checked_any {
                let latest_url = format!(
                    "{}/subjects/{subject}/versions/latest",
                    self.config.endpoint
                );
                if let Ok((status, body)) = self.send_raw(Method::GET, &latest_url, None, &[])
                    && status == 200
                    && let Ok(val) = serde_json::from_str::<Value>(&body)
                    && let Some(existing) = val.get("schema").and_then(Value::as_str)
                {
                    check_avro_compatibility(schema_json, existing, self.config.compatibility)?;
                }
            }
        }

        let payload = serde_json::to_string(&json!({
            "schema": schema_json,
            "schemaType": "AVRO"
        }))
        .map_err(|e| SaciError::generic(format!("avro registry: serialize request: {e}")))?;

        let url = if self.config.auto_register {
            format!("{}/subjects/{subject}/versions", self.config.endpoint)
        } else {
            format!("{}/subjects/{subject}", self.config.endpoint)
        };
        let body = self.send_json(Method::POST, &url, Some(payload), &[])?;
        let val: Value = serde_json::from_str(&body).map_err(|e| {
            SaciError::generic(format!(
                "avro registry: invalid Confluent response JSON: {e}"
            ))
        })?;
        let id = val
            .get("id")
            .and_then(Value::as_u64)
            .and_then(|v| u32::try_from(v).ok())
            .ok_or_else(|| {
                SaciError::generic("avro registry: Confluent response missing integer 'id'")
            })?;
        Ok(RegistrySchemaId::Id32(id))
    }

    fn resolve_apicurio_write(&self, schema_json: &str) -> Result<RegistrySchemaId, SaciError> {
        let group = url_encode(&self.config.apicurio_group);
        let subject = url_encode(self.subject_name()?);

        if self.config.compatibility != CompatibilityMode::None {
            let mut checked_any = false;
            if self.config.compatibility.is_transitive() {
                let versions_url = format!(
                    "{}/apis/registry/v2/groups/{group}/artifacts/{subject}/versions",
                    self.config.endpoint
                );
                if let Ok((status, body)) = self.send_raw(Method::GET, &versions_url, None, &[])
                    && status == 200
                    && let Ok(val) = serde_json::from_str::<Value>(&body)
                {
                    let items = val
                        .get("versions")
                        .and_then(Value::as_array)
                        .or_else(|| val.as_array());
                    if let Some(list) = items {
                        for item in list {
                            let ver = item
                                .get("version")
                                .and_then(Value::as_str)
                                .map(str::to_string)
                                .or_else(|| {
                                    item.get("version")
                                        .and_then(Value::as_u64)
                                        .map(|n| n.to_string())
                                });
                            if let Some(ver) = ver {
                                let ver_url = format!(
                                    "{}/apis/registry/v2/groups/{group}/artifacts/{subject}/versions/{}",
                                    self.config.endpoint,
                                    url_encode(&ver)
                                );
                                if let Ok((st, ver_body)) =
                                    self.send_raw(Method::GET, &ver_url, None, &[])
                                    && st == 200
                                {
                                    let existing = extract_schema_text(&ver_body);
                                    check_avro_compatibility(
                                        schema_json,
                                        &existing,
                                        self.config.compatibility,
                                    )?;
                                    checked_any = true;
                                }
                            }
                        }
                    }
                }
            }
            if !checked_any {
                let latest_url = format!(
                    "{}/apis/registry/v2/groups/{group}/artifacts/{subject}",
                    self.config.endpoint
                );
                if let Ok((status, body)) = self.send_raw(Method::GET, &latest_url, None, &[])
                    && status == 200
                {
                    let existing = extract_schema_text(&body);
                    check_avro_compatibility(schema_json, &existing, self.config.compatibility)?;
                }
            }
        }

        let body = if self.config.auto_register {
            let url = format!(
                "{}/apis/registry/v2/groups/{group}/artifacts?ifExists=RETURN_OR_UPDATE",
                self.config.endpoint
            );
            let headers = [("X-Registry-ArtifactId", self.subject_name()?)];
            self.send_json(Method::POST, &url, Some(schema_json.to_string()), &headers)?
        } else {
            let url = format!(
                "{}/apis/registry/v2/groups/{group}/artifacts/{subject}/meta",
                self.config.endpoint
            );
            self.send_json(Method::POST, &url, Some(schema_json.to_string()), &[])?
        };

        let val: Value = serde_json::from_str(&body).map_err(|e| {
            SaciError::generic(format!(
                "avro registry: invalid Apicurio response JSON: {e}"
            ))
        })?;
        let id_field = self.config.apicurio_id_kind.response_field();
        let raw_id = val.get(id_field).and_then(Value::as_u64).ok_or_else(|| {
            SaciError::generic(format!(
                "avro registry: Apicurio response missing '{id_field}'"
            ))
        })?;
        if self.config.apicurio_eight_byte_id {
            Ok(RegistrySchemaId::Id64(raw_id))
        } else {
            let id32 = u32::try_from(raw_id).map_err(|_| {
                SaciError::configuration(format!(
                    "avro registry: Apicurio id {raw_id} exceeds u32; enable \
                     apicurio_eight_byte_id=#true"
                ))
            })?;
            Ok(RegistrySchemaId::Id32(id32))
        }
    }

    fn resolve_glue_write(&self, schema_json: &str) -> Result<RegistrySchemaId, SaciError> {
        let schema_name = self
            .config
            .glue_schema_name
            .as_deref()
            .or(self.config.subject.as_deref())
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                SaciError::configuration(
                    "avro registry: 'glue_schema_name' or 'subject' must be set for AWS Glue",
                )
            })?;
        let schema_id_obj = json!({
            "RegistryName": self.config.glue_registry_name,
            "SchemaName": schema_name,
        });

        if self.config.compatibility != CompatibilityMode::None {
            let mut checked_any = false;
            if self.config.compatibility.is_transitive() {
                let versions =
                    self.glue_list_schema_versions(&self.config.glue_registry_name, schema_name)?;
                for existing in &versions {
                    check_avro_compatibility(schema_json, existing, self.config.compatibility)?;
                    checked_any = true;
                }
            }
            if !checked_any {
                let latest_req = json!({
                    "SchemaId": schema_id_obj,
                    "SchemaVersionNumber": { "LatestVersion": true },
                });
                if let Ok(latest_body) = self.send_glue("AWSGlue.GetSchemaVersion", &latest_req)
                    && let Ok(val) = serde_json::from_str::<Value>(&latest_body)
                    && let Some(existing) = val.get("SchemaDefinition").and_then(Value::as_str)
                {
                    check_avro_compatibility(schema_json, existing, self.config.compatibility)?;
                }
            }
        }

        let body = if self.config.auto_register {
            let register_req = json!({
                "SchemaId": schema_id_obj,
                "SchemaDefinition": schema_json,
            });
            let (status, text) =
                self.send_glue_raw("AWSGlue.RegisterSchemaVersion", &register_req)?;
            if (200..300).contains(&status) {
                text
            } else if glue_error_type(&text) == Some("EntityNotFoundException") {
                // The schema itself does not exist yet: create it with this
                // definition as its first version.
                let create_req = json!({
                    "RegistryId": { "RegistryName": self.config.glue_registry_name },
                    "SchemaName": schema_name,
                    "DataFormat": "AVRO",
                    "Compatibility": self.config.compatibility.glue_str(),
                    "SchemaDefinition": schema_json,
                });
                self.send_glue("AWSGlue.CreateSchema", &create_req)?
            } else {
                return Err(http_status_error(status, &self.glue_url(), &text));
            }
        } else {
            let lookup_req = json!({
                "SchemaId": schema_id_obj,
                "SchemaDefinition": schema_json,
            });
            self.send_glue("AWSGlue.GetSchemaByDefinition", &lookup_req)?
        };

        let val: Value = serde_json::from_str(&body).map_err(|e| {
            SaciError::generic(format!("avro registry: invalid Glue response JSON: {e}"))
        })?;
        // `RegisterSchemaVersion` answers `Status`, `CreateSchema` answers
        // `SchemaVersionStatus`; a version in `FAILURE` will never become usable.
        let version_status = val
            .get("Status")
            .or_else(|| val.get("SchemaVersionStatus"))
            .and_then(Value::as_str);
        if version_status == Some("FAILURE") {
            return Err(SaciError::generic(format!(
                "avro registry: Glue rejected the new version of schema '{schema_name}' \
                 (status FAILURE)"
            )));
        }
        let raw_uuid = val
            .get("SchemaVersionId")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                SaciError::generic("avro registry: Glue response missing 'SchemaVersionId'")
            })?;
        let uuid = Uuid::parse_str(raw_uuid).map_err(|e| {
            SaciError::generic(format!(
                "avro registry: invalid Glue UUID '{raw_uuid}': {e}"
            ))
        })?;
        Ok(RegistrySchemaId::GlueUuid(uuid))
    }

    fn glue_list_schema_versions(
        &self,
        registry_name: &str,
        schema_name: &str,
    ) -> Result<Vec<String>, SaciError> {
        let schema_id_obj = json!({
            "RegistryName": registry_name,
            "SchemaName": schema_name,
        });
        let mut versions = Vec::new();
        let mut next_token: Option<String> = None;
        loop {
            let mut list_req = json!({
                "SchemaId": schema_id_obj,
                "MaxResults": 100,
            });
            if let Some(token) = &next_token {
                list_req["NextToken"] = Value::String(token.clone());
            }
            let (status, list_body) =
                self.send_glue_raw("AWSGlue.ListSchemaVersions", &list_req)?;
            if !(200..300).contains(&status) {
                // A schema that does not exist yet has no versions to check against.
                if glue_error_type(&list_body) == Some("EntityNotFoundException") {
                    return Ok(Vec::new());
                }
                return Err(http_status_error(status, &self.glue_url(), &list_body));
            }
            let list_val: Value = serde_json::from_str(&list_body).map_err(|e| {
                SaciError::generic(format!("avro registry: invalid Glue list response: {e}"))
            })?;
            let entries = list_val
                .get("Schemas")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or_default();
            for entry in entries {
                let available = entry
                    .get("Status")
                    .and_then(Value::as_str)
                    .is_none_or(|s| s == "AVAILABLE");
                if !available {
                    continue;
                }
                let Some(ver_num) = entry.get("VersionNumber").and_then(Value::as_u64) else {
                    continue;
                };
                let get_req = json!({
                    "SchemaId": schema_id_obj,
                    "SchemaVersionNumber": { "VersionNumber": ver_num },
                });
                let ver_body = self.send_glue("AWSGlue.GetSchemaVersion", &get_req)?;
                let def = serde_json::from_str::<Value>(&ver_body)
                    .ok()
                    .and_then(|v| {
                        v.get("SchemaDefinition")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                    })
                    .ok_or_else(|| {
                        SaciError::generic(format!(
                            "avro registry: Glue version {ver_num} of schema '{schema_name}' \
                             has no 'SchemaDefinition'"
                        ))
                    })?;
                versions.push(def);
            }
            next_token = list_val
                .get("NextToken")
                .and_then(Value::as_str)
                .filter(|t| !t.is_empty())
                .map(str::to_string);
            if next_token.is_none() {
                return Ok(versions);
            }
        }
    }

    fn glue_url(&self) -> String {
        format!("{}/", self.config.endpoint)
    }

    fn send_glue(&self, target: &str, payload: &Value) -> Result<String, SaciError> {
        let (status, text) = self.send_glue_raw(target, payload)?;
        if !(200..300).contains(&status) {
            return Err(http_status_error(status, &self.glue_url(), &text));
        }
        Ok(text)
    }

    fn send_glue_raw(&self, target: &str, payload: &Value) -> Result<(u16, String), SaciError> {
        let body = serde_json::to_string(payload)
            .map_err(|e| SaciError::generic(format!("avro registry: serialize Glue body: {e}")))?;
        let extra = [
            ("X-Amz-Target", target),
            ("Content-Type", "application/x-amz-json-1.1"),
        ];
        self.send_raw(Method::POST, &self.glue_url(), Some(body), &extra)
    }

    fn send_json(
        &self,
        method: Method,
        url: &str,
        body: Option<String>,
        extra_headers: &[(&str, &str)],
    ) -> Result<String, SaciError> {
        let (status, text) = self.send_raw(method, url, body, extra_headers)?;
        if !(200..300).contains(&status) {
            return Err(http_status_error(status, url, &text));
        }
        Ok(text)
    }

    fn send_raw(
        &self,
        method: Method,
        url: &str,
        body: Option<String>,
        extra_headers: &[(&str, &str)],
    ) -> Result<(u16, String), SaciError> {
        let http = self.http.clone();
        let rt = &self.rt;
        let auth = self.config.auth.clone();
        let is_glue = self.config.kind == SchemaRegistryKind::Glue;
        let url_owned = url.to_string();
        let headers_owned: Vec<(String, String)> = extra_headers
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();

        // `current_thread` Tokio runtimes panic if entered concurrently from several OS
        // threads, so `block_on` calls are serialized through the driver's mutex.
        off_worker(|| {
            std::thread::scope(|scope| {
                scope
                    .spawn(move || {
                        let rt_guard = rt.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                        rt_guard.block_on(async move {
                            let mut req = http.request(method.clone(), &url_owned);
                            let has_content_type = headers_owned
                                .iter()
                                .any(|(k, _)| k.eq_ignore_ascii_case("content-type"));
                            if body.is_some() && !has_content_type {
                                req = req.header("Content-Type", "application/json");
                            }
                            for (k, v) in &headers_owned {
                                req = req.header(k.as_str(), v.as_str());
                            }
                            match &auth {
                                RegistryAuth::None => {}
                                RegistryAuth::Basic { username, password } => {
                                    req = req.basic_auth(username, Some(password));
                                }
                                RegistryAuth::Bearer { token } => {
                                    req = req.bearer_auth(token);
                                }
                                RegistryAuth::AwsSigV4 {
                                    access_key_id,
                                    secret_access_key,
                                    session_token,
                                    region,
                                } => {
                                    let payload = body.as_deref().unwrap_or("");
                                    let sig_headers = sign_aws_sigv4(
                                        method.as_str(),
                                        &url_owned,
                                        region,
                                        "glue",
                                        payload,
                                        &headers_owned,
                                        access_key_id.as_deref(),
                                        secret_access_key.as_deref(),
                                        session_token.as_deref(),
                                    )?;
                                    for (k, v) in sig_headers {
                                        req = req.header(k, v);
                                    }
                                }
                            }
                            if let Some(b) = body {
                                req = req.body(b);
                            }
                            let resp = req.send().await.map_err(|e| {
                                SaciError::system_execution(format!(
                                    "avro registry HTTP error: {e}"
                                ))
                            })?;
                            let status = resp.status().as_u16();
                            let text = resp.text().await.map_err(|e| {
                                SaciError::system_execution(format!(
                                    "avro registry body error: {e}"
                                ))
                            })?;
                            // A server error, a refused credential, a timeout or throttling is
                            // the registry being unavailable to us, not an answer about the
                            // schema: the lookup is worth repeating. 404 and 422 are answers.
                            let throttled = is_glue
                                && status == 400
                                && glue_error_type(&text) == Some("ThrottlingException");
                            if status >= 500 || matches!(status, 401 | 403 | 408 | 429) || throttled
                            {
                                return Err(SaciError::system_execution(format!(
                                    "avro registry HTTP {status} from {url_owned}: {text}"
                                )));
                            }
                            Ok((status, text))
                        })
                    })
                    .join()
                    .map_err(|_| SaciError::generic("avro registry thread panicked"))?
            })
        })
    }
}

/// The error for a registry answer outside `2xx` that `send_raw` did not
/// already turn into a retryable one.
fn http_status_error(status: u16, url: &str, text: &str) -> SaciError {
    SaciError::generic(format!("avro registry HTTP {status} from {url}: {text}"))
}

/// The exception name of a Glue error body, the part of `__type` after any `#`.
fn glue_error_type(text: &str) -> Option<&str> {
    let start = text.find("\"__type\"")?;
    let rest = &text[start + "\"__type\"".len()..];
    let rest = rest.trim_start().strip_prefix(':')?.trim_start();
    let rest = rest.strip_prefix('"')?;
    let value = &rest[..rest.find('"')?];
    Some(value.rsplit('#').next().unwrap_or(value))
}

/// AWS credentials a SigV4 signature is made with.
struct AwsCredentials {
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
}

/// Pick the credentials: both static keys with only the static session
/// token, or else the whole set from `env` (`AWS_ACCESS_KEY_ID`,
/// `AWS_SECRET_ACCESS_KEY`, optional `AWS_SESSION_TOKEN`). One static key
/// without the other is a configuration error; a key missing from the
/// environment is retryable, because it may be set by the time of the next
/// attempt.
fn resolve_aws_credentials(
    access_key: Option<&str>,
    secret_key: Option<&str>,
    session_token: Option<&str>,
    env: impl Fn(&str) -> Option<String>,
) -> Result<AwsCredentials, SaciError> {
    match (access_key, secret_key) {
        (Some(access_key), Some(secret_key)) => Ok(AwsCredentials {
            access_key: access_key.to_string(),
            secret_key: secret_key.to_string(),
            session_token: session_token.map(str::to_string),
        }),
        (None, None) => {
            let access_key = env("AWS_ACCESS_KEY_ID").ok_or_else(|| {
                SaciError::system_execution(
                    "avro registry: AWS SigV4 access key not set (set credentials or AWS_ACCESS_KEY_ID)",
                )
            })?;
            let secret_key = env("AWS_SECRET_ACCESS_KEY").ok_or_else(|| {
                SaciError::system_execution(
                    "avro registry: AWS SigV4 secret key not set (set credentials or AWS_SECRET_ACCESS_KEY)",
                )
            })?;
            Ok(AwsCredentials {
                access_key,
                secret_key,
                session_token: env("AWS_SESSION_TOKEN"),
            })
        }
        _ => Err(SaciError::configuration(
            "avro registry: set both access_key_id and secret_access_key, or neither",
        )),
    }
}

/// Run `blocking`, first telling a multi-thread Tokio runtime that this worker
/// is about to block so its other tasks move to another one. On any other
/// runtime, or none, the wait just happens.
fn off_worker<R>(blocking: impl FnOnce() -> R) -> R {
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(blocking)
        }
        _ => blocking(),
    }
}

fn extract_schema_text(raw: &str) -> String {
    if let Ok(val) = serde_json::from_str::<Value>(raw)
        && let Some(s) = val.get("schema").and_then(Value::as_str)
    {
        return s.to_string();
    }
    raw.to_string()
}

fn url_encode(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for byte in raw.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char);
            }
            _ => {
                out.push('%');
                out.push_str(&format!("{byte:02X}"));
            }
        }
    }
    out
}

#[allow(clippy::too_many_arguments)]
fn sign_aws_sigv4(
    method: &str,
    url: &str,
    region: &str,
    service: &str,
    payload: &str,
    extra_headers: &[(String, String)],
    access_key_opt: Option<&str>,
    secret_key_opt: Option<&str>,
    session_token_opt: Option<&str>,
) -> Result<Vec<(String, String)>, SaciError> {
    let AwsCredentials {
        access_key,
        secret_key,
        session_token,
    } = resolve_aws_credentials(access_key_opt, secret_key_opt, session_token_opt, |name| {
        std::env::var(name).ok()
    })?;

    let parsed = reqwest::Url::parse(url).map_err(|e| {
        SaciError::configuration(format!("avro registry: invalid URL '{url}': {e}"))
    })?;
    let host = parsed
        .host_str()
        .map(|h| match parsed.port() {
            Some(p) => format!("{h}:{p}"),
            None => h.to_string(),
        })
        .unwrap_or_default();
    let canonical_uri = parsed.path();
    let canonical_query = parsed.query().unwrap_or("");

    let now = chrono::Utc::now();
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let date_stamp = now.format("%Y%m%d").to_string();

    let payload_hash = hex::encode(digest::digest(&digest::SHA256, payload.as_bytes()));
    let mut canonical_map: BTreeMap<String, String> = BTreeMap::new();
    canonical_map.insert("host".to_string(), host.clone());
    canonical_map.insert("x-amz-content-sha256".to_string(), payload_hash.clone());
    canonical_map.insert("x-amz-date".to_string(), amz_date.clone());
    if let Some(token) = &session_token {
        canonical_map.insert("x-amz-security-token".to_string(), token.trim().to_string());
    }
    for (k, v) in extra_headers {
        let lower = k.to_ascii_lowercase();
        if lower.starts_with("x-amz-") {
            canonical_map.insert(lower, v.trim().to_string());
        }
    }

    let mut canonical_headers = String::new();
    let mut signed_keys = Vec::with_capacity(canonical_map.len());
    for (k, v) in &canonical_map {
        canonical_headers.push_str(k);
        canonical_headers.push(':');
        canonical_headers.push_str(v);
        canonical_headers.push('\n');
        signed_keys.push(k.as_str());
    }
    let signed_headers = signed_keys.join(";");
    let canonical_request = format!(
        "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    );
    let canonical_hash = hex::encode(digest::digest(
        &digest::SHA256,
        canonical_request.as_bytes(),
    ));

    let credential_scope = format!("{date_stamp}/{region}/{service}/aws4_request");
    let string_to_sign =
        format!("AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{canonical_hash}");

    let k_secret = format!("AWS4{secret_key}");
    let k_date = hmac_sha256(k_secret.as_bytes(), date_stamp.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));

    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/{credential_scope}, \
         SignedHeaders={signed_headers}, Signature={signature}"
    );

    let mut out = vec![
        ("Host".to_string(), host),
        ("X-Amz-Date".to_string(), amz_date),
        ("X-Amz-Content-Sha256".to_string(), payload_hash),
        ("Authorization".to_string(), authorization),
    ];
    if let Some(token) = session_token {
        out.push(("X-Amz-Security-Token".to_string(), token));
    }
    Ok(out)
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let signing_key = hmac::Key::new(hmac::HMAC_SHA256, key);
    hmac::sign(&signing_key, data).as_ref().to_vec()
}

/// A one-shot HTTP mock registry the codec's own tests share.
#[cfg(test)]
pub(super) mod test_support {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Serve `handler(method, path, body) -> (status, body)` on a loopback port
    /// for the first twelve connections; returns the base URL and the count of
    /// connections accepted so far.
    pub(in crate::codec::avro) fn spawn_mock_server(
        handler: impl Fn(&str, &str, &str) -> (u16, String) + Send + Sync + 'static,
    ) -> (String, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock registry");
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_bg = Arc::clone(&hits);
        let handler = Arc::new(handler);

        std::thread::spawn(move || {
            for stream in listener.incoming().take(12) {
                let Ok(mut stream) = stream else {
                    break;
                };
                hits_bg.fetch_add(1, Ordering::SeqCst);
                let mut buf = [0u8; 8192];
                let n = stream.read(&mut buf).unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                let mut lines = req.lines();
                let req_line = lines.next().unwrap_or("");
                let mut parts = req_line.split_whitespace();
                let method = parts.next().unwrap_or("GET");
                let path = parts.next().unwrap_or("/");
                let body = req.split("\r\n\r\n").nth(1).unwrap_or("");
                let (status, resp_body) = handler(method, path, body);
                let reply = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                    resp_body.len()
                );
                let _ = stream.write_all(reply.as_bytes());
                let _ = stream.flush();
            }
        });
        (format!("http://{addr}"), hits)
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::Ordering;

    use super::test_support::spawn_mock_server;
    use super::*;

    fn orders_v1_json() -> &'static str {
        r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"int"},{"name":"amount","type":"float"}]}"#
    }

    fn orders_v2_backward_json() -> &'static str {
        // Widens id: int -> long and amount: float -> double, plus adds nullable/default note
        r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"long"},{"name":"amount","type":"double"},{"name":"note","type":["null","string"],"default":null}]}"#
    }

    fn orders_v2_breaking_json() -> &'static str {
        // Adds required field without default -> incompatible in backward mode
        r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"long"},{"name":"required_tag","type":"string"}]}"#
    }

    #[test]
    fn compatibility_checks_backward_forward_and_full_rules() {
        check_avro_compatibility(
            orders_v2_backward_json(),
            orders_v1_json(),
            CompatibilityMode::Backward,
        )
        .expect("widening and adding defaulted field is backward compatible");

        let err = check_avro_compatibility(
            orders_v2_breaking_json(),
            orders_v1_json(),
            CompatibilityMode::Backward,
        )
        .expect_err("required field without default breaks backward compatibility");
        assert!(err.message().contains("required_tag"), "got: {err}");

        // Existing schema v1 (with note not present) reading v2: adding defaulted field with default in v2 is forward compatible if v1 doesn't narrow id/amount.
        let v1 = r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"long"}]}"#;
        let v2_with_default = r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"long"},{"name":"extra","type":"string","default":"x"}]}"#;
        check_avro_compatibility(v2_with_default, v1, CompatibilityMode::Full)
            .expect("full compatibility passes when new field has default and existing fields stay compatible");
    }

    #[test]
    fn confluent_client_registers_fetches_and_caches_schemas() {
        let v2_json = serde_json::to_string(orders_v2_backward_json()).unwrap();
        let v1_json = serde_json::to_string(orders_v1_json()).unwrap();
        let (endpoint, hits) = spawn_mock_server(move |method, path, _body| match (method, path) {
            ("GET", "/subjects/orders-value/versions/latest") => {
                (200, format!(r#"{{"id":1,"schema":{v1_json}}}"#))
            }
            ("POST", "/subjects/orders-value/versions") => (200, r#"{"id":17}"#.to_string()),
            ("GET", "/schemas/ids/17") => (200, format!(r#"{{"schema":{v2_json}}}"#)),
            _ => (404, r#"{"error_code":40403}"#.to_string()),
        });

        let cfg = SchemaRegistryConfig::confluent(endpoint)
            .with_subject("orders-value")
            .with_compatibility(CompatibilityMode::Backward);
        let client = SchemaRegistryClient::new(cfg).expect("client");

        let reg_id = client
            .resolve_or_register_for_write(orders_v2_backward_json())
            .expect("register v2");
        assert_eq!(reg_id, RegistrySchemaId::Id32(17));

        let fetched_1 = client.fetch_schema_by_id32(17).expect("fetch id 17");
        let hits_after_first = hits.load(Ordering::SeqCst);
        let fetched_2 = client.fetch_schema_by_id32(17).expect("cached id 17");
        assert_eq!(
            hits.load(Ordering::SeqCst),
            hits_after_first,
            "second lookup must be served from cache"
        );
        assert_eq!(fetched_1.json_string, fetched_2.json_string);
    }

    #[test]
    fn apicurio_eight_byte_and_glue_sigv4_clients_roundtrip() {
        let schema_str = orders_v1_json().to_string();
        let (apicurio_url, _) = spawn_mock_server(move |method, path, _body| {
            if method == "POST" && path.contains("/artifacts") {
                (200, r#"{"globalId":9001}"#.to_string())
            } else if method == "GET" && path == "/apis/registry/v2/ids/globalIds/9001" {
                (200, schema_str.clone())
            } else {
                (404, "{}".to_string())
            }
        });
        let apicurio_cfg = SchemaRegistryConfig::apicurio(apicurio_url)
            .with_subject("orders")
            .with_apicurio_eight_byte_id(true);
        let apicurio_client = SchemaRegistryClient::new(apicurio_cfg).expect("client");
        assert_eq!(
            apicurio_client
                .resolve_or_register_for_write(orders_v1_json())
                .unwrap(),
            RegistrySchemaId::Id64(9001)
        );
        assert!(
            apicurio_client
                .fetch_schema_by_id64(9001)
                .unwrap()
                .json_string
                .contains("\"Order\"")
        );

        let glue_uuid = Uuid::new_v4();
        let glue_uuid_str = glue_uuid.to_string();
        let glue_schema = orders_v1_json().to_string();
        let (glue_url, _) = spawn_mock_server(move |method, _path, body| {
            assert_eq!(method, "POST");
            if body.contains("SchemaDefinition") {
                (200, format!(r#"{{"SchemaVersionId":"{glue_uuid_str}"}}"#))
            } else {
                (200, json!({ "SchemaDefinition": glue_schema }).to_string())
            }
        });
        let glue_cfg = SchemaRegistryConfig::glue(glue_url, "us-east-1")
            .with_glue_names("reg", "orders")
            .with_auth(RegistryAuth::AwsSigV4 {
                access_key_id: Some("AKIAEXAMPLE".to_string()),
                secret_access_key: Some("secret".to_string()),
                session_token: None,
                region: "us-east-1".to_string(),
            });
        let glue_client = SchemaRegistryClient::new(glue_cfg).expect("glue client");
        let id = glue_client
            .resolve_or_register_for_write(orders_v1_json())
            .expect("glue register");
        assert_eq!(id, RegistrySchemaId::GlueUuid(glue_uuid));
        assert!(
            glue_client
                .fetch_schema_by_uuid(glue_uuid)
                .unwrap()
                .json_string
                .contains("\"Order\"")
        );
    }

    #[test]
    fn union_to_union_and_transitive_compatibility_checks() {
        let union_int = r#"{"type":"record","name":"U","fields":[{"name":"x","type":["null","int"],"default":null}]}"#;
        let union_long = r#"{"type":"record","name":"U","fields":[{"name":"x","type":["null","long"],"default":null}]}"#;
        check_avro_compatibility(union_long, union_int, CompatibilityMode::Backward)
            .expect("union widening int->long must be backward compatible");

        // v1 has int `id`; v2 widens `id` to long and adds defaulted `note`; v3 drops `id` and widens?
        // Actually v1 requires `id: int` and `tag: string` (default `"a"`).
        // v2 keeps `id: long` (backward compatible with v1) and adds `v2_req` with default.
        // v3 removes `id` (or narrows `id` back to int?Wait: in Backward, v3 reader reads v1 writer):
        // Better: v1 has `extra_req` with NO default in v1? No: v3 adds `strict_since_v2` which was present in v2 WITHOUT default, absent in v1!
        let v1 = r#"{"type":"record","name":"Ev","fields":[{"name":"id","type":"int"}]}"#;
        let v2 = r#"{"type":"record","name":"Ev","fields":[{"name":"id","type":"int"},{"name":"mid","type":"string","default":"ok"}]}"#;
        let v3 = r#"{"type":"record","name":"Ev","fields":[{"name":"id","type":"int"},{"name":"mid","type":"string"}]}"#;
        // v3 removed default from `mid`: backward-compatible with v2 (which has `mid`), but breaks v1 (which lacks `mid`).
        check_avro_compatibility(v3, v2, CompatibilityMode::Backward)
            .expect("v3 vs v2 alone is backward compatible");
        assert!(
            check_avro_compatibility(v3, v1, CompatibilityMode::BackwardTransitive).is_err(),
            "v3 vs v1 must fail backward compatibility"
        );

        let v1_s = serde_json::to_string(v1).unwrap();
        let v2_s = serde_json::to_string(v2).unwrap();
        let (endpoint, _) = spawn_mock_server(move |method, path, _body| match (method, path) {
            ("GET", "/subjects/ev-value/versions") => (200, "[1,2]".to_string()),
            ("GET", "/subjects/ev-value/versions/1") => {
                (200, format!(r#"{{"id":1,"schema":{v1_s}}}"#))
            }
            ("GET", "/subjects/ev-value/versions/2") => {
                (200, format!(r#"{{"id":2,"schema":{v2_s}}}"#))
            }
            ("GET", "/subjects/ev-value/versions/latest") => {
                (200, format!(r#"{{"id":2,"schema":{v2_s}}}"#))
            }
            ("POST", "/subjects/ev-value/versions") => (200, r#"{"id":3}"#.to_string()),
            _ => (404, "{}".to_string()),
        });

        let trans_cfg = SchemaRegistryConfig::confluent(&endpoint)
            .with_subject("ev-value")
            .with_compatibility(CompatibilityMode::BackwardTransitive);
        let trans_client = SchemaRegistryClient::new(trans_cfg).unwrap();
        let err = trans_client
            .resolve_or_register_for_write(v3)
            .expect_err("BackwardTransitive must reject schema incompatible with historical v1");
        assert!(err.message().contains("mid"), "got: {err}");
    }

    #[test]
    fn glue_sigv4_signs_session_token_and_target_and_maps_glue_compatibility() {
        assert_eq!(
            CompatibilityMode::BackwardTransitive.glue_str(),
            "BACKWARD_ALL"
        );
        assert_eq!(
            CompatibilityMode::ForwardTransitive.glue_str(),
            "FORWARD_ALL"
        );
        assert_eq!(CompatibilityMode::FullTransitive.glue_str(), "FULL_ALL");

        let headers = sign_aws_sigv4(
            "POST",
            "https://glue.us-east-1.amazonaws.com/",
            "us-east-1",
            "glue",
            "{}",
            &[(
                "X-Amz-Target".to_string(),
                "AWSGlue.CreateSchema".to_string(),
            )],
            Some("AKIAEXAMPLE"),
            Some("secret"),
            Some("STS_TOKEN"),
        )
        .expect("sigv4 succeeds");
        let auth = headers
            .iter()
            .find(|(k, _)| k == "Authorization")
            .map(|(_, v)| v.as_str())
            .unwrap();
        assert!(
            auth.contains("SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token;x-amz-target"),
            "signed headers missing security token or target: {auth}"
        );
        assert!(
            headers
                .iter()
                .any(|(k, v)| k == "X-Amz-Security-Token" && v == "STS_TOKEN")
        );
    }

    #[test]
    fn concurrent_schema_registry_requests_do_not_panic() {
        let s = serde_json::to_string(orders_v1_json()).unwrap();
        let (endpoint, hits) = spawn_mock_server(move |method, path, _body| match (method, path) {
            ("GET", p) if p.starts_with("/schemas/ids/") => (200, format!(r#"{{"schema":{s}}}"#)),
            _ => (404, "{}".to_string()),
        });
        let cfg = SchemaRegistryConfig::confluent(&endpoint);
        let client = Arc::new(SchemaRegistryClient::new(cfg).expect("client"));
        let mut handles = Vec::new();
        for id in 1u32..=8 {
            let c = Arc::clone(&client);
            handles.push(std::thread::spawn(move || c.fetch_schema_by_id32(id)));
        }
        for handle in handles {
            let res = handle
                .join()
                .expect("thread must not panic on Tokio runtime");
            assert!(res.is_ok(), "concurrent fetch failed: {res:?}");
        }
        assert_eq!(hits.load(Ordering::SeqCst), 8);
    }

    #[test]
    fn glue_transitive_compatibility_checks_all_versions() {
        let v1 = r#"{"type":"record","name":"Ev","fields":[{"name":"id","type":"int"}]}"#;
        let v2 = r#"{"type":"record","name":"Ev","fields":[{"name":"id","type":"int"},{"name":"mid","type":"string","default":"ok"}]}"#;
        let v3 = r#"{"type":"record","name":"Ev","fields":[{"name":"id","type":"int"},{"name":"mid","type":"string"}]}"#;

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind glue mock");
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            for stream in listener.incoming().take(6) {
                let Ok(mut stream) = stream else { break };
                let mut buf = [0u8; 8192];
                let n = stream.read(&mut buf).unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                let body = req.split("\r\n\r\n").nth(1).unwrap_or("");
                let is_list =
                    req.contains("ListSchemaVersions") || req.contains("listschemaversions");
                let resp_body = if is_list {
                    r#"{"Schemas":[{"VersionNumber":1,"Status":"AVAILABLE"},{"VersionNumber":2,"Status":"AVAILABLE"}]}"#.to_string()
                } else if body.contains("\"VersionNumber\":1") {
                    serde_json::json!({ "SchemaDefinition": v1 }).to_string()
                } else {
                    serde_json::json!({ "SchemaDefinition": v2 }).to_string()
                };
                let reply = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                    resp_body.len()
                );
                let _ = stream.write_all(reply.as_bytes());
                let _ = stream.flush();
            }
        });

        let endpoint = format!("http://{addr}");
        let cfg = SchemaRegistryConfig::glue(&endpoint, "us-east-1")
            .with_subject("ev-value")
            .with_compatibility(CompatibilityMode::BackwardTransitive)
            .with_auth(RegistryAuth::AwsSigV4 {
                access_key_id: Some("AKIAEXAMPLE".to_string()),
                secret_access_key: Some("secret".to_string()),
                session_token: None,
                region: "us-east-1".to_string(),
            });
        let client = SchemaRegistryClient::new(cfg).expect("glue client");
        let err = client
            .resolve_or_register_for_write(v3)
            .expect_err("Glue BackwardTransitive must reject v3 incompatible with v1");
        assert!(err.message().contains("mid"), "got: {err}");
    }

    #[test]
    fn avro_compatibility_handles_enum_evolution_fixed_size_and_field_aliases() {
        // 1. Enum evolution: reader adds a symbol (backward compatible) without default,
        // and writer adds a symbol when reader has a default (still backward compatible).
        let enum_v1 = serde_json::json!({
            "type": "enum",
            "name": "Status",
            "symbols": ["NEW", "OPEN"]
        });
        let enum_v2 = serde_json::json!({
            "type": "enum",
            "name": "Status",
            "symbols": ["NEW", "OPEN", "CLOSED"]
        });
        let enum_v3_with_default = serde_json::json!({
            "type": "enum",
            "name": "Status",
            "symbols": ["NEW", "OPEN"],
            "default": "NEW"
        });
        check_reader_writer_compat(&enum_v2, &enum_v1, "backward").expect("superset symbols");
        let err = check_reader_writer_compat(&enum_v1, &enum_v2, "backward")
            .expect_err("missing CLOSED without default must fail");
        assert!(err.message().contains("CLOSED"), "got: {err}");
        check_reader_writer_compat(&enum_v3_with_default, &enum_v2, "backward")
            .expect("reader enum default covers unknown writer symbols");

        // 2. Fixed: matching size passes, different size fails.
        let fixed_16 = serde_json::json!({
            "type": "fixed",
            "name": "UuidBytes",
            "size": 16
        });
        let fixed_16_other_ns = serde_json::json!({
            "type": "fixed",
            "name": "pkg.UuidBytes",
            "size": 16
        });
        let fixed_32 = serde_json::json!({
            "type": "fixed",
            "name": "UuidBytes",
            "size": 32
        });
        check_reader_writer_compat(&fixed_16_other_ns, &fixed_16, "backward")
            .expect("matching unqualified name and size passes");
        let err = check_reader_writer_compat(&fixed_32, &fixed_16, "backward")
            .expect_err("fixed size change must fail");
        assert!(err.message().contains("size mismatch"), "got: {err}");

        // 3. Reader field aliases: renamed field matching via `aliases` resolves writer type.
        let rec_writer = serde_json::json!({
            "type": "record",
            "name": "Order",
            "fields": [
                {"name": "order_id", "type": "int"}
            ]
        });
        let rec_reader_alias = serde_json::json!({
            "type": "record",
            "name": "Order",
            "fields": [
                {"name": "id", "type": "long", "aliases": ["order_id"]}
            ]
        });
        check_reader_writer_compat(&rec_reader_alias, &rec_writer, "backward")
            .expect("reader field alias resolves writer field and allows int->long promotion");
    }

    #[test]
    fn a_registry_outage_is_a_retryable_error() {
        // 503: the registry answered that it is unavailable.
        let (endpoint, _) = spawn_mock_server(|_, _, _| (503, "{}".to_string()));
        let client = SchemaRegistryClient::new(SchemaRegistryConfig::confluent(endpoint)).unwrap();
        let err = client
            .fetch_schema_by_id32(3)
            .expect_err("503 is an outage, not a schema");
        assert!(err.is_retryable(), "got: {err}");

        // Nothing listens: the transport itself fails.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let dead = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        let client = SchemaRegistryClient::new(SchemaRegistryConfig::confluent(dead)).unwrap();
        let err = client
            .fetch_schema_by_id32(3)
            .expect_err("a refused connection is an outage");
        assert!(err.is_retryable(), "got: {err}");
    }

    #[test]
    fn an_unknown_schema_id_is_not_retryable() {
        let (endpoint, _) =
            spawn_mock_server(|_, _, _| (404, r#"{"error_code":40403}"#.to_string()));
        let client = SchemaRegistryClient::new(SchemaRegistryConfig::confluent(endpoint)).unwrap();
        let err = client
            .fetch_schema_by_id32(3)
            .expect_err("the registry has no such id");
        assert!(!err.is_retryable(), "got: {err}");
        assert!(err.message().contains("404"), "got: {err}");
    }

    #[test]
    fn a_failed_lookup_is_not_repeated_within_the_negative_ttl() {
        let (endpoint, hits) = spawn_mock_server(|_, _, _| (503, "{}".to_string()));
        let client = SchemaRegistryClient::new(SchemaRegistryConfig::confluent(endpoint)).unwrap();
        for _ in 0..2 {
            let err = client.fetch_schema_by_id32(5).expect_err("503");
            assert!(
                err.is_retryable(),
                "a cached failure stays retryable: {err}"
            );
        }
        assert_eq!(
            hits.load(Ordering::SeqCst),
            1,
            "the second lookup must be answered from the negative cache"
        );
        client
            .fetch_schema_by_id32(6)
            .expect_err("another id is looked up on its own");
        assert_eq!(hits.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_lookup_inside_a_multi_thread_runtime_completes() {
        let v1 = serde_json::to_string(orders_v1_json()).unwrap();
        let (endpoint, _) =
            spawn_mock_server(move |_, _, _| (200, format!(r#"{{"schema":{v1}}}"#)));
        let client = SchemaRegistryClient::new(SchemaRegistryConfig::confluent(endpoint)).unwrap();
        client.fetch_schema_by_id32(1).expect("fetch");
    }

    #[tokio::test]
    async fn a_lookup_inside_a_current_thread_runtime_completes() {
        let v1 = serde_json::to_string(orders_v1_json()).unwrap();
        let (endpoint, _) =
            spawn_mock_server(move |_, _, _| (200, format!(r#"{{"schema":{v1}}}"#)));
        let client = SchemaRegistryClient::new(SchemaRegistryConfig::confluent(endpoint)).unwrap();
        client.fetch_schema_by_id32(1).expect("fetch");
    }

    #[test]
    fn an_apicurio_lookup_that_fails_is_not_retried_in_the_content_id_space() {
        let (endpoint, hits) = spawn_mock_server(|method, path, _| match (method, path) {
            ("GET", "/apis/registry/v2/ids/contentIds/7") => (200, orders_v1_json().to_string()),
            _ => (404, "{}".to_string()),
        });
        let client = SchemaRegistryClient::new(SchemaRegistryConfig::apicurio(endpoint)).unwrap();
        client
            .fetch_schema_by_id32(7)
            .expect_err("no schema has globalId 7");
        assert_eq!(
            hits.load(Ordering::SeqCst),
            1,
            "one request, to the globalIds endpoint only"
        );
    }

    #[test]
    fn apicurio_resolves_ids_in_the_configured_space() {
        let requested: Arc<Mutex<Vec<String>>> = Arc::default();
        let seen = Arc::clone(&requested);
        let (endpoint, _) = spawn_mock_server(move |method, path, _| {
            seen.lock().unwrap().push(format!("{method} {path}"));
            match path {
                "/apis/registry/v2/ids/globalIds/7" => (200, orders_v1_json().to_string()),
                "/apis/registry/v2/ids/contentIds/7" => {
                    (200, orders_v2_backward_json().to_string())
                }
                _ => (404, "{}".to_string()),
            }
        });
        let by_default =
            SchemaRegistryClient::new(SchemaRegistryConfig::apicurio(endpoint.clone())).unwrap();
        let by_content = SchemaRegistryClient::new(
            SchemaRegistryConfig::apicurio(endpoint).with_apicurio_id_kind(ApicurioIdKind::Content),
        )
        .unwrap();

        // The same id 7 names a different schema in each space.
        let global = by_default.fetch_schema_by_id32(7).unwrap();
        assert_eq!(global.json_string, orders_v1_json());
        let content = by_content.fetch_schema_by_id32(7).unwrap();
        assert_eq!(content.json_string, orders_v2_backward_json());
        assert_eq!(
            *requested.lock().unwrap(),
            [
                "GET /apis/registry/v2/ids/globalIds/7",
                "GET /apis/registry/v2/ids/contentIds/7"
            ]
        );
    }

    #[test]
    fn apicurio_registration_returns_the_configured_kind_of_id() {
        let (endpoint, _) =
            spawn_mock_server(|_, _, _| (200, r#"{"globalId":9001,"contentId":42}"#.to_string()));
        let register = |kind| {
            SchemaRegistryClient::new(
                SchemaRegistryConfig::apicurio(endpoint.clone())
                    .with_subject("orders")
                    .with_apicurio_id_kind(kind),
            )
            .unwrap()
            .resolve_or_register_for_write(orders_v1_json())
            .unwrap()
        };
        assert_eq!(
            register(ApicurioIdKind::Global),
            RegistrySchemaId::Id32(9001)
        );
        assert_eq!(
            register(ApicurioIdKind::Content),
            RegistrySchemaId::Id32(42)
        );
    }

    #[test]
    fn auth_throttling_and_timeouts_are_retryable_and_answers_are_not() {
        // The mock answers each id with that status, so the id picks the answer.
        let (endpoint, _) = spawn_mock_server(|_, path, _| {
            let status = path
                .trim_start_matches("/schemas/ids/")
                .parse()
                .unwrap_or(500);
            (status, "{}".to_string())
        });
        let client = SchemaRegistryClient::new(SchemaRegistryConfig::confluent(endpoint)).unwrap();
        for status in [401, 403, 408, 429] {
            let err = client.fetch_schema_by_id32(status).expect_err("refused");
            assert!(err.is_retryable(), "{status}: {err}");
        }
        for status in [404, 422] {
            let err = client.fetch_schema_by_id32(status).expect_err("refused");
            assert!(!err.is_retryable(), "{status}: {err}");
        }
    }

    fn static_glue(endpoint: &str) -> SchemaRegistryConfig {
        SchemaRegistryConfig::glue(endpoint, "us-east-1")
            .with_glue_names("reg", "orders")
            .with_auth(RegistryAuth::AwsSigV4 {
                access_key_id: Some("AKIAEXAMPLE".to_string()),
                secret_access_key: Some("secret".to_string()),
                session_token: None,
                region: "us-east-1".to_string(),
            })
    }

    #[test]
    fn glue_throttling_is_retryable_and_other_400s_are_not() {
        let (endpoint, _) = spawn_mock_server(|_, _, body| {
            let kind = if body.contains("00000000-0000-0000-0000-000000000001") {
                "ThrottlingException"
            } else {
                "InvalidInputException"
            };
            (400, format!(r#"{{"__type":"com.amazonaws.glue#{kind}"}}"#))
        });
        let client = SchemaRegistryClient::new(static_glue(&endpoint)).unwrap();
        let throttled = client
            .fetch_schema_by_uuid(Uuid::from_u128(1))
            .expect_err("throttled");
        assert!(throttled.is_retryable(), "got: {throttled}");
        let invalid = client
            .fetch_schema_by_uuid(Uuid::from_u128(2))
            .expect_err("invalid input");
        assert!(!invalid.is_retryable(), "got: {invalid}");
    }

    /// Serve `status` and `body` to every request and keep each raw request,
    /// headers included.
    fn capturing_server(status: u16, body: String) -> (String, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().unwrap();
        let seen: Arc<Mutex<Vec<String>>> = Arc::default();
        let kept = Arc::clone(&seen);
        std::thread::spawn(move || {
            for stream in listener.incoming().take(4) {
                let Ok(mut stream) = stream else { break };
                let mut buf = [0u8; 8192];
                let n = stream.read(&mut buf).unwrap_or(0);
                kept.lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&buf[..n]).to_string());
                let reply = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(reply.as_bytes());
            }
        });
        (format!("http://{addr}"), seen)
    }

    #[test]
    fn bearer_and_basic_credentials_reach_the_registry() {
        let schema = serde_json::to_string(orders_v1_json()).unwrap();
        for (auth, expected) in [
            (
                RegistryAuth::Bearer {
                    token: "t".to_string(),
                },
                "authorization: bearer t",
            ),
            (
                RegistryAuth::Basic {
                    username: "u".to_string(),
                    password: "p".to_string(),
                },
                "authorization: basic dtpw",
            ),
        ] {
            let (endpoint, seen) = capturing_server(200, format!(r#"{{"schema":{schema}}}"#));
            let client = SchemaRegistryClient::new(
                SchemaRegistryConfig::confluent(endpoint).with_auth(auth),
            )
            .unwrap();
            client.fetch_schema_by_id32(1).expect("fetch");
            let request = seen.lock().unwrap()[0].to_ascii_lowercase();
            assert!(request.contains(expected), "got: {request}");
        }
    }

    #[test]
    fn debug_output_redacts_every_secret() {
        let shown = format!(
            "{:?}{:?}{:?}",
            RegistryAuth::Basic {
                username: "u".to_string(),
                password: "hunter2".to_string(),
            },
            RegistryAuth::Bearer {
                token: "tok-123".to_string(),
            },
            RegistryAuth::AwsSigV4 {
                access_key_id: Some("AKIAEXAMPLE".to_string()),
                secret_access_key: Some("aws-secret".to_string()),
                session_token: Some("sts-token".to_string()),
                region: "us-east-1".to_string(),
            }
        );
        for secret in ["hunter2", "tok-123", "aws-secret", "sts-token"] {
            assert!(!shown.contains(secret), "{secret} leaked: {shown}");
        }
        assert!(shown.contains("[REDACTED]"), "got: {shown}");
        assert!(
            shown.contains("AKIAEXAMPLE"),
            "the key id stays visible: {shown}"
        );
    }

    #[test]
    fn static_aws_keys_take_only_the_static_session_token() {
        let env = |name: &str| Some(format!("env-{name}"));
        let creds = resolve_aws_credentials(Some("ak"), Some("sk"), None, env).unwrap();
        assert_eq!(creds.access_key, "ak");
        assert_eq!(creds.secret_key, "sk");
        assert_eq!(
            creds.session_token, None,
            "no session token from the environment"
        );

        let creds = resolve_aws_credentials(None, None, None, env).unwrap();
        assert_eq!(creds.access_key, "env-AWS_ACCESS_KEY_ID");
        assert_eq!(creds.secret_key, "env-AWS_SECRET_ACCESS_KEY");
        assert_eq!(
            creds.session_token.as_deref(),
            Some("env-AWS_SESSION_TOKEN")
        );

        let err = resolve_aws_credentials(Some("ak"), None, None, env)
            .err()
            .expect("half a static key pair");
        assert_eq!(err.category(), "configuration");

        let err = resolve_aws_credentials(None, None, None, |_| None)
            .err()
            .expect("no keys anywhere");
        assert!(err.is_retryable(), "a key may be set later: {err}");
    }

    #[test]
    fn glue_creates_the_schema_only_when_it_does_not_exist() {
        let version = Uuid::from_u128(7);
        for (register_error, creates) in [
            ("EntityNotFoundException", true),
            ("AccessDeniedException", false),
        ] {
            let created = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let count = Arc::clone(&created);
            let (endpoint, _) = spawn_mock_server(move |_, _, body| {
                if body.contains("DataFormat") {
                    count.fetch_add(1, Ordering::SeqCst);
                    (200, format!(r#"{{"SchemaVersionId":"{version}"}}"#))
                } else {
                    (400, format!(r#"{{"__type":"{register_error}"}}"#))
                }
            });
            let client = SchemaRegistryClient::new(static_glue(&endpoint)).unwrap();
            let outcome = client.resolve_or_register_for_write(orders_v1_json());
            if creates {
                assert_eq!(outcome.unwrap(), RegistrySchemaId::GlueUuid(version));
            } else {
                let err = outcome.expect_err("the original error");
                assert!(err.message().contains("AccessDenied"), "got: {err}");
            }
            assert_eq!(created.load(Ordering::SeqCst), usize::from(creates));
        }
    }

    #[test]
    fn a_glue_version_in_failure_is_an_error_naming_the_schema() {
        let (endpoint, _) = spawn_mock_server(|_, _, _| {
            (
                200,
                format!(
                    r#"{{"SchemaVersionId":"{}","Status":"FAILURE"}}"#,
                    Uuid::from_u128(9)
                ),
            )
        });
        let client = SchemaRegistryClient::new(static_glue(&endpoint)).unwrap();
        let err = client
            .resolve_or_register_for_write(orders_v1_json())
            .expect_err("a failed version");
        assert!(!err.is_retryable(), "got: {err}");
        assert!(err.message().contains("'orders'"), "got: {err}");
    }

    #[test]
    fn glue_transitive_checks_follow_next_token_and_fail_on_an_unfetchable_version() {
        let v1 = r#"{"type":"record","name":"Ev","fields":[{"name":"id","type":"int"}]}"#;
        let v2 = r#"{"type":"record","name":"Ev","fields":[{"name":"id","type":"int"},{"name":"mid","type":"string","default":"ok"}]}"#;
        let v3 = r#"{"type":"record","name":"Ev","fields":[{"name":"id","type":"int"},{"name":"mid","type":"string"}]}"#;
        let glue = |endpoint: &str| {
            SchemaRegistryClient::new(
                static_glue(endpoint).with_compatibility(CompatibilityMode::BackwardTransitive),
            )
            .unwrap()
        };

        // v3 is compatible with v2 on the first page and not with v1 on the second.
        let (endpoint, _) = spawn_mock_server(move |_, _, body| {
            let reply = if body.contains("MaxResults") && body.contains("page-2") {
                json!({ "Schemas": [{ "VersionNumber": 1, "Status": "AVAILABLE" }] })
            } else if body.contains("MaxResults") {
                json!({
                    "Schemas": [{ "VersionNumber": 2, "Status": "AVAILABLE" }],
                    "NextToken": "page-2"
                })
            } else if body.contains("\"VersionNumber\":1") {
                json!({ "SchemaDefinition": v1 })
            } else {
                json!({ "SchemaDefinition": v2 })
            };
            (200, reply.to_string())
        });
        let err = glue(&endpoint)
            .resolve_or_register_for_write(v3)
            .expect_err("v1 on the second page breaks v3");
        assert!(err.message().contains("mid"), "got: {err}");

        let (endpoint, _) = spawn_mock_server(|_, _, body| {
            if body.contains("MaxResults") {
                let page = json!({ "Schemas": [{ "VersionNumber": 1, "Status": "AVAILABLE" }] });
                (200, page.to_string())
            } else {
                (400, r#"{"__type":"AccessDeniedException"}"#.to_string())
            }
        });
        let err = glue(&endpoint)
            .resolve_or_register_for_write(v3)
            .expect_err("a version that cannot be fetched");
        assert!(err.message().contains("AccessDenied"), "got: {err}");
    }

    #[test]
    fn an_unknown_apicurio_id_kind_is_a_configuration_error_naming_both() {
        let err = ApicurioIdKind::from_name("both").expect_err("not a kind");
        assert_eq!(err.category(), "configuration");
        assert!(err.message().contains("global"), "got: {err}");
        assert!(err.message().contains("content"), "got: {err}");
    }
}
