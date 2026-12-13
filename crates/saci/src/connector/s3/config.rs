//! Serde-derived configuration for the cloud object store (`s3`, `gcs`, `azure`)
//! source and sink.
//!
//! Every struct and enum here carries `#[serde(deny_unknown_fields)]`: a key
//! the connector cannot honour is a configuration error, not something to drop
//! silently.

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;
use std::sync::Arc;

use object_store::ObjectStore;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};
use object_store::azure::{AzureConfigKey, MicrosoftAzureBuilder};
use object_store::gcp::{GoogleCloudStorageBuilder, GoogleConfigKey};
use serde::Deserialize;

use crate::connector::SchemaFrom;
use crate::connector::compression::{DEFAULT_MAX_DECOMPRESSED_BYTES, FileCompression};
use crate::connector::table_format::{TableFormatSinkConfig, TableFormatSourceConfig};
use crate::error::SaciError;

fn default_true() -> bool {
    true
}

/// Cloud object-store backend selected on [`ConnectionConfig`].
#[derive(Deserialize, Debug, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum ObjectStoreProvider {
    /// AWS S3 and S3-compatible services (MinIO, RustFS, R2, Ceph).
    #[default]
    #[serde(alias = "aws")]
    S3,
    /// Google Cloud Storage (`gs://`).
    #[serde(alias = "gcp")]
    Gcs,
    /// Azure Blob Storage / Azure Data Lake Storage Gen2 (`abfs://` / `az://`).
    #[serde(alias = "adls", alias = "azblob")]
    Azure,
}

/// Typed server-side encryption configuration for S3 objects.
#[derive(Deserialize, Clone, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum S3EncryptionConfig {
    /// Server-side encryption with Amazon S3 managed keys (`AES256`).
    SseS3,
    /// Server-side encryption with AWS KMS keys (`sse:kms`).
    SseKms {
        /// Optional KMS key ARN or alias; omitted uses the bucket default key.
        #[serde(default)]
        kms_key_id: Option<String>,
    },
    /// Server-side encryption with customer-provided 256-bit keys (`sse-c`).
    SseC {
        /// Base64-encoded 32-byte key. Mutually exclusive with `customer_key_file`.
        #[serde(default)]
        customer_key_base64: Option<String>,
        /// Path to a file containing the 32-byte raw or base64-encoded key.
        #[serde(default)]
        customer_key_file: Option<String>,
    },
}

impl fmt::Debug for S3EncryptionConfig {
    /// Key material prints as `<redacted>`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SseS3 => f.write_str("SseS3"),
            Self::SseKms { kms_key_id } => f
                .debug_struct("SseKms")
                .field("kms_key_id", kms_key_id)
                .finish(),
            Self::SseC {
                customer_key_base64,
                customer_key_file,
            } => f
                .debug_struct("SseC")
                .field(
                    "customer_key_base64",
                    &redacted(customer_key_base64.as_ref()),
                )
                .field("customer_key_file", customer_key_file)
                .finish(),
        }
    }
}

/// `Some("<redacted>")` for a value that is set, `None` for one that is not.
fn redacted(secret: Option<&String>) -> Option<&'static str> {
    secret.map(|_| "<redacted>")
}

/// Endpoint, credentials and client options shared by both halves.
#[derive(Deserialize, Clone, Default)]
#[serde(deny_unknown_fields)]
pub struct ConnectionConfig {
    /// Cloud object store backend (`"s3"` default, `"gcs"`, or `"azure"`).
    #[serde(default)]
    pub provider: ObjectStoreProvider,
    /// Bucket (S3/GCS) or container (Azure) name. Required.
    pub bucket: String,
    /// Service endpoint, for example `http://127.0.0.1:9000`. Absent uses the
    /// provider default endpoint.
    #[serde(default)]
    pub endpoint: Option<String>,
    /// Region (S3).
    #[serde(default)]
    pub region: Option<String>,
    /// Static access key (S3).
    #[serde(default)]
    pub access_key_id: Option<String>,
    /// Static secret key (S3), or fallback Azure access key.
    #[serde(default)]
    pub secret_access_key: Option<String>,
    /// Session token for a short-lived credential (S3).
    #[serde(default)]
    pub session_token: Option<String>,
    /// Permit plain HTTP. Required for a local emulator / S3-compatible server.
    #[serde(default)]
    pub allow_http: bool,
    /// Address S3 bucket as `bucket.host` instead of `host/bucket`.
    #[serde(default)]
    pub virtual_hosted_style: bool,
    /// Send unsigned requests and fetch no credentials, for a public bucket.
    #[serde(default)]
    pub skip_signature: bool,
    /// Seed the builder from environment variables first.
    #[serde(default)]
    pub from_env: bool,
    /// Typed S3 server-side encryption settings (`sse_s3`, `sse_kms`, `sse_c`).
    #[serde(default)]
    pub encryption: Option<Box<S3EncryptionConfig>>,
    /// GCS service-account JSON key file path.
    #[serde(default)]
    pub service_account_path: Option<String>,
    /// GCS service-account JSON key contents.
    #[serde(default)]
    pub service_account_key: Option<String>,
    /// GCS application default credentials path/value.
    #[serde(default)]
    pub application_credentials: Option<String>,
    /// Azure storage account name.
    #[serde(default)]
    pub account_name: Option<String>,
    /// Azure storage account access key.
    #[serde(default)]
    pub access_key: Option<String>,
    /// Azure SAS token query string (e.g., `"sv=2022-11-02&ss=b..."`).
    #[serde(default)]
    pub sas_token: Option<String>,
    /// Azure service principal client ID.
    #[serde(default)]
    pub client_id: Option<String>,
    /// Azure service principal client secret.
    #[serde(default)]
    pub client_secret: Option<String>,
    /// Azure AD tenant ID.
    #[serde(default)]
    pub tenant_id: Option<String>,
    /// Connect to local Azurite Azure Storage emulator.
    #[serde(default)]
    pub use_emulator: bool,
    /// Every remaining provider-specific `object_store` option by name.
    #[serde(default)]
    pub options: BTreeMap<String, String>,
}

impl fmt::Debug for ConnectionConfig {
    /// Credentials and tokens print as `<redacted>`, and `options`, which can
    /// carry any provider key, prints its names only.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectionConfig")
            .field("provider", &self.provider)
            .field("bucket", &self.bucket)
            .field("endpoint", &self.endpoint)
            .field("region", &self.region)
            .field("access_key_id", &self.access_key_id)
            .field(
                "secret_access_key",
                &redacted(self.secret_access_key.as_ref()),
            )
            .field("session_token", &redacted(self.session_token.as_ref()))
            .field("allow_http", &self.allow_http)
            .field("virtual_hosted_style", &self.virtual_hosted_style)
            .field("skip_signature", &self.skip_signature)
            .field("from_env", &self.from_env)
            .field("encryption", &self.encryption)
            .field("service_account_path", &self.service_account_path)
            .field(
                "service_account_key",
                &redacted(self.service_account_key.as_ref()),
            )
            .field(
                "application_credentials",
                &redacted(self.application_credentials.as_ref()),
            )
            .field("account_name", &self.account_name)
            .field("access_key", &redacted(self.access_key.as_ref()))
            .field("sas_token", &redacted(self.sas_token.as_ref()))
            .field("client_id", &self.client_id)
            .field("client_secret", &redacted(self.client_secret.as_ref()))
            .field("tenant_id", &self.tenant_id)
            .field("use_emulator", &self.use_emulator)
            .field("options", &self.options.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl ConnectionConfig {
    /// The absolute URI of `prefix` in this store, the form a table format
    /// writes into its metadata: `s3://bucket/prefix`, `gs://bucket/prefix`, or
    /// for Azure `abfss://container@account.dfs.core.windows.net/prefix` (with
    /// an account name) or `az://container/prefix`.
    #[must_use]
    pub fn table_uri(&self, prefix: &str) -> String {
        let prefix = prefix.trim_matches('/');
        let root = match self.provider {
            ObjectStoreProvider::S3 => format!("s3://{}", self.bucket),
            ObjectStoreProvider::Gcs => format!("gs://{}", self.bucket),
            ObjectStoreProvider::Azure => match &self.account_name {
                Some(account) => {
                    format!("abfss://{}@{account}.dfs.core.windows.net", self.bucket)
                }
                None => format!("az://{}", self.bucket),
            },
        };
        if prefix.is_empty() {
            root
        } else {
            format!("{root}/{prefix}")
        }
    }

    /// Build the object client both halves share.
    ///
    /// Synchronous and opens no connection: construction never touches the
    /// network, so `saci-service validate` and `serve` remain load-time safe.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when an `options` key is not valid
    /// for the selected `provider`, or when the builder rejects the combined
    /// settings.
    pub fn build_store(&self, what: &str) -> Result<Arc<dyn ObjectStore>, SaciError> {
        self.validate_provider_fields(what)?;
        match self.provider {
            ObjectStoreProvider::S3 => self.build_s3_store(what),
            ObjectStoreProvider::Gcs => self.build_gcs_store(what),
            ObjectStoreProvider::Azure => self.build_azure_store(what),
        }
    }

    fn validate_provider_fields(&self, what: &str) -> Result<(), SaciError> {
        if self.provider != ObjectStoreProvider::S3 && self.encryption.is_some() {
            return Err(SaciError::configuration(format!(
                "{what}: connection.encryption (S3 SSE) is only supported with provider=\"s3\""
            )));
        }
        if self.provider != ObjectStoreProvider::S3 {
            // `secret_access_key` doubles as the Azure account key.
            let gcs_secret =
                self.provider == ObjectStoreProvider::Gcs && self.secret_access_key.is_some();
            if self.region.is_some()
                || self.access_key_id.is_some()
                || self.session_token.is_some()
                || self.virtual_hosted_style
                || gcs_secret
            {
                return Err(SaciError::configuration(format!(
                    "{what}: S3 connection fields (region, access_key_id, secret_access_key, \
                     session_token, virtual_hosted_style) require provider=\"s3\"{}",
                    if self.provider == ObjectStoreProvider::Azure {
                        "; under provider=\"azure\" secret_access_key is the account key"
                    } else {
                        ""
                    }
                )));
            }
        }
        if self.provider != ObjectStoreProvider::Gcs
            && (self.service_account_path.is_some()
                || self.service_account_key.is_some()
                || self.application_credentials.is_some())
        {
            return Err(SaciError::configuration(format!(
                "{what}: GCS credentials (service_account_path, service_account_key, \
                 application_credentials) require provider=\"gcs\""
            )));
        }
        if self.provider != ObjectStoreProvider::Azure
            && (self.account_name.is_some()
                || self.access_key.is_some()
                || self.sas_token.is_some()
                || self.client_id.is_some()
                || self.client_secret.is_some()
                || self.tenant_id.is_some()
                || self.use_emulator)
        {
            return Err(SaciError::configuration(format!(
                "{what}: Azure connection fields (account_name, access_key, sas_token, client_id, \
                 client_secret, tenant_id, use_emulator) require provider=\"azure\""
            )));
        }
        Ok(())
    }

    fn build_s3_store(&self, what: &str) -> Result<Arc<dyn ObjectStore>, SaciError> {
        let mut builder = if self.from_env {
            AmazonS3Builder::from_env()
        } else {
            AmazonS3Builder::new()
        };
        for (key, value) in &self.options {
            let key = AmazonS3ConfigKey::from_str(key).map_err(|e| {
                SaciError::configuration(format!("{what}: unknown connection option '{key}': {e}"))
            })?;
            builder = builder.with_config(key, value);
        }
        builder = builder.with_bucket_name(&self.bucket);
        if let Some(endpoint) = &self.endpoint {
            builder = builder.with_endpoint(endpoint);
        }
        if let Some(region) = &self.region {
            builder = builder.with_region(region);
        }
        if let Some(access_key_id) = &self.access_key_id {
            builder = builder.with_access_key_id(access_key_id);
        }
        if let Some(secret_access_key) = &self.secret_access_key {
            builder = builder.with_secret_access_key(secret_access_key);
        }
        if let Some(session_token) = &self.session_token {
            builder = builder.with_token(session_token);
        }
        if let Some(encryption) = &self.encryption {
            builder = apply_s3_encryption(what, builder, encryption.as_ref())?;
        }
        let store = builder
            .with_allow_http(self.allow_http)
            .with_virtual_hosted_style_request(self.virtual_hosted_style)
            .with_skip_signature(self.skip_signature)
            .build()
            .map_err(|e| SaciError::configuration(format!("{what}: {e}")))?;
        Ok(Arc::new(store))
    }

    fn build_gcs_store(&self, what: &str) -> Result<Arc<dyn ObjectStore>, SaciError> {
        let mut builder = if self.from_env {
            GoogleCloudStorageBuilder::from_env()
        } else {
            GoogleCloudStorageBuilder::new()
        };
        for (key, value) in &self.options {
            let key = GoogleConfigKey::from_str(key).map_err(|e| {
                SaciError::configuration(format!(
                    "{what}: unknown GCS connection option '{key}': {e}"
                ))
            })?;
            builder = builder.with_config(key, value);
        }
        builder = builder
            .with_bucket_name(&self.bucket)
            .with_skip_signature(self.skip_signature);
        if let Some(endpoint) = &self.endpoint {
            builder = builder.with_base_url(endpoint);
        }
        if let Some(path) = &self.service_account_path {
            builder = builder.with_service_account_path(path);
        }
        if let Some(key) = &self.service_account_key {
            builder = builder.with_service_account_key(key);
        }
        if let Some(creds) = &self.application_credentials {
            builder = builder.with_config(GoogleConfigKey::ApplicationCredentials, creds);
        }
        if self.allow_http {
            builder = builder.with_config(
                GoogleConfigKey::Client(object_store::ClientConfigKey::AllowHttp),
                "true",
            );
        }
        let store = builder
            .build()
            .map_err(|e| SaciError::configuration(format!("{what}: {e}")))?;
        Ok(Arc::new(store))
    }

    fn build_azure_store(&self, what: &str) -> Result<Arc<dyn ObjectStore>, SaciError> {
        let mut builder = if self.from_env {
            MicrosoftAzureBuilder::from_env()
        } else {
            MicrosoftAzureBuilder::new()
        };
        for (key, value) in &self.options {
            let key = AzureConfigKey::from_str(key).map_err(|e| {
                SaciError::configuration(format!(
                    "{what}: unknown Azure connection option '{key}': {e}"
                ))
            })?;
            builder = builder.with_config(key, value);
        }
        builder = builder
            .with_container_name(&self.bucket)
            .with_allow_http(self.allow_http)
            .with_skip_signature(self.skip_signature)
            .with_use_emulator(self.use_emulator);
        if let Some(endpoint) = &self.endpoint {
            builder = builder.with_endpoint(endpoint.clone());
        }
        if let Some(account) = &self.account_name {
            builder = builder.with_account(account);
        }
        if let Some(key) = self
            .access_key
            .as_deref()
            .or(self.secret_access_key.as_deref())
        {
            builder = builder.with_access_key(key);
        }
        if let Some(sas) = &self.sas_token {
            let has_pair = sas
                .trim_start_matches('?')
                .split('&')
                .any(|seg| seg.contains('='));
            if !has_pair {
                return Err(SaciError::configuration(format!(
                    "{what}: connection.sas_token must contain key=value pairs"
                )));
            }
            // The builder percent-decodes the token and encodes each pair once
            // when it signs a request; pairs split by hand would be encoded
            // twice.
            builder = builder.with_config(AzureConfigKey::SasKey, sas);
        }
        if let Some(cid) = &self.client_id {
            builder = builder.with_client_id(cid);
        }
        if let Some(csec) = &self.client_secret {
            builder = builder.with_client_secret(csec);
        }
        if let Some(tid) = &self.tenant_id {
            builder = builder.with_tenant_id(tid);
        }
        let store = builder
            .build()
            .map_err(|e| SaciError::configuration(format!("{what}: {e}")))?;
        Ok(Arc::new(store))
    }
}

fn apply_s3_encryption(
    what: &str,
    mut builder: AmazonS3Builder,
    encryption: &S3EncryptionConfig,
) -> Result<AmazonS3Builder, SaciError> {
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;

    let set_key =
        |b: AmazonS3Builder, key_name: &str, val: &str| -> Result<AmazonS3Builder, SaciError> {
            let key = AmazonS3ConfigKey::from_str(key_name).map_err(|e| {
                SaciError::configuration(format!("{what}: internal S3 key error: {e}"))
            })?;
            Ok(b.with_config(key, val))
        };

    match encryption {
        S3EncryptionConfig::SseS3 => set_key(builder, "aws_server_side_encryption", "AES256"),
        S3EncryptionConfig::SseKms { kms_key_id } => {
            builder = set_key(builder, "aws_server_side_encryption", "aws:kms")?;
            if let Some(id) = kms_key_id {
                if id.trim().is_empty() {
                    return Err(SaciError::configuration(format!(
                        "{what}: connection.encryption.kms_key_id must not be empty"
                    )));
                }
                builder = set_key(builder, "aws_sse_kms_key_id", id.trim())?;
            }
            Ok(builder)
        }
        S3EncryptionConfig::SseC {
            customer_key_base64,
            customer_key_file,
        } => {
            let b64 = match (customer_key_base64, customer_key_file) {
                (Some(inline), None) => {
                    let decoded = STANDARD.decode(inline.trim()).map_err(|e| {
                        SaciError::configuration(format!(
                            "{what}: connection.encryption.customer_key_base64 is invalid base64: {e}"
                        ))
                    })?;
                    if decoded.len() != 32 {
                        return Err(SaciError::configuration(format!(
                            "{what}: connection.encryption.customer_key_base64 must decode to 32 bytes, got {}",
                            decoded.len()
                        )));
                    }
                    inline.trim().to_string()
                }
                (None, Some(path)) => {
                    let raw = std::fs::read(path).map_err(|e| {
                        SaciError::configuration(format!(
                            "{what}: cannot read connection.encryption.customer_key_file '{path}': {e}"
                        ))
                    })?;
                    if raw.len() == 32 {
                        STANDARD.encode(raw)
                    } else {
                        let text = std::str::from_utf8(&raw).map_err(|_| {
                            SaciError::configuration(format!(
                                "{what}: connection.encryption.customer_key_file '{path}' must be 32 raw bytes or base64"
                            ))
                        })?;
                        let trimmed = text.trim();
                        let decoded = STANDARD.decode(trimmed).map_err(|e| {
                            SaciError::configuration(format!(
                                "{what}: connection.encryption.customer_key_file '{path}' is invalid base64: {e}"
                            ))
                        })?;
                        if decoded.len() != 32 {
                            return Err(SaciError::configuration(format!(
                                "{what}: connection.encryption.customer_key_file '{path}' must decode to 32 bytes, got {}",
                                decoded.len()
                            )));
                        }
                        trimmed.to_string()
                    }
                }
                _ => {
                    return Err(SaciError::configuration(format!(
                        "{what}: connection.encryption (sse_c) requires exactly one of 'customer_key_base64' or 'customer_key_file'"
                    )));
                }
            };
            builder = set_key(builder, "aws_server_side_encryption", "sse-c")?;
            set_key(builder, "aws_sse_customer_key_base64", &b64)
        }
    }
}

/// Configuration for [`crate::connector::s3::source::S3Source`].
#[derive(Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct S3SourceConfig {
    /// Endpoint, credentials and client options.
    pub connection: ConnectionConfig,
    /// Path prefix listed, `orders/2026` style. Empty lists the whole bucket.
    #[serde(default)]
    pub prefix: String,
    /// Where the Arrow schema handed to the format comes from.
    #[serde(default)]
    pub schema_from: SchemaFrom,
    /// Transparent decompression (`none`, `auto`, `gzip`, `zstd`, `br`).
    #[serde(default)]
    pub compression: FileCompression,
    /// Extract Hive-style `col=val` key segments into columns.
    #[serde(default)]
    pub hive_partitioning: bool,
    /// Optional SQL predicate over Hive partition columns or table stats.
    #[serde(default)]
    pub partition_filter: Option<String>,
    /// Optional open lakehouse table format (`delta` or `iceberg`).
    #[serde(default)]
    pub table_format: Option<TableFormatSourceConfig>,
    /// The most bytes one decompressed object may expand to, so a compression
    /// bomb fails instead of filling the disk (default 16 GiB, at least `1`).
    #[serde(default = "default_max_decompressed_bytes")]
    pub max_decompressed_bytes: u64,
}

fn default_max_decompressed_bytes() -> u64 {
    DEFAULT_MAX_DECOMPRESSED_BYTES
}

impl Default for S3SourceConfig {
    fn default() -> Self {
        Self {
            connection: ConnectionConfig::default(),
            prefix: String::new(),
            schema_from: SchemaFrom::default(),
            compression: FileCompression::default(),
            hive_partitioning: false,
            partition_filter: None,
            table_format: None,
            max_decompressed_bytes: DEFAULT_MAX_DECOMPRESSED_BYTES,
        }
    }
}

/// Configuration for [`crate::connector::s3::sink::S3Sink`].
#[derive(Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct S3SinkConfig {
    /// Endpoint, credentials and client options.
    pub connection: ConnectionConfig,
    /// Path prefix every written object lands under.
    #[serde(default)]
    pub prefix: String,
    /// Appended to the generated key, `.csv` style.
    #[serde(default)]
    pub suffix: String,
    /// The row/byte/age thresholds that close the open object.
    #[serde(default)]
    pub flush: Flush,
    /// Transparent compression (`none`, `auto`, `gzip`, `zstd`, `br`).
    #[serde(default)]
    pub compression: FileCompression,
    /// Data-driven Hive partition columns (for example `"dt"` or `"dt" "country"`).
    #[serde(default, deserialize_with = "crate::config::one_or_many")]
    pub partition_by: Vec<String>,
    /// Whether partition columns remain inside uploaded objects (default `true`).
    #[serde(default = "default_true")]
    pub include_partition_columns: bool,
    /// Optional open lakehouse table format (`delta` or `iceberg`).
    #[serde(default)]
    pub table_format: Option<TableFormatSinkConfig>,
}

impl Default for S3SinkConfig {
    fn default() -> Self {
        Self {
            connection: ConnectionConfig::default(),
            prefix: String::new(),
            suffix: String::new(),
            flush: Flush::default(),
            compression: FileCompression::default(),
            partition_by: Vec::new(),
            include_partition_columns: true,
            table_format: None,
        }
    }
}

/// How much this sink accumulates, or how long it waits, before it writes the
/// open object to S3.
#[derive(Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Flush {
    /// Rows accumulated into the open object.
    #[serde(default = "default_flush_max_rows")]
    pub max_rows: usize,
    /// Encoded bytes accumulated into the open object.
    #[serde(default = "default_flush_max_bytes")]
    pub max_bytes: usize,
    /// Wall-clock milliseconds since the open object took its first batch.
    #[serde(default = "default_flush_max_age_ms")]
    pub max_age_ms: u64,
}

impl Default for Flush {
    fn default() -> Self {
        Self {
            max_rows: default_flush_max_rows(),
            max_bytes: default_flush_max_bytes(),
            max_age_ms: default_flush_max_age_ms(),
        }
    }
}

fn default_flush_max_rows() -> usize {
    100_000
}

fn default_flush_max_bytes() -> usize {
    134_217_728
}

fn default_flush_max_age_ms() -> u64 {
    60_000
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::connector::{ConfigValue, from_kdl_str};

    fn config(raw: &str) -> ConfigValue {
        from_kdl_str(raw).expect("parse test config")
    }

    #[test]
    fn the_documented_defaults_land() {
        assert_eq!(
            Flush::default(),
            Flush {
                max_rows: 100_000,
                max_bytes: 134_217_728,
                max_age_ms: 60_000,
            }
        );
        assert_eq!(SchemaFrom::default(), SchemaFrom::Config);
        let sink = S3SinkConfig::deserialize(config(r#"connection { bucket "b" }"#))
            .expect("sink config parses");
        assert_eq!(sink.flush, Flush::default());
        assert_eq!(sink.prefix, "");
        assert_eq!(sink.suffix, "");
        assert_eq!(sink.compression, FileCompression::None);
        assert!(sink.partition_by.is_empty());
        assert!(sink.include_partition_columns);
        let src = S3SourceConfig::deserialize(config(r#"connection { bucket "b" }"#))
            .expect("source config parses");
        assert_eq!(src.schema_from, SchemaFrom::Config);
        assert_eq!(src.prefix, "");
        assert_eq!(src.compression, FileCompression::None);
        assert!(!src.hive_partitioning);
    }

    #[test]
    fn the_field_key_belongs_to_the_factory_not_the_structs() {
        let text = "connection { bucket \"b\" }\nfield \"id\" type=\"int64\"";
        assert!(S3SourceConfig::deserialize(config(text)).is_err());
        assert!(S3SinkConfig::deserialize(config(text)).is_err());
    }

    #[test]
    fn deny_unknown_fields_rejects_a_typo() {
        let err = S3SinkConfig::deserialize(config("connection { bucket \"b\" }\nbogus_key \"x\""))
            .expect_err("unknown key must be rejected");
        assert!(err.to_string().contains("bogus_key"));
        let err = ConnectionConfig::deserialize(config("bucket \"b\"\nbogus 1"))
            .expect_err("unknown connection key must be rejected");
        assert!(err.to_string().contains("bogus"));
    }

    #[test]
    fn an_unknown_connection_option_is_a_configuration_error_naming_it() {
        let cfg = ConnectionConfig::deserialize(config(
            "bucket \"b\"\noptions {\n    bogus_key \"v\"\n}",
        ))
        .expect("config parses");
        let err = cfg.build_store("S3Source").expect_err("unknown option");
        assert_eq!(err.category(), "configuration");
        assert!(err.message().contains("bogus_key"));
    }

    #[tokio::test]
    async fn sas_token_percent_encoded_signature_builds_and_garbage_is_configuration() {
        use object_store::ObjectStoreExt as _;
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let (head_tx, head_rx) = std::sync::mpsc::channel::<String>();
        std::thread::spawn(move || {
            if let Ok((mut conn, _)) = listener.accept() {
                let mut buf = [0u8; 4096];
                let n = conn.read(&mut buf).unwrap_or(0);
                let head = String::from_utf8_lossy(&buf[..n]).into_owned();
                let _ = head_tx.send(head.lines().next().unwrap_or_default().to_string());
                let _ = conn.write_all(
                    b"HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                );
            }
        });
        let cfg = ConnectionConfig::deserialize(config(&format!(
            r#"provider "azure"
               bucket "c"
               account_name "acct"
               endpoint "http://127.0.0.1:{port}"
               allow_http #true
               sas_token "sv=2022-11-02&sig=AbC%2Bd%3D""#
        )))
        .expect("config parses");
        let store = cfg.build_store("S3Sink").expect("a decoded SAS builds");
        let _ = store.head(&object_store::path::Path::from("k")).await;
        let request_line = head_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the store sent a request");
        assert!(
            request_line.contains("sig=AbC%2Bd%3D"),
            "the signature must reach the wire encoded exactly once: {request_line}"
        );
        assert!(!request_line.contains("%252B"), "{request_line}");

        let garbage = ConnectionConfig::deserialize(config(
            r#"provider "azure"
               bucket "c"
               account_name "acct"
               sas_token "sv""#,
        ))
        .expect("config parses");
        let err = garbage
            .build_store("S3Sink")
            .expect_err("no key=value pair");
        assert_eq!(err.category(), "configuration");
        assert!(err.message().contains("sas_token"), "{err}");
    }

    #[test]
    fn debug_redacts_secrets() {
        let cfg = ConnectionConfig {
            bucket: "b".to_string(),
            secret_access_key: Some("S3CR3T".to_string()),
            session_token: Some("TOKEN-VALUE".to_string()),
            options: BTreeMap::from([("aws_secret_option".to_string(), "OPT-SECRET".to_string())]),
            encryption: Some(Box::new(S3EncryptionConfig::SseC {
                customer_key_base64: Some("KEY-MATERIAL".to_string()),
                customer_key_file: None,
            })),
            ..Default::default()
        };
        let shown = format!("{cfg:?}");
        assert!(shown.contains("<redacted>"), "{shown}");
        for secret in ["S3CR3T", "TOKEN-VALUE", "OPT-SECRET", "KEY-MATERIAL"] {
            assert!(!shown.contains(secret), "{secret} leaked: {shown}");
        }
        assert!(
            shown.contains("aws_secret_option"),
            "option keys still show"
        );
    }

    #[test]
    fn schema_from_parses_snake_case_names() {
        let cfg = S3SourceConfig::deserialize(config(
            "connection { bucket \"b\" }\nschema_from \"payload\"",
        ))
        .expect("source config parses");
        assert_eq!(cfg.schema_from, SchemaFrom::Payload);
    }

    #[test]
    fn build_store_makes_no_request() {
        let cfg = ConnectionConfig::deserialize(config(
            "bucket \"b\"\nendpoint \"http://127.0.0.1:1\"\nallow_http #true",
        ))
        .expect("config parses");
        cfg.build_store("S3Source")
            .expect("construction is request-free");
    }

    #[test]
    fn gcs_and_azure_providers_build_request_free() {
        let gcs = ConnectionConfig::deserialize(config(
            r#"provider "gcs"
               bucket "gcs-bucket"
               endpoint "http://127.0.0.1:4443"
               allow_http #true
               skip_signature #true"#,
        ))
        .expect("gcs parses");
        gcs.build_store("S3Source").expect("gcs store builds");

        let az = ConnectionConfig::deserialize(config(
            r#"provider "azure"
               bucket "az-container"
               account_name "devstoreaccount1"
               use_emulator #true
               allow_http #true"#,
        ))
        .expect("azure parses");
        az.build_store("S3Sink").expect("azure store builds");
    }

    #[test]
    fn typed_s3_encryption_modes_parse_and_validate() {
        for kdl in [
            r#"bucket "b"
               encryption kind="sse_s3""#,
            r#"bucket "b"
               encryption kind="sse_kms" kms_key_id="arn:aws:kms:us-east-1:123:key/abc""#,
            r#"bucket "b"
               encryption kind="sse_c" customer_key_base64="AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=""#,
        ] {
            let cfg = ConnectionConfig::deserialize(config(kdl)).expect("parses");
            cfg.build_store("S3Sink").expect("valid encryption builds");
        }

        let bad = ConnectionConfig::deserialize(config(
            r#"bucket "b"
               encryption kind="sse_c" customer_key_base64="AAAA""#,
        ))
        .expect("parses");
        let err = bad.build_store("S3Sink").expect_err("short key refused");
        assert_eq!(err.category(), "configuration");
        assert!(err.message().contains("32 bytes"), "got: {err}");

        let s3_sink =
            S3SinkConfig::deserialize(config("connection { bucket \"b\" }\npartition_by \"dt\"\n"))
                .expect("single partition_by parses");
        assert_eq!(s3_sink.partition_by, vec!["dt"]);

        let gcs_on_s3 = ConnectionConfig::deserialize(config(
            r#"bucket "b"
               service_account_path "/tmp/sa.json""#,
        ))
        .expect("parses");
        let err = gcs_on_s3
            .build_store("S3Source")
            .expect_err("GCS creds on S3 refused");
        assert_eq!(err.category(), "configuration");
        assert!(err.message().contains("provider=\"gcs\""), "got: {err}");

        let azure_on_gcs = ConnectionConfig::deserialize(config(
            r#"provider "gcs"
               bucket "b"
               account_name "acct""#,
        ))
        .expect("parses");
        let err = azure_on_gcs
            .build_store("S3Sink")
            .expect_err("Azure fields on GCS refused");
        assert_eq!(err.category(), "configuration");
        assert!(err.message().contains("provider=\"azure\""), "got: {err}");
    }

    #[test]
    fn s3_only_fields_are_refused_under_gcs_and_azure() {
        for kdl in [
            r#"provider "gcs"
               bucket "b"
               region "us-east-1""#,
            r#"provider "gcs"
               bucket "b"
               secret_access_key "s""#,
            r#"provider "azure"
               bucket "c"
               account_name "acct"
               session_token "t""#,
            r#"provider "azure"
               bucket "c"
               account_name "acct"
               virtual_hosted_style #true"#,
        ] {
            let cfg = ConnectionConfig::deserialize(config(kdl)).expect("parses");
            let err = cfg.build_store("S3Sink").expect_err(kdl);
            assert_eq!(err.category(), "configuration");
            assert!(err.message().contains("provider=\"s3\""), "got: {err}");
        }

        let azure_alias = ConnectionConfig::deserialize(config(
            r#"provider "azure"
               bucket "c"
               account_name "acct"
               secret_access_key "AAAA"
               use_emulator #true"#,
        ))
        .expect("parses");
        azure_alias
            .build_store("S3Sink")
            .expect("secret_access_key is the Azure account key");
    }
}
