//! The `config` tables of the file source and sink.

use std::path::PathBuf;

use serde::Deserialize;

use crate::connector::compression::{DEFAULT_MAX_DECOMPRESSED_BYTES, FileCompression};
use crate::connector::table_format::{TableFormatSinkConfig, TableFormatSourceConfig};

fn default_true() -> bool {
    true
}

fn default_poll_interval_ms() -> u64 {
    1_000
}

fn default_settle_ms() -> u64 {
    200
}

fn default_rotate_max_rows() -> usize {
    100_000
}

fn default_rotate_max_bytes() -> usize {
    134_217_728
}

fn default_rotate_max_age_ms() -> u64 {
    60_000
}

fn default_max_decompressed_bytes() -> u64 {
    DEFAULT_MAX_DECOMPRESSED_BYTES
}

fn default_rotate_prefix() -> String {
    "part".to_string()
}

/// Directory-watch options for [`FileSource`](crate::connector::file::FileSource).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileWatchConfig {
    /// Interval between directory polls in milliseconds (default `1000`).
    #[serde(default = "default_poll_interval_ms")]
    pub poll_interval_ms: u64,
    /// Minimum duration in milliseconds a file's size and mtime must remain
    /// unchanged before reading (default `200`).
    #[serde(default = "default_settle_ms")]
    pub settle_ms: u64,
    /// Optional JSON state file recording completed file paths across restarts.
    #[serde(default)]
    pub state_path: Option<PathBuf>,
    /// Read currently settled files once and reach EOF instead of tailing.
    #[serde(default)]
    pub stop_at_end: bool,
}

impl Default for FileWatchConfig {
    fn default() -> Self {
        Self {
            poll_interval_ms: default_poll_interval_ms(),
            settle_ms: default_settle_ms(),
            state_path: None,
            stop_at_end: false,
        }
    }
}

/// File rotation options for [`FileSink`](crate::connector::file::FileSink).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileRotateConfig {
    /// Maximum rows per part file (`0` disables; default `100_000`).
    #[serde(default = "default_rotate_max_rows")]
    pub max_rows: usize,
    /// Maximum estimated in-memory bytes of the rows held for a part file
    /// (`0` disables; default `134_217_728`).
    #[serde(default = "default_rotate_max_bytes")]
    pub max_bytes: usize,
    /// Maximum wall-clock milliseconds since first batch (`0` disables; default `60_000`).
    #[serde(default = "default_rotate_max_age_ms")]
    pub max_age_ms: u64,
    /// Filename prefix before timestamp and sequence (default `"part"`).
    #[serde(default = "default_rotate_prefix")]
    pub prefix: String,
    /// Filename suffix (for example `".parquet"` or `".csv.gz"`).
    #[serde(default)]
    pub suffix: String,
}

impl Default for FileRotateConfig {
    fn default() -> Self {
        Self {
            max_rows: default_rotate_max_rows(),
            max_bytes: default_rotate_max_bytes(),
            max_age_ms: default_rotate_max_age_ms(),
            prefix: default_rotate_prefix(),
            suffix: String::new(),
        }
    }
}

/// The `config` table of a [`FileSource`](crate::connector::file::FileSource).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileSourceConfig {
    /// The file, directory, or glob pattern to read.
    pub path: PathBuf,
    /// Optional glob pattern relative to `path` (for example `"**/*.parquet"`).
    #[serde(default)]
    pub glob: Option<String>,
    /// Transparent decompression (`none`, `auto`, `gzip`, `zstd`, `br`).
    #[serde(default)]
    pub compression: FileCompression,
    /// Extract Hive-style `col=val` directory segments into columns.
    #[serde(default)]
    pub hive_partitioning: bool,
    /// Optional SQL predicate over Hive partition columns or table stats.
    #[serde(default)]
    pub partition_filter: Option<String>,
    /// Optional directory watch mode with settle detection and completion tracking.
    #[serde(default)]
    pub watch: Option<FileWatchConfig>,
    /// Optional open lakehouse table format (`delta` or `iceberg`).
    #[serde(default)]
    pub table_format: Option<TableFormatSourceConfig>,
    /// The most bytes one decompressed file may expand to, so a compression
    /// bomb fails instead of filling the disk (default 16 GiB, at least `1`).
    #[serde(default = "default_max_decompressed_bytes")]
    pub max_decompressed_bytes: u64,
}

impl FileSourceConfig {
    /// A config reading `path`.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            glob: None,
            compression: FileCompression::None,
            hive_partitioning: false,
            partition_filter: None,
            watch: None,
            table_format: None,
            max_decompressed_bytes: DEFAULT_MAX_DECOMPRESSED_BYTES,
        }
    }
}

/// The `config` table of a [`FileSink`](crate::connector::file::FileSink).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileSinkConfig {
    /// The file or base directory to write.
    pub path: PathBuf,
    /// Replace the file rather than append to it. The footer formats,
    /// `parquet` and `avro`, cannot be appended to a non-empty file and stay
    /// readable, so they want this or a path of their own. Default `false`.
    #[serde(default)]
    pub truncate: bool,
    /// Transparent compression (`none`, `auto`, `gzip`, `zstd`, `br`).
    #[serde(default)]
    pub compression: FileCompression,
    /// Data-driven Hive partition columns (for example `"dt"` or `"dt" "country"`).
    #[serde(default, deserialize_with = "crate::config::one_or_many")]
    pub partition_by: Vec<String>,
    /// Whether partition columns remain in the written data files (default `true`).
    #[serde(default = "default_true")]
    pub include_partition_columns: bool,
    /// Optional row/byte/age rotation settings for multi-part output.
    #[serde(default)]
    pub rotate: Option<FileRotateConfig>,
    /// Optional open lakehouse table format (`delta` or `iceberg`).
    #[serde(default)]
    pub table_format: Option<TableFormatSinkConfig>,
}

impl FileSinkConfig {
    /// A config appending to `path`.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            truncate: false,
            compression: FileCompression::None,
            partition_by: Vec::new(),
            include_partition_columns: true,
            rotate: None,
            table_format: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connector::from_kdl_str;
    use crate::connector::schema::deserialize_config;

    #[test]
    fn a_source_table_needs_a_path() {
        let table = from_kdl_str("path \"/data/in.csv\"\nfield \"v\" type=\"int64\"\n").unwrap();
        let cfg: FileSourceConfig = deserialize_config(&table, "FileSource").unwrap();
        assert_eq!(cfg, FileSourceConfig::new("/data/in.csv"));

        let empty = from_kdl_str("field \"v\" type=\"int64\"\n").unwrap();
        let err = deserialize_config::<FileSourceConfig>(&empty, "FileSource").unwrap_err();
        assert_eq!(err.category(), "configuration");
        assert!(err.to_string().contains("path"), "got: {err}");
    }

    #[test]
    fn a_sink_table_defaults_to_appending() {
        let table = from_kdl_str("path \"/data/out.ndjson\"\n").unwrap();
        let cfg: FileSinkConfig = deserialize_config(&table, "FileSink").unwrap();
        assert_eq!(cfg, FileSinkConfig::new("/data/out.ndjson"));

        let truncating = from_kdl_str("path \"/data/out.parquet\"\ntruncate #true\n").unwrap();
        let cfg: FileSinkConfig = deserialize_config(&truncating, "FileSink").unwrap();
        assert!(cfg.truncate);
    }

    #[test]
    fn a_wrong_typed_truncate_names_the_key() {
        let table = from_kdl_str("path \"/data/out\"\ntruncate \"yes\"\n").unwrap();
        let err = deserialize_config::<FileSinkConfig>(&table, "FileSink").unwrap_err();
        assert!(err.to_string().contains("truncate"), "got: {err}");
    }

    #[test]
    fn extended_file_source_and_sink_options_parse() {
        let src_table = from_kdl_str(
            r#"
            path "/data/events"
            glob "**/*.parquet"
            compression "auto"
            hive_partitioning #true
            partition_filter "dt >= '2026-11-01'"
            watch poll_interval_ms=250 settle_ms=100 stop_at_end=#true
            table_format kind="delta" version=2 schema_evolution=#true
            "#,
        )
        .unwrap();
        let src: FileSourceConfig = deserialize_config(&src_table, "FileSource").unwrap();
        assert_eq!(src.glob.as_deref(), Some("**/*.parquet"));
        assert_eq!(src.compression, FileCompression::Auto);
        assert!(src.hive_partitioning);
        assert!(src.watch.is_some());
        assert!(src.table_format.is_some());

        let sink_table = from_kdl_str(
            r#"
            path "/data/out"
            compression "zstd"
            partition_by "dt" "country"
            include_partition_columns #false
            rotate max_rows=5000 suffix=".parquet.zst"
            table_format kind="iceberg" write_mode="merge" merge_keys="id"
            "#,
        )
        .unwrap();
        let sink: FileSinkConfig = deserialize_config(&sink_table, "FileSink").unwrap();
        assert_eq!(sink.compression, FileCompression::Zstd);
        assert_eq!(sink.partition_by, vec!["dt", "country"]);
        assert!(!sink.include_partition_columns);
        assert_eq!(sink.rotate.unwrap().max_rows, 5000);
        assert!(sink.table_format.is_some());

        let single_part = from_kdl_str("path \"/data/out\"\npartition_by \"dt\"\n").expect("kdl");
        let parsed: FileSinkConfig = deserialize_config(&single_part, "FileSink").unwrap();
        assert_eq!(parsed.partition_by, vec!["dt"]);
    }
}
