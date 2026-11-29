//! [`S3Source`]: an S3/GCS/Azure object stream read through a codec, with
//! transparent decompression, Hive partition pruning, and Delta/Iceberg reads.

use std::collections::VecDeque;
use std::io::Seek;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use arrow_schema::{Fields, Schema};
use async_trait::async_trait;
use futures_util::StreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;

use crate::codec::Codec;
use crate::connector::SchemaFrom;
use crate::connector::compression::{FileCompression, decompress_file};
use crate::connector::partition::{
    PartitionFilter, augment_batch_with_partitions, extract_hive_partitions,
};
use crate::connector::s3::config::S3SourceConfig;
use crate::connector::table_format::{ObjectTableStorage, TableFormatSourceConfig, load_snapshot};
use crate::error::SaciError;
use crate::io::{CorruptRecord, Source};
use crate::schema::{EvolutionPolicy, evolve_batch};

/// Batches the reader thread may queue before it blocks. Matches
/// the `file` connector's.
const CHANNEL_CAPACITY: usize = 4;

struct PendingObject {
    location: Path,
    partitions: Vec<(String, Option<String>)>,
    schema_evolution: bool,
}

/// Object-store [`Source`] (`s3`, `gcs`, `azure`). The codec decodes; this
/// type owns the object client, the spool file, the reader thread and the
/// channel.
pub struct S3Source {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    codec: Arc<dyn Codec>,
    declared: Arc<Schema>,
    schema_from: SchemaFrom,
    compression: FileCompression,
    hive_partitioning: bool,
    partition_filter: Option<PartitionFilter>,
    table_format: Option<TableFormatSourceConfig>,
    /// `None` until the first `next_batch` lists the prefix or loads snapshot.
    pending: Option<VecDeque<PendingObject>>,
    /// Batches from the object currently being decoded.
    current: Option<mpsc::Receiver<Result<RecordBatch, SaciError>>>,
    skip_corrupt: Arc<AtomicBool>,
    corrupt: Arc<Mutex<Vec<CorruptRecord>>>,
}

impl S3Source {
    /// Synchronous and opens no connection: the first request happens inside
    /// `next_batch`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when connection settings or
    /// `partition_filter` are invalid. No request is made.
    pub fn new(
        config: S3SourceConfig,
        schema: Arc<Schema>,
        codec: Arc<dyn Codec>,
    ) -> Result<Self, SaciError> {
        if let Some(tf) = &config.table_format {
            tf.validate("S3Source")?;
        }
        let store = config.connection.build_store("S3Source")?;
        let partition_filter = config
            .partition_filter
            .as_deref()
            .map(PartitionFilter::parse)
            .transpose()?;
        Ok(Self {
            store,
            prefix: Path::from(config.prefix),
            codec,
            declared: schema,
            schema_from: config.schema_from,
            compression: config.compression,
            hive_partitioning: config.hive_partitioning,
            partition_filter,
            table_format: config.table_format,
            pending: None,
            current: None,
            skip_corrupt: Arc::new(AtomicBool::new(false)),
            corrupt: Arc::new(Mutex::new(Vec::new())),
        })
    }

    #[cfg(test)]
    pub(crate) fn from_store(
        store: Arc<dyn ObjectStore>,
        config: S3SourceConfig,
        schema: Arc<Schema>,
        codec: Arc<dyn Codec>,
    ) -> Result<Self, SaciError> {
        if let Some(tf) = &config.table_format {
            tf.validate("S3Source")?;
        }
        let partition_filter = config
            .partition_filter
            .as_deref()
            .map(PartitionFilter::parse)
            .transpose()?;
        Ok(Self {
            store,
            prefix: Path::from(config.prefix),
            codec,
            declared: schema,
            schema_from: config.schema_from,
            compression: config.compression,
            hive_partitioning: config.hive_partitioning,
            partition_filter,
            table_format: config.table_format,
            pending: None,
            current: None,
            skip_corrupt: Arc::new(AtomicBool::new(false)),
            corrupt: Arc::new(Mutex::new(Vec::new())),
        })
    }
}

fn join_prefix(prefix: &Path, rel: &str) -> Path {
    let mut p = prefix.clone();
    for seg in rel.split('/').filter(|s| !s.is_empty()) {
        p = p.join(seg);
    }
    p
}

fn relative_to_prefix(prefix: &Path, location: &Path) -> String {
    let pfx = prefix.as_ref().trim_matches('/');
    let full = location.as_ref();
    if pfx.is_empty() {
        full.to_string()
    } else if full == pfx {
        String::new()
    } else if let Some(rest) = full.strip_prefix(pfx).and_then(|r| r.strip_prefix('/')) {
        rest.to_string()
    } else {
        full.to_string()
    }
}

#[async_trait]
impl Source for S3Source {
    fn schema(&self) -> Arc<Schema> {
        Arc::clone(&self.declared)
    }

    fn set_skip_corrupt(&mut self, skip: bool) {
        self.skip_corrupt.store(skip, Ordering::Relaxed);
    }

    fn drain_corrupt(&mut self) -> Vec<CorruptRecord> {
        self.corrupt
            .lock()
            .map(|mut g| std::mem::take(&mut *g))
            .unwrap_or_default()
    }

    async fn next_batch(&mut self) -> Result<Option<RecordBatch>, SaciError> {
        // 1. First call: resolve objects from lakehouse snapshot or object listing.
        if self.pending.is_none() {
            let mut objects = Vec::new();
            if let Some(tf) = &self.table_format {
                let storage = ObjectTableStorage::new(Arc::clone(&self.store), self.prefix.clone());
                let snap = load_snapshot(&storage, tf.kind, tf.version, tf.timestamp_as_of).await?;
                let schema_hint = snap.schema.as_deref().unwrap_or(self.declared.as_ref());
                for entry in snap.files {
                    let parts: Vec<(String, Option<String>)> = entry
                        .partition_values
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();
                    if let Some(f) = &self.partition_filter
                        && !f.matches_stats(
                            &parts,
                            &entry.min_values,
                            &entry.max_values,
                            Some(schema_hint),
                        )?
                    {
                        continue;
                    }
                    objects.push(PendingObject {
                        location: join_prefix(&self.prefix, &entry.path),
                        partitions: parts,
                        schema_evolution: tf.schema_evolution,
                    });
                }
            } else {
                let mut locations = Vec::new();
                let mut stream = self.store.list(Some(&self.prefix));
                while let Some(meta) = stream.next().await {
                    let meta = meta.map_err(|e| {
                        SaciError::generic(format!("S3Source: listing {}: {e}", self.prefix))
                    })?;
                    if meta.size == 0 {
                        continue;
                    }
                    locations.push(meta.location);
                }
                locations.sort_unstable();
                for loc in locations {
                    let rel = relative_to_prefix(&self.prefix, &loc);
                    if crate::connector::partition::is_ignorable_storage_artifact(&rel) {
                        continue;
                    }
                    let parts = if self.hive_partitioning || self.partition_filter.is_some() {
                        extract_hive_partitions(loc.as_ref())
                    } else {
                        Vec::new()
                    };
                    if let Some(f) = &self.partition_filter
                        && !f.matches(&parts, Some(self.declared.as_ref()))?
                    {
                        continue;
                    }
                    objects.push(PendingObject {
                        location: loc,
                        partitions: if self.hive_partitioning {
                            parts
                        } else {
                            Vec::new()
                        },
                        schema_evolution: false,
                    });
                }
            }
            self.pending = Some(objects.into());
        }

        loop {
            // 2. Drain the object currently being decoded before opening the next one.
            if let Some(rx) = &mut self.current {
                match rx.recv().await {
                    Some(Ok(batch)) => return Ok(Some(batch)),
                    Some(Err(e)) => {
                        self.current = None;
                        return Err(e);
                    }
                    None => {
                        self.current = None;
                        self.pending
                            .as_mut()
                            .expect("pending was just set")
                            .pop_front();
                    }
                }
            }

            // 3. Peek next object, or EOF once exhausted.
            let Some(obj) = self.pending.as_ref().expect("pending was just set").front() else {
                return Ok(None);
            };
            let location = obj.location.clone();
            let partitions = obj.partitions.clone();
            let schema_evolution = obj.schema_evolution;

            // 4. Stream the object into an unnamed tempfile.
            let result = self
                .store
                .get(&location)
                .await
                .map_err(|e| SaciError::generic(format!("S3Source: get {location}: {e}")))?;
            let mut stream = result.into_stream();
            let mut file = tokio::fs::File::from_std(
                tempfile::tempfile()
                    .map_err(|e| SaciError::generic(format!("S3Source: spool file: {e}")))?,
            );
            let mut size = 0usize;
            while let Some(chunk) = stream.next().await {
                let chunk = chunk.map_err(|e| {
                    SaciError::generic(format!("S3Source: download {location}: {e}"))
                })?;
                size += chunk.len();
                file.write_all(&chunk)
                    .await
                    .map_err(|e| SaciError::generic(format!("S3Source: spool write: {e}")))?;
            }
            file.flush()
                .await
                .map_err(|e| SaciError::generic(format!("S3Source: spool flush: {e}")))?;
            let mut spool = file.into_std().await;
            spool
                .rewind()
                .map_err(|e| SaciError::generic(format!("S3Source: spool rewind: {e}")))?;

            #[cfg(feature = "tracing")]
            tracing::info!(key = %location, bytes = size, "S3Source: object spooled");
            #[cfg(not(feature = "tracing"))]
            let _ = (&location, size);

            // 5. Decompress if needed and open the reader off the executor.
            let declared_arg = if self.codec.format() == "csv" {
                Some(Arc::clone(&self.declared))
            } else if schema_evolution || !partitions.is_empty() {
                None
            } else {
                match self.schema_from {
                    SchemaFrom::Config => Some(Arc::clone(&self.declared)),
                    SchemaFrom::Payload => None,
                }
            };
            let codec = Arc::clone(&self.codec);
            let compression = self.compression;
            let key_hint = location.to_string();
            let partitions_bg = partitions.clone();
            let skip_corrupt = self.skip_corrupt.load(Ordering::Relaxed);
            let (mut reader, object_schema) = tokio::task::spawn_blocking(move || {
                let mut decompressed = decompress_file(spool, compression, Some(&key_hint))?;
                let effective_declared = match declared_arg {
                    Some(ref full) if codec.format() == "csv" && !partitions_bg.is_empty() => {
                        Some(crate::connector::partition::resolve_partitioned_csv_schema(
                            &codec,
                            &mut decompressed,
                            full,
                            &partitions_bg,
                        ))
                    }
                    other => other,
                };
                let mut reader = codec.open_reader(decompressed.into(), effective_declared)?;
                reader.set_skip_corrupt(skip_corrupt);
                let schema = reader.schema();
                Ok::<_, SaciError>((reader, schema))
            })
            .await
            .map_err(|e| SaciError::generic(format!("S3Source: spawn_blocking panic: {e}")))??;

            if self.schema_from == SchemaFrom::Payload && !schema_evolution {
                let matches = if partitions.is_empty() {
                    object_schema.fields() == self.declared.fields()
                } else {
                    let stripped = crate::connector::partition::reader_schema_for_partitioned_file(
                        &self.declared,
                        &partitions,
                    );
                    object_schema.fields() == self.declared.fields()
                        || object_schema.fields() == stripped.fields()
                };
                if !matches {
                    return Err(SaciError::configuration(format!(
                        "S3Source: object '{location}' carries schema [{}] but the config declared [{}]",
                        render_fields(object_schema.fields()),
                        render_fields(self.declared.fields()),
                    )));
                }
            }

            // 6. Decode off the executor, feeding a bounded channel.
            let (tx, rx) = mpsc::channel(CHANNEL_CAPACITY);
            let corrupt_bg = Arc::clone(&self.corrupt);
            let declared_bg = Arc::clone(&self.declared);
            std::thread::spawn(move || {
                loop {
                    let res = reader.next_batch();
                    let drained = reader.drain_corrupt();
                    if !drained.is_empty()
                        && let Ok(mut guard) = corrupt_bg.lock()
                    {
                        guard.extend(drained);
                    }
                    match res {
                        Ok(None) => break,
                        Ok(Some(batch)) => {
                            let processed = if !partitions.is_empty() {
                                augment_batch_with_partitions(
                                    batch,
                                    Some(&declared_bg),
                                    &partitions,
                                )
                            } else {
                                Ok(batch)
                            }
                            .and_then(|b| {
                                if schema_evolution {
                                    evolve_batch(&b, &declared_bg, EvolutionPolicy::compatible())
                                } else {
                                    Ok(b)
                                }
                            });
                            match processed {
                                Ok(final_batch) => {
                                    if tx.blocking_send(Ok(final_batch)).is_err() {
                                        break;
                                    }
                                }
                                Err(e) => {
                                    let _ = tx.blocking_send(Err(e));
                                    break;
                                }
                            }
                        }
                        Err(e) => {
                            let _ = tx.blocking_send(Err(e));
                            break;
                        }
                    }
                }
            });
            self.current = Some(rx);
        }
    }
}

fn render_fields(fields: &Fields) -> String {
    fields
        .iter()
        .map(|f| format!("{}: {}", f.name(), f.data_type()))
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(all(test, feature = "codec-parquet"))]
mod tests {
    use arrow_schema::Schema;
    use object_store::PutPayload;
    use object_store::memory::InMemory;

    use crate::codec::parquet::ParquetCodec;

    use super::*;

    #[tokio::test]
    async fn a_source_whose_object_fails_to_open_reports_an_error_not_eof() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let location = Path::from("prefix/broken.parquet");
        store
            .put(
                &location,
                PutPayload::from(b"not a parquet file".as_slice()),
            )
            .await
            .expect("seed put succeeds");

        let mut source = S3Source {
            store,
            prefix: Path::from("prefix"),
            codec: Arc::new(ParquetCodec::new()),
            declared: Arc::new(Schema::empty()),
            schema_from: SchemaFrom::Payload,
            compression: FileCompression::None,
            hive_partitioning: false,
            partition_filter: None,
            table_format: None,
            pending: None,
            current: None,
            skip_corrupt: Arc::new(AtomicBool::new(false)),
            corrupt: Arc::new(Mutex::new(Vec::new())),
        };

        source
            .next_batch()
            .await
            .expect_err("a malformed object must not silently succeed");
        source.next_batch().await.expect_err(
            "retrying after a failed attempt must surface an error again, not a clean EOF",
        );
    }

    #[tokio::test]
    async fn payload_schema_mismatch_is_rejected_under_hive_partitioning() {
        use arrow_array::{Int64Array, StringArray};
        use arrow_schema::{DataType, Field};

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let file_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("unexpected", DataType::Utf8, false),
        ]));
        let file_batch = RecordBatch::try_new(
            Arc::clone(&file_schema),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringArray::from(vec!["x"])),
            ],
        )
        .unwrap();
        let payloads = ParquetCodec::new().encode_messages(&file_batch).unwrap();
        store
            .put(
                &Path::from("lake/region=us/part-0.parquet"),
                PutPayload::from(payloads[0].clone()),
            )
            .await
            .unwrap();

        let declared = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8, false),
        ]));
        let mut source = S3Source::from_store(
            store,
            S3SourceConfig {
                connection: Default::default(),
                prefix: "lake".to_string(),
                schema_from: SchemaFrom::Payload,
                compression: FileCompression::None,
                hive_partitioning: true,
                partition_filter: None,
                table_format: None,
            },
            declared,
            Arc::new(ParquetCodec::new()),
        )
        .expect("source");

        let err = source
            .next_batch()
            .await
            .expect_err("payload schema mismatch must fail even when hive_partitioning=#true");
        assert_eq!(err.category(), "configuration");
        assert!(err.message().contains("unexpected"), "got: {err}");
    }
}
