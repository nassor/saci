//! Distributed and local stream repartitioning operator (`ExchangeSystem`).

use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::RecordBatch;
use arrow_select::concat::concat_batches;
use async_trait::async_trait;

use crate::dataset::{Dataset, intern_component_name};
use crate::error::{SaciError, SaciResult};
use crate::partition::{KeyPartition, PartitionMode, partition_batch};
use crate::system::{System, SystemMeta};

/// Resource injected into a [`Dataset`] by the cluster runner so
/// [`ExchangeSystem`] can ship partitioned slices to peer nodes via
/// [`ExchangeRouter`](crate::distributed::exchange::ExchangeRouter).
#[cfg(feature = "distributed")]
#[derive(Clone, Debug)]
pub struct DistributedExchangeResource {
    /// Active cluster exchange router for this node.
    pub router: std::sync::Arc<crate::distributed::exchange::ExchangeRouter>,
    /// Workflow identifier owning the exchange operator.
    pub workflow_id: String,
}

/// Repartitions rows of `source_component` according to a [`PartitionMode`]
/// (`hash`, `round_robin`, `broadcast`, `gather`) and writes this partition's
/// rows to `target_component`.
///
/// - When [`DistributedExchangeResource`] is present (distributed cluster
///   mode), slices are routed over peer-to-peer TCP (or local inbox) via
///   `ExchangeRouter` without going through Raft consensus.
/// - When a [`KeyPartition`] resource is present without a router, rows are
///   partitioned locally and filtered to `KeyPartition::instance_ordinal`.
/// - In standalone local mode, rows are partitioned into `num_partitions`
///   buckets and coalesced in partition order.
#[derive(Debug)]
pub struct ExchangeSystem {
    source_component: &'static str,
    target_component: &'static str,
    mode: PartitionMode,
    num_partitions: Option<u32>,
    stage_id: String,
    sequence: AtomicU64,
}

impl Clone for ExchangeSystem {
    fn clone(&self) -> Self {
        Self {
            source_component: self.source_component,
            target_component: self.target_component,
            mode: self.mode.clone(),
            num_partitions: self.num_partitions,
            stage_id: self.stage_id.clone(),
            sequence: AtomicU64::new(self.sequence.load(Ordering::Relaxed)),
        }
    }
}

impl ExchangeSystem {
    /// Create a repartitioning operator reading `source_component` and writing
    /// to `target_component`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when `mode` is
    /// [`PartitionMode::Hash`] with an empty `keys` list.
    pub fn new(
        source_component: impl AsRef<str>,
        target_component: impl AsRef<str>,
        mode: PartitionMode,
    ) -> SaciResult<Self> {
        if let PartitionMode::Hash { ref keys } = mode
            && keys.is_empty()
        {
            return Err(SaciError::configuration(
                "ExchangeSystem hash partition mode requires at least one key field",
            ));
        }
        Ok(Self {
            source_component: intern_component_name(source_component.as_ref()),
            target_component: intern_component_name(target_component.as_ref()),
            mode,
            num_partitions: None,
            stage_id: "exchange".to_string(),
            sequence: AtomicU64::new(0),
        })
    }

    /// Repartition `component` in place.
    ///
    /// # Errors
    ///
    /// Same as [`Self::new`].
    pub fn in_place(component: impl AsRef<str>, mode: PartitionMode) -> SaciResult<Self> {
        Self::new(component.as_ref(), component.as_ref(), mode)
    }

    /// Override the partition width used in standalone mode when no cluster
    /// [`KeyPartition`] or [`DistributedExchangeResource`] is active.
    #[must_use]
    pub fn with_partitions(mut self, num_partitions: u32) -> Self {
        self.num_partitions = Some(num_partitions.max(1));
        self
    }

    /// Set the logical stage identifier used to disambiguate exchange inboxes
    /// within a workflow.
    #[must_use]
    pub fn with_stage_id(mut self, stage_id: impl Into<String>) -> Self {
        self.stage_id = stage_id.into();
        self
    }

    /// Configured [`PartitionMode`].
    #[must_use]
    pub const fn mode(&self) -> &PartitionMode {
        &self.mode
    }

    /// Configured standalone partition count override, if any.
    #[must_use]
    pub const fn num_partitions(&self) -> Option<u32> {
        self.num_partitions
    }

    fn run_local(&self, data: &mut Dataset) -> SaciResult<()> {
        let input = data.batch_named(self.source_component)?.clone();
        let schema = input.schema();
        if input.num_rows() == 0 {
            return data.put_batch_named(self.target_component, RecordBatch::new_empty(schema));
        }

        let seq = self.sequence.fetch_add(1, Ordering::Relaxed);
        let kp = data.get_resource::<KeyPartition>().copied();
        let out = if let Some(kp) = kp {
            let buckets = partition_batch(&input, &self.mode, kp.num_instances.max(1), seq)?;
            buckets
                .into_iter()
                .find(|(ord, _)| *ord == kp.instance_ordinal)
                .map(|(_, b)| b)
                .unwrap_or_else(|| RecordBatch::new_empty(schema))
        } else {
            let width = self.num_partitions.unwrap_or(1).max(1);
            let buckets = partition_batch(&input, &self.mode, width, seq)?;
            let batches: Vec<RecordBatch> = buckets.into_iter().map(|(_, b)| b).collect();
            if batches.is_empty() {
                RecordBatch::new_empty(schema)
            } else if batches.len() == 1 {
                batches.into_iter().next().expect("len == 1")
            } else {
                concat_batches(&schema, &batches)
                    .map_err(|e| SaciError::generic(format!("ExchangeSystem concat failed: {e}")))?
            }
        };

        data.put_batch_named(self.target_component, out)
    }
}

#[async_trait]
impl System for ExchangeSystem {
    fn meta(&self) -> SystemMeta {
        #[cfg_attr(not(feature = "distributed"), allow(unused_mut))]
        let mut meta = SystemMeta::new("exchange")
            .reads_all_named(self.source_component)
            .writes_all_named(self.target_component)
            .reads_resource::<KeyPartition>();
        #[cfg(feature = "distributed")]
        {
            meta = meta.reads_resource::<DistributedExchangeResource>();
        }
        meta
    }

    async fn run(&self, data: &mut Dataset) -> Result<(), SaciError> {
        #[cfg(feature = "distributed")]
        if let Some(ctx) = data.get_resource::<DistributedExchangeResource>().cloned() {
            let input = data.batch_named(self.source_component)?.clone();
            let schema = input.schema();
            if input.num_rows() == 0 {
                let drained = ctx
                    .router
                    .inbox(&ctx.workflow_id, &self.stage_id, self.source_component)
                    .drain();
                let out = if drained.is_empty() {
                    RecordBatch::new_empty(schema)
                } else {
                    concat_batches(&schema, &drained).map_err(|e| {
                        SaciError::generic(format!("ExchangeSystem concat failed: {e}"))
                    })?
                };
                return data.put_batch_named(self.target_component, out);
            }
            let received = ctx
                .router
                .shuffle_batch(
                    &ctx.workflow_id,
                    &self.stage_id,
                    self.source_component,
                    &input,
                    &self.mode,
                )
                .await?;
            let out = if received.is_empty() {
                RecordBatch::new_empty(schema)
            } else if received.len() == 1 {
                received.into_iter().next().expect("len == 1")
            } else {
                concat_batches(&schema, &received)
                    .map_err(|e| SaciError::generic(format!("ExchangeSystem concat failed: {e}")))?
            };
            return data.put_batch_named(self.target_component, out);
        }

        self.run_local(data)
    }

    fn run_sync(&self, data: &mut Dataset) -> Option<Result<(), SaciError>> {
        #[cfg(feature = "distributed")]
        if data.get_resource::<DistributedExchangeResource>().is_some() {
            return None;
        }
        Some(self.run_local(data))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};

    use super::*;

    fn sample_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ]))
    }

    fn sample_batch(rows: &[(&str, i64)]) -> RecordBatch {
        RecordBatch::try_new(
            sample_schema(),
            vec![
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )) as ArrayRef,
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                )) as ArrayRef,
            ],
        )
        .unwrap()
    }

    #[test]
    fn empty_hash_keys_is_rejected() {
        let err = ExchangeSystem::in_place("Item", PartitionMode::Hash { keys: Vec::new() })
            .expect_err("empty hash keys should fail");
        assert!(err.to_string().contains("key field"));
    }

    #[tokio::test]
    async fn standalone_coalesces_all_rows_by_hash_bucket() {
        let sys = ExchangeSystem::in_place(
            "Item",
            PartitionMode::Hash {
                keys: vec!["k".to_string()],
            },
        )
        .unwrap()
        .with_partitions(3);

        let mut ds = Dataset::new();
        ds.register_schema("Item", sample_schema()).unwrap();
        ds.append_record_batch(
            "Item",
            sample_batch(&[("a", 1), ("b", 2), ("c", 3), ("a", 4), ("d", 5)]),
        )
        .unwrap();

        sys.run(&mut ds).await.unwrap();
        let out = ds.batch_named("Item").unwrap();
        assert_eq!(out.num_rows(), 5);
    }

    #[tokio::test]
    async fn key_partition_resource_keeps_only_local_ordinal() {
        let sys = ExchangeSystem::in_place(
            "Item",
            PartitionMode::Hash {
                keys: vec!["k".to_string()],
            },
        )
        .unwrap();

        let batch = sample_batch(&[("a", 1), ("b", 2), ("c", 3), ("d", 4), ("e", 5), ("f", 6)]);
        let mut total = 0usize;
        for ord in 0..3 {
            let mut ds = Dataset::new();
            ds.insert_resource(KeyPartition::new(ord, 3));
            ds.register_schema("Item", sample_schema()).unwrap();
            ds.append_record_batch("Item", batch.clone()).unwrap();
            sys.run(&mut ds).await.unwrap();
            total += ds.batch_named("Item").unwrap().num_rows();
        }
        assert_eq!(total, batch.num_rows());
    }

    #[cfg(feature = "distributed")]
    #[tokio::test]
    async fn distributed_exchange_routes_across_in_memory_mesh() {
        use std::collections::BTreeMap;

        use crate::distributed::exchange::InMemoryExchangeMesh;

        let mesh = InMemoryExchangeMesh::new();
        let members = BTreeMap::from([
            (1, "127.0.0.1:9301".to_string()),
            (2, "127.0.0.1:9302".to_string()),
        ]);
        let r1 = mesh.add_router(1, members.clone());
        let r2 = mesh.add_router(2, members);

        let sys = ExchangeSystem::in_place(
            "Item",
            PartitionMode::Hash {
                keys: vec!["k".to_string()],
            },
        )
        .unwrap()
        .with_stage_id("ex_node");

        let mut ds1 = Dataset::new();
        ds1.insert_resource(DistributedExchangeResource {
            router: Arc::clone(&r1),
            workflow_id: "wf".to_string(),
        });
        ds1.register_schema("Item", sample_schema()).unwrap();
        ds1.append_record_batch(
            "Item",
            sample_batch(&[("alpha", 1), ("beta", 2), ("gamma", 3)]),
        )
        .unwrap();
        sys.run(&mut ds1).await.unwrap();
        let out1 = ds1.batch_named("Item").unwrap().clone();

        let mut ds2 = Dataset::new();
        ds2.insert_resource(DistributedExchangeResource {
            router: Arc::clone(&r2),
            workflow_id: "wf".to_string(),
        });
        ds2.register_schema("Item", sample_schema()).unwrap();
        ds2.append_record_batch("Item", sample_batch(&[])).unwrap();
        sys.run(&mut ds2).await.unwrap();
        let out2 = ds2.batch_named("Item").unwrap().clone();

        assert_eq!(out1.num_rows() + out2.num_rows(), 3);
    }
}
