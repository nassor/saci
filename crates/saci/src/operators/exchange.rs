//! Distributed and local stream repartitioning operator (`ExchangeSystem`).

use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::RecordBatch;
#[cfg(feature = "distributed")]
use arrow_select::concat::concat_batches;
use async_trait::async_trait;

use crate::dataset::{Dataset, intern_component_name};
use crate::error::{SaciError, SaciResult};
use crate::partition::{BucketRows, KeyPartition, PartitionMode, partition_indices};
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
    pub workflow_id: std::sync::Arc<str>,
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
///   Round-robin seeds from 0 there, so every instance buckets the same input
///   the same way and together they keep each row exactly once.
/// - In standalone local mode, `hash` and `round_robin` rows are partitioned
///   into `num_partitions` buckets and coalesced in partition order, while
///   `broadcast` and `gather` pass the input through: one process holds every
///   partition, so replicating or routing rows to it would only copy them.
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
    ///
    /// The id must be unique per workflow: two exchange systems sharing one
    /// share an inbox, and each would drain the other's rows. Every node of a
    /// workflow must use the same id for the same operator: the receiver
    /// queues a peer's rows under the stage id the sender names, and a
    /// processor of the cluster DAG runner picks up any stage that is neither
    /// a `link:` stage nor another processor's id.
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

        // An empty batch goes through the same partitioning as any other: its
        // key columns are checked, and it has no rows to keep.
        let kp = data.get_resource::<KeyPartition>().copied();
        let out = if let Some(kp) = kp {
            let seed = if matches!(self.mode, PartitionMode::RoundRobin) {
                0
            } else {
                self.sequence.fetch_add(1, Ordering::Relaxed)
            };
            let buckets = partition_indices(&input, &self.mode, kp.num_instances.max(1), seed)?;
            match buckets
                .into_iter()
                .find(|(ord, _)| *ord == kp.instance_ordinal)
            {
                Some((_, rows)) => rows.take(&input)?,
                None => RecordBatch::new_empty(schema),
            }
        } else if matches!(
            self.mode,
            PartitionMode::Broadcast | PartitionMode::Gather { .. }
        ) {
            input
        } else {
            let seq = self.sequence.fetch_add(1, Ordering::Relaxed);
            let width = self.num_partitions.unwrap_or(1).max(1);
            let mut buckets = partition_indices(&input, &self.mode, width, seq)?;
            // Coalesce in ordinal order: concatenate the row indices and
            // gather once instead of gathering every bucket and concatenating.
            match buckets.len() {
                0 => RecordBatch::new_empty(schema),
                1 => buckets.remove(0).1.take(&input)?,
                _ => {
                    let mut rows = Vec::with_capacity(input.num_rows());
                    for (_, bucket) in buckets {
                        bucket.extend_into(input.num_rows(), &mut rows);
                    }
                    BucketRows::Rows(rows).take(&input)?
                }
            }
        };

        data.put_batch_named(self.target_component, out)
    }

    /// Ship this node's input through the cluster router and keep what the
    /// router's local inbox holds for this stage: this node's own slice plus
    /// anything peers delivered.
    #[cfg(feature = "distributed")]
    fn run_distributed(
        &self,
        ctx: &DistributedExchangeResource,
        data: &mut Dataset,
    ) -> SaciResult<()> {
        let input = data.batch_named(self.source_component)?.clone();
        let schema = input.schema();
        let received = ctx.router.shuffle_batch(
            &ctx.workflow_id,
            &self.stage_id,
            self.source_component,
            &input,
            &self.mode,
        )?;
        // A peer's batch may order its columns differently; align each by
        // name before the positional concat. A batch that differs otherwise
        // is dropped alone: the rows this stage drained were already
        // acknowledged to their senders, so failing the stage would lose
        // every one of them.
        let policy = crate::schema::EvolutionPolicy {
            drop_extra_columns: true,
            ..crate::schema::EvolutionPolicy::strict()
        };
        let mut aligned = Vec::with_capacity(received.len());
        for b in received {
            let result = if b.num_columns() == schema.fields().len() {
                crate::schema::evolve_batch(&b, &schema, policy)
            } else {
                Err(SaciError::configuration(format!(
                    "{} columns where this node has {}",
                    b.num_columns(),
                    schema.fields().len()
                )))
            };
            match result {
                Ok(batch) => aligned.push(batch),
                Err(_e) => {
                    #[cfg(feature = "tracing")]
                    tracing::error!(
                        target: crate::distributed::CLUSTER_LOG_TARGET,
                        workflow = %ctx.workflow_id,
                        stage = %self.stage_id,
                        component = self.source_component,
                        rows = b.num_rows(),
                        error = %_e,
                        "exchange stage dropped a peer batch whose schema differs from this node's"
                    );
                    #[cfg(not(feature = "tracing"))]
                    let _ = &_e;
                    crate::metrics::instruments()
                        .workflow(&ctx.workflow_id)
                        .pass_error();
                }
            }
        }
        data.put_batch_named(self.target_component, concat_or_empty(&schema, aligned)?)
    }
}

#[cfg(feature = "distributed")]
fn concat_or_empty(
    schema: &arrow_schema::SchemaRef,
    mut batches: Vec<RecordBatch>,
) -> SaciResult<RecordBatch> {
    match batches.len() {
        0 => Ok(RecordBatch::new_empty(schema.clone())),
        1 => Ok(batches.pop().expect("len == 1")),
        _ => concat_batches(schema, &batches)
            .map_err(|e| SaciError::generic(format!("ExchangeSystem concat failed: {e}"))),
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
            return self.run_distributed(&ctx, data);
        }
        self.run_local(data)
    }

    fn run_sync(&self, data: &mut Dataset) -> Option<Result<(), SaciError>> {
        #[cfg(feature = "distributed")]
        if let Some(ctx) = data.get_resource::<DistributedExchangeResource>().cloned() {
            return Some(self.run_distributed(&ctx, data));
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
    use crate::partition::partition_batch;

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

    #[tokio::test]
    async fn empty_batch_with_missing_hash_key_is_refused() {
        let sys = ExchangeSystem::in_place(
            "Item",
            PartitionMode::Hash {
                keys: vec!["nope".to_string()],
            },
        )
        .unwrap()
        .with_partitions(3);
        for key_partition in [None, Some(KeyPartition::new(1, 3))] {
            let mut ds = Dataset::new();
            if let Some(kp) = key_partition {
                ds.insert_resource(kp);
            }
            ds.register_schema("Item", sample_schema()).unwrap();
            let err = sys.run(&mut ds).await.unwrap_err();
            assert_eq!(err.category(), "configuration", "{key_partition:?}");
        }
    }

    #[tokio::test]
    async fn key_partition_keeps_only_own_bucket() {
        let mode = PartitionMode::Hash {
            keys: vec!["k".to_string()],
        };
        let sys = ExchangeSystem::in_place("Item", mode.clone()).unwrap();
        let batch = sample_batch(&[("a", 1), ("b", 2), ("c", 3), ("d", 4), ("e", 5), ("f", 6)]);
        let buckets = partition_batch(&batch, &mode, 3, 0).unwrap();
        for ord in 0..3 {
            let mut ds = Dataset::new();
            ds.insert_resource(KeyPartition::new(ord, 3));
            ds.register_schema("Item", sample_schema()).unwrap();
            ds.append_record_batch("Item", batch.clone()).unwrap();
            sys.run(&mut ds).await.unwrap();
            let got = ds.batch_named("Item").unwrap();
            let want = buckets.iter().find(|(o, _)| *o == ord).map_or_else(
                || RecordBatch::new_empty(sample_schema()),
                |(_, b)| b.clone(),
            );
            assert_eq!(*got, want, "ordinal {ord}");
        }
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
            workflow_id: "wf".into(),
        });
        ds1.register_schema("Item", sample_schema()).unwrap();
        ds1.append_record_batch(
            "Item",
            sample_batch(&[("alpha", 1), ("beta", 2), ("gamma", 3)]),
        )
        .unwrap();
        r2.register_workflow("wf");
        sys.run(&mut ds1).await.unwrap();
        let out1 = ds1.batch_named("Item").unwrap().clone();
        assert_eq!(
            r1.flush_outbox("wf").await,
            0,
            "every remote slice delivered"
        );

        let mut ds2 = Dataset::new();
        ds2.insert_resource(DistributedExchangeResource {
            router: Arc::clone(&r2),
            workflow_id: "wf".into(),
        });
        ds2.register_schema("Item", sample_schema()).unwrap();
        ds2.append_record_batch("Item", sample_batch(&[])).unwrap();
        sys.run(&mut ds2).await.unwrap();
        let out2 = ds2.batch_named("Item").unwrap().clone();

        assert_eq!(out1.num_rows() + out2.num_rows(), 3);
    }

    /// A peer batch whose columns come in another order is aligned by name;
    /// one missing a column is dropped alone and logged, and the stage keeps
    /// every other row it drained.
    #[cfg(all(feature = "distributed", feature = "tracing"))]
    #[test]
    fn distributed_exchange_mismatch_keeps_aligned_rows() {
        use std::collections::BTreeMap;

        use crate::distributed::exchange::{InMemoryExchangeMesh, LogCapture};

        let mesh = InMemoryExchangeMesh::new();
        let r1 = mesh.add_router(1, BTreeMap::from([(1, "127.0.0.1:9301".to_string())]));
        let sys = ExchangeSystem::in_place(
            "Item",
            PartitionMode::Hash {
                keys: vec!["k".to_string()],
            },
        )
        .unwrap()
        .with_stage_id("ex_node");

        let swapped = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("v", DataType::Int64, false),
                Field::new("k", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![7])) as ArrayRef,
                Arc::new(StringArray::from(vec!["peer"])) as ArrayRef,
            ],
        )
        .unwrap();
        let narrow = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, false)])),
            vec![Arc::new(StringArray::from(vec!["narrow"; 2])) as ArrayRef],
        )
        .unwrap();
        let inbox = r1.inbox("wf", "ex_node", "Item");
        inbox.try_push(swapped).unwrap();
        inbox.try_push(narrow).unwrap();

        let (logs, _guard) = LogCapture::install();
        let mut ds = Dataset::new();
        ds.insert_resource(DistributedExchangeResource {
            router: Arc::clone(&r1),
            workflow_id: "wf".into(),
        });
        ds.register_schema("Item", sample_schema()).unwrap();
        ds.append_record_batch("Item", sample_batch(&[("local", 1)]))
            .unwrap();
        sys.run_sync(&mut ds)
            .expect("runs synchronously")
            .expect("a mismatched peer batch does not fail the stage");

        let out = ds.batch_named("Item").unwrap();
        let mut keys: Vec<&str> = out
            .column_by_name("k")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .iter()
            .flatten()
            .collect();
        keys.sort_unstable();
        assert_eq!(keys, ["local", "peer"]);
        let errors = logs.cluster_lines("ERROR");
        assert!(
            errors
                .iter()
                .any(|l| l.contains("dropped a peer batch") && l.contains("rows=2")),
            "{errors:?}"
        );
    }

    /// One process holds every partition, so broadcasting to them must not
    /// multiply the rows.
    #[tokio::test]
    async fn standalone_broadcast_with_partitions_is_identity() {
        let sys = ExchangeSystem::in_place("Item", PartitionMode::Broadcast)
            .unwrap()
            .with_partitions(4);
        let mut ds = Dataset::new();
        ds.register_schema("Item", sample_schema()).unwrap();
        ds.append_record_batch(
            "Item",
            sample_batch(&[("a", 1), ("b", 2), ("c", 3), ("d", 4), ("e", 5)]),
        )
        .unwrap();

        sys.run(&mut ds).await.unwrap();

        assert_eq!(ds.batch_named("Item").unwrap().num_rows(), 5);
    }

    /// Instances that each keep their ordinal of a round-robin split must
    /// bucket the same input identically, or rows repeat and vanish.
    #[tokio::test]
    async fn round_robin_key_partition_is_disjoint_and_complete() {
        let batch = sample_batch(&[("a", 1), ("b", 2), ("c", 3), ("d", 4), ("e", 5), ("f", 6)]);
        let mut seen = Vec::new();
        for ord in 0..3 {
            // A separate operator instance per node, as each node builds its own.
            let sys = ExchangeSystem::in_place("Item", PartitionMode::RoundRobin).unwrap();
            // Advance this instance's counter so a per-instance seed would differ.
            for _ in 0..ord {
                let mut warm = Dataset::new();
                warm.register_schema("Item", sample_schema()).unwrap();
                warm.append_record_batch("Item", batch.clone()).unwrap();
                sys.run(&mut warm).await.unwrap();
            }
            let mut ds = Dataset::new();
            ds.insert_resource(KeyPartition::new(ord, 3));
            ds.register_schema("Item", sample_schema()).unwrap();
            ds.append_record_batch("Item", batch.clone()).unwrap();
            sys.run(&mut ds).await.unwrap();
            let out = ds.batch_named("Item").unwrap();
            let v = out
                .column_by_name("v")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            seen.extend(v.values().iter().copied());
        }
        seen.sort_unstable();
        assert_eq!(seen, (1..=6).collect::<Vec<i64>>());
    }

    #[cfg(feature = "distributed")]
    fn two_node_ds(
        r: &Arc<crate::distributed::exchange::ExchangeRouter>,
        rows: RecordBatch,
    ) -> Dataset {
        let mut ds = Dataset::new();
        ds.insert_resource(DistributedExchangeResource {
            router: Arc::clone(r),
            workflow_id: "wf".into(),
        });
        ds.register_schema("Item", rows.schema()).unwrap();
        ds.append_record_batch("Item", rows).unwrap();
        ds
    }

    #[cfg(feature = "distributed")]
    fn two_node_mesh() -> Arc<crate::distributed::exchange::ExchangeRouter> {
        use std::collections::BTreeMap;
        let mesh = crate::distributed::exchange::InMemoryExchangeMesh::new();
        let members = BTreeMap::from([
            (1, "127.0.0.1:9301".to_string()),
            (2, "127.0.0.1:9302".to_string()),
        ]);
        let r1 = mesh.add_router(1, members.clone());
        mesh.add_router(2, members).register_workflow("wf");
        r1
    }

    /// A row too large for one peer frame fails the run instead of
    /// queueing it.
    #[cfg(feature = "distributed")]
    #[tokio::test]
    async fn exchange_operator_oversized_row_fails_the_run() {
        let r1 = two_node_mesh();
        let big = "x".repeat(13 << 20);
        let sys = ExchangeSystem::in_place("Item", PartitionMode::Broadcast)
            .unwrap()
            .with_stage_id("ex_node");
        let mut ds = two_node_ds(&r1, sample_batch(&[(big.as_str(), 1)]));
        let err = sys.run(&mut ds).await.unwrap_err();
        assert!(err.to_string().contains("peer frame limit"), "{err}");
        assert_eq!(r1.outbox_entries("wf"), 0);
    }

    #[cfg(feature = "distributed")]
    #[tokio::test]
    async fn distributed_run_surfaces_partition_error() {
        let r1 = two_node_mesh();
        let sys = ExchangeSystem::in_place(
            "Item",
            PartitionMode::Hash {
                keys: vec!["absent".to_string()],
            },
        )
        .unwrap()
        .with_stage_id("ex_node");
        let mut ds = two_node_ds(&r1, sample_batch(&[("a", 1), ("b", 2)]));
        let err = sys.run(&mut ds).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("partition key column 'absent' not found"),
            "{err}"
        );
    }

    /// A peer batch with an extra column, or a nullable column where this
    /// node's is required, is dropped alone and logged.
    #[cfg(all(feature = "distributed", feature = "tracing"))]
    #[test]
    fn distributed_exchange_drops_extra_column_and_nullable_into_required() {
        use std::collections::BTreeMap;

        use crate::distributed::exchange::{InMemoryExchangeMesh, LogCapture};

        let mesh = InMemoryExchangeMesh::new();
        let r1 = mesh.add_router(1, BTreeMap::from([(1, "127.0.0.1:9301".to_string())]));
        let sys = ExchangeSystem::in_place(
            "Item",
            PartitionMode::Hash {
                keys: vec!["k".to_string()],
            },
        )
        .unwrap()
        .with_stage_id("ex_node");

        let extra = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("k", DataType::Utf8, false),
                Field::new("v", DataType::Int64, false),
                Field::new("extra", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["extra"; 3])) as ArrayRef,
                Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
                Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
            ],
        )
        .unwrap();
        let nullable = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("k", DataType::Utf8, true),
                Field::new("v", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec![Some("nullable"), None])) as ArrayRef,
                Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
            ],
        )
        .unwrap();
        let inbox = r1.inbox("wf", "ex_node", "Item");
        inbox.try_push(extra).unwrap();
        inbox.try_push(nullable).unwrap();

        let (logs, _guard) = LogCapture::install();
        let mut ds = two_node_ds(&r1, sample_batch(&[("local", 1)]));
        sys.run_sync(&mut ds)
            .expect("runs synchronously")
            .expect("a mismatched peer batch does not fail the stage");

        let out = ds.batch_named("Item").unwrap();
        let keys: Vec<&str> = out
            .column_by_name("k")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .iter()
            .flatten()
            .collect();
        assert_eq!(keys, ["local"]);
        let errors = logs.cluster_lines("ERROR");
        for rows in ["rows=3", "rows=2"] {
            assert!(
                errors
                    .iter()
                    .any(|l| l.contains("dropped a peer batch") && l.contains(rows)),
                "{rows}: {errors:?}"
            );
        }
    }
}
