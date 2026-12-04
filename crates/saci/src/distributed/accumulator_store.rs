//! Helper functions for persisting and restoring window accumulator state.
//!
//! Both functions use [`ACCUMULATOR_STAGE_SENTINEL`] as the `stage_idx` so
//! accumulator checkpoints never collide with regular per-stage checkpoints.
//!
//! ## Payload format
//!
//! `save_accumulator_state` calls [`Dataset::write_component_ipc`], which writes only
//! the `WindowAccumulator` component. The payload is bounded by the accumulator
//! row-count rather than the full dataset size, so it stays well within the store's
//! [`max_checkpoint_bytes`](CheckpointStore::max_checkpoint_bytes) cap for typical
//! window counts.
//!
//! ## First-run bootstrap
//!
//! `load_accumulator_state` returns `Ok(None)` when no prior checkpoint exists.
//! The caller should treat `None` as an empty accumulator (zero prior rows).
//!
//! ## Chained keying
//!
//! Both functions take a bare `claim_id`, not a [`BatchClaim`](super::BatchClaim).
//! A save is written under the id of the claim the runner holds and names the
//! checkpoint it supersedes, so one checkpoint is the head of each chain. The
//! runner keeps the accumulator it last saved in memory and continues from that
//! rather than reading the store, because a save a follower forwards returns before
//! the follower's own replica applies it. A fresh claim's own id never has a
//! checkpoint yet, because the state is saved before the claim is acked.
//!
//! ## Rebalanced shards
//!
//! A partition rebalance merges every accumulator checkpoint and writes one
//! shard per partition ordinal under [`partition_accumulator_claim_id`]. A
//! runner with no chain loads its ordinal's shard with
//! [`load_accumulator_shard`] and names it as consumed on the next save.

#[cfg(feature = "windows")]
use std::collections::BTreeMap;

#[cfg(feature = "windows")]
use arrow_array::RecordBatch;

#[cfg(feature = "windows")]
use crate::SaciResult;
#[cfg(feature = "windows")]
use crate::component::Component;
#[cfg(feature = "windows")]
use crate::dataset::Dataset;
#[cfg(feature = "windows")]
use crate::distributed::checkpoint::{ACCUMULATOR_STAGE_SENTINEL, CheckpointStore, ConsumedShard};
#[cfg(feature = "windows")]
use crate::windows::{CURRENT_ACCUMULATOR_VERSION, WindowAccumulator};
use uuid::Uuid;

/// Load the window accumulator state persisted under `claim_id` from `store`.
///
/// The caller passes the id of the claim that wrote the checkpoint; a fresh
/// claim's own id would never have one, because the state is saved before the
/// claim is acked.
///
/// Returns the raw `RecordBatch` (after schema migration) so the caller can
/// append it into a pipeline registered with [`WindowAccumulator`].
/// Returns `Ok(None)` on the first run when no prior checkpoint exists.
#[cfg(feature = "windows")]
pub async fn load_accumulator_state(
    store: &(impl CheckpointStore + ?Sized),
    claim_id: Uuid,
) -> SaciResult<Option<RecordBatch>> {
    let checkpoint = store
        .load_checkpoint(claim_id, ACCUMULATOR_STAGE_SENTINEL)
        .await?;
    match checkpoint {
        None => Ok(None),
        Some(cp) => decode_accumulator_ipc(&cp.payload),
    }
}

/// Load partition `ordinal`'s rebalanced accumulator shard, with the
/// checkpoint's `created_at`, which the next save passes back as a
/// [`ConsumedShard`] so the store removes exactly the shard that was read.
///
/// Returns `Ok(None)` when no shard exists for the ordinal; a shard that
/// holds no rows answers `Some((None, created_at))`.
///
/// # Errors
///
/// Returns an error when the store read fails or the payload does not decode.
#[cfg(feature = "windows")]
pub async fn load_accumulator_shard(
    store: &(impl CheckpointStore + ?Sized),
    ordinal: u32,
) -> SaciResult<Option<(Option<RecordBatch>, u64)>> {
    let checkpoint = store
        .load_checkpoint(
            partition_accumulator_claim_id(ordinal),
            ACCUMULATOR_STAGE_SENTINEL,
        )
        .await?;
    let Some(cp) = checkpoint else {
        return Ok(None);
    };
    Ok(Some((decode_accumulator_ipc(&cp.payload)?, cp.created_at)))
}

/// Persist the window accumulator component from `data` to `store` under
/// `claim_id`.
///
/// Serialises only the `WindowAccumulator` component (not the whole dataset).
/// The payload size is validated against the store's
/// [`max_checkpoint_bytes`](CheckpointStore::max_checkpoint_bytes) before
/// writing. If the component is not registered in `data`, the save is a no-op.
/// `supersedes` and `consumed_shard` pass through to
/// [`CheckpointStore::save_accumulator_checkpoint`].
///
/// # Errors
///
/// Returns a configuration error when the payload reaches the store cap, and
/// whatever the store returns otherwise.
#[cfg(feature = "windows")]
pub async fn save_accumulator_state(
    store: &(impl CheckpointStore + ?Sized),
    claim_id: Uuid,
    data: &Dataset,
    supersedes: Option<Uuid>,
    consumed_shard: Option<ConsumedShard>,
) -> SaciResult<()> {
    let Some(buf) = encode_accumulator_state(store, data)? else {
        return Ok(());
    };
    store
        .save_accumulator_checkpoint(
            claim_id,
            buf,
            CURRENT_ACCUMULATOR_VERSION,
            supersedes,
            consumed_shard,
        )
        .await
}

/// Serialise the `WindowAccumulator` component of `data` for
/// [`CheckpointStore::save_accumulator_checkpoint`], refusing a payload that
/// reaches the store's cap before anything is written. `Ok(None)` when the
/// component is not registered in `data`: there is nothing to checkpoint.
///
/// # Errors
///
/// Returns a configuration error when the payload reaches the store cap, and
/// the dataset's own error when it cannot be serialised.
#[cfg(feature = "windows")]
pub(crate) fn encode_accumulator_state(
    store: &(impl CheckpointStore + ?Sized),
    data: &Dataset,
) -> SaciResult<Option<Vec<u8>>> {
    use crate::SaciError;

    if data.batch_named(WindowAccumulator::name()).is_err() {
        return Ok(None);
    }

    let mut buf = Vec::new();
    data.write_component_ipc::<WindowAccumulator>(&mut buf)?;

    let cap = store.max_checkpoint_bytes();
    if buf.len() >= cap {
        return Err(SaciError::configuration(format!(
            "accumulator checkpoint size {} bytes exceeds the store cap {cap} — \
             reduce the number of open windows or split the pipeline",
            buf.len(),
        )));
    }
    Ok(Some(buf))
}

/// Deterministic synthetic claim identifier associated with a partition
/// ordinal's rebalanced [`WindowAccumulator`]
/// checkpoint.
#[must_use]
pub fn partition_accumulator_claim_id(partition_ordinal: u32) -> Uuid {
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(b"saci-acc");
    bytes[12..16].copy_from_slice(&partition_ordinal.to_be_bytes());
    Uuid::from_bytes(bytes)
}

/// Decode a persisted [`WindowAccumulator`] checkpoint payload written by
/// [`save_accumulator_state`].
#[cfg(feature = "windows")]
pub(crate) fn decode_accumulator_ipc(bytes: &[u8]) -> SaciResult<Option<RecordBatch>> {
    if bytes.is_empty() {
        return Ok(None);
    }
    let dataset = Dataset::read_ipc(&mut &*bytes)?;
    let batch = match dataset.batch_named(WindowAccumulator::name()) {
        Err(_) => return Ok(None),
        Ok(b) if b.num_rows() == 0 => return Ok(None),
        Ok(b) => b.clone(),
    };
    let on_disk_version = dataset
        .schemas()
        .get_version(WindowAccumulator::name())
        .unwrap_or(1);
    WindowAccumulator::migrate(on_disk_version, batch).map(Some)
}

/// Encode a rebalanced [`WindowAccumulator`] batch in the exact single-component
/// IPC format expected by [`load_accumulator_state`].
#[cfg(feature = "windows")]
pub(crate) fn encode_accumulator_ipc(batch: &RecordBatch) -> SaciResult<Vec<u8>> {
    let rows = WindowAccumulator::from_record_batch(batch)?;
    let mut ds = Dataset::new();
    ds.register::<WindowAccumulator>()?;
    if !rows.is_empty() {
        ds.append::<WindowAccumulator>(&rows)?;
    }
    let mut buf = Vec::new();
    ds.write_component_ipc::<WindowAccumulator>(&mut buf)?;
    Ok(buf)
}

#[cfg(feature = "windows")]
fn merge_opt<T>(lhs: Option<T>, rhs: Option<T>, combine: impl FnOnce(T, T) -> T) -> Option<T> {
    match (lhs, rhs) {
        (Some(a), Some(b)) => Some(combine(a, b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

/// Merge and re-shard multiple [`WindowAccumulator`] batches across
/// `0..new_num_instances` using `key_hash.rem_euclid(new_num_instances)`.
///
/// Duplicate `(source_component, window_id, key_hash)` entries across input
/// batches have their partial aggregates (`count`, `sum_f64`, `min_f64`,
/// `max_f64`, session bounds, and watermark) merged. Empty partitions are
/// omitted from the returned map.
///
/// # Errors
///
/// Returns an error if any input batch fails `WindowAccumulator` decoding or
/// re-encoding.
#[cfg(feature = "windows")]
pub fn rebalance_accumulator_batches(
    batches: &[RecordBatch],
    new_num_instances: u32,
) -> SaciResult<BTreeMap<u32, RecordBatch>> {
    let width = i64::from(new_num_instances.max(1));
    let mut by_key: BTreeMap<(String, i64, i64), WindowAccumulator> = BTreeMap::new();
    for batch in batches {
        if batch.num_rows() == 0 {
            continue;
        }
        for row in WindowAccumulator::from_record_batch(batch)? {
            let key = (row.source_component.clone(), row.window_id, row.key_hash);
            match by_key.get_mut(&key) {
                Some(existing) => {
                    existing.count = existing.count.saturating_add(row.count);
                    existing.sum_f64 = merge_opt(existing.sum_f64, row.sum_f64, |a, b| a + b);
                    existing.min_f64 = merge_opt(existing.min_f64, row.min_f64, f64::min);
                    existing.max_f64 = merge_opt(existing.max_f64, row.max_f64, f64::max);
                    existing.session_start_ts =
                        merge_opt(existing.session_start_ts, row.session_start_ts, i64::min);
                    existing.session_end_ts =
                        merge_opt(existing.session_end_ts, row.session_end_ts, i64::max);
                    existing.finalized_at_watermark = merge_opt(
                        existing.finalized_at_watermark,
                        row.finalized_at_watermark,
                        i64::max,
                    );
                }
                None => {
                    by_key.insert(key, row);
                }
            }
        }
    }
    let mut buckets: BTreeMap<u32, Vec<WindowAccumulator>> = BTreeMap::new();
    for (_, row) in by_key {
        let target_ord = row.key_hash.rem_euclid(width) as u32;
        buckets.entry(target_ord).or_default().push(row);
    }
    let mut out = BTreeMap::new();
    for (ord, rows) in buckets {
        out.insert(ord, WindowAccumulator::to_record_batch(&rows)?);
    }
    Ok(out)
}

#[cfg(all(test, feature = "windows"))]
mod tests {
    use super::*;
    use crate::SaciResult;
    use crate::distributed::checkpoint::{Checkpoint, CheckpointStore};
    use crate::windows::WindowAccumulator;
    use async_trait::async_trait;
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    use uuid::Uuid;

    #[derive(Default, Clone)]
    struct MemStore {
        data: Arc<Mutex<HashMap<(Uuid, u32), Checkpoint>>>,
    }

    #[async_trait]
    impl CheckpointStore for MemStore {
        async fn save_checkpoint(
            &self,
            claim_id: Uuid,
            stage_idx: u32,
            ipc_bytes: Vec<u8>,
            schema_id: u32,
        ) -> SaciResult<()> {
            self.data.lock().unwrap().insert(
                (claim_id, stage_idx),
                Checkpoint {
                    batch_id: 0,
                    stage_idx,
                    payload: ipc_bytes,
                    schema_id,
                    created_at: 0,
                },
            );
            Ok(())
        }

        async fn load_checkpoint(
            &self,
            claim_id: Uuid,
            stage_idx: u32,
        ) -> SaciResult<Option<Checkpoint>> {
            Ok(self
                .data
                .lock()
                .unwrap()
                .get(&(claim_id, stage_idx))
                .cloned())
        }
    }

    fn make_world_with_accumulators(rows: Vec<WindowAccumulator>) -> Dataset {
        let mut data = Dataset::new();
        data.register::<WindowAccumulator>().unwrap();
        if !rows.is_empty() {
            data.append::<WindowAccumulator>(&rows).unwrap();
        }
        data
    }

    #[tokio::test]
    async fn test_load_returns_none_when_no_checkpoint() {
        let store = MemStore::default();
        let claim_id = Uuid::now_v7();
        let result = load_accumulator_state(&store, claim_id).await.unwrap();
        assert!(result.is_none(), "expected None on first run");
    }

    #[tokio::test]
    async fn test_save_and_load_round_trip() {
        let store = MemStore::default();
        let claim_id = Uuid::now_v7();

        let acc = WindowAccumulator {
            version: Some(1),
            source_component: "Trade".to_string(),
            window_id: 42,
            key_hash: 100,
            count: 5,
            sum_f64: Some(99.5),
            min_f64: Some(1.0),
            max_f64: Some(50.0),
            session_start_ts: None,
            session_end_ts: None,
            finalized_at_watermark: None,
        };

        let pipeline = make_world_with_accumulators(vec![acc.clone()]);
        save_accumulator_state(&store, claim_id, &pipeline, None, None)
            .await
            .unwrap();

        let loaded = load_accumulator_state(&store, claim_id).await.unwrap();
        let batch = loaded.expect("should have a batch");
        assert_eq!(batch.num_rows(), 1);

        let recovered = WindowAccumulator::from_record_batch(&batch).unwrap();
        assert_eq!(recovered[0].window_id, 42);
        assert_eq!(recovered[0].key_hash, 100);
        assert_eq!(recovered[0].sum_f64, Some(99.5));
    }

    #[tokio::test]
    async fn test_save_empty_world_is_noop() {
        let store = MemStore::default();
        let claim_id = Uuid::now_v7();

        // Dataset without WindowAccumulator registered.
        let data = Dataset::new();
        save_accumulator_state(&store, claim_id, &data, None, None)
            .await
            .unwrap();

        let loaded = load_accumulator_state(&store, claim_id).await.unwrap();
        assert!(loaded.is_none());
    }

    #[tokio::test]
    async fn test_save_uses_sentinel_stage_idx() {
        let store = MemStore::default();
        let claim_id = Uuid::now_v7();

        let pipeline = make_world_with_accumulators(vec![WindowAccumulator {
            version: Some(1),
            source_component: "X".to_string(),
            window_id: 0,
            key_hash: 0,
            count: 1,
            sum_f64: Some(1.0),
            min_f64: Some(1.0),
            max_f64: Some(1.0),
            session_start_ts: None,
            session_end_ts: None,
            finalized_at_watermark: None,
        }]);
        save_accumulator_state(&store, claim_id, &pipeline, None, None)
            .await
            .unwrap();

        // The checkpoint is stored at the sentinel key.
        let cp = store
            .load_checkpoint(claim_id, ACCUMULATOR_STAGE_SENTINEL)
            .await
            .unwrap();
        assert!(cp.is_some(), "should have a checkpoint at the sentinel");
        assert_eq!(cp.unwrap().schema_id, CURRENT_ACCUMULATOR_VERSION);
    }

    #[tokio::test]
    async fn test_save_registered_but_empty_component_loads_none() {
        let store = MemStore::default();
        let claim_id = Uuid::now_v7();

        // Registered but no rows appended.
        let pipeline = make_world_with_accumulators(vec![]);
        save_accumulator_state(&store, claim_id, &pipeline, None, None)
            .await
            .unwrap();

        let loaded = load_accumulator_state(&store, claim_id).await.unwrap();
        assert!(loaded.is_none(), "empty accumulator should load as None");
    }

    #[test]
    fn test_rebalance_accumulator_batches_reshards_by_new_width() {
        let rows: Vec<WindowAccumulator> = (0..12_i64)
            .map(|h| WindowAccumulator {
                version: Some(CURRENT_ACCUMULATOR_VERSION),
                source_component: "Orders".to_string(),
                window_id: 7,
                key_hash: h,
                count: h + 1,
                sum_f64: Some(h as f64 * 2.0),
                min_f64: Some(h as f64),
                max_f64: Some(h as f64),
                session_start_ts: None,
                session_end_ts: None,
                finalized_at_watermark: None,
            })
            .collect();

        let b0 = WindowAccumulator::to_record_batch(&rows[..6]).unwrap();
        let b1 = WindowAccumulator::to_record_batch(&rows[6..]).unwrap();

        let sharded = rebalance_accumulator_batches(&[b0, b1], 3).unwrap();
        let mut recovered_total = 0usize;
        for (ord, batch) in &sharded {
            let accs = WindowAccumulator::from_record_batch(batch).unwrap();
            for acc in &accs {
                assert_eq!(acc.key_hash.rem_euclid(3) as u32, *ord);
            }
            recovered_total += accs.len();
        }
        assert_eq!(recovered_total, 12);
        assert_ne!(
            partition_accumulator_claim_id(0),
            partition_accumulator_claim_id(1)
        );
    }

    #[test]
    fn test_rebalance_accumulator_batches_merges_partial_aggregates() {
        let row_a = WindowAccumulator {
            version: Some(CURRENT_ACCUMULATOR_VERSION),
            source_component: "Orders".to_string(),
            window_id: 9,
            key_hash: 42,
            count: 3,
            sum_f64: Some(30.0),
            min_f64: Some(5.0),
            max_f64: Some(15.0),
            session_start_ts: Some(100),
            session_end_ts: Some(250),
            finalized_at_watermark: Some(200),
        };
        let row_b = WindowAccumulator {
            version: Some(CURRENT_ACCUMULATOR_VERSION),
            source_component: "Orders".to_string(),
            window_id: 9,
            key_hash: 42,
            count: 2,
            sum_f64: Some(25.0),
            min_f64: Some(2.0),
            max_f64: Some(20.0),
            session_start_ts: Some(80),
            session_end_ts: Some(300),
            finalized_at_watermark: Some(280),
        };
        let b0 = WindowAccumulator::to_record_batch(&[row_a]).unwrap();
        let b1 = WindowAccumulator::to_record_batch(&[row_b]).unwrap();
        let sharded = rebalance_accumulator_batches(&[b0, b1], 2).unwrap();
        let merged = WindowAccumulator::from_record_batch(&sharded[&0]).unwrap();
        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0].count, 5);
        assert_eq!(merged[0].sum_f64, Some(55.0));
        assert_eq!(merged[0].min_f64, Some(2.0));
        assert_eq!(merged[0].max_f64, Some(20.0));
        assert_eq!(merged[0].session_start_ts, Some(80));
        assert_eq!(merged[0].session_end_ts, Some(300));
        assert_eq!(merged[0].finalized_at_watermark, Some(280));
    }
}
