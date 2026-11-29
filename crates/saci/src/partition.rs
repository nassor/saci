use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch, UInt32Array};
use arrow_select::take::take;
use serde::{Deserialize, Serialize};

use crate::error::{SaciError, SaciResult};
use crate::operators::hash::compute_key_hash;

/// Routing metadata injected into a `Dataset` by `DistributedRunner` when
/// running multiple concurrent instances against disjoint key slices.
///
/// Each runner instance receives a different `instance_ordinal`. Window systems
/// use this to keep only the rows whose `key_hash % num_instances == instance_ordinal`
/// so that every runner accumulates a disjoint key slice.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyPartition {
    /// Zero-based index for this runner (0 ≤ instance_ordinal < num_instances).
    pub instance_ordinal: u32,
    /// Total number of concurrent runner instances sharing the master batches.
    pub num_instances: u32,
}

impl KeyPartition {
    /// Constructs a partition descriptor for `instance_ordinal` out of `num_instances`.
    #[must_use]
    pub const fn new(instance_ordinal: u32, num_instances: u32) -> Self {
        Self {
            instance_ordinal,
            num_instances,
        }
    }

    /// Returns `true` when `key_hash` maps to this instance's ordinal.
    #[must_use]
    pub const fn owns_hash(&self, key_hash: i64) -> bool {
        if self.num_instances <= 1 {
            return true;
        }
        key_hash.rem_euclid(self.num_instances as i64) == self.instance_ordinal as i64
    }
}

/// Strategy used to partition an Arrow [`RecordBatch`] across cluster workers or
/// local parallel partitions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum PartitionMode {
    /// Deterministic hash partitioning by one or more key columns (`key_hash.rem_euclid(num_partitions)`).
    Hash {
        /// Columns whose values, hashed together per row, choose the row's
        /// partition. Every node must compute the same hash, so the hash
        /// function is part of the cluster's wire contract.
        keys: Vec<String>,
    },
    /// Distribute rows across partitions in round-robin order.
    RoundRobin,
    /// Replicate the entire batch to all partitions (`0..num_partitions`).
    Broadcast,
    /// Route all rows to a single target ordinal (`target_ordinal < num_partitions`).
    Gather { target_ordinal: u32 },
}

/// Split `batch` into `(ordinal, sub_batch)` pairs according to `mode` in a single
/// columnar pass.
///
/// Empty partitions are omitted so callers never ship zero-row frames across the
/// network.
///
/// # Errors
///
/// Returns [`SaciError::Configuration`] when `num_partitions == 0`, when `Hash`
/// names no key columns, or when a named key column is missing from `batch`.
pub fn partition_batch(
    batch: &RecordBatch,
    mode: &PartitionMode,
    num_partitions: u32,
    round_robin_seed: u64,
) -> SaciResult<Vec<(u32, RecordBatch)>> {
    if num_partitions == 0 {
        return Err(SaciError::configuration(
            "num_partitions must be at least 1",
        ));
    }
    let n_rows = batch.num_rows();
    if n_rows == 0 {
        return Ok(Vec::new());
    }
    if num_partitions == 1 {
        return Ok(vec![(0, batch.clone())]);
    }

    match mode {
        PartitionMode::Broadcast => Ok((0..num_partitions)
            .map(|ord| (ord, batch.clone()))
            .collect()),
        PartitionMode::Gather { target_ordinal } => {
            let ord = (*target_ordinal).min(num_partitions - 1);
            Ok(vec![(ord, batch.clone())])
        }
        PartitionMode::RoundRobin => {
            let n = num_partitions as usize;
            let mut buckets: Vec<Vec<u32>> = vec![Vec::new(); n];
            for row in 0..n_rows {
                let ord = ((round_robin_seed.wrapping_add(row as u64)) % n as u64) as usize;
                buckets[ord].push(row as u32);
            }
            materialize_buckets(batch, buckets)
        }
        PartitionMode::Hash { keys } => {
            if keys.is_empty() {
                return Err(SaciError::configuration(
                    "hash partitioning requires at least one key column",
                ));
            }
            let schema = batch.schema();
            let mut key_cols: Vec<&ArrayRef> = Vec::with_capacity(keys.len());
            for key in keys {
                let idx = schema.index_of(key).map_err(|_| {
                    SaciError::configuration(format!(
                        "partition key column '{key}' not found in schema"
                    ))
                })?;
                key_cols.push(batch.column(idx));
            }
            let hashes = compute_key_hash(&key_cols)?;
            let n = num_partitions as usize;
            let n_i64 = num_partitions as i64;
            let mut buckets: Vec<Vec<u32>> = vec![Vec::new(); n];
            for (row, &h) in hashes.values().iter().enumerate() {
                let ord = h.rem_euclid(n_i64) as usize;
                buckets[ord].push(row as u32);
            }
            materialize_buckets(batch, buckets)
        }
    }
}

fn materialize_buckets(
    batch: &RecordBatch,
    buckets: Vec<Vec<u32>>,
) -> SaciResult<Vec<(u32, RecordBatch)>> {
    let schema = batch.schema();
    let mut out = Vec::new();
    for (ord, indices) in buckets.into_iter().enumerate() {
        if indices.is_empty() {
            continue;
        }
        if indices.len() == batch.num_rows() {
            out.push((ord as u32, batch.clone()));
            continue;
        }
        let idx_arr = UInt32Array::from(indices);
        let cols: Vec<ArrayRef> = batch
            .columns()
            .iter()
            .map(|col| {
                take(col.as_ref(), &idx_arr as &dyn Array, None)
                    .map_err(|e| SaciError::generic(format!("partition take column: {e}")))
            })
            .collect::<SaciResult<Vec<_>>>()?;
        let sub = RecordBatch::try_new(Arc::clone(&schema), cols)
            .map_err(|e| SaciError::generic(format!("partition build RecordBatch: {e}")))?;
        out.push((ord as u32, sub));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int64Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};

    fn sample_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("sym", DataType::Utf8, true),
            Field::new("id", DataType::Int64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![
                    Some("AAPL"),
                    Some("GOOG"),
                    Some("AAPL"),
                    None,
                    Some("MSFT"),
                    Some("GOOG"),
                ])) as ArrayRef,
                Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6])) as ArrayRef,
            ],
        )
        .unwrap()
    }

    #[test]
    fn hash_partition_preserves_all_rows_and_colocates_equal_keys() {
        let batch = sample_batch();
        let parts = partition_batch(
            &batch,
            &PartitionMode::Hash {
                keys: vec!["sym".to_string()],
            },
            3,
            0,
        )
        .unwrap();
        let total: usize = parts.iter().map(|(_, b)| b.num_rows()).sum();
        assert_eq!(total, batch.num_rows());

        // Every occurrence of a given symbol must land in the same partition ordinal.
        let mut sym_ord = std::collections::HashMap::new();
        for (ord, part) in &parts {
            let syms = part
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for i in 0..syms.len() {
                let key = if syms.is_null(i) {
                    None
                } else {
                    Some(syms.value(i).to_string())
                };
                if let Some(&prev) = sym_ord.get(&key) {
                    assert_eq!(prev, *ord, "key {key:?} split across partitions");
                } else {
                    sym_ord.insert(key, *ord);
                }
            }
        }
    }

    #[test]
    fn round_robin_broadcast_and_gather_modes() {
        let batch = sample_batch();
        let rr = partition_batch(&batch, &PartitionMode::RoundRobin, 3, 0).unwrap();
        assert_eq!(rr.len(), 3);
        assert_eq!(rr.iter().map(|(_, b)| b.num_rows()).sum::<usize>(), 6);

        let bc = partition_batch(&batch, &PartitionMode::Broadcast, 3, 0).unwrap();
        assert_eq!(bc.len(), 3);
        assert!(bc.iter().all(|(_, b)| b.num_rows() == 6));

        let g =
            partition_batch(&batch, &PartitionMode::Gather { target_ordinal: 2 }, 3, 0).unwrap();
        assert_eq!(g.len(), 1);
        assert_eq!(g[0].0, 2);
        assert_eq!(g[0].1.num_rows(), 6);
    }

    #[test]
    fn missing_key_or_zero_partitions_returns_configuration_error() {
        let batch = sample_batch();
        let err = partition_batch(
            &batch,
            &PartitionMode::Hash {
                keys: vec!["missing".to_string()],
            },
            2,
            0,
        )
        .unwrap_err();
        assert_eq!(err.category(), "configuration");

        let err2 = partition_batch(&batch, &PartitionMode::RoundRobin, 0, 0).unwrap_err();
        assert_eq!(err2.category(), "configuration");
    }

    /// The partition of every row under fixed keys and widths. Nodes of
    /// different versions must agree on these, or one key splits across two
    /// owners; a change here is a breaking change to the cluster protocol.
    #[test]
    fn hash_partition_ordinals_are_pinned() {
        fn ordinals(batch: &RecordBatch, keys: &[&str], width: u32) -> Vec<u32> {
            let mode = PartitionMode::Hash {
                keys: keys.iter().map(|k| (*k).to_string()).collect(),
            };
            let mut out = vec![u32::MAX; batch.num_rows()];
            for (ord, part) in partition_batch(batch, &mode, width, 0).unwrap() {
                let ids = part
                    .column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                for id in ids.values() {
                    out[*id as usize] = ord;
                }
            }
            out
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new("sym", DataType::Utf8, true),
            Field::new("id", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![
                    Some("alpha"),
                    Some("beta"),
                    None,
                    Some("gamma"),
                    Some(""),
                    Some("alpha"),
                ])) as ArrayRef,
                Arc::new(Int64Array::from(vec![0, 1, 2, 3, 4, 5])) as ArrayRef,
            ],
        )
        .unwrap();

        let got = [
            ordinals(&batch, &["sym"], 3),
            ordinals(&batch, &["sym"], 4),
            ordinals(&batch, &["id"], 3),
            ordinals(&batch, &["id"], 4),
            ordinals(&batch, &["sym", "id"], 3),
            ordinals(&batch, &["sym", "id"], 4),
        ];
        assert_eq!(
            got,
            [
                vec![2, 2, 1, 2, 1, 2],
                vec![3, 3, 0, 2, 1, 3],
                vec![1, 0, 0, 2, 0, 2],
                vec![3, 0, 1, 2, 3, 0],
                vec![0, 2, 1, 0, 2, 0],
                vec![3, 0, 0, 1, 1, 0],
            ]
        );
        // Both "alpha" rows land together at every width.
        assert!(got.iter().take(2).all(|ords| ords[0] == ords[5]));
    }
}
