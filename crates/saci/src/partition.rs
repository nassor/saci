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
    /// Route all rows to one target ordinal. An ordinal at or past
    /// `num_partitions` is clamped to the last ordinal, `num_partitions - 1`.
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
/// names no key columns, or when a named key column is missing from `batch`;
/// these checks run at every width, also on an empty batch. Returns
/// [`SaciError::Generic`] when a `Hash` key column cannot be cast for hashing
/// or Arrow fails to gather a partition's rows.
pub fn partition_batch(
    batch: &RecordBatch,
    mode: &PartitionMode,
    num_partitions: u32,
    round_robin_seed: u64,
) -> SaciResult<Vec<(u32, RecordBatch)>> {
    partition_indices(batch, mode, num_partitions, round_robin_seed)?
        .into_iter()
        .map(|(ord, rows)| Ok((ord, rows.take(batch)?)))
        .collect()
}

/// The rows of one partition of a batch.
pub(crate) enum BucketRows {
    /// Every row of the batch.
    All,
    /// These row ordinals, ascending.
    Rows(Vec<u32>),
}

impl BucketRows {
    /// Gather this partition's rows from `batch`. A partition holding every
    /// row shares the batch's columns instead of copying them.
    pub(crate) fn take(self, batch: &RecordBatch) -> SaciResult<RecordBatch> {
        let rows = match self {
            Self::Rows(rows) if rows.len() != batch.num_rows() => rows,
            Self::All | Self::Rows(_) => return Ok(batch.clone()),
        };
        let idx = UInt32Array::from(rows);
        let cols: Vec<ArrayRef> = batch
            .columns()
            .iter()
            .map(|col| {
                take(col.as_ref(), &idx as &dyn Array, None)
                    .map_err(|e| SaciError::generic(format!("partition take column: {e}")))
            })
            .collect::<SaciResult<Vec<_>>>()?;
        RecordBatch::try_new(batch.schema(), cols)
            .map_err(|e| SaciError::generic(format!("partition build RecordBatch: {e}")))
    }

    /// Append this partition's row ordinals to `out`, for a batch of `n_rows`.
    pub(crate) fn extend_into(self, n_rows: usize, out: &mut Vec<u32>) {
        match self {
            Self::All => out.extend(0..n_rows as u32),
            Self::Rows(rows) => out.extend(rows),
        }
    }
}

/// Assign the rows of `batch` to partitions according to `mode`, without
/// gathering them: `(ordinal, rows)` per non-empty partition, ascending by
/// ordinal. [`partition_batch`] is this plus [`BucketRows::take`].
///
/// The checks of [`partition_batch`] run first, at every width and on an empty
/// batch, which has no partitions.
///
/// # Errors
///
/// The same as [`partition_batch`], less the gather failures.
pub(crate) fn partition_indices(
    batch: &RecordBatch,
    mode: &PartitionMode,
    num_partitions: u32,
    round_robin_seed: u64,
) -> SaciResult<Vec<(u32, BucketRows)>> {
    if num_partitions == 0 {
        return Err(SaciError::configuration(
            "num_partitions must be at least 1",
        ));
    }
    let key_cols: Vec<&ArrayRef> = match mode {
        PartitionMode::Hash { keys } => {
            if keys.is_empty() {
                return Err(SaciError::configuration(
                    "hash partitioning requires at least one key column",
                ));
            }
            let schema = batch.schema();
            let mut cols = Vec::with_capacity(keys.len());
            for key in keys {
                let idx = schema.index_of(key).map_err(|_| {
                    SaciError::configuration(format!(
                        "partition key column '{key}' not found in schema"
                    ))
                })?;
                cols.push(batch.column(idx));
            }
            cols
        }
        _ => Vec::new(),
    };
    let n_rows = batch.num_rows();
    if n_rows == 0 {
        return Ok(Vec::new());
    }
    if num_partitions == 1 {
        return Ok(vec![(0, BucketRows::All)]);
    }

    match mode {
        PartitionMode::Broadcast => Ok((0..num_partitions)
            .map(|ord| (ord, BucketRows::All))
            .collect()),
        PartitionMode::Gather { target_ordinal } => {
            let ord = (*target_ordinal).min(num_partitions - 1);
            Ok(vec![(ord, BucketRows::All)])
        }
        PartitionMode::RoundRobin => {
            let n = u64::from(num_partitions);
            Ok(bucket_rows(n_rows, num_partitions, |row| {
                (round_robin_seed.wrapping_add(row as u64) % n) as u32
            })
            .into_iter()
            .map(|(ord, rows)| (ord, BucketRows::Rows(rows)))
            .collect())
        }
        PartitionMode::Hash { .. } => {
            let hashes = compute_key_hash(&key_cols)?;
            let n_i64 = i64::from(num_partitions);
            Ok(bucket_rows(n_rows, num_partitions, |row| {
                hashes.value(row).rem_euclid(n_i64) as u32
            })
            .into_iter()
            .map(|(ord, rows)| (ord, BucketRows::Rows(rows)))
            .collect())
        }
    }
}

/// Group row indices by partition ordinal, returning non-empty buckets in
/// ascending ordinal order. Memory follows the row count: a width above the
/// row count uses a sparse map instead of one bucket per ordinal.
fn bucket_rows(
    n_rows: usize,
    width: u32,
    ordinal_of: impl Fn(usize) -> u32,
) -> Vec<(u32, Vec<u32>)> {
    if width as usize <= n_rows {
        let mut dense: Vec<Vec<u32>> = vec![Vec::new(); width as usize];
        for row in 0..n_rows {
            dense[ordinal_of(row) as usize].push(row as u32);
        }
        dense
            .into_iter()
            .enumerate()
            .filter(|(_, rows)| !rows.is_empty())
            .map(|(ord, rows)| (ord as u32, rows))
            .collect()
    } else {
        let mut sparse: std::collections::BTreeMap<u32, Vec<u32>> =
            std::collections::BTreeMap::new();
        for row in 0..n_rows {
            sparse.entry(ordinal_of(row)).or_default().push(row as u32);
        }
        sparse.into_iter().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int64Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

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

    #[test]
    fn hash_keys_are_checked_at_every_width() {
        let b = sample_batch();
        let missing = PartitionMode::Hash {
            keys: vec!["nope".into()],
        };
        for (batch, width) in [(b.clone(), 1), (b.slice(0, 0), 3)] {
            let err = partition_batch(&batch, &missing, width, 0).unwrap_err();
            assert!(matches!(err, SaciError::Configuration(_)), "{err}");
        }
        let err = partition_batch(&b, &PartitionMode::Hash { keys: vec![] }, 1, 0).unwrap_err();
        assert!(matches!(err, SaciError::Configuration(_)), "{err}");
    }

    #[test]
    fn width_far_above_rows_buckets_per_row() {
        let b = sample_batch();
        let parts = partition_batch(&b, &PartitionMode::RoundRobin, u32::MAX, 0).unwrap();
        assert_eq!(
            parts.iter().map(|(o, _)| *o).collect::<Vec<_>>(),
            (0..6).collect::<Vec<u32>>()
        );
        assert!(parts.iter().all(|(_, p)| p.num_rows() == 1));
        let parts = partition_batch(
            &b,
            &PartitionMode::Hash {
                keys: vec!["sym".into()],
            },
            u32::MAX,
            0,
        )
        .unwrap();
        assert_eq!(parts.iter().map(|(_, p)| p.num_rows()).sum::<usize>(), 6);
        assert!(parts.iter().any(|(_, p)| {
            let s = p.column(0).as_any().downcast_ref::<StringArray>().unwrap();
            (0..p.num_rows())
                .filter(|&i| s.is_valid(i) && s.value(i) == "AAPL")
                .count()
                == 2
        }));
    }

    /// Each row's ordinal at `width`, in row order; the batch's last column
    /// is an `Int64` row index.
    fn ordinals(batch: &RecordBatch, keys: &[&str], width: u32) -> Vec<u32> {
        let mode = PartitionMode::Hash {
            keys: keys.iter().map(|k| (*k).to_string()).collect(),
        };
        let mut out = vec![u32::MAX; batch.num_rows()];
        for (ord, part) in partition_batch(batch, &mode, width, 0).unwrap() {
            let idx = part
                .column(part.num_columns() - 1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for row in idx.values() {
                out[*row as usize] = ord;
            }
        }
        out
    }

    fn keyed(col: ArrayRef) -> RecordBatch {
        let n = col.len();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", col.data_type().clone(), true),
            Field::new("i", DataType::Int64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![col, Arc::new(Int64Array::from_iter_values(0..n as i64))],
        )
        .unwrap()
    }

    /// Ordinals are part of the wire contract between nodes of one release:
    /// a change here moves keys between voters. Literals recorded from the
    /// current build.
    #[test]
    fn hash_partition_ordinals_are_pinned_for_non_string_keys() {
        use arrow_array::{
            BooleanArray, Date32Array, Decimal128Array, DictionaryArray, Float64Array,
            TimestampMillisecondArray, types::Int32Type,
        };
        let cases: Vec<(&str, ArrayRef)> = vec![
            (
                "f64",
                Arc::new(Float64Array::from(vec![1.5, -0.0, 0.0, f64::NAN, 1e21])),
            ),
            (
                "ts",
                Arc::new(
                    TimestampMillisecondArray::from(vec![0, 1_700_000_000_000, -1, 42])
                        .with_timezone("+00:00"),
                ),
            ),
            (
                "dec",
                Arc::new(
                    Decimal128Array::from(vec![0, 12_345, -1, 99_999_999])
                        .with_precision_and_scale(10, 2)
                        .unwrap(),
                ),
            ),
            (
                "bool",
                Arc::new(BooleanArray::from(vec![true, false, true])),
            ),
            (
                "date",
                Arc::new(Date32Array::from(vec![0, 19_000, -365, 1])),
            ),
        ];
        let mut got = Vec::new();
        for (name, col) in cases {
            let b = keyed(col);
            got.push((name, ordinals(&b, &["k"], 3), ordinals(&b, &["k"], 4)));
        }
        let expected: Vec<(&str, Vec<u32>, Vec<u32>)> = vec![
            // `-0.0` and `0.0` are one key, so rows 1 and 2 share an ordinal.
            ("f64", vec![0, 1, 1, 1, 1], vec![1, 1, 1, 2, 2]),
            ("ts", vec![2, 2, 0, 2], vec![2, 1, 3, 2]),
            ("dec", vec![1, 0, 0, 2], vec![3, 0, 1, 1]),
            ("bool", vec![2, 1, 2], vec![1, 0, 1]),
            ("date", vec![1, 2, 0, 1], vec![0, 0, 2, 1]),
        ];
        assert_eq!(got, expected);

        let words = ["AAPL", "MSFT", "AAPL", "GOOG", "x"];
        let plain = keyed(Arc::new(StringArray::from(words.to_vec())));
        let dict: DictionaryArray<Int32Type> = words.into_iter().collect();
        let dict = keyed(Arc::new(dict));
        for width in [3, 4] {
            assert_eq!(
                ordinals(&dict, &["k"], width),
                ordinals(&plain, &["k"], width),
                "width {width}"
            );
        }
    }

    #[test]
    fn gather_past_width_goes_to_last_ordinal() {
        let b = sample_batch();
        let parts =
            partition_batch(&b, &PartitionMode::Gather { target_ordinal: 7 }, 3, 0).unwrap();
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].0, 2);
        assert_eq!(parts[0].1.num_rows(), b.num_rows());
    }

    /// A named time zone key hashes like any other: `compute_key_hash` casts
    /// the column to `Utf8`, which reads a named zone only with arrow's
    /// `chrono-tz` feature.
    #[test]
    fn hash_partition_accepts_a_named_time_zone_key() {
        use arrow_array::TimestampMillisecondArray;
        let b = keyed(Arc::new(
            TimestampMillisecondArray::from(vec![0, 1_700_000_000_000]).with_timezone("UTC"),
        ));
        let mode = PartitionMode::Hash {
            keys: vec!["k".to_string()],
        };
        let parts = partition_batch(&b, &mode, 3, 0).unwrap();
        assert_eq!(parts.iter().map(|(_, p)| p.num_rows()).sum::<usize>(), 2);
        assert_eq!(parts, partition_batch(&b, &mode, 3, 0).unwrap());
    }

    #[test]
    fn partition_indices_matches_partition_batch() {
        let batch = sample_batch();
        let hashes = compute_key_hash(&[batch.column(0)]).unwrap();
        let hash_mode = PartitionMode::Hash {
            keys: vec!["sym".to_string()],
        };
        for width in [1u32, 3, 8] {
            let mut rows_seen = 0;
            for (ord, rows) in partition_indices(&batch, &hash_mode, width, 0).unwrap() {
                let mut indices = Vec::new();
                rows.extend_into(batch.num_rows(), &mut indices);
                for &row in &indices {
                    let want = hashes.value(row as usize).rem_euclid(i64::from(width)) as u32;
                    assert_eq!(want, ord, "row {row} at width {width}");
                }
                rows_seen += indices.len();
            }
            assert_eq!(rows_seen, batch.num_rows(), "width {width}");
        }

        // The gathered partitions hold the rows `partition_indices` assigned.
        for (ord, part) in partition_batch(&batch, &PartitionMode::RoundRobin, 3, 5).unwrap() {
            let ids = part
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for id in ids.values() {
                let row = (id - 1) as u64;
                assert_eq!((5 + row) % 3, u64::from(ord));
            }
        }
    }
}
