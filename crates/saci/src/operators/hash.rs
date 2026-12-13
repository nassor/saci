//! Key-hash and canonical key-string helpers shared by grouping, join,
//! deduplication, and windowed aggregation operators.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type};
use arrow_array::{Array, ArrayRef, Int64Array, StringArray};
use arrow_cast::cast;
use arrow_schema::DataType;
use fnv::FnvHashMap;

use crate::error::{SaciError, SaciResult};

use super::expr::common_type;

fn fnv1a(data: &[u8]) -> i64 {
    use std::hash::Hasher as _;
    let mut h = fnv::FnvHasher::default();
    h.write(data);
    h.finish() as i64
}

/// Returns the common Arrow type to which two join key columns can be coerced
/// before hashing/comparing, or `None` when their types are incompatible.
///
/// This is the comparison coercion of [`common_type`], except that text never
/// joins a non-text key: casting every key of the other side to a number or
/// date would fail on the first value that does not parse. Two timestamps (a
/// date counts as milliseconds) coerce to the finer of the two units, so keys
/// that differ only below the coarser unit never match; the time zone is the
/// zoned side's, the left's when both are zoned, and a naive timestamp cast to
/// a zoned type is read as wall-clock time in that zone.
pub(crate) fn common_join_key_type(left: &DataType, right: &DataType) -> Option<DataType> {
    if left == right {
        return Some(left.clone());
    }
    let is_text = |dt: &DataType| {
        let dt = match dt {
            DataType::Dictionary(_, v) => v.as_ref(),
            other => other,
        };
        matches!(
            dt,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        )
    };
    if is_text(left) != is_text(right) {
        return None;
    }
    common_type(left, right).ok()
}

/// Cast each key column to `Utf8` once per column (borrowing `Utf8` arrays
/// directly), then invoke `on_row` with each row's canonical null-safe key
/// string.
///
/// Null values encode as `\x01` and present values as `\x02` followed by their
/// UTF-8 representation, separated by `\x00`. A null key therefore never
/// collides with `"null"` or an empty string, and multi-column `("ab", "c")`
/// never collides with `("a", "bc")`. A U+0000 inside a value is written as
/// `\0\x03`, which no separator or marker is followed by, so a value holding
/// the separator bytes cannot impersonate a longer key either. A Float
/// column's `-0.0` keys as `0.0`: grouping, `DISTINCT`, joins and
/// `COUNT(DISTINCT)` treat `-0.0` as `0.0`; `=` follows Arrow's total order
/// and keeps them apart.
pub(crate) fn for_each_row_key(
    cols: &[&ArrayRef],
    on_row: impl FnMut(usize, &str),
) -> Result<(), SaciError> {
    for_each_row_key_with_targets(cols, None, on_row)
}

fn for_each_row_key_with_targets(
    cols: &[&ArrayRef],
    targets: Option<&[DataType]>,
    mut on_row: impl FnMut(usize, &str),
) -> Result<(), SaciError> {
    if cols.is_empty() {
        return Ok(());
    }
    let n_rows = cols[0].len();
    let string_cols: Vec<StringArray> = cols
        .iter()
        .enumerate()
        .map(|(idx, col)| {
            let coerced;
            let mut src: &ArrayRef = match targets.and_then(|t| t.get(idx)) {
                Some(target) if col.data_type() != target => {
                    coerced = cast(col.as_ref(), target).map_err(|e| {
                        SaciError::generic(format!(
                            "failed to coerce key column to {target:?}: {e}"
                        ))
                    })?;
                    &coerced
                }
                _ => col,
            };
            let unsigned_zero;
            match src.data_type() {
                DataType::Float64 => {
                    unsigned_zero = Arc::new(
                        src.as_primitive::<Float64Type>()
                            .unary::<_, Float64Type>(|v| if v == 0.0 { 0.0 } else { v }),
                    ) as ArrayRef;
                    src = &unsigned_zero;
                }
                DataType::Float32 => {
                    unsigned_zero = Arc::new(
                        src.as_primitive::<Float32Type>()
                            .unary::<_, Float32Type>(|v| if v == 0.0 { 0.0 } else { v }),
                    ) as ArrayRef;
                    src = &unsigned_zero;
                }
                _ => {}
            }
            if src.data_type() == &DataType::Utf8 {
                return src
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| SaciError::generic("downcast to StringArray failed"))
                    .cloned();
            }
            let casted = cast(src.as_ref(), &DataType::Utf8).map_err(|e| {
                SaciError::generic(format!("failed to cast key column to Utf8: {e}"))
            })?;
            casted
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| SaciError::generic("downcast to StringArray failed after cast"))
                .cloned()
        })
        .collect::<Result<Vec<_>, _>>()?;

    let mut buf = String::new();
    for row_idx in 0..n_rows {
        buf.clear();
        for (col_idx, col) in string_cols.iter().enumerate() {
            if col_idx > 0 {
                buf.push('\x00');
            }
            if col.is_null(row_idx) {
                buf.push('\x01');
            } else {
                buf.push('\x02');
                let value = col.value(row_idx);
                if value.contains('\0') {
                    for ch in value.chars() {
                        if ch == '\0' {
                            buf.push_str("\0\x03");
                        } else {
                            buf.push(ch);
                        }
                    }
                } else {
                    buf.push_str(value);
                }
            }
        }
        on_row(row_idx, &buf);
    }
    Ok(())
}

/// Compute a per-row FNV-1a hash over a set of key columns.
///
/// Each column in `cols` is cast to `Utf8` via `arrow_cast`, then the row's
/// values are concatenated with `'\x00'` separators and hashed. A null is
/// encoded as the single prefix byte `\x01` and a present value as `\x02`
/// followed by its UTF-8 bytes, so a null key can never collide with the literal
/// string `"null"` or any other real value.
///
/// Pass an empty slice for a non-keyed operation, returning an empty array.
///
/// # Errors
///
/// Returns `SaciError::Generic` if `arrow_cast::cast` fails for any column.
pub fn compute_key_hash(cols: &[&ArrayRef]) -> Result<Int64Array, SaciError> {
    if cols.is_empty() {
        return Ok(Int64Array::from(vec![0i64; 0]));
    }
    let mut hashes = Vec::with_capacity(cols[0].len());
    for_each_row_key(cols, |_row_idx, key| {
        hashes.push(fnv1a(key.as_bytes()));
    })?;
    Ok(Int64Array::from(hashes))
}

/// All-zeros `Int64Array` of length `n_rows`, for global (non-keyed) groups.
pub fn compute_global_hash(n_rows: usize) -> Int64Array {
    Int64Array::from(vec![0i64; n_rows])
}

/// The canonical keys of a set of rows, each distinct key stored once.
pub(crate) struct RowKeys {
    /// Key id of every row, in row order.
    pub(crate) ids: Vec<u32>,
    /// The canonical key of each id, in first-appearance order.
    pub(crate) keys: Vec<String>,
}

/// Intern the canonical key of every row of `cols` (coerced to `targets` when
/// given): one `String` per distinct key, a `u32` id per row.
///
/// With no columns the result is empty; a caller that wants one global group
/// handles that case itself.
pub(crate) fn intern_row_keys(
    cols: &[&ArrayRef],
    targets: Option<&[DataType]>,
) -> SaciResult<RowKeys> {
    let mut ids = Vec::with_capacity(cols.first().map_or(0, |c| c.len()));
    let mut index: FnvHashMap<String, u32> = FnvHashMap::default();
    for_each_row_key_with_targets(cols, targets, |_row, key| {
        let id = match index.get(key) {
            Some(&id) => id,
            None => {
                let id = index.len() as u32;
                index.insert(key.to_owned(), id);
                id
            }
        };
        ids.push(id);
    })?;
    let mut keys = vec![String::new(); index.len()];
    for (key, id) in index {
        keys[id as usize] = key;
    }
    Ok(RowKeys { ids, keys })
}

fn row_has_null(cols: &[&ArrayRef], row: usize) -> bool {
    cols.iter().any(|c| c.is_null(row))
}

/// Build side of a hash join: the rows of each distinct key, found by key
/// string, so a probe compares keys exactly instead of by hash.
pub(crate) struct KeyTable {
    index: FnvHashMap<String, u32>,
    rows: Vec<Vec<u32>>,
}

impl KeyTable {
    /// Index the rows of `cols` (coerced to `targets`) by key. A row with a
    /// null key column never joins, and neither does a row `keep` rejects.
    pub(crate) fn build(
        cols: &[&ArrayRef],
        targets: &[DataType],
        mut keep: impl FnMut(usize) -> bool,
    ) -> SaciResult<Self> {
        let mut index: FnvHashMap<String, u32> = FnvHashMap::default();
        let mut rows: Vec<Vec<u32>> = Vec::new();
        for_each_row_key_with_targets(cols, Some(targets), |row, key| {
            if row_has_null(cols, row) || !keep(row) {
                return;
            }
            let id = match index.get(key) {
                Some(&id) => id,
                None => {
                    let id = rows.len() as u32;
                    index.insert(key.to_owned(), id);
                    rows.push(Vec::new());
                    id
                }
            };
            rows[id as usize].push(row as u32);
        })?;
        Ok(Self { index, rows })
    }

    /// Call `on_row` with every row of `cols` (coerced to `targets`) and the
    /// build rows of its key, ascending; `None` when the key has a null
    /// column or no build row.
    pub(crate) fn probe(
        &self,
        cols: &[&ArrayRef],
        targets: &[DataType],
        mut on_row: impl FnMut(usize, Option<&[u32]>),
    ) -> SaciResult<()> {
        for_each_row_key_with_targets(cols, Some(targets), |row, key| {
            let matches = if row_has_null(cols, row) {
                None
            } else {
                self.index
                    .get(key)
                    .map(|&id| self.rows[id as usize].as_slice())
            };
            on_row(row, matches);
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use arrow_schema::TimeUnit;

    use arrow_array::{Int32Array, StringArray};

    #[test]
    fn canonical_keys_distinguish_null_and_boundaries() {
        let a: ArrayRef = Arc::new(StringArray::from(vec![None, Some("null"), Some("ab")]));
        let b: ArrayRef = Arc::new(StringArray::from(vec![Some("x"), Some("x"), Some("c")]));
        let c: ArrayRef = Arc::new(Int32Array::from(vec![1, 1, 2]));
        let keys = intern_row_keys(&[&a, &b, &c], None).unwrap();
        assert_eq!(keys.ids.len(), 3);
        assert_eq!(keys.keys.len(), 3, "every row has its own key");
        assert_ne!(keys.ids[0], keys.ids[1]);
        let hashes = compute_key_hash(&[&a, &b, &c]).unwrap();
        assert_ne!(hashes.value(0), hashes.value(1));
    }

    #[test]
    fn interned_keys_share_ids_in_first_appearance_order() {
        let a: ArrayRef = Arc::new(StringArray::from(vec!["x", "y", "x", "z", "y"]));
        let keys = intern_row_keys(&[&a], None).unwrap();
        assert_eq!(keys.ids, [0, 1, 0, 2, 1]);
        assert_eq!(keys.keys, ["\x02x", "\x02y", "\x02z"]);
    }

    #[test]
    fn key_table_never_matches_null_keys_and_lists_rows_ascending() {
        let build: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None, Some(1), Some(2)]));
        let probe: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None, Some(3)]));
        let targets = [DataType::Int32];
        let table = KeyTable::build(&[&build], &targets, |_| true).unwrap();
        let mut seen = Vec::new();
        table
            .probe(&[&probe], &targets, |row, matches| {
                seen.push((row, matches.map(<[u32]>::to_vec)));
            })
            .unwrap();
        assert_eq!(seen, [(0, Some(vec![0, 2])), (1, None), (2, None)]);
    }

    #[test]
    fn nul_in_values_does_not_collide() {
        // One column holding the separator-and-marker bytes of a two-column key.
        let one: ArrayRef = Arc::new(StringArray::from(vec!["a\0\x02b"]));
        let a: ArrayRef = Arc::new(StringArray::from(vec!["a"]));
        let b: ArrayRef = Arc::new(StringArray::from(vec!["b"]));
        let h_one = compute_key_hash(&[&one]).unwrap();
        let h_two = compute_key_hash(&[&a, &b]).unwrap();
        assert_ne!(h_one.value(0), h_two.value(0));
    }

    #[test]
    fn plain_keys_hash_as_in_0_3_1() {
        let col: ArrayRef = Arc::new(StringArray::from(vec!["a"]));
        let h = compute_key_hash(&[&col]).unwrap();
        assert_eq!(h.value(0), fnv1a(b"\x02a"));
        // A NUL-free multi-column key keeps its 0.3.1 canonical form.
        let b: ArrayRef = Arc::new(StringArray::from(vec![None::<&str>]));
        let h = compute_key_hash(&[&col, &b]).unwrap();
        assert_eq!(h.value(0), fnv1a(b"\x02a\x00\x01"));
    }

    #[test]
    fn negative_zero_groups_with_zero() {
        let f64s: ArrayRef = Arc::new(arrow_array::Float64Array::from(vec![0.0, -0.0]));
        let h = compute_key_hash(&[&f64s]).unwrap();
        assert_eq!(h.value(0), h.value(1));
        let f32s: ArrayRef = Arc::new(arrow_array::Float32Array::from(vec![0.0, -0.0]));
        let h = compute_key_hash(&[&f32s]).unwrap();
        assert_eq!(h.value(0), h.value(1));
    }

    #[test]
    fn timestamp_join_keys_coerce_to_the_finer_unit() {
        let us = DataType::Timestamp(TimeUnit::Microsecond, None);
        let ns = DataType::Timestamp(TimeUnit::Nanosecond, None);
        assert_eq!(common_join_key_type(&us, &ns), Some(ns.clone()));
        assert_eq!(common_join_key_type(&ns, &us), Some(ns));
        let ms = DataType::Timestamp(TimeUnit::Millisecond, None);
        assert_eq!(common_join_key_type(&DataType::Date32, &ms), Some(ms));
    }
}
