//! Keyed merge (`MERGE INTO`) of incoming rows into a table's files.
//!
//! The pipeline merges one existing file at a time: [`prepare_incoming`] keys
//! the incoming rows once, [`drop_touched`] removes from one file the rows an
//! incoming key replaces or deletes, and [`upserts`] yields the rows to add.
//! [`merge_batches`] runs the three over in-memory batches.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::{Array, BooleanArray, LargeStringArray, RecordBatch, StringArray, UInt32Array};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::Schema;
use arrow_select::concat::concat_batches;
use arrow_select::filter::filter_record_batch;
use arrow_select::take::take_record_batch;

use crate::error::SaciError;
use crate::schema::{EvolutionPolicy, evolve_batch};

/// The incoming rows of one merge: every row aligned to the table schema, and
/// the last row per key with whether that row deletes.
pub(crate) struct Incoming {
    rows: RecordBatch,
    last: HashMap<String, (usize, bool)>,
}

/// Renders the key columns of a batch row into one unambiguous string:
/// length-prefixed values, so no two distinct keys share a rendering.
struct KeyWriter<'a> {
    cols: Vec<(&'a dyn Array, ArrayFormatter<'a>)>,
    val: String,
}

impl<'a> KeyWriter<'a> {
    fn new(batch: &'a RecordBatch, keys: &[String]) -> Result<Self, SaciError> {
        let opts = FormatOptions::default();
        let mut cols = Vec::with_capacity(keys.len());
        for k in keys {
            let idx = batch.schema().index_of(k).map_err(|_| {
                SaciError::configuration(format!("merge_keys column '{k}' missing from schema"))
            })?;
            let col = batch.column(idx).as_ref();
            let fmt = ArrayFormatter::try_new(col, &opts)
                .map_err(|e| SaciError::generic(format!("merge key format '{k}': {e}")))?;
            cols.push((col, fmt));
        }
        Ok(Self {
            cols,
            val: String::new(),
        })
    }

    fn write(&mut self, row: usize, out: &mut String) {
        out.clear();
        for (col, fmt) in &self.cols {
            if col.is_null(row) {
                out.push_str("N;");
            } else {
                self.val.clear();
                let _ = write!(self.val, "{}", fmt.value(row));
                let _ = write!(out, "V{}:{};", self.val.len(), self.val);
            }
        }
    }
}

/// Whether row `row` of `batch` is a delete: its `__op` column reads `D` or
/// `DELETE`, in any case.
fn delete_flags(batch: &RecordBatch) -> Vec<bool> {
    let n = batch.num_rows();
    let Some(op) = batch.column_by_name("__op") else {
        return vec![false; n];
    };
    let is_delete =
        |text: &str| text.eq_ignore_ascii_case("D") || text.eq_ignore_ascii_case("DELETE");
    if let Some(a) = op.as_any().downcast_ref::<StringArray>() {
        (0..n)
            .map(|i| !a.is_null(i) && is_delete(a.value(i)))
            .collect()
    } else if let Some(a) = op.as_any().downcast_ref::<LargeStringArray>() {
        (0..n)
            .map(|i| !a.is_null(i) && is_delete(a.value(i)))
            .collect()
    } else {
        vec![false; n]
    }
}

/// Align `incoming` to `schema`, concatenate it, and index it by key, the last
/// row of a key winning.
pub(crate) fn prepare_incoming(
    incoming: &[RecordBatch],
    schema: &Arc<Schema>,
    keys: &[String],
) -> Result<Incoming, SaciError> {
    if keys.is_empty() {
        return Err(SaciError::configuration(
            "table_format: write_mode=\"merge\" requires non-empty 'merge_keys'",
        ));
    }
    let aligned = incoming
        .iter()
        .map(|b| evolve_batch(b, schema, EvolutionPolicy::compatible()))
        .collect::<Result<Vec<_>, _>>()?;
    let rows = if aligned.is_empty() {
        RecordBatch::new_empty(Arc::clone(schema))
    } else {
        concat_batches(schema, &aligned)
            .map_err(|e| SaciError::generic(format!("merge concat incoming: {e}")))?
    };
    let deletes: Vec<bool> = incoming.iter().flat_map(delete_flags).collect();

    let mut last = HashMap::with_capacity(rows.num_rows());
    let mut writer = KeyWriter::new(&rows, keys)?;
    let mut key = String::new();
    for row in 0..rows.num_rows() {
        writer.write(row, &mut key);
        last.insert(
            std::mem::take(&mut key),
            (row, deletes.get(row).copied().unwrap_or(false)),
        );
    }
    drop(writer);
    Ok(Incoming { rows, last })
}

/// The rows of `file_batches` whose key no incoming row touches, or `None`
/// when no key is touched at all and the file stays as it is.
pub(crate) fn drop_touched(
    file_batches: &[RecordBatch],
    incoming: &Incoming,
    keys: &[String],
) -> Result<Option<Vec<RecordBatch>>, SaciError> {
    let mut kept = Vec::with_capacity(file_batches.len());
    let mut touched_any = false;
    let mut key = String::new();
    for batch in file_batches {
        let mut writer = KeyWriter::new(batch, keys)?;
        let mut keep = Vec::with_capacity(batch.num_rows());
        let mut dropped = false;
        for row in 0..batch.num_rows() {
            writer.write(row, &mut key);
            let touched = incoming.last.contains_key(&key);
            dropped |= touched;
            keep.push(!touched);
        }
        if dropped {
            touched_any = true;
            let filtered = filter_record_batch(batch, &BooleanArray::from(keep))
                .map_err(|e| SaciError::generic(format!("merge filter existing: {e}")))?;
            if filtered.num_rows() > 0 {
                kept.push(filtered);
            }
        } else {
            kept.push(batch.clone());
        }
    }
    Ok(touched_any.then_some(kept))
}

/// The incoming rows to write: the last row of each key, unless it deletes,
/// in incoming order.
pub(crate) fn upserts(incoming: &Incoming) -> Result<Option<RecordBatch>, SaciError> {
    let mut rows: Vec<u32> = incoming
        .last
        .values()
        .filter(|(_, is_delete)| !is_delete)
        .map(|(row, _)| *row as u32)
        .collect();
    if rows.is_empty() {
        return Ok(None);
    }
    rows.sort_unstable();
    take_record_batch(&incoming.rows, &UInt32Array::from(rows))
        .map(Some)
        .map_err(|e| SaciError::generic(format!("merge take incoming: {e}")))
}

/// Merge existing and incoming batches keyed by `merge_keys`.
/// Rows in `incoming` whose string column `__op` is `D` or `DELETE`, in any
/// case, delete the matching keys.
pub fn merge_batches(
    existing: &[RecordBatch],
    incoming: &[RecordBatch],
    schema: &Arc<Schema>,
    merge_keys: &[String],
) -> Result<RecordBatch, SaciError> {
    let incoming = prepare_incoming(incoming, schema, merge_keys)?;
    let aligned = existing
        .iter()
        .map(|b| evolve_batch(b, schema, EvolutionPolicy::compatible()))
        .collect::<Result<Vec<_>, _>>()?;
    let mut out = drop_touched(&aligned, &incoming, merge_keys)?.unwrap_or(aligned);
    out.extend(upserts(&incoming)?);
    if out.is_empty() {
        return Ok(RecordBatch::new_empty(Arc::clone(schema)));
    }
    concat_batches(schema, &out)
        .map_err(|e| SaciError::generic(format!("merge concat result: {e}")))
}

#[cfg(test)]
mod tests {
    use arrow_array::Int64Array;
    use arrow_schema::{DataType, Field};

    use super::*;

    fn schema_v1() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]))
    }

    fn batch_v1(ids: &[i64], names: &[&str]) -> RecordBatch {
        RecordBatch::try_new(
            schema_v1(),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(names.to_vec())),
            ],
        )
        .expect("batch")
    }

    #[test]
    fn multi_batch_merge_handles_deletes_in_later_batches() {
        let target_schema = schema_v1();
        let inc_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("__op", DataType::Utf8, true),
        ]));
        let mk_inc = |ids: &[i64], names: &[&str], ops: &[Option<&str>]| {
            RecordBatch::try_new(
                Arc::clone(&inc_schema),
                vec![
                    Arc::new(Int64Array::from(ids.to_vec())),
                    Arc::new(StringArray::from(names.to_vec())),
                    Arc::new(StringArray::from(ops.to_vec())),
                ],
            )
            .expect("inc")
        };

        let existing = vec![batch_v1(&[1, 2, 3, 4], &["one", "two", "three", "four"])];
        let incoming = vec![
            mk_inc(&[1], &["one-updated"], &[None]),
            mk_inc(&[2], &["ignored"], &[Some("D")]),
            mk_inc(&[4, 5], &["ignored", "five"], &[Some("delete"), Some("U")]),
        ];

        let merged = merge_batches(&existing, &incoming, &target_schema, &["id".to_string()])
            .expect("merge succeeds");
        assert_eq!(merged.num_rows(), 3);
        let ids = merged
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values();
        let names: Vec<&str> = (0..merged.num_rows())
            .map(|r| {
                merged
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .value(r)
            })
            .collect();
        assert_eq!(ids, &[3, 1, 5]);
        assert_eq!(names, &["three", "one-updated", "five"]);
    }

    #[test]
    fn merge_batches_handles_control_char_keys_and_large_utf8_deletes() {
        let target_schema = Arc::new(Schema::new(vec![
            Field::new("k1", DataType::Utf8, true),
            Field::new("k2", DataType::Utf8, true),
            Field::new("val", DataType::Int64, false),
        ]));
        let inc_schema = Arc::new(Schema::new(vec![
            Field::new("k1", DataType::Utf8, true),
            Field::new("k2", DataType::Utf8, true),
            Field::new("val", DataType::Int64, false),
            Field::new("__op", DataType::LargeUtf8, true),
        ]));

        // Two distinct pairs that would collide under naive `\x1f` / `\x00NULL` joining.
        let existing = RecordBatch::try_new(
            Arc::clone(&target_schema),
            vec![
                Arc::new(StringArray::from(vec![Some("a\x1fb"), Some("\x00NULL")])),
                Arc::new(StringArray::from(vec![Some("c"), None])),
                Arc::new(Int64Array::from(vec![10, 20])),
            ],
        )
        .expect("existing");

        let incoming = RecordBatch::try_new(
            Arc::clone(&inc_schema),
            vec![
                Arc::new(StringArray::from(vec![Some("a"), Some("\x00NULL")])),
                Arc::new(StringArray::from(vec![Some("b\x1fc"), None])),
                Arc::new(Int64Array::from(vec![30, 0])),
                Arc::new(LargeStringArray::from(vec![None, Some("D")])),
            ],
        )
        .expect("incoming");

        let merged = merge_batches(
            &[existing],
            &[incoming],
            &target_schema,
            &["k1".to_string(), "k2".to_string()],
        )
        .expect("merge succeeds");
        // ("a\x1fb", "c") kept (10), ("\x00NULL", None) deleted via LargeUtf8, ("a", "b\x1fc") inserted (30).
        assert_eq!(merged.num_rows(), 2);
        let vals = merged
            .column_by_name("val")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values();
        assert_eq!(vals, &[10, 30]);
    }

    #[test]
    fn a_file_without_a_touched_key_is_reported_untouched() {
        let keys = ["id".to_string()];
        let incoming = prepare_incoming(&[batch_v1(&[7], &["x"])], &schema_v1(), &keys).unwrap();
        let file = vec![batch_v1(&[1, 2], &["a", "b"])];
        assert!(drop_touched(&file, &incoming, &keys).unwrap().is_none());

        let touched = prepare_incoming(&[batch_v1(&[2], &["y"])], &schema_v1(), &keys).unwrap();
        let kept = drop_touched(&file, &touched, &keys)
            .unwrap()
            .expect("touched");
        assert_eq!(kept.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        let rows = upserts(&touched).unwrap().expect("one upsert");
        assert_eq!(rows.num_rows(), 1);
    }
}
