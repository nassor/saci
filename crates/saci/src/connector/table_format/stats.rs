//! Per-file statistics: row count, and per column the null count, NaN count and
//! typed minimum and maximum, computed with the Arrow aggregate kernels.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use arrow_arith::aggregate::{max, max_boolean, max_string, min, min_boolean, min_string};
use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, Time64MicrosecondType, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type, UInt32Type,
};
use arrow_array::{Array, ArrowPrimitiveType, RecordBatch};
use arrow_schema::{DataType, TimeUnit};

use super::{ColumnStats, DataFileEntry, StatValue};

/// How many leading non-partition columns carry statistics, the Delta default
/// for `delta.dataSkippingNumIndexedCols`.
pub(crate) const STATS_INDEXED_COLUMNS: usize = 32;

/// String bounds are cut to this many characters.
const STRING_BOUND_CHARS: usize = 32;

/// Compute the row count and per-column statistics of `batches`.
///
/// Partition columns carry no statistics, and neither do nested columns or
/// columns past the first `STATS_INDEXED_COLUMNS`. A float column that holds
/// a NaN has no bounds, and a string bound is cut to 32 characters with the
/// maximum still an upper bound.
pub fn compute_file_stats(
    batches: &[RecordBatch],
    rel_path: String,
    size: u64,
    partition_values: BTreeMap<String, Option<String>>,
) -> DataFileEntry {
    let mut stats = FileStatsBuilder::new(partition_values);
    for batch in batches {
        stats.absorb(batch);
    }
    stats.finish(rel_path, size)
}

/// [`compute_file_stats`] fed one batch at a time, so a writer can drop each
/// batch once it is written. Every batch has the first batch's schema.
pub(crate) struct FileStatsBuilder {
    partition_values: BTreeMap<String, Option<String>>,
    num_records: u64,
    /// The index, name and accumulator of each column that carries
    /// statistics, set by the first batch.
    columns: Option<Vec<(usize, String, Acc)>>,
}

impl FileStatsBuilder {
    pub(crate) fn new(partition_values: BTreeMap<String, Option<String>>) -> Self {
        Self {
            partition_values,
            num_records: 0,
            columns: None,
        }
    }

    pub(crate) fn absorb(&mut self, batch: &RecordBatch) {
        self.num_records += batch.num_rows() as u64;
        let partition_values = &self.partition_values;
        let columns = self.columns.get_or_insert_with(|| {
            let schema = batch.schema();
            let mut out = Vec::new();
            let mut indexed = 0;
            for (idx, field) in schema.fields().iter().enumerate() {
                if partition_values.contains_key(field.name()) {
                    continue;
                }
                if indexed == STATS_INDEXED_COLUMNS {
                    break;
                }
                indexed += 1;
                if !field.data_type().is_nested() {
                    out.push((idx, field.name().clone(), Acc::default()));
                }
            }
            out
        });
        for (idx, _, acc) in columns {
            acc.absorb(batch.column(*idx).as_ref());
        }
    }

    pub(crate) fn finish(self, rel_path: String, size: u64) -> DataFileEntry {
        let columns = self
            .columns
            .unwrap_or_default()
            .into_iter()
            .map(|(_, name, acc)| (name, acc.finish()))
            .collect();
        DataFileEntry {
            path: rel_path,
            size,
            num_records: self.num_records,
            partition_values: self.partition_values,
            columns,
            deletion_vector: None,
            raw_stats: None,
        }
    }
}

/// How two values of the same kind order, `None` across kinds.
pub(crate) fn stat_cmp(a: &StatValue, b: &StatValue) -> Option<Ordering> {
    match (a, b) {
        (StatValue::Bool(x), StatValue::Bool(y)) => Some(x.cmp(y)),
        (StatValue::Int(x), StatValue::Int(y)) => Some(x.cmp(y)),
        (StatValue::Float(x), StatValue::Float(y)) => x.partial_cmp(y),
        (StatValue::Decimal(x), StatValue::Decimal(y)) => Some(x.cmp(y)),
        (StatValue::Utf8(x), StatValue::Utf8(y)) => Some(x.cmp(y)),
        (StatValue::Binary(x), StatValue::Binary(y)) => Some(x.cmp(y)),
        _ => None,
    }
}

#[derive(Default)]
struct Acc {
    nulls: u64,
    nans: Option<u64>,
    lower: Option<StatValue>,
    upper: Option<StatValue>,
    /// A NaN makes min and max meaningless for the whole column.
    unordered: bool,
}

impl Acc {
    fn lower(&mut self, v: StatValue) {
        if self
            .lower
            .as_ref()
            .is_none_or(|cur| stat_cmp(&v, cur) == Some(Ordering::Less))
        {
            self.lower = Some(v);
        }
    }

    fn upper(&mut self, v: StatValue) {
        if self
            .upper
            .as_ref()
            .is_none_or(|cur| stat_cmp(&v, cur) == Some(Ordering::Greater))
        {
            self.upper = Some(v);
        }
    }

    fn ints<T>(&mut self, col: &dyn Array)
    where
        T: ArrowPrimitiveType,
        T::Native: Into<i64>,
    {
        let arr = col.as_primitive::<T>();
        if let Some(v) = min(arr) {
            self.lower(StatValue::Int(v.into()));
        }
        if let Some(v) = max(arr) {
            self.upper(StatValue::Int(v.into()));
        }
    }

    fn floats<T>(&mut self, col: &dyn Array)
    where
        T: ArrowPrimitiveType,
        T::Native: Into<f64>,
    {
        let arr = col.as_primitive::<T>();
        let nans = arr
            .iter()
            .flatten()
            .filter(|v| Into::<f64>::into(*v).is_nan())
            .count() as u64;
        *self.nans.get_or_insert(0) += nans;
        if nans > 0 {
            self.unordered = true;
            return;
        }
        if let Some(v) = min(arr) {
            self.lower(StatValue::Float(v.into()));
        }
        if let Some(v) = max(arr) {
            self.upper(StatValue::Float(v.into()));
        }
    }

    fn absorb(&mut self, col: &dyn Array) {
        self.nulls += col.null_count() as u64;
        match col.data_type() {
            DataType::Boolean => {
                let arr = col.as_boolean();
                if let Some(v) = min_boolean(arr) {
                    self.lower(StatValue::Bool(v));
                }
                if let Some(v) = max_boolean(arr) {
                    self.upper(StatValue::Bool(v));
                }
            }
            DataType::Int8 => self.ints::<Int8Type>(col),
            DataType::Int16 => self.ints::<Int16Type>(col),
            DataType::Int32 => self.ints::<Int32Type>(col),
            DataType::Int64 => self.ints::<Int64Type>(col),
            DataType::UInt8 => self.ints::<UInt8Type>(col),
            DataType::UInt16 => self.ints::<UInt16Type>(col),
            DataType::UInt32 => self.ints::<UInt32Type>(col),
            DataType::Date32 => self.ints::<Date32Type>(col),
            DataType::Time64(TimeUnit::Microsecond) => self.ints::<Time64MicrosecondType>(col),
            DataType::Timestamp(TimeUnit::Second, _) => self.ints::<TimestampSecondType>(col),
            DataType::Timestamp(TimeUnit::Millisecond, _) => {
                self.ints::<TimestampMillisecondType>(col);
            }
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                self.ints::<TimestampMicrosecondType>(col);
            }
            DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                self.ints::<TimestampNanosecondType>(col);
            }
            DataType::Float32 => self.floats::<Float32Type>(col),
            DataType::Float64 => self.floats::<Float64Type>(col),
            DataType::Decimal128(..) => {
                let arr = col.as_primitive::<Decimal128Type>();
                if let Some(v) = min(arr) {
                    self.lower(StatValue::Decimal(v));
                }
                if let Some(v) = max(arr) {
                    self.upper(StatValue::Decimal(v));
                }
            }
            DataType::Utf8 => {
                let arr = col.as_string::<i32>();
                if let Some(v) = min_string(arr) {
                    self.lower(StatValue::Utf8(v.to_string()));
                }
                if let Some(v) = max_string(arr) {
                    self.upper(StatValue::Utf8(v.to_string()));
                }
            }
            DataType::LargeUtf8 => {
                let arr = col.as_string::<i64>();
                if let Some(v) = min_string(arr) {
                    self.lower(StatValue::Utf8(v.to_string()));
                }
                if let Some(v) = max_string(arr) {
                    self.upper(StatValue::Utf8(v.to_string()));
                }
            }
            // Binary, Date64, unsigned 64-bit and the rest: null counts only.
            _ => {}
        }
    }

    fn finish(self) -> ColumnStats {
        let (lower, upper) = if self.unordered {
            (None, None)
        } else {
            (
                self.lower.map(|v| truncate_bound(v, false)),
                self.upper.map(|v| truncate_bound(v, true)),
            )
        };
        ColumnStats {
            null_count: self.nulls,
            nan_count: self.nans,
            lower,
            upper,
        }
    }
}

/// Cut a string bound to [`STRING_BOUND_CHARS`] characters. A cut maximum gets
/// `U+10FFFF` appended so it still sorts at or above every value it stands for.
fn truncate_bound(value: StatValue, is_upper: bool) -> StatValue {
    let StatValue::Utf8(text) = value else {
        return value;
    };
    match text.char_indices().nth(STRING_BOUND_CHARS) {
        Some((cut, _)) => {
            let mut short = text[..cut].to_string();
            if is_upper {
                short.push('\u{10FFFF}');
            }
            StatValue::Utf8(short)
        }
        None => StatValue::Utf8(text),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{
        BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array, StringArray,
        TimestampMicrosecondArray,
    };
    use arrow_schema::{Field, Schema};

    use super::*;

    fn batch(fields: Vec<Field>, cols: Vec<Arc<dyn Array>>) -> RecordBatch {
        RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).expect("batch")
    }

    #[test]
    fn string_stats_truncate_and_typed_values() {
        let long_a = format!("{}tail-a", "a".repeat(40));
        let long_z = format!("{}tail-z", "z".repeat(40));
        let b = batch(
            vec![
                Field::new("s", DataType::Utf8, true),
                Field::new("d", DataType::Date32, true),
                Field::new("f", DataType::Float64, true),
                Field::new("clean", DataType::Float64, true),
                Field::new("flag", DataType::Boolean, true),
                Field::new("price", DataType::Decimal128(10, 2), true),
                Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            ],
            vec![
                Arc::new(StringArray::from(vec![
                    Some(long_a.as_str()),
                    None,
                    Some(long_z.as_str()),
                ])),
                Arc::new(Date32Array::from(vec![Some(19_000), Some(18_000), None])),
                Arc::new(Float64Array::from(vec![Some(1.0), Some(f64::NAN), None])),
                Arc::new(Float64Array::from(vec![Some(2.5), Some(-1.5), None])),
                Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])),
                Arc::new(
                    Decimal128Array::from(vec![Some(1050), Some(-5), None])
                        .with_precision_and_scale(10, 2)
                        .unwrap(),
                ),
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(5),
                    Some(9),
                    None,
                ])),
            ],
        );
        let entry = compute_file_stats(&[b], "f.parquet".into(), 10, BTreeMap::new());
        assert_eq!(entry.num_records, 3);

        let s = &entry.columns["s"];
        assert_eq!(s.null_count, 1);
        let Some(StatValue::Utf8(lower)) = &s.lower else {
            panic!("string lower bound");
        };
        let Some(StatValue::Utf8(upper)) = &s.upper else {
            panic!("string upper bound");
        };
        assert_eq!(lower.chars().count(), 32);
        assert!(lower.as_str() <= long_a.as_str());
        assert!(upper.ends_with('\u{10FFFF}'));
        assert!(
            upper.as_str() >= long_z.as_str(),
            "the cut maximum stays an upper bound"
        );

        let d = &entry.columns["d"];
        assert_eq!(d.lower, Some(StatValue::Int(18_000)));
        assert_eq!(d.upper, Some(StatValue::Int(19_000)));

        let nan = &entry.columns["f"];
        assert_eq!((nan.lower.clone(), nan.upper.clone()), (None, None));
        assert_eq!(nan.nan_count, Some(1));
        assert_eq!(nan.null_count, 1);

        let clean = &entry.columns["clean"];
        assert_eq!(clean.lower, Some(StatValue::Float(-1.5)));
        assert_eq!(clean.upper, Some(StatValue::Float(2.5)));
        assert_eq!(clean.nan_count, Some(0));

        let flag = &entry.columns["flag"];
        assert_eq!(flag.lower, Some(StatValue::Bool(false)));
        assert_eq!(flag.upper, Some(StatValue::Bool(true)));

        let price = &entry.columns["price"];
        assert_eq!(price.lower, Some(StatValue::Decimal(-5)));
        assert_eq!(price.upper, Some(StatValue::Decimal(1050)));

        let ts = &entry.columns["ts"];
        assert_eq!(ts.lower, Some(StatValue::Int(5)));
        assert_eq!(ts.upper, Some(StatValue::Int(9)));
    }

    #[test]
    fn bounds_merge_across_batches_and_skip_partition_and_late_columns() {
        let make = |vals: Vec<i64>| {
            let mut fields = vec![Field::new("part", DataType::Int64, false)];
            let mut cols: Vec<Arc<dyn Array>> =
                vec![Arc::new(Int64Array::from(vec![0; vals.len()]))];
            for i in 0..40 {
                fields.push(Field::new(format!("c{i:02}"), DataType::Int64, true));
                cols.push(Arc::new(Int64Array::from(vals.clone())));
            }
            batch(fields, cols)
        };
        let parts = BTreeMap::from([("part".to_string(), Some("0".to_string()))]);
        let entry = compute_file_stats(&[make(vec![5, 7]), make(vec![1, 9])], "f".into(), 1, parts);
        assert_eq!(entry.num_records, 4);
        assert!(
            !entry.columns.contains_key("part"),
            "partition columns carry no stats"
        );
        assert_eq!(entry.columns.len(), STATS_INDEXED_COLUMNS);
        assert!(entry.columns.contains_key("c31"));
        assert!(!entry.columns.contains_key("c32"));
        assert_eq!(entry.columns["c00"].lower, Some(StatValue::Int(1)));
        assert_eq!(entry.columns["c00"].upper, Some(StatValue::Int(9)));
    }
}
