//! Data-driven Hive partitioning, path extraction, and predicate pruning.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, RecordBatch, StringArray, UInt32Array, new_null_array,
};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use arrow_select::take::take_record_batch;

use crate::connector::table_format::{ColumnStats, StatValue};
use crate::error::SaciError;
use crate::operators::expr::{BinaryOp, Expr, ScalarValue, UnaryOp};

/// Sentinel value written in Hive partition paths when a partition column is `NULL`.
pub const HIVE_DEFAULT_PARTITION: &str = "__HIVE_DEFAULT_PARTITION__";

/// Percent-encode a Hive partition value so it is one safe path segment on every
/// platform: control characters, `%`, the path separators `/` and `\`, `=`, and
/// the characters Windows reserves or Spark escapes (`" # ' * : < > ? [ ] ^ { |`)
/// become `%XX`. A trailing `.` or space, which Windows drops from a name, becomes
/// `%2E` or `%20`.
#[must_use]
pub fn encode_hive_value(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    push_hive_value(&mut out, raw);
    out
}

/// Append the encoded form of `raw` to `out`.
fn push_hive_value(out: &mut String, raw: &str) {
    let (body, tail) = match raw.as_bytes().last() {
        Some(b'.' | b' ') => raw.split_at(raw.len() - 1),
        _ => (raw, ""),
    };
    for ch in body.chars() {
        if needs_escape(ch) {
            let _ = write!(out, "%{:02X}", ch as u32);
        } else {
            out.push(ch);
        }
    }
    match tail {
        "." => out.push_str("%2E"),
        " " => out.push_str("%20"),
        _ => {}
    }
}

fn needs_escape(ch: char) -> bool {
    matches!(
        ch,
        '\0'..='\x1f'
            | '\x7f'
            | '"'
            | '#'
            | '%'
            | '\''
            | '*'
            | '/'
            | ':'
            | '<'
            | '='
            | '>'
            | '?'
            | '\\'
            | '['
            | ']'
            | '^'
            | '{'
            | '|'
    )
}

fn decode_hive_value(encoded: &str) -> String {
    let mut raw_bytes = Vec::with_capacity(encoded.len());
    let bytes = encoded.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(hex_str) = std::str::from_utf8(&bytes[i + 1..i + 3])
            && let Ok(byte) = u8::from_str_radix(hex_str, 16)
        {
            raw_bytes.push(byte);
            i += 3;
            continue;
        }
        // Advance one UTF-8 char and push its UTF-8 bytes verbatim so adjacent
        // percent-encoded UTF-8 sequences reconstruct cleanly.
        let ch = encoded[i..].chars().next().expect("valid slice");
        let mut buf = [0u8; 4];
        raw_bytes.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
        i += ch.len_utf8();
    }
    String::from_utf8_lossy(&raw_bytes).into_owned()
}

/// One partitioned sub-batch ready to write under `relative_dir`.
pub type PartitionedSlice = (String, Vec<(String, Option<String>)>, RecordBatch);

/// Split `batch` by distinct `(col, value)` tuples of `partition_by` columns.
///
/// Returns `(relative_hive_dir, partition_pairs, sub_batch)` preserving first-seen
/// partition order and row order within each partition. When
/// `include_partition_columns` is `false`, the partition columns are projected
/// out of each returned `RecordBatch`.
///
/// # Errors
///
/// Returns [`SaciError::Configuration`] if a named `partition_by` column does
/// not exist in `batch.schema()` or if excluding partition columns leaves zero
/// data columns.
pub fn split_batch_by_partitions(
    batch: &RecordBatch,
    partition_by: &[String],
    include_partition_columns: bool,
) -> Result<Vec<PartitionedSlice>, SaciError> {
    if partition_by.is_empty() {
        return Ok(vec![(String::new(), Vec::new(), batch.clone())]);
    }
    if batch.num_rows() == 0 {
        return Ok(Vec::new());
    }

    let schema = batch.schema();
    let mut part_indices = Vec::with_capacity(partition_by.len());
    let mut formatters = Vec::with_capacity(partition_by.len());
    let fmt_opts = FormatOptions::default();

    for name in partition_by {
        let idx = schema.index_of(name).map_err(|_| {
            SaciError::configuration(format!(
                "partition_by column '{name}' does not exist in schema"
            ))
        })?;
        let formatter = ArrayFormatter::try_new(batch.column(idx).as_ref(), &fmt_opts)
            .map_err(|e| SaciError::generic(format!("partition_by format '{name}': {e}")))?;
        part_indices.push(idx);
        formatters.push((name.as_str(), batch.column(idx), formatter));
    }

    let keep_indices: Option<Vec<usize>> = if include_partition_columns {
        None
    } else {
        let kept: Vec<usize> = (0..schema.fields().len())
            .filter(|i| !part_indices.contains(i))
            .collect();
        if kept.is_empty() {
            return Err(SaciError::configuration(
                "include_partition_columns=#false leaves zero non-partition columns to write",
            ));
        }
        Some(kept)
    };

    type PartitionGroup = (String, Vec<(String, Option<String>)>, Vec<u32>);
    let mut groups: Vec<PartitionGroup> = Vec::new();
    let mut group_lookup: HashMap<String, usize> = HashMap::new();
    // One key and one value buffer serve every row. A group's directory and
    // pairs are built once, when its first row shows up.
    let mut key = String::new();
    let mut val = String::new();

    for row in 0..batch.num_rows() {
        key.clear();
        for (_, col, fmt) in &formatters {
            if col.is_null(row) {
                key.push_str("N;");
            } else {
                val.clear();
                let _ = write!(val, "{}", fmt.value(row));
                let _ = write!(key, "V{}:{val};", val.len());
            }
        }
        if let Some(&idx) = group_lookup.get(key.as_str()) {
            groups[idx].2.push(row as u32);
            continue;
        }
        let mut dir = String::new();
        let mut pairs = Vec::with_capacity(formatters.len());
        for (name, col, fmt) in &formatters {
            if !dir.is_empty() {
                dir.push('/');
            }
            dir.push_str(name);
            dir.push('=');
            if col.is_null(row) {
                dir.push_str(HIVE_DEFAULT_PARTITION);
                pairs.push(((*name).to_string(), None));
            } else {
                let text = fmt.value(row).to_string();
                push_hive_value(&mut dir, &text);
                pairs.push(((*name).to_string(), Some(text)));
            }
        }
        group_lookup.insert(key.clone(), groups.len());
        groups.push((dir, pairs, vec![row as u32]));
    }

    let mut out = Vec::with_capacity(groups.len());
    for (dir, pairs, row_indices) in groups {
        let take_idx = UInt32Array::from(row_indices);
        let sub = take_record_batch(batch, &take_idx)
            .map_err(|e| SaciError::generic(format!("partition take failed: {e}")))?;
        let final_batch = match &keep_indices {
            Some(cols) => sub
                .project(cols)
                .map_err(|e| SaciError::generic(format!("partition project failed: {e}")))?,
            None => sub,
        };
        out.push((dir, pairs, final_batch));
    }
    Ok(out)
}

/// Derive the underlying file read schema for a Hive-partitioned file.
///
/// When `include_partition_columns=#false` strips partition keys from written
/// data files, non-self-describing formats such as CSV still require a declared
/// schema containing only the non-partition columns.
#[must_use]
pub fn reader_schema_for_partitioned_file(
    declared: &Arc<Schema>,
    partitions: &[(String, Option<String>)],
) -> Arc<Schema> {
    if partitions.is_empty() {
        return Arc::clone(declared);
    }
    let part_keys: std::collections::HashSet<&str> =
        partitions.iter().map(|(k, _)| k.as_str()).collect();
    let non_part: Vec<_> = declared
        .fields()
        .iter()
        .filter(|f| !part_keys.contains(f.name().as_str()))
        .cloned()
        .collect();
    if non_part.is_empty() || non_part.len() == declared.fields().len() {
        Arc::clone(declared)
    } else {
        Arc::new(Schema::new(non_part))
    }
}

/// Pick the CSV reader schema (`reader_schema_for_partitioned_file(full, partitions)`
/// vs `full`) that decodes the first batch of `file`, then rewind `file`.
pub fn resolve_partitioned_csv_schema(
    codec: &Arc<dyn crate::codec::Codec>,
    file: &mut std::fs::File,
    full: &Arc<Schema>,
    partitions: &[(String, Option<String>)],
) -> Arc<Schema> {
    use std::io::Seek as _;

    let sub = reader_schema_for_partitioned_file(full, partitions);
    if sub.fields().len() == full.fields().len() {
        return sub;
    }
    let can_decode = |f: &mut std::fs::File, target: &Arc<Schema>| -> bool {
        if f.seek(std::io::SeekFrom::Start(0)).is_err() {
            return false;
        }
        let Ok(cloned) = f.try_clone() else {
            return false;
        };
        let Ok(mut r) = codec.open_reader(cloned.into(), Some(Arc::clone(target))) else {
            return false;
        };
        r.next_batch().is_ok()
    };
    let chosen = if can_decode(file, &sub) {
        sub
    } else if can_decode(file, full) {
        Arc::clone(full)
    } else {
        sub
    };
    let _ = file.seek(std::io::SeekFrom::Start(0));
    chosen
}

/// Extract Hive-style `col=val` directory segments from `relative_path`.
///
/// The trailing file name segment is ignored; only directory segments containing
/// `=` with a non-empty column name are parsed.
#[must_use]
pub fn extract_hive_partitions(relative_path: &str) -> Vec<(String, Option<String>)> {
    let mut segments: Vec<&str> = relative_path.split('/').filter(|s| !s.is_empty()).collect();
    if !segments.is_empty() {
        segments.pop();
    }
    let mut out = Vec::new();
    for seg in segments {
        if let Some((key, raw_val)) = seg.split_once('=')
            && !key.is_empty()
        {
            let val = if raw_val == HIVE_DEFAULT_PARTITION {
                None
            } else {
                Some(decode_hive_value(raw_val))
            };
            out.push((key.to_string(), val));
        }
    }
    out
}

pub(crate) fn synth_partition_column(
    name: &str,
    val: Option<&str>,
    target_type: &DataType,
    num_rows: usize,
) -> Result<ArrayRef, SaciError> {
    match val {
        None => Ok(new_null_array(target_type, num_rows)),
        Some(text) => {
            if matches!(target_type, DataType::Utf8) {
                return Ok(Arc::new(StringArray::from(vec![Some(text); num_rows])));
            }
            let one = StringArray::from(vec![Some(text)]);
            let cast_opts = CastOptions {
                safe: false,
                ..Default::default()
            };
            let scalar = cast_with_options(&one, target_type, &cast_opts).map_err(|e| {
                SaciError::generic(format!(
                    "partition column '{name}' value '{text}' cannot cast to {target_type:?}: {e}"
                ))
            })?;
            if num_rows == 1 {
                return Ok(scalar);
            }
            let indices = UInt32Array::from(vec![0u32; num_rows]);
            arrow_select::take::take(scalar.as_ref(), &indices, None).map_err(|e| {
                SaciError::generic(format!("partition column '{name}' repeat failed: {e}"))
            })
        }
    }
}

/// Inject Hive partition columns into `batch` when missing (or align with `declared`).
///
/// # Errors
///
/// Returns [`SaciError::Generic`] if a partition value cannot cast to the
/// declared column type or if `declared` expects a column present in neither
/// `batch` nor `partitions`.
pub fn augment_batch_with_partitions(
    batch: RecordBatch,
    declared: Option<&Arc<Schema>>,
    partitions: &[(String, Option<String>)],
) -> Result<RecordBatch, SaciError> {
    if partitions.is_empty() {
        return Ok(batch);
    }
    let part_map: HashMap<&str, Option<&str>> = partitions
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_deref()))
        .collect();
    let num_rows = batch.num_rows();

    if let Some(target) = declared {
        let cast_opts = CastOptions {
            safe: false,
            ..Default::default()
        };
        let mut columns = Vec::with_capacity(target.fields().len());
        for field in target.fields() {
            if let Some(existing) = batch.column_by_name(field.name()) {
                if existing.data_type() == field.data_type() {
                    columns.push(Arc::clone(existing));
                } else {
                    let cast = cast_with_options(existing.as_ref(), field.data_type(), &cast_opts)
                        .map_err(|e| {
                            SaciError::generic(format!(
                                "partition augment cast '{}': {e}",
                                field.name()
                            ))
                        })?;
                    columns.push(cast);
                }
            } else if let Some(&part_val) = part_map.get(field.name().as_str()) {
                columns.push(synth_partition_column(
                    field.name(),
                    part_val,
                    field.data_type(),
                    num_rows,
                )?);
            } else if field.is_nullable() {
                columns.push(new_null_array(field.data_type(), num_rows));
            } else {
                return Err(SaciError::configuration(format!(
                    "declared non-nullable column '{}' is missing from file and Hive partitions",
                    field.name()
                )));
            }
        }
        return RecordBatch::try_new_with_options(
            Arc::clone(target),
            columns,
            &arrow_array::RecordBatchOptions::new().with_row_count(Some(num_rows)),
        )
        .map_err(|e| SaciError::generic(format!("partition augment build: {e}")));
    }

    let mut fields: Vec<Field> = batch
        .schema()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
    for (k, v) in partitions {
        if batch.column_by_name(k).is_none() {
            fields.push(Field::new(k, DataType::Utf8, v.is_none()));
            columns.push(synth_partition_column(
                k,
                v.as_deref(),
                &DataType::Utf8,
                num_rows,
            )?);
        }
    }
    let schema = Arc::new(Schema::new(fields));
    RecordBatch::try_new_with_options(
        schema,
        columns,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(num_rows)),
    )
    .map_err(|e| SaciError::generic(format!("partition augment build: {e}")))
}

/// Reconstruct the full table schema from a possibly partition-stripped sub-batch
/// schema, the sink's declared schema, and `partition_by` column names.
#[must_use]
pub fn full_table_schema(
    sub_batch_schema: &Arc<Schema>,
    declared_schema: &Arc<Schema>,
    partition_by: &[String],
) -> Arc<Schema> {
    if partition_by.is_empty()
        || partition_by
            .iter()
            .all(|col| sub_batch_schema.index_of(col).is_ok())
    {
        return Arc::clone(sub_batch_schema);
    }
    let missing_parts: std::collections::HashSet<&str> = partition_by
        .iter()
        .filter(|col| sub_batch_schema.index_of(col).is_err())
        .map(String::as_str)
        .collect();
    // Preserve declared column order whenever the sub-batch carries all
    // non-partition columns of declared_schema in order.
    let declared_covers = declared_schema
        .fields()
        .iter()
        .filter(|f| !missing_parts.contains(f.name().as_str()))
        .eq(sub_batch_schema.fields().iter())
        && missing_parts
            .iter()
            .all(|col| declared_schema.index_of(col).is_ok());
    if declared_covers {
        return Arc::clone(declared_schema);
    }

    let mut fields: Vec<Field> = sub_batch_schema
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    for col in partition_by {
        if sub_batch_schema.index_of(col).is_err() {
            let field = declared_schema
                .field_with_name(col)
                .cloned()
                .unwrap_or_else(|_| Field::new(col, DataType::Utf8, true));
            fields.push(field);
        }
    }
    Arc::new(Schema::new(fields))
}

/// Project `partition_columns` out of `batch` when writing files with
/// `include_partition_columns=#false`.
///
/// # Errors
///
/// Returns [`SaciError::Configuration`] if stripping leaves zero columns.
pub fn strip_partition_columns(
    batch: &RecordBatch,
    partition_columns: &[String],
) -> Result<RecordBatch, SaciError> {
    if partition_columns.is_empty() {
        return Ok(batch.clone());
    }
    let schema = batch.schema();
    let keep: Vec<usize> = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| !partition_columns.iter().any(|c| c == f.name()))
        .map(|(idx, _)| idx)
        .collect();
    if keep.is_empty() {
        return Err(SaciError::configuration(
            "include_partition_columns=#false leaves zero non-partition columns to write",
        ));
    }
    if keep.len() == schema.fields().len() {
        return Ok(batch.clone());
    }
    batch
        .project(&keep)
        .map_err(|e| SaciError::generic(format!("strip partition columns: {e}")))
}

/// Returns `true` when a segment of `rel_path` is hidden by the Hadoop and Spark
/// convention: it starts with `.` (`.DS_Store`, a `.tmp` leftover) or with `_`
/// and carries no `=` (`_delta_log/`, `_SUCCESS`, `_last_checkpoint`). A Hive
/// directory such as `_region=eu` is a partition and is kept.
#[must_use]
pub fn is_ignorable_storage_artifact(rel_path: &str) -> bool {
    rel_path
        .split('/')
        .filter(|s| !s.is_empty())
        .any(|seg| seg.starts_with('.') || (seg.starts_with('_') && !seg.contains('=')))
}

/// SQL predicate used for Hive partition pruning and lakehouse file stats pruning.
#[derive(Debug, Clone)]
pub struct PartitionFilter {
    expr: Expr,
}

impl PartitionFilter {
    /// Parse a SQL boolean filter expression (e.g., `dt >= '2026-11-01' AND country = 'US'`).
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when `sql` cannot be parsed.
    pub fn parse(sql: &str) -> Result<Self, SaciError> {
        let expr = Expr::parse(sql)?;
        Ok(Self { expr })
    }

    /// Evaluate all top-level `AND` conjuncts whose columns are covered by `partitions`.
    ///
    /// Returns `false` if any covered conjunct rejects the partition; conjuncts
    /// referencing non-partition columns evaluate conservatively to `true`.
    pub fn matches(
        &self,
        partitions: &[(String, Option<String>)],
        schema_hint: Option<&Schema>,
    ) -> Result<bool, SaciError> {
        let part_map: HashMap<&str, Option<&str>> = partitions
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_deref()))
            .collect();

        for conjunct in split_conjuncts(&self.expr) {
            let cols = conjunct.referenced_columns();
            if !cols.iter().all(|c| part_map.contains_key(c.as_str())) {
                continue;
            }
            if !eval_conjunct_on_row(conjunct, &cols, &part_map, schema_hint)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Prune using both Hive `partitions` and per-file column bounds as typed by
    /// the table format: `lower` and `upper` hold the minimum and maximum of each
    /// column that has them.
    ///
    /// A bound is compared only with a literal of the same kind: an integer
    /// bound with an integer literal, a float or decimal bound with a numeric
    /// literal, a string bound with a string literal, and, for a date or
    /// timestamp column, an integer bound with a string literal parsed to the
    /// column's type. Any other pair cannot prune.
    pub fn matches_stats(
        &self,
        partitions: &[(String, Option<String>)],
        lower: &BTreeMap<String, StatValue>,
        upper: &BTreeMap<String, StatValue>,
        schema_hint: Option<&Schema>,
    ) -> Result<bool, SaciError> {
        self.matches_bounds(partitions, &StatMaps { lower, upper }, schema_hint)
    }

    /// [`matches_stats`](Self::matches_stats) over a file's own column statistics.
    pub fn matches_columns(
        &self,
        partitions: &[(String, Option<String>)],
        columns: &BTreeMap<String, ColumnStats>,
        schema_hint: Option<&Schema>,
    ) -> Result<bool, SaciError> {
        self.matches_bounds(partitions, &ColumnBounds(columns), schema_hint)
    }

    fn matches_bounds(
        &self,
        partitions: &[(String, Option<String>)],
        bounds: &dyn Bounds,
        schema_hint: Option<&Schema>,
    ) -> Result<bool, SaciError> {
        if !self.matches(partitions, schema_hint)? {
            return Ok(false);
        }
        for conjunct in split_conjuncts(&self.expr) {
            if !check_stats_conjunct(conjunct, bounds, schema_hint) {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

fn split_conjuncts(expr: &Expr) -> Vec<&Expr> {
    match expr {
        Expr::Binary {
            left,
            op: BinaryOp::And,
            right,
        } => {
            let mut out = split_conjuncts(left);
            out.extend(split_conjuncts(right));
            out
        }
        _ => vec![expr],
    }
}

fn eval_conjunct_on_row(
    conjunct: &Expr,
    cols: &[String],
    part_map: &HashMap<&str, Option<&str>>,
    schema_hint: Option<&Schema>,
) -> Result<bool, SaciError> {
    let mut fields = Vec::with_capacity(cols.len());
    let mut arrays = Vec::with_capacity(cols.len());
    for col in cols {
        let col = col.as_str();
        let raw_val = part_map.get(col).copied().flatten();
        let target_ty = schema_hint
            .and_then(|s| s.field_with_name(col).ok())
            .map(|f| f.data_type().clone())
            .unwrap_or(DataType::Utf8);
        fields.push(Field::new(col, target_ty.clone(), true));
        arrays.push(synth_partition_column(col, raw_val, &target_ty, 1)?);
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new_with_options(
        schema,
        arrays,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(1)),
    )
    .map_err(|e| SaciError::generic(format!("partition filter batch build: {e}")))?;

    let pred: BooleanArray = conjunct.evaluate_predicate(&batch)?;
    Ok(pred.len() == 1 && !pred.is_null(0) && pred.value(0))
}

/// What the pruning check reads of one file or manifest: a lower and an upper
/// bound per column.
trait Bounds {
    fn lower(&self, col: &str) -> Option<&StatValue>;
    fn upper(&self, col: &str) -> Option<&StatValue>;
}

struct StatMaps<'a> {
    lower: &'a BTreeMap<String, StatValue>,
    upper: &'a BTreeMap<String, StatValue>,
}

impl Bounds for StatMaps<'_> {
    fn lower(&self, col: &str) -> Option<&StatValue> {
        self.lower.get(col)
    }
    fn upper(&self, col: &str) -> Option<&StatValue> {
        self.upper.get(col)
    }
}

struct ColumnBounds<'a>(&'a BTreeMap<String, ColumnStats>);

impl Bounds for ColumnBounds<'_> {
    fn lower(&self, col: &str) -> Option<&StatValue> {
        self.0.get(col)?.lower.as_ref()
    }
    fn upper(&self, col: &str) -> Option<&StatValue> {
        self.0.get(col)?.upper.as_ref()
    }
}

fn flip_op(op: BinaryOp) -> Option<BinaryOp> {
    match op {
        BinaryOp::Eq => Some(BinaryOp::Eq),
        BinaryOp::Ne => Some(BinaryOp::Ne),
        BinaryOp::Lt => Some(BinaryOp::Gt),
        BinaryOp::Le => Some(BinaryOp::Ge),
        BinaryOp::Gt => Some(BinaryOp::Lt),
        BinaryOp::Ge => Some(BinaryOp::Le),
        _ => None,
    }
}

/// Fractional-second digits (trailing zeros ignored) in a timestamp text, with
/// any zone offset cut off first.
fn fraction_digits(text: &str) -> usize {
    let Some(colon) = text.find(':') else {
        return 0;
    };
    let tail = &text[colon..];
    let end = tail.find(['+', '-', 'Z', 'z']).unwrap_or(tail.len());
    let Some(dot) = tail[..end].find('.') else {
        return 0;
    };
    tail[dot + 1..end]
        .trim_end_matches('0')
        .bytes()
        .take_while(u8::is_ascii_digit)
        .count()
}

/// Parse `text` to the integer a Date32 or Timestamp column stores, with the
/// text rules the expression evaluator applies to a string literal: a date
/// carries no time part and a timestamp no digits finer than its unit, since
/// Arrow's parser would silently drop either.
fn text_to_int(text: &str, ty: &DataType) -> Option<i64> {
    let text = text.trim();
    let precision = match ty {
        DataType::Date32 => {
            if text.len() > 10 {
                return None;
            }
            0
        }
        DataType::Timestamp(unit, _) => match unit {
            TimeUnit::Second => 0,
            TimeUnit::Millisecond => 3,
            TimeUnit::Microsecond => 6,
            TimeUnit::Nanosecond => 9,
        },
        _ => return None,
    };
    if fraction_digits(text) > precision {
        return None;
    }
    let one = StringArray::from(vec![Some(text)]);
    let cast = cast_with_options(&one, ty, &CastOptions::default()).ok()?;
    if cast.is_null(0) {
        return None;
    }
    let wide = arrow_cast::cast(&cast, &DataType::Int64).ok()?;
    wide.as_any()
        .downcast_ref::<arrow_array::Int64Array>()
        .map(|a| a.value(0))
}

/// Two floats compare only when they differ by more than rounding noise.
fn cmp_f64_guarded(a: f64, b: f64) -> Option<Ordering> {
    let guard = 1e-9 * a.abs().max(b.abs()).max(1.0);
    if (a - b).abs() <= guard {
        return None;
    }
    a.partial_cmp(&b)
}

/// 10^scale as an `i128`, `None` when it does not fit.
fn pow10(scale: i8) -> Option<i128> {
    u32::try_from(scale)
        .ok()
        .and_then(|s| 10i128.checked_pow(s))
}

fn cmp_decimal(stat: i128, lit: &ScalarValue, ty: Option<&DataType>) -> Option<Ordering> {
    let Some(DataType::Decimal128(_, scale)) = ty else {
        return None;
    };
    let unit = pow10(*scale)?;
    match lit {
        ScalarValue::Int64(n) => Some(stat.cmp(&i128::from(*n).checked_mul(unit)?)),
        ScalarValue::Float64(x) => cmp_f64_guarded(stat as f64 / unit as f64, *x),
        _ => None,
    }
}

/// How the bound `stat` orders against `lit` on a column of type `ty`, or
/// `None` when the pair does not compare.
fn cmp_stat(stat: &StatValue, lit: &ScalarValue, ty: Option<&DataType>) -> Option<Ordering> {
    match (stat, lit) {
        (StatValue::Int(a), ScalarValue::Int64(b)) => Some(a.cmp(b)),
        (StatValue::Int(a), ScalarValue::Utf8(text)) => text_to_int(text, ty?).map(|b| a.cmp(&b)),
        (StatValue::Float(a), ScalarValue::Float64(b)) => a.partial_cmp(b),
        (StatValue::Float(a), ScalarValue::Int64(b)) => {
            const EXACT: i64 = 1 << 53;
            (-EXACT..=EXACT)
                .contains(b)
                .then(|| a.partial_cmp(&(*b as f64)))
                .flatten()
        }
        (StatValue::Decimal(a), _) => cmp_decimal(*a, lit, ty),
        // Text bounds order lexically: right for a string column, wrong for a
        // timestamp or date column that a foreign writer recorded as text.
        (StatValue::Utf8(a), ScalarValue::Utf8(b))
            if ty.is_none_or(|t| {
                matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
            }) =>
        {
            Some(a.as_str().cmp(b.as_str()))
        }
        (StatValue::Bool(a), ScalarValue::Bool(b)) => Some(a.cmp(b)),
        _ => None,
    }
}

fn check_stats_range(
    col: &str,
    op: BinaryOp,
    lit: &ScalarValue,
    bounds: &dyn Bounds,
    schema_hint: Option<&Schema>,
) -> bool {
    let ty = schema_hint
        .and_then(|s| s.field_with_name(col).ok())
        .map(Field::data_type);
    // How each bound sits against the literal.
    let lower = bounds.lower(col).and_then(|s| cmp_stat(s, lit, ty));
    let upper = bounds.upper(col).and_then(|s| cmp_stat(s, lit, ty));
    use Ordering::{Equal, Greater, Less};
    let prune = match op {
        // The literal lies outside [lower, upper].
        BinaryOp::Eq => lower == Some(Greater) || upper == Some(Less),
        // Every value equals the literal.
        BinaryOp::Ne => lower == Some(Equal) && upper == Some(Equal),
        // No value exceeds the literal.
        BinaryOp::Gt => matches!(upper, Some(Less | Equal)),
        BinaryOp::Ge => upper == Some(Less),
        // No value is below the literal.
        BinaryOp::Lt => matches!(lower, Some(Greater | Equal)),
        BinaryOp::Le => lower == Some(Greater),
        _ => false,
    };
    !prune
}

fn check_stats_conjunct(
    conjunct: &Expr,
    bounds: &dyn Bounds,
    schema_hint: Option<&Schema>,
) -> bool {
    match conjunct {
        Expr::Binary { left, op, right } => match (left.as_ref(), right.as_ref()) {
            (Expr::Column(col), Expr::Literal(lit)) => {
                check_stats_range(col, *op, lit, bounds, schema_hint)
            }
            (Expr::Literal(lit), Expr::Column(col)) => match flip_op(*op) {
                Some(flipped) => check_stats_range(col, flipped, lit, bounds, schema_hint),
                None => true,
            },
            _ => true,
        },
        Expr::Between {
            expr,
            low,
            high,
            negated: false,
        } => match (expr.as_ref(), low.as_ref(), high.as_ref()) {
            (Expr::Column(col), Expr::Literal(lo), Expr::Literal(hi)) => {
                check_stats_range(col, BinaryOp::Ge, lo, bounds, schema_hint)
                    && check_stats_range(col, BinaryOp::Le, hi, bounds, schema_hint)
            }
            _ => true,
        },
        Expr::InList {
            expr,
            list,
            negated: false,
        } => match expr.as_ref() {
            Expr::Column(col)
                if !list.is_empty() && list.iter().all(|item| matches!(item, Expr::Literal(_))) =>
            {
                list.iter().any(|item| match item {
                    Expr::Literal(lit) => {
                        check_stats_range(col, BinaryOp::Eq, lit, bounds, schema_hint)
                    }
                    _ => true,
                })
            }
            _ => true,
        },
        Expr::Unary {
            op: UnaryOp::IsNull | UnaryOp::IsNotNull,
            ..
        } => true,
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int64Array, StringArray};

    fn test_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("dt", DataType::Utf8, true),
            Field::new("country", DataType::Utf8, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
                Arc::new(StringArray::from(vec![
                    Some("2026-11-27"),
                    Some("2026-11-27"),
                    Some("2026-11-28"),
                    None,
                ])),
                Arc::new(StringArray::from(vec!["US", "CA", "US", "US"])),
            ],
        )
        .expect("batch")
    }

    #[test]
    fn splits_and_reconstructs_hive_partitions() {
        let batch = test_batch();
        let parts =
            split_batch_by_partitions(&batch, &["dt".to_string(), "country".to_string()], false)
                .expect("split");
        assert_eq!(parts.len(), 4);
        assert_eq!(parts[0].0, "dt=2026-11-27/country=US");
        assert_eq!(parts[0].2.num_columns(), 1);
        assert_eq!(parts[3].0, "dt=__HIVE_DEFAULT_PARTITION__/country=US");

        let extracted = extract_hive_partitions(&format!("{}/part-0.parquet", parts[3].0));
        assert_eq!(
            extracted,
            vec![
                ("dt".to_string(), None),
                ("country".to_string(), Some("US".to_string()))
            ]
        );

        let full = augment_batch_with_partitions(
            parts[0].2.clone(),
            Some(&batch.schema()),
            &extract_hive_partitions(&format!("{}/part-0.parquet", parts[0].0)),
        )
        .expect("augment");
        assert_eq!(full.num_columns(), 3);
        assert_eq!(full.num_rows(), 1);
    }

    fn ints(pairs: &[(&str, i64)]) -> BTreeMap<String, StatValue> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), StatValue::Int(*v)))
            .collect()
    }

    fn texts(pairs: &[(&str, &str)]) -> BTreeMap<String, StatValue> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), StatValue::Utf8((*v).to_string())))
            .collect()
    }

    #[test]
    fn partition_filter_prunes_paths_and_min_max_stats() {
        let filter = PartitionFilter::parse("dt >= '2026-11-27' AND country = 'US' AND id > 100")
            .expect("parse");
        let schema = test_batch().schema();

        let p_us_new = vec![
            ("dt".to_string(), Some("2026-11-27".to_string())),
            ("country".to_string(), Some("US".to_string())),
        ];
        let p_ca = vec![
            ("dt".to_string(), Some("2026-11-27".to_string())),
            ("country".to_string(), Some("CA".to_string())),
        ];
        assert!(filter.matches(&p_us_new, Some(&schema)).unwrap());
        assert!(!filter.matches(&p_ca, Some(&schema)).unwrap());

        let (min_low, max_low) = (ints(&[("id", 1)]), ints(&[("id", 50)]));
        assert!(
            !filter
                .matches_stats(&p_us_new, &min_low, &max_low, Some(&schema))
                .unwrap()
        );

        let (min_hi, max_hi) = (ints(&[("id", 80)]), ints(&[("id", 150)]));
        assert!(
            filter
                .matches_stats(&p_us_new, &min_hi, &max_hi, Some(&schema))
                .unwrap()
        );
    }

    #[test]
    fn hive_encoding_preserves_utf8_and_ignores_storage_artifacts() {
        assert_eq!(encode_hive_value("Montréal"), "Montréal");
        assert_eq!(decode_hive_value("Montr%C3%A9al"), "Montréal");

        let special = "東京/渋谷=100%\r\n";
        let encoded = encode_hive_value(special);
        assert!(!encoded.contains('/'));
        assert!(!encoded.contains('='));
        assert_eq!(decode_hive_value(&encoded), special);

        assert!(is_ignorable_storage_artifact(
            "_delta_log/00000000000000000000.json"
        ));
        assert!(is_ignorable_storage_artifact("dt=2026-11-28/_SUCCESS"));
        assert!(is_ignorable_storage_artifact("_last_checkpoint"));
        assert!(is_ignorable_storage_artifact("dt=2026-11-28/.DS_Store"));
        assert!(is_ignorable_storage_artifact(
            "dt=2026-11-28/.part-0.parquet.tmp"
        ));
        assert!(!is_ignorable_storage_artifact(
            "dt=2026-11-28/part-0.parquet"
        ));
        assert!(
            !is_ignorable_storage_artifact("metadata/part-0.parquet"),
            "a user directory named metadata is data"
        );
        assert!(!is_ignorable_storage_artifact("_region=eu/part-0.parquet"));
    }

    #[test]
    fn stat_val_compares_large_64bit_integers_without_float_rounding() {
        let schema = Schema::new(vec![Field::new("ts", DataType::Int64, false)]);
        let filter = PartitionFilter::parse("ts > 1732800000000000000").expect("parse");

        // 1_732_800_000_000_000_000 and 1_732_800_000_000_000_001 collapse to the same f64,
        // so integer stats must compare at full i64 precision.
        let max_equal = ints(&[("ts", 1_732_800_000_000_000_000)]);
        assert!(
            !filter
                .matches_stats(&[], &max_equal, &max_equal, Some(&schema))
                .expect("stats eval")
        );

        let max_greater = ints(&[("ts", 1_732_800_000_000_000_001)]);
        assert!(
            filter
                .matches_stats(&[], &max_equal, &max_greater, Some(&schema))
                .expect("stats eval")
        );

        let stripped = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let declared = test_batch().schema();
        let full = full_table_schema(
            &stripped,
            &declared,
            &["dt".to_string(), "country".to_string()],
        );
        assert_eq!(full.fields().len(), 3);
        assert_eq!(full.fields(), declared.fields());
    }

    #[test]
    fn unhinted_partition_values_compare_numerically() {
        // With no schema hint a partition value is text, and a number in the
        // filter makes the comparison numeric: "20" < 100, where text order
        // would put it after "100".
        let filter = PartitionFilter::parse("id < 100").expect("parse");
        let part = |v: &str| vec![("id".to_string(), Some(v.to_string()))];
        assert!(filter.matches(&part("20"), None).expect("numeric"));
        assert!(!filter.matches(&part("200"), None).expect("numeric"));
        assert!(
            filter.matches(&part("abc"), None).is_err(),
            "a value that is not a number fails the read"
        );
    }

    #[test]
    fn stats_pruning_handles_not_eq_and_in_list_predicates() {
        let schema = Schema::new(vec![
            Field::new("status", DataType::Utf8, false),
            Field::new("region", DataType::Utf8, false),
        ]);
        let only_archived = texts(&[("status", "archived"), ("region", "US")]);

        let filter = PartitionFilter::parse("status != 'archived'").expect("parse");
        assert!(
            !filter
                .matches_stats(&[], &only_archived, &only_archived, Some(&schema))
                .expect("constant archived file pruned")
        );

        let mixed_max = texts(&[("status", "open")]);
        assert!(
            filter
                .matches_stats(&[], &only_archived, &mixed_max, Some(&schema))
                .expect("mixed status file kept")
        );

        let in_filter = PartitionFilter::parse("region IN ('EU', 'APAC')").expect("parse in");
        assert!(
            !in_filter
                .matches_stats(&[], &only_archived, &only_archived, Some(&schema))
                .expect("US-only file pruned against EU/APAC")
        );

        let (eu_us_min, eu_us_max) = (texts(&[("region", "CA")]), texts(&[("region", "US")]));
        assert!(
            in_filter
                .matches_stats(&[], &eu_us_min, &eu_us_max, Some(&schema))
                .expect("EU falls inside [CA, US]")
        );
    }

    #[test]
    fn small_integer_stats_prune_numerically() {
        // Lexicographically "10" < "9", so integer stats are what make >= 10 prune.
        let schema = Schema::new(vec![Field::new("small_u8", DataType::UInt8, false)]);
        let filter = PartitionFilter::parse("small_u8 >= 10").expect("parse");
        let (low, nine, ten) = (
            ints(&[("small_u8", 2)]),
            ints(&[("small_u8", 9)]),
            ints(&[("small_u8", 10)]),
        );
        assert!(
            !filter
                .matches_stats(&[], &low, &nine, Some(&schema))
                .expect("max 9 must be pruned for >= 10")
        );
        assert!(
            filter
                .matches_stats(&[], &low, &ten, Some(&schema))
                .expect("max 10 is kept")
        );
    }

    #[test]
    fn hive_escape_covers_windows_reserved_and_separators() {
        let hostile = r#"..\..\x: a*b?<>|""#;
        let encoded = encode_hive_value(hostile);
        for bad in ['\\', ':', '*', '?', '<', '>', '|', '"'] {
            assert!(!encoded.contains(bad), "{bad:?} left in {encoded:?}");
        }
        assert_eq!(decode_hive_value(&encoded), hostile);
        for trailing in ["name.", "name ", "name..", "a. "] {
            let encoded = encode_hive_value(trailing);
            assert!(!encoded.ends_with(['.', ' ']), "{encoded:?}");
            assert_eq!(decode_hive_value(&encoded), trailing);
        }
        assert_eq!(encode_hive_value("plain.value"), "plain.value");
    }

    #[test]
    fn timestamp_stats_never_prune_on_text() {
        let schema = Schema::new(vec![
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("d", DataType::Date32, true),
            Field::new("col", DataType::Utf8, true),
            Field::new("price", DataType::Decimal128(10, 2), true),
        ]);
        // 2026-11-27T10:00:00 and 12:00:00 UTC in microseconds.
        let (ten, twelve) = (1_795_773_600_000_000_i64, 1_795_780_800_000_000_i64);
        let ts_filter = PartitionFilter::parse("ts < '2026-11-27 11:00:00'").expect("parse");
        let (lo, hi, hi_only) = (
            ints(&[("ts", ten)]),
            ints(&[("ts", twelve)]),
            ints(&[("ts", twelve)]),
        );
        assert!(
            ts_filter
                .matches_stats(&[], &lo, &hi, Some(&schema))
                .expect("stats eval"),
            "a file straddling the literal is kept"
        );
        assert!(
            !ts_filter
                .matches_stats(&[], &hi_only, &hi, Some(&schema))
                .expect("stats eval"),
            "a file entirely at or after the literal is pruned by value"
        );
        // A string bound on a timestamp column is the old mistake: no pruning.
        let as_text = texts(&[("ts", "2026-11-27T12:00:00")]);
        assert!(
            ts_filter
                .matches_stats(&[], &as_text, &as_text, Some(&schema))
                .expect("stats eval")
        );
        // More digits than the unit holds: the literal does not parse, so it cannot prune.
        let fine = PartitionFilter::parse("ts < '2026-11-27 11:00:00.1234567'").expect("parse");
        assert!(
            fine.matches_stats(&[], &hi_only, &hi, Some(&schema))
                .expect("stats eval")
        );

        let date_filter = PartitionFilter::parse("d >= '2026-11-28'").expect("parse");
        let day = |n: i64| ints(&[("d", n)]);
        assert!(
            !date_filter
                .matches_stats(&[], &day(20_000), &day(20_400), Some(&schema))
                .expect("stats eval")
        );
        assert!(
            date_filter
                .matches_stats(&[], &day(20_000), &day(20_800), Some(&schema))
                .expect("stats eval")
        );

        let str_filter = PartitionFilter::parse("col < 'a'").expect("parse");
        assert!(
            !str_filter
                .matches_stats(
                    &[],
                    &texts(&[("col", "b")]),
                    &texts(&[("col", "c")]),
                    Some(&schema)
                )
                .expect("stats eval"),
            "a string stat still prunes a string column"
        );

        let price = |v: i128| BTreeMap::from([("price".to_string(), StatValue::Decimal(v))]);
        let price_filter = PartitionFilter::parse("price > 20").expect("parse");
        assert!(
            !price_filter
                .matches_stats(&[], &price(1_050), &price(1_999), Some(&schema))
                .expect("stats eval"),
            "decimal(10,2) 19.99 is not above 20"
        );
        assert!(
            price_filter
                .matches_stats(&[], &price(1_050), &price(2_001), Some(&schema))
                .expect("stats eval")
        );
    }

    #[test]
    fn rows_whose_values_concatenate_alike_land_in_different_partitions() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("x", DataType::Utf8, false),
            Field::new("y", DataType::Utf8, false),
            Field::new("n", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a", "ab", "a"])),
                Arc::new(StringArray::from(vec!["bc", "c", "bc"])),
                Arc::new(Int64Array::from(vec![1, 2, 3])),
            ],
        )
        .expect("batch");
        let parts = split_batch_by_partitions(&batch, &["x".to_string(), "y".to_string()], true)
            .expect("split");
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0].0, "x=a/y=bc");
        assert_eq!(parts[0].2.num_rows(), 2);
        assert_eq!(parts[1].0, "x=ab/y=c");
    }
}
