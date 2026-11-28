//! Data-driven Hive partitioning, path extraction, and predicate pruning.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray, UInt32Array,
    new_null_array,
};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::take::take_record_batch;

use crate::error::SaciError;
use crate::operators::expr::{BinaryOp, Expr, ScalarValue, UnaryOp};

/// Sentinel value written in Hive partition paths when a partition column is `NULL`.
pub const HIVE_DEFAULT_PARTITION: &str = "__HIVE_DEFAULT_PARTITION__";

/// Percent-encode Hive partition values so `/`, `=`, `%`, and newlines cannot corrupt paths.
#[must_use]
pub fn encode_hive_value(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '%' => out.push_str("%25"),
            '/' => out.push_str("%2F"),
            '=' => out.push_str("%3D"),
            '\n' => out.push_str("%0A"),
            '\r' => out.push_str("%0D"),
            _ => out.push(ch),
        }
    }
    out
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

    for row in 0..batch.num_rows() {
        let mut dir_parts = Vec::with_capacity(formatters.len());
        let mut pairs = Vec::with_capacity(formatters.len());
        for (name, col, fmt) in &formatters {
            if col.is_null(row) {
                dir_parts.push(format!("{name}={HIVE_DEFAULT_PARTITION}"));
                pairs.push(((*name).to_string(), None));
            } else {
                let val = fmt.value(row).to_string();
                dir_parts.push(format!("{name}={}", encode_hive_value(&val)));
                pairs.push(((*name).to_string(), Some(val)));
            }
        }
        let dir = dir_parts.join("/");
        if let Some(&idx) = group_lookup.get(&dir) {
            groups[idx].2.push(row as u32);
        } else {
            let idx = groups.len();
            group_lookup.insert(dir.clone(), idx);
            groups.push((dir, pairs, vec![row as u32]));
        }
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
    let normalized = relative_path.replace('\\', "/");
    let mut segments: Vec<&str> = normalized.split('/').filter(|s| !s.is_empty()).collect();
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

fn synth_partition_column(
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

/// Returns `true` when `rel_path` belongs to lakehouse metadata (`_delta_log/`,
/// `metadata/`) or common storage marker files (`_SUCCESS`, `_last_checkpoint`,
/// `.DS_Store`).
#[must_use]
pub fn is_ignorable_storage_artifact(rel_path: &str) -> bool {
    let normalized = rel_path.replace('\\', "/");
    let mut parts = normalized.split('/').filter(|s| !s.is_empty()).peekable();
    while let Some(seg) = parts.next() {
        if parts.peek().is_some() && (seg == "_delta_log" || seg == "metadata") {
            return true;
        }
        if parts.peek().is_none() && matches!(seg, "_SUCCESS" | "_last_checkpoint" | ".DS_Store") {
            return true;
        }
    }
    false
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
            let cols = referenced_columns(conjunct);
            if !cols.iter().all(|c| part_map.contains_key(c)) {
                continue;
            }
            if !eval_conjunct_on_row(conjunct, &cols, &part_map, schema_hint)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Prune using both Hive `partitions` and per-file `min_values` / `max_values`
    /// statistics (as stored by Delta Lake or Iceberg).
    pub fn matches_stats(
        &self,
        partitions: &[(String, Option<String>)],
        min_values: &BTreeMap<String, serde_json::Value>,
        max_values: &BTreeMap<String, serde_json::Value>,
        schema_hint: Option<&Schema>,
    ) -> Result<bool, SaciError> {
        if !self.matches(partitions, schema_hint)? {
            return Ok(false);
        }
        for conjunct in split_conjuncts(&self.expr) {
            if !check_stats_conjunct(conjunct, min_values, max_values) {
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

fn referenced_columns(expr: &Expr) -> Vec<&str> {
    fn visit<'a>(e: &'a Expr, out: &mut Vec<&'a str>) {
        match e {
            Expr::Column(name) => {
                if !out.contains(&name.as_str()) {
                    out.push(name.as_str());
                }
            }
            Expr::Literal(_) => {}
            Expr::Binary { left, right, .. } => {
                visit(left, out);
                visit(right, out);
            }
            Expr::Unary { expr, .. } | Expr::Cast { expr, .. } => visit(expr, out),
            Expr::Case {
                operand,
                when_then,
                else_expr,
            } => {
                if let Some(op) = operand {
                    visit(op, out);
                }
                for (w, t) in when_then {
                    visit(w, out);
                    visit(t, out);
                }
                if let Some(el) = else_expr {
                    visit(el, out);
                }
            }
            Expr::InList { expr, list, .. } => {
                visit(expr, out);
                for item in list {
                    visit(item, out);
                }
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                visit(expr, out);
                visit(low, out);
                visit(high, out);
            }
            Expr::Call { args, .. } => {
                for arg in args {
                    visit(arg, out);
                }
            }
        }
    }
    let mut cols = Vec::new();
    visit(expr, &mut cols);
    cols
}

fn eval_conjunct_on_row(
    conjunct: &Expr,
    cols: &[&str],
    part_map: &HashMap<&str, Option<&str>>,
    schema_hint: Option<&Schema>,
) -> Result<bool, SaciError> {
    let mut fields = Vec::with_capacity(cols.len());
    let mut arrays = Vec::with_capacity(cols.len());
    for &col in cols {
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

#[derive(Debug, Clone, PartialEq)]
enum StatVal {
    Int(i128),
    Num(f64),
    Text(String),
    Bool(bool),
}

impl StatVal {
    fn from_json(v: &serde_json::Value) -> Option<Self> {
        match v {
            serde_json::Value::Number(n) => n
                .as_i64()
                .map(i128::from)
                .or_else(|| n.as_u64().map(i128::from))
                .map(Self::Int)
                .or_else(|| n.as_f64().map(Self::Num)),
            serde_json::Value::String(s) => Some(Self::Text(s.clone())),
            serde_json::Value::Bool(b) => Some(Self::Bool(*b)),
            _ => None,
        }
    }

    fn from_scalar(s: &ScalarValue) -> Option<Self> {
        match s {
            ScalarValue::Int64(n) => Some(Self::Int(i128::from(*n))),
            ScalarValue::Float64(n) => Some(Self::Num(*n)),
            ScalarValue::Utf8(t) => Some(Self::Text(t.clone())),
            ScalarValue::Bool(b) => Some(Self::Bool(*b)),
            ScalarValue::Null => None,
        }
    }

    fn partial_cmp_same(&self, other: &Self) -> Option<std::cmp::Ordering> {
        match (self, other) {
            (Self::Int(a), Self::Int(b)) => Some(a.cmp(b)),
            (Self::Int(a), Self::Num(b)) => (*a as f64).partial_cmp(b),
            (Self::Num(a), Self::Int(b)) => a.partial_cmp(&(*b as f64)),
            (Self::Num(a), Self::Num(b)) => a.partial_cmp(b),
            (Self::Text(a), Self::Text(b)) => Some(a.cmp(b)),
            (Self::Bool(a), Self::Bool(b)) => Some(a.cmp(b)),
            _ => None,
        }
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

fn check_stats_range(
    col: &str,
    op: BinaryOp,
    lit: &ScalarValue,
    min_values: &BTreeMap<String, serde_json::Value>,
    max_values: &BTreeMap<String, serde_json::Value>,
) -> bool {
    let Some(target) = StatVal::from_scalar(lit) else {
        return true;
    };
    let min = min_values.get(col).and_then(StatVal::from_json);
    let max = max_values.get(col).and_then(StatVal::from_json);
    match op {
        BinaryOp::Eq => {
            if let Some(min_v) = &min
                && matches!(
                    target.partial_cmp_same(min_v),
                    Some(std::cmp::Ordering::Less)
                )
            {
                return false;
            }
            if let Some(max_v) = &max
                && matches!(
                    target.partial_cmp_same(max_v),
                    Some(std::cmp::Ordering::Greater)
                )
            {
                return false;
            }
            true
        }
        BinaryOp::Ne => {
            if let (Some(min_v), Some(max_v)) = (&min, &max)
                && matches!(
                    target.partial_cmp_same(min_v),
                    Some(std::cmp::Ordering::Equal)
                )
                && matches!(
                    target.partial_cmp_same(max_v),
                    Some(std::cmp::Ordering::Equal)
                )
            {
                return false;
            }
            true
        }
        BinaryOp::Gt => {
            if let Some(max_v) = &max
                && !matches!(
                    max_v.partial_cmp_same(&target),
                    Some(std::cmp::Ordering::Greater)
                )
            {
                return false;
            }
            true
        }
        BinaryOp::Ge => {
            if let Some(max_v) = &max
                && matches!(
                    max_v.partial_cmp_same(&target),
                    Some(std::cmp::Ordering::Less)
                )
            {
                return false;
            }
            true
        }
        BinaryOp::Lt => {
            if let Some(min_v) = &min
                && !matches!(
                    min_v.partial_cmp_same(&target),
                    Some(std::cmp::Ordering::Less)
                )
            {
                return false;
            }
            true
        }
        BinaryOp::Le => {
            if let Some(min_v) = &min
                && matches!(
                    min_v.partial_cmp_same(&target),
                    Some(std::cmp::Ordering::Greater)
                )
            {
                return false;
            }
            true
        }
        _ => true,
    }
}

fn check_stats_conjunct(
    conjunct: &Expr,
    min_values: &BTreeMap<String, serde_json::Value>,
    max_values: &BTreeMap<String, serde_json::Value>,
) -> bool {
    match conjunct {
        Expr::Binary { left, op, right } => match (left.as_ref(), right.as_ref()) {
            (Expr::Column(col), Expr::Literal(lit)) => {
                check_stats_range(col, *op, lit, min_values, max_values)
            }
            (Expr::Literal(lit), Expr::Column(col)) => match flip_op(*op) {
                Some(flipped) => check_stats_range(col, flipped, lit, min_values, max_values),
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
                check_stats_range(col, BinaryOp::Ge, lo, min_values, max_values)
                    && check_stats_range(col, BinaryOp::Le, hi, min_values, max_values)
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
                        check_stats_range(col, BinaryOp::Eq, lit, min_values, max_values)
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

/// Convert an Arrow scalar at `(col, row)` into a JSON value for table statistics.
pub fn array_value_to_json(col: &dyn Array, row: usize) -> Option<serde_json::Value> {
    if col.is_null(row) {
        return None;
    }
    if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
        return Some(serde_json::Value::from(a.value(row)));
    }
    if let Some(a) = col.as_any().downcast_ref::<arrow_array::Int32Array>() {
        return Some(serde_json::Value::from(a.value(row)));
    }
    if let Some(a) = col.as_any().downcast_ref::<arrow_array::Int16Array>() {
        return Some(serde_json::Value::from(a.value(row)));
    }
    if let Some(a) = col.as_any().downcast_ref::<arrow_array::Int8Array>() {
        return Some(serde_json::Value::from(a.value(row)));
    }
    if let Some(a) = col.as_any().downcast_ref::<arrow_array::UInt64Array>() {
        return Some(serde_json::Value::from(a.value(row)));
    }
    if let Some(a) = col.as_any().downcast_ref::<UInt32Array>() {
        return Some(serde_json::Value::from(a.value(row)));
    }
    if let Some(a) = col.as_any().downcast_ref::<arrow_array::UInt16Array>() {
        return Some(serde_json::Value::from(a.value(row)));
    }
    if let Some(a) = col.as_any().downcast_ref::<arrow_array::UInt8Array>() {
        return Some(serde_json::Value::from(a.value(row)));
    }
    if let Some(a) = col.as_any().downcast_ref::<Float64Array>() {
        return serde_json::Number::from_f64(a.value(row)).map(serde_json::Value::Number);
    }
    if let Some(a) = col.as_any().downcast_ref::<arrow_array::Float32Array>() {
        return serde_json::Number::from_f64(f64::from(a.value(row)))
            .map(serde_json::Value::Number);
    }
    if let Some(a) = col.as_any().downcast_ref::<BooleanArray>() {
        return Some(serde_json::Value::from(a.value(row)));
    }
    if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
        return Some(serde_json::Value::from(a.value(row)));
    }
    if let Ok(fmt) = ArrayFormatter::try_new(col, &FormatOptions::default()) {
        return Some(serde_json::Value::String(fmt.value(row).to_string()));
    }
    None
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

        let min_low = BTreeMap::from([("id".to_string(), serde_json::json!(1))]);
        let max_low = BTreeMap::from([("id".to_string(), serde_json::json!(50))]);
        assert!(
            !filter
                .matches_stats(&p_us_new, &min_low, &max_low, Some(&schema))
                .unwrap()
        );

        let min_hi = BTreeMap::from([("id".to_string(), serde_json::json!(80))]);
        let max_hi = BTreeMap::from([("id".to_string(), serde_json::json!(150))]);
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
        assert!(is_ignorable_storage_artifact(
            "sub/metadata/v1.metadata.json"
        ));
        assert!(is_ignorable_storage_artifact("dt=2026-11-28/_SUCCESS"));
        assert!(is_ignorable_storage_artifact("_last_checkpoint"));
        assert!(is_ignorable_storage_artifact("dt=2026-11-28/.DS_Store"));
        assert!(!is_ignorable_storage_artifact(
            "dt=2026-11-28/part-0.parquet"
        ));
    }

    #[test]
    fn stat_val_compares_large_64bit_integers_without_float_rounding() {
        let schema = Schema::new(vec![Field::new("ts", DataType::Int64, false)]);
        let filter = PartitionFilter::parse("ts > 1732800000000000000").expect("parse");

        // 1_732_800_000_000_000_000 and 1_732_800_000_000_000_001 collapse to the same f64,
        // so integer stats must compare at full i64 precision.
        let max_equal = BTreeMap::from([(
            "ts".to_string(),
            serde_json::json!(1_732_800_000_000_000_000_i64),
        )]);
        assert!(
            !filter
                .matches_stats(&[], &max_equal, &max_equal, Some(&schema))
                .expect("stats eval")
        );

        let max_greater = BTreeMap::from([(
            "ts".to_string(),
            serde_json::json!(1_732_800_000_000_000_001_i64),
        )]);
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
    fn stats_pruning_handles_not_eq_and_in_list_predicates() {
        let schema = Schema::new(vec![
            Field::new("status", DataType::Utf8, false),
            Field::new("region", DataType::Utf8, false),
        ]);
        let min_only_archived = BTreeMap::from([
            ("status".to_string(), serde_json::json!("archived")),
            ("region".to_string(), serde_json::json!("US")),
        ]);
        let max_only_archived = BTreeMap::from([
            ("status".to_string(), serde_json::json!("archived")),
            ("region".to_string(), serde_json::json!("US")),
        ]);

        let filter = PartitionFilter::parse("status != 'archived'").expect("parse");
        assert!(
            !filter
                .matches_stats(&[], &min_only_archived, &max_only_archived, Some(&schema))
                .expect("constant archived file pruned")
        );

        let mixed_max = BTreeMap::from([("status".to_string(), serde_json::json!("open"))]);
        assert!(
            filter
                .matches_stats(&[], &min_only_archived, &mixed_max, Some(&schema))
                .expect("mixed status file kept")
        );

        let in_filter = PartitionFilter::parse("region IN ('EU', 'APAC')").expect("parse in");
        assert!(
            !in_filter
                .matches_stats(&[], &min_only_archived, &max_only_archived, Some(&schema))
                .expect("US-only file pruned against EU/APAC")
        );

        let eu_us_min = BTreeMap::from([("region".to_string(), serde_json::json!("CA"))]);
        let eu_us_max = BTreeMap::from([("region".to_string(), serde_json::json!("US"))]);
        assert!(
            in_filter
                .matches_stats(&[], &eu_us_min, &eu_us_max, Some(&schema))
                .expect("EU falls inside [CA, US]")
        );
    }

    #[test]
    fn small_integer_stats_serialize_as_numbers_and_prune_numerically() {
        let i8_arr = arrow_array::Int8Array::from(vec![-5, 9]);
        let i16_arr = arrow_array::Int16Array::from(vec![9, 10]);
        let u8_arr = arrow_array::UInt8Array::from(vec![2, 9]);
        let u16_arr = arrow_array::UInt16Array::from(vec![9, 1000]);

        assert_eq!(array_value_to_json(&i8_arr, 0), Some(serde_json::json!(-5)));
        assert_eq!(
            array_value_to_json(&i16_arr, 1),
            Some(serde_json::json!(10))
        );
        assert_eq!(array_value_to_json(&u8_arr, 1), Some(serde_json::json!(9)));
        assert_eq!(array_value_to_json(&u16_arr, 0), Some(serde_json::json!(9)));

        // Lexicographically "10" < "9", so numeric JSON stats are required for >= 10 pruning.
        let schema = Schema::new(vec![Field::new("small_u8", DataType::UInt8, false)]);
        let min_v = BTreeMap::from([(
            "small_u8".to_string(),
            array_value_to_json(&u8_arr, 0).unwrap(),
        )]);
        let max_v = BTreeMap::from([(
            "small_u8".to_string(),
            array_value_to_json(&u8_arr, 1).unwrap(),
        )]);
        let filter = PartitionFilter::parse("small_u8 >= 10").expect("parse");
        assert!(
            !filter
                .matches_stats(&[], &min_v, &max_v, Some(&schema))
                .expect("max 9 must be pruned for >= 10")
        );
    }
}
