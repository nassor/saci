//! Relational and stateful streaming join operators:
//! - [`JoinSystem`]: in-batch hash join (`Inner`, `Left`, `Right`, `Full`, `Semi`, `Anti`).
//! - [`IntervalJoinSystem`]: stateful stream-stream event-time interval join.
//! - [`LookupJoinSystem`]: stateful stream-table / dimension enrichment join.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use arrow_array::{Array, ArrayRef, RecordBatch, UInt32Array};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::take::take;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::component::Component;
use crate::dataset::{Dataset, intern_component_name};
use crate::error::{SaciError, SaciResult};
use crate::sdk::State;
use crate::system::{System, SystemMeta};

use super::deduplicate::{DeduplicateSystem, KeepPolicy};
use super::hash::{KeyTable, common_join_key_type};
use super::state::{StateRow, decode_buffer, encode_buffer, row_mut};
use super::time::{concat_non_empty, to_ms_array};

/// Relational join strategy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum JoinKind {
    /// Emit rows matching on both left and right.
    #[default]
    Inner,
    /// Emit all left rows, filling unmatched right columns with null.
    Left,
    /// Emit all right rows, filling unmatched left columns with null.
    Right,
    /// Emit all left and right rows, filling unmatched sides with null.
    Full,
    /// Emit left rows that have at least one matching right row (left schema only).
    Semi,
    /// Emit left rows that have no matching right row (left schema only).
    Anti,
}

/// An equality join condition pairing a left column with a right column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinKey {
    /// Column name on the left / fact component.
    pub left: String,
    /// Column name on the right / dimension component.
    pub right: String,
}

impl JoinKey {
    /// Join where left column `left` equals right column `right`.
    pub fn new(left: impl Into<String>, right: impl Into<String>) -> Self {
        Self {
            left: left.into(),
            right: right.into(),
        }
    }

    /// Join where both sides share the same column name `field`.
    pub fn same(field: impl Into<String>) -> Self {
        let f = field.into();
        Self {
            left: f.clone(),
            right: f,
        }
    }
}

/// Build the output schema for a join between `left_schema` and `right_schema`.
pub(crate) fn build_joined_schema(
    left_schema: &Schema,
    right_schema: &Schema,
    kind: JoinKind,
    right_prefix: &str,
) -> SaciResult<Arc<Schema>> {
    if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
        return Ok(Arc::new(left_schema.clone()));
    }
    let left_nullable = matches!(kind, JoinKind::Right | JoinKind::Full);
    let right_nullable = matches!(kind, JoinKind::Left | JoinKind::Full);

    let mut seen: HashSet<String> = HashSet::new();
    let mut fields = Vec::with_capacity(left_schema.fields().len() + right_schema.fields().len());

    for f in left_schema.fields() {
        seen.insert(f.name().clone());
        fields.push(Field::new(
            f.name(),
            f.data_type().clone(),
            f.is_nullable() || left_nullable,
        ));
    }
    for f in right_schema.fields() {
        let mut name = f.name().clone();
        if right_prefix.is_empty() && seen.contains(&name) {
            return Err(SaciError::configuration(format!(
                "join: right column '{name}' collides with a left column and right_prefix is empty"
            )));
        }
        while seen.contains(&name) {
            name = format!("{right_prefix}{name}");
        }
        seen.insert(name.clone());
        fields.push(Field::new(
            name,
            f.data_type().clone(),
            f.is_nullable() || right_nullable,
        ));
    }
    Ok(Arc::new(Schema::new(fields)))
}

fn extract_key_arrays<'a>(
    batch: &'a RecordBatch,
    names: &[&str],
    side: &str,
) -> SaciResult<Vec<&'a ArrayRef>> {
    names
        .iter()
        .map(|name| {
            let idx = batch
                .schema_ref()
                .index_of(name)
                .map_err(|_| SaciError::field_not_found(side, *name))?;
            Ok(batch.column(idx))
        })
        .collect()
}

fn resolve_coerced_key_types(
    left_cols: &[&ArrayRef],
    right_cols: &[&ArrayRef],
    op_name: &str,
) -> SaciResult<Vec<DataType>> {
    left_cols
        .iter()
        .zip(right_cols.iter())
        .map(|(l, r)| {
            common_join_key_type(l.data_type(), r.data_type()).ok_or_else(|| {
                SaciError::configuration(format!(
                    "{op_name}: incompatible key types {:?} vs {:?}",
                    l.data_type(),
                    r.data_type()
                ))
            })
        })
        .collect()
}

/// Gather the joined rows: `pairs` holds one `(left, right)` ordinal pair per
/// output row, `None` for the side a row null-extends.
pub(crate) fn materialize_join_pairs(
    left: &RecordBatch,
    right: &RecordBatch,
    out_schema: &Arc<Schema>,
    pairs: &[(Option<u32>, Option<u32>)],
) -> SaciResult<RecordBatch> {
    if pairs.is_empty() {
        return Ok(RecordBatch::new_empty(out_schema.clone()));
    }
    let left_indices = UInt32Array::from(pairs.iter().map(|p| p.0).collect::<Vec<_>>());
    let right_indices = UInt32Array::from(pairs.iter().map(|p| p.1).collect::<Vec<_>>());

    let mut cols = Vec::with_capacity(left.num_columns() + right.num_columns());
    for c in left.columns() {
        cols.push(
            take(c.as_ref(), &left_indices, None)
                .map_err(|e| SaciError::generic(format!("JoinSystem left take: {e}")))?,
        );
    }
    for c in right.columns() {
        cols.push(
            take(c.as_ref(), &right_indices, None)
                .map_err(|e| SaciError::generic(format!("JoinSystem right take: {e}")))?,
        );
    }
    RecordBatch::try_new(out_schema.clone(), cols)
        .map_err(|e| SaciError::generic(format!("JoinSystem output RecordBatch: {e}")))
}

/// The row pairs an equi-join matched, by ordinal: `left[i]` joins `right[i]`.
/// Left ordinals ascend; the right matches of one left row ascend too.
#[derive(Debug, Default)]
pub(crate) struct JoinPairs {
    pub(crate) left: Vec<u32>,
    pub(crate) right: Vec<u32>,
}

/// Match the rows of `left` and `right` on `keys`, keeping the pairs `accept`
/// admits. A row with a null key column never matches, and neither does a
/// right row `keep_right` rejects. Probe order: left rows ascending, each with
/// its right matches ascending.
fn match_key_rows(
    keys: &[JoinKey],
    left: (&RecordBatch, &str),
    right: (&RecordBatch, &str),
    op_name: &str,
    keep_right: impl FnMut(usize) -> bool,
    mut accept: impl FnMut(u32, u32) -> bool,
) -> SaciResult<JoinPairs> {
    let left_names: Vec<&str> = keys.iter().map(|k| k.left.as_str()).collect();
    let right_names: Vec<&str> = keys.iter().map(|k| k.right.as_str()).collect();
    let left_cols = extract_key_arrays(left.0, &left_names, left.1)?;
    let right_cols = extract_key_arrays(right.0, &right_names, right.1)?;
    let targets = resolve_coerced_key_types(&left_cols, &right_cols, op_name)?;

    let table = KeyTable::build(&right_cols, &targets, keep_right)?;
    let mut pairs = JoinPairs::default();
    table.probe(&left_cols, &targets, |l, matches| {
        for &r in matches.unwrap_or(&[]) {
            if accept(l as u32, r) {
                pairs.left.push(l as u32);
                pairs.right.push(r);
            }
        }
    })?;
    Ok(pairs)
}

/// The output rows of a non-semi join of `left_rows` by `right_rows` rows whose
/// equi-matches are `pairs`: matched pairs, null-extended left rows for
/// `Left`/`Full`, null-extended right rows after them for `Right`/`Full`.
pub(crate) fn pair_rows(
    kind: JoinKind,
    left_rows: usize,
    right_rows: usize,
    pairs: &JoinPairs,
) -> Vec<(Option<u32>, Option<u32>)> {
    let keep_unmatched_left = matches!(kind, JoinKind::Left | JoinKind::Full);
    let mut out =
        Vec::with_capacity(pairs.left.len() + if keep_unmatched_left { left_rows } else { 0 });
    if keep_unmatched_left {
        let mut next = 0;
        for l in 0..left_rows as u32 {
            let first = next;
            while next < pairs.left.len() && pairs.left[next] == l {
                out.push((Some(l), Some(pairs.right[next])));
                next += 1;
            }
            if next == first {
                out.push((Some(l), None));
            }
        }
    } else {
        out.extend(
            pairs
                .left
                .iter()
                .zip(&pairs.right)
                .map(|(&l, &r)| (Some(l), Some(r))),
        );
    }
    if matches!(kind, JoinKind::Right | JoinKind::Full) {
        let mut matched = vec![false; right_rows];
        for &r in &pairs.right {
            matched[r as usize] = true;
        }
        out.extend(
            matched
                .iter()
                .enumerate()
                .filter(|(_, hit)| !**hit)
                .map(|(r, _)| (None, Some(r as u32))),
        );
    }
    out
}

/// The left rows a `Semi` join keeps (those with a match in `pairs`) or an
/// `Anti` join keeps (those without), ascending.
pub(crate) fn semi_anti_rows(kind: JoinKind, left_rows: usize, pairs: &JoinPairs) -> Vec<u32> {
    let mut matched = vec![false; left_rows];
    for &l in &pairs.left {
        matched[l as usize] = true;
    }
    let keep_matched = kind == JoinKind::Semi;
    (0..left_rows as u32)
        .filter(|&l| matched[l as usize] == keep_matched)
        .collect()
}

/// Pure-Arrow in-batch relational join operator between two components in a
/// [`Dataset`].
#[derive(Debug, Clone)]
pub struct JoinSystem {
    left_component: &'static str,
    right_component: &'static str,
    target_component: &'static str,
    kind: JoinKind,
    keys: Vec<JoinKey>,
    right_prefix: String,
}

impl JoinSystem {
    /// Create a relational join over `left_component` and `right_component`,
    /// writing matched output rows into `target_component`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when `keys` is empty.
    pub fn new(
        left_component: &str,
        right_component: &str,
        target_component: &str,
        kind: JoinKind,
        keys: Vec<JoinKey>,
    ) -> SaciResult<Self> {
        if keys.is_empty() {
            return Err(SaciError::configuration(
                "JoinSystem requires at least one JoinKey",
            ));
        }
        Ok(Self {
            left_component: intern_component_name(left_component),
            right_component: intern_component_name(right_component),
            target_component: intern_component_name(target_component),
            kind,
            keys,
            right_prefix: "right_".to_string(),
        })
    }

    /// Prefix applied to right-side columns whose names collide with left-side
    /// columns (default `"right_"`).
    pub fn right_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.right_prefix = prefix.into();
        self
    }

    /// Compute the output Arrow [`Schema`] for `left_schema` and `right_schema`.
    pub fn output_schema(
        &self,
        left_schema: &Schema,
        right_schema: &Schema,
    ) -> SaciResult<Arc<Schema>> {
        for k in &self.keys {
            let lf = left_schema
                .field_with_name(&k.left)
                .map_err(|_| SaciError::field_not_found(self.left_component, &k.left))?;
            let rf = right_schema
                .field_with_name(&k.right)
                .map_err(|_| SaciError::field_not_found(self.right_component, &k.right))?;
            if super::hash::common_join_key_type(lf.data_type(), rf.data_type()).is_none() {
                return Err(SaciError::configuration(format!(
                    "JoinSystem: incompatible key types for '{} = {}' ({:?} vs {:?})",
                    k.left,
                    k.right,
                    lf.data_type(),
                    rf.data_type()
                )));
            }
        }
        build_joined_schema(left_schema, right_schema, self.kind, &self.right_prefix)
    }

    /// The equi-matched row pairs of `left` and `right`, by ordinal: left rows
    /// ascending, each with its right matches ascending. A row with a null key
    /// column never matches.
    pub(crate) fn matching_pairs(
        &self,
        left: &RecordBatch,
        right: &RecordBatch,
    ) -> SaciResult<JoinPairs> {
        match_key_rows(
            &self.keys,
            (left, self.left_component),
            (right, self.right_component),
            "JoinSystem",
            |_| true,
            |_, _| true,
        )
    }

    /// Join `left` and `right` batches directly.
    pub fn join_batches(&self, left: &RecordBatch, right: &RecordBatch) -> SaciResult<RecordBatch> {
        let out_schema = self.output_schema(left.schema_ref(), right.schema_ref())?;
        let pairs = self.matching_pairs(left, right)?;

        if matches!(self.kind, JoinKind::Semi | JoinKind::Anti) {
            let keep = semi_anti_rows(self.kind, left.num_rows(), &pairs);
            if keep.is_empty() {
                return Ok(RecordBatch::new_empty(out_schema));
            }
            let take_idx = UInt32Array::from(keep);
            let cols: SaciResult<Vec<ArrayRef>> = left
                .columns()
                .iter()
                .map(|c| {
                    take(c.as_ref(), &take_idx, None)
                        .map_err(|e| SaciError::generic(format!("JoinSystem semi/anti take: {e}")))
                })
                .collect();
            return RecordBatch::try_new(out_schema, cols?)
                .map_err(|e| SaciError::generic(format!("JoinSystem semi/anti batch: {e}")));
        }

        let rows = pair_rows(self.kind, left.num_rows(), right.num_rows(), &pairs);
        materialize_join_pairs(left, right, &out_schema, &rows)
    }

    fn run_impl(&self, data: &mut Dataset) -> SaciResult<()> {
        let left = data.batch_named(self.left_component)?.clone();
        let right = data.batch_named(self.right_component)?.clone();
        let out = self.join_batches(&left, &right)?;
        data.put_batch_named(self.target_component, out)
    }
}

#[async_trait]
impl System for JoinSystem {
    fn meta(&self) -> SystemMeta {
        SystemMeta::new("join")
            .reads_all_named(self.left_component)
            .reads_all_named(self.right_component)
            .writes_all_named(self.target_component)
    }

    async fn run(&self, data: &mut Dataset) -> Result<(), SaciError> {
        self.run_impl(data)
    }

    fn run_sync(&self, data: &mut Dataset) -> Option<Result<(), SaciError>> {
        Some(self.run_impl(data))
    }
}

/// Checkpointable state for [`IntervalJoinSystem`], one row per operator
/// instance.
///
/// The buffered rows stay in memory as Arrow batches and are encoded as Arrow
/// IPC only when the state is serialized. Each system owns the row whose
/// `operator` equals its [`state_id`](IntervalJoinSystem::state_id).
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(try_from = "IntervalJoinWire")]
pub struct IntervalJoinState {
    /// The state id of the system this row belongs to.
    pub operator: String,
    /// Highest event timestamp observed across both streams.
    pub watermark_ms: i64,
    /// Buffered active left-stream rows.
    pub left: Option<RecordBatch>,
    /// Buffered active right-stream rows.
    pub right: Option<RecordBatch>,
}

impl Default for IntervalJoinState {
    fn default() -> Self {
        Self {
            operator: String::new(),
            watermark_ms: i64::MIN,
            left: None,
            right: None,
        }
    }
}

impl StateRow for IntervalJoinState {
    fn operator(&self) -> &str {
        &self.operator
    }

    fn set_operator(&mut self, id: &str) {
        id.clone_into(&mut self.operator);
    }
}

/// The checkpoint form: each buffer as Arrow IPC bytes, empty for none.
#[derive(Serialize, Deserialize)]
struct IntervalJoinWire {
    operator: String,
    watermark_ms: i64,
    #[serde(with = "serde_bytes")]
    left_ipc: Vec<u8>,
    #[serde(with = "serde_bytes")]
    right_ipc: Vec<u8>,
}

impl Serialize for IntervalJoinState {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        IntervalJoinWire {
            operator: self.operator.clone(),
            watermark_ms: self.watermark_ms,
            left_ipc: encode_buffer(self.left.as_ref()).map_err(serde::ser::Error::custom)?,
            right_ipc: encode_buffer(self.right.as_ref()).map_err(serde::ser::Error::custom)?,
        }
        .serialize(serializer)
    }
}

impl TryFrom<IntervalJoinWire> for IntervalJoinState {
    type Error = String;

    fn try_from(wire: IntervalJoinWire) -> Result<Self, String> {
        Ok(Self {
            operator: wire.operator,
            watermark_ms: wire.watermark_ms,
            left: decode_buffer(&wire.left_ipc)?,
            right: decode_buffer(&wire.right_ipc)?,
        })
    }
}

impl Component for IntervalJoinState {
    fn name() -> &'static str {
        "IntervalJoinState"
    }

    fn schema() -> Arc<Schema> {
        use serde_arrow::schema::{SchemaLike as _, TracingOptions};
        let sample = IntervalJoinState {
            operator: "x".to_string(),
            watermark_ms: 0,
            ..Self::default()
        };
        let fields =
            Vec::<arrow_schema::FieldRef>::from_samples(&[sample], TracingOptions::default())
                .expect("IntervalJoinState schema traces from sample");
        Arc::new(Schema::new(fields))
    }
}

/// Stateful stream-stream event-time interval join.
///
/// Emits `(left, right)` row pairs matching on `keys` whose timestamps satisfy
/// `left_ts + lower_bound_ms <= right_ts <= left_ts + upper_bound_ms`, while
/// buffering active windows in [`IntervalJoinState`] and evicting expired rows
/// as the watermark advances.
#[derive(Debug)]
pub struct IntervalJoinSystem {
    left_component: &'static str,
    right_component: &'static str,
    target_component: &'static str,
    left_time_field: String,
    right_time_field: String,
    keys: Vec<JoinKey>,
    lower_bound_ms: i64,
    upper_bound_ms: i64,
    allowed_lateness_ms: i64,
    max_buffered_rows: Option<usize>,
    right_prefix: String,
    state_id: String,
    fallback_state: Mutex<IntervalJoinState>,
}

impl Clone for IntervalJoinSystem {
    fn clone(&self) -> Self {
        let guard = self
            .fallback_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Self {
            left_component: self.left_component,
            right_component: self.right_component,
            target_component: self.target_component,
            left_time_field: self.left_time_field.clone(),
            right_time_field: self.right_time_field.clone(),
            keys: self.keys.clone(),
            lower_bound_ms: self.lower_bound_ms,
            upper_bound_ms: self.upper_bound_ms,
            allowed_lateness_ms: self.allowed_lateness_ms,
            max_buffered_rows: self.max_buffered_rows,
            right_prefix: self.right_prefix.clone(),
            state_id: self.state_id.clone(),
            fallback_state: Mutex::new(guard.clone()),
        }
    }
}

impl IntervalJoinSystem {
    /// Create a stream-stream interval join.
    ///
    /// Matches rows where `left_ts + lower_bound_ms <= right_ts <= left_ts + upper_bound_ms`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when `keys` is empty or
    /// `lower_bound_ms > upper_bound_ms`.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        left_component: &str,
        right_component: &str,
        target_component: &str,
        left_time_field: impl Into<String>,
        right_time_field: impl Into<String>,
        keys: Vec<JoinKey>,
        lower_bound_ms: i64,
        upper_bound_ms: i64,
    ) -> SaciResult<Self> {
        if keys.is_empty() {
            return Err(SaciError::configuration(
                "IntervalJoinSystem requires at least one JoinKey",
            ));
        }
        if lower_bound_ms > upper_bound_ms {
            return Err(SaciError::configuration(format!(
                "IntervalJoinSystem: lower_bound_ms ({lower_bound_ms}) must be <= upper_bound_ms ({upper_bound_ms})"
            )));
        }
        Ok(Self {
            left_component: intern_component_name(left_component),
            right_component: intern_component_name(right_component),
            target_component: intern_component_name(target_component),
            left_time_field: left_time_field.into(),
            right_time_field: right_time_field.into(),
            keys,
            lower_bound_ms,
            upper_bound_ms,
            allowed_lateness_ms: 0,
            max_buffered_rows: None,
            right_prefix: "right_".to_string(),
            state_id: format!(
                "interval_join:{left_component}+{right_component}>{target_component}"
            ),
            fallback_state: Mutex::new(IntervalJoinState::default()),
        })
    }

    /// Set the lateness budget (ms) before buffered rows are evicted.
    pub fn allowed_lateness_ms(mut self, ms: i64) -> Self {
        self.allowed_lateness_ms = ms.max(0);
        self
    }

    /// Cap the number of retained buffered rows per side after watermark eviction.
    pub fn max_buffered_rows(mut self, max_rows: usize) -> Self {
        self.max_buffered_rows = Some(max_rows.max(1));
        self
    }

    /// Set collision prefix for right-side columns (default `"right_"`).
    pub fn right_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.right_prefix = prefix.into();
        self
    }

    /// Name the [`IntervalJoinState`] row this system owns, replacing the
    /// default `interval_join:{left}+{right}>{target}`.
    pub fn state_id(mut self, id: impl Into<String>) -> Self {
        self.state_id = id.into();
        self
    }

    /// Derive the output Arrow [`Schema`].
    pub fn output_schema(
        &self,
        left_schema: &Schema,
        right_schema: &Schema,
    ) -> SaciResult<Arc<Schema>> {
        for k in &self.keys {
            let lf = left_schema
                .field_with_name(&k.left)
                .map_err(|_| SaciError::field_not_found(self.left_component, &k.left))?;
            let rf = right_schema
                .field_with_name(&k.right)
                .map_err(|_| SaciError::field_not_found(self.right_component, &k.right))?;
            if common_join_key_type(lf.data_type(), rf.data_type()).is_none() {
                return Err(SaciError::configuration(format!(
                    "IntervalJoinSystem: incompatible key types for '{} = {}' ({:?} vs {:?})",
                    k.left,
                    k.right,
                    lf.data_type(),
                    rf.data_type()
                )));
            }
        }
        left_schema
            .field_with_name(&self.left_time_field)
            .map_err(|_| SaciError::field_not_found(self.left_component, &self.left_time_field))?;
        right_schema
            .field_with_name(&self.right_time_field)
            .map_err(|_| {
                SaciError::field_not_found(self.right_component, &self.right_time_field)
            })?;
        build_joined_schema(
            left_schema,
            right_schema,
            JoinKind::Inner,
            &self.right_prefix,
        )
    }

    fn match_pair(
        &self,
        left: &RecordBatch,
        right: &RecordBatch,
        out_schema: &Arc<Schema>,
    ) -> SaciResult<RecordBatch> {
        if left.num_rows() == 0 || right.num_rows() == 0 {
            return Ok(RecordBatch::new_empty(out_schema.clone()));
        }
        let l_ts_idx = left
            .schema_ref()
            .index_of(&self.left_time_field)
            .map_err(|_| SaciError::field_not_found(self.left_component, &self.left_time_field))?;
        let r_ts_idx = right
            .schema_ref()
            .index_of(&self.right_time_field)
            .map_err(|_| {
                SaciError::field_not_found(self.right_component, &self.right_time_field)
            })?;
        let l_ts = to_ms_array(left.column(l_ts_idx))?;
        let r_ts = to_ms_array(right.column(r_ts_idx))?;

        let pairs = match_key_rows(
            &self.keys,
            (left, self.left_component),
            (right, self.right_component),
            "IntervalJoinSystem",
            |r| r_ts.is_valid(r),
            |l, r| {
                l_ts.is_valid(l as usize) && {
                    let lt = l_ts.value(l as usize);
                    let rt = r_ts.value(r as usize);
                    rt >= lt.saturating_add(self.lower_bound_ms)
                        && rt <= lt.saturating_add(self.upper_bound_ms)
                }
            },
        )?;
        let rows: Vec<(Option<u32>, Option<u32>)> = pairs
            .left
            .iter()
            .zip(&pairs.right)
            .map(|(&l, &r)| (Some(l), Some(r)))
            .collect();

        materialize_join_pairs(left, right, out_schema, &rows)
    }

    /// Join the new arrivals against the buffers and each other, and work out
    /// the buffers and watermark to keep. Reads `state`, changes nothing.
    fn execute_with_state(
        &self,
        new_left: &RecordBatch,
        new_right: &RecordBatch,
        state: &IntervalJoinState,
    ) -> SaciResult<(RecordBatch, IntervalCommit)> {
        let out_schema = self.output_schema(new_left.schema_ref(), new_right.schema_ref())?;
        let buf_left = state
            .left
            .clone()
            .unwrap_or_else(|| RecordBatch::new_empty(new_left.schema()));
        let buf_right = state
            .right
            .clone()
            .unwrap_or_else(|| RecordBatch::new_empty(new_right.schema()));

        let m1 = self.match_pair(new_left, &buf_right, &out_schema)?;
        let m2 = self.match_pair(new_left, new_right, &out_schema)?;
        let m3 = self.match_pair(&buf_left, new_right, &out_schema)?;
        let matched = concat_non_empty(&out_schema, &[m1, m2, m3])?;

        // Advance watermark from new arrivals on both streams.
        let mut watermark_ms = state.watermark_ms;
        if new_left.num_rows() > 0 {
            let l_idx = new_left
                .schema_ref()
                .index_of(&self.left_time_field)
                .map_err(|_| {
                    SaciError::field_not_found(self.left_component, &self.left_time_field)
                })?;
            for ts in to_ms_array(new_left.column(l_idx))?.iter().flatten() {
                watermark_ms = watermark_ms.max(ts);
            }
        }
        if new_right.num_rows() > 0 {
            let r_idx = new_right
                .schema_ref()
                .index_of(&self.right_time_field)
                .map_err(|_| {
                    SaciError::field_not_found(self.right_component, &self.right_time_field)
                })?;
            for ts in to_ms_array(new_right.column(r_idx))?.iter().flatten() {
                watermark_ms = watermark_ms.max(ts);
            }
        }

        let mut merged_left = concat_non_empty(&new_left.schema(), &[buf_left, new_left.clone()])?;
        let mut merged_right =
            concat_non_empty(&new_right.schema(), &[buf_right, new_right.clone()])?;

        if watermark_ms != i64::MIN {
            let cutoff = watermark_ms.saturating_sub(self.allowed_lateness_ms);
            let left_horizon = self.upper_bound_ms.max(0);
            let right_horizon = self.lower_bound_ms.min(0);
            if merged_left.num_rows() > 0 {
                let l_idx = merged_left
                    .schema_ref()
                    .index_of(&self.left_time_field)
                    .map_err(|_| {
                        SaciError::field_not_found(self.left_component, &self.left_time_field)
                    })?;
                let ts_arr = to_ms_array(merged_left.column(l_idx))?;
                let keep: arrow_array::BooleanArray = ts_arr
                    .iter()
                    .map(|v| v.is_some_and(|t| t.saturating_add(left_horizon) >= cutoff))
                    .collect();
                merged_left = arrow_select::filter::filter_record_batch(&merged_left, &keep)
                    .map_err(|e| SaciError::generic(format!("IntervalJoin left evict: {e}")))?;
            }
            if merged_right.num_rows() > 0 {
                let r_idx = merged_right
                    .schema_ref()
                    .index_of(&self.right_time_field)
                    .map_err(|_| {
                        SaciError::field_not_found(self.right_component, &self.right_time_field)
                    })?;
                let ts_arr = to_ms_array(merged_right.column(r_idx))?;
                let keep: arrow_array::BooleanArray = ts_arr
                    .iter()
                    .map(|v| v.is_some_and(|t| t.saturating_sub(right_horizon) >= cutoff))
                    .collect();
                merged_right = arrow_select::filter::filter_record_batch(&merged_right, &keep)
                    .map_err(|e| SaciError::generic(format!("IntervalJoin right evict: {e}")))?;
            }
        }

        if let Some(max_rows) = self.max_buffered_rows {
            if merged_left.num_rows() > max_rows {
                merged_left = merged_left.slice(merged_left.num_rows() - max_rows, max_rows);
            }
            if merged_right.num_rows() > max_rows {
                merged_right = merged_right.slice(merged_right.num_rows() - max_rows, max_rows);
            }
        }

        let commit = IntervalCommit {
            watermark_ms,
            left: (merged_left.num_rows() > 0).then_some(merged_left),
            right: (merged_right.num_rows() > 0).then_some(merged_right),
        };
        Ok((matched, commit))
    }

    fn run_impl(&self, data: &mut Dataset) -> SaciResult<()> {
        let new_left = data.batch_named(self.left_component)?.clone();
        let new_right = data.batch_named(self.right_component)?.clone();

        let out = if let Some(state_res) = data.get_resource_mut::<State<IntervalJoinState>>() {
            let row = row_mut(&mut state_res.rows, &self.state_id);
            let (out, commit) = self.execute_with_state(&new_left, &new_right, row)?;
            commit.apply(row);
            out
        } else {
            let mut guard = self
                .fallback_state
                .lock()
                .map_err(|_| SaciError::generic("IntervalJoinSystem fallback state poisoned"))?;
            let (out, commit) = self.execute_with_state(&new_left, &new_right, &guard)?;
            commit.apply(&mut guard);
            out
        };

        data.put_batch_named(self.target_component, out)
    }
}

/// What one interval-join pass leaves in its state, computed before any of it
/// is applied.
struct IntervalCommit {
    watermark_ms: i64,
    left: Option<RecordBatch>,
    right: Option<RecordBatch>,
}

impl IntervalCommit {
    fn apply(self, state: &mut IntervalJoinState) {
        state.watermark_ms = self.watermark_ms;
        state.left = self.left;
        state.right = self.right;
    }
}

#[async_trait]
impl System for IntervalJoinSystem {
    fn meta(&self) -> SystemMeta {
        SystemMeta::new("interval_join")
            .reads_all_named(self.left_component)
            .reads_all_named(self.right_component)
            .writes_all_named(self.target_component)
            .writes_resource::<State<IntervalJoinState>>()
    }

    async fn run(&self, data: &mut Dataset) -> Result<(), SaciError> {
        self.run_impl(data)
    }

    fn run_sync(&self, data: &mut Dataset) -> Option<Result<(), SaciError>> {
        Some(self.run_impl(data))
    }
}

/// Checkpointable dimension-table state for [`LookupJoinSystem`], one row per
/// operator instance.
///
/// The dimension stays in memory as an Arrow batch and is encoded as Arrow IPC
/// only when the state is serialized. Each system owns the row whose
/// `operator` equals its [`state_id`](LookupJoinSystem::state_id).
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(try_from = "LookupJoinWire")]
pub struct LookupJoinState {
    /// The state id of the system this row belongs to.
    pub operator: String,
    /// Current keyed dimension table.
    pub dimension: Option<RecordBatch>,
}

impl StateRow for LookupJoinState {
    fn operator(&self) -> &str {
        &self.operator
    }

    fn set_operator(&mut self, id: &str) {
        id.clone_into(&mut self.operator);
    }
}

/// The checkpoint form: the dimension as Arrow IPC bytes, empty for none.
#[derive(Serialize, Deserialize)]
struct LookupJoinWire {
    operator: String,
    #[serde(with = "serde_bytes")]
    dimension_ipc: Vec<u8>,
}

impl Serialize for LookupJoinState {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        LookupJoinWire {
            operator: self.operator.clone(),
            dimension_ipc: encode_buffer(self.dimension.as_ref())
                .map_err(serde::ser::Error::custom)?,
        }
        .serialize(serializer)
    }
}

impl TryFrom<LookupJoinWire> for LookupJoinState {
    type Error = String;

    fn try_from(wire: LookupJoinWire) -> Result<Self, String> {
        Ok(Self {
            operator: wire.operator,
            dimension: decode_buffer(&wire.dimension_ipc)?,
        })
    }
}

impl Component for LookupJoinState {
    fn name() -> &'static str {
        "LookupJoinState"
    }

    fn schema() -> Arc<Schema> {
        use serde_arrow::schema::{SchemaLike as _, TracingOptions};
        let sample = LookupJoinState {
            operator: "x".to_string(),
            dimension: None,
        };
        let fields =
            Vec::<arrow_schema::FieldRef>::from_samples(&[sample], TracingOptions::default())
                .expect("LookupJoinState schema traces from sample");
        Arc::new(Schema::new(fields))
    }
}

/// Stateful stream-table / dimension enrichment join.
///
/// Upserts incoming `dimension_component` batches by key into a checkpointed
/// dimension table ([`LookupJoinState`]) and joins each arriving
/// `fact_component` batch against that table using `Inner` or `Left` join
/// semantics.
///
/// Each system owns the state row named by its [`state_id`](Self::state_id),
/// `lookup_join:{fact}+{dimension}>{target}` by default; two lookup joins
/// sharing all three components need an explicit id.
#[derive(Debug)]
pub struct LookupJoinSystem {
    fact_component: &'static str,
    dimension_component: &'static str,
    target_component: &'static str,
    kind: JoinKind,
    keys: Vec<JoinKey>,
    right_prefix: String,
    /// The join of a fact batch against the dimension, built once.
    join: JoinSystem,
    /// Keeps the last row per key of the upserted dimension, built once.
    dedup: DeduplicateSystem,
    state_id: String,
    fallback_state: Mutex<LookupJoinState>,
}

impl Clone for LookupJoinSystem {
    fn clone(&self) -> Self {
        let guard = self
            .fallback_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Self {
            fact_component: self.fact_component,
            dimension_component: self.dimension_component,
            target_component: self.target_component,
            kind: self.kind,
            keys: self.keys.clone(),
            right_prefix: self.right_prefix.clone(),
            join: self.join.clone(),
            dedup: self.dedup.clone(),
            state_id: self.state_id.clone(),
            fallback_state: Mutex::new(guard.clone()),
        }
    }
}

impl LookupJoinSystem {
    /// Create a stateful dimension lookup join (`Inner` or `Left` only).
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when `keys` is empty or `kind` is
    /// neither [`JoinKind::Inner`] nor [`JoinKind::Left`].
    pub fn new(
        fact_component: &str,
        dimension_component: &str,
        target_component: &str,
        kind: JoinKind,
        keys: Vec<JoinKey>,
    ) -> SaciResult<Self> {
        if keys.is_empty() {
            return Err(SaciError::configuration(
                "LookupJoinSystem requires at least one JoinKey",
            ));
        }
        if !matches!(kind, JoinKind::Inner | JoinKind::Left) {
            return Err(SaciError::configuration(
                "LookupJoinSystem supports only JoinKind::Inner or JoinKind::Left",
            ));
        }
        let join = JoinSystem::new(
            fact_component,
            dimension_component,
            target_component,
            kind,
            keys.clone(),
        )?;
        let dim_key_fields: Vec<&str> = keys.iter().map(|k| k.right.as_str()).collect();
        let dedup = DeduplicateSystem::in_place(dimension_component, dim_key_fields)?
            .keep(KeepPolicy::Last)
            .stateful(false);
        Ok(Self {
            fact_component: intern_component_name(fact_component),
            dimension_component: intern_component_name(dimension_component),
            target_component: intern_component_name(target_component),
            kind,
            keys,
            right_prefix: "right_".to_string(),
            join,
            dedup,
            state_id: format!(
                "lookup_join:{fact_component}+{dimension_component}>{target_component}"
            ),
            fallback_state: Mutex::new(LookupJoinState::default()),
        })
    }

    /// Set collision prefix for dimension-side columns (default `"right_"`).
    pub fn right_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.right_prefix = prefix.into();
        self.join = self.join.right_prefix(self.right_prefix.clone());
        self
    }

    /// Name the [`LookupJoinState`] row this system owns, replacing the default
    /// `lookup_join:{fact}+{dimension}>{target}`.
    pub fn state_id(mut self, id: impl Into<String>) -> Self {
        self.state_id = id.into();
        self
    }

    /// Compute the output Arrow [`Schema`].
    pub fn output_schema(
        &self,
        fact_schema: &Schema,
        dim_schema: &Schema,
    ) -> SaciResult<Arc<Schema>> {
        self.join.output_schema(fact_schema, dim_schema)
    }

    /// Join `fact` against the dimension `state` holds upserted with `new_dim`.
    /// Returns the joined rows and the dimension to keep, `None` when
    /// `new_dim` has no rows and the state stays as it is. Reads `state`,
    /// changes nothing.
    fn execute_with_state(
        &self,
        fact: &RecordBatch,
        new_dim: &RecordBatch,
        state: &LookupJoinState,
    ) -> SaciResult<(RecordBatch, Option<RecordBatch>)> {
        if new_dim.num_rows() == 0 {
            let dim = state
                .dimension
                .clone()
                .unwrap_or_else(|| RecordBatch::new_empty(new_dim.schema()));
            return Ok((self.join.join_batches(fact, &dim)?, None));
        }
        let combined_dim = match &state.dimension {
            Some(prev) => concat_non_empty(&new_dim.schema(), &[prev.clone(), new_dim.clone()])?,
            None => new_dim.clone(),
        };
        let active_dim = self.dedup.deduplicate_batch_stateless(&combined_dim)?;
        let joined = self.join.join_batches(fact, &active_dim)?;
        Ok((joined, Some(active_dim)))
    }

    fn run_impl(&self, data: &mut Dataset) -> SaciResult<()> {
        let fact = data.batch_named(self.fact_component)?.clone();
        let new_dim = data.batch_named(self.dimension_component)?.clone();

        let out = if let Some(state_res) = data.get_resource_mut::<State<LookupJoinState>>() {
            let row = row_mut(&mut state_res.rows, &self.state_id);
            let (out, dimension) = self.execute_with_state(&fact, &new_dim, row)?;
            if dimension.is_some() {
                row.dimension = dimension;
            }
            out
        } else {
            let mut guard = self
                .fallback_state
                .lock()
                .map_err(|_| SaciError::generic("LookupJoinSystem fallback state poisoned"))?;
            let (out, dimension) = self.execute_with_state(&fact, &new_dim, &guard)?;
            if dimension.is_some() {
                guard.dimension = dimension;
            }
            out
        };

        data.put_batch_named(self.target_component, out)
    }
}

#[async_trait]
impl System for LookupJoinSystem {
    fn meta(&self) -> SystemMeta {
        SystemMeta::new("lookup_join")
            .reads_all_named(self.fact_component)
            .reads_all_named(self.dimension_component)
            .writes_all_named(self.target_component)
            .writes_resource::<State<LookupJoinState>>()
    }

    async fn run(&self, data: &mut Dataset) -> Result<(), SaciError> {
        self.run_impl(data)
    }

    fn run_sync(&self, data: &mut Dataset) -> Option<Result<(), SaciError>> {
        Some(self.run_impl(data))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Float64Array, Int64Array, StringArray};
    use arrow_schema::DataType;

    fn order_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("order_id", DataType::Int64, false),
            Field::new("cust_id", DataType::Int64, true),
            Field::new("ts", DataType::Int64, false),
            Field::new("amount", DataType::Float64, false),
        ]))
    }

    fn cust_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("tier", DataType::Utf8, false),
        ]))
    }

    #[tokio::test]
    async fn inner_left_full_semi_anti_joins() {
        let orders = RecordBatch::try_new(
            order_schema(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
                Arc::new(Int64Array::from(vec![Some(10), Some(20), None])) as ArrayRef,
                Arc::new(Int64Array::from(vec![100, 200, 300])) as ArrayRef,
                Arc::new(Float64Array::from(vec![5.0, 15.0, 25.0])) as ArrayRef,
            ],
        )
        .unwrap();
        let custs = RecordBatch::try_new(
            cust_schema(),
            vec![
                Arc::new(Int64Array::from(vec![10, 30])) as ArrayRef,
                Arc::new(Int64Array::from(vec![100, 100])) as ArrayRef,
                Arc::new(StringArray::from(vec!["gold", "silver"])) as ArrayRef,
            ],
        )
        .unwrap();

        let run_kind = |kind: JoinKind| {
            let sys = JoinSystem::new(
                "Order",
                "Customer",
                "Joined",
                kind,
                vec![JoinKey::new("cust_id", "id")],
            )
            .unwrap();
            sys.join_batches(&orders, &custs).unwrap()
        };

        assert_eq!(run_kind(JoinKind::Inner).num_rows(), 1);
        assert_eq!(run_kind(JoinKind::Left).num_rows(), 3);
        assert_eq!(run_kind(JoinKind::Right).num_rows(), 2);
        assert_eq!(run_kind(JoinKind::Full).num_rows(), 4);

        let semi = run_kind(JoinKind::Semi);
        assert_eq!(semi.num_rows(), 1);
        assert_eq!(
            semi.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
            &[1]
        );

        let anti = run_kind(JoinKind::Anti);
        assert_eq!(anti.num_rows(), 2);
        assert_eq!(
            anti.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
            &[2, 3]
        );
    }

    #[tokio::test]
    async fn interval_join_matches_across_batches_and_evicts_by_watermark() {
        let sys = IntervalJoinSystem::new(
            "Order",
            "Customer",
            "Matched",
            "ts",
            "ts",
            vec![JoinKey::new("cust_id", "id")],
            -50,
            100,
        )
        .unwrap();

        let mut ds = Dataset::new();
        ds.register_schema("Order", order_schema()).unwrap();
        ds.register_schema("Customer", cust_schema()).unwrap();

        // Batch 1: order arrives at ts=1000, no customer yet.
        let b1_o = RecordBatch::try_new(
            order_schema(),
            vec![
                Arc::new(Int64Array::from(vec![1])) as ArrayRef,
                Arc::new(Int64Array::from(vec![Some(10)])) as ArrayRef,
                Arc::new(Int64Array::from(vec![1000])) as ArrayRef,
                Arc::new(Float64Array::from(vec![50.0])) as ArrayRef,
            ],
        )
        .unwrap();
        let b1_c = RecordBatch::new_empty(cust_schema());
        ds.set_batch_named("Order", b1_o).unwrap();
        ds.set_batch_named("Customer", b1_c).unwrap();
        sys.run(&mut ds).await.unwrap();
        assert_eq!(ds.batch_named("Matched").unwrap().num_rows(), 0);

        // Batch 2: customer arrives at ts=1080 (within [950, 1100]!).
        let b2_o = RecordBatch::new_empty(order_schema());
        let b2_c = RecordBatch::try_new(
            cust_schema(),
            vec![
                Arc::new(Int64Array::from(vec![10])) as ArrayRef,
                Arc::new(Int64Array::from(vec![1080])) as ArrayRef,
                Arc::new(StringArray::from(vec!["vip"])) as ArrayRef,
            ],
        )
        .unwrap();
        ds.set_batch_named("Order", b2_o).unwrap();
        ds.set_batch_named("Customer", b2_c).unwrap();
        sys.run(&mut ds).await.unwrap();
        assert_eq!(ds.batch_named("Matched").unwrap().num_rows(), 1);
    }

    #[tokio::test]
    async fn lookup_join_upserts_dimension_and_enriches_facts() {
        let sys = LookupJoinSystem::new(
            "Order",
            "Customer",
            "Enriched",
            JoinKind::Left,
            vec![JoinKey::new("cust_id", "id")],
        )
        .unwrap();

        let mut ds = Dataset::new();
        ds.register_schema("Order", order_schema()).unwrap();
        ds.register_schema("Customer", cust_schema()).unwrap();

        // Batch 1: seed dimension table with cust 10 = "bronze".
        let dim1 = RecordBatch::try_new(
            cust_schema(),
            vec![
                Arc::new(Int64Array::from(vec![10])) as ArrayRef,
                Arc::new(Int64Array::from(vec![1])) as ArrayRef,
                Arc::new(StringArray::from(vec!["bronze"])) as ArrayRef,
            ],
        )
        .unwrap();
        ds.set_batch_named("Customer", dim1).unwrap();
        sys.run(&mut ds).await.unwrap();
        assert_eq!(ds.batch_named("Enriched").unwrap().num_rows(), 0);

        // Batch 2: upsert cust 10 = "platinum", and process order for cust 10 (no dim batch needed on later passes).
        let dim2 = RecordBatch::try_new(
            cust_schema(),
            vec![
                Arc::new(Int64Array::from(vec![10])) as ArrayRef,
                Arc::new(Int64Array::from(vec![2])) as ArrayRef,
                Arc::new(StringArray::from(vec!["platinum"])) as ArrayRef,
            ],
        )
        .unwrap();
        let fact2 = RecordBatch::try_new(
            order_schema(),
            vec![
                Arc::new(Int64Array::from(vec![99])) as ArrayRef,
                Arc::new(Int64Array::from(vec![Some(10)])) as ArrayRef,
                Arc::new(Int64Array::from(vec![500])) as ArrayRef,
                Arc::new(Float64Array::from(vec![99.5])) as ArrayRef,
            ],
        )
        .unwrap();
        ds.set_batch_named("Order", fact2).unwrap();
        ds.set_batch_named("Customer", dim2).unwrap();
        sys.run(&mut ds).await.unwrap();

        let out = ds.batch_named("Enriched").unwrap();
        assert_eq!(out.num_rows(), 1);
        let tier_idx = out.schema_ref().index_of("tier").unwrap();
        let tier = out
            .column(tier_idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(tier.value(0), "platinum");
    }

    #[test]
    fn join_coerces_compatible_numeric_and_timestamp_keys_and_rejects_incompatible() {
        use arrow_array::{TimestampMillisecondArray, TimestampSecondArray};
        use arrow_schema::TimeUnit;

        let l_schema = Arc::new(Schema::new(vec![
            Field::new("id32", DataType::Int32, false),
            Field::new("ts_sec", DataType::Timestamp(TimeUnit::Second, None), false),
        ]));
        let r_schema = Arc::new(Schema::new(vec![
            Field::new("id_f64", DataType::Float64, false),
            Field::new(
                "ts_ms",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("flag", DataType::Boolean, false),
        ]));

        let left = RecordBatch::try_new(
            l_schema.clone(),
            vec![
                Arc::new(arrow_array::Int32Array::from(vec![1, 2])) as ArrayRef,
                Arc::new(TimestampSecondArray::from(vec![10, 20])) as ArrayRef,
            ],
        )
        .unwrap();
        let right = RecordBatch::try_new(
            r_schema.clone(),
            vec![
                Arc::new(Float64Array::from(vec![1.0, 3.0])) as ArrayRef,
                Arc::new(TimestampMillisecondArray::from(vec![10_000, 30_000])) as ArrayRef,
                Arc::new(arrow_array::BooleanArray::from(vec![true, false])) as ArrayRef,
            ],
        )
        .unwrap();

        let sys = JoinSystem::new(
            "L",
            "R",
            "Out",
            JoinKind::Inner,
            vec![
                JoinKey::new("id32", "id_f64"),
                JoinKey::new("ts_sec", "ts_ms"),
            ],
        )
        .unwrap();
        let joined = sys.join_batches(&left, &right).unwrap();
        assert_eq!(joined.num_rows(), 1);
        assert_eq!(
            joined
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::Int32Array>()
                .unwrap()
                .values(),
            &[1]
        );

        let bad = JoinSystem::new(
            "L",
            "R",
            "Out",
            JoinKind::Inner,
            vec![JoinKey::new("id32", "flag")],
        )
        .unwrap();
        let err = bad.output_schema(&l_schema, &r_schema).unwrap_err();
        assert_eq!(err.category(), "configuration");
    }

    #[test]
    fn right_prefix_never_duplicates_names() {
        let left = Schema::new(vec![Field::new("x", DataType::Int64, false)]);
        let right = Schema::new(vec![
            Field::new("right_x", DataType::Int64, false),
            Field::new("x", DataType::Int64, false),
        ]);
        let out = build_joined_schema(&left, &right, JoinKind::Inner, "right_").unwrap();
        let names: Vec<&str> = out.fields().iter().map(|f| f.name().as_str()).collect();
        let unique: HashSet<&str> = names.iter().copied().collect();
        assert_eq!(
            unique.len(),
            names.len(),
            "duplicate output name in {names:?}"
        );
    }

    #[test]
    fn left_join_with_empty_right_and_list_column_nulls_right_side() {
        let item = Arc::new(Field::new("item", DataType::Int64, true));
        let l_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let r_schema = Arc::new(Schema::new(vec![
            Field::new("rid", DataType::Int64, false),
            Field::new("tags", DataType::List(item), true),
        ]));
        let left = RecordBatch::try_new(
            l_schema,
            vec![Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef],
        )
        .unwrap();
        let right = RecordBatch::new_empty(r_schema);
        let sys = JoinSystem::new(
            "L",
            "R",
            "Out",
            JoinKind::Left,
            vec![JoinKey::new("id", "rid")],
        )
        .unwrap();
        let out = sys.join_batches(&left, &right).unwrap();
        assert_eq!(out.num_rows(), 2);
        assert_eq!(out.column(1).null_count(), 2);
        assert_eq!(out.column(2).null_count(), 2);
    }

    #[test]
    fn timestamp_keys_500us_apart_do_not_match() {
        use arrow_array::TimestampMicrosecondArray;
        use arrow_schema::TimeUnit;

        let l_schema = Arc::new(Schema::new(vec![Field::new(
            "t",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        )]));
        let r_schema = Arc::new(Schema::new(vec![Field::new(
            "u",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        )]));
        let left = RecordBatch::try_new(
            l_schema,
            vec![Arc::new(TimestampMicrosecondArray::from(vec![1_000_000, 1_000_500])) as ArrayRef],
        )
        .unwrap();
        let right = RecordBatch::try_new(
            r_schema,
            vec![
                Arc::new(TimestampMicrosecondArray::from(vec![1_000_000]).with_timezone("UTC"))
                    as ArrayRef,
            ],
        )
        .unwrap();
        let sys = JoinSystem::new(
            "L",
            "R",
            "Out",
            JoinKind::Inner,
            vec![JoinKey::new("t", "u")],
        )
        .unwrap();
        assert_eq!(sys.join_batches(&left, &right).unwrap().num_rows(), 1);
    }

    #[cfg(feature = "engine")]
    #[tokio::test]
    async fn interval_join_positive_lower_bound_out_of_order_and_checkpoint_roundtrip() {
        use crate::pipeline::Pipeline;
        use crate::runtime::PipelineRuntime;

        let l_schema = Arc::new(Schema::new(vec![
            Field::new("oid", DataType::Int64, false),
            Field::new("ts", DataType::Int64, false),
        ]));
        let r_schema = Arc::new(Schema::new(vec![
            Field::new("oid", DataType::Int64, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("tag", DataType::Utf8, false),
        ]));

        let build_pipeline = || {
            let ij = IntervalJoinSystem::new(
                "Order",
                "Payment",
                "Joined",
                "ts",
                "ts",
                vec![JoinKey::new("oid", "oid")],
                10,
                100,
            )
            .unwrap()
            .max_buffered_rows(2);
            Pipeline::new("ij_ckpt")
                .state::<IntervalJoinState>()
                .system(ij)
        };

        let out_schema =
            build_joined_schema(&l_schema, &r_schema, JoinKind::Inner, "right_").unwrap();

        // Pass 1 on pipeline1: out-of-order right row at ts=1050 arrives first (positive lower_bound_ms=10).
        let p1 = build_pipeline();
        let mut ds1 = Dataset::new();
        ds1.register_schema("Order", l_schema.clone()).unwrap();
        ds1.register_schema("Payment", r_schema.clone()).unwrap();
        ds1.register_schema("Joined", out_schema.clone()).unwrap();
        ds1.set_batch_named("Order", RecordBatch::new_empty(l_schema.clone()))
            .unwrap();
        ds1.set_batch_named(
            "Payment",
            RecordBatch::try_new(
                r_schema.clone(),
                vec![
                    Arc::new(Int64Array::from(vec![7])) as ArrayRef,
                    Arc::new(Int64Array::from(vec![1050])) as ArrayRef,
                    Arc::new(StringArray::from(vec!["ok"])) as ArrayRef,
                ],
            )
            .unwrap(),
        )
        .unwrap();
        let out1 = p1.run_batch(&mut ds1, None).await.unwrap();
        assert_eq!(ds1.batch_named("Joined").unwrap().num_rows(), 0);
        let blob1 = out1.state.expect("checkpoint blob must be emitted");

        // Pass 2 on a brand-new pipeline2 seeded only via serialized `blob1`:
        let p2 = build_pipeline();
        let mut ds2 = Dataset::new();
        ds2.register_schema("Order", l_schema).unwrap();
        ds2.register_schema("Payment", r_schema.clone()).unwrap();
        ds2.register_schema("Joined", out_schema).unwrap();
        ds2.set_batch_named(
            "Order",
            RecordBatch::try_new(
                ds2.schemas().get("Order").unwrap(),
                vec![
                    Arc::new(Int64Array::from(vec![7])) as ArrayRef,
                    Arc::new(Int64Array::from(vec![1040])) as ArrayRef,
                ],
            )
            .unwrap(),
        )
        .unwrap();
        ds2.set_batch_named("Payment", RecordBatch::new_empty(r_schema))
            .unwrap();
        let _out2 = p2.run_batch(&mut ds2, Some(&blob1)).await.unwrap();
        let joined = ds2.batch_named("Joined").unwrap();
        assert_eq!(joined.num_rows(), 1);
    }

    #[cfg(feature = "engine")]
    #[tokio::test]
    async fn lookup_join_checkpoint_roundtrip_across_fresh_pipelines() {
        use crate::pipeline::Pipeline;
        use crate::runtime::PipelineRuntime;

        let build_pipeline = || {
            let lj = LookupJoinSystem::new(
                "Order",
                "Customer",
                "Enriched",
                JoinKind::Inner,
                vec![JoinKey::new("cust_id", "id")],
            )
            .unwrap();
            Pipeline::new("lj_ckpt")
                .state::<LookupJoinState>()
                .system(lj)
        };

        let out_schema =
            build_joined_schema(&order_schema(), &cust_schema(), JoinKind::Inner, "right_")
                .unwrap();

        let p1 = build_pipeline();
        let mut ds1 = Dataset::new();
        ds1.register_schema("Order", order_schema()).unwrap();
        ds1.register_schema("Customer", cust_schema()).unwrap();
        ds1.register_schema("Enriched", out_schema.clone()).unwrap();
        ds1.set_batch_named("Order", RecordBatch::new_empty(order_schema()))
            .unwrap();
        ds1.set_batch_named(
            "Customer",
            RecordBatch::try_new(
                cust_schema(),
                vec![
                    Arc::new(Int64Array::from(vec![10])) as ArrayRef,
                    Arc::new(Int64Array::from(vec![1])) as ArrayRef,
                    Arc::new(StringArray::from(vec!["vip"])) as ArrayRef,
                ],
            )
            .unwrap(),
        )
        .unwrap();
        let out1 = p1.run_batch(&mut ds1, None).await.unwrap();
        let blob1 = out1.state.expect("dimension checkpoint bytes");

        // Fresh Pipeline 2 with empty dimension batch matches via restored checkpoint blob.
        let p2 = build_pipeline();
        let mut ds2 = Dataset::new();
        ds2.register_schema("Order", order_schema()).unwrap();
        ds2.register_schema("Customer", cust_schema()).unwrap();
        ds2.register_schema("Enriched", out_schema).unwrap();
        ds2.set_batch_named(
            "Order",
            RecordBatch::try_new(
                order_schema(),
                vec![
                    Arc::new(Int64Array::from(vec![55])) as ArrayRef,
                    Arc::new(Int64Array::from(vec![Some(10)])) as ArrayRef,
                    Arc::new(Int64Array::from(vec![200])) as ArrayRef,
                    Arc::new(Float64Array::from(vec![19.5])) as ArrayRef,
                ],
            )
            .unwrap(),
        )
        .unwrap();
        ds2.set_batch_named("Customer", RecordBatch::new_empty(cust_schema()))
            .unwrap();
        let _ = p2.run_batch(&mut ds2, Some(&blob1)).await.unwrap();
        let enriched = ds2.batch_named("Enriched").unwrap();
        assert_eq!(enriched.num_rows(), 1);
        let tier_idx = enriched.schema_ref().index_of("tier").unwrap();
        assert_eq!(
            enriched
                .column(tier_idx)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "vip"
        );
    }

    fn order_row(order_id: i64, cust: i64, ts: i64) -> RecordBatch {
        RecordBatch::try_new(
            order_schema(),
            vec![
                Arc::new(Int64Array::from(vec![order_id])) as ArrayRef,
                Arc::new(Int64Array::from(vec![Some(cust)])) as ArrayRef,
                Arc::new(Int64Array::from(vec![ts])) as ArrayRef,
                Arc::new(Float64Array::from(vec![1.0])) as ArrayRef,
            ],
        )
        .unwrap()
    }

    fn customer_row(id: i64, ts: i64, tier: &str) -> RecordBatch {
        RecordBatch::try_new(
            cust_schema(),
            vec![
                Arc::new(Int64Array::from(vec![id])) as ArrayRef,
                Arc::new(Int64Array::from(vec![ts])) as ArrayRef,
                Arc::new(StringArray::from(vec![tier])) as ArrayRef,
            ],
        )
        .unwrap()
    }

    #[test]
    fn interval_and_lookup_state_roundtrip_through_record_batch() {
        let interval = IntervalJoinState {
            operator: "interval_join:a".to_string(),
            watermark_ms: 1234,
            left: Some(order_row(1, 10, 1000)),
            right: Some(customer_row(10, 1000, "gold")),
        };
        let cold = IntervalJoinState {
            operator: "interval_join:b".to_string(),
            ..IntervalJoinState::default()
        };
        let batch = IntervalJoinState::to_record_batch(&[interval.clone(), cold.clone()]).unwrap();
        assert_eq!(
            IntervalJoinState::from_record_batch(&batch).unwrap(),
            [interval, cold]
        );

        let lookup = LookupJoinState {
            operator: "lookup_join:a".to_string(),
            dimension: Some(customer_row(10, 1000, "gold")),
        };
        let none = LookupJoinState {
            operator: "lookup_join:b".to_string(),
            dimension: None,
        };
        let batch = LookupJoinState::to_record_batch(&[lookup.clone(), none.clone()]).unwrap();
        assert_eq!(
            LookupJoinState::from_record_batch(&batch).unwrap(),
            [lookup, none]
        );
    }

    #[test]
    fn lookup_fact_only_batch_leaves_dimension_untouched() {
        let sys = LookupJoinSystem::new(
            "Order",
            "Customer",
            "Enriched",
            JoinKind::Inner,
            vec![JoinKey::new("cust_id", "id")],
        )
        .unwrap();
        let mut ds = Dataset::new();
        ds.register_schema("Order", order_schema()).unwrap();
        ds.register_schema("Customer", cust_schema()).unwrap();
        ds.register_schema(
            "Enriched",
            build_joined_schema(&order_schema(), &cust_schema(), JoinKind::Inner, "right_")
                .unwrap(),
        )
        .unwrap();
        ds.insert_resource(State::<LookupJoinState>::new(Vec::new()));
        let dimension_of = |ds: &Dataset| {
            ds.get_resource::<State<LookupJoinState>>()
                .unwrap()
                .rows
                .iter()
                .find(|row| row.operator == "lookup_join:Order+Customer>Enriched")
                .and_then(|row| row.dimension.clone())
        };

        ds.set_batch_named("Order", RecordBatch::new_empty(order_schema()))
            .unwrap();
        ds.set_batch_named("Customer", customer_row(10, 1, "gold"))
            .unwrap();
        sys.run_sync(&mut ds).unwrap().unwrap();
        let loaded = dimension_of(&ds).expect("the dimension batch is kept");

        // A batch with facts and no new dimension rows joins against the kept
        // dimension and does not touch it.
        ds.set_batch_named("Order", order_row(7, 10, 5)).unwrap();
        ds.set_batch_named("Customer", RecordBatch::new_empty(cust_schema()))
            .unwrap();
        sys.run_sync(&mut ds).unwrap().unwrap();
        assert_eq!(ds.batch_named("Enriched").unwrap().num_rows(), 1);
        assert_eq!(dimension_of(&ds), Some(loaded));
    }

    #[test]
    fn failed_interval_join_run_leaves_state_unchanged() {
        let sys = IntervalJoinSystem::new(
            "Order",
            "Customer",
            "Matched",
            "ts",
            "ts",
            vec![JoinKey::new("cust_id", "id")],
            -50,
            100,
        )
        .unwrap();
        let mut ds = Dataset::new();
        ds.register_schema("Order", order_schema()).unwrap();
        ds.register_schema("Customer", cust_schema()).unwrap();
        ds.insert_resource(State::<IntervalJoinState>::new(Vec::new()));
        ds.set_batch_named("Order", order_row(1, 10, 1000)).unwrap();
        ds.set_batch_named("Customer", RecordBatch::new_empty(cust_schema()))
            .unwrap();
        sys.run_sync(&mut ds).unwrap().unwrap();
        let before = ds
            .get_resource::<State<IntervalJoinState>>()
            .unwrap()
            .rows
            .clone();
        assert_eq!(before.len(), 1);
        assert_eq!(before[0].watermark_ms, 1000);

        // The same state against inputs whose time column is not a time: the
        // run fails and the state keeps its watermark and buffers.
        let bad_order_schema = Arc::new(Schema::new(vec![
            Field::new("order_id", DataType::Int64, false),
            Field::new("cust_id", DataType::Int64, true),
            Field::new("ts", DataType::Utf8, false),
            Field::new("amount", DataType::Float64, false),
        ]));
        let bad_order = RecordBatch::try_new(
            bad_order_schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![2])) as ArrayRef,
                Arc::new(Int64Array::from(vec![Some(10)])) as ArrayRef,
                Arc::new(StringArray::from(vec!["not a time"])) as ArrayRef,
                Arc::new(Float64Array::from(vec![1.0])) as ArrayRef,
            ],
        )
        .unwrap();
        let mut failing = Dataset::new();
        failing.register_schema("Order", bad_order_schema).unwrap();
        failing.register_schema("Customer", cust_schema()).unwrap();
        failing.insert_resource(State::new(before.clone()));
        failing.set_batch_named("Order", bad_order).unwrap();
        failing
            .set_batch_named("Customer", customer_row(10, 1000, "gold"))
            .unwrap();
        assert!(sys.run_sync(&mut failing).unwrap().is_err());
        assert_eq!(
            failing
                .get_resource::<State<IntervalJoinState>>()
                .unwrap()
                .rows,
            before
        );
    }
    fn interval_sys() -> IntervalJoinSystem {
        IntervalJoinSystem::new(
            "Order",
            "Customer",
            "Matched",
            "ts",
            "ts",
            vec![JoinKey::new("cust_id", "id")],
            0,
            100,
        )
        .unwrap()
    }

    fn interval_ds() -> Dataset {
        let mut ds = Dataset::new();
        ds.register_schema("Order", order_schema()).unwrap();
        ds.register_schema("Customer", cust_schema()).unwrap();
        ds.insert_resource(State::<IntervalJoinState>::new(Vec::new()));
        ds
    }

    fn interval_state(ds: &Dataset) -> IntervalJoinState {
        ds.get_resource::<State<IntervalJoinState>>().unwrap().rows[0].clone()
    }

    #[test]
    fn interval_join_evicts_a_left_row_the_watermark_passed() {
        let sys = interval_sys();
        let mut ds = interval_ds();
        ds.set_batch_named("Order", order_row(1, 10, 1000)).unwrap();
        ds.set_batch_named("Customer", RecordBatch::new_empty(cust_schema()))
            .unwrap();
        sys.run_sync(&mut ds).unwrap().unwrap();
        assert!(interval_state(&ds).left.is_some());
        ds.set_batch_named("Order", RecordBatch::new_empty(order_schema()))
            .unwrap();
        ds.set_batch_named("Customer", customer_row(10, 5000, "gold"))
            .unwrap();
        sys.run_sync(&mut ds).unwrap().unwrap();
        let state = interval_state(&ds);
        assert_eq!(state.watermark_ms, 5000);
        assert!(state.left.is_none(), "{:?}", state.left);
    }

    #[test]
    fn interval_join_max_buffered_rows_keeps_the_newest() {
        let sys = interval_sys().max_buffered_rows(2);
        let mut ds = interval_ds();
        ds.set_batch_named("Customer", RecordBatch::new_empty(cust_schema()))
            .unwrap();
        for (id, ts) in [(1, 1000), (2, 1001), (3, 1002)] {
            ds.set_batch_named("Order", order_row(id, 10, ts)).unwrap();
            ds.set_batch_named("Customer", RecordBatch::new_empty(cust_schema()))
                .unwrap();
            sys.run_sync(&mut ds).unwrap().unwrap();
        }
        let left = interval_state(&ds).left.expect("left rows buffered");
        let ids = left
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids.values(), &[2, 3]);
    }

    #[test]
    fn an_empty_right_prefix_with_a_colliding_name_is_refused() {
        let left = Schema::new(vec![Field::new("x", DataType::Int64, false)]);
        let right = Schema::new(vec![Field::new("x", DataType::Int64, false)]);
        let err = build_joined_schema(&left, &right, JoinKind::Inner, "").unwrap_err();
        assert_eq!(err.category(), "configuration");
    }

    #[test]
    fn a_dictionary_text_key_joins_a_plain_text_key() {
        let dict_type = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        let l_schema = Arc::new(Schema::new(vec![Field::new("k", dict_type, false)]));
        let r_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, false)]));
        let dict: arrow_array::DictionaryArray<arrow_array::types::Int32Type> =
            vec!["a", "b"].into_iter().collect();
        let left = RecordBatch::try_new(l_schema, vec![Arc::new(dict) as ArrayRef]).unwrap();
        let right = RecordBatch::try_new(
            r_schema,
            vec![Arc::new(StringArray::from(vec!["a"])) as ArrayRef],
        )
        .unwrap();
        let sys =
            JoinSystem::new("L", "R", "Out", JoinKind::Inner, vec![JoinKey::same("k")]).unwrap();
        assert_eq!(sys.join_batches(&left, &right).unwrap().num_rows(), 1);
    }
}

#[cfg(test)]
mod pairs_tests {
    use super::*;
    use arrow_array::Int64Array;

    #[test]
    fn matching_pairs_skip_null_keys_and_keep_left_order() {
        let batch = |name: &str, v: Vec<Option<i64>>| {
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![arrow_schema::Field::new(
                    name,
                    DataType::Int64,
                    true,
                )])),
                vec![Arc::new(Int64Array::from(v)) as ArrayRef],
            )
            .unwrap()
        };
        let left = batch("k", vec![Some(1), None, Some(1)]);
        let right = batch("k", vec![Some(1), Some(1), None]);
        let join =
            JoinSystem::new("l", "r", "o", JoinKind::Inner, vec![JoinKey::new("k", "k")]).unwrap();
        let pairs = join.matching_pairs(&left, &right).unwrap();
        assert_eq!(pairs.left, [0, 0, 2, 2]);
        assert_eq!(pairs.right, [0, 1, 0, 1]);
    }
}
