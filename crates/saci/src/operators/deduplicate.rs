//! Stream deduplication operator (`DeduplicateSystem`) with optional
//! cross-batch state, event-time TTL expiration, and bounded key capacity.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch};
use arrow_schema::Schema;
use arrow_select::filter::filter_record_batch;
use async_trait::async_trait;
use fnv::FnvHashMap;
use serde::{Deserialize, Serialize};

use crate::component::Component;
use crate::dataset::{Dataset, intern_component_name};
use crate::error::{SaciError, SaciResult};
use crate::sdk::State;
use crate::system::{System, SystemMeta};

use super::hash::intern_row_keys;
use super::state::{StateRow, row_mut};
use super::time::to_ms_array;

/// Which duplicate row to retain when multiple rows share a key within one
/// batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum KeepPolicy {
    /// Retain the earliest occurrence (`first`).
    #[default]
    First,
    /// Retain the latest occurrence (`last`, within the current batch).
    Last,
}

/// The keys a deduplicator has seen, with the structures that make each way of
/// forgetting one cost `O(log n)`: by key for lookup, by insertion order for
/// capacity, by timestamp for the TTL.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct SeenKeys {
    by_key: FnvHashMap<Arc<str>, u64>,
    /// Insertion sequence to `(key, timestamp)`, oldest first.
    order: BTreeMap<u64, (Arc<str>, i64)>,
    /// `(timestamp, sequence)`, so the expired entries are a prefix.
    by_ts: BTreeSet<(i64, u64)>,
    next_seq: u64,
}

impl SeenKeys {
    fn len(&self) -> usize {
        self.order.len()
    }

    fn ts_of(&self, key: &str) -> Option<i64> {
        self.by_key.get(key).map(|seq| self.order[seq].1)
    }

    /// Remember `key` at `ts`, newest in the insertion order. The key must not
    /// be present.
    fn insert(&mut self, key: &str, ts: i64) {
        let key: Arc<str> = Arc::from(key);
        let seq = self.next_seq;
        self.next_seq += 1;
        self.by_ts.insert((ts, seq));
        self.order.insert(seq, (Arc::clone(&key), ts));
        self.by_key.insert(key, seq);
    }

    /// Move the timestamp of a present `key` forward to `ts`.
    fn bump(&mut self, key: &str, ts: i64) {
        let Some(&seq) = self.by_key.get(key) else {
            return;
        };
        if let Some(entry) = self.order.get_mut(&seq)
            && ts > entry.1
        {
            self.by_ts.remove(&(entry.1, seq));
            entry.1 = ts;
            self.by_ts.insert((ts, seq));
        }
    }

    /// Forget every key last seen before `cutoff`.
    fn expire_before(&mut self, cutoff: i64) {
        while let Some(&(ts, seq)) = self.by_ts.first() {
            if ts >= cutoff {
                break;
            }
            self.by_ts.pop_first();
            if let Some((key, _)) = self.order.remove(&seq) {
                self.by_key.remove(&key);
            }
        }
    }

    /// Forget the key inserted longest ago.
    fn pop_oldest(&mut self) {
        if let Some((seq, (key, ts))) = self.order.pop_first() {
            self.by_ts.remove(&(ts, seq));
            self.by_key.remove(&key);
        }
    }
}

/// Checkpointable cross-batch state for [`DeduplicateSystem`], one row per
/// operator instance.
///
/// Declare `.live_state::<DeduplicateState>()` on a [`Pipeline`](crate::Pipeline)
/// to keep the seen keys in memory across batches inside a host, or
/// `.state::<DeduplicateState>()` to persist them across WASM/plugin/service
/// batch boundaries. Each system owns the row whose `operator` equals its
/// [`state_id`](DeduplicateSystem::state_id).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(try_from = "DeduplicateWire")]
pub struct DeduplicateState {
    /// The state id of the system this row belongs to.
    pub operator: String,
    /// Monotonic event-time watermark observed across batches (`i64::MIN` when unset).
    pub watermark_ms: i64,
    seen: SeenKeys,
}

impl Default for DeduplicateState {
    fn default() -> Self {
        Self {
            operator: String::new(),
            watermark_ms: i64::MIN,
            seen: SeenKeys::default(),
        }
    }
}

impl DeduplicateState {
    /// Number of keys currently remembered.
    #[must_use]
    pub fn len(&self) -> usize {
        self.seen.len()
    }

    /// `true` when no key is remembered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.seen.len() == 0
    }
}

impl StateRow for DeduplicateState {
    fn operator(&self) -> &str {
        &self.operator
    }

    fn set_operator(&mut self, id: &str) {
        id.clone_into(&mut self.operator);
    }
}

/// The checkpoint form: keys and their timestamps in insertion order.
#[derive(Serialize)]
struct DeduplicateWireRef<'a> {
    operator: &'a str,
    watermark_ms: i64,
    keys: Vec<&'a str>,
    timestamps_ms: Vec<i64>,
}

#[derive(Deserialize)]
struct DeduplicateWire {
    operator: String,
    watermark_ms: i64,
    keys: Vec<String>,
    timestamps_ms: Vec<i64>,
}

impl Serialize for DeduplicateState {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let (keys, timestamps_ms) = self
            .seen
            .order
            .values()
            .map(|(key, ts)| (&**key, *ts))
            .unzip();
        DeduplicateWireRef {
            operator: &self.operator,
            watermark_ms: self.watermark_ms,
            keys,
            timestamps_ms,
        }
        .serialize(serializer)
    }
}

impl TryFrom<DeduplicateWire> for DeduplicateState {
    type Error = String;

    fn try_from(wire: DeduplicateWire) -> Result<Self, String> {
        if wire.keys.len() != wire.timestamps_ms.len() {
            return Err(format!(
                "DeduplicateState: {} keys but {} timestamps",
                wire.keys.len(),
                wire.timestamps_ms.len()
            ));
        }
        let mut seen = SeenKeys::default();
        for (key, ts) in wire.keys.iter().zip(wire.timestamps_ms) {
            if seen.by_key.contains_key(key.as_str()) {
                return Err(format!("DeduplicateState: key {key:?} appears twice"));
            }
            seen.insert(key, ts);
        }
        Ok(Self {
            operator: wire.operator,
            watermark_ms: wire.watermark_ms,
            seen,
        })
    }
}

impl Component for DeduplicateState {
    fn name() -> &'static str {
        "DeduplicateState"
    }

    fn schema() -> Arc<Schema> {
        use serde_arrow::schema::{SchemaLike as _, TracingOptions};
        let mut sample = DeduplicateState {
            operator: "x".to_string(),
            watermark_ms: 0,
            ..Self::default()
        };
        sample.seen.insert("k", 0);
        let fields =
            Vec::<arrow_schema::FieldRef>::from_samples(&[sample], TracingOptions::default())
                .expect("DeduplicateState schema traces from sample");
        Arc::new(Schema::new(fields))
    }
}

/// Removes duplicate rows by `key_fields` from `source_component`, writing
/// deduplicated rows to `target_component`.
///
/// Supports both in-batch stateless deduplication (`stateful(false)`) and
/// cross-batch stateful deduplication (`stateful(true)`, default) with optional
/// event-time TTL (`ttl_ms`) and bounded capacity (`max_keys`).
///
/// Two deduplicators in one pipeline keep separate keys: each owns the
/// [`DeduplicateState`] row named by its [`state_id`](Self::state_id), which
/// defaults to `deduplicate:{source}>{target}:{key fields}`. Two systems that
/// share all of those need an explicit id.
#[derive(Debug)]
pub struct DeduplicateSystem {
    source_component: &'static str,
    target_component: &'static str,
    key_fields: Vec<String>,
    keep: KeepPolicy,
    time_field: Option<String>,
    ttl_ms: Option<i64>,
    max_keys: usize,
    stateful: bool,
    state_id: String,
    fallback_state: Mutex<DeduplicateState>,
}

impl Clone for DeduplicateSystem {
    fn clone(&self) -> Self {
        let guard = self
            .fallback_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Self {
            source_component: self.source_component,
            target_component: self.target_component,
            key_fields: self.key_fields.clone(),
            keep: self.keep,
            time_field: self.time_field.clone(),
            ttl_ms: self.ttl_ms,
            max_keys: self.max_keys,
            stateful: self.stateful,
            state_id: self.state_id.clone(),
            fallback_state: Mutex::new(guard.clone()),
        }
    }
}

impl DeduplicateSystem {
    /// Create a stateful deduplication operator reading `source_component` and
    /// writing deduplicated rows to `target_component`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when `key_fields` is empty.
    pub fn new<I, S>(
        source_component: &str,
        target_component: &str,
        key_fields: I,
    ) -> SaciResult<Self>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let key_fields: Vec<String> = key_fields
            .into_iter()
            .map(|s| s.as_ref().to_string())
            .collect();
        if key_fields.is_empty() {
            return Err(SaciError::configuration(
                "DeduplicateSystem requires at least one key field",
            ));
        }
        let state_id = format!(
            "deduplicate:{source_component}>{target_component}:{}",
            key_fields.join(",")
        );
        Ok(Self {
            source_component: intern_component_name(source_component),
            target_component: intern_component_name(target_component),
            key_fields,
            keep: KeepPolicy::First,
            time_field: None,
            ttl_ms: None,
            max_keys: 100_000,
            stateful: true,
            state_id,
            fallback_state: Mutex::new(DeduplicateState::default()),
        })
    }

    /// Deduplicate `component` in place.
    ///
    /// # Errors
    ///
    /// Same as [`Self::new`].
    pub fn in_place<I, S>(component: &str, key_fields: I) -> SaciResult<Self>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        Self::new(component, component, key_fields)
    }

    /// Set which duplicate within a batch to keep (`First` or `Last`).
    pub fn keep(mut self, keep: KeepPolicy) -> Self {
        self.keep = keep;
        self
    }

    /// Specify the event-time column used for TTL eviction (`ttl_ms`).
    pub fn time_field(mut self, field: impl Into<String>) -> Self {
        self.time_field = Some(field.into());
        self
    }

    /// Expire seen keys older than `watermark_ms - ttl_ms`. Needs
    /// [`time_field`](Self::time_field): without it the watermark never
    /// advances and no key expires.
    pub fn ttl_ms(mut self, ttl_ms: i64) -> Self {
        self.ttl_ms = Some(ttl_ms.max(0));
        self
    }

    /// Cap the number of retained seen keys across batches (default `100_000`).
    pub fn max_keys(mut self, max_keys: usize) -> Self {
        self.max_keys = max_keys.max(1);
        self
    }

    /// Toggle cross-batch stateful deduplication (default `true`).
    pub fn stateful(mut self, stateful: bool) -> Self {
        self.stateful = stateful;
        self
    }

    /// Name the [`DeduplicateState`] row this system owns, replacing the
    /// default `deduplicate:{source}>{target}:{key fields}`.
    pub fn state_id(mut self, id: impl Into<String>) -> Self {
        self.state_id = id.into();
        self
    }

    /// Deduplicate a single `batch` without cross-batch state (`DISTINCT`).
    pub fn deduplicate_batch_stateless(&self, batch: &RecordBatch) -> SaciResult<RecordBatch> {
        self.deduplicate_batch(batch, None)
    }

    /// Deduplicate `batch`, against and then into `state` when given.
    ///
    /// Everything that can fail runs first: the state is changed only once the
    /// output batch exists, so an error leaves it as it was.
    fn deduplicate_batch(
        &self,
        batch: &RecordBatch,
        state: Option<&mut DeduplicateState>,
    ) -> SaciResult<RecordBatch> {
        let n = batch.num_rows();
        if n == 0 {
            return Ok(RecordBatch::new_empty(batch.schema()));
        }

        let key_cols: SaciResult<Vec<&ArrayRef>> = self
            .key_fields
            .iter()
            .map(|k| {
                let idx = batch
                    .schema_ref()
                    .index_of(k)
                    .map_err(|_| SaciError::field_not_found(self.source_component, k))?;
                Ok(batch.column(idx))
            })
            .collect();
        let row_keys = intern_row_keys(&key_cols?, None)?;
        let ids = &row_keys.ids;
        let n_keys = row_keys.keys.len();

        let Some(state) = state else {
            let mask = self.stateless_mask(ids, n_keys);
            return filter_record_batch(batch, &mask)
                .map_err(|e| SaciError::generic(format!("DeduplicateSystem filter error: {e}")));
        };

        let row_ts: Vec<Option<i64>> = if let Some(tf) = &self.time_field {
            let idx = batch
                .schema_ref()
                .index_of(tf)
                .map_err(|_| SaciError::field_not_found(self.source_component, tf))?;
            let ms = to_ms_array(batch.column(idx))?;
            (0..n)
                .map(|i| ms.is_valid(i).then(|| ms.value(i)))
                .collect()
        } else {
            vec![None; n]
        };

        // Read phase. A remembered key counts as present only while its
        // timestamp is inside the TTL measured from the incoming watermark.
        let cutoff_pre = match self.ttl_ms {
            Some(ttl) if state.watermark_ms != i64::MIN => {
                Some(state.watermark_ms.saturating_sub(ttl))
            }
            _ => None,
        };
        let stored: Vec<Option<i64>> = row_keys
            .keys
            .iter()
            .map(|key| {
                state
                    .seen
                    .ts_of(key)
                    .filter(|&ts| cutoff_pre.is_none_or(|cutoff| ts >= cutoff))
            })
            .collect();

        let mut keep_mask = vec![false; n];
        // Per key: the newest row timestamp past a present key's own, and the
        // row a new key is kept at (first or last of its rows).
        let mut bump = vec![i64::MIN; n_keys];
        let mut kept_row = vec![u32::MAX; n_keys];
        // A new key remembers the newest timestamp among all its rows, not only
        // the kept row's, so a later duplicate inside the TTL is still caught.
        let mut new_max: Vec<Option<i64>> = vec![None; n_keys];
        for (row, &id) in ids.iter().enumerate() {
            let id = id as usize;
            if let Some(old) = stored[id] {
                if let Some(ts) = row_ts[row]
                    && ts > old
                    && ts > bump[id]
                {
                    bump[id] = ts;
                }
            } else {
                if let Some(ts) = row_ts[row] {
                    new_max[id] = Some(new_max[id].map_or(ts, |m| m.max(ts)));
                }
                if self.keep == KeepPolicy::Last || kept_row[id] == u32::MAX {
                    kept_row[id] = row as u32;
                }
            }
        }
        for &row in &kept_row {
            if row != u32::MAX {
                keep_mask[row as usize] = true;
            }
        }

        let mut watermark = state.watermark_ms;
        if self.time_field.is_some() {
            for ts in row_ts.iter().flatten() {
                watermark = watermark.max(*ts);
            }
        }
        let fresh: Vec<(u32, Option<i64>)> = (0..n)
            .filter(|&row| keep_mask[row])
            .map(|row| (ids[row], new_max[ids[row] as usize]))
            .collect();

        let out = filter_record_batch(batch, &BooleanArray::from(keep_mask))
            .map_err(|e| SaciError::generic(format!("DeduplicateSystem filter error: {e}")))?;

        // Commit phase, nothing below can fail.
        if let Some(cutoff) = cutoff_pre {
            state.seen.expire_before(cutoff);
        }
        for (id, &ts) in bump.iter().enumerate() {
            if ts != i64::MIN {
                state.seen.bump(&row_keys.keys[id], ts);
            }
        }
        state.watermark_ms = watermark;
        let fallback_ts = if watermark == i64::MIN { 0 } else { watermark };
        for (id, ts) in fresh {
            state
                .seen
                .insert(&row_keys.keys[id as usize], ts.unwrap_or(fallback_ts));
        }
        if self.time_field.is_some()
            && let Some(ttl) = self.ttl_ms
            && watermark != i64::MIN
        {
            state.seen.expire_before(watermark.saturating_sub(ttl));
        }
        while state.seen.len() > self.max_keys {
            state.seen.pop_oldest();
        }

        Ok(out)
    }

    /// The rows a stateless pass keeps: the first (or last) row of each key.
    fn stateless_mask(&self, ids: &[u32], n_keys: usize) -> BooleanArray {
        let mut mask = vec![false; ids.len()];
        let mut done = vec![false; n_keys];
        let mut visit = |row: usize| {
            if !std::mem::replace(&mut done[ids[row] as usize], true) {
                mask[row] = true;
            }
        };
        match self.keep {
            KeepPolicy::First => (0..ids.len()).for_each(&mut visit),
            KeepPolicy::Last => (0..ids.len()).rev().for_each(&mut visit),
        }
        BooleanArray::from(mask)
    }

    fn run_impl(&self, data: &mut Dataset) -> SaciResult<()> {
        let input = data.batch_named(self.source_component)?.clone();
        let out_batch = if !self.stateful {
            self.deduplicate_batch_stateless(&input)?
        } else if let Some(state_res) = data.get_resource_mut::<State<DeduplicateState>>() {
            let row = row_mut(&mut state_res.rows, &self.state_id);
            self.deduplicate_batch(&input, Some(row))?
        } else {
            let mut guard = self
                .fallback_state
                .lock()
                .map_err(|_| SaciError::generic("DeduplicateSystem fallback state poisoned"))?;
            self.deduplicate_batch(&input, Some(&mut guard))?
        };

        data.put_batch_named(self.target_component, out_batch)
    }
}

#[async_trait]
impl System for DeduplicateSystem {
    fn meta(&self) -> SystemMeta {
        let mut meta = SystemMeta::new("deduplicate")
            .reads_all_named(self.source_component)
            .writes_all_named(self.target_component);
        if self.stateful {
            meta = meta.writes_resource::<State<DeduplicateState>>();
        }
        meta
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
    use arrow_array::{Int64Array, StringArray};
    use arrow_schema::{DataType, Field};

    fn event_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("val", DataType::Int64, false),
        ]))
    }

    fn make_events(rows: &[(&str, i64, i64)]) -> RecordBatch {
        RecordBatch::try_new(
            event_schema(),
            vec![
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )) as ArrayRef,
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                )) as ArrayRef,
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.2).collect::<Vec<_>>(),
                )) as ArrayRef,
            ],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn a_new_key_remembers_the_newest_timestamp_of_its_rows() {
        let sys = DeduplicateSystem::in_place("Event", ["id"])
            .unwrap()
            .time_field("ts")
            .ttl_ms(100);
        let mut ds = Dataset::new();
        ds.register_schema("Event", event_schema()).unwrap();
        ds.append_record_batch("Event", make_events(&[("a", 0, 1), ("a", 90, 2)]))
            .unwrap();
        sys.run(&mut ds).await.unwrap();
        assert_eq!(ds.batch_named("Event").unwrap().num_rows(), 1);
        ds.set_batch_named("Event", make_events(&[("b", 150, 3)]))
            .unwrap();
        sys.run(&mut ds).await.unwrap();
        assert_eq!(ds.batch_named("Event").unwrap().num_rows(), 1);
        // "a" was last seen at 90, inside the TTL of the watermark 150.
        ds.set_batch_named("Event", make_events(&[("a", 160, 4)]))
            .unwrap();
        sys.run(&mut ds).await.unwrap();
        assert_eq!(ds.batch_named("Event").unwrap().num_rows(), 0);
    }

    #[tokio::test]
    async fn deduplicate_across_batches_with_ttl_and_keep_last() {
        let sys = DeduplicateSystem::in_place("Event", ["id"])
            .unwrap()
            .keep(KeepPolicy::Last)
            .time_field("ts")
            .ttl_ms(1_000);

        let mut ds = Dataset::new();
        ds.register_schema("Event", event_schema()).unwrap();
        ds.append_record_batch(
            "Event",
            make_events(&[("a", 100, 1), ("a", 200, 2), ("b", 300, 3)]),
        )
        .unwrap();
        sys.run(&mut ds).await.unwrap();

        let b1 = ds.batch_named("Event").unwrap();
        assert_eq!(b1.num_rows(), 2);
        let vals = b1.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(vals.values(), &[2, 3]);

        // Second batch at ts=500: "a" is still within TTL (watermark 300 -> cutoff -700), so dropped.
        ds.set_batch_named("Event", make_events(&[("a", 500, 9), ("c", 2_000, 4)]))
            .unwrap();
        sys.run(&mut ds).await.unwrap();
        let b2 = ds.batch_named("Event").unwrap();
        assert_eq!(b2.num_rows(), 1);
        let ids2 = b2.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(ids2.value(0), "c");

        // Third batch: watermark is now 2000, cutoff = 1000, so old "a" (200) expired and is accepted again!
        ds.set_batch_named("Event", make_events(&[("a", 2_100, 10)]))
            .unwrap();
        sys.run(&mut ds).await.unwrap();
        let b3 = ds.batch_named("Event").unwrap();
        assert_eq!(b3.num_rows(), 1);
    }

    #[cfg(feature = "engine")]
    fn nullable_event_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("ts", DataType::Int64, true),
            Field::new("val", DataType::Int64, false),
        ]))
    }

    #[cfg(feature = "engine")]
    #[tokio::test]
    async fn deduplicate_null_timestamps_negative_timestamps_and_checkpoint_roundtrip() {
        use crate::pipeline::Pipeline;
        use crate::runtime::PipelineRuntime;

        let build_pipeline = || {
            let sys = DeduplicateSystem::in_place("Event", ["id"])
                .unwrap()
                .keep(KeepPolicy::Last)
                .time_field("ts")
                .ttl_ms(1_000);
            Pipeline::new("dedup_ckpt")
                .state::<DeduplicateState>()
                .system(sys)
        };

        let make_nullable = |rows: &[(&str, Option<i64>, i64)]| {
            RecordBatch::try_new(
                nullable_event_schema(),
                vec![
                    Arc::new(StringArray::from(
                        rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                    )) as ArrayRef,
                    Arc::new(Int64Array::from(
                        rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                    )) as ArrayRef,
                    Arc::new(Int64Array::from(
                        rows.iter().map(|r| r.2).collect::<Vec<_>>(),
                    )) as ArrayRef,
                ],
            )
            .unwrap()
        };

        // Pass 1: negative epoch ts (-5000) and a NULL ts row must keep watermark at -5000 (not 0).
        let p1 = build_pipeline();
        let mut ds1 = Dataset::new();
        ds1.register_schema("Event", nullable_event_schema())
            .unwrap();
        ds1.set_batch_named(
            "Event",
            make_nullable(&[("neg", Some(-5_000), 1), ("null_k", None, 2)]),
        )
        .unwrap();
        let out1 = p1.run_batch(&mut ds1, None).await.unwrap();
        assert_eq!(ds1.batch_named("Event").unwrap().num_rows(), 2);
        let blob1 = out1.state.expect("dedup checkpoint blob");

        // Pass 2 on fresh Pipeline 2 with restored state: duplicate null_k is suppressed,
        // and positive ts=1_700_000_000_000 + null_pos keeps null_pos at fallback watermark (not 0).
        let p2 = build_pipeline();
        let mut ds2 = Dataset::new();
        ds2.register_schema("Event", nullable_event_schema())
            .unwrap();
        ds2.set_batch_named(
            "Event",
            make_nullable(&[
                ("null_k", None, 9),
                ("pos", Some(1_700_000_000_000), 3),
                ("null_pos", None, 4),
            ]),
        )
        .unwrap();
        let out2 = p2.run_batch(&mut ds2, Some(&blob1)).await.unwrap();
        let b2 = ds2.batch_named("Event").unwrap();
        assert_eq!(b2.num_rows(), 2);
        let blob2 = out2.state.expect("dedup checkpoint blob 2");

        // Pass 3: duplicate null_pos must still be recognized as already seen (did not self-evict at ts=0).
        let p3 = build_pipeline();
        let mut ds3 = Dataset::new();
        ds3.register_schema("Event", nullable_event_schema())
            .unwrap();
        ds3.set_batch_named("Event", make_nullable(&[("null_pos", None, 5)]))
            .unwrap();
        let _ = p3.run_batch(&mut ds3, Some(&blob2)).await.unwrap();
        assert_eq!(ds3.batch_named("Event").unwrap().num_rows(), 0);
    }

    /// The ids a stateful deduplicator leaves in `component` after one run over
    /// `rows` on a dataset that keeps the system's own state between calls.
    async fn run_ids(
        sys: &DeduplicateSystem,
        ds: &mut Dataset,
        component: &str,
        rows: &[(&str, i64, i64)],
    ) -> Vec<String> {
        ds.set_batch_named(component, make_events(rows)).unwrap();
        sys.run(ds).await.unwrap();
        let out = ds.batch_named(component).unwrap();
        let ids = out
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        ids.iter().map(|v| v.unwrap().to_string()).collect()
    }

    #[tokio::test]
    async fn ttl_and_max_keys_semantics_unchanged() {
        // FIFO trimming: capacity 2 keeps the two newest insertions.
        let sys = DeduplicateSystem::in_place("Event", ["id"])
            .unwrap()
            .max_keys(2);
        let mut ds = Dataset::new();
        ds.register_schema("Event", event_schema()).unwrap();
        let first = run_ids(
            &sys,
            &mut ds,
            "Event",
            &[("a", 1, 0), ("b", 2, 0), ("c", 3, 0)],
        )
        .await;
        assert_eq!(first, ["a", "b", "c"], "all three are new in their batch");
        // `a` was trimmed, `b` is still present, `c` is.
        let second = run_ids(&sys, &mut ds, "Event", &[("a", 4, 0), ("b", 5, 0)]).await;
        assert_eq!(second, ["a"]);
        // Inserting `a` trimmed `b`, the oldest.
        let third = run_ids(&sys, &mut ds, "Event", &[("b", 6, 0), ("c", 7, 0)]).await;
        assert_eq!(third, ["b"]);

        // Out-of-order event times: with ttl 100 and watermark 1000, `k2` at
        // 500 is already past the cutoff when it is inserted, so it is not
        // remembered, while `k1` at 1000 is.
        let sys = DeduplicateSystem::in_place("Event", ["id"])
            .unwrap()
            .time_field("ts")
            .ttl_ms(100);
        let mut ds = Dataset::new();
        ds.register_schema("Event", event_schema()).unwrap();
        let first = run_ids(&sys, &mut ds, "Event", &[("k1", 1_000, 0), ("k2", 500, 0)]).await;
        assert_eq!(first, ["k1", "k2"]);
        let second = run_ids(
            &sys,
            &mut ds,
            "Event",
            &[("k1", 1_050, 0), ("k2", 1_000, 0)],
        )
        .await;
        assert_eq!(second, ["k2"], "k1 is remembered, k2 was not");
        // The duplicate `k1` at 1_050 advanced its timestamp, so it outlives
        // a cutoff that the 1_000 insertion alone would not.
        let third = run_ids(&sys, &mut ds, "Event", &[("k3", 1_140, 0)]).await;
        assert_eq!(third, ["k3"]);
        let fourth = run_ids(&sys, &mut ds, "Event", &[("k1", 1_150, 0)]).await;
        assert!(
            fourth.is_empty(),
            "k1 at 1_050 is still within 100 of 1_140"
        );
    }

    #[cfg(feature = "engine")]
    #[tokio::test]
    async fn two_dedup_instances_do_not_share_keys() {
        use crate::pipeline::Pipeline;
        use crate::runtime::PipelineRuntime;

        let mut p = Pipeline::new("two_dedups").live_state::<DeduplicateState>();
        p.data_mut()
            .register_schema("Orders", event_schema())
            .unwrap();
        p.data_mut()
            .register_schema("Payments", event_schema())
            .unwrap();
        p = p
            .system(DeduplicateSystem::in_place("Orders", ["id"]).unwrap())
            .system(DeduplicateSystem::in_place("Payments", ["id"]).unwrap());
        let rt: Box<dyn PipelineRuntime> = Box::new(p);

        let mut ds = rt.template_dataset();
        ds.append_record_batch("Orders", make_events(&[("5", 1, 0)]))
            .unwrap();
        ds.append_record_batch("Payments", make_events(&[("5", 1, 0)]))
            .unwrap();
        rt.run_live(&mut ds).await.unwrap();
        assert_eq!(ds.batch_named("Orders").unwrap().num_rows(), 1);
        assert_eq!(ds.batch_named("Payments").unwrap().num_rows(), 1);
    }
}
