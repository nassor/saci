//! Persistent state client for the service runners: config files, processor
//! priors, source cursors, checkpoints and seek requests.
//!
//! One local, unreplicated redb file, declared by a `store "redb"` block. It
//! is standalone/stream-mode persistence: cluster mode has no `store` block,
//! because its application state is the raft-replicated `cluster-app.redb`
//! under `node.data_dir`.
//!
//! Five tables, all `&str -> &[u8]`:
//!
//! - `crate::config`: config name to the raw (pre-substitution) KDL bytes.
//! - `saci_priors`: `"{workflow_id}/{node_id}"` to a runtime's opaque state blob.
//! - `saci_cursors`: `"{workflow_id}/{source_id}"` to a postcard-encoded
//!   [`SourceCursorMeta`].
//! - `saci_checkpoints`: `"{workflow_id}/{unix_ms:020}"` to one workflow-wide
//!   snapshot: every source's cursor and replay position, and every processor's
//!   state, taken together at an arrival boundary. At most [`MAX_CHECKPOINTS`]
//!   per workflow.
//! - `saci_cursor_seeks`: `"{workflow_id}/{source_id}"` to the seek a cursor
//!   reset queued for that source, and what came of it.
//!
//! A cursor or prior save writes its current row only; a checkpoint is the one
//! history, written at most every [`CHECKPOINT_INTERVAL`].
//!
//! There is no no-op twin: `service` implies `distributed`, which supplies
//! redb, so the real implementation is always compiled and the only switch a
//! caller needs is `Option<Arc<RedbStateClient>>`, which is `None` when the
//! config declares no store.
//!
//! Every method runs its transaction inside `spawn_blocking`, because a redb
//! commit fsyncs.

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};

use crate::SaciResult;
use crate::error::SaciError;
use crate::inspector_wire::{
    CursorResetReport, CursorSnapshot, SeekState, SourceSeek, WorkflowCursorsReport,
};
use crate::io::{SeekOutcome, SeekTarget};

/// Config name to the raw KDL bytes it was loaded from.
const CONFIG_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("saci_config");
/// `"{workflow_id}/{node_id}"` to a runtime's opaque state blob.
const PRIORS_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("saci_priors");
/// `"{workflow_id}/{source_id}"` to a postcard-encoded [`SourceCursorMeta`].
const CURSORS_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("saci_cursors");
/// `"{workflow_id}/{unix_ms:020}"` to a postcard-encoded [`StoredCheckpoint`].
const CHECKPOINTS_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("saci_checkpoints");
/// `"{workflow_id}/{source_id}"` to a postcard-encoded [`StoredSeek`].
const SEEKS_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("saci_cursor_seeks");

/// The shortest gap between two checkpoints of one workflow.
pub(crate) const CHECKPOINT_INTERVAL: Duration = Duration::from_secs(300);

/// Checkpoints kept per workflow: two hours of activity at [`CHECKPOINT_INTERVAL`].
const MAX_CHECKPOINTS: usize = 24;

/// Unix milliseconds now.
pub(super) fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// How many items a source delivered and when, persisted per workflow/source
/// so a restarted service can resume from its last save point.
///
/// Stream-mode sources are at-least-once: a missed cursor write costs one
/// replay, never a lost item.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct SourceCursorMeta {
    /// Number of batches this source delivered since the workflow ran. One
    /// per arrival, however many credit-sized chunks the runner cut it into.
    pub items_processed: u64,
    /// Unix milliseconds of the last cursor write.
    pub last_batch_at_ms: u64,
}

/// What a checkpoint stores: each source's cursor and replay position, then each
/// processor's state blob.
type StoredCheckpoint = (
    Vec<(String, SourceCursorMeta, Option<Vec<u8>>)>,
    Vec<(String, Vec<u8>)>,
);

/// Where a queued seek stands, as stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum StoredState {
    Pending,
    Rewound(String),
    Unsupported(String),
}

/// A queued seek: where to move the source, and what became of the request.
type StoredSeek = (u64, Option<Vec<u8>>, StoredState);

/// Handle to the local redb state file declared by `store "redb"`.
pub struct RedbStateClient {
    db: Arc<Mutex<Database>>,
}

impl RedbStateClient {
    /// Open (creating if absent) the redb file at `path`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Store`] if the file cannot be created or opened.
    pub fn open(path: &Path) -> SaciResult<Self> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).map_err(|e| {
                SaciError::store(format!("create store directory {}: {e}", parent.display()))
            })?;
        }
        let db = Database::create(path)
            .map_err(|e| SaciError::store(format!("open redb at {}: {e}", path.display())))?;
        Ok(Self {
            db: Arc::new(Mutex::new(db)),
        })
    }

    /// Persist the raw (pre env-substitution) KDL bytes of a config file.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Store`] on a redb failure.
    pub async fn put_config(&self, name: &str, kdl: &[u8]) -> SaciResult<()> {
        self.put(CONFIG_TABLE, name.to_string(), kdl.to_vec(), "config")
            .await
    }

    /// Load a processor's persisted state blob, if any.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Store`] on a redb failure.
    pub async fn load_prior(
        &self,
        workflow_id: &str,
        node_id: &str,
    ) -> SaciResult<Option<Vec<u8>>> {
        self.get(PRIORS_TABLE, join(workflow_id, node_id), "prior")
            .await
    }

    /// Persist a processor's state blob: the current row only, no history.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Store`] on a redb failure.
    pub async fn save_prior(
        &self,
        workflow_id: &str,
        node_id: &str,
        blob: &[u8],
    ) -> SaciResult<()> {
        self.put(
            PRIORS_TABLE,
            join(workflow_id, node_id),
            blob.to_vec(),
            "prior",
        )
        .await
    }

    /// Remove a processor's persisted state blob (a cleared state must not
    /// resurrect on restart).
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Store`] on a redb failure.
    pub async fn delete_prior(&self, workflow_id: &str, node_id: &str) -> SaciResult<()> {
        let db = Arc::clone(&self.db);
        let key = join(workflow_id, node_id);
        blocking("delete prior", move || {
            let db = lock(&db)?;
            let txn = db
                .begin_write()
                .map_err(|e| SaciError::store(format!("redb begin_write: {e}")))?;
            {
                let mut table = txn
                    .open_table(PRIORS_TABLE)
                    .map_err(|e| SaciError::store(format!("redb open prior table: {e}")))?;
                table
                    .remove(key.as_str())
                    .map_err(|e| SaciError::store(format!("redb delete prior {key}: {e}")))?;
            }
            txn.commit()
                .map_err(|e| SaciError::store(format!("redb commit: {e}")))
        })
        .await
    }

    /// Load a source's persisted cursor, if any.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Store`] on a redb or decode failure.
    pub async fn load_source_cursor(
        &self,
        workflow_id: &str,
        source_id: &str,
    ) -> SaciResult<Option<SourceCursorMeta>> {
        let Some(bytes) = self
            .get(CURSORS_TABLE, join(workflow_id, source_id), "cursor")
            .await?
        else {
            return Ok(None);
        };
        let meta = postcard::from_bytes(&bytes)
            .map_err(|e| SaciError::store(format!("redb decode cursor: {e}")))?;
        Ok(Some(meta))
    }

    /// Persist a source's cursor: the current row only, no history.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Store`] on a redb or encode failure.
    pub async fn save_source_cursor(
        &self,
        workflow_id: &str,
        source_id: &str,
        meta: SourceCursorMeta,
    ) -> SaciResult<()> {
        let bytes = postcard::to_allocvec(&meta)
            .map_err(|e| SaciError::store(format!("redb encode cursor: {e}")))?;
        self.put(CURSORS_TABLE, join(workflow_id, source_id), bytes, "cursor")
            .await
    }

    /// Remove a source's persisted cursor.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Store`] on a redb failure.
    pub async fn delete_source_cursor(&self, workflow_id: &str, source_id: &str) -> SaciResult<()> {
        let db = Arc::clone(&self.db);
        let key = join(workflow_id, source_id);
        blocking("delete cursor", move || {
            let db = lock(&db)?;
            let txn = db
                .begin_write()
                .map_err(|e| SaciError::store(format!("redb begin_write: {e}")))?;
            {
                let mut table = txn
                    .open_table(CURSORS_TABLE)
                    .map_err(|e| SaciError::store(format!("redb open cursor table: {e}")))?;
                table
                    .remove(key.as_str())
                    .map_err(|e| SaciError::store(format!("redb delete cursor {key}: {e}")))?;
            }
            txn.commit()
                .map_err(|e| SaciError::store(format!("redb commit: {e}")))
        })
        .await
    }

    /// Record one workflow-wide checkpoint at `unix_ms` and drop the checkpoints
    /// beyond the newest `MAX_CHECKPOINTS` of that workflow, in one transaction.
    ///
    /// `sources` are `(source id, cursor, replay position)` and `priors` are
    /// `(processor id, state blob)`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Store`] on a redb or encode failure.
    pub async fn save_checkpoint(
        &self,
        workflow_id: &str,
        unix_ms: u64,
        sources: &[(&str, SourceCursorMeta, Option<&[u8]>)],
        priors: &[(&str, &[u8])],
    ) -> SaciResult<()> {
        let bytes = postcard::to_allocvec(&(sources, priors))
            .map_err(|e| SaciError::store(format!("redb encode checkpoint: {e}")))?;
        let db = Arc::clone(&self.db);
        let wf = workflow_id.to_string();
        let key = checkpoint_key(&wf, unix_ms);
        blocking("checkpoint", move || {
            let db = lock(&db)?;
            let txn = db
                .begin_write()
                .map_err(|e| SaciError::store(format!("redb begin_write: {e}")))?;
            {
                let mut table = txn
                    .open_table(CHECKPOINTS_TABLE)
                    .map_err(|e| SaciError::store(format!("redb open checkpoint table: {e}")))?;
                table
                    .insert(key.as_str(), bytes.as_slice())
                    .map_err(|e| SaciError::store(format!("redb put checkpoint {key}: {e}")))?;
                // Newest first, so the excess is found without counting the whole set.
                let (lo, hi) = checkpoint_range(&wf);
                let mut excess = Vec::new();
                for entry in table
                    .range(lo.as_str()..=hi.as_str())
                    .map_err(|e| SaciError::store(format!("redb range checkpoints: {e}")))?
                    .rev()
                {
                    let (k, _) = entry
                        .map_err(|e| SaciError::store(format!("redb iter checkpoints: {e}")))?;
                    if checkpoint_ts(&wf, k.value()).is_some() {
                        excess.push(k.value().to_string());
                    }
                }
                for stale in excess.into_iter().skip(MAX_CHECKPOINTS) {
                    table
                        .remove(stale.as_str())
                        .map_err(|e| SaciError::store(format!("redb prune checkpoint: {e}")))?;
                }
            }
            txn.commit()
                .map_err(|e| SaciError::store(format!("redb commit: {e}")))
        })
        .await
    }

    /// The seek a cursor reset queued for `source_id`, or `None` once the source
    /// applied it (or none was queued).
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Store`] on a redb or decode failure.
    pub async fn pending_seek(
        &self,
        workflow_id: &str,
        source_id: &str,
    ) -> SaciResult<Option<SeekTarget>> {
        let Some(bytes) = self
            .get(SEEKS_TABLE, join(workflow_id, source_id), "seek")
            .await?
        else {
            return Ok(None);
        };
        let (unix_ms, position, state) = decode_seek(&bytes)?;
        Ok((state == StoredState::Pending).then_some(SeekTarget { unix_ms, position }))
    }

    /// Record what the source answered to its queued seek, so it is not applied twice.
    /// A source with no queued seek is left alone.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Store`] on a redb or encode failure.
    pub async fn finish_seek(
        &self,
        workflow_id: &str,
        source_id: &str,
        outcome: &SeekOutcome,
    ) -> SaciResult<()> {
        let key = join(workflow_id, source_id);
        let Some(bytes) = self.get(SEEKS_TABLE, key.clone(), "seek").await? else {
            return Ok(());
        };
        let (unix_ms, position, _) = decode_seek(&bytes)?;
        let state = match outcome {
            SeekOutcome::Rewound { position } => StoredState::Rewound(position.clone()),
            SeekOutcome::Unsupported(reason) => StoredState::Unsupported((*reason).to_string()),
        };
        let bytes = postcard::to_allocvec(&(unix_ms, position, state))
            .map_err(|e| SaciError::store(format!("redb encode seek: {e}")))?;
        self.put(SEEKS_TABLE, key, bytes, "seek").await
    }

    /// Where each of `source_ids`' seek stands, in the order given; a source with no
    /// queued seek is omitted.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Store`] on a redb or decode failure.
    pub async fn seek_states(
        &self,
        workflow_id: &str,
        source_ids: &[String],
    ) -> SaciResult<Vec<SourceSeek>> {
        let db = Arc::clone(&self.db);
        let wf = workflow_id.to_string();
        let sources = source_ids.to_vec();
        blocking("seek states", move || {
            let db = lock(&db)?;
            let txn = db
                .begin_read()
                .map_err(|e| SaciError::store(format!("redb begin_read: {e}")))?;
            read_seeks(&txn, &wf, &sources)
        })
        .await
    }

    /// Inspect current source cursors, persisted processor state IDs, retained
    /// checkpoint timestamps and the state of each source's queued seek for
    /// `workflow_id`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Store`] on a redb or decode failure.
    pub async fn inspect_workflow(
        &self,
        workflow_id: &str,
        source_ids: &[String],
        processor_ids: &[String],
    ) -> SaciResult<WorkflowCursorsReport> {
        let db = Arc::clone(&self.db);
        let wf = workflow_id.to_string();
        let sources = source_ids.to_vec();
        let processors = processor_ids.to_vec();
        blocking("inspect workflow state", move || {
            let db = lock(&db)?;
            let txn = db
                .begin_read()
                .map_err(|e| SaciError::store(format!("redb begin_read: {e}")))?;

            let mut cursors = Vec::new();
            match txn.open_table(CURSORS_TABLE) {
                Ok(table) => {
                    for sid in &sources {
                        let key = join(&wf, sid);
                        if let Some(val) = table
                            .get(key.as_str())
                            .map_err(|e| SaciError::store(format!("redb get cursor: {e}")))?
                        {
                            let meta: SourceCursorMeta = postcard::from_bytes(val.value())
                                .map_err(|e| {
                                    SaciError::store(format!("redb decode cursor: {e}"))
                                })?;
                            cursors.push(CursorSnapshot {
                                source: sid.clone(),
                                items_processed: meta.items_processed,
                                last_batch_at_ms: meta.last_batch_at_ms,
                            });
                        }
                    }
                }
                Err(redb::TableError::TableDoesNotExist(_)) => {}
                Err(e) => return Err(SaciError::store(format!("redb open cursor table: {e}"))),
            }

            let mut processors_with_state = Vec::new();
            match txn.open_table(PRIORS_TABLE) {
                Ok(table) => {
                    for pid in &processors {
                        let key = join(&wf, pid);
                        if table
                            .get(key.as_str())
                            .map_err(|e| SaciError::store(format!("redb get prior: {e}")))?
                            .is_some()
                        {
                            processors_with_state.push(pid.clone());
                        }
                    }
                }
                Err(redb::TableError::TableDoesNotExist(_)) => {}
                Err(e) => return Err(SaciError::store(format!("redb open prior table: {e}"))),
            }

            let mut checkpoints_unix_ms = Vec::new();
            match txn.open_table(CHECKPOINTS_TABLE) {
                Ok(table) => {
                    let (lo, hi) = checkpoint_range(&wf);
                    for entry in table
                        .range(lo.as_str()..=hi.as_str())
                        .map_err(|e| SaciError::store(format!("redb range checkpoints: {e}")))?
                    {
                        let (k, _) = entry
                            .map_err(|e| SaciError::store(format!("redb iter checkpoints: {e}")))?;
                        if let Some(ts) = checkpoint_ts(&wf, k.value()) {
                            checkpoints_unix_ms.push(ts);
                        }
                    }
                }
                Err(redb::TableError::TableDoesNotExist(_)) => {}
                Err(e) => {
                    return Err(SaciError::store(format!("redb open checkpoint table: {e}")));
                }
            }

            Ok(WorkflowCursorsReport {
                workflow: wf.clone(),
                cursors,
                processors_with_state,
                checkpoints_unix_ms,
                seeks: read_seeks(&txn, &wf, &sources)?,
            })
        })
        .await
    }

    /// Reset or time-travel source cursors and processor priors for `workflow_id`,
    /// and queue a seek for every target source.
    ///
    /// The checkpoint is the newest one that satisfies every target given:
    /// `to_unix_ms = T` wants a timestamp at or before `T`, `items_processed = N` wants
    /// every target source's count at or below `N`. A checkpoint restores each target's
    /// cursor and replay position and, with `reset_priors`, every processor's state;
    /// each source is then queued a seek to the checkpoint's time and position.
    ///
    /// With no checkpoint the cursor becomes `{N or 0, T or now}`, the priors are cleared
    /// and the seek is `{T or 0, no position}`. With neither target the cursors and priors
    /// are cleared and every source is queued a seek to its origin.
    ///
    /// The reset only writes rows. A running runner overwrites them, so the supervisor
    /// stops the runner first; the report lists every seek as `pending` until the restarted
    /// workflow applies it.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Store`] on a redb or codec failure.
    #[allow(clippy::too_many_arguments)]
    pub async fn reset_workflow(
        &self,
        workflow_id: &str,
        target_sources: &[String],
        processor_ids: &[String],
        to_unix_ms: Option<u64>,
        items_processed: Option<u64>,
        reset_priors: bool,
    ) -> SaciResult<CursorResetReport> {
        let db = Arc::clone(&self.db);
        let wf = workflow_id.to_string();
        let targets = target_sources.to_vec();
        let processors = processor_ids.to_vec();

        blocking("reset workflow cursors", move || {
            let db = lock(&db)?;
            let txn = db
                .begin_write()
                .map_err(|e| SaciError::store(format!("redb begin_write: {e}")))?;

            let chosen = if to_unix_ms.is_some() || items_processed.is_some() {
                pick_checkpoint(&txn, &wf, &targets, to_unix_ms, items_processed)?
            } else {
                None
            };

            let mut result_cursors = Vec::new();
            let mut priors_reset = Vec::new();
            let mut seeks = Vec::with_capacity(targets.len());
            {
                let mut ctable = txn
                    .open_table(CURSORS_TABLE)
                    .map_err(|e| SaciError::store(format!("redb open cursor table: {e}")))?;
                let mut stable = txn
                    .open_table(SEEKS_TABLE)
                    .map_err(|e| SaciError::store(format!("redb open seek table: {e}")))?;
                for sid in &targets {
                    let key = join(&wf, sid);
                    // What the cursor row becomes, and where the source is told to resume.
                    let (cursor, seek): (Option<SourceCursorMeta>, (u64, Option<Vec<u8>>)) =
                        match &chosen {
                            Some((ts, (sources, _))) => {
                                let entry = sources.iter().find(|(id, _, _)| id == sid);
                                (
                                    Some(entry.map_or(
                                        SourceCursorMeta {
                                            items_processed: 0,
                                            last_batch_at_ms: *ts,
                                        },
                                        |(_, meta, _)| *meta,
                                    )),
                                    (*ts, entry.and_then(|(_, _, p)| p.clone())),
                                )
                            }
                            None if to_unix_ms.is_some() || items_processed.is_some() => (
                                Some(SourceCursorMeta {
                                    items_processed: items_processed.unwrap_or(0),
                                    last_batch_at_ms: to_unix_ms.unwrap_or_else(now_unix_ms),
                                }),
                                (to_unix_ms.unwrap_or(0), None),
                            ),
                            None => (None, (0, None)),
                        };
                    match cursor {
                        Some(meta) => {
                            let bytes = postcard::to_allocvec(&meta).map_err(|e| {
                                SaciError::store(format!("redb encode cursor: {e}"))
                            })?;
                            ctable
                                .insert(key.as_str(), bytes.as_slice())
                                .map_err(|e| SaciError::store(format!("redb put cursor: {e}")))?;
                            result_cursors.push(CursorSnapshot {
                                source: sid.clone(),
                                items_processed: meta.items_processed,
                                last_batch_at_ms: meta.last_batch_at_ms,
                            });
                        }
                        None => {
                            ctable.remove(key.as_str()).map_err(|e| {
                                SaciError::store(format!("redb delete cursor: {e}"))
                            })?;
                        }
                    }
                    let queued: StoredSeek = (seek.0, seek.1, StoredState::Pending);
                    let bytes = postcard::to_allocvec(&queued)
                        .map_err(|e| SaciError::store(format!("redb encode seek: {e}")))?;
                    stable
                        .insert(key.as_str(), bytes.as_slice())
                        .map_err(|e| SaciError::store(format!("redb put seek: {e}")))?;
                    seeks.push(SourceSeek {
                        source: sid.clone(),
                        state: SeekState::Pending,
                        position: None,
                        reason: None,
                    });
                }
            }

            if reset_priors {
                let mut ptable = txn
                    .open_table(PRIORS_TABLE)
                    .map_err(|e| SaciError::store(format!("redb open prior table: {e}")))?;
                for pid in &processors {
                    let key = join(&wf, pid);
                    let saved = chosen
                        .as_ref()
                        .and_then(|(_, (_, priors))| priors.iter().find(|(id, _)| id == pid));
                    if let Some((_, blob)) = saved {
                        ptable
                            .insert(key.as_str(), blob.as_slice())
                            .map_err(|e| SaciError::store(format!("redb put prior: {e}")))?;
                        priors_reset.push(pid.clone());
                    } else if ptable
                        .remove(key.as_str())
                        .map_err(|e| SaciError::store(format!("redb delete prior: {e}")))?
                        .is_some()
                    {
                        priors_reset.push(pid.clone());
                    }
                }
            }

            txn.commit()
                .map_err(|e| SaciError::store(format!("redb commit: {e}")))?;

            Ok(CursorResetReport {
                workflow: wf,
                cursors: result_cursors,
                priors_reset,
                restored_checkpoint_unix_ms: chosen.map(|(ts, _)| ts),
                seeks,
            })
        })
        .await
    }

    async fn put(
        &self,
        table: TableDefinition<'static, &'static str, &'static [u8]>,
        key: String,
        value: Vec<u8>,
        what: &'static str,
    ) -> SaciResult<()> {
        let db = Arc::clone(&self.db);
        blocking(what, move || {
            let db = lock(&db)?;
            let txn = db
                .begin_write()
                .map_err(|e| SaciError::store(format!("redb begin_write: {e}")))?;
            {
                let mut table = txn
                    .open_table(table)
                    .map_err(|e| SaciError::store(format!("redb open {what} table: {e}")))?;
                table
                    .insert(key.as_str(), value.as_slice())
                    .map_err(|e| SaciError::store(format!("redb put {what} {key}: {e}")))?;
            }
            txn.commit()
                .map_err(|e| SaciError::store(format!("redb commit: {e}")))
        })
        .await
    }

    async fn get(
        &self,
        table: TableDefinition<'static, &'static str, &'static [u8]>,
        key: String,
        what: &'static str,
    ) -> SaciResult<Option<Vec<u8>>> {
        let db = Arc::clone(&self.db);
        blocking(what, move || {
            let db = lock(&db)?;
            let txn = db
                .begin_read()
                .map_err(|e| SaciError::store(format!("redb begin_read: {e}")))?;
            let table = match txn.open_table(table) {
                Ok(t) => t,
                // A table is created by the first write, so an absent one is
                // simply "nothing persisted yet".
                Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
                Err(e) => {
                    return Err(SaciError::store(format!("redb open {what} table: {e}")));
                }
            };
            let value = table
                .get(key.as_str())
                .map_err(|e| SaciError::store(format!("redb get {what} {key}: {e}")))?;
            Ok(value.map(|v| v.value().to_vec()))
        })
        .await
    }
}

/// Compose the two-segment key both the priors and the cursors table use.
fn join(workflow_id: &str, node_id: &str) -> String {
    format!("{workflow_id}/{node_id}")
}

/// `"{workflow_id}/{unix_ms:020}"`.
fn checkpoint_key(workflow_id: &str, unix_ms: u64) -> String {
    format!("{workflow_id}/{unix_ms:020}")
}

/// The inclusive key range holding every checkpoint of `workflow_id`: `'0'` follows `'/'`.
fn checkpoint_range(workflow_id: &str) -> (String, String) {
    (format!("{workflow_id}/"), format!("{workflow_id}0"))
}

/// The timestamp of checkpoint key `key`, when it is one of `workflow_id`'s own: a workflow
/// whose id extends this one (`a/b` beside `a`) shares the key range but not the format.
fn checkpoint_ts(workflow_id: &str, key: &str) -> Option<u64> {
    let rest = key.strip_prefix(workflow_id)?.strip_prefix('/')?;
    (rest.len() == 20 && rest.bytes().all(|b| b.is_ascii_digit()))
        .then(|| rest.parse().ok())
        .flatten()
}

fn decode_seek(bytes: &[u8]) -> SaciResult<StoredSeek> {
    postcard::from_bytes(bytes).map_err(|e| SaciError::store(format!("redb decode seek: {e}")))
}

/// Every one of `sources`' queued seeks, in the order given.
fn read_seeks(
    txn: &redb::ReadTransaction,
    workflow_id: &str,
    sources: &[String],
) -> SaciResult<Vec<SourceSeek>> {
    let table = match txn.open_table(SEEKS_TABLE) {
        Ok(t) => t,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
        Err(e) => return Err(SaciError::store(format!("redb open seek table: {e}"))),
    };
    let mut out = Vec::new();
    for sid in sources {
        let key = join(workflow_id, sid);
        let Some(value) = table
            .get(key.as_str())
            .map_err(|e| SaciError::store(format!("redb get seek: {e}")))?
        else {
            continue;
        };
        let (_, _, state) = decode_seek(value.value())?;
        let (state, position, reason) = match state {
            StoredState::Pending => (SeekState::Pending, None, None),
            StoredState::Rewound(position) => (SeekState::Rewound, Some(position), None),
            StoredState::Unsupported(reason) => (SeekState::Unsupported, None, Some(reason)),
        };
        out.push(SourceSeek {
            source: sid.clone(),
            state,
            position,
            reason,
        });
    }
    Ok(out)
}

/// The newest checkpoint of `workflow_id` that satisfies every target given, newest first.
fn pick_checkpoint(
    txn: &redb::WriteTransaction,
    workflow_id: &str,
    targets: &[String],
    to_unix_ms: Option<u64>,
    items_processed: Option<u64>,
) -> SaciResult<Option<(u64, StoredCheckpoint)>> {
    let table = txn
        .open_table(CHECKPOINTS_TABLE)
        .map_err(|e| SaciError::store(format!("redb open checkpoint table: {e}")))?;
    let (lo, hi) = checkpoint_range(workflow_id);
    for entry in table
        .range(lo.as_str()..=hi.as_str())
        .map_err(|e| SaciError::store(format!("redb range checkpoints: {e}")))?
        .rev()
    {
        let (k, v) = entry.map_err(|e| SaciError::store(format!("redb iter checkpoints: {e}")))?;
        let Some(ts) = checkpoint_ts(workflow_id, k.value()) else {
            continue;
        };
        if to_unix_ms.is_some_and(|t| ts > t) {
            continue;
        }
        let checkpoint: StoredCheckpoint = postcard::from_bytes(v.value())
            .map_err(|e| SaciError::store(format!("redb decode checkpoint: {e}")))?;
        if let Some(n) = items_processed {
            let within = targets.iter().all(|sid| {
                checkpoint
                    .0
                    .iter()
                    .find(|(id, _, _)| id == sid)
                    .is_none_or(|(_, meta, _)| meta.items_processed <= n)
            });
            if !within {
                continue;
            }
        }
        return Ok(Some((ts, checkpoint)));
    }
    Ok(None)
}

fn lock(db: &Mutex<Database>) -> SaciResult<std::sync::MutexGuard<'_, Database>> {
    db.lock()
        .map_err(|_| SaciError::store("state DB mutex poisoned"))
}

/// Run one redb transaction off the runtime: a commit fsyncs.
async fn blocking<T, F>(what: &'static str, f: F) -> SaciResult<T>
where
    T: Send + 'static,
    F: FnOnce() -> SaciResult<T> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| SaciError::store(format!("redb {what} task panicked: {e}")))?
}

#[cfg(test)]
mod tests {
    use super::*;

    fn client() -> (RedbStateClient, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let client = RedbStateClient::open(&dir.path().join("state.redb")).expect("open");
        (client, dir)
    }

    fn meta(items: u64, at: u64) -> SourceCursorMeta {
        SourceCursorMeta {
            items_processed: items,
            last_batch_at_ms: at,
        }
    }

    /// Checkpoints at 1000 (10 items, position `p1`, prior `s1`) and 2000 (25, `p2`, `s2`).
    async fn two_checkpoints(client: &RedbStateClient) {
        client
            .save_checkpoint(
                "w",
                1_000,
                &[("a", meta(10, 1_000), Some(b"p1"))],
                &[("n", b"s1")],
            )
            .await
            .unwrap();
        client
            .save_checkpoint(
                "w",
                2_000,
                &[("a", meta(25, 2_000), Some(b"p2"))],
                &[("n", b"s2")],
            )
            .await
            .unwrap();
    }

    fn strings(ids: &[&str]) -> Vec<String> {
        ids.iter().map(ToString::to_string).collect()
    }

    /// A read against a file no write has touched yet reports "nothing
    /// persisted", not an error: the table is created by the first write.
    #[tokio::test]
    async fn reads_before_any_write_are_empty() {
        let (client, _dir) = client();
        assert_eq!(client.load_prior("w", "n").await.unwrap(), None);
        assert_eq!(client.load_source_cursor("w", "s").await.unwrap(), None);
        let report = client
            .inspect_workflow("w", &strings(&["s"]), &[])
            .await
            .unwrap();
        assert!(report.checkpoints_unix_ms.is_empty() && report.seeks.is_empty());
        assert_eq!(client.pending_seek("w", "s").await.unwrap(), None);
    }

    #[tokio::test]
    async fn prior_roundtrips_and_delete_clears_it() {
        let (client, _dir) = client();
        client.save_prior("w", "n", b"state").await.unwrap();
        assert_eq!(
            client.load_prior("w", "n").await.unwrap(),
            Some(b"state".to_vec())
        );
        client.delete_prior("w", "n").await.unwrap();
        assert_eq!(client.load_prior("w", "n").await.unwrap(), None);
    }

    /// Keys are per workflow **and** per node, so two nodes of one workflow do
    /// not read each other's state.
    #[tokio::test]
    async fn priors_are_keyed_per_node() {
        let (client, _dir) = client();
        client.save_prior("w", "a", b"a-state").await.unwrap();
        client.save_prior("w", "b", b"b-state").await.unwrap();
        assert_eq!(
            client.load_prior("w", "a").await.unwrap(),
            Some(b"a-state".to_vec())
        );
        assert_eq!(
            client.load_prior("w", "b").await.unwrap(),
            Some(b"b-state".to_vec())
        );
    }

    #[tokio::test]
    async fn cursor_roundtrips() {
        let (client, _dir) = client();
        client
            .save_source_cursor("w", "s", meta(7, 1_700_000_000_000))
            .await
            .unwrap();
        assert_eq!(
            client.load_source_cursor("w", "s").await.unwrap(),
            Some(meta(7, 1_700_000_000_000))
        );
    }

    /// Reopening the same file must see what the previous handle committed:
    /// that is the whole point of the store.
    #[tokio::test]
    async fn values_survive_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("state.redb");
        {
            let client = RedbStateClient::open(&path).expect("open");
            client
                .put_config("saci.kdl", b"mode \"standalone\"")
                .await
                .unwrap();
            client.save_prior("w", "n", b"blob").await.unwrap();
        }
        let client = RedbStateClient::open(&path).expect("reopen");
        assert_eq!(
            client.load_prior("w", "n").await.unwrap(),
            Some(b"blob".to_vec())
        );
    }

    #[tokio::test]
    async fn checkpoints_prune_only_the_oldest_excess() {
        let (client, _dir) = client();
        for ts in 1..=(MAX_CHECKPOINTS as u64 + 3) {
            client.save_checkpoint("w", ts, &[], &[]).await.unwrap();
        }
        client.save_checkpoint("w2", 1, &[], &[]).await.unwrap();
        // A workflow whose id extends `w` shares `w`'s key range and keeps its own checkpoints.
        client.save_checkpoint("w/x", 1, &[], &[]).await.unwrap();

        let w = client.inspect_workflow("w", &[], &[]).await.unwrap();
        assert_eq!(
            w.checkpoints_unix_ms,
            (4..=MAX_CHECKPOINTS as u64 + 3).collect::<Vec<_>>()
        );
        for other in ["w2", "w/x"] {
            let report = client.inspect_workflow(other, &[], &[]).await.unwrap();
            assert_eq!(report.checkpoints_unix_ms, vec![1], "{other}");
        }
    }

    #[tokio::test]
    async fn saves_write_no_history() {
        let (client, _dir) = client();
        for i in 0..100 {
            client
                .save_prior("w", "n", format!("s{i}").as_bytes())
                .await
                .unwrap();
            client
                .save_source_cursor("w", "a", meta(i, 1_000 + i))
                .await
                .unwrap();
        }
        let report = client
            .inspect_workflow("w", &strings(&["a"]), &strings(&["n"]))
            .await
            .unwrap();
        assert!(report.checkpoints_unix_ms.is_empty());
        assert_eq!(report.cursors[0].items_processed, 99);
    }

    #[tokio::test]
    async fn reset_to_time_restores_checkpoint_and_queues_seek() {
        let (client, _dir) = client();
        two_checkpoints(&client).await;
        client.save_prior("w", "n", b"live").await.unwrap();

        let report = client
            .reset_workflow(
                "w",
                &strings(&["a"]),
                &strings(&["n", "gone"]),
                Some(1_500),
                None,
                true,
            )
            .await
            .unwrap();
        assert_eq!(report.restored_checkpoint_unix_ms, Some(1_000));
        assert_eq!(report.cursors[0].items_processed, 10);
        assert_eq!(report.priors_reset, strings(&["n"]));
        assert_eq!(report.seeks[0].state, SeekState::Pending);
        assert_eq!(
            client.load_prior("w", "n").await.unwrap(),
            Some(b"s1".to_vec())
        );
        assert_eq!(
            client.pending_seek("w", "a").await.unwrap(),
            Some(SeekTarget {
                unix_ms: 1_000,
                position: Some(b"p1".to_vec())
            })
        );
        assert_eq!(
            client
                .load_source_cursor("w", "a")
                .await
                .unwrap()
                .unwrap()
                .items_processed,
            10
        );
        // The newer checkpoint stays.
        let after = client
            .inspect_workflow("w", &strings(&["a"]), &[])
            .await
            .unwrap();
        assert_eq!(after.checkpoints_unix_ms, vec![1_000, 2_000]);
    }

    #[tokio::test]
    async fn reset_by_items_picks_newest_not_above() {
        let (client, _dir) = client();
        two_checkpoints(&client).await;
        let reset = |n: u64| {
            let client = &client;
            async move {
                client
                    .reset_workflow("w", &strings(&["a"]), &[], None, Some(n), false)
                    .await
                    .unwrap()
                    .restored_checkpoint_unix_ms
            }
        };
        assert_eq!(reset(30).await, Some(2_000));
        assert_eq!(reset(24).await, Some(1_000));
    }

    #[tokio::test]
    async fn reset_before_every_checkpoint_seeks_by_time() {
        let (client, _dir) = client();
        two_checkpoints(&client).await;
        client.save_prior("w", "n", b"live").await.unwrap();

        let report = client
            .reset_workflow(
                "w",
                &strings(&["a"]),
                &strings(&["n"]),
                Some(500),
                None,
                true,
            )
            .await
            .unwrap();
        assert_eq!(report.restored_checkpoint_unix_ms, None);
        assert_eq!(client.load_prior("w", "n").await.unwrap(), None);
        assert_eq!(
            client.pending_seek("w", "a").await.unwrap(),
            Some(SeekTarget {
                unix_ms: 500,
                position: None
            })
        );
        let cursor = client.load_source_cursor("w", "a").await.unwrap().unwrap();
        assert_eq!((cursor.items_processed, cursor.last_batch_at_ms), (0, 500));
    }

    #[tokio::test]
    async fn reset_to_origin_queues_an_origin_seek() {
        let (client, _dir) = client();
        two_checkpoints(&client).await;
        client
            .save_source_cursor("w", "a", meta(25, 2_000))
            .await
            .unwrap();
        client.save_prior("w", "n", b"live").await.unwrap();

        client
            .reset_workflow("w", &strings(&["a"]), &strings(&["n"]), None, None, true)
            .await
            .unwrap();
        assert_eq!(client.load_source_cursor("w", "a").await.unwrap(), None);
        assert_eq!(client.load_prior("w", "n").await.unwrap(), None);
        assert!(
            client
                .pending_seek("w", "a")
                .await
                .unwrap()
                .unwrap()
                .is_origin()
        );
    }

    #[tokio::test]
    async fn finish_seek_settles_once() {
        let (client, _dir) = client();
        client
            .reset_workflow("w", &strings(&["a", "b"]), &[], None, None, false)
            .await
            .unwrap();
        client
            .finish_seek(
                "w",
                "a",
                &SeekOutcome::Rewound {
                    position: "offset 7".to_string(),
                },
            )
            .await
            .unwrap();
        client
            .finish_seek("w", "b", &SeekOutcome::Unsupported("no position"))
            .await
            .unwrap();
        assert_eq!(client.pending_seek("w", "a").await.unwrap(), None);
        let seeks = client
            .seek_states("w", &strings(&["a", "b"]))
            .await
            .unwrap();
        assert_eq!(seeks[0].state, SeekState::Rewound);
        assert_eq!(seeks[0].position.as_deref(), Some("offset 7"));
        assert_eq!(seeks[1].state, SeekState::Unsupported);
        assert_eq!(seeks[1].reason.as_deref(), Some("no position"));
        // A source with no queued seek is not invented.
        client
            .finish_seek("w", "never", &SeekOutcome::Unsupported("x"))
            .await
            .unwrap();
        assert_eq!(
            client.seek_states("w", &strings(&["never"])).await.unwrap(),
            Vec::new()
        );
    }
}
