//! Workflow checkpoints and source seeks, shared by the standalone and stream runners.
//!
//! A [`Checkpointer`] decides when a runner takes a checkpoint (at most one per
//! [`CHECKPOINT_INTERVAL`](super::redb_state::CHECKPOINT_INTERVAL), between arrivals) and
//! writes it: every processor's state and every source's replay position, in one
//! transaction. [`apply_seeks`] is the other half: at start, a runner hands each source the
//! seek a cursor reset queued for it.

use std::sync::Arc;
use std::time::Instant;

use crate::SaciResult;
use crate::io::{SeekOutcome, Source};

use super::redb_state::{CHECKPOINT_INTERVAL, RedbStateClient, SourceCursorMeta, now_unix_ms};

/// Paces and writes one run's checkpoints.
pub(crate) struct Checkpointer {
    client: Arc<RedbStateClient>,
    workflow: String,
    last: Instant,
}

impl Checkpointer {
    /// A checkpointer whose first checkpoint comes one interval after `now`, so a restart
    /// loop cannot evict history.
    pub(crate) fn new(client: Arc<RedbStateClient>, workflow: &str, now: Instant) -> Self {
        Self {
            client,
            workflow: workflow.to_string(),
            last: now,
        }
    }

    /// Whether a checkpoint is due at `now`.
    pub(crate) fn due(&self, now: Instant) -> bool {
        now.duration_since(self.last) >= CHECKPOINT_INTERVAL
    }

    /// Write a checkpoint of the nodes' current state, stamped with the wall clock.
    ///
    /// `source_indices` and `processors` index `ids`, `sources` and `prior`; `items` gives the
    /// count of arrivals a source has delivered. The caller calls this between arrivals, so
    /// the positions and the state blobs describe the same point. A failed write is logged and
    /// the run goes on: the next interval tries again.
    #[expect(
        clippy::too_many_arguments,
        reason = "one checkpoint over the runner's parallel per-node vectors; each argument is a distinct borrow it owns"
    )]
    pub(crate) async fn take(
        &mut self,
        now: Instant,
        ids: &[String],
        source_indices: &[usize],
        sources: &[Option<Box<dyn Source>>],
        items: impl Fn(usize) -> u64,
        processors: &[usize],
        prior: &[Option<Vec<u8>>],
    ) {
        self.last = now;
        let at = now_unix_ms();
        let positions: Vec<Option<Vec<u8>>> = source_indices
            .iter()
            .map(|&si| sources[si].as_ref().and_then(|s| s.position()))
            .collect();
        let source_rows: Vec<(&str, SourceCursorMeta, Option<&[u8]>)> = source_indices
            .iter()
            .zip(&positions)
            .map(|(&si, position)| {
                (
                    ids[si].as_str(),
                    SourceCursorMeta {
                        items_processed: items(si),
                        last_batch_at_ms: at,
                    },
                    position.as_deref(),
                )
            })
            .collect();
        let prior_rows: Vec<(&str, &[u8])> = processors
            .iter()
            .filter_map(|&pi| prior[pi].as_deref().map(|blob| (ids[pi].as_str(), blob)))
            .collect();
        if let Err(_e) = self
            .client
            .save_checkpoint(&self.workflow, at, &source_rows, &prior_rows)
            .await
        {
            #[cfg(feature = "tracing")]
            tracing::warn!(
                workflow = %self.workflow,
                error = %_e,
                "checkpoint not written; the next interval retries"
            );
        }
    }
}

/// Hand every source its queued seek, once, and record the answer.
///
/// Called before the first poll. A source that cannot seek reports it and the workflow runs
/// anyway; a seek that errors stays queued and fails the start, so the next start retries it.
///
/// # Errors
///
/// A store failure, or the source's own error from [`Source::seek`].
pub(crate) async fn apply_seeks(
    client: &RedbStateClient,
    workflow: &str,
    ids: &[String],
    source_indices: &[usize],
    sources: &mut [Option<Box<dyn Source>>],
) -> SaciResult<()> {
    for &si in source_indices {
        let Some(target) = client.pending_seek(workflow, &ids[si]).await? else {
            continue;
        };
        let Some(source) = sources[si].as_mut() else {
            continue;
        };
        let outcome = source.seek(&target).await?;
        if let SeekOutcome::Unsupported(_reason) = &outcome {
            #[cfg(feature = "tracing")]
            tracing::warn!(
                workflow = %workflow,
                source = %ids[si],
                reason = _reason,
                "cursor reset: source cannot seek; it resumes from its own position"
            );
        }
        client.finish_seek(workflow, &ids[si], &outcome).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::Duration;

    use arrow_array::RecordBatch;
    use arrow_schema::Schema;
    use async_trait::async_trait;

    use super::*;
    use crate::error::SaciError;
    use crate::inspector_wire::SeekState;
    use crate::io::SeekTarget;

    /// A source with a scripted answer to `seek` that records the targets it saw.
    struct Fake {
        position: Option<Vec<u8>>,
        answer: Result<SeekOutcome, &'static str>,
        seen: Arc<Mutex<Vec<SeekTarget>>>,
    }

    #[async_trait]
    impl Source for Fake {
        fn schema(&self) -> Arc<Schema> {
            Arc::new(Schema::empty())
        }

        async fn next_batch(&mut self) -> Result<Option<RecordBatch>, SaciError> {
            Ok(None)
        }

        async fn seek(&mut self, target: &SeekTarget) -> Result<SeekOutcome, SaciError> {
            self.seen.lock().unwrap().push(target.clone());
            self.answer.clone().map_err(SaciError::generic)
        }

        fn position(&self) -> Option<Vec<u8>> {
            self.position.clone()
        }
    }

    type Seen = Arc<Mutex<Vec<SeekTarget>>>;

    fn fake(
        position: Option<Vec<u8>>,
        answer: Result<SeekOutcome, &'static str>,
    ) -> (Option<Box<dyn Source>>, Seen) {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let source = Fake {
            position,
            answer,
            seen: Arc::clone(&seen),
        };
        (Some(Box::new(source)), seen)
    }

    fn client() -> (Arc<RedbStateClient>, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let client = RedbStateClient::open(&dir.path().join("state.redb")).expect("open");
        (Arc::new(client), dir)
    }

    #[tokio::test]
    async fn due_only_after_the_interval() {
        let (client, _dir) = client();
        let start = Instant::now();
        let checkpointer = Checkpointer::new(client, "w", start);
        assert!(!checkpointer.due(start + CHECKPOINT_INTERVAL - Duration::from_millis(1)));
        assert!(checkpointer.due(start + CHECKPOINT_INTERVAL));
    }

    #[tokio::test]
    async fn take_then_reset_round_trips_position_and_prior() {
        let (client, _dir) = client();
        let ids = vec!["src".to_string(), "proc".to_string()];
        let (source, _seen) = fake(Some(vec![7]), Ok(SeekOutcome::Unsupported("unused")));
        let sources = vec![source, None];
        let prior = vec![None, Some(b"s".to_vec())];

        let mut checkpointer = Checkpointer::new(Arc::clone(&client), "w", Instant::now());
        checkpointer
            .take(Instant::now(), &ids, &[0], &sources, |_| 5, &[1], &prior)
            .await;
        let report = client
            .reset_workflow(
                "w",
                &["src".to_string()],
                &["proc".to_string()],
                Some(now_unix_ms()),
                None,
                true,
            )
            .await
            .unwrap();
        assert!(report.restored_checkpoint_unix_ms.is_some());
        assert_eq!(
            client
                .pending_seek("w", "src")
                .await
                .unwrap()
                .unwrap()
                .position,
            Some(vec![7])
        );
        assert_eq!(
            client.load_prior("w", "proc").await.unwrap(),
            Some(b"s".to_vec())
        );
        assert_eq!(report.cursors[0].items_processed, 5);
    }

    #[tokio::test]
    async fn apply_seeks_runs_once_and_records() {
        let (client, _dir) = client();
        let ids = vec!["a".to_string(), "b".to_string(), "c".to_string()];
        client
            .reset_workflow("w", &ids, &[], None, None, false)
            .await
            .unwrap();

        let (a, a_seen) = fake(
            None,
            Ok(SeekOutcome::Rewound {
                position: "offset 3".to_string(),
            }),
        );
        let (b, _) = fake(None, Ok(SeekOutcome::Unsupported("keeps no position")));
        let (c, _) = fake(None, Err("broker unreachable"));
        let mut sources = vec![a, b, c];

        let err = apply_seeks(&client, "w", &ids, &[0, 1, 2], &mut sources)
            .await
            .expect_err("a seek error fails the start");
        assert!(err.to_string().contains("broker unreachable"), "{err}");
        // `a` and `b` settled before `c` failed; `c` stays queued for the next start.
        assert_eq!(a_seen.lock().unwrap().len(), 1);
        assert!(a_seen.lock().unwrap()[0].is_origin());
        assert!(client.pending_seek("w", "c").await.unwrap().is_some());

        // A second pass calls only what is still pending.
        let seeks = client.seek_states("w", &ids).await.unwrap();
        assert_eq!(seeks[0].state, SeekState::Rewound);
        assert_eq!(seeks[1].state, SeekState::Unsupported);
        assert_eq!(seeks[1].reason.as_deref(), Some("keeps no position"));
        assert_eq!(seeks[2].state, SeekState::Pending);
        let (c_retry, c_seen) = fake(None, Ok(SeekOutcome::Unsupported("later")));
        let mut sources = vec![
            fake(None, Err("not called")).0,
            fake(None, Err("not called")).0,
            c_retry,
        ];
        apply_seeks(&client, "w", &ids, &[0, 1, 2], &mut sources)
            .await
            .expect("only the pending seek runs");
        assert_eq!(c_seen.lock().unwrap().len(), 1);
    }
}
