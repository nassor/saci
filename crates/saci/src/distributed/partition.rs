//! Arrow-IPC-native partition source traits and claim types.
//!
//! [`PartitionSource`] claims slices (row ranges) of a replicated master
//! `RecordBatch`. Each claim is uniquely identified by a `Uuid` and has a
//! lease that must be renewed before it expires.

use std::io::Cursor;
use std::ops::Range;
use std::time::Instant;

use arrow_array::RecordBatch;
use arrow_ipc::reader::StreamReader;
use arrow_select::concat::concat_batches;
use async_trait::async_trait;
use uuid::Uuid;

use crate::{SaciError, SaciResult};

/// Hard cap on the Arrow IPC bytes of a single persisted payload: the master
/// batch a partition source registers, and one stage checkpoint, since this
/// value is the
/// [`CheckpointStore::max_checkpoint_bytes`](crate::distributed::checkpoint::CheckpointStore::max_checkpoint_bytes)
/// default.
///
/// Payloads above this limit are rejected before they are written; consumers
/// that produce larger batches must split them first. Both halves travel
/// inside a raft log entry in cluster mode, which is where the limit comes
/// from.
pub const MAX_LOG_ENTRY_BYTES: usize = 1024 * 1024; // 1 MiB

/// A granted claim on a row-range slice of a replicated master `RecordBatch`.
///
/// The runner holds this while processing. It must renew the lease before
/// `lease_expires_at` or the batch may be reclaimed by another instance.
///
/// ## Invariants
///
/// - `row_range.start < row_range.end <= master_batch.total_rows`.
/// - `lease_expires_at` is unix milliseconds; compare with
///   `SystemTime::now()` in millis.
/// - `claimed_at` is a monotonic [`Instant`] stamped at claim-grant time on
///   the local runner. Use it for renewal-threshold decisions instead of
///   wall-clock comparisons to avoid NTP skew.
#[derive(Debug, Clone)]
pub struct BatchClaim {
    /// Stable identifier for the master batch this claim belongs to.
    pub batch_id: u64,
    /// Name of the Arrow component in the [`Dataset`](crate::Dataset).
    pub component: String,
    /// Half-open row-range `[start, end)` within the master batch.
    pub row_range: Range<u32>,
    /// Schema version identifier for the master batch.
    ///
    /// Followers should reject or upgrade if they run an older binary.
    pub schema_id: u32,
    /// Unique identifier for this specific claim grant.
    pub claim_id: Uuid,
    /// The runner instance that holds this claim.
    pub instance_id: Uuid,
    /// Lease expiry time in unix milliseconds (wall-clock).
    ///
    /// The state machine uses this for deterministic expiry decisions.
    /// Local runner code should prefer `claimed_at` + `lease_ttl_millis`
    /// for renewal checks to avoid NTP skew.
    pub lease_expires_at: u64,
    /// Lease TTL in milliseconds as granted by the state machine.
    ///
    /// Used to compute the renewal threshold without wall-clock dependency.
    pub lease_ttl_millis: u64,
    /// Monotonic instant when this claim was received by the local runner.
    ///
    /// Not serialized; stamped at claim-grant time on the local process.
    /// Use `claimed_at.elapsed()` for renewal decisions.
    pub claimed_at: Instant,
}

/// Source of Arrow-columnar work batches for distributed processing.
///
/// Implementations coordinate across instances to ensure at-most-one claim
/// per row range at any given time. [`RedbSharedStore`](crate::distributed::RedbSharedStore)
/// does it by proposing the claim through raft, where the state machine
/// rejects a range that overlaps a live one.
///
/// ## Lease contract
///
/// A runner MUST stop processing immediately if [`renew_claim`](Self::renew_claim)
/// returns an error. Continuing after a lease failure breaks the at-most-once
/// processing guarantee and can corrupt downstream state.
///
/// ## Example
///
/// ```no_run
/// # #[cfg(feature = "distributed")]
/// # {
/// use saci::distributed::partition::PartitionSource;
///
/// async fn process_all(source: &impl PartitionSource) -> saci::SaciResult<()> {
///     let instance = uuid::Uuid::now_v7();
///     while let Some(claim) = source.claim_next_batch(instance).await? {
///         // … process …
///         source.ack_claim(claim.claim_id, claim.instance_id).await?;
///     }
///     Ok(())
/// }
/// # }
/// ```
#[async_trait]
pub trait PartitionSource: Send + Sync {
    /// Claim the next available row-range batch, if any.
    ///
    /// Returns `Ok(None)` when no pending batches are available.
    async fn claim_next_batch(&self, instance_id: Uuid) -> SaciResult<Option<BatchClaim>>;

    /// Renew the lease on an existing claim.
    ///
    /// # Critical behaviour
    ///
    /// The runner MUST stop processing if this returns an error.
    async fn renew_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<u64>;

    /// Acknowledge that processing completed successfully.
    ///
    /// After a successful ack the row range is marked completed and will not
    /// be reclaimed.
    async fn ack_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<()>;

    /// Release a claim back to the pending pool for retry.
    ///
    /// Called when the runner decides it cannot complete the batch (e.g. after
    /// a fatal system error that is not retried).
    async fn release_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<()>;

    /// Query whether the runner should attempt to renew its lease now.
    ///
    /// Returns `true` when less than 30 % of the lease TTL (or 10 s, whichever
    /// is smaller) remains. The default impl uses `claim.claimed_at.elapsed()`
    /// against `claim.lease_ttl_millis` so the decision is immune to NTP steps.
    fn should_renew(&self, claim: &BatchClaim) -> bool {
        let elapsed_ms = claim.claimed_at.elapsed().as_millis() as u64;
        let remaining_ms = claim.lease_ttl_millis.saturating_sub(elapsed_ms);
        let threshold = (claim.lease_ttl_millis * 3 / 10).min(10_000);
        remaining_ms < threshold
    }

    /// Sweep expired leases: reset any `Claimed` row-range whose lease has
    /// expired before `now_millis` back to `Pending` so another runner can
    /// reclaim it.
    ///
    /// Returns the number of claims freed. The default implementation is a
    /// no-op (returns `Ok(0)`) for sources that do not support expiry sweeps.
    /// [`RedbSharedStore`](crate::distributed::RedbSharedStore) overrides it
    /// with `ConsensusCommand::ReclaimExpired`.
    async fn reclaim_expired(&self, _now_millis: u64) -> SaciResult<u32> {
        Ok(0)
    }

    /// Disqualify a master batch no runner can process, so it is never
    /// claimed again.
    ///
    /// [`DistributedRunner`](crate::distributed::runner::DistributedRunner)
    /// calls it after `RunnerConfig::max_claim_releases` consecutive releases
    /// of the batch's claims. The default implementation cannot poison and
    /// returns an error, which the runner logs; the batch stays claimable and
    /// the runner keeps backing off between releases. A source that keeps
    /// batches overrides it.
    ///
    /// # Errors
    ///
    /// Returns an error when the store cannot record the poisoning, and always
    /// from the default implementation.
    async fn poison_batch(&self, _batch_id: u64) -> SaciResult<()> {
        Err(crate::SaciError::configuration(
            "this partition source cannot poison batches",
        ))
    }

    /// Load the rows `claim` covers from the master batch this store holds.
    ///
    /// `Ok(None)` means the store keeps no payload for the batch, so the
    /// caller's world factory supplies the data. The default implementation
    /// returns `Ok(None)`, which suits a source fed by an external data hook.
    ///
    /// # Errors
    ///
    /// Returns an error when a payload exists but its rows cannot be produced:
    /// the master batch is missing, its bytes do not decode, or the claimed
    /// range runs past its rows. The caller must not ack such a claim.
    async fn load_claimed_batch(&self, _claim: &BatchClaim) -> SaciResult<Option<RecordBatch>> {
        Ok(None)
    }
}

/// Decode a master batch's stored IPC bytes and slice rows
/// `[row_start, row_end)`.
///
/// Empty `ipc_bytes` means the batch carries no payload and returns `Ok(None)`.
/// The bytes are read as an Arrow IPC stream first, then as a
/// [`Dataset`](crate::dataset::Dataset) IPC image holding `component`.
///
/// # Errors
///
/// Returns [`SaciError::Store`] when non-empty bytes decode as neither form, when
/// the stream decode panics (a malformed buffer span the Arrow reader asserts
/// on), when a dataset image lacks `component`, or when `row_end` exceeds the
/// batch's rows.
pub(crate) fn decode_master_batch_slice(
    component: &str,
    ipc_bytes: &[u8],
    row_start: u32,
    row_end: u32,
) -> SaciResult<Option<RecordBatch>> {
    if ipc_bytes.is_empty() {
        return Ok(None);
    }
    let full = if let Ok(reader) = StreamReader::try_new(Cursor::new(ipc_bytes), None) {
        // `AssertUnwindSafe` is sound: a panic ends this decode with `Err`,
        // and nothing outside the closure observes the reader afterwards.
        let decoded = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let schema = reader.schema();
            let mut parts = Vec::new();
            for item in reader {
                parts.push(item.map_err(|e| {
                    SaciError::store(format!("master batch IPC stream decode failed: {e}"))
                })?);
            }
            if parts.len() == 1 {
                Ok(parts.pop().expect("len == 1"))
            } else {
                concat_batches(&schema, &parts)
                    .map_err(|e| SaciError::store(format!("master batch IPC concat failed: {e}")))
            }
        }));
        match decoded {
            Ok(batch) => batch?,
            Err(payload) => {
                return Err(SaciError::store(format!(
                    "master batch IPC stream decode panicked: {}",
                    crate::dataset::panic_payload_message(&*payload)
                )));
            }
        }
    } else if let Ok(dataset) = crate::dataset::Dataset::read_ipc(&mut &*ipc_bytes) {
        dataset.batch_named(component).cloned().map_err(|_| {
            SaciError::store(format!(
                "master batch dataset image holds no component '{component}'"
            ))
        })?
    } else {
        return Err(SaciError::store(
            "master batch payload is neither an Arrow IPC stream nor a dataset image",
        ));
    };

    let total = full.num_rows();
    if row_end as usize > total {
        return Err(SaciError::store(format!(
            "claim row range {row_start}..{row_end} exceeds master batch rows {total}"
        )));
    }
    let start = row_start as usize;
    Ok(Some(
        full.slice(start, (row_end as usize).saturating_sub(start)),
    ))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    /// Build a claim with `claimed_at` set so that `elapsed()` is approximately
    /// `elapsed_ms` milliseconds when the test runs.
    fn make_claim_elapsed(elapsed_ms: u64, lease_ttl_millis: u64) -> BatchClaim {
        BatchClaim {
            batch_id: 1,
            component: "orders".to_string(),
            row_range: 0..100,
            schema_id: 1,
            claim_id: Uuid::now_v7(),
            instance_id: Uuid::now_v7(),
            lease_expires_at: 0, // unused by default impl
            lease_ttl_millis,
            claimed_at: Instant::now() - Duration::from_millis(elapsed_ms),
        }
    }

    struct DummySource;

    #[async_trait]
    impl PartitionSource for DummySource {
        async fn claim_next_batch(&self, _: Uuid) -> SaciResult<Option<BatchClaim>> {
            Ok(None)
        }
        async fn renew_claim(&self, _: Uuid, _: Uuid) -> SaciResult<u64> {
            Ok(0)
        }
        async fn ack_claim(&self, _: Uuid, _: Uuid) -> SaciResult<()> {
            Ok(())
        }
        async fn release_claim(&self, _: Uuid, _: Uuid) -> SaciResult<()> {
            Ok(())
        }
    }

    #[test]
    fn test_should_renew_when_expiry_near() {
        let src = DummySource;
        // TTL=90s, 89s elapsed → 1s remaining → threshold=10s → renew.
        assert!(src.should_renew(&make_claim_elapsed(89_000, 90_000)));
        // TTL=90s, 1s elapsed → 89s remaining → well above 10s threshold → no renew.
        assert!(!src.should_renew(&make_claim_elapsed(1_000, 90_000)));
    }

    /// The `should_renew` threshold formula across several TTLs.
    #[test]
    fn test_should_renew_math_fixed() {
        let src = DummySource;

        // TTL=10s → threshold=3s. 8s elapsed → 2s remaining: renew.
        assert!(src.should_renew(&make_claim_elapsed(8_000, 10_000)));
        // TTL=10s, 6s elapsed → 4s remaining → above 3s threshold: no renew.
        assert!(!src.should_renew(&make_claim_elapsed(6_000, 10_000)));

        // TTL=30s → threshold=9s. 22s elapsed → 8s remaining: renew.
        assert!(src.should_renew(&make_claim_elapsed(22_000, 30_000)));
        assert!(!src.should_renew(&make_claim_elapsed(20_000, 30_000)));

        // TTL=90s → threshold=10s (capped). 81s elapsed → 9s remaining: renew.
        assert!(src.should_renew(&make_claim_elapsed(81_000, 90_000)));
        assert!(!src.should_renew(&make_claim_elapsed(79_000, 90_000)));

        // TTL=300s → threshold=10s (capped). 291s elapsed → 9s remaining: renew.
        assert!(src.should_renew(&make_claim_elapsed(291_000, 300_000)));
        assert!(!src.should_renew(&make_claim_elapsed(289_000, 300_000)));
    }

    /// Just-issued claim must not trigger renewal.
    #[test]
    fn test_renew_not_triggered_when_plenty_remaining() {
        let src = DummySource;
        assert!(!src.should_renew(&make_claim_elapsed(1_000, 90_000)));
    }

    /// Just inside the threshold triggers renewal; at the boundary does not.
    #[test]
    fn test_renew_triggered_at_threshold() {
        let src = DummySource;
        assert!(src.should_renew(&make_claim_elapsed(80_001, 90_000)));
        assert!(!src.should_renew(&make_claim_elapsed(80_000, 90_000)));
    }

    #[test]
    fn test_arrow_batch_claim_clone() {
        let id = Uuid::now_v7();
        let inst = Uuid::now_v7();
        let a = BatchClaim {
            batch_id: 1,
            component: "test".to_string(),
            row_range: 0..50,
            schema_id: 2,
            claim_id: id,
            instance_id: inst,
            lease_expires_at: 9999,
            lease_ttl_millis: 90_000,
            claimed_at: Instant::now(),
        };
        let b = a.clone();
        assert_eq!(a.batch_id, b.batch_id);
        assert_eq!(a.claim_id, b.claim_id);
        assert_eq!(a.lease_ttl_millis, b.lease_ttl_millis);
    }

    #[test]
    fn test_max_log_entry_bytes_is_one_mib() {
        assert_eq!(MAX_LOG_ENTRY_BYTES, 1_048_576);
    }

    fn ipc_stream(batch: &RecordBatch) -> Vec<u8> {
        let mut buf = Vec::new();
        let mut writer =
            arrow_ipc::writer::StreamWriter::try_new(&mut buf, &batch.schema()).unwrap();
        writer.write(batch).unwrap();
        writer.finish().unwrap();
        drop(writer);
        buf
    }

    #[test]
    fn decode_master_batch_slice_rejects_garbage_and_out_of_range() {
        use std::sync::Arc;

        use arrow_array::Int64Array;
        use arrow_schema::{DataType, Field, Schema};

        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from(vec![10, 20, 30, 40]))],
        )
        .unwrap();
        let bytes = ipc_stream(&batch);

        assert!(decode_master_batch_slice("c", &[], 0, 4).unwrap().is_none());

        let slice = decode_master_batch_slice("c", &bytes, 1, 3)
            .unwrap()
            .expect("payload present");
        let values = slice
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.values(), &[20, 30]);

        let garbage = decode_master_batch_slice("c", &[0u8; 64], 0, 4).unwrap_err();
        assert!(matches!(garbage, SaciError::Store(_)), "{garbage}");

        let past_end = decode_master_batch_slice("c", &bytes, 2, 5).unwrap_err();
        assert!(
            past_end
                .to_string()
                .contains("claim row range 2..5 exceeds master batch rows 4"),
            "{past_end}"
        );
    }

    /// A buffer span past its message body makes the Arrow reader assert; the
    /// decode must return an error instead of unwinding into the runner.
    #[test]
    fn decode_master_batch_slice_errors_on_overrunning_buffer() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../packages/arrow-ipc-conformance/vectors/buffer_overruns_body.saci");
        let vector = std::fs::read(&path)
            .unwrap_or_else(|e| panic!("read conformance vector {}: {e}", path.display()));
        let len = u32::from_le_bytes(vector[..4].try_into().unwrap()) as usize;
        let frame = &vector[4..4 + len];
        assert!(decode_master_batch_slice("c", frame, 0, 1).is_err());
    }
}
