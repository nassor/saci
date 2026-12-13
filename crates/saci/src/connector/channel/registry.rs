//! [`ChannelRegistry`]: the name-keyed [`ChannelBridge`] pairing a
//! `ChannelSink` in one workflow with a `ChannelSource` in another over one
//! shared `tokio::sync::mpsc` pair.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use tokio::sync::mpsc;

use crate::connector::ChannelBridge;
use crate::error::SaciError;
use crate::io::{Sink, Source};

use crate::connector::channel::{ChannelSink, ChannelSource};

/// The channels of one named slot that no half owns yet.
///
/// The slot never keeps a sender a live sink could hold: a sink that ends
/// while its receiver is still queued here must leave the channel closed, so
/// the source that later claims the receiver reads what the sink wrote and
/// then sees EOF rather than waiting on a sender nobody will drop.
pub(crate) struct SlotEndpoints {
    /// A sender a `ChannelSource` made together with its own receiver, held
    /// only until the sink claims it.
    pub(crate) parked_tx: Option<mpsc::Sender<RecordBatch>>,
    /// Receivers a sink installed that no source has claimed, oldest first.
    ///
    /// One per sink run: a source drains each to its end before moving to the
    /// next, so runs reach it in the order they were written.
    pub(crate) unclaimed: VecDeque<mpsc::Receiver<RecordBatch>>,
}

impl SlotEndpoints {
    /// Install a fresh channel for a sink, queue its receiver behind the
    /// unclaimed ones, and return its sender.
    fn install_pair(&mut self, buffer: usize) -> mpsc::Sender<RecordBatch> {
        // A run that wrote nothing and ended has nothing left to deliver, and
        // a producer that runs on a schedule would otherwise queue one of
        // these per run for as long as no source starts.
        self.unclaimed
            .retain(|rx| !(rx.is_closed() && rx.is_empty()));
        let (tx, rx) = mpsc::channel(buffer);
        self.unclaimed.push_back(rx);
        tx
    }
}

/// Shared pairing slot for one named channel across workflow restarts.
///
/// Tracks whether each half is currently alive via `sink_active` and
/// `source_active`, and holds what a half that starts later needs to find its
/// peer under `endpoints`.
pub(crate) struct ChannelSlot {
    schema: Arc<Schema>,
    buffer: usize,
    pub(crate) sink_active: AtomicBool,
    pub(crate) source_active: AtomicBool,
    pub(crate) endpoints: Mutex<SlotEndpoints>,
}

impl ChannelSlot {
    fn new(schema: Arc<Schema>, buffer: usize) -> Self {
        Self {
            schema,
            buffer,
            sink_active: AtomicBool::new(false),
            source_active: AtomicBool::new(false),
            endpoints: Mutex::new(SlotEndpoints {
                parked_tx: None,
                unclaimed: VecDeque::new(),
            }),
        }
    }

    /// The receiver a sink installed after the one a source just finished
    /// reading, so the source carries on with the sink's next run.
    pub(crate) fn take_next_rx(&self) -> Option<mpsc::Receiver<RecordBatch>> {
        self.endpoints
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .unclaimed
            .pop_front()
    }

    /// Replace a sink's sender when its receiver is gone: with the one a
    /// source that started since parked, else with a fresh channel for the
    /// next source to claim. Returns whether `tx` was replaced.
    pub(crate) fn refresh_tx(&self, tx: &mut mpsc::Sender<RecordBatch>) -> bool {
        if !tx.is_closed() {
            return false;
        }
        let mut ep = self
            .endpoints
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *tx = match ep.parked_tx.take() {
            Some(parked) => parked,
            None => ep.install_pair(self.buffer),
        };
        true
    }

    /// Whether nothing holds or awaits this slot's channels: no half is live,
    /// no sender is parked and every queued run has ended with nothing left.
    fn is_idle(&self) -> bool {
        if self.sink_active.load(Ordering::SeqCst) || self.source_active.load(Ordering::SeqCst) {
            return false;
        }
        let ep = self
            .endpoints
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        ep.parked_tx.is_none()
            && ep
                .unclaimed
                .iter()
                .all(|rx| rx.is_closed() && rx.is_empty())
    }

    /// Called on `ChannelSink::drop`. The sink's own sender drops with it, so
    /// the slot has nothing to release but the active flag.
    pub(crate) fn release_sink(&self) {
        self.sink_active.store(false, Ordering::SeqCst);
    }

    /// Called on `ChannelSource::drop` with the receiver it still holds.
    ///
    /// A sender parked for the dropped source has no reader, so it goes. The
    /// receiver goes back to the front of the queue unless it is closed and
    /// empty: a sink may still write to it and a batch may be queued in it, and
    /// the next source, started by a restart, must find both rather than a
    /// dead channel.
    pub(crate) fn release_source(&self, rx: Option<mpsc::Receiver<RecordBatch>>) {
        let mut ep = self
            .endpoints
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        ep.parked_tx = None;
        if let Some(rx) = rx
            && !(rx.is_closed() && rx.is_empty())
        {
            ep.unclaimed.push_front(rx);
        }
        drop(ep);
        self.source_active.store(false, Ordering::SeqCst);
    }
}

/// Name-keyed registry resolving each channel name's `ChannelSink` and
/// `ChannelSource` to the two ends of one shared `mpsc` pair.
///
/// Register one instance with [`ServiceBuilder::channels`]
/// (under the service, `connector-channel` registers a default instance
/// automatically); the channel factories reach it through
/// [`ConnectorContext::channels`](crate::connector::ConnectorContext::channels).
///
/// [`ServiceBuilder::channels`]: crate::service::ServiceBuilder::channels
#[derive(Default)]
pub struct ChannelRegistry {
    entries: Mutex<HashMap<String, Arc<ChannelSlot>>>,
}

fn schema_mismatch(name: &str) -> SaciError {
    SaciError::configuration(format!(
        "channel '{name}': the paired ChannelSource and ChannelSink declare different schemas"
    ))
}

fn buffer_mismatch(name: &str, buffer: usize, other: usize) -> SaciError {
    SaciError::configuration(format!(
        "channel '{name}': buffer {buffer} differs from the paired half's buffer {other}"
    ))
}

impl ChannelRegistry {
    /// The slot for `name`, with the half `active` picks marked live.
    ///
    /// An idle slot whose schema or buffer differs is replaced by one built
    /// from the new pair, so a reload may change both. The whole claim runs
    /// under the registry lock, so no half can claim a slot that is being
    /// replaced.
    fn claim(
        &self,
        name: &str,
        schema: &Arc<Schema>,
        buffer: usize,
        active: fn(&ChannelSlot) -> &AtomicBool,
        half: &str,
    ) -> Result<Arc<ChannelSlot>, SaciError> {
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let slot = entries
            .entry(name.to_string())
            .and_modify(|slot| {
                if (slot.schema != *schema || slot.buffer != buffer) && slot.is_idle() {
                    *slot = Arc::new(ChannelSlot::new(Arc::clone(schema), buffer));
                }
            })
            .or_insert_with(|| Arc::new(ChannelSlot::new(Arc::clone(schema), buffer)));
        if slot.schema != *schema {
            return Err(schema_mismatch(name));
        }
        if slot.buffer != buffer {
            return Err(buffer_mismatch(name, buffer, slot.buffer));
        }
        if active(slot)
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Err(SaciError::configuration(format!(
                "channel '{name}': more than one {half} declared"
            )));
        }
        Ok(Arc::clone(slot))
    }
}

impl ChannelBridge for ChannelRegistry {
    fn sink(
        &self,
        name: &str,
        schema: Arc<Schema>,
        buffer: usize,
    ) -> Result<Box<dyn Sink>, SaciError> {
        let slot = self.claim(name, &schema, buffer, |s| &s.sink_active, "ChannelSink")?;
        let tx = {
            let mut ep = slot
                .endpoints
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match ep.parked_tx.take() {
                // A source started first and made the pair this sink completes.
                Some(tx) => tx,
                None => ep.install_pair(buffer),
            }
        };
        Ok(Box::new(ChannelSink::with_slot(schema, buffer, tx, slot)))
    }

    fn source(
        &self,
        name: &str,
        schema: Arc<Schema>,
        buffer: usize,
    ) -> Result<Box<dyn Source>, SaciError> {
        let slot = self.claim(name, &schema, buffer, |s| &s.source_active, "ChannelSource")?;
        let rx = {
            let mut ep = slot
                .endpoints
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match ep.unclaimed.pop_front() {
                Some(rx) => rx,
                None => {
                    // No sink has installed a channel, so this source makes
                    // one and parks its sender for the sink that follows.
                    let (tx, rx) = mpsc::channel(buffer);
                    ep.parked_tx = Some(tx);
                    rx
                }
            }
        };
        Ok(Box::new(ChannelSource::with_slot(schema, rx, slot)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field};
    use std::time::Duration;

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
    }

    fn batch(schema: Arc<Schema>) -> RecordBatch {
        RecordBatch::try_new(
            schema,
            vec![Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3]))],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn sink_first_then_source_pairs_and_carries_data() {
        let registry = ChannelRegistry::default();
        let mut sink = registry.sink("bridge", schema(), 4).expect("sink half");
        let mut source = registry.source("bridge", schema(), 4).expect("source half");

        sink.write_batch(&batch(schema())).await.expect("write");
        drop(sink);

        let received = source.next_batch().await.expect("recv").expect("a batch");
        assert_eq!(received.num_rows(), 3);
        assert!(
            source.next_batch().await.expect("recv").is_none(),
            "EOF after sink drop"
        );
    }

    #[tokio::test]
    async fn source_first_then_sink_pairs_and_carries_data() {
        let registry = ChannelRegistry::default();
        let mut source = registry.source("bridge", schema(), 4).expect("source half");
        let mut sink = registry.sink("bridge", schema(), 4).expect("sink half");

        sink.write_batch(&batch(schema())).await.expect("write");
        drop(sink);

        let received = source.next_batch().await.expect("recv").expect("a batch");
        assert_eq!(received.num_rows(), 3);
    }

    #[test]
    fn a_second_sink_for_the_same_name_is_a_configuration_error() {
        let registry = ChannelRegistry::default();
        let _first = registry.sink("bridge", schema(), 4).expect("first sink");
        let err = registry
            .sink("bridge", schema(), 4)
            .err()
            .expect("a second ChannelSink must be rejected");
        assert_eq!(err.category(), "configuration");
        assert!(err.message().contains("more than one ChannelSink declared"));
    }

    #[test]
    fn a_second_source_for_the_same_name_is_a_configuration_error() {
        let registry = ChannelRegistry::default();
        let _first = registry
            .source("bridge", schema(), 4)
            .expect("first source");
        let err = registry
            .source("bridge", schema(), 4)
            .err()
            .expect("a second ChannelSource must be rejected");
        assert_eq!(err.category(), "configuration");
        assert!(
            err.message()
                .contains("more than one ChannelSource declared")
        );
    }

    #[test]
    fn mismatched_schema_between_the_two_halves_is_a_configuration_error() {
        let registry = ChannelRegistry::default();
        let other_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let _sink = registry.sink("bridge", schema(), 4).expect("sink half");
        let err = registry
            .source("bridge", other_schema, 4)
            .err()
            .expect("mismatched schema must be rejected");
        assert_eq!(err.category(), "configuration");
        assert!(err.message().contains("declare different schemas"));
    }

    #[test]
    fn mismatched_buffer_between_the_two_halves_is_a_configuration_error() {
        let registry = ChannelRegistry::default();
        let _sink = registry.sink("bridge", schema(), 4).expect("sink half");
        let err = registry
            .source("bridge", schema(), 8)
            .err()
            .expect("mismatched buffer must be rejected");
        assert_eq!(err.category(), "configuration");
        assert!(err.message().contains("buffer 8 differs from"));
    }

    #[test]
    fn an_idle_channel_is_rebuilt_with_a_new_schema_and_buffer() {
        let registry = ChannelRegistry::default();
        drop(registry.sink("bridge", schema(), 4).expect("sink half"));
        drop(registry.source("bridge", schema(), 4).expect("source half"));

        let other_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let _sink = registry
            .sink("bridge", Arc::clone(&other_schema), 8)
            .expect("an idle slot takes the new schema and buffer");
        let _source = registry
            .source("bridge", other_schema, 8)
            .expect("the source pairs with the rebuilt slot");
    }

    #[tokio::test]
    async fn a_channel_with_queued_batches_keeps_its_schema() {
        let registry = ChannelRegistry::default();
        let mut sink = registry.sink("bridge", schema(), 4).expect("sink half");
        sink.write_batch(&batch(schema())).await.expect("write");
        drop(sink);

        let other_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let err = registry
            .source("bridge", other_schema, 4)
            .err()
            .expect("queued batches carry the old schema");
        assert!(err.message().contains("declare different schemas"));
    }

    #[test]
    fn distinct_names_do_not_interact() {
        let registry = ChannelRegistry::default();
        let _a_sink = registry.sink("a", schema(), 4).expect("a sink");
        let _b_sink = registry.sink("b", schema(), 4).expect("b sink");
        let _a_source = registry.source("a", schema(), 4).expect("a source");
        let _b_source = registry.source("b", schema(), 4).expect("b source");
    }

    #[tokio::test]
    async fn channel_restarts_preserve_flow_across_single_and_dual_rebuilds() {
        let registry = ChannelRegistry::default();

        // 1. Initial sink + source pair.
        let mut sink = registry.sink("bridge", schema(), 4).expect("sink1");
        let mut source = registry.source("bridge", schema(), 4).expect("source1");
        sink.write_batch(&batch(schema())).await.unwrap();
        assert_eq!(source.next_batch().await.unwrap().unwrap().num_rows(), 3);

        // 2. Sink-only restart while source remains alive.
        drop(sink);
        assert!(
            source.next_batch().await.unwrap().is_none(),
            "old source sees EOF while sink is down"
        );
        let mut sink2 = registry.sink("bridge", schema(), 4).expect("sink2");
        sink2.write_batch(&batch(schema())).await.unwrap();
        assert_eq!(
            source.next_batch().await.unwrap().unwrap().num_rows(),
            3,
            "existing source swaps seamlessly to restarted sink"
        );

        // 3. Source-only restart while sink2 remains alive.
        drop(source);
        let mut source2 = registry.source("bridge", schema(), 4).expect("source2");
        sink2.write_batch(&batch(schema())).await.unwrap();
        assert_eq!(
            source2.next_batch().await.unwrap().unwrap().num_rows(),
            3,
            "restarted source receives batches from live sink2"
        );

        // 4. Simultaneous dual rebuild where new source builds before old sink drops.
        let sink3 = registry.sink("bridge", schema(), 4);
        assert!(sink3.is_err(), "cannot create sink3 before sink2 drops");
        drop(source2);
        let mut source3 = registry.source("bridge", schema(), 4).expect("source3");
        drop(sink2);
        let mut sink3 = registry.sink("bridge", schema(), 4).expect("sink3");
        sink3.write_batch(&batch(schema())).await.unwrap();
        assert_eq!(source3.next_batch().await.unwrap().unwrap().num_rows(), 3);
    }

    /// A sink that wrote and finished before any source existed leaves its
    /// batches queued behind a receiver the registry still owns. The slot
    /// must not keep a sender alive for it, or the source that claims the
    /// receiver reads the batches and then waits for a sender nobody will
    /// ever drop.
    #[tokio::test]
    async fn a_sink_that_finished_before_any_source_gives_the_source_its_batch_then_eof() {
        let registry = ChannelRegistry::default();
        let mut sink = registry.sink("bridge", schema(), 4).expect("sink half");
        sink.write_batch(&batch(schema())).await.expect("write");
        drop(sink);

        let mut source = registry.source("bridge", schema(), 4).expect("source half");
        let first = tokio::time::timeout(Duration::from_secs(2), source.next_batch())
            .await
            .expect("the queued batch must arrive")
            .expect("recv");
        assert_eq!(first.expect("a batch").num_rows(), 3);
        let end = tokio::time::timeout(Duration::from_secs(2), source.next_batch())
            .await
            .expect("the source must see EOF once the finished sink's batches are drained")
            .expect("recv");
        assert!(end.is_none(), "EOF after the only sink run ended");
    }

    /// Two producer runs that both finish before the consumer starts queue in
    /// order, and the consumer drains the first run, then the second, then ends.
    #[tokio::test]
    async fn successive_sink_runs_before_any_source_are_delivered_in_order() {
        let registry = ChannelRegistry::default();
        let schema = schema();
        let first = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(arrow_array::Int64Array::from(vec![1]))],
        )
        .unwrap();
        let second = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(arrow_array::Int64Array::from(vec![2, 3]))],
        )
        .unwrap();

        let mut run1 = registry.sink("bridge", schema.clone(), 4).expect("run 1");
        run1.write_batch(&first).await.unwrap();
        drop(run1);
        let mut run2 = registry.sink("bridge", schema.clone(), 4).expect("run 2");
        run2.write_batch(&second).await.unwrap();
        drop(run2);

        let mut source = registry.source("bridge", schema, 4).expect("source half");
        let mut rows = Vec::new();
        while let Some(b) = tokio::time::timeout(Duration::from_secs(2), source.next_batch())
            .await
            .expect("the source must reach EOF")
            .expect("recv")
        {
            rows.push(b.num_rows());
        }
        assert_eq!(rows, vec![1, 2], "both runs delivered, oldest first");
    }

    #[tokio::test]
    async fn a_batch_queued_for_a_released_source_reaches_the_next_one() {
        let registry = ChannelRegistry::default();
        let mut sink = registry.sink("bridge", schema(), 4).expect("sink half");
        let source = registry.source("bridge", schema(), 4).expect("source half");

        // The consumer restarts while the producer keeps writing: the batch is
        // queued for a source that never read it.
        sink.write_batch(&batch(schema())).await.expect("write");
        drop(source);

        let mut next = registry.source("bridge", schema(), 4).expect("next source");
        let received = tokio::time::timeout(Duration::from_secs(2), next.next_batch())
            .await
            .expect("the queued batch must not be lost")
            .expect("recv")
            .expect("a batch");
        assert_eq!(received.num_rows(), 3);
    }

    #[tokio::test]
    async fn a_source_released_while_holding_the_next_runs_receiver_gives_it_back() {
        let registry = ChannelRegistry::default();
        let mut run1 = registry.sink("bridge", schema(), 4).expect("run 1");
        let mut old = registry.source("bridge", schema(), 4).expect("source half");
        run1.write_batch(&batch(schema())).await.expect("write");
        drop(run1);
        assert_eq!(old.next_batch().await.unwrap().unwrap().num_rows(), 3);

        // The next run installs its channel, and the old source, at EOF on the
        // first, claims it while it waits for data.
        let mut run2 = registry.sink("bridge", schema(), 4).expect("run 2");
        assert!(
            tokio::time::timeout(Duration::from_millis(50), old.next_batch())
                .await
                .is_err(),
            "the old source waits on the new run's channel"
        );

        // The run writes, then the old source is released before it reads.
        run2.write_batch(&batch(schema())).await.expect("write");
        drop(old);

        let mut new = registry.source("bridge", schema(), 4).expect("new source");
        let received = tokio::time::timeout(Duration::from_secs(2), new.next_batch())
            .await
            .expect("the batch written to the released source must not be lost")
            .expect("recv")
            .expect("a batch");
        assert_eq!(received.num_rows(), 3);
    }
}
