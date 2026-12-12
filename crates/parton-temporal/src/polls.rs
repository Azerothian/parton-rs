//! Whether the workers' polls are succeeding, from the SDK's own metrics.
//!
//! The Temporal SDK (1.3) keeps a worker's last successful poll time
//! internally (it only reports it to the server in worker heartbeats), so
//! the slice reads the same thing from the metrics the SDK records through
//! the runtime's meter:
//!
//! * `num_pollers`: polls in flight, per poller type;
//! * `workflow_task_queue_poll_succeed`, `workflow_task_queue_poll_empty`,
//!   `activity_task_received`, `activity_poll_no_task`, `nexus_poll_no_task`:
//!   a poll finished (with or without a task);
//! * `worker_task_slots_available` / `worker_task_slots_used`: a poller takes
//!   a free slot *before* it polls, so while every slot holds a running task
//!   no poll is in flight and none finishes, and that is not a fault.
//!
//! [`PollMeter`] wraps the meter (yours, or a no-op one) and feeds a
//! [`PollTracker`]; everything still reaches the wrapped meter.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use temporalio_common::telemetry::metrics::{
    CoreMeter, Counter, CounterBase, Gauge, GaugeBase, GaugeF64, Histogram, HistogramDuration,
    HistogramF64, MetricAttributable, MetricAttributes, MetricParameters, NewAttributes,
    NoOpCoreMeter, UpDownCounter,
};

const POLLERS: &str = "num_pollers";
const SLOTS_AVAILABLE: &str = "worker_task_slots_available";
const SLOTS_USED: &str = "worker_task_slots_used";
const POLL_FINISHED: [&str; 5] = [
    "workflow_task_queue_poll_succeed",
    "workflow_task_queue_poll_empty",
    "activity_task_received",
    "activity_poll_no_task",
    "nexus_poll_no_task",
];

/// The name without the SDK's prefix (`temporal_` by default).
fn base_name(name: &str) -> &str {
    POLL_FINISHED
        .iter()
        .chain(&[POLLERS, SLOTS_AVAILABLE, SLOTS_USED])
        .find(|n| name.ends_with(*n))
        .copied()
        .unwrap_or(name)
}

const UNSET: u64 = u64::MAX;

struct SlotCounters {
    available: AtomicU64,
    used: AtomicU64,
}

impl SlotCounters {
    fn new() -> Self {
        SlotCounters {
            available: AtomicU64::new(UNSET),
            used: AtomicU64::new(UNSET),
        }
    }
}

#[derive(Default)]
struct GaugeRegistry {
    /// Polls in flight, by the gauge's attributes (poller type, queue).
    in_flight: HashMap<String, Arc<AtomicU64>>,
    /// `(available, used)` task slots, by the gauges' attributes.
    slots: HashMap<String, Arc<SlotCounters>>,
}

struct Inner {
    epoch: Instant,
    /// The meter made an instrument: it is the runtime's meter.
    wired: AtomicBool,
    /// Nanoseconds since `epoch` + 1 (`0` means `None`).
    last_finished_ns: AtomicU64,
    finished: AtomicU64,
    /// Bound gauge targets, locked only when binding new attributes or reading
    /// aggregate status; hot-path metric updates touch only atomics.
    gauges: Mutex<GaugeRegistry>,
}

impl Default for Inner {
    fn default() -> Self {
        Inner {
            epoch: Instant::now(),
            wired: AtomicBool::new(false),
            last_finished_ns: AtomicU64::new(0),
            finished: AtomicU64::new(0),
            gauges: Mutex::new(GaugeRegistry::default()),
        }
    }
}

/// What the workers' polling loops are doing, as the SDK's metrics report
/// it. Cheap to clone; fed by a [`PollMeter`].
#[derive(Clone, Default)]
pub struct PollTracker(Arc<Inner>);

impl std::fmt::Debug for PollTracker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PollTracker")
            .field("wired", &self.is_wired())
            .field("last_poll", &self.last_poll())
            .field("polls_finished", &self.polls_finished())
            .field("polls_in_flight", &self.polls_in_flight())
            .finish()
    }
}

impl PollTracker {
    fn gauges(&self) -> std::sync::MutexGuard<'_, GaugeRegistry> {
        self.0.gauges.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Whether a [`PollMeter`] on this tracker is the SDK runtime's meter
    /// (it has made the SDK's instruments).
    pub fn is_wired(&self) -> bool {
        self.0.wired.load(Ordering::Acquire)
    }

    /// When a poll last finished, with or without a task.
    pub fn last_poll(&self) -> Option<Instant> {
        let ns = self.0.last_finished_ns.load(Ordering::Acquire);
        (ns > 0).then(|| self.0.epoch + Duration::from_nanos(ns - 1))
    }

    /// How many polls have finished.
    pub fn polls_finished(&self) -> u64 {
        self.0.finished.load(Ordering::Acquire)
    }

    /// Polls in flight now, all poller types together.
    pub fn polls_in_flight(&self) -> u64 {
        self.gauges()
            .in_flight
            .values()
            .map(|c| c.load(Ordering::Relaxed))
            .sum()
    }

    /// `Ok` while the polling loops are active: a poll is in flight, a poll
    /// finished within `window`, or some worker type has every task slot
    /// busy (its poller waits for a slot, which is not a fault).
    pub fn active_within(&self, window: Duration) -> Result<(), String> {
        if !self.is_wired() {
            return Err(
                "poll tracking is on but the SDK runtime's meter is not the slice's \
                 poll_meter"
                    .into(),
            );
        }
        {
            let g = self.gauges();
            if g.in_flight.values().any(|n| n.load(Ordering::Relaxed) > 0) {
                return Ok(());
            }
            if g.slots.values().any(|slot| {
                let avail = slot.available.load(Ordering::Relaxed);
                let used = slot.used.load(Ordering::Relaxed);
                avail == 0 && used != UNSET && used > 0
            }) {
                return Ok(());
            }
        }
        match self.last_poll() {
            Some(t) if t.elapsed() <= window => Ok(()),
            Some(_) => Err(format!(
                "no poll in flight and none finished for {window:?}"
            )),
            None => Err("no poll in flight and none finished yet".into()),
        }
    }

    fn poll_finished(&self) {
        let elapsed_ns = self
            .0
            .epoch
            .elapsed()
            .as_nanos()
            .min((u64::MAX - 1) as u128) as u64;
        self.0
            .last_finished_ns
            .store(elapsed_ns + 1, Ordering::Release);
        self.0.finished.fetch_add(1, Ordering::Release);
    }

    fn bind_gauge(&self, kind: Observed, key: String) -> GaugeTarget {
        let mut g = self.gauges();
        match kind {
            Observed::Pollers => GaugeTarget::Pollers(
                g.in_flight
                    .entry(key)
                    .or_insert_with(|| Arc::new(AtomicU64::new(0)))
                    .clone(),
            ),
            Observed::SlotsAvailable => GaugeTarget::SlotsAvailable(
                g.slots
                    .entry(key)
                    .or_insert_with(|| Arc::new(SlotCounters::new()))
                    .clone(),
            ),
            Observed::SlotsUsed => GaugeTarget::SlotsUsed(
                g.slots
                    .entry(key)
                    .or_insert_with(|| Arc::new(SlotCounters::new()))
                    .clone(),
            ),
        }
    }

    fn wire(&self) {
        self.0.wired.store(true, Ordering::Release);
    }
}

enum GaugeTarget {
    Pollers(Arc<AtomicU64>),
    SlotsAvailable(Arc<SlotCounters>),
    SlotsUsed(Arc<SlotCounters>),
}

impl GaugeTarget {
    fn record(&self, value: u64) {
        match self {
            GaugeTarget::Pollers(c) => c.store(value, Ordering::Relaxed),
            GaugeTarget::SlotsAvailable(s) => {
                s.available.store(value.min(UNSET - 1), Ordering::Relaxed)
            }
            GaugeTarget::SlotsUsed(s) => s.used.store(value.min(UNSET - 1), Ordering::Relaxed),
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Observed {
    Pollers,
    SlotsAvailable,
    SlotsUsed,
}

/// A [`CoreMeter`] that passes everything to the meter it wraps and feeds
/// a [`PollTracker`] from the SDK's poll metrics. Get one from
/// [`TemporalSlice::poll_meter`](crate::TemporalSlice::poll_meter).
#[derive(Debug)]
pub struct PollMeter {
    inner: Arc<dyn CoreMeter>,
    tracker: PollTracker,
}

impl PollMeter {
    /// Wrap `inner` (a no-op meter when `None`), feeding `tracker`.
    pub fn new(inner: Option<Arc<dyn CoreMeter>>, tracker: PollTracker) -> Self {
        PollMeter {
            inner: inner.unwrap_or_else(|| Arc::new(NoOpCoreMeter)),
            tracker,
        }
    }
}

impl CoreMeter for PollMeter {
    fn new_attributes(&self, attribs: NewAttributes) -> MetricAttributes {
        self.inner.new_attributes(attribs)
    }

    fn extend_attributes(
        &self,
        existing: MetricAttributes,
        attribs: NewAttributes,
    ) -> MetricAttributes {
        self.inner.extend_attributes(existing, attribs)
    }

    fn counter(&self, params: MetricParameters) -> Counter {
        self.tracker.wire();
        let observe = POLL_FINISHED.contains(&base_name(&params.name));
        let inner = self.inner.counter(params);
        if observe {
            Counter::new(Arc::new(ObservedCounter {
                inner,
                tracker: self.tracker.clone(),
            }))
        } else {
            inner
        }
    }

    fn histogram(&self, params: MetricParameters) -> Histogram {
        self.tracker.wire();
        self.inner.histogram(params)
    }

    fn histogram_f64(&self, params: MetricParameters) -> HistogramF64 {
        self.tracker.wire();
        self.inner.histogram_f64(params)
    }

    fn histogram_duration(&self, params: MetricParameters) -> HistogramDuration {
        self.tracker.wire();
        self.inner.histogram_duration(params)
    }

    fn gauge(&self, params: MetricParameters) -> Gauge {
        self.tracker.wire();
        let kind = match base_name(&params.name) {
            POLLERS => Some(Observed::Pollers),
            SLOTS_AVAILABLE => Some(Observed::SlotsAvailable),
            SLOTS_USED => Some(Observed::SlotsUsed),
            _ => None,
        };
        let inner = self.inner.gauge(params);
        match kind {
            Some(kind) => Gauge::new(Arc::new(ObservedGauge {
                inner,
                tracker: self.tracker.clone(),
                kind,
            })),
            None => inner,
        }
    }

    fn gauge_f64(&self, params: MetricParameters) -> GaugeF64 {
        self.tracker.wire();
        self.inner.gauge_f64(params)
    }

    fn up_down_counter(&self, params: MetricParameters) -> UpDownCounter {
        self.tracker.wire();
        self.inner.up_down_counter(params)
    }
}

struct ObservedCounter {
    inner: Counter,
    tracker: PollTracker,
}

impl MetricAttributable<Box<dyn CounterBase>> for ObservedCounter {
    fn with_attributes(
        &self,
        attributes: &MetricAttributes,
    ) -> Result<Box<dyn CounterBase>, Box<dyn std::error::Error>> {
        Ok(Box::new(BoundCounter {
            inner: self.inner.with_attributes(attributes)?,
            tracker: self.tracker.clone(),
        }))
    }
}

struct BoundCounter {
    inner: Counter,
    tracker: PollTracker,
}

impl CounterBase for BoundCounter {
    fn adds(&self, value: u64) {
        self.inner.adds(value);
        if value > 0 {
            self.tracker.poll_finished();
        }
    }
}

struct ObservedGauge {
    inner: Gauge,
    tracker: PollTracker,
    kind: Observed,
}

impl MetricAttributable<Box<dyn GaugeBase>> for ObservedGauge {
    fn with_attributes(
        &self,
        attributes: &MetricAttributes,
    ) -> Result<Box<dyn GaugeBase>, Box<dyn std::error::Error>> {
        // the attribute set (poller or worker type, task queue) says what
        // the gauge counts; a worker type's two slot gauges share one
        let target = self
            .tracker
            .bind_gauge(self.kind, format!("{attributes:?}"));
        Ok(Box::new(BoundGauge {
            inner: self.inner.with_attributes(attributes)?,
            target,
        }))
    }
}

struct BoundGauge {
    inner: Gauge,
    target: GaugeTarget,
}

impl GaugeBase for BoundGauge {
    fn records(&self, value: u64) {
        self.inner.records(value);
        self.target.record(value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params(name: &'static str) -> MetricParameters {
        MetricParameters::from(name)
    }

    #[test]
    fn poll_counters_and_gauges_feed_the_tracker() {
        let t = PollTracker::default();
        assert!(
            t.active_within(Duration::from_secs(60)).is_err(),
            "not wired"
        );
        let m = PollMeter::new(None, t.clone());

        let pollers = m.gauge(params("temporal_num_pollers"));
        let attrs = m.new_attributes(NewAttributes { attributes: vec![] });
        assert!(t.is_wired());
        assert_eq!(
            t.active_within(Duration::from_secs(60)).unwrap_err(),
            "no poll in flight and none finished yet"
        );

        pollers.with_attributes(&attrs).unwrap().records(2);
        assert_eq!(t.polls_in_flight(), 2);
        assert_eq!(t.active_within(Duration::ZERO), Ok(()));
        pollers.with_attributes(&attrs).unwrap().records(0);
        assert!(t.active_within(Duration::ZERO).is_err());

        // another counter doesn't count as a poll
        m.counter(params("temporal_request")).adds(1);
        assert_eq!(t.polls_finished(), 0);
        m.counter(params("temporal_activity_poll_no_task")).adds(1);
        assert_eq!(t.polls_finished(), 1);
        assert_eq!(t.active_within(Duration::from_secs(60)), Ok(()));
        std::thread::sleep(Duration::from_millis(20));
        assert_eq!(
            t.active_within(Duration::from_millis(10)).unwrap_err(),
            "no poll in flight and none finished for 10ms"
        );

        // every slot busy: waiting for a slot, not a fault
        let available = m.gauge(params("temporal_worker_task_slots_available"));
        let used = m.gauge(params("temporal_worker_task_slots_used"));
        available.with_attributes(&attrs).unwrap().records(0);
        used.with_attributes(&attrs).unwrap().records(5);
        assert_eq!(t.active_within(Duration::from_millis(10)), Ok(()));
        available.with_attributes(&attrs).unwrap().records(1);
        assert!(t.active_within(Duration::from_millis(10)).is_err());
    }
}
