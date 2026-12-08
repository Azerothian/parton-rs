//! Reading SpiceDB's `Watch` stream apart from applying it.
//!
//! A [`Feed`] runs a task of its own that reads the stream into a bounded
//! channel, so a consumer busy with a long batch (a Postgres transaction
//! over 10,000 rows) never stops the HTTP/2 stream being read: SpiceDB
//! drops a watcher that does not keep up (`--watch-buffer-write-timeout`,
//! 1 s by default), and a stream nobody reads stalls in flow control.
//!
//! The reader ends, and says why ([`WatchLoss`]), when the stream fails or
//! ends, when the channel is full (the consumer is too far behind: it
//! restarts from what it has applied rather than holding an unbounded
//! backlog), or when the stream goes silent: after `probe_after` with no
//! message it calls the probe (the materializer writes a fence
//! relationship, whose change must come back through the stream), and if
//! nothing arrives within `stall` after that, the stream is taken for dead
//! (a connection that drops packets without closing, or a server that
//! stopped sending). What the reader read before it ended stays in the
//! channel for the consumer, which restarts the stream from the last
//! revision it applied.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::{Stream, StreamExt};
use tokio::sync::mpsc;
use tokio::time::Instant;

use crate::client::{AuthzError, Changes};

/// Why a change stream was restarted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchLoss {
    /// The stream (or opening it) failed.
    Error(AuthzError),
    /// The server ended the stream.
    Ended,
    /// No message for this long, a probe included.
    Stalled(Duration),
    /// The consumer fell this many messages behind.
    Overflow(usize),
}

impl WatchLoss {
    /// A short name (`error`, `ended`, `stalled`, `overflow`).
    pub fn kind(&self) -> &'static str {
        match self {
            WatchLoss::Error(_) => "error",
            WatchLoss::Ended => "ended",
            WatchLoss::Stalled(_) => "stalled",
            WatchLoss::Overflow(_) => "overflow",
        }
    }
}

impl std::fmt::Display for WatchLoss {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WatchLoss::Error(e) => write!(f, "the stream failed: {e}"),
            WatchLoss::Ended => f.write_str("the server ended the stream"),
            WatchLoss::Stalled(d) => write!(f, "no message for {d:?}, a probe included"),
            WatchLoss::Overflow(n) => write!(f, "the consumer fell {n} messages behind"),
        }
    }
}

/// How many times a change stream was restarted, and why.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WatchStats {
    /// Every restart (the sum of the others).
    pub restarts: u64,
    pub errors: u64,
    pub ends: u64,
    pub stalls: u64,
    pub overflows: u64,
    /// Probes written because the stream was quiet.
    pub probes: u64,
    /// The last restart's cause.
    pub last: Option<String>,
}

impl WatchStats {
    pub(crate) fn lost(&mut self, loss: &WatchLoss) {
        self.restarts += 1;
        match loss {
            WatchLoss::Error(_) => self.errors += 1,
            WatchLoss::Ended => self.ends += 1,
            WatchLoss::Stalled(_) => self.stalls += 1,
            WatchLoss::Overflow(_) => self.overflows += 1,
        }
        self.last = Some(loss.to_string());
    }
}

/// What the reader calls when the stream has been quiet: something that
/// makes a change come back through it.
pub(crate) type Probe =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = Result<(), AuthzError>> + Send>> + Send + Sync>;

/// How a [`Feed`] reads.
#[derive(Clone)]
pub(crate) struct FeedOptions {
    /// Messages read ahead of the consumer before the stream is dropped.
    pub capacity: usize,
    /// Quiet for this long: probe.
    pub probe_after: Duration,
    /// Still quiet this long after the probe: stalled.
    pub stall: Duration,
    pub probe: Option<Probe>,
    /// Counts the probes.
    pub stats: Arc<Mutex<WatchStats>>,
}

/// A change stream read by a task of its own (see the [module docs](self)).
pub(crate) struct Feed {
    rx: mpsc::Receiver<Changes>,
    loss: Arc<Mutex<Option<WatchLoss>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Feed {
    pub fn spawn<S>(stream: S, o: FeedOptions) -> Feed
    where
        S: Stream<Item = Result<Changes, AuthzError>> + Send + 'static,
    {
        let (tx, rx) = mpsc::channel(o.capacity.max(1));
        let loss = Arc::new(Mutex::new(None));
        let task = tokio::spawn(read(Box::pin(stream), tx, loss.clone(), o));
        Feed { rx, loss, task }
    }

    /// The next message; `Err` once the stream is gone and everything read
    /// before that has been taken.
    pub async fn next(&mut self) -> Result<Changes, WatchLoss> {
        match self.rx.recv().await {
            Some(c) => Ok(c),
            None => Err(self.loss()),
        }
    }

    /// A message already read, without waiting.
    pub fn try_next(&mut self) -> Option<Changes> {
        self.rx.try_recv().ok()
    }

    fn loss(&self) -> WatchLoss {
        self.loss
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .unwrap_or(WatchLoss::Ended)
    }
}

impl Drop for Feed {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn read(
    mut stream: Pin<Box<dyn Stream<Item = Result<Changes, AuthzError>> + Send>>,
    tx: mpsc::Sender<Changes>,
    loss: Arc<Mutex<Option<WatchLoss>>>,
    o: FeedOptions,
) {
    let end = |l: WatchLoss| {
        *loss.lock().unwrap_or_else(|e| e.into_inner()) = Some(l);
    };
    let mut last = Instant::now();
    let mut probed: Option<Instant> = None;
    loop {
        let until = match probed {
            Some(p) => p + o.stall,
            None => last + o.probe_after,
        };
        tokio::select! {
            _ = tx.closed() => return,
            item = stream.next() => match item {
                Some(Ok(c)) => {
                    last = Instant::now();
                    probed = None;
                    match tx.try_send(c) {
                        Ok(()) => {}
                        Err(mpsc::error::TrySendError::Full(_)) => {
                            return end(WatchLoss::Overflow(o.capacity));
                        }
                        Err(mpsc::error::TrySendError::Closed(_)) => return,
                    }
                }
                Some(Err(e)) => return end(WatchLoss::Error(e)),
                None => return end(WatchLoss::Ended),
            },
            _ = tokio::time::sleep_until(until) => {
                if probed.is_some() || o.probe.is_none() {
                    return end(WatchLoss::Stalled(last.elapsed()));
                }
                probed = Some(Instant::now());
                if let Some(p) = &o.probe {
                    o.stats.lock().unwrap_or_else(|e| e.into_inner()).probes += 1;
                    // written apart: the stream is read meanwhile
                    let p = p.clone();
                    let stall = o.stall;
                    tokio::spawn(async move {
                        match tokio::time::timeout(stall, p()).await {
                            Ok(Ok(())) => {}
                            Ok(Err(e)) => tracing::debug!(error = %e, "spicedb: watch probe"),
                            Err(_) => tracing::debug!("spicedb: watch probe timed out"),
                        }
                    });
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn changes(n: usize) -> Changes {
        Changes {
            updates: vec![],
            through: n.to_string(),
        }
    }

    fn options(probe: Option<Probe>) -> FeedOptions {
        FeedOptions {
            capacity: 4,
            probe_after: Duration::from_secs(5),
            stall: Duration::from_secs(5),
            probe,
            stats: Arc::default(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn messages_then_the_cause() {
        let s = futures::stream::iter(vec![
            Ok(changes(1)),
            Ok(changes(2)),
            Err(AuthzError::msg("h2 protocol error")),
        ]);
        let mut f = Feed::spawn(s, options(None));
        assert_eq!(f.next().await.unwrap().through, "1");
        assert_eq!(f.next().await.unwrap().through, "2");
        assert!(matches!(f.next().await, Err(WatchLoss::Error(_))));
    }

    #[tokio::test(start_paused = true)]
    async fn an_end_is_a_loss() {
        let mut f = Feed::spawn(futures::stream::iter(vec![Ok(changes(1))]), options(None));
        assert_eq!(f.next().await.unwrap().through, "1");
        assert_eq!(f.next().await, Err(WatchLoss::Ended));
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_stream_is_probed_then_stalled() {
        let probes = Arc::new(AtomicUsize::new(0));
        let p = probes.clone();
        let probe: Probe = Arc::new(move || {
            p.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        });
        let o = options(Some(probe));
        let stats = o.stats.clone();
        let mut f = Feed::spawn(futures::stream::pending(), o);
        let t = Instant::now();
        assert!(matches!(f.next().await, Err(WatchLoss::Stalled(_))));
        assert_eq!(t.elapsed(), Duration::from_secs(10));
        assert_eq!(probes.load(Ordering::SeqCst), 1);
        assert_eq!(stats.lock().unwrap().probes, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_probe_answered_keeps_the_stream() {
        // a message 7 s in (after the probe at 5 s), then silence
        let s = futures::stream::once(async {
            tokio::time::sleep(Duration::from_secs(7)).await;
            Ok(changes(1))
        })
        .chain(futures::stream::pending());
        let probe: Probe = Arc::new(|| Box::pin(async { Ok(()) }));
        let mut f = Feed::spawn(s, options(Some(probe)));
        assert_eq!(f.next().await.unwrap().through, "1");
        let t = Instant::now();
        assert!(matches!(f.next().await, Err(WatchLoss::Stalled(_))));
        assert_eq!(t.elapsed(), Duration::from_secs(10));
    }

    #[tokio::test(start_paused = true)]
    async fn a_consumer_too_far_behind_overflows() {
        let s = futures::stream::iter((0..10).map(|n| Ok(changes(n))))
            .chain(futures::stream::pending());
        let mut f = Feed::spawn(s, options(None));
        tokio::time::sleep(Duration::from_millis(10)).await;
        for n in 0..4 {
            assert_eq!(f.next().await.unwrap().through, n.to_string());
        }
        assert_eq!(f.next().await, Err(WatchLoss::Overflow(4)));
    }
}
