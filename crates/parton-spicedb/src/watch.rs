//! Refresh something derived from SpiceDB when SpiceDB changes.
//!
//! [`ChangeWatcher::spawn`] follows SpiceDB's `Watch` stream for some object
//! types (from now; every process follows its own, so it works on every
//! instance, not only the materializer's leader) and runs a refresh after
//! changes, coalescing a burst into one run. It also refreshes once after
//! the stream drops and SpiceDB answers again (it may have missed changes),
//! and every `period` (for anything no relationship announces, such as a
//! new role row). While SpiceDB is down it reopens the stream with backoff
//! (1 s doubling to [`RECONNECT_CAP`]) and runs no refresh for the outage
//! (each one rebuilds its owner's state: every role's schema, say): only
//! one, when a probe (a schema read) is answered again. A probe that fails
//! after the stream reopened (the stream may connect while the probe does
//! not) is retried on its own timer (1 s doubling to [`REPROBE_CAP`]) until
//! it is answered, then the one refresh runs: the gap never waits for the
//! period.
//! [`ChangeWatcher::refresh`] runs one now and waits for it (after a write
//! of your own). Refreshes never overlap; requests keep using what was
//! there until a refresh swaps the new state in.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{oneshot, Notify};

use crate::client::Authz;
use crate::feed::{Feed, FeedOptions};

/// What a refresh runs.
pub type RefreshFn =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>> + Send + Sync>;

/// A running watch. Stop it with [`ChangeWatcher::stop`] (or drop it).
pub struct ChangeWatcher {
    refresh: RefreshFn,
    poke: Arc<Notify>,
    running: Arc<tokio::sync::Mutex<()>>,
    stop: Mutex<Option<oneshot::Sender<()>>>,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

/// How long a burst of changes is collected before refreshing.
const SETTLE: Duration = Duration::from_millis(150);

/// The longest pause between attempts to reopen a dropped stream.
pub const RECONNECT_CAP: Duration = Duration::from_secs(30);

/// The first pause after a stream drops.
const RECONNECT_FIRST: Duration = Duration::from_secs(1);

/// The longest pause between probes while a gap waits for SpiceDB to
/// answer.
pub const REPROBE_CAP: Duration = Duration::from_secs(10);

/// How long the probe after a gap may take.
const PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// Is SpiceDB answering? A schema read; an answer that is an error status
/// of its own (no schema written yet) counts: the server is there. No
/// connection, a transient status or no answer within [`PROBE_TIMEOUT`]
/// does not.
async fn answering(authz: &Authz) -> bool {
    match tokio::time::timeout(PROBE_TIMEOUT, authz.read_schema()).await {
        Ok(Ok(_)) => true,
        Ok(Err(e)) => e.code.is_some() && !e.is_transient(),
        Err(_) => false,
    }
}

impl ChangeWatcher {
    /// Follow changes to `types` and run `refresh` after them, and every
    /// `period`.
    pub fn spawn<F, Fut>(authz: Authz, types: &[&str], period: Duration, refresh: F) -> Arc<Self>
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), String>> + Send + 'static,
    {
        Self::spawn_probed(authz.clone(), authz, types, period, refresh)
    }

    /// [`ChangeWatcher::spawn`], with the probe after a gap read through
    /// `probe` (a client of its own: another connection, other timeouts)
    /// instead of the watched client.
    pub fn spawn_probed<F, Fut>(
        authz: Authz,
        probe: Authz,
        types: &[&str],
        period: Duration,
        refresh: F,
    ) -> Arc<Self>
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), String>> + Send + 'static,
    {
        let refresh: RefreshFn = Arc::new(move || Box::pin(refresh()));
        let (tx, rx) = oneshot::channel();
        let me = Arc::new(ChangeWatcher {
            refresh,
            poke: Arc::new(Notify::new()),
            running: Arc::new(tokio::sync::Mutex::new(())),
            stop: Mutex::new(Some(tx)),
            task: Mutex::new(None),
        });
        let types: Vec<String> = types.iter().map(|t| t.to_string()).collect();
        let task = tokio::spawn(Self::run(
            Arc::downgrade(&me),
            authz,
            probe,
            types,
            period,
            rx,
        ));
        *me.task.lock().unwrap_or_else(|e| e.into_inner()) = Some(task);
        me
    }

    /// Run a refresh now and wait for it (one at a time).
    pub async fn refresh(&self) -> Result<(), String> {
        let _one = self.running.lock().await;
        (self.refresh)().await
    }

    /// Ask for a refresh soon, without waiting.
    pub fn poke(&self) {
        self.poke.notify_one();
    }

    /// Stop following and wait (up to 10 s) for the task to end.
    pub async fn stop(&self) {
        let stop = self.stop.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(s) = stop {
            let _ = s.send(());
        }
        let task = self.task.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(t) = task {
            let _ = tokio::time::timeout(Duration::from_secs(10), t).await;
        }
    }

    async fn run(
        me: std::sync::Weak<Self>,
        authz: Authz,
        probe: Authz,
        types: Vec<String>,
        period: Duration,
        mut stop: oneshot::Receiver<()>,
    ) {
        let poke = match me.upgrade() {
            Some(m) => m.poke.clone(),
            None => return,
        };
        // whether it succeeded (a gap is covered only by a refresh that
        // did: one failed during an outage leaves it to the probe)
        let refresh = |me: &std::sync::Weak<Self>| {
            let me = me.clone();
            async move {
                let Some(m) = me.upgrade() else { return true };
                match m.refresh().await {
                    Ok(()) => true,
                    Err(e) => {
                        tracing::warn!(error = %e, "spicedb: refreshing after a change failed");
                        false
                    }
                }
            }
        };
        let mut tick = tokio::time::interval(period.max(Duration::from_secs(1)));
        tick.tick().await;
        let mut stream = None;
        // the owner refreshed just before spawning: only a stream lost
        // since may have missed changes (`gap`), refreshed for once SpiceDB
        // answers again (never once per failed reopen: each refresh
        // rebuilds the owner's state)
        let mut gap = false;
        let mut backoff = RECONNECT_FIRST;
        // while a gap waits for a probe to be answered (the stream may be
        // open meanwhile): when to probe again, and the pause after that
        let mut reprobe: Option<Pin<Box<tokio::time::Sleep>>> = None;
        let mut reprobe_backoff = RECONNECT_FIRST;
        loop {
            if stream.is_none() {
                // opened by the feed's reader, not awaited here: SpiceDB
                // answers a `Watch` (headers included) only with its first
                // change, so on a quiet system awaiting the open timed out
                // and opened it again, and a change in between was missed,
                // with the periodic refresh not running either. An error
                // opening it is the stream's first item (lost: reopened
                // after a pause). Read apart from the refreshes (a slow one
                // must not stall the stream); silence is normal here, the
                // periodic refresh covers a dead stream
                stream = Some(Feed::spawn(
                    authz.watch_stream(&types, None),
                    FeedOptions {
                        capacity: 1024,
                        probe_after: Duration::from_secs(86_400),
                        stall: Duration::from_secs(86_400),
                        probe: None,
                        stats: Default::default(),
                    },
                ));
                if gap {
                    // the new stream follows from now: refresh for what
                    // the gap missed, but only once SpiceDB answers (a
                    // refresh against a SpiceDB that is down rebuilds for
                    // nothing); not answered: probed again on a timer of
                    // its own, the stream followed meanwhile
                    reprobe_backoff = RECONNECT_FIRST;
                    reprobe = Some(Box::pin(tokio::time::sleep(Duration::ZERO)));
                }
            }
            let Some(s) = stream.as_mut() else { continue };
            let event = tokio::select! {
                _ = &mut stop => return,
                _ = async { reprobe.as_mut().expect("guarded").await }, if reprobe.is_some() => {
                    Event::Probe
                }
                _ = tick.tick() => Event::Refresh,
                _ = poke.notified() => Event::Refresh,
                item = s.next() => match item {
                    Ok(c) if c.updates.is_empty() => Event::Nothing,
                    Ok(_) => Event::Changed,
                    Err(e) => {
                        tracing::debug!(cause = %e, "spicedb: watch for refreshes dropped");
                        Event::Lost
                    }
                }
            };
            match event {
                Event::Nothing => backoff = RECONNECT_FIRST,
                Event::Probe => {
                    let up = tokio::select! {
                        _ = &mut stop => return,
                        up = answering(&probe) => up,
                    };
                    if !gap {
                        // a change or the period refreshed meanwhile
                        reprobe = None;
                    } else if up && refresh(&me).await {
                        // (the stream's backoff stays until the stream
                        // itself delivers: a stream dropped again and
                        // again while SpiceDB answers refreshes less and
                        // less often)
                        reprobe = None;
                        gap = false;
                    } else {
                        // not answered, or the refresh failed: again later
                        reprobe = Some(Box::pin(tokio::time::sleep(reprobe_backoff)));
                        reprobe_backoff = (reprobe_backoff * 2).min(REPROBE_CAP);
                    }
                }
                Event::Refresh => {
                    // covers the gap too, if it succeeds (a tick or poke
                    // during an outage fails: the probe still waits)
                    if refresh(&me).await {
                        gap = false;
                        reprobe = None;
                    }
                }
                Event::Lost => {
                    stream = None;
                    gap = true;
                    // the reopen probes afresh
                    reprobe = None;
                    tokio::select! {
                        _ = &mut stop => return,
                        _ = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(RECONNECT_CAP);
                }
                Event::Changed => {
                    backoff = RECONNECT_FIRST;
                    // collect the rest of the burst
                    let mut lost = false;
                    let deadline = tokio::time::sleep(SETTLE);
                    tokio::pin!(deadline);
                    loop {
                        tokio::select! {
                            _ = &mut deadline => break,
                            more = s.next() => if more.is_err() {
                                lost = true;
                                break;
                            }
                        }
                    }
                    if lost {
                        // refreshed once the reopened stream's probe is
                        // answered
                        stream = None;
                        gap = true;
                        reprobe = None;
                    } else {
                        // what came before the change is refreshed for too
                        // (a gap included, if it succeeds)
                        if refresh(&me).await {
                            gap = false;
                            reprobe = None;
                        }
                    }
                }
            }
        }
    }
}

enum Event {
    Nothing,
    Probe,
    Refresh,
    Changed,
    Lost,
}

impl Drop for ChangeWatcher {
    fn drop(&mut self) {
        if let Some(s) = self
            .stop
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            let _ = s.send(());
        }
    }
}
