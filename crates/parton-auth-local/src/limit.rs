//! In-process rate limits: at most `max` failures per key in a fixed
//! window. Per process, in memory: replicas each keep their own counts, and
//! a restart forgets them.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// At most `max` events per `window`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RateLimit {
    pub max: u32,
    pub window: Duration,
}

impl RateLimit {
    pub const fn new(max: u32, window: Duration) -> Self {
        RateLimit { max, window }
    }
}

#[derive(Debug, Clone, Copy)]
struct Window {
    start: Instant,
    count: u32,
    limit: RateLimit,
}

/// Counts per key. Keys carry their own limit.
#[derive(Debug, Default)]
pub(crate) struct Limiter {
    map: Mutex<HashMap<String, Window>>,
}

/// More keys than this and expired windows are dropped on the next write.
const PRUNE_AT: usize = 10_000;

impl Limiter {
    /// How long until `key` may try again, if it is over its limit.
    pub fn blocked(&self, key: &str) -> Option<Duration> {
        let map = self.map.lock().unwrap_or_else(|e| e.into_inner());
        let w = map.get(key)?;
        let elapsed = w.start.elapsed();
        if elapsed >= w.limit.window || w.count < w.limit.max {
            return None;
        }
        Some(w.limit.window - elapsed)
    }

    /// Count one event for `key`.
    pub fn hit(&self, key: &str, limit: RateLimit) {
        let mut map = self.map.lock().unwrap_or_else(|e| e.into_inner());
        if map.len() >= PRUNE_AT {
            map.retain(|_, w| w.start.elapsed() < w.limit.window);
        }
        let w = map.entry(key.to_string()).or_insert(Window {
            start: Instant::now(),
            count: 0,
            limit,
        });
        if w.start.elapsed() >= w.limit.window {
            *w = Window {
                start: Instant::now(),
                count: 0,
                limit,
            };
        }
        w.count = w.count.saturating_add(1);
    }

    /// Count one event, unless `key` is already over its limit; `false`
    /// then.
    pub fn take(&self, key: &str, limit: RateLimit) -> bool {
        if self.blocked(key).is_some() {
            return false;
        }
        self.hit(key, limit);
        true
    }

    pub fn clear(&self, key: &str) {
        self.map
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_is_blocked_after_max_failures_until_the_window_ends() {
        let l = Limiter::default();
        let lim = RateLimit::new(2, Duration::from_millis(80));
        assert!(l.blocked("a").is_none());
        l.hit("a", lim);
        assert!(l.blocked("a").is_none());
        l.hit("a", lim);
        assert!(l.blocked("a").is_some());
        assert!(l.blocked("b").is_none());
        std::thread::sleep(Duration::from_millis(100));
        assert!(l.blocked("a").is_none());
        l.hit("a", lim);
        assert!(l.blocked("a").is_none(), "a new window starts");
        l.hit("a", lim);
        l.clear("a");
        assert!(l.blocked("a").is_none());
        assert!(l.take("c", lim) && l.take("c", lim) && !l.take("c", lim));
    }
}
