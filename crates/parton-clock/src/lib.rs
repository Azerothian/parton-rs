//! parton's clock: the one place security expiries read the time from.
//!
//! Every time-based security rule in parton (temporalize's signed context
//! `iat` / `exp`, auth-local's reset-token expiry and rate-limit windows,
//! axum-oauth's session expiry, idle timeout and login-flow limit, the
//! files store's presigned URL expiry) reads [`Clock::now`] instead of the
//! system time, so a test can move time and check that "expired is
//! refused" without sleeping or forging timestamps by hand.
//!
//! An app provides its clock through the jam's context; a slice reads it
//! with [`Clock::of`], which falls back to the system clock when the app
//! provided none (a missing clock never fails a load):
//!
//! ```
//! use std::time::{Duration, UNIX_EPOCH};
//! use parton_clock::{Clock, FakeClock};
//!
//! // production: nothing to do (or `Jam::context(Clock::system())`)
//! assert!(!Clock::system().is_fake());
//!
//! // a test: its own fake clock, so parallel tests never move each other
//! let fake = FakeClock::new(UNIX_EPOCH + Duration::from_secs(1_000));
//! let jam = sandwich::Jam::new("test").context(fake.clock());
//! # drop(jam);
//! fake.travel(Duration::from_secs(25 * 3600));
//! assert_eq!(fake.clock().unix_secs(), 1_000 + 25 * 3600);
//! ```
//!
//! A fake clock exists only through an explicit [`FakeClock::new`] (or
//! [`FakeClock::frozen_now`]): no environment variable, feature or default
//! selects one. It starts frozen; [`FakeClock::resume`] lets it tick with
//! real time from where it stands.

use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// The time source. Cheap to clone; clones of a fake clock share its time.
#[derive(Clone, Default)]
pub struct Clock {
    fake: Option<Arc<Mutex<Fake>>>,
}

#[derive(Debug)]
struct Fake {
    /// The time when it was last frozen, travelled or resumed.
    at: SystemTime,
    /// `Some` while it ticks: the real instant `at` was taken.
    ticking_since: Option<Instant>,
}

impl Fake {
    fn now(&self) -> SystemTime {
        match self.ticking_since {
            // saturates: a fake ticking past `SystemTime`'s range stays put
            Some(since) => self.at.checked_add(since.elapsed()).unwrap_or(self.at),
            None => self.at,
        }
    }
}

impl std::fmt::Debug for Clock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.fake {
            None => f.write_str("Clock::system"),
            Some(_) => write!(f, "Clock::fake({:?})", self.now()),
        }
    }
}

fn lock(m: &Mutex<Fake>) -> MutexGuard<'_, Fake> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl Clock {
    /// The system clock (also the [`Default`]).
    pub fn system() -> Self {
        Clock { fake: None }
    }

    /// The app's clock from the jam's context (`Jam::context(clock)`), or
    /// the system clock when the app provided none.
    pub fn of(loaf: &sandwich::Loaf) -> Self {
        loaf.context::<Clock>()
            .map(|c| (*c).clone())
            .unwrap_or_default()
    }

    /// Whether this is a [`FakeClock`]'s.
    pub fn is_fake(&self) -> bool {
        self.fake.is_some()
    }

    /// The current time.
    pub fn now(&self) -> SystemTime {
        match &self.fake {
            None => SystemTime::now(),
            Some(f) => lock(f).now(),
        }
    }

    /// Time since the Unix epoch (zero before it).
    pub fn since_epoch(&self) -> Duration {
        self.now().duration_since(UNIX_EPOCH).unwrap_or_default()
    }

    /// Whole seconds since the Unix epoch.
    pub fn unix_secs(&self) -> u64 {
        self.since_epoch().as_secs()
    }

    /// Milliseconds since the Unix epoch.
    pub fn unix_millis(&self) -> i64 {
        i64::try_from(self.since_epoch().as_millis()).unwrap_or(i64::MAX)
    }

    /// The current time as a `chrono` UTC timestamp.
    #[cfg(feature = "chrono")]
    pub fn now_utc(&self) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::<chrono::Utc>::from(self.now())
    }
}

/// A slice's clock: the one its builder was given, else the app's (taken
/// from the jam's context when the slice loads, [`SliceClock::adopt`]), else
/// the system clock. Clones share it, so a value a slice hands out before
/// `LOAD` (a signer, say) follows the clock adopted later.
///
/// ```
/// use parton_clock::{Clock, FakeClock, SliceClock};
///
/// let fake = FakeClock::frozen_now();
/// let explicit = SliceClock::fixed(fake.clock());
/// assert!(explicit.get().is_fake());
/// assert!(!SliceClock::default().get().is_fake());
/// ```
#[derive(Clone, Default)]
pub struct SliceClock(Arc<OnceLock<Clock>>);

impl std::fmt::Debug for SliceClock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("SliceClock").field(&self.0.get()).finish()
    }
}

impl SliceClock {
    /// Always `clock`: [`Self::adopt`] leaves it.
    pub fn fixed(clock: Clock) -> Self {
        let cell = OnceLock::new();
        let _ = cell.set(clock);
        SliceClock(Arc::new(cell))
    }

    /// Take the app's clock ([`Clock::of`]) unless one is already set.
    /// Call it from the slice's `LOAD` handler.
    pub fn adopt(&self, loaf: &sandwich::Loaf) {
        if self.0.get().is_none() {
            self.adopt_clock(Clock::of(loaf));
        }
    }

    /// Take `clock` unless one is already set (a slice following another
    /// slice's clock).
    pub fn adopt_clock(&self, clock: Clock) {
        let _ = self.0.set(clock);
    }

    /// The clock: set or adopted, else the system clock.
    pub fn get(&self) -> Clock {
        self.0.get().cloned().unwrap_or_default()
    }
}

/// A clock a test moves. Hand [`FakeClock::clock`] to the app
/// (`Jam::context(fake.clock())`, or a slice's own builder) and keep the
/// `FakeClock` to move it. It starts frozen.
#[derive(Clone, Debug)]
pub struct FakeClock {
    clock: Clock,
}

impl FakeClock {
    /// A frozen clock at `start`.
    pub fn new(start: SystemTime) -> Self {
        FakeClock {
            clock: Clock {
                fake: Some(Arc::new(Mutex::new(Fake {
                    at: start,
                    ticking_since: None,
                }))),
            },
        }
    }

    /// A frozen clock at the current system time.
    pub fn frozen_now() -> Self {
        Self::new(SystemTime::now())
    }

    /// The clock to give the app; it follows every move of this one.
    pub fn clock(&self) -> Clock {
        self.clock.clone()
    }

    /// The fake's current time.
    pub fn now(&self) -> SystemTime {
        self.clock.now()
    }

    fn with(&self, f: impl FnOnce(&mut Fake)) {
        if let Some(m) = &self.clock.fake {
            f(&mut lock(m));
        }
    }

    /// Move forward by `by`.
    pub fn travel(&self, by: Duration) {
        self.with(|s| {
            s.at =
                s.at.checked_add(by)
                    .expect("FakeClock::travel: past the end of SystemTime's range")
        });
    }

    /// Move back by `by` (to the epoch at the earliest).
    pub fn travel_back(&self, by: Duration) {
        self.with(|s| {
            s.at =
                s.at.checked_sub(by)
                    .filter(|t| *t >= UNIX_EPOCH)
                    .unwrap_or(UNIX_EPOCH)
        });
    }

    /// Jump to `t`.
    pub fn travel_to(&self, t: SystemTime) {
        self.with(|s| {
            s.at = t;
            if s.ticking_since.is_some() {
                s.ticking_since = Some(Instant::now());
            }
        });
    }

    /// Stop at the current time.
    pub fn freeze(&self) {
        self.with(|s| {
            s.at = s.now();
            s.ticking_since = None;
        });
    }

    /// Tick with real time again, from the current time.
    pub fn resume(&self) {
        self.with(|s| {
            s.at = s.now();
            s.ticking_since = Some(Instant::now());
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(secs: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(secs)
    }

    #[test]
    fn system_clock_reads_the_system_time() {
        let c = Clock::system();
        let before = SystemTime::now();
        let now = c.now();
        assert!(now >= before && now <= SystemTime::now());
        assert!(!c.is_fake());
        assert!(!Clock::default().is_fake());
    }

    #[test]
    fn fake_clock_starts_frozen_and_travels() {
        let fake = FakeClock::new(at(1_000));
        let c = fake.clock();
        assert!(c.is_fake());
        std::thread::sleep(Duration::from_millis(5));
        assert_eq!(c.now(), at(1_000));
        fake.travel(Duration::from_secs(90));
        assert_eq!(c.unix_secs(), 1_090);
        assert_eq!(c.unix_millis(), 1_090_000);
        fake.travel_back(Duration::from_secs(100));
        assert_eq!(c.unix_secs(), 990);
        fake.travel_back(Duration::from_secs(10_000));
        assert_eq!(c.now(), UNIX_EPOCH);
        fake.travel_to(at(5));
        assert_eq!(fake.now(), at(5));
    }

    #[test]
    fn resume_ticks_and_freeze_stops() {
        let fake = FakeClock::new(at(1_000));
        fake.resume();
        std::thread::sleep(Duration::from_millis(20));
        let t = fake.now();
        assert!(t > at(1_000) && t < at(1_060));
        fake.travel(Duration::from_secs(60));
        assert!(fake.now() >= t + Duration::from_secs(60));
        fake.freeze();
        let frozen = fake.now();
        std::thread::sleep(Duration::from_millis(5));
        assert_eq!(fake.now(), frozen);
    }

    #[test]
    fn separate_fakes_never_move_each_other() {
        let a = FakeClock::new(at(1));
        let b = FakeClock::new(at(1));
        a.travel(Duration::from_secs(3600));
        assert_eq!(b.now(), at(1));
        assert_eq!(a.clock().now(), at(3601));
    }

    #[tokio::test]
    async fn of_reads_the_jam_context_or_falls_back_to_system() {
        let (none, _) = sandwich::Jam::new("none").load().await.unwrap();
        assert!(!Clock::of(&none).is_fake());
        let fake = FakeClock::new(at(42));
        let (with, _) = sandwich::Jam::new("fake")
            .context(fake.clock())
            .load()
            .await
            .unwrap();
        assert_eq!(Clock::of(&with).unix_secs(), 42);
        fake.travel(Duration::from_secs(1));
        assert_eq!(Clock::of(&with).unix_secs(), 43);
    }

    #[tokio::test]
    async fn slice_clock_prefers_explicit_then_app_then_system() {
        let app = FakeClock::new(at(7));
        let (loaf, _) = sandwich::Jam::new("app")
            .context(app.clock())
            .load()
            .await
            .unwrap();
        let (bare, _) = sandwich::Jam::new("bare").load().await.unwrap();

        let unset = SliceClock::default();
        let shared = unset.clone();
        assert!(!unset.get().is_fake());
        unset.adopt(&loaf);
        assert_eq!(shared.get().unix_secs(), 7);
        unset.adopt(&bare);
        assert_eq!(shared.get().unix_secs(), 7);

        let mine = FakeClock::new(at(99));
        let fixed = SliceClock::fixed(mine.clock());
        fixed.adopt(&loaf);
        assert_eq!(fixed.get().unix_secs(), 99);

        let system = SliceClock::default();
        system.adopt(&bare);
        assert!(!system.get().is_fake());
    }

    #[test]
    #[should_panic(expected = "past the end of SystemTime's range")]
    fn travel_past_the_range_panics_clearly() {
        let fake = FakeClock::new(at(0));
        fake.travel(Duration::MAX);
    }

    #[test]
    fn adopt_clock_keeps_a_clock_already_set() {
        let a = FakeClock::new(at(1));
        let b = FakeClock::new(at(2));
        let c = SliceClock::default();
        c.adopt_clock(a.clock());
        c.adopt_clock(b.clock());
        assert_eq!(c.get().unix_secs(), 1);
    }

    #[cfg(feature = "chrono")]
    #[test]
    fn now_utc_matches_now() {
        let fake = FakeClock::new(at(86_400));
        assert_eq!(fake.clock().now_utc().timestamp(), 86_400);
    }
}
