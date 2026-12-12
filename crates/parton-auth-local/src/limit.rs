//! Rate limits in the database: at most `max` events per key in a fixed
//! window, counted in `auth_rate_limits` so every replica shares the counts
//! and a restart keeps them. Each count is one atomic upsert. Windows are
//! timed on the slice's clock (`parton_clock`), so a test can travel past
//! one.

use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use parton_clock::SliceClock;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DbBackend, DbErr, EntityTrait, QueryFilter, Statement,
};

use crate::entities::auth_rate_limit;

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

/// Expired windows are deleted every this many counts (per process).
const PRUNE_EVERY: u32 = 256;

fn ms(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX / 4)
}

/// Counts per key. Keys carry their own limit.
#[derive(Debug, Default)]
pub(crate) struct Limiter {
    counted: AtomicU32,
    clock: SliceClock,
}

impl Limiter {
    /// Counting on `clock` ([`Default`]: the system clock).
    pub fn new(clock: SliceClock) -> Self {
        Limiter {
            counted: AtomicU32::new(0),
            clock,
        }
    }

    fn now_ms(&self) -> i64 {
        self.clock.get().unix_millis()
    }

    /// How long until `key` may try again, if it is over its limit.
    pub async fn blocked<C: ConnectionTrait>(
        &self,
        db: &C,
        key: &str,
    ) -> Result<Option<Duration>, DbErr> {
        let Some(w) = auth_rate_limit::Entity::find_by_id(key.to_string())
            .one(db)
            .await?
        else {
            return Ok(None);
        };
        let left = w.window_start + w.window_ms - self.now_ms();
        if left <= 0 || w.count < w.max_count {
            return Ok(None);
        }
        Ok(Some(Duration::from_millis(left as u64)))
    }

    /// Check two keys (`first`, `second`) in a single query; returns the wait
    /// for `first` if blocked, else `second`.
    pub async fn blocked_pair<C: ConnectionTrait>(
        &self,
        db: &C,
        first: &str,
        second: &str,
    ) -> Result<Option<Duration>, DbErr> {
        let rows = auth_rate_limit::Entity::find()
            .filter(auth_rate_limit::Column::RateKey.is_in([first.to_string(), second.to_string()]))
            .all(db)
            .await?;
        let now = self.now_ms();
        let mut first_wait = None;
        let mut second_wait = None;
        for w in rows {
            let left = w.window_start + w.window_ms - now;
            if left > 0 && w.count >= w.max_count {
                let d = Duration::from_millis(left as u64);
                if w.rate_key == first {
                    first_wait = Some(d);
                } else if w.rate_key == second {
                    second_wait = Some(d);
                }
            }
        }
        Ok(first_wait.or(second_wait))
    }

    /// Count one event for `key`; returns the count in its window.
    pub async fn hit<C: ConnectionTrait>(
        &self,
        db: &C,
        key: &str,
        limit: RateLimit,
    ) -> Result<u32, DbErr> {
        const UPSERT_PG: &str =
            "INSERT INTO auth_rate_limits (rate_key, count, window_start, window_ms, max_count) \
             VALUES ($1, 1, $2, $3, $4) \
             ON CONFLICT (rate_key) DO UPDATE SET \
             count = CASE WHEN auth_rate_limits.window_start + auth_rate_limits.window_ms <= $2 THEN 1 ELSE auth_rate_limits.count + 1 END, \
             window_start = CASE WHEN auth_rate_limits.window_start + auth_rate_limits.window_ms <= $2 THEN $2 ELSE auth_rate_limits.window_start END, \
             window_ms = excluded.window_ms, max_count = excluded.max_count \
             RETURNING count";
        const UPSERT_SQLITE: &str =
            "INSERT INTO auth_rate_limits (rate_key, count, window_start, window_ms, max_count) \
             VALUES (?, 1, ?, ?, ?) \
             ON CONFLICT (rate_key) DO UPDATE SET \
             count = CASE WHEN auth_rate_limits.window_start + auth_rate_limits.window_ms <= ? THEN 1 ELSE auth_rate_limits.count + 1 END, \
             window_start = CASE WHEN auth_rate_limits.window_start + auth_rate_limits.window_ms <= ? THEN ? ELSE auth_rate_limits.window_start END, \
             window_ms = excluded.window_ms, max_count = excluded.max_count \
             RETURNING count";
        const PRUNE_PG: &str = "DELETE FROM auth_rate_limits WHERE window_start + window_ms < $1";
        const PRUNE_SQLITE: &str =
            "DELETE FROM auth_rate_limits WHERE window_start + window_ms < ?";

        let b = db.get_database_backend();
        let now = self.now_ms();
        let max = i32::try_from(limit.max).unwrap_or(i32::MAX);
        let stmt = match b {
            DbBackend::Postgres => Statement::from_sql_and_values(
                b,
                UPSERT_PG,
                [key.into(), now.into(), ms(limit.window).into(), max.into()],
            ),
            DbBackend::Sqlite => Statement::from_sql_and_values(
                b,
                UPSERT_SQLITE,
                [
                    key.into(),
                    now.into(),
                    ms(limit.window).into(),
                    max.into(),
                    now.into(),
                    now.into(),
                    now.into(),
                ],
            ),
            DbBackend::MySql | _ => {
                return Err(DbErr::Custom(
                    "auth-local rate limits need Postgres or SQLite".into(),
                ));
            }
        };
        let row = db
            .query_one_raw(stmt)
            .await?
            .ok_or_else(|| DbErr::Custom("the rate limit upsert returned nothing".into()))?;
        let count: i32 = row.try_get("", "count")?;
        if self.counted.fetch_add(1, Ordering::Relaxed) % PRUNE_EVERY == PRUNE_EVERY - 1 {
            let prune = match b {
                DbBackend::Postgres => PRUNE_PG,
                _ => PRUNE_SQLITE,
            };
            let _ = db
                .execute_raw(Statement::from_sql_and_values(b, prune, [now.into()]))
                .await;
        }
        Ok(u32::try_from(count).unwrap_or(0))
    }

    /// Count one event, unless that takes `key` over its limit; `false`
    /// then.
    pub async fn take<C: ConnectionTrait>(
        &self,
        db: &C,
        key: &str,
        limit: RateLimit,
    ) -> Result<bool, DbErr> {
        Ok(self.hit(db, key, limit).await? <= limit.max)
    }

    pub async fn clear<C: ConnectionTrait>(&self, db: &C, key: &str) -> Result<(), DbErr> {
        auth_rate_limit::Entity::delete_by_id(key.to_string())
            .exec(db)
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::{Database, Schema};

    #[tokio::test]
    async fn a_key_is_blocked_after_max_failures_until_the_window_ends() {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        let schema = Schema::new(db.get_database_backend());
        db.execute(&schema.create_table_from_entity(auth_rate_limit::Entity))
            .await
            .unwrap();
        let fake = parton_clock::FakeClock::frozen_now();
        let l = Limiter::new(SliceClock::fixed(fake.clock()));
        let lim = RateLimit::new(2, Duration::from_millis(150));
        assert!(l.blocked(&db, "a").await.unwrap().is_none());
        l.hit(&db, "a", lim).await.unwrap();
        assert!(l.blocked(&db, "a").await.unwrap().is_none());
        l.hit(&db, "a", lim).await.unwrap();
        assert!(l.blocked(&db, "a").await.unwrap().is_some());
        assert!(l.blocked(&db, "b").await.unwrap().is_none());
        // another process (a replica, or after a restart) sees the same count
        let other = Limiter::new(SliceClock::fixed(fake.clock()));
        assert!(other.blocked(&db, "a").await.unwrap().is_some());
        fake.travel(Duration::from_millis(200));
        assert!(l.blocked(&db, "a").await.unwrap().is_none());
        assert_eq!(
            l.hit(&db, "a", lim).await.unwrap(),
            1,
            "a new window starts"
        );
        l.hit(&db, "a", lim).await.unwrap();
        l.clear(&db, "a").await.unwrap();
        assert!(l.blocked(&db, "a").await.unwrap().is_none());
        assert!(l.take(&db, "c", lim).await.unwrap());
        assert!(l.take(&db, "c", lim).await.unwrap());
        assert!(!l.take(&db, "c", lim).await.unwrap());
    }

    /// The window on the limiter's clock: blocked until one millisecond
    /// before it ends, open at its end, with no sleeping.
    #[tokio::test]
    async fn a_window_reopens_when_the_clock_travels_past_it() {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        let schema = Schema::new(db.get_database_backend());
        db.execute(&schema.create_table_from_entity(auth_rate_limit::Entity))
            .await
            .unwrap();
        let fake = parton_clock::FakeClock::frozen_now();
        let l = Limiter::new(SliceClock::fixed(fake.clock()));
        let lim = RateLimit::new(2, Duration::from_secs(15 * 60));
        assert!(l.take(&db, "a", lim).await.unwrap());
        assert!(l.take(&db, "a", lim).await.unwrap());
        assert!(!l.take(&db, "a", lim).await.unwrap());
        assert_eq!(
            l.blocked(&db, "a").await.unwrap(),
            Some(Duration::from_secs(15 * 60))
        );
        fake.travel(Duration::from_secs(15 * 60) - Duration::from_millis(1));
        assert_eq!(
            l.blocked(&db, "a").await.unwrap(),
            Some(Duration::from_millis(1))
        );
        fake.travel(Duration::from_millis(1));
        assert!(l.blocked(&db, "a").await.unwrap().is_none());
        assert_eq!(l.hit(&db, "a", lim).await.unwrap(), 1, "a new window");
    }
}
