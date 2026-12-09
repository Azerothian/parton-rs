//! Server-side sessions with [tower-sessions](https://docs.rs/tower-sessions).

use std::sync::{Arc, Mutex};

use axum::Router;
use sandwich::Error;
use tower_sessions::cookie::time::Duration as CookieDuration;
use tower_sessions::cookie::SameSite;
use tower_sessions::{Expiry, SessionManagerLayer, SessionStore};

/// Wraps a router in the session layer.
pub(crate) type ApplySessions = Arc<dyn Fn(Router) -> Router + Send + Sync>;

/// The session cookie's default name.
pub const DEFAULT_SESSION_COOKIE: &str = "parton.sid";

/// The layer [`crate::AxumSlice::sessions`] starts from, before your
/// `configure` function: cookie `parton.sid`, `HttpOnly`, `Secure`,
/// `SameSite=Lax` (`Strict`, tower-sessions' default, drops the cookie when an
/// identity provider redirects back to a login callback), and sessions that
/// expire after 24 hours without changes.
pub fn default_layer<St: SessionStore + Clone>(store: St) -> SessionManagerLayer<St> {
    SessionManagerLayer::new(store)
        .with_name(DEFAULT_SESSION_COOKIE)
        .with_same_site(SameSite::Lax)
        .with_expiry(Expiry::OnInactivity(CookieDuration::hours(24)))
}

/// Cookie options that apply to any store's layer, for
/// [`crate::AxumSlice::sessions_from_env_with`] (which picks Redis or memory
/// at run time, so a `configure` function on one layer type cannot be
/// given). Starts from [`default_layer`]'s cookie.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SessionCookie {
    /// The `Secure` attribute (default on; off only for plain `http` in
    /// development).
    pub secure: bool,
}

impl Default for SessionCookie {
    fn default() -> Self {
        SessionCookie { secure: true }
    }
}

impl SessionCookie {
    /// Sets the `Secure` attribute.
    pub fn secure(mut self, on: bool) -> Self {
        self.secure = on;
        self
    }

    /// `layer` with these options.
    pub fn apply<St: SessionStore + Clone>(
        &self,
        layer: SessionManagerLayer<St>,
    ) -> SessionManagerLayer<St> {
        layer.with_secure(self.secure)
    }
}

pub(crate) fn apply<St: SessionStore + Clone>(layer: SessionManagerLayer<St>) -> ApplySessions {
    Arc::new(move |r: Router| r.layer(layer.clone()))
}

pub(crate) enum Sessions {
    Off,
    /// Asked for, but not available in this build: `start()` fails.
    #[cfg_attr(feature = "redis", allow(dead_code))]
    Unavailable(String),
    /// A store that needs no connection (memory, or one the app built).
    Ready(ApplySessions),
    /// Redis, connected during `INITIALIZE`.
    #[cfg(feature = "redis")]
    Redis(redis::RedisSessions),
    /// Redis or memory, picked at the first `INITIALIZE` from the jam's
    /// `PARTON_REDIS_URL` ([`crate::AxumSlice::sessions_from_env`]).
    FromEnv(FromEnvSessions),
}

/// [`Sessions::FromEnv`]: the cookie options, and the store once picked.
pub(crate) struct FromEnvSessions {
    cookie: SessionCookie,
    picked: Mutex<Option<Arc<Sessions>>>,
}

impl FromEnvSessions {
    pub(crate) fn new(cookie: SessionCookie) -> Self {
        FromEnvSessions {
            cookie,
            picked: Mutex::new(None),
        }
    }

    fn picked(&self) -> Option<Arc<Sessions>> {
        lock(&self.picked).clone()
    }

    /// The store for `redis_url`, picked once (a restart keeps the store,
    /// so memory sessions survive it like the app's own store would).
    fn pick(&self, redis_url: Option<&str>) -> Arc<Sessions> {
        let mut picked = lock(&self.picked);
        if let Some(s) = picked.as_ref() {
            return s.clone();
        }
        let cookie = self.cookie.clone();
        let s = match redis_url {
            #[cfg(feature = "redis")]
            Some(url) => Sessions::Redis(redis::RedisSessions::new(
                url.to_string(),
                Box::new(move |l| cookie.apply(l)),
            )),
            #[cfg(not(feature = "redis"))]
            Some(_) => Sessions::Unavailable(
                "PARTON_REDIS_URL is set, but parton-axum was built without the `redis` feature"
                    .into(),
            ),
            None => Sessions::Ready(apply(
                cookie.apply(default_layer(tower_sessions::MemoryStore::default())),
            )),
        };
        let s = Arc::new(s);
        *picked = Some(s.clone());
        s
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl Sessions {
    /// The layer to use now, if sessions are on and (for Redis) connected.
    pub(crate) fn current(&self) -> Option<ApplySessions> {
        match self {
            Sessions::Off | Sessions::Unavailable(_) => None,
            Sessions::Ready(apply) => Some(apply.clone()),
            #[cfg(feature = "redis")]
            Sessions::Redis(r) => r.current(),
            Sessions::FromEnv(f) => f.picked().and_then(|s| s.current()),
        }
    }

    pub(crate) fn enabled(&self) -> bool {
        !matches!(self, Sessions::Off)
    }

    /// Connect the store; `redis_url` is the section's, for
    /// [`Sessions::FromEnv`].
    pub(crate) async fn connect(&self, redis_url: Option<&str>) -> Result<(), Error> {
        match self {
            Sessions::FromEnv(f) => {
                let picked = f.pick(redis_url);
                Box::pin(picked.connect(None)).await
            }
            #[cfg(feature = "redis")]
            Sessions::Redis(r) => r.connect().await,
            Sessions::Unavailable(why) => Err(Error::msg(format!("axum sessions: {why}"))),
            _ => Ok(()),
        }
    }

    pub(crate) async fn close(&self) {
        match self {
            #[cfg(feature = "redis")]
            Sessions::Redis(r) => r.close().await,
            Sessions::FromEnv(f) => {
                if let Some(picked) = f.picked() {
                    Box::pin(picked.close()).await;
                }
            }
            _ => {}
        }
    }
}

#[cfg(feature = "redis")]
pub(crate) mod redis {
    use super::*;
    use sandwich::ResultExt;
    use std::sync::Mutex;
    use tower_sessions_redis_store::fred::prelude::{ClientLike, Config, Pool, ReconnectPolicy};
    use tower_sessions_redis_store::RedisStore;

    /// The Redis session layer type, for [`crate::AxumSlice::redis_sessions_with`].
    pub type RedisSessionLayer = SessionManagerLayer<RedisStore<Pool>>;

    type Configure = Box<dyn Fn(RedisSessionLayer) -> RedisSessionLayer + Send + Sync>;

    pub(crate) struct RedisSessions {
        url: String,
        pool_size: usize,
        configure: Configure,
        pool: Mutex<Option<Pool>>,
        apply: Mutex<Option<ApplySessions>>,
    }

    impl RedisSessions {
        pub(crate) fn new(url: String, configure: Configure) -> Self {
            RedisSessions {
                url,
                pool_size: 4,
                configure,
                pool: Mutex::new(None),
                apply: Mutex::new(None),
            }
        }

        pub(crate) fn current(&self) -> Option<ApplySessions> {
            lock(&self.apply).clone()
        }

        pub(crate) async fn connect(&self) -> Result<(), Error> {
            let config = Config::from_url(&self.url).handler_err()?;
            let pool = Pool::new(
                config,
                None,
                None,
                Some(ReconnectPolicy::new_exponential(0, 100, 30_000, 2)),
                self.pool_size,
            )
            .handler_err()?;
            // fail start if Redis is unreachable, rather than every request
            tokio::time::timeout(std::time::Duration::from_secs(10), pool.init())
                .await
                .map_err(|_| Error::msg(format!("timed out connecting to Redis at {}", self.url)))?
                .handler_err()?;
            let layer = (self.configure)(default_layer(RedisStore::new(pool.clone())));
            *lock(&self.apply) = Some(apply(layer));
            *lock(&self.pool) = Some(pool);
            Ok(())
        }

        pub(crate) async fn close(&self) {
            lock(&self.apply).take();
            let pool = lock(&self.pool).take();
            if let Some(pool) = pool {
                if let Err(e) = pool.quit().await {
                    tracing::warn!(error = %e, "axum: closing the Redis session pool failed");
                }
            }
        }
    }

    fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
        m.lock().unwrap_or_else(|e| e.into_inner())
    }
}
