//! `SpiceDbSlice`: the connection and the schema.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sandwich::{events, slice, Error, Event, FromCall, Loaf, Signal};

use crate::client::{Authz, AuthzOptions};
use crate::model::AuthzSchema;

/// The slice name.
pub const NAME: &str = "spicedb";

/// Waterfall: each slice adds its definitions (`schema.definition(..)`).
/// Definitions of the same name merge.
pub const SPICEDB_SCHEMA: Event<AuthzSchema> = Event::new("spicedb:schema");

/// Waterfall: the names of the functions a role can be granted
/// (`function:<service>/<verb>#call`, [`crate::function_schema`]); the
/// slice serving them adds them (parton-temporalize), and the authorization
/// file checks its `functions` grants against them.
pub const AUTHZ_FUNCTIONS: Event<Vec<String>> = Event::new("spicedb:functions");

/// Emitted once connected and the schema is written, inside `INITIALIZE`.
pub const SPICEDB_READY: Signal = Signal::new("spicedb:ready");

/// The environment variable `INITIALIZE` reads for the connect timeout
/// (`30`, `30s`, `500ms`, `2m`) when [`SpiceDbSlice::connect_timeout`] was
/// not set.
pub const CONNECT_TIMEOUT_ENV: &str = "PARTON_SPICEDB_CONNECT_TIMEOUT";

/// How long `INITIALIZE` keeps retrying a transient failure, by default
/// ([`SpiceDbSlice::connect_timeout`]).
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// Owns the SpiceDB connection and writes the schema the slices declare.
pub struct SpiceDbSlice {
    endpoint: String,
    key: String,
    write_schema: bool,
    options: AuthzOptions,
    connect_timeout: Option<Duration>,
    authz: Mutex<Option<Authz>>,
    schema: Mutex<Option<AuthzSchema>>,
}

#[slice(name = NAME, allow(SPICEDB_SCHEMA, SPICEDB_READY, AUTHZ_FUNCTIONS))]
impl SpiceDbSlice {
    /// `endpoint`: `http://spicedb:50051`.
    pub fn new(endpoint: impl Into<String>, preshared_key: impl Into<String>) -> Self {
        SpiceDbSlice {
            endpoint: endpoint.into(),
            key: preshared_key.into(),
            write_schema: true,
            options: AuthzOptions::default(),
            connect_timeout: None,
            authz: Mutex::new(None),
            schema: Mutex::new(None),
        }
    }

    /// From `SPICEDB_ENDPOINT` and `SPICEDB_PRESHARED_KEY`.
    pub fn from_env() -> Result<Self, Error> {
        let get = |k: &str| std::env::var(k).map_err(|_| Error::msg(format!("{k} is not set")));
        Ok(Self::new(
            get("SPICEDB_ENDPOINT")?,
            get("SPICEDB_PRESHARED_KEY")?,
        ))
    }

    /// Write the declared schema on `INITIALIZE` (default on). Turn it off
    /// where the schema is applied separately (`zed schema write`).
    pub fn write_schema(mut self, on: bool) -> Self {
        self.write_schema = on;
        self
    }

    /// Timeouts, keepalive and retries of the connection (default
    /// [`AuthzOptions::default`]: 5 s connect, 10 s per call, keepalive
    /// every 20 s, 2 retries of `UNAVAILABLE`).
    pub fn options(mut self, options: AuthzOptions) -> Self {
        self.options = options;
        self
    }

    /// How long `INITIALIZE` keeps retrying a transient failure to connect
    /// or write the schema ([`crate::AuthzError::is_transient`]: refused,
    /// reset, `UNAVAILABLE`, ...; never a TLS or certificate failure)
    /// before start fails; each attempt still
    /// has [`AuthzOptions::connect_timeout`]. Unset: [`CONNECT_TIMEOUT_ENV`]
    /// (`PARTON_SPICEDB_CONNECT_TIMEOUT`) when set, else
    /// [`DEFAULT_CONNECT_TIMEOUT`].
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }

    /// The connect timeout `INITIALIZE` uses (see
    /// [`SpiceDbSlice::connect_timeout`]); an unparsable
    /// `PARTON_SPICEDB_CONNECT_TIMEOUT` is an error.
    pub fn connect_timeout_value(&self) -> Result<Duration, Error> {
        if let Some(t) = self.connect_timeout {
            return Ok(t);
        }
        match std::env::var(CONNECT_TIMEOUT_ENV) {
            Ok(t) if !t.trim().is_empty() => parse_duration(&t).ok_or_else(|| {
                Error::msg(format!(
                    "{CONNECT_TIMEOUT_ENV}: not a duration (`30`, `30s`, `500ms`, `2m`): `{t}`"
                ))
            }),
            _ => Ok(DEFAULT_CONNECT_TIMEOUT),
        }
    }

    /// The connection, once `INITIALIZE` has made it.
    pub fn authz(&self) -> Result<Authz, Error> {
        self.authz
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(|| Error::NotReady("the spicedb connection".into()))
    }

    /// The schema the slices declared.
    pub fn schema(&self) -> Result<AuthzSchema, Error> {
        self.schema
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(|| Error::NotReady("the spicedb schema".into()))
    }

    #[on(events::INITIALIZE)]
    async fn initialize(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        let timeout = self.connect_timeout_value()?;
        let schema = loaf.execute(SPICEDB_SCHEMA, AuthzSchema::new(), ()).await?;
        schema.validate().map_err(Error::handler)?;
        let zed = if self.write_schema && !schema.definitions().is_empty() {
            Some(schema.to_zed().map_err(Error::handler)?)
        } else {
            None
        };
        // connect and write the schema, retrying a transient failure (the
        // server starting, a connection dropped) until the timeout
        let deadline = Instant::now() + timeout;
        let mut backoff = Duration::from_millis(100);
        let mut attempts = 0u32;
        let authz = loop {
            attempts += 1;
            let attempt = async {
                let authz =
                    Authz::connect_with(&self.endpoint, &self.key, self.options.clone()).await?;
                if let Some(zed) = &zed {
                    authz.write_schema(zed).await?;
                }
                Ok::<_, crate::AuthzError>(authz)
            };
            let e = match attempt.await {
                Ok(authz) => break authz,
                Err(e) if !e.is_transient() => return Err(Error::handler(e)),
                Err(e) => e,
            };
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(Error::msg(format!(
                    "spicedb: still failing after {timeout:?} ({attempts} attempts; \
                     {CONNECT_TIMEOUT_ENV} sets how long to retry): {e}"
                )));
            }
            tracing::warn!(endpoint = %self.endpoint, attempt = attempts, retry_in = ?backoff.min(left),
                error = %e, "spicedb: connecting failed; retrying");
            tokio::time::sleep(backoff.min(left)).await;
            backoff = (backoff * 2).min(Duration::from_secs(2));
        };
        *self.schema.lock().unwrap_or_else(|e| e.into_inner()) = Some(schema);
        *self.authz.lock().unwrap_or_else(|e| e.into_inner()) = Some(authz);
        loaf.emit(SPICEDB_READY, ()).await
    }

    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>) -> Result<(), Error> {
        self.authz.lock().unwrap_or_else(|e| e.into_inner()).take();
        Ok(())
    }
}

impl<A: Send + Sync + 'static> FromCall<A> for Authz {
    fn from_call(loaf: &Loaf, _args: &Arc<A>) -> Result<Self, Error> {
        loaf.get::<SpiceDbSlice>()
            .ok_or_else(|| Error::missing(NAME))?
            .authz()
    }
}

/// `30` (seconds), `30s`, `500ms` or `2m`; zero is refused.
fn parse_duration(s: &str) -> Option<Duration> {
    let t = s.trim();
    let (n, unit) = match t.find(|c: char| !c.is_ascii_digit()) {
        Some(i) => (&t[..i], t[i..].trim()),
        None => (t, "s"),
    };
    let n: u64 = n.parse().ok()?;
    let d = match unit {
        "ms" => Duration::from_millis(n),
        "s" => Duration::from_secs(n),
        "m" => Duration::from_secs(n.checked_mul(60)?),
        _ => return None,
    };
    (!d.is_zero()).then_some(d)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations() {
        assert_eq!(parse_duration("30"), Some(Duration::from_secs(30)));
        assert_eq!(parse_duration("500ms"), Some(Duration::from_millis(500)));
        assert_eq!(parse_duration("2m"), Some(Duration::from_secs(120)));
        assert_eq!(parse_duration("0"), None);
        assert_eq!(parse_duration("soon"), None);
    }
}
