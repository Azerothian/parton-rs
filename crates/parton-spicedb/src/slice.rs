//! `SpiceDbSlice`: the connection and the schema.
//!
//! The slice declares a sandwich readiness check, `spicedb`
//! ([`READINESS_CHECK`]): one `ReadSchema` ([`Authz::ping`]) within
//! [`READINESS_TIMEOUT`], failing while there is no connection (before
//! `INITIALIZE`, after `SHUTDOWN`). No liveness check: a SpiceDB outage
//! takes the process out of rotation but never restarts it.
//! [`SpiceDbSlice::readiness_check`]`(false)` leaves it out.

use std::sync::Arc;
use std::time::{Duration, Instant};

use parton_sea_orm::config::{read_setting, read_setting_any};
use parton_sea_orm::PositiveDuration;
use sandwich::config::{Env, FieldInfo, FieldValue, FromEnv, SectionError, ValueKind};
use sandwich::{events, slice, Error, Event, FromCall, Loaf, Secret, Section, Signal};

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

/// `PARTON_SPICEDB_ENDPOINT`: the SpiceDB server ([`SpiceDbConfig::endpoint`]).
pub const ENDPOINT_ENV: &str = "PARTON_SPICEDB_ENDPOINT";
/// `PARTON_SPICEDB_PRESHARED_KEY`: its preshared key.
pub const PRESHARED_KEY_ENV: &str = "PARTON_SPICEDB_PRESHARED_KEY";
/// The old name of [`ENDPOINT_ENV`], still read when it is unset.
pub const ENDPOINT_ALIAS: &str = "SPICEDB_ENDPOINT";
/// The old name of [`PRESHARED_KEY_ENV`], still read when it is unset.
pub const PRESHARED_KEY_ALIAS: &str = "SPICEDB_PRESHARED_KEY";

const FIELDS: &[FieldInfo] = &[
    FieldInfo::new(NAME, "endpoint", ENDPOINT_ENV)
        .with_aliases(&[ENDPOINT_ALIAS])
        .with_kind(ValueKind::Text)
        .with_doc(
            "The SpiceDB server (`http://spicedb:50051`). Required by `SpiceDbSlice::from_env`.",
        ),
    FieldInfo::new(NAME, "preshared_key", PRESHARED_KEY_ENV)
        .with_aliases(&[PRESHARED_KEY_ALIAS])
        .with_secret(true)
        .with_kind(ValueKind::Text)
        .with_doc("SpiceDB's preshared key. Required by `SpiceDbSlice::from_env`."),
    FieldInfo::new(NAME, "connect_timeout", CONNECT_TIMEOUT_ENV)
        .with_default("30s")
        .with_kind(ValueKind::Time)
        .with_doc("How long the first connection keeps retrying a transient failure."),
];

/// The SpiceDB connection's settings, a sandwich config section read
/// through the jam (`Jam::with_env`, `Jam::configure`); a bad value fails
/// [`SpiceDbSlice`] at load. The endpoint and key are optional here: a slice
/// built with [`SpiceDbSlice::new`] needs neither ([`SpiceDbSlice::from_env`]
/// requires both). Unset, empty or whitespace is unset.
#[derive(Debug, Clone, Default)]
pub struct SpiceDbConfig {
    /// [`ENDPOINT_ENV`] (`PARTON_SPICEDB_ENDPOINT`, or the old
    /// `SPICEDB_ENDPOINT`): `http://spicedb:50051`.
    pub endpoint: Option<String>,
    /// [`PRESHARED_KEY_ENV`] (`PARTON_SPICEDB_PRESHARED_KEY`, or the old
    /// `SPICEDB_PRESHARED_KEY`): never printed, nor in an error.
    pub preshared_key: Option<Secret<String>>,
    /// [`CONNECT_TIMEOUT_ENV`] (`PARTON_SPICEDB_CONNECT_TIMEOUT`), when
    /// [`SpiceDbSlice::connect_timeout`] was not set.
    pub connect_timeout: Option<PositiveDuration>,
}

impl FromEnv for SpiceDbConfig {
    fn section_name() -> &'static str {
        NAME
    }

    fn fields() -> &'static [FieldInfo] {
        FIELDS
    }

    fn field_values(&self) -> Vec<FieldValue> {
        vec![
            FieldValue::shown(self.endpoint.clone()),
            FieldValue::secret(self.preshared_key.as_ref().map(|k| k.expose().clone())),
            FieldValue::shown(Some(sandwich::config::format_duration(
                self.connect_timeout
                    .map_or(DEFAULT_CONNECT_TIMEOUT, PositiveDuration::get),
            ))),
        ]
    }

    fn from_env(env: &Env) -> Result<Self, SectionError> {
        let mut c = SpiceDbConfig::default();
        c.apply_env(env)?;
        Ok(c)
    }

    fn apply_env(&mut self, env: &Env) -> Result<(), SectionError> {
        if let Some(v) = read_setting_any(env, NAME, &[ENDPOINT_ENV, ENDPOINT_ALIAS])? {
            self.endpoint = Some(v);
        }
        if let Some(v) = read_setting_any(env, NAME, &[PRESHARED_KEY_ENV, PRESHARED_KEY_ALIAS])? {
            self.preshared_key = Some(v);
        }
        if let Some(v) = read_setting(env, NAME, CONNECT_TIMEOUT_ENV)? {
            self.connect_timeout = Some(v);
        }
        Ok(())
    }
}

/// Owns the SpiceDB connection and writes the schema the slices declare.
pub struct SpiceDbSlice {
    /// `None`: [`SpiceDbSlice::from_env`], resolved at `LOAD`.
    endpoint: Option<String>,
    key: Option<String>,
    resolved: std::sync::OnceLock<(String, String)>,
    write_schema: bool,
    options: AuthzOptions,
    connect_timeout: Option<Duration>,
    readiness: bool,
    authz: std::sync::RwLock<Option<Authz>>,
    schema: std::sync::RwLock<Option<AuthzSchema>>,
}

/// The name of the slice's readiness check.
pub const READINESS_CHECK: &str = "spicedb";

/// How long the readiness check's `ReadSchema` may take.
pub const READINESS_TIMEOUT: Duration = Duration::from_secs(2);

#[slice(
    name = NAME,
    allow(SPICEDB_SCHEMA, SPICEDB_READY, AUTHZ_FUNCTIONS),
    sections(SpiceDbConfig)
)]
impl SpiceDbSlice {
    /// `endpoint`: `http://spicedb:50051`.
    pub fn new(endpoint: impl Into<String>, preshared_key: impl Into<String>) -> Self {
        SpiceDbSlice {
            endpoint: Some(endpoint.into()),
            key: Some(preshared_key.into()),
            resolved: std::sync::OnceLock::new(),
            write_schema: true,
            options: AuthzOptions::default(),
            connect_timeout: None,
            readiness: true,
            authz: std::sync::RwLock::new(None),
            schema: std::sync::RwLock::new(None),
        }
    }

    /// From `PARTON_SPICEDB_ENDPOINT` and `PARTON_SPICEDB_PRESHARED_KEY` (or
    /// the old `SPICEDB_*` names) in the jam's environment ([`SpiceDbConfig`]:
    /// the process, a `.env` file, `Jam::with_env`), read at `LOAD`; the
    /// slice fails to load naming the variable when either is unset. Never
    /// fails here (the `Result` is kept for callers of the earlier, eager
    /// version).
    pub fn from_env() -> Result<Self, Error> {
        Ok(SpiceDbSlice {
            endpoint: None,
            key: None,
            ..Self::new("", "")
        })
    }

    /// From `config`'s endpoint and key; an error naming the variable when
    /// either is unset.
    pub fn from_config(config: &SpiceDbConfig) -> Result<Self, Error> {
        let (endpoint, key) = Self::connection_from(config).map_err(Error::Section)?;
        Ok(Self::new(endpoint, key))
    }

    fn connection_from(config: &SpiceDbConfig) -> Result<(String, String), SectionError> {
        let endpoint = config
            .endpoint
            .clone()
            .ok_or_else(|| SectionError::missing(NAME, ENDPOINT_ENV))?;
        let key = config
            .preshared_key
            .as_ref()
            .ok_or_else(|| SectionError::missing(NAME, PRESHARED_KEY_ENV))?;
        Ok((endpoint, key.expose().clone()))
    }

    /// The endpoint and key `INITIALIZE` connects with.
    fn connection(&self) -> (&str, &str) {
        match (&self.endpoint, &self.key, self.resolved.get()) {
            (Some(e), Some(k), _) => (e, k),
            (_, _, Some((e, k))) => (e, k),
            _ => ("", ""),
        }
    }

    /// [`SpiceDbSlice::from_env`]: the endpoint and key from the jam.
    #[on(events::LOAD)]
    async fn load(self: Arc<Self>, config: Section<SpiceDbConfig>) -> Result<(), Error> {
        if self.endpoint.is_some() {
            return Ok(());
        }
        let connection = Self::connection_from(&config).map_err(Error::Section)?;
        let _ = self.resolved.set(connection);
        Ok(())
    }

    /// Whether the slice declares its readiness check, `spicedb` (default
    /// on; see the module docs).
    pub fn readiness_check(mut self, on: bool) -> Self {
        self.readiness = on;
        self
    }

    /// The readiness check: SpiceDB answers a `ReadSchema` in time.
    #[register]
    fn checks(self: &Arc<Self>, r: &mut sandwich::Registrar<Self>) {
        if !self.readiness {
            return;
        }
        r.readiness(READINESS_CHECK, |me| async move {
            let authz = me
                .authz()
                .map_err(|_| "no SpiceDB connection (not started, or stopped)".to_string())?;
            authz
                .ping(READINESS_TIMEOUT)
                .await
                .map_err(|e| e.to_string())
        });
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
    /// [`SpiceDbSlice::connect_timeout`]), with
    /// `PARTON_SPICEDB_CONNECT_TIMEOUT` read from the process environment
    /// (`INITIALIZE` reads the jam's [`SpiceDbConfig`]); an unparsable value
    /// is an error.
    pub fn connect_timeout_value(&self) -> Result<Duration, Error> {
        if let Some(t) = self.connect_timeout {
            return Ok(t);
        }
        let config = SpiceDbConfig::from_env(&Env::process()).map_err(Error::Section)?;
        Ok(self.connect_timeout_from(&config))
    }

    /// The connect timeout `INITIALIZE` uses with the jam's `config`: the
    /// builder's ([`SpiceDbSlice::connect_timeout`]), else `config`'s, else
    /// [`DEFAULT_CONNECT_TIMEOUT`].
    pub fn connect_timeout_from(&self, config: &SpiceDbConfig) -> Duration {
        self.connect_timeout
            .or(config.connect_timeout.map(PositiveDuration::get))
            .unwrap_or(DEFAULT_CONNECT_TIMEOUT)
    }

    /// The connection, once `INITIALIZE` has made it.
    pub fn authz(&self) -> Result<Authz, Error> {
        self.authz
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(|| Error::NotReady("the spicedb connection".into()))
    }

    /// The schema the slices declared.
    pub fn schema(&self) -> Result<AuthzSchema, Error> {
        self.schema
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(|| Error::NotReady("the spicedb schema".into()))
    }

    #[on(events::INITIALIZE)]
    async fn initialize(
        self: Arc<Self>,
        loaf: Loaf,
        config: Section<SpiceDbConfig>,
    ) -> Result<(), Error> {
        let timeout = self.connect_timeout_from(&config);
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
                let (endpoint, key) = self.connection();
                let authz = Authz::connect_with(endpoint, key, self.options.clone()).await?;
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
            tracing::warn!(endpoint = %self.connection().0, attempt = attempts, retry_in = ?backoff.min(left),
                error = %e, "spicedb: connecting failed; retrying");
            tokio::time::sleep(backoff.min(left)).await;
            backoff = (backoff * 2).min(Duration::from_secs(2));
        };
        *self.schema.write().unwrap_or_else(|e| e.into_inner()) = Some(schema);
        *self.authz.write().unwrap_or_else(|e| e.into_inner()) = Some(authz);
        loaf.emit(SPICEDB_READY, ()).await
    }

    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>) -> Result<(), Error> {
        self.authz.write().unwrap_or_else(|e| e.into_inner()).take();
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
