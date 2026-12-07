//! `SpiceDbSlice`: the connection and the schema.

use std::sync::{Arc, Mutex};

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

/// Owns the SpiceDB connection and writes the schema the slices declare.
pub struct SpiceDbSlice {
    endpoint: String,
    key: String,
    write_schema: bool,
    options: AuthzOptions,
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
        let authz = Authz::connect_with(&self.endpoint, &self.key, self.options.clone())
            .await
            .map_err(Error::handler)?;
        let schema = loaf.execute(SPICEDB_SCHEMA, AuthzSchema::new(), ()).await?;
        schema.validate().map_err(Error::handler)?;
        if self.write_schema && !schema.definitions().is_empty() {
            let zed = schema.to_zed().map_err(Error::handler)?;
            authz.write_schema(&zed).await.map_err(Error::handler)?;
        }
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
