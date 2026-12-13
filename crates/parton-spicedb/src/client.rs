//! A small SpiceDB client over the generated gRPC API: relationships as
//! values (`item:1#viewer@user:7`), and the calls the materializer and the
//! mutation workflows need.

use std::future::Future;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use futures::{Stream, StreamExt};
use tonic::metadata::MetadataValue;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Channel, Endpoint};
use tonic::{Request, Status};

use crate::proto::authzed::api::v1 as pb;
use pb::consistency::Requirement;
use pb::permissions_service_client::PermissionsServiceClient;
use pb::schema_service_client::SchemaServiceClient;
use pb::watch_service_client::WatchServiceClient;

/// A SpiceDB call failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthzError {
    pub message: String,
    /// The gRPC status, when SpiceDB answered; `UNAVAILABLE` when no
    /// connection could be made ([`Authz::connect_with`]).
    pub code: Option<tonic::Code>,
}

impl AuthzError {
    pub fn msg(message: impl Into<String>) -> Self {
        AuthzError {
            message: message.into(),
            code: None,
        }
    }

    /// Whether the failure may pass by itself (the server starting or
    /// restarting, a connection dropped on the way): no connection,
    /// `UNAVAILABLE`, `CANCELLED`, `DEADLINE_EXCEEDED`, `ABORTED`, or
    /// `UNKNOWN` from the transport (a broken pipe). A TLS or certificate
    /// failure is not (it has no code: the configuration's to fix).
    pub fn is_transient(&self) -> bool {
        use tonic::Code;
        match self.code {
            Some(Code::Unavailable | Code::Cancelled | Code::DeadlineExceeded | Code::Aborted) => {
                true
            }
            Some(Code::Unknown) => self.message.contains("transport error"),
            _ => false,
        }
    }
}

impl std::fmt::Display for AuthzError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for AuthzError {}

impl From<Status> for AuthzError {
    fn from(s: Status) -> Self {
        use tonic::Code;
        // a transport status caused by TLS (a certificate refused, a failed
        // handshake) is the configuration's: no code, never retried
        if matches!(
            s.code(),
            Code::Unavailable | Code::Unknown | Code::Cancelled | Code::Internal
        ) && std::error::Error::source(&s).is_some_and(tls_failure)
        {
            return AuthzError {
                message: format!(
                    "spicedb: TLS failure: {}",
                    error_chain(std::error::Error::source(&s).expect("checked"))
                ),
                code: None,
            };
        }
        AuthzError {
            message: format!("spicedb: {:?}: {}", s.code(), s.message()),
            code: Some(s.code()),
        }
    }
}

/// `e` and its sources, `: `-separated.
fn error_chain(e: &(dyn std::error::Error + 'static)) -> String {
    let mut out = e.to_string();
    let mut next = e.source();
    while let Some(e) = next {
        out.push_str(": ");
        out.push_str(&e.to_string());
        next = e.source();
    }
    out
}

/// Whether `e`, or anything in its source chain, is a TLS failure: a
/// certificate refused (unknown issuer, wrong name, expired), a handshake
/// that failed on garbage (TLS spoken to a server without it: rustls'
/// `InvalidData`), or TLS asked of a client built without it. That is the
/// configuration's, never transient. A connection dropped or refused, even
/// mid-handshake (an EOF, a reset), is not: it is the server's state.
/// Only each error's own `Display` is read (an outer `Debug` repeats the
/// whole chain).
pub(crate) fn tls_failure(e: &(dyn std::error::Error + 'static)) -> bool {
    use std::io::ErrorKind as K;
    let mut next = Some(e);
    while let Some(e) = next {
        if let Some(io) = e.downcast_ref::<std::io::Error>() {
            match io.kind() {
                K::InvalidData => return true,
                K::ConnectionReset
                | K::ConnectionAborted
                | K::ConnectionRefused
                | K::BrokenPipe
                | K::UnexpectedEof => return false,
                _ => {}
            }
        }
        let text = e.to_string().to_ascii_lowercase();
        if ["certificate", "x509", "rustls", "tls"]
            .iter()
            .any(|m| text.contains(m))
        {
            return true;
        }
        next = e.source();
    }
    false
}

/// `type:id`
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Object {
    pub ty: String,
    pub id: String,
}

impl Object {
    pub fn new(ty: impl Into<String>, id: impl ToString) -> Self {
        Object {
            ty: ty.into(),
            id: id.to_string(),
        }
    }

    fn pb(&self) -> pb::ObjectReference {
        pb::ObjectReference {
            object_type: self.ty.clone(),
            object_id: self.id.clone(),
        }
    }
}

impl std::fmt::Display for Object {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.ty, self.id)
    }
}

/// `type:id`, `type:id#relation` or `type:*`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Subject {
    pub object: Object,
    pub relation: Option<String>,
}

impl Subject {
    pub fn user(id: impl ToString) -> Self {
        Subject {
            object: Object::new("user", id),
            relation: None,
        }
    }

    pub fn set(ty: impl Into<String>, id: impl ToString, relation: impl Into<String>) -> Self {
        Subject {
            object: Object::new(ty, id),
            relation: Some(relation.into()),
        }
    }

    fn pb(&self) -> pb::SubjectReference {
        pb::SubjectReference {
            object: Some(self.object.pb()),
            optional_relation: self.relation.clone().unwrap_or_default(),
        }
    }
}

impl std::fmt::Display for Subject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.relation {
            Some(r) => write!(f, "{}#{r}", self.object),
            None => write!(f, "{}", self.object),
        }
    }
}

/// `resource#relation@subject`
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Rel {
    pub resource: Object,
    pub relation: String,
    pub subject: Subject,
}

impl Rel {
    pub fn new(resource: Object, relation: impl Into<String>, subject: Subject) -> Self {
        Rel {
            resource,
            relation: relation.into(),
            subject,
        }
    }

    fn pb(&self) -> pb::Relationship {
        pb::Relationship {
            resource: Some(self.resource.pb()),
            relation: self.relation.clone(),
            subject: Some(self.subject.pb()),
            optional_caveat: None,
            optional_expires_at: None,
        }
    }

    fn from_pb(r: pb::Relationship) -> Option<Self> {
        let res = r.resource?;
        let sub = r.subject?;
        let so = sub.object?;
        Some(Rel {
            resource: Object::new(res.object_type, res.object_id),
            relation: r.relation,
            subject: Subject {
                object: Object::new(so.object_type, so.object_id),
                relation: (!sub.optional_relation.is_empty()).then_some(sub.optional_relation),
            },
        })
    }
}

impl std::fmt::Display for Rel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}#{}@{}", self.resource, self.relation, self.subject)
    }
}

fn parse_object(s: &str) -> Option<Object> {
    let (t, i) = s.split_once(':')?;
    (!t.is_empty() && !i.is_empty()).then(|| Object::new(t, i))
}

impl FromStr for Rel {
    type Err = AuthzError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let bad = || {
            AuthzError::msg(format!(
                "`{s}` is not `type:id#relation@type:id[#relation]`"
            ))
        };
        let (left, right) = s.split_once('@').ok_or_else(bad)?;
        let (res, rel) = left.split_once('#').ok_or_else(bad)?;
        let (sub, sub_rel) = match right.split_once('#') {
            Some((o, r)) => (o, Some(r.to_string())),
            None => (right, None),
        };
        Ok(Rel {
            resource: parse_object(res).ok_or_else(bad)?,
            relation: rel.to_string(),
            subject: Subject {
                object: parse_object(sub).ok_or_else(bad)?,
                relation: sub_rel,
            },
        })
    }
}

/// A change to one relationship.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Update {
    /// Create or keep.
    Touch(Rel),
    Delete(Rel),
}

impl Update {
    pub fn rel(&self) -> &Rel {
        match self {
            Update::Touch(r) | Update::Delete(r) => r,
        }
    }

    fn pb(&self) -> pb::RelationshipUpdate {
        let (op, r) = match self {
            Update::Touch(r) => (pb::relationship_update::Operation::Touch, r),
            Update::Delete(r) => (pb::relationship_update::Operation::Delete, r),
        };
        pb::RelationshipUpdate {
            operation: op as i32,
            relationship: Some(r.pb()),
        }
    }

    fn from_pb(u: pb::RelationshipUpdate) -> Option<Self> {
        let rel = Rel::from_pb(u.relationship?)?;
        match pb::relationship_update::Operation::try_from(u.operation).ok()? {
            pb::relationship_update::Operation::Delete => Some(Update::Delete(rel)),
            pb::relationship_update::Operation::Create
            | pb::relationship_update::Operation::Touch => Some(Update::Touch(rel)),
            pb::relationship_update::Operation::Unspecified => None,
        }
    }
}

/// How fresh a read must be.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Consistency {
    /// Whatever is cheapest (may be slightly stale).
    MinimizeLatency,
    /// At least as fresh as a revision (a write's token).
    AtLeast(String),
    /// Exactly at a revision.
    AtExact(String),
    /// The latest.
    Full,
}

impl Consistency {
    fn pb(&self) -> pb::Consistency {
        let req = match self {
            Consistency::MinimizeLatency => Requirement::MinimizeLatency(true),
            Consistency::AtLeast(t) => {
                Requirement::AtLeastAsFresh(pb::ZedToken { token: t.clone() })
            }
            Consistency::AtExact(t) => {
                Requirement::AtExactSnapshot(pb::ZedToken { token: t.clone() })
            }
            Consistency::Full => Requirement::FullyConsistent(true),
        };
        pb::Consistency {
            requirement: Some(req),
        }
    }
}

/// Which relationships to read or delete.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Filter {
    pub resource_type: String,
    pub resource_id: Option<String>,
    pub relation: Option<String>,
    /// `(type, id)` of the subject.
    pub subject: Option<(String, Option<String>)>,
}

impl Filter {
    pub fn resource_type(ty: impl Into<String>) -> Self {
        Filter {
            resource_type: ty.into(),
            ..Default::default()
        }
    }

    pub fn resource(o: &Object) -> Self {
        Filter {
            resource_type: o.ty.clone(),
            resource_id: Some(o.id.clone()),
            ..Default::default()
        }
    }

    pub fn relation(mut self, r: impl Into<String>) -> Self {
        self.relation = Some(r.into());
        self
    }

    pub fn subject(mut self, ty: impl Into<String>, id: Option<String>) -> Self {
        self.subject = Some((ty.into(), id));
        self
    }

    fn pb(&self) -> pb::RelationshipFilter {
        pb::RelationshipFilter {
            resource_type: self.resource_type.clone(),
            optional_resource_id: self.resource_id.clone().unwrap_or_default(),
            optional_resource_id_prefix: String::new(),
            optional_relation: self.relation.clone().unwrap_or_default(),
            optional_subject_filter: self.subject.as_ref().map(|(t, id)| pb::SubjectFilter {
                subject_type: t.clone(),
                optional_subject_id: id.clone().unwrap_or_default(),
                optional_relation: None,
            }),
        }
    }
}

/// One batch of changes from [`Authz::watch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Changes {
    pub updates: Vec<Update>,
    /// The revision these changes bring the reader up to.
    pub through: String,
}

/// Adds `authorization: Bearer <key>` to every call.
#[derive(Clone)]
pub struct Bearer(MetadataValue<tonic::metadata::Ascii>);

impl tonic::service::Interceptor for Bearer {
    fn call(&mut self, mut req: Request<()>) -> Result<Request<()>, Status> {
        req.metadata_mut().insert("authorization", self.0.clone());
        Ok(req)
    }
}

type Svc = InterceptedService<Channel, Bearer>;

/// How [`Authz`] talks to SpiceDB: timeouts, HTTP/2 keepalive and retries.
///
/// The connection is one HTTP/2 channel. While a call or a stream is open,
/// HTTP/2 keepalive pings find a dead connection (a restarted, unreachable
/// or hung server) within `keepalive_interval + keepalive_timeout`; TCP
/// keepalive covers idle connections. The channel reconnects on the next
/// call by itself. A call that fails with `UNAVAILABLE` (connection refused
/// or reset, the server restarting) or `CANCELLED` (SpiceDB closes every
/// connection after `--grpc-max-conn-age`, 30 s by default, and cancels
/// what is still running on it) is retried `retries` times with a short
/// backoff; every call [`Authz`] makes is idempotent (relationship writes
/// are `TOUCH` / `DELETE`), so a retry is safe. Each call (unary, or a
/// whole streamed answer) is cut off after `request_timeout` with
/// `DEADLINE_EXCEEDED`; [`Authz::watch`] only while it opens (its stream
/// stays open), and it has the keepalive.
///
/// Pings are not sent on an idle connection: gRPC servers (SpiceDB
/// included) close a connection that pings more often than every 5
/// minutes without traffic (`too_many_pings`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthzOptions {
    /// How long a TCP connect may take (default 5 s); [`Authz::connect`]
    /// waits this long for the first connection.
    pub connect_timeout: Duration,
    /// How long one call may take, retries apart (default 10 s); `None`:
    /// no limit.
    pub request_timeout: Option<Duration>,
    /// HTTP/2 ping interval while calls are open (default 20 s); also the
    /// TCP keepalive interval.
    pub keepalive_interval: Duration,
    /// How long a ping may go unanswered before the connection is dropped
    /// (default 10 s).
    pub keepalive_timeout: Duration,
    /// Retries of a call that failed with `UNAVAILABLE` or `CANCELLED`
    /// (default 2; the waits are 100 ms, 200 ms, ...).
    pub retries: u32,
}

impl Default for AuthzOptions {
    fn default() -> Self {
        AuthzOptions {
            connect_timeout: Duration::from_secs(5),
            request_timeout: Some(Duration::from_secs(10)),
            keepalive_interval: Duration::from_secs(20),
            keepalive_timeout: Duration::from_secs(10),
            retries: 2,
        }
    }
}

impl AuthzOptions {
    pub fn connect_timeout(mut self, d: Duration) -> Self {
        self.connect_timeout = d;
        self
    }

    pub fn request_timeout(mut self, d: Option<Duration>) -> Self {
        self.request_timeout = d;
        self
    }

    pub fn keepalive(mut self, interval: Duration, timeout: Duration) -> Self {
        self.keepalive_interval = interval;
        self.keepalive_timeout = timeout;
        self
    }

    pub fn retries(mut self, n: u32) -> Self {
        self.retries = n;
        self
    }
}

/// A SpiceDB connection. Cheap to clone.
#[derive(Clone)]
pub struct Authz {
    permissions: PermissionsServiceClient<Svc>,
    schema: SchemaServiceClient<Svc>,
    watch: WatchServiceClient<Svc>,
    options: AuthzOptions,
    /// How to open another connection ([`Authz::reconnect`]).
    target: Arc<(String, String)>,
}

/// `msg` as a request carrying the call's deadline (`grpc-timeout`), so
/// SpiceDB stops working on it too.
fn request<T>(msg: T, timeout: Option<Duration>) -> Request<T> {
    let mut r = Request::new(msg);
    if let Some(t) = timeout {
        r.set_timeout(t);
    }
    r
}

impl std::fmt::Debug for Authz {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Authz(..)")
    }
}

impl Authz {
    /// Connect to `endpoint` (`http://spicedb:50051`) with its preshared key
    /// and the default [`AuthzOptions`].
    pub async fn connect(endpoint: &str, preshared_key: &str) -> Result<Self, AuthzError> {
        Self::connect_with(endpoint, preshared_key, AuthzOptions::default()).await
    }

    /// Connect with `options`. Fails if the first connection cannot be made
    /// within `options.connect_timeout`; later losses reconnect by
    /// themselves.
    pub async fn connect_with(
        endpoint: &str,
        preshared_key: &str,
        options: AuthzOptions,
    ) -> Result<Self, AuthzError> {
        let channel = Self::endpoint(endpoint, &options)?;
        let channel = tokio::time::timeout(options.connect_timeout, channel.connect())
            .await
            .map_err(|_| AuthzError {
                message: format!(
                    "spicedb: cannot connect to `{endpoint}`: timed out after {:?}",
                    options.connect_timeout
                ),
                code: Some(tonic::Code::Unavailable),
            })?
            .map_err(|e| AuthzError {
                message: format!(
                    "spicedb: cannot connect to `{endpoint}`: {}",
                    error_chain(&e)
                ),
                // a TLS failure is the configuration's: no code, never
                // retried
                code: (!tls_failure(&e)).then_some(tonic::Code::Unavailable),
            })?;
        Self::with_channel(channel, endpoint, preshared_key, options)
    }

    /// Like [`Authz::connect_with`], but connects on the first call (and
    /// never fails here for an unreachable server).
    pub fn connect_lazy(
        endpoint: &str,
        preshared_key: &str,
        options: AuthzOptions,
    ) -> Result<Self, AuthzError> {
        let channel = Self::endpoint(endpoint, &options)?.connect_lazy();
        Self::with_channel(channel, endpoint, preshared_key, options)
    }

    /// The same server and options over a connection of its own, opened on
    /// the first call: for a caller that found this one hung (a stream
    /// that stopped without the connection closing) and must not wait for
    /// keepalive to drop it.
    pub fn reconnect(&self) -> Result<Self, AuthzError> {
        Self::connect_lazy(&self.target.0, &self.target.1, self.options.clone())
    }

    fn endpoint(endpoint: &str, o: &AuthzOptions) -> Result<Endpoint, AuthzError> {
        Ok(Endpoint::from_shared(endpoint.to_string())
            .map_err(|e| AuthzError::msg(format!("spicedb endpoint `{endpoint}`: {e}")))?
            .connect_timeout(o.connect_timeout)
            .tcp_keepalive(Some(o.keepalive_interval))
            .http2_keep_alive_interval(o.keepalive_interval)
            .keep_alive_timeout(o.keepalive_timeout)
            .keep_alive_while_idle(false))
    }

    fn with_channel(
        channel: Channel,
        endpoint: &str,
        preshared_key: &str,
        options: AuthzOptions,
    ) -> Result<Self, AuthzError> {
        let token: MetadataValue<_> = format!("Bearer {preshared_key}")
            .parse()
            .map_err(|_| AuthzError::msg("spicedb: the preshared key is not a valid header"))?;
        let bearer = Bearer(token);
        Ok(Authz {
            permissions: PermissionsServiceClient::with_interceptor(
                channel.clone(),
                bearer.clone(),
            ),
            schema: SchemaServiceClient::with_interceptor(channel.clone(), bearer.clone()),
            watch: WatchServiceClient::with_interceptor(channel, bearer),
            options,
            target: Arc::new((endpoint.to_string(), preshared_key.to_string())),
        })
    }

    /// The options this connection was made with.
    pub fn options(&self) -> &AuthzOptions {
        &self.options
    }

    /// Run one call within the request timeout (retries included),
    /// retrying `UNAVAILABLE` and `CANCELLED` while time is left.
    async fn call<T, F, Fut>(&self, what: &str, f: F) -> Result<T, AuthzError>
    where
        F: Fn(Option<Duration>) -> Fut,
        Fut: Future<Output = Result<T, AuthzError>>,
    {
        let timeout = self.options.request_timeout;
        let deadline = timeout.map(|t| tokio::time::Instant::now() + t);
        let timed_out = || AuthzError {
            message: format!(
                "spicedb: {what} timed out after {:?}",
                timeout.unwrap_or_default()
            ),
            code: Some(tonic::Code::DeadlineExceeded),
        };
        let mut attempt = 0u32;
        loop {
            let left = deadline.map(|d| d.saturating_duration_since(tokio::time::Instant::now()));
            let r = match left {
                Some(l) if l.is_zero() => return Err(timed_out()),
                // the deadline goes to SpiceDB too (`grpc-timeout`)
                Some(l) => match tokio::time::timeout(l, f(Some(l))).await {
                    Ok(r) => r,
                    Err(_) => return Err(timed_out()),
                },
                None => f(None).await,
            };
            match r {
                Err(e)
                    if matches!(
                        e.code,
                        Some(tonic::Code::Unavailable | tonic::Code::Cancelled)
                    ) =>
                {
                    // tonic's own `grpc-timeout` ends a call as CANCELLED
                    if deadline.is_some_and(|d| tokio::time::Instant::now() >= d) {
                        return Err(timed_out());
                    }
                    if attempt >= self.options.retries {
                        return Err(e);
                    }
                    let base_ms = 100u64 << attempt.min(6);
                    // Add +/-25% jitter using monotonic nanos to avoid retry storms.
                    let jitter = (parton_shared::now_nanos() as u64) % (base_ms / 2 + 1);
                    let wait = Duration::from_millis((base_ms * 3 / 4) + jitter);
                    tracing::debug!(error = %e, ?wait, "spicedb: {what} failed; retrying");
                    attempt += 1;
                    tokio::time::sleep(wait).await;
                }
                r => return r,
            }
        }
    }

    pub async fn write_schema(&self, schema: &str) -> Result<(), AuthzError> {
        self.call("WriteSchema", |t| {
            let mut c = self.schema.clone();
            let req = request(
                pb::WriteSchemaRequest {
                    schema: schema.to_string(),
                },
                t,
            );
            async move {
                c.write_schema(req).await?;
                Ok(())
            }
        })
        .await
    }

    /// Whether SpiceDB answers, for a readiness check: one `ReadSchema`
    /// (no schema written yet counts as an answer), tried once (no
    /// retries) and bounded by `timeout`. The error never carries the
    /// preshared key.
    pub async fn ping(&self, timeout: Duration) -> Result<(), AuthzError> {
        let timed_out = || AuthzError {
            message: format!("spicedb: ReadSchema timed out after {timeout:?}"),
            code: Some(tonic::Code::DeadlineExceeded),
        };
        let mut c = self.schema.clone();
        let req = request(pb::ReadSchemaRequest {}, Some(timeout));
        match tokio::time::timeout(timeout, c.read_schema(req)).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(s)) if s.code() == tonic::Code::NotFound => Ok(()),
            // tonic's own `grpc-timeout` ends a call as CANCELLED
            Ok(Err(s)) if s.code() == tonic::Code::Cancelled => Err(timed_out()),
            Ok(Err(s)) => Err(s.into()),
            Err(_) => Err(timed_out()),
        }
    }

    /// The current schema text (empty when none is written).
    pub async fn read_schema(&self) -> Result<String, AuthzError> {
        self.call("ReadSchema", |t| {
            let mut c = self.schema.clone();
            let req = request(pb::ReadSchemaRequest {}, t);
            async move {
                match c.read_schema(req).await {
                    Ok(r) => Ok(r.into_inner().schema_text),
                    Err(s) if s.code() == tonic::Code::NotFound => Ok(String::new()),
                    Err(s) => Err(s.into()),
                }
            }
        })
        .await
    }

    /// Apply `updates` atomically; returns the revision they were written at.
    pub async fn write(&self, updates: &[Update]) -> Result<String, AuthzError> {
        let updates: Vec<_> = updates.iter().map(Update::pb).collect();
        self.call("WriteRelationships", |t| {
            let mut c = self.permissions.clone();
            let req = request(
                pb::WriteRelationshipsRequest {
                    updates: updates.clone(),
                    optional_preconditions: vec![],
                    optional_transaction_metadata: None,
                },
                t,
            );
            async move {
                let r = c.write_relationships(req).await?.into_inner();
                Ok(r.written_at.map(|t| t.token).unwrap_or_default())
            }
        })
        .await
    }

    /// Delete every relationship `filter` matches; returns the revision.
    pub async fn delete(&self, filter: &Filter) -> Result<String, AuthzError> {
        self.call("DeleteRelationships", |t| {
            let mut c = self.permissions.clone();
            let req = request(
                pb::DeleteRelationshipsRequest {
                    relationship_filter: Some(filter.pb()),
                    optional_preconditions: vec![],
                    optional_limit: 0,
                    optional_allow_partial_deletions: false,
                    optional_transaction_metadata: None,
                    optional_cursor: None,
                },
                t,
            );
            async move {
                let r = c.delete_relationships(req).await?.into_inner();
                Ok(r.deleted_at.map(|t| t.token).unwrap_or_default())
            }
        })
        .await
    }

    /// Whether `subject` has `permission` on `resource`.
    pub async fn check(
        &self,
        resource: &Object,
        permission: &str,
        subject: &Subject,
        consistency: Consistency,
    ) -> Result<bool, AuthzError> {
        let r = self
            .check_raw(resource, permission, subject, &consistency)
            .await?;
        Ok(r.permissionship == pb::check_permission_response::Permissionship::HasPermission as i32)
    }

    async fn check_raw(
        &self,
        resource: &Object,
        permission: &str,
        subject: &Subject,
        consistency: &Consistency,
    ) -> Result<pb::CheckPermissionResponse, AuthzError> {
        self.call("CheckPermission", |t| {
            let mut c = self.permissions.clone();
            let req = request(
                pb::CheckPermissionRequest {
                    consistency: Some(consistency.pb()),
                    resource: Some(resource.pb()),
                    permission: permission.to_string(),
                    subject: Some(subject.pb()),
                    context: None,
                    with_tracing: false,
                },
                t,
            );
            async move { Ok(c.check_permission(req).await?.into_inner()) }
        })
        .await
    }

    /// SpiceDB's current revision (fully consistent): the token of a check
    /// of `resource#permission@subject`, which need not hold. A read of no
    /// relationships returns no token; a check always does.
    pub async fn revision(
        &self,
        resource: &Object,
        permission: &str,
        subject: &Subject,
    ) -> Result<String, AuthzError> {
        let r = self
            .check_raw(resource, permission, subject, &Consistency::Full)
            .await?;
        r.checked_at
            .map(|t| t.token)
            .filter(|t| !t.is_empty())
            .ok_or_else(|| AuthzError::msg("spicedb returned no revision"))
    }

    /// Every relationship `filter` matches, and the revision they were read
    /// at.
    pub async fn read(
        &self,
        filter: &Filter,
        consistency: Consistency,
    ) -> Result<(Vec<Rel>, String), AuthzError> {
        self.call("ReadRelationships", |t| {
            let mut c = self.permissions.clone();
            let req = request(
                pb::ReadRelationshipsRequest {
                    consistency: Some(consistency.pb()),
                    relationship_filter: Some(filter.pb()),
                    optional_limit: 0,
                    optional_cursor: None,
                },
                t,
            );
            async move {
                let mut stream = c.read_relationships(req).await?.into_inner();
                let mut out = Vec::new();
                let mut at = String::new();
                while let Some(item) = stream.message().await? {
                    if let Some(t) = item.read_at {
                        at = t.token;
                    }
                    if let Some(r) = item.relationship.and_then(Rel::from_pb) {
                        out.push(r);
                    }
                }
                Ok((out, at))
            }
        })
        .await
    }

    /// The ids of every `subject_type` with `permission` on `resource`
    /// (`*` for a wildcard).
    pub async fn lookup_subjects(
        &self,
        resource: &Object,
        permission: &str,
        subject_type: &str,
        consistency: Consistency,
    ) -> Result<Vec<String>, AuthzError> {
        self.call("LookupSubjects", |t| {
            let mut c = self.permissions.clone();
            let req = request(
                pb::LookupSubjectsRequest {
                    consistency: Some(consistency.pb()),
                    resource: Some(resource.pb()),
                    permission: permission.to_string(),
                    subject_object_type: subject_type.to_string(),
                    optional_subject_relation: String::new(),
                    context: None,
                    optional_concrete_limit: 0,
                    optional_cursor: None,
                    wildcard_option: pb::lookup_subjects_request::WildcardOption::IncludeWildcards
                        as i32,
                },
                t,
            );
            async move {
                let mut stream = c.lookup_subjects(req).await?.into_inner();
                let mut out = Vec::new();
                while let Some(item) = stream.message().await? {
                    if let Some(s) = item.subject {
                        out.push(s.subject_object_id);
                    }
                }
                out.sort();
                out.dedup();
                Ok(out)
            }
        })
        .await
    }

    /// The ids of every `resource_type` `subject` has `permission` on.
    pub async fn lookup_resources(
        &self,
        resource_type: &str,
        permission: &str,
        subject: &Subject,
        consistency: Consistency,
    ) -> Result<Vec<String>, AuthzError> {
        self.call("LookupResources", |t| {
            let mut c = self.permissions.clone();
            let req = request(
                pb::LookupResourcesRequest {
                    consistency: Some(consistency.pb()),
                    resource_object_type: resource_type.to_string(),
                    permission: permission.to_string(),
                    subject: Some(subject.pb()),
                    context: None,
                    optional_limit: 0,
                    optional_cursor: None,
                    with_debug: false,
                    optional_response_batch_size: 0,
                },
                t,
            );
            async move {
                let mut stream = c.lookup_resources(req).await?.into_inner();
                let mut out = Vec::new();
                while let Some(item) = stream.message().await? {
                    out.push(item.resource_object_id);
                }
                out.sort();
                out.dedup();
                Ok(out)
            }
        })
        .await
    }

    /// Changes to relationships of `types` (all types when empty) after
    /// `from` (from now when `None`). Checkpoints with no updates still
    /// advance the revision. Opening it is bounded by the request timeout;
    /// the stream is not (it stays open): a lost connection ends it with an
    /// error (keepalive finds a silent one), and the caller watches again
    /// from its last revision. A stream can also stop without an error (a
    /// server that stopped sending on it): the materializer probes a quiet
    /// stream and restarts it over a new connection
    /// ([`crate::MaterializerSlice::watch_liveness`]).
    pub async fn watch(
        &self,
        types: &[String],
        from: Option<String>,
    ) -> Result<impl Stream<Item = Result<Changes, AuthzError>> + Send + 'static, AuthzError> {
        let mut c = self.watch.clone();
        let open = c.watch(pb::WatchRequest {
            optional_object_types: types.to_vec(),
            optional_start_cursor: from.map(|token| pb::ZedToken { token }),
            optional_relationship_filters: vec![],
            optional_update_kinds: vec![],
        });
        // opening it (the response headers) is bounded like a call; the
        // stream itself is not
        let stream = match self.options.request_timeout {
            Some(t) => tokio::time::timeout(t, open)
                .await
                .map_err(|_| AuthzError {
                    message: format!("spicedb: Watch did not open within {t:?}"),
                    code: Some(tonic::Code::DeadlineExceeded),
                })??,
            None => open.await?,
        }
        .into_inner();
        Ok(stream.map(|item| Ok(changes(item?))))
    }

    /// [`Authz::watch`], opened by the stream's first poll and unbounded:
    /// SpiceDB sends a `Watch`'s response headers with its first message
    /// (it never sends them early, and sends no checkpoints on a quiet
    /// system), so after a restart with nothing changed since the cursor
    /// opening it waits for the next change. The reader times the open as
    /// it times the stream (the materializer probes it, and takes it for
    /// stalled when the probe does not come back), rather than failing it
    /// after the request timeout and opening it again, forever, while
    /// nothing changes. An error opening it is the stream's first item.
    pub fn watch_stream(
        &self,
        types: &[String],
        from: Option<String>,
    ) -> impl Stream<Item = Result<Changes, AuthzError>> + Send + 'static {
        let mut c = self.watch.clone();
        let req = pb::WatchRequest {
            optional_object_types: types.to_vec(),
            optional_start_cursor: from.map(|token| pb::ZedToken { token }),
            optional_relationship_filters: vec![],
            optional_update_kinds: vec![],
        };
        futures::stream::once(async move { c.watch(req).await })
            .map(|opened| match opened {
                Ok(r) => r.into_inner().map(|item| Ok(changes(item?))).left_stream(),
                Err(e) => {
                    futures::stream::once(async move { Err(AuthzError::from(e)) }).right_stream()
                }
            })
            .flatten()
    }
}

/// A `Watch` response as [`Changes`].
fn changes(r: pb::WatchResponse) -> Changes {
    Changes {
        updates: r.updates.into_iter().filter_map(Update::from_pb).collect(),
        through: r.changes_through.map(|t| t.token).unwrap_or_default(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An error with a message and a source, as layered transports build.
    #[derive(Debug)]
    struct Layer(
        &'static str,
        Option<Box<dyn std::error::Error + Send + Sync>>,
    );

    impl std::fmt::Display for Layer {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.0)
        }
    }

    impl std::error::Error for Layer {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            self.1.as_deref().map(|e| e as _)
        }
    }

    #[test]
    fn tls_failures_are_told_from_dropped_connections() {
        use std::io::{Error as Io, ErrorKind as K};
        let wrap = |inner: Io| {
            Layer(
                "transport error",
                Some(Box::new(Layer(
                    "client error (Connect)",
                    Some(Box::new(inner)),
                ))),
            )
        };
        // certificates and handshakes: the configuration's
        assert!(tls_failure(&wrap(Io::new(
            K::InvalidData,
            "invalid peer certificate: UnknownIssuer"
        ))));
        assert!(tls_failure(&wrap(Io::new(
            K::InvalidData,
            "received corrupt message of type InvalidContentType"
        ))));
        assert!(tls_failure(&wrap(Io::other(
            "invalid peer certificate: NotValidForName"
        ))));
        assert!(tls_failure(&Layer(
            "Connecting to HTTPS without TLS enabled",
            None
        )));
        // dropped or refused, even mid-handshake: the server's state
        assert!(!tls_failure(&wrap(Io::new(
            K::UnexpectedEof,
            "tls handshake eof"
        ))));
        assert!(!tls_failure(&wrap(Io::new(
            K::ConnectionReset,
            "connection reset by peer"
        ))));
        assert!(!tls_failure(&wrap(Io::new(
            K::ConnectionRefused,
            "Connection refused"
        ))));
        assert!(!tls_failure(&Layer(
            "dns error: failed to lookup address",
            None
        )));
    }

    #[test]
    fn a_status_caused_by_tls_is_never_transient() {
        use std::io::{Error as Io, ErrorKind as K};
        let caused = |inner: Io| AuthzError::from(Status::from_error(Box::new(inner)));
        let tls = caused(Io::new(
            K::InvalidData,
            "invalid peer certificate: UnknownIssuer",
        ));
        assert!(!tls.is_transient() && tls.code.is_none(), "{tls:?}");
        assert!(tls.message.contains("UnknownIssuer"), "{tls:?}");
        // a dropped connection keeps its code
        let reset = AuthzError::from(Status::unavailable("connection reset"));
        assert!(reset.is_transient());
        let plain = caused(Io::new(K::ConnectionReset, "connection reset by peer"));
        assert_eq!(plain.code, Some(tonic::Code::Unknown));
    }

    #[test]
    fn relationships_parse_and_print() {
        for s in [
            "item:1#viewer@user:7",
            "item:1#viewer@role:3#member",
            "item:1#viewer@user:*",
        ] {
            let r: Rel = s.parse().unwrap();
            assert_eq!(r.to_string(), s);
        }
        assert!("item:1@user:7".parse::<Rel>().is_err());
        assert!("item#viewer@user:7".parse::<Rel>().is_err());
    }
}
