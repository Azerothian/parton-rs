//! # parton-files
//!
//! The TS items' file fields (`/file.api/<id>`), on S3-compatible object
//! storage ([RustFS](https://rustfs.com) in production and tests; any S3
//! with path-style URLs works).
//!
//! - **Rows** ([`file`]): one per stored object, attached to an item, with
//!   that item's `ancestor_ids` (and its id) so row-level security treats the
//!   file as its item: [`policies`] lets a caller read a file where they may
//!   `view` its item and add or remove one where they may `edit` it.
//! - **`GET /file.api/<id>`**: reads the row under the caller's RLS
//!   transaction (their `PartonContext`, from `parton-graphql`'s
//!   `ContextSlice`), then streams the object from the store, which stays
//!   private. A file the caller may not see is a `404`, like a missing one.
//! - **`POST /file.api`** (`multipart/form-data`: `itemId`, `file`): checks
//!   the caller may `edit` the item (the `INSERT` is under RLS), stores the
//!   object, then commits. Like gqlize's uploads it needs a non-empty
//!   `GraphQL-Require-Preflight` (or `X-Requested-With`) header, so a
//!   cross-site form cannot forge one. Answers `{id, uri}`. If the commit
//!   fails after the object was stored, the object is removed again.
//! - **`DELETE /file.api/<id>`**: removes the row under the caller's RLS
//!   transaction (so only where they may `edit` the item: `403` when they
//!   only see it, `404` when they do not), then the object. A `DELETE` is
//!   never a CORS simple request, so a page on another site cannot send one
//!   without the server's CORS consent.
//!
//! Tests and local tools may serve from memory instead
//! ([`FilesSlice::memory`], [`Store::memory`]): the same operations and
//! answers, presigned URLs resolved with [`Store::resolve_presigned`]. It is
//! chosen only by that explicit call and never replaces the RustFS tests.
//!
//! The store is configured in code ([`FilesSlice::new`], which never reads
//! the environment) or by [`FilesSlice::from_env`], which reads the
//! [`FilesConfig`] section on `LOAD`: `PARTON_S3_ENDPOINT`,
//! `PARTON_S3_BUCKET`, `PARTON_S3_ACCESS_KEY_ID`,
//! `PARTON_S3_SECRET_ACCESS_KEY` (required), `PARTON_S3_REGION`,
//! `PARTON_S3_PUBLIC_ENDPOINT` and the `PARTON_S3_*_TIMEOUT`s, each also
//! under its old name without `PARTON_` ([`S3Config::from_env`] reads the
//! same from the process environment). The bucket is created on
//! `INITIALIZE` if it is missing. Startup check (`parton-config`): a plain
//! `http://` endpoint or public endpoint to a host other than `localhost`,
//! `127.0.0.0/8` or `::1` is refused in production, a warning elsewhere. A worker using a [`Store`] of its own calls
//! [`Store::check_bucket`] at startup: a missing bucket or refused
//! credentials fail there, clearly, and a read never answers either as a
//! missing object ([`S3Error`]). [`Store::probe_bucket`] says which as a
//! [`BucketErrorKind`], for a worker that waits for its store to come up
//! (retry while unreachable, stop at a configuration error).
//!
//! Readiness: the slice declares a sandwich readiness check, `bucket`
//! ([`READINESS_CHECK`]): [`Store::probe_bucket`] (one listing of at most
//! one key) within [`READINESS_TIMEOUT`], failing while there is no store
//! (before `INITIALIZE` made it). No liveness check: a store outage takes
//! the process out of rotation but never restarts it.
//! [`FilesSlice::readiness_check`]`(false)` leaves it out (an app that
//! serves without its files, say).

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Multipart, Path, Request};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Extension, Json, Router};
use parton_axum::{Inject, HTTP_ROUTES};
use parton_core::PartonContext;
use parton_sea_orm::{SeaOrmSlice, DB_SCHEMA};
use parton_spicedb::{Command, RlsPolicies, TablePolicy};
use sandwich::{events, slice, Dep, Error, Loaf};
use sea_orm::{ConnectionTrait, DbBackend, SchemaBuilder, Statement};
use serde_json::json;

pub mod entities;
pub use entities::file;

/// The RLS policies for `files` (add them to the app's `RlsPolicies`): a
/// file is its item's (`view` to read, `edit` to add or remove).
pub fn policies(p: RlsPolicies) -> RlsPolicies {
    p.table(
        TablePolicy::new("files", "item")
            .id_column("item_id")
            .ancestors("ancestor_ids")
            .rule(Command::Select, "view")
            .rule(Command::Insert, "edit")
            .rule(Command::Delete, "edit"),
    )
}

mod config;
mod memory;
mod store;

pub use config::{
    FilesConfig, DEFAULT_REGION, S3_ACCESS_KEY_ID_VAR, S3_BUCKET_VAR, S3_CONNECT_TIMEOUT_VAR,
    S3_ENDPOINT_VAR, S3_PUBLIC_ENDPOINT_VAR, S3_READ_TIMEOUT_VAR, S3_REGION_VAR,
    S3_REQUEST_TIMEOUT_VAR, S3_SECRET_ACCESS_KEY_VAR,
};

pub use memory::MemoryResponse;
pub use store::{
    parse_timeout, BucketError, BucketErrorKind, Bytes, GetOptions, ObjectInfo, ObjectStream,
    Presigned, PutOptions, S3Config, S3Error, StableSigning, Store, StoreTimeouts, MAX_EXPIRY,
};

/// The slice. See the [crate docs](crate).
pub struct FilesSlice {
    /// `None`: the store was given ([`FilesSlice::with_store`]), or comes
    /// from the environment ([`FilesSlice::from_env`]).
    config: Option<S3Config>,
    /// [`FilesSlice::from_env`]: read [`FilesConfig`] on `LOAD`.
    from_env: bool,
    /// The store [`FilesConfig`] named.
    env_config: std::sync::OnceLock<S3Config>,
    store: std::sync::RwLock<Option<Store>>,
    app_role: String,
    max_bytes: usize,
    readiness: bool,
}

/// The name of the slice's readiness check.
pub const READINESS_CHECK: &str = "bucket";

/// How long the readiness check's bucket listing may take.
pub const READINESS_TIMEOUT: Duration = Duration::from_secs(2);

/// A file name safe in a `Content-Disposition` header.
fn safe_name(name: &str) -> String {
    name.chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | ' '))
        .take(120)
        .collect::<String>()
        .trim()
        .to_string()
}

fn unique_key() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    format!("files/{nanos:x}-{:x}", std::process::id())
}

#[slice(name = "files", depends(SeaOrmSlice))]
impl FilesSlice {
    /// Serve from the store `config` names. Never reads the environment;
    /// [`FilesSlice::from_env`] does.
    pub fn new(config: S3Config) -> Self {
        FilesSlice {
            config: Some(config),
            from_env: false,
            env_config: std::sync::OnceLock::new(),
            store: std::sync::RwLock::new(None),
            app_role: parton_data::APP_ROLE.into(),
            max_bytes: 64 * 1024 * 1024,
            readiness: true,
        }
    }

    /// Serve from `store` (made by the caller; its bucket is still ensured
    /// on `INITIALIZE`). With [`Store::memory`], for tests: keep a clone of
    /// the store to look at what was uploaded.
    pub fn with_store(store: Store) -> Self {
        FilesSlice {
            config: None,
            from_env: false,
            env_config: std::sync::OnceLock::new(),
            store: std::sync::RwLock::new(Some(store)),
            app_role: parton_data::APP_ROLE.into(),
            max_bytes: 64 * 1024 * 1024,
            readiness: true,
        }
    }

    /// Serve from the store the jam's [`FilesConfig`] names, read on `LOAD`:
    /// `PARTON_S3_ENDPOINT`, `PARTON_S3_BUCKET`, `PARTON_S3_ACCESS_KEY_ID`
    /// and `PARTON_S3_SECRET_ACCESS_KEY` are required (the load fails
    /// naming the first one unset), the rest as [`S3Config::from_env`].
    pub fn from_env() -> Self {
        FilesSlice {
            config: None,
            from_env: true,
            env_config: std::sync::OnceLock::new(),
            store: std::sync::RwLock::new(None),
            app_role: parton_data::APP_ROLE.into(),
            max_bytes: 64 * 1024 * 1024,
            readiness: true,
        }
    }

    /// The store's settings: [`FilesSlice::new`]'s, else (after `LOAD`)
    /// [`FilesSlice::from_env`]'s. `None` for a given store.
    pub fn s3_config(&self) -> Option<&S3Config> {
        self.config.as_ref().or_else(|| self.env_config.get())
    }

    /// With [`FilesSlice::from_env`], read the store's settings; then
    /// contribute the startup check: a plain `http://` endpoint (or public
    /// endpoint) to a host off this machine is refused in production.
    #[on(events::LOAD)]
    async fn load(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        if self.from_env {
            let c = loaf.section::<FilesConfig>()?.s3()?;
            let _ = self.env_config.set(c);
        }
        let mut plain = Vec::new();
        if let Some(c) = self.s3_config() {
            if config::is_plain_http_off_machine(&c.endpoint) {
                plain.push((S3_ENDPOINT_VAR, c.endpoint.clone()));
            }
            if let Some(p) = &c.public_endpoint {
                if config::is_plain_http_off_machine(p) {
                    plain.push((S3_PUBLIC_ENDPOINT_VAR, p.clone()));
                }
            }
        }
        parton_config::check(&loaf, "files", move |c| {
            for (var, url) in &plain {
                c.refuse(
                    *var,
                    format!(
                        "`{url}` is plain http to a host off this machine: the signed \
                         requests and every file cross the network unencrypted; use https"
                    ),
                );
            }
        })
    }

    /// [`FilesSlice::with_store`] with a new [`Store::memory`]: for tests, no
    /// S3 service. Only ever chosen by calling this, never from the
    /// environment.
    pub fn memory() -> Self {
        Self::with_store(Store::memory())
    }

    /// Whether the slice declares its readiness check, `bucket` (default
    /// on; see the crate docs).
    pub fn readiness_check(mut self, on: bool) -> Self {
        self.readiness = on;
        self
    }

    /// The readiness check: the bucket answers a listing in time.
    #[register]
    fn checks(self: &Arc<Self>, r: &mut sandwich::Registrar<Self>) {
        if !self.readiness {
            return;
        }
        r.readiness(READINESS_CHECK, |me| async move {
            let store = me
                .store()
                .map_err(|_| "no object store (not started)".to_string())?;
            match tokio::time::timeout(READINESS_TIMEOUT, store.probe_bucket()).await {
                Ok(r) => r.map_err(|e| e.to_string()),
                Err(_) => Err(format!(
                    "object store: the bucket did not answer within {READINESS_TIMEOUT:?}"
                )),
            }
        });
    }

    /// The largest upload (default 64 MiB).
    pub fn max_bytes(mut self, n: usize) -> Self {
        self.max_bytes = n;
        self
    }

    /// The store, once `INITIALIZE` has made it (at once when it was
    /// given).
    pub fn store(&self) -> Result<Store, Error> {
        self.store
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(|| Error::NotReady("the object store".into()))
    }

    #[on(events::INITIALIZE)]
    async fn initialize(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        let store = match self.s3_config() {
            Some(c) => Store::new(c)?,
            None => self.store()?,
        };
        store.adopt_clock(&loaf);
        // the store may still be starting: a few tries before failing start
        let mut tries = 0;
        loop {
            match store.ensure_bucket().await {
                Ok(()) => break,
                Err(e) if tries < 20 => {
                    tries += 1;
                    tracing::debug!(error = %e, "files: object store not ready yet");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                Err(e) => return Err(e),
            }
        }
        *self.store.write().unwrap_or_else(|e| e.into_inner()) = Some(store);
        Ok(())
    }

    #[on(DB_SCHEMA)]
    async fn tables(self: Arc<Self>, b: SchemaBuilder) -> Result<SchemaBuilder, Error> {
        Ok(b.register(file::Entity))
    }

    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(r.route("/file.api", post(upload))
            .route("/file.api/{id}", get(download).merge(delete(remove))))
    }
}

fn status(code: StatusCode, message: &str) -> Response {
    (code, Json(json!({ "error": message }))).into_response()
}

fn caller(ctx: Option<Extension<PartonContext>>) -> PartonContext {
    ctx.map(|c| c.0).unwrap_or_else(PartonContext::anonymous)
}

async fn download(
    Inject(slice): Inject<Dep<FilesSlice>>,
    Inject(loaf): Inject<Loaf>,
    ctx: Option<Extension<PartonContext>>,
    Path(id): Path<i32>,
) -> Response {
    let ctx = caller(ctx);
    let Ok(db) = SeaOrmSlice::from_loaf(&loaf) else {
        return status(StatusCode::SERVICE_UNAVAILABLE, "not ready");
    };
    let row = async {
        let txn = parton_data::request_txn(&db, &ctx, &slice.app_role).await?;
        let row = txn
            .query_one_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                "SELECT key, name, content_type FROM files WHERE id = $1",
                [id.into()],
            ))
            .await?;
        txn.rollback().await.ok();
        Ok::<_, sea_orm::DbErr>(row)
    }
    .await;
    let row = match row {
        Ok(Some(r)) => r,
        Ok(None) => return status(StatusCode::NOT_FOUND, "no such file"),
        Err(e) => {
            tracing::error!(error = %e, "files: reading the row");
            return status(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the file could not be read",
            );
        }
    };
    let (Ok(key), Ok(name), Ok(content_type)) = (
        row.try_get::<String>("", "key"),
        row.try_get::<String>("", "name"),
        row.try_get::<String>("", "content_type"),
    ) else {
        return status(
            StatusCode::INTERNAL_SERVER_ERROR,
            "the file could not be read",
        );
    };
    let object = match slice.store() {
        Ok(store) => store.get(&key).await,
        Err(e) => Err(e),
    };
    match object {
        Ok(r) => {
            let mut headers = HeaderMap::new();
            if let Ok(v) = content_type.parse() {
                headers.insert(header::CONTENT_TYPE, v);
            }
            if let Some(len) = r.content_length() {
                headers.insert(header::CONTENT_LENGTH, len.into());
            }
            if let Ok(v) = format!("inline; filename=\"{}\"", safe_name(&name)).parse() {
                headers.insert(header::CONTENT_DISPOSITION, v);
            }
            headers.insert(
                header::X_CONTENT_TYPE_OPTIONS,
                "nosniff".parse().expect("static"),
            );
            (headers, Body::from_stream(r.bytes_stream())).into_response()
        }
        Err(e) => {
            tracing::error!(error = %e, file = id, "files: reading the object");
            status(StatusCode::BAD_GATEWAY, "the file could not be read")
        }
    }
}

async fn upload(
    Inject(slice): Inject<Dep<FilesSlice>>,
    Inject(loaf): Inject<Loaf>,
    ctx: Option<Extension<PartonContext>>,
    request: Request,
) -> Response {
    let ctx = caller(ctx);
    let preflighted = ["graphql-require-preflight", "x-requested-with"]
        .iter()
        .any(|h| request.headers().get(*h).is_some_and(|v| !v.is_empty()));
    if !preflighted {
        return status(
            StatusCode::BAD_REQUEST,
            "An upload needs a non-empty `GraphQL-Require-Preflight` header.",
        );
    }
    let mut multipart =
        match <Multipart as axum::extract::FromRequest<()>>::from_request(request, &()).await {
            Ok(m) => m,
            Err(_) => {
                return status(
                    StatusCode::BAD_REQUEST,
                    "Send the upload as multipart/form-data.",
                )
            }
        };
    let (mut item_id, mut file) = (None::<i32>, None::<(String, String, Vec<u8>)>);
    loop {
        match multipart.next_field().await {
            Ok(Some(mut field)) => match field.name() {
                Some("itemId") => {
                    item_id = field.text().await.ok().and_then(|t| t.trim().parse().ok())
                }
                Some("file") => {
                    let name = field.file_name().unwrap_or("file").to_string();
                    let ct = field
                        .content_type()
                        .unwrap_or("application/octet-stream")
                        .to_string();
                    // Read chunks incrementally so oversized uploads fail
                    // immediately without buffering the whole body or
                    // allocating a second `b.to_vec()` copy.
                    let mut buf = Vec::new();
                    loop {
                        match field.chunk().await {
                            Ok(Some(chunk)) => {
                                if buf.len().saturating_add(chunk.len()) > slice.max_bytes {
                                    return status(
                                        StatusCode::PAYLOAD_TOO_LARGE,
                                        "The file is too large.",
                                    );
                                }
                                buf.extend_from_slice(&chunk);
                            }
                            Ok(None) => break,
                            Err(_) => {
                                return status(StatusCode::BAD_REQUEST, "The upload is malformed.")
                            }
                        }
                    }
                    file = Some((name, ct, buf));
                }
                _ => {}
            },
            Ok(None) => break,
            Err(_) => return status(StatusCode::BAD_REQUEST, "The upload is malformed."),
        }
    }
    let (Some(item_id), Some((name, content_type, bytes))) = (item_id, file) else {
        return status(
            StatusCode::BAD_REQUEST,
            "An upload needs `itemId` and `file`.",
        );
    };
    let Ok(db) = SeaOrmSlice::from_loaf(&loaf) else {
        return status(StatusCode::SERVICE_UNAVAILABLE, "not ready");
    };
    let store = match slice.store() {
        Ok(s) => s,
        Err(_) => return status(StatusCode::SERVICE_UNAVAILABLE, "not ready"),
    };
    let key = unique_key();
    let size = bytes.len() as i64;
    let txn = match parton_data::request_txn(&db, &ctx, &slice.app_role).await {
        Ok(t) => t,
        Err(e) => {
            tracing::error!(error = %e, "files: opening the request transaction");
            return status(StatusCode::INTERNAL_SERVER_ERROR, "the upload failed");
        }
    };
    // the item must be visible, and the insert passes RLS only with `edit`
    let inserted = txn
        .query_one_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "INSERT INTO files (item_id, ancestor_ids, key, name, content_type, size) \
             SELECT i.id, i.ancestor_ids || i.id, $2, $3, $4, $5 FROM items i WHERE i.id = $1 \
             RETURNING id",
            [
                item_id.into(),
                key.clone().into(),
                name.into(),
                content_type.clone().into(),
                size.into(),
            ],
        ))
        .await;
    let id: i32 = match inserted {
        Ok(Some(r)) => match r.try_get("", "id") {
            Ok(id) => id,
            Err(_) => return status(StatusCode::INTERNAL_SERVER_ERROR, "the upload failed"),
        },
        // not visible (or no such item), or not editable
        Ok(None) | Err(_) => {
            txn.rollback().await.ok();
            return status(StatusCode::FORBIDDEN, "You may not add files to this item.");
        }
    };
    if let Err(e) = store.put(&key, &content_type, bytes).await {
        txn.rollback().await.ok();
        tracing::error!(error = %e, "files: storing the object");
        return status(StatusCode::BAD_GATEWAY, "the upload failed");
    }
    if let Err(e) = txn.commit().await {
        tracing::error!(error = %e, "files: committing the upload");
        // no row points at the object: remove it again
        if let Err(e) = store.delete(&key).await {
            tracing::error!(error = %e, key = %key, "files: removing an orphaned object");
        }
        return status(StatusCode::INTERNAL_SERVER_ERROR, "the upload failed");
    }
    (
        StatusCode::CREATED,
        Json(json!({ "id": id, "uri": format!("/file.api/{id}") })),
    )
        .into_response()
}

/// `DELETE /file.api/<id>`: the row under the caller's RLS transaction
/// (`edit` on the item), then the object.
async fn remove(
    Inject(slice): Inject<Dep<FilesSlice>>,
    Inject(loaf): Inject<Loaf>,
    ctx: Option<Extension<PartonContext>>,
    Path(id): Path<i32>,
) -> Response {
    let ctx = caller(ctx);
    let Ok(db) = SeaOrmSlice::from_loaf(&loaf) else {
        return status(StatusCode::SERVICE_UNAVAILABLE, "not ready");
    };
    let store = match slice.store() {
        Ok(s) => s,
        Err(_) => return status(StatusCode::SERVICE_UNAVAILABLE, "not ready"),
    };
    let outcome = async {
        let txn = parton_data::request_txn(&db, &ctx, &slice.app_role).await?;
        let one = |sql: &'static str| {
            let txn = &txn;
            async move {
                txn.query_one_raw(Statement::from_sql_and_values(
                    DbBackend::Postgres,
                    sql,
                    [id.into()],
                ))
                .await
            }
        };
        if one("SELECT id FROM files WHERE id = $1").await?.is_none() {
            txn.rollback().await.ok();
            return Ok::<_, sea_orm::DbErr>(Err(StatusCode::NOT_FOUND));
        }
        let key = match one("DELETE FROM files WHERE id = $1 RETURNING key").await {
            Ok(Some(r)) => r.try_get::<String>("", "key")?,
            // visible but not editable: the policy filters it out (or refuses)
            Ok(None) | Err(_) => {
                txn.rollback().await.ok();
                return Ok(Err(StatusCode::FORBIDDEN));
            }
        };
        txn.commit().await?;
        Ok(Ok(key))
    }
    .await;
    match outcome {
        Ok(Ok(key)) => {
            // the row is gone, so the object is unreachable either way
            if let Err(e) = store.delete(&key).await {
                tracing::error!(error = %e, key = %key, "files: removing a deleted file's object");
            }
            StatusCode::NO_CONTENT.into_response()
        }
        Ok(Err(StatusCode::NOT_FOUND)) => status(StatusCode::NOT_FOUND, "no such file"),
        Ok(Err(_)) => status(
            StatusCode::FORBIDDEN,
            "You may not remove files from this item.",
        ),
        Err(e) => {
            tracing::error!(error = %e, "files: deleting the row");
            status(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the file could not be removed",
            )
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn names_are_safe_in_headers() {
        assert_eq!(super::safe_name("a\"b\r\nc.pdf"), "abc.pdf");
    }
}
