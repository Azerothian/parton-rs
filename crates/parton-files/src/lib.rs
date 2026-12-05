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
//! The store is configured from `S3_ENDPOINT`, `S3_BUCKET`,
//! `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY` and `S3_REGION`
//! ([`S3Config::from_env`]); the bucket is created on `INITIALIZE` if it is
//! missing.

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
use rusty_s3::actions::{CreateBucket, DeleteObject, GetObject, HeadBucket, PutObject, S3Action};
use rusty_s3::{Bucket, Credentials, UrlStyle};
use sandwich::{events, slice, Dep, Error, Loaf};
use sea_orm::{ConnectionTrait, DbBackend, SchemaBuilder, Statement};
use serde_json::json;

/// A stored file.
pub mod file {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "files")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub item_id: i32,
        /// The item's ancestors, then the item: what RLS checks.
        pub ancestor_ids: Vec<i32>,
        /// The object's key in the bucket.
        pub key: String,
        pub name: String,
        pub content_type: String,
        pub size: i64,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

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

/// Where the objects are stored.
#[derive(Clone)]
pub struct S3Config {
    pub endpoint: String,
    pub bucket: String,
    pub access_key: String,
    pub secret_key: String,
    pub region: String,
}

impl std::fmt::Debug for S3Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Config")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .finish_non_exhaustive()
    }
}

impl S3Config {
    /// From `S3_ENDPOINT`, `S3_BUCKET`, `S3_ACCESS_KEY_ID`,
    /// `S3_SECRET_ACCESS_KEY` and `S3_REGION` (default `us-east-1`).
    pub fn from_env() -> Result<Self, Error> {
        let get = |k: &str| std::env::var(k).map_err(|_| Error::msg(format!("{k} is not set")));
        Ok(S3Config {
            endpoint: get("S3_ENDPOINT")?,
            bucket: get("S3_BUCKET")?,
            access_key: get("S3_ACCESS_KEY_ID")?,
            secret_key: get("S3_SECRET_ACCESS_KEY")?,
            region: std::env::var("S3_REGION").unwrap_or_else(|_| "us-east-1".into()),
        })
    }
}

/// A bucket on an S3-compatible store (presigned requests over reqwest).
#[derive(Clone)]
pub struct Store {
    bucket: Bucket,
    credentials: Credentials,
    http: reqwest::Client,
}

const SIGNED_FOR: Duration = Duration::from_secs(60);

impl Store {
    pub fn new(c: &S3Config) -> Result<Self, Error> {
        let endpoint = c.endpoint.parse().map_err(Error::handler)?;
        let bucket = Bucket::new(endpoint, UrlStyle::Path, c.bucket.clone(), c.region.clone())
            .map_err(Error::handler)?;
        Ok(Store {
            bucket,
            credentials: Credentials::new(c.access_key.clone(), c.secret_key.clone()),
            http: reqwest::Client::new(),
        })
    }

    fn check(r: reqwest::Response, what: &str) -> Result<reqwest::Response, Error> {
        if r.status().is_success() {
            Ok(r)
        } else {
            Err(Error::msg(format!(
                "object store: {what} answered {}",
                r.status()
            )))
        }
    }

    /// Create the bucket unless it exists.
    pub async fn ensure_bucket(&self) -> Result<(), Error> {
        let head = HeadBucket::new(&self.bucket, Some(&self.credentials)).sign(SIGNED_FOR);
        let r = self.http.head(head).send().await.map_err(Error::handler)?;
        if r.status().is_success() {
            return Ok(());
        }
        let create = CreateBucket::new(&self.bucket, &self.credentials).sign(SIGNED_FOR);
        let r = self.http.put(create).send().await.map_err(Error::handler)?;
        Self::check(r, "create bucket").map(|_| ())
    }

    /// Store `body` at `key`.
    pub async fn put(&self, key: &str, content_type: &str, body: Vec<u8>) -> Result<(), Error> {
        let url = PutObject::new(&self.bucket, Some(&self.credentials), key).sign(SIGNED_FOR);
        let r = self
            .http
            .put(url)
            .header(header::CONTENT_TYPE, content_type)
            .body(body)
            .send()
            .await
            .map_err(Error::handler)?;
        Self::check(r, "put").map(|_| ())
    }

    /// Remove the object at `key` (a missing one is not an error).
    pub async fn delete(&self, key: &str) -> Result<(), Error> {
        let url = DeleteObject::new(&self.bucket, Some(&self.credentials), key).sign(SIGNED_FOR);
        let r = self.http.delete(url).send().await.map_err(Error::handler)?;
        if r.status() == StatusCode::NOT_FOUND {
            return Ok(());
        }
        Self::check(r, "delete").map(|_| ())
    }

    /// The object at `key`, as a streaming response.
    pub async fn get(&self, key: &str) -> Result<reqwest::Response, Error> {
        let url = GetObject::new(&self.bucket, Some(&self.credentials), key).sign(SIGNED_FOR);
        let r = self.http.get(url).send().await.map_err(Error::handler)?;
        Self::check(r, "get")
    }
}

/// The slice. See the [crate docs](crate).
pub struct FilesSlice {
    config: S3Config,
    store: std::sync::Mutex<Option<Store>>,
    app_role: String,
    max_bytes: usize,
}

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
    pub fn new(config: S3Config) -> Self {
        FilesSlice {
            config,
            store: std::sync::Mutex::new(None),
            app_role: parton_data::APP_ROLE.into(),
            max_bytes: 64 * 1024 * 1024,
        }
    }

    /// The largest upload (default 64 MiB).
    pub fn max_bytes(mut self, n: usize) -> Self {
        self.max_bytes = n;
        self
    }

    /// The store, once `INITIALIZE` has made it.
    pub fn store(&self) -> Result<Store, Error> {
        self.store
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(|| Error::NotReady("the object store".into()))
    }

    #[on(events::INITIALIZE)]
    async fn initialize(self: Arc<Self>) -> Result<(), Error> {
        let store = Store::new(&self.config)?;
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
        *self.store.lock().unwrap_or_else(|e| e.into_inner()) = Some(store);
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
            Ok(Some(field)) => match field.name() {
                Some("itemId") => {
                    item_id = field.text().await.ok().and_then(|t| t.trim().parse().ok())
                }
                Some("file") => {
                    let name = field.file_name().unwrap_or("file").to_string();
                    let ct = field
                        .content_type()
                        .unwrap_or("application/octet-stream")
                        .to_string();
                    match field.bytes().await {
                        Ok(b) if b.len() <= slice.max_bytes => file = Some((name, ct, b.to_vec())),
                        Ok(_) => {
                            return status(StatusCode::PAYLOAD_TOO_LARGE, "The file is too large.")
                        }
                        Err(_) => {
                            return status(StatusCode::BAD_REQUEST, "The upload is malformed.")
                        }
                    }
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
