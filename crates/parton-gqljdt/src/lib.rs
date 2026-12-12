//! # parton-gqljdt
//!
//! The TS `gqljdt` module: each GraphQL schema variant `parton-gqlize`
//! serves (one per role, keyed by the role's hex id) as a minified JSON Type
//! Definition ([graphql-jtd](https://github.com/Azerothian/graphql-jtd-rs)
//! 4.0), built on `READY` (and again whenever gqlize rebuilds its schemas,
//! say after a role's permissions changed) and served from memory:
//!
//! - `GET /gqljdt.api` redirects to `/gqljdt.api/<roleHex>` for the
//!   caller's role (its [`PartonContext`], which `parton-graphql`'s
//!   `ContextSlice` puts in the request), or to `/` without one;
//! - `GET /gqljdt.api/<roleHex>` serves that document, but only the
//!   caller's own: any other id redirects to theirs.
//!
//! Documents are CBOR (`application/cbor`, what `@parton/ui` decodes) or,
//! with [`GqljdtSlice::json`], compact JSON. `GQLTDate` maps to
//! `timestamp`; gqlize's other scalars (`GQLTJson`, `GQLTUpload`,
//! `GQLTBigInt`, `IP`) map to `unknown` explicitly, which is what
//! graphql-jtd falls back to anyway, but without logging an error for each.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use axum::body::Bytes;
use axum::extract::Path;
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::get;
use axum::{Extension, Router};
use graphql_jtd::{JtdMinOptions, JtdMinType};
use parton_axum::{Inject, HTTP_ROUTES};
use parton_core::{role_hex, PartonContext};
use parton_gqlize::GqlizeSlice;
use sandwich::{events, slice, Dep, Error, Loaf};

/// Where the documents are served.
pub const PATH: &str = "/gqljdt.api";

/// A built document.
#[derive(Clone)]
struct Doc {
    content_type: &'static str,
    body: Bytes,
}

/// The slice. See the [crate docs](crate).
pub struct GqljdtSlice {
    cbor: bool,
    docs: RwLock<HashMap<String, Doc>>,
    follow: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl Default for GqljdtSlice {
    fn default() -> Self {
        Self::new()
    }
}

/// The JTD type of one of gqlize's custom scalars, or `None` for a scalar
/// gqlize does not serve (graphql-jtd then logs it and uses `unknown`).
pub fn scalar_type(name: &str) -> Option<JtdMinType> {
    match name {
        "GQLTDate" => Some(JtdMinType::Timestamp),
        // raw JSON (and PostGIS geometry as GeoJSON), uploads, big integers
        // (strings) and addresses: no JTD type fits, as before
        "GQLTJson" | "GQLTUpload" | "GQLTBigInt" | "IP" => Some(JtdMinType::Unknown),
        _ => None,
    }
}

/// The minified JTD of `sdl`, as JSON.
pub fn jtd_min(sdl: &str) -> Result<serde_json::Value, Error> {
    let resolve = |_: &str,
                   ty: &graphql_jtd::apollo_compiler::schema::Type,
                   _: &graphql_jtd::CurrentObject<'_>| {
        scalar_type(ty.inner_named_type().as_str())
    };
    let options = JtdMinOptions {
        custom_scalar_resolver: Some(Box::new(resolve)),
        ..Default::default()
    };
    let root = graphql_jtd::generate_jtd_min_from_sdl(sdl, &options).map_err(Error::handler)?;
    serde_json::to_value(&root).map_err(Error::handler)
}

#[slice(name = "gqljdt", depends(GqlizeSlice))]
impl GqljdtSlice {
    /// CBOR documents (the default).
    pub fn new() -> Self {
        GqljdtSlice {
            cbor: true,
            docs: RwLock::new(HashMap::new()),
            follow: Mutex::new(None),
        }
    }

    /// Compact JSON documents instead of CBOR.
    pub fn json(mut self) -> Self {
        self.cbor = false;
        self
    }

    /// Build every variant's document (gqlize built its schemas first: this
    /// slice depends on it), and again each time gqlize rebuilds them.
    #[on(events::READY)]
    async fn ready(self: Arc<Self>, gqlize: Dep<GqlizeSlice>) -> Result<(), Error> {
        let mut rebuilt = gqlize.rebuilt();
        rebuilt.borrow_and_update();
        self.build(&gqlize)?;
        let me = Arc::downgrade(&self);
        let task = tokio::spawn(async move {
            while rebuilt.changed().await.is_ok() {
                let Some(me) = me.upgrade() else { return };
                let g = gqlize.clone();
                let res = tokio::task::spawn_blocking(move || me.build(&g)).await;
                match res {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => {
                        tracing::error!(error = %e, "gqljdt: rebuilding the documents failed");
                    }
                    Err(e) => {
                        tracing::error!(error = %e, "gqljdt: rebuild task failed");
                    }
                }
            }
        });
        if let Some(old) = self
            .follow
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .replace(task)
        {
            old.abort();
        }
        Ok(())
    }

    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>) -> Result<(), Error> {
        if let Some(t) = self.follow.lock().unwrap_or_else(|e| e.into_inner()).take() {
            t.abort();
        }
        Ok(())
    }

    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(r.route(PATH, get(index))
            .route(&format!("{PATH}/{{hex}}"), get(document)))
    }
}

impl GqljdtSlice {
    fn build(&self, gqlize: &GqlizeSlice) -> Result<(), Error> {
        let mut docs = HashMap::new();
        for (key, sdl) in gqlize.sdls() {
            let value = jtd_min(&sdl)?;
            let doc = if self.cbor {
                let mut buf = Vec::new();
                ciborium::into_writer(&value, &mut buf).map_err(Error::handler)?;
                Doc {
                    content_type: "application/cbor",
                    body: Bytes::from(buf),
                }
            } else {
                Doc {
                    content_type: "application/json",
                    body: Bytes::from(value.to_string().into_bytes()),
                }
            };
            docs.insert(key, doc);
        }
        *self.docs.write().unwrap_or_else(|e| e.into_inner()) = docs;
        Ok(())
    }
}

fn own(ctx: Option<&PartonContext>) -> Option<String> {
    ctx?.role.as_ref().map(|r| role_hex(r.id))
}

async fn index(ctx: Option<Extension<PartonContext>>) -> Response {
    match own(ctx.as_ref().map(|c| &c.0)) {
        Some(hex) => Redirect::to(&format!("{PATH}/{hex}")).into_response(),
        None => Redirect::to("/").into_response(),
    }
}

async fn document(
    Inject(slice): Inject<Dep<GqljdtSlice>>,
    ctx: Option<Extension<PartonContext>>,
    Path(hex): Path<String>,
) -> Response {
    let Some(mine) = own(ctx.as_ref().map(|c| &c.0)) else {
        return Redirect::to("/").into_response();
    };
    if hex != mine {
        return Redirect::to(&format!("{PATH}/{mine}")).into_response();
    }
    let doc = slice
        .docs
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .get(&mine)
        .cloned();
    match doc {
        Some(d) => ([(header::CONTENT_TYPE, d.content_type)], d.body).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}
