use std::sync::Arc;

use parton_core::{role_hex, ContextRequest, PartonContext, UserRef, CONTEXT_CREATE};
use sandwich::{slice, Error, Jam};
use serde_json::json;

#[test]
fn role_hex_matches_create_hex_string() {
    assert_eq!(role_hex(12), "3132");
    assert_eq!(role_hex(-1), "2d31");
}

#[test]
fn context_json_carries_the_principal_and_override() {
    let ctx = PartonContext::user(UserRef {
        id: 7,
        user_name: "ann".into(),
        email: None,
        role_id: Some(2),
    });
    let v = ctx.to_json();
    assert_eq!(parton_core::user_id(&v), Some(7));
    assert!(!parton_core::is_override(&v));
    assert!(parton_core::is_override(&PartonContext::system().to_json()));
}

struct Tagger;

#[slice(name = "tagger")]
impl Tagger {
    #[on(CONTEXT_CREATE)]
    async fn tag(
        self: Arc<Self>,
        req: Arc<ContextRequest>,
        mut ctx: PartonContext,
    ) -> Result<PartonContext, Error> {
        ctx.site = Some(parton_core::SiteRef {
            id: 1,
            name: req.hostname.clone().unwrap_or_default(),
            doc: json!({}),
        });
        Ok(ctx)
    }
}

#[tokio::test]
async fn create_runs_the_waterfall() {
    let (loaf, _) = Jam::new("t")
        .slice(parton_core::CoreSlice)
        .slice(Tagger)
        .load()
        .await
        .unwrap();
    let ctx = PartonContext::anonymous()
        .create(&loaf, ContextRequest::host("example.org"))
        .await
        .unwrap();
    assert_eq!(ctx.site.unwrap().name, "example.org");
}

#[cfg(feature = "axum")]
#[tokio::test]
async fn the_extractor_builds_the_context_from_host_and_user() {
    use axum::body::Body;
    use axum::http::Request;
    use axum::routing::get;
    use axum::Router;
    use tower::ServiceExt;

    let (loaf, _) = Jam::new("t")
        .slice(parton_core::CoreSlice)
        .slice(Tagger)
        .load()
        .await
        .unwrap();
    let app = Router::new()
        .route(
            "/",
            get(|ctx: PartonContext| async move {
                format!(
                    "{}|{}",
                    ctx.site.map(|s| s.name).unwrap_or_default(),
                    ctx.user.map(|u| u.id).unwrap_or_default()
                )
            }),
        )
        .with_state(loaf);
    let mut req = Request::builder()
        .uri("/")
        .header("host", "Shop.Example:8080")
        .body(Body::empty())
        .unwrap();
    req.extensions_mut().insert(UserRef {
        id: 9,
        user_name: "z".into(),
        email: None,
        role_id: None,
    });
    let res = app.oneshot(req).await.unwrap();
    let body = axum::body::to_bytes(res.into_body(), 1024).await.unwrap();
    assert_eq!(&body[..], b"shop.example|9");
}
