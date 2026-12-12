//! Release-mode performance benchmark suite for parton-rs hot paths.
//!
//! Run offline benchmarks:
//!   cargo test --release -p parton-server --test perf_bench bench_offline -- --ignored --nocapture

use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;

use parton_core::{
    role_hex, ContextRequest, PartonContext, RoleRef, SiteRef, SiteRoleRef, UserRef, CONTEXT_CREATE,
};
use parton_data::{role, site, site_role, user, BoxFuture, DataSlice, RoleResolver};
use parton_email::{deliver, email_template, EmailSlice, NewEmail};
use parton_sea_orm::{ConnectOptions, SeaOrmSlice};
use parton_spicedb::{AuthzSchema, Definition, SpiceDbPermission};
use parton_temporalize::ContextSigner;
use sandwich::{Jam, Loaf};
use sea_orm::{ActiveModelTrait, Set};
use serde_json::json;

fn report(name: &str, iters: u64, elapsed: std::time::Duration) {
    let ms = elapsed.as_secs_f64() * 1000.0;
    let us = (elapsed.as_secs_f64() * 1_000_000.0) / iters as f64;
    println!("{name:<44} {iters:>7} iters  {ms:>8.2} ms  ({us:>8.2} us/op)");
}

#[derive(Default)]
struct FixedRole(i64);

impl RoleResolver for FixedRole {
    fn role_for<'a>(
        &'a self,
        _loaf: &'a Loaf,
        _user: &'a UserRef,
        _site_id: i64,
        _candidates: &'a [(i64, i64)],
    ) -> BoxFuture<'a, Result<Option<i64>, sandwich::Error>> {
        let id = self.0;
        Box::pin(async move { Ok(Some(id)) })
    }
}

#[tokio::test]
#[ignore]
async fn bench_offline() {
    println!("\n=== parton-rs Offline Performance Benchmarks (--release) ===");

    // 1. role_hex
    {
        let iters = 200_000u64;
        for i in 0..1000 {
            black_box(role_hex(i));
        }
        let t0 = Instant::now();
        for i in 0..iters {
            black_box(role_hex((i % 10_000) as i64));
        }
        report("parton_core::role_hex", iters, t0.elapsed());
    }

    // 2. ContextSigner sign + verify
    {
        let signer = ContextSigner::new(b"0123456789abcdef0123456789abcdef".to_vec());
        let ctx = PartonContext {
            user: Some(UserRef {
                id: 42,
                user_name: "alice".into(),
                email: Some("alice@example.com".into()),
                role_id: Some(7),
            }),
            site: Some(SiteRef {
                id: 1,
                name: "main".into(),
                doc: json!({"hostnames": ["app.example.com"]}),
            }),
            site_role: Some(SiteRoleRef {
                site_id: 1,
                role_id: 7,
                default: false,
                doc: json!({"default": false}),
            }),
            role: Some(RoleRef {
                id: 7,
                name: "member".into(),
            }),
            override_: false,
        };
        let iters = 20_000u64;
        for _ in 0..500 {
            let signed = signer.sign_for_site(&ctx, Some("app.example.com"), Some(1));
            black_box(signer.verify(&signed).unwrap());
        }
        let t0 = Instant::now();
        for _ in 0..iters {
            let signed = signer.sign_for_site(&ctx, Some("app.example.com"), Some(1));
            black_box(signer.verify(&signed).unwrap());
        }
        report("ContextSigner::sign + verify", iters, t0.elapsed());
    }

    // 3. SpiceDbPermission field/model checks
    {
        let models: Vec<String> = (0..20).map(|i| format!("Model{i}")).collect();
        let fields: Vec<String> = (0..15).map(|i| format!("field_{i}")).collect();
        let perm = SpiceDbPermission::from_models(models.clone(), models[..10].to_vec())
            .hide(["Model0/field_1", "Model1/field_2", "Model2/field_3"])
            .readonly(["Model0/field_0", "Model3/field_4", "Model4/field_5"])
            .call(["orders.approve", "items.move"]);
        let perms = parton_spicedb::SpiceDbPermissions::new();
        perms.set(7, perm);
        let dyn_perm = perms.for_context(&json!({"role": {"id": 7}})).unwrap();

        let iters = 5_000u64;
        for _ in 0..200 {
            for m in &models {
                for f in &fields {
                    black_box(dyn_perm.field(m, f));
                    black_box(dyn_perm.mutation_create_input(m, f));
                }
            }
        }
        let t0 = Instant::now();
        for _ in 0..iters {
            for m in &models {
                for f in &fields {
                    black_box(dyn_perm.field(m, f));
                    black_box(dyn_perm.mutation_create_input(m, f));
                }
            }
        }
        report("SpiceDbPermission (20x15 field+input)", iters, t0.elapsed());
    }

    // 4. AuthzSchema decompose + depends_on
    {
        let schema = AuthzSchema::new()
            .definition(Definition::new("user"))
            .definition(
                Definition::new("platform")
                    .relation("staff", &["user"])
                    .permission("manage", &["staff"]),
            )
            .definition(
                Definition::new("org")
                    .relation("parent", &["platform"])
                    .relation("admin", &["user"])
                    .relation("member", &["user"])
                    .permission("view", &["member", "admin", "parent->manage"])
                    .permission("edit", &["admin", "parent->manage"]),
            )
            .definition(
                Definition::new("project")
                    .relation("org", &["org"])
                    .relation("owner", &["user"])
                    .relation("viewer", &["user", "user:*"])
                    .permission("view", &["viewer", "owner", "org->view"])
                    .permission("edit", &["owner", "org->edit"]),
            )
            .definition(
                Definition::new("item")
                    .relation("project", &["project"])
                    .relation("parent", &["item"])
                    .relation("reader", &["user", "user:*"])
                    .relation("editor", &["user"])
                    .permission(
                        "view",
                        &["reader", "editor", "parent->view", "project->view"],
                    )
                    .permission("edit", &["editor", "parent->edit", "project->edit"])
                    .hierarchy("parent"),
            );
        let iters = 2_000u64;
        for _ in 0..50 {
            black_box(schema.decompose("item", "view").unwrap());
            black_box(schema.depends_on("item", "view").unwrap());
        }
        let t0 = Instant::now();
        for _ in 0..iters {
            black_box(schema.decompose("item", "view").unwrap());
            black_box(schema.decompose("item", "edit").unwrap());
            black_box(schema.depends_on("item", "view").unwrap());
            black_box(schema.depends_on("project", "view").unwrap());
        }
        report("AuthzSchema decompose+depends_on x4", iters, t0.elapsed());
    }

    // 5. EmailSlice::fake() rendering + delivering same MJML template 100 times
    {
        let mut opts = ConnectOptions::new("sqlite::memory:");
        opts.max_connections(1).sqlx_logging(false);
        let (loaf, report_load) = Jam::new("bench-email")
            .with_env("PARTON_ENV", "testing")
            .slice(SeaOrmSlice::new(opts))
            .slice(DataSlice::new())
            .slice(EmailSlice::fake())
            .load()
            .await
            .unwrap();
        assert!(report_load.failures.is_empty());
        loaf.start().await.unwrap();
        let db = SeaOrmSlice::from_loaf(&loaf).unwrap();

        let mjml = r##"<mjml>
          <mj-head>
            <mj-title>Welcome {{name}}</mj-title>
            <mj-attributes>
              <mj-all font-family="Helvetica, Arial, sans-serif" />
              <mj-text font-size="14px" color="#333333" line-height="20px" />
            </mj-attributes>
          </mj-head>
          <mj-body background-color="#f4f4f4">
            <mj-section background-color="#ffffff" padding="20px">
              <mj-column>
                <mj-text font-size="20px" font-weight="bold">Hello {{name}}</mj-text>
                <mj-text>Your account for {{org}} is ready. Click below to continue:</mj-text>
                <mj-button background-color="#2563eb" href="{{url}}">Open Dashboard</mj-button>
                <mj-divider border-color="#e5e7eb" />
                <mj-text font-size="12px" color="#6b7280">Code: {{code}} | Ref: {{ref_id}}</mj-text>
              </mj-column>
            </mj-section>
          </mj-body>
        </mjml>"##;

        let _tpl = email_template::ActiveModel {
            name: Set("welcome".into()),
            kind: Set("generic".into()),
            subject: Set("Welcome {{name}} to {{org}}".into()),
            body: Set(mjml.into()),
            fields: Set(json!([])),
            ..Default::default()
        }
        .insert(&db)
        .await
        .unwrap();

        let mut ids = Vec::new();
        for i in 0..100 {
            let id = EmailSlice::enqueue(
                &loaf,
                NewEmail::new(format!("u{i}@example.com"), "welcome").data(json!({
                    "name": format!("User {i}"),
                    "org": "Acme Corp",
                    "url": "https://app.example.com/welcome",
                    "code": format!("C-{i:04}"),
                    "ref_id": i
                })),
            )
            .await
            .unwrap();
            ids.push(id);
        }

        // Direct MJML render: uncached mjml_to_html vs cached render::render
        {
            let sample_data = json!({
                "name": "User 1",
                "org": "Acme Corp",
                "url": "https://app.example.com/welcome",
                "code": "C-0001",
                "ref_id": 1
            });
            let _ = parton_email::render::render("Welcome {{name}}", mjml, &sample_data).unwrap();
            let iters = 500u64;
            let t0 = Instant::now();
            for _ in 0..iters {
                black_box(parton_email::render::mjml_to_html(mjml).unwrap());
            }
            report("parton_email::mjml_to_html (uncached)", iters, t0.elapsed());
            let t0 = Instant::now();
            for _ in 0..iters {
                black_box(
                    parton_email::render::render("Welcome {{name}}", mjml, &sample_data).unwrap(),
                );
            }
            report("parton_email::render (cached MJML)", iters, t0.elapsed());
        }

        // warmup 1
        assert_eq!(
            deliver(&loaf, ids[0]).await.unwrap(),
            parton_email::Delivery::Sent
        );
        let iters = (ids.len() - 1) as u64;
        let t0 = Instant::now();
        for &id in &ids[1..] {
            deliver(&loaf, id).await.unwrap();
        }
        report("EmailSlice::deliver (MJML same tpl)", iters, t0.elapsed());
        loaf.shutdown().await.unwrap();
    }

    // 6. DataSlice::context (CONTEXT_CREATE) with 20 sites and 60 site_roles
    {
        let mut opts = ConnectOptions::new("sqlite::memory:");
        opts.max_connections(1).sqlx_logging(false);
        let (loaf, load_rep) = Jam::new("bench-data")
            .with_env("PARTON_ENV", "testing")
            .slice(SeaOrmSlice::new(opts))
            .slice(DataSlice::new().role_resolver(Arc::new(FixedRole(10))))
            .load()
            .await
            .unwrap();
        assert!(load_rep.failures.is_empty());
        loaf.start().await.unwrap();
        let db = SeaOrmSlice::from_loaf(&loaf).unwrap();

        let mut role_ids = Vec::new();
        for i in 0..10 {
            let r = role::ActiveModel {
                name: Set(format!("role_{i}")),
                enabled: Set(true),
                ..Default::default()
            }
            .insert(&db)
            .await
            .unwrap();
            role_ids.push(r.id);
        }
        let mut site_ids = Vec::new();
        for i in 0..20 {
            let s = site::ActiveModel {
                name: Set(format!("site_{i}")),
                is_default: Set(i == 0),
                doc: Set(json!({
                    "default": i == 0,
                    "hostnames": [format!("site-{i}.example.com"), format!("s{i}.internal")]
                })),
                ..Default::default()
            }
            .insert(&db)
            .await
            .unwrap();
            site_ids.push(s.id);
        }
        for (si, &sid) in site_ids.iter().enumerate() {
            for (ri, &rid) in role_ids.iter().take(3).enumerate() {
                site_role::ActiveModel {
                    site_id: Set(sid),
                    role_id: Set(rid),
                    is_default: Set(ri == 0),
                    doc: Set(json!({ "default": ri == 0, "index": si * 3 + ri })),
                    ..Default::default()
                }
                .insert(&db)
                .await
                .unwrap();
            }
        }
        let _u = user::ActiveModel {
            user_name: Set("bench".into()),
            email: Set(Some("bench@example.com".into())),
            disabled: Set(false),
            ..Default::default()
        }
        .insert(&db)
        .await
        .unwrap();

        loaf.get::<DataSlice>().unwrap().invalidate();

        let uref = UserRef {
            id: 1,
            user_name: "bench".into(),
            email: Some("bench@example.com".into()),
            role_id: None,
        };
        let req = ContextRequest::host("site-18.example.com");
        for _ in 0..200 {
            black_box(
                loaf.execute(
                    CONTEXT_CREATE,
                    PartonContext::user(uref.clone()),
                    req.clone(),
                )
                .await
                .unwrap(),
            );
        }
        let iters = 10_000u64;
        let t0 = Instant::now();
        for _ in 0..iters {
            black_box(
                loaf.execute(
                    CONTEXT_CREATE,
                    PartonContext::user(uref.clone()),
                    req.clone(),
                )
                .await
                .unwrap(),
            );
        }
        report("DataSlice CONTEXT_CREATE (20 sites)", iters, t0.elapsed());
        loaf.shutdown().await.unwrap();
    }

    // 7. End-to-end loopback HTTP: AuthLocalSlice session request + bogus reset-password
    {
        use axum::{routing::get, Json, Router};
        use parton_auth_local::{set_password, AuthLocalSlice, HashParams, Hasher};
        use parton_axum::{AxumSlice, Inject, MemoryStore, HTTP_ROUTES};
        use parton_cors::CorsSlice;
        use parton_graphql::ContextSlice;
        use parton_sea_orm::Db;

        struct BenchRoute;
        #[sandwich::slice(name = "bench-route", depends(AxumSlice))]
        impl BenchRoute {
            #[on(HTTP_ROUTES)]
            async fn routes(
                self: Arc<Self>,
                r: Router<Loaf>,
            ) -> Result<Router<Loaf>, sandwich::Error> {
                Ok(r.route(
                    "/bench/me",
                    get(|ctx: PartonContext, Inject(_db): Inject<Db>| async move {
                        Json(json!({ "id": ctx.user.map(|u| u.id) }))
                    }),
                ))
            }
        }

        let mut opts = ConnectOptions::new("sqlite::memory:");
        opts.max_connections(1).sqlx_logging(false);
        let (loaf, load_rep) = Jam::new("bench-http")
            .with_env("PARTON_ENV", "testing")
            .slice(SeaOrmSlice::new(opts))
            .slice(DataSlice::new())
            .slice(
                AxumSlice::bind("127.0.0.1:0")
                    .sessions(MemoryStore::default())
                    .trusted_proxies(vec!["127.0.0.1/32".parse().unwrap()]),
            )
            .slice(CorsSlice::new())
            .slice(EmailSlice::fake())
            .slice(AuthLocalSlice::new().reset_url("https://example.test/reset"))
            .slice(ContextSlice::new())
            .slice(BenchRoute)
            .load()
            .await
            .unwrap();
        assert!(load_rep.failures.is_empty(), "{:?}", load_rep.failures);
        loaf.start().await.unwrap();

        let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
        let u = user::ActiveModel {
            user_name: Set("alice".into()),
            email: Set(Some("alice@example.com".into())),
            disabled: Set(false),
            ..Default::default()
        }
        .insert(&db)
        .await
        .unwrap();
        let hasher = Hasher::new(HashParams {
            memory_kib: 64,
            iterations: 1,
            lanes: 1,
        });
        set_password(&db, &hasher, i64::from(u.id), "alice-password-123")
            .await
            .unwrap();

        let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();
        let base = format!("http://{addr}");
        let client = reqwest::Client::new();

        // Sign in once and capture cookie
        let res = client
            .post(format!("{base}/auth.api/login"))
            .json(&json!({"username": "alice", "password": "alice-password-123"}))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 200);
        let cookie = res
            .headers()
            .get_all(reqwest::header::SET_COOKIE)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .map(|s| s.split(';').next().unwrap_or(""))
            .collect::<Vec<_>>()
            .join("; ");

        // Warmup + measure authenticated GET /bench/me (session_user + ContextSlice + ClientIp + Cors + Inject<Db>)
        for _ in 0..50 {
            let r = client
                .get(format!("{base}/bench/me"))
                .header(reqwest::header::COOKIE, &cookie)
                .header("x-forwarded-for", "198.51.100.5, 127.0.0.1")
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), 200);
        }
        let iters = 1_000u64;
        let t0 = Instant::now();
        for _ in 0..iters {
            let r = client
                .get(format!("{base}/bench/me"))
                .header(reqwest::header::COOKIE, &cookie)
                .header("x-forwarded-for", "198.51.100.5, 127.0.0.1")
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), 200);
            black_box(r.bytes().await.unwrap());
        }
        report("HTTP GET /bench/me (local session)", iters, t0.elapsed());

        // Measure bogus /auth.api/reset-password (default 19 MiB Argon2id vs pre-check)
        let reset_iters = 5u64;
        let t0 = Instant::now();
        for i in 0..reset_iters {
            let r = client
                .post(format!("{base}/auth.api/reset-password"))
                .header("x-forwarded-for", format!("203.0.113.{}", i + 1))
                .json(&json!({"token": "bogus-token-that-does-not-exist", "password": "new-password-1234"}))
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), 400);
        }
        report(
            "HTTP POST /auth.api/reset-password bogus",
            reset_iters,
            t0.elapsed(),
        );

        loaf.shutdown().await.unwrap();
    }
}
