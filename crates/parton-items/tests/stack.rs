//! Items against Postgres, SpiceDB and Temporal (`test-support/spicedb-stack.sh -p
//! parton-items`); skipped without them.

use std::sync::Arc;
use std::time::Duration;

use parton_core::{ContextRequest, PartonContext, UserRef};
use parton_data::DataSlice;
use parton_items::{
    import_site, import_site_with, ImportItem, ImportMode, ImportSet, ImportSite, ItemsSlice,
    MATERIALIZE,
};
use parton_sea_orm::{ConnectOptions, SeaOrmSlice};
use parton_spicedb::{
    Consistency, Filter, MaterializerSlice, Object, PartonAuthzSlice, Rel, RlsPolicies,
    SpiceDbRoles, SpiceDbSlice, StructureSpec, Update,
};
use parton_temporal::{QueueSet, TemporalSlice};
use parton_temporalize::TemporalizeSlice;
use parton_workflows::WorkflowsSlice;
use sandwich::{Jam, Loaf};
use sea_orm::{ConnectionTrait, DbBackend, Statement};
use serde_json::{json, Map, Value};

fn env() -> Option<[String; 5]> {
    let get = |k| std::env::var(k).ok().filter(|v: &String| !v.is_empty());
    match (
        get("DATABASE_URL"),
        get("SPICEDB_ENDPOINT"),
        get("SPICEDB_PRESHARED_KEY"),
        get("TEMPORAL_ADDRESS"),
        get("TEMPORAL_NAMESPACE"),
    ) {
        (Some(d), Some(e), Some(k), Some(a), Some(n)) if d.starts_with("postgres") => {
            Some([d, e, k, a, n])
        }
        _ => {
            eprintln!("skipped: needs DATABASE_URL (Postgres), SPICEDB_* and TEMPORAL_*");
            None
        }
    }
}

/// The subjects of `item:<id>#parent` in SpiceDB.
async fn parents(authz: &parton_spicedb::Authz, id: i32) -> Vec<String> {
    authz
        .read(
            &Filter::resource(&Object::new("item", id)).relation("parent"),
            Consistency::Full,
        )
        .await
        .unwrap()
        .0
        .into_iter()
        .map(|r| r.subject.object.id)
        .collect()
}

fn item(name: &str, values: Value, children: Vec<ImportItem>) -> ImportItem {
    ImportItem {
        name: name.into(),
        item_type: "folder".into(),
        template_path: None,
        values: values.as_object().cloned().unwrap_or_default(),
        private_values: Map::new(),
        children,
    }
}

async fn ctx(loaf: &Loaf, user: Option<i64>) -> Value {
    let base = match user {
        Some(id) => PartonContext::user(UserRef {
            id,
            user_name: String::new(),
            email: None,
            role_id: None,
        }),
        None => PartonContext::anonymous(),
    };
    base.create(loaf, ContextRequest::host("www.example"))
        .await
        .unwrap()
        .to_json()
}

fn names(page: &Value) -> Vec<String> {
    page["children"]
        .as_array()
        .map(|c| {
            c.iter()
                .map(|x| x["name"].as_str().unwrap_or("").to_string())
                .collect()
        })
        .unwrap_or_default()
}

#[tokio::test(flavor = "multi_thread")]
async fn pages_follow_folder_grants() {
    let Some([url, endpoint, key, address, namespace]) = env() else {
        return;
    };
    let mut opts = ConnectOptions::new(url);
    opts.max_connections(4).sqlx_logging(false);
    let (loaf, report) = Jam::new("items-stack")
        .slice(SeaOrmSlice::new(opts))
        .slice(DataSlice::new().role_resolver(Arc::new(SpiceDbRoles::new().fully_consistent())))
        .slice(SpiceDbSlice::new(endpoint, key))
        .slice(PartonAuthzSlice)
        .slice(
            MaterializerSlice::new()
                .materialize("item", &MATERIALIZE)
                .lease(Duration::from_secs(3)),
        )
        // pages live long here: only the grants' version may refresh them
        .slice(ItemsSlice::new().cache_ttl(Duration::from_secs(600)))
        .slice(TemporalizeSlice::new(
            b"0123456789abcdef0123456789abcdef".to_vec(),
        ))
        .slice(WorkflowsSlice::new())
        .slice(
            TemporalSlice::connect(&address, namespace)
                .unwrap()
                // every queue the slices serve: parton.workflows, parton.core,
                // parton.<Model>
                .poll(QueueSet::All),
        )
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.initialize().await.unwrap();
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    for q in [
        "INSERT INTO roles (id, name, enabled) VALUES (1, 'editor', true), (2, 'reader', true)",
        "INSERT INTO sites (id, name, is_default, doc) VALUES (1, 'main', true, '{}')",
        "INSERT INTO site_roles (id, site_id, role_id, is_default, doc) VALUES (1, 1, 1, false, '{}'), (2, 1, 2, true, '{}')",
    ] {
        db.execute_unprepared(q).await.unwrap();
    }
    db.execute_unprepared(
        &parton_items::policies(RlsPolicies::new("parton_app"))
            .sql()
            .unwrap(),
    )
    .await
    .unwrap();
    loaf.ready().await.unwrap();
    let authz = loaf.get::<SpiceDbSlice>().unwrap().authz().unwrap();

    let mut a = item("a", json!({"title": "A"}), vec![]);
    a.private_values = json!({"secret": "s"}).as_object().cloned().unwrap();
    let mut b = item("b", json!({"title": "B"}), vec![]);
    b.template_path = Some("/templates/t".into());
    let site = |roles: Vec<(&str, ImportSet)>| ImportSite {
        site_id: 1,
        root: item(
            "root",
            json!({}),
            vec![
                item(
                    "news",
                    json!({}),
                    vec![
                        a.clone(),
                        b.clone(),
                        item("shop", json!({"dynamic": true, "title": "Shop"}), vec![]),
                    ],
                ),
                item("private", json!({}), vec![]),
                item(
                    "templates",
                    json!({}),
                    vec![item("t", json!({"color": "red", "title": "T"}), vec![])],
                ),
            ],
        ),
        roles: roles.into_iter().fold(Default::default(), |mut m, (r, s)| {
            m.entry(r.to_string()).or_insert_with(Vec::new).push(s);
            m
        }),
    };
    let set = |r: bool, w: bool, p: bool, path: &str| ImportSet {
        r,
        w,
        p,
        paths: vec![path.into()],
    };

    // a glob that is not a subtree is refused before anything is written
    let bad = import_site(
        &db,
        &authz,
        &site(vec![("reader", set(true, false, false, "**/news/*"))]),
    )
    .await;
    assert!(bad.is_err());
    let count = db
        .query_one_raw(Statement::from_string(
            DbBackend::Postgres,
            "SELECT count(*)::int AS n FROM items",
        ))
        .await
        .unwrap()
        .unwrap()
        .try_get::<i32>("", "n")
        .unwrap();
    assert_eq!(count, 0);

    import_site(
        &db,
        &authz,
        &site(vec![
            ("reader", set(true, false, false, "/news/**")),
            ("editor", set(true, true, true, "/**")),
        ]),
    )
    .await
    .unwrap();
    authz
        .write(&[
            Update::Touch("site_role:1#member@user:9".parse::<Rel>().unwrap()),
            Update::Touch("site_role:2#member@user:7".parse::<Rel>().unwrap()),
        ])
        .await
        .unwrap();

    let items = loaf.get::<ItemsSlice>().unwrap();
    let reader = ctx(&loaf, Some(7)).await;
    let editor = ctx(&loaf, Some(9)).await;
    // the materializer follows SpiceDB; wait for the reader's folder grant
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        items.invalidate();
        let p = items.page(&loaf, &reader, "/news", 1).await.unwrap();
        if names(&p) == ["a", "b", "shop"] {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the reader never saw /news: {p}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let news = items.page(&loaf, &reader, "/news", 1).await.unwrap();
    // template values under the item's own; no private values for a reader
    let b = &news["children"][1]["values"];
    assert_eq!(b["color"], "red");
    assert_eq!(b["title"], "B");
    assert!(
        news["children"][0]["values"].get("secret").is_none(),
        "{news}"
    );
    // the reader sees nothing outside /news
    assert_eq!(
        items.page(&loaf, &reader, "/private", 1).await.unwrap(),
        Value::Null
    );
    assert_eq!(
        items.page(&loaf, &reader, "/", 1).await.unwrap(),
        Value::Null
    );

    // the editor (granted on the root) sees everything, private values too;
    // the cache does not hand the reader's page to the editor
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let as_editor = loop {
        let p = items.page(&loaf, &editor, "/news", 1).await.unwrap();
        if p["children"][0]["values"].get("secret").is_some() {
            break p;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the editor never saw secrets: {p}"
        );
        items.invalidate();
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(as_editor["children"][0]["values"]["secret"], "s");
    let root = items.page(&loaf, &editor, "/", 1).await.unwrap();
    assert_eq!(names(&root), ["news", "private", "templates"]);

    // anonymous: in no set, sees nothing
    let anon = ctx(&loaf, None).await;
    assert_eq!(
        items.page(&loaf, &anon, "/news", 1).await.unwrap(),
        Value::Null
    );

    // a dynamic item answers for everything under it, with the rest
    let shop = items
        .page(&loaf, &reader, "/news/shop/p/42", 0)
        .await
        .unwrap();
    assert_eq!(shop["name"], "shop", "{shop}");
    assert_eq!(shop["rest"], "p/42");
    assert_eq!(
        items
            .page(&loaf, &reader, "/news/nothing/here", 0)
            .await
            .unwrap(),
        Value::Null
    );

    // moving: the reader may not; an item cannot go under itself; the
    // editor moves /news/a (with its private values) under /private
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    let id_of = |path: &'static str| {
        let db = db.clone();
        async move {
            db.query_one_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                "SELECT id FROM items WHERE path = $1",
                [path.into()],
            ))
            .await
            .unwrap()
            .unwrap()
            .try_get::<i32>("", "id")
            .unwrap()
        }
    };
    let (a_id, news_id, private_id, b_id) = (
        id_of("/news/a").await,
        id_of("/news").await,
        id_of("/private").await,
        id_of("/news/b").await,
    );
    use parton_items::{move_item, MoveError};
    assert_eq!(
        move_item(&loaf, &reader, "parton_app", a_id, private_id).await,
        Err(MoveError::NotFound),
        "the reader cannot even see /private"
    );
    assert_eq!(
        move_item(&loaf, &reader, "parton_app", a_id, b_id).await,
        Err(MoveError::Forbidden),
        "the reader sees /news/b but may not edit"
    );
    assert_eq!(
        move_item(&loaf, &editor, "parton_app", news_id, b_id).await,
        Err(MoveError::Cycle)
    );
    move_item(&loaf, &editor, "parton_app", a_id, private_id)
        .await
        .unwrap();
    items.invalidate();
    let news = items.page(&loaf, &reader, "/news", 1).await.unwrap();
    assert_eq!(names(&news), ["b", "shop"]);
    assert_eq!(
        items.page(&loaf, &reader, "/private/a", 0).await.unwrap(),
        Value::Null
    );
    let moved = items.page(&loaf, &editor, "/private/a", 0).await.unwrap();
    assert_eq!(
        moved["values"]["secret"], "s",
        "private values followed: {moved}"
    );
    // SpiceDB's parent follows the row (syncStructureWorkflow, retried by
    // Temporal until it lands)
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        if parents(&authz, a_id).await == [private_id.to_string()] {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "item#parent never followed the move: {:?}",
            parents(&authz, a_id).await
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // a refused move starts nothing and changes nothing
    assert_eq!(parents(&authz, b_id).await, [news_id.to_string()]);
    // the copy is the row's: a stray parent in SpiceDB is put right
    authz
        .write(&[Update::Touch(
            format!("item:{b_id}#parent@item:{private_id}")
                .parse::<Rel>()
                .unwrap(),
        )])
        .await
        .unwrap();
    let materializer = loaf.get::<MaterializerSlice>();
    let fixed = parton_spicedb::structure::sync(
        &db,
        &authz,
        materializer.as_deref(),
        &StructureSpec::item_parent(),
        b_id.into(),
    )
    .await
    .unwrap();
    assert_eq!(fixed.len(), 1, "{fixed:?}");
    assert_eq!(parents(&authz, b_id).await, [news_id.to_string()]);
    // and syncing again changes nothing
    assert!(parton_spicedb::structure::sync(
        &db,
        &authz,
        materializer.as_deref(),
        &StructureSpec::item_parent(),
        b_id.into(),
    )
    .await
    .unwrap()
    .is_empty());

    // a grant change reaches cached pages without `invalidate()`: the
    // materialized grants' version is part of the key
    assert_eq!(
        names(&items.page(&loaf, &reader, "/news", 1).await.unwrap()),
        ["b", "shop"]
    );
    authz
        .write(&[Update::Delete(
            format!("item:{news_id}#viewer@site_role:2#member")
                .parse::<Rel>()
                .unwrap(),
        )])
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let p = items.page(&loaf, &reader, "/news", 1).await.unwrap();
        if p.is_null() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the cached page outlived the revoked grant: {p}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // re-import: the site's file changed after it was deployed. /news/b's
    // values change and it loses its template, /news/c is new, /news/shop
    // is gone, /news/a is back where the file has it (the editor moved it)
    let shop_id = id_of("/news/shop").await;
    let manual = format!("item:{b_id}#viewer@user:55")
        .parse::<Rel>()
        .unwrap();
    authz.write(&[Update::Touch(manual.clone())]).await.unwrap();
    let mut a2 = item("a", json!({"title": "A"}), vec![]);
    a2.private_values = json!({"secret": "s2"}).as_object().cloned().unwrap();
    let changed = ImportSite {
        root: item(
            "root",
            json!({}),
            vec![
                item(
                    "news",
                    json!({}),
                    vec![
                        a2,
                        item("b", json!({"title": "B2"}), vec![]),
                        item("c", json!({"title": "C"}), vec![]),
                    ],
                ),
                item("private", json!({}), vec![]),
                item(
                    "templates",
                    json!({}),
                    vec![item("t", json!({"color": "red", "title": "T"}), vec![])],
                ),
            ],
        ),
        ..site(vec![
            ("reader", set(true, false, false, "/news/**")),
            ("editor", set(true, true, true, "/**")),
        ])
    };
    let sync = |remove_missing| {
        import_site_with(&db, &authz, &changed, ImportMode::Sync { remove_missing })
    };
    let r = sync(false).await.unwrap();
    assert_eq!(r.added, ["/news/a", "/news/c"]);
    assert_eq!(r.updated, ["/news/b"]);
    assert!(r.removed.is_empty());
    assert_eq!(r.ids["/news/b"], b_id, "an existing path keeps its id");
    assert_eq!(r.ids["/news"], news_id);
    let row = db
        .query_one_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT values, template_id FROM items WHERE id = $1",
            [b_id.into()],
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row.try_get::<Value>("", "values").unwrap(),
        json!({"title": "B2"})
    );
    assert_eq!(row.try_get::<Option<i32>>("", "template_id").unwrap(), None);
    let c_id = r.ids["/news/c"];
    assert_eq!(
        parents(&authz, c_id).await,
        [news_id.to_string()],
        "structure of new items"
    );
    assert_eq!(
        id_of("/news/shop").await,
        shop_id,
        "kept without remove_missing"
    );
    // grants given elsewhere are kept; the file's grants are there
    let has = |rel: Rel| {
        let authz = authz.clone();
        async move {
            authz
                .read(
                    &Filter::resource(&rel.resource).relation(rel.relation.clone()),
                    Consistency::Full,
                )
                .await
                .unwrap()
                .0
                .contains(&rel)
        }
    };
    assert!(
        has(manual.clone()).await,
        "a grant not from the file is kept"
    );
    assert!(
        has(format!("item:{news_id}#viewer@site_role:2#member")
            .parse()
            .unwrap())
        .await,
        "the file's grants are written"
    );
    // idempotent: the same file again changes nothing
    let again = sync(false).await.unwrap();
    assert!(
        again.added.is_empty() && again.updated.is_empty() && again.removed.is_empty(),
        "{again:?}"
    );
    assert_eq!(again.ids, r.ids);
    // removal is opt-in: rows and their relationships go
    let r = sync(true).await.unwrap();
    assert_eq!(r.removed, ["/news/shop", "/private/a"]);
    assert!(r.added.is_empty() && r.updated.is_empty());
    let left = db
        .query_one_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT count(*)::int AS n FROM items WHERE id = ANY($1)",
            [vec![shop_id, a_id].into()],
        ))
        .await
        .unwrap()
        .unwrap()
        .try_get::<i32>("", "n")
        .unwrap();
    assert_eq!(left, 0);
    assert!(parents(&authz, shop_id).await.is_empty());
    assert!(has(manual).await);
    items.invalidate();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let news = loop {
        let p = items.page(&loaf, &reader, "/news", 1).await.unwrap();
        if names(&p) == ["a", "b", "c"] {
            break p;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the reader never saw the synced /news: {p}"
        );
        items.invalidate();
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(news["children"][1]["values"]["title"], "B2");
    assert!(
        news["children"][1]["values"].get("color").is_none(),
        "no template any more"
    );

    loaf.shutdown().await.unwrap();
}
