//! `EmailSlice` tests.
//!
//! Seeding and queueing run on SQLite. The send tests also need a Temporal
//! server and an SMTP catcher with MailHog's API, and are skipped without
//! them: `TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE`, `MAILHOG_SMTP`
//! (`host:port`) and `MAILHOG_API` (`http://host:port`). Use a namespace
//! and a MailHog of your own.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use parton_data::DataSlice;
use parton_email::{
    email, email_template, email_template_attachment, insert, EmailError, EmailSlice, NewEmail,
    SmtpConfig, SmtpSecurity,
};
use parton_sea_orm::{ConnectOptions, SeaOrmSlice};
use parton_temporal::TemporalSlice;
use sandwich::{Jam, Loaf};
use sea_orm::{ActiveModelTrait, ColumnTrait, EntityTrait, PaginatorTrait, QueryFilter, Set};
use serde_json::{json, Value};

fn fixtures() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/emails")
}

fn sqlite() -> SeaOrmSlice {
    let mut opts = ConnectOptions::new("sqlite::memory:");
    opts.max_connections(1).sqlx_logging(false);
    SeaOrmSlice::new(opts)
}

async fn app(email: EmailSlice, temporal: Option<TemporalSlice>) -> Loaf {
    let mut jam = Jam::new("email-test")
        // test infrastructure: a MailHog reached by name (CI, compose) is
        // plain SMTP off this machine, which production refuses
        .with_env("PARTON_ENV", "testing")
        .slice(sqlite())
        .slice(DataSlice::new())
        .slice(email);
    if let Some(t) = temporal {
        jam = jam.slice(t);
    }
    let (loaf, report) = jam.load().await.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    loaf
}

async fn row(loaf: &Loaf, id: i64) -> email::Model {
    let db = SeaOrmSlice::from_loaf(loaf).unwrap();
    email::Entity::find_by_id(id as i32)
        .one(&db)
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn templates_are_seeded_from_a_directory_and_emails_queue() {
    let loaf = app(EmailSlice::new().seed_dir(fixtures()), None).await;
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    let t = email_template::Entity::find()
        .filter(email_template::Column::Name.eq("forgot"))
        .one(&db)
        .await
        .unwrap()
        .expect("seeded");
    assert_eq!(t.subject, "Reset your password, {{ firstName }}");
    assert_eq!(t.kind, "generic");
    assert!(t.body.contains("<mj-button href=\"{{ resetUrl }}\">"));
    assert_eq!(t.fields["resetUrl"]["required"], json!(true));
    let atts = email_template_attachment::Entity::find()
        .filter(email_template_attachment::Column::TemplateId.eq(t.id))
        .all(&db)
        .await
        .unwrap();
    let logo = atts.iter().find(|a| a.name == "logo.png").unwrap();
    assert_eq!(
        (logo.kind.as_str(), logo.content_type.as_str()),
        ("inline", "image/png")
    );
    assert_eq!(logo.data.as_deref(), Some(&b"not really a png\n"[..]));
    let terms = atts.iter().find(|a| a.name == "terms.txt").unwrap();
    assert_eq!(
        (terms.kind.as_str(), terms.content_type.as_str()),
        ("attachment", "text/plain")
    );

    // seeding the same files again changes nothing
    let r = parton_email::seed_templates(&db, &fixtures())
        .await
        .unwrap();
    assert_eq!(r.unchanged, ["forgot"]);
    assert_eq!(r.written(), 0);
    assert_eq!(
        email_template::Entity::find().all(&db).await.unwrap().len(),
        1
    );
    assert_eq!(
        email_template_attachment::Entity::find()
            .all(&db)
            .await
            .unwrap()
            .len(),
        2
    );

    // queueing: unknown templates and bad recipients are refused
    assert!(matches!(
        insert(&db, &NewEmail::new("a@b.test", "nope")).await,
        Err(EmailError::UnknownTemplate(_))
    ));
    assert!(matches!(
        insert(&db, &NewEmail::new("not an address", "forgot")).await,
        Err(EmailError::BadRecipient(_))
    ));
    // without Temporal the email waits in the queue for the sweep
    let ann = add_user(&db, "ann").await;
    let id = EmailSlice::enqueue(
        &loaf,
        NewEmail::new("Ann <ann@b.test>", "forgot")
            .user(ann.into())
            .data(json!({"firstName": "Ann"}))
            .secret(json!({"resetUrl": "https://x.test/r?t=s3cret"})),
    )
    .await
    .unwrap();
    let r = row(&loaf, id).await;
    assert!(!r.sent && !r.failed);
    assert_eq!(r.user_id, Some(ann));
    assert_eq!(
        r.secret_data,
        Some(json!({"resetUrl": "https://x.test/r?t=s3cret"}))
    );

    // the GraphQL models leave out the bytes and the secret
    let registry = parton_data::models(&loaf)
        .await
        .unwrap()
        .registry()
        .unwrap();
    let hidden = |model: &str, field: &str| {
        let m = registry.model(model).unwrap();
        assert!(m.field(field).is_some(), "{model}.{field}");
        m.definition.ignore_fields.iter().any(|f| f == field)
    };
    assert!(hidden("Email", "secretData") && !hidden("Email", "to"));
    assert!(hidden("EmailTemplateAttachment", "data"));
    assert!(!hidden("EmailTemplateAttachment", "contentType"));
    loaf.shutdown().await.unwrap();
}

async fn add_user(db: &sea_orm::DatabaseConnection, name: &str) -> i32 {
    parton_data::user::ActiveModel {
        user_name: Set(name.into()),
        disabled: Set(false),
        ..Default::default()
    }
    .insert(db)
    .await
    .unwrap()
    .id
}

/// `Email.user` (parton's `User`) through GraphQL, and the old models'
/// create defaults: a template created without `fields` gets `[]`.
#[tokio::test(flavor = "multi_thread")]
async fn an_email_has_its_user_and_a_template_defaults_its_fields() {
    use std::sync::Arc;

    use gqlize::engine::Engine;
    use gqlize::exec::{Executor, Request};
    use gqlize::SchemaOptions;
    use parton_core::PartonContext;

    let loaf = app(EmailSlice::new().seed_dir(fixtures()), None).await;
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    let registry = Arc::new(
        parton_data::models(&loaf)
            .await
            .unwrap()
            .registry()
            .unwrap(),
    );
    let email_model = registry.model("Email").unwrap();
    let user_rel = email_model
        .definition
        .relationships
        .iter()
        .find(|r| r.name == "user")
        .expect("Email.user");
    assert_eq!(user_rel.model, "User");
    let options = parton_data::with_current_user(SchemaOptions::default());
    let schema = gqlize::try_build(&registry, &options).unwrap();
    let ex = Executor::new(
        schema,
        Arc::new(Engine::new(
            registry,
            SeaOrmSlice::from_loaf(&loaf).unwrap(),
        )),
    );
    let run = |q: String| {
        let ex = &ex;
        async move {
            ex.execute(Request::new(q).context(PartonContext::system().to_json()))
                .await
                .to_json()
        }
    };

    // a template created without `fields`: `[]` (`kind` stays required, as
    // the old `type` was)
    let created = run(
        r#"mutation { models { EmailTemplate(create: [{ name: "plain", kind: "generic", subject: "Hi", body: "<mjml><mj-body></mj-body></mjml>" }]) { id fields kind } } }"#
            .into(),
    )
    .await;
    assert_eq!(
        created["data"]["models"]["EmailTemplate"][0]["fields"],
        json!([]),
        "{created}"
    );
    assert_eq!(template(&db, "plain").await.fields, json!([]));

    // an email for a user answers its user; one for none answers null
    let bea = add_user(&db, "bea").await;
    let for_bea = insert(&db, &NewEmail::new("bea@b.test", "plain").user(bea.into()))
        .await
        .unwrap();
    let for_none = insert(&db, &NewEmail::new("x@b.test", "plain"))
        .await
        .unwrap();
    let read = |id: i64| {
        run(format!(
            r#"{{ models {{ Email(where: {{ id: {{ eq: {id} }} }}) {{ edges {{ node {{ to user {{ id userName }} }} }} }} }} }}"#
        ))
    };
    let r = read(for_bea).await;
    let node = &r["data"]["models"]["Email"]["edges"][0]["node"];
    assert_eq!(node["to"], json!("bea@b.test"), "{r}");
    assert_eq!(node["user"]["userName"], json!("bea"), "{r}");
    let r = read(for_none).await;
    assert_eq!(
        r["data"]["models"]["Email"]["edges"][0]["node"]["user"],
        Value::Null,
        "{r}"
    );
    // and the user's emails by its key
    let r = run(format!(
        r#"{{ models {{ Email(where: {{ userId: {{ eq: {bea} }} }}) {{ total }} }} }}"#
    ))
    .await;
    assert_eq!(r["data"]["models"]["Email"]["total"], json!(1), "{r}");

    // deleting the user keeps the email, without its user (the old SET NULL)
    parton_data::user::Entity::delete_by_id(bea)
        .exec(&db)
        .await
        .unwrap();
    let kept = row(&loaf, for_bea).await;
    assert_eq!(kept.user_id, None);

    // deleting a template keeps its emails (the history), without their
    // template (the old SET NULL), and takes its own attachments with it
    let plain = template(&db, "plain").await;
    email_template_attachment::ActiveModel {
        template_id: Set(plain.id),
        name: Set("a.pdf".into()),
        kind: Set("attachment".into()),
        content_type: Set("application/pdf".into()),
        contents: Set(None),
        data: Set(Some(b"%PDF".to_vec())),
        ..Default::default()
    }
    .insert(&db)
    .await
    .unwrap();
    email_template::Entity::delete_by_id(plain.id)
        .exec(&db)
        .await
        .unwrap();
    for id in [for_bea, for_none] {
        let kept = row(&loaf, id).await;
        assert_eq!(
            kept.template_id, None,
            "email {id} kept, without its template"
        );
    }
    assert_eq!(
        email_template_attachment::Entity::find()
            .filter(email_template_attachment::Column::TemplateId.eq(plain.id))
            .count(&db)
            .await
            .unwrap(),
        0
    );
    loaf.shutdown().await.unwrap();
}

/// A copy of the fixtures in a directory of its own, to change.
fn seed_copy(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("parton-email-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("mjml")).unwrap();
    for f in ["forgot.json", "logo.png", "terms.txt", "mjml/forgot.mjml"] {
        std::fs::copy(fixtures().join(f), dir.join(f)).unwrap();
    }
    dir
}

async fn template(db: &sea_orm::DatabaseConnection, name: &str) -> email_template::Model {
    email_template::Entity::find()
        .filter(email_template::Column::Name.eq(name))
        .one(db)
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn seeding_adds_missing_follows_unedited_and_keeps_edited_templates() {
    let dir = seed_copy("reseed");
    let loaf = app(EmailSlice::new(), None).await;
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    let seed = || parton_email::seed_templates(&db, &dir);

    // missing: added
    let r = seed().await.unwrap();
    assert_eq!(r.inserted, ["forgot"]);

    // unedited, the file changed: updated (attachments too: one removed)
    let json_path = dir.join("forgot.json");
    let text = std::fs::read_to_string(&json_path).unwrap();
    let mut doc: Value = serde_json::from_str(&text).unwrap();
    doc["subject"] = json!("New subject, {{ firstName }}");
    doc["attachments"].as_array_mut().unwrap().truncate(1);
    std::fs::write(&json_path, doc.to_string()).unwrap();
    let r = seed().await.unwrap();
    assert_eq!(r.updated, ["forgot"], "{r:?}");
    let t = template(&db, "forgot").await;
    assert_eq!(t.subject, "New subject, {{ firstName }}");
    let atts = email_template_attachment::Entity::find()
        .filter(email_template_attachment::Column::TemplateId.eq(t.id))
        .all(&db)
        .await
        .unwrap();
    assert_eq!(
        atts.len(),
        1,
        "the attachment gone from the file is removed"
    );

    // an admin edits it: the next seed (even of changed files) keeps the edit
    let mut am: email_template::ActiveModel = t.into();
    am.body = Set("<mjml><mj-body><mj-text>Edited by an admin</mj-text></mj-body></mjml>".into());
    am.update(&db).await.unwrap();
    doc["subject"] = json!("Another subject");
    std::fs::write(&json_path, doc.to_string()).unwrap();
    let r = seed().await.unwrap();
    assert_eq!(r.kept, ["forgot"], "{r:?}");
    assert_eq!(r.written(), 0);
    let t = template(&db, "forgot").await;
    assert!(t.body.contains("Edited by an admin"), "the edit is kept");
    assert_eq!(t.subject, "New subject, {{ firstName }}");
    // and again on the next start
    assert_eq!(seed().await.unwrap().kept, ["forgot"]);

    // a new file next to it is still added
    std::fs::copy(&json_path, dir.join("welcome.json")).unwrap();
    let r = seed().await.unwrap();
    assert_eq!(
        (r.inserted, r.kept),
        (vec!["welcome".to_string()], vec!["forgot".to_string()])
    );
    loaf.shutdown().await.unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bad_seed_file_fails_start() {
    let dir = std::env::temp_dir().join(format!("parton-email-bad-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("broken.json"),
        r#"{"subject": "x", "template": "broken.mjml"}"#,
    )
    .unwrap();
    std::fs::write(dir.join("broken.mjml"), "<mjml><mj-body><mj-text>").unwrap();
    let (loaf, report) = Jam::new("email-bad")
        .slice(sqlite())
        .slice(DataSlice::new())
        .slice(EmailSlice::new().seed_dir(&dir))
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty());
    let err = loaf.start().await.unwrap_err().to_string();
    assert!(err.contains("broken.json"), "{err}");
    std::fs::remove_dir_all(&dir).ok();
}

struct Services {
    temporal: (String, String),
    smtp: (String, u16),
    api: String,
}

fn services() -> Option<Services> {
    let var = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
    match (
        var("TEMPORAL_ADDRESS"),
        var("MAILHOG_SMTP"),
        var("MAILHOG_API"),
    ) {
        (Some(t), Some(smtp), Some(api)) => {
            let (h, p) = smtp.rsplit_once(':').expect("MAILHOG_SMTP is host:port");
            Some(Services {
                temporal: (
                    t,
                    var("TEMPORAL_NAMESPACE").unwrap_or_else(|| "default".into()),
                ),
                smtp: (h.to_string(), p.parse().expect("a port")),
                api,
            })
        }
        _ => {
            eprintln!("skipped: set TEMPORAL_ADDRESS, TEMPORAL_NAMESPACE, MAILHOG_SMTP and MAILHOG_API to run");
            None
        }
    }
}

fn unique(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{prefix}-{nanos:x}")
}

/// MailHog's messages to `to`.
async fn mails_to(api: &str, to: &str) -> Vec<Value> {
    let url = format!("{api}/api/v2/search?kind=to&query={to}");
    let v: Value = reqwest::get(url).await.unwrap().json().await.unwrap();
    v["items"].as_array().cloned().unwrap_or_default()
}

async fn wait_for(loaf: &Loaf, id: i64, done: impl Fn(&email::Model) -> bool) -> email::Model {
    let start = Instant::now();
    loop {
        let r = row(loaf, id).await;
        if done(&r) {
            return r;
        }
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "timed out: {r:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn queued_emails_go_out_through_the_workflow() {
    let Some(s) = services() else { return };
    let queue = unique("email-test");
    let smtp = SmtpConfig::new(s.smtp.0.clone(), "Parton <noreply@parton.test>")
        .port(s.smtp.1)
        .security(SmtpSecurity::None);
    let temporal = TemporalSlice::connect(&s.temporal.0, s.temporal.1.clone())
        .unwrap()
        // the workflows and the activities on the one queue
        .workflow_queue(queue.clone())
        .worker(queue.clone());
    let loaf = app(
        EmailSlice::new()
            .seed_dir(fixtures())
            .smtp(smtp)
            .queue(queue.clone())
            .max_attempts(2)
            .sweep(None),
        Some(temporal),
    )
    .await;

    // a queued email is rendered, sent with its parts, and its secret dropped
    let to = format!("{}@parton.test", unique("ann"));
    let id = EmailSlice::enqueue(
        &loaf,
        NewEmail::new(to.clone(), "forgot")
            .data(json!({"firstName": "Ann", "userName": "ann<b>"}))
            .secret(json!({"resetUrl": "https://x.test/r?t=s3cret"})),
    )
    .await
    .unwrap();
    let r = wait_for(&loaf, id, |r| r.sent || r.failed).await;
    assert!(r.sent && !r.failed, "{r:?}");
    assert_eq!((r.attempts, r.secret_data.clone()), (1, None));
    assert!(r.sent_at.is_some());
    let mails = mails_to(&s.api, &to).await;
    assert_eq!(mails.len(), 1, "{mails:?}");
    let m = &mails[0];
    assert_eq!(
        m["Content"]["Headers"]["Subject"][0],
        json!("Reset your password, Ann")
    );
    let raw = m["Raw"]["Data"].as_str().unwrap();
    assert!(raw.contains("multipart/mixed") && raw.contains("multipart/related"));
    assert!(
        raw.contains("filename=\"terms.txt\"") || raw.contains("filename=terms.txt"),
        "{raw}"
    );
    assert!(raw.contains("Content-ID: <logo.png>"), "{raw}");
    // a sent email is not sent again
    parton_email::start(&loaf, id).await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(mails_to(&s.api, &to).await.len(), 1);

    // a scheduled email waits for its time
    let to2 = format!("{}@parton.test", unique("bob"));
    let at = chrono::Utc::now() + chrono::Duration::seconds(4);
    let id2 = EmailSlice::enqueue(
        &loaf,
        NewEmail::new(to2.clone(), "forgot")
            .data(json!({"firstName": "Bob", "resetUrl": "https://x.test"}))
            .schedule(at),
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!row(&loaf, id2).await.sent, "sent before its schedule");
    assert!(mails_to(&s.api, &to2).await.is_empty());
    let r2 = wait_for(&loaf, id2, |r| r.sent || r.failed).await;
    assert!(r2.sent);
    assert!(r2.sent_at.unwrap() >= at - chrono::Duration::milliseconds(500));

    // a template that does not render fails the email at once (no retries)
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    email_template::ActiveModel {
        name: Set("broken".into()),
        kind: Set("generic".into()),
        subject: Set("x".into()),
        body: Set("<mjml><mj-body><mj-text>".into()),
        fields: Set(json!([])),
        ..Default::default()
    }
    .insert(&db)
    .await
    .unwrap();
    let id3 = EmailSlice::enqueue(
        &loaf,
        NewEmail::new("c@parton.test", "broken").secret(json!({"k": "v"})),
    )
    .await
    .unwrap();
    let r3 = wait_for(&loaf, id3, |r| r.sent || r.failed).await;
    assert!(r3.failed && !r3.sent);
    assert_eq!(r3.secret_data, None);
    assert!(r3.error.as_deref().unwrap_or("").contains("MJML"), "{r3:?}");

    // with PARTON_RECORD_HISTORIES: one sweep, then every history for
    // tests/replay.rs
    if std::env::var(parton_temporal::replay::RECORD_ENV).is_ok() {
        let client = TemporalSlice::client_from_loaf(&loaf).unwrap();
        let swept = client
            .start_workflow(
                parton_email::SweepEmailsWorkflow::run,
                parton_email::SweepInput {
                    activity_queue: Some(queue.clone()),
                },
                temporalio_client::WorkflowStartOptions::new(queue.as_str(), "sweep-emails")
                    .build(),
            )
            .await
            .unwrap()
            .get_result(temporalio_client::WorkflowGetResultOptions::default())
            .await
            .unwrap();
        eprintln!("swept {swept}");
        parton_temporal::replay::record_from_env(&client, &[&queue])
            .await
            .unwrap();
    }
    loaf.shutdown().await.unwrap();
}
