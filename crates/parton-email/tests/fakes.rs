//! The send path against the recording mailer (`EmailSlice::fake`): no
//! Temporal, no SMTP server, plain `cargo test`. The same cases as the
//! live `queued_emails_go_out_through_the_workflow` (tests/email.rs), which
//! stays: it proves what an SMTP server actually receives.

use std::path::PathBuf;

use parton_data::DataSlice;
use parton_email::{
    deliver, email, email_template, fail, send_queued, Delivery, EmailSlice, NewEmail,
    QueuedOutcome, RecordingMailer, Transport,
};
use parton_sea_orm::{ConnectOptions, SeaOrmSlice};
use sandwich::{Jam, Loaf};
use sea_orm::{ActiveModelTrait, EntityTrait, Set};
use serde_json::json;

fn fixtures() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/emails")
}

async fn app(email: EmailSlice) -> Loaf {
    let mut opts = ConnectOptions::new("sqlite::memory:");
    opts.max_connections(1).sqlx_logging(false);
    let (loaf, report) = Jam::new("email-fake-test")
        .slice(SeaOrmSlice::new(opts))
        .slice(DataSlice::new())
        .slice(email)
        .load()
        .await
        .unwrap();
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

fn mailer(loaf: &Loaf) -> RecordingMailer {
    loaf.get::<EmailSlice>().unwrap().recording().unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_queued_email_is_rendered_escaped_sent_with_its_parts_and_its_secret_dropped() {
    let loaf = app(EmailSlice::fake().seed_dir(fixtures())).await;
    let mail = mailer(&loaf);
    mail.assert_nothing_sent();

    let id = EmailSlice::enqueue(
        &loaf,
        NewEmail::new("Ann <ann@parton.test>", "forgot")
            .data(json!({"firstName": "Ann", "userName": "ann<b>"}))
            .secret(json!({"resetUrl": "https://x.test/r?t=s3cret"})),
    )
    .await
    .unwrap();
    // without Temporal it waits in the queue
    mail.assert_nothing_sent();
    assert!(row(&loaf, id).await.secret_data.is_some());

    assert_eq!(deliver(&loaf, id).await.unwrap(), Delivery::Sent);
    mail.assert_sent_count(1);
    let m = mail.assert_sent(|m| m.to == "Ann <ann@parton.test>");
    assert_eq!(m.email_id, id);
    assert_eq!(m.subject, "Reset your password, Ann");
    assert_eq!(m.from, "Parton <noreply@example.com>");
    // MJML rendered, then every value HTML-escaped
    assert!(m.html.contains("ann&lt;b&gt;"), "{}", m.html);
    assert!(!m.html.contains("ann<b>"));
    assert!(!m.html.contains("<mj-"), "rendered from MJML");
    assert!(m.html.contains("https://x.test/r?t=s3cret"));
    let names: Vec<(&str, bool)> = m
        .attachments
        .iter()
        .map(|a| (a.name.as_str(), a.inline))
        .collect();
    assert_eq!(names, [("logo.png", true), ("terms.txt", false)]);
    let raw = String::from_utf8_lossy(&m.raw);
    assert!(raw.contains("multipart/mixed") && raw.contains("multipart/related"));
    assert!(raw.contains("Content-ID: <logo.png>"), "{raw}");

    // sent: the secret is gone from the row
    let r = row(&loaf, id).await;
    assert!(r.sent && !r.failed && r.sent_at.is_some());
    assert_eq!((r.attempts, r.secret_data), (1, None));

    // a sent email is never sent again
    assert_eq!(deliver(&loaf, id).await.unwrap(), Delivery::Skipped);
    mail.assert_sent_count(1);
    loaf.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn transient_failures_are_retried_and_the_last_attempt_fails_the_email() {
    // a mailer of our own, handed to the slice (clones share the record)
    let mail = RecordingMailer::with_from("App <app@parton.test>");
    let loaf = app(EmailSlice::new()
        .transport(Transport::Recording(mail.clone()))
        .seed_dir(fixtures())
        .max_attempts(3))
    .await;
    let secret = json!({"resetUrl": "https://x.test/r?t=s3cret"});

    // two failures, then it goes out: the secret survives the retries and is
    // dropped once sent
    mail.fail_next(2);
    let id = EmailSlice::enqueue(
        &loaf,
        NewEmail::new("a@parton.test", "forgot").secret(secret.clone()),
    )
    .await
    .unwrap();
    let e = deliver(&loaf, id).await.unwrap_err();
    assert!(!e.permanent, "{e}");
    let r = row(&loaf, id).await;
    assert_eq!((r.attempts, r.sent, r.failed), (1, false, false));
    assert!(r.error.is_some());
    assert_eq!(r.secret_data.as_ref(), Some(&secret), "kept for the retry");
    assert_eq!(
        send_queued(&loaf).await.unwrap(),
        [(id, QueuedOutcome::Sent)]
    );
    let r = row(&loaf, id).await;
    assert!(r.sent && r.error.is_none());
    assert_eq!((r.attempts, r.secret_data), (3, None));
    assert_eq!(mail.attempts(), 3);
    assert_eq!(mail.sent()[0].from, "App <app@parton.test>");

    // every attempt fails: marked failed, secret dropped, nothing sent
    mail.clear();
    mail.fail_next(3);
    let id = EmailSlice::enqueue(
        &loaf,
        NewEmail::new("b@parton.test", "forgot").secret(secret.clone()),
    )
    .await
    .unwrap();
    assert_eq!(
        send_queued(&loaf).await.unwrap(),
        [(id, QueuedOutcome::Failed)]
    );
    let r = row(&loaf, id).await;
    assert!(r.failed && !r.sent);
    assert_eq!((r.attempts, r.secret_data), (3, None));
    assert!(r.error.unwrap().contains("recording mailer"));
    mail.assert_nothing_sent();

    // a permanent refusal (a 5xx) is not retried
    mail.clear();
    mail.reject_next(1);
    let id = EmailSlice::enqueue(
        &loaf,
        NewEmail::new("c@parton.test", "forgot").secret(secret.clone()),
    )
    .await
    .unwrap();
    let e = deliver(&loaf, id).await.unwrap_err();
    assert!(e.permanent);
    assert_eq!(e.kind, Some("Parton.Email.Rejected"));
    // the workflow then marks it failed
    fail(&loaf, id, "rejected".into()).await.unwrap();
    let r = row(&loaf, id).await;
    assert!(r.failed && r.secret_data.is_none());
    assert_eq!(mail.attempts(), 1);
    mail.assert_nothing_sent();
    loaf.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_template_that_does_not_render_fails_at_once_and_drops_the_secret() {
    let loaf = app(EmailSlice::fake()).await;
    let mail = mailer(&loaf);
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
    let id = EmailSlice::enqueue(
        &loaf,
        NewEmail::new("c@parton.test", "broken").secret(json!({"k": "v"})),
    )
    .await
    .unwrap();
    let e = deliver(&loaf, id).await.unwrap_err();
    assert!(
        e.permanent && e.kind == Some("Parton.Email.Invalid"),
        "{e:?}"
    );
    // never handed to the mailer
    assert_eq!(mail.attempts(), 0);
    assert_eq!(
        send_queued(&loaf).await.unwrap(),
        [(id, QueuedOutcome::Failed)]
    );
    let r = row(&loaf, id).await;
    assert!(r.failed && !r.sent);
    assert_eq!(r.secret_data, None);
    assert!(r.error.as_deref().unwrap_or("").contains("MJML"), "{r:?}");
    mail.assert_nothing_sent();
    loaf.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn each_app_has_its_own_record_and_a_plain_slice_has_none() {
    let a = app(EmailSlice::fake().seed_dir(fixtures())).await;
    let b = app(EmailSlice::fake().seed_dir(fixtures())).await;
    let id = EmailSlice::enqueue(
        &a,
        NewEmail::new("a@parton.test", "forgot").data(json!({"resetUrl": "https://x.test"})),
    )
    .await
    .unwrap();
    deliver(&a, id).await.unwrap();
    mailer(&a).assert_sent_count(1);
    mailer(&b).assert_nothing_sent();

    // no transport: nothing is faked, and send_queued refuses
    let plain = app(EmailSlice::new()).await;
    assert!(plain.get::<EmailSlice>().unwrap().recording().is_none());
    assert!(send_queued(&plain).await.is_err());
    for l in [a, b, plain] {
        l.shutdown().await.unwrap();
    }
}
