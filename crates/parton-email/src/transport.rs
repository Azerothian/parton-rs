//! Where a rendered email goes: an SMTP server ([`Transport::Smtp`]) or, in
//! tests, a [`RecordingMailer`] that keeps every message for assertions.
//!
//! The recording mailer is chosen only by an explicit call
//! ([`EmailSlice::fake`](crate::EmailSlice::fake) or
//! [`EmailSlice::transport`](crate::EmailSlice::transport)); nothing reads it
//! from the environment, so a production process cannot end up with one by
//! accident. It never replaces the live MailHog tests: those prove what an
//! SMTP server actually receives.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use lettre::message::Mailbox;
use lettre::Message;
use sandwich::Error;

use crate::entities::email_template_attachment;
use crate::render::Rendered;
use crate::smtp::{SendFailure, SmtpConfig};

/// How the email slice sends.
#[derive(Clone, Debug)]
pub enum Transport {
    /// Over SMTP (lettre). What [`EmailSlice::smtp`](crate::EmailSlice::smtp)
    /// sets.
    Smtp(SmtpConfig),
    /// Recorded in memory, never sent. For tests.
    Recording(RecordingMailer),
}

impl Transport {
    /// The `From` mailbox.
    pub(crate) fn sender(&self) -> Result<Mailbox, Error> {
        match self {
            Transport::Smtp(c) => c.sender(),
            Transport::Recording(r) => r.inner.from.parse().map_err(|e| {
                Error::msg(format!(
                    "the From address `{}` is not valid: {e}",
                    r.inner.from
                ))
            }),
        }
    }
}

/// One attachment of a recorded email.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SentAttachment {
    pub name: String,
    pub content_type: String,
    /// An inline part (`cid:<name>`) rather than a file.
    pub inline: bool,
    pub size: usize,
}

/// An email the [`RecordingMailer`] took, as the SMTP server would have.
#[derive(Debug, Clone)]
pub struct SentEmail {
    /// The queued email's id (`emails.id`).
    pub email_id: i64,
    pub from: String,
    pub to: String,
    pub subject: String,
    /// The rendered HTML body (values HTML-escaped, as sent).
    pub html: String,
    pub attachments: Vec<SentAttachment>,
    /// The whole message as it would go over SMTP (RFC 5322).
    pub raw: Vec<u8>,
}

struct Inner {
    from: String,
    sent: Mutex<Vec<SentEmail>>,
    /// Failures to answer before the next success: `true` is permanent
    /// (like a 5xx), `false` transient (like a 4xx or a dropped connection).
    failures: Mutex<VecDeque<bool>>,
    attempts: Mutex<usize>,
}

/// A mailer that records instead of sending: [`RecordingMailer::sent`] and
/// the `assert_*` helpers check what went out. Clones share one record, so
/// a test keeps a clone and hands the other to
/// [`EmailSlice::transport`](crate::EmailSlice::transport); each test makes
/// its own, so parallel tests never see each other's mail.
///
/// It goes through the same path as SMTP: the message is rendered and built
/// with lettre (a bad recipient fails the same way), secret values are
/// cleared once the email is sent or failed, and
/// [`RecordingMailer::fail_next`] / [`RecordingMailer::reject_next`] drive
/// the retry and failure paths.
#[derive(Clone)]
pub struct RecordingMailer {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for RecordingMailer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecordingMailer")
            .field("from", &self.inner.from)
            .field("sent", &self.lock_sent().len())
            .finish_non_exhaustive()
    }
}

impl Default for RecordingMailer {
    fn default() -> Self {
        Self::new()
    }
}

impl RecordingMailer {
    /// A mailer sending as `Parton <noreply@example.com>`.
    pub fn new() -> Self {
        Self::with_from("Parton <noreply@example.com>")
    }

    /// A mailer sending as `from` (checked when the slice starts a worker,
    /// like [`SmtpConfig`]'s).
    pub fn with_from(from: impl Into<String>) -> Self {
        RecordingMailer {
            inner: Arc::new(Inner {
                from: from.into(),
                sent: Mutex::new(Vec::new()),
                failures: Mutex::new(VecDeque::new()),
                attempts: Mutex::new(0),
            }),
        }
    }

    fn lock_sent(&self) -> std::sync::MutexGuard<'_, Vec<SentEmail>> {
        self.inner.sent.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Answer the next `n` sends with a transient failure (retried).
    pub fn fail_next(&self, n: usize) -> &Self {
        let mut f = self
            .inner
            .failures
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        f.extend(std::iter::repeat_n(false, n));
        self
    }

    /// Answer the next `n` sends with a permanent refusal (like a 5xx: the
    /// email is not retried).
    pub fn reject_next(&self, n: usize) -> &Self {
        let mut f = self
            .inner
            .failures
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        f.extend(std::iter::repeat_n(true, n));
        self
    }

    /// Every email sent so far, in order.
    pub fn sent(&self) -> Vec<SentEmail> {
        self.lock_sent().clone()
    }

    /// The emails sent to `to`.
    pub fn sent_to(&self, to: &str) -> Vec<SentEmail> {
        self.lock_sent()
            .iter()
            .filter(|m| m.to == to)
            .cloned()
            .collect()
    }

    /// How many sends were tried (failures included).
    pub fn attempts(&self) -> usize {
        *self
            .inner
            .attempts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// Forget what was sent (and any failures still queued).
    pub fn clear(&self) {
        self.lock_sent().clear();
        self.inner
            .failures
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        *self
            .inner
            .attempts
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = 0;
    }

    /// Panics unless some sent email matches `f`. Returns the first match.
    #[track_caller]
    pub fn assert_sent(&self, f: impl Fn(&SentEmail) -> bool) -> SentEmail {
        let sent = self.sent();
        match sent.iter().find(|m| f(m)) {
            Some(m) => m.clone(),
            None => panic!(
                "no sent email matches; sent: {:?}",
                sent.iter()
                    .map(|m| (m.to.as_str(), m.subject.as_str()))
                    .collect::<Vec<_>>()
            ),
        }
    }

    /// Panics unless exactly `n` emails were sent.
    #[track_caller]
    pub fn assert_sent_count(&self, n: usize) {
        let got = self.lock_sent().len();
        assert_eq!(got, n, "expected {n} sent email(s), got {got}");
    }

    /// Panics if any email was sent.
    #[track_caller]
    pub fn assert_nothing_sent(&self) {
        let sent = self.sent();
        assert!(
            sent.is_empty(),
            "expected no email, sent: {:?}",
            sent.iter()
                .map(|m| (m.to.as_str(), m.subject.as_str()))
                .collect::<Vec<_>>()
        );
    }

    /// Take `msg` (built by the same code as for SMTP).
    pub(crate) fn record(
        &self,
        email_id: i64,
        msg: &Message,
        to: &str,
        rendered: &Rendered,
        attachments: &[email_template_attachment::Model],
    ) -> Result<(), SendFailure> {
        *self
            .inner
            .attempts
            .lock()
            .unwrap_or_else(|e| e.into_inner()) += 1;
        let failure = self
            .inner
            .failures
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pop_front();
        if let Some(permanent) = failure {
            return Err(SendFailure {
                permanent,
                message: if permanent {
                    "recording mailer: rejected (as asked by the test)".into()
                } else {
                    "recording mailer: failed (as asked by the test)".into()
                },
            });
        }
        let attachments = attachments
            .iter()
            .filter_map(|a| {
                let data = a.data.as_ref()?;
                Some(SentAttachment {
                    name: a.name.clone(),
                    content_type: a.content_type.clone(),
                    inline: a.kind.eq_ignore_ascii_case("inline") || a.kind == "CIDEmbed",
                    size: data.len(),
                })
            })
            .collect();
        self.lock_sent().push(SentEmail {
            email_id,
            from: self.inner.from.clone(),
            to: to.to_string(),
            subject: rendered.subject.clone(),
            html: rendered.html.clone(),
            attachments,
            raw: msg.formatted(),
        });
        Ok(())
    }
}
