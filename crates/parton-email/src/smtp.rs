//! SMTP with lettre: the configuration and building a message.

use std::time::Duration;

use lettre::message::header::ContentType;
use lettre::message::{Attachment, Mailbox, MultiPart, SinglePart};
use lettre::transport::smtp::authentication::Credentials;
use lettre::{AsyncSmtpTransport, AsyncTransport, Message, Tokio1Executor};
use sandwich::Error;

use crate::entities::email_template_attachment;
use crate::render::Rendered;

/// How the connection is secured.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SmtpSecurity {
    /// Plain SMTP (a local relay, MailHog). Never across a network you
    /// don't control.
    None,
    /// `STARTTLS` (port 587 by default). The default.
    #[default]
    StartTls,
    /// TLS from the start (port 465 by default).
    Tls,
}

/// Where and as whom to send.
#[derive(Clone)]
pub struct SmtpConfig {
    pub host: String,
    /// Default: 25 (`None`), 587 (`StartTls`), 465 (`Tls`).
    pub port: Option<u16>,
    pub security: SmtpSecurity,
    pub username: Option<String>,
    pub password: Option<String>,
    /// The `From` mailbox (`App <noreply@example.com>`).
    pub from: String,
    /// Per-command timeout (default 30 s).
    pub timeout: Duration,
}

impl std::fmt::Debug for SmtpConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SmtpConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("security", &self.security)
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "***"))
            .field("from", &self.from)
            .finish()
    }
}

impl SmtpConfig {
    /// `host`, `STARTTLS`, no credentials.
    pub fn new(host: impl Into<String>, from: impl Into<String>) -> Self {
        SmtpConfig {
            host: host.into(),
            port: None,
            security: SmtpSecurity::StartTls,
            username: None,
            password: None,
            from: from.into(),
            timeout: Duration::from_secs(30),
        }
    }

    pub fn port(mut self, port: u16) -> Self {
        self.port = Some(port);
        self
    }

    pub fn security(mut self, s: SmtpSecurity) -> Self {
        self.security = s;
        self
    }

    pub fn credentials(mut self, user: impl Into<String>, password: impl Into<String>) -> Self {
        self.username = Some(user.into());
        self.password = Some(password.into());
        self
    }

    /// `SMTP_HOST` and `EMAIL_FROM` (required), `SMTP_PORT`,
    /// `SMTP_SECURITY` (`none`, `starttls` (default), `tls`),
    /// `SMTP_USERNAME`, `SMTP_PASSWORD`.
    pub fn from_env() -> Result<Self, Error> {
        let var = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        let host = var("SMTP_HOST").ok_or_else(|| Error::msg("SMTP_HOST is not set"))?;
        let from = var("EMAIL_FROM").ok_or_else(|| Error::msg("EMAIL_FROM is not set"))?;
        let mut c = SmtpConfig::new(host, from);
        if let Some(p) = var("SMTP_PORT") {
            c.port = Some(
                p.parse()
                    .map_err(|_| Error::msg(format!("SMTP_PORT is not a port: {p}")))?,
            );
        }
        c.security = match var("SMTP_SECURITY").as_deref() {
            None | Some("starttls") => SmtpSecurity::StartTls,
            Some("tls") => SmtpSecurity::Tls,
            Some("none") => SmtpSecurity::None,
            Some(other) => {
                return Err(Error::msg(format!(
                    "SMTP_SECURITY must be none, starttls or tls, not {other}"
                )))
            }
        };
        c.username = var("SMTP_USERNAME");
        c.password = var("SMTP_PASSWORD");
        c.sender()?;
        Ok(c)
    }

    pub(crate) fn sender(&self) -> Result<Mailbox, Error> {
        self.from.parse().map_err(|e| {
            Error::msg(format!(
                "the From address `{}` is not valid: {e}",
                self.from
            ))
        })
    }

    pub(crate) fn transport(&self) -> Result<AsyncSmtpTransport<Tokio1Executor>, Error> {
        let mut b = match self.security {
            SmtpSecurity::None => {
                AsyncSmtpTransport::<Tokio1Executor>::builder_dangerous(&self.host)
            }
            SmtpSecurity::StartTls => {
                AsyncSmtpTransport::<Tokio1Executor>::starttls_relay(&self.host)
                    .map_err(|e| Error::msg(format!("SMTP: {e}")))?
            }
            SmtpSecurity::Tls => AsyncSmtpTransport::<Tokio1Executor>::relay(&self.host)
                .map_err(|e| Error::msg(format!("SMTP: {e}")))?,
        };
        if let Some(p) = self.port {
            b = b.port(p);
        }
        if let (Some(u), Some(p)) = (&self.username, &self.password) {
            b = b.credentials(Credentials::new(u.clone(), p.clone()));
        }
        Ok(b.timeout(Some(self.timeout)).build())
    }
}

/// Why a send failed: `permanent` failures are not retried.
#[derive(Debug)]
pub(crate) struct SendFailure {
    pub permanent: bool,
    pub message: String,
}

/// Build the message: HTML body, inline parts (`cid:<name>`) and
/// attachments.
pub(crate) fn message(
    from: Mailbox,
    to: &str,
    rendered: &Rendered,
    attachments: &[email_template_attachment::Model],
) -> Result<Message, SendFailure> {
    let to: Mailbox = to.parse().map_err(|e| SendFailure {
        permanent: true,
        message: format!("the recipient is not a valid address: {e}"),
    })?;
    let builder = Message::builder()
        .from(from)
        .to(to)
        .subject(rendered.subject.clone());
    let html = SinglePart::html(rendered.html.clone());
    let part = |a: &email_template_attachment::Model| -> Option<(bool, SinglePart)> {
        let data = a.data.clone()?;
        let ct = ContentType::parse(&a.content_type)
            .unwrap_or_else(|_| ContentType::parse("application/octet-stream").expect("valid"));
        let inline = a.kind.eq_ignore_ascii_case("inline") || a.kind == "CIDEmbed";
        let p = if inline {
            Attachment::new_inline(a.name.clone()).body(data, ct)
        } else {
            Attachment::new(a.name.clone()).body(data, ct)
        };
        Some((inline, p))
    };
    let parts: Vec<(bool, SinglePart)> = attachments
        .iter()
        .filter_map(|a| {
            let p = part(a);
            if p.is_none() {
                tracing::warn!(attachment = %a.name, "email: an attachment has no data; left out");
            }
            p
        })
        .collect();
    let result = if parts.is_empty() {
        builder.singlepart(html)
    } else {
        let mut related = MultiPart::related().singlepart(html);
        let mut files = Vec::new();
        for (inline, p) in parts {
            if inline {
                related = related.singlepart(p);
            } else {
                files.push(p);
            }
        }
        let mut mixed = MultiPart::mixed().multipart(related);
        for f in files {
            mixed = mixed.singlepart(f);
        }
        builder.multipart(mixed)
    };
    result.map_err(|e| SendFailure {
        permanent: true,
        message: format!("the message could not be built: {e}"),
    })
}

/// Send `msg`; a permanent SMTP refusal (5xx) is not retried.
pub(crate) async fn send(
    transport: &AsyncSmtpTransport<Tokio1Executor>,
    msg: Message,
) -> Result<(), SendFailure> {
    transport
        .send(msg)
        .await
        .map(|_| ())
        .map_err(|e| SendFailure {
            permanent: e.is_permanent(),
            message: format!("SMTP: {e}"),
        })
}
