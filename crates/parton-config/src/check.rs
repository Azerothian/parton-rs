//! Startup config checks: contributed by any slice or app, run once with the
//! resolved [`AppConfig`], every problem reported together.

use std::fmt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;

use sandwich::config::Env;
use sandwich::{events, Ctx, Error, Event, Loaf, Signal};

use crate::app::{
    AppConfig, Environment, DEBUG_VAR, MIN_SIGNING_KEY_LEN, SIGNING_KEY_VAR, URL_VAR,
};

/// The name built-in problems carry, and the enforcer's label.
pub const NAME: &str = "parton-config";

/// The checks chain: a waterfall of the problems found so far. Contribute
/// with [`check`], not by hand: `check` also installs the enforcer.
pub const CHECKS: Event<Vec<Problem>, CheckArgs> = Event::new("parton-config:checks");

/// Marker crumb: a handler here means this loaf's enforcer is installed.
const ENFORCER: Signal = Signal::new("parton-config:enforcer");
/// Marker crumb: a handler here means this loaf's checks passed.
const ENFORCED: Signal = Signal::new("parton-config:enforced");

/// How bad a [`Problem`] is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Severity {
    /// Unsafe: fails the start in production, a warning elsewhere.
    Refuse,
    /// Worth knowing: always only a warning.
    Warn,
}

/// One thing a check found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Problem {
    /// The slice (or app) whose check found it.
    pub slice: String,
    /// The variable to blame (`PARTON_DEBUG`), or empty when none is.
    pub setting: String,
    /// What is wrong. Never put a secret's value here.
    pub message: String,
    pub severity: Severity,
}

impl fmt::Display for Problem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let level = match self.severity {
            Severity::Refuse => "refuse",
            Severity::Warn => "warn",
        };
        write!(f, "{level}: [{}] ", self.slice)?;
        if !self.setting.is_empty() {
            write!(f, "{}: ", self.setting)?;
        }
        f.write_str(&self.message)
    }
}

/// The args every [`CHECKS`] handler gets.
#[derive(Debug, Clone)]
pub struct CheckArgs {
    /// The resolved app config.
    pub app: Arc<AppConfig>,
}

/// What a check is given: the app config, the jam's environment (read your
/// own variables here, never from `std::env`), and where to report.
pub struct Checks<'a> {
    app: &'a AppConfig,
    env: &'a Env,
    slice: &'a str,
    problems: Vec<Problem>,
}

impl<'a> Checks<'a> {
    /// The resolved app config.
    pub fn app(&self) -> &'a AppConfig {
        self.app
    }

    /// The environment the app runs in.
    pub fn environment(&self) -> Environment {
        self.app.env
    }

    /// Shorthand for `environment().is_production()`.
    pub fn is_production(&self) -> bool {
        self.app.env.is_production()
    }

    /// The jam's environment variables.
    pub fn env(&self) -> &'a Env {
        self.env
    }

    /// The slice (or app) name this check was registered under.
    pub fn slice(&self) -> &'a str {
        self.slice
    }

    /// Report an unsafe setting: fails the start in production, a warning
    /// elsewhere.
    pub fn refuse(&mut self, setting: impl Into<String>, message: impl Into<String>) {
        self.report(Severity::Refuse, setting, message);
    }

    /// Report a warning (never fails the start).
    pub fn warn(&mut self, setting: impl Into<String>, message: impl Into<String>) {
        self.report(Severity::Warn, setting, message);
    }

    /// Report a problem of `severity`.
    pub fn report(
        &mut self,
        severity: Severity,
        setting: impl Into<String>,
        message: impl Into<String>,
    ) {
        self.problems.push(Problem {
            slice: self.slice.to_string(),
            setting: setting.into(),
            message: message.into(),
            severity,
        });
    }
}

/// Every problem the checks found, and the environment they were judged in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    pub environment: Environment,
    /// In the order found: the built-in checks, then [`CHECKS`] in chain
    /// order.
    pub problems: Vec<Problem>,
}

impl Report {
    /// The problems that fail the start: [`Severity::Refuse`] ones, in
    /// production. Empty elsewhere.
    pub fn refusals(&self) -> impl Iterator<Item = &Problem> {
        let prod = self.environment.is_production();
        self.problems
            .iter()
            .filter(move |p| prod && p.severity == Severity::Refuse)
    }

    /// The problems that are only warnings here.
    pub fn warnings(&self) -> impl Iterator<Item = &Problem> {
        let prod = self.environment.is_production();
        self.problems
            .iter()
            .filter(move |p| !(prod && p.severity == Severity::Refuse))
    }

    /// Whether the start must fail.
    pub fn is_refused(&self) -> bool {
        self.refusals().next().is_some()
    }
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let refused = self.refusals().count();
        if refused > 0 {
            write!(
                f,
                "{} refuses to start: {refused} unsafe setting(s)",
                self.environment
            )?;
        } else {
            write!(
                f,
                "config checks in {}: {} problem(s), none refused",
                self.environment,
                self.problems.len()
            )?;
        }
        for p in &self.problems {
            write!(f, "\n  - {p}")?;
        }
        Ok(())
    }
}

/// Contribute a config check for `slice`. Call it from the slice's (or the
/// app's) `LOAD` handler. `f` runs once, at the start of `INITIALIZE` (or
/// when the app calls [`enforce`]), with the resolved [`AppConfig`].
///
/// - The first call on a loaf puts the enforcer at the front of
///   `INITIALIZE` (slices' own `INITIALIZE` handlers are chained after every
///   `LOAD` handler has run), so the checks run before any slice connects,
///   with no app wiring and no crumb to allow.
/// - It reads the [`AppConfig`] now, so a bad `PARTON_*` value fails the
///   calling slice's load.
/// - A panic in `f` never escapes: it becomes a [`Severity::Refuse`]
///   problem, listed with the rest.
pub fn check<F>(loaf: &Loaf, slice: impl Into<String>, f: F) -> Result<(), Error>
where
    F: Fn(&mut Checks<'_>) + Send + Sync + 'static,
{
    AppConfig::of(loaf)?;
    let slice: Arc<str> = Arc::from(slice.into());
    let label = format!("{slice}:config-check");
    let f = Arc::new(f);
    loaf.push(
        CHECKS,
        &label,
        move |cx: Ctx<CheckArgs>, mut problems: Vec<Problem>| {
            let mut c = Checks {
                app: &cx.args.app,
                env: cx.loaf.env(),
                slice: &slice,
                problems: Vec::new(),
            };
            let ran = catch_unwind(AssertUnwindSafe(|| f(&mut c)));
            problems.append(&mut c.problems);
            if ran.is_err() {
                problems.push(Problem {
                    slice: slice.to_string(),
                    setting: String::new(),
                    message: "its config check panicked".into(),
                    severity: Severity::Refuse,
                });
            }
            std::future::ready(Ok(problems))
        },
    )?;
    install_enforcer(loaf)
}

fn install_enforcer(loaf: &Loaf) -> Result<(), Error> {
    if loaf.handler_count(ENFORCER) > 0 {
        return Ok(());
    }
    loaf.push_signal(ENFORCER, NAME, |_cx: Ctx| std::future::ready(Ok(())))?;
    loaf.unshift_signal(events::INITIALIZE, NAME, |cx: Ctx| async move {
        enforce(&cx.loaf).await
    })
}

/// The built-in checks: `PARTON_DEBUG` on in production, a
/// `PARTON_SIGNING_KEY` under [`MIN_SIGNING_KEY_LEN`] bytes, a plain
/// `http://` `PARTON_URL` in production (a warning).
fn builtin(app: &AppConfig) -> Vec<Problem> {
    let mut problems = Vec::new();
    let mut add = |severity, setting: &str, message: String| {
        problems.push(Problem {
            slice: NAME.into(),
            setting: setting.into(),
            message,
            severity,
        })
    };
    if app.debug && app.env.is_production() {
        add(
            Severity::Refuse,
            DEBUG_VAR,
            "debug mode is on in production; it can show internals to users".into(),
        );
    }
    if let Some(key) = &app.signing_key {
        let key = key.expose();
        // surrounding whitespace (a key file's trailing newline) doesn't count
        if key.trim().len() < MIN_SIGNING_KEY_LEN {
            add(
                Severity::Refuse,
                SIGNING_KEY_VAR,
                format!("is shorter than {MIN_SIGNING_KEY_LEN} bytes"),
            );
        }
        if key.trim().len() != key.len() {
            add(
                Severity::Refuse,
                SIGNING_KEY_VAR,
                "has whitespace at either end; another process may read it without".into(),
            );
        }
    }
    if app.env.is_production() && app.url.as_deref().is_some_and(|u| u.starts_with("http://")) {
        add(
            Severity::Warn,
            URL_VAR,
            "is plain http:// in production".into(),
        );
    }
    problems
}

/// Run every check (built-in and contributed) and return what they found,
/// without failing or logging. An error only when the [`AppConfig`] can't be
/// read.
pub async fn report(loaf: &Loaf) -> Result<Report, Error> {
    let app = AppConfig::of(loaf)?;
    let problems = builtin(&app);
    let problems = loaf
        .execute(CHECKS, problems, CheckArgs { app: app.clone() })
        .await?;
    Ok(Report {
        environment: app.env,
        problems,
    })
}

/// Run every check, log the warnings, and fail with every problem listed
/// when one is refused (in production). Once it has passed on a loaf it is a
/// no-op, so the `INITIALIZE` enforcer and an app's own call don't run the
/// checks twice.
///
/// **Apps call it** after `load()` and before `start()`: it is the only way
/// the built-in checks run when no slice contributes one (an app's own
/// checks can be added with [`check`] from a `LOAD` handler, or the app can
/// look at [`report`] itself).
pub async fn enforce(loaf: &Loaf) -> Result<(), Error> {
    if loaf.handler_count(ENFORCED) > 0 {
        return Ok(());
    }
    let report = report(loaf).await?;
    for p in report.warnings() {
        tracing::warn!(target: "parton_config", environment = %report.environment, "{p}");
    }
    if report.is_refused() {
        return Err(Error::msg(report.to_string()));
    }
    loaf.push_signal(ENFORCED, NAME, |_cx: Ctx| std::future::ready(Ok(())))
}
