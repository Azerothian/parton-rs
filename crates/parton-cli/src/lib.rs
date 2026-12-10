//! # parton-cli
//!
//! The TS `cli` module: an app's command line, built with
//! [clap](https://docs.rs/clap) from subcommands the slices contribute.
//!
//! - [`CLI_CONFIGURE`] (waterfall): each slice adds its subcommands to the
//!   [`clap::Command`] and returns it.
//! - [`CLI_RUN`] (`condition` chain, args: the parsed [`ArgMatches`]): each
//!   slice checks `matches.subcommand()` and, if the subcommand is its own,
//!   runs it and returns [`CliOutcome::Exit`]. The chain stops at the first
//!   handled outcome. A handler that doesn't recognise the subcommand returns
//!   the outcome it was given.
//!
//! [`run`] does the whole thing: load the jam, build the command, parse the
//! arguments (before anything connects, so `--help` and usage errors are
//! fast), `initialize` the loaf, dispatch [`CLI_RUN`], and `shutdown`, even
//! when the subcommand failed. `READY` is not emitted: a subcommand that
//! serves (`serve`) calls `loaf.ready()` itself and waits for its signal.
//!
//! `CliSlice` itself adds three introspection subcommands (their names are
//! reserved: a slice that adds `slices`, `events` or `config` makes
//! [`CliSlice::command`] fail), answered by [`run`] after parsing and
//! **before** `initialize`, so they work with no database or server:
//!
//! - `slices [--json]`: the loaded slices in dependency order and every load
//!   failure (slice and error); exit 1 when any slice failed.
//! - `events [EVENT] [--json]`: every event's handlers in call order, or the
//!   one named (exit 1 when it was not built).
//! - `config show [SECTION] [--json]`: every config section, each field's
//!   canonical variable, value (a secret as `***`) and where it came from
//!   (default, a slice's default, a `.env` file, the environment, code),
//!   naming the deprecated alias when that is what set it.
//! - `config check`: every config error (each section's, every other load
//!   failure) and every startup check result (`parton-config`) for the
//!   current `PARTON_ENV`, plus a warning for each deprecated name in use and
//!   each `PARTON_*` variable that no section reads (with the closest known
//!   name); exit 1 on an error or a refusal.
//! - `config example`: a `.env.example` from the sections' field metadata
//!   (doc comments, canonical names, defaults; secrets left empty).
//!
//! The `config` commands see every section the loaded slices declared or
//! read, plus the sections listed with [`CliSlice::section`] (an app lists
//! the sections of its optional slices, so they are documented and known
//! while the slice is off). They never print a secret's value.
//!
//! Any other subcommand still fails with the first load failure.
//!
//! [`main`] wraps [`run`] for `fn main`: it reads `std::env::args_os`,
//! prints clap's help and errors the way clap does, and returns the exit
//! code.
//!
//! ```ignore
//! #[on(CLI_CONFIGURE)]
//! async fn cli(self: Arc<Self>, cmd: Command) -> Result<Command, Error> {
//!     Ok(cmd.subcommand(Command::new("seed").about("Insert demo data")))
//! }
//!
//! #[on(CLI_RUN)]
//! async fn run(self: Arc<Self>, db: Db, m: Arc<ArgMatches>, o: CliOutcome)
//!     -> Result<CliOutcome, Error>
//! {
//!     let Some(("seed", _)) = m.subcommand() else { return Ok(o) };
//!     seed(&db).await?;
//!     Ok(CliOutcome::Exit(0))
//! }
//! ```

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::process::ExitCode;

use clap::{Arg, ArgAction};
use sandwich::config::FromEnv;
use sandwich::{slice, Error, Event, Jam, LoadReport, Loaf};

pub use clap::{self, ArgMatches, Command};

pub mod config;

pub use config::KnownSection;

/// The slice name.
pub const NAME: &str = "cli";

/// Waterfall, before parsing: add your subcommands and return the command.
pub const CLI_CONFIGURE: Event<Command> = Event::new("cli:configure");

/// `condition` chain with the parsed arguments: handle your subcommand and
/// return [`CliOutcome::Exit`], or pass the outcome on.
pub const CLI_RUN: Event<CliOutcome, ArgMatches> = Event::new("cli:run");

/// What [`CLI_RUN`] came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CliOutcome {
    /// No slice handled the subcommand (or none was given).
    Unhandled,
    /// Handled, with this process exit code.
    Exit(u8),
}

impl CliOutcome {
    /// Whether a slice handled it.
    pub fn is_handled(&self) -> bool {
        matches!(self, CliOutcome::Exit(_))
    }
}

/// The slice: it owns the root [`Command`]. Build it with [`CliSlice::new`]
/// (named after the jam) or [`CliSlice::with_command`].
#[derive(Debug, Default)]
pub struct CliSlice {
    command: Option<Command>,
    sections: Vec<KnownSection>,
    example_note: String,
    check_warnings: Vec<String>,
}

#[slice(name = NAME, allow(CLI_CONFIGURE, CLI_RUN))]
impl CliSlice {
    /// A root command named after the jam.
    pub fn new() -> Self {
        Self::default()
    }

    /// Start from `command` (name, version, about, global flags).
    pub fn with_command(command: Command) -> Self {
        CliSlice {
            command: Some(command),
            sections: Vec::new(),
            example_note: String::new(),
            check_warnings: Vec::new(),
        }
    }

    /// List the config section `T` for the `config` commands: `config
    /// example` documents it and `config check` knows its variables even
    /// when no loaded slice declared it (an optional slice that is off).
    pub fn section<T: FromEnv>(mut self) -> Self {
        self.sections.push(KnownSection::of::<T>());
        self
    }

    /// [`CliSlice::section`] for several, in order.
    pub fn sections(mut self, sections: impl IntoIterator<Item = KnownSection>) -> Self {
        self.sections.extend(sections);
        self
    }

    /// Text `config example` puts under its header, as comments (what the
    /// app does with its settings that the sections can't say).
    pub fn example_note(mut self, note: impl Into<String>) -> Self {
        self.example_note = note.into();
        self
    }

    /// A warning `config check` lists with the rest (something the app
    /// decided before the jam existed, such as a `.env` file it ignored).
    pub fn check_warning(mut self, warning: impl Into<String>) -> Self {
        self.check_warnings.push(warning.into());
        self
    }

    /// The program's name as `config example` writes it: the root
    /// command's (from [`CliSlice::with_command`], the binary a user runs),
    /// else the jam's.
    pub fn program<'a>(&'a self, loaf: &'a Loaf) -> &'a str {
        self.command
            .as_ref()
            .map(|c| c.get_name())
            .unwrap_or_else(|| loaf.name())
    }

    /// The sections listed with [`CliSlice::section`].
    pub fn known_sections(&self) -> &[KnownSection] {
        &self.sections
    }

    /// Build the command: the root, then the [`CLI_CONFIGURE`] waterfall.
    pub async fn command(&self, loaf: &Loaf) -> Result<Command, Error> {
        let root = self
            .command
            .clone()
            .unwrap_or_else(|| Command::new(loaf.name().to_string()));
        let command = loaf.execute(CLI_CONFIGURE, root, ()).await?;
        for reserved in [SLICES, EVENTS, config::CONFIG] {
            if command.find_subcommand(reserved).is_some() {
                return Err(Error::msg(format!(
                    "cli: the subcommand `{reserved}` is reserved for parton-cli's introspection"
                )));
            }
        }
        Ok(command
            .subcommand(
                Command::new(SLICES)
                    .about("List the loaded slices and every slice that failed to load")
                    .arg(json_arg()),
            )
            .subcommand(
                Command::new(EVENTS)
                    .about("List the handlers of every event, in order, or of one event")
                    .arg(Arg::new("event").help("Only this event (e.g. `loaf:init`)"))
                    .arg(json_arg()),
            )
            .subcommand(config::command()))
    }
}

/// The introspection subcommands, answered by [`run`] before `initialize`.
const SLICES: &str = "slices";
const EVENTS: &str = "events";

pub(crate) fn json_arg() -> Arg {
    Arg::new("json")
        .long("json")
        .action(ArgAction::SetTrue)
        .help("Print JSON")
}

/// The `slices` output and exit code: the loaded slices in dependency order,
/// then each failure (exit 1 when there is one).
pub fn render_slices(loaf: &Loaf, report: &LoadReport, json: bool) -> (String, u8) {
    let slices = loaf.sorted_slice_names();
    let code = u8::from(!report.failures.is_empty());
    if json {
        let failures: Vec<_> = report
            .failures
            .iter()
            .map(|f| serde_json::json!({ "slice": f.slice, "error": f.error.to_string() }))
            .collect();
        let out = serde_json::json!({ "slices": slices, "failures": failures });
        return (out.to_string(), code);
    }
    let mut out = slices.join("\n");
    for f in &report.failures {
        if !out.is_empty() {
            out.push('\n');
        }
        out.push_str(&format!("FAILED {}: {}", f.slice, f.error));
    }
    (out, code)
}

/// The `events` output and exit code: every built event's handlers in call
/// order, or `event`'s (exit 1 when it was not built).
pub fn render_events(loaf: &Loaf, event: Option<&str>, json: bool) -> (String, u8) {
    let crumbs = match event {
        Some(name) => match loaf.crumb_by_name(name) {
            Some(handlers) => BTreeMap::from([(name.to_string(), handlers)]),
            None => return (format!("no such event: {name}"), 1),
        },
        None => loaf
            .crumbs()
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect(),
    };
    if json {
        return (serde_json::json!({ "events": crumbs }).to_string(), 0);
    }
    let out = crumbs
        .iter()
        .map(|(k, v)| format!("{k}: {}", v.join(" -> ")))
        .collect::<Vec<_>>()
        .join("\n");
    (out, 0)
}

/// Run the [`CLI_RUN`] chain on parsed arguments.
pub async fn dispatch(loaf: &Loaf, matches: ArgMatches) -> Result<CliOutcome, Error> {
    loaf.condition(
        CLI_RUN,
        CliOutcome::is_handled,
        CliOutcome::Unhandled,
        matches,
    )
    .await
}

/// Load `jam` (it must contain a [`CliSlice`]), build the command, parse
/// `args` (the first is the program name), then `initialize`, dispatch
/// [`CLI_RUN`] and `shutdown`.
///
/// A slice that fails to load is an error: a command line missing a slice's
/// subcommands would mislead. A parse error, `--help` included, is an
/// `Error` wrapping the [`clap::Error`] (see [`clap_error`]), returned
/// before `initialize`.
pub async fn run<I, T>(jam: Jam, args: I) -> Result<CliOutcome, Error>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    let (loaf, report) = jam.load().await.map_err(Error::handler)?;
    let load_error = report.failures.first().map(|f| {
        Error::msg(format!(
            "cli: slice `{}` failed to load: {}",
            f.slice, f.error
        ))
    });
    let Some(cli) = loaf.get::<CliSlice>() else {
        return Err(load_error.unwrap_or_else(|| Error::missing(NAME)));
    };
    let command = cli.command(&loaf).await?;
    let matches = command.try_get_matches_from(args).map_err(Error::handler)?;

    // Introspection answers before `initialize`: nothing connects.
    if let Some((name @ (SLICES | EVENTS), sub)) = matches.subcommand() {
        let json = sub.get_flag("json");
        let (out, code) = if name == SLICES {
            render_slices(&loaf, &report, json)
        } else {
            render_events(
                &loaf,
                sub.get_one::<String>("event").map(String::as_str),
                json,
            )
        };
        match code {
            0 => println!("{out}"),
            _ => eprintln!("{out}"),
        }
        return Ok(CliOutcome::Exit(code));
    }
    if let Some((config::CONFIG, sub)) = matches.subcommand() {
        let known = cli.known_sections();
        let (out, code) = match sub.subcommand() {
            Some(("show", m)) => config::render_show(
                &loaf,
                known,
                m.get_one::<String>("section").map(String::as_str),
                m.get_flag("json"),
            ),
            Some(("check", _)) => {
                config::render_check(&loaf, &report, known, &cli.check_warnings).await
            }
            _ => (
                config::render_example(cli.program(&loaf), &loaf, known, &cli.example_note),
                0,
            ),
        };
        match code {
            0 => println!("{out}"),
            _ => eprintln!("{out}"),
        }
        return Ok(CliOutcome::Exit(code));
    }
    if let Some(e) = load_error {
        return Err(e);
    }

    loaf.initialize().await?;
    let outcome = dispatch(&loaf, matches).await;
    let shutdown = loaf.shutdown().await;
    let outcome = outcome?;
    shutdown?;
    Ok(outcome)
}

/// The [`clap::Error`] inside an error from [`run`], if it is one (to print
/// help or usage: `e.print()`, `e.exit_code()`).
pub fn clap_error(e: &Error) -> Option<&clap::Error> {
    e.source_error()?.downcast_ref::<clap::Error>()
}

/// [`run`] with `std::env::args_os`, for `fn main`: help goes to stdout
/// with exit code 0, usage errors to stderr with clap's code (2), an
/// unhandled or missing subcommand prints the help with code 2, and any
/// other error is printed with code 1.
pub async fn main(jam: Jam) -> ExitCode {
    match run(jam, std::env::args_os()).await {
        Ok(CliOutcome::Exit(code)) => ExitCode::from(code),
        Ok(CliOutcome::Unhandled) => {
            eprintln!("no command given; see --help");
            ExitCode::from(2)
        }
        Err(e) => match clap_error(&e) {
            Some(ce) => {
                let _ = ce.print();
                ExitCode::from(u8::try_from(ce.exit_code()).unwrap_or(1))
            }
            None => {
                eprintln!("error: {e}");
                ExitCode::FAILURE
            }
        },
    }
}
