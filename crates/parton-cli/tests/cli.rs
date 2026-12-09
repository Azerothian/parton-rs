//! `CliSlice` with a fake `greet` subcommand.

use std::sync::{Arc, Mutex};

use clap::{Arg, ArgMatches, Command};
use parton_cli::{clap_error, dispatch, run, CliOutcome, CliSlice, CLI_CONFIGURE, CLI_RUN};
use sandwich::{events, slice, Error, Jam};

/// Adds `greet --name <NAME>` and records what happened.
#[derive(Default)]
struct Greeter {
    log: Mutex<Vec<String>>,
}

#[slice(name = "greeter", depends(CliSlice))]
impl Greeter {
    #[on(CLI_CONFIGURE)]
    async fn configure(self: Arc<Self>, cmd: Command) -> Result<Command, Error> {
        Ok(cmd.subcommand(
            Command::new("greet")
                .about("Say hello")
                .arg(Arg::new("name").long("name").required(true)),
        ))
    }

    #[on(CLI_RUN)]
    async fn run(self: Arc<Self>, m: Arc<ArgMatches>, o: CliOutcome) -> Result<CliOutcome, Error> {
        let Some(("greet", sub)) = m.subcommand() else {
            return Ok(o);
        };
        let name = sub.get_one::<String>("name").unwrap();
        if name == "nobody" {
            return Err(Error::msg("no one to greet"));
        }
        self.log.lock().unwrap().push(format!("hello {name}"));
        Ok(CliOutcome::Exit(0))
    }

    #[on(events::INITIALIZE)]
    async fn init(self: Arc<Self>) -> Result<(), Error> {
        self.log.lock().unwrap().push("init".into());
        Ok(())
    }

    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>) -> Result<(), Error> {
        self.log.lock().unwrap().push("shutdown".into());
        Ok(())
    }
}

/// Handles `version`; after the greeter in the chain, never reached for
/// `greet` (the chain stops at the first handled outcome).
#[derive(Default)]
struct Other {
    calls: Mutex<u32>,
}

#[slice(name = "other", depends(Greeter))]
impl Other {
    #[on(CLI_CONFIGURE)]
    async fn configure(self: Arc<Self>, cmd: Command) -> Result<Command, Error> {
        Ok(cmd.subcommand(Command::new("other")))
    }

    #[on(CLI_RUN)]
    async fn run(self: Arc<Self>, m: Arc<ArgMatches>, o: CliOutcome) -> Result<CliOutcome, Error> {
        *self.calls.lock().unwrap() += 1;
        Ok(match m.subcommand_name() {
            Some("other") => CliOutcome::Exit(3),
            _ => o,
        })
    }
}

fn jam(greeter: &Arc<Greeter>, other: &Arc<Other>) -> Jam {
    Jam::new("app")
        .slice(CliSlice::new())
        .slice_arc(greeter.clone())
        .slice_arc(other.clone())
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_the_subcommand_of_the_slice_that_added_it() {
    let (g, o) = (Arc::new(Greeter::default()), Arc::new(Other::default()));
    let out = run(jam(&g, &o), ["app", "greet", "--name", "Ziggy"])
        .await
        .unwrap();
    assert_eq!(out, CliOutcome::Exit(0));
    assert_eq!(*g.log.lock().unwrap(), ["init", "hello Ziggy", "shutdown"]);
    assert_eq!(*o.calls.lock().unwrap(), 0, "the chain stopped at greet");

    let (g, o) = (Arc::new(Greeter::default()), Arc::new(Other::default()));
    assert_eq!(
        run(jam(&g, &o), ["app", "other"]).await.unwrap(),
        CliOutcome::Exit(3)
    );
    assert_eq!(*o.calls.lock().unwrap(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn no_subcommand_is_unhandled() {
    let (g, o) = (Arc::new(Greeter::default()), Arc::new(Other::default()));
    assert_eq!(
        run(jam(&g, &o), ["app"]).await.unwrap(),
        CliOutcome::Unhandled
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn parse_errors_and_help_come_back_before_initialize() {
    let (g, o) = (Arc::new(Greeter::default()), Arc::new(Other::default()));
    let e = run(jam(&g, &o), ["app", "greet"]).await.unwrap_err();
    let ce = clap_error(&e).expect("a clap error");
    assert_eq!(ce.kind(), clap::error::ErrorKind::MissingRequiredArgument);

    let e = run(jam(&g, &o), ["app", "--help"]).await.unwrap_err();
    let ce = clap_error(&e).expect("a clap error");
    assert_eq!(ce.kind(), clap::error::ErrorKind::DisplayHelp);
    let help = ce.render().to_string();
    assert!(
        help.contains("greet") && help.contains("Say hello"),
        "{help}"
    );

    let e = run(jam(&g, &o), ["app", "nope"]).await.unwrap_err();
    assert!(clap_error(&e).is_some());
    assert!(g.log.lock().unwrap().is_empty(), "never initialized");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failing_subcommand_still_shuts_down() {
    let (g, o) = (Arc::new(Greeter::default()), Arc::new(Other::default()));
    let e = run(jam(&g, &o), ["app", "greet", "--name", "nobody"])
        .await
        .unwrap_err();
    assert!(e.to_string().contains("greeter"), "{e}");
    assert_eq!(*g.log.lock().unwrap(), ["init", "shutdown"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn root_command_and_dispatch_by_hand() {
    let (loaf, _) = Jam::new("app")
        .slice(CliSlice::with_command(
            Command::new("tool").version("1.2.3"),
        ))
        .slice(Greeter::default())
        .load()
        .await
        .unwrap();
    let cli = loaf.get::<CliSlice>().unwrap();
    let cmd = cli.command(&loaf).await.unwrap();
    assert_eq!(cmd.get_name(), "tool");
    let m = cmd
        .try_get_matches_from(["tool", "greet", "--name", "x"])
        .unwrap();
    assert_eq!(dispatch(&loaf, m).await.unwrap(), CliOutcome::Exit(0));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slice_that_fails_to_load_is_an_error() {
    // the greeter needs CliSlice
    let e = run(Jam::new("app").slice(Greeter::default()), ["app"])
        .await
        .unwrap_err();
    assert!(e.to_string().contains("greeter"), "{e}");
}

// ----- introspection: `slices` and `events` ---------------------------------

use parton_cli::{render_events, render_slices};

/// Its INITIALIZE fails and records the call: introspection must not run it.
#[derive(Default)]
struct Base {
    inits: Mutex<u32>,
}

#[slice(name = "base", depends(CliSlice))]
impl Base {
    #[on(events::INITIALIZE)]
    async fn init(self: Arc<Self>) -> Result<(), Error> {
        *self.inits.lock().unwrap() += 1;
        Err(Error::msg("base must not initialize"))
    }
}

#[derive(Default)]
struct Top;

#[slice(name = "top", depends(Base))]
impl Top {
    #[on(events::INITIALIZE)]
    async fn init(self: Arc<Self>) -> Result<(), Error> {
        Ok(())
    }
}

/// Never added to a jam: whatever depends on it fails to load.
#[derive(Default)]
struct Absent;

#[slice(name = "absent")]
impl Absent {}

#[derive(Default)]
struct Broken;

#[slice(name = "broken", depends(Absent))]
impl Broken {}

/// Adds a reserved subcommand name.
#[derive(Default)]
struct Greedy;

#[slice(name = "greedy", depends(CliSlice))]
impl Greedy {
    #[on(CLI_CONFIGURE)]
    async fn configure(self: Arc<Self>, cmd: Command) -> Result<Command, Error> {
        Ok(cmd.subcommand(Command::new("events")))
    }
}

fn introspect_jam(base: &Arc<Base>, with_broken: bool) -> Jam {
    let jam = Jam::new("app")
        // `top` first: the dependency order is not the input order
        .slice(Top)
        .slice(CliSlice::new())
        .slice_arc(base.clone());
    if with_broken {
        jam.slice(Broken)
    } else {
        jam
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn slices_lists_loaded_slices_and_failures_without_initializing() {
    let base = Arc::new(Base::default());
    let (loaf, report) = introspect_jam(&base, true).load().await.unwrap();

    let (text, code) = render_slices(&loaf, &report, false);
    assert_eq!(code, 1);
    assert!(text.contains("FAILED broken"), "{text}");

    let (json, code) = render_slices(&loaf, &report, true);
    assert_eq!(code, 1);
    let v: serde_json::Value = serde_json::from_str(&json).unwrap();
    let names: Vec<&str> = v["slices"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s.as_str().unwrap())
        .collect();
    let pos = |n| names.iter().position(|s| *s == n).unwrap();
    assert!(
        pos("cli") < pos("base") && pos("base") < pos("top"),
        "{names:?}"
    );
    assert!(!names.contains(&"broken"));
    assert_eq!(v["failures"][0]["slice"], "broken");
    assert!(!v["failures"][0]["error"].as_str().unwrap().is_empty());

    // through `run`: exit 1 with a failure, 0 without; never initialized
    let base = Arc::new(Base::default());
    for (broken, json, code) in [(true, false, 1), (true, true, 1), (false, false, 0)] {
        let args: Vec<&str> = ["app", "slices"]
            .into_iter()
            .chain(json.then_some("--json"))
            .collect();
        let out = run(introspect_jam(&base, broken), args).await.unwrap();
        assert_eq!(out, CliOutcome::Exit(code));
    }
    assert_eq!(*base.inits.lock().unwrap(), 0, "INITIALIZE never ran");
}

#[tokio::test(flavor = "multi_thread")]
async fn events_prints_the_handler_order_of_the_loaf() {
    let base = Arc::new(Base::default());
    let (loaf, report) = introspect_jam(&base, true).load().await.unwrap();
    assert!(!report.failures.is_empty());

    let (json, code) = render_events(&loaf, None, true);
    assert_eq!(code, 0);
    let v: serde_json::Value = serde_json::from_str(&json).unwrap();
    let all = loaf.crumbs();
    assert_eq!(v["events"].as_object().unwrap().len(), all.len());
    for (key, handlers) in &all {
        let got: Vec<String> = serde_json::from_value(v["events"][*key].clone()).unwrap();
        assert_eq!(&got, handlers, "{key}");
    }
    let init = loaf.crumb(events::INITIALIZE).unwrap();
    assert_eq!(init, ["base", "top"]);

    let (json, code) = render_events(&loaf, Some("loaf:init"), true);
    assert_eq!(code, 0);
    let v: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(v["events"].as_object().unwrap().len(), 1);
    let (text, _) = render_events(&loaf, Some("loaf:init"), false);
    assert_eq!(text, "loaf:init: base -> top");

    let (_, code) = render_events(&loaf, Some("nope"), false);
    assert_eq!(code, 1);

    // through `run` (the failing slice does not stop it); never initialized
    let base = Arc::new(Base::default());
    for args in [
        vec!["app", "events"],
        vec!["app", "events", "--json"],
        vec!["app", "events", "loaf:init"],
    ] {
        let out = run(introspect_jam(&base, true), args).await.unwrap();
        assert_eq!(out, CliOutcome::Exit(0));
    }
    let out = run(introspect_jam(&base, false), ["app", "events", "nope"])
        .await
        .unwrap();
    assert_eq!(out, CliOutcome::Exit(1));
    assert_eq!(*base.inits.lock().unwrap(), 0, "INITIALIZE never ran");
}

#[tokio::test(flavor = "multi_thread")]
async fn other_commands_still_fail_on_a_load_failure() {
    let (g, o) = (Arc::new(Greeter::default()), Arc::new(Other::default()));
    let e = run(
        jam(&g, &o).slice(Broken),
        ["app", "greet", "--name", "Ziggy"],
    )
    .await
    .unwrap_err();
    assert!(e.to_string().contains("broken"), "{e}");
    assert!(g.log.lock().unwrap().is_empty(), "never initialized");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slice_may_not_add_a_reserved_subcommand() {
    let e = run(
        Jam::new("app").slice(CliSlice::new()).slice(Greedy),
        ["app", "events"],
    )
    .await
    .unwrap_err();
    assert!(e.to_string().contains("reserved"), "{e}");
}
