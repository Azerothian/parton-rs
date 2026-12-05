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
