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
async fn config_example_names_the_program_a_user_runs() {
    // the root command's name (the binary), not the jam's
    let (loaf, _) = Jam::new("app")
        .slice(CliSlice::with_command(Command::new("app-server")))
        .load()
        .await
        .unwrap();
    let cli = loaf.get::<CliSlice>().unwrap();
    assert_eq!(cli.program(&loaf), "app-server");
    // without one, the jam's
    let (bare, _) = Jam::new("app").slice(CliSlice::new()).load().await.unwrap();
    let cli = bare.get::<CliSlice>().unwrap();
    assert_eq!(cli.program(&bare), "app");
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

// ----- introspection: `config` ----------------------------------------------

use parton_cli::config::{render_check, render_example, render_show};
use parton_cli::KnownSection;
use sandwich::{Secret, Section};

/// A loaded slice's section: a default, an alias, a secret, a required one.
#[derive(Debug, Clone, Section)]
#[section(name = "shop")]
struct ShopConfig {
    /// The port the shop listens on.
    #[env("PARTON_SHOP_PORT", default = 8080, alias = "SHOP_PORT")]
    port: u16,
    /// The payment provider's token.
    #[env("PARTON_SHOP_TOKEN")]
    token: Option<Secret<String>>,
    /// The shop's name.
    #[env("PARTON_SHOP_NAME")]
    name: String,
}

/// An optional slice's section, only listed on the CLI slice.
#[derive(Debug, Clone, Section)]
#[section(name = "files")]
struct FilesConfig {
    /// Where files go.
    #[env("PARTON_FILES_BUCKET", alias = "FILES_BUCKET")]
    bucket: String,
    /// The store's key.
    #[env("PARTON_FILES_KEY", default = "dev-key")]
    key: Secret<String>,
}

/// Declares `ShopConfig`; its INITIALIZE must never run for `config`.
#[derive(Default)]
struct Shop {
    inits: Mutex<u32>,
}

#[slice(name = "shop", depends(CliSlice), sections(ShopConfig))]
impl Shop {
    #[on(events::INITIALIZE)]
    async fn init(self: Arc<Self>) -> Result<(), Error> {
        *self.inits.lock().unwrap() += 1;
        Ok(())
    }
}

/// An isolated jam (the process environment never leaks in) with the shop
/// loaded and the files section listed.
fn config_jam(shop: &Arc<Shop>, vars: &[(&str, &str)]) -> Jam {
    Jam::new("app")
        .isolated_env()
        .with_envs(vars.iter().copied())
        .slice(CliSlice::new().section::<FilesConfig>())
        .slice_arc(shop.clone())
}

async fn loaded(jam: Jam) -> (sandwich::Loaf, sandwich::LoadReport, Vec<KnownSection>) {
    let (loaf, report) = jam.load().await.unwrap();
    let known = loaf.get::<CliSlice>().unwrap().known_sections().to_vec();
    (loaf, report, known)
}

const SECRET: &str = "hunter2-hunter2";

#[tokio::test(flavor = "multi_thread")]
async fn config_show_lists_values_and_sources_and_never_a_secret() {
    let shop = Arc::new(Shop::default());
    let vars = [
        ("PARTON_ENV", "testing"),
        ("SHOP_PORT", "9000"),
        ("PARTON_SHOP_TOKEN", SECRET),
        ("PARTON_SHOP_NAME", "Ziggy's"),
        ("PARTON_FILES_KEY", SECRET),
        ("FILES_BUCKET", "bucket-1"),
    ];
    let (loaf, _report, known) = loaded(config_jam(&shop, &vars)).await;

    let (out, code) = render_show(&loaf, &known, None, false);
    assert_eq!(code, 0);
    assert!(out.contains("[shop] (declared by shop)"), "{out}");
    assert!(
        out.contains("PARTON_SHOP_PORT = 9000  # with_env `SHOP_PORT`: `SHOP_PORT` is deprecated"),
        "{out}"
    );
    assert!(out.contains("PARTON_SHOP_TOKEN = ***"), "{out}");
    assert!(out.contains("PARTON_SHOP_NAME = Ziggy's"), "{out}");
    // a listed section no loaded slice declared
    assert!(out.contains("[files] (not loaded)"), "{out}");
    assert!(
        out.contains("PARTON_FILES_BUCKET = bucket-1  # with_env `FILES_BUCKET`"),
        "{out}"
    );
    assert!(out.contains("PARTON_FILES_KEY = ***"), "{out}");
    assert!(!out.contains(SECRET), "a secret was printed: {out}");

    let (json, code) = render_show(&loaf, &known, Some("SHOP"), true);
    assert_eq!(code, 0);
    assert!(!json.contains(SECRET));
    let v: serde_json::Value = serde_json::from_str(&json).unwrap();
    let sections = v["sections"].as_array().unwrap();
    assert_eq!(sections.len(), 1, "{json}");
    let port = &sections[0]["fields"][0];
    assert_eq!(port["variable"], "PARTON_SHOP_PORT");
    assert_eq!(port["value"], "9000");
    assert_eq!(port["alias_in_use"], "SHOP_PORT");
    assert_eq!(sections[0]["fields"][1]["value"], "***");

    let (out, code) = render_show(&loaf, &known, Some("nope"), false);
    assert_eq!((out.as_str(), code), ("no such config section: nope", 1));

    // through `run`: answered before INITIALIZE
    let out = run(config_jam(&shop, &vars), ["app", "config", "show"]).await;
    assert_eq!(out.unwrap(), CliOutcome::Exit(0));
    assert_eq!(*shop.inits.lock().unwrap(), 0, "never initialized");
}

#[tokio::test(flavor = "multi_thread")]
async fn config_check_lists_errors_refusals_and_warnings_together() {
    let shop = Arc::new(Shop::default());
    // production (PARTON_ENV unset), debug on, a short signing key, the shop
    // name missing, an old name and a typo
    let vars = [
        ("PARTON_DEBUG", "true"),
        ("PARTON_SIGNING_KEY", SECRET),
        ("SHOP_PORT", "9000"),
        ("PARTON_SHOP_PROT", "1"),
        ("PARTON_FILES_BUCKET", "b"),
        ("PARTON_NOTHING_LIKE_IT", "1"),
    ];
    let (loaf, report, known) = loaded(config_jam(&shop, &vars)).await;
    let (out, code) = render_check(&loaf, &report, &known, &[]).await;
    assert_eq!(code, 1, "{out}");
    assert!(!out.contains(SECRET), "a secret was printed: {out}");
    for want in [
        "error: config section `shop`: `PARTON_SHOP_NAME` is required but not set",
        "refuse: [parton-config] PARTON_DEBUG:",
        "refuse: [parton-config] PARTON_SIGNING_KEY: is shorter than 32 bytes",
        "warn: `SHOP_PORT` is a deprecated name; use `PARTON_SHOP_PORT`",
        "warn: `PARTON_SHOP_PROT` is set but no config section reads it (did you mean `PARTON_SHOP_PORT`?)",
        "warn: `PARTON_NOTHING_LIKE_IT` is set but no config section reads it\n",
        "PARTON_ENV=production: 1 error(s), 2 refusal(s), 3 warning(s)",
    ] {
        assert!(out.contains(want), "missing {want:?} in:\n{out}");
    }
    // a listed section's variable and the app config's are known
    assert!(!out.contains("`PARTON_FILES_BUCKET` is set"), "{out}");
    assert!(!out.contains("`PARTON_DEBUG` is set"), "{out}");
    assert!(!out.contains("`PARTON_SIGNING_KEY` is set"), "{out}");

    // elsewhere a refusal is only a warning; no error: exit 0
    let vars = [
        ("PARTON_ENV", "local"),
        ("PARTON_DEBUG", "true"),
        ("PARTON_SHOP_NAME", "x"),
    ];
    let (loaf, report, known) = loaded(config_jam(&shop, &vars)).await;
    let (out, code) = render_check(&loaf, &report, &known, &[]).await;
    assert_eq!(code, 0, "{out}");
    assert!(
        out.contains("PARTON_ENV=local: 0 error(s), 0 refusal(s), 0 warning(s)"),
        "{out}"
    );

    // through `run`, with a slice that failed to load: exit 1, no INITIALIZE
    let out = run(
        config_jam(
            &shop,
            &[("PARTON_ENV", "testing"), ("PARTON_SHOP_NAME", "x")],
        )
        .slice(Broken),
        ["app", "config", "check"],
    )
    .await;
    assert_eq!(out.unwrap(), CliOutcome::Exit(1));
    let (loaf, report) = config_jam(
        &shop,
        &[("PARTON_ENV", "testing"), ("PARTON_SHOP_NAME", "x")],
    )
    .slice(Broken)
    .load()
    .await
    .unwrap();
    let (out, _) = render_check(&loaf, &report, &[], &[]).await;
    assert!(
        out.contains("error: slice `broken` failed to load"),
        "{out}"
    );
    assert_eq!(*shop.inits.lock().unwrap(), 0, "never initialized");
}

#[tokio::test(flavor = "multi_thread")]
async fn config_example_documents_every_section_from_metadata_only() {
    let shop = Arc::new(Shop::default());
    let (loaf, _, known) = loaded(config_jam(&shop, &[])).await;
    let example = render_example("app", &loaf, &known, "");
    // the listed sections first, then the registry's
    let files = example.find("# ---- files ----").expect(&example);
    let shop_at = example.find("# ---- shop ----").expect(&example);
    assert!(files < shop_at, "{example}");
    for want in [
        "# Where files go.\n# (required; deprecated name: FILES_BUCKET)\nPARTON_FILES_BUCKET=\n",
        // a secret's default is never written
        "# The store's key.\n# (secret)\n# PARTON_FILES_KEY=\n",
        "# The port the shop listens on.\n# (deprecated name: SHOP_PORT)\n# PARTON_SHOP_PORT=8080\n",
        "# The payment provider's token.\n# (secret)\n# PARTON_SHOP_TOKEN=\n",
        "# The shop's name.\n# (required)\nPARTON_SHOP_NAME=\n",
    ] {
        assert!(example.contains(want), "missing {want:?} in:\n{example}");
    }
    assert!(!example.contains("dev-key"), "{example}");
    // the app's note, as comments under the header
    let noted = render_example("app", &loaf, &known, "Shop notes.\n\nMore.");
    assert!(
        noted.contains("# Shop notes.\n#\n# More.\n\n# ---- files ----"),
        "{noted}"
    );

    // values in the environment never reach it
    let set = [
        ("PARTON_SHOP_NAME", "Ziggy's"),
        ("PARTON_SHOP_TOKEN", SECRET),
    ];
    let (loaf, _, known) = loaded(config_jam(&shop, &set)).await;
    assert_eq!(render_example("app", &loaf, &known, ""), example);

    let out = run(config_jam(&shop, &[]), ["app", "config", "example"]).await;
    assert_eq!(out.unwrap(), CliOutcome::Exit(0));
    assert_eq!(*shop.inits.lock().unwrap(), 0, "never initialized");
}

/// Adds `config`, which is reserved.
#[derive(Default)]
struct Configurer;

#[slice(name = "configurer", depends(CliSlice))]
impl Configurer {
    #[on(CLI_CONFIGURE)]
    async fn configure(self: Arc<Self>, cmd: Command) -> Result<Command, Error> {
        Ok(cmd.subcommand(Command::new("config")))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slice_may_not_add_the_config_subcommand() {
    let e = run(
        Jam::new("app").slice(CliSlice::new()).slice(Configurer),
        ["app", "config", "show"],
    )
    .await
    .unwrap_err();
    assert!(e.to_string().contains("reserved"), "{e}");
}

/// A hand-written section that redacts its URL's credentials itself.
#[derive(Debug, Clone, Default)]
struct HookConfig {
    url: Option<String>,
}

const HOOK_FIELDS: &[sandwich::config::FieldInfo] = &[sandwich::config::FieldInfo::new(
    "hook",
    "url",
    "PARTON_HOOK_URL",
)];

impl sandwich::config::FromEnv for HookConfig {
    fn section_name() -> &'static str {
        "hook"
    }
    fn from_env(env: &sandwich::config::Env) -> Result<Self, sandwich::SectionError> {
        let mut c = HookConfig::default();
        c.apply_env(env)?;
        Ok(c)
    }
    fn apply_env(&mut self, env: &sandwich::config::Env) -> Result<(), sandwich::SectionError> {
        if let Some(v) = env.get("PARTON_HOOK_URL") {
            self.url = Some(v);
        }
        Ok(())
    }
    fn fields() -> &'static [sandwich::config::FieldInfo] {
        HOOK_FIELDS
    }
    fn field_values(&self) -> Vec<sandwich::config::FieldValue> {
        // the section's own redaction: the host only
        vec![sandwich::config::FieldValue::shown(self.url.as_ref().map(
            |u| format!("(hook at {})", u.rsplit('@').next().unwrap()),
        ))]
    }
}

/// Read from the process only, like parton-sea-orm's `DdlConfig`.
#[derive(Debug, Clone, Section)]
#[section(name = "ddl")]
struct ProcessOnly {
    /// How long to wait.
    #[env("PARTON_TEST_DDL_DEADLINE", default = "30s")]
    deadline: std::time::Duration,
}

#[tokio::test(flavor = "multi_thread")]
async fn config_show_renders_unloaded_sections_through_the_section_and_never_a_password() {
    let shop = Arc::new(Shop::default());
    let jam = Jam::new("app")
        .isolated_env()
        .with_envs([
            ("PARTON_SHOP_NAME", "x"),
            (
                "PARTON_HOOK_URL",
                "https://hook-user:hook-pw@hooks.example/in",
            ),
            // the files section can't build (no bucket): the raw text, with
            // a URL's credentials masked
            ("PARTON_FILES_KEY", "k"),
            ("PARTON_FILES_BUCKET", ""),
            ("PARTON_TEST_DDL_DEADLINE", "1m"),
        ])
        .slice(
            CliSlice::new()
                .section::<FilesConfig>()
                .section::<HookConfig>()
                .sections([KnownSection::of::<ProcessOnly>().process_only()])
                .check_warning("`.env` present but ignored"),
        )
        .slice_arc(shop.clone());
    let (loaf, report, known) = loaded(jam).await;
    let (out, _) = render_show(&loaf, &known, None, false);
    assert!(
        out.contains("PARTON_HOOK_URL = (hook at hooks.example/in)"),
        "{out}"
    );
    assert!(!out.contains("hook-pw"), "{out}");
    let (json, _) = render_show(&loaf, &known, None, true);
    assert!(!json.contains("hook-pw"), "{json}");
    // a with_env value of a process-only section is flagged as unused
    assert!(
        out.contains("PARTON_TEST_DDL_DEADLINE = 1m  # with_env `PARTON_TEST_DDL_DEADLINE`: process environment only, this value is not used"),
        "{out}"
    );
    let example = render_example("app", &loaf, &known, "");
    assert!(
        example.contains(
            "# (process environment only: a .env value is ignored)\n# PARTON_TEST_DDL_DEADLINE=30s"
        ),
        "{example}"
    );
    let cli = loaf.get::<CliSlice>().unwrap();
    let warnings: Vec<String> = vec!["`.env` present but ignored".into()];
    let (out, _) = render_check(&loaf, &report, cli.known_sections(), &warnings).await;
    assert!(out.contains("warn: `.env` present but ignored"), "{out}");
}

#[test]
fn redact_userinfo_masks_every_urls_credentials() {
    use parton_cli::config::redact_userinfo;
    assert_eq!(
        redact_userinfo("postgres://u:pw@db/app"),
        "postgres://***@db/app"
    );
    assert_eq!(
        redact_userinfo("https://a:b@x.example,https://y.example/p?q=c@d"),
        "https://***@x.example,https://y.example/p?q=c@d"
    );
    assert_eq!(redact_userinfo("no url here"), "no url here");
}
