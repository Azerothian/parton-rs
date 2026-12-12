//! The `config` introspection subcommand: `config show`, `config check` and
//! `config example`, answered from the loaded jam's section registry
//! ([`Loaf::sections`]) and the sections the app lists on its [`CliSlice`]
//! (crate::CliSlice) ([`KnownSection`]), before `initialize`.
//!
//! Secrets are never printed: reports carry `***` for a set secret, and
//! [`render_example`] leaves every secret empty.

use std::collections::BTreeSet;

use clap::{Arg, Command};
use sandwich::config::{Env, FieldInfo, FieldValue, FromEnv, ValueSource};
use sandwich::{LoadError, LoadReport, Loaf};

/// The prefix of every parton variable: `config check` warns about one that
/// is set but that no section reads.
pub const PREFIX: &str = "PARTON_";

/// A config section the app can load, listed on the [`CliSlice`]
/// (crate::CliSlice) so the `config` commands know it even when no loaded
/// slice declared it (an optional slice that is off): `config example`
/// lists its variables and `config check` doesn't call them unknown.
#[derive(Clone, Copy)]
pub struct KnownSection {
    name: fn() -> &'static str,
    type_name: fn() -> &'static str,
    fields: fn() -> &'static [FieldInfo],
    /// [`FromEnv::field_values`] of the section built from an `Env`, when
    /// it builds: the section's own rendering (secrets masked, URLs
    /// redacted as the section does).
    values: fn(&Env) -> Option<Vec<FieldValue>>,
    process_only: bool,
}

impl KnownSection {
    /// The section `T`.
    pub fn of<T: FromEnv>() -> Self {
        KnownSection {
            name: T::section_name,
            type_name: std::any::type_name::<T>,
            fields: T::fields,
            values: |env| T::from_env(env).ok().map(|t| t.field_values()),
            process_only: false,
        }
    }

    /// The section is read from the process environment only (a `.env`
    /// file or `Jam::with_env` value is checked but never used, like
    /// parton-sea-orm's `DdlConfig`): `config show` flags such a value and
    /// `config example` says so.
    pub fn process_only(mut self) -> Self {
        self.process_only = true;
        self
    }

    /// [`FromEnv::section_name`].
    pub fn name(&self) -> &'static str {
        (self.name)()
    }

    /// [`FromEnv::fields`].
    pub fn fields(&self) -> &'static [FieldInfo] {
        (self.fields)()
    }
}

impl std::fmt::Debug for KnownSection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("KnownSection")
            .field(&(self.type_name)())
            .finish()
    }
}

/// The `config` subcommand's name.
pub(crate) const CONFIG: &str = "config";

pub(crate) fn command() -> Command {
    Command::new(CONFIG)
        .about("Show, check or document the configuration (nothing connects)")
        .subcommand_required(true)
        .subcommand(
            Command::new("show")
                .about(
                    "Every section's variables, values (secrets as ***) and where each came from",
                )
                .arg(Arg::new("section").help("Only this section (e.g. `parton`)"))
                .arg(crate::json_arg()),
        )
        .subcommand(Command::new("check").about(
            "Every config error and startup check for PARTON_ENV, deprecated names and \
             unknown PARTON_* variables; exit 1 on an error or a refusal",
        ))
        .subcommand(
            Command::new("example").about("Print a .env.example from the sections' field metadata"),
        )
}

/// One field as the `config` commands see it.
#[derive(Debug, Clone)]
struct FieldView {
    info: FieldInfo,
    value: Option<String>,
    source: ValueSource,
}

impl FieldView {
    fn alias_in_use(&self) -> Option<&str> {
        self.source
            .variable()
            .filter(|name| *name != self.info.variable)
    }
}

/// One section: from the registry (`loaded`: a slice declared it, or it was
/// read), or only listed on the CLI slice.
#[derive(Debug, Clone)]
struct SectionView {
    name: &'static str,
    process_only: bool,
    declared_by: Vec<String>,
    loaded: bool,
    fields: Vec<FieldView>,
}

/// Every section: the registry's, in its order, then each listed section
/// the registry doesn't have (matched by type, then name), read from the
/// jam's environment without building it.
fn views(
    loaf: &Loaf,
    known: &[KnownSection],
    only: Option<&str>,
    render_values: bool,
) -> Vec<SectionView> {
    let matches_only = |name: &str| only.is_none_or(|want| name.eq_ignore_ascii_case(want));
    let registry = loaf.sections();
    let mut out: Vec<SectionView> = registry
        .iter()
        .filter(|r| matches_only(r.name))
        .map(|r| SectionView {
            name: r.name,
            process_only: known
                .iter()
                .any(|k| k.process_only && ((k.type_name)() == r.type_name || k.name() == r.name)),
            declared_by: r.declared_by.clone(),
            loaded: true,
            fields: r
                .fields
                .iter()
                .map(|f| FieldView {
                    info: f.info,
                    value: if render_values { f.value.clone() } else { None },
                    source: f.source.clone(),
                })
                .collect(),
        })
        .collect();
    for k in known {
        let k_name = k.name();
        if !matches_only(k_name) {
            continue;
        }
        let have = registry
            .iter()
            .any(|r| r.type_name == (k.type_name)() || r.name == k_name);
        if have {
            continue;
        }
        out.push(SectionView {
            name: k_name,
            declared_by: Vec::new(),
            loaded: false,
            process_only: k.process_only,
            fields: {
                let fields = k.fields();
                if render_values {
                    // the section's own rendering, when it builds and renders
                    // every field
                    let values = (k.values)(loaf.env()).filter(|v| v.len() == fields.len());
                    fields
                        .iter()
                        .enumerate()
                        .map(|(i, f)| unloaded(loaf.env(), f, values.as_ref().map(|v| &v[i])))
                        .collect()
                } else {
                    fields
                        .iter()
                        .map(|f| {
                            let names: Vec<&str> = f.names().collect();
                            let source = loaf
                                .env()
                                .source_any(&names)
                                .unwrap_or(ValueSource::Default);
                            FieldView {
                                info: *f,
                                value: None,
                                source,
                            }
                        })
                        .collect()
                }
            },
        });
    }
    out
}

/// A field of a section nobody read: its raw value (masked when secret) and
/// the variable that set it, or its default.
fn unloaded(env: &Env, info: &FieldInfo, rendered: Option<&FieldValue>) -> FieldView {
    let names: Vec<&str> = info.names().collect();
    let source = env.source_any(&names).unwrap_or(ValueSource::Default);
    let value = match rendered {
        // the section's rendering: secrets masked, URLs redacted
        Some(v) => v.text().map(str::to_string),
        // it didn't build: the raw text, never a secret, never a URL's
        // credentials
        None => match env.get_any(&names) {
            Some(_) if info.secret => Some("***".into()),
            Some((_, raw)) => Some(redact_userinfo(&raw)),
            None if info.secret => None,
            None => info.default.map(str::to_string),
        },
    };
    FieldView {
        info: *info,
        value,
        source,
    }
}

/// `text` with any URL's `user:password@` replaced by `***@`.
pub fn redact_userinfo(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(i) = rest.find("://") {
        let (head, tail) = rest.split_at(i + 3);
        out.push_str(head);
        let end = tail
            .find(|c: char| matches!(c, '/' | '?' | '#') || c.is_whitespace() || c == ',')
            .unwrap_or(tail.len());
        match tail[..end].rfind('@') {
            Some(at) => {
                out.push_str("***");
                out.push_str(&tail[at..end]);
            }
            None => out.push_str(&tail[..end]),
        }
        rest = &tail[end..];
    }
    out.push_str(rest);
    out
}

/// The `config show` output and exit code: every section (or `section`),
/// each field's canonical variable, value (`***` for a secret) and source.
/// Exit 1 when `section` names none.
pub fn render_show(
    loaf: &Loaf,
    known: &[KnownSection],
    section: Option<&str>,
    json: bool,
) -> (String, u8) {
    let views = views(loaf, known, section, true);
    if let Some(name) = section {
        if views.is_empty() {
            return (format!("no such config section: {name}"), 1);
        }
    }
    if json {
        let sections: Vec<_> = views
            .iter()
            .map(|v| {
                let fields: Vec<_> = v
                    .fields
                    .iter()
                    .map(|f| {
                        serde_json::json!({
                            "field": f.info.field,
                            "variable": f.info.variable,
                            "aliases": f.info.aliases,
                            "alias_in_use": f.alias_in_use(),
                            "value": f.value,
                            "secret": f.info.secret,
                            "source": f.source.to_string(),
                        })
                    })
                    .collect();
                serde_json::json!({
                    "section": v.name,
                    "loaded": v.loaded,
                    "process_only": v.process_only,
                    "declared_by": v.declared_by,
                    "fields": fields,
                })
            })
            .collect();
        return (serde_json::json!({ "sections": sections }).to_string(), 0);
    }
    let mut out = Vec::new();
    for v in &views {
        let by = if !v.loaded {
            " (not loaded)".to_string()
        } else if v.declared_by.is_empty() {
            String::new()
        } else {
            format!(" (declared by {})", v.declared_by.join(", "))
        };
        out.push(format!("[{}]{by}", v.name));
        for f in &v.fields {
            let value = f.value.as_deref().unwrap_or("(unset)");
            let mut line = format!("  {} = {value}  # {}", f.info.variable, f.source);
            if let Some(alias) = f.alias_in_use() {
                line.push_str(&format!(": `{alias}` is deprecated"));
            }
            if v.process_only && !matches!(f.source, ValueSource::Env { .. } | ValueSource::Default)
            {
                line.push_str(": process environment only, this value is not used");
            }
            out.push(line);
        }
    }
    (out.join("\n"), 0)
}

/// The `config check` output and exit code: every config error (each
/// section's, then every other load failure), every startup check result
/// for the current `PARTON_ENV`, a warning for each deprecated name in use
/// and for each `PARTON_*` variable no section reads (with the closest
/// known name), plus the app's own warnings (`app_warnings`, see
/// [`CliSlice::check_warning`](crate::CliSlice::check_warning)). Exit 1 on
/// an error or a refusal.
pub async fn render_check(
    loaf: &Loaf,
    report: &LoadReport,
    known: &[KnownSection],
    app_warnings: &[String],
) -> (String, u8) {
    let mut errors: Vec<String> = Vec::new();
    let mut seen = BTreeSet::new();
    for e in loaf.config_errors() {
        let text = e.to_string();
        if seen.insert(text.clone()) {
            errors.push(text);
        }
    }
    for f in &report.failures {
        match &f.error {
            LoadError::Section { error, .. } => {
                let text = error.to_string();
                if seen.insert(text.clone()) {
                    errors.push(text);
                }
            }
            other => errors.push(format!("slice `{}` failed to load: {other}", f.slice)),
        }
    }

    let mut lines = Vec::new();
    let mut refusals = 0;
    let mut warnings = 0;
    let environment = match parton_config::report(loaf).await {
        Ok(r) => {
            for p in r.refusals() {
                lines.push(p.to_string());
                refusals += 1;
            }
            for p in r.warnings() {
                // a refusal outside production is only a warning
                lines.push(format!(
                    "warn: {}",
                    p.to_string().split_once(": ").map_or("", |s| s.1)
                ));
                warnings += 1;
            }
            r.environment.to_string()
        }
        Err(e) => {
            errors.push(format!("startup checks could not run: {e}"));
            "unknown".into()
        }
    };

    let views = views(loaf, known, None, false);
    for w in app_warnings {
        lines.push(format!("warn: {w}"));
        warnings += 1;
    }
    let mut deprecated = BTreeSet::new();
    for f in views.iter().flat_map(|v| &v.fields) {
        if let Some(alias) = f.alias_in_use() {
            deprecated.insert((alias.to_string(), f.info.variable));
        }
    }
    for (alias, canonical) in deprecated {
        lines.push(format!(
            "warn: `{alias}` is a deprecated name; use `{canonical}`"
        ));
        warnings += 1;
    }
    let names: BTreeSet<&str> = views
        .iter()
        .flat_map(|v| &v.fields)
        .flat_map(|f| f.info.names())
        .collect();
    for unread in loaf.unread_env_names(PREFIX) {
        if names.contains(unread.as_str()) {
            continue;
        }
        let hint = closest(&unread, &names)
            .map(|n| format!(" (did you mean `{n}`?)"))
            .unwrap_or_default();
        lines.push(format!(
            "warn: `{unread}` is set but no config section reads it{hint}"
        ));
        warnings += 1;
    }

    let mut out: Vec<String> = errors.iter().map(|e| format!("error: {e}")).collect();
    out.extend(lines);
    let code = u8::from(!errors.is_empty() || refusals > 0);
    out.push(format!(
        "PARTON_ENV={environment}: {} error(s), {refusals} refusal(s), {warnings} warning(s)",
        errors.len()
    ));
    (out.join("\n"), code)
}

/// The known name closest to `name` (edit distance), if one is close.
fn closest<'a>(name: &str, known: &BTreeSet<&'a str>) -> Option<&'a str> {
    known
        .iter()
        .map(|k| (distance(name, k), *k))
        .filter(|(d, k)| *d <= (k.len() / 4).max(2))
        .min()
        .map(|(_, k)| k)
}

fn distance(a: &str, b: &str) -> usize {
    let b: Vec<char> = b.chars().collect();
    let mut row: Vec<usize> = (0..=b.len()).collect();
    for (i, ca) in a.chars().enumerate() {
        let mut prev = row[0];
        row[0] = i + 1;
        for (j, cb) in b.iter().enumerate() {
            let cur = row[j + 1];
            row[j + 1] = (prev + usize::from(ca != *cb)).min(row[j] + 1).min(cur + 1);
            prev = cur;
        }
    }
    row[b.len()]
}

/// A `.env.example` for `app` (`note`, the app's own words, as comments
/// under the header): every section (the listed ones first, in
/// their order, then the rest of the registry by name), each field's doc
/// comment as a comment, its deprecated names, whether it is required, and
/// `NAME=` its default (empty for a secret or when there is none). Values
/// from the environment never appear, so the output is the same wherever it
/// runs.
pub fn render_example(app: &str, loaf: &Loaf, known: &[KnownSection], note: &str) -> String {
    let mut sections: Vec<(&'static str, &[FieldInfo])> = Vec::new();
    let mut seen = BTreeSet::new();
    let mut process_only = BTreeSet::new();
    for k in known {
        if seen.insert(k.name()) {
            sections.push((k.name(), k.fields()));
        }
        if k.process_only {
            process_only.insert(k.name());
        }
    }
    let registry = loaf.sections();
    let mut rest: Vec<_> = registry.iter().filter(|r| !seen.contains(r.name)).collect();
    rest.sort_by_key(|r| r.name);
    let rest_fields: Vec<(&'static str, Vec<FieldInfo>)> = rest
        .iter()
        .map(|r| (r.name, r.fields.iter().map(|f| f.info).collect()))
        .collect();

    let mut out = format!(
        "# {app} configuration: generated by `{app} config example`; do not edit by hand.\n\
         # Copy it to `.env` (the process environment wins over the file) and fill in\n\
         # what you need. Optional settings are commented out with their default;\n\
         # secrets are always left empty.\n"
    );
    if !note.is_empty() {
        out.push_str("#\n");
    }
    for line in note.lines() {
        out.push_str(if line.is_empty() { "#\n" } else { "# " });
        if !line.is_empty() {
            out.push_str(line);
            out.push('\n');
        }
    }
    let all = sections
        .iter()
        .map(|(n, f)| (*n, *f))
        .chain(rest_fields.iter().map(|(n, f)| (*n, f.as_slice())));
    for (name, fields) in all {
        if fields.is_empty() {
            continue;
        }
        out.push_str(&format!("\n# ---- {name} ----\n"));
        for f in fields {
            out.push('\n');
            for line in f.doc.lines() {
                if line.is_empty() {
                    out.push_str("#\n");
                } else {
                    out.push_str(&format!("# {line}\n"));
                }
            }
            let mut notes = Vec::new();
            if f.required {
                notes.push("required".to_string());
            }
            if f.secret {
                notes.push("secret".to_string());
            }
            if !f.aliases.is_empty() {
                notes.push(format!("deprecated name: {}", f.aliases.join(", ")));
            }
            if process_only.contains(name) {
                notes.push("process environment only: a .env value is ignored".to_string());
            }
            if !notes.is_empty() {
                out.push_str(&format!("# ({})\n", notes.join("; ")));
            }
            let default = match (f.secret, f.default) {
                (false, Some(d)) => d,
                _ => "",
            };
            // optional settings stay commented out, so copying the file
            // never overrides a slice's own default
            let hash = if f.required { "" } else { "# " };
            out.push_str(&format!("{hash}{}={default}\n", f.variable));
        }
    }
    out
}
