//! [`AuthzConfig`]: the authorization file slice's settings, a sandwich
//! config section read through the jam (`Jam::with_env`,
//! `Jam::configure`). A variable that is unset, empty or only whitespace is
//! unset.

use std::path::PathBuf;

use sandwich::config::{Env, FieldInfo, FieldValue, FromEnv, SectionError, ValueKind};

/// `PARTON_AUTHZ_FILE` (alias `AUTHZ_FILE`).
pub const AUTHZ_FILE_VAR: &str = "PARTON_AUTHZ_FILE";

const AUTHZ_FILE: &[&str] = &[AUTHZ_FILE_VAR, "AUTHZ_FILE"];

/// The authorization file slice's settings.
/// [`AuthzFileSlice::new`](crate::AuthzFileSlice::new) takes its file in
/// code and never reads them;
/// [`AuthzFileSlice::from_env_or`](crate::AuthzFileSlice::from_env_or) does.
///
/// The slice does not declare it: only `from_env_or` reads it, on `LOAD`;
/// `new(file)` never reads or validates it.
///
/// | Variable | Alias | Field |
/// |---|---|---|
/// | `PARTON_AUTHZ_FILE` | `AUTHZ_FILE` | `file`: the YAML file to apply instead of the built-in one |
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AuthzConfig {
    pub file: Option<PathBuf>,
}

impl AuthzConfig {
    /// The section's name in errors.
    pub const NAME: &'static str = crate::NAME;
}

const FIELDS: &[FieldInfo] = &[FieldInfo::new(AuthzConfig::NAME, "file", AUTHZ_FILE_VAR)
    .with_aliases(&["AUTHZ_FILE"])
    .with_kind(ValueKind::Text)
    .with_doc(
        "The authorization YAML file applied instead of the app's built-in one \
         (AuthzFileSlice::from_env_or); a missing or bad file fails the load.",
    )];

impl FromEnv for AuthzConfig {
    fn section_name() -> &'static str {
        Self::NAME
    }

    fn from_env(env: &Env) -> Result<Self, SectionError> {
        let mut c = AuthzConfig::default();
        c.apply_env(env)?;
        Ok(c)
    }

    fn apply_env(&mut self, env: &Env) -> Result<(), SectionError> {
        let mut rest = AUTHZ_FILE.to_vec();
        while let Some((name, raw)) = env.get_any(&rest) {
            if !raw.trim().is_empty() {
                self.file = Some(sandwich::config::parse(Self::NAME, name, &raw)?);
                break;
            }
            rest.retain(|n| *n != name);
        }
        Ok(())
    }

    fn fields() -> &'static [FieldInfo] {
        FIELDS
    }

    fn field_values(&self) -> Vec<FieldValue> {
        vec![FieldValue::shown(
            self.file.as_ref().map(|p| p.display().to_string()),
        )]
    }
}
