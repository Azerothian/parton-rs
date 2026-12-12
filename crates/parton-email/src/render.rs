//! Rendering: MJML to HTML with `mrml`, then placeholders.
//!
//! **Placeholders** are `{{ name }}` or `{{ a.b.0 }}` (a path into the
//! data; numbers index arrays). Nothing else: no conditionals, loops,
//! helpers, partials or raw (unescaped) output. Why this and not a template
//! engine:
//!
//! - **Escaping is not optional.** The body is rendered to HTML *first*, and
//!   every value is HTML-escaped (`& < > " '`) as it is put into that HTML,
//!   so a value can neither open a tag nor leave an attribute
//!   (`href="{{ url }}"`). Escaping after MJML, in the final HTML, means
//!   nothing depends on how mrml treats entities in its input. There is no
//!   `{{{ raw }}}` form to get wrong.
//! - **Templates are data.** Admins edit them (they are a model), so the
//!   language should give an editor no more than value lookup: no code
//!   paths, no access to anything but the email's own data.
//! - The subject is plain text: values go in unescaped, with control
//!   characters (CR / LF) replaced by spaces; lettre encodes the header.
//!
//! A missing value, `null`, an object or an array renders as nothing; a
//! number or boolean as its JSON text. Text between `{{` and `}}` that is
//! not a path is left as it is. Values are not scanned again, so a value
//! containing `{{ x }}` stays literal.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, RwLock};

use serde_json::Value;

/// Bounded cache of compiled MJML -> HTML keyed by SHA-256 of the MJML body.
/// MJML compilation depends only on the template body (placeholders are
/// substituted after HTML rendering), so repeated deliveries of the same
/// template skip XML/MJML parsing and CSS compilation completely.
const MJML_CACHE_LIMIT: usize = 256;
static MJML_CACHE: LazyLock<RwLock<HashMap<String, Arc<String>>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

/// Why a template did not render.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderError(pub String);

impl std::fmt::Display for RenderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for RenderError {}

/// A rendered email.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rendered {
    pub subject: String,
    pub html: String,
}

/// MJML to HTML (placeholders untouched).
pub fn mjml_to_html(mjml: &str) -> Result<String, RenderError> {
    let parsed = mrml::parse(mjml).map_err(|e| RenderError(format!("bad MJML: {e}")))?;
    parsed
        .element
        .render(&mrml::prelude::render::RenderOptions::default())
        .map_err(|e| RenderError(format!("MJML did not render: {e}")))
}

fn mjml_to_html_cached(mjml: &str) -> Result<Arc<String>, RenderError> {
    let key = parton_shared::sha256_hex(mjml);
    if let Some(hit) = MJML_CACHE
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .get(&key)
        .cloned()
    {
        return Ok(hit);
    }
    let html = Arc::new(mjml_to_html(mjml)?);
    let mut cache = MJML_CACHE.write().unwrap_or_else(|e| e.into_inner());
    if cache.len() >= MJML_CACHE_LIMIT {
        cache.clear();
    }
    cache.insert(key, Arc::clone(&html));
    Ok(html)
}

/// Render a template's subject and MJML body with `data`.
pub fn render(subject: &str, mjml: &str, data: &Value) -> Result<Rendered, RenderError> {
    let html = mjml_to_html_cached(mjml)?;
    Ok(Rendered {
        subject: substitute(subject, data, Escape::Text),
        html: substitute(&html, data, Escape::Html),
    })
}

/// How a value is written into the text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Escape {
    /// HTML-escaped: `& < > " '`.
    Html,
    /// Plain text on one line: control characters become spaces.
    Text,
}

/// Replace every `{{ path }}` in `template` with its value from `data`.
pub fn substitute(template: &str, data: &Value, escape: Escape) -> String {
    let mut out = String::with_capacity(template.len());
    let mut rest = template;
    while let Some(start) = rest.find("{{") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let Some(end) = after.find("}}") else {
            out.push_str(&rest[start..]);
            return out;
        };
        let key = after[..end].trim();
        if is_path(key) {
            let text = lookup(data, key).map(value_text).unwrap_or_default();
            match escape {
                Escape::Html => push_html_escaped(&mut out, &text),
                Escape::Text => {
                    out.extend(text.chars().map(|c| if c.is_control() { ' ' } else { c }))
                }
            }
        } else {
            out.push_str(&rest[start..start + 2 + end + 2]);
        }
        rest = &after[end + 2..];
    }
    out.push_str(rest);
    out
}

fn is_path(key: &str) -> bool {
    !key.is_empty()
        && key.split('.').all(|seg| {
            !seg.is_empty() && seg.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        })
        && !key.starts_with(|c: char| c.is_ascii_digit())
}

fn lookup<'a>(data: &'a Value, path: &str) -> Option<&'a Value> {
    let mut v = data;
    for seg in path.split('.') {
        v = match v {
            Value::Object(o) => o.get(seg)?,
            Value::Array(a) => a.get(seg.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(v)
}

fn value_text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        _ => String::new(),
    }
}

fn push_html_escaped(out: &mut String, s: &str) {
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#x27;"),
            c => out.push(c),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn values_are_html_escaped_in_the_body_and_flattened_in_the_subject() {
        let data = json!({"name": "<b>\"Al\" & 'Bo'</b>", "n": 3, "user": {"tags": ["x"]}});
        assert_eq!(
            substitute("hi {{ name }}!", &data, Escape::Html),
            "hi &lt;b&gt;&quot;Al&quot; &amp; &#x27;Bo&#x27;&lt;/b&gt;!"
        );
        assert_eq!(
            substitute(
                "{{n}} {{user.tags.0}} {{missing}} {{user}}.",
                &data,
                Escape::Html
            ),
            "3 x  ."
        );
        assert_eq!(
            substitute(
                "Hi {{ name }}",
                &json!({"name": "a\r\nBcc: x@y"}),
                Escape::Text
            ),
            "Hi a  Bcc: x@y"
        );
    }

    #[test]
    fn only_paths_are_placeholders_and_values_are_not_rescanned() {
        let data = json!({"a": "{{ b }}", "b": "no"});
        assert_eq!(substitute("{{ a }}", &data, Escape::Html), "{{ b }}");
        assert_eq!(
            substitute("{{ a b }} {{#if}} {{ 1x }} {{ open", &data, Escape::Html),
            "{{ a b }} {{#if}} {{ 1x }} {{ open"
        );
    }

    #[test]
    fn mjml_renders_and_a_value_cannot_inject_markup() {
        let mjml = r#"<mjml><mj-body><mj-section><mj-column>
            <mj-text>Hello {{ firstName }}</mj-text>
            <mj-button href="{{ link }}">Reset</mj-button>
        </mj-column></mj-section></mj-body></mjml>"#;
        let data = json!({
            "firstName": "<script>alert(1)</script>",
            "link": "https://x.test/r?t=1\" onclick=\"evil()",
        });
        let r = render("Reset for {{ firstName }}", mjml, &data).unwrap();
        assert!(r.html.contains("<!doctype html>") || r.html.contains("<!DOCTYPE html>"));
        assert!(
            r.html
                .contains("Hello &lt;script&gt;alert(1)&lt;/script&gt;"),
            "{}",
            r.html
        );
        assert!(!r.html.contains("<script>"));
        assert!(r
            .html
            .contains("href=\"https://x.test/r?t=1&quot; onclick=&quot;evil()\""));
        assert!(!r.html.contains("onclick=\"evil"));
        assert_eq!(r.subject, "Reset for <script>alert(1)</script>");
    }

    #[test]
    fn bad_mjml_is_an_error() {
        assert!(render("s", "<mjml><mj-body><mj-text>", &json!({})).is_err());
        assert!(mjml_to_html("not mjml").is_err());
    }
}
