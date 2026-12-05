//! Seeding templates from a directory, like the old app's `data/emails`.

use std::path::Path;

use sandwich::{Error, ResultExt};
use sea_orm::{ActiveModelTrait, ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, Set};
use serde::Deserialize;
use serde_json::Value;

use crate::entities::{email_template, email_template_attachment};
use crate::relative;

#[derive(Deserialize)]
struct SeedTemplate {
    subject: String,
    /// The MJML file, relative to the JSON file's directory.
    template: String,
    #[serde(default, rename = "type")]
    kind: Option<String>,
    #[serde(default)]
    fields: Value,
    #[serde(default)]
    attachments: Vec<SeedAttachment>,
}

#[derive(Deserialize)]
struct SeedAttachment {
    name: String,
    /// `attachment` / `inline`, or the old `PDF` / `Image` / `CIDEmbed`.
    #[serde(default, rename = "type")]
    kind: Option<String>,
    /// The file's bytes are sent, relative to the JSON file's directory.
    #[serde(default)]
    file: Option<String>,
    #[serde(default)]
    contents: Option<String>,
    #[serde(default, rename = "contentType")]
    content_type: Option<String>,
}

fn kind_of(k: Option<&str>) -> &'static str {
    match k {
        Some(k) if k.eq_ignore_ascii_case("inline") || k == "CIDEmbed" => "inline",
        _ => "attachment",
    }
}

fn guess_type(name: &str) -> &'static str {
    let lower = name.to_ascii_lowercase();
    match lower.rsplit('.').next() {
        Some("pdf") => "application/pdf",
        Some("png") => "image/png",
        Some("jpg") | Some("jpeg") => "image/jpeg",
        Some("gif") => "image/gif",
        Some("svg") => "image/svg+xml",
        Some("txt") => "text/plain",
        Some("ics") => "text/calendar",
        _ => "application/octet-stream",
    }
}

/// Create or update a template for every `<name>.json` in `dir` (not
/// recursive): `subject`, `template` (the MJML file, relative to `dir`),
/// optional `type` (default `generic`), `fields` and `attachments`
/// (`name`, `type`, `file` or `contents`, `contentType`). Templates and
/// attachments are matched by name, so seeding again updates them. A file
/// that does not parse, or MJML that does not render, is an error naming
/// the file (nothing after it is seeded). Returns how many templates were
/// seeded.
pub async fn seed_templates<C: ConnectionTrait>(db: &C, dir: &Path) -> Result<usize, Error> {
    let mut files: Vec<_> = std::fs::read_dir(dir)
        .map_err(|e| Error::msg(format!("email templates: {}: {e}", dir.display())))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().and_then(|x| x.to_str()) == Some("json") && p.is_file())
        .collect();
    files.sort();
    let mut n = 0;
    for path in files {
        let fail = |m: String| Error::msg(format!("email template {}: {m}", path.display()));
        let name = path
            .file_stem()
            .and_then(|s| s.to_str())
            .ok_or_else(|| fail("bad file name".into()))?
            .to_string();
        let text = std::fs::read_to_string(&path).map_err(|e| fail(e.to_string()))?;
        let seed: SeedTemplate = serde_json::from_str(&text).map_err(|e| fail(e.to_string()))?;
        let body = std::fs::read_to_string(relative(dir, &seed.template))
            .map_err(|e| fail(format!("{}: {e}", seed.template)))?;
        crate::render::mjml_to_html(&body).map_err(|e| fail(e.to_string()))?;
        let fields = if seed.fields.is_null() {
            Value::Array(vec![])
        } else {
            seed.fields
        };
        let kind = seed.kind.unwrap_or_else(|| "generic".into());
        let existing = email_template::Entity::find()
            .filter(email_template::Column::Name.eq(name.as_str()))
            .one(db)
            .await
            .handler_err()?;
        let template = match existing {
            Some(t) => {
                let mut am: email_template::ActiveModel = t.into();
                am.subject = Set(seed.subject);
                am.body = Set(body);
                am.kind = Set(kind);
                am.fields = Set(fields);
                am.update(db).await.handler_err()?
            }
            None => email_template::ActiveModel {
                name: Set(name.clone()),
                kind: Set(kind),
                subject: Set(seed.subject),
                body: Set(body),
                fields: Set(fields),
                ..Default::default()
            }
            .insert(db)
            .await
            .handler_err()?,
        };
        for a in seed.attachments {
            let data = match &a.file {
                Some(f) => {
                    Some(std::fs::read(relative(dir, f)).map_err(|e| fail(format!("{f}: {e}")))?)
                }
                None => None,
            };
            let content_type = a
                .content_type
                .clone()
                .unwrap_or_else(|| guess_type(a.file.as_deref().unwrap_or(&a.name)).into());
            let kind = kind_of(a.kind.as_deref()).to_string();
            let existing = email_template_attachment::Entity::find()
                .filter(email_template_attachment::Column::TemplateId.eq(template.id))
                .filter(email_template_attachment::Column::Name.eq(a.name.as_str()))
                .one(db)
                .await
                .handler_err()?;
            match existing {
                Some(row) => {
                    let mut am: email_template_attachment::ActiveModel = row.into();
                    am.kind = Set(kind);
                    am.content_type = Set(content_type);
                    am.contents = Set(a.contents);
                    am.data = Set(data);
                    am.update(db).await.handler_err()?;
                }
                None => {
                    email_template_attachment::ActiveModel {
                        template_id: Set(template.id),
                        name: Set(a.name),
                        kind: Set(kind),
                        content_type: Set(content_type),
                        contents: Set(a.contents),
                        data: Set(data),
                        ..Default::default()
                    }
                    .insert(db)
                    .await
                    .handler_err()?;
                }
            }
        }
        n += 1;
    }
    Ok(n)
}
