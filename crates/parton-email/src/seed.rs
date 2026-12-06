//! Seeding templates from a directory, like the old app's `data/emails`.

use std::path::Path;

use sandwich::{Error, ResultExt};
use sea_orm::{ActiveModelTrait, ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, Set};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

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

/// What [`seed_templates`] did, by template name.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SeedReport {
    /// Not in the database: added.
    pub inserted: Vec<String>,
    /// Unedited since the last seed, and the files changed: updated.
    pub updated: Vec<String>,
    /// Already what the files say.
    pub unchanged: Vec<String>,
    /// Edited since it was seeded (or not seeded by this version and not
    /// what the files say): kept as it is, the files' version skipped.
    pub kept: Vec<String>,
}

impl SeedReport {
    /// Templates written (inserted or updated).
    pub fn written(&self) -> usize {
        self.inserted.len() + self.updated.len()
    }
}

/// A template's seeded content, from the files or the database.
struct Content {
    subject: String,
    body: String,
    kind: String,
    fields: Value,
    attachments: Vec<Attachment>,
}

struct Attachment {
    name: String,
    kind: String,
    content_type: String,
    contents: Option<String>,
    data: Option<Vec<u8>>,
}

/// `v` with every object's keys sorted (a JSON column may come back in
/// another key order than the file has).
fn canonical(v: &Value) -> Value {
    match v {
        Value::Object(m) => {
            let mut keys: Vec<_> = m.keys().collect();
            keys.sort();
            let mut out = serde_json::Map::new();
            for k in keys {
                out.insert(k.clone(), canonical(&m[k]));
            }
            Value::Object(out)
        }
        Value::Array(a) => Value::Array(a.iter().map(canonical).collect()),
        v => v.clone(),
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

impl Content {
    /// SHA-256 of everything seeding writes.
    fn hash(&self) -> String {
        let mut atts: Vec<_> = self
            .attachments
            .iter()
            .map(|a| {
                json!([
                    a.name,
                    a.kind,
                    a.content_type,
                    a.contents,
                    a.data.as_deref().map(|d| hex(&Sha256::digest(d)))
                ])
            })
            .collect();
        atts.sort_by_key(|a| a.to_string());
        let doc = json!([
            self.subject,
            self.body,
            self.kind,
            canonical(&self.fields),
            atts
        ]);
        hex(&Sha256::digest(doc.to_string().as_bytes()))
    }

    async fn load<C: ConnectionTrait>(db: &C, t: &email_template::Model) -> Result<Self, Error> {
        let atts = email_template_attachment::Entity::find()
            .filter(email_template_attachment::Column::TemplateId.eq(t.id))
            .all(db)
            .await
            .handler_err()?;
        Ok(Content {
            subject: t.subject.clone(),
            body: t.body.clone(),
            kind: t.kind.clone(),
            fields: t.fields.clone(),
            attachments: atts
                .into_iter()
                .map(|a| Attachment {
                    name: a.name,
                    kind: a.kind,
                    content_type: a.content_type,
                    contents: a.contents,
                    data: a.data,
                })
                .collect(),
        })
    }
}

/// Read and check one seed file.
fn read_seed(dir: &Path, path: &Path) -> Result<(String, Content), Error> {
    let fail = |m: String| Error::msg(format!("email template {}: {m}", path.display()));
    let name = path
        .file_stem()
        .and_then(|s| s.to_str())
        .ok_or_else(|| fail("bad file name".into()))?
        .to_string();
    let text = std::fs::read_to_string(path).map_err(|e| fail(e.to_string()))?;
    let seed: SeedTemplate = serde_json::from_str(&text).map_err(|e| fail(e.to_string()))?;
    let body = std::fs::read_to_string(relative(dir, &seed.template))
        .map_err(|e| fail(format!("{}: {e}", seed.template)))?;
    crate::render::mjml_to_html(&body).map_err(|e| fail(e.to_string()))?;
    let fields = if seed.fields.is_null() {
        Value::Array(vec![])
    } else {
        seed.fields
    };
    let mut attachments = Vec::new();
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
        attachments.push(Attachment {
            kind: kind_of(a.kind.as_deref()).to_string(),
            name: a.name,
            content_type,
            contents: a.contents,
            data,
        });
    }
    Ok((
        name,
        Content {
            subject: seed.subject,
            body,
            kind: seed.kind.unwrap_or_else(|| "generic".into()),
            fields,
            attachments,
        },
    ))
}

/// Seed every `<name>.json` in `dir` (not recursive): `subject`,
/// `template` (the MJML file, relative to `dir`), optional `type` (default
/// `generic`), `fields` and `attachments` (`name`, `type`, `file` or
/// `contents`, `contentType`). Templates are matched by name:
///
/// - **missing**: added;
/// - **unedited** since it was last seeded (the database still holds what
///   seeding wrote: `seeded_hash`): updated to the files, attachments
///   included (an attachment no longer in the file is removed);
/// - **edited** by an admin since (or not seeded by this version, and not
///   what the files say): kept, never overwritten; logged.
///
/// Every file is read and checked first: a file that does not parse, or
/// MJML that does not render, is an error naming the file, and nothing is
/// written then.
pub async fn seed_templates<C: ConnectionTrait>(db: &C, dir: &Path) -> Result<SeedReport, Error> {
    let mut files: Vec<_> = std::fs::read_dir(dir)
        .map_err(|e| Error::msg(format!("email templates: {}: {e}", dir.display())))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().and_then(|x| x.to_str()) == Some("json") && p.is_file())
        .collect();
    files.sort();
    let seeds = files
        .iter()
        .map(|p| read_seed(dir, p))
        .collect::<Result<Vec<_>, _>>()?;
    let mut report = SeedReport::default();
    for (name, want) in seeds {
        let hash = want.hash();
        let existing = email_template::Entity::find()
            .filter(email_template::Column::Name.eq(name.as_str()))
            .one(db)
            .await
            .handler_err()?;
        let Some(t) = existing else {
            let t = email_template::ActiveModel {
                name: Set(name.clone()),
                kind: Set(want.kind.clone()),
                subject: Set(want.subject.clone()),
                body: Set(want.body.clone()),
                fields: Set(want.fields.clone()),
                seeded_hash: Set(Some(hash)),
                ..Default::default()
            }
            .insert(db)
            .await
            .handler_err()?;
            write_attachments(db, t.id, want.attachments).await?;
            tracing::info!(template = %name, "email: template added");
            report.inserted.push(name);
            continue;
        };
        let have = Content::load(db, &t).await?.hash();
        if have == hash {
            if t.seeded_hash.as_deref() != Some(hash.as_str()) {
                let mut am: email_template::ActiveModel = t.into();
                am.seeded_hash = Set(Some(hash));
                am.update(db).await.handler_err()?;
            }
            report.unchanged.push(name);
        } else if t.seeded_hash.as_deref() == Some(have.as_str()) {
            let id = t.id;
            let mut am: email_template::ActiveModel = t.into();
            am.subject = Set(want.subject.clone());
            am.body = Set(want.body.clone());
            am.kind = Set(want.kind.clone());
            am.fields = Set(want.fields.clone());
            am.seeded_hash = Set(Some(hash));
            am.update(db).await.handler_err()?;
            let keep: Vec<String> = want.attachments.iter().map(|a| a.name.clone()).collect();
            email_template_attachment::Entity::delete_many()
                .filter(email_template_attachment::Column::TemplateId.eq(id))
                .filter(email_template_attachment::Column::Name.is_not_in(keep))
                .exec(db)
                .await
                .handler_err()?;
            write_attachments(db, id, want.attachments).await?;
            tracing::info!(template = %name, "email: template updated from its seed");
            report.updated.push(name);
        } else {
            tracing::warn!(
                template = %name,
                "email: template edited since it was seeded (or seeded by an older version); \
                 kept, the seed file's version was not applied"
            );
            report.kept.push(name);
        }
    }
    Ok(report)
}

/// Create or update `template`'s attachments by name.
async fn write_attachments<C: ConnectionTrait>(
    db: &C,
    template: i32,
    attachments: Vec<Attachment>,
) -> Result<(), Error> {
    for a in attachments {
        let existing = email_template_attachment::Entity::find()
            .filter(email_template_attachment::Column::TemplateId.eq(template))
            .filter(email_template_attachment::Column::Name.eq(a.name.as_str()))
            .one(db)
            .await
            .handler_err()?;
        match existing {
            Some(row) => {
                let mut am: email_template_attachment::ActiveModel = row.into();
                am.kind = Set(a.kind);
                am.content_type = Set(a.content_type);
                am.contents = Set(a.contents);
                am.data = Set(a.data);
                am.update(db).await.handler_err()?;
            }
            None => {
                email_template_attachment::ActiveModel {
                    template_id: Set(template),
                    name: Set(a.name),
                    kind: Set(a.kind),
                    content_type: Set(a.content_type),
                    contents: Set(a.contents),
                    data: Set(a.data),
                    ..Default::default()
                }
                .insert(db)
                .await
                .handler_err()?;
            }
        }
    }
    Ok(())
}
