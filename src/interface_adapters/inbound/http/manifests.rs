use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Multipart, State, multipart::MultipartRejection},
    http::header,
    response::{IntoResponse, Response},
    routing::post,
};
use serde_json::{Map, Value};

use super::{ApiError, SessionHeaders, session, upload};
use crate::entities::devices::manifest::ManifestKey;
use crate::entities::identity::UserRole;
use crate::use_cases::identity::authorization::Authorization;
use crate::use_cases::{
    devices::manifest::{
        ManifestDocumentation, ManifestDocuments, ManifestFile, ManifestIssue, PreviewManifest,
        ReadManifestDocumentation,
    },
    identity::{AgentAccounts, AgentTokens, ResolveAgent},
};

pub struct ManifestApi<R, T, D> {
    pub identity: ResolveAgent<T, R>,
    pub preview: PreviewManifest<D>,
    pub readme: ReadManifestDocumentation<D>,
}

impl<R, T, D> ManifestApi<R, T, D>
where
    R: AgentAccounts + 'static,
    T: AgentTokens + 'static,
    D: ManifestDocuments + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(
                &format!("{prefix}/manifests/validate"),
                post(Self::validate),
            )
            .route(&format!("{prefix}/manifests/readme"), post(Self::readme))
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::new(self))
    }

    async fn validate(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        form: Result<Multipart, MultipartRejection>,
    ) -> Result<Json<Vec<ManifestIssue>>, ApiError> {
        session(&api.identity, &headers).await?;
        let content = Self::upload(form).await?;
        Ok(Json(api.preview.execute(content).await?))
    }

    async fn readme(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        form: Result<Multipart, MultipartRejection>,
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        Authorization(&identity.agent)
            .user(UserRole::User)
            .map_err(ApiError::Fault)?;
        let content = Self::upload(form).await?;
        let documentation = api.readme.execute(&identity.agent, content).await?;
        let markup = ManifestReadme::render(documentation);
        Ok((
            [(header::CONTENT_TYPE, "text/markdown; charset=utf-8")],
            markup,
        )
            .into_response())
    }

    async fn upload(form: Result<Multipart, MultipartRejection>) -> Result<Vec<u8>, ApiError> {
        upload::file(form, "file", Some(ManifestFile::MAX_BYTES + 1)).await
    }
}

#[derive(Default)]
pub(crate) struct ManifestReadme {
    lines: Vec<String>,
}

impl ManifestReadme {
    const TOPIC_COLUMNS: [&str; 4] = ["Topic", "Type", "QoS", "Description"];

    pub(crate) fn render(document: ManifestDocumentation) -> String {
        let mut readme = Self::default();
        let search = document.search;
        readme.heading(1, &search.name);
        readme.paragraph(search.description.trim_end());
        readme.lines.extend([
            "Parameter | Implementation".into(),
            "-- | --".into(),
            format!("Type | {}", search.unit_type),
            format!("Platforms | {}", search.platforms.join(", ")),
            format!("Contract version | {}", document.version.as_wire()),
            String::new(),
        ]);
        let docs = document.docs;
        if let Some(video) = docs.video {
            readme.heading(2, "Video");
            let link = video.preview.filter(|url| !url.is_empty()).map_or_else(
                || video.link.clone(),
                |preview| format!("[![Video]({preview})]({})", video.link),
            );
            readme.paragraph(link);
        }
        if let Some(schema) = docs.schema {
            readme.image("Schema", &schema.link);
        }
        for (title, url) in docs.images.into_iter().flatten() {
            readme.image(&title, &url);
        }
        if let Some(models) = docs.models.filter(|models| !models.is_empty()) {
            readme.heading(2, "Models");
            for (index, (name, url)) in models.into_iter().enumerate() {
                readme.lines.push(format!("{}. [{name}]({url})", index + 1));
            }
            readme.lines.push(String::new());
        }
        for (title, text) in [
            ("Work algorithm", docs.algorithm),
            ("Installation", docs.installation),
        ] {
            if let Some(text) = text.filter(|text| !text.is_empty()) {
                readme.heading(2, title);
                readme.paragraph(text.trim_end());
            }
        }
        readme.declarations(
            "Environment",
            ["Name", "Type", "Default", "Description"],
            ManifestKey::Default,
            &document.env,
        );
        readme.declarations(
            "Input",
            Self::TOPIC_COLUMNS,
            ManifestKey::Qos,
            &document.input,
        );
        readme.commands(&document.input);
        readme.declarations(
            "Output",
            Self::TOPIC_COLUMNS,
            ManifestKey::Qos,
            &document.output,
        );
        format!("{}\n", readme.lines.join("\n").trim_end())
    }

    fn declarations(
        &mut self,
        title: &str,
        columns: [&str; 4],
        value_key: ManifestKey,
        fields: &Map<String, Value>,
    ) {
        if fields.is_empty() {
            return;
        }
        self.heading(2, title);
        self.lines.push(format!("| {} |", columns.join(" | ")));
        self.lines.push("| --- | --- | --- | --- |".into());
        for (name, field) in fields {
            let kind = field[ManifestKey::Type.as_wire()].as_str().unwrap_or("—");
            let value = field
                .get(value_key.as_wire())
                .map_or_else(|| "—".into(), |value| Self::code(&value.to_string()));
            let description = field[ManifestKey::Description.as_wire()]
                .as_str()
                .unwrap_or_default();
            self.lines.push(format!(
                "| {} | {} | {} | {} |",
                Self::code(name),
                Self::code(kind),
                Self::table_cell(&value),
                Self::table_cell(description),
            ));
        }
        self.lines.push(String::new());
    }

    fn commands(&mut self, fields: &Map<String, Value>) {
        let rows: Vec<_> = fields
            .iter()
            .filter_map(|(topic, field)| {
                let examples = field[ManifestKey::Examples.as_wire()].as_object()?;
                if examples.is_empty() {
                    return None;
                }
                let names: Vec<_> = examples.keys().map(|name| Self::code(name)).collect();
                Some(format!("- {} · {}", Self::code(topic), names.join(", ")))
            })
            .collect();
        if !rows.is_empty() {
            self.heading(3, "Commands");
            self.lines.extend(rows);
            self.lines.push(String::new());
        }
    }

    fn code(value: &str) -> String {
        let ticks = value
            .split(|character| character != '`')
            .map(str::len)
            .max()
            .unwrap_or(0);
        if ticks == 0 {
            format!("`{value}`")
        } else {
            let fence = "`".repeat(ticks + 1);
            format!("{fence} {value} {fence}")
        }
    }

    fn table_cell(value: &str) -> String {
        let mut cell = String::new();
        for line in value
            .split(['\r', '\n'])
            .map(str::trim)
            .filter(|line| !line.is_empty())
        {
            if !cell.is_empty() {
                cell.push(' ');
            }
            let mut escaped = false;
            for character in line.chars() {
                if character == '|' && !escaped {
                    cell.push('\\');
                }
                cell.push(character);
                escaped = character == '\\' && !escaped;
            }
        }
        cell
    }

    fn heading(&mut self, level: usize, title: &str) {
        self.paragraph(format!("{} {title}", "#".repeat(level)));
    }

    fn image(&mut self, title: &str, url: &str) {
        self.heading(2, title);
        self.paragraph(format!(
            r#"<div align="center"><img align="center" src="{url}"></div>"#
        ));
    }

    fn paragraph(&mut self, text: impl Into<String>) {
        self.lines.extend([text.into(), String::new()]);
    }
}
