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
use crate::entities::language::Language;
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
        let viewer = session(&api.identity, &headers).await?;
        let content = Self::upload(form).await?;
        let mut issues = api.preview.execute(content).await?;
        for issue in &mut issues {
            issue.message = viewer.language.diagnostic(&issue.message);
        }
        Ok(Json(issues))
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
        let markup = ManifestReadme::render(&documentation, identity.language);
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
    pub(crate) fn render(document: &ManifestDocumentation, lang: Language) -> String {
        let mut readme = Self::default();
        let search = &document.search;
        let kind = lang.text("Type", "Тип");
        let description = lang.text("Description", "Описание");
        let topic_columns = [lang.text("Topic", "Топик"), kind, "QoS", description];
        readme.heading(1, &search.name);
        readme.paragraph(search.description.trim_end());
        readme.lines.extend([
            lang.text("Parameter | Implementation", "Параметр | Значение")
                .into(),
            "-- | --".into(),
            format!("{kind} | {}", search.unit_type),
            format!(
                "{} | {}",
                lang.text("Platforms", "Платформы"),
                search.platforms.join(", ")
            ),
            format!(
                "{} | {}",
                lang.text("Contract version", "Версия контракта"),
                document.version.as_wire()
            ),
            String::new(),
        ]);
        let docs = &document.docs;
        if let Some(video) = &docs.video {
            let title = lang.text("Video", "Видео");
            readme.heading(2, title);
            let link = video
                .preview
                .as_deref()
                .filter(|url| !url.is_empty())
                .map_or_else(
                    || video.link.clone(),
                    |preview| format!("[![{title}]({preview})]({})", video.link),
                );
            readme.paragraph(link);
        }
        if let Some(schema) = &docs.schema {
            readme.image(lang.text("Schema", "Схема"), &schema.link);
        }
        for (title, url) in docs.images.iter().flatten() {
            readme.image(title, url);
        }
        if let Some(models) = docs.models.as_ref().filter(|models| !models.is_empty()) {
            readme.heading(2, lang.text("Models", "Модели"));
            for (index, (name, url)) in models.iter().enumerate() {
                readme.lines.push(format!("{}. [{name}]({url})", index + 1));
            }
            readme.lines.push(String::new());
        }
        for (title, text) in [
            (
                lang.text("Work algorithm", "Алгоритм работы"),
                docs.algorithm.as_deref(),
            ),
            (
                lang.text("Installation", "Установка"),
                docs.installation.as_deref(),
            ),
        ] {
            if let Some(text) = text.filter(|text| !text.is_empty()) {
                readme.heading(2, title);
                readme.paragraph(text.trim_end());
            }
        }
        readme.declarations(
            lang.text("Environment", "Переменные окружения"),
            [
                lang.text("Name", "Имя"),
                kind,
                lang.text("Default", "По умолчанию"),
                description,
            ],
            ManifestKey::Default,
            &document.env,
        );
        readme.declarations(
            lang.text("Input", "Входы"),
            topic_columns,
            ManifestKey::Qos,
            &document.input,
        );
        readme.commands(lang.text("Commands", "Команды"), &document.input);
        readme.declarations(
            lang.text("Output", "Выходы"),
            topic_columns,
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

    fn commands(&mut self, title: &str, fields: &Map<String, Value>) {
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
            self.heading(3, title);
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
