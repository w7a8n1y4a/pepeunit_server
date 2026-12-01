use std::sync::Arc;

use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Multipart, State, multipart::MultipartRejection},
    http::{HeaderMap, header},
    response::{IntoResponse, Response},
    routing::post,
};

use super::{ApiError, session, upload};
use crate::use_cases::{
    devices::manifest::{
        ManifestDocumentation, ManifestDocuments, ManifestIssue, ManifestUpload, PreviewManifest,
        ReadManifestDocumentation,
    },
    errors::ApplicationError,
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
                &format!("{prefix}/unit_manifests/validate"),
                post(Self::validate),
            )
            .route(
                &format!("{prefix}/unit_manifests/readme"),
                post(Self::readme),
            )
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::new(self))
    }

    async fn validate(
        State(api): State<Arc<Self>>,
        headers: HeaderMap,
        form: Result<Multipart, MultipartRejection>,
    ) -> Result<Json<Vec<ManifestIssue>>, ApiError> {
        session(&api.identity, &headers).await?;
        let content = Self::upload(form).await?;
        Ok(Json(
            api.preview
                .execute(content)
                .await
                .map_err(ApplicationError::from)?,
        ))
    }

    async fn readme(
        State(api): State<Arc<Self>>,
        headers: HeaderMap,
        form: Result<Multipart, MultipartRejection>,
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let content = Self::upload(form).await?;
        let documentation = api.readme.execute(&identity.agent, content).await?;
        let markup = ManifestReadme::render(documentation).map_err(ApplicationError::from)?;
        Ok((
            [(header::CONTENT_TYPE, "text/markdown; charset=utf-8")],
            markup,
        )
            .into_response())
    }

    async fn upload(form: Result<Multipart, MultipartRejection>) -> Result<Vec<u8>, ApiError> {
        upload::file(form, "file", Some(ManifestUpload::MAX_BYTES + 1)).await
    }
}

#[derive(Default)]
struct ManifestReadme {
    lines: Vec<String>,
}

impl ManifestReadme {
    fn render(document: ManifestDocumentation) -> Result<String> {
        let mut readme = Self::default();
        let search = document.search;
        readme.heading(1, &search.name);
        readme.paragraph(search.description.trim_end());
        readme.lines.extend([
            "Parameter | Implementation".into(),
            "-- | --".into(),
            format!("Type | {}", search.unit_type),
            format!("Execution type | {}", search.execution_type),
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
        for (title, fields) in [
            ("Environment", document.env),
            ("Input", document.input),
            ("Output", document.output),
        ] {
            if !fields.is_empty() {
                readme.heading(2, title);
                readme.lines.push("```json".into());
                readme.lines.push(
                    serde_json::to_string_pretty(&fields)
                        .context("Render manifest declarations as JSON")?,
                );
                readme.paragraph("```");
            }
        }
        Ok(format!("{}\n", readme.lines.join("\n").trim_end()))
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
