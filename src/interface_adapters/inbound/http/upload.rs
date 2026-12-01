use axum::extract::{
    Multipart,
    multipart::{Field, MultipartRejection},
};
use serde_json::Value;

use super::{ApiError, ValidationIssue};

pub(super) async fn data_file(
    form: Result<Multipart, MultipartRejection>,
) -> Result<Vec<u8>, ApiError> {
    file(form, "data", None).await
}

pub(super) async fn file(
    form: Result<Multipart, MultipartRejection>,
    name: &'static str,
    maximum: Option<usize>,
) -> Result<Vec<u8>, ApiError> {
    let mut document = None;
    if let Ok(mut form) = form {
        while let Some(field) = form
            .next_field()
            .await
            .map_err(|_| ApiError::MalformedBody)?
        {
            if field.name() != Some(name) {
                continue;
            }
            if field.file_name().is_some() {
                let content = match maximum {
                    Some(maximum) => prefix(field, maximum).await?,
                    None => field
                        .bytes()
                        .await
                        .map_err(|_| ApiError::MalformedBody)?
                        .to_vec(),
                };
                document = Some(Ok(content));
            } else {
                let text = field.text().await.map_err(|_| ApiError::MalformedBody)?;
                document = Some(Err(ValidationIssue::new(
                    "value_error",
                    ["body", name],
                    "Value error, Expected UploadFile, received: <class 'str'>",
                    Value::from(text),
                )));
            }
        }
    }
    document
        .unwrap_or_else(|| Err(ValidationIssue::missing(["body", name], Value::Null)))
        .map_err(ValidationIssue::into_request)
}

pub(super) async fn prefix(mut field: Field<'_>, bytes: usize) -> Result<Vec<u8>, ApiError> {
    let mut content = Vec::new();
    while content.len() < bytes {
        let next = field.chunk().await.map_err(|_| ApiError::MalformedBody)?;
        let Some(chunk) = next else {
            break;
        };
        let remaining = bytes - content.len();
        content.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
    }
    Ok(content)
}
