mod encoding;
mod field;
mod marks;
mod mask;

use std::io::Cursor;

use anyhow::{Context, Result};
use openssl::hash::{MessageDigest, hash};

use self::field::{Field, Ink};
use crate::entities::identity::icons::IconContent;
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::identity::icons::IconImages;

type Rgb = [u8; 3];
const SIDE: usize = IconContent::SIDE;
const PNG_SIGNATURE: &[u8; 8] = b"\x89PNG\r\n\x1a\n";

#[derive(Clone, Copy)]
pub struct PngIcons;

impl IconImages for PngIcons {
    async fn generate(&self, seed: String) -> Result<IconContent> {
        tokio::task::spawn_blocking(move || Self::render(&seed))
            .await
            .context("Join default icon rendering")?
    }

    async fn read(&self, content: Vec<u8>) -> Result<IconContent, ApplicationError> {
        tokio::task::spawn_blocking(move || {
            Self::validate(&content)?;
            Self::content(content).map_err(ApplicationError::from)
        })
        .await
        .context("Join icon decoding")?
    }
}

impl PngIcons {
    pub fn render(seed: &str) -> Result<IconContent> {
        let mut ink = Ink::new(seed);
        let field = Field::new(&mut ink);
        let mut pixels = field.render();
        marks::paint(&mut pixels, &mut ink, field.colors);
        Self::content(encoding::encode(pixels)?)
    }

    fn validate(content: &[u8]) -> Result<(), Fault> {
        if content.len() < 24
            || !content.starts_with(PNG_SIGNATURE)
            || content[8..16] != *b"\0\0\0\x0dIHDR"
        {
            return Err(Self::invalid());
        }
        let dimension = (SIDE as u32).to_be_bytes();
        if content[16..20] != dimension || content[20..24] != dimension {
            return Err(Fault::invalid(
                ErrorCode::IconWrongSize,
                "Image must be 192x192 px",
            ));
        }
        let decoder = png::Decoder::new(Cursor::new(content));
        let mut reader = decoder.read_info().map_err(|_| Self::invalid())?;
        if reader
            .info()
            .animation_control
            .is_some_and(|animation| animation.num_frames != 1)
        {
            return Err(Self::invalid());
        }
        let size = reader.output_buffer_size().ok_or_else(Self::invalid)?;
        reader
            .next_frame(&mut vec![0; size])
            .map_err(|_| Self::invalid())?;
        Ok(())
    }

    fn content(png: Vec<u8>) -> Result<IconContent> {
        let md5 = hash(MessageDigest::md5(), &png).context("Hash PNG icon")?;
        let image_hash = md5.iter().map(|byte| format!("{byte:02x}")).collect();
        Ok(IconContent { png, image_hash })
    }

    fn invalid() -> Fault {
        Fault::invalid(ErrorCode::IconNotPng, "Image is not a PNG")
    }
}
