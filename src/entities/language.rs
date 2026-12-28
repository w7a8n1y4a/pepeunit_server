mod diagnostics;
mod errors;
mod notices;
pub mod telegram;
pub mod transfer;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Language {
    #[default]
    En,
    Ru,
}

impl Language {
    pub const CODES: [&'static str; 2] = ["ru", "en"];

    pub fn from_code(code: Option<&str>) -> Self {
        match code {
            Some("ru") => Self::Ru,
            _ => Self::En,
        }
    }

    pub const fn text<'a>(self, en: &'a str, ru: &'a str) -> &'a str {
        match self {
            Self::En => en,
            Self::Ru => ru,
        }
    }
}
