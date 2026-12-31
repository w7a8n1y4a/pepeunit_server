use chrono::NaiveDateTime;
use uuid::Uuid;

use super::{UserRole, UserStatus};

#[derive(Clone, Copy)]
pub enum AccessChange {
    GrantAdmin,
    RevokeAdmin,
    Block,
    Unblock,
}

impl AccessChange {
    pub fn required_role(self) -> UserRole {
        match self {
            Self::GrantAdmin | Self::RevokeAdmin => UserRole::Owner,
            Self::Block | Self::Unblock => UserRole::Admin,
        }
    }

    pub fn restricts_owner(self) -> bool {
        !matches!(self, Self::Unblock)
    }
}

pub struct UserProfile {
    pub uuid: Uuid,
    pub icon_uuid: Uuid,
    pub role: UserRole,
    pub status: UserStatus,
    pub login: Option<String>,
    pub language: Option<String>,
    pub time_zone: Option<i16>,
    pub font: Option<String>,
    pub telegram_chat_id: Option<String>,
    pub public_key: String,
    pub hash_public_key: String,
    pub create_datetime: NaiveDateTime,
}

impl UserProfile {
    pub const LANGUAGES: [&str; 2] = crate::entities::language::Language::CODES;
    pub const DEFAULT_FONT: &str = "gost_type_b";
    pub const FONTS: [&str; 7] = [
        "gost_type_a",
        Self::DEFAULT_FONT,
        "fira_code",
        "lato",
        "open_sans",
        "roboto",
        "inter",
    ];
    pub const TIME_ZONES: [i16; 36] = [
        -660, -600, -570, -540, -480, -420, -360, -300, -240, -210, -180, -120, -60, 0, 60, 120,
        180, 210, 240, 270, 300, 330, 345, 360, 390, 420, 480, 540, 570, 600, 630, 660, 720, 765,
        780, 840,
    ];

    pub fn registered(
        public_key: String,
        hash_public_key: String,
        icon_uuid: Uuid,
        create_datetime: NaiveDateTime,
    ) -> Self {
        Self {
            uuid: Uuid::new_v4(),
            icon_uuid,
            role: UserRole::User,
            status: UserStatus::Active,
            login: None,
            language: None,
            time_zone: None,
            font: Some(Self::DEFAULT_FONT.into()),
            telegram_chat_id: None,
            public_key,
            hash_public_key,
            create_datetime,
        }
    }
}
