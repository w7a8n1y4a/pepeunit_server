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
    pub telegram_chat_id: Option<String>,
    pub public_key: String,
    pub hash_public_key: String,
    pub create_datetime: NaiveDateTime,
}

impl UserProfile {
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
            telegram_chat_id: None,
            public_key,
            hash_public_key,
            create_datetime,
        }
    }
}
