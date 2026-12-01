use chrono::NaiveDateTime;
use uuid::Uuid;

use super::{UserRole, UserStatus};

pub struct UserProfile {
    pub uuid: Uuid,
    pub icon_uuid: Uuid,
    pub role: UserRole,
    pub status: UserStatus,
    pub login: Option<String>,
    pub telegram_chat_id: Option<String>,
    pub public_key: String,
    pub hash_public_key: String,
    pub grafana_org_name: Uuid,
    pub grafana_org_id: Option<String>,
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
            grafana_org_name: Uuid::new_v4(),
            grafana_org_id: None,
            create_datetime,
        }
    }
}
