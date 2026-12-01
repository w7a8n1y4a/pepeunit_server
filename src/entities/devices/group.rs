use chrono::NaiveDateTime;
use uuid::Uuid;

pub struct UnitGroup {
    pub uuid: Uuid,
    pub icon_uuid: Uuid,
    pub name: String,
    pub create_datetime: NaiveDateTime,
    pub creator_uuid: Uuid,
}
