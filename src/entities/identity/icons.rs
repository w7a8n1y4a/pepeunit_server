use chrono::NaiveDateTime;
use uuid::Uuid;

pub struct IconContent {
    pub png: Vec<u8>,
    pub image_hash: String,
}

pub struct IconMetadata {
    pub uuid: Uuid,
    pub size: i32,
    pub image_hash: String,
    pub create_datetime: NaiveDateTime,
}

#[derive(Clone, Copy)]
pub struct IconTarget {
    pub uuid: Uuid,
    pub kind: IconTargetKind,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum IconTargetKind {
    User,
    Unit,
    UnitGroup,
    Instance,
}

impl IconContent {
    pub const SIDE: usize = 192;
    pub const MAX_BYTES: usize = 128 * 1024;
}

impl IconTargetKind {
    pub const ALL: [Self; 4] = [Self::User, Self::Unit, Self::UnitGroup, Self::Instance];

    pub fn as_wire(self) -> &'static str {
        match self {
            Self::User => "User",
            Self::Unit => "Unit",
            Self::UnitGroup => "UnitGroup",
            Self::Instance => "Instance",
        }
    }

    pub fn from_wire(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.as_wire() == value)
    }
}
