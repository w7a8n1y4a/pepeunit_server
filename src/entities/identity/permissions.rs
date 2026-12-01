use serde::Serialize;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum PermissionEntity {
    User,
    Unit,
    #[serde(rename = "UnitIO")]
    UnitIo,
}

#[derive(Clone, Copy)]
pub enum GrantHolder {
    User(Uuid),
    Unit(Uuid),
}

#[derive(Clone, Copy)]
pub enum DeviceResource {
    Unit(Uuid),
    UnitIo(Uuid),
}

pub struct ResourceOwners {
    pub creator: Uuid,
    pub unit: Uuid,
}

pub struct PermissionGrant {
    pub uuid: Uuid,
    pub holder: GrantHolder,
    pub resource: DeviceResource,
}

impl PermissionEntity {
    pub const ALL: [Self; 3] = [Self::User, Self::Unit, Self::UnitIo];

    pub fn as_wire(self) -> &'static str {
        match self {
            Self::User => "User",
            Self::Unit => "Unit",
            Self::UnitIo => "UnitIO",
        }
    }

    pub fn from_wire(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.as_wire() == value)
    }

    pub fn holder(self, uuid: Uuid) -> Option<GrantHolder> {
        match self {
            Self::User => Some(GrantHolder::User(uuid)),
            Self::Unit => Some(GrantHolder::Unit(uuid)),
            Self::UnitIo => None,
        }
    }

    pub fn resource(self, uuid: Uuid) -> Option<DeviceResource> {
        match self {
            Self::Unit => Some(DeviceResource::Unit(uuid)),
            Self::UnitIo => Some(DeviceResource::UnitIo(uuid)),
            Self::User => None,
        }
    }
}

impl GrantHolder {
    pub fn kind(self) -> PermissionEntity {
        match self {
            Self::User(_) => PermissionEntity::User,
            Self::Unit(_) => PermissionEntity::Unit,
        }
    }

    pub fn uuid(self) -> Uuid {
        match self {
            Self::User(uuid) | Self::Unit(uuid) => uuid,
        }
    }
}

impl DeviceResource {
    pub fn kind(self) -> PermissionEntity {
        match self {
            Self::Unit(_) => PermissionEntity::Unit,
            Self::UnitIo(_) => PermissionEntity::UnitIo,
        }
    }

    pub fn uuid(self) -> Uuid {
        match self {
            Self::Unit(uuid) | Self::UnitIo(uuid) => uuid,
        }
    }
}

impl ResourceOwners {
    pub fn owns(&self, holder: GrantHolder) -> bool {
        match holder {
            GrantHolder::User(uuid) => self.creator == uuid,
            GrantHolder::Unit(uuid) => self.unit == uuid,
        }
    }
}
