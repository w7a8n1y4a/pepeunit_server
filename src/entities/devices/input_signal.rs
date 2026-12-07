use uuid::Uuid;

pub struct InputSignal {
    pub uuid: Uuid,
    pub name: String,
    pub payload: String,
}
