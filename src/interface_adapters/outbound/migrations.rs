use anyhow::{Result, ensure};

pub(crate) struct Revision {
    pub id: &'static str,
    pub up: &'static str,
    pub down: &'static str,
}

impl Revision {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.up.trim().is_empty() && !self.down.trim().is_empty(),
            "Migration {} requires both upgrade and rollback SQL",
            self.id
        );
        Ok(())
    }

    pub fn verify_id(&self, id: &str) -> Result<()> {
        ensure!(
            id == self.id,
            "Unexpected migration {id}, expected {}",
            self.id
        );
        Ok(())
    }
}
