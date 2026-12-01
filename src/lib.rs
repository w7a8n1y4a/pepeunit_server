pub mod entities;
pub mod frameworks;
pub mod interface_adapters;
pub mod use_cases;

#[cfg(test)]
#[path = "../tests/unit/data_pipe.rs"]
mod data_pipe_unit;

#[cfg(test)]
#[path = "../tests/unit/firmware_environment.rs"]
mod firmware_environment;

#[cfg(test)]
#[path = "../tests/unit/message_processing.rs"]
mod message_processing;

#[cfg(test)]
#[path = "../tests/unit/public_contracts.rs"]
mod public_contracts;
