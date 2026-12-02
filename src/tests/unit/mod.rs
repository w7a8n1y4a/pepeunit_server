use super::Case;

mod data_pipe;
mod datapipe_writer;
mod firmware_environment;
mod message_processing;
mod public_contracts;

pub(super) const SUITES: &[&[Case]] = &[
    data_pipe::CASES,
    datapipe_writer::CASES,
    firmware_environment::CASES,
    message_processing::CASES,
    public_contracts::CASES,
];
