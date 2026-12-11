use super::Case;
use super::api_e2e::mqtt_load;

mod dashboards;
mod data_pipe;
mod datapipe_writer;
mod federation;
mod firmware_environment;
mod instance_dashboard;
mod instance_resources;
mod message_processing;
mod public_contracts;

pub(super) const SUITES: &[&[Case]] = &[
    dashboards::CASES,
    data_pipe::CASES,
    datapipe_writer::CASES,
    federation::CASES,
    firmware_environment::CASES,
    instance_dashboard::CASES,
    instance_resources::CASES,
    message_processing::CASES,
    mqtt_load::tests::CASES,
    public_contracts::CASES,
];
