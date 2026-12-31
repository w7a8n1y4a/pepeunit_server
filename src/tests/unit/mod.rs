use super::Case;
use super::api_e2e::mqtt_load;

mod account_migration;
mod billing;
mod dashboards;
mod data_pipe;
mod datapipe_writer;
mod ethereum;
mod ethereum_rpc;
mod federation;
mod federation_links;
mod firmware_environment;
mod instance_dashboard;
mod instance_resources;
mod message_processing;
mod notifications;
mod public_contracts;

pub(super) const SUITES: &[&[Case]] = &[
    account_migration::CASES,
    billing::CASES,
    ethereum::CASES,
    ethereum_rpc::CASES,
    dashboards::CASES,
    data_pipe::CASES,
    datapipe_writer::CASES,
    federation::CASES,
    federation_links::CASES,
    firmware_environment::CASES,
    instance_dashboard::CASES,
    instance_resources::CASES,
    message_processing::CASES,
    mqtt_load::tests::CASES,
    notifications::CASES,
    public_contracts::CASES,
];
