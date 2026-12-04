use super::Case;

mod api_e2e_setup;
mod backend_storage;
mod data_pipe_storage;
mod fixture_git;
mod git_revisions;
mod http_metrics;
mod telegram_transport;

pub(super) const SUITES: &[&[Case]] = &[
    api_e2e_setup::CASES,
    backend_storage::CASES,
    backend_storage::data_pipe_regression::CASES,
    backend_storage::firmware_regression::CASES,
    data_pipe_storage::CASES,
    git_revisions::CASES,
    http_metrics::CASES,
    telegram_transport::CASES,
];
