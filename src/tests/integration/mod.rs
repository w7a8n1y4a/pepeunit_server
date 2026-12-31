use super::Case;

mod api_e2e_setup;
mod backend_storage;
mod data_pipe_storage;
mod http_limits;
mod http_metrics;
mod repository_tags;
mod telegram_transport;

pub(super) const SUITES: &[&[Case]] = &[
    api_e2e_setup::CASES,
    backend_storage::units::CASES,
    backend_storage::unit_search::CASES,
    backend_storage::reports::CASES,
    backend_storage::publication::CASES,
    backend_storage::settings::CASES,
    backend_storage::dashboards::CASES,
    backend_storage::accounts::CASES,
    backend_storage::billing::CASES,
    backend_storage::ethereum::CASES,
    backend_storage::repositories::CASES,
    backend_storage::notifications::CASES,
    backend_storage::account_migration::CASES,
    backend_storage::telegram_language::CASES,
    backend_storage::data_pipe_regression::CASES,
    backend_storage::emqx::CASES,
    backend_storage::federation_links::negotiation::CASES,
    backend_storage::federation_links::delivery::CASES,
    backend_storage::federation_links::signed::CASES,
    backend_storage::federation_grpc::CASES,
    backend_storage::firmware_regression::CASES,
    data_pipe_storage::CASES,
    repository_tags::CASES,
    http_metrics::CASES,
    http_limits::CASES,
    telegram_transport::CASES,
];
