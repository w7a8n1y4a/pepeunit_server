#[path = "../tests/api_e2e/suite.rs"]
mod api_e2e;
mod api_e2e_jobs;
pub mod application;
pub mod data_pipe;
mod federation_jobs;
mod firmware_jobs;
mod http;
mod lifecycle;
mod logging;
mod migration_files;
mod migrations;
mod monitoring_jobs;
mod notification_jobs;
mod repository_jobs;
mod resource_meter;
mod settings;
pub mod telegram_jobs;
