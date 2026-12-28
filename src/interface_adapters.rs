pub mod federation;
pub mod federation_links;
pub mod inbound;
pub mod instance_settings;
pub mod outbound;
pub mod publication;

const FEDERATION_VERSIONS_METRIC: &str = "pepeunit_federation_instances_by_version";
const FEDERATION_SOURCE_LABEL: &str = "pepeunit_instance";
