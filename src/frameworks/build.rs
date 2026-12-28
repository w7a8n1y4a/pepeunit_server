mod migration_files;

use std::env;
use std::error::Error;
use std::fmt::Write;
use std::fs;
use std::path::PathBuf;

use migration_files::Backend;

fn main() -> Result<(), Box<dyn Error>> {
    let root = PathBuf::from(env::var("CARGO_MANIFEST_DIR")?);
    let output = PathBuf::from(env::var("OUT_DIR")?);
    let proto = "src/interface_adapters/federation/federation.proto";
    println!("cargo:rerun-if-changed={proto}");
    tonic_prost_build::configure()
        .compile_protos(&[proto], &["src/interface_adapters/federation"])?;
    for backend in Backend::ALL {
        println!("cargo:rerun-if-changed={}", backend.directory());
        let sources = backend.sources(&root)?;
        if sources.is_empty() {
            return Err(format!("{} has no migrations", backend.directory()).into());
        }
        let mut catalog = String::from("&[\n");
        for id in sources {
            writeln!(
                catalog,
                "    Revision {{ id: {:?}, up: include_str!({:?}), down: include_str!({:?}) }},",
                id,
                backend.file(&root, &id, "up"),
                backend.file(&root, &id, "down")
            )?;
        }
        catalog.push_str("]\n");
        let filename = match backend {
            Backend::Postgres => "postgres_migrations.rs",
            Backend::ClickHouse => "clickhouse_migrations.rs",
        };
        fs::write(output.join(filename), catalog)?;
    }
    Ok(())
}
