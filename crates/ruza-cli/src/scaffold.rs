use serde::Serialize;
use std::{collections::BTreeMap, path::Path};

#[derive(Serialize)]
struct Package {
    name: String,
    version: &'static str,
    edition: &'static str,
}

#[derive(Serialize)]
#[serde(untagged)]
enum Dependency {
    Version(&'static str),
    Path {
        path: String,
    },
    WithFeatures {
        version: &'static str,
        features: Vec<&'static str>,
    },
}

#[derive(Serialize)]
struct BuildProfile {
    debug: u8,
    incremental: bool,
}

#[derive(Serialize)]
struct Profiles {
    dev: BuildProfile,
    test: BuildProfile,
}

#[derive(Serialize)]
struct Manifest {
    package: Package,
    dependencies: BTreeMap<&'static str, Dependency>,
    workspace: BTreeMap<String, String>,
    profile: Profiles,
}

pub async fn create(path: &Path, sdk_path: &Path) -> Result<(), Box<dyn std::error::Error>> {
    if path.exists() {
        return Err("target path already exists, refusing to overwrite".into());
    }
    let sdk_root = sdk_path.canonicalize()?;
    let sdk = if sdk_root.join("crates/ruza").exists() {
        sdk_root
    } else if sdk_root.join("oss/crates/ruza").exists() {
        sdk_root.join("oss").canonicalize()?
    } else {
        sdk_root
    };
    let core = sdk.join("crates/ruza").canonicalize()?;
    let server = sdk.join("crates/ruza-server").canonicalize()?;
    let name = path
        .file_name()
        .and_then(|v| v.to_str())
        .ok_or("invalid project path")?
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '-'
            }
        })
        .collect::<String>();
    let name = if name.is_empty() || !name.starts_with(|c: char| c.is_ascii_alphabetic()) {
        format!("ruza-{name}")
    } else {
        name
    };
    let mut dependencies = BTreeMap::new();
    dependencies.insert(
        "ruza",
        Dependency::Path {
            path: core.to_string_lossy().into_owned(),
        },
    );
    dependencies.insert(
        "ruza-server",
        Dependency::Path {
            path: server.to_string_lossy().into_owned(),
        },
    );
    dependencies.insert("schemars", Dependency::Version("0.8"));
    dependencies.insert(
        "serde",
        Dependency::WithFeatures {
            version: "1",
            features: vec!["derive"],
        },
    );
    dependencies.insert("serde_json", Dependency::Version("1"));
    dependencies.insert(
        "tokio",
        Dependency::WithFeatures {
            version: "1",
            features: vec!["full"],
        },
    );
    let manifest = Manifest {
        package: Package {
            name,
            version: "0.1.0",
            edition: "2024",
        },
        dependencies,
        workspace: BTreeMap::new(),
        profile: Profiles {
            dev: BuildProfile {
                debug: 0,
                incremental: false,
            },
            test: BuildProfile {
                debug: 0,
                incremental: false,
            },
        },
    };
    tokio::fs::create_dir_all(path.join("src")).await?;
    tokio::fs::write(path.join("Cargo.toml"), toml::to_string(&manifest)?).await?;
    tokio::fs::write(path.join("src/main.rs"), SOURCE).await?;
    tokio::fs::copy(
        sdk.join("rust-toolchain.toml"),
        path.join("rust-toolchain.toml"),
    )
    .await?;
    Ok(())
}

const SOURCE: &str = r#"use std::sync::Arc;
use ruza::{Registry, Runtime, Workflow, WorkflowNode};
use ruza_server::{ServerConfig, serve};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut registry = Registry::new();
    registry.register_tool::<String, String, _>("echo", "1", false, |_, input| Ok(input))?;
    registry.register_workflow(Workflow::new(
        "echo",
        "1",
        WorkflowNode::tool("echo", "echo"),
    ))?;
    let database = std::env::var("RUZA_DATABASE").unwrap_or_else(|_| "ruza.db".into());
    let runtime = Arc::new(Runtime::open(database, registry).await?);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:4111").await?;
    serve(listener, runtime, ServerConfig::default()).await?;
    Ok(())
}
"#;
