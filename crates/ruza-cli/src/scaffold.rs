use serde::Serialize;
use std::{collections::BTreeMap, path::Path};

#[derive(Serialize)]
struct Package {
    name: String,
    version: &'static str,
    edition: &'static str,
    #[serde(rename = "rust-version")]
    rust_version: &'static str,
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

/// Creates an application project. It depends on the crates.io release that matches this binary,
/// or on the crates in `sdk_path`, a local checkout of the repository.
pub async fn create(
    path: &Path,
    sdk_path: Option<&Path>,
) -> Result<(), Box<dyn std::error::Error>> {
    if path.exists() {
        return Err("target path already exists, refusing to overwrite".into());
    }
    let sdk_crate = |name: &str| -> Result<Dependency, String> {
        let Some(root) = sdk_path else {
            return Ok(Dependency::Version(env!("CARGO_PKG_VERSION")));
        };
        let directory = root.join("crates").join(name);
        let path = directory
            .canonicalize()
            .map_err(|error| format!("cannot use {}: {error}", directory.display()))?;
        Ok(Dependency::Path {
            path: path.to_string_lossy().into_owned(),
        })
    };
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
    dependencies.insert("ruza", sdk_crate("ruza")?);
    dependencies.insert("ruza-server", sdk_crate("ruza-server")?);
    // Tool types derive `JsonSchema`, so this must be the major version the SDK uses.
    dependencies.insert("schemars", Dependency::Version("1"));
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
            rust_version: env!("CARGO_PKG_RUST_VERSION"),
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
    // rustup then installs a compiler that is new enough for the SDK, whatever the default is.
    let toolchain = match sdk_path {
        Some(root) => tokio::fs::read_to_string(root.join("rust-toolchain.toml")).await?,
        None => concat!(
            "[toolchain]\nchannel = \"",
            env!("CARGO_PKG_RUST_VERSION"),
            "\"\nprofile = \"minimal\"\ncomponents = [\"rustfmt\", \"clippy\"]\n"
        )
        .into(),
    };
    tokio::fs::write(path.join("rust-toolchain.toml"), toolchain).await?;
    // The database holds conversations and tool results.
    tokio::fs::write(path.join(".gitignore"), "/target\n/ruza.db*\n").await?;
    Ok(())
}

/// The application's `main.rs`. `tests/template.rs` compiles it against this version of the SDK.
const SOURCE: &str = include_str!("../template/main.rs");
