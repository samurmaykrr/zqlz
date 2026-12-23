use anyhow::{Context, Result};
use rusqlite::Connection;
use std::path::{Path, PathBuf};

pub mod credentials;

pub use rusqlite;

pub struct InternalStorage {
    path: PathBuf,
}

impl InternalStorage {
    pub fn open(path: impl Into<PathBuf>) -> Result<Self> {
        let path = path.into();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("Failed to create directory {}", parent.display()))?;
        }
        Ok(Self { path })
    }

    /// A directory that cannot be created is not fatal here: opening the database then fails
    /// with the reason, which callers report instead of refusing to start.
    pub fn for_config_file(file_name: &str) -> Result<Self> {
        let config_dir = match zqlz_core::paths::ensure_private_config_dir() {
            Ok(config_dir) => config_dir,
            Err(error) => {
                tracing::warn!(%error, "could not create the ZQLZ config directory");
                zqlz_core::paths::config_dir()
                    .context("Failed to get canonical ZQLZ config directory")?
            }
        };
        Ok(Self {
            path: config_dir.join(file_name),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn connect(&self) -> Result<Connection> {
        let connection = Connection::open(&self.path)
            .with_context(|| format!("Failed to open database at {}", self.path.display()))?;
        zqlz_core::paths::restrict_file(&self.path);
        Ok(connection)
    }
}
