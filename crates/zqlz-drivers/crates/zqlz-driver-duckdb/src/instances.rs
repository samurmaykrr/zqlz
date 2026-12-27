//! One database instance for each file this process has open.
//!
//! DuckDB's file lock keeps other processes out, but not a second instance in this one (on
//! Windows it keeps that out too, so a second connection would fail). Two instances do not see
//! each other's changes and overwrite them, so every connection to a file shares one.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, LazyLock, Weak};

use parking_lot::Mutex;
use zqlz_core::{Result, ZqlzError};

use crate::connection::duckdb_error;

static OPEN: LazyLock<Mutex<HashMap<PathBuf, Weak<Instance>>>> = LazyLock::new(Mutex::default);

/// An open database file, for as long as a connection holds on to it.
pub(crate) struct Instance {
    /// Never queried, only cloned: a connection that runs statements would block the others.
    connection: Mutex<duckdb::Connection>,
    read_only: bool,
    encryption_key: Option<String>,
    /// What has been loaded and attached, which every connection of the instance then sees.
    pub setup: Mutex<Option<Vec<String>>>,
}

/// How to open a file that is not open yet.
pub(crate) struct Opening<'a> {
    pub path: &'a str,
    pub read_only: bool,
    pub encryption_key: Option<&'a str>,
}

/// Connects to the file's instance, which `open` makes if there is none.
pub(crate) fn connect(
    opening: &Opening,
    open: impl FnOnce() -> Result<duckdb::Connection>,
) -> Result<(duckdb::Connection, Arc<Instance>)> {
    let mut instances = OPEN.lock();
    instances.retain(|_, instance| instance.strong_count() > 0);
    let present = instances
        .get(&identity(opening.path))
        .and_then(Weak::upgrade)
        // One opened for reading cannot be written through.
        .filter(|instance| opening.read_only || !instance.read_only);
    if let Some(instance) = present {
        if instance.encryption_key.as_deref() != opening.encryption_key {
            return Err(ZqlzError::Connection(
                "This file is already open with another encryption key".to_string(),
            ));
        }
        let connection = instance
            .connection
            .lock()
            .try_clone()
            .map_err(duckdb_error)?;
        return Ok((connection, instance));
    }

    let anchor = open()?;
    let connection = anchor.try_clone().map_err(duckdb_error)?;
    let instance = Arc::new(Instance {
        connection: Mutex::new(anchor),
        read_only: opening.read_only,
        encryption_key: opening.encryption_key.map(ToString::to_string),
        setup: Mutex::default(),
    });
    // The file exists by now, so links in its path can be followed.
    instances.insert(identity(opening.path), Arc::downgrade(&instance));
    Ok((connection, instance))
}

/// Whether another connection has the file open.
pub(crate) fn is_open(path: &str) -> bool {
    OPEN.lock()
        .get(&identity(path))
        .is_some_and(|instance| instance.strong_count() > 0)
}

/// The same for every spelling of a path to one file. An address is its own identity.
fn identity(path: &str) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| PathBuf::from(path))
}
