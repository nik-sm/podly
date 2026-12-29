//! Small files that are replaced as a whole.
use std::{fs, io::Write, os::unix::fs::PermissionsExt, path::Path};

use anyhow::{Context, Result};
use serde::{Serialize, de::DeserializeOwned};

pub(crate) fn write_json<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let parent = path.parent().with_context(|| format!("path has no parent: {}", path.display()))?;
    fs::create_dir_all(parent)?;
    // Match fs::write permissions, subject to umask.
    let mut tmp = tempfile::Builder::new().permissions(fs::Permissions::from_mode(0o666)).tempfile_in(parent)?;
    tmp.write_all(&serde_json::to_vec_pretty(value)?)
        .with_context(|| format!("write temp {}", tmp.path().display()))?;
    // Surface delayed writeback errors before the name becomes authoritative.
    tmp.as_file().sync_all()?;
    tmp.persist(path).map_err(|e| e.error).with_context(|| format!("atomic rename to {}", path.display()))?;
    Ok(())
}

pub(crate) fn read_json<T: DeserializeOwned>(path: &Path) -> Result<T> {
    let bytes = fs::read(path).with_context(|| format!("read {}", path.display()))?;
    serde_json::from_slice(&bytes).with_context(|| format!("parse JSON {}", path.display()))
}

/// PIDs and timestamps can coincide across container starts.
pub(crate) fn random_id() -> Result<String> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(|e| anyhow::anyhow!("cannot generate a random ID: {e}"))?;
    Ok(format!("{:032x}", u128::from_le_bytes(bytes)))
}
