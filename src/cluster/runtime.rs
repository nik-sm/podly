//! A job can choose a container path, but never a worker path or a Podman option.
use std::{collections::BTreeSet, path::Path};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};

use super::volume::Volume;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Runtime {
    pub mounts: Vec<String>,
    pub shm_size: Option<String>,
    pub direct: Option<Direct>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Direct {
    /// None keeps the image's entrypoint.
    pub program: Option<String>,
    pub args: Vec<String>,
}

fn mount(text: &str) -> Result<(&str, &str)> {
    let (source, target) = text.split_once(':').context("use --mount SOURCE:/absolute/path")?;
    ensure!(
        matches!(source, "input" | "worktree" | "output" | "tmp" | "shared/data" | "shared/output" | "shared-output"),
        "invalid mount source {source:?}. Use input, worktree, output, tmp, shared/data, shared/output or shared-output"
    );
    let path = target.strip_prefix('/').context("mount destination must be absolute")?;
    ensure!(
        super::after::relative(path) && !target.contains([',', '\\']) && !target.contains(char::is_control),
        "invalid mount destination {target:?}"
    );
    ensure!(
        !matches!(path.split('/').next(), Some("proc" | "dev" | "sys" | "job" | "shared" | "shared-output")),
        "mount destination {target:?} is reserved"
    );
    Ok((source, target))
}

impl Runtime {
    pub fn check(&self) -> Result<()> {
        if let Some(size) = &self.shm_size {
            let digits = size.strip_suffix(['b', 'k', 'm', 'g', 'B', 'K', 'M', 'G']).unwrap_or(size);
            ensure!(
                digits.parse::<u64>().is_ok_and(|n| n > 0) && !digits.starts_with('+'),
                "use --shm-size 512m or another positive size"
            );
        }
        if let Some(Direct { program, args }) = &self.direct {
            if let Some(path) = program {
                // Keep the script's relative name in $0. Explicit entrypoints are absolute.
                let script = path
                    .strip_prefix("./input/")
                    .is_some_and(|name| !matches!(name, "" | "." | "..") && !name.contains('/'));
                ensure!((path.starts_with('/') || script) && !path.contains('\0'), "invalid job program path");
            }
            ensure!(args.iter().all(|a| !a.contains('\0')), "invalid argument");
        }
        let mut used = BTreeSet::new();
        for text in &self.mounts {
            let (_, target) = mount(text)?;
            ensure!(used.insert(target), "multiple mounts at {target}");
        }
        Ok(())
    }

    /// prepare_build checks the runtime before creating shared output.
    /// Check the mount sources here, once those directories exist.
    pub fn options(&self, folder: &Path, volume: Option<&Volume>, id: &str) -> Result<Vec<String>> {
        let mut options = vec![];
        if let Some(size) = &self.shm_size {
            options.push(format!("--shm-size={size}"));
        }
        for text in &self.mounts {
            let (source, target) = mount(text)?;
            let (path, mode) = match source {
                "tmp" => {
                    options.push(format!("--tmpfs={target}:rw,nosuid,nodev"));
                    continue;
                }
                "input" | "worktree" | "output" => (folder.join("files").join(source), "rw"),
                "shared/data" | "shared/output" | "shared-output" => {
                    let root = &volume.context("this worker has no shared volume")?.path;
                    match source {
                        "shared/data" => (root.join("data"), "ro"),
                        "shared/output" => (root.join("output"), "ro"),
                        _ => (root.join("output").join(id), "rw"),
                    }
                }
                _ => bail!("invalid mount source"),
            };
            ensure!(path.symlink_metadata().is_ok_and(|m| m.is_dir()), "missing or invalid mount source {source}");
            options.push(format!("--volume={}:{target}:{mode}", path.display()));
        }
        Ok(options)
    }
}

#[test]
fn only_job_directories_can_be_mounted() {
    for bad in [
        "/etc:/files",
        "output:/job",
        "input:relative",
        "worktree:/x:rw",
        "input:/etc/../job",
        "tmp:/sys/x",
        "tmp:/dev/shm",
        "shared/data:/shared-output",
        "tmp:/x,y",
        "tmp:/",
        "shared/output/other:/out",
    ] {
        assert!(mount(bad).is_err(), "{bad}");
    }
}
