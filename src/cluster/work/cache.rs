//! Disposable worker data only. Active files and pending results live under jobs/.
use std::{
    fs,
    path::{Path, PathBuf},
    time::SystemTime,
};

use anyhow::Result;
use walkdir::WalkDir;

use super::{control, remove_all};
use crate::{
    cluster::{files::space, resources::Offer},
    output::bytes,
};

const GB: u64 = 1_000_000_000;

pub(super) fn limit(dir: &Path, gb: Option<u32>) -> Result<u64> {
    Ok(match gb {
        Some(n) => u64::from(n) * GB,
        None => (space(dir)?.1 / 10).min(50 * GB),
    })
}

struct Entry {
    path: PathBuf,
    modified: SystemTime,
    size: Option<u64>,
    workspace: bool,
}

// A workspace is one eviction unit. Never walk through a job-created link.
fn workspace_bytes(path: &Path) -> Option<u64> {
    let mut total = 0u64;
    for child in WalkDir::new(path).follow_root_links(false) {
        let child = child.ok()?;
        if child.file_type().is_file() {
            total = total.checked_add(child.metadata().ok()?.len())?;
        }
    }
    Some(total)
}

fn entries(dir: &Path, measure: bool) -> Result<Vec<Entry>> {
    let mut found = Vec::new();
    for (name, depth) in [("files", 2), ("workspaces", 1)] {
        let root = dir.join(name);
        if !root.try_exists()? {
            continue;
        }
        for item in WalkDir::new(root).follow_root_links(false).min_depth(depth).max_depth(depth) {
            // Live inspection can race a rename into a job or an eviction.
            let (item, meta) = match item.and_then(|item| item.metadata().map(|meta| (item, meta))) {
                Ok(pair) => pair,
                Err(e) if e.io_error().is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) => continue,
                Err(e) => return Err(e.into()),
            };
            let workspace = name == "workspaces";
            let size = if !workspace {
                Some(meta.len())
            } else if measure {
                workspace_bytes(item.path())
            } else {
                None
            };
            found.push(Entry { path: item.into_path(), modified: meta.modified()?, size, workspace });
        }
    }
    Ok(found)
}

/// The supervisor never starts a preparation while trimming.
pub(super) fn trim(dir: &Path, target: u64) -> Result<()> {
    let trash = dir.join("discarded-workspace");
    remove_all(&trash)?;
    let mut items = entries(dir, target > 0)?;
    let mut used = items.iter().filter_map(|e| e.size).map(u128::from).sum::<u128>();
    let target = u128::from(target);
    if target > 0 && used <= target && items.iter().all(|e| e.size.is_some()) {
        return Ok(());
    }
    // A job can leave unreadable directories. Discard those builds first
    // so they cannot disable trimming or force out other usable entries.
    items.sort_unstable_by_key(|e| (e.size.is_some(), e.modified));
    for item in items {
        if item.size.is_some() && target > 0 && used <= target {
            break;
        }
        if item.workspace {
            fs::rename(item.path, &trash)?;
            remove_all(&trash)?;
        } else {
            fs::remove_file(item.path)?;
        }
        used -= u128::from(item.size.unwrap_or_default());
    }
    Ok(())
}

pub(in crate::cluster) fn show(dir: &Path, clear: bool) -> Result<()> {
    let _lock = clear.then(|| control::idle(dir)).transpose()?;
    if clear {
        // An interrupted clear must never leave a partially deleted build eligible.
        let trash = dir.join("discarded-workspace");
        remove_all(&trash)?;
        let idle = dir.join("workspaces");
        if idle.try_exists()? {
            fs::rename(idle, &trash)?;
            fs::File::open(dir)?.sync_all()?;
            remove_all(&trash)?;
        }
        remove_all(&dir.join("files"))?;
    }
    let target = limit(dir, Offer::default().resolve(dir)?.cache_gb)?;
    let items = entries(dir, true)?;
    let total = |workspace| {
        items
            .iter()
            .filter(|e| e.workspace == workspace)
            .try_fold(0u64, |n, e| n.checked_add(e.size?))
            .map_or_else(|| "unknown".to_string(), bytes)
    };
    println!("Cached files  {}", total(false));
    println!("Idle workspaces  {}", total(true));
    println!("Saved cache target  {}", bytes(target));
    Ok(())
}

#[test]
fn budget_reclaims_recent_files_and_whole_workspaces_but_never_jobs() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let dir = tmp.path();
    assert_eq!(limit(dir, None)?, (space(dir)?.1 / 10).min(50 * GB));
    assert_eq!(limit(dir, Some(100))?, 100 * GB);
    assert_eq!(limit(dir, Some(0))?, 0);
    for folder in ["files/new", "workspaces/name", "jobs/job"] {
        fs::create_dir_all(dir.join(folder))?;
        fs::write(dir.join(folder).join("data"), "hello")?;
    }
    std::os::unix::fs::symlink(dir.join("jobs"), dir.join("workspaces/name/link"))?;
    let part = dir.join("files/new/data");
    fs::File::open(&part)?.set_modified(SystemTime::UNIX_EPOCH)?;
    trim(dir, 5)?;
    assert!(!part.exists());
    assert!(dir.join("workspaces/name/data").exists());
    trim(dir, 0)?;
    assert!(!dir.join("workspaces/name").exists());
    assert!(dir.join("jobs/job/data").exists());
    Ok(())
}

#[test]
fn unreadable_build_does_not_prevent_trimming_the_rest_of_the_cache() -> Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir()?;
    let dir = tmp.path();
    let private = dir.join("workspaces/old/private");
    for folder in ["files/new", "jobs/pending"] {
        fs::create_dir_all(dir.join(folder))?;
        fs::write(dir.join(folder).join("data"), "hello")?;
    }
    for target in [1, 0] {
        fs::create_dir_all(&private)?;
        fs::write(private.join("data"), "large")?;
        fs::set_permissions(&private, fs::Permissions::from_mode(0o000))?;
        show(dir, false)?;
        assert!(private.exists());
        trim(dir, target)?;
        assert!(!dir.join("workspaces/old").exists());
        assert!(!dir.join("files/new/data").exists());
        assert_eq!(fs::read(dir.join("jobs/pending/data"))?, b"hello");
    }
    Ok(())
}
