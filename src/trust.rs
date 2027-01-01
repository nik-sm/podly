//! Project settings choose an image recipe, network access and environment.
//! A coding agent can create or edit a `.podly/` from inside a sandbox.
//! So Podly keeps a copy of what the user approved on this host, and uses
//! only that copy.
use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};
use walkdir::WalkDir;

use crate::{
    config::{AppPaths, WorkspaceLocation, Written, folder_name},
    output::{notice, plain},
    runner::HostEnv,
};

#[derive(PartialEq)]
enum Item {
    Link(PathBuf),
    File { bytes: Vec<u8>, executable: bool },
}

/// Everything in a settings folder, by relative name. Read once, so that
/// what is shown, compared and used is the same.
type Files = BTreeMap<String, Item>;

/// One folder per project, replaced at each approval.
pub(crate) fn approved(paths: &AppPaths, name: &str) -> PathBuf {
    paths.state_dir.join("approved").join(name)
}

// Include every file, since a Containerfile can copy any of them.
fn read(dir: &Path) -> Result<Files> {
    let mut files = Files::new();
    if !dir.try_exists()? {
        return Ok(files);
    }
    for entry in WalkDir::new(dir).min_depth(1) {
        let entry = entry?;
        let path = entry.path();
        let name = path.strip_prefix(dir)?.to_str().context("expected UTF-8 file names in .podly")?;
        let item = if entry.path_is_symlink() {
            Item::Link(fs::read_link(path)?)
        } else if entry.file_type().is_dir() {
            continue;
        } else {
            ensure!(entry.file_type().is_file(), "{} must be a regular file", path.display());
            let executable = entry.metadata()?.permissions().mode() & 0o100 != 0;
            Item::File { bytes: fs::read(path)?, executable }
        };
        files.insert(name.into(), item);
    }
    Ok(files)
}

/// Stable across checkouts, including executable bits and symlink targets.
pub(crate) fn context_digest(dir: &Path) -> Result<String> {
    Ok(digest(read(dir)?))
}

/// Compare with the launch, even if another command has since approved new
/// settings. The allowlist is compared separately because `allow` can change it.
pub(crate) fn settings_digest(paths: &AppPaths, loc: &WorkspaceLocation, offline: bool) -> Result<String> {
    let mut files = match loc.approved.as_ref().or(loc.local_dir.as_ref()) {
        Some(dir) => {
            ensure!(!dir.is_symlink(), "{} must be a real directory", dir.display());
            read(dir)?
        }
        None => Files::new(),
    };
    if !offline {
        files.remove("allowlist.txt");
    }
    for name in ["podman-options.txt", "env.txt"] {
        let path = paths.config_dir.join(name);
        if path.is_file() && !(name == "env.txt" && files.contains_key(name)) {
            files.insert(format!("/{name}"), Item::File { bytes: fs::read(path)?, executable: false });
        }
    }
    Ok(digest(files))
}

fn digest(files: Files) -> String {
    let mut hash = Sha256::new();
    for (name, item) in files {
        hash.update(name.as_bytes());
        hash.update([0]);
        match item {
            Item::Link(target) => {
                hash.update([2]);
                hash.update(Sha256::digest(target.as_os_str().as_encoded_bytes()));
            }
            Item::File { bytes, executable } => {
                hash.update([u8::from(executable)]);
                hash.update(Sha256::digest(bytes));
            }
        }
    }
    format!("{:x}", hash.finalize())
}

/// Replace the approved copy. Interrupted halfway, Podly asks again.
fn write(dir: &Path, files: &Files) -> Result<()> {
    let parent = dir.parent().context("missing approvals directory")?;
    fs::create_dir_all(parent)?;
    let staging = tempfile::tempdir_in(parent)?;
    let new = staging.path().join("new");
    fs::create_dir(&new)?;
    for (name, item) in files {
        let path = new.join(name);
        fs::create_dir_all(path.parent().context("missing settings directory")?)?;
        match item {
            Item::Link(target) => std::os::unix::fs::symlink(target, path)?,
            Item::File { bytes, executable } => {
                fs::write(&path, bytes)?;
                fs::set_permissions(path, fs::Permissions::from_mode(if *executable { 0o755 } else { 0o644 }))?;
            }
        }
    }
    if dir.try_exists()? {
        fs::rename(dir, staging.path().join("old"))?;
    }
    fs::rename(new, dir).with_context(|| format!("save approved settings in {}", dir.display()))
}

/// The settings of one folder that differ from its approved copy.
struct Change {
    dir: PathBuf,
    copy: PathBuf,
    files: Files,
    names: Vec<String>,
}

/// Compare the project's settings with the approved copy. Settings that have
/// disappeared from a folder on the way to the project would leave different
/// ones in force, so that counts as removing each approved file.
fn changes(paths: &AppPaths, loc: &WorkspaceLocation) -> Result<Vec<Change>> {
    let mut found = Vec::new();
    // Without a subfolder, `join` would add a slash.
    let here: PathBuf = loc.ws.join(&loc.sub).components().collect();
    for dir in here.ancestors() {
        let settings = loc.local_dir.as_ref().filter(|_| dir == loc.ws);
        let files = match settings {
            Some(dir) => {
                ensure!(!dir.is_symlink(), "{} must be a real directory", dir.display());
                read(dir)?
            }
            None => Files::new(),
        };
        let copy = approved(paths, &folder_name(dir));
        let old = read(&copy)?;
        let added = files.iter().filter_map(|(name, item)| match old.get(name) {
            None => Some(format!("{name} (new)")),
            Some(previous) if previous != item => Some(format!("{name} (changed)")),
            Some(_) => None,
        });
        let removed = old.keys().filter(|name| !files.contains_key(*name)).map(|name| format!("{name} (removed)"));
        let names: Vec<_> = added.chain(removed).collect();
        if !names.is_empty() {
            found.push(Change { dir: dir.join(".podly"), copy, files, names });
        }
        if settings.is_some() || dir.join(".git").exists() {
            break;
        }
    }
    Ok(found)
}

/// Settings that differ from what was approved on this host.
pub fn unapproved(paths: &AppPaths, loc: &WorkspaceLocation) -> Result<Vec<String>> {
    let own = loc.ws.join(".podly");
    let label = |dir: &Path, name| if dir == own { name } else { format!("{}/{name}", dir.display()) };
    let changes = changes(paths, loc)?;
    Ok(changes.into_iter().flat_map(|c| c.names.into_iter().map(move |name| label(&c.dir, name))).collect())
}

/// Ask before applying changes to project settings. Afterwards settings are
/// read from the approved copy, whatever happens to the project meanwhile.
pub fn check(paths: &AppPaths, env: &dyn HostEnv, loc: &mut WorkspaceLocation, trust: bool) -> Result<()> {
    let changes = changes(paths, loc)?;
    if !changes.is_empty() && !trust {
        for change in &changes {
            notice(format_args!(
                "unapproved changes to {} on this host:\n  {}",
                change.dir.display(),
                change.names.iter().map(plain).collect::<Vec<_>>().join("\n  ")
            ));
        }
        notice(
            "An agent can edit .podly/ files. Check the image definition, network access, mounts and environment before approving",
        );
        ensure!(
            env.confirm("Apply the listed .podly/ changes?"),
            "review the .podly/ changes, then repeat with --trust to approve"
        );
    }
    for change in &changes {
        write(&change.copy, &change.files)?;
    }
    if loc.local_dir.is_some() {
        let copy = approved(paths, &loc.name);
        if !copy.try_exists()? {
            write(&copy, &Files::new())?; // The folder is empty.
        }
        loc.approved = Some(copy);
    }
    Ok(())
}

/// Approve files that podly itself just wrote at the user's request.
pub(crate) fn approve(paths: &AppPaths, loc: &WorkspaceLocation, written: Written) -> Result<()> {
    let copy = approved(paths, &loc.name);
    let mut files = read(&copy)?;
    files.extend(written.into_iter().map(|(name, bytes)| (name, Item::File { bytes, executable: false })));
    write(&copy, &files)
}
