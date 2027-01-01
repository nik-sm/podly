use std::{path::Path, process::Command};

fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git").arg("--no-optional-locks").args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    String::from_utf8(output.stdout).ok()
}

fn revision() -> Option<String> {
    // Keep Cargo's default file tracking for packaged sources. The archive
    // can be unpacked inside an unrelated repository or share a target dir.
    if !Path::new(".git").exists() {
        return None;
    }

    // Watch checkouts, commits and edits, including in linked worktrees.
    let mut paths = vec!["rev-parse"];
    for name in ["HEAD", "refs/heads", "packed-refs", "index"] {
        paths.extend(["--git-path", name]);
    }
    for path in git(&paths)?.lines().filter(|path| Path::new(path).exists()) {
        println!("cargo::rerun-if-changed={path}");
    }
    for file in git(&["ls-files"])?.lines() {
        println!("cargo::rerun-if-changed={file}");
    }
    // Always identify the commit, even on a release tag.
    git(&["describe", "--always", "--exclude=*", "--abbrev=10", "--dirty"])
}

fn main() {
    let version = env!("CARGO_PKG_VERSION");
    let suffix = revision().map(|id| format!(" ({})", id.trim())).unwrap_or_default();
    println!("cargo::rustc-env=PODLY_VERSION={version}{suffix}");
}
