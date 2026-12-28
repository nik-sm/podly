//! Send a folder of a git repository as it is on disk, without what git ignores.
//! It travels as one archive, because a share is slow with many small files.
use std::{
    collections::BTreeMap,
    ffi::OsStr,
    fs::{self, File},
    io::{self, BufWriter, Read, Write},
    os::unix::{ffi::OsStrExt, fs::PermissionsExt},
    path::{Component, Path, PathBuf},
    process::Command,
};

use anyhow::{Context, Result, ensure};
use flate2::{Compression, read::GzDecoder, write::GzEncoder};

/// Its name in a bundle, and for a moment in the job's folder.
pub(crate) const ARCHIVE: &str = "worktree.tar.gz";

/// What `submit --worktree` found, before anything is copied.
pub(crate) struct Worktree {
    dir: PathBuf,
    entries: BTreeMap<PathBuf, fs::Metadata>,
    /// Repositories of their own in this one, which git would not add either.
    skipped: Vec<PathBuf>,
}

impl Worktree {
    pub(crate) fn read(dir: &Path, exclude: &[PathBuf], mailbox: &Path) -> Result<Self> {
        let (mut entries, mut skipped) = (BTreeMap::new(), Vec::new());
        list(dir, Path::new(""), &mut entries, &mut skipped)?;
        for path in exclude {
            // Like `./assets/`.
            let path: PathBuf = path.components().filter(|part| *part != Component::CurDir).collect();
            // A typo would send what somebody meant to leave out. A folder that
            // git ignores is fine.
            ensure!(
                path.components().all(|part| matches!(part, Component::Normal(_)))
                    && dir.join(&path).symlink_metadata().is_ok(),
                "there is no `{}` in {} to exclude. Name a file or folder relative to that folder",
                path.display(),
                dir.display()
            );
            entries.retain(|entry, _| !entry.starts_with(&path));
            skipped.retain(|entry| !entry.starts_with(&path));
        }
        ensure!(exclude.is_empty() || !entries.is_empty(), "--exclude leaves no files to send");
        // A folder can have become a link since its files were added.
        let hidden = |path: &Path| path.ancestors().skip(1).any(|parent| entries.contains_key(parent));
        let gone: Vec<_> = entries.keys().filter(|path| hidden(path)).cloned().collect();
        for path in &gone {
            entries.remove(path);
        }
        ensure!(!entries.is_empty(), "git lists no files in {}. Use --input to send the folder anyway", dir.display());
        if let (Ok(root), Ok(mailbox)) = (dir.canonicalize(), mailbox.canonicalize())
            && let Ok(inside) = mailbox.strip_prefix(root)
        {
            ensure!(
                !entries.keys().any(|path| path.starts_with(inside)),
                "the --worktree folder contains the mailbox. Add the mailbox to .gitignore"
            );
        }
        Ok(Self { dir: dir.into(), entries, skipped })
    }

    pub(crate) fn skipped(&self) -> Vec<String> {
        self.skipped.iter().map(|path| path.display().to_string()).collect()
    }

    pub(crate) fn files(&self) -> usize {
        self.entries.len()
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.entries.values().filter(|meta| meta.is_file()).map(fs::Metadata::len).sum()
    }

    /// Find out before anything is copied.
    pub(crate) fn check_readable(&self) -> Result<()> {
        for (rel, _) in self.entries.iter().filter(|(_, meta)| meta.is_file()) {
            let path = self.dir.join(rel);
            File::open(&path).with_context(|| format!("cannot read {}", path.display()))?;
        }
        Ok(())
    }

    /// The same files always give the same archive, whoever packs them and when.
    pub(super) fn pack(&self, out: impl Write) -> Result<()> {
        let gzip = GzEncoder::new(BufWriter::with_capacity(128 * 1024, out), Compression::fast());
        let mut tar = tar::Builder::new(gzip);
        for (rel, meta) in &self.entries {
            let path = self.dir.join(rel);
            let mut header = tar::Header::new_gnu();
            header.set_mtime(0);
            header.set_uid(0);
            header.set_gid(0);
            header.set_mode(if meta.permissions().mode() & 0o111 == 0 { 0o644 } else { 0o755 });
            let packed = if meta.is_symlink() {
                header.set_entry_type(tar::EntryType::Symlink);
                header.set_size(0);
                fs::read_link(&path).and_then(|target| tar.append_link(&mut header, rel, target))
            } else {
                header.set_size(meta.len());
                File::open(&path).and_then(|file| {
                    let mut file = file.take(meta.len());
                    tar.append_data(&mut header, rel, &mut file)?;
                    if file.limit() > 0 { Err(io::Error::other("it changed meanwhile")) } else { Ok(()) }
                })
            };
            packed.with_context(|| format!("cannot send {}", path.display()))?;
        }
        tar.into_inner()?.finish()?.flush()?;
        Ok(())
    }
}

/// Files and links that git tracks or would add, whatever is staged.
fn list(
    dir: &Path,
    prefix: &Path,
    found: &mut BTreeMap<PathBuf, fs::Metadata>,
    skipped: &mut Vec<PathBuf>,
) -> Result<()> {
    // This only reads. It neither stages files nor refreshes the index.
    let args = ["ls-files", "-z", "--cached", "--others", "--exclude-standard"];
    let out = Command::new("git").arg("-C").arg(dir).args(args).output().context("cannot run git")?;
    ensure!(
        out.status.success(),
        "--worktree needs a folder in a git repository. Use --input for other folders.\n{}",
        String::from_utf8_lossy(&out.stderr).trim()
    );
    for name in out.stdout.split(|byte| *byte == 0).filter(|name| !name.is_empty()) {
        let rel = Path::new(OsStr::from_bytes(name));
        // Another repository in this one, such as a second worktree.
        if name.ends_with(b"/") {
            skipped.push(prefix.join(rel));
            continue;
        }
        let path = dir.join(rel);
        let meta = match path.symlink_metadata() {
            Ok(meta) => meta,
            Err(e) if matches!(e.kind(), io::ErrorKind::NotFound | io::ErrorKind::NotADirectory) => continue,
            Err(e) => return Err(e).with_context(|| format!("cannot send {}", path.display())),
        };
        if meta.is_dir() {
            // A submodule. Without its own .git it is not checked out.
            if path.join(".git").symlink_metadata().is_ok() {
                list(&path, &prefix.join(rel), found, skipped)?;
            }
            continue;
        }
        ensure!(meta.is_file() || meta.is_symlink(), "cannot send {}: not a file", path.display());
        found.insert(prefix.join(rel), meta);
    }
    Ok(())
}

pub(super) fn unpack(archive: &Path, dest: &Path, check: &mut impl FnMut() -> Result<()>) -> Result<()> {
    fs::create_dir(dest)?;
    let mut tar = tar::Archive::new(GzDecoder::new(File::open(archive)?));
    // Build tools compare times. These files must look newer than anything
    // that an earlier job left in a cache.
    tar.set_preserve_mtime(false);
    for entry in tar.entries()? {
        check()?;
        ensure!(entry?.unpack_in(dest)?, "unsafe path in {ARCHIVE}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::symlink;

    use super::*;

    fn git(dir: &Path, args: &[&str]) {
        let settings = ["-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "protocol.file.allow=always"];
        let out = Command::new("git").arg("-C").arg(dir).args(settings).args(args).output().unwrap();
        assert!(out.status.success(), "{args:?} {}", String::from_utf8_lossy(&out.stderr));
    }

    fn write(dir: &Path, files: &[(&str, &str)]) {
        for (name, text) in files {
            let path = dir.join(name);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, text).unwrap();
        }
    }

    fn names(tree: &Worktree) -> Vec<&str> {
        tree.entries.keys().map(|path| path.to_str().unwrap()).collect()
    }

    fn archive(tree: &Worktree) -> Vec<u8> {
        let mut bytes = Vec::new();
        tree.pack(&mut bytes).unwrap();
        bytes
    }

    #[test]
    fn a_worktree_travels_exactly_as_it_is_on_disk() {
        let tmp = tempfile::tempdir().unwrap();
        let (main, tree) = (tmp.path().join("main"), tmp.path().join("tree"));
        write(
            &main,
            &[("src/a", "old"), ("src/gone", "x"), ("was/dir", "x"), ("kept.log", "tracked"), ("run", "#!/bin/sh")],
        );
        write(&main, &[(".gitignore", "*.log\ntarget/\n")]);
        fs::set_permissions(main.join("run"), fs::Permissions::from_mode(0o755)).unwrap();
        git(&main, &["init", "-q"]);
        git(&main, &["add", "-A"]);
        git(&main, &["add", "-f", "kept.log"]);
        git(&main, &["commit", "-qm", "x"]);
        git(&main, &["worktree", "add", "-q", tree.to_str().unwrap()]);

        let long = format!("{}/file", "deep/".repeat(40));
        write(
            &tree,
            &[("src/a", "new"), ("src/b c", "added"), ("other.log", "x"), ("target/big", "x"), (&long, "far")],
        );
        fs::remove_file(tree.join("src/gone")).unwrap();
        fs::remove_dir_all(tree.join("was")).unwrap();
        symlink("src", tree.join("was")).unwrap();
        write(&tree, &[("src/dir", "through a link")]);
        symlink("/nowhere", tree.join("dangling")).unwrap();
        // A second repository, such as another agent's worktree.
        git(&tree, &["worktree", "add", "-q", "nested", "-b", "nested"]);
        let status = || Command::new("git").arg("-C").arg(&tree).args(["status", "--short"]).output().unwrap().stdout;
        let index = || fs::read(main.join(".git/worktrees/tree/index")).unwrap();
        let before = (status(), index());

        let found = Worktree::read(&tree, &[], tmp.path()).unwrap();
        let deep = long.replace("//", "/");
        let expected = [".gitignore", "dangling", &deep, "kept.log", "run", "src/a", "src/b c", "src/dir", "was"]
            .map(ToOwned::to_owned);
        assert_eq!(names(&found), expected);
        assert_eq!(found.skipped(), ["nested/"]);
        assert_eq!((found.files(), found.bytes()), (9, 14 + 3 + 7 + 9 + 3 + 5 + 14));
        let packed = tmp.path().join("packed");
        fs::write(&packed, archive(&found)).unwrap();
        assert_eq!((status(), index()), before, "sending must not change the repository");

        let out = tmp.path().join("out");
        let start = std::time::SystemTime::now() - std::time::Duration::from_secs(5);
        unpack(&packed, &out, &mut || Ok(())).unwrap();
        let read = |name: &str| fs::read_to_string(out.join(name)).unwrap();
        assert_eq!((read("src/a"), read("src/b c"), read(&long)), ("new".into(), "added".into(), "far".into()));
        assert_eq!(fs::read_link(out.join("dangling")).unwrap(), Path::new("/nowhere"));
        assert_eq!(fs::read_link(out.join("was")).unwrap(), Path::new("src"));
        let mode = |name: &str| out.join(name).metadata().unwrap().permissions().mode() & 0o777;
        assert_eq!((mode("run"), mode("src/a")), (0o755, 0o644));
        assert!(out.join("src/a").metadata().unwrap().modified().unwrap() >= start);
        assert!(unpack(&packed, &tmp.path().join("no"), &mut || anyhow::bail!("canceled")).is_err());

        // Equal files give an equal archive, also from elsewhere and later.
        let again = archive(&found);
        File::open(tree.join("src/a")).unwrap().set_modified(start).unwrap();
        assert_eq!(archive(&Worktree::read(&tree, &[], tmp.path()).unwrap()), again);
        assert_eq!(names(&Worktree::read(&tree.join("src"), &[], tmp.path()).unwrap()), ["a", "b c", "dir"]);
        let without = |paths: &[&str]| {
            let paths: Vec<_> = paths.iter().map(PathBuf::from).collect();
            Worktree::read(&tree, &paths, tmp.path()).map(|found| (names(&found).join(" "), found.skipped()))
        };
        let left = without(&["./src/", "deep", "nested", ".gitignore"]).unwrap();
        assert_eq!(left, ("dangling kept.log run was".into(), vec![]));
        assert_eq!(without(&["target", "src"]).unwrap().0, without(&["src"]).unwrap().0, "git ignores it anyway");
        // Not `src/a` by the start of its name, and nothing outside.
        for wrong in ["sr", "src/A", "../main", "/etc"] {
            assert!(without(&[wrong]).unwrap_err().to_string().contains("to exclude"), "{wrong}");
        }
        assert!(without(&["."]).unwrap_err().to_string().contains("leaves no files"));
        fs::write(tree.join("src/a"), "shorter than before? no, longer").unwrap();
        fs::write(tree.join("run"), "").unwrap();
        let error = found.pack(io::sink()).unwrap_err();
        assert!(format!("{error:#}").contains("changed meanwhile"), "{error:#}");
    }

    #[test]
    fn submodules_are_included_if_they_are_checked_out() {
        let tmp = tempfile::tempdir().unwrap();
        let (library, main) = (tmp.path().join("library"), tmp.path().join("main"));
        write(&library, &[("code", "x"), (".gitignore", "junk\n")]);
        git(&library, &["init", "-q"]);
        git(&library, &["add", "-A"]);
        git(&library, &["commit", "-qm", "x"]);
        write(&main, &[("a", "x")]);
        git(&main, &["init", "-q"]);
        git(&main, &["submodule", "--quiet", "add", library.to_str().unwrap(), "vendor/library"]);
        write(&main, &[("vendor/library/junk", "x"), ("vendor/library/new", "x")]);
        let expected = [".gitmodules", "a", "vendor/library/.gitignore", "vendor/library/code", "vendor/library/new"];
        assert_eq!(names(&Worktree::read(&main, &[], tmp.path()).unwrap()), expected);
        git(&main, &["submodule", "--quiet", "deinit", "--force", "--all"]);
        assert_eq!(names(&Worktree::read(&main, &[], tmp.path()).unwrap()), [".gitmodules", "a"]);
    }

    #[test]
    fn folders_that_would_arrive_empty_or_endless_are_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let error = |dir: &Path, mailbox: &Path| format!("{:#}", Worktree::read(dir, &[], mailbox).err().unwrap());
        assert!(error(tmp.path(), Path::new("/mb")).contains("needs a folder in a git repository. Use --input"));
        git(tmp.path(), &["init", "-q"]);
        write(tmp.path(), &[(".gitignore", "data/\n"), ("data/set", "x"), ("mb/bundles/x", "x")]);
        assert!(error(&tmp.path().join("data"), Path::new("/mb")).contains("lists no files"));
        assert!(error(tmp.path(), &tmp.path().join("mb")).contains("contains the mailbox"));
        assert!(Worktree::read(tmp.path(), &[], &tmp.path().join("data")).is_ok());
    }
}
