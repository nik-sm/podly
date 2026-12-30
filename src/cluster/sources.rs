//! What `submit` sends along: `--input` and `--worktree`.
use std::{
    collections::{BTreeMap, HashMap},
    ffi::OsStr,
    fs,
    io::{self, Read},
    os::unix::ffi::OsStrExt,
    path::{Component, Path, PathBuf},
    process::Command,
};

use anyhow::{Context, Result, ensure};
use walkdir::WalkDir;

use super::files::{Capture, Entry};

/// Execute the exact file under its original name, even if the name contains shell syntax.
pub fn script(path: &Path, capture: &mut Capture) -> Result<String> {
    let name = path.file_name().and_then(OsStr::to_str).context("a script needs a file name")?;
    ensure!(path.is_file(), "expected a script file at {}. Use --cmd for a shell command", path.display());
    let mut start = [0; 2];
    ensure!(
        fs::File::open(path)?.read_exact(&mut start).is_ok() && &start == b"#!",
        "{} needs a shebang such as #!/bin/sh",
        path.display()
    );
    input(path, capture)?;
    ensure!(
        matches!(capture.tree.0.get(&format!("input/{name}")), Some(Entry::File { run: true, .. })),
        "{} needs execute permission",
        path.display()
    );
    Ok(format!("exec './input/{}'", name.replace('\'', "'\\''")))
}

/// A file or folder goes to `input/` under its own name. Links are followed,
/// because a job cannot reach what is behind them.
pub fn input(path: &Path, capture: &mut Capture) -> Result<()> {
    let real = path.canonicalize().with_context(|| format!("cannot read {}", path.display()))?;
    // `data/current` keeps its name, even if it is a link.
    let name = path.file_name().or(real.file_name()).and_then(OsStr::to_str).context("an input needs a name")?;
    let name = format!("input/{name}");
    ensure!(!capture.tree.0.contains_key(&name), "there are two files or folders called {name}");
    let mut files = Vec::new();
    for entry in WalkDir::new(path).follow_links(true) {
        let entry = entry?;
        let rest = entry.path().strip_prefix(path)?.to_str().context("the names of inputs must be UTF-8")?;
        let name = if rest.is_empty() { name.clone() } else { format!("{name}/{rest}") };
        if entry.file_type().is_dir() {
            capture.insert(name, Entry::Folder)?;
        } else {
            ensure!(entry.file_type().is_file(), "{} is not a file", entry.path().display());
            files.push((name, entry.path().to_owned()));
        }
    }
    capture.add(files)
}

/// Add a folder of a git repository as it is on disk, without what git
/// ignores. Returns repositories of their own in there, which are left out.
pub fn worktree(dir: &Path, exclude: &[PathBuf], capture: &mut Capture) -> Result<Vec<String>> {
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
    ensure!(!entries.is_empty(), "git lists no files in {}. Use --input to send the folder anyway", dir.display());
    let mut files = Vec::new();
    capture.insert("worktree".into(), Entry::Folder)?;
    for (path, is_link) in entries {
        let real = dir.join(&path);
        let name = format!("worktree/{}", path.to_str().context("the names of files must be UTF-8")?);
        if is_link {
            let target = fs::read_link(&real)?;
            let target = target.to_str().with_context(|| format!("cannot send the link {}", real.display()))?;
            capture.insert(name, Entry::Link(target.into()))?;
        } else {
            files.push((name, real));
        }
    }
    capture.add(files)?;
    Ok(skipped.iter().map(|path| path.display().to_string()).collect())
}

fn metadata(path: &Path) -> Result<Option<fs::Metadata>> {
    match path.symlink_metadata() {
        Ok(meta) => Ok(Some(meta)),
        Err(e) if matches!(e.kind(), io::ErrorKind::NotFound | io::ErrorKind::NotADirectory) => Ok(None),
        Err(e) => Err(e).with_context(|| format!("cannot send {}", path.display())),
    }
}

/// Files and links that git tracks or would add, whatever is staged.
fn list(dir: &Path, prefix: &Path, found: &mut BTreeMap<PathBuf, bool>, skipped: &mut Vec<PathBuf>) -> Result<()> {
    // This only reads. It neither stages files nor refreshes the index.
    let args = ["ls-files", "-z", "--cached", "--others", "--exclude-standard"];
    let out = Command::new("git").arg("-C").arg(dir).args(args).output().context("cannot run git")?;
    ensure!(
        out.status.success(),
        "--worktree needs a folder in a git repository. Use --input for other folders.\n{}",
        String::from_utf8_lossy(&out.stderr).trim()
    );
    let mut folders = HashMap::new();
    'files: for name in out.stdout.split(|byte| *byte == 0).filter(|name| !name.is_empty()) {
        let rel = Path::new(OsStr::from_bytes(name));
        // Another repository in this one, such as a second worktree.
        if name.ends_with(b"/") {
            skipped.push(prefix.join(rel));
            continue;
        }
        // Git can still list a tracked child after an ignored link replaces its folder.
        // Check each parent once, from the root down, before looking up the child.
        let mut parent = dir.to_owned();
        for part in rel.parent().unwrap_or(Path::new("")) {
            parent.push(part);
            let is_dir = if let Some(&known) = folders.get(&parent) {
                known
            } else {
                let is_dir = metadata(&parent)?.is_some_and(|m| m.is_dir());
                folders.insert(parent.clone(), is_dir);
                is_dir
            };
            if !is_dir {
                continue 'files;
            }
        }
        let path = dir.join(rel);
        let Some(meta) = metadata(&path)? else { continue };
        if meta.is_dir() {
            // A submodule. Without its own .git it is not checked out.
            if path.join(".git").symlink_metadata().is_ok() {
                list(&path, &prefix.join(rel), found, skipped)?;
            }
            continue;
        }
        ensure!(meta.is_file() || meta.is_symlink(), "cannot send {}: not a file", path.display());
        found.insert(prefix.join(rel), meta.is_symlink());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::{PermissionsExt, symlink};

    use super::*;
    use crate::cluster::files::Tree;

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

    fn read(dir: &Path, exclude: &[&str]) -> Result<(Tree, Vec<String>)> {
        let mut capture = Capture::default();
        let exclude: Vec<_> = exclude.iter().map(PathBuf::from).collect();
        let skipped = worktree(dir, &exclude, &mut capture)?;
        capture.tree.check()?;
        Ok((capture.tree, skipped))
    }

    /// Everything but folders, without `worktree/`.
    fn names(tree: &Tree) -> Vec<&str> {
        let some = tree.0.iter().filter(|(_, entry)| **entry != Entry::Folder);
        some.map(|(name, _)| name.strip_prefix("worktree/").unwrap()).collect()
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

        let deep = format!("{}/file", ["deep"; 40].join("/"));
        write(
            &tree,
            &[("src/a", "new"), ("src/b c", "added"), ("other.log", "x"), ("target/big", "x"), (&deep, "far")],
        );
        fs::remove_file(tree.join("src/gone")).unwrap();
        fs::remove_dir_all(tree.join("was")).unwrap();
        symlink("src", tree.join("was")).unwrap();
        write(&tree, &[("src/dir", "through a link")]);
        symlink("/nowhere", tree.join("dangling")).unwrap();
        git(&tree, &["add", "dangling"]);
        // A second repository, such as another agent's worktree.
        git(&tree, &["worktree", "add", "-q", "nested", "-b", "nested"]);
        let status = || Command::new("git").arg("-C").arg(&tree).args(["status", "--short"]).output().unwrap().stdout;
        let index = || fs::read(main.join(".git/worktrees/tree/index")).unwrap();
        let before = (status(), index());

        let (found, skipped) = read(&tree, &[]).unwrap();
        assert_eq!((status(), index()), before, "sending must not change the repository");
        let expected = [".gitignore", "dangling", &deep, "kept.log", "run", "src/a", "src/b c", "src/dir", "was"];
        assert_eq!(names(&found), expected);
        assert_eq!((skipped, found.bytes()), (vec!["nested/".to_owned()], 14 + 3 + 7 + 9 + 3 + 5 + 14));
        assert_eq!(found.0["worktree/dangling"], Entry::Link("/nowhere".into()));
        assert_eq!(found.0["worktree/was"], Entry::Link("src".into()));
        let programs: Vec<_> = found.files().filter(|(_, _, run)| *run).map(|(name, ..)| name).collect();
        assert_eq!(programs, ["worktree/run"]);

        // Times do not count, but an edit does, also one of the same size.
        fs::File::open(tree.join("src/a")).unwrap().set_modified(std::time::SystemTime::UNIX_EPOCH).unwrap();
        assert_eq!(read(&tree, &[]).unwrap().0, found);
        let time = tree.join("src/a").metadata().unwrap().modified().unwrap();
        fs::write(tree.join("src/a"), "NEW").unwrap();
        fs::File::open(tree.join("src/a")).unwrap().set_modified(time).unwrap();
        assert_ne!(read(&tree, &[]).unwrap().0, found);

        assert_eq!(names(&read(&tree.join("src"), &[]).unwrap().0), ["a", "b c", "dir"]);
        let without = |paths: &[&str]| read(&tree, paths).map(|(found, skipped)| (names(&found).join(" "), skipped));
        let left = without(&["./src/", "deep", "nested", ".gitignore"]).unwrap();
        assert_eq!(left, ("dangling kept.log run was".into(), vec![]));
        assert_eq!(without(&["target", "src"]).unwrap().0, without(&["src"]).unwrap().0, "git ignores it anyway");
        // Not `src/a` by the start of its name, and nothing outside.
        for wrong in ["sr", "src/A", "../main", "/etc"] {
            assert!(without(&[wrong]).unwrap_err().to_string().contains("to exclude"), "{wrong}");
        }
        assert!(without(&["."]).unwrap_err().to_string().contains("leaves no files"));

        // Even a metadata lookup of the old tracked child would fail with a link loop.
        fs::remove_file(tree.join("was")).unwrap();
        symlink("was", tree.join("was")).unwrap();
        let (found, _) = read(&tree, &[]).unwrap();
        assert_eq!(found.0["worktree/was"], Entry::Link("was".into()));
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
        assert_eq!(names(&read(&main, &[]).unwrap().0), expected);
        git(&main, &["submodule", "--quiet", "deinit", "--force", "--all"]);
        assert_eq!(names(&read(&main, &[]).unwrap().0), [".gitmodules", "a"]);
    }

    #[test]
    fn a_folder_that_would_arrive_empty_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let error = |dir: &Path| format!("{:#}", read(dir, &[]).unwrap_err());
        assert!(error(tmp.path()).contains("needs a folder in a git repository. Use --input"));
        git(tmp.path(), &["init", "-q"]);
        write(tmp.path(), &[(".gitignore", "data/\n"), ("data/set", "x")]);
        assert!(error(&tmp.path().join("data")).contains("lists no files"));
    }

    #[test]
    fn inputs_keep_their_names_and_bring_what_is_behind_links() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        write(dir, &[("far/big", "data"), ("set/a/b", "x"), ("solver", "x")]);
        fs::create_dir(dir.join("set/empty")).unwrap();
        symlink("../far/big", dir.join("set/link")).unwrap();
        symlink("far", dir.join("current")).unwrap();
        let mut capture = Capture::default();
        for name in ["set", "solver", "current"] {
            input(&dir.join(name), &mut capture).unwrap();
        }
        let expected = [
            ("input", 0),
            ("input/current", 0),
            ("input/current/big", 4),
            ("input/set", 0),
            ("input/set/a", 0),
            ("input/set/a/b", 1),
            ("input/set/empty", 0),
            ("input/set/link", 4),
            ("input/solver", 1),
        ];
        let size = |entry: &Entry| if let Entry::File { content, .. } = entry { content.size } else { 0 };
        let found: Vec<_> = capture.tree.0.iter().map(|(name, entry)| (name.as_str(), size(entry))).collect();
        assert_eq!(found, expected);
        write(dir, &[("other/solver", "y")]);
        assert!(input(&dir.join("other/solver"), &mut capture).unwrap_err().to_string().contains("two files"));
        assert!(input(&dir.join("missing"), &mut capture).is_err());
        // `.` has a name too.
        let mut here = Capture::default();
        input(&dir.join("set/."), &mut here).unwrap();
        assert!(here.tree.0.contains_key("input/set/a/b"));
        symlink("gone", dir.join("set/broken")).unwrap();
        assert!(input(&dir.join("set"), &mut Capture::default()).is_err());
    }
}
