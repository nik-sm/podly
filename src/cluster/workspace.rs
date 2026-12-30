//! An incremental workspace is private to one project, worktree and name.
//! The grant records the only previous job whose files may be reused.
use std::{
    collections::HashMap,
    fs,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};

use super::{
    Job, Outcome, Server,
    after::Pending,
    container::Spec,
    digest,
    files::{Entry, Files, Tree, remove_all},
};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Workspace {
    pub name: String,
    pub worktree: String,
}

impl Spec {
    pub fn workspace(&self) -> Result<Option<String>> {
        let Some(space) = &self.incremental else { return Ok(None) };
        ensure!(
            !space.name.is_empty() && !space.worktree.is_empty() && self.input.is_some(),
            "--incremental NAME requires a worktree"
        );
        Ok(Some(digest(&serde_json::to_vec(&(&self.project, space))?)))
    }
}

/// One queue scan or status page under the server lock. Load on the first
/// incremental job and include any grants made during this scan.
#[derive(Default)]
pub(super) struct ActiveBuilds(Option<HashMap<String, String>>);

impl ActiveBuilds {
    fn occupied(&mut self, server: &Server) -> Result<&mut HashMap<String, String>> {
        if let Some(ref mut known) = self.0 {
            return Ok(known);
        }
        // A journal can report a workspace before the full job description.
        let mut query = server.store.0.prepare_cached(
            r#"SELECT r.workspace,r.job FROM recovering r JOIN members m ON m.id=r.member
               LEFT JOIN jobs j ON j.id=r.job WHERE j."end" IS NULL"#,
        )?;
        let mut known =
            query.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?.collect::<Result<HashMap<_, _>, _>>()?;
        // A returning worker may hold a grant that predates the latest build.
        // The server can send the grant even before it reaches the journal.
        for job in server.store.select(r#"WHERE "end" IS NULL AND worker IS NOT NULL AND spec<>''"#, [])? {
            if let Some(key) = serde_json::from_str::<Spec>(&job.spec)?.workspace()?
                && !server.lost(&job)?
            {
                known.insert(key, job.id);
            }
        }
        Ok(self.0.insert(known))
    }

    /// The build that holds the same workspace now.
    fn holder(&mut self, server: &Server, key: Option<&str>) -> Result<Option<String>> {
        let Some(key) = key else { return Ok(None) };
        Ok(self.occupied(server)?.get(key).cloned())
    }

    pub(super) fn ready(&mut self, server: &Server, spec: &Spec, key: Option<&str>) -> Result<bool> {
        Ok(server.ready(&spec.after)? && self.holder(server, key)?.is_none())
    }

    /// Why a job is not ready, for people.
    pub(super) fn pending(
        &mut self,
        server: &Server,
        spec: &Spec,
        key: Option<&str>,
        workers: &[super::serve::Worker],
    ) -> Result<Option<Pending>> {
        if let Some(reason) = server.dependencies(&spec.after, None, Some(workers))? {
            return Ok(Some(reason));
        }
        Ok(self.holder(server, key)?.map(Pending::Waiting))
    }
}

impl Server {
    pub fn previous_build(&self, key: &str) -> Result<Option<Job>> {
        let id: Option<String> =
            self.store.0.query_row("SELECT job FROM workspaces WHERE key=?", [key], |r| r.get(0)).optional()?;
        match id {
            Some(id) => self.store.get(&id),
            None => Ok(None),
        }
    }

    pub fn reuse(&self, job: &str) -> Result<Option<String>> {
        Ok(self
            .store
            .0
            .query_row("SELECT previous FROM workspaces WHERE job=?", [job], |r| r.get(0))
            .optional()?
            .flatten())
    }

    /// A lost worker can still finish its own job. It cannot write to the
    /// next worker's directory, and its late report cannot change this row.
    pub(super) fn assign_build(
        &mut self,
        job: &Job,
        worker: &str,
        devices: Vec<u32>,
        key: &str,
        builds: &mut ActiveBuilds,
    ) -> Result<bool> {
        let Some(record) = self.assignment(&job.id, worker, devices)? else { return Ok(false) };
        let occupied = builds.occupied(self)?;
        if occupied.contains_key(key) {
            return Ok(false);
        }
        let reuse = self
            .previous_build(key)?
            .filter(|p| {
                p.worker.as_deref() == Some(worker)
                    && p.end.as_ref().is_some_and(|end| end.outcome == Outcome::Succeeded)
            })
            .map(|p| p.id);
        self.store.together(|store| {
            store.put(&record)?;
            store.0.execute("INSERT OR REPLACE INTO workspaces VALUES (?,?,?)", params![key, job.id, reuse])?;
            Ok(())
        })?;
        occupied.insert(key.to_owned(), job.id.clone());
        Ok(true)
    }
}

#[test]
fn projects_and_worktrees_never_share_a_key() -> Result<()> {
    let key = |project: &str, worktree: &str, name: &str| {
        Spec {
            input: Some(super::files::Content { hash: String::new(), size: 0 }),
            project: project.into(),
            incremental: Some(Workspace { worktree: worktree.into(), name: name.into() }),
            ..Default::default()
        }
        .workspace()
    };
    assert_ne!(key("a", "b", "c")?, key("b", "b", "c")?);
    assert_ne!(key("a", "b", "c")?, key("a", "c", "c")?);
    assert_ne!(key("a", "b", "c")?, key("a", "b", "d")?);
    assert!(key("a", "", "c").is_err());
    assert!(key("a", "b", "").is_err());
    let invalid =
        Spec { incremental: Some(Workspace { name: "x".into(), worktree: "y".into() }), ..Default::default() };
    assert!(invalid.workspace().is_err());
    assert!(Spec::default().workspace()?.is_none());
    Ok(())
}

#[derive(Serialize, Deserialize)]
struct Snapshot {
    job: String,
    server: String,
    image: Option<String>,
    boot: String,
    sources: Tree,
}

fn cache(folder: &Path, key: &str) -> Result<PathBuf> {
    let worker = folder.parent().and_then(Path::parent).context("missing worker folder")?;
    Ok(worker.join("workspaces").join(key))
}

// A build and disk cleanup can race for one idle workspace. Only a
// missing entry is expected when the other process wins the rename.
fn if_present<T>(result: std::io::Result<T>) -> Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

fn take(from: &Path, to: &Path) -> Result<bool> {
    Ok(if_present(fs::rename(from, to))?.is_some())
}

pub(super) fn make_room(worker: &Path, full: impl Fn() -> Result<bool>) -> Result<()> {
    let root = worker.join("workspaces");
    if !root.try_exists()? {
        return Ok(());
    }
    let trash = worker.join("discarded-workspace");
    remove_all(&trash)?;
    let mut idle = Vec::new();
    for entry in fs::read_dir(root)? {
        let path = entry?.path();
        if let Some(meta) = if_present(path.symlink_metadata())? {
            idle.push((meta.modified()?, path));
        }
    }
    idle.sort_unstable();
    for (_, path) in idle {
        if !full()? {
            break;
        }
        if take(&path, &trash)? {
            remove_all(&trash)?;
        }
    }
    Ok(())
}

#[test]
fn disk_pressure_reclaims_the_oldest_idle_build_first() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let dir = tmp.path();
    make_room(dir, || Ok(true))?;
    let root = dir.join("workspaces");
    let old = root.join("z");
    let new = root.join("a");
    fs::create_dir_all(&old)?;
    fs::create_dir_all(&new)?;
    fs::File::open(&old)?.set_modified(std::time::UNIX_EPOCH)?;
    make_room(dir, || Ok(old.exists()))?;
    assert!(new.exists());
    assert!(!old.exists());
    assert!(!take(&old, &dir.join("jobs"))?);
    assert!(if_present(old.symlink_metadata())?.is_none());
    let file = dir.join("file");
    fs::write(&file, [])?;
    assert!(take(&new, &file).is_err());
    assert!(if_present(file.join("child").symlink_metadata()).is_err());
    assert!(take(&new, &dir.join("jobs"))?);
    make_room(dir, || Ok(true))?;
    assert!(dir.join("jobs").exists());
    assert!(!dir.join("discarded-workspace").exists());
    Ok(())
}

/// Start from a freshly unpacked source tree. Keep generated paths only
/// from a confirmed previous job. Never follow a link in the old tree.
pub fn restore(folder: &Path, job: &Job, spec: &Spec, tree: &Tree, files: &Files, prior: Option<&str>) -> Result<bool> {
    let Some(key) = spec.workspace()? else { return Ok(false) };
    let saved = cache(folder, &key)?;
    let current = Snapshot {
        job: job.id.clone(),
        server: job.server.clone(),
        image: spec.image.clone(),
        boot: fs::read_to_string("/proc/sys/kernel/random/boot_id")?,
        sources: tree.clone(),
    };
    let root = folder.join("files");
    let mut reused = false;
    let previous = folder.join("previous");
    if let Some(expected) = prior
        && take(&saved, &previous)?
    {
        let merge = || -> Result<()> {
            let old: Snapshot = serde_json::from_slice(&fs::read(previous.join("snapshot"))?)?;
            ensure!(
                old.job == expected
                    && old.image == current.image
                    && old.server == current.server
                    && old.boot == current.boot,
                "different workspace"
            );
            merge_sources(&previous, &old.sources, &root, tree)
        };
        if merge().is_ok() {
            reused = true;
        } else {
            // A partial merge must never become the next build.
            remove_all(&root)?;
            fs::create_dir(&root)?;
            files.unpack(tree, &root)?;
        }
        remove_all(&previous)?;
    }
    fs::write(folder.join("snapshot"), serde_json::to_vec(&current)?)?;
    Ok(reused)
}

fn merge_sources(old: &Path, before: &Tree, new: &Path, after: &Tree) -> Result<()> {
    let worktree = |p: &str| p == "worktree" || p.starts_with("worktree/");
    // A different external input may invalidate an arbitrary generated file.
    ensure!(
        before.0.iter().filter(|(p, _)| !worktree(p)).eq(after.0.iter().filter(|(p, _)| !worktree(p))),
        "changed inputs"
    );
    for (name, entry) in before.0.iter().filter(|(p, _)| worktree(p)) {
        let from = old.join(name);
        let meta = from.symlink_metadata()?;
        let same = after.0.get(name) == Some(entry);
        match entry {
            Entry::Folder => {
                ensure!(meta.is_dir(), "source folder replaced");
                if same {
                    for item in fs::read_dir(&from)? {
                        let item = item?;
                        let file = item.file_name();
                        let path = format!("{name}/{}", file.to_str().context("non-UTF8 generated path")?);
                        if !before.0.contains_key(&path) && !after.0.contains_key(&path) {
                            fs::rename(item.path(), new.join(path))?;
                        }
                    }
                }
            }
            Entry::File { content, run } => {
                ensure!(
                    meta.is_file() && (meta.mode() & 0o111 != 0) == *run && Files::matches(&from, content)?,
                    "previous job modified a source file"
                );
                if same {
                    let target = new.join(name);
                    ensure!(meta.mode() == target.symlink_metadata()?.mode(), "source permissions changed");
                    fs::rename(from, target)?;
                }
            }
            Entry::Link(to) => {
                ensure!(meta.is_symlink() && fs::read_link(&from)? == Path::new(to), "source link replaced");
                if same {
                    fs::rename(from, new.join(name))?;
                }
            }
        }
    }
    Ok(())
}

/// Called only after the worker knows no process can write the job files.
pub fn save(folder: &Path, spec: &Spec) -> Result<()> {
    let Some(key) = spec.workspace()? else { return Ok(()) };
    let path = cache(folder, &key)?;
    let tree = folder.join("files/worktree");
    ensure!(folder.join("files").symlink_metadata()?.is_dir() && tree.symlink_metadata()?.is_dir(), "worktree removed");
    // A job can hard-link a build product into output/. Another build must
    // never change bytes that the worker is about to return to the server.
    for item in walkdir::WalkDir::new(folder.join("files/output")).follow_root_links(false) {
        let item = item?;
        ensure!(item.file_type().is_dir() || item.metadata()?.nlink() == 1, "linked result");
    }
    remove_all(&path)?;
    fs::create_dir_all(&path)?;
    fs::rename(tree, path.join("worktree"))?;
    fs::rename(folder.join("snapshot"), path.join("snapshot"))?;
    Ok(())
}

#[test]
fn only_the_last_success_on_the_same_worker_is_reusable() -> Result<()> {
    use super::{End, Role};
    let root = tempfile::tempdir()?;
    let db = root.path().join("server");
    let (mut server, _) = Server::open(&db)?;
    let id = server.id().to_owned();
    server.add("a", "oak", Role::Machine)?;
    server.add("b", "pine", Role::Machine)?;
    let spec = Spec {
        input: Some(super::files::Content { hash: "f".repeat(64), size: 1 }),
        incremental: Some(Workspace { name: "game".into(), worktree: "tree".into() }),
        ..Default::default()
    };
    let key = &spec.workspace()?.unwrap();
    let spec = serde_json::to_string(&spec)?;
    let jobs: Vec<_> = (0..7)
        .map(|n| -> Result<Job> {
            let job = format!("build{n}");
            server.submit(&id, &job, &spec)?;
            Ok(server.store().get(&job)?.unwrap())
        })
        .collect::<Result<_>>()?;
    assert!(server.previous_build(key)?.is_none());
    let mut builds = ActiveBuilds::default();
    assert!(server.assign_build(&jobs[0], "a", vec![2], key, &mut builds)?);
    assert_eq!(builds.pending(&server, &Spec::default(), Some(key), &[])?, Some(Pending::Waiting(jobs[0].id.clone())));
    assert!(!server.assign_build(&jobs[1], "b", vec![], key, &mut builds)?);
    assert_eq!(server.previous_build(key)?.unwrap().devices, [2]);
    assert!(server.reuse(&jobs[0].id)?.is_none());
    assert!(!server.assign_build(&jobs[0], "b", vec![], "other", &mut Default::default())?);
    drop(server);
    let (mut server, _) = Server::open(&db)?;
    assert!(!server.assign_build(&jobs[1], "b", vec![], key, &mut Default::default())?);
    for (n, worker, outcome, next, reuse) in [
        (0, "a", Outcome::Succeeded, "a", true),
        (1, "a", Outcome::Failed, "a", false),
        (2, "a", Outcome::Succeeded, "b", false),
        (3, "b", Outcome::Failed, "a", false),
    ] {
        let mut job = server.previous_build(key)?.unwrap();
        assert_eq!(job.id, jobs[n].id);
        assert_eq!(job.worker.as_deref(), Some(worker));
        job.end = Some(End::test(outcome));
        server.learn(&[job], &[worker.to_owned()])?;
        assert!(server.assign_build(&jobs[n + 1], next, vec![], key, &mut Default::default())?);
        assert_eq!(server.reuse(&jobs[n + 1].id)?, reuse.then(|| jobs[n].id.clone()));
    }
    server.remove("oak")?;
    assert!(server.assign_build(&jobs[5], "b", vec![], key, &mut Default::default())?);
    assert!(server.reuse(&jobs[5].id)?.is_none());
    // The original worker returns with no journal entry for its old grant.
    let mut newer = server.previous_build(key)?.unwrap();
    newer.end = Some(End::test(Outcome::Succeeded));
    server.learn(&[newer], &["b".into()])?;
    server.add("a", "oak", Role::Machine)?;
    assert_eq!(server.held(&["a".into()], &[])?[0].id, jobs[4].id);
    assert!(!server.assign_build(&jobs[6], "b", vec![], key, &mut Default::default())?);
    assert!(server.cancel(&jobs[6].id)?);
    assert!(!server.assign_build(&jobs[6], "b", vec![], "other", &mut Default::default())?);
    Ok(())
}

#[test]
fn refresh_sources_and_keep_private_build_products() -> Result<()> {
    use std::os::unix::fs::{PermissionsExt, symlink};

    use super::files::Capture;
    let root = tempfile::tempdir()?;
    let old = root.path().join("old");
    let new = root.path().join("new");
    let mut trees = vec![];
    for (dir, names) in [(&old, ["same", "changed", "deleted"]), (&new, ["same", "changed", "added"])] {
        fs::create_dir_all(dir.join("worktree"))?;
        let mut manifest = Capture::default();
        manifest.insert("worktree".into(), Entry::Folder)?;
        for name in names {
            let path = format!("worktree/{name}");
            let file = dir.join(&path);
            fs::write(&file, if name == "changed" { dir.to_str().unwrap() } else { name })?;
            manifest.add(vec![(path, file)])?;
        }
        symlink("same", dir.join("worktree/link"))?;
        manifest.insert("worktree/link".into(), Entry::Link("same".into()))?;
        trees.push(manifest.tree);
    }
    let before = &trees[0];
    let after = &trees[1];
    let same = old.join("worktree/same");
    let changed = new.join("worktree/changed");
    let inode = same.metadata()?.ino();
    let old_link = old.join("worktree/link");
    let link_inode = old_link.symlink_metadata()?.ino();
    fs::write(old.join("worktree/product"), "built")?;
    fs::write(old.join("worktree/added"), "obsolete")?;
    let mut external = after.clone();
    external.0.insert("input".into(), Entry::Folder);
    assert!(merge_sources(&old, before, &new, &external).is_err());
    fs::set_permissions(&same, fs::Permissions::from_mode(0o755))?;
    assert!(merge_sources(&old, before, &new, after).is_err());
    fs::rename(new.join("worktree/link"), &old_link)?;
    fs::set_permissions(&same, fs::Permissions::from_mode(0o444))?;
    assert!(merge_sources(&old, before, &new, after).unwrap_err().to_string().contains("permissions"));
    fs::set_permissions(&same, new.join("worktree/same").metadata()?.permissions())?;
    fs::rename(new.join("worktree/product"), old.join("worktree/product"))?;
    fs::rename(new.join("worktree/link"), &old_link)?;
    merge_sources(&old, before, &new, after)?;
    assert_eq!(new.join("worktree/same").metadata()?.ino(), inode);
    assert_eq!(new.join("worktree/link").symlink_metadata()?.ino(), link_inode);
    assert_eq!(fs::read_to_string(changed)?, new.to_str().unwrap());
    assert_eq!(fs::read_to_string(new.join("worktree/product"))?, "built");
    assert_eq!(fs::read_to_string(new.join("worktree/added"))?, "added");
    assert!(!new.join("worktree/deleted").exists());
    Ok(())
}

#[test]
fn a_snapshot_has_one_owner_and_cannot_alias_returned_files() -> Result<()> {
    use super::files::Content;
    let mut spec = Spec {
        input: Some(Content { hash: String::new(), size: 0 }),
        incremental: Some(Workspace { name: "game".into(), worktree: "a".into() }),
        image: Some("image".into()),
        ..Default::default()
    };
    let mut job = Job {
        project: String::new(),
        producers: vec![],
        id: "id".into(),
        server: "s".into(),
        spec: String::new(),
        worker: None,
        devices: vec![],
        canceled: false,
        end: None,
    };
    let root = tempfile::tempdir()?;
    let folder = root.path().join("jobs/id");
    let files = Files::open(&root.path().join("store"), false)?;
    let tree = Tree([("worktree".into(), Entry::Folder), ("output".into(), Entry::Folder)].into());
    let dir = folder.join("files");
    fs::create_dir_all(&dir)?;
    files.unpack(&tree, &dir)?;
    assert!(!restore(&folder, &job, &spec, &tree, &files, None)?);
    for case in ["success", "image", "server", "job", "boot", "missing"] {
        let file = dir.join("worktree/file");
        fs::write(&file, case)?;
        let out = dir.join("output/out");
        fs::hard_link(&file, &out)?;
        assert!(save(&folder, &spec).is_err());
        fs::remove_file(&out)?;
        fs::write(&out, "a result")?;
        save(&folder, &spec)?;
        if case == "boot" {
            let path = cache(&folder, &spec.workspace()?.unwrap())?.join("snapshot");
            let mut old: Snapshot = serde_json::from_slice(&fs::read(&path)?)?;
            old.boot = "other".into();
            fs::write(path, serde_json::to_vec(&old)?)?;
        }
        remove_all(&dir)?;
        fs::create_dir(&dir)?;
        files.unpack(&tree, &dir)?;
        if case == "image" {
            spec.image = Some("new".into());
        }
        if case == "server" {
            job.server = "new".into();
        }
        let expected = match case {
            "job" => Some("other"),
            "missing" => None,
            _ => Some("id"),
        };
        assert_eq!(restore(&folder, &job, &spec, &tree, &files, expected)?, case == "success", "{case}");
        assert_eq!(file.exists(), case == "success");
    }
    Ok(())
}

#[test]
fn unchanged_source_means_the_same_bytes_not_only_the_same_size() -> Result<()> {
    use super::files::Capture;
    let root = tempfile::tempdir()?;
    let source = root.path().join("file");
    fs::write(&source, "print(1)")?;
    let mut sources = Capture::default();
    sources.add(vec![("file".into(), source.clone())])?;
    let (_, content, _) = sources.tree.files().next().unwrap();
    assert!(Files::matches(&source, content)?);
    fs::write(&source, "print(2)")?;
    assert!(!Files::matches(&source, content)?);
    Ok(())
}
