//! The operator chooses the local path. The server can only compare volume IDs.
use std::{
    collections::{HashMap, HashSet},
    fs::{self, File},
    io::Write,
    os::fd::AsRawFd,
    path::{Path, PathBuf},
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};

use super::{Cause, End, check_id, secret};

const MARKER: &str = ".podly-volume";
pub(super) const TOO_LARGE: &str = "shared output exceeded its limit";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Volume {
    pub(super) path: PathBuf,
    pub id: String,
}

impl Volume {
    pub fn load(file: &Path) -> Result<Option<Self>> {
        if !file.try_exists()? {
            return Ok(None);
        }
        Ok(serde_json::from_slice(&fs::read(file)?)?)
    }

    pub fn save(file: &Path, volume: &Option<Self>) -> Result<()> {
        let mut tmp = tempfile::NamedTempFile::new_in(file.parent().context("missing folder")?)?;
        serde_json::to_writer(&mut tmp, volume)?;
        tmp.as_file().sync_all()?;
        tmp.persist(file)?;
        Ok(())
    }

    pub fn server(folder: &Path, path: Option<&Path>) -> Result<Option<Self>> {
        let file = folder.join("volume.json");
        let saved = Self::load(&file)?;
        if let Some(old) = &saved {
            if let Some(path) = path {
                ensure!(path.canonicalize()? == old.path, "the server already uses {}", old.path.display());
            }
            return Ok(saved);
        }
        let Some(path) = path else { return Ok(None) };
        let path = path.canonicalize().context("the shared folder must already exist")?;
        let marker = path.join(MARKER);
        if !marker.try_exists()? {
            let mut file = File::create_new(&marker)?;
            writeln!(file, "{}", secret()?)?;
            file.sync_all()?;
        }
        for name in ["data", "output"] {
            let dir = path.join(name);
            if !dir.try_exists()? {
                fs::create_dir(&dir)?;
            }
            ensure!(dir.symlink_metadata()?.is_dir(), "expected a directory at shared/{name}");
            let child = dir.join(MARKER);
            if !child.try_exists()? {
                let mut file = File::create_new(&child)?;
                file.write_all(&fs::read(&marker)?)?;
                file.sync_all()?;
            }
        }
        let volume = Some(Self::open(&path)?);
        Self::save(&file, &volume)?;
        Ok(volume)
    }

    pub fn open(path: &Path) -> Result<Self> {
        let path = path.canonicalize()?;
        ensure!(
            !path.to_str().context("shared path needs UTF-8")?.contains(':'),
            "a shared path cannot contain a colon"
        );
        let id =
            fs::read_to_string(path.join(MARKER)).context("cannot find the shared volume marker")?.trim().to_owned();
        ensure!(id.len() == 64 && id.bytes().all(|c| c.is_ascii_hexdigit()), "invalid shared volume marker");
        let volume = Self { path, id };
        volume.check()?;
        Ok(volume)
    }

    fn check_at(&self, root: &Path) -> Result<()> {
        ensure!(fs::read_to_string(root.join(MARKER))?.trim() == self.id, "wrong shared volume");
        for name in ["data", "output"] {
            let dir = root.join(name);
            ensure!(dir.symlink_metadata()?.is_dir(), "expected a directory at shared/{name}");
            ensure!(fs::read_to_string(dir.join(MARKER))?.trim() == self.id, "wrong shared/{name} volume");
        }
        Ok(())
    }

    pub fn check_registration(local: Option<&Self>, remote_id: Option<&str>) -> Result<()> {
        ensure!(
            local.map(|v| v.id.as_str()) == remote_id,
            "shared volume mismatch. If the server uses shared storage, run podly cluster join --no-start --shared-data DIR on the stopped worker with the local path to that volume"
        );
        Ok(())
    }

    pub fn check(&self) -> Result<()> {
        self.check_at(&self.path).with_context(|| format!("check the shared volume at {}", self.path.display()))
    }

    fn owner(&self, root: &Path, job: &str) -> PathBuf {
        root.join(".podly-owners").join(format!("{job}.{}", self.id))
    }

    // Use the same open directory for the marker and the write. A detached
    // mount must never leave a new output directory on the underlying disk.
    pub fn prepare(&self, job: &str, server: &str) -> Result<String> {
        check_id(job)?;
        let dir = File::open(&self.path)?;
        let root = PathBuf::from(format!("/proc/self/fd/{}", dir.as_raw_fd()));
        self.check_at(&root)?;
        let output = root.join("output").join(job);
        // The output directory is writable by the job. Keep the identity of
        // the server that created it outside both mounts.
        let owners = root.join(".podly-owners");
        fs::create_dir_all(&owners)?;
        ensure!(owners.symlink_metadata()?.is_dir(), "invalid owners folder");
        let owner = self.owner(&root, job);
        // Preparation can repeat only before journal acceptance. Publish the
        // owner first, so an interrupted attempt never leaves an unmarked folder.
        if owner.try_exists()? {
            ensure!(
                owner.symlink_metadata()?.is_file() && fs::read_to_string(&owner)? == server,
                "the shared output belongs to another server"
            );
        } else {
            ensure!(!output.try_exists()?, "shared output already exists without an owner");
            let mut file = tempfile::NamedTempFile::new_in(&owners)?;
            file.write_all(server.as_bytes())?;
            file.as_file().sync_all()?;
            file.persist_noclobber(owner)?;
        }
        if output.try_exists()? {
            ensure!(
                output.symlink_metadata()?.is_dir() && fs::read_dir(&output)?.next().is_none(),
                "expected an empty shared output folder for {job}"
            );
        } else {
            fs::create_dir(&output).with_context(|| format!("cannot create shared output for {job}"))?;
        }
        // Check the actual mounts inside the container before executing any job code.
        Ok(format!(
            "for marker in /shared/data/{MARKER} /shared/output/{MARKER}; do
  read -r volume < \"$marker\" && [ \"$volume\" = '{}' ] || {{ echo 'wrong shared volume' >&2; exit 1; }}
done
unset marker volume
[ /shared/output/{job} -ef /shared-output ] || {{ echo 'wrong shared output' >&2; exit 1; }}
",
            self.id
        ))
    }

    pub fn clean(&self, job: &super::Job, dry_run: bool) -> Result<bool> {
        check_id(&job.id)?;
        let dir = File::open(&self.path)?;
        let root = PathBuf::from(format!("/proc/self/fd/{}", dir.as_raw_fd()));
        self.check_at(&root)?;
        let output = root.join("output").join(&job.id);
        if !output.try_exists()? {
            return Ok(false);
        }
        ensure!(output.symlink_metadata()?.is_dir(), "expected a shared output folder");
        let owner = self.owner(&root, &job.id);
        ensure!(
            fs::read_to_string(&owner).context("unknown owner of shared output")? == job.server,
            "the shared output belongs to another server"
        );
        if !dry_run {
            super::files::remove_all(&output)?;
            fs::remove_file(owner)?;
        }
        Ok(true)
    }

    pub fn mounts(&self, job: &str) -> [String; 4] {
        let path = self.path.display();
        [
            // Require the volume-specific marker again when Podman creates
            // the mounts, including for direct programs without a shell.
            format!("--volume={}:/job/.shared-owner:ro", self.owner(&self.path, job).display()),
            format!("--volume={path}/data:/shared/data:ro"),
            format!("--volume={path}/output:/shared/output:ro"),
            format!("--volume={path}/output/{job}:/shared-output:rw"),
        ]
    }
}

/// Run at most one potentially blocking probe. Never wait for NFS on the
/// worker thread. A stale result cannot advertise capacity indefinitely.
#[derive(Default)]
pub struct Probe {
    pending: Option<thread::JoinHandle<Result<()>>>,
    checked: Option<Instant>,
    ready: bool,
}

impl Probe {
    pub fn ready(&mut self, volume: &Volume) -> bool {
        if let Some(task) = &self.pending {
            if task.is_finished() {
                let result = self
                    .pending
                    .take()
                    .and_then(|t| t.join().ok())
                    .unwrap_or_else(|| Err(anyhow::anyhow!("volume check failed")));
                if let Err(error) = &result {
                    eprintln!("podly worker: {error:#}");
                }
                self.checked = Some(Instant::now());
                self.ready = result.is_ok();
            }
        } else if self.checked.is_none_or(|t| t.elapsed() >= Duration::from_secs(1)) {
            let volume = volume.clone();
            self.pending = Some(thread::spawn(move || volume.check()));
        }
        self.ready && self.checked.is_some_and(|t| t.elapsed() < Duration::from_secs(3))
    }
}

/// Size checks may wait for an NFS server. Never block worker supervision.
#[derive(Default)]
pub struct Sizes {
    // A surviving container still has the mounts of its original membership.
    volumes: HashMap<String, Volume>,
    scans: HashMap<String, thread::JoinHandle<bool>>,
    finishing: HashMap<String, (super::Gone, thread::JoinHandle<Result<bool>>)>,
    next: Option<Instant>,
    pub exceeded: HashSet<String>,
}

impl Sizes {
    pub fn register(&mut self, member: String, volume: Volume) {
        self.volumes.insert(member, volume);
    }

    fn volume(&self, job: &super::Job) -> Option<Volume> {
        self.volumes.get(job.worker.as_ref()?).cloned()
    }

    /// A periodic observation cannot cover writes between that observation
    /// and exit. Start exactly one last scan after the container is gone.
    pub fn finish(&mut self, job: &super::Job, gone: super::Gone, gb: u32) {
        let volume = self.volume(job);
        let id = gone.job.clone();
        let exceeded = self.exceeded.remove(&id);
        let previous = self.scans.remove(&id);
        let task = thread::spawn(move || {
            if exceeded || previous.is_some_and(|scan| scan.join().unwrap_or_default()) {
                return Ok(true);
            }
            volume.context("missing original volume settings")?.over_limit(&id, u64::from(gb) * 1_000_000_000)
        });
        self.finishing.insert(gone.job.clone(), (gone, task));
    }

    pub fn checking(&self, id: &str) -> bool {
        self.finishing.contains_key(id)
    }

    pub fn checked(&mut self, id: &str) -> Option<super::Gone> {
        if !self.finishing.get(id)?.1.is_finished() {
            return None;
        }
        let (mut gone, task) = self.finishing.remove(id)?;
        match task.join().unwrap_or_else(|_| Err(anyhow::anyhow!("size check failed"))) {
            Ok(false) => {}
            Ok(true) => gone.end = gone.end.then(End::failed(Cause::Other, TOO_LARGE)),
            Err(error) => {
                gone.end = gone.end.then(End::failed(Cause::Other, format!("cannot check shared output: {error:#}")))
            }
        }
        Some(gone)
    }

    pub fn check(&mut self, running: &[super::Job]) {
        if self.volumes.is_empty() {
            return;
        }
        for (id, scan) in self.scans.extract_if(|_, scan| scan.is_finished()) {
            if scan.join().unwrap_or_default() {
                self.exceeded.insert(id);
            }
        }
        self.exceeded.retain(|id| running.iter().any(|job| &job.id == id));
        if running.is_empty() || self.next.is_some_and(|t| Instant::now() < t) {
            return;
        }
        self.next = Some(Instant::now() + Duration::from_secs(1));
        for job in running {
            let id = &job.id;
            if self.checking(id) || self.scans.contains_key(id) || self.exceeded.contains(id) {
                continue;
            }
            let Some(volume) = self.volume(job) else { continue };
            let Ok(spec) = serde_json::from_str::<super::container::Spec>(&job.spec) else { continue };
            let Some(gb) = spec.shared_output_gb else { continue };
            let id = id.clone();
            let scan = thread::spawn(move || {
                volume.over_limit(&id, u64::from(gb) * 1_000_000_000).unwrap_or_else(|error| {
                    eprintln!("cannot check shared output for {id}: {error:#}");
                    false
                })
            });
            self.scans.insert(job.id.clone(), scan);
        }
    }
}

impl Volume {
    fn over_limit(&self, job: &str, limit: u64) -> Result<bool> {
        let dir = File::open(&self.path)?;
        let root = PathBuf::from(format!("/proc/self/fd/{}", dir.as_raw_fd()));
        self.check_at(&root)?;
        let path = root.join("output").join(job);
        ensure!(path.symlink_metadata()?.is_dir(), "missing shared output directory");
        let mut bytes = 0u64;
        for item in walkdir::WalkDir::new(path).follow_root_links(false) {
            let item = match item {
                Err(error) if error.io_error().is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) => continue,
                other => other?,
            };
            if item.file_type().is_file() {
                match item.metadata() {
                    Ok(meta) => bytes = bytes.saturating_add(meta.len()),
                    Err(error) if error.io_error().is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) => {
                        continue;
                    }
                    Err(error) => return Err(error.into()),
                }
                if bytes > limit {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
}

#[test]
fn preparation_never_adopts_an_unknown_or_used_folder() -> Result<()> {
    let root = tempfile::tempdir()?;
    let volume = Volume::server(root.path(), Some(root.path()))?.unwrap();
    let output = root.path().join("output/job");
    fs::create_dir(&output)?;
    assert!(volume.prepare("job", "a").is_err());
    fs::remove_dir(&output)?;
    volume.prepare("job", "a")?;
    assert!(volume.prepare("job", "b").is_err());
    fs::remove_dir(&output)?;
    volume.prepare("job", "a")?;
    fs::write(output.join("file"), "keep")?;
    assert!(volume.prepare("job", "a").is_err());
    assert_eq!(fs::read(output.join("file"))?, b"keep");
    Ok(())
}

#[test]
fn periodic_and_final_scans_agree_with_the_shared_output_model() -> Result<()> {
    use super::{End, Gone, Job, Outcome, container::Spec};
    let root = tempfile::tempdir()?;
    let volume = Volume::server(root.path(), Some(root.path()))?.unwrap();
    volume.prepare("job", "s")?;
    let spec = Spec { shared_output_gb: Some(1), ..Default::default() };
    let job = Job {
        project: String::new(),
        producers: vec![],
        id: "job".into(),
        server: "s".into(),
        spec: serde_json::to_string(&spec)?,
        worker: Some("oak".into()),
        devices: vec![],
        end: None,
        canceled: false,
    };
    let output = root.path().join("output/job");
    let set_size = |size: Option<u64>| -> Result<()> {
        if output.exists() {
            fs::remove_dir_all(&output)?;
        }
        if let Some(bytes) = size {
            fs::create_dir(&output)?;
            if bytes > 0 {
                File::create(output.join("file"))?.set_len(bytes)?;
            }
        }
        Ok(())
    };
    // SharedOutput.tla has three readings. Check both an empty directory
    // and a sparse file exactly at the limit for the "within" reading.
    const LIMIT: u64 = 1_000_000_000;
    let readings = [None, Some(0), Some(LIMIT), Some(LIMIT + 1)];
    for (early, last) in readings.into_iter().flat_map(|a| readings.map(|b| (a, b))) {
        for poll in [false, true] {
            let start = Instant::now();
            let mut sizes = Sizes::default();
            sizes.register("oak".into(), volume.clone());
            set_size(early)?;
            sizes.check(std::slice::from_ref(&job));
            while !sizes.scans["job"].is_finished() {
                ensure!(start.elapsed() < Duration::from_secs(5), "periodic scan stalled");
                thread::sleep(Duration::from_millis(1));
            }
            set_size(last)?;
            if poll {
                sizes.check(std::slice::from_ref(&job));
                assert_eq!(sizes.exceeded.contains("job"), early.is_some_and(|bytes| bytes > LIMIT));
            }
            let logs = super::Message::from("stderr: omitted 127 bytes in the middle");
            let end = End { logs: logs.clone(), ..End::exited(0) };
            let gone = Gone { job: job.id.clone(), end };
            sizes.finish(&job, gone, 1);
            let result = loop {
                if let Some(gone) = sizes.checked("job") {
                    break gone;
                }
                ensure!(start.elapsed() < Duration::from_secs(5), "final scan stalled");
                thread::sleep(Duration::from_millis(1));
            };
            assert_eq!(result.end.logs, logs);
            if early.is_some_and(|bytes| bytes > LIMIT) || last.is_some_and(|bytes| bytes > LIMIT) {
                assert_eq!(result.end, End { logs, ..End::failed(Cause::Other, TOO_LARGE) });
            } else if last.is_none() {
                assert!(result.end.message.to_string().contains("cannot check shared output"));
                assert_eq!(result.end.outcome, Outcome::Failed);
            } else {
                assert_eq!(result.end, End { logs, ..End::exited(0) });
            }
        }
    }
    Ok(())
}
