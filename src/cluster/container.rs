//! One container per job. Podman isolates the job, and podly itself remembers
//! what happened to it.
//!
//! For each job, a small helper process runs `podman run` and writes down how
//! it ended. Both hold a lock on the job's folder and outlive the worker. If
//! the lock is free, nothing can start or run the container any more.
//!
//! This needs three things from Podman: the exit code of `podman run`, `podman
//! rm --force`, and `podman container exists`. It does not read container
//! states, because those can be wrong after a crash and differ by version.
use std::{
    collections::VecDeque,
    fs::{self, File, TryLockError},
    io::{Read, Write},
    os::unix::{
        fs::{MetadataExt, PermissionsExt},
        process::CommandExt,
    },
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::Duration,
};

use anyhow::{Context, Result, anyhow, bail, ensure};
use serde::{Deserialize, Serialize};

use super::{
    End, Gone, Job, Outcome, Permit,
    files::{Content, Files, Tree, remove_all},
    volume::Volume,
};

/// How much of its output a job can save, for each of the two streams.
pub(super) const LONGEST_OUTPUT: usize = 64 << 20;

/// What a client asks for. It never becomes part of a command.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub script: String,
    /// Large shell commands travel with the input files under /job/command.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub command_file: bool,
    #[serde(default)]
    pub project: String,
    #[serde(default)]
    pub incremental: Option<super::workspace::Workspace>,
    #[serde(default)]
    pub image: Option<String>,
    #[serde(default)]
    pub runtime: super::runtime::Runtime,
    #[serde(default)]
    pub replaces: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub env: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    pub required: Vec<String>,
    #[serde(default)]
    pub after: Vec<super::after::After>,
    #[serde(default)]
    pub bash: bool,
    #[serde(default)]
    pub resources: super::placement::Request,
    /// In seconds.
    pub timeout: Option<u32>,
    /// The server records the limit at submission. Without a limit the job has no shared mounts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shared_output_gb: Option<u32>,
    /// The list of the files that the job needs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Content>,
}

/// The jobs of one worker on this machine.
#[derive(Clone)]
pub struct Containers {
    /// Has one folder for each job, with these entries.
    ///
    /// - `files`: what the job sees as `/job`, with `input`, `worktree` and `output`
    /// - `list`: the names and contents of what it left in `output`
    /// - `lock`: held while anything may start or run the container
    /// - `stdout`, `stderr`: the output of the job
    /// - `result`: how `podman run` ended
    /// - `stopped`: why the worker ended the job
    pub folder: PathBuf,
    pub image: String,
    pub oci_runtime: Option<&'static str>,
    pub enforced: bool,
    pub volume: Option<Volume>,
    /// This program, for the helper.
    pub podly: PathBuf,
}

/// A job that is ready to start, with its lock.
pub struct Prepared {
    pub(super) incremental: Option<bool>,
    timeout: Option<u32>,
    lock: File,
    args: Vec<String>,
}

pub fn check_variable(key: &str) -> Result<()> {
    ensure!(
        !key.is_empty()
            && !key.starts_with("PODLY_")
            && key
                .bytes()
                .enumerate()
                .all(|(i, c)| c == b'_' || c.is_ascii_alphabetic() || (i > 0 && c.is_ascii_digit())),
        "invalid or reserved environment variable name {key:?}"
    );
    Ok(())
}

/// Sandboxes are called `podly-...`. A job must never be mistaken for one.
fn name(id: &str) -> String {
    format!("podlyjob-{id}")
}

/// Seconds since this machine started. Nobody can set this clock.
fn uptime() -> Result<f64> {
    let text = fs::read_to_string("/proc/uptime")?;
    text.split(' ').next().and_then(|n| n.parse().ok()).context("cannot read /proc/uptime")
}

fn podman(args: &[&str]) -> Result<std::process::Output> {
    Command::new("podman").args(args).stdin(Stdio::null()).output().context("cannot run Podman")
}

impl Containers {
    pub fn job(&self, id: &str) -> PathBuf {
        self.folder.join(id)
    }

    pub fn output(&self, id: &str, stream: Stream) -> PathBuf {
        self.job(id).join(stream.file())
    }

    /// Write the files of a job. Do this before the worker accepts it, so that
    /// a full disk costs nothing.
    pub fn prepare(&self, job: &Job, input: Option<(&Files, &Tree)>) -> Result<Prepared> {
        self.prepare_build(job, input, None)
    }

    pub fn prepare_build(&self, job: &Job, input: Option<(&Files, &Tree)>, prior: Option<&str>) -> Result<Prepared> {
        let spec: Spec = serde_json::from_str(&job.spec).context("cannot understand the job")?;
        let folder = self.job(&job.id);
        // Left by a worker that ended before it accepted the job.
        remove_all(&folder)?;
        fs::create_dir_all(folder.join("files"))?;
        let mut reused = false;
        if let Some((files, tree)) = input {
            files.unpack(tree, &folder.join("files"))?;
            reused = super::workspace::restore(&folder, job, &spec, tree, files, prior)?;
        }
        spec.runtime.check()?;
        fs::create_dir_all(folder.join("files/input"))?;
        let volume = if spec.shared_output_gb.is_some() {
            Some(self.volume.as_ref().context("this job requires a shared volume")?)
        } else {
            None
        };
        let mut guard = volume.map(|v| v.prepare(&job.id, &job.server)).transpose()?.unwrap_or_default();
        for (key, value) in &spec.env {
            check_variable(key)?;
            guard.push_str(&format!("export {key}='{}'\n", value.replace('\'', "'\\''")));
        }
        let script = if spec.bash {
            if !spec.command_file {
                fs::write(folder.join("files/command"), &spec.script)?;
            }
            "command -v bash >/dev/null || { echo 'This job needs Bash in the image for --cmd or standard input.' >&2; exit 127; }\nexec bash -euo pipefail /job/command"
        } else {
            &spec.script
        };
        fs::write(folder.join("files/script"), guard + script)?;
        fs::create_dir(folder.join("files/output"))?;
        let mut lock = File::options().create_new(true).read(true).write(true).open(folder.join("lock"))?;
        lock.lock()?;
        write!(lock, "{}", uptime()?)?;
        let r = &spec.resources;
        let mut options = vec![
            format!("--env=PODLY_TASK_ID={}", job.id),
            format!("--env=PODLY_CPUS={}", r.cpus),
            format!("--env=PODLY_RAM_GB={}", r.ram_gb),
        ];
        if let Some(runtime) = self.oci_runtime {
            options.push(format!("--runtime={runtime}"));
        }
        if spec.incremental.is_some() {
            options.push(format!("--env=PODLY_INCREMENTAL={}", if reused { "reused" } else { "fresh" }));
        }
        if self.enforced {
            options.extend([format!("--cpus={}", r.cpus), format!("--memory={}", u64::from(r.ram_gb) * 1_000_000_000)]);
        }
        for id in &job.devices {
            options.push(format!("--device=nvidia.com/gpu={id}"));
        }
        options.extend(spec.runtime.options(&folder, volume, &job.id)?);
        let image = spec.image.as_deref().map(super::images::hash).transpose()?.unwrap_or(&self.image);
        let mut args = run_args(&job.id, &folder, image, volume, spec.runtime.direct.as_ref())?;
        // Shell jobs export overrides in /job/script. A direct program gets
        // its environment from Podman, with exactly one value for HOME.
        if spec.runtime.direct.is_none() || !spec.env.contains_key("HOME") {
            options.push("--env=HOME=/job".into());
        }
        if spec.runtime.direct.is_some() {
            for (key, value) in &spec.env {
                options.push(format!("--env={key}={value}"));
            }
        }
        args.splice(1..1, options);
        Ok(Prepared { lock, args, timeout: spec.timeout, incremental: spec.incremental.is_some().then_some(reused) })
    }

    /// Start a job, and use up the permit. Whatever goes wrong from here on,
    /// only `look` can tell what happened.
    pub fn launch(&self, permit: Permit, prepared: Prepared) -> Result<Child> {
        let Permit { job: id } = permit;
        let folder = self.job(&id);
        Command::new(&self.podly)
            .args(["worker", "job-helper"])
            .args(prepared.timeout.map(|seconds| format!("--time-limit={seconds}")))
            .arg(&folder)
            .args(prepared.args)
            .stdin(prepared.lock)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0) // A terminal interrupt is for the worker only.
            .spawn()
            .context("cannot start the job helper")
    }

    /// Find out whether anything is left of a job. If not, say how it ended.
    pub fn look(&self, id: &str) -> Result<Option<Gone>> {
        Self::look_in(&self.job(id), id)
    }

    pub(super) fn look_in(folder: &Path, id: &str) -> Result<Option<Gone>> {
        let lock = match File::open(folder.join("lock")) {
            Ok(file) => Some(file),
            // A power loss can leave a journal entry without a job folder.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(error).context("cannot open the job helper lock"),
        };
        if let Some(lock) = &lock {
            match lock.try_lock() {
                Ok(()) => {}
                Err(TryLockError::WouldBlock) => return Ok(None),
                Err(TryLockError::Error(error)) => return Err(error.into()),
            }
        }
        // Podman can fail to remove a container and succeed the next time.
        podman(&["rm", "--force", "--time=0", &name(id)])?;
        let exists = podman(&["container", "exists", &name(id)])?;
        match exists.status.code() {
            Some(1) => {}
            Some(0) => return Ok(None),
            _ => bail!("Podman cannot tell: {}", String::from_utf8_lossy(&exists.stderr).trim()),
        }
        // The job can chmod its bind mount. Restore access before checking
        // required files, saving the workspace or packing the results.
        let root = folder.join("files");
        if root.try_exists()? {
            fs::set_permissions(root, fs::Permissions::from_mode(0o700))?;
        }
        Ok(Some(Gone { job: id.into(), end: recorded_end(folder)? }))
    }

    /// End a job. Repeat this until `look` says that it is over, because the
    /// container may not exist yet.
    pub fn stop(&self, id: &str, why: &str) -> Result<Child> {
        Self::stop_in(&self.job(id), id, why)
    }

    pub(super) fn stop_in(folder: &Path, id: &str, why: &str) -> Result<Child> {
        note_stop(folder, why)?;
        let mut remove = Command::new("podman");
        remove.args(["rm", "--force", "--time=10", &name(id)]);
        remove.stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null());
        remove.spawn().context("cannot run Podman")
    }

    /// Run a tiny job, to see whether Podman does on this machine what this
    /// file expects. A new version of Podman or the kernel could change that.
    pub fn check(&self, devices: impl Iterator<Item = u32>) -> Result<()> {
        self.probe(None).with_context(|| {
            format!("worker isolation check failed with runtime {}", self.oci_runtime.unwrap_or("default"))
        })?;
        for id in devices {
            self.probe(Some(id)).with_context(|| {
                format!(
                    "GPU {id} failed the read-only container check. Check NVIDIA CDI and the OCI runtime. \
                 If nvidia-cdi-hook fails, try --runtime runc or use crun 1.26 or later. \
                 Use --gpus none to start without GPUs"
                )
            })?;
        }
        Ok(())
    }

    fn probe(&self, device: Option<u32>) -> Result<()> {
        let id = format!("check-{}", super::digest(super::secret()?.as_bytes()));
        let spec = serde_json::to_string(&Spec {
            resources: super::placement::Request { ram_gb: 1, ..Default::default() },
            script: [
                if self.enforced { LIMIT_CHECK } else { "" },
                if device.is_some() { GPU_CHECK } else { "" },
                CHECK,
            ]
            .concat(),
            timeout: Some(60),
            ..Default::default()
        })?;
        let job = Job {
            project: String::new(),
            producers: vec![],
            devices: device.into_iter().collect(),
            id: id.clone(),
            server: String::new(),
            spec,
            canceled: false,
            worker: None,
            end: None,
        };
        let mut helper = self.launch(Permit { job: id.clone() }, self.prepare(&job, None)?)?;
        let end = loop {
            thread::sleep(Duration::from_millis(20));
            if let Some(gone) = self.look(&id)? {
                break gone.end;
            }
            if self.overdue(&job)? {
                self.stop(&id, "Podman does not return")?.wait()?;
            }
        };
        helper.wait()?;
        let read = |stream| fs::read_to_string(self.output(&id, stream)).unwrap_or_default();
        let (out, err) = (read(Stream::Stdout), read(Stream::Stderr));
        fs::remove_dir_all(self.job(&id))?;
        let expected = "no network\nno capabilities\nno new privileges\nread-only base\nwritable folder\n";
        // Podman can print diagnostics before the test starts, especially after
        // a power failure. Require the test's own line and retain the warning.
        let diagnostics = err.strip_suffix("error output\n");
        ensure!(
            end == End::failed("exit code 7") && out == expected && diagnostics.is_some(),
            "Podman failed the container check ({})\n{out}{err}",
            end.reason
        );
        if let Some(message) = diagnostics.filter(|s| !s.is_empty()) {
            eprintln!("Podman reported during the startup check: {message:?}");
        }
        Ok(())
    }

    /// Whether a job runs longer than it may.
    pub fn overdue(&self, job: &Job) -> Result<bool> {
        let spec: Spec = serde_json::from_str(&job.spec)?;
        let Some(seconds) = spec.timeout else { return Ok(false) };
        let started: f64 = fs::read_to_string(self.job(&job.id).join("lock"))?.parse()?;
        Ok(uptime()? - started > f64::from(seconds))
    }
}

// Check the actual cgroup. Some hosts accept the options but ignore them.
const LIMIT_CHECK: &str = r#"
read -r quota period </sys/fs/cgroup/cpu.max && [ "$quota" = "$period" ] &&
read -r memory </sys/fs/cgroup/memory.max && [ "$memory" -le 1000065536 ] && [ "$memory" -ge 999934464 ] ||
{ echo 'CPU or memory limit missing. Use --no-enforce-resource-limits to accept unenforced reservations.' >&2; exit 1; }
"#;

// Some CDI configurations expose the device without installing nvidia-smi.
const GPU_CHECK: &str = r#"
if command -v nvidia-smi >/dev/null; then
    case "$(nvidia-smi -L)" in *"GPU "*) ;; *) echo 'No GPU visible' >&2; exit 1;; esac
else
    set -- /dev/nvidia[0-9]*
    [ -c "$1" ] && [ -r "$1" ] && [ -w "$1" ] || { echo 'No accessible GPU' >&2; exit 1; }
fi
"#;

/// Reports what a job can do. Uses nothing but the shell of the image.
const CHECK: &str = r#"
net=no
while read -r name _; do case $name in *:*) [ "$name" = lo: ] || net=$name;; esac; done </proc/net/dev
echo "$net network"
while read -r key value; do
    case "$key $value" in
        "CapBnd: 0000000000000000") echo "no capabilities";; # Not even later.
        "NoNewPrivs: 1") echo "no new privileges";;
    esac
done </proc/self/status
# An ordinary user cannot write there in any case, so look at the mount.
while read -r _ place _ options _; do
    case "$place $options" in "/ ro"|"/ ro,"*) echo "read-only base";; esac
done </proc/mounts
: >/job/check && echo "writable folder"
echo "error output" >&2
exit 7
"#;

impl End {
    /// A stop or a failed output check overrides the process exit, but the
    /// stream diagnostics appended by `run` still describe the saved logs.
    pub(super) fn failed_after(&self, reason: impl Into<String>) -> Self {
        let mut failure = Self::failed(reason);
        if let Some((_, warnings)) = self.reason.split_once(", ")
            && (warnings.starts_with("stdout: ") || warnings.starts_with("stderr: "))
        {
            failure.reason.push_str(", ");
            failure.reason.push_str(warnings);
        }
        failure
    }
}

fn recorded_end(folder: &Path) -> Result<End> {
    let result = match fs::read_to_string(folder.join("result")) {
        Ok(text) => serde_json::from_str::<End>(&text).context("damaged result"),
        Err(_) => Ok(End::failed("the machine or its Podman stopped")),
    };
    match (fs::read_to_string(folder.join("stopped")), result) {
        (Ok(why), Ok(end)) => Ok(end.failed_after(why)),
        (Ok(why), Err(_)) => Ok(End::failed(why)),
        (Err(_), result) => result,
    }
}

/// The first reason counts, and none if the job ended just in time.
pub(super) fn note_stop(folder: &Path, why: &str) -> Result<()> {
    if !folder.join("result").exists() && !folder.join("stopped").exists() {
        fs::write(folder.join("stopped"), why)?;
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stream {
    Stdout,
    Stderr,
}

impl Stream {
    pub fn file(self) -> &'static str {
        match self {
            Self::Stdout => "stdout",
            Self::Stderr => "stderr",
        }
    }
}

/// Scripts reach the container as files. Direct arguments come after the
/// image, where Podman cannot interpret them as its own options.
fn run_args(
    id: &str,
    folder: &Path,
    image: &str,
    volume: Option<&Volume>,
    direct: Option<&super::runtime::Direct>,
) -> Result<Vec<String>> {
    let owner = fs::metadata(folder)?;
    let folder = folder.to_str().filter(|path| !path.contains(':')).context("the worker's folder has an odd name")?;
    ensure!(!image.starts_with('-'), "invalid image");
    let mut args: Vec<_> = [
        "run",
        "--pull=never",
        "--init", // Otherwise a script does not notice that it should stop.
        "--restart=no",
        "--log-driver=none",
        "--http-proxy=false",
        "--network=none",
        "--read-only",
        "--cap-drop=all",
        "--security-opt=no-new-privileges",
        "--userns=keep-id",
        "--workdir=/job",
    ]
    .map(String::from)
    .into();
    if Path::new("/sys/fs/cgroup/cgroup.controllers").exists() {
        args.push("--pids-limit=4096".into());
    }
    args.push(format!("--user={}:{}", owner.uid(), owner.gid()));
    args.push(format!("--name={}", name(id)));
    args.push(format!("--volume={folder}/files:/job"));
    if let Some(volume) = volume {
        args.extend(volume.mounts(id));
    }
    if let Some(command) = direct {
        if let Some(path) = &command.program {
            args.push(format!("--entrypoint={}", serde_json::to_string(&[path])?));
        }
        args.push(image.into());
        args.extend(command.args.iter().cloned());
    } else {
        args.extend(["--entrypoint=sh".into(), image.into(), "/job/script".into()]);
    }
    Ok(args)
}

/// The helper. Its standard input is the lock, which Podman gets too.
pub fn help(folder: &Path, args: &[String], stop: &AtomicBool, limit: Option<u32>) -> Result<()> {
    let id = folder.file_name().and_then(|id| id.to_str()).unwrap_or_default();
    super::step(&format!("helping {id}"));
    // The helper survives a worker restart and never waits for the server.
    // Keep the worker's own check as a fallback if the helper dies.
    let mut end = thread::scope(|scope| {
        let (done, finished) = std::sync::mpsc::channel::<()>();
        if let Some(seconds) = limit {
            let started: f64 = fs::read_to_string(folder.join("lock"))?.parse()?;
            let left = Duration::from_secs_f64((started + f64::from(seconds) - uptime()?).max(0.0));
            scope.spawn(move || {
                let mut delay = left;
                while let Err(std::sync::mpsc::RecvTimeoutError::Timeout) = finished.recv_timeout(delay) {
                    let _ = note_stop(folder, "stopped at its time limit");
                    let _ = podman(&["rm", "--force", "--time=0", &name(id)]);
                    delay = Duration::from_millis(100);
                }
            });
        }
        let end = run(folder, args, stop);
        drop(done);
        end
    })
    .unwrap_or_else(|error| End::failed(format!("{error:#}")));
    // Keep the potentially long flush off the worker's supervision loop.
    if end.outcome == Outcome::Succeeded
        && let Err(error) = super::files::sync_results(folder)
    {
        end = end.failed_after(format!("cannot save job results: {error:#}"));
    }
    super::step(&format!("ended {id}"));
    let mut file = File::create(folder.join("result.new"))?;
    file.write_all(&serde_json::to_vec(&end)?)?;
    file.sync_all()?;
    Ok(fs::rename(folder.join("result.new"), folder.join("result"))?)
}

fn run(folder: &Path, args: &[String], stop: &AtomicBool) -> Result<End> {
    let mut podman = Command::new("podman")
        .args(args)
        .stdin(Stdio::inherit())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("cannot run Podman")?;
    let out = podman.stdout.take().context("no output")?;
    let err = podman.stderr.take().context("no output")?;
    // Both end only when no process of Podman has them open any more.
    let saved = thread::scope(|scope| {
        let out = scope.spawn(|| save(out, &folder.join(Stream::Stdout.file()), LONGEST_OUTPUT));
        let err = save(err, &folder.join(Stream::Stderr.file()), LONGEST_OUTPUT);
        let stdout = out.join().unwrap_or_else(|_| Err(anyhow!("cannot save the output")));
        [("stdout", stdout), ("stderr", err)]
    });
    let status = podman.wait()?;
    let mut end = match status.code() {
        // The machine shuts down. A job can react with exit code 0.
        _ if stop.load(Ordering::Acquire) => End::failed("interrupted"),
        Some(0) => End { outcome: Outcome::Succeeded, reason: "exit code 0".into() },
        Some(code) => End::failed(format!("exit code {code}")),
        None => End::failed("Podman was killed"),
    };
    for (stream, result) in saved {
        match result {
            Ok(0) => {}
            Ok(n) => end.reason.push_str(&format!(", {stream}: omitted {n} bytes in the middle")),
            Err(error) => {
                end.outcome = Outcome::Failed;
                end.reason.push_str(&format!(", {stream}: {error:#}"));
            }
        }
    }
    Ok(end)
}

/// The worker sends the prefix as the job runs. Append the tail only at EOF,
/// so the worker never has to withdraw bytes the server has already published.
/// Always drain the pipe, even when the disk fills up.
fn save(mut from: impl Read, path: &Path, limit: usize) -> Result<u64> {
    let mut file = File::create(path);
    let mut head = limit / 2;
    let keep = limit - head;
    let mut tail = VecDeque::new();
    let mut buffer = vec![0; 1 << 16];
    let mut dropped = 0u64;
    loop {
        let length = from.read(&mut buffer)?;
        if length == 0 {
            break;
        }
        let Ok(open) = &mut file else { continue };
        let (first, rest) = buffer.get(..length).unwrap_or_default().split_at(length.min(head));
        if let Err(error) = open.write_all(first) {
            file = Err(error);
            continue;
        }
        head -= first.len();
        let skip = (tail.len() + rest.len()).saturating_sub(keep);
        dropped += skip as u64;
        let remove = skip.min(tail.len());
        tail.drain(..remove);
        tail.extend(rest.iter().skip(skip - remove).copied());
    }
    let mut file = file.context("output could not be saved")?;
    let (a, b) = tail.as_slices();
    file.write_all(a)?;
    file.write_all(b)?;
    file.sync_all()?;
    Ok(dropped)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_job(folder: &Path) -> (Containers, Job) {
        let containers = Containers {
            enforced: false,
            oci_runtime: None,
            volume: None,
            folder: folder.into(),
            image: String::new(),
            podly: PathBuf::new(),
        };
        let job = Job {
            project: String::new(),
            producers: vec![],
            devices: vec![],
            id: "job".into(),
            server: String::new(),
            spec: String::new(),
            canceled: false,
            worker: None,
            end: None,
        };
        (containers, job)
    }

    #[test]
    fn shared_mounts_require_both_a_limit_and_a_volume() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (mut containers, mut job) = test_job(dir.path());
        let mut spec = Spec { shared_output_gb: Some(1), ..Default::default() };
        job.spec = serde_json::to_string(&spec)?;
        assert!(containers.prepare(&job, None).is_err());

        let share = tempfile::tempdir()?;
        containers.volume = Volume::server(dir.path(), Some(share.path()))?;
        spec.shared_output_gb = None;
        job.spec = serde_json::to_string(&spec)?;
        let args = containers.prepare(&job, None)?.args;
        assert!(!args.iter().any(|arg| arg.contains(share.path().to_str().unwrap())));
        assert!(!share.path().join("output/job").exists());

        spec.runtime.mounts.push("shared/data:/sample".into());
        job.spec = serde_json::to_string(&spec)?;
        assert!(containers.prepare(&job, None).is_err());
        spec.shared_output_gb = Some(1);
        job.spec = serde_json::to_string(&spec)?;
        let args = containers.prepare(&job, None)?.args;
        assert!(args.iter().any(|arg| arg.ends_with("/data:/sample:ro")));
        assert!(share.path().join("output/job").is_dir());
        Ok(())
    }

    #[test]
    fn only_an_explicit_time_limit_ends_a_long_job() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (containers, mut job) = test_job(dir.path());
        job.spec = r#"{"script":"sleep 200000","timeout":null}"#.into();
        fs::create_dir(containers.job(&job.id))?;
        fs::write(containers.job(&job.id).join("lock"), (uptime()? - 100_000.0).to_string())?;
        assert!(!containers.overdue(&job)?);
        job.spec = r#"{"script":"sleep 200000","timeout":86400}"#.into();
        assert!(containers.overdue(&job)?);
        Ok(())
    }

    #[test]
    fn output_is_cut_off_at_the_limit_but_read_to_its_end() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("stdout");
        let text: Vec<_> = (0..=250u8).cycle().take(200_000).collect();
        for limit in [200_001, 200_000, 199_999, 70_000, 1025, 1, 0] {
            let mut from = text.as_slice();
            let result = save(&mut from, &path, limit);
            assert!(from.is_empty(), "the job would wait forever");
            let saved = fs::read(&path)?;
            assert_eq!(result?, text.len().saturating_sub(limit) as u64);
            if limit >= text.len() {
                assert_eq!(saved, text);
            } else {
                assert_eq!(saved.len(), limit);
                assert_eq!(saved.split_at(limit / 2), (&text[..limit / 2], &text[text.len() - limit.div_ceil(2)..]));
            }
        }
        let nowhere = save(text.as_slice(), &dir.path().join("missing/stdout"), 200_000);
        assert!(nowhere.unwrap_err().to_string().contains("could not be saved"));
        Ok(())
    }

    #[test]
    fn the_first_reason_to_stop_a_job_counts() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let noted = || fs::read_to_string(dir.path().join("stopped")).ok();
        note_stop(dir.path(), "canceled")?;
        note_stop(dir.path(), "late")?;
        assert_eq!(noted().as_deref(), Some("canceled"));
        fs::remove_file(dir.path().join("stopped"))?;
        fs::write(dir.path().join("result"), "")?;
        note_stop(dir.path(), "canceled")?;
        assert_eq!(noted(), None, "it ended just in time");
        Ok(())
    }

    #[test]
    fn a_stop_preserves_both_stream_warnings_if_the_helper_saved_them() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let folder = dir.path();
        note_stop(folder, "canceled")?;
        assert_eq!(recorded_end(folder)?, End::failed("canceled"));
        let warnings = "stdout: omitted 7 bytes in the middle, stderr: omitted 3 bytes in the middle";
        let end = End::failed(format!("exit code 137, {warnings}"));
        fs::write(folder.join("result"), serde_json::to_vec(&end)?)?;
        assert_eq!(recorded_end(folder)?, End::failed(format!("canceled, {warnings}")));
        fs::write(folder.join("result"), b"")?;
        assert_eq!(recorded_end(folder)?, End::failed("canceled"));
        fs::remove_file(folder.join("stopped"))?;
        assert!(recorded_end(folder).is_err());
        Ok(())
    }

    #[test]
    fn a_job_controls_nothing_in_the_command() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let folder = dir.path().join("brisk-fern-1");
        fs::create_dir(&folder)?;
        let args = run_args("brisk-fern-1", &folder, "image", None, None)?;
        for needed in ["--network=none", "--read-only", "--cap-drop=all", "--security-opt=no-new-privileges"] {
            assert!(args.iter().any(|arg| arg == needed), "{needed}");
        }
        assert!(args.ends_with(&["image".into(), "/job/script".into()]));
        assert_eq!(args.iter().filter(|arg| arg.contains("brisk-fern-1")).count(), 2, "its name and its folder");
        assert!(run_args("a", &folder, "--privileged", None, None).is_err());
        let odd = dir.path().join("a:b");
        fs::create_dir(&odd)?;
        assert!(run_args("a", &odd, "image", None, None).is_err(), "Podman would read this as two folders");
        Ok(())
    }
}
