pub(crate) mod after;
pub(crate) mod inputs;
mod names;
pub(crate) use names::unique as unique_id;
pub(crate) mod worktree;

use std::{
    collections::BTreeMap,
    fs,
    io::{self, Write},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use jiff::Timestamp;
use serde::{Deserialize, Serialize, de::DeserializeOwned};

pub const DEFAULT_STALE_SEC: i64 = 90;
/// Folder in the scratch space of a worker for jobs whose outputs were not copied.
pub(crate) const LEFTOVERS: &str = "lost-and-found";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct TaskResources {
    pub cpus: u32,
    pub ram_gb: u64,
    pub gpus: u32,
    pub disk_gb: u64,
    pub exclusive: bool,
    pub nested_podman: bool,
    pub require_tags: Vec<String>,
}

impl Default for TaskResources {
    fn default() -> Self {
        Self {
            cpus: 1,
            ram_gb: 4,
            gpus: 0,
            disk_gb: 1,
            exclusive: false,
            nested_podman: false,
            require_tags: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct TaskOutputs {
    pub required_files: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct TaskSpec {
    pub task_id: String,
    pub name: String,
    pub submitted_utc: String,
    pub target_worker: Option<String>,
    /// Jobs that must succeed first, as `ID`, `ID/FILE` or `ID/FILE:NAME`.
    pub after: Vec<String>,
    pub resources: TaskResources,
    pub time_limit_sec: u64,
    pub shared_data: Vec<String>,
    pub outputs: TaskOutputs,
    pub env: BTreeMap<String, String>,
    /// File name of the submitted script, for display. Empty for --cmd. Left
    /// out while empty, because `--spec` accepts only the fields it sees.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub script: String,
    /// Project folder on the host of whoever submitted it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub submitted_from: String,
}

impl TaskSpec {
    pub(crate) fn prepare_for_submission(&self) -> Result<()> {
        ensure!(!self.task_id.starts_with('-'), "job ID cannot start with '-'");
        ensure!(!self.task_id.contains(char::is_control), "job ID cannot contain control characters");
        ensure!(!self.task_id.contains(':'), "job ID cannot contain ':'");
        validate_task_spec(self)?;
        let mut submission = self.submission("0".repeat(32));
        if submission.id.task.is_empty() {
            submission.id.task = "generated".into();
        }
        let _ = scheduler::State::default().evaluate(&Request::Submit(submission))?;
        Ok(())
    }
}

impl Default for TaskSpec {
    fn default() -> Self {
        Self {
            task_id: String::new(),
            name: "task".into(),
            submitted_utc: String::new(),
            target_worker: None,
            after: Vec::new(),
            resources: TaskResources::default(),
            time_limit_sec: 14_400,
            shared_data: Vec::new(),
            outputs: TaskOutputs::default(),
            env: BTreeMap::new(),
            script: String::new(),
            submitted_from: String::new(),
        }
    }
}

/// The latest device reading. `None` means unknown, not idle.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct GpuUsage {
    pub sm_percent: Option<u64>,
    pub vram_mib: Option<u64>,
    #[serde(default)]
    pub vram_total_mib: Option<u64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WorkerStatus {
    pub worker: String,
    pub instance_id: String,
    pub state: String,
    pub heartbeat_seq: u64,
    pub heartbeat_utc: String,
    pub tags: Vec<String>,
    pub cpus_total: u32,
    pub cpus_free: u32,
    pub ram_gb_total: u64,
    pub ram_gb_free: u64,
    pub gpus_total: u32,
    pub gpus_free: Vec<u32>,
    pub gpu_model: Option<String>,
    /// What the worker and its jobs use right now. This can exceed the total.
    #[serde(default)]
    pub cpus_used: Option<f64>,
    #[serde(default)]
    pub ram_gb_used: Option<f64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub gpu_usage: BTreeMap<u32, GpuUsage>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub task_usage: BTreeMap<String, TaskUsage>,
    #[serde(default)]
    pub scratch_total_gb: Option<u64>,
    pub scratch_free_gb: u64,
    /// Folders of finished jobs that `podly cluster cleanup` can delete.
    #[serde(default)]
    pub reclaimable_bytes: u64,
    pub exclusive_task: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub shared_data: bool,
    #[serde(default)]
    pub nested_podman: bool,
    #[serde(default)]
    pub nested_podman_task: Option<String>,
    #[serde(default)]
    pub nested_podman_blocked: bool,
    /// Its shared data folder is gone, so it starts no jobs.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub data_lost: bool,
    #[serde(default)]
    pub draining: bool,
    pub running_tasks: Vec<String>,
}

/// Load of a worker and its jobs over the last minutes, for charts. Names are
/// CPU, RAM and GPU0 for the worker, and ID/CPU and ID/RAM for each job.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LoadHistory {
    /// Readings since the worker started. A series ends with the latest one.
    pub count: u64,
    pub interval_ms: u64,
    /// One character per reading keeps this small enough for every heartbeat.
    pub series: BTreeMap<String, String>,
}

impl LoadHistory {
    pub(crate) const LENGTH: usize = 300;

    /// `0` is idle and each further character means 2% more, up to `b`.
    pub(crate) fn encode(percent: Option<u64>) -> char {
        percent.map_or(' ', |p| u8::try_from(p.min(100) / 2).map_or(' ', |p| char::from(b'0' + p)))
    }

    pub(crate) fn decode(c: char) -> Option<u64> {
        u64::from(c).checked_sub(u64::from(b'0')).map(|level| (level * 2).min(100))
    }
}

/// What a running job uses right now, and what it reserved.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TaskUsage {
    pub cpus_used: Option<f64>,
    pub cpus_reserved: u32,
    pub ram_gb_used: Option<f64>,
    pub ram_gb_reserved: u64,
    pub gpus: Vec<u32>,
}

/// For charts, which show use relative to a budget.
fn percent(used: Option<f64>, budget: f64) -> Option<u64> {
    let percent = used.filter(|_| budget > 0.0)? * 100.0 / budget;
    // Saturates, and use is never negative.
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    Some(percent.round() as u64)
}

impl WorkerStatus {
    pub(crate) fn cpu_percent(&self) -> Option<u64> {
        percent(self.cpus_used, self.cpus_total.into())
    }

    pub(crate) fn ram_percent(&self) -> Option<u64> {
        percent(self.ram_gb_used, self.ram_gb_total as f64)
    }
}

impl TaskUsage {
    pub(crate) fn cpu_percent(&self) -> Option<u64> {
        percent(self.cpus_used, self.cpus_reserved.into())
    }

    pub(crate) fn ram_percent(&self) -> Option<u64> {
        percent(self.ram_gb_used, self.ram_gb_reserved as f64)
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TaskStatus {
    pub task_id: String,
    pub worker: String,
    pub instance_id: String,
    pub phase: String,
    pub started_utc: String,
    pub updated_utc: String,
    pub gpus_assigned: Vec<u32>,
    pub elapsed_sec: u64,
    /// Where it delivers, so that cleanup finds the files of a crashed job.
    #[serde(default)]
    pub delivery: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TerminalStatus {
    Succeeded,
    Failed,
    TimedOut,
    Canceled,
    Crashed,
    /// Another job replaced this one before it started.
    Replaced,
}

impl TerminalStatus {
    pub const ALL: [Self; 6] =
        [Self::Succeeded, Self::Failed, Self::TimedOut, Self::Canceled, Self::Crashed, Self::Replaced];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::TimedOut => "timed_out",
            Self::Canceled => "canceled",
            Self::Crashed => "crashed",
            Self::Replaced => "replaced",
        }
    }

    pub fn is_ok(self) -> bool {
        self == Self::Succeeded
    }
}

/// Tables show a dash for a job that no worker had. JSON has null.
pub(crate) fn worker_or_null<S: serde::Serializer>(worker: &str, to: S) -> Result<S::Ok, S::Error> {
    Some(worker).filter(|worker| *worker != "-").serialize(to)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskResult {
    pub task_id: String,
    pub name: String,
    #[serde(serialize_with = "worker_or_null")]
    pub worker: String,
    pub status: TerminalStatus,
    pub exit_code: Option<i32>,
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel_observed_utc: Option<String>,
    pub submitted_utc: String,
    pub started_utc: String,
    pub finished_utc: String,
    pub elapsed_sec: u64,
    /// The parts of `elapsed_sec`. Null if the script did not start.
    #[serde(default)]
    pub copy_in_sec: Option<u64>,
    #[serde(default)]
    pub script_sec: Option<u64>,
    #[serde(default)]
    pub copy_out_sec: Option<u64>,
    pub gpus_assigned: Vec<u32>,
    pub output_files: Vec<String>,
    /// Bytes of each of them, in the same order.
    #[serde(default)]
    pub output_sizes: Vec<u64>,
    /// What the user should know although it did not decide the outcome.
    #[serde(default)]
    pub warnings: Vec<String>,
    pub local_artifacts_dir: Option<String>,
    pub stdout_tail: String,
    pub stderr_tail: String,
}

impl TaskResult {
    pub fn new(task_id: String, name: String, worker: String, status: TerminalStatus) -> Self {
        Self {
            task_id,
            name,
            worker,
            status,
            exit_code: None,
            error: None,
            output_error: None,
            cancel_observed_utc: None,
            submitted_utc: String::new(),
            started_utc: String::new(),
            finished_utc: now_utc_rfc3339(),
            elapsed_sec: 0,
            copy_in_sec: None,
            script_sec: None,
            copy_out_sec: None,
            gpus_assigned: Vec::new(),
            output_files: Vec::new(),
            output_sizes: Vec::new(),
            warnings: Vec::new(),
            local_artifacts_dir: None,
            stdout_tail: String::new(),
            stderr_tail: String::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeInfo {
    pub task_id: String,
    pub worker: String,
    pub cpus: u32,
    pub ram_gb: u64,
    pub gpus: Vec<u32>,
    pub exclusive: bool,
    pub started_utc: String,
}

pub fn join_u32(items: &[u32]) -> String {
    items.iter().map(u32::to_string).collect::<Vec<_>>().join(",")
}

/// Validates a relative path used in `task.json` (`shared_data`, `required_files`).
pub fn validate_rel_path(raw: &str) -> Result<()> {
    if raw.is_empty() || raw.contains('\0') || raw.starts_with('/') {
        bail!("path `{raw}` must be non-empty, relative, and contain no NUL bytes");
    }
    // Path::components normalizes away interior and trailing dots.
    for part in raw.split('/') {
        match part {
            "." => bail!("path `{raw}` must not contain `.` components"),
            ".." => bail!("path `{raw}` must not contain `..` traversal"),
            _ => {}
        }
    }
    Ok(())
}

pub(crate) fn validate_id(id: &str) -> Result<()> {
    if id.is_empty() || id.starts_with('.') || id.contains(['/', '\0']) {
        bail!("invalid mailbox identifier `{id}`: expected a single non-hidden name");
    }
    Ok(())
}

pub fn validate_task_spec(spec: &TaskSpec) -> Result<()> {
    if !spec.task_id.is_empty() {
        validate_id(&spec.task_id)?;
        ensure!(spec.task_id.len() <= 255, "job ID exceeds 255 bytes");
    }
    ensure!(!spec.name.trim().is_empty(), "job `name` must not be empty");
    if spec.resources.cpus == 0 || spec.resources.ram_gb == 0 || spec.time_limit_sec == 0 {
        bail!("job `cpus`, `ram_gb` and `time_limit_sec` must all be >= 1");
    }
    for (key, value) in &spec.env {
        if key.is_empty() || key.contains(['=', '\0']) || value.contains('\0') {
            bail!("invalid job environment: expected a non-empty key without `=` and no NUL bytes");
        }
    }
    spec.needs()?;
    for p in &spec.shared_data {
        validate_rel_path(p).with_context(|| format!("invalid shared_data entry `{p}`"))?;
    }
    for p in &spec.outputs.required_files {
        if p.contains("//") || p.ends_with('/') {
            bail!("invalid outputs.required_files entry `{p}`: expected a file path without empty components");
        }
        validate_rel_path(p).with_context(|| format!("invalid outputs.required_files entry `{p}`"))?;
    }
    Ok(())
}

pub fn now_utc_rfc3339() -> String {
    Timestamp::now().strftime("%Y-%m-%dT%H:%M:%SZ").to_string()
}

pub fn generate_instance_id() -> Result<String> {
    // PIDs and timestamps can coincide across hosts and container starts.
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(|e| anyhow::anyhow!("cannot generate mailbox identity: {e}"))?;
    Ok(format!("{:032x}", u128::from_le_bytes(bytes)))
}

pub fn heartbeat_age_sec(heartbeat_utc: &str) -> Option<i64> {
    let dt: Timestamp = heartbeat_utc.parse().ok()?;
    Some(Timestamp::now().as_second() - dt.as_second())
}

pub fn effective_worker_state(worker: &WorkerStatus) -> &'static str {
    if !matches!(worker.state.as_str(), "online" | "stopping" | "starting" | "draining") {
        return if worker.state == "unreadable" { "unreadable" } else { "offline" };
    }
    match heartbeat_age_sec(&worker.heartbeat_utc) {
        Some(age) if age > DEFAULT_STALE_SEC => "STALE",
        _ if worker.state == "stopping" => "stopping",
        _ if worker.state == "starting" => "starting",
        _ if worker.state == "draining" => "draining",
        _ => "online",
    }
}

pub(crate) fn should_claim(worker: &WorkerStatus, online: &[WorkerStatus], spec: &TaskSpec) -> bool {
    worker.state == "online"
        && worker_matches_static(worker, spec).is_ok()
        && admission_for_match(worker, online, spec).is_ok()
}

/// The worker and CLI use the same rule after checking static requirements.
pub(crate) fn admission_for_match(
    worker: &WorkerStatus,
    online: &[WorkerStatus],
    spec: &TaskSpec,
) -> Result<(), ScheduleBlock> {
    capacity_for(worker, &spec.resources)?;
    // Untargeted CPU work spills onto GPUs only when no CPU worker can take it.
    let prefer_cpu = worker.gpus_total > 0 && spec.target_worker.is_none() && spec.resources.gpus == 0;
    if prefer_cpu && online.iter().any(|n| n.gpus_total == 0 && worker_can_claim_now(n, spec)) {
        return Err(ScheduleBlock::CpuPreferred);
    }
    Ok(())
}

// The caller supplies online workers in name order, which breaks ties.
pub(crate) fn drain_target<'a>(online: &'a [WorkerStatus], spec: &TaskSpec) -> Option<&'a str> {
    online
        .iter()
        .filter(|n| {
            if spec.resources.nested_podman && n.nested_podman_blocked {
                return false;
            }
            if n.running_tasks.is_empty() {
                // Draining an idle worker cannot free scratch space.
                worker_can_claim_now(n, spec)
            } else {
                worker_matches_static(n, spec).is_ok()
            }
        })
        .min_by_key(|n| (!n.running_tasks.is_empty(), n.scratch_free_gb < spec.resources.disk_gb, n.gpus_total > 0))
        .map(|n| n.worker.as_str())
}

/// Checks whether a worker's static capabilities can ever satisfy `spec`.
pub fn worker_matches_static(worker: &WorkerStatus, spec: &TaskSpec) -> Result<(), String> {
    if let Some(ref target) = spec.target_worker
        && target != &worker.worker
    {
        return Err(format!("target_worker is `{target}`"));
    }
    if worker.cpus_total < spec.resources.cpus {
        return Err(format!("cpus {} < {}", worker.cpus_total, spec.resources.cpus));
    }
    if worker.ram_gb_total < spec.resources.ram_gb {
        return Err(format!("ram {}G < {}G", worker.ram_gb_total, spec.resources.ram_gb));
    }
    if worker.gpus_total < spec.resources.gpus {
        return Err(format!("gpus {} < {}", worker.gpus_total, spec.resources.gpus));
    }
    if !spec.shared_data.is_empty() && !worker.shared_data {
        return Err("shared data mount unavailable".into());
    }
    if spec.resources.nested_podman && !worker.nested_podman {
        return Err("nested Podman unavailable".into());
    }
    if let Some(cap) = worker.scratch_total_gb
        && cap < spec.resources.disk_gb
    {
        return Err(format!("scratch {cap}G < {}G", spec.resources.disk_gb));
    }
    for tag in &spec.resources.require_tags {
        if !worker.tags.contains(tag) {
            return Err(format!("missing tag `{tag}`"));
        }
    }
    Ok(())
}

/// Checks whether a worker currently has enough free resources to claim `spec`.
fn worker_can_claim_now(worker: &WorkerStatus, spec: &TaskSpec) -> bool {
    worker.state == "online"
        && worker_matches_static(worker, spec).is_ok()
        && capacity_for(worker, &spec.resources).is_ok()
}

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ScheduleBlock {
    DataLost,
    ExclusiveJob,
    Draining,
    OtherJobsRunning,
    NestedPodmanBusy,
    NestedPodmanBlocked,
    CpuPreferred,
    CpuAndRam,
    Cpu,
    Ram,
    Gpu,
    Scratch,
}

pub(crate) fn capacity_for(worker: &WorkerStatus, request: &TaskResources) -> Result<(), ScheduleBlock> {
    if worker.data_lost {
        return Err(ScheduleBlock::DataLost);
    }
    if request.nested_podman && worker.nested_podman_blocked {
        return Err(ScheduleBlock::NestedPodmanBlocked);
    }
    if worker.exclusive_task.is_some() {
        return Err(ScheduleBlock::ExclusiveJob);
    }
    if worker.draining && !request.exclusive {
        return Err(ScheduleBlock::Draining);
    }
    if request.exclusive && !worker.running_tasks.is_empty() {
        return Err(ScheduleBlock::OtherJobsRunning);
    }
    if request.nested_podman && worker.nested_podman_task.is_some() {
        return Err(ScheduleBlock::NestedPodmanBusy);
    }
    match (worker.cpus_free < request.cpus, worker.ram_gb_free < request.ram_gb) {
        (true, true) => return Err(ScheduleBlock::CpuAndRam),
        (true, false) => return Err(ScheduleBlock::Cpu),
        (false, true) => return Err(ScheduleBlock::Ram),
        (false, false) => {}
    }
    if u32::try_from(worker.gpus_free.len()).unwrap_or(u32::MAX) < request.gpus {
        return Err(ScheduleBlock::Gpu);
    }
    if worker.scratch_free_gb < request.disk_gb {
        return Err(ScheduleBlock::Scratch);
    }
    Ok(())
}

pub fn atomic_write_bytes(path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path.parent().with_context(|| format!("path has no parent: {}", path.display()))?;
    fs::create_dir_all(parent)?;
    // Match fs::write permissions (subject to umask) for shared mailboxes.
    let mut tmp = tempfile::Builder::new().permissions(fs::Permissions::from_mode(0o666)).tempfile_in(parent)?;
    tmp.write_all(bytes).with_context(|| format!("write temp {}", tmp.path().display()))?;
    // Surface delayed writeback errors before the name becomes authoritative.
    // Directory durability across power loss is outside the protocol.
    tmp.as_file().sync_all()?;
    tmp.persist(path).map_err(|e| e.error).with_context(|| format!("atomic rename to {}", path.display()))?;
    Ok(())
}

pub fn atomic_write_json<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    atomic_write_bytes(path, &serde_json::to_vec_pretty(value)?)
}

pub fn read_json<T: DeserializeOwned>(path: &Path) -> Result<T> {
    let bytes = fs::read(path).with_context(|| format!("read {}", path.display()))?;
    serde_json::from_slice(&bytes).with_context(|| format!("parse JSON {}", path.display()))
}

pub(crate) fn is_not_found(error: &anyhow::Error) -> bool {
    error.downcast_ref::<io::Error>().is_some_and(|e| e.kind() == io::ErrorKind::NotFound)
}

fn read_optional_json<T: DeserializeOwned>(path: &Path) -> Result<Option<T>> {
    match read_json(path) {
        Ok(value) => Ok(Some(value)),
        Err(err) if is_not_found(&err) => Ok(None),
        Err(err) => Err(err),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskClaim {
    pub worker: String,
    pub instance_id: String,
    pub claimed_utc: String,
}

mod schedule;
pub use schedule::Mailbox;
pub(crate) use schedule::check_scratch;
use schedule::directory;

use crate::scheduler::{self, Request, Submission, TaskId, Terminal, Verdict};

impl TaskSpec {
    /// What scheduling needs to know, without reading any file of the job.
    pub(crate) fn requirements(s: &Submission) -> Self {
        Self {
            target_worker: s.pin.clone(),
            shared_data: s.data.then(String::new).into_iter().collect(),
            resources: TaskResources {
                cpus: s.cpus,
                ram_gb: s.ram_gb,
                gpus: s.gpus,
                disk_gb: s.disk_gb,
                exclusive: s.exclusive,
                nested_podman: s.nested,
                require_tags: s.tags.iter().cloned().collect(),
            },
            ..Self::default()
        }
    }

    fn submission(&self, token: String) -> Submission {
        let r = &self.resources;
        Submission {
            id: TaskId { task: self.task_id.clone(), submission: token.clone() },
            bundle: token,
            pin: self.target_worker.clone(),
            tags: r.require_tags.iter().cloned().collect(),
            data: !self.shared_data.is_empty(),
            nested: r.nested_podman,
            exclusive: r.exclusive,
            cpus: r.cpus,
            ram_gb: r.ram_gb,
            disk_gb: r.disk_gb,
            gpus: r.gpus,
            after: self.needed_jobs(),
            replaces: None,
            from: Some(self.submitted_from.clone()).filter(|from| !from.is_empty()),
        }
    }
}

impl TerminalStatus {
    pub(crate) fn scheduled(self) -> Result<scheduler::Status> {
        use scheduler::Status;
        Ok(match self {
            Self::Succeeded => Status::Succeeded,
            Self::Failed => Status::Failed,
            Self::TimedOut => Status::TimedOut,
            Self::Canceled => Status::Canceled,
            _ => bail!("invalid worker outcome"),
        })
    }
}

impl Mailbox {
    fn scoped(&self, parent: &str, token: &str) -> Result<PathBuf> {
        validate_id(token)?;
        let path = self.root().join(parent);
        directory(&path)?;
        Ok(path.join(token))
    }

    pub fn bundle_dir(&self, id: &str) -> Result<PathBuf> {
        let submission = self.task(id)?.context("job not visible")?.submission;
        let path = self.scoped("bundles", &submission.bundle)?;
        directory(&path)?;
        Ok(path)
    }
    pub fn delivery_dir(&self, id: &str) -> Result<Option<PathBuf>> {
        let Some(Terminal::Published(p)) = self.task(id)?.and_then(|t| t.result) else { return Ok(None) };
        let (output, meta) = p.selection.split_once(':').context("invalid selection")?;
        validate_id(meta)?;
        let path = self.scoped("delivery", output)?;
        directory(&path)?;
        let path = path.join(meta);
        directory(&path)?;
        Ok(Some(path))
    }
    pub fn output_dir(&self, id: &str) -> Result<Option<PathBuf>> {
        Ok(self.delivery_dir(id)?.and_then(|path| path.parent().map(|d| d.join("output"))))
    }
    /// Files that a job was delivering when its worker died.
    pub(crate) fn abandoned_output(&self, id: &str) -> Result<Option<PathBuf>> {
        if self.task(id)?.and_then(|t| t.result) != Some(Terminal::Crashed) {
            return Ok(None);
        }
        // The last report of a finished job is otherwise ignored.
        let last = read_optional_json::<TaskStatus>(&self.live_dir(id)?.join("status.json"))?;
        let delivery = last.and_then(|status| status.delivery);
        delivery.map(|name| self.scoped("delivery", &name)).transpose()
    }
    /// Ask the worker that has this finished job's folder to delete it. It
    /// looks from time to time, also after it was away.
    pub(crate) fn request_cleanup(&self, id: &str) -> Result<()> {
        ensure!(self.task(id)?.is_some_and(|t| t.result.is_some()), "job `{id}` has not finished");
        atomic_write_bytes(&self.live_dir(id)?.join("cleanup"), b"")
    }
    pub(crate) fn cleanup_requested(&self, id: &str) -> bool {
        self.live_dir(id).is_ok_and(|dir| dir.join("cleanup").exists())
    }
    pub(crate) fn live_dir(&self, id: &str) -> Result<PathBuf> {
        // Workers ask every second for each job, and the answer never changes.
        let find = |s: &scheduler::State| s.tasks().get(id).map(|t| t.submission.id.submission.clone());
        let token = match self.view_recent(Duration::from_secs(1), find)? {
            Some(token) => token,
            None => self.view(find)?.context("job not visible")?,
        };
        self.scoped("live", &token)
    }

    pub fn write_worker_status(&self, status: &WorkerStatus) -> Result<()> {
        let path = self.scoped("live", &status.instance_id)?;
        atomic_write_json(&path.join("worker.json"), status)
    }
    pub(crate) fn write_load(&self, execution: &str, load: &LoadHistory) -> Result<()> {
        atomic_write_json(&self.scoped("live", execution)?.join("load.json"), load)
    }
    pub(crate) fn read_load(&self, execution: &str) -> Result<Option<LoadHistory>> {
        read_optional_json(&self.scoped("live", execution)?.join("load.json"))
    }
    pub fn read_worker_status(&self, worker: &str) -> Result<Option<WorkerStatus>> {
        validate_id(worker)?;
        let Some(w) = self.last_worker(worker)? else { return Ok(None) };
        let path = self.scoped("live", &w.registration.execution)?.join("worker.json");
        let Some(mut status) = read_optional_json::<WorkerStatus>(&path)? else { return Ok(None) };
        ensure!(
            status.worker == worker && status.instance_id == w.registration.execution,
            "heartbeat identity mismatch"
        );
        if w.retired {
            status.state = "offline".into();
            status.running_tasks.clear();
            status.exclusive_task = None;
            status.nested_podman_task = None;
            status.draining = false;
        } else if w.stopped && status.state == "online" {
            status.state = "stopping".into();
        }
        Ok(Some(status))
    }
    /// The last report of every worker. One damaged file must not hide the rest.
    pub(crate) fn scan_workers(&self) -> Result<Vec<WorkerStatus>> {
        let names = self.view(|s| {
            s.workers().values().map(|w| w.registration.name.clone()).collect::<std::collections::BTreeSet<_>>()
        })?;
        let read = |worker: String| match self.read_worker_status(&worker) {
            Ok(found) => found,
            Err(_) => Some(WorkerStatus { worker, state: "unreadable".into(), ..WorkerStatus::default() }),
        };
        Ok(names.into_iter().filter_map(read).collect())
    }
    pub fn list_workers(&self) -> Vec<WorkerStatus> {
        self.scan_workers().unwrap_or_default()
    }

    pub(crate) fn check_task_id_available(&self, id: &str) -> Result<()> {
        ensure!(
            self.task(id)?.is_none(),
            "task_already_exists: job `{id}` already exists; omit task_id to generate a new ID"
        );
        Ok(())
    }

    pub fn submit_task(&self, spec: &TaskSpec, run_sh: &[u8], inputs: &[(PathBuf, PathBuf)]) -> Result<String> {
        self.submit(spec, run_sh, &inputs::Sources { inputs: inputs.to_vec(), worktree: None }, None)
    }

    /// With `replaces`, the new job replaces that one, if the rules still allow it.
    pub(crate) fn submit(
        &self,
        spec: &TaskSpec,
        run_sh: &[u8],
        sources: &inputs::Sources,
        replaces: Option<&TaskId>,
    ) -> Result<String> {
        spec.check_input_names(sources.inputs.iter().filter_map(|(_, name)| name.to_str()))?;
        let mut spec = spec.clone();
        if spec.submitted_utc.is_empty() {
            spec.submitted_utc = now_utc_rfc3339();
        }
        spec.prepare_for_submission()?;
        self.ensure_layout()?;
        let generated = spec.task_id.is_empty();
        loop {
            if generated {
                spec.task_id = names::random()?;
                if self.task(&spec.task_id)?.is_some() {
                    continue;
                }
            }
            self.check_task_id_available(&spec.task_id)?;
            let token = generate_instance_id()?;
            let path = self.scoped("bundles", &token)?;
            fs::create_dir(&path)?;
            let json = serde_json::to_vec_pretty(&spec)?;
            let packed = inputs::seal_bytes(&path.join("task.json"), &json)
                .and_then(|()| inputs::seal_bytes(&path.join("run.sh"), run_sh))
                .and_then(|()| inputs::pack(self.root(), &path, sources, run_sh, &json));
            if let Err(e) = packed {
                // Not submitted yet, so nobody can need these files.
                let _ = fs::remove_dir_all(&path);
                return Err(e.context("cannot copy this job into the mailbox"));
            }
            let id = &spec.task_id;
            let submission = Submission { replaces: replaces.cloned(), ..spec.submission(token.clone()) };
            let verdict = self.decide(&Request::Submit(submission));
            if matches!(verdict, Ok(Verdict::Excluded | Verdict::Wait)) {
                // Not submitted, and this token is never used again.
                let _ = fs::remove_dir_all(&path);
            }
            match verdict {
                Ok(Verdict::Recorded) => return Ok(spec.task_id),
                Ok(Verdict::Excluded) if self.task(id)?.is_some() => {
                    // Somebody else took this name at the same moment.
                    ensure!(generated, "task_already_exists: job `{id}` already exists");
                }
                Ok(Verdict::Excluded) => {
                    let old = replaces.context("submission refused")?;
                    self.check_replaceable(&old.task, &spec)?;
                    bail!("job `{}` just changed. Try again", old.task);
                }
                Ok(Verdict::Wait) => bail!("a job in --after is not visible in this mailbox"),
                other => bail!("submission_unknown: job `{id}` may have been submitted ({token}): {other:?}"),
            }
        }
    }

    /// Say why a new job with these settings cannot take over from this one.
    pub(crate) fn check_replaceable(&self, id: &str, spec: &TaskSpec) -> Result<()> {
        let needs = spec.needed_jobs();
        self.view(|s| {
            let task = s.tasks().get(id).with_context(|| format!("job `{id}` not found"))?;
            if let Some(heir) = &task.heir {
                let newest = s.latest(heir).map_or(heir, |t| &t.submission.id.task);
                bail!("job `{id}` was already resubmitted. The latest replacement is `{newest}`");
            }
            if task.succeeded() {
                let waiting = s.waiting_for(id);
                let then = match waiting.as_slice() {
                    [] => String::new(),
                    ids => format!(
                        ". Then resubmit the downstream jobs that still use `{id}`, with --after and the new ID: {}",
                        ids.join(", ")
                    ),
                };
                bail!("job `{id}` succeeded, so it cannot be resubmitted. Submit a new job with `podly cluster submit`{then}");
            }
            ensure!(
                task.is_queued() || task.result.is_some(),
                "job `{id}` has already started, so nothing was changed. Cancel it first, or wait until it ends"
            );
            ensure!(
                !s.upstream(&needs).contains_key(id),
                "the new job would wait for itself, because --after leads back to `{id}`"
            );
            Ok(())
        })?
    }

    /// This job, or the latest job that replaced it.
    pub(crate) fn latest(&self, id: &str) -> Result<Option<String>> {
        self.view(|s| s.latest(id).map(|t| t.submission.id.task.clone()))
    }

    pub fn read_task_spec(&self, id: &str) -> Result<Option<TaskSpec>> {
        let Some(t) = self.task(id)? else { return Ok(None) };
        let dir = self.bundle_dir(id)?;
        let bytes = match fs::read(dir.join("task.json")) {
            Ok(b) => b,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let spec: TaskSpec = serde_json::from_slice(&bytes)?;
        validate_task_spec(&spec)?;
        ensure!(
            bytes == serde_json::to_vec_pretty(&spec)?
                && Submission {
                    replaces: t.submission.replaces.clone(),
                    ..spec.submission(t.submission.id.submission.clone())
                } == t.submission,
            "task.json disagrees with scheduler submission"
        );
        Ok(Some(spec))
    }

    pub fn read_claim(&self, id: &str) -> Result<Option<TaskClaim>> {
        let Some(claim) = self.task(id)?.and_then(|t| t.claim) else { return Ok(None) };
        let worker = self
            .view(|s| s.workers().get(&claim.execution).map(|w| w.registration.name.clone()))?
            .context("missing worker")?;
        let (_, claimed_utc) = claim.nonce.split_once('@').context("invalid claim nonce")?;
        Ok(Some(TaskClaim { worker, instance_id: claim.execution, claimed_utc: claimed_utc.into() }))
    }
    pub fn write_task_status(&self, status: &TaskStatus) -> Result<()> {
        let dir = self.live_dir(&status.task_id)?;
        if status.phase == "cleanup_unconfirmed" {
            atomic_write_json(&dir.join("cleanup_unconfirmed.json"), status)?;
        }
        atomic_write_json(&dir.join("status.json"), status)
    }
    pub fn read_task_status(&self, id: &str) -> Result<Option<TaskStatus>> {
        let Some(t) = self.task(id)? else { return Ok(None) };
        if t.result.is_some() || t.claim.is_none() {
            return Ok(None);
        }
        let dir = self.live_dir(id)?;
        let status: Option<TaskStatus> = match read_optional_json(&dir.join("cleanup_unconfirmed.json"))? {
            None => read_optional_json(&dir.join("status.json"))?,
            some => some,
        };
        ensure!(
            status
                .as_ref()
                .is_none_or(|s| s.task_id == id && t.claim.as_ref().is_some_and(|c| c.execution == s.instance_id)),
            "status identity mismatch"
        );
        Ok(status)
    }

    pub fn read_task_result(&self, id: &str) -> Result<Option<TaskResult>> {
        let Some(t) = self.task(id)? else { return Ok(None) };
        let Some(terminal) = t.result else { return Ok(None) };
        if let Terminal::Published(p) = terminal {
            let dir = self.delivery_dir(id)?.context("missing delivery")?;
            let path = dir.join("result.json");
            ensure!(path.symlink_metadata()?.is_file(), "expected regular result.json");
            let mut r: TaskResult = read_json(&path)?;
            ensure!(
                r.task_id == id && r.status.scheduled()? == p.status && r.gpus_assigned.iter().copied().eq(t.devices),
                "result.json disagrees with scheduler publication"
            );
            if r.local_artifacts_dir.is_some() && self.cleanup_requested(id) {
                r.local_artifacts_dir = None;
            }
            return Ok(Some(r));
        }
        // No mutable timestamps or provisional bytes enter a derived result.
        let spec = self
            .read_task_spec(id)?
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "selected task.json not visible"))?;
        let mut r = TaskResult::new(id.into(), spec.name, "-".into(), TerminalStatus::Canceled);
        r.submitted_utc = spec.submitted_utc;
        r.finished_utc.clear();
        if terminal == Terminal::Crashed {
            let claim = self.read_claim(id)?.context("missing claim")?;
            r.status = TerminalStatus::Crashed;
            r.worker = claim.worker;
            r.started_utc = claim.claimed_utc;
            r.gpus_assigned = t.devices.into_iter().collect();
            r.error = Some("the worker died. The script may have run partly".into());
            // The next worker there puts it in this place.
            if t.authorized && !self.cleanup_requested(id) {
                r.local_artifacts_dir = Some(format!("/podly-scratch/{}/{id}", LEFTOVERS));
            }
        } else if let Some(heir) = t.heir.filter(|_| terminal == Terminal::Replaced) {
            r.status = TerminalStatus::Replaced;
            r.error = Some(format!("replaced by `{heir}` before the job started"));
        } else {
            r.error = Some("canceled while queued".into());
        }
        Ok(Some(r))
    }
    pub fn cancel_task(&self, id: &str) -> Result<CancelOutcome> {
        let task = self.task(id)?.context("no such job in this mailbox")?;
        if task.result.is_some() {
            return Ok(CancelOutcome::AlreadyFinished(self.read_task_result(id)?.context("missing result")?.status));
        }
        let verdict = self.decide(&Request::Cancel(task.submission.id))?;
        let t = self.task(id)?.context("cancellation not visible")?;
        match verdict {
            Verdict::Recorded if t.result == Some(Terminal::CanceledQueued) => Ok(CancelOutcome::CanceledQueued),
            Verdict::Recorded if t.canceled => Ok(CancelOutcome::SignaledRunning),
            Verdict::Excluded => {
                Ok(CancelOutcome::AlreadyFinished(self.read_task_result(id)?.context("missing result")?.status))
            }
            _ => bail!("cancellation unresolved, retry the same job"),
        }
    }
    pub fn is_canceled(&self, id: &str) -> bool {
        self.task(id).ok().flatten().is_some_and(|t| t.canceled)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelOutcome {
    CanceledQueued,
    SignaledRunning,
    AlreadyFinished(TerminalStatus),
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    fn idle(name: &str) -> WorkerStatus {
        WorkerStatus {
            worker: name.into(),
            state: "online".into(),
            cpus_total: 4,
            cpus_free: 2,
            ram_gb_total: 8,
            ram_gb_free: 4,
            scratch_total_gb: Some(8),
            scratch_free_gb: 2,
            ..Default::default()
        }
    }

    #[test]
    fn advisory_spill_drain_and_live_scratch() {
        use crate::worker::scratch_available;
        let mut workers = [
            WorkerStatus { nested_podman: true, scratch_total_gb: None, ..idle("elm") },
            WorkerStatus { nested_podman: true, gpus_total: 2, gpus_free: vec![2, 5], ..idle("oak") },
        ];
        let shared = TaskSpec::default();
        let mut nested = shared.clone();
        nested.resources.nested_podman = true;
        let candidates = |workers: &[WorkerStatus], spec: &TaskSpec| {
            workers.iter().filter(|n| should_claim(n, workers, spec)).map(|n| n.worker.clone()).collect::<Vec<_>>()
        };
        assert_eq!(candidates(&workers, &shared), ["elm"]);
        workers[0].nested_podman_blocked = true;
        assert_eq!(candidates(&workers, &nested), ["oak"]);
        workers[0].running_tasks.push("big".into());
        workers[0].scratch_free_gb = scratch_available(None, 2, 2);
        assert_eq!(candidates(&workers, &shared), ["oak"]);
        workers[0].scratch_free_gb = scratch_available(None, 5, 2);
        let mut solo = TaskSpec { target_worker: Some("elm".into()), ..Default::default() };
        solo.resources.exclusive = true;
        assert_eq!(drain_target(&workers, &solo), Some("elm"));
        workers[0].draining = true;
        assert_eq!(candidates(&workers, &shared), ["oak"]);
        workers[0].draining = false;
        assert_eq!(candidates(&workers, &shared), ["elm"]);
        assert_eq!(candidates(&workers[1..], &shared), ["oak"]);
    }

    #[test]
    fn data_jobs_require_a_configured_mount_even_when_pinned() {
        let worker = idle("oak");
        let spec =
            TaskSpec { target_worker: Some("oak".into()), shared_data: vec!["images".into()], ..Default::default() };
        assert!(!should_claim(&worker, &[], &spec));
        assert!(should_claim(&WorkerStatus { shared_data: true, ..worker }, &[], &spec));
    }

    #[test]
    fn admission_checks_each_remaining_budget() {
        let worker = WorkerStatus { gpus_total: 2, gpus_free: vec![1], ..idle("gpu") };
        let exact = TaskResources { cpus: 2, ram_gb: 4, disk_gb: 2, gpus: 1, ..Default::default() };
        for (resources, expected) in [
            (exact.clone(), Ok(())),
            (TaskResources { cpus: 3, ..exact.clone() }, Err(ScheduleBlock::Cpu)),
            (TaskResources { ram_gb: 5, ..exact.clone() }, Err(ScheduleBlock::Ram)),
            (TaskResources { gpus: 2, ..exact.clone() }, Err(ScheduleBlock::Gpu)),
            (TaskResources { disk_gb: 3, ..exact }, Err(ScheduleBlock::Scratch)),
        ] {
            assert_eq!(capacity_for(&worker, &resources), expected);
            assert_eq!(worker_can_claim_now(&worker, &TaskSpec { resources, ..Default::default() }), expected.is_ok());
        }
    }

    #[test]
    fn cpu_preference_uses_current_admission() {
        let gpu = WorkerStatus { gpus_total: 1, gpus_free: vec![0], ..idle("gpu") };
        let spec = TaskSpec::default();
        for (cpu, spill) in [
            (idle("cpu"), false),
            (WorkerStatus { cpus_free: 0, ..idle("cpu") }, true),
            (WorkerStatus { draining: true, ..idle("cpu") }, true),
            (WorkerStatus { state: "stopping".into(), ..idle("cpu") }, true),
            (WorkerStatus { exclusive_task: Some("x".into()), ..idle("cpu") }, true),
        ] {
            assert_eq!(should_claim(&gpu, &[cpu], &spec), spill);
        }
        let pinned = TaskSpec { target_worker: Some("gpu".into()), ..spec };
        assert!(should_claim(&gpu, &[idle("cpu")], &pinned));
    }

    #[test]
    fn drain_only_a_matching_worker_and_admit_exclusive_work_when_idle() {
        let mut spec = TaskSpec::default();
        spec.resources.exclusive = true;
        let full = WorkerStatus { scratch_free_gb: 0, ..idle("a") };
        let busy = WorkerStatus { running_tasks: vec!["task".into()], ..idle("b") };
        assert!(!worker_can_claim_now(&busy, &spec));
        assert_eq!(drain_target(&[full, busy.clone()], &spec), Some("b"));
        let ready = WorkerStatus { draining: true, ..idle("c") };
        assert!(worker_can_claim_now(&ready, &spec));
        assert_eq!(drain_target(&[busy, ready], &spec), Some("c"));
    }
}
