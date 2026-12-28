use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Display,
    fs::File,
    io::{self, IsTerminal, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use serde::Serialize;

use crate::{
    mailbox::{
        Mailbox, ScheduleBlock, TaskClaim, TaskResources, TaskResult, TaskSpec, TaskStatus, TerminalStatus,
        WorkerStatus, admission_for_match, drain_target, effective_worker_state, heartbeat_age_sec, inputs,
        is_not_found, join_u32, validate_id, worker_matches_static, worker_or_null,
    },
    output::{
        error, format_duration, heading, hint, kv, kv_join, kv_opt, log_line, log_lines, notice, plain, print_json,
        print_table, shorten, state,
    },
    scheduler::{Standing, State, Task, Terminal},
};

mod actions;
mod dashboard;
mod describe;
mod spec;
mod submit;
pub use actions::{Age, cluster_cancel, cluster_cleanup, cluster_cleanup_older, parse_age, parse_seconds};
pub use dashboard::cluster_dashboard;
pub use submit::{JobArgs, ResubmitArgs, SubmitArgs, cluster_resubmit, cluster_submit};

pub const DEFAULT_DEAD_SEC: u64 = 180;

#[derive(Debug, Clone)]
pub struct WaitOptions {
    pub any: bool,
    pub timeout_sec: Option<u64>,
    pub visibility_timeout: Duration,
    pub poll_interval: Duration,
    pub dead_after: Duration,
    pub starting_stuck_after: Duration,
    pub no_worker_after: Duration,
    pub json: bool,
}

impl Default for WaitOptions {
    fn default() -> Self {
        Self {
            any: false,
            timeout_sec: None,
            visibility_timeout: Duration::from_secs(60),
            poll_interval: Duration::from_secs(1),
            dead_after: Duration::from_secs(DEFAULT_DEAD_SEC),
            starting_stuck_after: Duration::from_secs(30),
            no_worker_after: Duration::from_secs(60),
            json: false,
        }
    }
}

fn format_gb(gb: u64) -> String {
    if gb >= 1024 { format!("{:.1}T", gb as f64 / 1024.0) } else { format!("{gb}G") }
}

fn mode_str(exclusive: bool) -> &'static str {
    if exclusive { "exclusive" } else { "shared" }
}

fn fmt_exit_code(code: Option<i32>) -> String {
    code.map_or_else(|| "-".into(), |c| c.to_string())
}

fn age_u64(utc: &str) -> u64 {
    heartbeat_age_sec(utc).and_then(|v| u64::try_from(v).ok()).unwrap_or_default()
}

/// What precedes a command given with --cmd.
const INLINE: &str = "#!/usr/bin/env bash\nset -euo pipefail\n";

/// Copying can take longer than the script, which would otherwise look slow.
fn time_parts(r: &TaskResult) -> String {
    let (Some(copy_in), Some(script), Some(copy_out)) = (r.copy_in_sec, r.script_sec, r.copy_out_sec) else {
        return String::new();
    };
    if copy_in + copy_out == 0 {
        return String::new();
    }
    let [copy_in, script, copy_out] = [copy_in, script, copy_out].map(format_duration);
    format!(" (copy inputs {copy_in}, script {script}, copy outputs {copy_out})")
}

fn queue_position(ahead: &[String]) -> String {
    let behind = if ahead.is_empty() { String::new() } else { format!(", behind {}", some_ids(ahead)) };
    format!("{}{behind}", ahead.len() + 1)
}

fn print_result(result: &TaskResult, output: Option<&Path>) {
    kv("Worker", &result.worker);
    kv("Exit code", fmt_exit_code(result.exit_code));
    kv("Time", fmt_elapsed(result.status.as_str(), result.elapsed_sec) + &time_parts(result));
    kv_opt("GPU IDs", (!result.gpus_assigned.is_empty()).then(|| join_u32(&result.gpus_assigned)));
    kv_opt("Error", result.error.as_ref().map(plain));
    if result.output_error != result.error {
        kv_opt("Output error", result.output_error.as_ref().map(plain));
    }
    if let Some(dir) = output {
        kv("Output dir", dir.display());
    } else if !result.output_files.is_empty() {
        kv("Output dir", "unavailable or cleaned up");
    }
    if !result.output_files.is_empty() {
        const SHOWN: usize = 20;
        let (total, tree) = describe::outputs(result);
        kv("Output files", total);
        tree.iter().take(SHOWN).for_each(|line| println!("    {line}"));
        if tree.len() > SHOWN {
            println!("    … {} more", tree.len() - SHOWN);
        }
    }
    for warning in &result.warnings {
        kv("Warning", plain(warning));
    }
    if let Some(path) = &result.local_artifacts_dir {
        kv("Not copied", format_args!("{path} on {}", result.worker));
        // Only offer a command that needs no quoting.
        let simple = |s: &str| s.bytes().all(|b| b.is_ascii_alphanumeric() || b"/._-".contains(&b));
        if simple(path) && simple(&result.worker) {
            let copy =
                format!("podly cluster submit --worker {} --cmd 'cp -r {path}/output/. output/' --wait", result.worker);
            kv("Get outputs", hint(copy));
        }
    }
    if !result.status.is_ok() && !result.stderr_tail.is_empty() {
        println!("  stderr tail:\n{}", log_lines(&result.stderr_tail));
    }
}

impl ScheduleBlock {
    fn reason(&self) -> &'static str {
        match self {
            Self::DataLost => "its shared data folder is gone",
            Self::ExclusiveJob => "exclusive job",
            Self::Draining => "reserved for an exclusive job",
            Self::NestedPodmanBlocked => "nested Podman store needs inspection on the owning host",
            Self::NestedPodmanBusy => "nested Podman slot occupied",
            Self::OtherJobsRunning => "other jobs running",
            Self::CpuPreferred => "CPU-only worker available",
            Self::CpuAndRam => "insufficient free CPUs and RAM",
            Self::Cpu => "insufficient free CPUs",
            Self::Ram => "insufficient free RAM",
            Self::Gpu => "insufficient free GPUs",
            Self::Scratch => "insufficient scratch space",
        }
    }
}

#[derive(Default, Serialize)]
struct Scheduling {
    matching_workers: Vec<String>,
    mismatches: BTreeMap<String, String>,
    available_workers: Vec<String>,
    blocked_workers: BTreeMap<String, ScheduleBlock>,
    #[serde(skip_serializing_if = "Option::is_none")]
    drain_target: Option<String>,
}

impl Scheduling {
    // A heartbeat is a snapshot. Only the worker can reserve capacity.
    fn snapshot(mailbox: &Mailbox, spec: &TaskSpec) -> Result<Self> {
        let mut online = mailbox.scan_workers()?;
        let mut snapshot = Self::default();
        if let Some(target) = &spec.target_worker
            && !online.iter().any(|n| n.worker == *target)
        {
            snapshot.mismatches.insert(target.clone(), "no heartbeat found".into());
        }
        online.retain(|n| {
            let state = effective_worker_state(n);
            if state != "online" && spec.target_worker.as_ref().is_none_or(|t| *t == n.worker) {
                snapshot.mismatches.insert(n.worker.clone(), state.into());
            }
            state == "online"
        });
        for n in &online {
            if spec.target_worker.as_ref().is_some_and(|t| *t != n.worker) {
                continue;
            }
            if let Err(reason) = worker_matches_static(n, spec) {
                snapshot.mismatches.insert(n.worker.clone(), reason);
                continue;
            }
            snapshot.matching_workers.push(n.worker.clone());
            match admission_for_match(n, &online, spec) {
                Ok(()) => snapshot.available_workers.push(n.worker.clone()),
                Err(reason) => {
                    snapshot.blocked_workers.insert(n.worker.clone(), reason);
                }
            }
        }
        if spec.resources.exclusive && snapshot.available_workers.is_empty() {
            snapshot.drain_target = drain_target(&online, spec).map(str::to_owned);
        }
        Ok(snapshot)
    }

    /// Why a queued job has not started, in one line.
    fn waiting_for(&self) -> String {
        let join = |reasons: Vec<String>| reasons.join(", ");
        if !self.available_workers.is_empty() {
            return format!("about to start on {}", self.available_workers.join(" or "));
        }
        if !self.blocked_workers.is_empty() {
            return join(self.blocked_workers.iter().map(|(n, r)| format!("{n}: {}", r.reason())).collect());
        }
        if self.mismatches.is_empty() {
            return "no worker is online".into();
        }
        join(self.mismatches.iter().map(|(n, r)| format!("{n}: {r}")).collect())
    }

    fn print(&self) {
        let list = |names: &[String]| if names.is_empty() { "none".into() } else { names.join(", ") };
        println!("  match:  {}", list(&self.matching_workers));
        println!("  available now (snapshot): {}", list(&self.available_workers));
        if self.matching_workers.is_empty() {
            for (worker, reason) in &self.mismatches {
                println!("  no match on {worker}: {reason}");
            }
        }
        for (worker, reason) in &self.blocked_workers {
            println!("  blocked on {worker}: {}", reason.reason());
        }
        if let Some(worker) = &self.drain_target {
            println!("  would drain: {worker}");
        }
    }
}

fn nested_slot(worker: &WorkerStatus, state: &str) -> &'static str {
    if state != "online" {
        "unknown"
    } else if !worker.nested_podman {
        "unavailable"
    } else if worker.nested_podman_blocked {
        "blocked"
    } else if worker.nested_podman_task.is_some() {
        "busy"
    } else {
        "free"
    }
}

/// An unmounted share is an empty folder. That does not mean that its jobs are gone.
pub fn require_mailbox(mailbox: &Mailbox) -> Result<()> {
    ensure!(
        !mailbox.is_new()?,
        "{} is not a mailbox yet. Check the shared mount. To initialize a new mailbox, run `podly worker start`",
        mailbox.root().display()
    );
    Ok(())
}

pub fn cluster_workers(mailbox: &Mailbox, as_json: bool) -> Result<()> {
    let workers = mailbox.scan_workers()?;
    if as_json {
        #[derive(Serialize)]
        struct WorkerView<'a> {
            #[serde(flatten)]
            worker: &'a WorkerStatus,
            effective_state: &'static str,
            age_sec: Option<i64>,
        }
        let views: Vec<WorkerView<'_>> = workers
            .iter()
            .map(|n| WorkerView {
                worker: n,
                effective_state: effective_worker_state(n),
                age_sec: heartbeat_age_sec(&n.heartbeat_utc),
            })
            .collect();
        return print_json(&views);
    }
    if workers.is_empty() {
        println!("no worker heartbeats visible in {}", mailbox.root().display());
        println!("Start one on a Linux host with {}", hint("podly worker start"));
        return Ok(());
    }
    print_table(WORKER_COLUMNS, &worker_cells(&workers));
    Ok(())
}

const WORKER_COLUMNS: [&str; 11] = [
    "WORKER",
    "STATE",
    "CPUS FREE",
    "RAM FREE",
    "GPUS FREE",
    "PODMAN",
    "SCRATCH",
    "RECLAIMABLE",
    "JOBS",
    "SEEN",
    "TAGS",
];

fn worker_cells(workers: &[WorkerStatus]) -> Vec<[String; 11]> {
    let mut rows = Vec::new();
    for n in workers {
        let state = effective_worker_state(n);
        let seen = match heartbeat_age_sec(&n.heartbeat_utc) {
            Some(s) => format!("{}s ago", s.max(0)),
            None => "?".into(),
        };
        let gpus = if n.gpus_total == 0 { "-".into() } else { format!("{}/{}", n.gpus_free.len(), n.gpus_total) };
        let mode = if n.exclusive_task.is_some() {
            " exclusive"
        } else if n.draining {
            " reserved"
        } else {
            ""
        };
        let scratch = match n.scratch_total_gb {
            Some(cap) => format!("{}/{}", format_gb(n.scratch_free_gb), format_gb(cap)),
            None => format_gb(n.scratch_free_gb),
        };
        let podman = nested_slot(n, state);
        rows.push([
            n.worker.clone(),
            state.into(),
            format!("{}/{}", n.cpus_free, n.cpus_total),
            format!("{}/{}G", n.ram_gb_free, n.ram_gb_total),
            gpus,
            podman.into(),
            scratch,
            if n.reclaimable_bytes == 0 { "-".into() } else { describe::format_bytes(n.reclaimable_bytes) },
            format!("{}{mode}", n.running_tasks.len()),
            seen,
            n.tags.join(","),
        ]);
    }
    rows
}

#[derive(Debug, Clone, Serialize)]
struct TaskRow {
    task_id: String,
    name: String,
    state: String,
    #[serde(serialize_with = "worker_or_null")]
    worker: String,
    elapsed_sec: u64,
    exit_code: Option<i32>,
    summary: String,
    submitted_utc: String,
    /// Empty until then.
    started_utc: String,
    finished_utc: String,
    submitted_from: Option<String>,
}

/// States of a job that no worker has yet.
const UNSTARTED: [&str; 3] = ["queued", "waiting", "blocked"];

/// Where a job stands in the schedule, before any of its files are read.
enum Place {
    /// No worker has it yet. Its state and what it waits for or reserves.
    Unstarted(&'static str, String),
    Running,
    Finished,
}

impl TaskRow {
    /// This row for a later look, unless the job has moved on. Neither a
    /// finished job nor one that has not started changes its own files.
    fn still(mut self, place: &Place) -> Option<Self> {
        match place {
            Place::Unstarted(state, summary) if UNSTARTED.contains(&self.state.as_str()) => {
                (self.state, self.summary) = ((*state).into(), summary.clone());
                self.elapsed_sec = age_u64(&self.submitted_utc);
                Some(self)
            }
            Place::Finished => TerminalStatus::ALL.iter().any(|s| s.as_str() == self.state).then_some(self),
            _ => None,
        }
    }
}

/// The first few of these IDs.
fn some_ids(ids: &[String]) -> String {
    const SHOWN: usize = 3;
    let shown = ids.iter().take(SHOWN).map(String::as_str).collect::<Vec<_>>().join(", ");
    if ids.len() > SHOWN { format!("{shown} and {} more", ids.len() - SHOWN) } else { shown }
}

fn unstarted(state: &State, task: &Task) -> Place {
    let phase = state.phase(task);
    Place::Unstarted(
        phase,
        match state.standing(task) {
            Standing::Queued => resource_summary(&TaskSpec::requirements(&task.submission).resources),
            Standing::Waiting(ids) => format!("needs {}", some_ids(&ids)),
            Standing::Blocked(ids) => format!("needs {}, which did not succeed", some_ids(&ids)),
        },
    )
}

fn count(n: impl Into<u64>, thing: &str) -> String {
    let n = n.into();
    format!("{n} {thing}{}", if n == 1 { "" } else { "s" })
}

fn resource_summary(r: &TaskResources) -> String {
    let mut parts = vec![count(r.cpus, "CPU"), format!("{} GB RAM", r.ram_gb), format!("{} GB scratch", r.disk_gb)];
    parts.extend((r.gpus > 0).then(|| count(r.gpus, "GPU")));
    parts.extend(r.exclusive.then(|| "exclusive".into()));
    parts.extend(r.nested_podman.then(|| "nested Podman".into()));
    parts.join(", ")
}

/// Nobody knows how long a crashed job ran.
fn fmt_elapsed(state: &str, sec: u64) -> String {
    if state == TerminalStatus::Crashed.as_str() { "-".into() } else { format_duration(sec) }
}

pub fn cluster_status(
    mailbox: &Mailbox,
    task_id: Option<&str>,
    show_all: bool,
    mine: Option<&Path>,
    as_json: bool,
) -> Result<()> {
    if let Some(id) = task_id {
        return show_task_detail(mailbox, id, as_json);
    }

    let limits = if show_all { (usize::MAX, usize::MAX) } else { (20, 10) };
    let from = mine.map(submit::submitted_from);
    let (active, hidden) = task_rows(mailbox, limits, from.as_deref(), Vec::new())?;
    if as_json {
        if hidden.queued > 0 {
            notice(hidden.hint("`podly cluster status --all`"));
        }
        return print_json(&active);
    }
    if active.is_empty()
        && let Some(from) = &from
    {
        println!("no jobs submitted from {from}");
        return Ok(());
    }
    if active.is_empty() {
        println!("no jobs in {}", mailbox.root().display());
        println!("Submit one with {}", hint("podly cluster submit --cmd 'echo ok' --wait"));
        return Ok(());
    }
    print_table(TASK_COLUMNS, &task_cells(&active));
    if hidden.any() {
        println!("{}", hidden.hint(hint("podly cluster status --all")));
    }
    println!("\nInspect a job with {} or {}", hint("podly cluster status ID"), hint("podly cluster logs ID"));
    Ok(())
}

/// Jobs that a list leaves out. Reading 100,000 of them takes minutes over NFS.
#[derive(Default, Clone, Copy)]
struct Hidden {
    queued: usize,
    finished: usize,
}

impl Hidden {
    fn any(self) -> bool {
        self.queued + self.finished > 0
    }

    fn hint(self, command: impl Display) -> String {
        let part = |n: usize, kind| (n > 0).then(|| format!("{n} {kind}"));
        let parts: Vec<_> =
            [part(self.queued, "more queued"), part(self.finished, "older finished")].into_iter().flatten().collect();
        format!("({} jobs hidden. See {})", parts.join(" and "), command)
    }
}

const TASK_COLUMNS: [&str; 8] = ["ID", "NAME", "STATE", "WORKER", "STARTED UTC", "ELAPSED", "EXIT", "SUMMARY"];

/// `12-26 21:38` for a list, where the year is obvious.
fn short_time(utc: &str) -> String {
    let time = utc.get(5..16).map(|time| time.replace('T', " "));
    time.unwrap_or_else(|| "-".into())
}

fn task_cells<'a>(tasks: impl IntoIterator<Item = &'a TaskRow>) -> Vec<[String; 8]> {
    let cells = |r: &TaskRow| {
        let (elapsed, exit) = (fmt_elapsed(&r.state, r.elapsed_sec), fmt_exit_code(r.exit_code));
        let (id, name, started) = (r.task_id.clone(), shorten(&r.name, 28), short_time(&r.started_utc));
        [id, name, r.state.clone(), r.worker.clone(), started, elapsed, exit, r.summary.clone()]
    };
    tasks.into_iter().map(cells).collect()
}

/// How the worker holding a claim last reported.
struct Owner {
    state: &'static str,
    seen_sec: Option<i64>,
}

impl Owner {
    fn of(mailbox: &Mailbox, claim: &TaskClaim) -> Self {
        let unknown = |state| Self { state, seen_sec: None };
        match mailbox.read_worker_status(&claim.worker) {
            Ok(Some(n)) if n.instance_id == claim.instance_id => {
                Self { state: effective_worker_state(&n), seen_sec: heartbeat_age_sec(&n.heartbeat_utc) }
            }
            Ok(Some(_)) => unknown("replaced"),
            Ok(None) => unknown("never reported"),
            Err(_) => unknown("unreadable"),
        }
    }

    // Silence says nothing about the outcome. The worker may come back.
    fn lost(&self) -> bool {
        Self::is_lost(self.state)
    }

    fn is_lost(state: &str) -> bool {
        !matches!(state, "online" | "stopping" | "draining")
    }

    fn describe(&self, worker: &str) -> String {
        let seen = self.seen_sec.and_then(|s| u64::try_from(s).ok());
        let seen = seen.map(|s| format!(", last seen {} ago", format_duration(s))).unwrap_or_default();
        format!("worker {worker} is {}{seen}", if self.state == "STALE" { "silent" } else { self.state })
    }
}

fn lost_advice(worker: &str) -> String {
    format!(
        "Check that the clocks of {worker} and this machine agree. If the worker crashed, run `podly worker start` there. Only if that machine is gone for good, run `podly worker stop --gone --name {worker}`"
    )
}

fn output_directory(mailbox: &Mailbox, id: &str) -> Option<PathBuf> {
    let path = mailbox.output_dir(id).ok()??;
    path.is_dir().then_some(path)
}

/// Jobs that workers have, the first queued ones and the latest finished ones,
/// up to these two limits. Of rows that the caller already has, only those of
/// jobs that a worker has are read again.
fn task_rows(
    mailbox: &Mailbox,
    (queued, finished): (usize, usize),
    from: Option<&str>,
    known: Vec<TaskRow>,
) -> Result<(Vec<TaskRow>, Hidden)> {
    // Order by ledger revision, independent of worker clocks. Select
    // jobs before opening any of their files on the shared filesystem.
    let (ids, hidden) = mailbox.view(|state| {
        let (mut open, mut waiting, mut done) = (Vec::new(), Vec::new(), Vec::new());
        let wanted = |t: &Task| from.is_none() || t.submission.from.as_deref() == from;
        for (id, t) in state.tasks().iter().filter(|(_, t)| wanted(t)) {
            match (t.finished_revision, t.is_queued()) {
                (0, true) => waiting.push((t.place, id)),
                (0, false) => open.push((t.submitted_revision, id)),
                (revision, _) => done.push((revision, id)),
            }
        }
        open.sort_unstable();
        waiting.sort_unstable();
        done.sort_unstable_by(|a, b| b.cmp(a));
        let hidden =
            Hidden { queued: waiting.len().saturating_sub(queued), finished: done.len().saturating_sub(finished) };
        let open = open.into_iter().map(|(_, id)| (id.clone(), Place::Running));
        let waiting = waiting.into_iter().take(queued);
        let waiting = waiting.filter_map(|(_, id)| Some((id.clone(), unstarted(state, state.tasks().get(id)?))));
        let done = done.into_iter().take(finished).map(|(_, id)| (id.clone(), Place::Finished));
        (open.chain(waiting).chain(done).collect::<Vec<_>>(), hidden)
    })?;
    let mut known: BTreeMap<_, _> = known.into_iter().map(|row| (row.task_id.clone(), row)).collect();
    let rows = ids.into_iter().map(|(id, place)| {
        if let Some(row) = known.remove(&id).and_then(|row| row.still(&place)) {
            return row;
        }
        task_row(mailbox, &id).unwrap_or_else(|e| TaskRow {
            task_id: id,
            name: "-".into(),
            state: "unreadable".into(),
            worker: "-".into(),
            elapsed_sec: 0,
            exit_code: None,
            summary: format!("{e:#}"),
            submitted_utc: String::new(),
            started_utc: String::new(),
            finished_utc: String::new(),
            submitted_from: None,
        })
    });
    Ok((rows.collect(), hidden))
}

fn task_row(mailbox: &Mailbox, id: &str) -> Result<TaskRow> {
    let submitted_from = mailbox.task(id)?.and_then(|t| t.submission.from);
    if let Some(res) = mailbox.read_task_result(id)? {
        let said = res.stderr_tail.lines().rev().map(log_line).find(|line| !line.trim().is_empty());
        let summary = if res.status.is_ok() {
            count(res.output_files.len() as u64, "output file")
        } else if let Some(said) = said.filter(|_| res.exit_code.is_some() && res.output_error.is_none()) {
            // Usually this names the cause. The exit code has its own column.
            shorten(said.trim(), 100)
        } else {
            res.error.unwrap_or_else(|| res.status.as_str().into())
        };
        return Ok(TaskRow {
            task_id: id.into(),
            name: res.name,
            state: res.status.as_str().into(),
            worker: res.worker,
            elapsed_sec: res.elapsed_sec,
            exit_code: res.exit_code,
            summary,
            submitted_utc: res.submitted_utc,
            started_utc: res.started_utc,
            finished_utc: res.finished_utc,
            submitted_from,
        });
    }
    let spec = mailbox.read_task_spec(id)?.context("task.json is not visible yet")?;
    let mut summary = resource_summary(&spec.resources);
    if mailbox.is_canceled(id) {
        summary = format!("cancel requested, {summary}");
    }
    let claim = mailbox.read_claim(id)?;
    let started_utc = claim.as_ref().map(|claim| claim.claimed_utc.clone()).unwrap_or_default();
    let (state, worker, elapsed_sec) = match claim {
        None => {
            let place = mailbox.view(|s| s.tasks().get(id).map(|task| unstarted(s, task)))?;
            let Some(Place::Unstarted(state, why)) = place else { bail!("job `{id}` just changed") };
            summary = why;
            (state.into(), "-".into(), age_u64(&spec.submitted_utc))
        }
        Some(claim) => {
            let owner = Owner::of(mailbox, &claim);
            let (phase, elapsed) = match mailbox.read_task_status(id)? {
                Some(s) => (s.phase, s.elapsed_sec),
                None => ("starting".into(), age_u64(&claim.claimed_utc)),
            };
            if owner.lost() {
                summary = owner.describe(&claim.worker);
            }
            (if owner.lost() { "lost".into() } else { phase }, claim.worker, elapsed)
        }
    };
    Ok(TaskRow {
        task_id: id.into(),
        name: spec.name,
        state,
        worker,
        elapsed_sec,
        exit_code: None,
        summary,
        submitted_utc: spec.submitted_utc,
        started_utc,
        finished_utc: String::new(),
        submitted_from,
    })
}

// Keep generated IDs easy to read and preserve explicit IDs as one shell word.
fn task_argument(id: &str) -> String {
    if !id.starts_with('-') && id.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b)) {
        return id.to_owned();
    }
    let end_options = if id.starts_with('-') { "-- " } else { "" };
    format!("{end_options}'{}'", id.replace('\'', "'\\''"))
}

fn show_task_detail(mailbox: &Mailbox, id: &str, as_json: bool) -> Result<()> {
    let spec = mailbox.read_task_spec(id)?;
    let result = mailbox.read_task_result(id)?;
    let status = if result.is_none() { mailbox.read_task_status(id)? } else { None };
    let claim = mailbox.read_claim(id)?;
    let task = mailbox.task(id)?.with_context(|| format!("job `{id}` not found"))?;
    let links = Links::of(mailbox, id)?;
    let queued = task.is_queued() && links.state == "queued";
    let scheduling = spec.as_ref().filter(|_| queued).map(|s| Scheduling::snapshot(mailbox, s)).transpose()?;
    let ahead = mailbox.view(|s| s.ahead(id))?;
    let owner = claim.as_ref().filter(|_| result.is_none()).map(|c| (c, Owner::of(mailbox, c)));
    let cancel_requested = result.is_none() && task.canceled;
    let output_directory = result.as_ref().and_then(|_| output_directory(mailbox, id));
    let phase = if let Some(r) = &result {
        r.status.as_str()
    } else if owner.as_ref().is_some_and(|(_, o)| o.lost()) {
        "lost"
    } else if let Some(s) = &status {
        &s.phase
    } else if task.is_queued() {
        links.state
    } else if claim.is_some() {
        "starting"
    } else {
        "unresolved"
    };
    if as_json {
        #[derive(Serialize)]
        struct Detail {
            state: String,
            owner_state: Option<&'static str>,
            cancel_requested: bool,
            output_directory: Option<PathBuf>,
            task_id: String,
            #[serde(flatten)]
            links: Links,
            #[serde(skip_serializing_if = "Option::is_none")]
            scheduling: Option<Scheduling>,
            /// While it is queued: 1 is next, and these jobs come first.
            #[serde(skip_serializing_if = "Option::is_none")]
            queue_position: Option<usize>,
            #[serde(skip_serializing_if = "Option::is_none")]
            ahead: Option<Vec<String>>,
            claim: Option<TaskClaim>,
            /// Null for a script, and like the inputs if it cannot be read.
            command: Option<String>,
            inputs: Option<Vec<inputs::Input>>,
            /// Null without --worktree.
            worktree: Option<inputs::Contents>,
            spec: Option<TaskSpec>,
            status: Option<TaskStatus>,
            result: Option<TaskResult>,
        }
        let script = describe::submitted(mailbox, id).0;
        let sent = mailbox.bundle_dir(id).and_then(|bundle| inputs::submitted(&bundle)).ok();
        let (inputs, worktree) = sent.map_or((None, None), |(inputs, worktree)| (Some(inputs), worktree));
        let name = spec.as_ref().map_or("", |s| &s.script);
        return print_json(&Detail {
            command: describe::inline(name, &script).map(Into::into),
            inputs,
            worktree,
            state: phase.into(),
            owner_state: owner.as_ref().map(|(_, o)| o.state),
            cancel_requested,
            output_directory,
            task_id: id.into(),
            links,
            scheduling,
            queue_position: ahead.as_ref().map(|ahead| ahead.len() + 1),
            ahead,
            claim,
            spec,
            status,
            result,
        });
    }

    println!("{}", heading(format_args!("Job {id}")));
    if let Some(spec) = &spec {
        let (script, inputs) = describe::submitted(mailbox, id);
        for (name, value) in describe::settings(spec, &script, &inputs) {
            kv(name, value);
        }
    }
    let row = task_row(mailbox, id)?;
    for (name, value) in describe::times(&row) {
        kv(name, value);
    }
    kv("State", state(io::stdout(), phase));
    links.print();
    if cancel_requested {
        kv("Cancellation", "requested, awaiting outcome");
    }
    if let Some(ref r) = result {
        print_result(r, output_directory.as_deref());
        print_next(id, r, task.heir.is_some());
    } else if let Some((claim, owner)) = &owner {
        kv("Worker", &claim.worker);
        if owner.lost() {
            kv("Lost contact", owner.describe(&claim.worker));
            kv("What to do", lost_advice(&claim.worker));
        }
        if let Some(st) = &status {
            if st.phase == "cleanup_unconfirmed" {
                kv(
                    "Action",
                    format_args!("some of its processes may survive. Run `podly worker logs` on {}", claim.worker),
                );
            }
            kv("Last update", describe::time(&st.updated_utc));
            kv("Elapsed then", format_duration(st.elapsed_sec));
            kv_opt("GPU IDs", (!st.gpus_assigned.is_empty()).then(|| join_u32(&st.gpus_assigned)));
        }
    } else if let Some(snapshot) = scheduling {
        kv_opt("Queue position", ahead.as_deref().map(queue_position));
        snapshot.print();
    }
    Ok(())
}

/// How a job depends on others, as the schedule has it now.
#[derive(Serialize)]
struct Links {
    #[serde(skip)]
    state: &'static str,
    /// What it was submitted to run after.
    needs: Vec<Need>,
    /// Jobs that have not started and wait for this one.
    needed_by: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    replaces: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    resubmitted_as: Option<String>,
}

#[derive(Serialize)]
struct Need {
    task_id: String,
    state: &'static str,
    /// The job named in --after, if this job replaced it.
    #[serde(skip_serializing_if = "Option::is_none")]
    in_place_of: Option<String>,
}

impl Links {
    fn of(mailbox: &Mailbox, id: &str) -> Result<Self> {
        let mut links = mailbox.view(|s| {
            let task = s.tasks().get(id).with_context(|| format!("job `{id}` not found"))?;
            let need = |given: &String| {
                let task = s.latest(given)?;
                let task_id = task.submission.id.task.clone();
                let in_place_of = (task_id != *given).then(|| given.clone());
                Some(Need { task_id, state: s.phase(task), in_place_of })
            };
            anyhow::Ok(Self {
                state: s.phase(task),
                needs: task.submission.after.keys().filter_map(need).collect(),
                needed_by: s.waiting_for(id),
                replaces: task.submission.replaces.as_ref().map(|old| old.task.clone()),
                resubmitted_as: task.heir.clone(),
            })
        })??;
        // The schedule cannot tell that a worker is silent.
        for need in links.needs.iter_mut().filter(|need| need.state == "running") {
            if mailbox.read_claim(&need.task_id)?.is_some_and(|claim| Owner::of(mailbox, &claim).lost()) {
                need.state = "lost";
            }
        }
        Ok(links)
    }

    fn print(&self) {
        let needs = self.needs.iter().map(|need| {
            let old = need.in_place_of.as_ref().map(|old| format!(", in place of {old}")).unwrap_or_default();
            format!("{} ({}{old})", need.task_id, need.state)
        });
        kv_join("Needs", &needs.collect::<Vec<_>>(), ", ");
        kv_join("Needed by", &self.needed_by, ", ");
        kv_opt("In place of", self.replaces.as_ref());
        kv_opt("Resubmitted as", self.resubmitted_as.as_ref());
        if self.state == "blocked" {
            kv("What to do", "resubmit the upstream jobs that did not succeed, or cancel this job");
        }
    }
}

fn print_next(id: &str, r: &TaskResult, resubmitted: bool) {
    let quoted = task_argument(id);
    if r.status == TerminalStatus::Crashed && !resubmitted {
        kv("Submit it again", hint(format_args!("podly cluster resubmit {quoted}")));
    }
    // Without a claim it never started, so it has no logs.
    if !r.started_utc.is_empty() {
        kv("Full log", hint(format_args!("podly cluster logs {quoted} [--stderr]")));
    }
}

#[derive(Serialize)]
struct WaitErrorOut<'a> {
    error: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    task_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reasons: Option<&'a BTreeMap<String, String>>,
    finished: &'a BTreeMap<String, Finished>,
    unfinished: BTreeMap<&'a str, &'a Seen>,
}

#[derive(Serialize)]
struct Finished {
    #[serde(flatten)]
    result: TaskResult,
    /// Null after a cleanup.
    output_directory: Option<PathBuf>,
    /// The job that replaced this one.
    #[serde(skip_serializing_if = "Option::is_none")]
    resubmitted_as: Option<String>,
}

/// What the last look at an unfinished job showed.
#[derive(Serialize)]
struct Seen {
    state: String,
    worker: Option<String>,
    /// While it is queued.
    #[serde(skip_serializing_if = "Option::is_none")]
    scheduling: Option<Scheduling>,
}

#[derive(Default)]
struct WaitTracker {
    show_changes: bool,
    seen: BTreeMap<String, Seen>,
    finished: BTreeMap<String, Finished>,
    heartbeats: BTreeMap<String, (u64, Instant)>,
    /// Since when a job cannot be seen, and the error if the mailbox is at fault.
    missing: BTreeMap<String, (Instant, Option<String>)>,
    starting_since: BTreeMap<String, Instant>,
    lost: BTreeMap<String, String>,
    cleanup_unconfirmed: Option<(String, String)>,
    // Queued tasks that no live worker could run, and since when.
    stranded: BTreeMap<String, (Instant, String)>,
    /// Unfinished jobs that a waiting job needs, at any distance.
    needs: BTreeMap<String, Vec<String>>,
    /// Why somebody has to act before a job can start.
    blocked: BTreeMap<String, String>,
    /// Jobs that nobody asked for, but that others need.
    upstream: BTreeSet<String>,
    checked: BTreeMap<String, Instant>,
}

impl WaitTracker {
    fn report(&mut self, id: &str, phase: &str, worker: &str) {
        if self.seen.get(id).is_some_and(|seen| seen.state == phase) {
            return;
        }
        if self.show_changes && !self.upstream.contains(id) {
            let worker = if worker.is_empty() { String::new() } else { format!("  worker={worker}") };
            eprintln!("{id}  {}{worker}", state(io::stderr(), phase));
        }
        let worker = (!worker.is_empty()).then(|| worker.into());
        self.seen.insert(id.into(), Seen { state: phase.into(), worker, scheduling: None });
    }

    fn finish(&mut self, mailbox: &Mailbox, id: &str, result: TaskResult) {
        if self.upstream.contains(id) {
            return;
        }
        let output_directory = output_directory(mailbox, id);
        let resubmitted_as = mailbox.task(id).ok().flatten().and_then(|task| task.heir);
        self.finished.insert(id.into(), Finished { result, output_directory, resubmitted_as });
    }

    /// Whatever ends the wait for a job also ends it for those that need it.
    /// So look at the jobs upstream as well.
    fn poll(&mut self, mailbox: &Mailbox, opts: &WaitOptions, ids: &BTreeSet<&String>) -> Result<()> {
        for id in ids {
            self.poll_task(mailbox, opts, id)?;
        }
        self.upstream = self.needs.values().flatten().filter(|id| !ids.contains(id)).cloned().collect();
        for id in self.upstream.clone() {
            self.poll_task(mailbox, opts, &id)?;
        }
        Ok(())
    }

    /// Why this job cannot go on without help, if so.
    fn stuck(&self, opts: &WaitOptions, id: &str) -> Option<String> {
        let stranded = |id: &str| {
            let (since, reason) = self.stranded.get(id)?;
            (since.elapsed() >= opts.no_worker_after).then(|| reason.clone())
        };
        let upstream =
            || self.needs.get(id)?.iter().find_map(|need| Some(format!("needs {need}: {}", stranded(need)?)));
        self.blocked.get(id).cloned().or_else(|| stranded(id)).or_else(upstream)
    }

    /// Notes what a job waits for. False if it could start now.
    fn waits(&mut self, mailbox: &Mailbox, id: &str) -> Result<bool> {
        let (needs, failed, only) = mailbox.view(|s| {
            let Some(task) = s.tasks().get(id).filter(|task| task.is_queued()) else { return Default::default() };
            let upstream = s.upstream(&task.submission.after);
            let open = upstream.values().filter(|t| t.result.is_none()).map(|t| t.submission.id.task.clone());
            let failed = s.obstacles(&task.submission.after);
            let named = |id: &String| s.tasks().get(id).map(|t| format!("{id} ({})", s.phase(t)));
            let only = failed.first().filter(|_| failed.len() == 1).cloned();
            (open.collect::<Vec<_>>(), failed.iter().filter_map(named).collect::<Vec<_>>(), only)
        })?;
        self.needs.remove(id);
        self.blocked.remove(id);
        if !failed.is_empty() {
            let which = only.map_or_else(|| "ID".into(), |id| task_argument(&id));
            let reason =
                format!("needs {}. Run `podly cluster resubmit {which}`, or cancel this job", some_ids(&failed));
            self.blocked.insert(id.into(), reason);
            self.report(id, "blocked", "");
            return Ok(true);
        }
        if needs.is_empty() {
            return Ok(false);
        }
        self.needs.insert(id.into(), needs);
        self.report(id, "waiting", "");
        Ok(true)
    }

    fn poll_task(&mut self, mailbox: &Mailbox, opts: &WaitOptions, id: &str) -> Result<()> {
        if self.finished.contains_key(id) {
            return Ok(());
        }
        let error = match self.observe(mailbox, opts, id) {
            Ok(()) => {
                self.missing.remove(id);
                return Ok(());
            }
            // The index, a decision and its immutable selection can appear in any order.
            Err(e) if is_not_found(&e) => None,
            // This says nothing about the job, so it must not look like a failure.
            Err(e) => Some(format!("{e:#}")),
        };
        if let Some(e) = &error
            && self.missing.values().all(|(_, known)| known.is_none())
        {
            notice(format_args!("cannot check {id}, trying again: {e}"));
        }
        self.missing.entry(id.into()).or_insert_with(|| (Instant::now(), None)).1 = error;
        Ok(())
    }

    fn observe(&mut self, mailbox: &Mailbox, opts: &WaitOptions, id: &str) -> Result<()> {
        if let Some(res) = mailbox.read_task_result(id)? {
            self.report(id, res.status.as_str(), &res.worker);
            self.finish(mailbox, id, res);
            return Ok(());
        }
        if self.waits(mailbox, id)? {
            return Ok(());
        }
        if mailbox.is_queued(id)? {
            self.report(id, "queued", "");
            return self.check_workers(mailbox, opts, id);
        }
        self.stranded.remove(id);
        let status = mailbox.read_task_status(id)?;
        let Some(st) = status else {
            if mailbox.task(id)?.is_none() {
                return Err(io::Error::from(io::ErrorKind::NotFound).into());
            }
            let first = *self.starting_since.entry(id.into()).or_insert_with(Instant::now);
            if let Some(claim) = mailbox.read_claim(id)? {
                self.report(id, "starting", &claim.worker);
                if first.elapsed() >= opts.starting_stuck_after {
                    self.lose(id, &claim.worker, "has not started this job");
                }
            }
            return Ok(());
        };
        self.starting_since.remove(id);
        let worker = mailbox.read_worker_status(&st.worker)?;
        // Say what `status` says. Only the longer silence below ends the wait.
        let lost = worker.as_ref().is_some_and(|w| Owner::is_lost(effective_worker_state(w)));
        self.report(id, if lost { "lost" } else { &st.phase }, &st.worker);
        if st.phase == "cleanup_unconfirmed" {
            let reason = format!("some of its processes may survive. Run `podly worker logs` on {}", st.worker);
            self.cleanup_unconfirmed = Some((id.into(), reason));
            return Ok(());
        }
        let Some(ns) = worker else {
            let (_, since) = self.heartbeats.entry(st.worker.clone()).or_insert((0, Instant::now()));
            if since.elapsed() >= opts.dead_after {
                self.lose(id, &st.worker, "does not report");
            }
            return Ok(());
        };
        if !matches!(ns.state.as_str(), "online" | "stopping" | "draining")
            || (!st.instance_id.is_empty() && ns.instance_id != st.instance_id)
        {
            if let Some(res) = mailbox.read_task_result(id)? {
                self.finish(mailbox, id, res);
            } else {
                self.lose(id, &st.worker, "went offline");
            }
            return Ok(());
        }
        let now = Instant::now();
        let entry = self.heartbeats.entry(st.worker.clone()).or_insert((ns.heartbeat_seq, now));
        if ns.heartbeat_seq != entry.0 {
            *entry = (ns.heartbeat_seq, now);
        } else if now.saturating_duration_since(entry.1) >= opts.dead_after {
            self.lose(id, &st.worker, &format!("has been silent for {}", format_duration(opts.dead_after.as_secs())));
        }
        Ok(())
    }

    fn lose(&mut self, id: &str, worker: &str, what: &str) {
        self.lost.insert(id.into(), format!("worker {worker} {what}. {}", lost_advice(worker)));
    }

    /// Tell people and agents early if nothing can run a queued task. A busy
    /// worker still counts, since it becomes free.
    fn check_workers(&mut self, mailbox: &Mailbox, opts: &WaitOptions, id: &str) -> Result<()> {
        let pause = opts.no_worker_after.min(Duration::from_secs(10)) / 2;
        if self.checked.get(id).is_some_and(|at| at.elapsed() < pause) {
            return Ok(());
        }
        self.checked.insert(id.into(), Instant::now());
        let Some(spec) = mailbox.read_task_spec(id)? else { return Ok(()) };
        let found = Scheduling::snapshot(mailbox, &spec)?;
        let (runnable, reason) = (!found.matching_workers.is_empty(), found.waiting_for());
        if let Some(seen) = self.seen.get_mut(id) {
            seen.scheduling = Some(found);
        }
        if runnable {
            self.stranded.remove(id);
            return Ok(());
        }
        if !self.stranded.contains_key(id) {
            notice(format_args!("no live worker can run {id} ({reason})"));
        }
        self.stranded.entry(id.into()).or_insert_with(|| (Instant::now(), String::new())).1 = reason;
        Ok(())
    }
}

fn print_wait_results(results: &[&Finished], single_task: bool, as_json: bool) -> Result<()> {
    if as_json {
        return match results {
            [only] if single_task => print_json(only),
            _ => print_json(results),
        };
    }
    for Finished { result: r, output_directory, resubmitted_as } in results {
        let id = &r.task_id;

        println!("{id}  {}", state(io::stdout(), r.status.as_str()));
        kv_opt("Resubmitted as", resubmitted_as.as_ref());
        print_result(r, output_directory.as_deref());
        print_next(id, r, resubmitted_as.is_some());
        if !r.stdout_tail.is_empty() {
            println!("  last lines of output:\n{}", log_lines(&r.stdout_tail));
        }
    }
    Ok(())
}

/// Say so in the same form as other reasons to stop waiting.
pub fn no_mailbox_to_wait_for(problem: &anyhow::Error, json: bool) -> Result<i32> {
    if json {
        let (finished, unfinished) = (&BTreeMap::new(), BTreeMap::new());
        print_json(&WaitErrorOut { error: "mailbox_unreadable", task_id: None, reasons: None, finished, unfinished })?;
    }
    error(format_args!("{problem:#}"));
    Ok(3)
}

/// Blocks until specified task(s) reach a terminal state.
///
/// Uses the waiter's own monotonic `Instant` against worker `heartbeat_seq` so
/// clock skew between machines never triggers false worker-dead exits.
///
/// Exit codes: `0` ok, `1` failed, `2` worker lost or canceled, `3` job or mailbox not readable,
/// `4` no live worker can run it, `5` a job it needs did not succeed, `124` wait timeout.
pub fn cluster_wait(mailbox: &Mailbox, task_ids: &[String], opts: WaitOptions) -> Result<i32> {
    ensure!(!task_ids.is_empty(), "specify at least one job ID to wait for");
    // Each result is keyed by ID, so count and poll each requested task only once.
    let task_ids: BTreeSet<_> = task_ids.iter().collect();
    let unseen = Seen { state: "unknown".into(), worker: None, scheduling: None };
    let start = Instant::now();
    let mut last_report = start;
    let mut tracker = WaitTracker { show_changes: io::stderr().is_terminal() && !opts.json, ..WaitTracker::default() };
    loop {
        tracker.poll(mailbox, &opts, &task_ids)?;
        // Only what is known already. A deadline leaves no time to read more.
        let unfinished = || {
            let open = task_ids.iter().filter(|id| !tracker.finished.contains_key(id.as_str()));
            open.map(|id| (id.as_str(), tracker.seen.get(id.as_str()).unwrap_or(&unseen)))
        };
        let report_error = |error, task_id, reasons| {
            let unfinished = unfinished().collect();
            print_json(&WaitErrorOut { error, task_id, reasons, finished: &tracker.finished, unfinished })
        };
        if let Some((id, reason)) = &tracker.cleanup_unconfirmed {
            if opts.json {
                report_error("cleanup_unconfirmed", Some(id), None)?;
            } else {
                error(format_args!("{id}: {reason}"));
            }
            return Ok(2);
        }
        if !tracker.lost.is_empty() {
            if opts.json {
                report_error("worker_lost", None, Some(&tracker.lost))?;
            } else {
                for (id, reason) in &tracker.lost {
                    error(format_args!("{id}: {reason}"));
                }
            }
            return Ok(2);
        }
        let done = if opts.any { !tracker.finished.is_empty() } else { tracker.finished.len() == task_ids.len() };
        if done {
            break;
        }
        if let Some(limit) = opts.timeout_sec
            && start.elapsed() >= Duration::from_secs(limit)
        {
            if opts.json {
                report_error(
                    "wait_timeout",
                    task_ids.first().filter(|_| task_ids.len() == 1).map(|id| id.as_str()),
                    None,
                )?;
            } else {
                const SHOWN: usize = 20;
                eprintln!("wait timed out after {limit}s ({}/{} finished)", tracker.finished.len(), task_ids.len());
                for (id, seen) in unfinished().take(SHOWN) {
                    let why = match (&seen.worker, &seen.scheduling) {
                        (Some(worker), _) => format!("  on {worker}"),
                        (None, Some(scheduling)) => format!("  {}", scheduling.waiting_for()),
                        (None, None) => String::new(),
                    };
                    eprintln!("  {id}  {}{why}", state(io::stderr(), &seen.state));
                }
                let more = unfinished().count().saturating_sub(SHOWN);
                if more > 0 {
                    eprintln!("  … {more} more");
                }
            }
            return Ok(124);
        }
        if !opts.json && last_report.elapsed() >= Duration::from_secs(30) {
            let elapsed = format_duration(start.elapsed().as_secs());
            let queued = unfinished().filter(|(_, seen)| seen.state == "queued").count();
            eprintln!("waiting {elapsed}  {}/{} finished  {queued} queued", tracker.finished.len(), task_ids.len());
            last_report = Instant::now();
        }
        // Give up once nothing that is left can go on. The jobs stay queued.
        let open: Vec<_> = task_ids.iter().filter(|id| !tracker.finished.contains_key(id.as_str())).collect();
        let reasons: BTreeMap<String, String> =
            open.iter().filter_map(|id| Some((id.to_string(), tracker.stuck(&opts, id)?))).collect();
        if reasons.len() == open.len() {
            let blocked = open.iter().any(|id| tracker.blocked.contains_key(id.as_str()));
            if opts.json {
                report_error(if blocked { "blocked" } else { "no_worker" }, None, Some(&reasons))?;
            } else if blocked {
                for (id, reason) in &reasons {
                    error(format_args!("{id} {reason}"));
                }
            } else {
                error("stopped waiting. Everything stays queued and runs once a suitable worker starts");
            }
            return Ok(if blocked { 5 } else { 4 });
        }
        let mut sleep = opts.poll_interval;
        for (id, (since, unreadable)) in &tracker.missing {
            if since.elapsed() < opts.visibility_timeout {
                continue;
            }
            if let Some(reason) = unreadable {
                if opts.json {
                    report_error("mailbox_unreadable", Some(id), None)?;
                }
                error(format_args!("stopped waiting, because the mailbox cannot be read: {reason}"));
            } else if opts.json {
                report_error("task_not_visible", Some(id), None)?;
            } else {
                let limit = opts.visibility_timeout.as_secs();
                error(format_args!("no job `{id}` in {} for {limit}s. Is it mounted?", mailbox.root().display()));
            }
            return Ok(3);
        }
        if let Some(limit) = opts.timeout_sec {
            sleep = sleep.min(Duration::from_secs(limit).saturating_sub(start.elapsed()));
        }
        std::thread::sleep(sleep);
    }

    let results: Vec<_> = tracker.finished.values().collect();
    print_wait_results(&results, task_ids.len() == 1, opts.json)?;

    let mut code = 0;
    for finished in results {
        match finished.result.status {
            TerminalStatus::Succeeded => {}
            TerminalStatus::Canceled | TerminalStatus::Crashed | TerminalStatus::Replaced => code = 2,
            TerminalStatus::Failed | TerminalStatus::TimedOut => return Ok(1),
        }
    }
    Ok(code)
}

// Search backwards in bounded blocks. Tail preserves the original bytes
// and leaves a partial final line open for the next follow poll.
fn tail_offset(file: &mut File, mut lines: usize) -> Result<u64> {
    let end = file.metadata()?.len();
    if lines == 0 {
        return Ok(end);
    }
    let mut buffer = [0; 8192];
    let mut pos = end;
    while pos > 0 {
        let count = pos.min(buffer.len() as u64);
        pos -= count;
        file.seek(SeekFrom::Start(pos))?;
        let chunk = buffer.get_mut(..usize::try_from(count)?).context("invalid log block length")?;
        file.read_exact(chunk)?;
        for (i, &byte) in chunk.iter().enumerate().rev() {
            let next = pos + i as u64 + 1;
            if byte == b'\n' && next != end {
                lines -= 1;
                if lines == 0 {
                    return Ok(next);
                }
            }
        }
    }
    Ok(0)
}

fn open_log(mailbox: &Mailbox, id: &str, name: &str, published: bool) -> Result<File> {
    let dir = if published { mailbox.delivery_dir(id)?.context("missing selection")? } else { mailbox.live_dir(id)? };
    Ok(File::open(dir.join(name))?)
}

pub fn cluster_logs(mailbox: &Mailbox, task_id: &str, stderr: bool, tail: Option<usize>, follow: bool) -> Result<()> {
    validate_id(task_id)?;
    let fname = if stderr { "stderr.log" } else { "stdout.log" };
    let id = task_id.to_owned();
    ensure!(mailbox.task(task_id)?.is_some(), "job `{task_id}` not found");
    let mut out = io::stdout().lock();
    let mut offset = 0;
    let mut tail = tail;
    let mut tracker = WaitTracker::default();
    let mut stream_missing = None;
    loop {
        // Use the same read-only liveness checks as wait, then drain the logs.
        if follow {
            let opts = WaitOptions::default();
            tracker.poll(mailbox, &opts, &BTreeSet::from([&id]))?;
            if let Some(reason) = tracker.stuck(&opts, task_id) {
                bail!("{task_id} {reason}");
            }
            if tracker.missing.get(task_id).is_some_and(|(since, _)| since.elapsed() >= opts.visibility_timeout) {
                bail!("job `{task_id}` no longer visible. Check the mailbox before retrying");
            }
        }
        let done = !follow || tracker.finished.contains_key(task_id);
        if tracker.missing.contains_key(task_id) {
            std::thread::sleep(Duration::from_millis(250));
            continue;
        }
        let task = mailbox.task(task_id)?.context("job no longer visible")?;
        let selected = matches!(task.result, Some(Terminal::Published(_)));
        if task.result == Some(Terminal::Crashed) && offset == 0 {
            notice("the worker died, so this log may be incomplete");
        }
        if let Some(heir) = task.heir.as_ref().filter(|_| task.result == Some(Terminal::Replaced)) {
            notice(format_args!("{task_id} never started, because {heir} replaced it"));
            return Ok(());
        }
        if task.result == Some(Terminal::CanceledQueued) {
            notice(format_args!("{task_id} was canceled before it started, so it has no logs"));
            return Ok(());
        }
        let stream = match open_log(mailbox, task_id, fname, selected) {
            Ok(file) => Some(file),
            Err(e) if is_not_found(&e) => {
                if selected {
                    let since = stream_missing.get_or_insert_with(Instant::now);
                    if !follow || since.elapsed() >= Duration::from_secs(60) {
                        bail!(
                            "the {fname} of job `{task_id}` is not there. Maybe `podly cluster cleanup --logs` deleted it"
                        );
                    }
                    std::thread::sleep(Duration::from_millis(250));
                    continue;
                }
                None
            }
            Err(e) => return Err(e),
        };
        if let Some(mut file) = stream {
            if let Some(n) = tail.take() {
                offset = tail_offset(&mut file, n)?;
            }
            file.seek(SeekFrom::Start(offset))?;
            offset += io::copy(&mut file, &mut out)?;
            out.flush()?;
        } else if !follow {
            ensure!(!mailbox.is_queued(task_id)?, "job `{task_id}` is still queued (no {fname} yet)");
            notice(format_args!("no {fname} available for {task_id}"));
        }
        if let Some((id, reason)) =
            tracker.cleanup_unconfirmed.as_ref().map(|(id, r)| (id, r)).or_else(|| tracker.lost.iter().next())
        {
            bail!("{id}: {reason}");
        }
        if done {
            break;
        }
        std::thread::sleep(Duration::from_millis(250));
    }
    Ok(())
}

#[test]
fn times_and_places_in_the_queue_are_easy_to_read() {
    let mut r = TaskResult::new(String::new(), String::new(), "oak".into(), TerminalStatus::Succeeded);
    assert_eq!(time_parts(&r), "");
    (r.copy_in_sec, r.script_sec, r.copy_out_sec) = (Some(63), Some(5), Some(0));
    assert_eq!(time_parts(&r), " (copy inputs 1m03s, script 5s, copy outputs 0s)");
    r.copy_in_sec = Some(0);
    assert_eq!(time_parts(&r), "", "nothing to add to the total");
    let ids = ["a", "b", "c", "d"].map(String::from);
    assert_eq!(queue_position(&[]), "1");
    assert_eq!(queue_position(&ids), "5, behind a, b, c and 1 more");
}
