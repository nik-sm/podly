//! The scheduling rules. A decision here never starts a process by itself.
//! See docs/internals.md for evidence and recovery obligations.
use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};

pub(crate) mod bookmark;
mod client;
pub use client::{Client, Pending, Plan};
mod placement;

/// One immutable, locally inspectable launch. IDs are scoped to one database.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Registration {
    pub name: String,
    pub execution: String,
    pub binding: String,
    pub after: Option<String>,
    pub cpus: u32,
    pub ram_gb: u64,
    pub scratch_gb: Option<u64>,
    pub devices: BTreeSet<u32>,
    pub tags: BTreeSet<String>,
    pub data: bool,
    pub nested: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskId {
    pub task: String,
    pub submission: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Submission {
    pub id: TaskId,
    /// Sealed manifest including the full task specification and inputs.
    pub bundle: String,
    pub pin: Option<String>,
    pub tags: BTreeSet<String>,
    pub data: bool,
    pub nested: bool,
    pub exclusive: bool,
    pub cpus: u32,
    pub ram_gb: u64,
    pub disk_gb: u64,
    pub gpus: u32,
    /// Jobs that must succeed first, and whether this one uses their outputs.
    pub after: BTreeMap<String, bool>,
    /// The job that this one replaces.
    pub replaces: Option<TaskId>,
    /// Who submitted it, for display. No rule reads this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
}

/// The nonce identifies the single original continuation for this task.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Claim {
    pub id: TaskId,
    pub execution: String,
    pub nonce: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Succeeded,
    Failed,
    TimedOut,
    Canceled,
}

/// Frozen runtime observations for this exact claim. No field is inferred
/// from time, a missing process, or a prior authorization. Issue this only
/// once the task cannot start any more and its processes are gone.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Publication {
    pub claim: Claim,
    pub status: Status,
    pub started: bool,
    /// Immutable terminal metadata and any selected, sealed files.
    pub selection: String,
    pub delivery_complete: bool,
}

/// Issue only after proving that this execution, its descendants and any
/// work it delegated have ended for good.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Retirement {
    pub execution: String,
    pub binding: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Request {
    Register(Registration),
    Submit(Submission),
    Claim(Claim),
    Cancel(TaskId),
    Authorize(Claim),
    Stop(String),
    Publish(Publication),
    Retire(Retirement),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Terminal {
    CanceledQueued,
    /// Another job replaced this one before it started.
    Replaced,
    Published(Publication),
    Crashed,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Task {
    pub submission: Submission,
    pub claim: Option<Claim>,
    pub devices: BTreeSet<u32>,
    pub canceled: bool,
    pub authorized: bool,
    pub result: Option<Terminal>,
    /// The job that replaced this one.
    pub heir: Option<String>,
    /// Position in the queue. A job that replaces a queued one gets its place.
    pub place: u64,
    // Derived during replay. Never stored in a fact or used for admission.
    pub(crate) submitted_revision: u64,
    pub(crate) finished_revision: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Worker {
    pub registration: Registration,
    pub stopped: bool,
    pub retired: bool,
}

#[derive(Clone, Default, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct State {
    through: u64,
    workers: BTreeMap<String, Worker>,
    last: BTreeMap<String, String>,
    tasks: BTreeMap<String, Task>,
    // Tasks each execution still holds. Derived, so that placing a job
    // looks only at running work and not at every task ever submitted.
    held: BTreeMap<String, BTreeSet<String>>,
}

/// Why a job has not started. Always worked out from the current state.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Standing {
    /// It can start as soon as a worker has room.
    Queued,
    /// These jobs have to succeed first, and still can.
    Waiting(Vec<String>),
    /// These jobs did not succeed. Somebody has to resubmit them.
    Blocked(Vec<String>),
}

#[derive(Clone, Debug, Eq, PartialEq)]
#[must_use]
pub enum Verdict {
    /// Legal on this snapshot. Devices are fixed by a winning Claim only.
    Ready(BTreeSet<u32>),
    /// The identical decision is in permanent history. Never a launch right.
    Recorded,
    /// A permanent fact precludes this request.
    Excluded,
    /// Missing history or temporary ineligibility. No binding decision.
    Wait,
}

use Verdict::*;

fn historical(same: bool) -> Verdict {
    if same { Recorded } else { Excluded }
}

fn ready() -> Verdict {
    Ready(BTreeSet::new())
}

fn valid(s: &str) -> bool {
    // Leave ample room for all subsequent decisions including Publish.
    s.len() <= 4096 && !s.trim().is_empty() && !s.contains('\0')
}

impl TaskId {
    fn valid(&self) -> bool {
        valid(&self.task) && valid(&self.submission)
    }
}

impl State {
    /// The last revision included.
    pub fn through(&self) -> u64 {
        self.through
    }

    pub fn workers(&self) -> &BTreeMap<String, Worker> {
        &self.workers
    }

    pub fn tasks(&self) -> &BTreeMap<String, Task> {
        &self.tasks
    }

    /// Includes retired grants, so callers can name the exact predecessor.
    pub fn last(&self, name: &str) -> Option<&Worker> {
        self.workers.get(self.last.get(name)?)
    }

    /// The queued jobs before this one that compete with it for a worker, in
    /// order. Smaller ones may still start first. None if it is not queued, or
    /// if no worker can run it.
    pub fn ahead(&self, id: &str) -> Option<Vec<String>> {
        let queued = |t: &&Task| t.is_queued() && self.ready(&t.submission);
        let able = |t: &Task| -> BTreeSet<&str> {
            let open = self.workers.values().filter(|w| !w.stopped && !w.retired).map(|w| &w.registration);
            open.filter(|r| r.matches(&t.submission)).map(|r| r.name.as_str()).collect()
        };
        let task = self.tasks.get(id).filter(queued)?;
        let mine = Some(able(task)).filter(|workers| !workers.is_empty())?;
        let mut ahead: Vec<_> = self.tasks.values().filter(queued).filter(|t| t.place < task.place).collect();
        ahead.retain(|t| !able(t).is_disjoint(&mine));
        ahead.sort_by_key(|t| t.place);
        Some(ahead.into_iter().map(|t| t.submission.id.task.clone()).collect())
    }

    /// Tasks this execution has claimed and not finished, in ID order.
    pub(crate) fn held(&self, execution: &str) -> impl Iterator<Item = &Task> {
        self.held.get(execution).into_iter().flatten().filter_map(|id| self.tasks.get(id))
    }

    /// This job, or the latest job that replaced it. Heirs are always newer, so this ends.
    pub fn latest(&self, id: &str) -> Option<&Task> {
        let mut task = self.tasks.get(id)?;
        while let Some(heir) = &task.heir {
            task = self.tasks.get(heir)?;
        }
        Some(task)
    }

    /// Every job that this one needs has succeeded. This stays true for good.
    pub(crate) fn ready(&self, s: &Submission) -> bool {
        s.after.keys().all(|id| self.latest(id).is_some_and(Task::succeeded))
    }

    /// The latest replacements of all upstream jobs of a job after these, at
    /// any distance. Each job counts once, however many paths lead to it.
    pub(crate) fn upstream(&self, after: &BTreeMap<String, bool>) -> BTreeMap<&str, &Task> {
        let mut found = BTreeMap::new();
        let mut open: Vec<_> = after.keys().collect();
        while let Some(id) = open.pop() {
            let Some(task) = self.latest(id) else { continue };
            if found.insert(task.submission.id.task.as_str(), task).is_none() {
                open.extend(task.submission.after.keys());
            }
        }
        found
    }

    /// Jobs that did not succeed and keep a job after these from starting.
    pub(crate) fn obstacles(&self, after: &BTreeMap<String, bool>) -> Vec<String> {
        let failed = |t: &&Task| t.result.is_some() && !t.succeeded();
        self.upstream(after).into_values().filter(failed).map(|t| t.submission.id.task.clone()).collect()
    }

    /// Only for a job that no worker has claimed.
    pub fn standing(&self, task: &Task) -> Standing {
        let failed = self.obstacles(&task.submission.after);
        if !failed.is_empty() {
            return Standing::Blocked(failed);
        }
        let direct = task.submission.after.keys().filter_map(|id| self.latest(id));
        let open: Vec<_> = direct.filter(|t| !t.succeeded()).map(|t| t.submission.id.task.clone()).collect();
        if open.is_empty() { Standing::Queued } else { Standing::Waiting(open) }
    }

    /// Jobs that have not started yet, each with the current names of the jobs
    /// it needs and whether it uses their outputs.
    fn unstarted_needs(&self) -> impl Iterator<Item = (&str, &str, bool)> {
        // The files are copied before the start is authorized.
        let unstarted = self.tasks.values().filter(|t| t.result.is_none() && !t.authorized);
        unstarted.flat_map(|t| {
            let needs = t.submission.after.iter();
            needs.filter_map(|(id, files)| {
                Some((self.latest(id)?.submission.id.task.as_str(), t.submission.id.task.as_str(), *files))
            })
        })
    }

    /// Jobs that wait for exactly this one, in ID order.
    pub fn waiting_for(&self, id: &str) -> Vec<String> {
        self.unstarted_needs().filter(|(needed, ..)| *needed == id).map(|(_, by, _)| by.into()).collect()
    }

    /// Jobs whose outputs must stay, and which jobs will copy them.
    pub fn outputs_in_use(&self) -> BTreeMap<String, Vec<String>> {
        let mut used = BTreeMap::<_, Vec<_>>::new();
        for (needed, by, _) in self.unstarted_needs().filter(|(.., files)| *files) {
            used.entry(needed.to_owned()).or_default().push(by.to_owned());
        }
        used
    }

    /// Jobs that cannot start before this one succeeds, at any distance.
    pub fn downstream(&self, id: &str) -> BTreeSet<String> {
        let mut needed_by = BTreeMap::<_, Vec<_>>::new();
        for (needed, by, _) in self.unstarted_needs() {
            needed_by.entry(needed).or_default().push(by);
        }
        let mut found = BTreeSet::new();
        let mut open = vec![id];
        while let Some(next) = open.pop() {
            for by in needed_by.get(next).into_iter().flatten() {
                if found.insert((*by).to_owned()) {
                    open.push(by);
                }
            }
        }
        found
    }

    fn submit(&self, s: &Submission) -> Verdict {
        if let Some(t) = self.tasks.get(&s.id.task) {
            return historical(t.submission == *s);
        }
        if !s.after.keys().all(|id| self.tasks.contains_key(id)) {
            return Wait;
        }
        let Some(old) = &s.replaces else { return ready() };
        match self.tasks.get(&old.task) {
            None => Wait,
            Some(t) if t.submission.id != *old || !t.replaceable() => Excluded,
            // It would wait for itself. Only here can a loop arise, because a
            // job can otherwise only wait for older ones.
            Some(_) if self.upstream(&s.after).contains_key(old.task.as_str()) => Excluded,
            Some(_) => ready(),
        }
    }

    fn binding_used(&self, binding: &str) -> bool {
        self.workers.values().any(|w| w.registration.binding == binding)
    }

    fn register(&self, r: &Registration) -> Result<Verdict> {
        ensure!(
            valid(&r.name)
                && valid(&r.execution)
                && valid(&r.binding)
                && r.after.as_deref().is_none_or(valid)
                && r.after.as_ref() != Some(&r.execution)
                && r.devices.len() <= 65536
                && r.tags.len() <= 256
                && r.tags.iter().all(|s| valid(s))
                && r.cpus > 0
                && r.ram_gb > 0,
            "invalid registration"
        );
        if let Some(w) = self.workers.get(&r.execution) {
            return Ok(historical(w.registration == *r));
        }
        // A retained launch binding denotes one execution forever.
        if self.binding_used(&r.binding) {
            return Ok(Excluded);
        }
        if let Some(prev) = &r.after {
            let Some(w) = self.workers.get(prev) else { return Ok(Wait) };
            if w.registration.name != r.name {
                return Ok(Excluded);
            }
            if !w.retired {
                return Ok(Wait);
            }
        }
        Ok(if self.last.get(&r.name) == r.after.as_ref() { ready() } else { Excluded })
    }

    // For an existing claim, even a stopped or retired worker can have a
    // historical answer. Without that claim, closing admission is definitive.
    fn for_claim(&self, c: &Claim, decide: impl FnOnce(&Task, &Worker) -> Verdict) -> Result<Verdict> {
        ensure!(c.id.valid() && valid(&c.nonce) && valid(&c.execution), "invalid claim");
        let worker = self.workers.get(&c.execution);
        let task = self.tasks.get(&c.id.task);
        if let Some(t) = task {
            if t.submission.id != c.id || t.claim.as_ref().is_some_and(|old| old != c) {
                return Ok(Excluded);
            }
            if t.claim.is_some() {
                return Ok(decide(t, worker.context("claim without worker")?));
            }
            if t.result.is_some() {
                return Ok(Excluded);
            }
        }
        let Some(w) = worker else { return Ok(Wait) };
        if w.retired || w.stopped {
            return Ok(Excluded);
        }
        let Some(t) = task else { return Ok(Wait) };
        if !w.registration.matches(&t.submission) {
            return Ok(Excluded);
        }
        Ok(decide(t, w))
    }

    /// Check one frozen view, including all outstanding reservations.
    pub fn evaluate(&self, request: &Request) -> Result<Verdict> {
        Ok(match request {
            Request::Register(r) => self.register(r)?,
            Request::Submit(s) => {
                ensure!(
                    s.id.valid()
                        && valid(&s.bundle)
                        && s.pin.as_deref().is_none_or(valid)
                        && s.gpus <= 65536
                        && s.tags.len() <= 256
                        && s.tags.iter().all(|s| valid(s))
                        && s.after.len() <= 65536
                        && s.after.keys().all(|id| valid(id) && *id != s.id.task)
                        && s.replaces.as_ref().is_none_or(TaskId::valid)
                        && s.cpus > 0
                        && s.ram_gb > 0,
                    "invalid submission"
                );
                self.submit(s)
            }
            Request::Claim(c) => self.for_claim(c, |t, w| {
                if t.claim.is_some() {
                    Recorded
                } else if !self.ready(&t.submission) {
                    Wait
                } else {
                    self.allocate(&w.registration, &t.submission).map_or(Wait, Ready)
                }
            })?,
            Request::Cancel(id) => {
                ensure!(id.valid(), "invalid task identity");
                match self.tasks.get(&id.task) {
                    None => Wait,
                    Some(t) if t.submission.id != *id => Excluded,
                    Some(t) if t.canceled => Recorded,
                    Some(t) if t.result.is_some() => Excluded,
                    Some(_) => ready(),
                }
            }
            Request::Authorize(c) => self.for_claim(c, |t, w| {
                if t.claim.is_none() {
                    Wait
                } else if t.authorized {
                    Recorded
                } else if t.canceled || t.result.is_some() || w.stopped || w.retired {
                    Excluded
                } else {
                    ready()
                }
            })?,
            Request::Stop(e) => {
                ensure!(valid(e), "invalid execution");
                match self.workers.get(e) {
                    None => Wait,
                    Some(w) if w.stopped => Recorded,
                    Some(w) if w.retired => Excluded,
                    Some(_) => ready(),
                }
            }
            Request::Publish(p) => {
                ensure!(
                    valid(&p.selection) && (p.status != Status::Succeeded || (p.started && p.delivery_complete)),
                    "insufficient publication evidence"
                );
                self.for_claim(&p.claim, |t, w| {
                    if t.claim.is_none() {
                        return Wait;
                    }
                    if let Some(result) = &t.result {
                        return historical(matches!(result, Terminal::Published(old) if old == p));
                    }
                    if w.retired {
                        Excluded
                    } else if p.started && !t.authorized {
                        if t.canceled || w.stopped { Excluded } else { Wait }
                    } else {
                        ready()
                    }
                })?
            }
            Request::Retire(r) => {
                ensure!(valid(&r.execution) && valid(&r.binding), "invalid retirement identity");
                match self.workers.get(&r.execution) {
                    None if self.binding_used(&r.binding) => Excluded,
                    None => Wait,
                    Some(w) if w.registration.binding != r.binding => Excluded,
                    Some(w) if w.retired => Recorded,
                    Some(_) => ready(),
                }
            }
        })
    }

    /// Execute a logical step in memory. Only Ready changes the state.
    pub fn apply(&mut self, request: &Request) -> Result<Verdict> {
        let verdict = self.evaluate(request)?;
        if let Ready(devices) = &verdict {
            self.install(request, devices)?;
        }
        Ok(verdict)
    }

    fn task_mut(&mut self, id: &TaskId) -> Result<&mut Task> {
        self.tasks.get_mut(&id.task).ok_or_else(|| anyhow::anyhow!("missing task"))
    }

    fn install(&mut self, request: &Request, devices: &BTreeSet<u32>) -> Result<()> {
        let next = self.through.checked_add(1).context("revision exhausted")?;
        match request {
            Request::Register(r) => {
                self.last.insert(r.name.clone(), r.execution.clone());
                self.workers
                    .insert(r.execution.clone(), Worker { registration: r.clone(), stopped: false, retired: false });
            }
            Request::Submit(s) => {
                let mut place = next;
                if let Some(old) = &s.replaces {
                    let t = self.task_mut(old)?;
                    t.heir = Some(s.id.task.clone());
                    if t.is_queued() {
                        place = t.place;
                        t.finish(next, Terminal::Replaced);
                    }
                }
                self.tasks.insert(
                    s.id.task.clone(),
                    Task {
                        submission: s.clone(),
                        claim: None,
                        devices: BTreeSet::new(),
                        canceled: false,
                        authorized: false,
                        result: None,
                        heir: None,
                        place,
                        submitted_revision: next,
                        finished_revision: 0,
                    },
                );
            }
            Request::Claim(c) => {
                let t = self.task_mut(&c.id)?;
                t.claim = Some(c.clone());
                t.devices.clone_from(devices);
                self.held.entry(c.execution.clone()).or_default().insert(c.id.task.clone());
            }
            Request::Cancel(id) => {
                let t = self.task_mut(id)?;
                t.canceled = true;
                if t.claim.is_none() {
                    t.finish(next, Terminal::CanceledQueued);
                }
            }
            Request::Authorize(c) => self.task_mut(&c.id)?.authorized = true,
            Request::Stop(e) => self.workers.get_mut(e).context("missing worker")?.stopped = true,
            Request::Publish(p) => {
                self.task_mut(&p.claim.id)?.finish(next, Terminal::Published(p.clone()));
                if let Some(held) = self.held.get_mut(&p.claim.execution) {
                    held.remove(&p.claim.id.task);
                }
            }
            Request::Retire(r) => {
                self.workers.get_mut(&r.execution).context("missing worker")?.retired = true;
                for id in self.held.remove(&r.execution).unwrap_or_default() {
                    self.tasks.get_mut(&id).context("missing task")?.finish(next, Terminal::Crashed);
                }
            }
        }
        self.through = next;
        Ok(())
    }
}

impl State {
    /// What the schedule alone says about a job, in the words that users see.
    pub(crate) fn phase(&self, task: &Task) -> &'static str {
        match &task.result {
            Some(Terminal::CanceledQueued) => "canceled",
            Some(Terminal::Replaced) => "replaced",
            Some(Terminal::Crashed) => "crashed",
            Some(Terminal::Published(p)) => match p.status {
                Status::Succeeded => "succeeded",
                Status::Failed => "failed",
                Status::TimedOut => "timed_out",
                Status::Canceled => "canceled",
            },
            None if task.claim.is_some() => "running",
            None => match self.standing(task) {
                Standing::Queued => "queued",
                Standing::Waiting(_) => "waiting",
                Standing::Blocked(_) => "blocked",
            },
        }
    }
}

impl Task {
    fn finish(&mut self, revision: u64, result: Terminal) {
        self.finished_revision = revision;
        self.result = Some(result);
    }

    /// No worker has it yet, whether or not it has to wait for other jobs.
    pub(crate) fn is_queued(&self) -> bool {
        self.claim.is_none() && self.result.is_none()
    }

    pub fn succeeded(&self) -> bool {
        matches!(&self.result, Some(Terminal::Published(p)) if p.status == Status::Succeeded)
    }

    /// Success is final, and a running job could still succeed. A job and its
    /// replacement must never both succeed.
    fn replaceable(&self) -> bool {
        self.heir.is_none() && (self.is_queued() || (self.result.is_some() && !self.succeeded()))
    }
}
