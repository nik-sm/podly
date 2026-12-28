//! A read-only view of the cluster: all machines and jobs, one machine or one
//! job. A thread reads the mailbox, so a slow share never blocks the keys.
use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use parking_lot::{Condvar, Mutex};

use super::{
    Hidden, Links, Owner, Scheduling, TaskRow, UNSTARTED, describe, lost_advice, open_log, output_directory,
    queue_position, some_ids, task_argument, task_row, task_rows,
};
use crate::{
    mailbox::{LoadHistory, Mailbox, TaskResources, WorkerStatus, effective_worker_state},
    output::{plain, screen},
    scheduler::Terminal,
    terminal::{FullScreen, Key},
};

mod log;
mod view;

use log::{Log, Span, Update};

/// Finished jobs in the lists at first, and how many more each request loads.
/// They never change, so each is read only once.
const FINISHED: usize = 50;
/// Queued jobs to load with each update, until all of them are listed.
const QUEUED: usize = 100;

#[derive(Default)]
struct Data {
    workers: Vec<WorkerStatus>,
    jobs: Vec<TaskRow>,
    hidden: Hidden,
    /// Finished jobs that were loaded on request.
    older: usize,
    /// By execution.
    loads: BTreeMap<String, LoadHistory>,
    /// The job on screen, if it has been read already.
    open: Option<OpenJob>,
    read_at: Option<Instant>,
    error: Option<String>,
    changes: u64,
}

struct OpenJob {
    id: String,
    stderr: bool,
    row: TaskRow,
    gpus: Vec<u32>,
    /// Why it waits, failed or is lost, and what to do.
    notes: Vec<String>,
    given: Arc<Given>,
    outputs: Option<Arc<Outputs>>,
    log: Log,
}

/// What was submitted. It never changes.
#[derive(Default)]
struct Given {
    settings: Vec<(&'static str, String)>,
    script: Vec<String>,
    reserved: TaskResources,
}

/// What a finished job delivered.
struct Outputs {
    total: String,
    tree: Vec<String>,
    folder: Vec<String>,
}

const PANES: [&str; 4] = ["stdout", "stderr", "files", "script"];
const STDERR: usize = 1;
const FILES: usize = 2;

/// The job on screen, which of its streams, and how many lines may be needed.
#[derive(Clone, PartialEq, Eq)]
struct Wanted {
    id: String,
    stderr: bool,
    lines: usize,
}

/// What the reading thread should read besides the machines and latest jobs.
#[derive(Clone, Default, PartialEq, Eq)]
struct Request {
    job: Option<Wanted>,
    older: usize,
}

/// Load in percent, now and over the last minutes, and what 100% stands for.
struct Chart<'a> {
    label: String,
    percent: Option<u64>,
    detail: String,
    past: Option<Past<'a>>,
}

#[derive(Clone, Copy)]
struct Past<'a> {
    load: &'a LoadHistory,
    series: &'a str,
}

fn live(n: &WorkerStatus) -> bool {
    matches!(effective_worker_state(n), "online" | "stopping" | "draining")
}

impl Data {
    fn past(&self, n: &WorkerStatus, series: &str) -> Option<Past<'_>> {
        let load = self.loads.get(&n.instance_id).filter(|_| live(n))?;
        Some(Past { load, series: load.series.get(series)? })
    }

    fn charts(&self, n: &WorkerStatus) -> Vec<Chart<'_>> {
        let chart = |label: String, percent: Option<u64>, detail| {
            let past = self.past(n, &label);
            Chart { percent: percent.filter(|_| live(n)), past, label, detail }
        };
        let mut charts = vec![
            chart("CPU".into(), n.cpu_percent(), format!("of {} CPUs", n.cpus_total)),
            chart("RAM".into(), n.ram_percent(), format!("of {} GB", n.ram_gb_total)),
        ];
        for (id, gpu) in &n.gpu_usage {
            let gib = |mib: Option<u64>| mib.map_or_else(|| "?".into(), |m| format!("{:.1}", m as f64 / 1024.0));
            let detail = format!("{} of {} GB", gib(gpu.vram_mib), gib(gpu.vram_total_mib));
            charts.push(chart(format!("GPU{id}"), gpu.sm_percent, detail));
        }
        charts
    }

    fn refresh(&mut self, new: Reading) {
        let Reading { mut workers, loads, jobs, hidden, older } = new;
        // Keep the last report of a worker whose heartbeat is briefly
        // invisible and let its age show the delay.
        for old in std::mem::take(&mut self.workers) {
            if !workers.iter().any(|n| n.worker == old.worker) {
                workers.push(old);
            }
        }
        workers.sort_by(|a, b| (!live(a), &a.worker).cmp(&(!live(b), &b.worker)));
        (self.workers, self.jobs, self.hidden, self.older) = (workers, jobs, hidden, older);
        self.loads.retain(|execution, _| self.workers.iter().any(|n| n.instance_id == *execution));
        self.loads.extend(loads);
    }
}

struct Reading {
    workers: Vec<WorkerStatus>,
    loads: BTreeMap<String, LoadHistory>,
    jobs: Vec<TaskRow>,
    hidden: Hidden,
    older: usize,
}

fn read_all(mailbox: &Mailbox, known: Vec<TaskRow>, older: usize) -> Result<Reading> {
    let workers = mailbox.scan_workers()?;
    // A missing chart is no reason to hide everything else.
    let load = |n: &WorkerStatus| Some((n.instance_id.clone(), mailbox.read_load(&n.instance_id).ok()??));
    let loads = workers.iter().filter(|n| live(n)).filter_map(load).collect();
    // A long queue must not delay everything else.
    let queued = known.iter().filter(|job| UNSTARTED.contains(&job.state.as_str())).count() + QUEUED;
    let (jobs, hidden) = task_rows(mailbox, (queued, FINISHED + older), None, known)?;
    Ok(Reading { workers, loads, jobs, hidden, older })
}

/// What the reading thread and the screen share.
#[derive(Default)]
struct Shared {
    data: Mutex<Data>,
    request: Mutex<Request>,
    changed: Condvar,
}

/// Runs until the program ends. It may hang for as long as the share does.
fn keep_reading(mailbox: &Mailbox, interval: Duration, shared: &Shared) {
    let mut last: Option<Instant> = None;
    let mut last_older = 0;
    loop {
        let request = shared.request.lock().clone();
        // Show a newly opened job first, then update everything else.
        let mut more = false;
        if let Some(wanted) = &request.job {
            let same = |open: &OpenJob| open.id == wanted.id && open.stderr == wanted.stderr;
            let known = {
                let data = shared.data.lock();
                let open = data.open.as_ref().filter(|open| open.id == wanted.id);
                open.map(|o| (o.given.clone(), o.outputs.clone(), same(o).then(|| o.log.span())))
            };
            let result = read_job(mailbox, wanted, known);
            let mut data = shared.data.lock();
            match result {
                Ok((mut job, update)) => {
                    if let Some(before) = data.open.take().filter(same) {
                        job.log = before.log;
                    }
                    job.log.apply(&update);
                    more = update.more;
                    data.open = Some(job);
                }
                Err(e) => data.error = Some(format!("{e:#}")),
            }
            data.changes += 1;
        }
        if request.older != last_older || last.is_none_or(|at| at.elapsed() >= interval) {
            (last, last_older) = (Some(Instant::now()), request.older);
            let known = shared.data.lock().jobs.clone();
            let result = read_all(mailbox, known, request.older);
            let mut data = shared.data.lock();
            match result {
                Ok(new) => {
                    data.refresh(new);
                    (data.read_at, data.error) = (Some(Instant::now()), None);
                }
                Err(e) => data.error = Some(format!("{e:#}")),
            }
            data.changes += 1;
        }
        let mut now = shared.request.lock();
        if *now == request && !more {
            let mut left = interval.saturating_sub(last.map(|at| at.elapsed()).unwrap_or_default());
            if request.job.is_some() {
                left = left.min(Duration::from_secs(1)); // Workers copy logs this often.
            }
            shared.changed.wait_for(&mut now, left.max(Duration::from_millis(50)));
        }
    }
}

type Known = (Arc<Given>, Option<Arc<Outputs>>, Option<Span>);

fn read_job(mailbox: &Mailbox, wanted: &Wanted, known: Option<Known>) -> Result<(OpenJob, Update)> {
    let (id, stderr) = (&wanted.id, wanted.stderr);
    let task = mailbox.task(id)?.with_context(|| format!("job `{id}` is gone"))?;
    let row = task_row(mailbox, id)?;
    let (given, mut outputs, span) = match known {
        Some((given, outputs, span)) => (given, outputs, span),
        None => (Arc::new(read_given(mailbox, id)?), None, None),
    };
    let mut notes = Vec::new();
    let mut gpus = mailbox.read_task_status(id)?.map(|s| s.gpus_assigned).unwrap_or_default();
    let links = Links::of(mailbox, id)?;
    if !links.needed_by.is_empty() {
        notes.push(format!("Needed by {}", some_ids(&links.needed_by)));
    }
    if row.state == "waiting" || row.state == "blocked" {
        let open = links.needs.iter().filter(|need| need.state != "succeeded");
        let open: Vec<_> = open.map(|need| format!("{} ({})", need.task_id, need.state)).collect();
        let todo = if row.state == "blocked" {
            ". Resubmit the upstream jobs that did not succeed, or cancel this job"
        } else {
            ""
        };
        notes.push(format!("Needs {}{todo}", some_ids(&open)));
    } else if task.is_queued()
        && let Some(spec) = mailbox.read_task_spec(id)?
    {
        notes.push(format!("Waiting for a worker ({})", Scheduling::snapshot(mailbox, &spec)?.waiting_for()));
        notes.extend(mailbox.view(|s| s.ahead(id))?.map(|ahead| format!("Queue position {}", queue_position(&ahead))));
    }
    if let Some(result) = mailbox.read_task_result(id)? {
        notes.extend(result.error.as_ref().map(plain));
        // The first pane is stdout, where a failed script often says nothing.
        if result.exit_code.is_some_and(|code| code != 0) && result.error.as_ref() != Some(&row.summary) {
            notes.push(format!("Last line of stderr: {}", row.summary));
        }
        notes.extend(result.output_error.as_ref().filter(|e| result.error.as_ref() != Some(*e)).map(plain));
        if let Some(folder) = &result.local_artifacts_dir {
            notes.push(format!("Its files are still on {} in {}", result.worker, plain(folder)));
        }
        if row.state == "crashed" && task.heir.is_none() {
            notes.push(format!("Submit it again with `podly cluster resubmit {}`", task_argument(id)));
        }
        if outputs.is_none() {
            let (total, mut tree) = describe::outputs(&result);
            tree.extend(result.warnings.iter().map(|s| format!("Warning: {}", plain(s))));
            let folder = output_directory(mailbox, id).map(|dir| format!("In {}", dir.display()));
            outputs = Some(Arc::new(Outputs { total, tree, folder: folder.into_iter().collect() }));
        }
        gpus = result.gpus_assigned;
    } else if row.state == "lost"
        && let Some(claim) = mailbox.read_claim(id)?
    {
        notes.push(format!("Lost contact: {}", Owner::of(mailbox, &claim).describe(&claim.worker)));
        notes.push(lost_advice(&claim.worker));
    }
    let name = if stderr { "stderr.log" } else { "stdout.log" };
    let published = matches!(task.result, Some(Terminal::Published(_)));
    // Before the script starts there is no log.
    let update = open_log(mailbox, id, name, published)
        .and_then(|file| Update::read(file, span, wanted.lines))
        .unwrap_or_default();
    Ok((OpenJob { id: id.clone(), stderr, row, gpus, notes, given, outputs, log: Log::default() }, update))
}

fn read_given(mailbox: &Mailbox, id: &str) -> Result<Given> {
    let spec = mailbox.read_task_spec(id)?.context("task.json is not visible yet")?;
    let (script, inputs) = describe::submitted(mailbox, id);
    let lines = script.lines().map(|line| plain(line.replace('\t', "    "))).collect();
    Ok(Given { settings: describe::settings(&spec, &script, &inputs), script: lines, reserved: spec.resources })
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Item {
    Worker(String),
    Job(String),
}

/// One level on the way from the overview to a job.
#[derive(Default)]
struct Level {
    /// None for the overview.
    item: Option<Item>,
    /// The selected line. It stays on its item when the list changes.
    index: usize,
    selected: Option<Item>,
    /// Lines between the end of the log and the bottom of the screen. At 0
    /// the log follows its job, and at the maximum it stays at the start.
    scroll: usize,
    /// The log has the whole screen.
    full: bool,
}

struct Ui {
    levels: Vec<Level>,
    /// Which of PANES a job shows.
    pane: usize,
    /// How many finished jobs to load besides the latest ones.
    older: usize,
    /// Workers whose charts are open in the overview.
    expanded: BTreeSet<String>,
    quit: bool,
    /// The scroll position that shows the first line, noted while drawing.
    log_top: Cell<usize>,
    /// Lines to scroll for one page up and one page down, noted while drawing.
    log_page: Cell<(usize, usize)>,
    /// Lines of the open log that this view has taken into account.
    seen: Option<(String, bool, u64)>,
}

impl Default for Ui {
    fn default() -> Self {
        Self {
            levels: vec![Level::default()],
            pane: 0,
            older: 0,
            expanded: BTreeSet::new(),
            quit: false,
            log_top: Cell::new(0),
            log_page: Cell::new((1, 1)),
            seen: None,
        }
    }
}

impl Ui {
    fn items(data: &Data, item: Option<&Item>) -> Vec<Item> {
        let jobs = |worker: Option<&String>| {
            let here = data.jobs.iter().filter(move |j| worker.is_none_or(|n| *n == j.worker));
            here.map(|j| Item::Job(j.task_id.clone())).collect::<Vec<_>>()
        };
        match item {
            None => data.workers.iter().map(|n| Item::Worker(n.worker.clone())).chain(jobs(None)).collect(),
            Some(Item::Worker(worker)) => jobs(Some(worker)),
            Some(Item::Job(_)) => Vec::new(),
        }
    }

    /// Find the selected item again after the lists have changed.
    fn follow(&mut self, data: &Data) {
        for level in &mut self.levels {
            let items = Self::items(data, level.item.as_ref());
            let found = level.selected.as_ref().and_then(|s| items.iter().position(|i| i == s));
            level.index = found.unwrap_or(level.index).min(items.len().saturating_sub(1));
            level.selected = items.get(level.index).cloned();
        }
        let Some(open) = &data.open else { return };
        let now = (open.id.clone(), open.stderr, open.log.added);
        if let (Some(level), Some((id, stderr, added))) = (self.levels.last_mut(), &self.seen)
            && (id, *stderr) == (&now.0, now.1)
            && level.scroll > 0
            && self.pane < FILES
        {
            // Keep the text in place while new lines arrive below it.
            let new = usize::try_from(now.2.saturating_sub(*added)).unwrap_or(0);
            level.scroll = level.scroll.saturating_add(new);
        }
        self.seen = Some(now);
    }

    fn press(&mut self, key: Key, data: &Data, page: usize) {
        match key {
            Key::Quit => self.quit = true,
            Key::Back if self.levels.last().is_some_and(|l| l.full) => {
                self.levels.iter_mut().for_each(|level| level.full = false);
            }
            Key::Back if self.levels.len() > 1 => drop(self.levels.pop()),
            Key::Back => {}
            Key::Expand | Key::ExpandAll => self.expand(key == Key::ExpandAll, data),
            _ => self.move_or_open(key, data, page),
        }
        self.follow(data);
    }

    /// Open or close the charts of the selected worker or of all, in the overview.
    fn expand(&mut self, all: bool, data: &Data) {
        let Some(Level { item: None, selected, .. }) = self.levels.last() else { return };
        if all {
            let names: BTreeSet<_> = data.workers.iter().map(|n| n.worker.clone()).collect();
            self.expanded = if names.is_subset(&self.expanded) { BTreeSet::new() } else { names };
        } else if let Some(Item::Worker(name)) = selected
            && !self.expanded.remove(name)
        {
            self.expanded.insert(name.clone());
        }
    }

    fn move_or_open(&mut self, key: Key, data: &Data, page: usize) {
        let Some(level) = self.levels.last_mut() else { return };
        if matches!(level.item, Some(Item::Job(_))) {
            let top = self.log_top.get();
            let now = level.scroll.min(top);
            let (up, down) = self.log_page.get();
            level.scroll = match key {
                Key::Up => now + 1,
                Key::Down => now.saturating_sub(1),
                Key::PageUp => now + up,
                Key::PageDown => now.saturating_sub(down),
                Key::HalfUp => now + up.div_ceil(2),
                // The same distance back, unless longer lines follow.
                Key::HalfDown => now.saturating_sub(up.div_ceil(2).min(down)),
                Key::Top => usize::MAX,
                Key::Bottom => 0,
                Key::Open => {
                    level.full = true;
                    now
                }
                Key::Tab | Key::Right | Key::BackTab | Key::Left => {
                    let next = matches!(key, Key::Tab | Key::Right);
                    let step = if next { 1 } else { PANES.len() - 1 };
                    self.pane = (self.pane + step) % PANES.len();
                    // Logs open at their end and the others at their start.
                    if self.pane < FILES { 0 } else { usize::MAX }
                }
                _ => now,
            };
            if level.scroll != usize::MAX {
                level.scroll = level.scroll.min(top);
            }
            return;
        }
        let items = Self::items(data, level.item.as_ref());
        let jobs_start = items.iter().position(|i| matches!(i, Item::Job(_))).unwrap_or(0);
        let down = matches!(key, Key::Down | Key::PageDown | Key::HalfDown | Key::Bottom);
        // Wait for an earlier request, so that a held key does not load everything.
        if down && level.index + 1 >= items.len() && data.hidden.finished > 0 && self.older == data.older {
            self.older += FINISHED;
        }
        level.index = match key {
            Key::Up => level.index.saturating_sub(1),
            Key::Down => level.index + 1,
            Key::PageUp => level.index.saturating_sub(page),
            Key::PageDown => level.index + page,
            Key::HalfUp => level.index.saturating_sub(page.div_ceil(2)),
            Key::HalfDown => level.index + page.div_ceil(2),
            Key::Top => 0,
            Key::Bottom => usize::MAX,
            // With two lists, both directions lead to the other one.
            Key::Tab | Key::BackTab => jobs_start * usize::from(level.index < jobs_start),
            Key::Open => {
                if let Some(item) = level.selected.clone() {
                    self.pane = 0;
                    self.levels.push(Level { item: Some(item), ..Level::default() });
                }
                return;
            }
            Key::Left | Key::Right | Key::Back | Key::Quit | Key::Expand | Key::ExpandAll => return,
        }
        .min(items.len().saturating_sub(1));
        level.selected = items.get(level.index).cloned();
    }

    fn request(&self) -> Request {
        Request { job: self.wanted(), older: self.older }
    }

    fn wanted(&self) -> Option<Wanted> {
        let level = self.levels.last()?;
        let Some(Item::Job(id)) = &level.item else { return None };
        // Stay ahead, in large steps so that few keys cause a new read.
        let scroll = if self.pane < FILES { level.scroll } else { 0 };
        let lines = scroll.saturating_add(700).checked_next_power_of_two().unwrap_or(usize::MAX);
        Some(Wanted { id: id.clone(), stderr: self.pane == STDERR, lines })
    }
}

pub fn cluster_dashboard(mailbox: Mailbox, interval: u64, stop: &AtomicBool) -> Result<()> {
    let terminal = FullScreen::open()?;
    let interval = Duration::from_secs(interval.max(1));
    let shared = Arc::new(Shared::default());
    let reader = Arc::clone(&shared);
    // Never joined. It might be waiting for a share that does not answer.
    thread::Builder::new().spawn(move || keep_reading(&mailbox, interval, &reader))?;

    let mut ui = Ui::default();
    let mut drawn = None;
    while !stop.load(Ordering::Relaxed) && !ui.quit {
        let size = screen().unwrap_or((0, 0));
        {
            let data = shared.data.lock();
            // Without any data this is more likely a wrong path than an outage.
            if let (None, Some(error)) = (data.read_at, &data.error) {
                bail!("{error}");
            }
            let seconds = data.read_at.map_or(0, |at| at.elapsed().as_secs());
            let now = (data.changes, seconds, size);
            if drawn != Some(now) {
                ui.follow(&data);
                let frame = view::frame(&data, &ui, size, interval);
                drop(data);
                terminal.draw(&frame)?;
                drawn = Some(now);
            }
        }
        let Some(keys) = terminal.keys(100) else { break };
        if !keys.is_empty() {
            let data = shared.data.lock();
            for key in keys {
                ui.press(key, &data, size.1 / 2);
            }
            drawn = None;
        }
        let mut request = shared.request.lock();
        if *request != ui.request() {
            *request = ui.request();
            shared.changed.notify_one();
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mailbox::{GpuUsage, TaskSpec, TaskUsage, now_utc_rfc3339};

    fn job(id: usize, worker: &str, state: &str) -> TaskRow {
        TaskRow {
            task_id: format!("job{id}"),
            name: "train".into(),
            state: state.into(),
            worker: worker.into(),
            elapsed_sec: 5,
            exit_code: None,
            summary: "ok".into(),
            submitted_utc: "2026-01-02T03:04:05Z".into(),
            started_utc: "2026-01-02T03:05:06Z".into(),
            finished_utc: String::new(),
            submitted_from: None,
        }
    }

    fn machine(name: &str, gpus: u32) -> WorkerStatus {
        let gpu = GpuUsage { sm_percent: Some(100), vram_mib: Some(2048), vram_total_mib: None };
        WorkerStatus {
            worker: name.into(),
            instance_id: name.into(),
            state: "online".into(),
            heartbeat_utc: now_utc_rfc3339(),
            cpus_total: 8,
            cpus_used: Some(4.0),
            gpus_total: gpus,
            gpu_usage: (0..gpus).map(|id| (id, gpu.clone())).collect(),
            task_usage: BTreeMap::from([("job0".into(), TaskUsage { gpus: vec![0], ..TaskUsage::default() })]),
            ..WorkerStatus::default()
        }
    }

    fn data(machines: usize, jobs: usize, gpus: u32) -> Data {
        let mut data = Data { read_at: Some(Instant::now()), ..Data::default() };
        let workers: Vec<_> = (0..machines).map(|i| machine(&format!("oak{i:03}"), gpus)).collect();
        let mut load = LoadHistory { count: 1000, interval_ms: 2000, ..LoadHistory::default() };
        load.series.insert("CPU".into(), "I".repeat(200)); // 50%
        load.series.insert("GPU0".into(), format!("{}{}", " ".repeat(100), "b".repeat(200)));
        load.series.insert("job0/CPU".into(), "0".repeat(20));
        let loads = workers.iter().map(|n| (n.instance_id.clone(), load.clone())).collect();
        let jobs = (0..jobs).map(|i| job(i, "oak000", "running")).collect();
        data.refresh(Reading { workers, loads, jobs, hidden: Hidden { queued: 0, finished: 7 }, older: 0 });
        let mut log = Log::default();
        log.lines = (0..500).map(|i| format!("line {i} {}", "x".repeat(i % 300))).collect();
        let settings = (0..12).map(|i| ("Name", format!("setting {i} {}", "y".repeat(i * 9)))).collect();
        let script = (0..90).map(|i| format!("command {i}")).collect();
        let given = Arc::new(Given { settings, script, reserved: TaskResources::default() });
        let tree = (0..200).map(|i| format!("file {i}")).collect();
        let outputs = Some(Arc::new(Outputs { total: "200 files".into(), tree, folder: vec!["In /mb".into()] }));
        let row = job(0, "oak000", "running");
        let (id, notes) = ("job0".into(), vec!["why".into()]);
        data.open = Some(OpenJob { id, stderr: false, row, gpus: vec![], notes, given, outputs, log });
        data
    }

    fn text(data: &Data, ui: &Ui, size: (usize, usize)) -> String {
        let lines = view::frame(data, ui, size, Duration::from_secs(2));
        assert!(lines.len() <= size.1, "{size:?}");
        for line in &lines {
            assert!(size.0 < 100 || crate::output::without_styles(line).chars().count() <= size.0, "{size:?} {line}");
        }
        crate::output::without_styles(&lines.join("\n"))
    }

    #[test]
    fn every_view_fits_and_keeps_the_selection_visible() {
        for size in [(100, 30), (120, 40), (300, 90)] {
            for (machines, jobs, gpus) in [(1, 1, 0), (2, 70, 1), (150, 70, 8), (150, 1, 16)] {
                let data = data(machines, jobs, gpus);
                let mut ui = Ui::default();
                ui.follow(&data);
                assert!(text(&data, &ui, size).contains("› oak000"));
                let whole_frames = |shown: &str| shown.matches('╭').count() == shown.matches('╰').count();
                assert!(whole_frames(&text(&data, &ui, size)));
                ui.press(Key::Tab, &data, 10);
                assert!(text(&data, &ui, size).contains("› job0"));
                ui.press(Key::BackTab, &data, 10);
                assert!(text(&data, &ui, size).contains("› oak000"));
                ui.press(Key::BackTab, &data, 10);
                ui.press(Key::Bottom, &data, 10);
                let last = format!("› job{} ", jobs - 1);
                assert!(text(&data, &ui, size).contains(&last));
                ui.press(Key::Top, &data, 10);
                ui.press(Key::Open, &data, 10);
                assert!(text(&data, &ui, size).contains("› job0"), "{}", text(&data, &ui, size));
                assert!(whole_frames(&text(&data, &ui, size)), "{}", text(&data, &ui, size));
                assert!(text(&data, &ui, size).contains("01-02 03:05"));
                ui.press(Key::Open, &data, 10);
                assert!(ui.wanted().is_some_and(|w| w.id == "job0" && !w.stderr));
                let times = ["2026-01-02 03:04:05 UTC", "2026-01-02 03:05:06 UTC"];
                assert!(times.iter().all(|time| text(&data, &ui, size).contains(time)));
                assert!(text(&data, &ui, size).contains("line 499"));
                ui.press(Key::PageUp, &data, 10);
                assert!(text(&data, &ui, size).contains(" newer lines below"));
                ui.press(Key::Top, &data, 10);
                assert!(text(&data, &ui, size).contains("line 0 "));
                assert_eq!(ui.wanted().unwrap().lines, usize::MAX);
                ui.press(Key::Open, &data, 10);
                let full = text(&data, &ui, size);
                assert!(full.starts_with("Podly › oak000 › job0 › stdout  "), "{full}");
                assert!(full.contains("line 0 ") && full.contains("line 15 ") && !full.contains("CPU"), "{full}");
                ui.press(Key::Down, &data, 10);
                assert!(!text(&data, &ui, size).contains("line 0 "));
                (0..2).for_each(|_| ui.press(Key::Tab, &data, 10));
                let files = text(&data, &ui, size);
                assert!(files.contains("In /mb") && files.contains("file 15"), "{files}");
                ui.press(Key::Bottom, &data, 10);
                assert!(text(&data, &ui, size).contains("file 199"));
                ui.press(Key::Tab, &data, 10);
                assert!(text(&data, &ui, size).contains("command 0"));
                ui.press(Key::BackTab, &data, 10);
                assert!(text(&data, &ui, size).contains("In /mb"));
                ui.press(Key::Left, &data, 10);
                assert_eq!(ui.pane, STDERR);
                (0..2).for_each(|_| ui.press(Key::BackTab, &data, 10));
                assert!(text(&data, &ui, size).contains("command 0"));
                (0..4).for_each(|_| ui.press(Key::Back, &data, 10));
                assert!(ui.levels.len() == 1 && ui.wanted().is_none() && !ui.quit);
            }
        }
        let small = view::frame(&data(1, 1, 0), &Ui::default(), (80, 24), Duration::ZERO);
        // Nothing of a larger screen may stay below it.
        assert!(small[0].contains("Zoom out") && small.len() == 24);
    }

    #[test]
    fn a_narrow_screen_still_says_why_a_job_failed() {
        let mut data = data(1, 2, 0);
        for job in &mut data.jobs {
            job.task_id = "turquoise-cactus-1".into();
            job.name = "a-long-name-for-a-training-run".into();
            job.summary = "cannot find crate foo".into();
        }
        for (size, started) in [((100, 30), false), ((160, 40), true)] {
            let shown = text(&data, &Ui::default(), size);
            assert!(shown.contains("cannot find crate foo"), "{shown}");
            assert_eq!(shown.contains("STARTED UTC"), started, "{shown}");
        }
        // Without long reasons there is room for everything.
        data.jobs.iter_mut().for_each(|job| (job.name, job.summary) = ("build".into(), "ok".into()));
        assert!(text(&data, &Ui::default(), (100, 30)).contains("STARTED UTC"));
    }

    #[test]
    fn charts_open_below_workers_and_leave_room_for_jobs() {
        // A second can pass between two screens.
        let text = |data: &Data, ui: &Ui, size| text(data, ui, size).replace("1s ago", "0s ago");
        for size in [(100, 30), (120, 40), (300, 90)] {
            for (workers, jobs, gpus) in [(1, 1, 0), (2, 70, 1), (3, 5, 2), (40, 70, 0), (2, 70, 16)] {
                let data = data(workers, jobs, gpus);
                let mut ui = Ui::default();
                ui.follow(&data);
                let closed = text(&data, &ui, size);
                assert!(!closed.contains("now ─╯"));
                ui.press(Key::Expand, &data, 10);
                let one = text(&data, &ui, size);
                // The selected worker and at least one job stay on the screen.
                assert!(
                    one.contains("› oak000") && one.contains("job0") && one.contains(" CPU 50% of 8 CPUs"),
                    "{one}"
                );
                assert!(one.lines().count() <= size.1);
                ui.press(Key::Expand, &data, 10);
                assert_eq!(text(&data, &ui, size), closed);
                ui.press(Key::ExpandAll, &data, 10);
                let all = text(&data, &ui, size);
                assert!(all.contains("› oak000") && all.contains("job0") && all.contains("now ─╯"), "{all}");
                (1..workers).for_each(|_| ui.press(Key::Down, &data, 10));
                let last = format!("› oak{:03}", workers - 1);
                assert!(text(&data, &ui, size).contains(&last), "{}", text(&data, &ui, size));
                // On a job, Space has nothing to open, and the other key still works.
                ui.press(Key::Tab, &data, 10);
                let before = text(&data, &ui, size);
                ui.press(Key::Expand, &data, 10);
                assert_eq!(text(&data, &ui, size), before);
                ui.press(Key::ExpandAll, &data, 10);
                assert!(!text(&data, &ui, size).contains("now ─╯"));
            }
        }
    }

    #[test]
    fn charts_of_different_machines_line_up() {
        for size in [(100, 30), (120, 40), (170, 45), (220, 60), (300, 90)] {
            let mut data = data(4, 20, 1);
            // No GPU, one, and more than fit into a row.
            data.workers[1].gpu_usage.clear();
            let many = (0..8).map(|id| (id, GpuUsage::default())).collect();
            data.workers[3].gpu_usage = many;
            // A worker that has just started has a shorter past.
            let new = data.workers[1].instance_id.clone();
            data.loads.get_mut(&new).unwrap().series.insert("CPU".into(), "I".repeat(8));
            let mut ui = Ui::default();
            ui.follow(&data);
            ui.press(Key::ExpandAll, &data, 10);
            let shown = text(&data, &ui, size);
            let column =
                |line: &str, title: &str| line.find(title).map(|at| line.get(..at).unwrap_or_default().chars().count());
            let places = |title: &str| shown.lines().filter_map(|line| column(line, title)).collect::<BTreeSet<_>>();
            for title in ["╭─ CPU", "╭─ RAM", "╭─ GPU0"] {
                assert_eq!(places(title).len(), 1, "{size:?} {title}\n{shown}");
            }
            // Same width and time axis, except where nothing was measured.
            let first = |line: &str| Some(line.split_once("╰─")?.1.split_once('╯')?.0.to_owned());
            let axes: BTreeSet<_> = shown.lines().filter_map(first).filter(|axis| axis.contains("ago")).collect();
            assert_eq!(axes.len(), 1, "{size:?} {axes:?}\n{shown}");
        }
    }

    #[test]
    fn the_selection_stays_on_its_job_when_the_list_changes() {
        let mut data = data(1, 5, 0);
        let mut ui = Ui::default();
        (0..3).for_each(|_| ui.press(Key::Down, &data, 10));
        assert_eq!(ui.levels.last().unwrap().selected, Some(Item::Job("job2".into())));
        data.jobs.remove(0);
        data.jobs.insert(0, job(8, "-", "queued"));
        data.jobs.insert(0, job(9, "-", "queued"));
        ui.follow(&data);
        assert!(text(&data, &ui, (100, 30)).contains("› job2"));
        data.jobs.clear();
        ui.follow(&data);
        assert!(text(&data, &ui, (100, 30)).contains("› oak000"));
    }

    #[test]
    fn old_or_missing_readings_are_not_shown_as_idle() {
        let mut data = data(2, 1, 1);
        let shown = text(&data, &Ui::default(), (104, 30));
        assert!(shown.contains("━╾────  50%"), "{shown}");
        assert!(shown.contains("━━ 100%  0 CPUs 0 GB 0 GPUs"), "{shown}");
        let mut ui = Ui::default();
        ui.follow(&data);
        ui.press(Key::Open, &data, 10);
        let machine = text(&data, &ui, (100, 30));
        // Half of the frame is filled, except where nothing was reported.
        assert!(machine.contains("│ 50 ") && machine.contains("⣿⣿⣿⣿│") && machine.contains("ago"), "{machine}");
        assert!(!machine.contains("│100 ⣿"), "{machine}");
        // RAM was never reported.
        assert!(shown.contains("         -  "), "{shown}");
        data.workers.iter_mut().for_each(|n| n.state = "offline".into());
        assert!(!text(&data, &Ui::default(), (100, 30)).contains("50%"));
        data.read_at = Instant::now().checked_sub(Duration::from_secs(60));
        assert!(text(&data, &Ui::default(), (100, 30)).contains("data from 1m00s ago (no answer)"));
    }

    #[test]
    fn a_log_stays_in_place_while_somebody_reads_it() {
        let mut data = data(1, 1, 0);
        let mut ui = Ui::default();
        [Key::Down, Key::Open].into_iter().for_each(|key| ui.press(key, &data, 10));
        let add = |data: &mut Data, i: usize| {
            let log = &mut data.open.as_mut().unwrap().log;
            log.lines.push_back(format!("new {i}"));
            log.added += 1;
        };
        let shown = |data: &Data, ui: &mut Ui| {
            ui.follow(data);
            text(data, ui, (100, 30))
        };
        add(&mut data, 0);
        assert!(shown(&data, &mut ui).contains("new 0"));
        (0..10).for_each(|_| ui.press(Key::Up, &data, 10));
        let before = shown(&data, &mut ui);
        (1..5).for_each(|i| add(&mut data, i));
        let after = shown(&data, &mut ui);
        let text = |s: &str| s.lines().filter(|l| l.starts_with("line")).map(Into::into).collect::<Vec<String>>();
        assert!(!text(&before).is_empty() && text(&before) == text(&after) && after.contains("14 newer lines"));
        ui.press(Key::Bottom, &data, 10);
        assert!(shown(&data, &mut ui).contains("new 4"));
    }

    #[test]
    fn going_down_from_the_last_job_loads_older_ones() {
        let mut data = data(1, 3, 0);
        let mut ui = Ui::default();
        let shown = |data: &Data, ui: &Ui| text(data, ui, (100, 30));
        ui.press(Key::Bottom, &data, 10);
        assert_eq!(ui.request().older, 0);
        assert!(shown(&data, &ui).contains("7 older jobs. ↓ on the last job loads more"), "{}", shown(&data, &ui));
        // A held key asks once.
        (0..3).for_each(|_| ui.press(Key::Down, &data, 10));
        assert_eq!(ui.request().older, FINISHED);
        assert!(shown(&data, &ui).contains("Loading older jobs"));
        data.jobs.push(job(3, "oak001", "succeeded"));
        data.older = FINISHED;
        ui.follow(&data);
        assert!(shown(&data, &ui).contains("› job2") && !shown(&data, &ui).contains("Loading"));
        ui.press(Key::Down, &data, 10);
        assert!(shown(&data, &ui).contains("› job3"));
        ui.press(Key::PageDown, &data, 10);
        assert_eq!(ui.request().older, 2 * FINISHED);
        data.older = 2 * FINISHED;
        data.hidden = Hidden::default();
        ui.press(Key::Down, &data, 10);
        assert_eq!(ui.request().older, 2 * FINISHED);
        assert!(!shown(&data, &ui).contains("older"));
        // A machine without recent jobs can have older ones.
        data.hidden.finished = 1;
        data.jobs.clear();
        ui.follow(&data);
        ui.press(Key::Open, &data, 10);
        ui.press(Key::Down, &data, 10);
        assert_eq!(ui.request().older, 3 * FINISHED);
    }

    #[test]
    fn older_jobs_are_read_on_request() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let mailbox = Mailbox::new(tmp.path());
        let ids: Vec<_> = (0..FINISHED + 3).map(|i| format!("job{i}")).collect();
        for id in &ids {
            mailbox.submit_task(&TaskSpec { task_id: id.clone(), ..TaskSpec::default() }, b"true", &[])?;
            mailbox.cancel_task(id)?;
        }
        let listed = |reading: &Reading| reading.jobs.iter().map(|j| j.task_id.clone()).rev().collect::<Vec<_>>();
        let latest = read_all(&mailbox, Vec::new(), 0)?;
        assert_eq!(listed(&latest), ids[3..]);
        assert_eq!(latest.hidden.finished, 3);
        let all = read_all(&mailbox, latest.jobs, FINISHED)?;
        assert_eq!(listed(&all), ids);
        assert!(!all.hidden.any());
        Ok(())
    }

    #[test]
    fn all_queued_jobs_appear_step_by_step_and_each_is_read_once() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let mailbox = Mailbox::new(tmp.path());
        let ids: Vec<_> = (0..QUEUED + 3).map(|i| format!("job{i}")).collect();
        for id in &ids {
            mailbox.submit_task(&TaskSpec { task_id: id.clone(), ..TaskSpec::default() }, b"true", &[])?;
        }
        let listed = |reading: &Reading| reading.jobs.iter().map(|j| j.task_id.clone()).collect::<Vec<_>>();
        let first = read_all(&mailbox, Vec::new(), 0)?;
        assert_eq!((listed(&first).as_slice(), first.hidden.queued), (&ids[..QUEUED], 3));
        // Without their files, only what is known already can be shown.
        for id in &ids[..QUEUED] {
            std::fs::remove_file(mailbox.bundle_dir(id)?.join("task.json"))?;
        }
        let mut known = first.jobs;
        known[0].submitted_utc = "2026-01-01T00:00:00Z".into();
        let all = read_all(&mailbox, known, 0)?;
        assert_eq!((listed(&all), all.hidden.any()), (ids.clone(), false));
        assert!(all.jobs.iter().all(|j| j.state == "queued") && all.jobs[0].elapsed_sec > 3600);
        // A job that has moved on is read again.
        mailbox.cancel_task(&ids[QUEUED])?;
        let later = read_all(&mailbox, all.jobs, 0)?;
        assert_eq!(later.jobs.last().map(|j| (j.task_id.as_str(), j.state.as_str())), Some(("job100", "canceled")));
        assert_eq!(later.jobs.len(), ids.len());
        Ok(())
    }

    #[test]
    fn half_a_page_up_and_down_returns_to_the_same_place() {
        let mut data = data(1, 1, 0);
        data.open.as_mut().unwrap().log.lines = (0..100).map(|i| format!("short {i}")).collect();
        let mut ui = Ui::default();
        [Key::Down, Key::Open].into_iter().for_each(|key| ui.press(key, &data, 10));
        let end = text(&data, &ui, (100, 30));
        ui.press(Key::HalfUp, &data, 10);
        assert_ne!(text(&data, &ui, (100, 30)), end);
        ui.press(Key::HalfDown, &data, 10);
        assert_eq!(text(&data, &ui, (100, 30)), end);
    }

    #[test]
    fn pages_of_a_log_skip_no_line_even_if_lines_wrap() {
        let data = data(1, 1, 0);
        for size in [(100, 30), (120, 40), (300, 90)] {
            let mut ui = Ui::default();
            [Key::Down, Key::Open].into_iter().for_each(|key| ui.press(key, &data, 10));
            // The first and the last line that are completely on the screen.
            let shown = |ui: &Ui| {
                let text = text(&data, ui, size);
                let number = |line: &str| line.strip_prefix("line ")?.split(' ').next()?.parse::<usize>().ok();
                let numbers: Vec<_> = text.lines().filter_map(number).collect();
                (numbers[0], numbers[numbers.len() - 1])
            };
            let mut now = shown(&ui);
            assert_eq!(now.1, 499);
            while now.0 > 0 {
                ui.press(Key::HalfUp, &data, 10);
                let half = shown(&ui);
                assert!(half.1 < now.1 && half.1 >= now.0, "{size:?} {now:?} {half:?}");
                ui.press(Key::HalfDown, &data, 10);
                now = shown(&ui);
                ui.press(Key::PageUp, &data, 10);
                let above = shown(&ui);
                assert!(above.0 < now.0 && above.1 + 1 >= now.0, "{size:?} {now:?} {above:?}");
                now = above;
            }
            while now.1 < 499 {
                ui.press(Key::PageDown, &data, 10);
                let below = shown(&ui);
                assert!(below.1 > now.1 && below.0 <= now.1 + 1, "{size:?} {now:?} {below:?}");
                now = below;
            }
        }
    }
}
