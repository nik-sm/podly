//! The input loop owns the terminal. Only the reader waits for the server.
use std::{
    collections::HashSet,
    sync::{atomic::Ordering, mpsc},
};

use super::{
    terminal::{FullScreen, Key},
    *,
};
use crate::{
    cluster::{
        metrics::JobStats,
        serve::{FILE_PAGE, FileKind, FilePage},
    },
    output::{format_duration, plain, screen},
};

mod charts;
mod view;

use charts::History;

const MINIMUM: (usize, usize) = (100, 30);

fn too_small(width: usize, height: usize) -> bool {
    width < MINIMUM.0 || height < MINIMUM.1
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Item {
    Worker(String),
    Job(String),
}
#[derive(Default, Clone, PartialEq)]
struct View {
    page: usize,
    opened: Option<Item>,
    tab: usize,
    files: usize,
}

#[derive(Default)]
struct Data {
    next: usize,
    storage: Option<Storage>,
    workers: Vec<Worker>,
    jobs: Vec<Line>,
    details: Details,
    view: View,
}

struct Storage {
    server: String,
    shared: String,
    image: String,
}

type Field = (&'static str, String);

#[derive(Default)]
enum Details {
    #[default]
    None,
    Settings(Vec<Field>),
    Lines(Vec<String>),
    Files(FilePage),
    Error(String),
}

fn space((free, total): (u64, u64)) -> String {
    format!("{} free of {}", size(free), size(total))
}

fn server_data(client: &mut Client, view: View) -> Result<Data> {
    let Reply::Storage { free, total, image, shared } = client.ask(&Request::Storage)?.0 else {
        bail!("unexpected answer")
    };
    let Reply::List { jobs, results, workers, names, mut pending, mut history, seen, .. } =
        client.ask(&Request::Page { skip: view.page })?.0
    else {
        bail!("unexpected answer")
    };
    let volume = if shared.is_some() {
        workers
            .iter()
            .filter(|w| w.online && w.stats.state == "ready")
            .find_map(|w| w.stats.load.shared)
            .map(space)
            .unwrap_or_else(|| "no reading".into())
    } else {
        "off".into()
    };
    let storage = Some(Storage { server: space((free, total)), shared: volume, image: short(&image) });
    let mut lines = Vec::new();
    for job in jobs {
        let found = results.iter().find(|r| r.job == job.id).cloned();
        lines.push(client.describe(job, found, &workers, &names, &mut pending, &mut history));
    }
    let mut data = Data { next: usize::try_from(seen)?, storage, workers, jobs: lines, details: Details::None, view };
    if let Some(Item::Job(id)) = &data.view.opened {
        data.details =
            job_view(client, id, &data, &results).unwrap_or_else(|error| Details::Error(format!("{error:#}")));
    }
    Ok(data)
}

fn short(id: &str) -> String {
    id.trim_start_matches("sha256:").chars().take(12).collect()
}

const TABS: [&str; 5] = ["Job", "stdout", "stderr", "Local inputs", "Results"];
fn job_view(client: &mut Client, id: &str, data: &Data, results: &[Results]) -> Result<Details> {
    let view = &data.view;
    match view.tab {
        0 => {
            // Use the same snapshot for the job and its transfers. A change
            // in queue order can move the open job off the current page.
            let show = |job: &Line, result: Option<&Results>| {
                settings(job, result.map(|r| &r.report.stats), &data.workers).map(Details::Settings)
            };
            if let Some(job) = data.jobs.iter().find(|j| j.id == id) {
                return show(job, results.iter().find(|r| r.job == id));
            }
            let (job, result) = client.lookup_until(id, None)?;
            show(&job, result.as_ref())
        }
        1 | 2 => {
            let stream = if view.tab == 1 { Stream::Stdout } else { Stream::Stderr };
            let (_, bytes) = client.ask(&Request::LogTail { job: id.into(), stream })?;
            Ok(Details::Lines(String::from_utf8_lossy(&bytes).lines().map(str::to_owned).collect()))
        }
        _ => {
            let Reply::JobFiles(page) =
                client.ask(&Request::JobFiles { job: id.into(), output: view.tab == 4, skip: view.files })?.0
            else {
                bail!("unexpected answer")
            };
            Ok(page.map(Details::Files).unwrap_or_default())
        }
    }
}

fn settings(job: &Line, stats: Option<&JobStats>, workers: &[Worker]) -> Result<Vec<Field>> {
    let mut rows = vec![("State", job.state.into())];
    if let Some(name) = &job.name {
        rows.push(("Name", name.clone()));
    }
    if let Some(worker) = &job.worker {
        rows.push(("Worker", worker.clone()));
    }
    if let Some(code) = job.exit_code {
        rows.push(("Exit code", code.to_string()));
        if !job.logs.is_empty() {
            rows.push(("Logs", job.logs.to_string()));
        }
    } else if !job.reason.is_empty() {
        rows.push(("Reason", job.reason.to_string()));
    }
    if job.invalidated {
        rows.push(("Warning", job.warning().into()));
    }
    if let Some(time) = job.finished_at.and_then(|t| jiff::Timestamp::from_second(t).ok()) {
        rows.push(("Finished", time.strftime("%Y-%m-%d %H:%M:%S UTC").to_string()));
    }
    if let Some(result) = &job.results {
        rows.push(("Results", format!("{}  {}", result.state, result.text())));
    }
    if let Some(stats) = stats {
        rows.extend(measurements(stats));
    } else {
        for worker in workers.iter().filter(|w| w.online) {
            rows.extend(transfers(worker, Some(&job.id)));
        }
    }
    if let Some(spec) = &job.details {
        rows.push(("Request", spec.request_text()));
    }
    rows.extend(job.detail_rows()?);
    Ok(rows)
}

fn measurements(stats: &JobStats) -> Vec<Field> {
    let mut rows = Vec::new();
    let prep = stats.preparation.as_ref();
    for (label, time) in [
        ("Preparation", prep.map(|p| p.elapsed_ms)),
        ("Execution", stats.execution_ms),
        ("Delivery", stats.delivery_ms),
    ] {
        if let Some(ms) = time {
            let time = match ms {
                0 => "<1 ms".into(),
                1..1000 => format!("{ms} ms"),
                1000..60000 => format!("{:.2}s", ms as f64 / 1000.0),
                _ => format_duration(ms / 1000),
            };
            rows.push((label, time));
        }
    }
    if let Some(p) = prep {
        let mut inputs = size(p.input_bytes);
        if p.input_bytes != p.unique_bytes {
            inputs.push_str(&format!("   ·   {} unique", size(p.unique_bytes)));
        }
        rows.push(("Input size", inputs));
        if p.unique_bytes > 0 {
            let cached = p.unique_bytes.saturating_sub(p.downloaded);
            let percent = 100.0 * cached as f64 / p.unique_bytes as f64;
            rows.push(("Downloaded", size(p.downloaded)));
            rows.push(("Cached", format!("{}   ·   {percent:.1}% of unique input bytes", size(cached))));
        }
    }
    rows
}

/// Worker details include job IDs. The Job tab shows only that job's activity.
fn transfers(worker: &Worker, job: Option<&str>) -> Vec<Field> {
    let mut rows = Vec::new();
    let mut add = |label, id: &str, done: u64, total: u64, rate: Option<u64>| {
        if job.is_some_and(|job| job != id) {
            return;
        }
        let mut text = if job.is_none() { format!("{id}   ") } else { String::new() };
        let progress = size(done);
        let amount = size(total);
        if total == 0 {
            text.push_str("pending");
        } else if done < total && progress == amount {
            text.push_str(&format!("{} remaining of {amount}", size(total - done)));
        } else {
            text.push_str(&format!("{progress} / {amount}"));
        }
        if worker.online
            && done < total
            && let Some(rate) = rate.filter(|&n| n > 0)
        {
            let left = format_duration((total - done).div_ceil(rate));
            text.push_str(&format!("   {}/s   ~{left} left", size(rate)));
        }
        rows.push((label, text));
    };
    for m in &worker.stats.incoming {
        let label = if m.image { "Receiving image" } else { "Receiving inputs" };
        add(label, &m.job, m.received, m.bytes, m.bytes_per_sec);
    }
    for m in &worker.moving {
        let label = if m.paused { "Paused results" } else { "Sending results" };
        add(label, &m.job, m.sent, m.bytes, if m.paused { None } else { m.bytes_per_sec });
    }
    rows
}

fn worker_state(w: &Worker) -> &str {
    if w.online {
        w.online_state()
    } else if w.last_seen_secs.is_some() {
        "offline"
    } else {
        "registered"
    }
}

#[derive(Default)]
struct Ui {
    previous_pages: Vec<usize>,
    view: View,
    selected: Option<Item>,
    charts: HashSet<String>,
    scroll: usize,
    last_offset: usize,
    page_height: usize,
    data: Data,
    history: History,
    error: String,
}

impl Ui {
    fn file_page(&self) -> Option<&FilePage> {
        match &self.data.details {
            Details::Files(page) if self.view == self.data.view => Some(page),
            _ => None,
        }
    }

    fn items(&self) -> Vec<Item> {
        self.data
            .workers
            .iter()
            .map(|w| Item::Worker(w.name.clone()))
            .chain(self.data.jobs.iter().map(|j| Item::Job(j.id.clone())))
            .collect()
    }
    fn refresh(&mut self, data: Data) {
        self.history.record(&data.workers, Instant::now());
        self.data = data;
        let items = self.items();
        if self.selected.as_ref().is_none_or(|it| !items.contains(it)) {
            self.selected = items.first().cloned();
        }
        self.error.clear();
    }
    fn key(&mut self, key: Key, height: usize) {
        let key = match key {
            Key::Left => Key::BackTab,
            Key::Right => Key::Tab,
            key => key,
        };
        let items = self.items();
        let here = items.iter().position(|it| Some(it) == self.selected.as_ref()).unwrap_or_default();
        let page = height.saturating_sub(4).max(1);
        if self.view.opened.is_some() {
            let page = self.page_height.max(1);
            let files = self.file_page();
            match key {
                Key::Back => {
                    self.view.opened = None;
                    self.scroll = 0;
                }
                Key::Tab | Key::BackTab if matches!(self.view.opened, Some(Item::Job(_))) => {
                    let next = if key == Key::BackTab { TABS.len() - 1 } else { 1 };
                    self.view.tab = (self.view.tab + next) % TABS.len();
                    self.view.files = 0;
                    self.scroll = if matches!(self.view.tab, 1 | 2) { usize::MAX } else { 0 };
                }
                Key::PageDown if files.is_some_and(|p| self.view.files + p.entries.len() < p.total) => {
                    self.view.files += FILE_PAGE;
                    self.scroll = 0;
                }
                Key::PageUp if files.is_some() && self.view.files != 0 => {
                    self.view.files = self.view.files.saturating_sub(FILE_PAGE);
                    self.scroll = 0;
                }
                Key::Top => self.scroll = 0,
                Key::Bottom => self.scroll = usize::MAX,
                _ => {
                    let offset = self.scroll.min(self.last_offset);
                    self.scroll = motion(key, offset, page);
                }
            }
            return;
        }
        match key {
            Key::Open => {
                self.view.opened = self.selected.clone();
                self.view.tab = 0;
                self.view.files = 0;
            }
            Key::Expand => {
                if let Some(Item::Worker(name)) = &self.selected
                    && !self.charts.remove(name)
                {
                    self.charts.insert(name.clone());
                }
            }
            Key::ExpandAll => {
                if self.data.workers.iter().all(|w| self.charts.contains(&w.name)) {
                    self.charts.clear();
                } else {
                    self.charts.extend(self.data.workers.iter().map(|w| w.name.clone()));
                }
            }
            Key::Tab if !self.data.jobs.is_empty() => {
                self.selected = self.data.jobs.first().map(|j| Item::Job(j.id.clone()))
            }
            Key::BackTab if !self.data.workers.is_empty() => self.selected = items.first().cloned(),
            Key::Top => {
                self.previous_pages.clear();
                self.view.page = 0;
                self.selected = items.first().cloned();
            }
            Key::Bottom => self.selected = items.last().cloned(),
            Key::PageDown | Key::Down if here + 1 == items.len() && self.data.next > self.view.page => {
                self.previous_pages.push(self.view.page);
                self.view.page = self.data.next;
                self.selected = None;
            }
            Key::PageUp | Key::Up if here == 0 && self.view.page > 0 => {
                self.view.page = self.previous_pages.pop().unwrap_or(0);
            }
            _ => self.selected = items.get(motion(key, here, page).min(items.len().saturating_sub(1))).cloned(),
        }
    }
}

fn motion(key: Key, offset: usize, page: usize) -> usize {
    match key {
        Key::Up => offset.saturating_sub(1),
        Key::Down => offset.saturating_add(1),
        Key::PageUp => offset.saturating_sub(page),
        Key::PageDown => offset.saturating_add(page),
        Key::HalfUp => offset.saturating_sub(page.div_ceil(2)),
        Key::HalfDown => offset.saturating_add(page.div_ceil(2)),
        _ => offset,
    }
}

pub(super) fn run(client: &Client, seconds: u64) -> Result<()> {
    let stopped = crate::cli::install_stop_flag();
    let terminal = FullScreen::open()?;
    let mut reader = Client(client.0.clone());
    let (send, requests) = mpsc::channel();
    let (reply, answers) = mpsc::channel();
    thread::spawn(move || {
        while let Ok(view) = requests.recv() {
            if reply.send(server_data(&mut reader, view)).is_err() {
                break;
            }
        }
    });
    let mut ui = Ui::default();
    let mut last = None::<(Instant, View)>;
    let mut busy = false;
    let mut previous = vec![];
    let mut drawn = None;
    while !stopped.load(Ordering::Relaxed) {
        if let Ok(answer) = answers.try_recv() {
            busy = false;
            drawn = None;
            match answer {
                Ok(data) => ui.refresh(data),
                Err(e) => ui.error = format!("{e:#}"),
            }
        }
        if !busy
            && last
                .as_ref()
                .is_none_or(|(when, view)| *view != ui.view || when.elapsed() >= Duration::from_secs(seconds))
        {
            send.send(ui.view.clone()).context("dashboard reader stopped")?;
            busy = true;
            last = Some((Instant::now(), ui.view.clone()));
        }
        let (width, height) = screen().unwrap_or_default();
        if drawn != Some((width, height)) {
            let lines = ui.draw(width, height);
            if lines != previous {
                terminal.draw(&lines)?;
                previous = lines;
            }
            drawn = Some((width, height));
        }
        let Some(keys) = terminal.keys(100) else { break };
        for key in keys {
            if key == Key::Quit {
                return Ok(());
            }
            if !too_small(width, height) {
                ui.key(key, height);
                drawn = None;
            }
        }
    }
    Ok(())
}

#[test]
fn dashboard_uses_response_offsets_even_when_pages_are_short() {
    let mut ui = Ui::default();
    let page = |next| Data { next, jobs: vec![Line { id: "job".into(), ..Default::default() }], ..Default::default() };
    ui.refresh(page(1));
    ui.key(Key::PageDown, 20);
    assert_eq!(ui.view.page, 1);
    ui.refresh(page(2));
    ui.key(Key::Down, 20);
    assert_eq!(ui.view.page, 2);
    ui.refresh(page(2));
    ui.key(Key::Down, 20);
    assert_eq!(ui.view.page, 2);
    ui.key(Key::PageUp, 20);
    assert_eq!(ui.view.page, 1);
    ui.key(Key::Up, 20);
    assert_eq!(ui.view.page, 0);
}

#[test]
fn dashboard_shows_recovery_until_the_server_accepts_capacity() {
    let mut oak = Worker { name: "oak".into(), online: true, last_seen_secs: Some(0), ..Default::default() };
    oak.stats.state = "draining".into();
    assert_eq!(worker_state(&oak), "draining");
    oak.stats.state = "ready".into();
    assert_eq!(worker_state(&oak), "recovering");
    let capacity = crate::cluster::placement::Capacity::default();
    oak.free = Some(capacity.free());
    oak.capacity = Some(capacity);
    assert_eq!(worker_state(&oak), "ready");
}

#[test]
fn worker_details_scroll_through_every_running_job_and_back() {
    let mut ui = Ui::default();
    let worker = Worker {
        name: "oak".into(),
        last_seen_secs: Some(2),
        open: (0..50).map(|i| format!("job-{i}")).collect(),
        ..Default::default()
    };
    ui.refresh(Data { workers: vec![worker], ..Default::default() });
    ui.key(Key::Open, 30);
    for _ in 0..80 {
        ui.draw(100, 30);
        ui.key(Key::Down, 30);
    }
    assert!(ui.draw(100, 30).iter().any(|s| s.contains("job-49")));
    ui.key(Key::Up, 30);
    assert!(!ui.draw(100, 30).iter().any(|s| s.contains("job-49")));
}

#[test]
fn worker_details_distinguish_scratch_reservations_from_disk_space() {
    for (budget, remaining, expected) in
        [(None, None, "none"), (Some(0), Some(0), "0 GB free of 0 GB"), (Some(9), Some(2), "2 GB free of 9 GB")]
    {
        let capacity = crate::cluster::placement::Capacity { scratch_gb: budget, ..Default::default() };
        let mut free = capacity.free();
        free.left.scratch_gb = remaining;
        let mut worker = Worker {
            name: "oak".into(),
            online: true,
            last_seen_secs: Some(0),
            free: Some(free),
            capacity: Some(capacity),
            ..Default::default()
        };
        worker.stats.load.disk = Some((3_000_000_000, 10_000_000_000));
        let mut ui = Ui::default();
        ui.refresh(Data { workers: vec![worker], ..Default::default() });
        ui.key(Key::Open, 30);
        let rows = ui.draw(100, 30);
        assert!(rows.iter().any(|r| r.contains("Scratch budget") && r.contains(expected)), "{rows:?}");
        assert!(rows.iter().any(|r| r.contains("Local disk") && r.contains("3.0 GB free of 10 GB")), "{rows:?}");
    }
}

#[test]
fn the_inputs_tab_only_covers_submitted_files() {
    let mut ui = Ui::default();
    ui.view.opened = Some(Item::Job("sample".into()));
    ui.view.tab = 3;
    ui.data.view = ui.view.clone();
    let lines = ui.draw(100, 30);
    assert!(lines.iter().any(|line| line.contains("[Local inputs]")));
    assert!(lines.iter().any(|line| line == "No local inputs"));
}
