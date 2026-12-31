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
    cluster::serve::{FILE_PAGE, FileKind, FilePage},
    output::{format_duration, plain, screen},
};

mod charts;
mod text;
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
    Log(String),
    Files(FilePage),
    Error(String),
}

fn space((free, total): (u64, u64)) -> String {
    let used = total.saturating_sub(free);
    let (mut scale, mut unit) = (1.0, "B");
    for next in ["KB", "MB", "GB", "TB", "PB", "EB"] {
        if (total as f64) < 999.5 * scale {
            break;
        }
        scale *= 1000.0;
        unit = next;
    }
    let amount = |bytes: u64| {
        let n = bytes as f64 / scale;
        if bytes > 0 && n < 0.1 {
            return size(bytes);
        }
        let digits = usize::from(scale > 1.0 && n > 0.0 && n < 9.95);
        format!("{n:.digits$}")
    };
    format!("{} / {} {unit} used", amount(used), amount(total))
}

fn server_data(client: &mut Client, view: View) -> Result<Data> {
    let Reply::Storage { free, total, image, shared } = client.ask(&Request::Storage)?.0 else {
        bail!("unexpected server response to storage query")
    };
    let Reply::List { jobs, results, workers, names, mut pending, mut history, seen, .. } =
        client.ask(&Request::Page { skip: view.page })?.0
    else {
        bail!("unexpected server response to dashboard page request")
    };
    let volume = if shared.is_some() {
        workers
            .iter()
            .filter(|w| w.online && w.stats.state == "ready")
            .find_map(|w| w.stats.load.shared)
            .map(space)
            .unwrap_or_else(|| "no sample".into())
    } else {
        "disabled".into()
    };
    let storage = Some(Storage { server: space((free, total)), shared: volume, image: short(&image) });
    let mut lines = Vec::new();
    for job in jobs {
        let found = results.iter().find(|r| r.job == job.id).cloned();
        lines.push(client.describe(job, found, &workers, &names, &mut pending, &mut history));
    }
    let mut data = Data { next: usize::try_from(seen)?, storage, workers, jobs: lines, details: Details::None, view };
    if let Some(Item::Job(id)) = &data.view.opened {
        data.details = job_view(client, id, &data).unwrap_or_else(|error| Details::Error(format!("{error:#}")));
    }
    Ok(data)
}

fn short(id: &str) -> String {
    id.trim_start_matches("sha256:").chars().take(12).collect()
}

const TABS: [&str; 5] = ["Job", "stdout", "stderr", "Local inputs", "Results"];
fn job_view(client: &mut Client, id: &str, data: &Data) -> Result<Details> {
    let view = &data.view;
    match view.tab {
        0 => {
            // Use the same snapshot for the job and its transfers. A change
            // in queue order can move the open job off the current page.
            let show = |job: &Line| settings(job, &data.workers).map(Details::Settings);
            if let Some(job) = data.jobs.iter().find(|j| j.id == id) {
                return show(job);
            }
            show(&client.lookup(id)?)
        }
        1 | 2 => {
            let stream = if view.tab == 1 { Stream::Stdout } else { Stream::Stderr };
            let (_, bytes) = client.ask(&Request::LogTail { job: id.into(), stream })?;
            Ok(Details::Log(String::from_utf8_lossy(&bytes).into_owned()))
        }
        _ => {
            let Reply::JobFiles(page) =
                client.ask(&Request::JobFiles { job: id.into(), output: view.tab == 4, skip: view.files })?.0
            else {
                bail!("unexpected server response to file listing request")
            };
            Ok(page.map(Details::Files).unwrap_or_default())
        }
    }
}

fn settings(job: &Line, workers: &[Worker]) -> Result<Vec<Field>> {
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
    if let Some(stats) = &job.stats {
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

fn measurements(stats: &inspect::StatsLine) -> Vec<Field> {
    let mut rows = stats.timings();
    if let Some(p) = &stats.inputs {
        let mut inputs = size(p.bytes);
        if p.bytes != p.unique_bytes {
            inputs.push_str(&format!("   ·   {} unique", size(p.unique_bytes)));
        }
        rows.push(("Input size", inputs));
        if p.unique_bytes > 0 {
            let percent = 100.0 * p.cached_bytes as f64 / p.unique_bytes as f64;
            rows.push(("Downloaded", size(p.downloaded_bytes)));
            rows.push(("Cached", format!("{}   ·   {percent:.1}% of unique input bytes", size(p.cached_bytes))));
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
        text.push_str(&inspect::transfer(done, total, if worker.online { rate } else { None }));
        rows.push((label, text));
    };
    for m in &worker.stats.incoming {
        add(m.label(), &m.job, m.received, m.bytes, m.bytes_per_sec);
    }
    for m in &worker.moving {
        let label = if m.paused { "Paused results" } else { "Sending results" };
        add(label, &m.job, m.sent, m.bytes, if m.paused { None } else { m.bytes_per_sec });
    }
    rows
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
        if data.view.page != self.view.page {
            return;
        }
        self.history.record(&data.workers, Instant::now());
        // The workers repeat on every page. Keep moving through the jobs.
        if self.selected.is_none() && data.view.page != self.data.view.page {
            let job = if data.view.page > self.data.view.page { data.jobs.first() } else { data.jobs.last() };
            self.selected = job.map(|j| Item::Job(j.id.clone()));
        }
        self.data = data;
        let items = self.items();
        if self.selected.as_ref().is_none_or(|it| !items.contains(it)) {
            self.selected = items.first().cloned();
        }
        self.error.clear();
    }
    fn key(&mut self, key: Key, height: usize) {
        if self.view.page != self.data.view.page && key != Key::Top {
            return;
        }
        let key = match key {
            Key::Left => Key::BackTab,
            Key::Right => Key::Tab,
            key => key,
        };
        let items = self.items();
        let here = items.iter().position(|it| Some(it) == self.selected.as_ref()).unwrap_or_default();
        if self.view.opened.is_some() {
            let page = self.page_height.max(1);
            let files = self.file_page();
            let offset = self.scroll.min(self.last_offset);
            let step = match key {
                Key::HalfDown if offset == self.last_offset => Key::PageDown,
                Key::HalfUp if offset == 0 => Key::PageUp,
                _ => key,
            };
            match step {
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
                    self.scroll = if key == Key::HalfUp { usize::MAX } else { 0 };
                }
                Key::Top => self.scroll = 0,
                Key::Bottom => self.scroll = usize::MAX,
                _ => self.scroll = motion(key, offset, page),
            }
            return;
        }
        let job = matches!(self.selected, Some(Item::Job(_)));
        let first = if job && self.view.page > 0 { self.data.workers.len() } else { 0 };
        let page = if job { self.page_height } else { height.saturating_sub(4) }.max(1);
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
            Key::PageDown | Key::HalfDown | Key::Down if here + 1 == items.len() && self.data.next > self.view.page => {
                self.previous_pages.push(self.view.page);
                self.view.page = self.data.next;
                self.selected = None;
            }
            Key::PageUp | Key::HalfUp | Key::Up if here == first && self.view.page > 0 => {
                self.view.page = self.previous_pages.pop().unwrap_or(0);
                self.selected = None;
            }
            _ => {
                self.selected =
                    items.get(motion(key, here, page).max(first).min(items.len().saturating_sub(1))).cloned()
            }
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
    let page = |start, next| Data {
        view: View { page: start, ..Default::default() },
        next,
        workers: vec![Worker { name: "oak".into(), ..Default::default() }],
        jobs: vec![Line { id: format!("job-{start}"), ..Default::default() }],
        ..Default::default()
    };
    for (down, up) in [(Key::Down, Key::Up), (Key::HalfDown, Key::HalfUp), (Key::PageDown, Key::PageUp)] {
        let mut ui = Ui::default();
        ui.refresh(page(0, 1));
        ui.key(Key::Tab, 30);
        ui.key(down, 30);
        assert_eq!(ui.view.page, 1);
        // A late reply from the previous page must not reset the selection.
        ui.refresh(page(0, 1));
        ui.refresh(page(1, 2));
        assert_eq!(ui.selected, Some(Item::Job("job-1".into())));
        ui.key(down, 30);
        ui.refresh(page(2, 2));
        ui.key(down, 30);
        assert_eq!(ui.view.page, 2);
        ui.key(up, 30);
        assert_eq!(ui.view.page, 1);
        ui.refresh(page(1, 2));
        ui.key(up, 30);
        assert_eq!(ui.view.page, 0);
    }
}

#[test]
fn jobs_move_by_visible_rows_and_keep_focus_across_server_pages() {
    let page = |start| Data {
        view: View { page: start, ..Default::default() },
        next: 50,
        workers: vec![Worker { name: "oak".into(), ..Default::default() }],
        jobs: (start..start + 50).map(|i| Line { id: format!("job-{i}"), ..Default::default() }).collect(),
        ..Default::default()
    };
    let mut ui = Ui::default();
    ui.refresh(page(0));
    ui.key(Key::Tab, 30);
    let rows = ui.draw(100, 30);
    let visible = rows.iter().filter(|line| line.contains("job-")).count();
    assert!(visible > 1);
    ui.key(Key::HalfDown, 30);
    assert_eq!(ui.selected, Some(Item::Job(format!("job-{}", visible.div_ceil(2)))));
    ui.key(Key::HalfUp, 30);
    assert_eq!(ui.selected, Some(Item::Job("job-0".into())));
    ui.key(Key::PageDown, 30);
    assert_eq!(ui.selected, Some(Item::Job(format!("job-{visible}"))));
    ui.key(Key::Bottom, 30);
    ui.key(Key::HalfDown, 30);
    ui.refresh(page(50));
    assert_eq!(ui.selected, Some(Item::Job("job-50".into())));
    ui.key(Key::HalfUp, 30);
    ui.refresh(page(0));
    assert_eq!(ui.selected, Some(Item::Job("job-49".into())));
}

#[test]
fn dashboard_shows_recovery_until_the_server_accepts_capacity() {
    let mut oak = Worker { name: "oak".into(), online: true, last_seen_secs: Some(0), ..Default::default() };
    oak.stats.state = "draining".into();
    assert_eq!(oak.display_state("ready"), "draining");
    oak.stats.state = "ready".into();
    assert_eq!(oak.display_state("ready"), "recovering");
    let capacity = crate::cluster::placement::Capacity::default();
    oak.free = Some(capacity.free());
    oak.capacity = Some(capacity);
    assert_eq!(oak.display_state("ready"), "ready");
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
        assert!(rows.iter().any(|r| r.contains("Local disk") && r.contains("7.0 / 10 GB used")), "{rows:?}");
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
