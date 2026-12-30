//! The input loop owns the terminal. Only the reader waits for the server.
use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    sync::{atomic::Ordering, mpsc},
};

use super::{
    terminal::{FullScreen, Key},
    *,
};
use crate::{
    cluster::metrics::{Load, Times},
    output::{plain, screen},
};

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
    storage: String,
    workers: Vec<Worker>,
    jobs: Vec<Line>,
    details: Vec<String>,
    view: View,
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
    let storage = format!("Server {}   Shared {volume}   Default {}", space((free, total)), short(&image));
    let mut lines = Vec::new();
    for job in jobs {
        let found = results.iter().find(|r| r.job == job.id).cloned();
        lines.push(client.describe(job, found, &workers, &names, &mut pending, &mut history));
    }
    let mut details = Vec::new();
    if let Some(Item::Job(id)) = &view.opened {
        details = job_view(client, id, &view).unwrap_or_else(|error| vec![format!("{error:#}")]);
    }
    Ok(Data { next: usize::try_from(seen)?, storage, workers, jobs: lines, details, view })
}

fn short(id: &str) -> String {
    id.trim_start_matches("sha256:").chars().take(12).collect()
}

const TABS: [&str; 5] = ["Job", "stdout", "stderr", "Local inputs", "Results"];
fn job_view(client: &mut Client, id: &str, view: &View) -> Result<Vec<String>> {
    let mut rows = vec![];
    match view.tab {
        0 => {
            let job = client.status_line(id, None)?;
            rows.push(summary(&job));
            if job.invalidated {
                rows.push(job.warning().into());
            }
            rows.extend(job.detail_rows()?);
            if let Some(result) = job.results {
                rows.push(format!("Results   {} {}", result.state, result.text()));
            }
        }
        1 | 2 => {
            let stream = if view.tab == 1 { Stream::Stdout } else { Stream::Stderr };
            let (_, bytes) = client.ask(&Request::LogTail { job: id.into(), stream })?;
            rows.extend(String::from_utf8_lossy(&bytes).lines().map(plain));
        }
        _ => {
            let Reply::Ids(names) =
                client.ask(&Request::JobFiles { job: id.into(), output: view.tab == 4, skip: view.files })?.0
            else {
                bail!("unexpected answer")
            };
            rows = names;
        }
    }
    Ok(rows)
}

fn summary(job: &Line) -> String {
    let title = job.name.as_deref().or_else(|| job.details.as_ref().map(|s| s.script.as_str())).unwrap_or("");
    format!("{:<22} {:<12} {:<12} {}  {}", job.id, job.state, job.worker.as_deref().unwrap_or("-"), job.reason, title)
}

fn worker(w: &Worker) -> String {
    let mut text = format!("{}  ", w.name);
    if !w.online {
        return match w.last_seen_secs {
            Some(age) => format!("{text}offline   last seen {age}s ago"),
            None => format!("{text}registered   no report since server startup"),
        };
    }
    text.push_str(w.online_state());
    if let (Some(cap), Some(free)) = (&w.capacity, &w.free) {
        text += &format!(
            "   free {}/{} CPU   {}/{} GB RAM   {}/{} GPU   {}",
            free.left.cpus,
            cap.cpus,
            free.left.ram_gb,
            cap.ram_gb,
            free.left.devices.len(),
            cap.devices.len(),
            if cap.enforced { "enforced" } else { "accounting only" }
        );
    }
    if let Some(job) = &w.reserved_for {
        text += &format!("   reserving for {job}");
    }
    text
}

type History = BTreeMap<String, VecDeque<(Instant, Load)>>;

fn record(history: &mut History, workers: &[Worker], now: Instant) {
    for w in workers {
        let samples = history.entry(w.name.clone()).or_default();
        samples.retain(|(t, _)| now.duration_since(*t) < Duration::from_secs(600));
        if w.online {
            samples.push_back((now, w.stats.load.clone()));
        }
    }
}

fn plot(samples: &VecDeque<(Instant, Load)>, now: Instant, width: usize, read: impl Fn(&Load) -> Option<u8>) -> String {
    let mut cells = vec![' '; width];
    for (time, load) in samples {
        let age = now.duration_since(*time).as_millis();
        let offset = usize::try_from(age * width as u128 / 600_000).unwrap_or(width);
        if let Some(cell) = cells.iter_mut().rev().nth(offset)
            && let Some(percent) = read(load)
        {
            *cell = "▁▂▃▄▅▆▇█".chars().nth(usize::from(percent) * 7 / 100).unwrap_or('█');
        }
    }
    cells.into_iter().collect()
}

fn charts(w: &Worker, history: &History, now: Instant, width: usize) -> Vec<String> {
    let mut rows = vec![];
    let Some(samples) = history.get(&w.name) else { return rows };
    let width = width.saturating_sub(21).min(100);
    let mut chart = |label: &str, read: &dyn Fn(&Load) -> Option<u8>| {
        let percent = read(&w.stats.load).filter(|_| w.online).map_or_else(|| "  - ".into(), |p| format!("{p:>3}%"));
        rows.push(format!("    {label:<7} {percent} │{}│", plot(samples, now, width, read)));
    };
    chart("CPU", &|l| l.cpu);
    chart("RAM", &|l| l.ram);
    if let Some(cap) = &w.capacity {
        for id in cap.devices.keys() {
            chart(&format!("GPU {id}"), &|l| l.gpu.get(id).copied());
        }
    }
    rows
}

fn times(t: &Times) -> String {
    match t.total_ms.checked_div(t.count) {
        Some(ms) => format!("{} builds, mean {ms} ms", t.count),
        None => "no builds".into(),
    }
}

fn worker_detail(w: &Worker, history: &History, now: Instant, width: usize) -> Vec<String> {
    let mut rows = vec![worker(w)];
    let Some(age) = w.last_seen_secs else { return rows };
    rows.push(format!("Last contact {age}s ago. Charts cover ten minutes."));
    rows.extend(charts(w, history, now, width));
    if let Some(cap) = &w.capacity {
        let scratch = match (cap.scratch_gb, w.free.as_ref().and_then(|f| f.left.scratch_gb)) {
            (Some(total), Some(left)) => format!("{left} GB free of {total} GB"),
            (Some(total), None) => format!("{total} GB"),
            _ => "none".into(),
        };
        rows.push(format!("Scratch budget   {scratch}"));
        rows.push(format!("Tags   {}", cap.display_tags()));
        for (index, device) in &cap.devices {
            rows.push(format!("GPU {index}   {}   {} MiB", device.model, device.memory_mib));
        }
    }
    if let Some(disk) = w.stats.load.disk {
        rows.push(format!("Local disk   {}", space(disk)));
    }
    let b = &w.stats.builds;
    rows.push(format!("Job images since start   {} local   {} fetched", b.local_images, b.fetched_images));
    rows.push(format!("Incremental builds   fresh {}   reused {}", times(&b.fresh), times(&b.reused)));
    for job in &w.open {
        rows.push(format!("Running   {job}"));
    }
    for m in &w.stats.incoming {
        rows.push(format!(
            "Receiving {}   {}   {} / {}",
            if m.image { "image" } else { "inputs" },
            m.job,
            size(m.received),
            size(m.bytes)
        ));
    }
    for m in &w.moving {
        rows.push(format!(
            "{} results   {}   {} / {}",
            if m.paused { "Paused" } else { "Sending" },
            m.job,
            size(m.sent),
            size(m.bytes)
        ));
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
    data: Data,
    history: History,
    error: String,
}

impl Ui {
    fn items(&self) -> Vec<Item> {
        self.data
            .workers
            .iter()
            .map(|w| Item::Worker(w.name.clone()))
            .chain(self.data.jobs.iter().map(|j| Item::Job(j.id.clone())))
            .collect()
    }
    fn refresh(&mut self, data: Data) {
        record(&mut self.history, &data.workers, Instant::now());
        self.data = data;
        let items = self.items();
        if self.selected.as_ref().is_none_or(|it| !items.contains(it)) {
            self.selected = items.first().cloned();
        }
        self.error.clear();
    }
    fn key(&mut self, key: Key, height: usize) {
        let items = self.items();
        let here = items.iter().position(|it| Some(it) == self.selected.as_ref()).unwrap_or_default();
        let page = height.saturating_sub(4).max(1);
        if self.view.opened.is_some() {
            match key {
                Key::Back | Key::Left => {
                    self.view.opened = None;
                    self.scroll = 0;
                }
                Key::Tab | Key::BackTab | Key::Right => {
                    let next = if key == Key::BackTab { TABS.len() - 1 } else { 1 };
                    self.view.tab = (self.view.tab + next) % TABS.len();
                    self.view.files = 0;
                    self.scroll = if matches!(self.view.tab, 1 | 2) { usize::MAX } else { 0 };
                }
                Key::PageDown if self.view.tab >= 3 && self.data.details.len() == 100 => {
                    self.view.files += 100;
                    self.scroll = 0;
                }
                Key::PageUp if self.view.tab >= 3 && self.view.files != 0 => {
                    self.view.files = self.view.files.saturating_sub(100);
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
            Key::Open | Key::Right => {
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
                if self.charts.is_empty() {
                    self.charts.extend(self.data.workers.iter().map(|w| w.name.clone()));
                } else {
                    self.charts.clear()
                }
            }
            Key::Tab if !self.data.jobs.is_empty() => {
                self.selected = self.data.jobs.first().map(|j| Item::Job(j.id.clone()))
            }
            Key::BackTab | Key::Top => {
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

    fn draw(&mut self, width: usize, height: usize) -> Vec<String> {
        let now = Instant::now();
        let mut out = vec![
            format!(
                "PODLY   {}   jobs from {}   read only",
                crate::output::counted(self.data.workers.len(), "worker"),
                self.view.page + 1
            ),
            self.data.storage.clone(),
        ];
        let mut body = vec![];
        let mut focus = None;
        let help = match &self.view.opened {
            Some(Item::Worker(name)) => {
                if let Some(w) = self.data.workers.iter().find(|w| &w.name == name) {
                    body = worker_detail(w, &self.history, now, width);
                }
                "Esc list"
            }
            Some(Item::Job(id)) => {
                out.push(format!(
                    "{id}    {}",
                    TABS.iter()
                        .enumerate()
                        .map(|(i, s)| if i == self.view.tab { format!("[{s}]") } else { s.to_string() })
                        .collect::<Vec<_>>()
                        .join("   ")
                ));
                if self.view == self.data.view {
                    body = self.data.details.clone();
                    if body.is_empty() {
                        let message = match self.view.tab {
                            3 | 4 if self.view.files > 0 => "No more files",
                            3 => "No local inputs",
                            _ => "No data yet",
                        };
                        body.push(message.into());
                    }
                }
                "Tab next view    ↑↓ scroll    PgUp/PgDn page    Esc list"
            }
            None => {
                body.push("WORKERS     Charts span ten minutes. A gap means no reading.".into());
                for w in &self.data.workers {
                    let marker = if self.selected == Some(Item::Worker(w.name.clone())) {
                        focus = Some(body.len());
                        "→"
                    } else {
                        " "
                    };
                    body.push(format!("{marker} {}", worker(w)));
                    if self.charts.contains(&w.name) {
                        body.extend(charts(w, &self.history, now, width));
                    }
                }
                body.push(format!("  {:<22} {:<12} {:<12} DETAILS", "JOB", "STATE", "REGISTRATION"));
                for job in &self.data.jobs {
                    let marker = if self.selected == Some(Item::Job(job.id.clone())) {
                        focus = Some(body.len());
                        "→"
                    } else {
                        " "
                    };
                    body.push(format!("{marker} {}", summary(job)));
                }
                "↑↓ select    Enter details    Space charts    e all charts    Tab jobs"
            }
        };
        let room = height.saturating_sub(out.len() + 1);
        self.last_offset = body.len().saturating_sub(room);
        let from = focus.map_or(self.scroll, |i| i.saturating_sub(room / 2)).min(self.last_offset);
        out.extend(body.into_iter().skip(from).take(room));
        out.resize(height.saturating_sub(1), String::new());
        out.push(if self.error.is_empty() {
            format!("q quit    {help}")
        } else {
            format!("q quit    Disconnected   {}", self.error)
        });
        let color = std::env::var_os("NO_COLOR").is_none();
        out.into_iter()
            .enumerate()
            .map(|(n, line)| {
                let text: String = plain(line).chars().take(width).collect();
                if !color {
                    text
                } else if text.starts_with('→') {
                    format!("\x1b[7m{text}\x1b[0m")
                } else if n == 0 || n + 1 == height {
                    format!("\x1b[1;36m{text}\x1b[0m")
                } else {
                    text
                }
            })
            .collect()
    }
}

fn motion(key: Key, offset: usize, page: usize) -> usize {
    match key {
        Key::Up => offset.saturating_sub(1),
        Key::Down => offset.saturating_add(1),
        Key::PageUp => offset.saturating_sub(page),
        Key::PageDown => offset.saturating_add(page),
        Key::HalfUp => offset.saturating_sub(page / 2),
        Key::HalfDown => offset.saturating_add(page / 2),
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
    while !stopped.load(Ordering::Relaxed) {
        if let Ok(answer) = answers.try_recv() {
            busy = false;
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
        let (width, height) = screen().unwrap_or((80, 24));
        let lines = ui.draw(width, height);
        if lines != previous {
            terminal.draw(&lines)?;
            previous = lines;
        }
        let Some(keys) = terminal.keys(100) else { break };
        for key in keys {
            if key == Key::Quit {
                return Ok(());
            }
            ui.key(key, height);
        }
    }
    Ok(())
}

#[test]
fn charts_share_one_time_axis_and_gaps_are_not_idle() {
    let t = Instant::now();
    let old = t.checked_sub(Duration::from_secs(100)).unwrap();
    let data = VecDeque::from([
        (old, Load { cpu: Some(100), ..Default::default() }),
        (t, Load { ram: Some(0), ..Default::default() }),
    ]);
    assert_eq!(plot(&data, t, 6, |l| l.cpu), "    █ ");
    assert_eq!(plot(&data, t, 6, |l| l.ram), "     ▁");
}

#[test]
fn dashboard_uses_response_offsets_even_when_pages_are_short() {
    let mut ui = Ui::default();
    assert!(ui.draw(20, 8).last().unwrap().contains("q quit"));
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
    assert!(worker(&oak).contains("draining"));
    oak.stats.state = "ready".into();
    assert!(worker(&oak).contains("recovering"));
    let capacity = crate::cluster::placement::Capacity::default();
    oak.free = Some(capacity.free());
    oak.capacity = Some(capacity);
    assert!(worker(&oak).contains("ready"));
}

#[test]
fn worker_details_scroll_through_every_running_job_and_back() {
    let mut ui = Ui::default();
    let worker = Worker {
        name: "oak".into(),
        last_seen_secs: Some(2),
        open: (0..10).map(|i| format!("job-{i}")).collect(),
        ..Default::default()
    };
    ui.refresh(Data { workers: vec![worker], ..Default::default() });
    ui.key(Key::Open, 7);
    for _ in 0..30 {
        ui.draw(80, 7);
        ui.key(Key::Down, 7);
    }
    assert!(ui.draw(80, 7).iter().any(|s| s.contains("job-9")));
    ui.key(Key::Up, 7);
    assert!(!ui.draw(80, 7).iter().any(|s| s.contains("job-9")));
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
        let rows = worker_detail(&worker, &History::new(), Instant::now(), 80);
        assert!(rows.iter().any(|r| r.starts_with("Scratch budget") && r.ends_with(expected)), "{rows:?}");
        assert!(rows.iter().any(|r| r.starts_with("Local disk")), "{rows:?}");
    }
}

#[test]
fn the_inputs_tab_only_covers_submitted_files() {
    let mut ui = Ui::default();
    ui.view.opened = Some(Item::Job("sample".into()));
    ui.view.tab = 3;
    ui.data.view = ui.view.clone();
    let lines = ui.draw(80, 10);
    assert!(lines.iter().any(|line| line.contains("[Local inputs]")));
    assert!(lines.iter().any(|line| line == "No local inputs"));
}
