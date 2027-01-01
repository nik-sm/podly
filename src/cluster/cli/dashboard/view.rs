//! Layout for the read-only dashboard. Only styles generated locally reach the terminal.
use clap::builder::styling::AnsiColor;
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use super::{
    charts::{Grid, Metric, meter},
    text::wrap,
    *,
};
use crate::{
    cluster::metrics::Times,
    output::{color_enabled, heading, hint, ink, state},
};

pub(super) fn paint(color: AnsiColor, text: &str) -> String {
    if text.is_empty() {
        return String::new();
    }
    let style = ink(stdout(), color);
    format!("{style}{text}{style:#}")
}

pub(super) fn dim(text: &str) -> String {
    paint(AnsiColor::BrightBlack, text)
}

/// Measure and highlight a row without counting its colors as columns.
fn unstyled(line: &str) -> String {
    let mut chars = line.chars();
    let mut out = String::with_capacity(line.len());
    while let Some(c) = chars.next() {
        if c == '\x1b' {
            chars.by_ref().find(|&c| c == 'm');
        } else {
            out.push(c);
        }
    }
    out
}

fn fit(line: &str, width: usize) -> String {
    if width == 0 {
        return String::new();
    }
    let text = unstyled(line);
    if text.width() <= width {
        return line.into();
    }
    let mut used = 1;
    let fits = |c: &char| {
        used += c.width().unwrap_or(0);
        used <= width
    };
    text.chars().take_while(fits).chain(['…']).collect()
}

fn pad(line: &str, width: usize) -> String {
    let line = fit(line, width);
    let missing = width.saturating_sub(unstyled(&line).width());
    line + &" ".repeat(missing)
}

fn framed(title: &str, rows: Vec<String>, width: usize, active: bool) -> Vec<String> {
    let edge = |s: &str| paint(if active { AnsiColor::Cyan } else { AnsiColor::BrightBlack }, s);
    let title = fit(title, width.saturating_sub(5));
    let rule = "─".repeat(width.saturating_sub(5 + title.width()));
    let mut out = vec![format!("{} {} {}", edge("╭─"), paint(AnsiColor::Cyan, &title), edge(&format!("{rule}╮")))];
    let side = edge("│");
    for line in rows {
        out.push(format!("{side} {} {side}", pad(&line, width.saturating_sub(4))));
    }
    out.push(edge(&format!("╰{}╯", "─".repeat(width.saturating_sub(2)))));
    out
}

/// Fill every row so shrinking the terminal clears the previous screen.
fn resize_notice(width: usize, height: usize) -> Vec<String> {
    let (w, h) = MINIMUM;
    if (width, height) == (0, 0) {
        return vec![format!("Terminal size unknown. Minimum {w}x{h}   q quit")];
    }
    let mut lines = vec![format!("{w}x{h} minimum"), format!("{width}x{height} current")];
    if height >= 5 {
        lines.insert(0, heading("Terminal too small"));
        if width >= 32 {
            lines.push("Zoom out or enlarge the window.".into());
        }
    }
    let mut out = vec![String::new(); height.saturating_sub(lines.len()) / 2];
    for line in lines {
        let margin = width.saturating_sub(unstyled(&line).width()) / 2;
        out.push(" ".repeat(margin) + &fit(&line, width));
    }
    if height >= 3 {
        out.resize(height - 1, String::new());
        out.push(paint(AnsiColor::Cyan, &fit("q quit", width)));
    }
    out.truncate(height);
    out
}

fn header(data: &Data, opened: Option<&Item>, width: usize) -> String {
    let path = match opened {
        None => format!("{}  {}", heading("Podly"), dim("read only")),
        Some(Item::Worker(name) | Item::Job(name)) => format!("{}{}", dim("Podly › "), heading(plain(name))),
    };
    let online = data.workers.iter().filter(|w| w.online).count();
    let workers = counted(data.workers.len(), "worker");
    let workers = if online == data.workers.len() { workers } else { format!("{online}/{workers}") };
    let mut counts = vec![format!("{workers} online")];
    if data.view.page > 0 || data.next > 0 {
        counts.push("this page".into());
    }
    for state in ["running", "queued", "waiting", "blocked"] {
        let n = data.jobs.iter().filter(|j| j.state == state).count();
        if n > 0 || matches!(state, "running" | "queued") {
            counts.push(format!("{n} {state}"));
        }
    }
    let left = unstyled(&path).width();
    for gap in ["  ·  ", " · "] {
        let summary = counts.join(gap);
        if left + summary.width() + 2 <= width {
            return format!("{}  {summary}", pad(&path, width - summary.width() - 2));
        }
    }
    path
}

fn storage(info: &Storage, width: usize) -> String {
    let pair = |label, value: &str| format!("{} {}", paint(AnsiColor::Cyan, label), plain(value));
    let parts =
        [pair("Server disk", &info.server), pair("Shared volume", &info.shared), pair("Default image", &info.image)];
    let row = parts.join("   ");
    if unstyled(&row).width() <= width { row } else { parts.join(" ") }
}

fn highlighted(text: &str, width: usize) -> String {
    let row = format!("› {}", pad(&unstyled(text), width));
    let style = ink(stdout(), AnsiColor::Cyan);
    if style.is_plain() {
        return row;
    }
    let style = clap::builder::styling::Style::new().invert();
    format!("{style}{row}{style:#}")
}

const MARGIN: usize = 6; // frame, padding and selection marker
const EDGES: usize = 3; // two rules and a column header

struct Table {
    header: String,
    rows: Vec<String>,
}

fn widths<const N: usize>(headers: [&str; N], rows: &[[String; N]]) -> [usize; N] {
    let mut widths = headers.map(str::len);
    for row in rows {
        for (width, cell) in widths.iter_mut().zip(row) {
            *width = (*width).max(unstyled(cell).width());
        }
    }
    widths
}

fn table<const N: usize>(headers: [&str; N], rows: Vec<[String; N]>, widths: [usize; N]) -> Table {
    let line = |row: [String; N]| {
        row.into_iter().zip(widths).filter(|(_, w)| *w > 0).map(|(s, w)| pad(&s, w)).collect::<Vec<_>>().join("  ")
    };
    Table { header: heading(line(headers.map(String::from))), rows: rows.into_iter().map(line).collect() }
}

/// A list always keeps its header and the selected row in view, even when
/// other workers have expanded charts. Count jobs from the server's offset.
fn list(
    title: &str,
    table: Table,
    details: Vec<Vec<String>>,
    selected: Option<usize>,
    offset: usize,
    width: usize,
    room: usize,
) -> Vec<String> {
    // Drop whole items from the farther end until the list fits. Never
    // separate a chart from the worker whose measurements it shows.
    let count = table.rows.len();
    let focus = selected.unwrap_or(0);
    let mut used = count + details.iter().map(Vec::len).sum::<usize>();
    let (mut first, mut end) = (0, count);
    while used > room && first + 1 < end {
        let removed = if focus - first >= end - focus {
            first += 1;
            first - 1
        } else {
            end -= 1;
            end
        };
        used -= 1 + details.get(removed).map_or(0, Vec::len);
    }
    let place = if offset > 0 {
        format!("  {}–{}", offset + first + 1, offset + end)
    } else if first > 0 || end < count {
        format!("  {}–{end} of {count}", first + 1)
    } else {
        String::new()
    };
    let mut body = vec![format!("  {}", table.header)];
    for (i, row) in table.rows.into_iter().enumerate().take(end).skip(first) {
        body.push(if selected == Some(i) { highlighted(&row, width - MARGIN) } else { format!("  {row}") });
        if let Some(below) = details.get(i) {
            body.extend(below.iter().map(|line| format!("  {line}")));
        }
    }
    framed(&format!("{title}{place}"), body, width, selected.is_some())
}

fn capacity(w: &Worker, show_gpus: bool) -> (String, &'static str) {
    let (Some(c), Some(f)) = (&w.capacity, &w.free) else { return ("-".into(), "-") };
    let free = &f.left;
    let mut text = format!("{}/{} CPU  {}/{} GB", free.cpus, c.cpus, free.ram_gb, c.ram_gb);
    if show_gpus {
        text.push_str(&format!("  {}/{} GPU", free.devices.len(), c.devices.len()));
    }
    (text, if c.enforced { "enforced" } else { "accounting only" })
}

const USAGE: &str = "Usage includes all processes";
const LIMITS: &str = " · ┊ = Podly limits";
const GAPS: &str = "Gaps = no sample";

fn has_offer(w: &Worker) -> bool {
    Metric::Cpu.offer(w).is_some() || Metric::Ram.offer(w).is_some()
}

fn worker_table(workers: &[Worker], width: usize) -> Table {
    const HEADERS: [&str; 9] =
        ["WORKER", "STATE", "HOST CPU", "HOST RAM", "GPU AVG", "PODLY FREE / OFFERED", "LIMITS", "JOBS", "SEEN"];
    let gpu = workers.iter().any(|w| w.capacity.as_ref().is_some_and(|c| !c.devices.is_empty()));
    let mut rows: Vec<_> = workers
        .iter()
        .map(|w| {
            let (free, limits) = if w.online { capacity(w, gpu) } else { ("-".into(), "-") };
            let seen = w.last_seen_secs.map_or_else(|| "-".into(), |s| format!("{} ago", format_duration(s)));
            [
                plain(&w.name),
                state(stdout(), &plain(w.display_state("ready"))),
                String::new(),
                String::new(),
                String::new(),
                free,
                limits.into(),
                w.open.len().to_string(),
                seen,
            ]
        })
        .collect();
    let [name, status, _, _, _, free, limits, jobs, seen] = widths(HEADERS, &rows);
    let meters = if gpu { 3 } else { 2 };
    // Allow five cells for each percentage. Free up space for at least
    // four cells of bar by moving the rightmost columns to worker details.
    let name = name.min(width / 6);
    let mut extra = [free, limits, jobs, seen];
    let mut needed = name + 2 + status + meters * 7 + extra.iter().map(|w| w + 2).sum::<usize>();
    for column in extra.iter_mut().rev() {
        if needed + meters * 4 <= width {
            break;
        }
        needed -= *column + 2;
        *column = 0;
    }
    let bar = (width.saturating_sub(needed) / meters).min(20);
    let [free, limits, jobs, seen] = extra;
    let gauge = bar + 5;
    let sizes = [name, status, gauge, gauge, if gpu { gauge } else { 0 }, free, limits, jobs, seen];
    for (w, [_, _, cpu, ram, gpu, ..]) in workers.iter().zip(&mut rows) {
        let load = &w.stats.load;
        *cpu = meter(load.cpu.filter(|_| w.online), bar, Metric::Cpu.offer(w));
        *ram = meter(load.ram.filter(|_| w.online), bar, Metric::Ram.offer(w));
        let values = &load.gpu;
        let mean = values.values().map(|&v| usize::from(v)).sum::<usize>().checked_div(values.len());
        *gpu = meter(mean.and_then(|v| u8::try_from(v).ok()).filter(|_| w.online), bar, None);
    }
    table(HEADERS, rows, sizes)
}

fn job_table(jobs: &[Line], width: usize) -> Table {
    const HEADERS: [&str; 6] = ["JOB", "NAME", "STATE", "WORKER", "EXIT", "DETAILS"];
    let rows: Vec<_> = jobs
        .iter()
        .map(|j| {
            let title = j.name.as_deref().or_else(|| j.details.as_ref().map(|s| s.script.as_str())).unwrap_or("");
            let results = j.results.as_ref().map(ResultsLine::text).unwrap_or_default();
            // The exit code has its own column. Keep any log warnings.
            let reason = if j.exit_code.is_some() { j.logs.clone() } else { j.compact_reason() };
            let text = Message::join(&[&reason, &j.warning().into(), &results.into()], ", ");
            [
                plain(&j.id),
                plain(title),
                state(stdout(), j.state),
                plain(j.worker.as_deref().unwrap_or("-")),
                j.exit_code.map(|v| v.to_string()).unwrap_or_default(),
                plain(text),
            ]
        })
        .collect();
    let [id, name, status, worker, exit, details] = widths(HEADERS, &rows);
    let id = id.min(width / 3);
    let room = width.saturating_sub(id + status + exit + 10);
    // Leave the reason visible even when a job or worker has a long name.
    let worker = worker.min((room / 4).max(6));
    let room = room.saturating_sub(worker);
    let name = name.min(room.saturating_sub(details.min(30)).max(16));
    table(HEADERS, rows, [id, name, status, worker, exit, room.saturating_sub(name)])
}

impl Ui {
    fn overview(&mut self, width: usize, height: usize) -> Vec<String> {
        let workers = &self.data.workers;
        let jobs = &self.data.jobs;
        if workers.is_empty() && jobs.is_empty() {
            return if self.data.storage.is_none() {
                vec!["Connecting to the server…".into()]
            } else {
                vec![
                    format!("No workers registered. Run {} on a worker", hint("podly cluster join")),
                    format!("No jobs yet. Submit a job with {}", hint("podly cluster submit")),
                ]
            };
        }

        let (selected_worker, selected_job) = match &self.selected {
            Some(Item::Worker(name)) => (workers.iter().position(|w| &w.name == name), None),
            Some(Item::Job(id)) => (None, jobs.iter().position(|j| &j.id == id)),
            None => (None, None),
        };
        let inside = width.saturating_sub(MARGIN);
        let mut out = Vec::new();
        if !workers.is_empty() {
            let available = height - EDGES - if jobs.is_empty() { 0 } else { EDGES };
            let expanded = |w: &Worker| self.charts.contains(&w.name);
            let any_charts = workers.iter().any(expanded);
            let most = if any_charts {
                available - jobs.len().min(available / 3)
            } else {
                (available / 3).max(available.saturating_sub(jobs.len()))
            };
            let grid = Grid::new(workers.iter().filter(|w| expanded(w)), inside, most.saturating_sub(workers.len()));
            let details = workers
                .iter()
                .map(|w| {
                    let mut rows = vec![];
                    if w.last_seen_secs.is_none() {
                        rows.push(dim("No report since server startup"));
                    }
                    if w.online
                        && let Some(id) = &w.reserved_for
                    {
                        rows.push(paint(AnsiColor::Yellow, &format!("Reserving for {}", plain(id))));
                    }
                    if expanded(w) {
                        rows.extend(grid.panels(w, &self.history, most.saturating_sub(1 + rows.len())));
                    }
                    rows
                })
                .collect();
            let mut title = format!("WORKERS   {USAGE}");
            if workers.iter().any(has_offer) {
                title.push_str(LIMITS);
            }
            if any_charts {
                title.push_str(&format!(" · {GAPS}"));
            }
            out = list(&title, worker_table(workers, inside), details, selected_worker, 0, width, most);
        }
        if !jobs.is_empty() {
            let room = height.saturating_sub(out.len() + EDGES);
            self.page_height = room;
            let offset = self.data.view.page;
            let mut title = String::from("JOBS");
            if self.view.page != offset {
                title.push_str("   Loading…");
            } else if self.data.next > offset {
                title.push_str("   ↓ on last job for more");
            }
            out.extend(list(&title, job_table(jobs, inside), Vec::new(), selected_job, offset, width, room));
        }
        out
    }

    fn job(&self, width: usize) -> Vec<String> {
        if self.data.view != self.view {
            return vec![dim("Reading…")];
        }
        match &self.data.details {
            Details::Settings(fields) => facts(fields, width),
            Details::Error(error) => wrap(error, width).into_iter().map(|s| paint(AnsiColor::Yellow, &s)).collect(),
            Details::Files(page) if !page.entries.is_empty() => file_rows(page, width),
            Details::Log(log) if !log.is_empty() => text::log_rows(log, width, color_enabled(stdout())),
            _ => {
                let message = match self.view.tab {
                    3 | 4 if self.view.files > 0 => "No more files",
                    3 => "No local inputs",
                    4 if matches!(self.data.details, Details::Files(_)) => "No result files",
                    4 => "Results unavailable",
                    1 => "No stdout recorded",
                    2 => "No stderr recorded",
                    _ => "Job details unavailable",
                };
                vec![message.into()]
            }
        }
    }

    pub(super) fn draw(&mut self, width: usize, height: usize) -> Vec<String> {
        if too_small(width, height) {
            return resize_notice(width, height);
        }
        let mut lines = vec![header(&self.data, self.view.opened.as_ref(), width)];
        if let Some(info) = &self.data.storage {
            lines.push(storage(info, width));
        }
        let job = matches!(self.view.opened, Some(Item::Job(_)));
        let panel = match self.view.opened {
            Some(Item::Worker(_)) => Some("Worker"),
            Some(Item::Job(_)) if self.view.tab == 0 => Some("Job details"),
            _ => None,
        };
        let room = height
            - lines.len()
            - 1
            - usize::from(job)
            - usize::from(self.file_page().is_some())
            - 2 * usize::from(panel.is_some());
        let inside = if panel.is_some() { width - 4 } else { width };
        self.page_height = room;
        let (body, keys) = match &self.view.opened {
            None => (
                self.overview(width, room),
                "↑↓  d/u half  PgUp/PgDn  ←/Shift+Tab workers  →/Tab jobs  Enter details  Space charts  e all",
            ),
            Some(Item::Worker(name)) => {
                let body = match self.data.workers.iter().find(|w| &w.name == name) {
                    Some(w) => worker_detail(w, &self.history, inside, room),
                    None => vec![format!("{} is no longer listed", plain(name))],
                };
                (body, "↑↓ scroll  d/u half  PgUp/PgDn page  g/G start/end  Esc list")
            }
            Some(Item::Job(_)) => (
                self.job(inside),
                "←/Shift+Tab prev  →/Tab next  ↑↓ scroll  d/u half  PgUp/PgDn page  g/G ends  Esc list",
            ),
        };
        self.last_offset = body.len().saturating_sub(room);
        let from = self.scroll.min(self.last_offset);
        if job {
            let tabs = TABS
                .iter()
                .enumerate()
                .map(|(i, name)| if i == self.view.tab { heading(format!("[{name}]")) } else { dim(name) })
                .collect::<Vec<_>>()
                .join("   ");
            let below = self.last_offset - from;
            let files = self.file_page();
            let note = match (self.view.tab, files) {
                (1 | 2, _) if below > 0 => format!("{below} below, G to follow"),
                (1 | 2, _) if self.scroll == usize::MAX => "following".into(),
                (_, Some(page)) if page.total > FILE_PAGE => {
                    format!(
                        "entries {}–{} of {}",
                        self.view.files + 1,
                        self.view.files + page.entries.len(),
                        page.total
                    )
                }
                _ => String::new(),
            };
            lines.push(format!("{tabs}   {}", paint(AnsiColor::Cyan, &note)));
            if let Some(page) = files {
                lines.push(heading(format!(
                    "{:>12}  PATH     ·   {}   ·   {} total",
                    "SIZE",
                    counted(page.files, "file"),
                    size(page.bytes)
                )));
            }
        }
        let visible = body.into_iter().skip(from).take(room);
        if let Some(title) = panel {
            let title = if self.last_offset > 0 {
                format!("{title}  {}–{} of {}", from + 1, from + room, self.last_offset + room)
            } else {
                title.into()
            };
            lines.extend(framed(&title, visible.collect(), width, false));
        } else {
            lines.extend(visible);
        }
        lines.resize(height - 1, String::new());
        lines.push(if self.error.is_empty() {
            paint(AnsiColor::Cyan, &format!("q quit  {keys}"))
        } else {
            paint(AnsiColor::Yellow, &format!("q quit   Disconnected   {}", plain(&self.error)))
        });
        lines.iter().map(|s| fit(s, width)).collect()
    }
}

fn file_rows(page: &FilePage, width: usize) -> Vec<String> {
    let mut rows = Vec::new();
    for (path, kind) in &page.entries {
        let label = match kind {
            FileKind::File(bytes) => size(*bytes),
            FileKind::Folder => "dir".into(),
            FileKind::Link => "link".into(),
        };
        for (i, part) in wrap(path, width.saturating_sub(14)).into_iter().enumerate() {
            let column = if i == 0 { &label } else { "" };
            rows.push(format!("{}  {part}", paint(AnsiColor::Cyan, &format!("{column:>12}"))));
        }
    }
    rows
}

/// Align values and indent continuations under the value, not the label.
fn facts(fields: &[Field], width: usize) -> Vec<String> {
    let label_width = fields.iter().map(|(label, _)| label.len()).max().unwrap_or(0);
    let mut rows = Vec::new();
    for (label, value) in fields {
        let parts = wrap(value, width.saturating_sub(label_width + 2));
        for (i, part) in parts.into_iter().enumerate() {
            let key = if i == 0 { label } else { "" };
            let key = paint(AnsiColor::Cyan, &format!("{key:label_width$}"));
            let value = match *label {
                "State" => state(stdout(), &part),
                "Warning" => paint(AnsiColor::Yellow, &part),
                _ => part,
            };
            rows.push(format!("{key}  {value}"));
        }
    }
    rows
}

fn times(t: &Times) -> String {
    match t.total_ms.checked_div(t.count) {
        Some(ms) => format!("{}, mean {ms} ms", counted(t.count, "build")),
        None => "no builds".into(),
    }
}

fn worker_detail(w: &Worker, history: &History, width: usize, room: usize) -> Vec<String> {
    let status = state(stdout(), &plain(w.display_state("ready")));
    let Some(age) = w.last_seen_secs else {
        return vec![format!("{status}   No report since server startup")];
    };
    let offer = if has_offer(w) { LIMITS } else { "" };
    let mut out = vec![format!("{status} · Seen {} ago · {USAGE}{offer} · {GAPS}", format_duration(age))];
    out.extend(Grid::new(std::iter::once(w), width, room / 2).panels(w, history, usize::MAX));

    let mut rows = vec![];
    if let Some(cap) = &w.capacity {
        let (free, limits) = capacity(w, true);
        rows.push((if w.online { "Podly free / offered" } else { "Podly free at last contact" }, free));
        rows.push(("Limits", limits.into()));
        let scratch = match (cap.scratch_gb, w.free.as_ref().and_then(|f| f.left.scratch_gb)) {
            (Some(total), Some(left)) => format!("{left} GB free of {total} GB"),
            (Some(total), None) => format!("{total} GB"),
            _ => "none".into(),
        };
        rows.push(("Scratch budget", scratch));
        rows.push(("Tags", cap.display_tags()));
        for (index, device) in &cap.devices {
            rows.push(("GPU", format!("{index}   {}   {} MiB", device.model, device.memory_mib)));
        }
    }
    if let Some(disk) = w.stats.load.disk {
        rows.push(("Local disk", space(disk)));
    }
    let b = &w.stats.builds;
    rows.push(("Job images since start", format!("{} local   {} fetched", b.local_images, b.fetched_images)));
    rows.push(("Incremental builds", format!("fresh  {}   ·   reused  {}", times(&b.fresh), times(&b.reused))));
    out.extend(facts(&rows, width));

    let mut activity = Vec::new();
    if w.online
        && let Some(id) = &w.reserved_for
    {
        activity.push(("Reserving for", id.clone()));
    }
    for job in &w.open {
        activity.push(("Running", job.clone()));
    }
    activity.extend(transfers(w, None));
    if !activity.is_empty() {
        out.push(String::new());
        out.push(heading("Activity"));
        out.extend(facts(&activity, width));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::{
        metrics::{Incoming, Load},
        placement::{Capacity, Gpu},
        serve::Moving,
    };

    fn machine(name: &str, gpus: u32) -> Worker {
        let cap = Capacity {
            cpus: 8,
            ram_gb: 32,
            devices: (0..gpus).map(|i| (i, Gpu { model: "L4".into(), memory_mib: 23034 })).collect(),
            ..Default::default()
        };
        let mut w = Worker {
            name: name.into(),
            online: true,
            last_seen_secs: Some(0),
            free: Some(cap.free()),
            capacity: Some(cap),
            ..Default::default()
        };
        w.stats.state = "ready".into();
        w.stats.load =
            Load { cpu: Some(50), ram: Some(0), gpu: (0..gpus).map(|i| (i, 100)).collect(), ..Default::default() };
        w
    }

    fn show(ui: &mut Ui, width: usize, height: usize) -> String {
        let rows = ui.draw(width, height);
        assert_eq!(rows.len(), height);
        let screen = unstyled(&rows.join("\n"));
        for line in screen.lines() {
            assert!(line.width() <= width, "{line}");
            if line.starts_with(['╭', '│', '╰']) {
                assert_eq!(line.width(), width, "{line}");
            }
        }
        screen
    }

    #[test]
    fn shrinking_either_dimension_hides_the_dashboard_until_it_fits_again() {
        let mut ui = Ui::default();
        ui.refresh(Data { workers: vec![machine("oak", 1), machine("elm", 0)], ..Default::default() });
        ui.key(Key::Down, 30);
        ui.key(Key::Open, 30);
        for (width, height) in [(99, 30), (100, 29), (80, 24), (20, 8)] {
            let small = show(&mut ui, width, height);
            assert!(small.contains("100x30") && small.contains(&format!("{width}x{height}")), "{small}");
            assert!(small.contains("q quit") && !small.contains("elm") && !small.contains("CPU"));
            assert!(show(&mut ui, 100, 30).contains("Podly › elm"));
        }
        ui.key(Key::Back, 30);
        assert!(show(&mut ui, 100, 30).contains("› elm"));
    }

    #[test]
    fn expanded_charts_stay_with_their_worker_and_leave_room_for_the_selected_job() {
        let mut ui = Ui::default();
        ui.refresh(Data {
            workers: (0..15).map(|i| machine(&format!("oak{i:02}"), i % 4)).collect(),
            jobs: (0..50).map(|i| Line { id: format!("job{i}"), state: "queued", ..Default::default() }).collect(),
            ..Default::default()
        });
        ui.key(Key::Expand, 30);
        ui.key(Key::ExpandAll, 30);
        for (width, height) in [(100, 30), (121, 40), (200, 60)] {
            ui.key(Key::Top, height);
            for i in 0..15 {
                let text = show(&mut ui, width, height);
                assert!(text.contains(&format!("› oak{i:02}")) && text.contains("job0"), "{text}");
                assert!(text.contains("╭─ Host CPU 50%") && text.contains("╭─ Host RAM 0%"), "{text}");
                assert_eq!(text.matches('╭').count(), text.matches('╰').count(), "{text}");
                ui.key(Key::Down, height);
            }
            ui.key(Key::Bottom, height);
            let text = show(&mut ui, width, height);
            assert!(text.contains("› job49") && text.contains("╭─ WORKERS"), "{text}");
        }
        ui.key(Key::ExpandAll, 30);
        assert!(!show(&mut ui, 100, 30).contains("10m ago"));
    }

    #[test]
    fn the_storage_header_identifies_both_filesystems_and_the_image_at_minimum_width() {
        let mut ui = Ui::default();
        for (disk, volume, expected) in [
            ((1_200_000_000_000, 2_000_000_000_000), "disabled", "0.8 / 2.0 TB used"),
            ((2_000_000_000_000, 2_000_000_000_000), "no sample", "0 / 2.0 TB used"),
            ((0, 3_000_000_000), "0.8 / 2.0 TB used", "3.0 / 3.0 GB used"),
            ((998_999_001, 999_000_000), "999 bytes / 999 MB used", "999 bytes / 999 MB used"),
        ] {
            ui.refresh(Data {
                storage: Some(Storage {
                    server: space(disk),
                    shared: volume.into(),
                    image: short("sha256:fd967a964114f1a0"),
                }),
                ..Default::default()
            });
            let text = show(&mut ui, 100, 30);
            let storage = text.lines().nth(1).unwrap();
            assert!(storage.starts_with(&format!("Server disk {expected}")), "{storage}");
            assert!(storage.contains(&format!("Shared volume {volume}")), "{storage}");
            assert!(storage.ends_with("Default image fd967a964114"), "{storage}");
        }
    }

    #[test]
    fn overview_and_details_show_the_same_host_load_independent_of_reservations() {
        let mut ui = Ui::default();
        let mut oak = machine("oak", 2);
        oak.free.as_mut().unwrap().left.cpus = 2;
        oak.stats.load.gpu.insert(0, 20);
        ui.refresh(Data { workers: vec![oak], ..Default::default() });
        ui.key(Key::Expand, 30);
        let overview = show(&mut ui, 100, 30);
        assert!(overview.contains("GPU AVG") && overview.contains("60%"), "{overview}");
        assert!(overview.contains("PODLY FREE / OFFERED"), "{overview}");
        ui.key(Key::Open, 30);
        let details = show(&mut ui, 100, 30);
        assert!(details.contains("Podly free / offered"), "{details}");
        for view in [overview, details] {
            assert!(!view.contains(['┊', '┈']), "{view}");
            for part in
                ["Usage includes all processes", "Host CPU 50%", "Host RAM 0%", "GPU 0 20%", "GPU 1 100%", "2/8 CPU"]
            {
                assert!(view.contains(part), "{part}\n{view}");
            }
        }
    }

    #[test]
    fn bars_and_charts_mark_the_worker_offer_on_the_host_scale() {
        let mut w = machine("odin", 1);
        let cap = w.capacity.as_mut().unwrap();
        cap.cpus = 24;
        cap.ram_gb = 48;
        w.free = Some(cap.free());
        w.stats.load.host_cpus = Some(32);
        w.stats.load.host_ram_bytes = Some(60_000_000_000);
        w.stats.load.cpu = Some(99);
        w.stats.load.ram = Some(20);
        assert_eq!(Metric::Cpu.offer(&w), Some(75));
        assert_eq!(Metric::Ram.offer(&w), Some(80));
        assert_eq!(Metric::Gpu(0).offer(&w), None);
        let free = &mut w.free.as_mut().unwrap().left;
        free.cpus = 2;
        free.ram_gb = 0;

        let mut ui = Ui::default();
        ui.refresh(Data { workers: vec![w], ..Default::default() });
        let list = show(&mut ui, 100, 30);
        assert!(list.contains("┊ = Podly limits") && list.contains("2/24 CPU  0/48 GB"), "{list}");
        let row = list.lines().find(|line| line.contains("› odin")).unwrap();
        assert_eq!(row.matches(['┴', '┵', '┷']).count(), 2, "{row}");
        for key in [Key::Expand, Key::Open] {
            ui.key(key, 30);
            let view = show(&mut ui, 100, 30);
            assert!(view.contains("┊ = Podly limits"), "{view}");
            assert!(view.contains("Host CPU 99% ┊ 75%"), "{view}");
            assert!(view.contains("Host RAM 20% ┊ 80%"), "{view}");
            assert!(view.contains("GPU 0 100%") && view.matches('‹').count() == 2, "{view}");
        }
    }

    #[test]
    fn one_row_charts_keep_the_offer_and_idle_samples_distinct() {
        let mut w = machine("oak", 2);
        w.stats.load.cpu = Some(0);
        w.stats.load.host_cpus = Some(32);
        w.stats.load.ram = Some(100);
        w.stats.load.host_ram_bytes = Some(32_000_000_000);
        let mut history = History::default();
        history.record(std::slice::from_ref(&w), Instant::now());
        let grid = Grid::new(std::iter::once(&w), 100, 3);
        let lines: [String; 3] = grid.panels(&w, &history, 3).try_into().unwrap();
        let [titles, bars, _] = lines.map(|line| unstyled(&line));
        assert_eq!(titles.width(), 100);
        assert!(titles.contains("Host CPU 0% ┊ 25%") && titles.contains("Host RAM 100% ┊ 100%"), "{titles}");
        assert_eq!(bars.width(), 100);
        assert!(bars.starts_with(&format!("›{}⢀‹›{}⢸‹│", "⠀".repeat(22), "⠀".repeat(22))), "{bars}");
    }

    #[test]
    fn limit_markers_move_along_the_frame_without_changing_any_samples() {
        let mut w = machine("oak", 0);
        w.stats.load.cpu = Some(100);
        w.stats.load.host_cpus = Some(32); // 25% CPU, 100% RAM
        w.stats.load.host_ram_bytes = Some(32_000_000_000);
        let mut history = History::default();
        history.record(std::slice::from_ref(&w), Instant::now());
        let grid = Grid::new(std::iter::once(&w), 100, 10);
        let marked = grid.panels(&w, &history, 10);
        w.stats.load.host_cpus = None;
        w.stats.load.host_ram_bytes = None;
        let plain = grid.panels(&w, &history, 10);
        for row in 1..=8 {
            let line = unstyled(&marked[row]);
            assert_eq!(line.starts_with('›'), row == 6);
            assert_eq!(line.ends_with('‹'), row == 1);
            assert_eq!(line.replace(['›', '‹'], "│"), unstyled(&plain[row]));
        }
    }

    #[test]
    fn only_show_offers_with_a_valid_host_total_and_current_capacity() {
        let mut w = machine("oak", 0);
        w.stats.load.host_cpus = Some(0);
        w.stats.load.host_ram_bytes = Some(31_000_000_000);
        assert!(!has_offer(&w));
        w.stats.load.host_cpus = Some(8);
        assert_eq!(Metric::Cpu.offer(&w), Some(100));
        assert_eq!(Metric::Ram.offer(&w), None);
        w.online = false;
        assert!(!has_offer(&w));
        w.online = true;
        w.capacity = None;
        assert!(!has_offer(&w));
    }

    #[test]
    fn a_bar_can_cross_the_offer_without_moving_the_marker() {
        assert_eq!(unstyled(&meter(Some(50), 9, Some(75))), "━━━━╾─┴──  50%");
        assert_eq!(unstyled(&meter(Some(70), 9, Some(75))), "━━━━━━┵──  70%");
        assert_eq!(unstyled(&meter(Some(100), 9, Some(75))), "━━━━━━┷━━ 100%");
        assert_eq!(unstyled(&meter(Some(0), 4, Some(100))), "───┴   0%");
        assert_eq!(unstyled(&meter(Some(0), 4, Some(0))), "┴───   0%");
        assert_eq!(unstyled(&meter(None, 4, Some(75))), "        -");
    }

    #[test]
    fn worker_chart_legend_fits_with_a_long_status() {
        let mut oak = machine("oak", 0);
        oak.capacity = None;
        oak.free = None;
        oak.stats.state = "checking shared volume".into();
        let mut ui = Ui::default();
        ui.refresh(Data { workers: vec![oak], ..Default::default() });
        ui.key(Key::Open, 30);
        let details = show(&mut ui, 100, 30);
        assert!(details.contains("checking shared volume") && details.contains(GAPS), "{details}");
    }

    #[test]
    fn reservations_and_exclusive_jobs_can_overlap_with_free_cpus() {
        let mut oak = machine("oak", 0);
        oak.reserved = true;
        assert_eq!(oak.display_state("ready"), "reserved");
        oak.free
            .as_mut()
            .unwrap()
            .hold(&crate::cluster::placement::Request { exclusive: true, ..Default::default() }, &[]);
        let mut ui = Ui::default();
        ui.refresh(Data { workers: vec![oak.clone()], ..Default::default() });
        let text = show(&mut ui, 100, 30);
        assert!(text.contains("exclusive + reserved") && text.contains("7/8 CPU"), "{text}");
        ui.key(Key::Open, 30);
        let detail = show(&mut ui, 100, 30);
        assert!(detail.contains("exclusive + reserved") && detail.contains("7/8 CPU"), "{detail}");
        oak.online = false;
        assert_eq!(oak.display_state("ready"), "offline");
    }

    #[test]
    fn worker_capacity_transfers_and_missing_readings_are_distinct() {
        let mut ui = Ui::default();
        let mut oak = machine("oak", 2);
        oak.reserved = true;
        oak.reserved_for = Some("batch".into());
        oak.stats.builds.fresh = Times { count: 3, total_ms: 90 };
        oak.stats.incoming.push(Incoming {
            job: "build".into(),
            image: true,
            received: 2,
            bytes: 9,
            ..Default::default()
        });
        oak.moving.push(Moving { job: "test".into(), sent: 3, bytes: 8, paused: true, bytes_per_sec: None });
        let mut elm = machine("elm", 2);
        elm.online = false;
        ui.refresh(Data {
            storage: Some(Storage {
                server: space((30_000_000_000, 50_000_000_000)),
                shared: "no sample".into(),
                image: "abcdef".into(),
            }),
            workers: vec![oak, elm],
            ..Default::default()
        });
        let text = show(&mut ui, 150, 40);
        for part in [
            "1/2 workers online",
            "Server disk 20 / 50 GB used",
            "Shared volume no sample",
            "Default image abcdef",
            "HOST CPU",
            "HOST RAM",
            "FREE / OFFERED",
            "50%",
            "100%",
            "━",
            "8/8 CPU",
            "2/2 GPU",
            "accounting only",
            "reserved",
            "Reserving for batch",
        ] {
            assert!(text.contains(part), "{part}\n{text}");
        }
        assert!(!text.lines().find(|r| r.contains("offline")).unwrap().contains('%'));
        ui.key(Key::Open, 40);
        let text = show(&mut ui, 150, 40);
        for part in [
            "GPU 1 100%",
            "23034 MiB",
            "3 builds, mean 30 ms",
            "Receiving image",
            "2 bytes / 9 bytes",
            "Paused results",
            "3 bytes / 8 bytes",
        ] {
            assert!(text.contains(part), "{part}\n{text}");
        }
    }

    #[test]
    fn horizontal_arrows_match_tab_and_backtab_and_only_back_closes_details() {
        for (prev, next) in [(Key::Left, Key::Right), (Key::BackTab, Key::Tab)] {
            let mut ui = Ui::default();
            ui.view.page = 50;
            ui.refresh(Data {
                view: ui.view.clone(),
                workers: vec![machine("oak", 0)],
                jobs: vec![Line { id: "job".into(), ..Default::default() }],
                ..Default::default()
            });
            let list = show(&mut ui, 100, 30);
            assert!(list.contains("←/Shift+Tab workers") && list.contains("→/Tab jobs"));
            assert!(list.contains("d/u half  PgUp/PgDn") && list.ends_with("Space charts  e all"));
            ui.key(next, 30);
            assert_eq!(ui.selected, Some(Item::Job("job".into())));
            ui.key(prev, 30);
            assert_eq!(ui.selected, Some(Item::Worker("oak".into())));
            assert_eq!(ui.view.page, 50);
            ui.key(Key::Open, 30);
            ui.key(prev, 30);
            assert_eq!(ui.view.opened, ui.selected);
            ui.key(Key::Back, 30);
            ui.key(next, 30);
            ui.key(Key::Open, 30);
            ui.key(prev, 30);
            assert_eq!(ui.view.tab, 4);
            let details = show(&mut ui, 100, 30);
            assert!(
                details.contains("[Results]") && details.contains("←/Shift+Tab prev") && details.contains("Esc list")
            );
            ui.view.files = FILE_PAGE;
            ui.scroll = 10;
            ui.key(next, 30);
            assert_eq!((ui.view.tab, ui.view.files, ui.scroll), (0, 0, 0));
            ui.key(next, 30);
            assert_eq!((ui.view.tab, ui.scroll), (1, usize::MAX));
            ui.key(prev, 30);
            assert_eq!((ui.view.tab, ui.scroll), (0, 0));
            ui.key(Key::Back, 30);
            assert_eq!(ui.view.opened, None);
            assert_eq!(ui.selected, Some(Item::Job("job".into())));
        }
    }

    #[test]
    fn only_active_transfers_show_rates_and_job_details_filter_other_jobs() {
        let mut oak = machine("oak", 0);
        oak.stats.incoming.push(Incoming {
            job: "build".into(),
            bytes: 8_000_001,
            received: 2_000_000,
            bytes_per_sec: Some(3_000_000),
            ..Default::default()
        });
        oak.moving.push(Moving { job: "test".into(), sent: 900, bytes: 1000, paused: false, bytes_per_sec: Some(50) });
        let line = Line { id: "build".into(), ..Default::default() };
        let job = settings(&line, std::slice::from_ref(&oak)).unwrap();
        let text = unstyled(&facts(&job, 96).join("\n"));
        assert!(text.contains("Receiving inputs") && text.contains("3.0 MB/s   ~3s left"), "{text}");
        assert!(!text.contains("Sending results"));
        let activity = |worker: &Worker| unstyled(&facts(&transfers(worker, None), 96).join("\n"));
        let text = activity(&oak);
        assert!(text.contains("3.0 MB/s   ~3s left") && text.contains("50 bytes/s   ~2s left"), "{text}");
        oak.stats.incoming[0].received = 8_000_000;
        assert!(activity(&oak).contains("1 byte remaining of 8.0 MB"));
        oak.online = false;
        assert!(!activity(&oak).contains("/s"));
        oak.online = true;
        oak.moving[0].paused = true;
        oak.stats.incoming[0].received = 8_000_001;
        assert!(!activity(&oak).contains("left"));
        oak.moving[0].paused = false;
        oak.moving[0].bytes_per_sec = Some(0);
        assert!(!activity(&oak).contains("/s"));
    }

    #[test]
    fn file_totals_stay_visible_and_a_full_last_page_has_no_successor() {
        let mut ui = Ui::default();
        ui.view.opened = Some(Item::Job("job".into()));
        ui.view.tab = 4;
        let page = || {
            let mut entries = vec![("dir".into(), FileKind::Folder), ("alias".into(), FileKind::Link)];
            entries.push((format!("{}\x1b[2Jtail", "漢".repeat(44)), FileKind::File(0)));
            entries.extend((3..FILE_PAGE).map(|i| (format!("dir/{i}"), FileKind::File(2))));
            Details::Files(FilePage { entries, total: 200, files: 196, bytes: 388 })
        };
        ui.refresh(Data { view: ui.view.clone(), details: page(), ..Default::default() });
        let text = show(&mut ui, 100, 30);
        for part in
            ["entries 1–100 of 200", "196 files", "388 bytes total", "dir  dir", "link  alias", "0 bytes", "漢 [2Jtail"]
        {
            assert!(text.contains(part), "{part}\n{text}");
        }
        assert!(!text.contains('\x1b'));
        ui.key(Key::Bottom, 30);
        assert!(show(&mut ui, 100, 30).contains("388 bytes total"));
        ui.key(Key::PageDown, 30);
        assert_eq!((ui.view.files, ui.scroll), (100, 0));
        ui.refresh(Data { view: ui.view.clone(), details: page(), ..Default::default() });
        assert!(show(&mut ui, 100, 30).contains("entries 101–200 of 200"));
        ui.key(Key::PageDown, 30);
        assert_eq!(ui.view.files, 100);
        ui.key(Key::PageUp, 30);
        assert_eq!(ui.view.files, 0);
        ui.refresh(Data { view: ui.view.clone(), details: page(), ..Default::default() });
        ui.key(Key::HalfDown, 30);
        assert_eq!(ui.view.files, 0);
        ui.key(Key::Bottom, 30);
        ui.key(Key::HalfDown, 30);
        assert_eq!((ui.view.files, ui.scroll), (100, 0));
        ui.refresh(Data { view: ui.view.clone(), details: page(), ..Default::default() });
        ui.key(Key::HalfUp, 30);
        assert_eq!((ui.view.files, ui.scroll), (0, usize::MAX));
    }

    #[test]
    fn settings_keep_the_request_replacements_and_delivery_warnings() {
        let line = Line {
            id: "second".into(),
            state: "succeeded",
            exit_code: Some(0),
            finished_at: Some(0),
            logs: "stdout truncated".into(),
            invalidated: true,
            resolved_after: vec!["new/file".parse().unwrap()],
            replaced_by: Some("third".into()),
            details: Some(Spec {
                replaces: Some("first".into()),
                after: vec!["old/file".parse().unwrap()],
                script: format!("{} end-of-command", "x".repeat(150)),
                ..Default::default()
            }),
            results: Some(ResultsLine {
                state: "moving",
                files: Some(2),
                bytes: Some(8),
                sent: Some(4),
                delivery: None,
                missing_logs: vec![],
                problem: Message::default(),
            }),
            ..Default::default()
        };
        let mut ui = Ui::default();
        ui.view.opened = Some(Item::Job(line.id.clone()));
        ui.data.view = ui.view.clone();
        ui.data.details = Details::Settings(settings(&line, &[]).unwrap());
        let text = show(&mut ui, 100, 30);
        for part in [
            "[Job]",
            "stdout truncated",
            "worker removed",
            "1970-01-01",
            "50% copied",
            "1 CPU, 4 GB RAM, 0 GPUs, 1 GB scratch",
            "first",
            "third",
            "old/file (resolved to new/file)",
            "end-of-command",
        ] {
            assert!(text.contains(part), "{part}\n{text}");
        }
    }

    #[test]
    fn names_cannot_move_columns_or_hide_a_reason_and_logs_cannot_clear_the_screen() {
        let mut ui = Ui::default();
        ui.refresh(Data {
            jobs: vec![Line {
                id: "turquoise-cactus-12345678".into(),
                name: Some("漢字\x1b[2J\n\u{202e}".repeat(8)),
                state: "blocked",
                reason: "blocked by earlier job".into(),
                ..Default::default()
            }],
            ..Default::default()
        });
        let text = show(&mut ui, 100, 30);
        assert!(text.contains("漢字") && text.contains("blocked by earlier job"), "{text}");
        assert!(!text.contains(['\x1b', '\u{202e}']));
        ui.key(Key::Open, 30);
        ui.key(Key::Tab, 30);
        ui.data.view = ui.view.clone();
        ui.data.details = Details::Log(format!("{}\x1b[2Jtail", "漢".repeat(51)));
        let lines = ui.draw(100, 30);
        assert!(lines.iter().any(|s| s == &"漢".repeat(50)));
        assert!(lines.iter().any(|s| s == "漢tail"));
    }
}
