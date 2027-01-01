//! Load meters and the ten-minute history shared by all visible charts.
use std::collections::{BTreeMap, VecDeque};

use clap::builder::styling::{Ansi256Color, AnsiColor};
use unicode_width::UnicodeWidthStr;

use super::{
    Duration, Instant, Worker, stdout,
    view::{dim, paint},
};
use crate::{cluster::metrics::Load, output::ink};

const WINDOW: Duration = Duration::from_secs(600);
type Samples = VecDeque<(Instant, Load)>;

#[derive(Default)]
pub(super) struct History(BTreeMap<String, Samples>);

impl History {
    pub(super) fn record(&mut self, workers: &[Worker], now: Instant) {
        self.0.retain(|_, samples| {
            samples.retain(|(t, _)| now.duration_since(*t) < WINDOW);
            !samples.is_empty()
        });
        for w in workers.iter().filter(|w| w.online) {
            self.0.entry(w.name.clone()).or_default().push_back((now, w.stats.load.clone()));
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum Metric {
    Cpu,
    Ram,
    Gpu(u32),
}

impl Metric {
    /// The worker's offer as a percentage of the host, independent of current
    /// reservations. Each GPU is offered as a whole device.
    pub(super) fn offer(self, w: &Worker) -> Option<u8> {
        let capacity = w.capacity.as_ref().filter(|_| w.online)?;
        let load = &w.stats.load;
        let (offered, total) = match self {
            Self::Cpu => (u64::from(capacity.cpus), u64::from(load.host_cpus?)),
            Self::Ram => (u64::from(capacity.ram_gb) * 1_000_000_000, load.host_ram_bytes?),
            Self::Gpu(_) => return None,
        };
        if offered == 0 || offered > total {
            return None;
        }
        let total = u128::from(total);
        u8::try_from((u128::from(offered) * 100 + total / 2) / total).ok()
    }

    fn read(self, load: &Load) -> Option<u8> {
        match self {
            Self::Cpu => load.cpu,
            Self::Ram => load.ram,
            Self::Gpu(id) => load.gpu.get(&id).copied(),
        }
    }

    // Two readings per braille cell, newest on the right. Missing readings
    // leave a gap, and a measured zero gets one dot at the baseline.
    fn plot(self, samples: Option<&Samples>, now: Instant, width: usize) -> Vec<Option<u8>> {
        let mut values = vec![None; width];
        for (time, load) in samples.into_iter().flatten() {
            let age = now.duration_since(*time).as_millis();
            let offset = usize::try_from(age * width as u128 / WINDOW.as_millis()).unwrap_or(width);
            if let Some(cell) = values.iter_mut().rev().nth(offset)
                && let Some(p) = self.read(load)
            {
                *cell = Some(p);
            }
        }
        values
    }
}

/// Choose one grid for all expanded workers so the axes line up.
pub(super) struct Grid {
    columns: usize,
    across: usize,
    height: usize,
    now: Instant,
}

impl Grid {
    pub(super) fn new<'a>(workers: impl Iterator<Item = &'a Worker>, columns: usize, budget: usize) -> Self {
        let counts: Vec<_> = workers.map(|w| 2 + w.capacity.as_ref().map_or(0, |c| c.devices.len())).collect();
        let most = counts.iter().copied().max().unwrap_or(1);
        let across = |width: usize| (columns / width).clamp(1, most);
        let rows = |n| counts.iter().map(|c| c.div_ceil(n)).sum::<usize>().max(1);
        let across = (across(42)..=across(25)).find(|n| rows(*n) * 3 <= budget).unwrap_or(across(25));
        let height = (budget / rows(across)).saturating_sub(2).clamp(1, 8);
        Self { columns, across, height, now: Instant::now() }
    }

    pub(super) fn panels(&self, w: &Worker, history: &History, room: usize) -> Vec<String> {
        let samples = history.0.get(&w.name);
        let mut metrics = vec![Metric::Cpu, Metric::Ram];
        if let Some(cap) = &w.capacity {
            metrics.extend(cap.devices.keys().copied().map(Metric::Gpu));
        }
        let mut out = Vec::new();
        for group in metrics.chunks(self.across).take(room / (self.height + 2)) {
            let mut lines = vec![String::new(); self.height + 2];
            for (i, &metric) in group.iter().enumerate() {
                let width = self.columns * (i + 1) / self.across - self.columns * i / self.across;
                for (line, part) in lines.iter_mut().zip(self.panel(w, samples, metric, width)) {
                    line.push_str(&part);
                }
            }
            out.extend(lines);
        }
        out
    }

    fn panel(&self, w: &Worker, samples: Option<&Samples>, metric: Metric, width: usize) -> Vec<String> {
        let inside = width.saturating_sub(2);
        let label = match metric {
            Metric::Cpu => "Host CPU".into(),
            Metric::Ram => "Host RAM".into(),
            Metric::Gpu(id) => format!("GPU {id}"),
        };
        let reading = metric.read(&w.stats.load).filter(|_| w.online);
        let percent = reading.map_or_else(|| "-".into(), |p| gradient(usize::from(p), &format!("{p}%")));
        let offer = metric.offer(w);
        let reference = match offer {
            Some(0) => " ┊ <1%".into(),
            Some(p) => format!(" ┊ {p}%"),
            None => String::new(),
        };
        let used = label.width() + reading.map_or(1, |p| p.to_string().len() + 1) + reference.width() + 4;
        let rule = "─".repeat(inside.saturating_sub(used));
        let mut out = vec![format!(
            "{} {} {percent}{} {}",
            dim("╭─"),
            paint(AnsiColor::Cyan, &label),
            paint(AnsiColor::Cyan, &reference),
            dim(&format!("{rule}╮"))
        )];
        let axis = self.height >= 3;
        let cells = inside.saturating_sub(if axis { 4 } else { 0 });
        let values = metric.plot(samples, self.now, cells * 2);
        let guide = offer.map(|p| position(p, self.height - 1));
        for row in (0..self.height).rev() {
            let label = match row {
                _ if !axis => "",
                0 => "  0 ",
                _ if row == self.height - 1 => "100 ",
                _ if row * 2 + 1 == self.height => " 50 ",
                _ => "    ",
            };
            let bars: String = values.chunks(2).map(|pair| dots(pair, row, self.height)).collect();
            let line = gradient((row + 1) * 100 / self.height, &bars);
            let (left, right) = if guide == Some(row) {
                (paint(AnsiColor::Cyan, "›"), paint(AnsiColor::Cyan, "‹"))
            } else {
                (dim("│"), dim("│"))
            };
            out.push(format!("{left}{}{line}{right}", dim(label)));
        }
        out.push(dim(&format!("╰─ 10m ago {} now ─╯", "─".repeat(inside.saturating_sub(16)))));
        out
    }
}

fn position(percent: u8, steps: usize) -> usize {
    (usize::from(percent.min(100)) * steps + 50) / 100
}

fn dots(pair: &[Option<u8>], row: usize, height: usize) -> char {
    const COLUMNS: [[u32; 4]; 2] = [[0x40, 0x04, 0x02, 0x01], [0x80, 0x20, 0x10, 0x08]];
    let mut code = 0x2800;
    for (value, column) in pair.iter().zip(COLUMNS) {
        let Some(percent) = value else { continue };
        let filled = (usize::from(*percent) * height * 4).div_ceil(100).max(1);
        code += column.iter().take(filled.saturating_sub(row * 4)).sum::<u32>();
    }
    char::from_u32(code).unwrap_or(' ')
}

/// A half-cell step keeps small loads visible even in a narrow table.
pub(super) fn meter(percent: Option<u8>, width: usize, offer: Option<u8>) -> String {
    let Some(percent) = percent else { return format!("{:>width$}", "-", width = width + 5) };
    let offer = offer.filter(|_| width > 1);
    let filled = (usize::from(percent.min(100)) * width * 2).div_ceil(100);
    let segment = |start: usize, end: usize| {
        let halves = filled.saturating_sub(start * 2).min((end - start) * 2);
        let half = if halves % 2 == 1 { "╾" } else { "" };
        let load = gradient(usize::from(percent), &("━".repeat(halves / 2) + half));
        let track = dim(&"─".repeat(end - start - halves.div_ceil(2)));
        load + &track
    };
    let bar = match offer {
        Some(p) => {
            // The tick preserves both halves of the bar underneath it.
            let at = position(p, width - 1);
            let tick = match filled.saturating_sub(at * 2) {
                0 => "┴",
                1 => "┵",
                _ => "┷",
            };
            segment(0, at) + &paint(AnsiColor::Cyan, tick) + &segment(at + 1, width)
        }
        None => segment(0, width),
    };
    format!("{bar} {percent:>3}%")
}

fn gradient(percent: usize, text: &str) -> String {
    const COLORS: [u8; 7] = [35, 71, 107, 143, 179, 173, 167];
    let index = percent.min(100) * COLORS.len() / 101;
    let style = ink(stdout(), AnsiColor::Green);
    if style.is_plain() || text.is_empty() {
        return text.into();
    }
    let style = style.fg_color(COLORS.get(index).map(|n| Ansi256Color(*n).into()));
    format!("{style}{text}{style:#}")
}

#[test]
fn charts_share_one_time_axis_and_gaps_are_not_idle() {
    let t = Instant::now();
    let old = t.checked_sub(Duration::from_secs(100)).unwrap();
    let data = VecDeque::from([
        (old, Load { cpu: Some(100), ..Default::default() }),
        (t, Load { ram: Some(0), ..Default::default() }),
    ]);
    let cpu = Metric::Cpu.plot(Some(&data), t, 6);
    let ram = Metric::Ram.plot(Some(&data), t, 6);
    assert_eq!(cpu, [None, None, None, None, Some(100), None]);
    assert_eq!(ram, [None, None, None, None, None, Some(0)]);
    assert_eq!(dots(&cpu[4..], 2, 3), '⡇');
    assert_eq!(dots(&ram[4..], 0, 3), '⢀');
    assert_eq!(dots(&ram[4..], 1, 3), '⠀');
}
