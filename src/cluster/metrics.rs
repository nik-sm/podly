//! Observations only. Slow devices and shared disks must not delay worker supervision.
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use super::files::{Content, space};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Load {
    pub cpu: Option<u8>,
    pub ram: Option<u8>,
    pub gpu: BTreeMap<u32, u8>,
    pub disk: Option<(u64, u64)>,
    pub shared: Option<(u64, u64)>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Incoming {
    pub job: String,
    pub image: bool,
    pub fetched_image: bool,
    pub bytes: u64,
    pub received: u64,
}

impl Incoming {
    pub fn begin(&mut self, image: bool, files: &[(Content, u64)]) {
        self.image = image;
        self.bytes = files.iter().map(|(c, from)| c.size.saturating_sub(*from)).sum();
        self.received = 0;
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Stats {
    pub load: Load,
    pub incoming: Vec<Incoming>,
    pub builds: Builds,
    pub state: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Builds {
    pub fresh: Times,
    pub reused: Times,
    pub local_images: u64,
    pub fetched_images: u64,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Times {
    pub count: u64,
    pub total_ms: u64,
}

fn percentage(busy: u64, all: u64) -> Option<u8> {
    u8::try_from(busy.saturating_mul(100).checked_div(all)?.min(100)).ok()
}

type Ticks = (u64, u64);
fn cpu() -> Option<Ticks> {
    let text = fs::read_to_string("/proc/stat").ok()?;
    let fields = text
        .lines()
        .next()?
        .split_whitespace()
        .skip(1)
        .take(8)
        .map(str::parse::<u64>)
        .collect::<Result<Vec<_>, _>>()
        .ok()?;
    Some((fields.iter().sum(), fields.get(3)? + fields.get(4)?))
}

fn ram() -> Option<u8> {
    let text = fs::read_to_string("/proc/meminfo").ok()?;
    let get = |name: &str| {
        text.lines().find_map(|line| line.strip_prefix(name)?.split_whitespace().next()?.parse::<u64>().ok())
    };
    let total = get("MemTotal:")?;
    percentage(total.saturating_sub(get("MemAvailable:")?), total)
}

fn gpu(indices: &[u32]) -> Result<BTreeMap<u32, u8>> {
    let out = Command::new("nvidia-smi")
        .args(["--query-gpu=index,utilization.gpu", "--format=csv,noheader,nounits"])
        .output()?;
    let mut values = BTreeMap::new();
    for line in std::str::from_utf8(&out.stdout)?.lines() {
        let (index, load) = line.split_once(',').context("missing GPU usage")?;
        let id = index.trim().parse()?;
        if indices.contains(&id)
            && let Ok(n) = load.trim().parse()
        {
            values.insert(id, n);
        }
    }
    Ok(values)
}

// A stalled probe occupies at most one thread. A missing sample is a gap.
#[derive(Default)]
struct Probe<T> {
    running: Option<thread::JoinHandle<Option<T>>>,
}
impl<T: Send + 'static> Probe<T> {
    fn sample(&mut self, work: impl FnOnce() -> Option<T> + Send + 'static) -> Option<T> {
        if self.running.as_ref().is_some_and(|j| !j.is_finished()) {
            return None;
        }
        let last = self.running.take().and_then(|j| j.join().ok()).flatten();
        self.running = Some(thread::spawn(work));
        last
    }
}

#[derive(Default)]
pub struct Monitor {
    last: Option<(Instant, Option<Ticks>, Load)>,
    shared: Probe<(u64, u64)>,
    gpus: Probe<BTreeMap<u32, u8>>,
    pub builds: Builds,
    pub running: BTreeMap<String, (Instant, bool)>,
}
impl Monitor {
    pub fn read(&mut self, disk: &Path, shared: Option<&PathBuf>, indices: Vec<u32>) -> Load {
        if let Some((when, _, load)) = &self.last
            && when.elapsed() < Duration::from_secs(2)
        {
            return load.clone();
        }
        let now = cpu();
        let busy = now.and_then(|(all, idle)| {
            let (a, i) = self.last.as_ref()?.1?;
            let total = all.checked_sub(a)?;
            percentage(total.checked_sub(idle.checked_sub(i)?)?, total)
        });
        let shared = shared.cloned().and_then(|p| self.shared.sample(move || space(&p).ok()));
        let gpu = if indices.is_empty() {
            BTreeMap::new()
        } else {
            self.gpus.sample(move || gpu(&indices).ok()).unwrap_or_default()
        };
        let load = Load { cpu: busy, ram: ram(), disk: space(disk).ok(), shared, gpu };
        self.last = Some((Instant::now(), now, load.clone()));
        load
    }

    pub fn finish(&mut self, id: &str, success: bool) {
        if let Some((began, reused)) = self.running.remove(id)
            && success
        {
            let times = if reused { &mut self.builds.reused } else { &mut self.builds.fresh };
            times.count += 1;
            times.total_ms += u64::try_from(began.elapsed().as_millis()).unwrap_or_default();
        }
    }
}
pub type Progress = Arc<Mutex<Incoming>>;

#[test]
fn only_completed_successful_builds_contribute_to_times() {
    let mut monitor = Monitor::default();
    for (id, reused, success) in [("cold", false, true), ("warm", true, true), ("failed", true, false)] {
        monitor.running.insert(id.into(), (Instant::now(), reused));
        monitor.finish(id, success);
        monitor.finish(id, success);
    }
    assert_eq!(monitor.builds.fresh.count, 1);
    assert_eq!(monitor.builds.reused.count, 1);
    assert!(monitor.running.is_empty());
    assert_eq!(percentage(1, 2), Some(50));
    assert_eq!(percentage(1, 0), None);
}
