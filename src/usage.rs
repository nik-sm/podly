//! Approximate resource use of this worker, each of its jobs and its GPUs.
use std::{
    collections::BTreeMap,
    thread::JoinHandle,
    time::{Duration, Instant},
};

use crate::mailbox::{GpuUsage, LoadHistory, TaskResources, TaskUsage, WorkerStatus};

type Gpus = BTreeMap<u32, GpuUsage>;

/// Exact enough, and easy to read.
fn hundredths(value: f64) -> f64 {
    (value * 100.0).round() / 100.0
}

type Jobs = BTreeMap<String, (TaskResources, Vec<u32>)>;

/// CPU nanoseconds so far and memory bytes now.
#[derive(Clone, Copy, Default)]
struct Load {
    cpu_ns: u128,
    bytes: u64,
}

/// The whole worker under an empty name, and each job under its ID.
type Loads = BTreeMap<String, Load>;

#[derive(Default)]
pub(crate) struct Sampler {
    last: Option<(Instant, Loads)>,
    /// CPUs and GB of RAM in use.
    used: BTreeMap<String, (Option<f64>, Option<f64>)>,
    gpus: Gpus,
    query: Option<JoinHandle<Option<String>>>,
    history: LoadHistory,
    recorded: Option<(Instant, Instant)>,
}

impl Sampler {
    pub(crate) fn sample(&mut self, worker: &mut WorkerStatus, gpu_ids: &[u32], jobs: &Jobs) {
        // Task changes also publish a status. Skip intervals too short to measure.
        if self.last.as_ref().is_none_or(|(then, _)| then.elapsed().as_millis() >= 500) {
            let now = Instant::now();
            let loads = process_tree(jobs);
            self.used.clear();
            for name in jobs.keys().map(String::as_str).chain([""]) {
                let Some(load) = loads.as_ref().and_then(|l| l.get(name)) else { continue };
                let cpus = self.last.as_ref().and_then(|(then, before)| {
                    let used = load.cpu_ns.checked_sub(before.get(name)?.cpu_ns)?;
                    Some(hundredths(used as f64 / now.duration_since(*then).as_nanos() as f64))
                });
                let ram_gb = hundredths(load.bytes as f64 / f64::from(1 << 30));
                self.used.insert(name.into(), (cpus, Some(ram_gb)));
            }
            self.last = loads.map(|loads| (now, loads));
            if !gpu_ids.is_empty() {
                self.query_gpus();
            }
        }
        let used = |name: &str| self.used.get(name).copied().unwrap_or_default();
        (worker.cpus_used, worker.ram_gb_used) = used("");
        let usage = |(id, (reserved, gpus)): (&String, &(TaskResources, Vec<u32>))| {
            let (cpus_used, ram_gb_used) = used(id);
            let (cpus_reserved, ram_gb_reserved) = (reserved.cpus, reserved.ram_gb);
            (id.clone(), TaskUsage { cpus_used, cpus_reserved, ram_gb_used, ram_gb_reserved, gpus: gpus.clone() })
        };
        worker.task_usage = jobs.iter().map(usage).collect();
        worker.gpu_usage = gpu_ids.iter().map(|id| (*id, self.gpus.get(id).cloned().unwrap_or_default())).collect();
        self.record(worker);
    }

    pub(crate) fn history(&self) -> &LoadHistory {
        &self.history
    }

    fn record(&mut self, worker: &WorkerStatus) {
        let now = Instant::now();
        let (first, last) = self.recorded.unwrap_or((now, now));
        // Extra heartbeats after a job starts or ends would distort the time axis.
        if self.history.count > 0 && now - last < Duration::from_millis(1500) {
            return;
        }
        self.recorded = Some((first, now));
        let average = (now - first).as_millis() / u128::from(self.history.count.max(1));
        self.history.interval_ms = u64::try_from(average).unwrap_or(u64::MAX);
        self.history.count += 1;
        let jobs = worker.task_usage.iter().flat_map(|(id, usage)| {
            [(format!("{id}/CPU"), usage.cpu_percent()), (format!("{id}/RAM"), usage.ram_percent())]
        });
        let gpus = worker.gpu_usage.iter().map(|(id, usage)| (format!("GPU{id}"), usage.sm_percent));
        let own = [("CPU".into(), worker.cpu_percent()), ("RAM".into(), worker.ram_percent())];
        // Series of finished jobs end here.
        let mut before = std::mem::take(&mut self.history.series);
        for (name, percent) in own.into_iter().chain(gpus).chain(jobs) {
            let mut series = before.remove(&name).unwrap_or_default();
            series.push(LoadHistory::encode(percent));
            series.drain(..series.len().saturating_sub(LoadHistory::LENGTH));
            self.history.series.insert(name, series);
        }
    }

    // Collect the answer on a later heartbeat. A slow driver or missing
    // utility must never delay scheduling.
    fn query_gpus(&mut self) {
        if self.query.as_ref().is_some_and(|job| !job.is_finished()) {
            return;
        }
        if let Some(job) = self.query.take() {
            self.gpus = job.join().ok().flatten().map(|text| parse_gpus(&text)).unwrap_or_default();
        }
        self.query = std::thread::Builder::new()
            .spawn(|| {
                let fields = "--query-gpu=index,utilization.gpu,memory.used,memory.total";
                let out = std::process::Command::new("timeout")
                    .args(["-k", "1", "5", "nvidia-smi", fields, "--format=csv,noheader,nounits"])
                    .output()
                    .ok()?;
                out.status.success().then(|| String::from_utf8_lossy(&out.stdout).into_owned())
            })
            .ok();
    }
}

fn parse_gpus(text: &str) -> Gpus {
    let row = |line: &str| {
        let mut cells = line.split(',').map(|cell| cell.trim().parse::<u64>().ok());
        let id = u32::try_from(cells.next()??).ok()?;
        let mut next = || cells.next().flatten();
        Some((id, GpuUsage { sm_percent: next(), vram_mib: next(), vram_total_mib: next() }))
    };
    text.lines().filter_map(row).collect()
}

/// Add up this process and its descendants. A job is everything below the
/// child process that we started in the job's folder.
#[allow(unsafe_code)]
fn process_tree(jobs: &Jobs) -> Option<Loads> {
    use std::{collections::HashMap, fs};

    // Use the PID visible in this procfs, which may belong to an outer namespace.
    let root = fs::read_link("/proc/self").ok()?.to_str()?.parse::<u32>().ok()?;
    let mut children = HashMap::<u32, Vec<_>>::new();
    let mut pending = Vec::new();
    for entry in fs::read_dir("/proc").ok()?.flatten() {
        let Ok(pid) = entry.file_name().to_string_lossy().parse::<u32>() else { continue };
        let Ok(stat) = fs::read(entry.path().join("stat")) else { continue };
        let Some((parent, ticks, pages)) = process_stat(&stat) else { continue };
        let group = if pid == root { &mut pending } else { children.entry(parent).or_default() };
        group.push((pid, ticks, pages, String::new()));
    }
    let hz = u128::try_from(unsafe { libc::sysconf(libc::_SC_CLK_TCK) }).ok()?;
    let page_size = u64::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).ok()?;
    let mut loads = Loads::from([(String::new(), Load::default())]);
    while let Some((pid, ticks, pages, job)) = pending.pop() {
        let cpu_ns = (u128::from(ticks) * 1_000_000_000).checked_div(hz)?;
        // Proportional set size shares the cost of common mappings. Fall back to RSS.
        let pss = fs::read_to_string(format!("/proc/{pid}/smaps_rollup")).ok().and_then(|s| {
            s.lines().find_map(|line| line.strip_prefix("Pss:"))?.split_whitespace().next()?.parse::<u64>().ok()
        });
        let bytes = pss.map_or(pages * page_size, |kb| kb * 1024);
        let mut add = |name: &str| {
            let load = loads.entry(name.into()).or_default();
            load.cpu_ns += cpu_ns;
            load.bytes += bytes;
        };
        add("");
        if !job.is_empty() {
            add(&job);
        }
        for (child, ticks, pages, _) in children.remove(&pid).unwrap_or_default() {
            let started_for = || {
                let folder = fs::read_link(format!("/proc/{child}/cwd")).ok()?;
                folder.file_name()?.to_str().filter(|id| jobs.contains_key(*id)).map(Into::into)
            };
            let job = if pid == root { started_for().unwrap_or_default() } else { job.clone() };
            pending.push((child, ticks, pages, job));
        }
    }
    Some(loads)
}

fn process_stat(stat: &[u8]) -> Option<(u32, u64, u64)> {
    // The command in parentheses can itself contain spaces, ')' and non-UTF8 bytes.
    let tail = std::str::from_utf8(stat.rsplit(|&b| b == b')').next()?).ok()?;
    let mut fields = tail.split_whitespace();
    let parent = fields.nth(1)?.parse().ok()?; // field 4
    // Fields 14-17 include children already reaped by this process.
    let ticks = fields.by_ref().skip(9).take(4).try_fold(0, |sum, s| Some(sum + s.parse::<u64>().ok()?))?;
    let pages = fields.nth(6)?.parse().ok()?; // field 24
    Some((parent, ticks, pages))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentages_compare_use_with_the_budget() {
        let worker = WorkerStatus { cpus_used: Some(2.0), cpus_total: 4, ram_gb_used: Some(1.0), ..Default::default() };
        assert_eq!((worker.cpu_percent(), worker.ram_percent()), (Some(50), None));
        let job = TaskUsage { cpus_used: Some(3.8), cpus_reserved: 2, ..Default::default() };
        assert_eq!((job.cpu_percent(), job.ram_percent()), (Some(190), None));
        assert_eq!(hundredths(3.8449), 3.84);
    }

    #[test]
    fn history_is_short_and_ends_with_its_job() {
        let mut sampler = Sampler::default();
        let mut worker = WorkerStatus { cpus_used: Some(5.7), cpus_total: 10, ..WorkerStatus::default() };
        worker
            .task_usage
            .insert("a".into(), TaskUsage { cpus_used: Some(2.5), cpus_reserved: 1, ..TaskUsage::default() });
        for i in 0..LoadHistory::LENGTH + 50 {
            if i == 340 {
                worker.task_usage.clear();
            }
            sampler.recorded =
                sampler.recorded.and_then(|(first, last)| Some((first, last.checked_sub(Duration::from_secs(2))?)));
            sampler.record(&worker);
            let job = sampler.history().series.get("a/CPU");
            assert_eq!(job.is_some_and(|s| s.ends_with('b') && s.len() == (i + 1).min(LoadHistory::LENGTH)), i < 340);
        }
        let cpu = &sampler.history().series["CPU"];
        assert_eq!((cpu.len(), sampler.history().count), (LoadHistory::LENGTH, 350));
        assert!(cpu.chars().all(|c| LoadHistory::decode(c) == Some(56)));
        assert_eq!(LoadHistory::decode(LoadHistory::encode(None)), None);
        // Too soon after the last one.
        sampler.record(&worker);
        assert_eq!(sampler.history().count, 350);
    }

    #[test]
    fn unsupported_gpu_readings_stay_unknown() {
        let gpus = parse_gpus("0, 93, 4000, 8000\n2, [N/A], 12, 8000\nNo devices were found\n");
        let rows: Vec<_> = gpus.iter().map(|(id, g)| (*id, g.sm_percent, g.vram_mib, g.vram_total_mib)).collect();
        assert_eq!(rows, [(0, Some(93), Some(4000), Some(8000)), (2, None, Some(12), Some(8000))]);
    }

    #[test]
    fn proc_stat_includes_reaped_children_and_handles_unusual_names() {
        let stat = b"101 (job ) \xff) S 98 1 2 3 4 5 6 7 8 9 10 20 30 40 0 0 1 0 123 456 789 0";
        assert_eq!(process_stat(stat), Some((98, 100, 789)));
        assert_eq!(process_stat(b"101 (job) S"), None);
    }
}
