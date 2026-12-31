//! The server and the worker apply the same resource checks. Account for
//! grants, including jobs still fetching inputs and jobs of an older server.
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

pub const GRACE: Duration = Duration::from_secs(30);

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, clap::Args)]
#[serde(deny_unknown_fields, default)]
pub struct Request {
    /// Number of CPUs to reserve
    #[arg(long, value_parser=clap::value_parser!(u32).range(1..), default_value_t=Request::default().cpus)]
    pub cpus: u32,
    /// Memory to reserve in GB
    #[arg(long, value_parser=clap::value_parser!(u32).range(1..), default_value_t=Request::default().ram_gb)]
    pub ram_gb: u32,
    /// Reserve local scratch space in GB on workers with a scratch budget (no quota)
    #[arg(long, default_value_t=Request::default().scratch_gb)]
    pub scratch_gb: u32,
    /// Number of whole GPUs to reserve. A worker uses --gpus to select indices.
    #[arg(long, default_value_t=Request::default().gpus)]
    pub gpus: u32,
    /// Match the full model from podly cluster workers --json (case-insensitive, NVIDIA prefix optional)
    #[arg(long)]
    pub gpu_model: Option<String>,
    /// Minimum memory in GB on each GPU
    #[arg(long)]
    pub gpu_memory_gb: Option<u32>,
    /// Run on this worker only
    #[arg(long)]
    pub worker: Option<String>,
    /// Require one tag on the worker. Repeat --tag for each tag. Commas are literal.
    #[arg(long = "tag")]
    pub tags: Vec<String>,
    /// Keep other jobs off the worker for the duration of this job
    #[arg(long)]
    pub exclusive: bool,
}

impl Default for Request {
    fn default() -> Self {
        Self {
            cpus: 1,
            ram_gb: 4,
            scratch_gb: 1,
            gpus: 0,
            gpu_model: None,
            gpu_memory_gb: None,
            worker: None,
            tags: vec![],
            exclusive: false,
        }
    }
}

impl Request {
    pub fn check(&self) -> Result<()> {
        ensure!(self.cpus > 0 && self.ram_gb > 0, "request at least one CPU and 1 GB of RAM");
        ensure!(
            self.gpus > 0 || (self.gpu_model.is_none() && self.gpu_memory_gb.is_none()),
            "GPU requirements need --gpus N"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Gpu {
    pub model: String,
    pub memory_mib: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Capacity {
    pub cpus: u32,
    pub ram_gb: u32,
    pub scratch_gb: Option<u32>,
    pub devices: BTreeMap<u32, Gpu>,
    pub tags: BTreeSet<String>,
    pub enforced: bool,
}

impl Capacity {
    pub fn free(&self) -> Free {
        Free { left: self.clone(), busy: false, exclusive: false }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Free {
    #[serde(rename = "resources")]
    pub(super) left: Capacity,
    busy: bool,
    pub(super) exclusive: bool,
}

pub(super) fn available<'a>(capacity: &Capacity, held: impl IntoIterator<Item = &'a super::Job>) -> Result<Free> {
    let mut free = capacity.free();
    for job in held {
        let spec: super::container::Spec = serde_json::from_str(&job.spec)?;
        free.hold(&spec.resources, &job.devices);
    }
    Ok(free)
}

impl Free {
    pub fn allocate(&self, worker: &str, r: &Request) -> Option<Vec<u32>> {
        if r.worker.as_deref().is_some_and(|w| w != worker)
            || !r.tags.iter().all(|tag| self.left.tags.contains(tag))
            || self.exclusive
            || (self.busy && r.exclusive)
            || r.cpus > self.left.cpus
            || r.ram_gb > self.left.ram_gb
            || self.left.scratch_gb.is_some_and(|gb| gb < r.scratch_gb)
        {
            return None;
        }
        let count = usize::try_from(r.gpus).ok()?;
        let devices: Vec<_> = self
            .left
            .devices
            .iter()
            .filter(|(_, gpu)| {
                let model = gpu.model.strip_prefix("NVIDIA ").unwrap_or(&gpu.model);
                r.gpu_model
                    .as_ref()
                    .is_none_or(|name| name.eq_ignore_ascii_case(model) || name.eq_ignore_ascii_case(&gpu.model))
                    && gpu.memory_mib.saturating_mul(1 << 20)
                        >= u64::from(r.gpu_memory_gb.unwrap_or_default()) * 1_000_000_000
            })
            .map(|(&id, _)| id)
            .take(count)
            .collect();
        (devices.len() == count).then_some(devices)
    }

    pub fn permits(mut self, r: &Request, assigned: &[u32]) -> bool {
        self.left.devices.retain(|id, _| assigned.contains(id));
        self.allocate("", r).as_deref() == Some(assigned)
    }

    pub fn hold(&mut self, r: &Request, devices: &[u32]) {
        self.busy = true;
        self.exclusive |= r.exclusive;
        self.left.cpus = self.left.cpus.saturating_sub(r.cpus);
        self.left.ram_gb = self.left.ram_gb.saturating_sub(r.ram_gb);
        if let Some(left) = &mut self.left.scratch_gb {
            *left = left.saturating_sub(r.scratch_gb);
        }
        for id in devices {
            self.left.devices.remove(id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn every_placement_in_a_small_cluster_matches_the_model() {
        let gpu = Gpu { model: "NVIDIA L4".into(), memory_mib: 23000 };
        let offer = Capacity {
            cpus: 3,
            ram_gb: 3,
            scratch_gb: Some(3),
            devices: [(2, gpu.clone()), (5, gpu)].into(),
            ..Default::default()
        };
        let request = |id| Request {
            cpus: 1 + u32::from(id == 6),
            ram_gb: 1 + u32::from(id == 7),
            scratch_gb: 1 + u32::from(id == 4),
            gpus: u32::from(id <= 3),
            exclusive: id == 5,
            worker: (id == 8).then(|| "elm".into()),
            ..Default::default()
        };
        // All subsets of running jobs, including both possible surviving GPUs.
        for mask in 0..128 {
            let held: Vec<_> = (1..8).filter(|i| mask & (1 << (i - 1)) != 0).collect();
            for order in [[2, 5], [5, 2]] {
                let mut free = offer.free();
                let mut gpu = order.into_iter();
                for &id in &held {
                    let devices = if id <= 3 { gpu.next().into_iter().collect() } else { vec![] };
                    free.hold(&request(id), &devices);
                }
                let unused: BTreeSet<_> = gpu.collect();
                for id in 1..=8 {
                    if held.contains(&id) {
                        continue;
                    }
                    let fits = id != 8
                        && !held.contains(&5)
                        && (id != 5 || held.is_empty())
                        && [4, 6, 7]
                            .into_iter()
                            .all(|extra| held.len() + 1 + usize::from(id == extra || held.contains(&extra)) <= 3)
                        && (id > 3 || !unused.is_empty());
                    let found = free.allocate("oak", &request(id));
                    assert_eq!(found.is_some(), fits, "held={held:?} request={id}");
                    if let Some(ids) = found {
                        assert_eq!(ids.len(), usize::from(id <= 3));
                        assert!(ids.iter().all(|id| unused.contains(id)));
                    }
                }
            }
        }
    }
}

#[test]
fn only_matching_and_available_gpus_may_reach_a_job() {
    let gpu = |model: &str, memory_mib| Gpu { model: model.into(), memory_mib };
    let capacity = Capacity {
        cpus: 8,
        ram_gb: 32,
        devices: [(0, gpu("NVIDIA L4", 23000)), (2, gpu("NVIDIA L4", 23000)), (5, gpu("2080 Super", 8192))].into(),
        ..Default::default()
    };
    let request = Request { gpus: 1, gpu_model: Some("L4".into()), gpu_memory_gb: Some(20), ..Default::default() };
    assert!(capacity.free().permits(&request, &[2]));
    for wrong in [&[5][..], &[0, 2], &[3], &[]] {
        assert!(!capacity.free().permits(&request, wrong));
    }
    let mut free = capacity.free();
    free.hold(&request, &[0]);
    assert_eq!(free.allocate("oak", &request), Some(vec![2]));
    assert!(!free.permits(&request, &[0]));
}

#[test]
fn invalid_requests_and_gpu_requirements_have_separate_checks() {
    for r in [
        Request { cpus: 0, ..Default::default() },
        Request { ram_gb: 0, ..Default::default() },
        Request { gpu_model: Some("A".into()), ..Default::default() },
        Request { gpu_memory_gb: Some(4), ..Default::default() },
    ] {
        assert!(r.check().is_err());
    }
    let c = Capacity {
        cpus: 1,
        ram_gb: 4,
        devices: [(0, Gpu { model: "NVIDIA L4".into(), memory_mib: 953 })].into(),
        ..Default::default()
    };
    for (model, gb, fits) in [("l4", 1, false), ("OTHER", 0, false), ("l4", 0, true)] {
        let r = Request { gpus: 1, gpu_model: Some(model.into()), gpu_memory_gb: Some(gb), ..Default::default() };
        assert!(r.check().is_ok());
        assert_eq!(c.free().allocate("x", &r).is_some(), fits);
    }
    let r = Request { tags: vec!["large".into()], ..Default::default() };
    assert!(c.free().allocate("x", &r).is_none());
}
