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
        let devices = self.matching_gpus(r);
        (devices.len() == r.gpus as usize).then_some(devices)
    }

    fn matching_gpus(&self, r: &Request) -> Vec<u32> {
        self.left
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
            .take(r.gpus as usize)
            .collect()
    }

    /// Keep whatever part of the request is free now. Recompute on each
    /// worker report, so newly freed resources go to the waiting job first.
    pub(super) fn reserve(&mut self, r: &Request) {
        if r.exclusive {
            // Only an assignment sets the exclusive flag.
            self.left.cpus = 0;
            self.left.ram_gb = 0;
            self.left.scratch_gb = self.left.scratch_gb.map(|_| 0);
            self.left.devices.clear();
        } else {
            self.hold(r, &self.matching_gpus(r));
        }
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
            cpus: 4,
            ram_gb: 4,
            scratch_gb: Some(4),
            devices: [(2, gpu.clone()), (5, gpu)].into(),
            ..Default::default()
        };
        let request = |id| Request {
            cpus: 1 + u32::from(id == 6),
            ram_gb: 1 + u32::from(id == 7),
            scratch_gb: 1 + u32::from(id == 4),
            gpus: u32::from(id <= 3) + u32::from(id == 2),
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
                    let devices: Vec<_> = gpu.by_ref().take(request(id).gpus as usize).collect();
                    free.hold(&request(id), &devices);
                }
                let unused: BTreeSet<_> = gpu.collect();
                // Zero means no reservation. Otherwise compare every later
                // request with the budget including the protected job.
                for reserved in 0..=7 {
                    if held.contains(&reserved) {
                        continue;
                    }
                    let mut room = free.clone();
                    let mut demand = held.clone();
                    if reserved != 0 {
                        room.reserve(&request(reserved));
                        demand.push(reserved);
                    }
                    for id in reserved + 1..=8 {
                        if held.contains(&id) {
                            continue;
                        }
                        let fits = id != 8
                            && !demand.contains(&5)
                            && (id != 5 || demand.is_empty())
                            && [4, 6, 7].into_iter().all(|extra| {
                                demand.len() + 1 + usize::from(id == extra || demand.contains(&extra)) <= 4
                            })
                            && (id > 3 || demand.iter().map(|&x| request(x).gpus).sum::<u32>() + request(id).gpus <= 2);
                        let found = room.allocate("oak", &request(id));
                        assert_eq!(found.is_some(), fits, "demand={demand:?} request={id}");
                        if let Some(ids) = found {
                            assert_eq!(ids.len(), request(id).gpus as usize);
                            assert!(ids.iter().all(|id| unused.contains(id)));
                        }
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
    assert!(!free.clone().permits(&request, &[0]));

    // Hold the remaining matching GPU without blocking the other model.
    free.reserve(&Request { gpus: 2, ..request.clone() });
    assert_eq!(free.allocate("oak", &request), None);
    assert_eq!(free.allocate("oak", &Request { gpus: 1, ..Default::default() }), Some(vec![5]));
}

#[test]
fn an_exclusive_reservation_leaves_no_room_for_other_jobs() {
    let mut free = Capacity {
        cpus: 4,
        ram_gb: 8,
        scratch_gb: Some(5),
        devices: [(1, Gpu { model: "L4".into(), memory_mib: 23000 })].into(),
        enforced: true,
        ..Default::default()
    }
    .free();
    free.reserve(&Request { exclusive: true, ..Default::default() });
    assert!(!free.exclusive);
    assert!(free.left.enforced && free.left.devices.is_empty());
    assert_eq!((free.left.cpus, free.left.ram_gb, free.left.scratch_gb), (0, 0, Some(0)));
    assert!(free.allocate("oak", &Request::default()).is_none());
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
