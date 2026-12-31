//! Local worker policy. The server cannot increase the resources offered here.
use std::{collections::BTreeMap, fs, path::Path, process::Command};

use anyhow::{Context, Result, ensure};

use super::placement::{Capacity, Gpu};

#[derive(Clone, Copy, Debug, PartialEq, clap::ValueEnum, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
enum OciRuntime {
    Runc,
    Crun,
    Default,
}

#[derive(Debug, Default, PartialEq, clap::Args, serde::Serialize, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Offer {
    /// Local image with sh for the worker startup check. The server pins each job image.
    #[arg(long)]
    image: Option<String>,
    /// Choose the OCI runtime for jobs and worker checks. Use --runtime default for Podman's configured runtime.
    #[arg(long, value_enum)]
    runtime: Option<OciRuntime>,
    /// CPUs available to jobs (default all but one)
    #[arg(long)]
    cpus: Option<u32>,
    /// Memory available to jobs in GB (default 95%, leaving at least 2 GB)
    #[arg(long)]
    ram_gb: Option<u32>,
    /// Scratch budget in GB. Zero excludes jobs with the default 1 GB request. Omit for no budget on a new worker.
    #[arg(long)]
    scratch_gb: Option<u32>,
    /// Target size in GB for cached files and idle workspaces. Default 10% of the disk, up to 50 GB. Zero disables retention.
    #[arg(long)]
    pub(super) cache_gb: Option<u32>,
    /// Offer NVIDIA GPUs by index (e.g. 0,2). Use auto for all GPUs or none to disable GPUs. Jobs request a count.
    #[arg(long)]
    gpus: Option<String>,
    /// Replace the custom tag list. Repeat --tag for each tag. Commas are literal. The worker keeps automatic tags.
    #[arg(long = "tag")]
    tags: Vec<String>,
    /// Track CPU and RAM reservations without enforcing limits. Jobs can exceed reservations. Add --save to keep limits disabled.
    #[arg(long = "no-enforce-resource-limits")]
    accounting_only: bool,
    /// Require CPU and RAM limits. Add --save to enforce limits on future starts.
    #[arg(long = "enforce-resource-limits", conflicts_with = "accounting_only")]
    #[serde(skip)]
    enforce: bool,
    /// Start from defaults, then apply the supplied options. Add --save to replace saved settings.
    #[arg(long)]
    #[serde(skip)]
    reset: bool,
}

impl Offer {
    pub fn resolve(mut self, folder: &Path) -> Result<Self> {
        let path = folder.join("settings.json");
        if !self.reset && path.try_exists()? {
            let base: Self = serde_json::from_slice(&fs::read(path)?)?;
            self.image = self.image.or(base.image);
            self.runtime = self.runtime.or(base.runtime);
            self.cpus = self.cpus.or(base.cpus);
            self.ram_gb = self.ram_gb.or(base.ram_gb);
            self.scratch_gb = self.scratch_gb.or(base.scratch_gb);
            self.cache_gb = self.cache_gb.or(base.cache_gb);
            self.gpus = self.gpus.or(base.gpus);
            if self.tags.is_empty() {
                self.tags = base.tags;
            }
            self.accounting_only |= base.accounting_only && !self.enforce;
        }
        ensure!(self.tags.iter().all(|tag| !tag.trim().is_empty()), "a worker tag cannot be empty");
        Ok(self)
    }

    pub fn save(&self, folder: &Path) -> Result<()> {
        let mut tmp = tempfile::NamedTempFile::new_in(folder)?;
        serde_json::to_writer_pretty(&mut tmp, self)?;
        tmp.as_file().sync_all()?;
        tmp.persist(folder.join("settings.json"))?;
        Ok(())
    }

    pub fn image(&self) -> String {
        self.image.clone().unwrap_or_else(|| "localhost/podly-base".into())
    }

    pub fn runtime(&self) -> Option<&'static str> {
        match self.runtime? {
            OciRuntime::Runc => Some("runc"),
            OciRuntime::Crun => Some("crun"),
            OciRuntime::Default => None,
        }
    }

    pub fn capacity(&self) -> Result<Capacity> {
        let available = u32::try_from(std::thread::available_parallelism()?.get())?;
        let info = fs::read_to_string("/proc/meminfo")?;
        let kib: u64 = info
            .lines()
            .find_map(|line| line.strip_prefix("MemTotal:")?.split_whitespace().next()?.parse().ok())
            .context("cannot measure memory")?;
        let total = u32::try_from(kib * 1024 / 1_000_000_000)?;
        let cpus = self.cpus.unwrap_or_else(|| available.saturating_sub(1).max(1));
        let ram_gb = self.ram_gb.unwrap_or_else(|| (total * 95 / 100).min(total.saturating_sub(2)).max(1));
        ensure!((1..=available).contains(&cpus), "use --cpus 1 to {available} on this machine");
        ensure!((1..=total).contains(&ram_gb), "use --ram-gb 1 to {total} on this machine");
        let devices = devices(self.gpus.as_deref().unwrap_or("none"))?;
        let mut tags: std::collections::BTreeSet<_> = self.tags.iter().cloned().collect();
        tags.insert(std::env::consts::ARCH.into());
        tags.insert(if devices.is_empty() { "cpu" } else { "gpu" }.into());
        #[cfg(target_arch = "x86_64")]
        {
            if std::is_x86_feature_detected!("avx2") {
                tags.insert("avx2".into());
            }
            if std::is_x86_feature_detected!("avx512f") {
                tags.insert("avx512".into());
            }
        }
        let enforced = !self.accounting_only;
        if enforced {
            ensure!(
                Path::new("/sys/fs/cgroup/cgroup.controllers").exists(),
                "rootless CPU and RAM limits require cgroups v2. Use --no-enforce-resource-limits to allow jobs to exceed reservations"
            );
        } else {
            eprintln!("Warning: CPU and RAM reservations are not enforced. Jobs can use all host CPUs and RAM.");
        }
        Ok(Capacity { cpus, ram_gb, scratch_gb: self.scratch_gb, devices, tags, enforced })
    }
}

fn devices(select: &str) -> Result<BTreeMap<u32, Gpu>> {
    if select == "none" {
        return Ok(BTreeMap::new());
    }
    let out = Command::new("nvidia-smi")
        .args(["--query-gpu=index,name,memory.total", "--format=csv,noheader,nounits"])
        .output()
        .context("cannot list GPUs with nvidia-smi")?;
    ensure!(out.status.success(), "nvidia-smi could not list GPUs");
    let mut all = BTreeMap::new();
    for line in std::str::from_utf8(&out.stdout)?.lines() {
        let mut fields = line.split(',').map(str::trim);
        let index = fields.next().context("missing GPU index")?.parse()?;
        let model = fields.next().context("missing GPU model")?.to_owned();
        let memory_mib = fields.next().context("missing GPU memory")?.parse()?;
        all.insert(index, Gpu { model, memory_mib });
    }
    if select == "auto" {
        return Ok(all);
    }
    select
        .split(',')
        .map(|n| {
            let index = n.parse()?;
            Ok((index, all.remove(&index).with_context(|| format!("unknown or repeated GPU {index}"))?))
        })
        .collect()
}

#[test]
fn the_worker_can_restore_podmans_runtime_without_resetting_capacity() -> Result<()> {
    let root = tempfile::tempdir()?;
    let dir = root.path();
    let saved = || Offer::default().resolve(dir);
    assert_eq!(saved()?.runtime(), None);
    Offer { runtime: Some(OciRuntime::Runc), cpus: Some(3), ..Default::default() }.save(dir)?;
    let with = |runtime| Offer { runtime: Some(runtime), ..Default::default() }.resolve(dir);
    assert_eq!(with(OciRuntime::Crun)?.runtime(), Some("crun"));
    assert_eq!(with(OciRuntime::Default)?.runtime(), None);
    assert_eq!(Offer { reset: true, ..Default::default() }.resolve(dir)?.runtime(), None);
    assert_eq!(saved()?.runtime(), Some("runc"));
    with(OciRuntime::Default)?.save(dir)?;
    assert_eq!(saved()?.runtime(), None);
    assert_eq!(saved()?.cpus, Some(3));
    Ok(())
}

#[test]
fn enforcing_again_only_changes_saved_settings_with_save() -> Result<()> {
    let root = tempfile::tempdir()?;
    let dir = root.path();
    Offer { accounting_only: true, cpus: Some(3), ..Default::default() }.save(dir)?;
    let enforced = Offer { enforce: true, ..Default::default() }.resolve(dir)?;
    assert!(!enforced.accounting_only);
    assert!(Offer::default().resolve(dir)?.accounting_only);
    enforced.save(dir)?;
    assert!(!Offer::default().resolve(dir)?.accounting_only);
    assert_eq!(Offer::default().resolve(dir)?.cpus, Some(3));
    let reset = Offer { reset: true, ..Default::default() }.resolve(dir)?;
    assert_eq!(reset.cpus, None);
    assert_eq!(Offer::default().resolve(dir)?.cpus, Some(3));
    reset.save(dir)?;
    assert_eq!(Offer::default().resolve(dir)?, Offer::default());
    Ok(())
}
