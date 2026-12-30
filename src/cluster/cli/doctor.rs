//! Check the configured account without opening the live server database or worker journal.
use super::*;
use crate::cluster::{files::almost_full, images, resources::Offer, store};

#[derive(Serialize)]
struct Check {
    name: &'static str,
    ok: bool,
    detail: String,
}

pub(super) fn run(state: &Path, worker: bool, json: bool) -> Result<i32> {
    let mut checks = vec![];
    let mut report = |name, result: Result<String>| {
        let ok = result.is_ok();
        let detail = result.unwrap_or_else(|e| format!("{e:#}"));
        checks.push(Check { name, ok, detail });
    };
    let root = state.join("cluster");
    let dir = root.join(if worker { "worker" } else { "server" });
    report(
        "storage",
        (|| {
            let local = if dir.exists() { &dir } else { state };
            store::local(local)?;
            ensure!(!almost_full(local)?, "free space is low on {}", local.display());
            tempfile::tempfile_in(local).context("local storage must be writable")?;
            Ok(format!("{} is writable and has enough space", local.display()))
        })(),
    );
    let mut client = Client::open(&root.join("client"));
    report(
        "server",
        (|| {
            let c = client.as_mut().map_err(|e| anyhow::anyhow!("{e:#}"))?;
            let workers = c.workers()?;
            let online = workers.iter().filter(|w| w.online).count();
            Ok(format!("{} reachable, {online} online workers", c.0.server))
        })(),
    );
    let default = (|| {
        let c = client.as_mut().map_err(|e| anyhow::anyhow!("{e:#}"))?;
        let Reply::ImageId(id) = c.ask(&Request::DefaultImage)?.0 else { bail!("unexpected answer") };
        Ok(id)
    })();
    let pinned = default.as_ref().ok().cloned();
    report("default image", default);
    let unit = if worker { services::WORKER } else { services::SERVER };
    report("service", services::status(state, unit));
    report(
        "shared volume",
        (|| {
            let config = if worker { dir.join("current-volume.json") } else { dir.join("volume.json") };
            let Some(volume) = Volume::load(&config)? else {
                return Ok("disabled".into());
            };
            volume.check()?;
            Ok(format!("{} available", volume.path.display()))
        })(),
    );
    if worker {
        let offer = Offer::default().resolve(&dir);
        let capacity = offer.as_ref().map_err(|e| anyhow::anyhow!("{e:#}")).and_then(Offer::capacity);
        let enforced = capacity.as_ref().is_ok_and(|c| c.enforced);
        report(
            "worker settings",
            capacity.map(|c| {
                format!(
                    "{} CPUs, {} GB RAM, {} GPUs, {}",
                    c.cpus,
                    c.ram_gb,
                    c.devices.len(),
                    if c.enforced {
                        "CPU and RAM enforcement requested"
                    } else {
                        "accounting only, limits not enforced"
                    }
                )
            }),
        );
        report(
            "Podman",
            (|| {
                let offer = offer?;
                let mut image = offer.image();
                if image == "localhost/podly-base" && images::local(&image).is_err() {
                    image = images::hash(&pinned.context("no server image available")?)?.to_string();
                }
                images::local(&image)?;
                let temp = tempfile::tempdir_in(state)?;
                let check = container::Containers {
                    folder: temp.path().into(),
                    image,
                    enforced,
                    volume: None,
                    podly: std::env::current_exe()?,
                };
                check.check().context("test container failed. Check Podman and cgroup delegation. Use --accounting-only if enforcement is unavailable")?;
                Ok(if enforced {
                    "offline test passed with CPU and RAM limits"
                } else {
                    "offline test passed without CPU and RAM limits"
                }
                .into())
            })(),
        );
    } else {
        report(
            "Podman",
            (|| {
                let out = std::process::Command::new("podman")
                    .args(["info", "--format", "{{.Host.Security.Rootless}}"])
                    .output()?;
                ensure!(
                    out.status.success() && out.stdout.trim_ascii() == b"true",
                    "rootless Podman is required. {}",
                    String::from_utf8_lossy(&out.stderr)
                );
                if dir.join("server.db").exists()
                    && let Some(id) = pinned
                {
                    images::local(images::hash(&id)?)?;
                }
                Ok("rootless Podman available".into())
            })(),
        );
    }
    if json {
        println!("{}", serde_json::to_string(&checks)?);
    } else {
        for item in &checks {
            println!("{:<6} {:<18} {}", if item.ok { "ok" } else { "error" }, item.name, item.detail);
        }
    }
    Ok(i32::from(checks.iter().any(|c| !c.ok)))
}
