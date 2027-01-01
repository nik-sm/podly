//! Check the configured account without opening the live server database or worker journal.
use super::*;
use crate::cluster::{files::almost_full, images, resources::Offer, store};

#[derive(Serialize)]
struct Check {
    name: &'static str,
    ok: bool,
    detail: String,
}

pub(super) fn local_server(client: &mut Client, dir: &Path) -> Result<Vec<Worker>> {
    const GUIDANCE: &str = "Run podly cluster doctor on the server or podly worker doctor on a worker";
    ensure!(dir.join("server.db").is_file(), "no local server database. {GUIDANCE}");
    let Reply::Workers(workers) = client.ask(&Request::Doctor).context(GUIDANCE)?.0 else {
        bail!("unexpected server response to server check")
    };
    Ok(workers)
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
    let mut client = if worker { Client::open(&dir) } else { Client::open(&root.join("client")) };
    let server = (|| {
        let c = client.as_mut().map_err(|e| anyhow::anyhow!("{e:#}"))?;
        let workers = if worker { c.workers()? } else { local_server(c, &dir)? };
        let online = workers.iter().filter(|w| w.online).count();
        let accepting = workers.iter().filter(|w| w.online && w.capacity.is_some()).count();
        Ok(format!("server {} reachable, {} online, {accepting} accepting jobs", c.0.server, counted(online, "worker")))
    })();
    let reachable = server.is_ok();
    report("server", server);
    let mut storage = None;
    if reachable && let Ok(c) = client.as_mut() {
        let default = c.ask(&Request::Storage).and_then(|(reply, _)| match reply {
            Reply::Storage { image, shared, .. } => {
                storage = Some((image.clone(), shared));
                Ok(image)
            }
            _ => bail!("unexpected server response to storage query"),
        });
        report("default image", default);
    }
    let (label, unit) =
        if worker { ("worker service", services::WORKER) } else { ("server service", services::SERVER) };
    report(label, services::status(state, unit));
    report(
        "shared volume",
        (|| {
            let config = if worker {
                let member = &client.as_ref().ok().context("no worker registration")?.0;
                dir.join(format!("volume-{}.json", member.id()))
            } else {
                dir.join("volume.json")
            };
            let volume = Volume::load(&config)?;
            if worker {
                let (_, shared) = storage.as_ref().context("cannot check the server's shared storage settings")?;
                Volume::check_registration(volume.as_ref(), shared.as_ref().map(|(id, _)| id.as_str()))?;
            }
            let Some(volume) = volume else { return Ok("disabled".into()) };
            volume.check()?;
            Ok(format!("{} available", volume.path.display()))
        })(),
    );
    let pinned = storage.map(|(image, _)| image);
    if worker {
        report(
            "local registration",
            if dir.join("journal.db").is_file() && client.is_ok() {
                Ok("worker has joined a cluster".into())
            } else {
                Err(anyhow::anyhow!("this machine has no worker registration. Run podly cluster join"))
            },
        );
        let offer = Offer::default().resolve(&dir);
        let capacity = offer.as_ref().map_err(|e| anyhow::anyhow!("{e:#}")).and_then(Offer::capacity);
        let devices: Vec<_> = capacity.iter().flat_map(|c| c.devices.keys().copied()).collect();
        let enforced = capacity.as_ref().is_ok_and(|c| c.enforced);
        report(
            "saved settings",
            capacity.map(|c| {
                format!(
                    "{}, {} GB RAM, {} scratch, {}, tags {}, {}",
                    counted(c.cpus, "CPU"),
                    c.ram_gb,
                    c.scratch_gb.map_or_else(|| "unbudgeted".to_owned(), |gb| format!("{gb} GB")),
                    counted(c.devices.len(), "GPU"),
                    c.display_tags(),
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
                    oci_runtime: offer.runtime(),
                    enforced,
                    volume: None,
                    podly: std::env::current_exe()?,
                };
                check.check(devices.iter().copied()).context(
                    "worker check failed with the saved settings. The running worker may use different settings",
                )?;
                let limits = if enforced { "enforced" } else { "disabled" };
                Ok(format!(
                    "offline test passed for saved settings (runtime {}, {}, CPU and RAM limits {limits}). \
                     See podly cluster workers for live capacity",
                    offer.runtime().unwrap_or("default"),
                    counted(devices.len(), "GPU")
                ))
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
                if let Some(id) = pinned {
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
