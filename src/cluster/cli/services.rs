//! Per-user systemd units. Leave unrelated units, job records and settings alone.
use std::process::{Command, Stdio};

use super::*;

pub(super) const SERVER: &str = "podly-server.service";
pub(super) const WORKER: &str = "podly-worker.service";

fn unit_path(unit: &str) -> Result<PathBuf> {
    let config = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".config")))
        .context("cannot find the systemd user directory")?;
    Ok(config.join("systemd/user").join(unit))
}

fn owner(state: &Path) -> Result<String> {
    Ok(format!("# Podly service for {}\n", super::super::digest(state.canonicalize()?.as_os_str().as_encoded_bytes())))
}

pub(super) fn installed(state: &Path, unit: &str) -> Result<bool> {
    let path = unit_path(unit)?;
    if !path.try_exists()? {
        return Ok(false);
    }
    ensure!(
        path.symlink_metadata()?.is_file() && fs::read_to_string(&path)?.starts_with(&owner(state)?),
        "{} belongs to another installation. Leave the file in place",
        path.display()
    );
    Ok(true)
}

fn quoted(value: &str) -> Result<String> {
    ensure!(!value.contains(char::is_control), "control characters are not supported in service arguments");
    let value = value.replace('\\', "\\\\").replace('"', "\\\"").replace('%', "%%");
    Ok(format!("\"{value}\""))
}

fn contents(state: &Path, unit: &str, args: &[&str]) -> Result<String> {
    let binary = std::env::current_exe()?;
    let program = quoted(binary.to_str().context("invalid executable path")?)?;
    let state_dir = state.canonicalize()?;
    let setting = quoted(&format!("PODLY_STATE_DIR={}", state_dir.to_str().context("invalid state directory")?))?;
    let args = args.iter().map(|s| quoted(s)).collect::<Result<Vec<_>>>()?.join(" ");
    // The ':' prefix prevents systemd from expanding environment variables in arguments.
    Ok(format!(
        "{}[Unit]
Description=Podly {unit}

[Service]
Environment={setting}
ExecStart=:{program} {args}
Restart=on-failure
RestartSec=5

[Install]
WantedBy=default.target
",
        owner(state)?
    ))
}

fn ctl(args: &[&str]) -> Result<Vec<u8>> {
    let out = Command::new("systemctl").arg("--user").args(args).output().context("cannot run systemctl --user")?;
    ensure!(
        out.status.success(),
        "systemctl --user {} failed. {}",
        args.join(" "),
        String::from_utf8_lossy(&out.stderr).trim()
    );
    Ok(out.stdout)
}

fn uid() -> Result<String> {
    let out = Command::new("id").arg("-u").output()?;
    Ok(std::str::from_utf8(out.stdout.trim_ascii())?.parse::<u32>()?.to_string())
}

pub(super) fn linger() -> Result<bool> {
    let out = Command::new("loginctl").args(["show-user", &uid()?, "--property=Linger", "--value"]).output()?;
    ensure!(out.status.success(), "cannot check linger. {}", String::from_utf8_lossy(&out.stderr).trim());
    match out.stdout.trim_ascii() {
        b"yes" => Ok(true),
        b"no" => Ok(false),
        _ => bail!("loginctl did not report linger"),
    }
}

fn change_linger(action: &str) -> Result<()> {
    let out = Command::new("loginctl").args(["--no-ask-password", action, &uid()?]).stdin(Stdio::null()).output()?;
    ensure!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr).trim());
    Ok(())
}

fn enable_linger(state: &Path) -> Result<()> {
    if linger()? {
        return Ok(());
    }
    eprintln!(
        "Enabling linger for this account. The systemd user manager will start at boot and keep user services running after logout."
    );
    change_linger("enable-linger")?;
    fs::write(state.join("cluster/enabled-linger"), [])?;
    Ok(())
}

pub(super) fn server_active(state: &Path) -> Result<bool> {
    Ok(installed(state, SERVER)? && ctl(&["is-active", SERVER]).is_ok())
}

pub(super) fn install(state: &Path, unit: &str, args: &[&str], prepare: impl FnOnce() -> Result<()>) -> Result<String> {
    let path = unit_path(unit)?;
    let text = contents(state, unit, args)?;
    let exists = installed(state, unit)?;
    if exists {
        ensure!(
            fs::read_to_string(&path)? == text,
            "{} has different settings. Run podly cluster uninstall-services before changing service arguments",
            path.display()
        );
    }
    // Check the manager before saving a shared volume or routing worker starts to a new unit.
    ctl(&["show", "--property=Version"])?;
    prepare()?;
    if !exists {
        let dir = path.parent().context("missing systemd directory")?;
        fs::create_dir_all(dir)?;
        let mut new = tempfile::NamedTempFile::new_in(dir)?;
        new.write_all(text.as_bytes())?;
        new.persist_noclobber(&path)?;
    }
    // Separate enable from start. A failed enable can leave links on disk,
    // while a failed start can mean the manager lost the reply.
    let reloaded = ctl(&["daemon-reload"]);
    let tried_enable = reloaded.is_ok();
    let enabled = reloaded.and_then(|_| ctl(&["enable", unit]));
    let tried_start = enabled.is_ok();
    if let Err(error) = enabled.and_then(|_| ctl(&["start", unit])) {
        if exists {
            return Err(error);
        }
        if tried_start
            && !ctl(&["show", "--property=ActiveState", "--value", unit])
                .is_ok_and(|state| matches!(state.trim_ascii(), b"inactive" | b"failed"))
        {
            return Err(error.context(format!(
                "could not confirm that {unit} stopped. Kept the unit file. Check systemctl --user status {unit}"
            )));
        }
        if tried_enable && let Err(e) = ctl(&["disable", unit]) {
            eprintln!("Warning: {e:#}. Check systemctl --user is-enabled {unit}.");
        }
        fs::remove_file(&path).with_context(|| format!("{error:#}. Could not remove {}", path.display()))?;
        let _ = ctl(&["daemon-reload"]);
        return Err(error);
    }
    if let Err(e) = enable_linger(state) {
        eprintln!(
            "Warning: {e:#}. User services may not start at boot or stay active after logout. Ask an administrator to run sudo loginctl enable-linger \"$USER\"."
        );
    }
    Ok(format!("Installed {unit}. Read logs with journalctl --user -u {unit}"))
}

pub(super) fn start() -> Result<()> {
    ctl(&["start", WORKER])?;
    Ok(())
}

pub(super) fn status(state: &Path, unit: &str) -> Result<String> {
    if !installed(state, unit)? {
        return Ok(format!("{unit} is not installed"));
    }
    ctl(&["is-enabled", unit])?;
    // An operator can take the worker out of service without an error.
    let stopped = unit == WORKER && super::super::work::stopped(&state.join("cluster/worker"))?;
    if !stopped {
        ctl(&["is-active", unit])?;
    }
    ensure!(linger()?, "linger is off for {unit}. Ask an administrator to enable linger for this user");
    Ok(if stopped {
        format!("{unit} enabled and stopped on request. Run podly worker start to resume")
    } else {
        format!("{unit} enabled and active, linger on")
    })
}

pub(super) fn uninstall(state: &Path, disable_linger: bool) -> Result<()> {
    let marker = state.join("cluster/enabled-linger");
    ensure!(!disable_linger || marker.try_exists()?, "Podly has no record of enabling linger for this account");
    for unit in [WORKER, SERVER] {
        if installed(state, unit)? {
            ctl(&["disable", "--now", unit])?;
            fs::remove_file(unit_path(unit)?)?;
            ctl(&["daemon-reload"])?;
            println!("Removed {unit}. Podly kept the local data and settings.");
        }
    }
    if disable_linger {
        change_linger("disable-linger")?;
        fs::remove_file(marker)?;
    } else if marker.try_exists()? {
        println!(
            "Linger remains enabled for this account. To disable linger, run podly cluster uninstall-services --disable-linger."
        );
    }
    Ok(())
}

#[test]
fn literal_service_arguments() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let text = contents(dir.path(), SERVER, &["a%h $NAME", r#"a"b\c"#])?;
    assert!(text.contains("ExecStart=:"));
    assert!(text.contains(r#""a%%h $NAME" "a\"b\\c""#));
    assert!(quoted("foo\nExecStart=bar").is_err());
    Ok(())
}
