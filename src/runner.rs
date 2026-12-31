use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
};

use anyhow::{Context, Result, bail, ensure};

use crate::output::notice;

/// Fluent builder for subprocess argument lists.
#[derive(Debug, Clone, Default)]
pub struct ArgList(Vec<String>);

impl ArgList {
    pub fn new() -> Self {
        Self(Vec::new())
    }

    pub fn push(&mut self, val: impl Into<String>) -> &mut Self {
        self.0.push(val.into());
        self
    }

    pub fn kv(&mut self, flag: &str, val: impl std::fmt::Display) -> &mut Self {
        self.push(flag).push(val.to_string())
    }

    pub fn env(&mut self, entry: impl std::fmt::Display) -> &mut Self {
        self.kv("-e", entry)
    }

    pub fn vol(&mut self, src: &Path, dst: impl std::fmt::Display, mode: &str) -> &mut Self {
        self.kv("-v", format!("{}:{dst}:{mode}", src.display()))
    }

    pub fn extend_str(&mut self, items: impl IntoIterator<Item = impl Into<String>>) -> &mut Self {
        self.0.extend(items.into_iter().map(Into::into));
        self
    }

    pub fn refs(&self) -> Vec<&str> {
        self.0.iter().map(String::as_str).collect()
    }
}

#[derive(Debug, Clone)]
pub struct CmdOutput {
    pub code: i32,
    pub stdout: String,
    pub stderr: String,
}

impl CmdOutput {
    pub fn success(&self) -> bool {
        self.code == 0
    }

    /// Podman logs its own cleanup before it says what went wrong.
    fn reason(&self) -> &str {
        let start = if self.stderr.starts_with("Error: ") { 0 } else { self.stderr.find("\nError: ").unwrap_or(0) };
        self.stderr.get(start..).unwrap_or_default().trim()
    }

    pub fn nonempty_lines(&self) -> Vec<String> {
        self.stdout.lines().map(str::trim).filter(|l| !l.is_empty()).map(ToOwned::to_owned).collect()
    }
}

fn run_stdout(program: &str, args: &[&str]) -> Option<String> {
    let out = Command::new(program).args(args).output().ok()?;
    out.status.success().then(|| String::from_utf8_lossy(&out.stdout).into_owned())
}

pub trait Podman: Send + Sync {
    fn output(&self, args: &[&str]) -> Result<CmdOutput>;
    fn status(&self, args: &[&str]) -> Result<i32>;
    fn available(&self) -> bool;

    fn check_available(&self) -> Result<()> {
        if !self.available() {
            bail!(
                "podman not found. Install Podman with `apt install podman` (Ubuntu), `dnf install podman` (Fedora) or `brew install podman` (macOS)"
            );
        }
        let version = self.checked(&["version", "--format", "{{.Client.Version}}"], "`podman version` failed")?;
        let mut parts = version.stdout.trim().split('.').map_while(|n| n.parse::<u32>().ok());
        if let (Some(major), Some(minor)) = (parts.next(), parts.next()) {
            ensure!((major, minor) >= (4, 3), "Podman {major}.{minor} is too old. Install 4.3 or later");
        }
        Ok(())
    }

    fn checked(&self, args: &[&str], context: &str) -> Result<CmdOutput> {
        let out = self.output(args)?;
        let fix = if out.stderr.contains("unresolvable CDI devices") {
            "\nPodman cannot resolve the requested devices. For NVIDIA GPUs, generate the CDI configuration with \
             `sudo nvidia-ctk cdi generate --output=/etc/cdi/nvidia.yaml`"
        } else {
            ""
        };
        ensure!(out.success(), "{context}: {}{fix}", out.reason());
        Ok(out)
    }

    /// Remove a container for good. Podman also fails if it did remove the
    /// container and only its own cleanup went wrong. On Ubuntu 26.04, AppArmor
    /// keeps Podman from ending the network process of the last container.
    fn remove(&self, args: &[&str], id: &str, context: &str) -> Result<()> {
        let out = self.output(&[&["rm", "-f"], args, &[id]].concat())?;
        if !out.success() {
            let gone = self.output(&["container", "exists", id])?.code == 1;
            ensure!(gone, "{context}: {}", out.reason());
            notice(format_args!("Podman removed container {id} but reported a cleanup error. {}", out.reason()));
        }
        Ok(())
    }

    fn inspect(&self, kind: &str, fmt: &str, name: &str) -> Option<String> {
        self.output(&[kind, "inspect", "-f", fmt, name])
            .ok()
            .filter(CmdOutput::success)
            .map(|o| o.stdout.trim().to_string())
            .filter(|s| !s.is_empty())
    }

    fn lines(&self, args: &[&str]) -> Vec<String> {
        self.output(args).ok().filter(CmdOutput::success).map(|o| o.nonempty_lines()).unwrap_or_default()
    }

    fn logs(&self, container: &str) -> String {
        self.output(&["logs", container]).map(|o| format!("{}{}", o.stdout, o.stderr)).unwrap_or_default()
    }

    fn exists(&self, kind: &str, name: &str) -> bool {
        self.output(&[kind, "exists", name]).is_ok_and(|o| o.success())
    }

    // An unavailable Podman server is not evidence that a container stopped.
    fn check_running(&self, container: &str) -> Result<bool> {
        let out = self.output(&["container", "inspect", "-f", "{{.State.Running}}", container])?;
        match (out.code, out.stdout.trim()) {
            (0, "true") => Ok(true),
            (0, "false") => Ok(false),
            _ if self.output(&["container", "exists", container])?.code == 1 => Ok(false),
            _ => bail!("cannot inspect {container}: {}", out.stderr.trim()),
        }
    }

    fn running(&self, container: &str) -> bool {
        self.inspect("container", "{{.State.Running}}", container).as_deref() == Some("true")
    }
}

pub struct OsPodman;

impl Podman for OsPodman {
    fn output(&self, args: &[&str]) -> Result<CmdOutput> {
        let out = Command::new("podman")
            .args(args)
            .output()
            .with_context(|| format!("failed to run `podman {}`", args.join(" ")))?;
        Ok(CmdOutput {
            // Podman's "exists" returns 1 for confirmed absence. A killed
            // client leaves the answer unknown.
            code: out.status.code().context("podman terminated by signal")?,
            stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
        })
    }

    fn status(&self, args: &[&str]) -> Result<i32> {
        let st = Command::new("podman")
            .args(args)
            .status()
            .with_context(|| format!("failed to run `podman {}`", args.join(" ")))?;
        Ok(st.code().unwrap_or(1))
    }

    fn available(&self) -> bool {
        std::env::var_os("PATH").is_some_and(|p| std::env::split_paths(&p).any(|d| d.join("podman").is_file()))
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SelinuxMode {
    #[default]
    Disabled,
    Permissive,
    Enforcing,
}

/// Host environment hooks with real OS defaults so tests only override what they need.
pub trait HostEnv: Send + Sync {
    fn confirm(&self, question: &str) -> bool {
        crate::output::confirm(question)
    }

    #[allow(unsafe_code)]
    fn hostname(&self) -> String {
        let mut buf = [0u8; 256];
        if unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) } == 0 {
            let short = buf.split(|&b| b == 0 || b == b'.').next().unwrap_or_default();
            return String::from_utf8_lossy(short).into_owned();
        }
        "localhost".to_string()
    }

    fn selinux_mode(&self) -> SelinuxMode {
        match run_stdout("getenforce", &[]).as_deref().map(str::trim) {
            Some("Enforcing") => SelinuxMode::Enforcing,
            Some("Permissive") => SelinuxMode::Permissive,
            _ => SelinuxMode::Disabled,
        }
    }

    fn env_var(&self, key: &str) -> Option<String> {
        std::env::var(key).ok()
    }

    fn home_dir(&self) -> Result<PathBuf> {
        let p = PathBuf::from(std::env::var("HOME").context("HOME environment variable is not set")?);
        Ok(fs::canonicalize(&p).unwrap_or(p))
    }
}

pub struct OsHostEnv;
impl HostEnv for OsHostEnv {}

#[test]
fn podman_errors_are_short_and_explain_missing_gpus() {
    struct Failing(&'static str);
    impl Podman for Failing {
        fn output(&self, _: &[&str]) -> Result<CmdOutput> {
            Ok(CmdOutput { code: 125, stdout: String::new(), stderr: self.0.into() })
        }
        fn status(&self, _: &[&str]) -> Result<i32> {
            Ok(125)
        }
        fn available(&self) -> bool {
            true
        }
    }
    let message = |stderr| Failing(stderr).checked(&[], "failed to start").unwrap_err().to_string();
    assert_eq!(message("time=1 msg=\"cleanup\"\nError: no network\n"), "failed to start: Error: no network");
    assert_eq!(message("no such image\n"), "failed to start: no such image");
    assert!(message("Error: unresolvable CDI devices nvidia.com/gpu=all").contains("nvidia-ctk cdi generate"));
}
