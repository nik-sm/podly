#[path = "support/program.rs"]
mod program;

use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::Result;
use clap::Parser;
use parking_lot::Mutex;
use podly::{
    cli::{Cli, dispatch},
    config::{AppPaths, WorkspaceLocation, resolve_settings, validate_podman_option, validate_project_env_file},
    runner::{CmdOutput, HostEnv, Podman, SelinuxMode},
    sandbox::stop_sandbox,
    trust,
};
use program::write_program;
use serde_json::{Value, json};

struct Container {
    labels: BTreeMap<String, String>,
    mounts: Vec<Value>,
}

#[derive(Default)]
struct FakePodmanState {
    log: Vec<String>,
    fail_proxy: bool,
    exit_code: i32,
    networks: BTreeMap<String, String>,
    lose_sandbox_reply: bool,
    fail_inspect: bool,
    fail_remove: bool,
    /// Removes the container, but still reports an error.
    fail_cleanup: bool,
    replaced_recipe: bool,
    containers: BTreeMap<String, Container>,
    volumes: BTreeMap<String, String>,
}

#[derive(Default)]
struct FakePodman {
    state: Mutex<FakePodmanState>,
}

impl FakePodman {
    fn logs(&self) -> Vec<String> {
        self.state.lock().log.clone()
    }
}

fn fake_id(name: &str) -> String {
    format!("{:064x}", crc32fast::hash(name.as_bytes()))
}

impl Podman for FakePodman {
    #[expect(clippy::disallowed_macros, reason = "literal Podman fixtures")]
    fn output(&self, args: &[&str]) -> Result<CmdOutput> {
        let mut st = self.state.lock();
        st.log.push(format!("podman {}", args.join(" ")));
        let ok = |stdout: String| Ok(CmdOutput { code: 0, stdout, stderr: String::new() });
        let status =
            |cond: bool| Ok(CmdOutput { code: i32::from(!cond), stdout: String::new(), stderr: String::new() });
        let original = args.last().copied().unwrap_or("");
        let target =
            st.containers.keys().find(|k| fake_id(k) == original).cloned().unwrap_or_else(|| original.to_owned());
        let mut resolved = args.to_vec();
        if let Some(last) = resolved.last_mut() {
            *last = &target;
        }
        match resolved.as_slice() {
            ["info", "--format", fmt] if fmt.contains(".Host.ServiceIsRemote") => ok("false\n/usr\n/usr".into()),
            ["image", "inspect", "-f", "{{.Id}}", name] => ok(fake_id(name)),
            ["exec", _, "infocmp", "xterm-ghostty"] => status(false),
            ["network", "create", .., "--label", label, name] => {
                if st.networks.contains_key(*name) {
                    return status(false);
                }
                st.networks.insert((*name).into(), label.strip_prefix("podly.session=").unwrap().into());
                ok((*name).into())
            }
            ["network", "exists", name] => status(st.networks.contains_key(*name)),
            ["network", "inspect", "-f", "{{json .}}", name] => {
                ok(json!({"id":fake_id(name), "labels":{"podly.session":st.networks[*name]}}).to_string())
            }
            ["network", "rm", id] => {
                let found = st.networks.len();
                st.networks.retain(|name, _| fake_id(name) != *id);
                status(st.networks.len() < found)
            }
            ["container", "exists", name] => status(st.containers.contains_key(*name)),
            ["image", "inspect", "-f", fmt, id]
                if st.replaced_recipe && fmt.contains("podly.recipe") && id.len() == 64 =>
            {
                ok("replaced".into())
            }
            ["image", "inspect", "-f", _, _] => ok(format!("{:08x}", crc32fast::hash(b"FROM test"))),
            ["image", "exists", name] => status(matches!(*name, "localhost/podly-base" | "localhost/podly-proxy")),
            ["load", "-i", "unrelated.tar"] => ok("Loaded image: localhost/unrelated:latest".into()),
            ["load", "-i", "partial.tar"] => ok("Loaded image: localhost/podly-base:latest".into()),
            ["load", "-i", _] => {
                let images = ["podly-base", "podly-proxy", "podly-local-gpu-tools"];
                ok(images.map(|name| format!("Loaded image: localhost/{name}:latest")).join("\n"))
            }
            ["volume", "exists", name] => status(st.volumes.contains_key(*name)),
            ["volume", "inspect", "-f", "{{json .Labels}}", name] => {
                ok(serde_json::to_string(&BTreeMap::from([("podly.owner", &st.volumes[*name])]))?)
            }
            ["volume", "create", "--label", label, name] => {
                st.volumes.insert((*name).to_owned(), label.strip_prefix("podly.owner=").unwrap().to_string());
                ok((*name).to_string())
            }
            ["container", "inspect", "-f", fmt, name] => {
                let Some(Container { labels, mounts }) = st.containers.get(*name) else {
                    return Ok(CmdOutput { code: 1, stdout: String::new(), stderr: "no such container".into() });
                };
                if st.fail_inspect {
                    return Ok(CmdOutput { code: 125, stdout: String::new(), stderr: "inspect unavailable".into() });
                }
                let out = if *fmt == "{{json .}}" {
                    json!({
                        "Id": fake_id(name), "Config": {"Labels": labels}, "Mounts": mounts,
                        "State": { "Running": true },
                    })
                    .to_string()
                } else if fmt.contains("Running") {
                    "true\n".into()
                } else if fmt.contains("json .Config.Labels") {
                    serde_json::to_string(labels)?
                } else if fmt.contains("IPAddress") {
                    "10.89.0.2\n".into()
                } else {
                    labels
                        .iter()
                        .find(|(key, _)| fmt.contains(key.as_str()))
                        .map(|(_, v)| v.clone())
                        .unwrap_or_default()
                };
                ok(out)
            }
            ["logs", _] => ok("Accepting HTTP Socket connections\n".into()),
            ["run", ..] if st.fail_proxy && !args.iter().any(|arg| arg.starts_with("podly.kind=")) => status(false),
            ["run", ..] => {
                let (mut cname, mut labels) = (String::new(), BTreeMap::<String, String>::new());
                let mut mounts = Vec::new();
                for pair in args.windows(2) {
                    match pair {
                        ["--name", v] if cname.is_empty() => cname = (*v).to_string(),
                        ["-v", v] => {
                            if let [src, dst, mode] = v.split(':').collect::<Vec<_>>().as_slice() {
                                mounts.push(json!({
                                    "Type": if src.starts_with('/') { "bind" } else { "volume" },
                                    "Source": src, "Destination": dst, "RW": *mode == "rw"
                                }));
                            }
                        }
                        ["--label", v] => {
                            let (key, value) = v.split_once('=').unwrap();
                            labels.insert(key.into(), value.into());
                        }
                        _ => {}
                    }
                }
                let cid = fake_id(&cname);
                if !cname.is_empty() {
                    st.containers.insert(cname, Container { labels, mounts });
                }
                if st.lose_sandbox_reply && args.contains(&"podly.kind=sandbox") {
                    return status(false);
                }
                ok(cid)
            }
            ["rm", .., _] if st.fail_remove => status(false),
            ["rm", "-f", .., name] | ["rm", name] => {
                st.containers.remove(*name);
                status(!st.fail_cleanup)
            }
            _ => ok(String::new()),
        }
    }

    fn status(&self, args: &[&str]) -> Result<i32> {
        let mut state = self.state.lock();
        state.log.push(format!("podman {}", args.join(" ")));
        Ok(state.exit_code)
    }

    fn available(&self) -> bool {
        true
    }
}

#[derive(Default)]
struct FakeHostEnv {
    home: PathBuf,
    selinux: SelinuxMode,
    env: BTreeMap<String, String>,
}

impl HostEnv for FakeHostEnv {
    // Never read the developer's terminal while the test harness captures the prompt.
    fn confirm(&self, _question: &str) -> bool {
        false
    }

    fn hostname(&self) -> String {
        "node01".into()
    }
    fn selinux_mode(&self) -> SelinuxMode {
        self.selinux
    }
    fn env_var(&self, key: &str) -> Option<String> {
        self.env.get(key).cloned()
    }
    fn home_dir(&self) -> Result<PathBuf> {
        Ok(self.home.clone())
    }
}

struct TestCtx {
    tmp: tempfile::TempDir,
    env: FakeHostEnv,
    paths: AppPaths,
    runner: Arc<FakePodman>,
}

#[track_caller]
fn assert_error(result: Result<i32>, message: &str) {
    let err = result.unwrap_err();
    assert!(err.to_string().contains(message), "expected {message:?} in {err:#}");
}

impl TestCtx {
    fn new() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let mut env = FakeHostEnv { home: root.join("home"), ..Default::default() };
        env.env.insert("PODLY_CONFIG_DIR".into(), root.join("cfg").to_string_lossy().into());
        env.env.insert("PODLY_STATE_DIR".into(), root.join("state").to_string_lossy().into());
        let paths = AppPaths::resolve(&env).unwrap();
        paths.setup().unwrap();
        Self { tmp, env, paths, runner: Arc::new(FakePodman::default()) }
    }

    fn dir(&self, name: &str) -> PathBuf {
        let dir = self.tmp.path().join(name);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn project(&self, name: &str) -> PathBuf {
        let root = self.dir(name);
        fs::create_dir(root.join(".podly")).unwrap();
        root
    }

    fn run(&self, args: &[&str]) -> Result<i32> {
        self.cli(self.tmp.path(), args)
    }

    // Fixtures write their own project settings, so approve them up front.
    fn cli(&self, cwd: &Path, options: &[&str]) -> Result<i32> {
        trust::check(&self.paths, &self.env, &mut WorkspaceLocation::locate(cwd), true)?;
        self.untrusted(cwd, options)
    }

    fn untrusted(&self, cwd: &Path, options: &[&str]) -> Result<i32> {
        let cli = Cli::try_parse_from(std::iter::once("podly").chain(options.iter().copied())).unwrap();
        dispatch(cli, self.runner.clone(), &self.env, cwd)
    }
}

#[test]
fn security_rules_enforce_env_podman_options_and_proxy_isolation() {
    let ctx = TestCtx::new();
    let proj = ctx.project("proj");

    // Bare KEY without = must be rejected in project env.txt
    let bad_env = proj.join(".podly/env.txt");
    fs::write(&bad_env, "ANTHROPIC_API_KEY\n").unwrap();
    assert!(validate_project_env_file(&bad_env).is_err());
    fs::write(&bad_env, "FOO=bar\n").unwrap();
    assert!(validate_project_env_file(&bad_env).is_ok());

    // --device= is allowed; arbitrary flags are rejected
    assert!(validate_podman_option("--device=nvidia.com/gpu=all", None).is_ok());
    assert!(validate_podman_option("--privileged", None).is_err());

    // Project podman-options.txt must be ignored
    fs::write(proj.join(".podly/podman-options.txt"), "--cap-add=SETUID\n").unwrap();

    let loc = WorkspaceLocation::locate(&proj);
    let settings = resolve_settings(&ctx.paths, &loc, false, &[], &["--device=nvidia.com/gpu=all".into()]).unwrap();
    assert!(settings.notices.iter().any(|n| n.contains("podman-options.txt")));
    assert!(!settings.all_opts.iter().any(|o| o.contains("SETUID")));

    // Proxy must NEVER receive --device, --cap-add, or --volume
    let mut args = vec!["run", "--cap-add=SETUID", "-v", "/tmp:/example:ro"];
    args.extend(["--device=nvidia.com/gpu=all", "--security-opt=label=disable", "--", "true"]);
    ctx.cli(&proj, &args).unwrap();

    let logs = ctx.runner.logs();
    let proxy_run =
        logs.iter().find(|l| l.starts_with("podman run") && !l.contains("podly.kind=")).expect("proxy run command");
    assert!(proxy_run.contains("--security-opt=label=disable"));
    assert!(!proxy_run.contains("--device="));
    assert!(!proxy_run.contains("--cap-add="));
    assert!(!proxy_run.contains("--volume="));

    let agent_run = logs
        .iter()
        .find(|l| l.starts_with("podman run") && l.contains("podly.kind=sandbox"))
        .expect("agent run command");
    assert!(agent_run.contains("--device=nvidia.com/gpu=all"));
    assert!(agent_run.contains("--cap-add=SETUID"));
    assert!(agent_run.contains("--volume=/tmp:/example:ro"));
}

#[test]
fn project_settings_need_approval_on_this_host() {
    let ctx = TestCtx::new();
    let proj = ctx.dir("proj");
    let run = ["run", "--offline", "--", "true"];
    ctx.untrusted(&proj, &run).unwrap();
    assert!(!ctx.paths.state_dir.join("approved").exists());
    ctx.untrusted(&proj, &["stop"]).unwrap();
    let before = ctx.runner.logs().len();

    // A sandboxed agent plants settings, both at the root and further down.
    let nested = proj.join("sub");
    for dir in [&proj, &nested] {
        fs::create_dir_all(dir.join(".podly/tools")).unwrap();
        fs::write(dir.join(".podly/Containerfile"), "FROM test").unwrap();
        for args in [&run[..], &["tmp", "--offline"], &["build"], &["images", "export", "x.tar"]] {
            assert_error(ctx.untrusted(dir, args), "repeat with --trust");
        }
    }
    let started = |from: usize| {
        ctx.runner.logs()[from..].iter().any(|l| l.starts_with("podman run ") || l.starts_with("podman build "))
    };
    assert!(!started(before));

    // Approval covers exact contents, including files the recipe can copy.
    ctx.untrusted(&proj, &["build", "--trust"]).unwrap();
    ctx.untrusted(&proj, &["build"]).unwrap();
    for (name, body) in [("tools/setup.sh", "new"), ("tools/setup.sh", "changed"), ("Containerfile", "FROM other")] {
        fs::write(proj.join(".podly").join(name), body).unwrap();
        assert_error(ctx.untrusted(&proj, &["build"]), "repeat with --trust");
        ctx.untrusted(&proj, &["build", "--trust"]).unwrap();
    }
    std::os::unix::fs::symlink("/etc/passwd", proj.join(".podly/tools/link")).unwrap();
    assert!(ctx.untrusted(&proj, &["build"]).is_err());
    assert!(ctx.untrusted(&nested, &["build"]).is_err(), "approval leaked to a nested project");
}

#[test]
fn reentry_keeps_the_original_policy_and_only_a_new_start_can_approve_edits() {
    let ctx = TestCtx::new();
    let proj = ctx.project("project");
    fs::create_dir(proj.join(".git")).unwrap();
    let dir = proj.join(".podly");
    let saved = proj.join("saved");
    fs::write(dir.join("allowlist.txt"), "local.example\n").unwrap();
    fs::write(ctx.paths.config_dir.join("allowlist.txt"), "global.example\n").unwrap();
    let run = ["run", "--", "true"];
    let approve = ["run", "--trust", "--", "true"];
    ctx.untrusted(&proj, &approve).unwrap();
    let session = ctx.paths.state_dir.join("sessions").join(WorkspaceLocation::locate(&proj).name);
    let policy = || fs::read_to_string(session.join("squid/allowlist.txt")).unwrap();
    let original = policy();
    assert!(original.contains("local.example") && !original.contains("global.example"));

    fs::rename(&dir, &saved).unwrap();
    let before = ctx.runner.logs().len();
    ctx.untrusted(&proj, &run).unwrap();
    ctx.untrusted(&proj, &approve).unwrap();
    assert!(!trust::unapproved(&ctx.paths, &WorkspaceLocation::locate(&proj)).unwrap().is_empty());
    assert_eq!(policy(), original);
    assert!(!ctx.runner.logs()[before..].iter().any(|line| line.starts_with("podman rm ")));
    fs::rename(&saved, &dir).unwrap();
    ctx.untrusted(&proj, &run).unwrap();

    fs::rename(&dir, &saved).unwrap();
    ctx.untrusted(&proj, &["stop"]).unwrap();
    assert_error(ctx.untrusted(&proj, &run), "repeat with --trust");
    ctx.untrusted(&proj, &approve).unwrap();
    ctx.untrusted(&proj, &run).unwrap();
    assert!(policy().contains("global.example") && !policy().contains("local.example"));
    fs::rename(&saved, &dir).unwrap();
    ctx.untrusted(&proj, &run).unwrap();
    assert!(policy().contains("global.example"));
    ctx.untrusted(&proj, &["stop"]).unwrap();
    assert_error(ctx.untrusted(&proj, &run), "repeat with --trust");
    ctx.untrusted(&proj, &approve).unwrap();
    assert_eq!(policy(), original);
}

#[test]
fn info_and_noninteractive_launch_report_a_removed_settings_folder() {
    let ctx = TestCtx::new();
    let proj = ctx.dir("project");
    fs::create_dir(proj.join(".git")).unwrap();
    let bin = bin_with_podman(&ctx);
    let run = |args: &[&str]| {
        std::process::Command::new(env!("CARGO_BIN_EXE_podly"))
            .current_dir(&proj)
            .env_clear()
            .env("HOME", ctx.tmp.path())
            .env("PATH", &bin)
            .envs(&ctx.env.env)
            .args(args)
            .output()
            .unwrap()
    };
    assert!(run(&["init"]).status.success());
    fs::rename(proj.join(".podly"), proj.join("saved")).unwrap();
    let info = run(&["info", "--json"]);
    assert!(info.status.success(), "{info:?}");
    let desc: Value = serde_json::from_slice(&info.stdout).unwrap();
    assert!(desc["unapproved"].as_array().unwrap().iter().any(|file| file == "allowlist.txt (removed)"));
    let launch = run(&["tmp", "--offline"]);
    assert!(!launch.status.success());
    let message = String::from_utf8(launch.stderr).unwrap();
    assert!(message.contains("allowlist.txt (removed)") && message.contains("repeat with --trust"), "{message}");
}

#[test]
fn removed_settings_need_approval_from_every_folder_below_them() {
    let ctx = TestCtx::new();
    let repo = ctx.project("repo").canonicalize().unwrap();
    fs::create_dir(repo.join(".git")).unwrap();
    let package = repo.join("package");
    let deep = package.join("src/deep");
    fs::create_dir_all(&deep).unwrap();
    // The path into the checkout can include a symlink, as in macOS /var.
    let linked = ctx.tmp.path().join("linked");
    std::os::unix::fs::symlink(&deep, &linked).unwrap();
    fs::create_dir(package.join(".podly")).unwrap();
    let hosts = |dir: &Path, name: &str| fs::write(dir.join(".podly/allowlist.txt"), name).unwrap();
    hosts(&repo, "repo.example\n");
    hosts(&package, "package.example\n");
    let run = ["tmp", "--offline", "--", "true"];
    let trusted = ["tmp", "--offline", "--trust", "--", "true"];
    for dir in [&repo, &package] {
        ctx.untrusted(dir, &trusted).unwrap();
    }
    ctx.untrusted(&deep, &run).unwrap();

    // The settings of the repository would silently take over here.
    fs::rename(package.join(".podly"), package.join("saved")).unwrap();
    for dir in [&package, &deep, &linked] {
        assert_error(ctx.untrusted(dir, &run), "repeat with --trust");
        let loc = WorkspaceLocation::locate(dir);
        assert_eq!(loc.ws, repo);
        let removed = format!("{} (removed)", package.join(".podly/allowlist.txt").display());
        assert_eq!(trust::unapproved(&ctx.paths, &loc).unwrap(), [removed]);
    }
    ctx.untrusted(&repo, &run).unwrap();
    // One approval counts for every folder below.
    ctx.untrusted(&deep, &trusted).unwrap();
    ctx.untrusted(&package, &run).unwrap();

    // Without any settings left, each folder is a project of its own.
    fs::rename(repo.join(".podly"), repo.join("saved")).unwrap();
    assert_eq!(WorkspaceLocation::locate(&linked).ws, deep);
    assert_error(ctx.untrusted(&deep, &run), "repeat with --trust");
    ctx.untrusted(&deep, &trusted).unwrap();
    ctx.untrusted(&deep, &run).unwrap();
    // Settings that come back are new again.
    fs::rename(repo.join("saved"), repo.join(".podly")).unwrap();
    assert_error(ctx.untrusted(&deep, &run), "repeat with --trust");
}

#[test]
fn settings_written_by_podly_need_no_extra_approval() {
    let ctx = TestCtx::new();
    let proj = ctx.dir("proj");
    ctx.untrusted(&proj, &["init"]).unwrap();
    // Before and after the sandbox starts.
    ctx.untrusted(&proj, &["allow", "saved.example", "--save"]).unwrap();
    ctx.untrusted(&proj, &["run", "--", "true"]).unwrap();
    ctx.untrusted(&proj, &["allow", "later.example", "--save"]).unwrap();
    ctx.untrusted(&proj, &["run", "--", "true"]).unwrap();
    // Only the saved host is approved, not what an agent adds to the file.
    let file = proj.join(".podly/allowlist.txt");
    fs::write(&file, fs::read_to_string(&file).unwrap() + ".evil.example\n").unwrap();
    ctx.untrusted(&proj, &["allow", "only.example", "--save"]).unwrap();
    ctx.untrusted(&proj, &["run", "--", "true"]).unwrap();
    let session = ctx.paths.state_dir.join("sessions").join(WorkspaceLocation::locate(&proj).name);
    let active = fs::read_to_string(session.join("squid/allowlist.txt")).unwrap();
    assert!(active.contains("only.example") && !active.contains(".evil.example"));
    ctx.untrusted(&proj, &["stop"]).unwrap();
    assert_error(ctx.untrusted(&proj, &["run", "--", "true"]), "repeat with --trust");
    // Init must not approve files that were already there.
    let planted = ctx.dir("planted");
    fs::create_dir(planted.join(".podly")).unwrap();
    fs::write(planted.join(".podly/allowlist.txt"), ".evil.example").unwrap();
    ctx.untrusted(&planted, &["init"]).unwrap();
    assert_error(ctx.untrusted(&planted, &["run"]), "repeat with --trust");
}

#[test]
fn approved_settings_stay_in_use_when_the_project_changes() {
    let ctx = TestCtx::new();
    let proj = ctx.project("proj");
    let file = proj.join(".podly/env.txt");
    fs::write(&file, "MODE=approved\n").unwrap();
    fs::write(proj.join(".podly/allowlist.txt"), "good.example\n").unwrap();
    let mut loc = WorkspaceLocation::locate(&proj);
    assert!(trust::check(&ctx.paths, &ctx.env, &mut loc, false).is_err());
    trust::check(&ctx.paths, &ctx.env, &mut loc, true).unwrap();
    // An agent swaps the files right after the check.
    fs::write(&file, "MODE=agent\n").unwrap();
    fs::write(proj.join(".podly/allowlist.txt"), ".evil.example\n").unwrap();
    let settings = resolve_settings(&ctx.paths, &loc, false, &[], &[]).unwrap();
    assert_eq!(fs::read_to_string(settings.env_file).unwrap(), "MODE=approved\n");
    assert_eq!(settings.policy, ["good.example"]);
    // One folder per project, and nothing else is left behind.
    assert!(trust::check(&ctx.paths, &ctx.env, &mut loc, false).is_err());
    trust::check(&ctx.paths, &ctx.env, &mut loc, true).unwrap();
    assert_eq!(fs::read_dir(ctx.paths.state_dir.join("approved")).unwrap().count(), 1);
}

#[test]
fn saving_a_host_follows_a_link_only_for_the_global_list() {
    let ctx = TestCtx::new();
    let dotfiles = ctx.dir("dotfiles").join("hosts");
    let save = ["allow", "new.example", "--save"];
    let global = ctx.paths.config_dir.join("allowlist.txt");
    fs::write(&dotfiles, "old.example\n").unwrap();
    let _ = fs::remove_file(&global);
    std::os::unix::fs::symlink(&dotfiles, &global).unwrap();
    ctx.cli(&ctx.dir("plain"), &save).unwrap();
    assert_eq!(fs::read_to_string(&dotfiles).unwrap(), "old.example\nnew.example\n");
    assert!(global.is_symlink());
}

#[test]
fn info_creates_no_files() {
    let ctx = TestCtx::new();
    let home = ctx.dir("fresh");
    let env = FakeHostEnv { home: home.clone(), ..FakeHostEnv::default() };
    let cli = Cli::try_parse_from(["podly", "info"]).unwrap();
    dispatch(cli, ctx.runner.clone(), &env, &ctx.dir("proj")).unwrap();
    assert_eq!(fs::read_dir(home).unwrap().count(), 0);
}

#[test]
fn entries_covered_by_a_wildcard_never_reach_the_proxy() {
    let ctx = TestCtx::new();
    let proj = ctx.project("proj");
    let file = proj.join(".podly/allowlist.txt");
    let text = "Docs.Example.com\n.example.com # all\nnotexample.com\n.sub.example.com\nexample.com:8080\n";
    fs::write(&file, text).unwrap();
    ctx.cli(&proj, &["allow", "example.com", "new.org", "--save"]).unwrap();
    ctx.cli(&proj, &["run", "--", "true"]).unwrap();
    assert_eq!(fs::read_to_string(&file).unwrap(), format!("{text}new.org\n"));
    let session = ctx.paths.state_dir.join("sessions").join(WorkspaceLocation::locate(&proj).name).join("squid");
    let policy = fs::read_to_string(session.join("allowlist.txt")).unwrap();
    assert_eq!(policy, ".example.com\nnew.org\nnotexample.com\n.invalid\n");
    assert!(fs::read_to_string(session.join("hostports.conf")).unwrap().contains("example.com"));
}

#[test]
fn no_sandbox_can_change_our_own_settings() {
    let ctx = TestCtx::new();
    let root = ctx.tmp.path().to_owned();
    let home = root.join("home");
    fs::create_dir_all(home.join(".local/state")).unwrap();
    let mut env = FakeHostEnv { home: home.clone(), ..FakeHostEnv::default() };
    env.env.insert("PODLY_CONFIG_DIR".into(), home.join(".config/podly").to_string_lossy().into());
    env.env.insert("PODLY_STATE_DIR".into(), home.join(".local/state/podly").to_string_lossy().into());
    let start = |cwd: &Path| {
        let cli = Cli::try_parse_from(["podly", "tmp", "--offline"]).unwrap();
        dispatch(cli, ctx.runner.clone(), &env, cwd)?;
        anyhow::Ok(ctx.runner.logs().into_iter().rfind(|l| l.starts_with("podman run ")).unwrap())
    };
    start(&ctx.dir("other")).unwrap();
    assert!(start(&home.join(".config")).unwrap().contains("/.config/podly:ro"));
    let line = start(&home.join(".local")).unwrap();
    // Otherwise the agent could rename `state` and create its own.
    assert!(line.contains("/.local/state:rw") && line.contains("/.local/state/podly:ro"), "{line}");
    let line = start(&home).unwrap();
    assert!(line.contains("/.config/podly:ro") && line.contains("/.local/state/podly:ro"), "{line}");
    for own in [".config/podly", ".config/podly/dotfiles", ".local/state/podly/agents"] {
        assert!(start(&home.join(own)).unwrap_err().to_string().contains("own files"));
    }
}

#[test]
fn file_names_cannot_hide_lines_of_the_approval_prompt() {
    let ctx = TestCtx::new();
    let proj = ctx.project("proj");
    fs::write(proj.join(".podly/zz\u{1b}[4A\u{1b}[J\nx"), "").unwrap();
    let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_podly"));
    cmd.env("HOME", ctx.tmp.path()).env("PATH", bin_with_podman(&ctx)).current_dir(&proj);
    let out = cmd.args(["tmp", "--offline"]).stdin(std::process::Stdio::null()).output().unwrap();
    let text = String::from_utf8(out.stderr).unwrap();
    assert!(text.contains("  zz") && text.contains("x (new)") && !text.contains('\u{1b}'), "{text:?}");
}

fn bin_with_podman(ctx: &TestCtx) -> PathBuf {
    let bin = ctx.dir("bin");
    write_program(&bin.join("podman"), "#!/bin/sh\necho 5.0.0\n");
    bin
}

#[test]
fn repeated_run_uses_the_same_persistent_sandbox() {
    let ctx = TestCtx::new();
    let project = ctx.dir("project");
    ctx.cli(&project, &["run", "--offline", "--", "echo", "first"]).unwrap();
    ctx.cli(&project, &["run", "--", "echo", "second"]).unwrap();
    ctx.cli(&project, &["run", "--", "echo", "third"]).unwrap();
    let logs = ctx.runner.logs();
    let starts: Vec<_> = logs.iter().filter(|s| s.starts_with("podman run ")).collect();
    assert_eq!(starts.len(), 1);
    assert!(starts[0].contains("sleep infinity"));
    // `podly init` can follow later.
    fs::create_dir(project.join(".podly")).unwrap();
    ctx.cli(&project, &["run"]).unwrap();
    fs::rename(&project, ctx.tmp.path().join("old")).unwrap();
    fs::create_dir(&project).unwrap();
    assert_error(ctx.cli(&project, &["run"]), "was replaced");
    ctx.cli(&project, &["stop"]).unwrap();
    for arg in ["first", "second", "third"] {
        assert!(logs.iter().any(|s| s.starts_with("podman exec ") && s.ends_with(&format!("echo {arg}"))), "{logs:?}");
    }
}

#[test]
fn reentry_warns_about_changes_since_launch_without_approving_or_applying_them() {
    use std::process::Command;
    let ctx = TestCtx::new();
    let project = ctx.project("demo");
    let dir = project.join(".podly");
    fs::write(dir.join("env.txt"), "MODE=original\n").unwrap();
    ctx.cli(&project, &["run", "--offline", "--", "true"]).unwrap();
    let loc = WorkspaceLocation::locate(&project);
    let name = format!("podly-{}", loc.name);
    let bin = ctx.dir("bin");
    write_program(
        &bin.join("podman"),
        r#"#!/bin/sh
case "$1 $2" in
    "version "*) echo 5.0.0 ;;
    "container inspect") printf '%s\n' "$INSPECT" ;;
    "exec "*) ;;
    *) exit 1 ;;
esac
"#,
    );
    let run = |args: &[&str]| {
        let inspect = ctx.runner.output(&["container", "inspect", "-f", "{{json .}}", &name]).unwrap();
        let out = Command::new(env!("CARGO_BIN_EXE_podly"))
            .env_clear()
            .env("HOME", ctx.tmp.path())
            .env("INSPECT", inspect.stdout)
            .env("PATH", &bin)
            .envs(&ctx.env.env)
            .current_dir(&project)
            .args(args)
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        out
    };
    let info = || -> Value { serde_json::from_slice(&run(&["info", "--json"]).stdout).unwrap() };
    assert_eq!(info()["restart_required"], false);
    fs::write(dir.join("volumes.txt"), "cache:/cache\n").unwrap();
    for args in [&["run", "--", "true"][..], &["run", "--trust", "--", "true"]] {
        let out = run(args);
        let warning = String::from_utf8_lossy(&out.stderr);
        assert!(
            warning.contains("settings changed") && warning.contains("podly stop") && warning.contains("podly run"),
            "{warning}"
        );
    }
    let shown = info();
    assert_eq!(shown["status"], "running");
    assert_eq!(shown["restart_required"], true);
    assert_eq!(shown["unapproved"][0], "volumes.txt (new)");
    assert!(shown["volumes"].as_array().unwrap().is_empty());

    // Another command can approve the files without restarting this sandbox.
    ctx.cli(&project, &["tmp", "--offline", "--", "true"]).unwrap();
    assert!(info()["unapproved"].as_array().unwrap().is_empty());
    assert_eq!(info()["restart_required"], true);
    ctx.untrusted(&project, &["stop"]).unwrap();
    ctx.untrusted(&project, &["run", "--offline", "--", "true"]).unwrap();
    assert_eq!(info()["restart_required"], false);
    assert_eq!(info()["volumes"][0]["dest"], "/cache");
}

#[test]
fn tmp_leaves_default_command_and_literal_arguments_to_the_image() {
    let ctx = TestCtx::new();
    let project = ctx.dir("project");
    ctx.cli(&project, &["tmp", "--offline"]).unwrap();
    ctx.cli(&project, &["tmp", "--offline", "--", "printf", "%s", "literal $HOME"]).unwrap();
    let logs = ctx.runner.logs();
    assert!(logs.iter().any(|s| s.ends_with(" -i localhost/podly-base")));
    assert!(logs.iter().any(|s| s.ends_with(" -i localhost/podly-base printf %s literal $HOME")));
}

// Each of these was once possible to delete without any other fast test failing.
#[test]
fn every_container_starts_with_all_restrictions() {
    let restricted = |line: &str, user: &str| {
        for flag in [
            &format!("--userns keep-id:uid={user},gid={user}"),
            &format!("--user {user}:{user}"),
            "--cap-drop all",
            "--security-opt no-new-privileges",
            "--http-proxy=false",
        ] {
            assert!(line.contains(flag), "missing {flag} in {line}");
        }
    };
    for command in ["run", "tmp"] {
        for offline in [true, false] {
            let ctx = TestCtx::new();
            let args = if offline { vec![command, "--offline"] } else { vec![command] };
            ctx.cli(&ctx.dir("project"), &args).unwrap();
            let logs = ctx.runner.logs();
            let starts: Vec<_> = logs.iter().filter(|l| l.starts_with("podman run ")).collect();
            let (agent, proxies) = starts.split_last().unwrap();
            restricted(agent, "1000");
            assert_eq!(agent.contains("--network none"), offline, "{agent}");
            assert_eq!(proxies.len(), usize::from(!offline));
            if !offline {
                restricted(proxies[0], "13");
                // Its only way out is the proxy, also for looking up names.
                assert!(agent.contains("_net --dns none") && agent.contains("HTTPS_PROXY=http://"), "{agent}");
                assert_eq!(agent.matches("--network").count(), 1, "{agent}");
                let network = logs.iter().find(|l| l.starts_with("podman network create")).unwrap();
                assert!(network.contains(" --internal --disable-dns "), "{network}");
            }
        }
    }
}

#[test]
fn commands_in_a_sandbox_keep_their_exit_code() {
    let ctx = TestCtx::new();
    let project = ctx.dir("project");
    ctx.runner.state.lock().exit_code = 42;
    for args in [&["tmp", "--offline", "--", "false"][..], &["run", "--offline", "--", "false"]] {
        assert_eq!(ctx.cli(&project, args).unwrap(), 42);
    }
    let name = WorkspaceLocation::locate(&project).name;
    assert_eq!(ctx.run(&["attach", &format!("podly-{name}"), "--", "false"]).unwrap(), 42);
}

#[test]
fn the_project_is_one_writable_mount_and_nothing_is_added_to_it() {
    let ctx = TestCtx::new();
    let project = ctx.project("project");
    fs::create_dir(project.join(".git")).unwrap();
    let files = || walkdir::WalkDir::new(&project).into_iter().map(|e| e.unwrap().into_path()).collect::<Vec<_>>();
    let before = files();
    ctx.cli(&project, &["tmp", "--offline"]).unwrap();
    let line = ctx.runner.logs().into_iter().rfind(|l| l.starts_with("podman run ")).unwrap();
    assert!(line.contains("/project:rw") && line.contains("--http-proxy=false"), "{line}");
    assert!(!line.contains("/project/."), "{line}");
    assert_eq!(files(), before);
    // Podly's own settings must be a real folder.
    let linked = ctx.dir("linked");
    std::os::unix::fs::symlink(project.join(".podly"), linked.join(".podly")).unwrap();
    assert_error(ctx.untrusted(&linked, &["tmp", "--offline"]), "must be a real directory");
}

#[test]
fn failed_proxy_start_cleans_up_partial_session() {
    let ctx = TestCtx::new();
    let proj = ctx.dir("demo");
    ctx.runner.state.lock().fail_proxy = true;
    assert_error(ctx.cli(&proj, &["run"]), "failed to start proxy");
    let logs = ctx.runner.logs();
    let last_proxy = logs.iter().rposition(|l| l.starts_with("podman run ")).unwrap();
    let network = format!("podly-{}_net", WorkspaceLocation::locate(&proj).name);
    let removal = format!("podman network rm {}", fake_id(&network));
    assert!(logs.iter().skip(last_proxy + 1).any(|l| l == &removal));
    assert!(ctx.runner.state.lock().networks.is_empty());
    assert!(!ctx.paths.state_dir.join("sessions").join(WorkspaceLocation::locate(&proj).name).exists());
}

#[test]
fn the_start_names_the_project_and_a_repository_around_it() {
    let ctx = TestCtx::new();
    let repository = ctx.dir("repo");
    fs::create_dir(repository.join(".git")).unwrap();
    let part = repository.join("part");
    fs::create_dir(&part).unwrap();
    let start = |dir: &Path| {
        let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_podly"));
        cmd.env("HOME", ctx.tmp.path())
            .env("PODLY_CONFIG_DIR", &ctx.paths.config_dir)
            .env("PATH", bin_with_podman(&ctx))
            .current_dir(dir);
        let out = cmd.args(["tmp", "--offline", "--trust"]).stdin(std::process::Stdio::null()).output().unwrap();
        String::from_utf8(out.stderr).unwrap()
    };
    let real = |dir: &Path| fs::canonicalize(dir).unwrap().display().to_string();
    let text = start(&repository);
    assert!(text.contains(&format!("project folder: {}\n", real(&repository))), "{text}");
    assert!(text.contains(&format!("podly: settings: {}\n", ctx.paths.config_dir.display())), "{text}");
    assert!(!text.contains("Git metadata"), "{text}");
    assert!(start(&part).contains("Git metadata is outside the sandbox"));
    let loc = WorkspaceLocation::locate(&part);
    assert_eq!(loc.ws, fs::canonicalize(&part).unwrap());
    // A .podly/ further up makes that folder the project.
    fs::create_dir(repository.join(".podly")).unwrap();
    let text = start(&part);
    let folder = real(&repository);
    assert!(text.contains(&format!("project folder: {folder}\npodly: settings: {folder}/.podly\n")), "{text}");
}

#[test]
fn an_emptied_allowlist_allows_nothing() {
    let ctx = TestCtx::new();
    let global = ctx.paths.config_dir.join("allowlist.txt");
    let policy =
        |dir: &Path| resolve_settings(&ctx.paths, &WorkspaceLocation::locate(dir), false, &[], &[]).unwrap().policy;
    let plain = ctx.dir("plain");
    assert!(policy(&plain).contains(&"api.anthropic.com".to_owned()));
    fs::write(&global, "# nothing\n").unwrap();
    assert!(policy(&plain).is_empty());
    // A project's list replaces the global one.
    fs::write(&global, "global.example\n").unwrap();
    let project = ctx.project("project");
    fs::write(project.join(".podly/allowlist.txt"), "local.example\n").unwrap();
    assert_eq!((policy(&plain), policy(&project)), (vec!["global.example".into()], vec!["local.example".into()]));
}

#[test]
fn workspace_discovery_and_explicit_network_changes() {
    let ctx = TestCtx::new();
    let proj = ctx.project("my project");
    let sub = proj.join("sub");
    fs::create_dir_all(&sub).unwrap();
    fs::write(proj.join(".podly/allowlist.txt"), "local.example\n").unwrap();

    // Subdirectory inherits parent .podly and sets relative workdir
    let sub_loc = WorkspaceLocation::locate(&sub);
    assert_eq!(sub_loc.sub, "sub");
    assert!(sub_loc.workdir.ends_with("/sub"));
    assert_eq!(sub_loc.local_dir, Some(fs::canonicalize(proj.join(".podly")).unwrap()));

    // Nested .podly wins over parent; .git boundary stops upward search
    let nested = sub.join("nested");
    fs::create_dir_all(nested.join(".podly")).unwrap();
    assert_eq!(WorkspaceLocation::locate(&nested).local_dir, Some(fs::canonicalize(nested.join(".podly")).unwrap()));
    let inner_repo = sub.join("repo");
    fs::create_dir_all(inner_repo.join(".git")).unwrap();
    assert!(WorkspaceLocation::locate(&inner_repo).local_dir.is_none());
    // Worktrees and transcripts name this path, so `podly init` must not change it.
    let before = WorkspaceLocation::locate(&inner_repo).cws;
    fs::create_dir(inner_repo.join(".podly")).unwrap();
    assert_eq!(WorkspaceLocation::locate(&inner_repo).cws, before);

    // Only explicitly requested hosts are added to the running sandbox.
    assert_error(ctx.cli(&sub, &["allow", "first.example"]), "no sandbox runs for this folder");
    ctx.cli(&sub, &["run", "--", "true"]).unwrap();
    let before = ctx.runner.logs().len();
    ctx.cli(&sub, &["allow", "first.example"]).unwrap();
    ctx.cli(&sub, &["allow", "second.example"]).unwrap();
    assert!(!ctx.runner.logs()[before..].iter().any(|l| l.starts_with("podman exec ")));

    assert_eq!(fs::read_to_string(proj.join(".podly/allowlist.txt")).unwrap(), "local.example\n");
    fs::write(proj.join(".podly/allowlist.txt"), "edited.example\n").unwrap();
    fs::write(proj.join(".podly/volumes.txt"), "invalid").unwrap();
    ctx.untrusted(&sub, &["run", "--", "true"]).unwrap();
    ctx.untrusted(&sub, &["allow", "third.example"]).unwrap();
    let policy_path = ctx.paths.state_dir.join("sessions").join(&sub_loc.name).join("squid/allowlist.txt");
    let policy = fs::read_to_string(&policy_path).unwrap();
    for host in ["first.example", "second.example", "third.example", "local.example"] {
        assert!(policy.contains(host), "missing {host} in {policy}");
    }
    assert!(!policy.contains("edited.example"));
    assert_eq!(trust::unapproved(&ctx.paths, &sub_loc).unwrap().len(), 2);
    assert!(ctx.runner.logs()[before..].iter().any(|s| s.contains("_net:ip=10.89.0.2")));

    // Stopping clears temporary hosts; offline sandbox refuses adding hosts
    stop_sandbox(ctx.runner.as_ref(), &ctx.paths, &sub, None).unwrap();
    fs::remove_file(proj.join(".podly/volumes.txt")).unwrap();
    ctx.cli(&sub, &["run", "--offline", "--", "true"]).unwrap();
    assert_error(ctx.cli(&sub, &["allow", "example.org"]), "started offline");
    assert!(Cli::try_parse_from(["podly", "run", "--allow", "example.org"]).is_err());
}

#[test]
fn save_only_requested_hosts_to_the_active_allowlist() {
    let ctx = TestCtx::new();
    let proj = ctx.tmp.path().join("proj");
    let sub = proj.join("src");
    fs::create_dir_all(&sub).unwrap();
    let global = ctx.paths.config_dir.join("allowlist.txt");
    let local = proj.join(".podly/allowlist.txt");
    fs::create_dir(proj.join(".podly")).unwrap();
    let initial = "# team policy\nkeep.example  # keep this";
    fs::write(&local, initial).unwrap();
    let original = fs::read_to_string(&global).unwrap();

    ctx.cli(&sub, &["run", "--", "true"]).unwrap();
    ctx.cli(&sub, &["allow", "temp.example"]).unwrap();
    ctx.cli(&sub, &["allow", "new.example"]).unwrap();
    for _ in 0..2 {
        ctx.cli(&sub, &["allow", "new.example", "keep.example", ".crates.io", "--save"]).unwrap();
    }
    assert_eq!(fs::read_to_string(&local).unwrap(), format!("{initial}\nnew.example\n.crates.io\n"));
    assert_eq!(fs::read_to_string(&global).unwrap(), original);
    fs::write(&local, initial).unwrap();
    ctx.cli(&sub, &["run", "--", "true"]).unwrap();
    let session = ctx.paths.state_dir.join("sessions").join(WorkspaceLocation::locate(&sub).name);
    let policy = fs::read_to_string(session.join("squid/allowlist.txt")).unwrap();
    assert!(policy.contains("temp.example"));
    assert!(policy.contains("new.example"));

    ctx.cli(&sub, &["stop"]).unwrap();
    ctx.cli(&sub, &["run", "--", "true"]).unwrap();
    assert_eq!(fs::read_to_string(session.join("squid/allowlist.txt")).unwrap(), "keep.example\n.invalid\n");
    ctx.cli(&sub, &["stop"]).unwrap();
    fs::remove_file(&local).unwrap();
    ctx.cli(&sub, &["allow", "global.example", "--save"]).unwrap();
    assert_eq!(fs::read_to_string(&global).unwrap(), format!("{original}global.example\n"));
    assert!(!local.exists());
}

#[test]
fn allow_uses_the_running_policy_even_after_host_settings_change() {
    let ctx = TestCtx::new();
    let root = ctx.dir("project");
    let global = ctx.paths.config_dir.join("allowlist.txt");
    fs::write(&global, "first.example\n").unwrap();
    ctx.untrusted(&root, &["run", "--", "true"]).unwrap();
    let session = ctx.paths.state_dir.join("sessions").join(WorkspaceLocation::locate(&root).name);
    let policy = || fs::read_to_string(session.join("squid/allowlist.txt")).unwrap();
    fs::write(&global, "later.example\n").unwrap();
    fs::write(ctx.paths.config_dir.join("podman-options.txt"), "--security-opt=label=disable\n").unwrap();
    let before = ctx.runner.logs().len();
    ctx.untrusted(&root, &["run", "--", "true"]).unwrap();
    assert_eq!(policy(), "first.example\n.invalid\n");
    ctx.untrusted(&root, &["allow", "now.example", "--save"]).unwrap();
    assert_eq!(policy(), "first.example\nnow.example\n.invalid\n");
    assert!(!ctx.runner.logs()[before..].iter().any(|l| l.contains("label=disable")));
    ctx.untrusted(&root, &["stop"]).unwrap();
    ctx.untrusted(&root, &["run", "--", "true"]).unwrap();
    assert_eq!(policy(), "later.example\nnow.example\n.invalid\n");
}

#[test]
fn failed_save_leaves_live_access_unchanged() {
    let ctx = TestCtx::new();
    let proj = ctx.project("project");
    let file = proj.join(".podly/allowlist.txt");
    fs::write(&file, "original.example\n").unwrap();
    fs::hard_link(&file, ctx.tmp.path().join("other")).unwrap();
    ctx.cli(&proj, &["run", "--", "true"]).unwrap();
    let before = ctx.runner.logs().len();
    assert_error(ctx.cli(&proj, &["allow", "new.example", "--save"]), "linked");
    assert_eq!(fs::read_to_string(file).unwrap(), "original.example\n");
    assert!(!ctx.runner.logs()[before..].iter().any(|line| line.starts_with("podman rm ")));
    for name in ["podly-", ".", "../bad", "/absolute"] {
        assert!(
            stop_sandbox(ctx.runner.as_ref(), &ctx.paths, &proj, Some(name))
                .unwrap_err()
                .to_string()
                .contains("invalid sandbox name")
        );
    }
}

#[test]
fn image_transfer_checks_the_recipe() {
    let ctx = TestCtx::new();
    let proj = ctx.project("research");
    fs::write(proj.join(".podly/Containerfile"), "FROM test").unwrap();
    fs::write(proj.join(".podly/name"), "gpu-tools\n").unwrap();
    ctx.cli(&proj, &["images", "export", "images.tar"]).unwrap();
    let saved =
        "podman save -m -o images.tar localhost/podly-base localhost/podly-proxy localhost/podly-local-gpu-tools";
    assert!(ctx.runner.logs().iter().any(|l| l == saved));

    assert_error(ctx.run(&["images", "import", "unrelated.tar"]), "no localhost/podly-base in the archive");
    assert_error(ctx.run(&["images", "import", "partial.tar"]), "no localhost/podly-proxy in the archive");
    let import = ["images", "import", "images.tar"];
    ctx.cli(&proj, &import).unwrap();
    fs::write(proj.join(".podly/Containerfile"), "FROM changed").unwrap();
    assert_error(ctx.cli(&proj, &import), "different Containerfile");
    fs::write(proj.join(".podly/name"), "gpu").unwrap();
    assert_error(ctx.cli(&proj, &import), "no localhost/podly-local-gpu in the archive");
    fs::write(proj.join(".podly/name"), "renamed").unwrap();
    assert_error(ctx.cli(&proj, &import), "no localhost/podly-local-renamed in the archive");
}

#[test]
fn signaled_podman_cannot_confirm_absence() {
    use std::process::Command;
    let tmp = tempfile::tempdir().unwrap();
    let podman = tmp.path().join("podman");
    write_program(
        &podman,
        "#!/bin/sh\ncase \"$1 $2\" in 'container exists') kill -TERM $$;; 'container inspect') exit 125;; esac\n",
    );
    let project = tmp.path().join("demo");
    fs::create_dir(&project).unwrap();
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_podly"))
            .env_clear()
            .env("HOME", tmp.path())
            .env("PATH", tmp.path())
            .current_dir(&project)
            .args(args)
            .output()
            .unwrap()
    };
    let description = run(&["info", "--json"]);
    assert!(description.status.success());
    let detail: serde_json::Value = serde_json::from_slice(&description.stdout).unwrap();
    assert_eq!(detail["status"], "unknown (inspection failed)");
    let out = run(&["run", "--offline", "--", "true"]);
    assert!(!out.status.success(), "{out:?}");
    assert!(String::from_utf8_lossy(&out.stderr).contains("signal"), "{out:?}");
}

#[test]
fn an_older_sandbox_requires_an_explicit_stop_before_relaunch() {
    let ctx = TestCtx::new();
    let project = ctx.dir("demo");
    let names = podly::sandbox::SessionNames::new(&ctx.paths.state_dir, &WorkspaceLocation::locate(&project).name);
    ctx.cli(&project, &["run"]).unwrap();
    let options = names.session_dir.join("options.json");
    let mut old: Value = serde_json::from_slice(&fs::read(&options).unwrap()).unwrap();
    let identity = old.as_object_mut().unwrap().remove("workspace").unwrap();
    old["sources"][project.to_str().unwrap()] = identity;
    fs::write(&options, old.to_string()).unwrap();
    for args in [&["run"][..], &["allow", "example.org"], &["info"]] {
        let error = ctx.cli(&project, args).unwrap_err().to_string();
        assert!(error.contains("older Podly version") && error.contains("`podly stop`"), "{error}");
    }
    #[cfg(target_os = "linux")]
    assert_error(ctx.cli(&project, &["run", "--cluster"]), "`podly run --cluster`");
    assert!(ctx.runner.running(&names.agent));
    assert_eq!(fs::read_to_string(&options).unwrap(), old.to_string());
    ctx.cli(&project, &["stop"]).unwrap();
    assert!(!ctx.runner.running(&names.agent));
    ctx.cli(&project, &["run"]).unwrap();
    ctx.cli(&project, &["run"]).unwrap();

    fs::write(&options, "{}").unwrap();
    assert_error(ctx.cli(&project, &["run"]), "invalid sandbox settings");
}

#[test]
fn a_removed_container_counts_even_if_podman_could_not_clean_up_after_it() {
    let ctx = TestCtx::new();
    let project = ctx.dir("demo");
    let names = podly::sandbox::SessionNames::new(&ctx.paths.state_dir, &WorkspaceLocation::locate(&project).name);
    ctx.cli(&project, &["run"]).unwrap();
    assert_eq!(ctx.runner.state.lock().containers.len(), 2);
    ctx.runner.state.lock().fail_cleanup = true;
    ctx.cli(&project, &["stop"]).unwrap();
    // Nothing is left for a second try.
    let state = ctx.runner.state.lock();
    assert!(state.containers.is_empty() && state.networks.is_empty() && !names.session_dir.exists());
}

#[test]
fn uncertain_launch_keeps_the_session_without_persisting_grants() {
    let ctx = TestCtx::new();
    let project = ctx.dir("demo");
    let root = project.as_path();
    let names = podly::sandbox::SessionNames::new(&ctx.paths.state_dir, &WorkspaceLocation::locate(root).name);
    let file = ctx.paths.config_dir.join("allowlist.txt");
    let original = fs::read(&file).unwrap();
    ctx.runner.state.lock().lose_sandbox_reply = true;
    assert_error(ctx.cli(root, &["run"]), "failed to start");
    assert_eq!(fs::read(&file).unwrap(), original);
    assert!(!names.session_dir.join("options.json").exists());
    for name in [&names.agent, &names.proxy] {
        assert!(ctx.runner.state.lock().containers.contains_key(name));
    }
    assert_error(ctx.cli(root, &["run"]), "podly stop");
    ctx.runner.state.lock().fail_inspect = true;
    assert!(ctx.cli(root, &["stop"]).is_err());
    assert!(!ctx.runner.logs().iter().any(|line| line.starts_with("podman rm ")));
    ctx.runner.state.lock().fail_inspect = false;
    ctx.runner.state.lock().fail_remove = true;
    assert!(ctx.cli(root, &["stop"]).is_err());
    assert!(names.session_dir.exists());
    ctx.runner.state.lock().fail_remove = false;
    ctx.cli(root, &["stop"]).unwrap();
    assert!(!names.session_dir.exists());
    assert!(ctx.runner.state.lock().containers.is_empty());
    let logs = ctx.runner.logs();
    assert!(logs.iter().any(|line| line.starts_with("podman rm -f ") && line.ends_with(&fake_id(&names.agent))));
    assert!(!logs.iter().any(|line| line.starts_with("podman network rm -f")));
}

#[test]
fn dotfiles_are_mounted_read_only_and_left_on_the_host() {
    let ctx = TestCtx::new();
    let root = &ctx.dir("project");
    let dir = ctx.paths.config_dir.join("dotfiles");
    fs::write(dir.join("rc"), "settings").unwrap();
    ctx.cli(root, &["run", "--offline"]).unwrap();
    let bind = format!("{}:/home/dev/.dotfiles:ro", dir.display());
    assert!(ctx.runner.logs().iter().any(|s| s.contains(&bind)));
    let session = ctx.paths.state_dir.join("sessions").join(WorkspaceLocation::locate(root).name);
    ctx.cli(root, &["stop"]).unwrap();
    assert!(!session.exists());
    assert_eq!(fs::read(dir.join("rc")).unwrap(), b"settings");
}

#[test]
fn stop_cannot_delete_foreign_files_with_familiar_names() {
    let ctx = TestCtx::new();
    let path = ctx.paths.state_dir.join("sessions/foreign");
    fs::create_dir_all(path.join("squid")).unwrap();
    for file in ["options.json", "squid/allowlist.txt", "keep"] {
        fs::write(path.join(file), "original").unwrap();
    }
    assert!(ctx.run(&["stop", "foreign"]).is_err());
    for file in ["options.json", "squid/allowlist.txt", "keep"] {
        assert_eq!(fs::read(path.join(file)).unwrap(), b"original");
    }
}

#[test]
fn a_proxy_from_another_session_is_never_reused_or_removed() {
    let ctx = TestCtx::new();
    let root = &ctx.dir("project");
    ctx.cli(root, &["run"]).unwrap();
    let name = format!("podly-{}_proxy", WorkspaceLocation::locate(root).name);
    ctx.runner.state.lock().containers.get_mut(&name).unwrap().labels.insert("podly.proxy".into(), "other".into());
    let policy = ctx.paths.config_dir.join("allowlist.txt");
    let before = fs::read(&policy).unwrap();
    for args in [&["allow", "new.example"][..], &["stop"]] {
        assert_error(ctx.cli(root, args), "another session");
        assert!(ctx.runner.running(&name));
        assert_eq!(fs::read(&policy).unwrap(), before);
    }
}

#[test]
fn network_name_collisions_never_authorize_removal() {
    let ctx = TestCtx::new();
    let proj = ctx.dir("demo");
    let network = format!("podly-{}_net", WorkspaceLocation::locate(&proj).name);
    ctx.runner.state.lock().networks.insert(network.clone(), "elsewhere".into());
    assert_error(ctx.cli(&proj, &["run"]), "network");
    ctx.cli(&proj, &["run", "--offline"]).unwrap();
    ctx.cli(&proj, &["stop"]).unwrap();
    assert_eq!(ctx.runner.state.lock().networks.get(&network).unwrap(), "elsewhere");
    assert!(!ctx.runner.logs().iter().any(|l| l.starts_with("podman network rm ")));
}

#[test]
fn projects_with_equal_folder_names_use_distinct_storage() {
    let ctx = TestCtx::new();
    let a = ctx.project("jwnxgdc/repo");
    let b = ctx.project("mocttdk/repo");
    assert_ne!(WorkspaceLocation::locate(&a).name, WorkspaceLocation::locate(&b).name);
    for project in [&a, &b] {
        fs::write(project.join(".podly/volumes.txt"), "cache:/home/dev/cache").unwrap();
        ctx.cli(project, &["run", "--offline", "--", "true"]).unwrap();
    }
    assert_eq!(ctx.runner.state.lock().volumes.len(), 2);
}

#[test]
fn launch_checks_and_runs_the_same_project_image_id() {
    let ctx = TestCtx::new();
    let root = ctx.project("repo");
    fs::write(root.join(".podly/name"), "shared-tools").unwrap();
    fs::write(root.join(".podly/Containerfile"), "FROM test").unwrap();
    ctx.runner.state.lock().replaced_recipe = true;
    for cmd in ["tmp", "run"] {
        assert_error(ctx.cli(&root, &[cmd, "--offline", "--", "true"]), "changed during launch");
    }
    assert!(!ctx.runner.logs().iter().any(|line| line.starts_with("podman run ")));
    ctx.runner.state.lock().replaced_recipe = false;
    let id = fake_id("localhost/podly-local-shared-tools");
    for cmd in ["tmp", "run"] {
        ctx.cli(&root, &[cmd, "--offline", "--", "true"]).unwrap();
    }
    let logs = ctx.runner.logs();
    let runs: Vec<_> = logs.iter().filter(|line| line.starts_with("podman run ")).collect();
    assert_eq!(runs.len(), 2);
    assert!(runs.iter().all(|line| line.split_whitespace().any(|arg| arg == id)));
}

#[test]
fn a_matching_volume_name_alone_cannot_authorize_reuse() {
    let ctx = TestCtx::new();
    let workspace = ctx.tmp.path().join("repo");
    let project = workspace.join(".podly");
    fs::create_dir_all(&project).unwrap();
    fs::write(project.join("volumes.txt"), "cache:/home/dev/cache").unwrap();
    ctx.cli(&workspace, &["run", "--offline"]).unwrap();
    ctx.cli(&workspace, &["stop"]).unwrap();
    *ctx.runner.state.lock().volumes.values_mut().next().unwrap() = "someone-else".into();
    assert_error(ctx.cli(&workspace, &["run", "--offline"]), "ownership of volume");
}

#[test]
fn session_lock_survives_contention_and_refuses_directories() {
    use podly::sandbox::{SessionLock, SessionNames};
    let ctx = TestCtx::new();
    let project = ctx.dir("project");
    let name = WorkspaceLocation::locate(&project).name;
    let names = SessionNames::new(&ctx.paths.state_dir, &name);
    let old = ctx.paths.state_dir.join(format!("sessions/{name}.lock"));
    fs::create_dir_all(&old).unwrap();
    assert!(ctx.cli(&project, &["stop"]).is_err());
    assert!(old.is_dir());
    fs::remove_dir(&old).unwrap();
    // A second command waits for its turn.
    let lock = SessionLock::acquire(&names).unwrap();
    std::thread::scope(|scope| {
        let waiting = scope.spawn(|| ctx.cli(&project, &["stop"]));
        std::thread::sleep(std::time::Duration::from_millis(300));
        assert!(!waiting.is_finished());
        drop(lock);
        waiting.join().unwrap().unwrap();
    });
}

#[test]
fn stop_preserves_unknown_files_in_a_session() {
    for sub in ["data", "dotfiles/data", "squid/share"] {
        let ctx = TestCtx::new();
        let root = &ctx.dir("project");
        let name = WorkspaceLocation::locate(root).name;
        let data = ctx.paths.state_dir.join("sessions").join(&name).join(sub);
        fs::create_dir_all(&data).unwrap();
        fs::write(data.join("keep"), "original").unwrap();
        for args in [&["run", "--offline"][..], &["stop", &name]] {
            assert!(ctx.cli(root, args).is_err());
            assert_eq!(fs::read(data.join("keep")).unwrap(), b"original");
        }
    }
}

#[test]
fn attach_uses_a_terminal_type_that_the_image_knows() {
    let mut ctx = TestCtx::new();
    ctx.env.env.insert("TERM".into(), "xterm-ghostty".into());
    let project = ctx.dir("project");
    ctx.cli(&project, &["run", "--", "true"]).unwrap();
    let name = format!("podly-{}", WorkspaceLocation::locate(&project).name);
    ctx.run(&["attach", &name, "--", "tmux", "attach"]).unwrap();
    assert!(ctx.run(&["attach", "missing"]).is_err());
    let expected = format!("TERM=xterm-256color -e COLORTERM {} tmux attach", fake_id(&name));
    assert!(ctx.runner.logs().iter().any(|l| l.ends_with(&expected)));
}

#[test]
fn a_worker_of_an_older_podly_is_left_alone() {
    let ctx = TestCtx::new();
    let labels = BTreeMap::from([("podly.kind".into(), "worker".into())]);
    ctx.runner.state.lock().containers.insert("podly-worker.oak".into(), Container { labels, mounts: vec![] });
    for command in ["stop", "attach"] {
        assert_error(ctx.run(&[command, "podly-worker.oak"]), "a worker from an older Podly version");
    }
    assert!(!ctx.runner.logs().iter().any(|line| line.starts_with("podman rm ")));
}
