#![cfg(target_os = "linux")]

#[path = "support/program.rs"]
mod program;
mod support;
use std::{
    fs,
    io::Write,
    os::unix::fs::PermissionsExt,
    path::Path,
    process::{Command, Output, Stdio},
};

use clap::{CommandFactory, Parser};
use podly::{
    cli::Cli,
    mailbox::{Mailbox, TaskResult, TaskSpec, TerminalStatus, WorkerStatus},
};
use program::write_program;
use serde_json::Value;
use support::{Fixture, cli, cluster_cmd, json, task_status, temp_mailbox, worker_status};

fn host_cli(root: &Path) -> Command {
    let mut cmd = cli();
    cmd.current_dir(root).env("HOME", root).env("PATH", root);
    cmd
}

fn forced_submit(root: &Path, args: &[&str], extra: &[&str]) -> Output {
    cluster_cmd(root, &root.join("mb")).args(["submit", "--force"]).args(args).args(extra).output().unwrap()
}

/// What `podly worker start` records after its last worker died.
fn crash(mb: &Mailbox, worker: &str) {
    use podly::scheduler::{Request, Retirement};
    let r = support::state(mb).unwrap().snapshot().unwrap().1.last(worker).unwrap().registration.clone();
    let retire = Request::Retire(Retirement { execution: r.execution, binding: r.binding });
    assert!(support::issue(mb, retire).unwrap());
}

fn enqueue(mb: &Mailbox) -> String {
    mb.submit_task(&Default::default(), b"true", &[]).unwrap()
}

fn cluster(mb: &Mailbox, args: &[&str]) -> Output {
    cluster_cmd(mb.root(), mb.root()).args(args).output().unwrap()
}

#[test]
fn bare_podly_prints_help_without_opening_a_sandbox() {
    let project = tempfile::tempdir().unwrap();
    let run = |args: &[&str]| cli().env_clear().current_dir(project.path()).args(args).output().unwrap();
    let bare = run(&[]);
    assert!(bare.status.success() && bare.stderr.is_empty(), "{bare:?}");
    assert_eq!(bare.stdout, run(&["--help"]).stdout);
    let help = String::from_utf8(bare.stdout).unwrap();
    for example in ["podly run", "podly tmp", "podly db", "podly cluster", "podly worker", "podly commands"] {
        assert!(help.contains(example));
    }
    assert_eq!(fs::read_dir(project.path()).unwrap().count(), 0);
}

#[test]
fn discover_commands_without_a_home_or_podman() {
    Cli::command().debug_assert();
    let out = cli().env_remove("HOME").env("PATH", "").args(["commands", "--json"]).output().unwrap();
    assert!(out.status.success());
    assert!(out.stderr.is_empty());
    let index: Vec<Value> = serde_json::from_slice(&out.stdout).unwrap();
    let command = |name: &str| index.iter().find(|e| e["command"] == name).unwrap();
    let option = |name: &str, option: &str| {
        command(name)["options"].as_array().unwrap().iter().find(|o| o["name"] == option).cloned().unwrap_or_default()
    };
    assert!(option("podly db resolve", "--retry").is_object() && option("podly worker stop", "--gone").is_object());
    assert!(option("podly worker start", "--force").is_null() && option("podly worker start", "--help").is_null());
    assert!(!index.iter().any(|e| e["command"] == "podly worker run"));

    let submit = "podly cluster submit";
    let input = option(submit, "--input");
    assert_eq!((&input["value"], &input["repeatable"]), (&"PATH".into(), &true.into()));
    let quiet = option(submit, "--quiet");
    assert!(quiet["short"] == "-q" && quiet.get("value").is_none() && quiet.get("required").is_none());
    // Conflicts count for both, though only one of them declares it.
    assert!(quiet["conflicts_with"].as_array().unwrap().contains(&"--json".into()));
    assert_eq!(option(submit, "--json")["conflicts_with"], Value::Array(vec!["--quiet".into()]));
    assert_eq!(command(submit)["one_of"][0], Value::Array(vec!["--cmd".into(), "SCRIPT".into()]));
    assert_eq!(option("podly cluster dashboard", "--interval")["default"], "2");
    let id = &command("podly cluster wait")["arguments"][0];
    assert_eq!((&id["name"], &id["required"], &id["repeatable"]), (&"ID".into(), &true.into(), &true.into()));
    for entry in &index {
        for item in ["arguments", "options"].iter().filter_map(|kind| entry[kind].as_array()).flatten() {
            assert!(item["name"] != "" && item["help"] != "", "{} {item}", entry["command"]);
        }
    }
    let some = |args: &[&str]| cli().args(args).output().unwrap();
    let one: Vec<Value> = serde_json::from_slice(&some(&["commands", "cluster", "submit", "--json"]).stdout).unwrap();
    assert_eq!(&one[..], &[command(submit).clone()][..]);
    assert!(String::from_utf8(some(&["commands", "worker"]).stdout).unwrap().contains("podly worker start"));
    assert!(!some(&["commands", "clust"]).status.success());
    for entry in index {
        let path = entry["command"].as_str().unwrap();
        assert!(entry["usage"].as_str().unwrap().contains(path));
        let mut args: Vec<_> = path.split_whitespace().collect();
        args.push("--help");
        assert_eq!(Cli::try_parse_from(args).unwrap_err().kind(), clap::error::ErrorKind::DisplayHelp);
    }
}

#[test]
fn machine_readable_host_commands() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let run = |args: &[&str], code| {
        let out = host_cli(root).env_remove("NO_COLOR").env("TERM", "xterm-256color").args(args).output().unwrap();
        json(out, code)
    };
    let desc = run(&["info", "--json"], 0);
    assert_eq!(desc["allowlist"], root.canonicalize().unwrap().join(".config/podly/allowlist.txt").to_str().unwrap());
    let report = run(&["worker", "doctor", "--json"], 1);
    assert!(report["issues"][0].as_str().unwrap().contains("podman"));
    let custom = run(&["worker", "doctor", "--config", "custom.toml", "--json"], 1);
    for name in ["mailbox", "scratch"] {
        assert!(custom["issues"].as_array().unwrap().iter().any(|issue| {
            let text = issue.as_str().unwrap();
            text.contains(name) && text.contains("custom.toml")
        }));
    }

    let podman = root.join("podman");
    write_program(
        &podman,
        "#!/bin/sh\ncase $1 in\nps) echo podly-demo;;\ncontainer) printf 'sandbox\\tpodly-demo\\t2026-01-31 12:00:00.5 -0700 MST\\t/project dir\\n';;\nesac\n",
    );
    let boxes = run(&["ls", "--json"], 0);
    assert_eq!(boxes[0]["folder"], "/project dir");
    assert_eq!(boxes[0]["started"], "2026-01-31T19:00:00.5Z");
}

#[test]
fn image_builds_explain_reuse_and_changes() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let podman = root.join("podman");
    write_program(
        &podman,
        r#"#!/bin/sh
case "$1 $2" in
  "version "*) echo 5.0.0 ;;
  "image exists") test -f "$HOME/${3##*/}.built" ;;
  "image inspect")
    case "$4" in
      *podly.recipe*) echo "$RECIPE" ;;
      *json*) echo "$LABELS" ;;
      *) echo current-base ;;
    esac ;;
  "build "*)
    echo "$*" >> "$HOME/builds"
    while [ "$1" != -t ]; do shift; done
    : > "$HOME/${2##*/}.built" ;;
  "save "*) ;;
  *) exit 1 ;;
esac
"#,
    );
    let project = root.join(".podly");
    fs::create_dir(&project).unwrap();
    let recipe = "ARG BASE\nFROM $BASE\nCOPY setup /setup\n";
    fs::write(project.join("Containerfile"), recipe).unwrap();
    fs::write(project.join("setup"), "first").unwrap();
    let export = |labels: &str| {
        let out = host_cli(root)
            .env("RECIPE", format!("{:08x}", crc32fast::hash(recipe.as_bytes())))
            .env("LABELS", labels)
            .args(["images", "export", "--trust", "images.tar"])
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        String::from_utf8(out.stderr).unwrap()
    };
    let log = export("{}");
    assert!(log.contains(".podly/name"));
    for kind in ["base", "project", "proxy"] {
        assert!(log.contains(&format!("building {kind} image")));
    }
    let builds = || fs::read_to_string(root.join("builds")).unwrap();
    let first = builds();
    assert!(first.contains("podly.base-assets=") && first.contains("podly.proxy-assets="));
    assert!(first.contains("podly.base-id=current-base"));
    let digest = first.split_whitespace().find_map(|s| s.strip_prefix("podly.context=")).unwrap();
    let labels = format!(r#"{{"podly.context":"{digest}"}}"#);
    assert_eq!(first.lines().count(), 3);
    assert!(!export(&labels).contains("podly build"));
    fs::write(project.join("setup"), "second").unwrap();
    assert!(export(&labels).contains("build context changed"));
    assert!(export(r#"{"podly.base-id":"old"}"#).contains("base image changed"));
    assert!(export(r#"{"podly.base-assets":"old"}"#).contains("bundled base files changed"));
    assert!(export(r#"{"podly.proxy-assets":"old"}"#).contains("bundled proxy files changed"));
    assert_eq!(builds(), first, "warnings must not trigger builds");
    fs::write(project.join("name"), "portable").unwrap();
    assert!(!export("{}").contains(".podly/name"));
}

#[test]
fn describe_shows_resolved_agent_paths_before_files_exist() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    for (config, state, suffix) in
        [("PODLY_CONFIG_DIR", "PODLY_STATE_DIR", ""), ("XDG_CONFIG_HOME", "XDG_STATE_HOME", "podly")]
    {
        let mut cmd = host_cli(root);
        cmd.env(config, root.join("cfg")).env(state, root.join("state")).arg("info");
        let human = String::from_utf8(cmd.output().unwrap().stdout).unwrap();
        let json = json(cmd.arg("--json").output().unwrap(), 0);
        let agents = root.join("state").join(suffix).join("agents");
        for (label, key, path) in [
            ("Podly config", "config_dir", root.join("cfg").join(suffix)),
            ("Codex config", "codex_config", agents.join("codex/config.toml")),
            ("Claude config", "claude_config", agents.join("claude/settings.json")),
        ] {
            let value = path.to_str().unwrap().trim_end_matches('/');
            assert!(human.lines().any(|line| line.contains(label) && line.ends_with(value)), "{human}");
            assert_eq!(json[key], value);
            assert!(!path.is_file());
        }
    }
}

#[test]
fn submit_validates_arguments_and_inputs_before_enqueue() {
    for extra in [&[][..], &["--cmd", "true", "run.sh"], &["--cmd", "true", "--quiet", "--json"]] {
        let args = ["podly", "cluster", "submit"].iter().chain(extra);
        assert!(Cli::try_parse_from(args).is_err());
    }
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    fs::create_dir(root.join("sub")).unwrap();
    fs::write(root.join("file"), "a").unwrap();
    fs::write(root.join("sub/file"), "b").unwrap();
    for input in ["missing", "sub/file"] {
        let out = cli()
            .current_dir(root)
            .env("HOME", root)
            .args(["cluster", "submit", "--mailbox", ".", "--cmd", "true", "--force", "--dry-run"])
            .args(["--input", "file", "--input", input])
            .output()
            .unwrap();
        assert!(!out.status.success());
        assert!(String::from_utf8_lossy(&out.stderr).contains("--input"));
    }
    assert!(!root.join("schedule-v2").exists());
}

#[test]
fn only_a_worker_creates_a_mailbox() {
    // Such as a mount point whose shared folder is not mounted.
    let tmp = tempfile::tempdir().unwrap();
    let out = forced_submit(tmp.path(), &["--cmd", "true"], &[]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("not a mailbox yet"), "{out:?}");
    assert_eq!(fs::read_dir(tmp.path().join("mb")).unwrap().count(), 0);
}

#[test]
fn submit_catches_scripts_that_bash_would_run_by_mistake() {
    let tmp = tempfile::tempdir().unwrap();
    Mailbox::new(tmp.path().join("mb")).ensure_layout().unwrap();
    for (name, text, expected) in [
        ("a.py", "print(1)", "#!/usr/bin/env python3"),
        ("b.sh", "#!/bin/sh\r\ntrue\r\n", "Windows line endings"),
        ("c", "\x7fELF\0", "binary"),
        ("d.py", "#!/usr/bin/env python3\nprint(1)", ""),
        ("e", "true", ""),
    ] {
        fs::write(tmp.path().join(name), text).unwrap();
        let mut cmd = cluster_cmd(tmp.path(), &tmp.path().join("mb"));
        let out = cmd.current_dir(&tmp).args(["submit", "--force", "--dry-run", name]).output().unwrap();
        let err = String::from_utf8(out.stderr).unwrap();
        assert_eq!(out.status.success(), expected.is_empty(), "{name}: {err}");
        assert!(err.contains(expected), "{name}: {err}");
    }
}

#[test]
fn submit_wait_timeout_identifies_the_queued_task() {
    let (tmp, mb) = temp_mailbox("mb");
    mb.ensure_layout().unwrap();
    let out = forced_submit(tmp.path(), &["--cmd", "true"], &["--wait", "--timeout", "0", "--json"]);
    let told = String::from_utf8(out.stderr.clone()).unwrap();
    let reply = json(out, 124);
    let id = reply["task_id"].as_str().unwrap();
    // Known at once, while stdout has nothing but the result.
    assert_eq!(told.lines().next(), Some(format!("submitted {id}").as_str()));
    assert!(mb.is_queued(id).unwrap());
    assert_eq!(mb.read_task_spec(id).unwrap().unwrap().name, "true");
}
#[test]
fn submit_rejects_duplicate_and_unknown_spec_fields_before_queuing() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    for (json, issue) in [
        (r#"{"task_id":"one","task_id":"two"}"#, "duplicate field `task_id`"),
        (r#"{"resources":{},"resources":{"cpus":4}}"#, "duplicate field `resources`"),
        (r#"{"resources":{"cpus":1,"cp\u0075s":2}}"#, "duplicate field `resources.cpus`"),
        (r#"{"time_limit_sec":2,"time_limit_sec":1}"#, "duplicate field `time_limit_sec`"),
        (r#"{"outputs":{"required_files":[],"required_files":[]}}"#, "duplicate field `outputs.required_files`"),
        (r#"{"env":{"N":"1","N":"2"}}"#, "duplicate field `env.N`"),
        (r#"{"cpus":2}"#, "unknown field `cpus`"),
        (r#"{"resources":{"nested_podamn":true}}"#, "unknown field `resources.nested_podamn`"),
        (r#"{"time_limit":100}"#, "unknown field `time_limit`"),
        (r#"{"outputs":{"required_file":["out"]}}"#, "unknown field `outputs.required_file`"),
        (r#"{"resources":[]}"#, "object"),
        (r#"{}{}"#, "trailing characters"),
    ] {
        fs::write(root.join("spec.json"), json).unwrap();
        for extra in [&["--dry-run"][..], &[]] {
            let out = forced_submit(root, &["--spec", "spec.json", "--cpus", "4", "--cmd", "true"], extra);
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert!(!out.status.success() && stderr.contains(issue), "{json} yielded {out:?}");
        }
    }
    assert_eq!(fs::read_dir(root.join("mb")).unwrap().count(), 0);
}

#[test]
fn submission_merges_fields_before_applying_flags() {
    let tmp = tempfile::tempdir().unwrap();
    Mailbox::new(tmp.path().join("mb")).ensure_layout().unwrap();
    let root = tmp.path();
    fs::create_dir(root.join(".podly")).unwrap();
    fs::write(
        root.join(".podly/cluster_config.toml"),
        "default_cpus = 1\ndefault_ram_gb = 8\ndefault_time_limit_sec = 90\ndefault_worker = 'oak'\n",
    )
    .unwrap();
    fs::write(root.join("train.v2.sh"), "true").unwrap();
    let preview = |spec: &str, args: &[&str]| {
        fs::write(root.join("spec.json"), spec).unwrap();
        let out = forced_submit(root, &["--spec", "spec.json", "--dry-run", "--json", "train.v2.sh"], args);
        json(out, 0)["spec"].take()
    };
    let spec = preview(r#"{"resources":{"cpus":2}}"#, &[]);
    assert_eq!(spec["name"], "train.v2");
    assert_eq!(spec["target_worker"], "oak");
    assert_eq!(spec["resources"]["cpus"], 2);
    assert_eq!(spec["resources"]["ram_gb"], 8);
    assert_eq!(spec["time_limit_sec"], 90);

    let json = r#"{
        "name":"from-spec","target_worker":null,
        "resources":{"cpus":2,"nested_podman":true,"require_tags":["old"]},
        "time_limit_sec":42,"env":{"A":"old","B":"kept"}
    }"#;
    let spec = preview(json, &[]);
    assert_eq!(spec["name"], "from-spec");
    assert!(spec["target_worker"].is_null());
    assert_eq!(spec["time_limit_sec"], 42);
    let spec = preview(json, &["--name", "cli", "--cpus", "3", "--tag", "new", "--time-limit", "20", "-e", "A=flag"]);
    assert_eq!(spec["name"], "cli");
    assert_eq!(spec["resources"]["cpus"], 3);
    assert_eq!(spec["resources"]["ram_gb"], 8);
    assert_eq!(spec["resources"]["require_tags"], Value::from(vec!["new"]));
    assert_eq!(spec["time_limit_sec"], 20);
    assert_eq!(spec["env"]["A"], "flag");
    assert_eq!(spec["env"]["B"], "kept");
    let spec = preview(r#"{"resources":{"nested_podman":false}}"#, &["--nested-podman"]);
    assert_eq!(spec["resources"]["nested_podman"], true);
    let spec = preview(
        r#"{"shared_data":["base"],"outputs":{"required_files":["a"]}}"#,
        &["--shared-data", "added", "--require-output", "b"],
    );
    assert_eq!(spec["shared_data"], Value::from(vec!["base", "added"]));
    assert_eq!(spec["outputs"]["required_files"], Value::from(vec!["a", "b"]));
}

#[test]
fn submit_rejects_reused_ids_before_and_after_claim() {
    let (tmp, mb) = temp_mailbox("mb");
    let root = tmp.path();
    fs::write(root.join("spec.json"), r#"{"task_id":"example"}"#).unwrap();
    let submit = |extra: &[&str]| forced_submit(root, &["--spec", "spec.json", "--cmd", "true"], extra);
    let reject_duplicate = || {
        for flags in [&["--dry-run"][..], &[]] {
            let out = submit(flags);
            assert_eq!(out.status.code(), Some(1));
            assert!(String::from_utf8_lossy(&out.stderr).contains("already exists"));
        }
    };
    mb.ensure_layout().unwrap();
    fs::create_dir(root.join("mb/bundles/abandoned")).unwrap();
    assert_eq!(submit(&["--quiet"]).stdout, b"example\n");
    reject_duplicate();
    mb.cancel_task("example").unwrap();
    reject_duplicate();
    assert!(!mb.is_queued("example").unwrap());
    assert!(mb.read_task_result("example").unwrap().is_some());
}

#[test]
fn logs_preserve_raw_bytes_and_tail_the_selected_stream() {
    let (tmp, mb) = temp_mailbox("");
    let id = enqueue(&mb);
    mb.write_task_result(&TaskResult::new(id.clone(), "test".into(), "worker".into(), TerminalStatus::Succeeded))
        .unwrap();
    let dir = mb.delivery_dir(&id).unwrap().unwrap();
    fs::write(mb.live(&id).unwrap().join("stdout.log"), "stale").unwrap();
    let raw = b"raw\xff\0\r\nno trailing newline";
    fs::write(dir.join("stdout.log"), raw).unwrap();
    fs::write(dir.join("stderr.log"), "first\r\nlast").unwrap();
    let logs = |flags: &[&str]| {
        let out = cluster_cmd(tmp.path(), mb.root()).args(["logs", &id]).args(flags).output().unwrap();
        assert!(out.status.success());
        out.stdout
    };
    let stream = dir.join("stdout.log");
    let hidden = tmp.path().join("delayed");
    fs::rename(&stream, &hidden).unwrap();
    let follower = cluster_cmd(tmp.path(), mb.root())
        .args(["logs", &id, "-f"])
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    fs::rename(hidden, stream).unwrap();
    let output = follower.wait_with_output().unwrap();
    assert!(output.status.success());
    assert_eq!(output.stdout, raw);
    assert_eq!(logs(&[]), raw);
    assert_eq!(logs(&["--follow"]), raw);
    assert!(logs(&["--tail", "0"]).is_empty());
    assert_eq!(logs(&["--stderr", "--tail", "1"]), b"last");
    assert_eq!(logs(&["--tail", "2", "--follow"]), raw);
    let mut large = vec![b'x'; 20000];
    large.extend_from_slice(b"\nlast\r\n");
    fs::write(dir.join("stdout.log"), large).unwrap();
    assert_eq!(logs(&["--tail", "1"]), b"last\r\n");
}

#[test]
fn quiet_ids_cannot_be_cli_options_or_contain_controls() {
    let tmp = tempfile::tempdir().unwrap();
    for task_id in ["--help", "-V", "two\nlines", "escape\x1b[0m"] {
        let mut spec = Value::Null;
        spec["task_id"] = task_id.into();
        fs::write(tmp.path().join("spec"), spec.to_string()).unwrap();
        for mode in ["--quiet", "--dry-run"] {
            let out = cli()
                .env("HOME", tmp.path())
                .current_dir(tmp.path())
                .args(["cluster", "submit", "--mailbox", "mb", "--force", "--spec", "spec", "--cmd", "true", mode])
                .output()
                .unwrap();
            assert!(!out.status.success() && out.stdout.is_empty() && !out.stderr.contains(&0x1b), "{out:?}");
            assert!(!tmp.path().join("mb").exists());
        }
    }
}

#[test]
fn wait_counts_distinct_ids_and_rejects_paths() {
    let (_tmp, mb) = temp_mailbox("");
    let id = enqueue(&mb);
    mb.cancel_task(&id).unwrap();
    let result = json(cluster(&mb, &["wait", &id, &id, "--timeout", "0", "--json"]), 2);
    assert_eq!(result["status"], "canceled");
    let out = cluster(&mb, &["wait", &id]);
    let text = String::from_utf8(out.stdout).unwrap();
    // It never started, so there is nothing more to look at.
    assert!(text.contains("canceled while queued") && !text.contains("podly cluster logs"), "{text}");
    for invalid in ["", "..", "invalid/id", ".hidden", "/absolute"] {
        assert!(mb.cancel_task(invalid).is_err());
    }
}

#[test]
fn status_wait_and_logs_identify_an_unresolved_execution_without_finishing_it() {
    let (_tmp, mb) = temp_mailbox("");
    let id = enqueue(&mb);
    assert!(mb.try_claim(&id, "worker", "reg:old").unwrap());

    let detail = json(cluster(&mb, &["status", &id, "--json"]), 0);
    assert_ne!(detail["state"], "queued");
    assert_eq!(detail["claim"]["instance_id"], "reg:old");
    assert!(String::from_utf8_lossy(&cluster(&mb, &["status", &id]).stdout).contains("run `podly worker start` there"));
    mb.write_task_status(&task_status(&id, "worker", "reg:old", "running")).unwrap();
    mb.write_worker_status(&worker_status("worker", "reg:old", "offline")).unwrap();
    let wait = cluster(&mb, &["wait", &id, "--json", "--timeout", "1"]);
    assert_eq!(wait.status.code(), Some(2));
    let reply: Value = serde_json::from_slice(&wait.stdout).unwrap();
    assert_eq!(reply["error"], "worker_lost");
    assert!(reply["reasons"][&id].as_str().unwrap().contains("podly worker stop --gone --name worker"));
    let logs = cluster(&mb, &["logs", &id, "-f"]);
    assert!(!logs.status.success());
    assert!(String::from_utf8_lossy(&logs.stderr).contains("worker worker went offline"));
    assert!(mb.read_task_result(&id).unwrap().is_none());
    assert!(!mb.is_canceled(&id));
}

#[test]
fn bulk_cancel_reports_every_request_including_errors_and_repeats() {
    let (tmp, mb) = temp_mailbox("");
    let queued = enqueue(&mb);
    let running = enqueue(&mb);
    assert!(mb.try_claim(&running, "oak", "execution").unwrap());
    let cancel = |args: &[&str]| cluster_cmd(tmp.path(), mb.root()).args(["cancel"]).args(args).output().unwrap();
    let ids = ["../bad", &queued, "missing", &running, &queued];
    let out = cancel(&["--json", ids[0], ids[1], ids[2], ids[3], ids[4]]);
    assert_eq!(out.status.code(), Some(1));
    let reports: Vec<Value> = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(reports.len(), ids.len());
    let outcomes = ["error", "canceled_queued", "error", "signaled_running", "already_finished"];
    for ((report, id), outcome) in reports.iter().zip(ids).zip(outcomes) {
        assert_eq!(report["task_id"], id);
        assert_eq!(report["outcome"], outcome);
    }
    assert!(mb.is_canceled(&running) && mb.read_task_result(&running).unwrap().is_none());
    assert_eq!(mb.read_task_result(&queued).unwrap().unwrap().status, TerminalStatus::Canceled);
    let out = cancel(&ids);
    assert_eq!(out.status.code(), Some(1));
    let text = String::from_utf8(out.stdout).unwrap();
    assert_eq!(text.lines().count(), ids.len());
    for (line, id) in text.lines().zip(ids) {
        assert!(line.starts_with(id), "{text}");
    }
    assert_eq!(json(cancel(&[&running, "--json"]), 0)["outcome"], "signaled_running");
}

#[test]
fn cleanup_removes_only_terminal_mailbox_payloads_and_preserves_task_ids() {
    let (tmp, mb) = temp_mailbox("");
    let spec = TaskSpec { task_id: "done".into(), ..Default::default() };
    let id = mb.submit_task(&spec, b"true", &[]).unwrap();
    let unfinished = enqueue(&mb);
    assert!(mb.try_claim(&id, "oak", "execution").unwrap());
    let dir = mb.bundle_dir(&id).unwrap();
    let scratch = tmp.path().join("worker-local");
    fs::create_dir(&scratch).unwrap();
    fs::write(scratch.join("answer"), "kept").unwrap();
    fs::write(dir.join("input/file"), "contents").unwrap();
    let mut result = TaskResult::new(id.clone(), "test".into(), "oak".into(), TerminalStatus::Failed);
    result.output_files.push("file".into());
    result.local_artifacts_dir = Some(scratch.display().to_string());
    mb.write_task_result(&result).unwrap();
    let meta = mb.delivery_dir(&id).unwrap().unwrap();
    let output = mb.output_dir(&id).unwrap().unwrap();
    fs::create_dir(&output).unwrap();
    fs::write(output.join("file"), "contents").unwrap();
    for name in ["stdout.log", "stderr.log"] {
        fs::write(meta.join(name), "logs").unwrap();
    }
    std::os::unix::fs::symlink(&scratch, output.join("link")).unwrap();
    let receipt = fs::read(meta.join("result.json")).unwrap();
    let cleanup = |args: &[&str]| cluster_cmd(tmp.path(), mb.root()).args(["cleanup"]).args(args).output().unwrap();
    assert!(!cleanup(&[]).status.success());
    let preview = cleanup(&[&id, "--dry-run"]);
    assert!(preview.status.success());
    assert!(String::from_utf8_lossy(&preview.stdout).contains("would remove input/ and output/"));
    assert!(dir.join("input/file").is_file() && output.join("file").is_file());
    let out = cleanup(&[&unfinished, "../bad", &id, &id, "--json"]);
    assert_eq!(out.status.code(), Some(1));
    let reports: Vec<Value> = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(reports.len(), 4);
    for (report, outcome) in reports.iter().zip(["error", "error", "removed", "nothing_to_remove"]) {
        assert_eq!(report["outcome"], outcome);
    }
    assert!(mb.bundle_dir(&unfinished).unwrap().join("input").is_dir());
    assert!(!dir.join("input").exists() && !output.exists());
    for path in ["task.json", "inputs.json", "run.sh"] {
        assert!(dir.join(path).is_file(), "{path}");
    }
    assert!(meta.join("stdout.log").is_file() && meta.join("stderr.log").is_file());
    assert_eq!(fs::read(meta.join("result.json")).unwrap(), receipt);
    for cmd in ["wait", "status"] {
        let text = cluster(&mb, &[cmd, &id]);
        assert!(String::from_utf8_lossy(&text.stdout).contains("unavailable or cleaned up"));
    }
    let detail = json(cluster(&mb, &["status", &id, "--json"]), 0);
    assert_eq!(detail["state"], "failed");
    assert!(detail["output_directory"].is_null());
    assert_eq!(detail["result"]["output_files"][0], "file");
    // Logs go only when asked for. The result keeps its last lines.
    let live = mb.live(&id).unwrap().join("stdout.log");
    fs::write(&live, "logs").unwrap();
    let out = cleanup(&[&id, "--logs"]);
    assert_eq!(String::from_utf8_lossy(&out.stdout), format!("{id}: removed logs\n"));
    assert!(!meta.join("stdout.log").exists() && !meta.join("stderr.log").exists() && !live.exists());
    let log = cluster(&mb, &["logs", &id]);
    assert!(String::from_utf8_lossy(&log.stderr).contains("cleanup --logs"), "{log:?}");
    assert_eq!(fs::read(meta.join("result.json")).unwrap(), receipt);
    assert!(scratch.join("answer").is_file());
    assert!(mb.submit_task(&spec, b"true", &[]).is_err());
}

#[test]
fn cleanup_by_age_asks_first_and_touches_only_old_finished_tasks() {
    let (tmp, mb) = temp_mailbox("");
    let finish = |finished: &str| {
        let id = enqueue(&mb);
        let mut result = TaskResult::new(id.clone(), "test".into(), "oak".into(), TerminalStatus::Failed);
        result.finished_utc = finished.into();
        mb.write_task_result(&result).unwrap();
        id
    };
    let old = finish("2020-01-01T00:00:00Z");
    let new = finish(&podly::mailbox::now_utc_rfc3339());
    let damaged = finish("yesterday");
    let queued = enqueue(&mb);
    let input = |id: &str| mb.bundle_dir(id).unwrap().join("input");
    fs::write(input(&old).join("data"), vec![0; 2_500_000]).unwrap();
    fs::write(input(&damaged).join("data"), "x").unwrap();
    let cleanup = |args: &[&str]| cluster_cmd(tmp.path(), mb.root()).args(["cleanup"]).args(args).output().unwrap();

    for bad in ["30", "d", "-1d", "1y"] {
        assert_eq!(cleanup(&["--older-than", bad]).status.code(), Some(2), "{bad}");
    }
    assert_eq!(cleanup(&[&old, "--older-than", "30d"]).status.code(), Some(2));
    // Without a terminal there is nobody to ask.
    let refused = cleanup(&["--older-than", "30d"]);
    assert_eq!(refused.status.code(), Some(1));
    let text = String::from_utf8_lossy(&refused.stderr);
    assert!(text.contains("1 job finished at least 30d ago, holding 2.5 MB") && text.contains("--yes"), "{text}");
    let preview = cleanup(&["--older-than", "30d", "--dry-run"]);
    assert!(String::from_utf8_lossy(&preview.stdout).contains("would remove input/"));
    assert!(input(&old).is_dir());

    // The unreadable date is reported. The other tasks are still handled.
    let out = cleanup(&["--older-than", "30d", "--yes"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stderr).contains(&damaged));
    assert!(!input(&old).exists());
    assert!([&new, &damaged, &queued].iter().all(|id| input(id).is_dir()));
    let again = cleanup(&["--older-than", "30d", "--yes"]);
    assert!(String::from_utf8_lossy(&again.stderr).contains("no inputs or outputs left"));
}

#[test]
fn cleanup_declines_mismatched_results_and_symlinked_directories() {
    use std::os::unix::fs::symlink;
    let (tmp, mb) = temp_mailbox("");
    let id = enqueue(&mb);
    mb.write_task_result(&TaskResult::new(id.clone(), "test".into(), "oak".into(), TerminalStatus::Failed)).unwrap();
    let task = mb.bundle_dir(&id).unwrap();
    let outside = tmp.path().join("outside");
    fs::create_dir(&outside).unwrap();
    fs::write(outside.join("file"), "kept").unwrap();
    let refuse = || {
        for args in [&["--dry-run"][..], &[]] {
            let out = cluster_cmd(tmp.path(), mb.root()).args(["cleanup", &id]).args(args).output().unwrap();
            assert_eq!(out.status.code(), Some(1), "{out:?}");
            assert!(task.join("input").is_dir() && outside.join("file").is_file());
        }
    };
    symlink(&outside, mb.output_dir(&id).unwrap().unwrap()).unwrap();
    refuse();
    fs::remove_file(mb.output_dir(&id).unwrap().unwrap()).unwrap();
    let receipt = mb.delivery_dir(&id).unwrap().unwrap().join("result.json");
    let original = fs::read_to_string(&receipt).unwrap();
    fs::write(&receipt, original.replace(&id, "other")).unwrap();
    refuse();
    fs::write(&receipt, original).unwrap();
    fs::rename(&task, outside.join("task")).unwrap();
    symlink(outside.join("task"), &task).unwrap();
    refuse();
}

#[test]
fn status_and_wait_show_recoverable_output_alongside_the_primary_error() {
    let (_tmp, mb) = temp_mailbox("");
    let id = enqueue(&mb);
    let mut result = TaskResult::new(id.clone(), "test".into(), "oak".into(), TerminalStatus::Failed);
    result.error = Some("script failed".into());
    result.output_error = Some("copy interrupted".into());
    result.local_artifacts_dir = Some("/scratch/work/run".into());
    mb.write_task_result(&result).unwrap();
    for (command, code) in [("status", 0), ("wait", 1)] {
        let out = cluster(&mb, &[command, &id]);
        assert_eq!(out.status.code(), Some(code));
        let text = String::from_utf8(out.stdout).unwrap();
        for expected in ["script failed", "copy interrupted", "/scratch/work/run on oak", "submit --worker oak"] {
            assert!(text.contains(expected), "{text}");
        }
    }
}

#[test]
fn show_pin_mismatch_stale_owner_and_pending_cancel_without_deciding_outcome() {
    let (_tmp, mb) = temp_mailbox("");
    mb.ensure_layout().unwrap();
    let run = |args: &[&str]| cluster(&mb, args);
    let preview = run(&["submit", "--worker", "oak", "--cmd", "true", "--dry-run", "--json"]);
    let preview = json(preview, 1);
    assert_eq!(preview["error"], "no_matching_worker");
    assert_eq!(preview["scheduling"]["mismatches"]["oak"], "no heartbeat found");
    let queued = run(&["submit", "--worker", "oak", "--cmd", "true", "--force", "--quiet"]);
    let id = String::from_utf8(queued.stdout).unwrap();
    let id = id.trim();
    assert!(String::from_utf8_lossy(&run(&["status", id]).stdout).contains("no match on oak"));
    assert!(mb.try_claim(id, "oak", "first").unwrap());
    let task = mb.bundle_dir(id).unwrap().join("task.json");
    fs::rename(&task, task.with_extension("hidden")).unwrap();
    let detail = json(run(&["status", id, "--json"]), 0);
    assert_eq!((&detail["state"], &detail["owner_state"]), (&"lost".into(), &"never reported".into()));
    fs::rename(task.with_extension("hidden"), &task).unwrap();
    let stale =
        WorkerStatus { heartbeat_utc: "2022-01-01T00:00:00Z".into(), ..worker_status("oak", "first", "online") };
    mb.write_worker_status(&stale).unwrap();
    mb.write_task_status(&task_status(id, "oak", "first", "running")).unwrap();
    mb.cancel_task(id).unwrap();
    let detail = json(run(&["status", id, "--json"]), 0);
    assert_eq!((&detail["state"], &detail["status"]["phase"]), (&"lost".into(), &"running".into()));
    assert_eq!(detail["owner_state"], "STALE");
    assert_eq!(detail["cancel_requested"], true);
    let rows = run(&["status"]);
    assert!(String::from_utf8_lossy(&rows.stdout).contains("worker oak is silent, last seen"));
    // Too short to be sure, but it says what `status` says.
    let waited = json(run(&["wait", id, "--timeout", "0", "--json"]), 124);
    assert_eq!(waited["unfinished"][id]["state"], "lost");
    assert!(mb.read_task_result(id).unwrap().is_none());
}

#[test]
fn a_failed_scan_does_not_look_like_an_empty_cluster() {
    let (tmp, mb) = temp_mailbox("");
    assert!(mb.root().exists());
    fs::write(tmp.path().join("notes.txt"), "someone else's files").unwrap();
    for cmd in ["workers", "status"] {
        let output = cluster(&mb, &[cmd, "--json"]);
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        assert!(String::from_utf8_lossy(&output.stderr).contains("is not a mailbox"));
    }
}

#[test]
fn runtime_directories_cannot_occupy_a_future_database_revision() {
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("db");
    let mut original = podly_db::Database::create(&db).unwrap();
    let alias = tmp.path().join("alias");
    std::os::unix::fs::symlink(&db, &alias).unwrap();
    for root in [db.clone(), alias, tmp.path().join("missing/../db"), tmp.path().join("missing/../alias")] {
        let bad = root.join("1/deeper");
        assert!(Mailbox::new(&bad).ensure_layout().is_err());
        let run = cli()
            .env("HOME", tmp.path())
            .args(["worker", "run", "--unsandboxed-test", "--mailbox"])
            .arg(tmp.path().join("mb"))
            .arg("--scratch")
            .arg(&bad)
            .output()
            .unwrap();
        assert!(!run.status.success());
        assert!(!tmp.path().join("missing").exists());
    }
    assert_eq!(original.snapshot().unwrap().version().revision(), 0);
}

#[test]
fn a_queued_cancellation_never_selects_provisional_logs() {
    let (_tmp, mb) = temp_mailbox("");
    let id = enqueue(&mb);
    mb.cancel_task(&id).unwrap();
    fs::write(mb.live(&id).unwrap().join("stdout.log"), b"stale").unwrap();
    let out = cluster(&mb, &["logs", &id, "--follow"]);
    assert!(out.status.success() && out.stdout.is_empty());
}

#[test]
fn dry_run_and_submission_reject_unschedulable_identifiers_before_creation() {
    let tmp = tempfile::tempdir().unwrap();
    let mb = tmp.path().join("mb");
    for dry in [false, true] {
        let mut command = cluster_cmd(tmp.path(), &mb);
        command.args(["submit", "--force", "--worker", &"x".repeat(4097), "--cmd", "true"]);
        if dry {
            command.arg("--dry-run");
        }
        let out = command.output().unwrap();
        assert!(!out.status.success());
        assert!(String::from_utf8_lossy(&out.stderr).contains("invalid submission"));
        assert_eq!(fs::read_dir(&mb).unwrap().count(), 0);
    }
}

#[test]
fn waiting_for_a_derived_result_retries_hidden_metadata() {
    let (tmp, mb) = temp_mailbox("");
    let id = enqueue(&mb);
    mb.cancel_task(&id).unwrap();
    let metadata = mb.bundle_dir(&id).unwrap().join("task.json");
    let hidden = tmp.path().join("hidden");
    fs::rename(&metadata, &hidden).unwrap();
    let wait = || cluster(&mb, &["wait", &id, "--timeout", "0", "--json"]);
    let out = wait();
    assert_eq!(out.status.code(), Some(124), "{out:?}");
    fs::rename(hidden, metadata).unwrap();
    assert_eq!(wait().status.code(), Some(2));
}

#[test]
fn waiting_retries_an_invisible_schedule_without_reinitializing() {
    let (tmp, mb) = temp_mailbox("mb");
    let root = mb.root();
    let id = enqueue(&mb);
    let db = root.join("schedule-v2");
    let hidden = tmp.path().join("hidden");
    fs::rename(&db, &hidden).unwrap();
    let probe = root.join(".podly-doctor-abcdef");
    fs::create_dir(&probe).unwrap();
    let wait = || cluster_cmd(tmp.path(), root).args(["wait", &id, "--timeout", "0", "--json"]).output().unwrap();
    assert_eq!(json(wait(), 124)["error"], "wait_timeout");
    assert!(Mailbox::new(root).ensure_layout().is_err());
    assert!(!db.exists());
    fs::remove_dir(probe).unwrap();
    fs::rename(hidden, &db).unwrap();
    assert!(Mailbox::new(root).is_queued(&id).unwrap());
    let identity = db.join("identity");
    let hidden = tmp.path().join("hidden");
    fs::rename(&identity, &hidden).unwrap();
    let out = wait();
    assert_eq!(out.status.code(), Some(124), "{out:?}");
    assert!(!identity.exists());
    fs::write(&identity, b"invalid").unwrap();
    let out = wait();
    // An unreadable mailbox says nothing about the job.
    assert_eq!(out.status.code(), Some(124), "{out:?}");
    let warning = format!("cannot check {id}, trying again: cannot read {}", db.display());
    assert!(String::from_utf8_lossy(&out.stderr).contains(&warning), "{out:?}");
    fs::rename(hidden, identity).unwrap();
}

#[test]
fn status_reads_only_the_first_queued_jobs() {
    let (_tmp, mb) = temp_mailbox("");
    let ids: Vec<_> = (0..25).map(|_| enqueue(&mb)).collect();
    // Unreadable files prove that nobody needed them.
    fs::remove_file(mb.bundle_dir(&ids[24]).unwrap().join("task.json")).unwrap();
    let out = cluster(&mb, &["status"]).stdout;
    let text = String::from_utf8(out).unwrap();
    assert!(text.contains(&ids[0]) && text.contains(&ids[19]) && !text.contains(&ids[20]), "{text}");
    assert!(text.contains("5 more queued jobs hidden") && !text.contains("unreadable"), "{text}");
    let all = String::from_utf8(cluster(&mb, &["status", "--all"]).stdout).unwrap();
    assert!(ids.iter().all(|id| all.contains(id)) && !all.contains("jobs hidden"), "{all}");
}

#[test]
fn most_recent_scheduler_decisions_are_shown_first() {
    let (_tmp, mb) = temp_mailbox("");
    for n in (10..=21).rev() {
        let spec = TaskSpec { task_id: format!("test-{n}"), ..Default::default() };
        let id = mb.submit_task(&spec, b"true", &[]).unwrap();
        mb.cancel_task(&id).unwrap();
    }
    let results = json(cluster(&mb, &["status", "--json"]), 0);
    let ids: Vec<_> = results.as_array().unwrap().iter().map(|r| r["task_id"].as_str().unwrap()).collect();
    assert_eq!(ids, (10..20).map(|n| format!("test-{n}")).collect::<Vec<_>>());
}

#[test]
fn command_hints_quote_task_ids_as_one_word() {
    let tmp = tempfile::tempdir().unwrap();
    Mailbox::new(tmp.path().join("mb")).ensure_layout().unwrap();
    let id = "test's run (1)";
    fs::write(
        tmp.path().join("spec"),
        serde_json::to_vec(&std::collections::BTreeMap::from([("task_id", id)])).unwrap(),
    )
    .unwrap();
    let call = |args: &[&str]| cluster_cmd(tmp.path(), &tmp.path().join("mb")).args(args).output().unwrap();
    let out = call(&["submit", "--force", "--spec", "spec", "--cmd", "true"]);
    assert!(out.status.success(), "{out:?}");
    let argument = r"'test'\''s run (1)'";
    assert!(String::from_utf8(out.stdout).unwrap().contains(&format!("podly cluster wait {argument}")));
    let mb = Mailbox::new(tmp.path().join("mb"));
    assert!(mb.try_claim(id, "oak", "x").unwrap());
    crash(&mb, "oak");
    let out = call(&["wait", id]);
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8(out.stdout).unwrap().contains(&format!("podly cluster resubmit {argument}")));
}

#[test]
fn explicit_mailboxes_are_independent_of_unused_saved_settings() {
    let tmp = tempfile::tempdir().unwrap();
    fs::write(tmp.path().join("worker_config.toml"), "[").unwrap();
    let mb = tmp.path().join("mb");
    let run = || {
        let mut command = cli();
        command.env("HOME", tmp.path()).env("PODLY_CONFIG_DIR", tmp.path()).args(["cluster", "workers", "--json"]);
        command
    };
    assert!(!run().output().unwrap().status.success());
    let typo = run().env("PODLY_MAILBOX", &mb).output().unwrap();
    assert!(String::from_utf8(typo.stderr).unwrap().contains("there is no mailbox folder at"));
    assert!(!mb.exists());
    fs::create_dir(&mb).unwrap();
    for args in [vec!["--json"], vec![]] {
        let out = cli().env_clear().args(["cluster", "workers", "--mailbox"]).arg(&mb).args(args).output().unwrap();
        assert_eq!(out.status.code(), Some(1));
        assert!(out.stdout.is_empty());
        assert!(String::from_utf8(out.stderr).unwrap().contains("podly worker start"));
    }
    assert_eq!(fs::read_dir(&mb).unwrap().count(), 0);
    Mailbox::new(&mb).ensure_layout().unwrap();
    for out in [
        run().env("PODLY_MAILBOX", &mb).output().unwrap(),
        run().arg("--mailbox").arg(&mb).output().unwrap(),
        run().env_clear().env("PODLY_MAILBOX", &mb).output().unwrap(),
        run().env_clear().arg("--mailbox").arg(&mb).output().unwrap(),
    ] {
        assert!(out.status.success(), "{out:?}");
        assert_eq!(serde_json::from_slice::<Vec<Value>>(&out.stdout).unwrap().len(), 0);
    }
    let human = cli().env_clear().args(["cluster", "workers", "--mailbox"]).arg(&mb).output().unwrap();
    assert!(human.status.success());
    assert!(String::from_utf8(human.stdout).unwrap().contains("no worker heartbeats visible"));
}

#[test]
fn claude_status_line_handles_full_and_minimal_payloads() {
    let run = |payload: &str| {
        let mut child = Command::new("python3")
            .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/claude-statusline/statusline.py"))
            .env("NO_COLOR", "1")
            .env("HOME", "/home/dev")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(payload.as_bytes()).unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success());
        String::from_utf8(out.stdout).unwrap()
    };
    assert_eq!(run("{}"), "Claude\n");
    let full = r#"{"model":{"display_name":"Opus"},"effort":{"level":"high"},"workspace":{"current_dir":"/home/dev/x"},
        "session_name":"fix\u001b[31m\nit","context_window":{"remaining_percentage":41.6},
        "rate_limits":{"five_hour":{"used_percentage":95},"seven_day":null},"cost":{"total_cost_usd":1.234}}"#;
    assert_eq!(run(full), "Opus high · ~/x · fix [31m it · ctx 42% left · 5h 5% left · $1.23\n");
}

#[test]
fn a_crashed_task_shows_its_log_and_can_be_submitted_again() {
    let (_tmp, mb) = temp_mailbox("");
    let data = tempfile::tempdir().unwrap();
    fs::create_dir(data.path().join("set")).unwrap();
    fs::write(data.path().join("set/file"), "contents").unwrap();
    let mut spec = TaskSpec { name: "train".into(), ..Default::default() };
    spec.resources.cpus = 3;
    let id = mb.submit_task(&spec, b"echo hi", &[(data.path().join("set"), "set".into())]).unwrap();
    assert!(mb.try_claim(&id, "oak", "execution").unwrap());
    fs::create_dir_all(mb.live(&id).unwrap()).unwrap();
    fs::write(mb.live(&id).unwrap().join("stdout.log"), "epoch 1\n").unwrap();
    crash(&mb, "oak");

    let wait = cluster(&mb, &["wait", &id]);
    assert_eq!(wait.status.code(), Some(2));
    let text = String::from_utf8(wait.stdout).unwrap();
    for part in ["crashed", "may have run partly", &format!("podly cluster resubmit {id}")] {
        assert!(text.contains(part), "{text}");
    }
    let logs = cluster(&mb, &["logs", &id]);
    assert_eq!(String::from_utf8_lossy(&logs.stdout), "epoch 1\n");
    assert!(String::from_utf8_lossy(&logs.stderr).contains("may be incomplete"));

    let copy = json(cluster(&mb, &["resubmit", &id, "--json"]), 0);
    assert_eq!((&copy["replaces"], &copy["now_waiting"]), (&id.clone().into(), &Value::Array(Vec::new())));
    let new = copy["task_id"].as_str().unwrap();
    assert!(mb.is_queued(new).unwrap() && new != id);
    // Following the same advice again would only fail.
    let status = String::from_utf8(cluster(&mb, &["status", &id]).stdout).unwrap();
    assert!(status.contains(new) && !status.contains("Submit it again"), "{status}");
    let copied = mb.read_task_spec(new).unwrap().unwrap();
    assert_eq!((copied.name.as_str(), copied.resources.cpus), ("train", 3));
    let bundle = mb.bundle_dir(new).unwrap();
    assert_eq!(fs::read(bundle.join("run.sh")).unwrap(), b"echo hi");
    assert_eq!(fs::read(bundle.join("input/set/file")).unwrap(), b"contents");
    assert_eq!(mb.read_task_result(&id).unwrap().unwrap().status, TerminalStatus::Crashed);
    assert!(cluster(&mb, &["cleanup", &id]).status.success());
    // One new attempt is enough, and the next one replaces that.
    let refused = cluster(&mb, &["resubmit", &id]);
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains(&format!("latest replacement is `{new}`")),
        "{refused:?}"
    );
    mb.cancel_task(new).unwrap();
    assert!(cluster(&mb, &["cleanup", new]).status.success());
    let refused = cluster(&mb, &["resubmit", new]);
    assert!(String::from_utf8_lossy(&refused.stderr).contains("files were deleted by cleanup"), "{refused:?}");
}

#[test]
fn one_damaged_file_hides_neither_other_tasks_nor_other_workers() {
    let (_tmp, mb) = temp_mailbox("");
    let (good, bad, open) = (enqueue(&mb), enqueue(&mb), enqueue(&mb));
    for id in [&good, &bad] {
        mb.write_task_result(&TaskResult::new(id.clone(), "test".into(), "oak".into(), TerminalStatus::Succeeded))
            .unwrap();
    }
    fs::write(mb.delivery_dir(&bad).unwrap().unwrap().join("result.json"), "{").unwrap();
    let rows = json(cluster(&mb, &["status", "--json"]), 0);
    let state = |id: &str| rows.as_array().unwrap().iter().find(|r| r["task_id"] == *id).unwrap()["state"].clone();
    assert_eq!((state(&good), state(&bad), state(&open)), ("succeeded".into(), "unreadable".into(), "queued".into()));

    assert!(mb.try_claim(&open, "elm", "e1").unwrap());
    mb.write_worker_status(&worker_status("oak", "test", "online")).unwrap();
    mb.write_worker_status(&worker_status("elm", "e1", "online")).unwrap();
    fs::write(mb.root().join("live/e1/worker.json"), "{").unwrap();
    let workers = json(cluster(&mb, &["workers", "--json"]), 0);
    let states: Vec<_> = workers.as_array().unwrap().iter().map(|n| (&n["worker"], &n["effective_state"])).collect();
    assert_eq!(states, [(&"elm".into(), &"unreadable".into()), (&"oak".into(), &"online".into())]);
}

#[test]
fn identical_cancels_at_the_same_moment_all_succeed() {
    let (_tmp, mb) = temp_mailbox("");
    for _ in 0..5 {
        let id = enqueue(&mb);
        let children: Vec<_> = (0..8)
            .map(|_| {
                cluster_cmd(mb.root(), mb.root())
                    .args(["cancel", &id])
                    .stdout(std::process::Stdio::piped())
                    .stderr(std::process::Stdio::piped())
                    .spawn()
                    .unwrap()
            })
            .collect();
        for child in children {
            let out = child.wait_with_output().unwrap();
            assert!(out.status.success(), "{out:?}");
        }
    }
}

#[test]
fn json_names_the_command_the_inputs_and_the_output_folder() {
    let (tmp, mb) = temp_mailbox("mb");
    let work = tmp.path().join("work");
    fs::create_dir_all(work.join("src/empty")).unwrap();
    fs::write(work.join("src/main.rs"), "fn main() {}").unwrap();
    fs::write(work.join("data"), "abc").unwrap();
    let run = |args: &[&str]| cluster_cmd(&work, mb.root()).args(args).output().unwrap();
    let submit = ["submit", "--force", "--json", "--cmd", "make\ntest", "--input", "src", "--input", "data"];
    mb.ensure_layout().unwrap();
    let preview = json(run(&[&submit[..], &["--dry-run"]].concat()), 0);
    let id = json(run(&submit), 0)["task_id"].as_str().unwrap().to_owned();
    let detail = json(run(&["status", &id, "--json"]), 0);
    for reply in [&preview, &detail] {
        assert_eq!(reply["command"], "make\ntest");
        let inputs = reply["inputs"].as_array().unwrap();
        let sizes: Vec<_> = inputs.iter().map(|i| (&i["name"], i["files"].as_u64(), i["bytes"].as_u64())).collect();
        assert_eq!(sizes, [(&"src".into(), Some(1), Some(12)), (&"data".into(), Some(1), Some(3))]);
    }
    assert!(preview["inputs"][0].get("sha256").is_none());
    // The same as sha256sum prints.
    let abc = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
    assert_eq!(detail["inputs"][1]["sha256"], abc);

    // The digest of a folder depends on its contents alone.
    let digest = |id: &str| json(run(&["status", id, "--json"]), 0)["inputs"][0]["sha256"].clone();
    let again = || json(run(&submit), 0)["task_id"].as_str().unwrap().to_owned();
    assert_eq!(digest(&again()), digest(&id));
    fs::rename(work.join("src/empty"), work.join("src/other")).unwrap();
    let renamed = digest(&again());
    assert!(renamed != digest(&id) && renamed.as_str().unwrap().len() == 64);

    fs::write(work.join("run.sh"), "true").unwrap();
    let script = json(run(&["submit", "--force", "--json", "run.sh"]), 0);
    let script = json(run(&["status", script["task_id"].as_str().unwrap(), "--json"]), 0);
    assert!(script["command"].is_null() && script["inputs"] == Value::Array(Vec::new()));
    assert_eq!(script["spec"]["script"], "run.sh");

    // The preview refuses what a submission would refuse.
    let own = mb.root().join("live");
    let own = ["submit", "--force", "--cmd", "true", "--input", own.to_str().unwrap()];
    for args in [&[&own[..], &["--dry-run"]].concat()[..], &own] {
        let out = run(args);
        assert_eq!(out.status.code(), Some(1));
        assert!(String::from_utf8_lossy(&out.stderr).contains("input includes its own mailbox"), "{out:?}");
    }

    mb.write_task_result(&TaskResult::new(id.clone(), "test".into(), "oak".into(), TerminalStatus::Succeeded)).unwrap();
    let output = mb.output_dir(&id).unwrap().unwrap();
    fs::create_dir_all(&output).unwrap();
    let wait = || json(run(&["wait", &id, "--json"]), 0);
    assert_eq!(wait()["output_directory"], output.to_str().unwrap());
    assert_eq!(wait()["status"], "succeeded");
    fs::remove_dir_all(&output).unwrap();
    assert!(wait()["output_directory"].is_null());
}

#[test]
fn a_timeout_shows_the_last_known_state_of_each_unfinished_job() {
    let (_tmp, mb) = temp_mailbox("");
    let (queued, starting, running, done) = (enqueue(&mb), enqueue(&mb), enqueue(&mb), enqueue(&mb));
    mb.cancel_task(&done).unwrap();
    assert!(mb.try_claim(&starting, "oak", "first").unwrap() && mb.try_claim(&running, "oak", "first").unwrap());
    let busy = WorkerStatus {
        exclusive_task: Some(running.clone()),
        cpus_total: 4,
        ram_gb_total: 8,
        ..worker_status("oak", "first", "online")
    };
    mb.write_worker_status(&busy).unwrap();
    mb.write_task_status(&task_status(&running, "oak", "first", "running")).unwrap();
    let ids = [&queued, &starting, &running, &done].map(String::as_str);
    let wait = |args: &[&str]| cluster(&mb, &[&["wait", "--timeout", "0"], &ids[..], args].concat());
    let reply = json(wait(&["--json"]), 124);
    assert_eq!(reply["error"], "wait_timeout");
    let unfinished = reply["unfinished"].as_object().unwrap();
    assert_eq!(unfinished.len(), 3);
    let state = |id: &str| (unfinished[id]["state"].as_str().unwrap(), unfinished[id]["worker"].as_str());
    assert_eq!(state(&queued), ("queued", None));
    assert_eq!(unfinished[&queued]["scheduling"]["blocked_workers"]["oak"], "exclusive_job");
    assert_eq!(state(&starting), ("starting", Some("oak")));
    assert_eq!(state(&running), ("running", Some("oak")));
    assert!(unfinished[&running].get("scheduling").is_none());
    assert_eq!(reply["finished"][&done]["status"], "canceled");
    assert!(reply["finished"][&done]["output_directory"].is_null());

    let text = String::from_utf8(wait(&[]).stderr).unwrap();
    assert!(text.contains("(1/4 finished)"), "{text}");
    assert!(text.contains(&format!("{queued}  queued  oak: exclusive job")), "{text}");
    assert!(text.contains(&format!("{running}  running  on oak")), "{text}");
    let unknown = json(cluster(&mb, &["wait", "no-such-job", "--timeout", "0", "--json"]), 124);
    assert_eq!(unknown["unfinished"]["no-such-job"]["state"], "unknown");
}

#[test]
fn an_older_mailbox_is_refused_and_left_alone() {
    let tmp = tempfile::tempdir().unwrap();
    let old = tmp.path().join("mb");
    fs::create_dir_all(old.join("schedule-v1")).unwrap();
    fs::create_dir(old.join("bundles")).unwrap();
    for args in [&["workers"][..], &["status"], &["submit", "--force", "--cmd", "true"]] {
        let out = cluster_cmd(tmp.path(), &old).args(args).output().unwrap();
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert!(String::from_utf8_lossy(&out.stderr).contains("a mailbox from podly 0.3. Use a new folder"), "{out:?}");
    }
    // At once, because it cannot become usable.
    let wait = cluster_cmd(tmp.path(), &old).args(["wait", "some-job", "--json"]).output().unwrap();
    assert_eq!(json(wait, 3)["error"], "mailbox_unreadable");
    assert!(Mailbox::new(&old).ensure_layout().is_err());
    assert_eq!(fs::read_dir(&old).unwrap().count(), 2);
}

#[test]
fn info_and_the_job_reference_make_sense_inside_a_sandbox() {
    let tmp = tempfile::tempdir().unwrap();
    let info = |inside: &str| {
        let out = host_cli(tmp.path()).env("PODLY_SANDBOX", inside).args(["info", "--json"]).output().unwrap();
        let told = String::from_utf8(out.stderr.clone()).unwrap().contains("un `podly info` on the host");
        (out.status.success(), told, serde_json::from_slice::<Value>(&out.stdout).ok())
    };
    assert!(matches!(info(""), (true, false, Some(shown)) if shown["inside_sandbox"] == false));
    // Usually there is no Podman inside, and everything it could show is wrong.
    assert!(matches!(info("1"), (false, true, None)));
    write_program(&tmp.path().join("podman"), "#!/bin/sh\ntest $1 = version && echo 5.0.0\n");
    assert!(matches!(info("1"), (true, true, Some(shown)) if shown["inside_sandbox"] == true));
    // Whoever reads this has no other page at hand.
    let spec = String::from_utf8(host_cli(tmp.path()).args(["cluster", "spec"]).output().unwrap().stdout).unwrap();
    let links: Vec<_> = spec.split("](").skip(1).collect();
    assert!(!links.is_empty() && links.iter().all(|link| link.starts_with("https://github.com/")), "{links:?}");
}

#[test]
fn jobs_can_be_told_apart_by_the_project_they_came_from() {
    let (tmp, mb) = temp_mailbox("mb");
    mb.ensure_layout().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    for dir in ["one/.git", "one/src", "two"] {
        fs::create_dir_all(root.join(dir)).unwrap();
    }
    let run = |dir: &str, args: &[&str]| {
        cluster_cmd(&root, mb.root()).current_dir(root.join(dir)).args(args).output().unwrap()
    };
    let submit = |dir: &str| {
        let out = run(dir, &["submit", "--force", "-q", "--name", "build", "--cmd", "true"]);
        String::from_utf8(out.stdout).unwrap().trim().to_owned()
    };
    let (one, two) = (submit("one/src"), submit("two"));
    let mine = |dir: &str| {
        let rows = json(run(dir, &["status", "--mine", "--json"]), 0);
        rows.as_array().unwrap().iter().map(|row| row["task_id"].as_str().unwrap().to_owned()).collect::<Vec<_>>()
    };
    assert_eq!((mine("one"), mine("two"), mine(".")), (vec![one.clone()], vec![two.clone()], vec![]));
    let detail = json(run(".", &["status", &one, "--json"]), 0);
    assert_eq!(detail["spec"]["submitted_from"], root.join("one").to_str().unwrap());
    // Whoever submits it again is the one to ask.
    let new = json(run("two", &["resubmit", &one, "--json"]), 0)["task_id"].as_str().unwrap().to_owned();
    mb.cancel_task(&two).unwrap();
    assert_eq!(mine("two"), [new, two]);
    let none = run(".", &["status", "--mine"]);
    assert!(String::from_utf8_lossy(&none.stdout).contains("no jobs submitted from "), "{none:?}");
}

#[test]
fn an_empty_folder_does_not_look_like_a_mailbox_without_jobs() {
    let tmp = tempfile::tempdir().unwrap();
    let empty = tmp.path().join("mb");
    fs::create_dir(&empty).unwrap();
    for args in [&["status"][..], &["status", "some-job"], &["logs", "some-job"], &["cancel", "some-job"]] {
        let out = cluster_cmd(tmp.path(), &empty).args(args).output().unwrap();
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert!(String::from_utf8_lossy(&out.stderr).contains("Check the shared mount"), "{out:?}");
    }
}

#[test]
fn a_file_that_cannot_be_read_is_named_before_and_during_submission() {
    let (tmp, mb) = temp_mailbox("mb");
    mb.ensure_layout().unwrap();
    let secret = tmp.path().join("project/secret");
    fs::create_dir(secret.parent().unwrap()).unwrap();
    fs::write(&secret, "x").unwrap();
    let git = |args: &[&str]| {
        assert!(Command::new("git").arg("-C").arg(secret.parent().unwrap()).args(args).status().unwrap().success());
    };
    git(&["init", "-q"]);
    fs::set_permissions(&secret, fs::Permissions::from_mode(0o0)).unwrap();
    if fs::File::open(&secret).is_ok() {
        return; // Root can read everything.
    }
    for option in ["--input", "--worktree"] {
        for more in [&["--dry-run"][..], &[]] {
            let args = ["submit", "--force", option, "project", "--cmd", "true"];
            let out = cluster_cmd(tmp.path(), mb.root()).args(args).args(more).output().unwrap();
            assert_eq!(out.status.code(), Some(1), "{out:?}");
            assert!(String::from_utf8_lossy(&out.stderr).contains("project/secret: Permission denied"), "{out:?}");
        }
    }
}

#[test]
fn a_script_can_find_the_newest_job_with_a_name() {
    let (_tmp, mb) = temp_mailbox("");
    let submit = |name: &str, utc: &str| {
        let spec = TaskSpec { name: name.into(), submitted_utc: utc.into(), ..Default::default() };
        mb.submit_task(&spec, b"true", &[]).unwrap()
    };
    // The list has finished jobs last, so its order alone does not tell.
    let old = submit("build", "2026-01-01T00:00:00Z");
    let newest = submit("build", "2026-01-03T00:00:00Z");
    let running = submit("build", "2026-01-02T00:00:00Z");
    let other = submit("other", "2026-01-04T00:00:00Z");
    mb.cancel_task(&newest).unwrap();
    assert!(mb.try_claim(&running, "oak", "first").unwrap());
    let jobs = json(cluster(&mb, &["status", "--all", "--json"]), 0);
    let jobs = jobs.as_array().unwrap();
    let builds = jobs.iter().filter(|job| job["name"] == "build");
    assert_eq!(builds.max_by_key(|job| job["submitted_utc"].as_str().unwrap()).unwrap()["task_id"], newest);
    assert!([&old, &other].iter().all(|id| jobs.iter().any(|job| job["task_id"] == **id)));
}

/// Finish a job as if a worker had run it, with one output file.
fn finish(mb: &Mailbox, id: &str, status: TerminalStatus) {
    let mut result = TaskResult::new(id.into(), "test".into(), "oak".into(), status);
    result.output_files = vec!["app".into(), "logs/a".into()];
    mb.write_task_result(&result).unwrap();
    let output = mb.output_dir(id).unwrap().unwrap();
    fs::create_dir_all(output.join("logs")).unwrap();
    fs::write(output.join("app"), "program").unwrap();
    fs::write(output.join("logs/a"), "log").unwrap();
}

fn submit_after(mb: &Mailbox, args: &[&str]) -> String {
    let base = ["submit", "--force", "--quiet", "--cmd", "true"];
    let out = cluster(mb, &[&base[..], args].concat());
    assert!(out.status.success(), "{out:?}");
    String::from_utf8(out.stdout).unwrap().trim().into()
}

fn job_state(mb: &Mailbox, id: &str) -> String {
    json(cluster(mb, &["status", id, "--json"]), 0)["state"].as_str().unwrap().into()
}

#[test]
fn jobs_wait_for_others_and_follow_a_new_attempt() {
    let (_tmp, mb) = temp_mailbox("");
    mb.ensure_layout().unwrap();
    let build = submit_after(&mb, &["--name", "build"]);
    let test = submit_after(&mb, &["--after", &format!("{build}/app")]);
    let last = submit_after(&mb, &["--after", &test]);
    let other = submit_after(&mb, &["--after", &build]);
    let states = |ids: &[&str]| ids.iter().map(|id| job_state(&mb, id)).collect::<Vec<_>>();
    assert_eq!(states(&[&build, &test, &last, &other]), ["queued", "waiting", "waiting", "waiting"]);
    assert_eq!(mb.list_queued_ids().unwrap(), std::slice::from_ref(&build));
    let detail = json(cluster(&mb, &["status", &test, "--json"]), 0);
    assert_eq!(
        (&detail["needs"][0]["task_id"], &detail["needs"][0]["state"]),
        (&build.clone().into(), &"queued".into())
    );
    assert_eq!(detail["needed_by"], Value::Array(vec![last.clone().into()]));
    let text = String::from_utf8(cluster(&mb, &["status", &build]).stdout).unwrap();
    assert!(text.contains("Needed by") && text.contains(&test) && text.contains(&other), "{text}");
    // There is still hope, so waiting goes on.
    let reply = json(cluster(&mb, &["wait", &last, "--timeout", "0", "--json"]), 124);
    assert_eq!(reply["unfinished"][&last]["state"], "waiting");

    finish(&mb, &build, TerminalStatus::Failed);
    assert_eq!(states(&[&test, &last, &other]), ["blocked", "blocked", "blocked"]);
    // The answer comes at once, and names the job that failed, not the next one.
    let start = std::time::Instant::now();
    let reply = json(cluster(&mb, &["wait", &last, "--json"]), 5);
    assert!(start.elapsed().as_secs() < 5);
    assert_eq!(reply["error"], "blocked");
    assert!(reply["reasons"][&last].as_str().unwrap().contains(&format!("needs {build} (failed)")), "{reply}");
    let logs = cluster(&mb, &["logs", "-f", &last]);
    assert!(String::from_utf8_lossy(&logs.stderr).contains(&format!("needs {build} (failed)")), "{logs:?}");
    let list = String::from_utf8(cluster(&mb, &["status"]).stdout).unwrap();
    assert!(list.contains(&format!("needs {build}, which did not succeed")), "{list}");

    let out = cluster(&mb, &["resubmit", &build, "--cmd", "fixed"]);
    let text = String::from_utf8(out.stdout).unwrap();
    let again = text.split_whitespace().nth(1).unwrap().to_owned();
    assert!(text.contains(&format!("submitted {again} (build), in place of {build}")), "{text}");
    for id in [&test, &other] {
        assert!(text.contains(&format!("  {id} now waits for {again}\n")), "{text}");
    }
    assert!(!text.contains(&format!("{last} now waits")));
    assert_eq!(states(&[&again, &test, &last, &other]), ["queued", "waiting", "waiting", "waiting"]);
    let needs = &json(cluster(&mb, &["status", &test, "--json"]), 0)["needs"][0];
    assert_eq!((&needs["task_id"], &needs["in_place_of"]), (&again.clone().into(), &build.clone().into()));
    let text = String::from_utf8(cluster(&mb, &["status", &test]).stdout).unwrap();
    assert!(text.contains(&format!("{again} (queued, in place of {build})")), "{text}");
    let old = json(cluster(&mb, &["wait", &build, "--json"]), 1);
    assert_eq!((&old["status"], &old["resubmitted_as"]), (&"failed".into(), &again.clone().into()));

    finish(&mb, &again, TerminalStatus::Succeeded);
    assert_eq!(states(&[&test, &last, &other]), ["queued", "waiting", "queued"]);
    assert_eq!(mb.list_queued_ids().unwrap(), [test.clone(), other.clone()]);
    let refused = cluster(&mb, &["resubmit", &again]);
    let why = String::from_utf8(refused.stderr).unwrap();
    assert!(why.contains("succeeded, so it cannot be resubmitted"), "{why}");
    // Name the jobs that would otherwise silently use the old output.
    let users = why.split("with --after and the new ID: ").nth(1).unwrap();
    assert!(users.contains(&test) && users.contains(&other), "{why}");
}

#[test]
fn a_queued_job_can_be_changed_in_place_but_a_started_one_cannot() {
    let (tmp, mb) = temp_mailbox("mb");
    mb.ensure_layout().unwrap();
    fs::write(tmp.path().join("data"), "old").unwrap();
    fs::write(tmp.path().join("kept"), "kept").unwrap();
    let run = |args: &[&str]| cluster_cmd(tmp.path(), mb.root()).args(args).output().unwrap();
    let submit = ["submit", "--force", "--quiet", "--name", "first", "--cpus", "2", "--env", "A=1", "--input", "data"];
    let out = run(&[&submit[..], &["--input", "kept", "--cmd", "one"]].concat());
    let first = String::from_utf8(out.stdout).unwrap().trim().to_owned();
    let second = enqueue(&mb);
    fs::write(tmp.path().join("data"), "new").unwrap();
    let changed = json(run(&["resubmit", &first, "--json", "--input", "data", "--cpus", "3", "--env", "B=2"]), 0);
    let changed = changed["task_id"].as_str().unwrap();
    // The new one has the place of the old one, not the last.
    assert_eq!(mb.list_queued_ids().unwrap(), [changed, second.as_str()]);
    let spec = mb.read_task_spec(changed).unwrap().unwrap();
    assert_eq!((spec.name.as_str(), spec.resources.cpus, spec.env.len()), ("first", 3, 2));
    let bundle = mb.bundle_dir(changed).unwrap();
    assert_eq!(fs::read_to_string(bundle.join("input/data")).unwrap(), "new");
    assert_eq!(fs::read_to_string(bundle.join("input/kept")).unwrap(), "kept");
    assert!(fs::read_to_string(bundle.join("run.sh")).unwrap().ends_with("one\n"));
    let old = json(run(&["wait", &first, "--json"]), 2);
    assert_eq!((&old["status"], &old["resubmitted_as"]), (&"replaced".into(), &changed.into()));
    let logs = run(&["logs", &first]);
    assert!(String::from_utf8_lossy(&logs.stderr).contains(&format!("{changed} replaced it")), "{logs:?}");
    // It must not look as if this had stopped anything.
    let cancel = run(&["cancel", &first]);
    assert_eq!(cancel.status.code(), Some(1), "{cancel:?}");
    let told = format!("{}{}", String::from_utf8_lossy(&cancel.stdout), String::from_utf8_lossy(&cancel.stderr));
    assert!(told.contains(&format!("`podly cluster cancel {changed}`")), "{told}");
    assert!(!mb.is_canceled(changed));

    assert!(mb.try_claim(changed, "oak", "first").unwrap());
    let refused = run(&["resubmit", changed, "--cpus", "1"]);
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains("already started, so nothing was changed"),
        "{refused:?}"
    );
    assert_eq!(mb.list_task_ids().unwrap().len(), 3);
}

#[test]
fn mistakes_in_after_are_found_before_submitting() {
    let (tmp, mb) = temp_mailbox("mb");
    mb.ensure_layout().unwrap();
    fs::write(tmp.path().join("app"), "x").unwrap();
    let (done, failed, open) = (enqueue(&mb), enqueue(&mb), enqueue(&mb));
    finish(&mb, &done, TerminalStatus::Succeeded);
    finish(&mb, &failed, TerminalStatus::Failed);
    let submit = |args: &[&str]| {
        let base = ["submit", "--cmd", "true"];
        cluster_cmd(tmp.path(), mb.root()).args([&base[..], args].concat()).output().unwrap()
    };
    let before = mb.list_task_ids().unwrap();
    let missing = format!("{done}/ap");
    let long = format!("{done}/output/app");
    let colon = format!("{done}:app");
    let (app, open_app) = (format!("{done}/app"), format!("{open}/bin/app"));
    for (args, expected) in [
        (vec!["--after", "nobody"], "no job `nobody`".to_owned()),
        // The separator is a slash. This also catches what zsh makes of $build:app.
        (vec!["--after", &colon], format!("mean `--after {done}/app`")),
        (vec!["--after", "/work/brisk-fern-482pp"], "must be ID, ID/FILE or ID/FILE:NAME".into()),
        (vec!["--after", &missing], "has no output `ap`, only app, logs/a".into()),
        (vec!["--after", &long], format!("write `--after {done}/app`")),
        (vec!["--after", &app, "--after", &open_app], "two files would become input/app".into()),
        (vec!["--after", &app, "--input", "app"], "two files would become input/app".into()),
    ] {
        for mode in [&["--force"][..], &["--force", "--dry-run"]] {
            let out = submit(&[&args[..], mode].concat());
            assert!(!out.status.success());
            assert!(String::from_utf8_lossy(&out.stderr).contains(&expected), "{expected}: {out:?}");
        }
    }
    let blocked = submit(&["--after", &failed]);
    assert!(String::from_utf8_lossy(&blocked.stderr).contains("could not start"), "{blocked:?}");
    assert_eq!(mb.list_task_ids().unwrap(), before);
    assert!(submit(&["--force", "--after", &failed]).status.success());
    let renamed = format!("{open}/bin/app:other");
    let fine = submit(&["--force", "--quiet", "--after", &app, "--after", &renamed]);
    let fine = String::from_utf8(fine.stdout).unwrap().trim().to_owned();
    // A job cannot wait for itself, however long the way around.
    for after in [&open, &fine] {
        let out = cluster(&mb, &["resubmit", &open, "--after", after]);
        assert!(String::from_utf8_lossy(&out.stderr).contains("wait for itself"), "{out:?}");
    }
}

#[test]
fn cleanup_keeps_outputs_that_other_jobs_still_need() {
    let (_tmp, mb) = temp_mailbox("");
    mb.ensure_layout().unwrap();
    let (build, order) = (enqueue(&mb), enqueue(&mb));
    let user = submit_after(&mb, &["--after", &format!("{build}/app"), "--after", &order]);
    let last = submit_after(&mb, &["--after", &user]);
    finish(&mb, &build, TerminalStatus::Succeeded);
    finish(&mb, &order, TerminalStatus::Succeeded);
    let output = mb.output_dir(&build).unwrap().unwrap();
    let refused = cluster(&mb, &["cleanup", &build]);
    assert_eq!(refused.status.code(), Some(1));
    let hint = format!(
        "nothing was deleted, because {user} still needs the output. To delete the output anyway, first run `podly cluster cancel {user}`"
    );
    let told = format!("{}{}", String::from_utf8_lossy(&refused.stdout), String::from_utf8_lossy(&refused.stderr));
    assert!(told.contains(&hint), "{told}");
    // Only the order matters for the other one, so its files can go.
    let bulk = cluster(&mb, &["cleanup", "--older-than", "0s", "--yes"]);
    assert!(bulk.status.success());
    let told = String::from_utf8_lossy(&bulk.stderr);
    assert!(told.contains(&format!("keeping 1 job, because downstream jobs still need the output: {build}")), "{told}");
    assert!(output.join("app").is_file() && !mb.output_dir(&order).unwrap().unwrap().exists());

    let canceled = cluster(&mb, &["cancel", &user]);
    let told = String::from_utf8_lossy(&canceled.stderr);
    assert!(told.contains("1 downstream job can no longer start, because an upstream job was canceled"), "{told}");
    assert!(told.contains(&format!("`podly cluster cancel {last}`")), "{told}");
    assert_eq!(job_state(&mb, &last), "blocked");
    assert!(cluster(&mb, &["cleanup", &build]).status.success());
    assert!(!output.exists());
}

#[test]
fn the_list_shows_the_last_error_line_of_a_failed_script() {
    let (_tmp, mb) = temp_mailbox("");
    let fail = |stderr: &str, exit_code, output_error: Option<&str>| {
        let id = enqueue(&mb);
        let mut result = TaskResult::new(id.clone(), "test".into(), "oak".into(), TerminalStatus::Failed);
        result.error = Some("the script exited with code 1".into());
        (result.stderr_tail, result.exit_code) = (stderr.into(), exit_code);
        result.output_error = output_error.map(Into::into);
        mb.write_task_result(&result).unwrap();
        let jobs = json(cluster(&mb, &["status", "--all", "--json"]), 0);
        jobs.as_array().unwrap().iter().find(|job| job["task_id"] == *id).unwrap()["summary"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    assert_eq!(
        fail("warning: x\nversion.txt must start with a number\n\n", Some(1), None),
        "version.txt must start with a number"
    );
    assert_eq!(fail("\x1b[31merror\x1b[0m\n", Some(1), None), "error");
    assert!(fail(&"long ".repeat(100), Some(1), None).chars().count() <= 100);
    for summary in [fail("\n", Some(1), None), fail("noise", None, None), fail("noise", Some(0), Some("disk full"))] {
        assert_eq!(summary, "the script exited with code 1");
    }
}

#[test]
fn an_unmounted_mailbox_does_not_look_like_a_failed_job() {
    let tmp = tempfile::tempdir().unwrap();
    let wait = |args: &[&str]| {
        let mut cmd = cli();
        cmd.current_dir(&tmp).env("HOME", tmp.path()).env("PODLY_MAILBOX", tmp.path().join("missing"));
        cmd.args([&["cluster", "wait", "some-job"], args].concat()).output().unwrap()
    };
    assert_eq!(json(wait(&["--json"]), 3)["error"], "mailbox_unreadable");
    let out = wait(&[]);
    assert_eq!(out.status.code(), Some(3));
    assert!(String::from_utf8_lossy(&out.stderr).contains("Check the path and the mount"), "{out:?}");
}

#[test]
fn the_old_option_name_leads_to_the_new_one() {
    let out = cli().args(["cluster", "submit", "--node", "oak", "--cmd", "true"]).output().unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("Did you mean --worker?"), "{out:?}");
}

#[test]
fn a_needed_job_is_shown_as_lost_like_the_job_itself() {
    let (_tmp, mb) = temp_mailbox("");
    mb.ensure_layout().unwrap();
    let build = enqueue(&mb);
    let test = submit_after(&mb, &["--after", &build]);
    assert!(mb.try_claim(&build, "oak", "first").unwrap());
    let stale =
        WorkerStatus { heartbeat_utc: "2022-01-01T00:00:00Z".into(), ..worker_status("oak", "first", "online") };
    mb.write_worker_status(&stale).unwrap();
    assert_eq!(job_state(&mb, &build), "lost");
    let needs = &json(cluster(&mb, &["status", &test, "--json"]), 0)["needs"][0];
    assert_eq!(needs["state"], "lost");
    // No dash in JSON for a job without a worker.
    let jobs = json(cluster(&mb, &["status", "--json"]), 0);
    assert!(jobs.as_array().unwrap().iter().any(|job| job["task_id"] == *test && job["worker"].is_null()), "{jobs}");
}
