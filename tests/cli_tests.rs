#![cfg(target_os = "linux")]

#[path = "support/program.rs"]
mod program;
use std::{
    fs,
    io::Write,
    path::Path,
    process::{Command, Output, Stdio},
};

use clap::{CommandFactory, Parser};
use podly::cli::Cli;
use program::write_program;
use serde_json::Value;

fn cli() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_podly"));
    // These tests can run inside a sandbox themselves.
    for name in [
        "PODLY_CLUSTER_DIR",
        "PODLY_SANDBOX",
        "PODLY_STATE_DIR",
        "PODLY_CONFIG_DIR",
        "XDG_CONFIG_HOME",
        "XDG_STATE_HOME",
    ] {
        cmd.env_remove(name);
    }
    cmd
}

fn host_cli(root: &Path) -> Command {
    let mut cmd = cli();
    cmd.current_dir(root).env("HOME", root).env("PATH", root);
    cmd
}

#[track_caller]
fn json(out: Output, code: i32) -> Value {
    assert_eq!(out.status.code(), Some(code), "{out:?}");
    assert!(!out.stdout.contains(&0x1b), "{out:?}");
    serde_json::from_slice(&out.stdout).unwrap_or_else(|e| panic!("{e}: {out:?}"))
}

#[test]
fn version_identifies_the_build_even_without_git_at_runtime() {
    let root = tempfile::tempdir().unwrap();
    let out = host_cli(root.path()).arg("--version").output().unwrap();
    assert!(out.status.success() && out.stderr.is_empty(), "{out:?}");
    let mut expected = format!("podly {}", env!("CARGO_PKG_VERSION"));
    if Path::new(".git").exists()
        && let Ok(head) = Command::new("git").args(["rev-parse", "--short=10", "HEAD"]).output()
        && head.status.success()
    {
        let diff = Command::new("git").args(["diff", "--quiet", "HEAD"]).status().unwrap();
        let suffix = if diff.success() { "" } else { "-dirty" };
        expected.push_str(&format!(" ({}{suffix})", String::from_utf8(head.stdout).unwrap().trim()));
    }
    assert_eq!(String::from_utf8(out.stdout).unwrap().trim(), expected);
}

#[test]
fn bare_podly_prints_help_without_opening_a_sandbox() {
    let project = tempfile::tempdir().unwrap();
    let run = |args: &[&str]| cli().env_clear().current_dir(project.path()).args(args).output().unwrap();
    let bare = run(&[]);
    assert!(bare.status.success() && bare.stderr.is_empty(), "{bare:?}");
    assert_eq!(bare.stdout, run(&["--help"]).stdout);
    let help = String::from_utf8(bare.stdout).unwrap();
    for example in ["podly run", "podly tmp", "podly cluster", "podly worker", "podly commands"] {
        assert!(help.contains(example));
    }
    assert_eq!(fs::read_dir(project.path()).unwrap().count(), 0);
}

#[test]
fn cluster_guide_is_bundled_and_works_offline() {
    let project = tempfile::tempdir().unwrap();
    for sandbox in [false, true] {
        let mut cmd = cli();
        cmd.env_clear().current_dir(project.path());
        if sandbox {
            cmd.env("PODLY_SANDBOX", "1").env("PODLY_CLUSTER_DIR", project.path().join("missing"));
        }
        let out = cmd.args(["cluster", "guide"]).output().unwrap();
        assert!(out.status.success() && out.stderr.is_empty(), "{out:?}");
        assert_eq!(out.stdout, include_bytes!("../docs/jobs.md"));
    }
    assert_eq!(fs::read_dir(project.path()).unwrap().count(), 0);
}

#[test]
fn job_lookup_hints_stay_in_the_cluster() {
    let root = tempfile::tempdir().unwrap();
    for word in ["show", "describe", "inspect"] {
        let out = host_cli(root.path()).args(["cluster", word, "example", "--json"]).output().unwrap();
        assert_eq!(out.status.code(), Some(2));
        let hint = String::from_utf8(out.stderr).unwrap();
        assert!(hint.contains("podly cluster status ID") && !hint.contains("podly info"), "{hint}");

        let out = host_cli(root.path()).arg(word).output().unwrap();
        assert_eq!(out.status.code(), Some(2));
        assert!(String::from_utf8_lossy(&out.stderr).contains("podly info"), "{out:?}");
    }
}

#[test]
fn submission_help_explains_which_flags_to_omit() {
    let root = tempfile::tempdir().unwrap();
    for command in ["submit", "resubmit"] {
        let out = host_cli(root.path()).args(["cluster", command, "--help"]).output().unwrap();
        assert!(out.status.success(), "{out:?}");
        let help = String::from_utf8(out.stdout).unwrap().split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(help.contains("Omit --wait, --collect, --timeout and --quiet"), "{command}");
        assert!(help.contains("Wait for delivery and copy results to a new directory. Omit --wait"), "{command}");
    }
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
    assert!(!index.iter().any(|e| e["command"] == "podly worker job-helper"));
    assert_eq!(command("podly cluster guide")["usage"], "podly cluster guide");
    let submit = "podly cluster submit";
    for job in [submit, "podly cluster resubmit"] {
        assert_eq!(command(job)["one_of"], serde_json::to_value([["SCRIPT", "--cmd", "--entrypoint"]]).unwrap());
        assert!(option(job, "--image-entrypoint").is_null());
        assert!(option(job, "--entrypoint")["help"].as_str().unwrap().contains("--entrypoint default"));
    }
    let cmd = option(submit, "--cmd");
    assert!(cmd["value"] == "COMMAND" && cmd.get("required").is_none() && cmd.get("repeatable").is_none());
    let limit = option(submit, "--time-limit");
    assert!(limit.get("default").is_none() && limit.get("required").is_none());
    assert!(option(submit, "--help").is_null());
    // A switch takes no value.
    assert!(option("podly run", "--offline").get("value").is_none());
    let env = option("podly run", "-e");
    assert!(env.is_null() && option("podly run", "--volume")["repeatable"] == true);
    let id = &command("podly cluster logs")["arguments"][0];
    assert_eq!((&id["name"], &id["required"]), (&"ID".into(), &true.into()));
    for entry in &index {
        for item in ["arguments", "options"].iter().filter_map(|kind| entry[kind].as_array()).flatten() {
            assert!(item["name"] != "" && item["help"] != "", "{} {item}", entry["command"]);
        }
    }
    let some = |args: &[&str]| cli().args(args).output().unwrap();
    let one: Vec<Value> = serde_json::from_slice(&some(&["commands", "cluster", "submit", "--json"]).stdout).unwrap();
    assert_eq!(&one[..], &[command(submit).clone()][..]);
    assert!(some(&["commands", "worker", "start", "--json"]).status.success());
    for old in [vec!["worker", "run"], vec!["cluster", "serve"], vec!["cluster", "submit", "--disk-gb", "2"]] {
        assert!(!some(&old).status.success());
    }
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
fn build_and_cleanup_choices_match_the_command_index() {
    let root = tempfile::tempdir().unwrap();
    for (command, group, names, valid, invalid) in [
        (
            "build",
            "any_of",
            ["--image", "--output"],
            &["--image game .", "--output type=local,dest=out .", "--image game --output type=local,dest=out ."][..],
            &["."][..],
        ),
        (
            "cleanup",
            "one_of",
            ["ID", "--older-than"],
            &["a b", "--older-than 1d --dry-run"][..],
            &["", "a --older-than 1d"][..],
        ),
    ] {
        let run = |args: &[&str]| host_cli(root.path()).args(args).output().unwrap();
        let index = json(run(&["commands", "cluster", command, "--json"]), 0);
        assert_eq!(index[0][group], serde_json::to_value([names]).unwrap());
        let usage = index[0]["usage"].as_str().unwrap();
        assert!(usage.contains('|') && names.iter().all(|name| usage.contains(name)), "{usage}");
        assert!(String::from_utf8(run(&["cluster", command, "--help"]).stdout).unwrap().contains(usage));
        for args in valid {
            Cli::try_parse_from(["podly", "cluster", command].into_iter().chain(args.split_whitespace())).unwrap();
        }
        for args in invalid {
            let out = host_cli(root.path()).args(["cluster", command]).args(args.split_whitespace()).output().unwrap();
            assert_eq!(out.status.code(), Some(2), "{out:?}");
        }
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
fn inside_a_sandbox_info_never_inspects_a_nested_container() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let host = json(host_cli(root).args(["info", "--json"]).output().unwrap(), 0);
    assert_eq!(host["inside_sandbox"], false);
    assert_eq!(host["scope"], "project");
    let mut cmd = host_cli(root);
    cmd.env("PODLY_SANDBOX", "1").arg("info");
    let human = cmd.output().unwrap();
    assert!(human.status.success());
    assert!(String::from_utf8_lossy(&human.stdout).contains("on the host"));
    cmd.arg("--json");
    let inside = json(cmd.output().unwrap(), 0);
    assert_eq!(inside["scope"], "sandbox");
    assert_eq!(inside["inside_sandbox"], true);
    assert_eq!(inside["cluster_access"], false);
    for key in ["host_path", "sandbox_path", "status"] {
        assert!(inside.get(key).is_none());
    }
    write_program(&root.join("podman"), "#!/bin/sh\n: > ran\necho 5.0.0\n");
    assert_eq!(json(cmd.output().unwrap(), 0), inside);
    assert!(!root.join("ran").exists());
    let _socket = std::os::unix::net::UnixListener::bind(root.join("socket")).unwrap();
    let connected = json(cmd.env("PODLY_CLUSTER_DIR", root).output().unwrap(), 0);
    assert_eq!(connected["cluster_access"], true);
    let doctor = host_cli(root)
        .env("PODLY_SANDBOX", "1")
        .env("PODLY_CLUSTER_DIR", root)
        .args(["worker", "doctor", "--json"])
        .output()
        .unwrap();
    assert_eq!(doctor.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&doctor.stderr).contains("podly cluster workers"), "{doctor:?}");
    assert!(!root.join("ran").exists());
}

#[test]
fn nested_launch_warns_before_attempting_to_use_podman() {
    let tmp = tempfile::tempdir().unwrap();
    for command in ["run", "tmp"] {
        let out = host_cli(tmp.path()).env("PODLY_SANDBOX", "1").args([command, "--offline"]).output().unwrap();
        assert!(out.stdout.is_empty());
        let error = String::from_utf8_lossy(&out.stderr);
        assert!(error.contains("nested sandbox") && error.contains("podman not found"), "{error}");
    }
}

#[test]
fn invalid_durations_identify_the_option_and_show_the_expected_format() {
    for (value, reason) in [
        ("1h30m", "a duration such as 90s, 30m, 4h or 2d"),
        ("10ss", "use one time unit (s, m, h or d)"),
        ("50000d", "duration exceeds 4294967295 seconds"),
    ] {
        let out = cli().args(["cluster", "wait", "example", "--timeout", value]).output().unwrap();
        assert_eq!(out.status.code(), Some(2));
        assert!(out.stdout.is_empty());
        let error = String::from_utf8(out.stderr).unwrap();
        assert!(error.contains("--timeout") && error.contains(value) && error.contains(reason), "{error}");
    }
}

#[test]
fn a_machine_outside_a_cluster_says_how_to_get_into_one() {
    let tmp = tempfile::tempdir().unwrap();
    let said = |args: &[&str], input: &str| {
        let mut cmd = host_cli(tmp.path());
        let mut child = cmd.args(args).stdin(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
        child.stdin.take().unwrap().write_all(input.as_bytes()).unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(!out.status.success());
        String::from_utf8(out.stderr).unwrap()
    };
    assert!(said(&["cluster", "status"], "").contains("`podly cluster join`"));
    assert!(said(&["worker", "start"], "").contains("`podly cluster join`"));
    let invalid = said(&["cluster", "join"], "hello\n");
    assert!(invalid.contains("invalid invitation") && invalid.contains("`podly cluster invite` on the server"));
    let invitation = format!("podly:{0}-{0}@127.0.0.1:1\n", "0123456789abcdef".repeat(2));
    assert!(said(&["cluster", "join"], &invitation).contains("cannot reach the server"));
}
