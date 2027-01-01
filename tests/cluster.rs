//! A cluster with real processes and containers. Every test kills
//! something and then compares what podly says with what really happened.
//!
//! The witness is a folder that podly knows nothing about. Each script adds a
//! line there when it starts and when it ends.
#![cfg(target_os = "linux")]

#[path = "support/program.rs"]
mod program;
use std::{
    fs,
    io::{Read, Write},
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    thread::sleep,
    time::{Duration, Instant},
};

use tempfile::TempDir;

/// Machines in one folder. A machine has a server or a worker, or both.
struct Lab {
    dir: TempDir,
    /// Podman knows the containers of all tests, so their names must differ.
    tag: String,
    running: Vec<(String, Child)>,
}

#[derive(Clone, Debug, PartialEq)]
struct Status {
    state: String,
    reason: String,
    cause: String,
}

/// Gives up after 40 seconds, or after `PODLY_TEST_PATIENCE`.
fn wait<T>(what: &str, mut ready: impl FnMut() -> Option<T>) -> T {
    let patience = std::env::var("PODLY_TEST_PATIENCE").map_or(40, |seconds| seconds.parse().unwrap());
    let start = Instant::now();
    loop {
        if let Some(value) = ready() {
            return value;
        }
        assert!(start.elapsed() < Duration::from_secs(patience), "waited too long: {what}");
        sleep(Duration::from_millis(25));
    }
}

impl Lab {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join("bin")).unwrap();
        fs::create_dir(dir.path().join("witness")).unwrap();
        let podman = std::env::split_paths(&std::env::var_os("PATH").unwrap())
            .map(|dir| dir.join("podman"))
            .find(|path| path.is_file())
            .unwrap_or_else(|| "podman".into());
        // Give each container the witness, behind podly's back. WITHOUT leaves
        // out an option, as if Podman did not know it.
        let (podman, witness) = (podman.display(), dir.path().join("witness"));
        let text = format!(
            "#!/bin/sh
if [ -e {0}/unclear ] && [ \"$1\" != run ]; then exit 125; fi
if [ \"$1\" = run ]; then
    shift
    for arg; do shift; [ \"$arg\" = \"$WITHOUT\" ] || set -- \"$@\" \"$arg\"; done
    case \"$*\" in *--name=podlyjob-check-*) echo 'diagnostic before container startup' >&2;; esac
    exec {podman} run --volume={0}:/witness \"$@\"
fi
exec {podman} \"$@\"
",
            witness.display()
        );
        program::write_program(&dir.path().join("bin/podman"), &text);
        let tag = format!("{:08x}", fastrand::u32(..));
        Self { dir, tag, running: Vec::new() }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn command(&self, machine: &str, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_podly"));
        let path = std::env::var("PATH").unwrap();
        command
            .env("PODLY_STATE_DIR", self.path(machine))
            .env("PATH", format!("{}:{path}", self.path("bin").display()))
            .env("PODLY_CONFIG_DIR", self.path(machine).join("config"))
            .env_remove("PODLY_CLUSTER_DIR")
            .env_remove("PODLY_CRASH");
        // Fixed test IDs stand in for the tokens in unanswered submissions.
        for (index, arg) in args.iter().enumerate() {
            if index > 0 && args[index - 1] == "--id" && !arg.contains('@') {
                let file = self.path(machine).join("cluster/client/server.json");
                let member: serde_json::Value = serde_json::from_slice(&fs::read(file).unwrap()).unwrap();
                command.arg(format!("{arg}@{}", member["server"].as_str().unwrap()));
            } else {
                command.arg(arg);
            }
        }
        command
    }

    fn ask(&self, machine: &str, args: &[&str]) -> Output {
        self.command(machine, args).stdin(Stdio::null()).output().unwrap()
    }

    fn run(&self, machine: &str, args: &[&str]) -> String {
        let out = self.ask(machine, args);
        assert!(out.status.success(), "{args:?}: {out:?}");
        String::from_utf8(out.stdout).unwrap().trim().to_owned()
    }

    fn start(&mut self, machine: &str, args: &[&str], crash: &str) {
        let log = fs::File::options().create(true).append(true).open(self.path(&format!("{machine}.log"))).unwrap();
        let mut command = self.command(machine, args);
        command.env("PODLY_CRASH", crash).stdin(Stdio::null());
        let child = command.stdout(log.try_clone().unwrap()).stderr(log).spawn().unwrap();
        self.running.push((machine.into(), child));
    }

    fn fake_default_image(&self) {
        program::write_program(
            &self.path("bin/podman"),
            &format!("#!/bin/sh\ncase \"$1\" in image) echo {};; info) echo true;; *) exit 1;; esac\n", "a".repeat(64)),
        );
    }

    fn serve(&mut self, machine: &str, crash: &str) {
        self.serve_with(machine, crash, &[]);
    }

    fn serve_with(&mut self, machine: &str, crash: &str, extra: &[&str]) {
        // A server that starts again must be where its workers look for it.
        let member = self.path(machine).join("cluster/client/server.json");
        let address = fs::read_to_string(&member).ok().and_then(|text| {
            Some(serde_json::from_str::<serde_json::Value>(&text).unwrap()["addresses"].as_str()?.to_owned())
        });
        let _ = fs::remove_file(&member);
        let image = std::env::var("PODLY_TEST_IMAGE").unwrap_or_else(|_| "localhost/podly-base".into());
        let listen = address.as_deref().unwrap_or("127.0.0.1:0");
        self.start(machine, &[&["cluster", "init", "--image", &image, "--listen", listen][..], extra].concat(), crash);
        wait("the server starts", || member.exists().then_some(()));
        wait("the server answers", || self.ask(machine, &["cluster", "status"]).status.success().then_some(()));
    }

    fn join(&self, server: &str, worker: &str) {
        self.join_as(server, worker, worker);
    }

    fn join_as(&self, server: &str, worker: &str, name: &str) {
        let out = self.register(server, worker, name, &["--no-start"]);
        assert!(out.status.success(), "{out:?}");
    }

    fn register(&self, server: &str, worker: &str, name: &str, options: &[&str]) -> Output {
        let invitation = self.run(server, &["cluster", "invite"]);
        let mut join = self
            .command(worker, &["cluster", "join", "--name", name])
            .args(options)
            .env("XDG_CONFIG_HOME", self.path(worker).join("xdg"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        writeln!(join.stdin.take().unwrap(), "{invitation}").unwrap();
        join.wait_with_output().unwrap()
    }

    fn work(&mut self, machine: &str, slots: usize, crash: &str) {
        let count = || self.log(machine).matches("local checks passed").count();
        let before = count();
        let image = std::env::var("PODLY_TEST_IMAGE").unwrap_or_else(|_| "localhost/podly-base".into());
        self.start(
            machine,
            &["worker", "start", "--no-enforce-resource-limits", "--cpus", &slots.to_string(), "--image", &image],
            crash,
        );
        wait("the worker passes local checks", || {
            (self.log(machine).matches("local checks passed").count() > before).then_some(())
        });
    }

    fn log(&self, machine: &str) -> String {
        fs::read_to_string(self.path(&format!("{machine}.log"))).unwrap_or_default()
    }

    fn remove_offline(&self, server: &str, worker: &str) -> String {
        wait("the server sees an offline worker", || {
            let workers: Vec<serde_json::Value> =
                serde_json::from_str(&self.run(server, &["cluster", "workers", "--json"])).unwrap();
            workers.iter().any(|w| w["name"] == worker && w["online"] == false).then_some(())
        });
        let result = wait("the server has had time to hear from existing workers", || {
            let result = self.ask(server, &["cluster", "remove", worker]);
            if !result.status.success() && String::from_utf8_lossy(&result.stderr).contains("server restart") {
                sleep(Duration::from_millis(200));
                return None;
            }
            Some(result)
        });
        assert!(result.status.success(), "{result:?}");
        String::from_utf8(result.stderr).unwrap()
    }

    fn kill(&mut self, machine: &str) {
        let place = self.running.iter().position(|(name, _)| name == machine).expect("not running");
        let mut child = self.running.remove(place).1;
        child.kill().unwrap();
        child.wait().unwrap();
    }

    /// Wait until a process has ended by itself.
    fn crashed(&mut self, machine: &str) {
        let place = self.running.iter().position(|(name, _)| name == machine).expect("not running");
        let mut child = self.running.remove(place).1;
        let status = wait("the crash", || child.try_wait().unwrap());
        assert!(!status.success());
    }

    fn id(&self, job: &str) -> String {
        format!("{job}-{}", self.tag)
    }

    /// Prints ten numbered lines for each second.
    fn submit(&self, server: &str, id: &str, tenths: u32) -> Output {
        let script = format!(
            "echo {id} >>/witness/starts\ni=0\nwhile [ $i -lt {tenths} ]; do echo {id} $i; i=$((i+1)); sleep 0.1; done\necho {id} >>/witness/ends"
        );
        self.ask(server, &["cluster", "submit", "--force", "--id", &self.id(id), "--cmd", &script])
    }

    fn output(id: &str, tenths: u32) -> String {
        (0..tenths).map(|i| format!("{id} {i}\n")).collect()
    }

    fn seen(&self, file: &str, id: &str) -> usize {
        let text = fs::read_to_string(self.path("witness").join(file)).unwrap_or_default();
        text.lines().filter(|line| *line == id).count()
    }

    fn started(&self, id: &str) {
        wait("the job starts", || (self.seen("starts", id) > 0).then_some(()));
    }

    fn status(&self, server: &str, id: &str) -> Option<Status> {
        let out = self.ask(server, &["cluster", "status", "--all", "--json"]);
        let all: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout).ok()?;
        let job = all.into_iter().find(|job| job["id"] == self.id(id).as_str())?;
        let text = |key: &str| job[key].as_str().unwrap().to_owned();
        let cause = job["cause"].as_str().unwrap_or_default().to_owned();
        Some(Status { state: text("state"), reason: text("reason"), cause })
    }

    /// Wait for the end of a job, and check that it is true.
    fn end(&self, server: &str, id: &str, tenths: u32) -> Status {
        let over = ["succeeded", "failed", "not started"];
        let status = wait(&format!("{id} ends, {:?}", self.status(server, id)), || {
            self.status(server, id).filter(|status| over.contains(&status.state.as_str()))
        });
        let (starts, ends) = (self.seen("starts", id), self.seen("ends", id));
        assert!(starts <= 1, "{id} started {starts} times");
        assert!(status.state != "not started" || starts == 0, "{id} did start");
        if status.state == "succeeded" {
            assert_eq!((starts, ends), (1, 1), "{id} did not succeed");
            let complete = Self::output(id, tenths);
            wait(&format!("all output of {id}"), || {
                (self.run(server, &["cluster", "logs", &self.id(id)]) + "\n" == complete).then_some(())
            });
        }
        // Whatever it says, nothing may go on.
        sleep(Duration::from_millis(300));
        assert_eq!((self.seen("starts", id), self.seen("ends", id)), (starts, ends), "{id} went on after its end");
        assert!(!self.container_exists(id));
        status
    }

    fn container_exists(&self, id: &str) -> bool {
        Command::new(self.path("bin/podman"))
            .args(["container", "exists", &format!("podlyjob-{}", self.id(id))])
            .status()
            .unwrap()
            .success()
    }
}

impl Drop for Lab {
    fn drop(&mut self) {
        for (_, child) in &mut self.running {
            let _ = child.kill();
            let _ = child.wait();
        }
        for machine in ["oak", "elm"] {
            for job in fs::read_dir(self.path(machine).join("cluster/worker/jobs")).into_iter().flatten().flatten() {
                let name = format!("podlyjob-{}", job.file_name().display());
                let _ = Command::new("podman").args(["rm", "-f", "-t0", &name]).output();
            }
        }
        if std::thread::panicking() {
            for machine in ["s1", "s2", "oak", "elm"] {
                eprintln!("--- {machine}\n{}", self.log(machine));
            }
        }
    }
}

fn succeeded(status: &Status) -> bool {
    status.state == "succeeded" && status.reason == "exit code 0"
}

#[test]
fn a_terminal_code_pairs_several_workers_and_pipes_stay_self_contained() {
    use std::io::{BufRead, BufReader};

    use rustix::pty::{OpenptFlags, ioctl_tiocgptpeer, openpt, unlockpt};

    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    let server: serde_json::Value =
        serde_json::from_slice(&fs::read(lab.path("s1/cluster/client/server.json")).unwrap()).unwrap();
    let address = server["addresses"].as_str().unwrap();
    let invite = || {
        let flags = OpenptFlags::RDWR | OpenptFlags::NOCTTY | OpenptFlags::CLOEXEC;
        let terminal = openpt(flags).unwrap();
        unlockpt(&terminal).unwrap();
        let output = ioctl_tiocgptpeer(&terminal, flags).unwrap();
        let status = lab.command("s1", &["cluster", "invite"]).stdout(output).status().unwrap();
        assert!(status.success());
        let mut line = String::new();
        BufReader::new(fs::File::from(terminal)).read_line(&mut line).unwrap();
        let code = line.trim().to_string();
        let (left, right) = code.split_once('-').unwrap();
        for group in [left, right] {
            assert_eq!(group.len(), 5);
            assert!(group.bytes().all(|b| b"ABCDEFGHJKLMNPQRSTUVWXYZ23456789".contains(&b)));
        }
        code
    };
    let join = |worker: &str, code: &str| {
        let mut child = lab
            .command(worker, &["cluster", "join", address, "--no-start", "--name", worker])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        writeln!(child.stdin.take().unwrap(), "{code}").unwrap();
        child.wait_with_output().unwrap()
    };

    let code = invite();
    let mut wrong = code.clone();
    wrong.replace_range(..1, if code.starts_with('A') { "B" } else { "A" });
    let refused = join("elm", &wrong);
    assert!(!refused.status.success());
    let error = String::from_utf8(refused.stderr).unwrap();
    assert!(error.contains("new code") && !error.contains(&wrong));
    assert!(!lab.path("elm/cluster/worker/server.json").exists());
    assert!(!lab.run("s1", &["cluster", "workers"]).contains("elm"));

    lab.join("s1", "piped");
    let joined = join("elm", &format!("\x1b[200~{}\x1b[201~", code.replace('-', "").to_lowercase()));
    assert!(joined.status.success(), "{joined:?}");
    assert!(join("oak", &code).status.success());
    for worker in ["piped", "elm", "oak"] {
        let workers = lab.run(worker, &["cluster", "workers"]);
        assert!(workers.contains("elm") && workers.contains("oak") && workers.contains("piped"));
    }

    let registration = lab.path("elm/cluster/worker/server.json");
    let saved = fs::read(&registration).unwrap();
    let replacement = invite();
    for _ in 0..7 {
        assert!(!join("elm", &code).status.success());
    }
    assert!(join("elm", &replacement).status.success());
    assert!(!join("elm", &code).status.success());
    assert!(!join("elm", &replacement).status.success());
    assert_eq!(fs::read(&registration).unwrap(), saved);
    assert!(join("elm", &invite()).status.success());
    assert_eq!(fs::read(&registration).unwrap(), saved);
}

#[test]
fn a_crash_during_database_creation_allows_a_fresh_start() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.start("s1", &["cluster", "init", "--listen", "127.0.0.1:0"], "jobs-created");
    lab.crashed("s1");
    lab.serve("s1", "");
    let id = lab.run("s1", &["cluster", "submit", "--force", "--cmd", "true"]);
    lab.kill("s1");
    lab.serve("s1", "");
    lab.run("s1", &["cluster", "cancel", &id]);
}

/// This one needs no Podman.
#[test]
fn only_the_machine_of_the_server_can_change_anything() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.join("s1", "s1"); // The server's machine can run jobs too, and loses no rights.
    assert!(lab.submit("s1", "job", 1).status.success());
    let job = lab.id("job");
    for args in [&["status"][..], &["logs", &job]] {
        lab.run("oak", &[&["cluster"], args].concat());
    }
    assert_eq!(lab.status("oak", "job"), lab.status("s1", "job"));
    for args in [&["submit", "--force", "--cmd", "true"][..], &["cancel", &job], &["invite"], &["remove", "oak"]] {
        let out = lab.ask("oak", &[&["cluster"], args].concat());
        assert!(!out.status.success());
        assert!(String::from_utf8(out.stderr).unwrap().contains("run this command on the server host"));
    }
    assert_eq!(lab.status("s1", "job").unwrap().state, "queued");
    lab.run("s1", &["cluster", "cancel", &job]);
}

#[test]
fn strangers_cannot_use_up_the_server() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    let member = fs::read_to_string(lab.path("s1/cluster/client/server.json")).unwrap();
    let member: serde_json::Value = serde_json::from_str(&member).unwrap();
    let address = member["addresses"].as_str().unwrap();
    let threads = || {
        let process = lab.running[0].1.id();
        fs::read_dir(format!("/proc/{process}/task")).unwrap().count()
    };
    let idle: Vec<_> = (0..200).map(|_| std::net::TcpStream::connect(address).unwrap()).collect();
    // The server drops all but 64 of them at once.
    wait("only some are left", || (threads() <= 70).then_some(()));
    assert!(threads() >= 60 && !lab.ask("s1", &["cluster", "status"]).status.success(), "{}", threads());
    drop(idle);
    wait("the server answers again", || lab.ask("s1", &["cluster", "status"]).status.success().then_some(()));
}

/// The first milestone of the redesign.
#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_job_survives_the_complete_loss_of_its_server() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    assert!(lab.submit("s1", "early", 3).status.success());
    assert!(lab.submit("s1", "long", 40).status.success());
    assert!(lab.submit("s1", "waiting", 1).status.success());
    lab.started("long");
    sleep(Duration::from_millis(700)); // The worker copies the list.
    lab.kill("s1");
    fs::remove_dir_all(lab.path("s1")).unwrap();

    lab.serve("s2", "");
    lab.kill("oak");
    lab.join("s2", "oak");
    lab.work("oak", 1, "");
    assert_eq!(wait("s2 hears of it", || lab.status("s2", "long")).state, "running");
    assert!(succeeded(&lab.end("s2", "long", 40)), "a running job goes on");
    // The old server had the results of this one, so the worker has deleted its copy. Podly says so.
    assert!(succeeded(&lab.status("s2", "early").unwrap()));
    for command in ["collect", "logs"] {
        let out = lab.ask("s2", &["cluster", command, &lab.id("early")]);
        let text = String::from_utf8(out.stderr).unwrap();
        assert!(!out.status.success() && text.contains("not on this server"), "{text}");
    }
    let lost = lab.status("s2", "waiting").unwrap();
    assert!(lost.state == "lost" && lost.reason.contains("No matching assignment reported by oak"), "{lost:?}");
    assert_eq!(lab.seen("starts", "waiting"), 0);
    // Work goes on with the new server.
    assert!(lab.submit("s2", "again", 1).status.success());
    assert!(succeeded(&lab.end("s2", "again", 1)));
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_restarting_worker_reports_pending_output_before_replaying_history() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "finished");
    assert!(lab.submit("s1", "recent", 1).status.success());
    lab.crashed("oak");
    lab.kill("s1");

    // Put more than a page of old, already delivered jobs before the real one.
    let db = rusqlite::Connection::open(lab.path("oak/cluster/worker/journal.db")).unwrap();
    db.execute(
        r#"WITH RECURSIVE old(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM old WHERE n<501)
           INSERT INTO jobs(rowid,id,server,spec,canceled,worker,"end",changed,devices,project,producers)
           SELECT -n,'old-'||n,server,spec,canceled,worker,"end",changed+n,devices,project,producers
           FROM jobs,old WHERE id=?"#,
        [lab.id("recent")],
    )
    .unwrap();
    drop(db);

    // A successor loses the reply to the first page. It must already know
    // the pending job, and must still receive all the old records on restart.
    lab.serve("s2", "learned");
    lab.join("s2", "oak");
    lab.work("oak", 1, "");
    lab.crashed("s2");
    lab.kill("oak");
    lab.serve("s2", "");
    assert!(lab.status("s2", "recent").is_some());
    lab.work("oak", 1, "");
    lab.run("oak", &["worker", "stop", "--drain", "--wait"]);
    assert!(succeeded(&lab.end("s2", "recent", 1)));
    let rows: Vec<serde_json::Value> =
        serde_json::from_str(&lab.run("s2", &["cluster", "status", "--all", "--json"])).unwrap();
    assert_eq!(rows.len(), 502);
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_job_can_end_while_there_is_no_server() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    assert!(lab.submit("s1", "job", 10).status.success());
    lab.started("job");
    lab.kill("s1");
    wait("the job ends", || (lab.seen("ends", "job") > 0).then_some(()));
    sleep(Duration::from_millis(500));
    // The same server comes back and hears about it.
    lab.serve("s1", "");
    assert!(succeeded(&lab.end("s1", "job", 10)));
}

/// End each process at each step where a crash could matter, and start it again.
#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_crash_at_any_step_neither_repeats_a_job_nor_makes_podly_lie() {
    // Where, who crashes, how the job ends, and how often it starts.
    let steps = [
        ("submitted", "s1", "succeeded", 1),
        ("granted", "s1", "succeeded", 1),
        ("learned", "s1", "succeeded", 1),
        ("prepared", "oak", "succeeded", 1),
        ("accepted", "oak", "failed", 0),
        ("launched", "oak", "succeeded", 1),
        ("finished", "oak", "succeeded", 1),
        ("helping", "helper", "failed", 0),
        ("ended", "helper", "failed", 1),
    ];
    std::thread::scope(|scope| {
        for (step, who, state, starts) in steps {
            scope.spawn(move || {
                let mut lab = Lab::new();
                lab.serve("s1", if who == "s1" { step } else { "" });
                lab.join("s1", "oak");
                // The worker also starts a helper to check Podman. Spare that one.
                let crash = if who == "helper" { format!("{step} {}", lab.id("job")) } else { step.into() };
                lab.work("oak", 1, if who == "s1" { "" } else { &crash });
                let sent = lab.submit("s1", "job", 5);
                assert_eq!(sent.status.success(), step != "submitted", "{step}");
                if who != "helper" {
                    lab.crashed(who);
                    if who == "s1" { lab.serve("s1", "") } else { lab.work("oak", 1, "") }
                }
                if step == "submitted" {
                    assert!(lab.submit("s1", "job", 5).status.success(), "the client asks again");
                }
                let end = lab.end("s1", "job", 5);
                assert_eq!((end.state.as_str(), lab.seen("starts", "job")), (state, starts), "{step}: {end:?}");
            });
        }
    });
}

/// Kill the server and the worker again and again while they are busy.
#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn random_crashes_neither_repeat_a_job_nor_make_podly_lie() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 4, "");
    let jobs: Vec<_> = (0..24).map(|n| (format!("job-{n}"), 2 + n % 7)).collect();
    for (id, tenths) in &jobs {
        assert!(lab.submit("s1", id, *tenths).status.success());
    }
    let seed = fastrand::u64(..);
    println!("seed {seed}");
    let mut random = fastrand::Rng::with_seed(seed);
    for _ in 0..12 {
        sleep(Duration::from_millis(random.u64(0..400)));
        if random.bool() {
            lab.kill("s1");
            lab.serve("s1", "");
        } else {
            lab.kill("oak");
            lab.work("oak", 4, "");
        }
    }
    let ends: Vec<_> = jobs.iter().map(|(id, tenths)| lab.end("s1", id, *tenths)).collect();
    let good = ends.iter().filter(|end| succeeded(end)).count();
    assert!(good >= 18, "only {good} of 24 jobs succeeded with seed {seed}: {ends:?}");
}

/// Kill what runs the job: the helper, Podman, the container or all of them.
#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_job_ends_whatever_happens_to_its_processes() {
    let find = |pattern: &str| -> Vec<String> {
        let out = Command::new("pgrep").args(["-f", pattern]).output().unwrap();
        String::from_utf8(out.stdout).unwrap().lines().map(Into::into).collect()
    };
    let kill = |processes: Vec<String>| {
        assert!(!processes.is_empty());
        assert!(Command::new("kill").arg("-9").args(processes).status().unwrap().success());
    };
    std::thread::scope(|scope| {
        for victim in ["helper", "podman", "both", "container", "shutdown", "unclear", "leftover", "nothing"] {
            scope.spawn(move || {
                let mut lab = Lab::new();
                lab.serve("s1", "");
                lab.join("s1", "oak");
                lab.work("oak", 1, "");
                let id = format!("job-{victim}");
                if victim == "shutdown" {
                    // A job that ends well when it is told to stop. That is no success.
                    let script = format!("echo {id} >>/witness/starts\ntrap 'exit 0' TERM\nsleep 30 & wait");
                    lab.run("s1", &["cluster", "submit", "--force", "--id", &lab.id(&id), "--cmd", &script]);
                } else if victim == "leftover" {
                    // A process of its own session, which ignores the signal to stop.
                    let script = format!(
                        "echo {id} >>/witness/starts
                        setsid sh -c \"trap '' TERM; while :; do echo {id} >>/witness/alive; sleep 0.1; done\" &
                        sleep 1; echo {id} >>/witness/ends"
                    );
                    lab.run("s1", &["cluster", "submit", "--force", "--id", &lab.id(&id), "--cmd", &script]);
                } else {
                    assert!(lab.submit("s1", &id, 10).status.success());
                }
                lab.started(&id);
                let full = lab.id(&id);
                let helper = format!("job-helper .*{full}");
                let podman = format!("^[^ ]*podman .*run .*--name=podlyjob-{full}");
                match victim {
                    "helper" => kill(find(&helper).into_iter().filter(|pid| !find(&podman).contains(pid)).collect()),
                    "podman" => kill(find(&podman)),
                    "both" => kill([find(&helper), find(&podman)].concat()),
                    "shutdown" => {
                        let all = [find(&helper), find(&podman)].concat();
                        assert!(Command::new("kill").args(all).status().unwrap().success());
                        let end = lab.end("s1", &id, 10);
                        assert_eq!((end.state.as_str(), end.reason.as_str()), ("failed", "interrupted"));
                        return;
                    }
                    "container" => {
                        let name = format!("podlyjob-{full}");
                        assert!(Command::new("podman").args(["rm", "-f", "-t0", &name]).status().unwrap().success());
                    }
                    "unclear" => {
                        // Podman answers nothing useful until long after the job has ended.
                        let marker = lab.path("witness/unclear");
                        fs::write(&marker, "").unwrap();
                        wait("the job ends", || (lab.seen("ends", &id) > 0).then_some(()));
                        sleep(Duration::from_secs(2));
                        assert_eq!(lab.status("s1", &id).unwrap().state, "running", "nobody can know that it is over");
                        fs::remove_file(marker).unwrap();
                    }
                    "leftover" => {
                        wait("the job is over", || lab.status("s1", &id).filter(|s| s.state != "running"));
                        let alive = lab.seen("alive", &id);
                        sleep(Duration::from_millis(500));
                        assert!(alive > 0 && lab.seen("alive", &id) == alive, "something still runs");
                        assert!(succeeded(&lab.status("s1", &id).unwrap()));
                        return;
                    }
                    _ => {}
                }
                let end = lab.end("s1", &id, 10);
                assert_eq!(succeeded(&end), matches!(victim, "nothing" | "unclear"), "{victim}: {end:?}");
            });
        }
    });
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_job_ends_when_it_is_canceled_or_takes_too_long() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 2, "");
    let submit = |name: &str, timeout, rest: &str| {
        let script = format!("echo {name} >>/witness/starts\n{rest}");
        lab.run(
            "s1",
            &["cluster", "submit", "--force", "--id", &lab.id(name), "--time-limit", timeout, "--cmd", &script],
        );
    };
    // Only a canceled job can still save something. A time limit is exact.
    submit("slow", "2", "trap 'sleep 1; echo slow >>/witness/saved; exit 0' TERM; sleep 30 & wait");
    submit("unwanted", "60", "trap 'sleep 1; echo unwanted >>/witness/saved; exit 0' TERM; sleep 30 & wait");
    submit("never", "60", "");
    lab.started("unwanted");
    lab.run("s1", &["cluster", "cancel", &lab.id("never")]);
    lab.run("s1", &["cluster", "cancel", &lab.id("unwanted")]);
    let end = |id| lab.end("s1", id, 0);
    // Both ended with exit code 0 when they were told to stop. That is no success.
    assert_eq!(
        end("slow"),
        Status { state: "failed".into(), reason: "job reached the time limit".into(), cause: "timed_out".into() }
    );
    assert_eq!(end("unwanted"), Status { state: "failed".into(), reason: "canceled".into(), cause: "canceled".into() });
    assert_eq!(
        end("never"),
        Status { state: "not started".into(), reason: "canceled".into(), cause: "canceled".into() }
    );
    assert_eq!((lab.seen("saved", "slow"), lab.seen("saved", "unwanted")), (0, 1));
    assert!(!lab.ask("s1", &["cluster", "cancel", &lab.id("never")]).status.success());
    // Nothing is left of the processes that the worker started.
    let worker = lab.running.iter().find(|(name, _)| name == "oak").unwrap().1.id();
    wait("the worker cleans up", || {
        let children = Command::new("pgrep").args(["-P", &worker.to_string()]).output().unwrap();
        children.stdout.is_empty().then_some(())
    });
}

/// Two servers at once. The old one still has a waiting job.
#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn an_old_server_that_goes_on_does_no_harm() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.join("s1", "elm");
    lab.work("oak", 1, "");
    assert!(lab.submit("s1", "first", 20).status.success());
    assert!(lab.submit("s1", "second", 1).status.success());
    lab.started("first");
    sleep(Duration::from_millis(700));
    lab.serve("s2", "");
    lab.kill("oak");
    lab.join("s2", "oak");
    lab.work("oak", 1, "");
    assert!(succeeded(&lab.end("s2", "first", 20)));
    assert_eq!(lab.status("s2", "second").unwrap().state, "lost");
    // Only now a worker of the old server takes it. The new one never does.
    lab.work("elm", 1, "");
    assert!(succeeded(&lab.end("s1", "second", 1)));
    assert_eq!(lab.status("s2", "second").unwrap().state, "lost");
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_server_restart_guards_existing_registrations_and_a_new_report_extends_the_guard() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.join("s1", "elm");
    lab.work("oak", 1, "");
    wait("oak reports", || lab.run("s1", &["cluster", "workers"]).contains("online").then_some(()));
    lab.kill("oak");
    lab.kill("s1");

    let start = Instant::now();
    lab.serve("s1", "");
    let denied = lab.ask("s1", &["cluster", "remove", "oak"]);
    assert!(
        !denied.status.success() && String::from_utf8_lossy(&denied.stderr).contains("server restart"),
        "{denied:?}"
    );
    lab.join("s1", "pine");
    lab.run("s1", &["cluster", "remove", "pine"]);
    lab.work("oak", 1, "");
    wait("oak reports again", || lab.run("s1", &["cluster", "workers"]).contains("online").then_some(()));
    lab.remove_offline("s1", "elm");
    assert!(start.elapsed() >= Duration::from_secs(10));
    lab.kill("oak");
    let denied = lab.ask("s1", &["cluster", "remove", "oak"]);
    assert!(!denied.status.success() && String::from_utf8_lossy(&denied.stderr).contains("online"), "{denied:?}");
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_job_is_lost_if_its_worker_is_gone_for_good() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    assert!(lab.submit("s1", "job", 30).status.success());
    let is = |lab: &Lab, state: &str| lab.status("s1", "job").is_some_and(|job| job.state == state);
    wait("the server hears of it", || is(&lab, "running").then_some(()));
    let online = lab.ask("s1", &["cluster", "remove", "oak"]);
    assert!(!online.status.success());
    assert!(String::from_utf8_lossy(&online.stderr).contains("stop --drain --wait"));
    let consumer = lab.run("s1", &["cluster", "submit", "--force", "--after", &lab.id("job"), "--cmd", "true"]);
    lab.kill("oak");
    assert!(is(&lab, "running"), "nobody knows better yet");
    let lost = lab.remove_offline("s1", "oak");
    assert!(lost.contains(&lab.id("job")) && lost.contains("shared output"));
    let blocked = lab.ask("s1", &["cluster", "wait", &consumer, "--timeout", "2s"]);
    assert_eq!(blocked.status.code(), Some(5), "{blocked:?}");
    let collect =
        lab.ask("s1", &["cluster", "collect", &consumer, lab.path("blocked").to_str().unwrap(), "--timeout", "2s"]);
    assert_eq!(collect.status.code(), Some(5), "{collect:?}");
    assert_eq!(lab.status("s1", "job").unwrap().state, "lost");
    // A server that starts again knows nothing about workers that do not ask.
    lab.kill("s1");
    lab.serve("s1", "");
    assert_eq!(lab.status("s1", "job").unwrap().state, "lost");
    // Another worker does not get the job.
    lab.join("s1", "elm");
    lab.work("elm", 1, "");
    assert!(lab.submit("s1", "next", 1).status.success());
    assert!(succeeded(&lab.end("s1", "next", 1)));
    assert_eq!((lab.status("s1", "job").unwrap().state.as_str(), lab.seen("starts", "job")), ("lost", 1));
}

#[test]
fn local_is_reserved_for_the_server_administrator() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    let out = lab.register("s1", "oak", "local", &["--no-start"]);
    let message = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success() && message.contains("reserved") && message.contains("--name"), "{message}");
    assert!(!message.contains("remove"));
    lab.join("s1", "oak");
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_revoked_worker_can_rejoin_without_waiting_for_a_drain() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    let script = "echo once >>/witness/starts; while [ ! -e /witness/go ]; do sleep 0.1; done; echo done >output/value";
    let job = lab.run("s1", &["cluster", "submit", "--force", "--cmd", script]);
    lab.started("once");
    let pid = lab.running.iter().find(|(name, _)| name == "oak").unwrap().1.id().to_string();
    let signal = |what: &str| assert!(Command::new("kill").args([what, &pid]).status().unwrap().success());
    signal("-STOP");
    lab.remove_offline("s1", "oak");
    signal("-CONT");
    wait("the server rejects the old registration", || {
        lab.log("oak").contains("podly cluster join --no-start").then_some(())
    });
    let out = lab.register("s1", "oak", "oak", &["--no-start"]);
    let advice = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success());
    for text in ["cannot confirm", "Ctrl-C", "systemctl --user stop podly-worker.service", "podly cluster join"] {
        assert!(advice.contains(text), "{advice}");
    }
    signal("-INT");
    let mut worker = lab.running.pop().unwrap().1;
    assert!(wait_or_kill(&mut worker) && worker.wait().unwrap().success());
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    fs::write(lab.path("witness/go"), "").unwrap();
    lab.run("s1", &["cluster", "collect", &job, lab.path("copy").to_str().unwrap(), "--timeout", "15s"]);
    assert_eq!(fs::read_to_string(lab.path("copy/value")).unwrap(), "done\n");
    assert_eq!(lab.seen("starts", "once"), 1);
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn replacing_a_lost_job_stops_the_original_when_its_worker_rejoins() {
    for running in [false, true] {
        let mut lab = Lab::new();
        lab.serve("s1", if running { "" } else { "granted" });
        lab.join("s1", "oak");
        lab.work("oak", 1, "");
        assert!(lab.submit("s1", "old", 300).status.success());
        if running {
            lab.started("old");
            lab.kill("oak");
        } else {
            lab.crashed("s1");
            lab.kill("oak");
            lab.serve("s1", "");
        }
        lab.remove_offline("s1", "oak");
        lab.join("s1", "elm");
        lab.work("elm", 1, "");
        lab.run(
            "s1",
            &[
                "cluster",
                "resubmit",
                &lab.id("old"),
                "--force",
                "--worker",
                "elm",
                "--cmd",
                "true",
                "--wait",
                "--timeout",
                "15s",
            ],
        );
        // Cancellation must survive a server crash between replacement and rejoin.
        lab.kill("s1");
        lab.serve("s1", "");
        lab.join("s1", "oak");
        lab.work("oak", 1, "");
        let status = lab.end("s1", "old", 300);
        assert_eq!(status.state, if running { "failed" } else { "not started" });
        assert_eq!(status.reason, "canceled");
        assert_eq!(lab.seen("starts", "old"), usize::from(running));
        assert_eq!(lab.seen("ends", "old"), 0);
    }
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn replacing_a_lost_job_keeps_results_completed_offline() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    let old = lab.id("old");
    let script =
        "echo old >>/witness/starts; while [ ! -e /witness/release ]; do sleep .1; done; echo original >output/value";
    lab.run("s1", &["cluster", "submit", "--force", "--id", &old, "--cmd", script]);
    lab.started("old");
    lab.kill("oak");
    lab.remove_offline("s1", "oak");
    fs::write(lab.path("witness/release"), "").unwrap();
    let result = lab.path("oak/cluster/worker/jobs").join(&old).join("result");
    wait("the job helper records the original exit", || result.exists().then_some(()));
    lab.run("s1", &["cluster", "resubmit", &old, "--force", "--cmd", "echo replacement >output/value"]);
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    assert!(lab.collect("s1", "old", "original").status.success());
    assert_eq!(fs::read_to_string(lab.path("original/value")).unwrap(), "original\n");
    assert_eq!(lab.seen("starts", "old"), 1);
}

/// As if an update of Podman had broken something.
#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_worker_takes_no_jobs_if_podman_does_not_isolate_them() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    let image = std::env::var("PODLY_TEST_IMAGE").unwrap_or_else(|_| "localhost/podly-base".into());
    let refused = |without: &str, image: &str| -> String {
        let mut worker = lab.command("oak", &["worker", "start", "--no-enforce-resource-limits", "--image", image]);
        let worker = worker.env("WITHOUT", without).stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::piped());
        let mut worker = worker.spawn().unwrap();
        let ended = wait_or_kill(&mut worker);
        let mut text = String::new();
        worker.stderr.take().unwrap().read_to_string(&mut text).unwrap();
        assert!(ended, "the worker did not notice that Podman ignores {without}");
        text
    };
    let mut options = vec!["--network=none", "--read-only", "--cap-drop=all"];
    // Podly's own sandbox takes this away from everything inside.
    if !fs::read_to_string("/proc/self/status").unwrap().contains("NoNewPrivs:\t1") {
        options.push("--security-opt=no-new-privileges");
    }
    for option in options {
        assert!(refused(option, &image).contains("failed the container check"), "{option}");
    }
    assert!(refused("", "localhost/podly-no-such-image").contains("podly-no-such-image"));
}

#[test]
fn worker_checks_use_the_selected_runtime_and_a_failed_start_preserves_saved_settings() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    let settings = lab.path("oak/cluster/worker/settings.json");
    fs::write(&settings, r#"{"runtime":"runc","accounting_only":true}"#).unwrap();
    // Simulate a missing runtime. Keep the arguments in the diagnostic.
    program::write_program(
        &lab.path("bin/podman"),
        &format!(
            r#"#!/bin/sh
case "$1" in
    image) echo {} ;;
    run) echo "could not launch $*" >&2; exit 125 ;;
    container) exit 1 ;;
esac
"#,
            "a".repeat(64)
        ),
    );
    let failed = |args: &[&str]| {
        let out = lab.ask("oak", args);
        let text = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
        assert!(!out.status.success() && text.contains("could not launch run"), "{text}");
        text
    };
    let error = failed(&["worker", "start", "--runtime", "crun", "--save"]);
    assert!(error.contains("--runtime=crun") && error.contains("did not save"), "{error}");
    assert!(!failed(&["worker", "start", "--runtime", "default"]).contains("--runtime="));
    let doctor = failed(&["worker", "doctor", "--json"]);
    assert!(doctor.contains("--runtime=runc") && doctor.contains("saved settings") && !doctor.contains("takes none"));
    assert!(failed(&["worker", "start"]).contains("--runtime=runc"));
    let workers = lab.run("s1", &["cluster", "workers", "--json"]);
    let rows: Vec<serde_json::Value> = serde_json::from_str(&workers).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["name"], "oak");
    assert_eq!(rows[0]["online"], false);
    assert!(rows[0]["last_seen_secs"].is_null() && rows[0]["capacity"].is_null());
}

#[test]
fn gpu_check_names_the_runtime_and_does_not_recommend_runc_when_already_selected() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    program::write_program(&lab.path("bin/nvidia-smi"), "#!/bin/sh\necho '3, Test, 8000'\n");
    // Pass the CPU check, then fail only the GPU probe with an arbitrary diagnostic.
    program::write_program(
        &lab.path("bin/podman"),
        &format!(
            r#"#!/bin/sh
case "$1" in
    image) echo {} ;;
    container) exit 1 ;;
    run)
        case "$*" in
            *--device=nvidia.com/gpu=3*) echo 'test GPU failure' >&2; exit 125 ;;
        esac
        printf 'no network\nno capabilities\nno new privileges\nread-only base\nwritable folder\n'
        echo 'error output' >&2
        exit 7 ;;
esac
"#,
            "a".repeat(64)
        ),
    );
    for (runtime, label) in [("default", "Podman default"), ("crun", "crun"), ("runc", "runc")] {
        let out =
            lab.ask("oak", &["worker", "start", "--no-enforce-resource-limits", "--gpus", "3", "--runtime", runtime]);
        let text = String::from_utf8(out.stderr).unwrap();
        assert!(!out.status.success() && text.contains("GPU 3") && text.contains("test GPU failure"), "{text}");
        assert!(text.contains(&format!("runtime: {label}")) && text.contains("--gpus none"), "{text}");
        assert_eq!(text.contains("--runtime runc"), runtime != "runc", "{text}");
    }
}

#[test]
fn cluster_doctor_requires_the_local_server_even_after_a_worker_joins() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    lab.serve("old", "");
    lab.kill("old");
    lab.join("s1", "oak");
    lab.join("s1", "old"); // A stale local server database cannot prove the admin role.
    lab.join_as("s1", "s1", "elm");
    for machine in ["s1", "oak", "old"] {
        lab.run(machine, &["cluster", "workers"]);
        let result = lab
            .command(machine, &["cluster", "doctor", "--json"])
            .env("XDG_CONFIG_HOME", lab.path(machine).join("xdg"))
            .output()
            .unwrap();
        let checks: Vec<serde_json::Value> = serde_json::from_slice(&result.stdout).unwrap();
        assert_eq!(result.status.success(), machine == "s1", "{machine}: {checks:?}");
        let server = checks.iter().find(|c| c["name"] == "server").unwrap();
        assert_eq!(server["ok"], machine == "s1");
        if machine != "s1" {
            assert!(server["detail"].as_str().unwrap().contains("podly worker doctor"), "{server}");
        }
    }
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn worker_doctor_checks_the_shared_volume_against_the_server() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    let out = lab.register("s1", "oak", "oak", &["--no-start", "--save", "--no-enforce-resource-limits"]);
    assert!(out.status.success(), "{out:?}");
    let doctor = |lab: &Lab, expected: bool| {
        let result = lab
            .command("oak", &["worker", "doctor", "--json"])
            .env("XDG_CONFIG_HOME", lab.path("oak/xdg"))
            .output()
            .unwrap();
        let checks: Vec<serde_json::Value> = serde_json::from_slice(&result.stdout).unwrap();
        let shared = checks.iter().find(|c| c["name"] == "shared volume").unwrap();
        assert_eq!(result.status.success(), expected, "{checks:?}");
        assert_eq!(shared["ok"], expected, "{shared}");
        if !expected {
            let message = shared["detail"].as_str().unwrap();
            assert!(message.contains("cluster join") && message.contains("--shared-data"), "{shared}");
        }
    };
    doctor(&lab, true);
    lab.kill("s1");
    let share = lab.path("shared");
    fs::create_dir(&share).unwrap();
    let dir = share.to_str().unwrap();
    lab.serve_with("s1", "", &["--shared-data", dir]);
    doctor(&lab, false);
    let out = lab.register("s1", "oak", "oak", &["--no-start", "--shared-data", dir]);
    assert!(out.status.success(), "{out:?}");
    doctor(&lab, true);

    // A different volume can pass every local check.
    let other = lab.path("other");
    fs::create_dir(&other).unwrap();
    lab.serve_with("s2", "", &["--shared-data", other.to_str().unwrap()]);
    let settings = fs::read_dir(lab.path("oak/cluster/worker"))
        .unwrap()
        .map(|file| file.unwrap().path())
        .find(|path| path.file_name().unwrap().to_string_lossy().starts_with("volume-"))
        .unwrap();
    fs::copy(lab.path("s2/cluster/server/volume.json"), settings).unwrap();
    doctor(&lab, false);
}

#[test]
fn a_foreground_server_cannot_confirm_a_service_installation() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("oak", "");
    let admin = lab.path("oak/cluster/client/server.json");
    let original = fs::read(&admin).unwrap();
    let shared = lab.path("shared");
    fs::create_dir(&shared).unwrap();
    // The manager accepts start even if the new server exits immediately.
    program::write_program(&lab.path("bin/systemctl"), "#!/bin/sh\ntouch \"$PODLY_STATE_DIR/called\"\n");
    program::write_program(&lab.path("bin/loginctl"), "#!/bin/sh\necho yes\n");
    let out = lab
        .command("oak", &["cluster", "init", "--install-services", "--listen", "127.0.0.1:0", "--shared-data"])
        .arg(&shared)
        .env("XDG_CONFIG_HOME", lab.path("xdg"))
        .output()
        .unwrap();
    let error = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success() && error.contains("foreground") && error.contains("Ctrl-C"), "{out:?}");
    assert!(out.stdout.is_empty());
    assert!(!lab.path("oak/called").exists());
    assert!(!lab.path("xdg/systemd/user/podly-server.service").exists());
    assert!(!lab.path("oak/cluster/server/volume.json").exists());
    assert_eq!(fs::read_dir(shared).unwrap().count(), 0);
    assert_eq!(fs::read(admin).unwrap(), original);
    lab.run("oak", &["cluster", "status"]);
}

#[test]
fn a_missing_image_cannot_enable_shared_storage_in_the_foreground() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    lab.kill("s1");
    let wrong = lab.path("wrong");
    fs::create_dir(&wrong).unwrap();
    program::write_program(&lab.path("bin/podman"), "#!/bin/sh\nexit 1\n");
    let out = lab
        .command("s1", &["cluster", "init", "--listen", "127.0.0.1:0", "--image", "missing", "--shared-data"])
        .arg(&wrong)
        .output()
        .unwrap();
    assert!(!out.status.success() && String::from_utf8_lossy(&out.stderr).contains("cannot find local image missing"));
    assert!(!lab.path("s1/cluster/server/volume.json").exists());
    assert_eq!(fs::read_dir(wrong).unwrap().count(), 0);
    lab.fake_default_image();
    assert!(lab.shared().join(".podly-volume").is_file());
}

#[test]
fn a_running_service_cannot_adopt_a_new_shared_folder() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    program::write_program(&lab.path("bin/loginctl"), "#!/bin/sh\necho yes\n");
    program::write_program(
        &lab.path("bin/systemctl"),
        r#"#!/bin/sh
case "$2" in
    start) touch "$PODLY_STATE_DIR/active" ;;
    is-active) test -e "$PODLY_STATE_DIR/active" ;;
esac
"#,
    );
    let mut command = lab.command("oak", &["cluster", "init", "--install-services", "--listen", "127.0.0.1:0"]);
    command.env("XDG_CONFIG_HOME", lab.path("xdg"));
    // Start the server when the installer asks the simulated manager.
    let active = lab.path("oak/active");
    let start = |lab: &mut Lab, command: &mut Command| {
        let mut installer = command.stdout(Stdio::null()).spawn().unwrap();
        wait("the manager starts the server", || active.exists().then_some(()));
        lab.serve("oak", "");
        assert!(installer.wait().unwrap().success());
    };
    start(&mut lab, &mut command);
    assert!(command.output().unwrap().status.success());
    let shared = lab.path("shared");
    fs::create_dir(&shared).unwrap();
    command.arg("--shared-data").arg(&shared);
    let out = command.output().unwrap();
    let error = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success() && error.contains("systemctl --user stop podly-server.service"), "{out:?}");
    assert!(!lab.path("oak/cluster/server/volume.json").exists());
    assert_eq!(fs::read_dir(&shared).unwrap().count(), 0);

    // A unit on disk alone cannot account for the live server.
    fs::remove_file(&active).unwrap();
    let out = command.output().unwrap();
    assert!(!out.status.success() && String::from_utf8_lossy(&out.stderr).contains("Ctrl-C"), "{out:?}");
    assert!(!active.exists());

    lab.kill("oak");
    // Even a stopped service must keep its installed arguments.
    let unit = lab.path("xdg/systemd/user/podly-server.service");
    let original = fs::read(&unit).unwrap();
    let out = lab
        .command("oak", &["cluster", "init", "--install-services", "--listen", "127.0.0.1:7312", "--shared-data"])
        .arg(&shared)
        .env("XDG_CONFIG_HOME", lab.path("xdg"))
        .output()
        .unwrap();
    assert!(!out.status.success() && String::from_utf8_lossy(&out.stderr).contains("different settings"), "{out:?}");
    assert_eq!(fs::read(unit).unwrap(), original);
    assert!(!active.exists());
    assert!(!lab.path("oak/cluster/server/volume.json").exists());
    assert_eq!(fs::read_dir(&shared).unwrap().count(), 0);
    lab.serve("oak", "");
    lab.join("oak", "elm");
    lab.kill("oak");

    start(&mut lab, &mut command);
    assert!(shared.join(".podly-volume").is_file());
    assert!(command.output().unwrap().status.success());
}

#[test]
fn an_unavailable_service_manager_cannot_enable_shared_storage() {
    let lab = Lab::new();
    lab.fake_default_image();
    program::write_program(&lab.path("bin/systemctl"), "#!/bin/sh\nexit 1\n");
    let shared = lab.path("shared");
    fs::create_dir(&shared).unwrap();
    let out = lab
        .command("oak", &["cluster", "init", "--install-services", "--shared-data"])
        .arg(&shared)
        .env("XDG_CONFIG_HOME", lab.path("xdg"))
        .output()
        .unwrap();
    assert!(!out.status.success() && String::from_utf8_lossy(&out.stderr).contains("systemctl --user show"), "{out:?}");
    assert!(!lab.path("xdg/systemd/user/podly-server.service").exists());
    assert!(!lab.path("oak/cluster/server/volume.json").exists());
    assert_eq!(fs::read_dir(shared).unwrap().count(), 0);
}

#[test]
fn worker_doctor_accepts_a_requested_stop_but_not_an_inactive_service() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    // The service never becomes active, as if the worker had ended.
    program::write_program(
        &lab.path("bin/systemctl"),
        "#!/bin/sh\n[ \"$2\" != is-active ] || { echo inactive >&2; exit 3; }\n",
    );
    program::write_program(&lab.path("bin/loginctl"), "#!/bin/sh\necho yes\n");
    let out = lab.register("s1", "oak", "oak", &["--install-services"]);
    assert!(out.status.success(), "{out:?}");
    let oak = |args: &[&str]| lab.command("oak", args).env("XDG_CONFIG_HOME", lab.path("oak/xdg")).output().unwrap();
    let service = || {
        let result = oak(&["worker", "doctor", "--json"]);
        let checks: Vec<serde_json::Value> = serde_json::from_slice(&result.stdout).unwrap();
        let service = checks.iter().find(|check| check["name"] == "worker service").unwrap();
        (service["ok"] == true, service["detail"].as_str().unwrap().to_owned())
    };
    for _ in 0..2 {
        let (ok, detail) = service();
        assert!(!ok && detail.contains("is-active"), "nobody asked for a stop: {detail}");
        assert!(oak(&["worker", "stop", "--drain", "--wait"]).status.success());
        let (ok, detail) = service();
        assert!(ok && detail.contains("stopped on request") && detail.contains("podly worker start"), "{detail}");
        assert!(oak(&["worker", "start"]).status.success());
    }
}

#[test]
#[ignore = "waits for the server startup timeout"]
fn a_remote_worker_registration_cannot_confirm_a_local_server_installation() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    lab.serve("oak", "");
    lab.kill("oak");
    lab.join("s1", "oak");
    // The manager accepts the start but the service never answers.
    program::write_program(&lab.path("bin/systemctl"), "#!/bin/sh\nexit 0\n");
    program::write_program(&lab.path("bin/loginctl"), "#!/bin/sh\necho yes\n");
    let out = lab
        .command("oak", &["cluster", "init", "--install-services", "--listen", "127.0.0.1:0"])
        .env("XDG_CONFIG_HOME", lab.path("xdg"))
        .output()
        .unwrap();
    assert!(!out.status.success() && String::from_utf8_lossy(&out.stderr).contains("server did not start"), "{out:?}");
    assert!(out.stdout.is_empty());
    assert!(lab.path("xdg/systemd/user/podly-server.service").is_file());
    lab.run("oak", &["cluster", "workers"]);
}

#[test]
fn a_failed_service_install_only_removes_a_new_inactive_unit() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    program::write_program(&lab.path("bin/loginctl"), "#!/bin/sh\necho yes\n");
    program::write_program(
        &lab.path("bin/systemctl"),
        r#"#!/bin/sh
set -eu
cd "$PODLY_STATE_DIR"
test "$1" = --user
fail=$(cat fail)
[ "$fail" != offline ]
case "$2" in
    show)
        case "$fail" in
            active|inactive) echo "$fail" ;;
            unknown) [ "$3" != --property=ActiveState ] ;;
        esac ;;
    daemon-reload) [ "$fail" != reload ] ;;
    enable) touch enabled; [ "$fail" != enable ] ;;
    disable) rm -f enabled ;;
    start) [ "$fail" = none ] ;;
    *) exit 1 ;;
esac
"#,
    );
    let install = |name: &str, failure: &str| {
        fs::create_dir_all(lab.path(name)).unwrap();
        fs::write(lab.path(name).join("fail"), failure).unwrap();
        let out = lab.register("s1", name, name, &["--install-services"]);
        assert_eq!(out.status.success(), failure == "none", "{failure}: {out:?}");
        assert!(String::from_utf8_lossy(&out.stdout).contains("joined"));
    };
    let unit = |name: &str| lab.path(name).join("xdg/systemd/user/podly-worker.service");
    let start = |name: &str| {
        let out = lab
            .command(name, &["worker", "start"])
            .env("XDG_CONFIG_HOME", lab.path(name).join("xdg"))
            .output()
            .unwrap();
        assert!(!out.status.success());
        String::from_utf8(out.stderr).unwrap()
    };
    for failure in ["offline", "reload", "enable", "inactive"] {
        install(failure, failure);
        assert!(!unit(failure).exists(), "{failure}");
        assert!(!lab.path(failure).join("enabled").exists(), "{failure}");
        if failure == "offline" {
            assert!(!lab.path("offline/xdg").exists());
        }
        // A foreground start reaches the simulated container check.
        let error = start(failure);
        assert!(error.contains("worker isolation check"), "{failure}: {error}");
    }
    for failure in ["active", "unknown"] {
        install(failure, failure);
        assert!(unit(failure).is_file() && lab.path(failure).join("enabled").exists());
        let error = start(failure);
        assert!(error.contains("systemctl --user start podly-worker.service"), "{failure}: {error}");
    }
    install("offline", "none");
    let original = fs::read(unit("offline")).unwrap();
    for failure in ["offline", "reload", "enable", "inactive"] {
        install("offline", failure);
        assert_eq!(fs::read(unit("offline")).unwrap(), original);
        assert!(lab.path("offline/enabled").exists());
    }
}

#[test]
fn join_explains_why_worker_options_need_save_before_registration() {
    let lab = Lab::new();
    for mode in ["--no-start", "--install-services"] {
        let out = lab.ask("oak", &["cluster", "join", mode, "--runtime", "runc"]);
        let message = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success() && message.contains(mode) && message.contains("--save"), "{message}");
        let out = lab.ask("oak", &["cluster", "join", mode, "--save", "--cpus", "0"]);
        assert!(!out.status.success() && String::from_utf8_lossy(&out.stderr).contains("use --cpus 1"));
    }
    assert!(!lab.path("oak/cluster/worker/journal.db").exists());
    let out = lab.ask("oak", &["worker", "start", "--no-enforce-resource-limits"]);
    assert!(String::from_utf8_lossy(&out.stderr).contains("podly cluster join"));
    for mode in ["--wait", "--drain"] {
        lab.run("oak", &["worker", "stop", mode]);
    }
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_listed_but_unusable_gpu_blocks_start_and_fails_doctor() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    let out = lab.ask("s1", &["worker", "doctor", "--json"]);
    assert!(!out.status.success() && String::from_utf8_lossy(&out.stdout).contains("no worker registration"));
    lab.join("s1", "oak");
    program::write_program(&lab.path("bin/nvidia-smi"), "#!/bin/sh\necho '113, Test, 8000'\n");
    let settings = lab.path("oak/cluster/worker/settings.json");
    fs::write(settings, r#"{"gpus":"113","accounting_only":true}"#).unwrap();
    for command in ["start", "doctor"] {
        let out = lab.ask("oak", &["worker", command]);
        let text = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
        assert!(!out.status.success() && text.contains("GPU 113") && text.contains("--gpus none"), "{text}");
    }
    assert!(lab.run("s1", &["cluster", "workers"]).contains("registered"));
    let preview = lab.run("s1", &["cluster", "submit", "--dry-run", "--force", "--cmd", "true"]);
    assert!(preview.contains("oak: registered"), "{preview}");
}

/// Whether a process ends by itself within a few seconds.
fn wait_or_kill(process: &mut Child) -> bool {
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(10) {
        if process.try_wait().unwrap().is_some() {
            return true;
        }
        sleep(Duration::from_millis(25));
    }
    process.kill().unwrap();
    process.wait().unwrap();
    false
}

/// Files of a folder and their content.
fn contents(folder: &Path) -> Vec<(String, String)> {
    let mut files: Vec<_> = walkdir::WalkDir::new(folder)
        .into_iter()
        .map(|entry| entry.unwrap().into_path())
        .filter(|path| path.is_file())
        .map(|path| {
            let name = path.strip_prefix(folder).unwrap().to_str().unwrap().to_owned();
            (name, String::from_utf8_lossy(&fs::read(&path).unwrap()).into_owned())
        })
        .collect();
    files.sort();
    files
}

impl Lab {
    /// How many files a store of the server or a worker has.
    fn stored(&self, machine: &str, part: &str) -> usize {
        contents(&self.path(machine).join("cluster").join(part).join("files")).len()
    }

    fn jobs_left(&self, worker: &str) -> usize {
        fs::read_dir(self.path(worker).join("cluster/worker/jobs")).unwrap().count()
    }

    fn collect(&self, machine: &str, id: &str, folder: &str) -> Output {
        let folder = self.path(folder);
        self.ask(machine, &["cluster", "collect", &self.id(id), folder.to_str().unwrap()])
    }
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_temporary_packing_error_does_not_report_lost_results() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    let id = lab.id("retry");
    let script =
        "echo retry >>/witness/starts; while [ ! -e /witness/release ]; do sleep .1; done; echo ok >output/file";
    lab.run("s1", &["cluster", "submit", "--force", "--id", &id, "--cmd", script]);
    lab.started("retry");
    let path = lab.path("oak/cluster/worker/jobs").join(&id).join("list");
    fs::create_dir(&path).unwrap();
    fs::write(lab.path("witness/release"), "").unwrap();
    wait("packing fails", || lab.log("oak").contains("cannot read the results").then_some(()));
    sleep(Duration::from_millis(700));
    let status: serde_json::Value =
        serde_json::from_str(&lab.run("s1", &["cluster", "status", &id, "--json"])).unwrap();
    assert_eq!(status["results"]["state"], "moving", "{status}");
    fs::remove_dir(path).unwrap();
    assert!(lab.collect("s1", "retry", "got").status.success());
    assert_eq!(fs::read(lab.path("got/file")).unwrap(), b"ok\n");
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn required_outputs_remain_accessible_and_executable_without_following_links() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    for (name, closed) in [("root", "output"), ("nested", "output/pkg")] {
        let id = lab.id(name);
        let script = format!(
            "mkdir output/pkg; echo abc >output/pkg/file; cp /bin/true output/pkg/app;
             chmod 111 output/pkg/app; ./output/pkg/app; chmod 000 {closed}"
        );
        lab.run("s1", &["cluster", "submit", "--force", "--id", &id, "--require-output", "pkg/file", "--cmd", &script]);
        let out = lab.collect("s1", name, name);
        assert!(out.status.success(), "{out:?}");
        assert_eq!(fs::read(lab.path(name).join("pkg/file")).unwrap(), b"abc\n");
        // Execute both copies in the producer image, even on a host with a different libc.
        lab.run(
            "s1",
            &[
                "cluster",
                "submit",
                "--after",
                &format!("{id}/pkg"),
                "--input",
                lab.path(name).join("pkg/app").to_str().unwrap(),
                "--cmd",
                "./input/pkg/app; ./input/app; grep -qx abc input/pkg/file",
                "--wait",
            ],
        );
    }
    for script in [
        "mkdir -p tmp/pkg; touch tmp/pkg/file; rmdir output; ln -s tmp output",
        "mkdir output/dir; touch output/dir/file; ln -s dir output/pkg",
        "mkdir output/pkg; touch output/real; ln -s ../real output/pkg/file",
    ] {
        let out = lab.ask("s1", &["cluster", "submit", "--require-output", "pkg/file", "--cmd", script, "--wait"]);
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert!(String::from_utf8_lossy(&out.stdout).contains("missing required output"), "{out:?}");
    }
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn collect_reports_an_invalid_output_directory() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    for (name, script) in [
        ("file", "rmdir output; echo bad >output"),
        ("link", "rmdir output; echo secret >input/key; ln -s input output"),
    ] {
        let id = lab.id(name);
        lab.run("s1", &["cluster", "submit", "--force", "--id", &id, "--cmd", script]);
        let waited = lab.ask("s1", &["cluster", "wait", &id, "--json", "--timeout", "15s"]);
        assert_eq!(waited.status.code(), Some(1), "{waited:?}");
        let status: serde_json::Value = serde_json::from_slice(&waited.stdout).unwrap();
        assert_eq!(status["state"], "succeeded");
        assert_eq!(status["exit_code"], 0);
        assert_eq!(status["results"]["delivery"], "incomplete");
        let out = lab.collect("s1", name, name);
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert!(String::from_utf8_lossy(&out.stderr).contains("output/"), "{out:?}");
        let row: serde_json::Value =
            serde_json::from_str(&lab.run("s1", &["cluster", "status", &id, "--json"])).unwrap();
        assert_eq!(row["state"], "succeeded", "{row}");
        assert!(row["results"]["problem"].as_str().unwrap().contains("directory"), "{row}");
        assert_eq!((&row["results"]["delivery"], &row["cause"]), (&"incomplete".into(), &"exited".into()), "{row}");
        assert!(!lab.path(name).join("key").exists());
    }
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn recovery_reports_missing_results_and_logs_after_success() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "finished");
    let id = lab.id("lost");
    let script = "echo lost >>/witness/starts; echo message; echo error >&2; mkdir output/pkg;
                  echo important >output/pkg/file; echo safe >output/other";
    lab.run("s1", &["cluster", "submit", "--force", "--id", &id, "--require-output", "pkg/file", "--cmd", script]);
    lab.crashed("oak");
    // Simulate damage to the only copy after the worker committed success.
    let folder = lab.path("oak/cluster/worker/jobs").join(&id);
    fs::remove_file(folder.join("files/output/pkg/file")).unwrap();
    fs::remove_file(folder.join("stdout")).unwrap();
    lab.work("oak", 1, "");
    let out = lab.collect("s1", "lost", "got");
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert_eq!(fs::read(lab.path("got/other")).unwrap(), b"safe\n");
    let selected = lab.path("selected");
    let selection =
        lab.ask("s1", &["cluster", "collect", &id, selected.to_str().unwrap(), "--only", "other", "--json"]);
    assert_eq!(selection.status.code(), Some(1), "{selection:?}");
    assert_eq!(fs::read(selected.join("other")).unwrap(), b"safe\n");
    let row: serde_json::Value = serde_json::from_str(&lab.run("s1", &["cluster", "status", &id, "--json"])).unwrap();
    assert_eq!(row["state"], "succeeded", "{row}");
    let problem = row["results"]["problem"].as_str().unwrap();
    assert!(problem.contains("pkg/file") && problem.contains("stdout"), "{row}");
    let report: serde_json::Value = serde_json::from_slice(&selection.stdout).unwrap();
    assert_eq!(report["results"], row["results"]);
    assert_eq!(report["collected"]["files"], 1);
    assert_eq!(report["collected"]["bytes"], 5);
    assert_eq!(row["results"]["delivery"], "incomplete");
    assert_eq!(row["results"]["missing_logs"].as_array().unwrap(), &["stdout"]);
    let stdout = lab.ask("s1", &["cluster", "logs", "--follow", &id]);
    assert_eq!(stdout.status.code(), Some(1), "{stdout:?}");
    assert!(String::from_utf8_lossy(&stdout.stderr).contains("incomplete"), "{stdout:?}");
    assert_eq!(lab.run("s1", &["cluster", "logs", "--follow", "--stderr", &id]), "error");
    assert_eq!(lab.seen("starts", "lost"), 1);
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn files_travel_with_a_job_and_back() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.join("s1", "elm");
    lab.work("oak", 1, "");
    let project = lab.path("project");
    fs::create_dir_all(project.join("src")).unwrap();
    for (name, text) in
        [("src/main", "first"), ("run.sh", "#!/bin/sh\ncat ../input/data/*"), ("junk", "x"), (".gitignore", "junk")]
    {
        fs::write(project.join(name), text).unwrap();
    }
    let mode = std::os::unix::fs::PermissionsExt::from_mode(0o755);
    fs::set_permissions(project.join("run.sh"), mode).unwrap();
    assert!(Command::new("git").args(["init", "-q"]).arg(&project).status().unwrap().success());
    let data = lab.path("data");
    fs::create_dir(&data).unwrap();
    fs::write(data.join("a"), "one ").unwrap();
    fs::write(data.join("b"), "two").unwrap();
    let submit = |lab: &Lab, id: &str, script: &str| {
        let (id, worktree) = (lab.id(id), project.to_str().unwrap());
        let sources = ["--input", data.to_str().unwrap(), "--worktree", worktree];
        lab.run("s1", &[&["cluster", "submit", "--force", "--id", &id, "--cmd", script], &sources[..]].concat());
    };

    submit(
        &lab,
        "first",
        "cd worktree && ls -A >../output/names && ./run.sh >../output/data && mkdir -p ../output/deep/empty && cp src/main ../output/deep/ && echo changed >src/main; ln -s /etc/passwd ../output/link; chmod 500 ../output/deep",
    );
    // Waiting for the job is a part of getting its results.
    let out = lab.collect("s1", "first", "got");
    assert!(out.status.success(), "{out:?}");
    assert!(
        String::from_utf8(out.stderr).unwrap().contains("cannot verify that symbolic link `link` stays inside output/")
    );
    let expected = [("data", "one two"), ("deep/main", "first"), ("names", ".git\n.gitignore\nrun.sh\nsrc\n")];
    let names =
        |files: &[(&str, &str)]| files.iter().map(|(a, b)| ((*a).to_owned(), (*b).to_owned())).collect::<Vec<_>>();
    let mut got = contents(&lab.path("got"));
    got[2].1 = got[2].1.replace(".gitignore", ".git\n.gitignore");
    assert_eq!(got, names(&expected));
    assert!(lab.path("got/deep/empty").is_dir());
    assert!(!lab.collect("s1", "first", "got").status.success(), "nothing is overwritten");
    wait("the worker deletes its copy", || (lab.jobs_left("oak") == 0).then_some(()));
    // Any machine can get them, and only a part of them.
    let part = lab.path("part");
    let selection = lab.run(
        "elm",
        &[
            "cluster",
            "collect",
            &lab.id("first"),
            part.to_str().unwrap(),
            "--only",
            "deep/",
            "--only",
            "deep/main",
            "--json",
        ],
    );
    let row: serde_json::Value = serde_json::from_str(&selection).unwrap();
    assert_eq!(row["results"]["files"], 3);
    assert_eq!(row["results"]["bytes"], contents(&lab.path("got")).iter().map(|(_, data)| data.len()).sum::<usize>());
    assert_eq!(row["collected"]["destination"], part.to_str().unwrap());
    assert_eq!(row["collected"]["files"], 1);
    assert_eq!(row["collected"]["bytes"], 5);
    assert_eq!(contents(&part), names(&[("deep/main", "first")]));

    // An edit travels alone. The job before it did not change what the next one gets.
    let (server, worker) = (lab.stored("s1", "server"), lab.stored("oak", "worker"));
    fs::write(project.join("src/main"), "SECON").unwrap();
    submit(&lab, "second", "cp worktree/src/main output/");
    fs::write(project.join("src/main"), "after").unwrap();
    assert!(lab.collect("s1", "second", "again").status.success());
    assert_eq!(contents(&lab.path("again")), names(&[("main", "SECON")]));
    // Both retain the new file and two lists.
    wait("the worker caches the results", || (lab.jobs_left("oak") == 0).then_some(()));
    assert_eq!((lab.stored("s1", "server"), lab.stored("oak", "worker")), (server + 3, worker + 3));

    // A job that fails still gives back what it has.
    submit(&lab, "failed", "echo log >output/log; exit 3");
    let failure = lab.collect("s1", "failed", "log");
    assert_eq!(failure.status.code(), Some(1));
    let message = String::from_utf8(failure.stderr).unwrap();
    assert!(message.contains("exit code 3") && message.contains("Copied available results"), "{message}");
    assert_eq!(contents(&lab.path("log")), names(&[("log", "log\n")]));

    // Cleaning up one job leaves the files of the others.
    lab.run("s1", &["cluster", "cleanup", &lab.id("first"), &lab.id("failed")]);
    wait("the files are deleted", || (lab.stored("s1", "server") < server).then_some(()));
    let out = lab.collect("s1", "first", "gone");
    assert!(String::from_utf8(out.stderr).unwrap().contains("were deleted"));
    assert!(lab.collect("s1", "second", "still").status.success());

    submit(&lab, "closed", "echo contents >output/test; chmod 000 .");
    assert!(lab.collect("s1", "closed", "reopened").status.success());
    assert_eq!(contents(&lab.path("reopened")), names(&[("test", "contents\n")]));

    let nested = lab.run(
        "s1",
        &[
            "cluster",
            "submit",
            "--cmd",
            "mkdir output/output; echo ok >output/output/foo",
            "--require-output",
            "./output/foo",
        ],
    );
    let dest = lab.path("nested");
    lab.run("s1", &["cluster", "collect", &nested, dest.to_str().unwrap(), "--only", "./output/foo"]);
    assert_eq!(fs::read(dest.join("output/foo")).unwrap(), b"ok\n");
    lab.run(
        "s1",
        &[
            "cluster",
            "submit",
            "--after",
            &format!("{nested}/output/foo:result"),
            "--cmd",
            "grep -qx ok input/result",
            "--wait",
        ],
    );

    // A partial collection preserves a relative link. The caller chooses
    // whether to download its target, which might be a large directory.
    submit(
        &lab,
        "links",
        "mkdir output/bin output/pkg; echo app >output/bin/app; ln -s bin/app output/latest; ln -s missing output/pkg/link; ln -s ../latest output/bin/other",
    );
    let links = lab.id("links");
    for include_target in [false, true] {
        let dir = lab.path(if include_target { "both" } else { "link-only" });
        let mut args = vec!["cluster", "collect", &links, dir.to_str().unwrap(), "--only", "latest", "--json"];
        if include_target {
            args.extend(["--only", "bin/app"]);
        }
        let row: serde_json::Value = serde_json::from_str(&lab.run("s1", &args)).unwrap();
        assert_eq!(row["collected"]["files"], if include_target { 1 } else { 0 });
        assert_eq!(row["collected"]["bytes"], if include_target { 4 } else { 0 });
        assert_eq!(fs::read_link(dir.join("latest")).unwrap(), std::path::Path::new("bin/app"));
        assert_eq!(dir.join("bin/app").exists(), include_target);
        if include_target {
            assert_eq!(fs::read(dir.join("latest")).unwrap(), b"app\n");
        }
    }
    let absent = lab.path("absent");
    let only = lab.ask("s1", &["cluster", "collect", &links, absent.to_str().unwrap(), "--only", "output/bin/app"]);
    let after =
        |path: &str| lab.ask("s1", &["cluster", "submit", "--after", &format!("{links}/{path}"), "--cmd", "true"]);
    for out in [only, after("output/bin/app")] {
        assert!(!out.status.success() && String::from_utf8_lossy(&out.stderr).contains("select bin/app"), "{out:?}");
    }
    let out = after("bin");
    assert!(!out.status.success() && String::from_utf8_lossy(&out.stderr).contains("directory"), "{out:?}");
    lab.run(
        "s1",
        &[
            "cluster",
            "submit",
            "--wait",
            "--after",
            &format!("{links}/pkg"),
            "--cmd",
            "test -L input/pkg/link && ! test -e input/pkg/link",
        ],
    );
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_failed_removal_after_delivery_does_not_block_drain() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    let id = lab.id("sent");
    let jobs = lab.path("oak/cluster/worker/jobs");
    // Force the rename to fail after the server confirms delivery.
    let obstacle = jobs.join(format!(".retired-{id}"));
    fs::write(&obstacle, "").unwrap();
    lab.run("s1", &["cluster", "submit", "--force", "--id", &id, "--cmd", "echo done >output/file"]);
    wait("cleanup fails", || lab.log("oak").contains("cannot remove job").then_some(()));
    fs::remove_file(obstacle).unwrap();
    lab.run("oak", &["worker", "stop", "--drain"]);
    let (_, worker) = lab.running.last_mut().unwrap();
    assert!(wait("the worker drains", || worker.try_wait().unwrap()).success());
    lab.running.pop();
    lab.run("oak", &["worker", "stop", "--wait"]);
    lab.work("oak", 1, "");
    wait("cleanup resumes", || (lab.jobs_left("oak") == 0).then_some(()));
    assert!(lab.collect("s1", "sent", "out").status.success());
    assert_eq!(fs::read(lab.path("out/file")).unwrap(), b"done\n");
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_worker_never_sends_partially_deleted_results() {
    for server in ["s1", "s2"] {
        let mut lab = Lab::new();
        lab.serve("s1", "");
        lab.join("s1", "oak");
        lab.work("oak", 1, "retired");
        let id = lab.id("sent");
        let script = "echo one >output/a; echo two >output/b";
        lab.run("s1", &["cluster", "submit", "--force", "--id", &id, "--cmd", script]);
        lab.crashed("oak");

        // Stop at the start of recursive deletion and simulate one unlink.
        let mut entries = fs::read_dir(lab.path("oak/cluster/worker/jobs")).unwrap();
        let folder = entries.next().unwrap().unwrap().path();
        assert!(entries.next().is_none());
        assert_ne!(folder, lab.path("oak/cluster/worker/jobs").join(&id));
        fs::remove_file(folder.join("files/output/b")).unwrap();

        if server == "s2" {
            lab.serve("s2", "");
            lab.join("s2", "oak");
        }
        lab.work("oak", 1, "");
        wait("the worker discards the leftover folder", || (lab.jobs_left("oak") == 0).then_some(()));
        assert!(lab.collect("s1", "sent", "original").status.success());
        assert_eq!(contents(&lab.path("original")), [("a".into(), "one\n".into()), ("b".into(), "two\n".into())]);
        if server == "s2" {
            wait("the successor learns the outcome", || lab.status("s2", "sent").filter(succeeded));
            let row: serde_json::Value =
                serde_json::from_str(&lab.run("s2", &["cluster", "status", &id, "--json"])).unwrap();
            assert_eq!(row["results"]["state"], "lost", "{row}");
            let out = lab.collect("s2", "sent", "successor");
            assert!(!out.status.success(), "{out:?}");
            assert!(!lab.path("successor").exists());
        }
    }
}

/// Every step after which a crash could lose files, or delete the only copy.
#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn results_arrive_whatever_crashes() {
    std::thread::scope(|scope| {
        for (machine, crash) in
            [("s1", "submitted"), ("oak", "prepared"), ("oak", "finished"), ("s1", "delivered"), ("oak", "confirmed")]
        {
            scope.spawn(move || {
                let mut lab = Lab::new();
                lab.serve("s1", if machine == "s1" { crash } else { "" });
                lab.join("s1", "oak");
                lab.work("oak", 1, if machine == "oak" { crash } else { "" });
                let file = lab.path("file");
                fs::write(&file, "content").unwrap();
                let id = lab.id("job");
                let script =
                    "echo job >>/witness/starts; cat input/file input/file >output/twice; echo job >>/witness/ends";
                let submit =
                    ["cluster", "submit", "--force", "--id", &id, "--input", file.to_str().unwrap(), "--cmd", script];
                let first = lab.ask("s1", &submit);
                assert_eq!(first.status.success(), crash != "submitted", "{first:?}");
                lab.crashed(machine);
                if machine == "s1" {
                    lab.serve("s1", "");
                    lab.run("s1", &submit); // Nobody can tell whether it arrived.
                } else {
                    lab.work("oak", 1, "");
                }
                let out = lab.collect("s1", "job", "got");
                assert!(out.status.success(), "{crash}: {out:?}");
                assert_eq!(contents(&lab.path("got")), [("twice".to_owned(), "contentcontent".to_owned())], "{crash}");
                assert_eq!((lab.seen("starts", "job"), lab.seen("ends", "job")), (1, 1), "{crash}");
                wait("the worker deletes its copy", || (lab.jobs_left("oak") == 0).then_some(()));
            });
        }
    });
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_job_without_its_files_never_starts() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    let file = lab.path("file");
    fs::write(&file, "content").unwrap();
    let submit = |lab: &Lab, id: &str| {
        let script = format!("echo {id} >>/witness/starts; cat input/file >&2; echo {id} >>/witness/ends");
        lab.run(
            "s1",
            &["cluster", "submit", "--force", "--id", &lab.id(id), "--input", file.to_str().unwrap(), "--cmd", &script],
        )
    };
    // The files of a job are not where they should be, as after a mistake of the user.
    submit(&lab, "broken");
    let store = lab.path("s1/cluster/server/files");
    let hidden = lab.path("hidden");
    fs::rename(&store, &hidden).unwrap();
    lab.work("oak", 1, "");
    let end = lab.end("s1", "broken", 0);
    assert_eq!(end.state, "not started");
    assert!(end.reason.contains("cannot prepare job files after three attempts"), "{end:?}");
    assert!(!lab.collect("s1", "broken", "nothing").status.success());
    fs::rename(&hidden, &store).unwrap();
    submit(&lab, "fine");
    wait("it succeeds", || lab.status("s1", "fine").filter(succeeded));
}

/// The one thing that nobody may do.
#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_server_restored_from_a_copy_stops_granting_jobs() {
    let copy = |from: &Path, to: &Path| {
        assert!(Command::new("cp").arg("-a").args([from, to]).status().unwrap().success());
    };
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    assert!(lab.submit("s1", "job", 20).status.success());
    lab.kill("s1");
    copy(&lab.path("s1"), &lab.path("backup"));
    lab.serve("s1", "");
    lab.work("oak", 1, "");
    lab.started("job");
    lab.kill("s1");
    fs::remove_dir_all(lab.path("s1")).unwrap();
    copy(&lab.path("backup"), &lab.path("s1"));
    lab.serve("s1", "");
    wait("the server notices", || lab.log("oak").contains("restored from a copy").then_some(()));
    lab.join("s1", "elm");
    lab.work("elm", 1, "");
    wait("no job for elm", || lab.log("elm").contains("restored from a copy").then_some(()));
    wait("the job ends", || (lab.seen("ends", "job") > 0).then_some(()));
    assert_eq!(lab.seen("starts", "job"), 1);
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn scripts_run_only_in_the_job_and_keep_their_names() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    let script = lab.path("agent's $(exit 2) script");
    let file = script.to_str().unwrap();
    let submit = ["cluster", "submit", "--force", "--id", &lab.id("file"), file, "--", "--privileged", "$HOME", "a b"];
    assert!(!lab.ask("s1", &["cluster", "submit", file, "--cmd", "false"]).status.success());
    fs::write(&script, "echo missing").unwrap();
    assert!(!lab.ask("s1", &submit).status.success());
    fs::write(&script, "#!/bin/sh\necho missing").unwrap();
    assert!(!lab.ask("s1", &submit).status.success());
    program::write_program(&script, "#!/bin/sh\nprintf '%s\\n' \"$0\" \"$@\" >output/path\n");
    lab.run("s1", &submit);
    fs::remove_file(script).unwrap();
    let mut pipe = lab
        .command("s1", &["cluster", "submit", "--force", "--id", &lab.id("pipe"), "-"])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    writeln!(pipe.stdin.take().unwrap(), "var=hello\necho $var >output/greeting").unwrap();
    assert!(pipe.wait().unwrap().success());
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    assert!(lab.collect("s1", "file", "out").status.success());
    assert_eq!(
        fs::read_to_string(lab.path("out/path")).unwrap(),
        "./input/agent's $(exit 2) script\n--privileged\n$HOME\na b\n"
    );
    assert!(lab.collect("s1", "pipe", "piped").status.success());
    assert_eq!(fs::read_to_string(lab.path("piped/greeting")).unwrap(), "hello\n");
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn waiting_for_a_canceled_job_still_exits_two_after_log_truncation() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    let id = lab.id("noisy");
    let script = "head -c 68157440 /dev/zero; echo noisy >>/witness/starts; sleep 60";
    let submit = lab
        .command("s1", &["cluster", "submit", "--force", "--id", &id, "--wait", "--json", "--cmd", script])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    lab.started("noisy");
    lab.run("s1", &["cluster", "cancel", &id]);
    let output = submit.wait_with_output().unwrap();
    let row: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(row["reason"].as_str().unwrap().starts_with("canceled, stdout: omitted"), "{row}");
    assert_eq!((&row["cause"], &row["exit_code"]), (&"canceled".into(), &serde_json::Value::Null));
    assert_eq!(output.status.code(), Some(2), "{row}");
    for options in [&["--json"][..], &["--any", "--json"]] {
        let out = lab.ask("s1", &[&["cluster", "wait", &id][..], options].concat());
        assert_eq!(out.status.code(), Some(2), "{out:?}");
    }
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn long_logs_keep_the_error_at_the_end_without_inserting_text() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    let id = lab.id("noisy");
    lab.run(
        "s1",
        &[
            "cluster",
            "submit",
            "--force",
            "--id",
            &id,
            "--cmd",
            "printf start; head -c 67108864 /dev/zero; printf end; exit 1",
        ],
    );
    assert_eq!(lab.collect("s1", "noisy", "out").status.code(), Some(1));
    assert!(lab.status("s1", "noisy").unwrap().reason.contains("stdout: omitted 8 bytes"));
    let row: serde_json::Value = serde_json::from_str(&lab.run("s1", &["cluster", "status", &id, "--json"])).unwrap();
    assert_eq!((&row["cause"], &row["exit_code"]), (&"exited".into(), &1.into()));
    let saved = lab.ask("s1", &["cluster", "logs", &id]);
    assert!(saved.status.success());
    assert_eq!(saved.stdout.len(), 64 << 20);
    assert!(saved.stdout.starts_with(b"start") && saved.stdout.ends_with(b"end"));
    assert!(saved.stdout[5..saved.stdout.len() - 3].iter().all(|b| *b == 0));
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn missing_required_output_preserves_log_truncation_warnings() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    let script = "head -c 68157440 /dev/zero";
    let id = lab.run("s1", &["cluster", "submit", "--force", "--require-output", "missing", "--cmd", script]);
    let saved = lab.ask("s1", &["cluster", "logs", "--follow", &id]);
    assert!(saved.status.success());
    assert_eq!(saved.stdout.len(), 64 << 20);
    assert!(saved.stdout.iter().all(|b| *b == 0));
    let warning = "stdout: omitted 1048576 bytes";
    assert!(String::from_utf8_lossy(&saved.stderr).contains(warning), "{:?}", saved.stderr);
    let row: serde_json::Value = serde_json::from_str(&lab.run("s1", &["cluster", "status", &id, "--json"])).unwrap();
    assert_eq!(row["state"], "failed");
    let reason = row["reason"].as_str().unwrap();
    assert!(reason.contains("missing required output") && reason.contains(warning), "{row}");
    assert_eq!((&row["cause"], &row["exit_code"]), (&"missing_output".into(), &serde_json::Value::Null));
}

impl Lab {
    fn shared(&mut self) -> PathBuf {
        let share = self.path("shared");
        fs::create_dir(&share).unwrap();
        let dir = share.to_str().unwrap();
        self.serve_with("s1", "", &["--shared-data", dir]);
        for (args, expected) in [(vec!["--no-start"], false), (vec!["--no-start", "--shared-data", dir], true)] {
            let out = self.register("s1", "oak", "oak", &args);
            assert_eq!(out.status.success(), expected, "{out:?}");
        }
        share
    }
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_worker_can_finish_preparing_its_own_empty_shared_folder() {
    let mut lab = Lab::new();
    let share = lab.shared();
    assert!(lab.submit("s1", "once", 1).status.success());
    lab.work("oak", 1, "prepared");
    lab.crashed("oak");
    assert!(share.join("output").join(lab.id("once")).is_dir());
    lab.work("oak", 1, "");
    assert!(succeeded(&lab.end("s1", "once", 1)));
    assert_eq!(lab.seen("starts", "once"), 1);
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn jobs_cannot_use_a_substituted_shared_volume() {
    let command = "touch /extra/wrong; touch /witness/wrong";
    for source in [&["--entrypoint", "/bin/sh", "--", "-c", command][..], &["--cmd", command]] {
        let mut lab = Lab::new();
        let share = lab.shared();
        let id = lab.id("swap");
        let wrapper = lab.path("bin/podman");
        let text = fs::read_to_string(&wrapper).unwrap().replace(
            "    shift",
            &format!(
                r#"    case "$*" in *--env=PODLY_TASK_ID={id}*)
            mv {0} {0}.away
            mkdir -p {0}/data {0}/output/{id} {0}/.podly-owners
            echo other >{0}/.podly-owners/{id}
            ;;
        esac
        shift"#,
                share.display()
            ),
        );
        program::write_program(&wrapper, &text);
        let submit = ["cluster", "submit", "--force", "--id", &id, "--mount", "shared-output:/extra"];
        lab.run("s1", &[&submit[..], source].concat());
        lab.work("oak", 1, "");
        wait("refused mount", || lab.status("s1", "swap").filter(|s| s.state == "failed"));
        assert!(lab.path("shared.away").is_dir());
        assert!(!share.join("output").join(id).join("wrong").exists());
        assert!(!lab.path("witness/wrong").exists());
    }
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn shared_output_is_live_and_only_its_owner_can_write() {
    let mut lab = Lab::new();
    let share = lab.shared();
    fs::write(share.join("data/sample"), "hello").unwrap();
    let id = lab.id("producer");
    let other = lab.id("consumer");
    lab.run(
        "s1",
        &[
            "cluster",
            "submit",
            "--force",
            "--id",
            &id,
            "--cmd",
            "cat /shared/data/sample >/shared-output/value || exit 1; while [ ! -f /witness/done ]; do sleep 0.1; done",
        ],
    );
    fs::rename(&share, lab.path("away")).unwrap();
    fs::create_dir(&share).unwrap();
    lab.work("oak", 2, "");
    sleep(Duration::from_secs(2));
    assert_eq!(lab.status("s1", "producer").unwrap().state, "queued");
    assert_eq!(fs::read_dir(&share).unwrap().count(), 0);
    fs::rename(lab.path("away"), &share).unwrap();
    let value = share.join(format!("output/{id}/value"));
    wait("shared file appears", || value.exists().then_some(()));
    lab.run("s1",&["cluster","submit","--force", "--id",&other,"--cmd",&format!(
        "file=/shared/output/{id}/value; cp \"$file\" output/copy || exit 1; touch \"$file\" && exit 2; touch /shared/data/sample && exit 3; echo ok >/shared-output/own")]);
    let result = lab.collect("s1", "consumer", "received");
    fs::write(lab.path("witness/done"), "").unwrap();
    assert!(result.status.success(), "{result:?}");
    assert_eq!(fs::read_to_string(lab.path("received/copy")).unwrap(), "hello");
    assert!(lab.collect("s1", "producer", "empty").status.success());
    assert_eq!(fs::read_to_string(share.join(format!("output/{other}/own"))).unwrap(), "ok\n");
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn enabling_shared_storage_applies_only_to_new_jobs() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    let submit = |lab: &Lab, prefix: &str, command: &str| {
        let script = lab.path("check");
        program::write_program(&script, &format!("#!/bin/sh\n{command}\n"));
        let script_id = lab.id(&format!("{prefix}-script"));
        let direct_id = lab.id(&format!("{prefix}-direct"));
        lab.run("s1", &["cluster", "submit", "--force", "--id", &script_id, script.to_str().unwrap()]);
        lab.run(
            "s1",
            &["cluster", "submit", "--force", "--id", &direct_id, "--entrypoint", "/bin/sh", "--", "-c", command],
        );
    };
    submit(
        &lab,
        "old",
        "for path in /shared/data /shared/output /shared-output /job/.shared-owner; do test ! -e \"$path\" || exit 1; done",
    );
    lab.kill("s1");
    let share = lab.shared();
    lab.run("s1", &["cluster", "config", "set", "shared-output-gb", "1"]);
    submit(
        &lab,
        "new",
        "test -d /shared/data && test -d /shared/output && truncate -s 1000000001 /shared-output/large",
    );
    lab.work("oak", 2, "");
    for job in ["old-script", "old-direct"] {
        let result = lab.collect("s1", job, job);
        assert!(result.status.success(), "{result:?}");
        assert!(!share.join("output").join(lab.id(job)).exists());
    }
    for job in ["new-script", "new-direct"] {
        assert_eq!(lab.collect("s1", job, job).status.code(), Some(1));
        assert_eq!(lab.status("s1", job).unwrap().reason, "job exceeded the shared output limit");
        assert_eq!(share.join("output").join(lab.id(job)).join("large").metadata().unwrap().len(), 1_000_000_001);
    }
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn shared_output_limits_apply_to_new_jobs_even_after_a_server_restart() {
    let mut lab = Lab::new();
    lab.shared();
    let set = |lab: &Lab, gb: &str| lab.run("s1", &["cluster", "config", "set", "shared-output-gb", gb]);
    assert_eq!(lab.run("s1", &["cluster", "config"]), "shared-output-gb 100");
    set(&lab, "1");
    assert_eq!(lab.run("s1", &["cluster", "config"]), "shared-output-gb 1");
    let id = lab.id("large");
    let submit = [
        "cluster",
        "submit",
        "--force",
        "--id",
        &id,
        "--cmd",
        "truncate -s 1100000000 /shared-output/large && sleep 30",
    ];
    lab.run("s1", &submit);
    set(&lab, "2");
    lab.kill("s1");
    lab.serve("s1", "");
    lab.run("s1", &submit);
    lab.work("oak", 2, "");
    lab.run(
        "s1",
        &[
            "cluster",
            "submit",
            "--force",
            "--id",
            &lab.id("larger"),
            "--cmd",
            "truncate -s 1100000000 /shared-output/large && sleep 3",
        ],
    );
    assert_eq!(lab.collect("s1", "large", "one").status.code(), Some(1));
    assert_eq!(lab.status("s1", "large").unwrap().reason, "job exceeded the shared output limit");
    assert!(lab.collect("s1", "larger", "two").status.success());
    set(&lab, "1");
    let id = lab.id("short");
    lab.run("s1", &["cluster", "submit", "--id", &id, "--cmd", "truncate -s 1100000000 /shared-output/large"]);
    assert_eq!(lab.collect("s1", "short", "three").status.code(), Some(1));
    assert_eq!(lab.status("s1", "short").unwrap().reason, "job exceeded the shared output limit");
    let file = lab.path("shared/output").join(&id).join("large");
    lab.run("s1", &["cluster", "cleanup", &id]);
    assert_eq!(file.metadata().unwrap().len(), 1_100_000_000);
    lab.run("s1", &["cluster", "cleanup", "--clean-shared-output", &id]);
    assert!(!file.exists());
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn preview_and_remove_server_and_shared_results_separately() {
    let mut lab = Lab::new();
    let share = lab.shared();
    lab.work("oak", 1, "");
    let id = lab.id("cleanup");
    lab.run(
        "s1",
        &[
            "cluster",
            "submit",
            "--force",
            "--id",
            &id,
            "--cmd",
            "echo private >output/private; echo public >/shared-output/public; ln -s /shared/data /shared-output/link",
        ],
    );
    assert!(lab.collect("s1", "cleanup", "got").status.success());
    let path = share.join(format!("output/{id}"));
    let clean = |flags: &[&str]| lab.run("s1", &[&["cluster", "cleanup", &id][..], flags].concat());
    let preview = clean(&["--dry-run", "--clean-shared-output"]);
    assert!(preview.contains("would remove server") && preview.contains("would remove /shared/output/"));
    assert!(lab.collect("s1", "cleanup", "again").status.success());
    assert!(!clean(&["--dry-run"]).contains("/shared/output/"));
    clean(&[]);
    assert!(!lab.collect("s1", "cleanup", "gone").status.success());
    assert_eq!(fs::read_to_string(path.join("public")).unwrap(), "public\n");
    clean(&["--clean-shared-output"]);
    assert!(!path.exists());
    assert!(share.join("data").is_dir());
    assert!(clean(&["--clean-shared-output"]).contains("nothing to remove"));
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn saved_worker_resources_and_job_requests_control_real_jobs() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    let image = std::env::var("PODLY_TEST_IMAGE").unwrap_or_else(|_| "localhost/podly-base".into());
    lab.start(
        "oak",
        &[
            "worker",
            "start",
            "--no-enforce-resource-limits",
            "--save",
            "--tag",
            "build",
            "--tag",
            "cpp,rust",
            "--scratch-gb",
            "9",
            "--cpus",
            "2",
            "--ram-gb",
            "6",
            "--image",
            &image,
        ],
        "",
    );
    wait("worker starts", || lab.log("oak").contains("ready for jobs with 2 CPUs and 6 GB").then_some(()));
    lab.kill("oak");
    lab.start("oak", &["worker", "start"], "");
    wait("worker uses saved settings", || {
        (lab.log("oak").matches("ready for jobs with 2 CPUs and 6 GB").count() == 2).then_some(())
    });
    assert_eq!(lab.log("oak").matches("reservations are not enforced").count(), 2);
    wait("worker advertises scratch capacity", || lab.run("s1", &["cluster", "workers"]).contains("9/9").then_some(()));
    assert!(lab.run("s1", &["cluster", "workers"]).contains(r#""cpp,rust""#));
    lab.run("s1", &["cluster", "submit", "--tag", "cpp,rust", "--cmd", "true", "--dry-run"]);
    assert!(
        !lab.ask("s1", &["cluster", "submit", "--tag", "cpp", "--tag", "rust", "--cmd", "true", "--dry-run"])
            .status
            .success()
    );
    assert!(
        !lab.ask("s1", &["cluster", "submit", "--cmd", "true", "--scratch-gb", "10", "--dry-run"]).status.success()
    );
    let script = "echo $PODLY_CPUS $PODLY_RAM_GB >output/resources";
    lab.run("s1", &["cluster", "submit", "--force", "--id", &lab.id("large"), "--cpus", "3", "--cmd", script]);
    lab.run("s1",&["cluster","submit","--force", "--id",&lab.id("a"),"--cmd","echo $PODLY_CPUS $PODLY_RAM_GB >output/resources; echo a >>/witness/starts; while [ ! -f /witness/release ]; do sleep 0.1; done"]);
    lab.started("a");
    lab.run(
        "s1",
        &["cluster", "submit", "--force", "--id", &lab.id("b"), "--tag", "build", "--ram-gb", "3", "--cmd", script],
    );
    lab.run("s1", &["cluster", "submit", "--force", "--id", &lab.id("c"), "--ram-gb", "2", "--cmd", script]);
    assert!(lab.collect("s1", "c", "small").status.success());
    assert_eq!(lab.status("s1", "b").unwrap().state, "queued");
    fs::write(lab.path("witness/release"), "").unwrap();
    assert!(lab.collect("s1", "a", "first").status.success());
    assert!(lab.collect("s1", "b", "second").status.success());
    assert_eq!(fs::read_to_string(lab.path("first/resources")).unwrap(), "1 4\n");
    assert_eq!(fs::read_to_string(lab.path("second/resources")).unwrap(), "1 3\n");
    assert_eq!(lab.status("s1", "large").unwrap().state, "queued");
    lab.run("oak", &["worker", "stop", "--drain", "--wait"]);
    lab.kill("oak");
    let saved = lab.path("oak/cluster/worker/settings.json");
    let before = fs::read(&saved).unwrap();
    assert!(!lab.ask("oak", &["worker", "start", "--tag", "", "--save"]).status.success());
    for (index, save) in [false, true].into_iter().enumerate() {
        let mut options = vec![
            "worker",
            "start",
            "--reset",
            "--image",
            &image,
            "--cpus",
            "2",
            "--ram-gb",
            "8",
            "--no-enforce-resource-limits",
        ];
        if save {
            options.push("--save");
        }
        lab.start("oak", &options, "");
        wait("worker reset", || {
            (lab.log("oak").matches("ready for jobs with 2 CPUs and 8 GB").count() == index + 1).then_some(())
        });
        lab.run("oak", &["worker", "stop", "--drain", "--wait"]);
        lab.kill("oak");
        assert_eq!(fs::read(&saved).unwrap() != before, save);
    }
    let data: serde_json::Value = serde_json::from_slice(&fs::read(saved).unwrap()).unwrap();
    assert!(data["scratch_gb"].is_null() && data["tags"].as_array().unwrap().is_empty());
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn an_inline_build_cannot_hide_a_failure_behind_an_echo_or_pipe() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 2, "");
    for (name, text) in [("pipe", "false | cat"), ("failed", "false"), ("unset", "echo $PODLY_MISSING_VALUE")] {
        lab.run(
            "s1",
            &[
                "cluster",
                "submit",
                "--force",
                "--id",
                &lab.id(name),
                "--cmd",
                &format!("{text}\necho wrong >output/success"),
            ],
        );
        assert_eq!(lab.collect("s1", name, name).status.code(), Some(1));
        assert!(!lab.path(name).join("success").exists());
    }
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn build_once_pass_selected_results_to_multiple_workers_and_block_on_failure() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.join("s1", "elm");
    let build = lab.id("build");
    lab.run("s1",&["cluster","submit","--force", "--id",&build,"--worker","oak","--cmd",
        "mkdir output/assets; echo hello >output/assets/a; printf '#!/bin/sh\ncat input/data/a\n' >output/app; chmod +x output/app"]);
    let missing = lab.run(
        "s1",
        &["cluster", "submit", "--force", "--after", &format!("{build}/absent"), "--cmd", "echo unexpected"],
    );
    let app = format!("{build}/app:runner");
    let data = format!("{build}/assets:data");
    let preview = lab.run(
        "s1",
        &[
            "cluster",
            "submit",
            "--force",
            "--dry-run",
            "--after",
            &app,
            "--after",
            &format!("{build}/assets/a"),
            "--cmd",
            "true",
        ],
    );
    assert!(
        preview.contains("Local inputs: 0 regular files")
            && preview.contains("input/runner")
            && preview.contains("input/a"),
        "{preview}"
    );
    for name in ["one", "two"] {
        lab.run(
            "s1",
            &[
                "cluster",
                "submit",
                "--force",
                "--id",
                &lab.id(name),
                "--worker",
                "elm",
                "--after",
                &app,
                "--after",
                &data,
                "--cmd",
                "./input/runner >output/result",
            ],
        );
        assert_eq!(lab.status("s1", name).unwrap().state, "waiting");
    }
    let fail = lab.id("bad");
    lab.run("s1", &["cluster", "submit", "--force", "--id", &fail, "--cmd", "exit 1"]);
    lab.run(
        "s1",
        &["cluster", "submit", "--force", "--id", &lab.id("blocked"), "--after", &fail, "--cmd", "echo wrong"],
    );
    lab.work("oak", 2, "");
    assert!(lab.collect("s1", "build", "done").status.success());
    assert!(!lab.ask("s1", &["cluster", "cleanup", &build]).status.success());
    assert!(
        !lab.ask("s1", &["cluster", "submit", "--after", &format!("{build}/wrong"), "--cmd", "echo wrong"])
            .status
            .success()
    );
    lab.work("elm", 2, "");
    for name in ["one", "two"] {
        assert!(lab.collect("s1", name, name).status.success());
        assert_eq!(fs::read_to_string(lab.path(name).join("result")).unwrap(), "hello\n");
        let info: serde_json::Value =
            serde_json::from_str(&lab.run("s1", &["cluster", "status", &lab.id(name), "--json"])).unwrap();
        let stats = &info["stats"];
        for stage in ["preparation_ms", "execution_ms", "delivery_ms"] {
            assert!(stats[stage].is_u64(), "{stats}");
        }
        let total = fs::metadata(lab.path("done/app")).unwrap().len() + 6;
        assert_eq!(stats["inputs"]["bytes"], total);
        assert_eq!(stats["inputs"]["unique_bytes"], total);
        assert!(info.get("incoming").is_none());
    }
    let finished = lab.ask("s1", &["cluster", "wait", &missing, "--timeout", "10s"]);
    assert_eq!(finished.status.code(), Some(1), "{finished:?}");
    let why = lab.run("s1", &["cluster", "status", &missing]);
    assert!(why.contains("failed") && why.contains("no output absent"), "{why}");
    let row = lab.run("s1", &["cluster", "status", &missing, "--json"]);
    assert!(row.contains(r#""cause":"missing_dependency""#), "{row}");
    assert_eq!(lab.run("s1", &["cluster", "logs", "-f", &missing]), "");
    lab.run("s1", &["cluster", "cleanup", &build]);
    assert_eq!(lab.status("s1", "blocked").unwrap().state, "blocked");
    let args = ["cluster", "submit", "--dry-run", "--after", &fail, "--scratch-gb", "3", "--cmd", "true"];
    for json in [false, true] {
        let mut command = lab.command("s1", &["cluster", "submit", "--after", &fail, "--cmd", "true"]);
        if json {
            command.arg("--json");
        }
        let accepted = command.output().unwrap();
        assert!(accepted.status.success(), "{accepted:?}");
        assert!(String::from_utf8_lossy(&accepted.stderr).contains(&format!("blocked by {fail}")), "{accepted:?}");
        let id = if json {
            let row: serde_json::Value = serde_json::from_slice(&accepted.stdout).unwrap();
            row["id"].as_str().unwrap().to_owned()
        } else {
            String::from_utf8(accepted.stdout).unwrap().trim().to_owned()
        };
        assert!(lab.run("s1", &["cluster", "status", &id]).contains("blocked"));
    }
    let preview = lab.run("s1", &args);
    assert!(preview.contains(&format!("Blocked by job {fail}")) && preview.contains("3 GB scratch"), "{preview}");
    let json: serde_json::Value = serde_json::from_str(&lab.run("s1", &[&args[..], &["--json"]].concat())).unwrap();
    assert_eq!(json["pending"]["Blocked"], fail);
    let folder = lab.path("blocked-results");
    let blocked = lab.ask(
        "s1",
        &["cluster", "submit", "--after", &fail, "--cmd", "true", "--collect", folder.to_str().unwrap(), "--json"],
    );
    assert_eq!(blocked.status.code(), Some(5), "{blocked:?}");
    let json: serde_json::Value = serde_json::from_slice(&blocked.stdout).unwrap();
    assert_eq!(json["state"], "blocked");
    assert!(json["reason"].as_str().unwrap().contains(&fail));
    lab.run("s1", &["cluster", "status", json["id"].as_str().unwrap()]);
    assert!(!folder.exists());
}

#[test]
fn queued_replacements_name_the_immediate_successor() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    let replace = |old: &str| lab.run("s1", &["cluster", "resubmit", old, "--force", "--cmd", "true"]);
    let status = |id: &str| -> serde_json::Value {
        serde_json::from_str(&lab.run("s1", &["cluster", "status", id, "--json"])).unwrap()
    };
    let first = lab.run("s1", &["cluster", "submit", "--force", "--cmd", "true"]);
    let second = replace(&first);
    let last = replace(&second);
    let list = lab.run("s1", &["cluster", "status", "--all"]);
    for (id, next) in [(&first, &second), (&second, &last)] {
        let row = status(id);
        assert_eq!(row["state"], "not started");
        assert_eq!(row["cause"], "replaced");
        assert_eq!(row["replaced_by"], *next);
        let text = lab.run("s1", &["cluster", "status", id]);
        assert!(text.contains(&format!("Replaced by {next}")), "{text}");
        assert_eq!(text.matches(next).count(), 1);
        assert!(
            list.lines().any(|line| line.starts_with(id) && line.contains(&format!("replaced by {next}"))),
            "{list}"
        );
    }

    let any = lab.ask("s1", &["cluster", "wait", "--any", &first, &last, "--json"]);
    assert_eq!(any.status.code(), Some(2), "{any:?}");
    let rows: serde_json::Value = serde_json::from_slice(&any.stdout).unwrap();
    assert_eq!(rows[0]["selected"], true);
    assert_eq!(rows[0]["cause"], "replaced");
    assert_eq!(rows[0]["replaced_by"], second);
    let wait = lab.ask("s1", &["cluster", "wait", &first]);
    assert_eq!(wait.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&wait.stdout).contains(&format!("replaced by {second}")), "{wait:?}");

    let dest = lab.path("result");
    let args = ["cluster", "collect", &first, dest.to_str().unwrap()];
    let collect = lab.ask("s1", &args);
    assert_eq!(collect.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&collect.stderr).contains(&format!("replaced by {second}")), "{collect:?}");
    let collect = lab.ask("s1", &[&args[..], &["--json"]].concat());
    assert_eq!(collect.status.code(), Some(1));
    let row: serde_json::Value = serde_json::from_slice(&collect.stdout).unwrap();
    assert_eq!(row["cause"], "replaced");
    assert_eq!(row["replaced_by"], second);
    assert!(!dest.exists());

    lab.run("s1", &["cluster", "cancel", &last]);
    let next = replace(&last);
    let canceled = status(&last);
    assert_eq!(canceled["cause"], "canceled");
    assert_eq!(canceled["replaced_by"], next);
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn resubmit_redirects_waiters_and_takes_a_complete_new_job() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    let (first, next, fixed, test) = (lab.id("first"), lab.id("next"), lab.id("fix"), lab.id("test"));
    let src = lab.path("src");
    fs::write(&src, "unchanged").unwrap();
    lab.run(
        "s1",
        &[
            "cluster",
            "submit",
            "--force",
            "--id",
            &first,
            "--input",
            src.to_str().unwrap(),
            "--env",
            "VAL=it's ok",
            "--cpus",
            "2",
            "--require-output",
            "app",
            "--cmd",
            "true",
        ],
    );
    fs::remove_file(src).unwrap();
    lab.run(
        "s1",
        &[
            "cluster",
            "submit",
            "--force",
            "--id",
            &test,
            "--after",
            &format!("{first}/app:renamed"),
            "--cmd",
            "cat input/renamed >output/result",
        ],
    );
    assert!(
        !lab.ask("s1", &["cluster", "resubmit", "--force", &first, "--after", &test, "--cmd", "true"]).status.success()
    );
    assert!(!lab.ask("s1", &["cluster", "resubmit", &first, "--force"]).status.success());
    lab.run(
        "s1",
        &[
            "cluster",
            "resubmit",
            "--force",
            &first,
            "--id",
            &next,
            "--time-limit",
            "1m",
            "--require-output",
            "missing",
            "--cmd",
            "true",
        ],
    );
    let spec: serde_json::Value =
        serde_json::from_str(&lab.run("s1", &["cluster", "status", &next, "--json"])).unwrap();
    let spec = &spec["details"];
    assert!(spec["input"].is_null());
    assert_eq!(spec["resources"]["cpus"], 1);
    assert!(spec["env"].as_object().unwrap().is_empty());
    assert_eq!(lab.status("s1", "first").unwrap().reason, "replaced");
    assert!(!lab.ask("s1", &["cluster", "resubmit", &first, "--cmd", "true", "--force"]).status.success());
    lab.work("oak", 2, "");
    assert_eq!(lab.collect("s1", "next", "failed").status.code(), Some(1));
    assert!(lab.status("s1", "next").unwrap().reason.contains("missing required output"));
    assert_eq!(lab.status("s1", "test").unwrap().state, "blocked");
    let missing =
        lab.run("s1", &["cluster", "submit", "--force", "--after", &format!("{first}/missing"), "--cmd", "true"]);
    let args =
        ["cluster", "resubmit", &next, "--id", &fixed, "--cmd", r#"echo "$PODLY_TASK_ID $PODLY_CPUS" >output/app"#];
    lab.run("s1", &args);
    lab.run("s1", &args);
    let failed: serde_json::Value =
        serde_json::from_str(&lab.run("s1", &["cluster", "status", &next, "--json"])).unwrap();
    assert_eq!(failed["cause"], "missing_output");
    assert_eq!(failed["replaced_by"], fixed);
    assert!(lab.collect("s1", "test", "ok").status.success());
    assert_eq!(fs::read_to_string(lab.path("ok/result")).unwrap(), format!("{fixed} 1\n"));
    let changed: serde_json::Value =
        serde_json::from_str(&lab.run("s1", &["cluster", "status", &fixed, "--json"])).unwrap();
    assert!(changed["name"].as_str().unwrap().starts_with("echo "));
    assert!(changed["finished_at"].as_i64().unwrap() > 0);
    let consumer: serde_json::Value =
        serde_json::from_str(&lab.run("s1", &["cluster", "status", &test, "--json"])).unwrap();
    assert_eq!(consumer["details"]["after"][0], format!("{first}/app:renamed"));
    assert_eq!(consumer["resolved_after"][0], format!("{fixed}/app:renamed"));
    let input = format!("{first}/app:renamed");
    let preview = ["cluster", "submit", "--dry-run", "--after", &first, "--after", &input, "--cmd", "true"];
    let text = lab.run("s1", &preview);
    assert!(text.contains(&format!("After {first} (resolved to {fixed})")), "{text}");
    assert!(text.contains(&format!("resolved to {fixed}/app:renamed")), "{text}");
    let report: serde_json::Value =
        serde_json::from_str(&lab.run("s1", &[&preview[..], &["--json"]].concat())).unwrap();
    assert_eq!(report["after"][0], first);
    assert_eq!(report["after"][1], input);
    assert_eq!(report["resolved_after"][0], fixed);
    assert_eq!(report["resolved_after"][1], format!("{fixed}/app:renamed"));
    let out = lab.ask("s1", &["cluster", "wait", &missing, "--json", "--timeout", "8s"]);
    let row: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let reason = row["reason"].as_str().unwrap();
    assert!(reason.contains(&first) && reason.contains(&fixed), "{reason}");
    for extra in [&["--dry-run"][..], &[]] {
        let rejected = lab
            .command("s1", &["cluster", "submit", "--after", &format!("{first}/missing"), "--cmd", "true"])
            .args(extra)
            .output()
            .unwrap();
        let error = String::from_utf8_lossy(&rejected.stderr);
        assert!(!rejected.status.success() && error.contains(&first) && error.contains(&fixed), "{error}");
    }
    assert!(lab.run("s1", &["cluster", "status", &first]).contains(&format!("Replaced by {next}")));
    assert!(lab.run("s1", &["cluster", "status", &test]).contains(&format!("resolved to {fixed}/app:renamed")));
    for extra in [vec![], vec!["--all"]] {
        let rows: Vec<serde_json::Value> =
            serde_json::from_str(&lab.run("s1", &[&["cluster", "status", "--json"][..], &extra].concat())).unwrap();
        assert!(rows.iter().take(2).any(|row| row["id"] == test));
    }
    assert!(!lab.ask("s1", &["cluster", "resubmit", &fixed, "--cmd", "true"]).status.success());
    for (machine, args, message) in [
        ("s1", vec!["resubmit", &fixed, "--cmd", "true"], "successful job"),
        ("s1", vec!["submit", "--after", "unknown", "--cmd", "true"], "unknown upstream"),
        ("s1", vec!["submit", "--after", &format!("{fixed}/missing"), "--cmd", "true"], "missing"),
        ("s1", vec!["submit", "--id", &fixed, "--cmd", "false"], "already belongs to a different submission"),
        ("oak", vec!["submit", "--cmd", "true"], "run this command on the server host"),
    ] {
        let out = lab.ask(machine, &[&["cluster"][..], &args, &["--dry-run"]].concat());
        assert!(!out.status.success() && String::from_utf8_lossy(&out.stderr).contains(message), "{out:?}");
    }
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn inspect_worker_and_follow_a_real_job_after_the_client_times_out() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    let id = lab.id("live");
    lab.run(
        "s1",
        &[
            "cluster",
            "submit",
            "--force",
            "--id",
            &id,
            "--cmd",
            "echo first; echo next; echo live >/witness/starts; sleep 1; printf 'last'",
        ],
    );
    assert_eq!(lab.ask("s1", &["cluster", "wait", &id, "--timeout", "0s"]).status.code(), Some(124));
    lab.work("oak", 1, "");
    let mut follow = lab.command("s1", &["cluster", "logs", "--follow", &id]).stdout(Stdio::piped()).spawn().unwrap();
    let mut out = follow.stdout.take().unwrap();
    let mut first = [0; 6];
    std::io::Read::read_exact(&mut out, &mut first).unwrap();
    assert_eq!(&first, b"first\n");
    assert!(follow.try_wait().unwrap().is_none());
    let workers: serde_json::Value = serde_json::from_str(&lab.run("s1", &["cluster", "workers", "--json"])).unwrap();
    assert_eq!(workers[0]["capacity"]["enforced"], false);
    assert_eq!(workers[0]["capacity"]["cpus"], 1);
    let rest = std::io::read_to_string(out).unwrap();
    assert!(follow.wait().unwrap().success());
    assert_eq!(rest, "next\nlast");
    assert_eq!(lab.run("s1", &["cluster", "logs", &id, "--tail", "2"]), "next\nlast");
    let line: serde_json::Value = serde_json::from_str(&lab.run("s1", &["cluster", "wait", &id, "--json"])).unwrap();
    assert_eq!(line["exit_code"], 0);
    let other = lab.id("bad");
    let out = lab.ask("s1", &["cluster", "submit", "--wait", "--id", &other, "--json", "--cmd", "exit 9"]);
    assert_eq!(out.status.code(), Some(1));
    let failed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(failed["exit_code"], 9);
    // Finish times have one-second resolution. "bad" precedes "live" on a tie.
    let tied = line["finished_at"] == failed["finished_at"];
    assert_eq!(lab.ask("s1", &["cluster", "wait", &id, &other]).status.code(), Some(1));
    assert_eq!(lab.ask("s1", &["cluster", "wait", &id, &other, "--any"]).status.code(), Some(i32::from(tied)));
    let line: serde_json::Value =
        serde_json::from_str(&lab.run("s1", &["cluster", "status", &other, "--json"])).unwrap();
    assert_eq!(line["details"]["script"], "exit 9");
}

#[test]
fn collection_timeout_keeps_the_last_known_job_status() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    let id = lab.run("s1", &["cluster", "submit", "--force", "--cmd", "true"]);
    lab.run("s1", &["cluster", "submit", "--force", "--cmd", "true"]);
    let out = lab
        .command("s1", &["cluster", "collect", &id, "--json", "--timeout", "1s"])
        .current_dir(lab.dir.path())
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(124), "{out:?}");
    let row: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(row["id"], id);
    assert_eq!(row["state"], "queued");
    assert_eq!(row["queue_position"], 1);
    assert_eq!(row["queue_size"], 2);
    assert!(!row["reason"].as_str().unwrap().is_empty());
    assert!(row["error"].is_string());
    assert!(row.get("collected").is_none());
    let out = lab
        .command("s1", &["cluster", "collect", &id, "--timeout", "1s"])
        .current_dir(lab.dir.path())
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(124), "{out:?}");
    assert!(out.stdout.is_empty());
    assert!(String::from_utf8_lossy(&out.stderr).contains("Last known queue position was 1 of 2."), "{out:?}");
    assert!(!lab.path(&id).exists());
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn collecting_respects_the_deadline_and_prints_one_machine_readable_result() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    let folder = lab.path("unpublished");
    let out = lab.ask(
        "s1",
        &[
            "cluster",
            "submit",
            "--force",
            "--collect",
            folder.to_str().unwrap(),
            "--timeout",
            "1s",
            "--cmd",
            "sleep 3; echo ok >output/file",
        ],
    );
    assert_eq!(out.status.code(), Some(124), "{out:?}");
    assert!(!folder.exists());
    let id = std::str::from_utf8(&out.stdout).unwrap().trim();
    let timed = lab.ask("s1", &["cluster", "collect", id, folder.to_str().unwrap(), "--timeout", "0s", "--json"]);
    assert_eq!(timed.status.code(), Some(124));
    assert_eq!(serde_json::from_slice::<serde_json::Value>(&timed.stdout).unwrap()["id"], id);
    assert!(!folder.exists());
    let args = ["cluster", "collect", id, folder.to_str().unwrap(), "--timeout", "20s", "--json"];
    let status: serde_json::Value = serde_json::from_str(&lab.run("s1", &args)).unwrap();
    assert_eq!(status["state"], "succeeded");
    assert_eq!(status["collected"]["destination"], folder.to_str().unwrap());
    assert_eq!(status["collected"]["files"], 1);
    assert_eq!(status["collected"]["bytes"], 3);
    let repeated = lab.ask("s1", &args);
    assert_eq!(repeated.status.code(), Some(1));
    let error: serde_json::Value = serde_json::from_slice(&repeated.stdout).unwrap();
    assert!(error["error"].is_string() && error.get("collected").is_none());
    assert_eq!(fs::read(folder.join("file")).unwrap(), b"ok\n");
    let other = lab.path("failed");
    let out = lab.ask(
        "s1",
        &[
            "cluster",
            "submit",
            "--json",
            "--collect",
            other.to_str().unwrap(),
            "--cmd",
            "echo log >output/a; cp output/a output/b; exit 13",
        ],
    );
    assert_eq!(out.status.code(), Some(1));
    let result: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(result["exit_code"], 13);
    assert_eq!(result["state"], "failed");
    assert_eq!(result["collected"]["destination"], other.to_str().unwrap());
    assert_eq!(result["collected"]["files"], 2);
    assert_eq!(result["collected"]["bytes"], 8);
    let failed = result["id"].as_str().unwrap();
    let missing = lab
        .command("s1", &["cluster", "collect", failed, "--json", "--only", "a", "--only", "missing"])
        .current_dir(lab.dir.path())
        .output()
        .unwrap();
    assert_eq!(missing.status.code(), Some(1), "{missing:?}");
    let report: serde_json::Value = serde_json::from_slice(&missing.stdout).unwrap();
    for field in ["state", "worker", "cause", "exit_code", "results"] {
        assert_eq!(report[field], result[field], "{field}");
    }
    assert!(report["error"].is_string() && report.get("collected").is_none());
    assert!(!lab.path(failed).exists());
    let id = lab.run("s1", &["cluster", "submit", "--wait", "--quiet", "--cmd", "true"]);
    assert_eq!(id.split_whitespace().count(), 1);
    lab.run("s1", &["cluster", "status", &id]);
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn explicit_stop_cancels_and_drain_finishes_without_taking_another_job() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    assert!(lab.submit("s1", "first", 15).status.success());
    lab.started("first");
    assert!(lab.submit("s1", "second", 300).status.success());
    lab.run("oak", &["worker", "stop", "--drain", "--wait"]);
    assert_eq!(lab.status("s1", "second").unwrap().state, "queued");
    assert_eq!(lab.end("s1", "first", 15).state, "succeeded");
    lab.kill("oak");
    assert!(!lab.ask("oak", &["worker", "start", "--tag", "", "--save"]).status.success());
    let mut service = lab.command("oak", &["worker", "service"]).spawn().unwrap();
    assert!(wait_or_kill(&mut service), "automatic start ignored the stop");
    assert!(service.wait().unwrap().success());
    assert_eq!(lab.status("s1", "second").unwrap().state, "queued");
    lab.work("oak", 1, "");
    lab.started("second");
    lab.run("oak", &["worker", "stop", "--wait"]);
    assert_eq!(lab.end("s1", "second", 300).reason, "canceled");
    lab.run("oak", &["worker", "stop"]);
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn unmatched_submissions_fail_unless_forced_and_busy_workers_still_match() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    let id = lab.id("one");
    let submit = ["cluster", "submit", "--exclusive", "--id", &id, "--cmd", "echo one >/witness/starts; sleep 2"];
    let out = lab.ask("s1", &submit);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("--force"));
    assert!(lab.status("s1", "one").is_none());
    let out = lab.ask("s1", &[&submit[..], &["--force"]].concat());
    assert!(out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("No worker online"));
    assert!(!lab.ask("s1", &["cluster", "resubmit", &id, "--cmd", "true"]).status.success());
    lab.work("oak", 2, "");
    lab.started("one");
    let workers = lab.run("s1", &["cluster", "workers"]);
    assert!(workers.contains("exclusive") && workers.contains("1/2"), "{workers}");
    let out = lab.ask("s1", &["cluster", "submit", "--cmd", "true", "--cpus", "4"]);
    assert!(!out.status.success());
    let message = String::from_utf8_lossy(&out.stderr);
    assert!(message.contains("oak") && message.contains("2 CPUs") && message.contains('4'), "{message}");
    let line = lab.run("s1", &["cluster", "submit", "--cmd", "true", "--dry-run", "--json"]);
    let info: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert_eq!(info["matching_workers"][0], "oak");
    assert_eq!(info["available_workers"].as_array().unwrap().len(), 0);
    assert_eq!(info["unavailable_workers"][0]["worker"], "oak");
    assert_eq!(info["unavailable_workers"][0]["reasons"][0], "exclusive");
    assert!(info["mismatches"].as_array().unwrap().is_empty());
    assert_eq!(
        serde_json::from_str::<Vec<serde_json::Value>>(&lab.run("s1", &["cluster", "status", "--all", "--json"]))
            .unwrap()
            .len(),
        1
    );
    lab.run("s1", &["cluster", "submit", "--cmd", "true", "--wait"]);
}

#[test]
fn script_argument_hints_send_the_script_and_keep_values_private() {
    let lab = Lab::new();
    for job in [&["cluster", "submit"][..], &["cluster", "resubmit", "old"]] {
        let hint = |args: &[&str]| {
            let out = lab.command("s1", job).current_dir(lab.dir.path()).args(args).output().unwrap();
            assert_eq!(out.status.code(), Some(2), "{out:?}");
            let message = String::from_utf8(out.stderr).unwrap();
            assert!(out.stdout.is_empty() && !message.contains("private"), "{message}");
            message
        };
        for arg in ["private", "--arg", "--arg=private", "--cpuz"] {
            let message = hint(&["--env", "KEY=private", "./run.py", arg]);
            assert!(message.contains("./build.sh -- --test"), "{message}");
            assert!(!message.contains("-- --arg"), "{message}");
            if arg == "--cpuz" {
                assert!(message.contains("--cpus"), "{message}");
            }
        }
        let command = hint(&["--name", "help", "echo", "private"]);
        assert!(command.contains("--cmd 'COMMAND [ARGS...]'"), "{command}");
        let typo = hint(&["--input", "./run.py", "--cpuz", "2"]);
        assert!(typo.contains("--cpus") && !typo.contains("./build.sh"), "{typo}");
        assert!(hint(&["--image-entrypoint"]).contains("--entrypoint default"));
    }
}

#[test]
fn scripts_and_entrypoints_keep_the_program_and_arguments_separate() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    let script = lab.path("agent's $(exit 2) script.py");
    program::write_program(&script, "#!/usr/bin/python3\nprint('ok')\n");
    let direct = |id: &str| {
        let status = lab.run("s1", &["cluster", "status", id, "--json"]);
        let line: serde_json::Value = serde_json::from_str(&status).unwrap();
        line["details"]["runtime"]["direct"].clone()
    };
    let first = lab.run("s1", &["cluster", "submit", "--force", "--entrypoint", "default", "--", "--flag"]);
    let default = direct(&first);
    assert!(default["program"].is_null());
    assert_eq!(default["args"], serde_json::to_value(["--flag"]).unwrap());
    let next = lab.run(
        "s1",
        &["cluster", "resubmit", &first, "--force", script.to_str().unwrap(), "--", "$HOME", "a b", "--wait"],
    );
    let script = direct(&next);
    assert_eq!(script["program"], "./input/agent's $(exit 2) script.py");
    assert_eq!(script["args"], serde_json::to_value(["$HOME", "a b", "--wait"]).unwrap());
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn direct_tools_receive_literal_arguments_and_only_podly_managed_mounts() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    let id = lab.id("entry");
    let script = lab.path("build.sh");
    program::write_program(&script, "#!/bin/sh\ntest \"$1\" = --test\n");
    let run = |args: &[&str]| {
        lab.command("s1", &["cluster", "submit"]).current_dir(lab.dir.path()).args(args).output().unwrap()
    };
    let out = run(&["--force", "--wait", "./build.sh", "--", "--test"]);
    assert!(out.status.success(), "{out:?}");
    for bad in ["/etc:/secrets", "input:/job", "tmp:/proc", "output:/data:ro"] {
        assert!(!lab.ask("s1", &["cluster", "submit", "--mount", bad, "--cmd", "true"]).status.success());
    }
    let file = lab.path("file");
    fs::write(&file, "contents").unwrap();
    lab.run(
        "s1",
        &[
            "cluster",
            "submit",
            "--force",
            "--id",
            &id,
            "--entrypoint",
            "/bin/sh",
            "--mount",
            "input:/src",
            "--input",
            file.to_str().unwrap(),
            "--mount",
            "output:/out",
            "--mount",
            "tmp:/scratch",
            "--shm-size",
            "96m",
            "--env",
            "LABEL=hello world",
            "--",
            "-c",
            r#"set -eu
        test "$(cat /src/file)" = contents
        test "$(df -k /dev/shm | tail -1 | awk '{print $2}')" = 98304
        echo "$LABEL $1 $2" >/scratch/item
        cp /scratch/item /out/item"#,
            "sh",
            "--privileged",
            "$HOME",
        ],
    );
    let out = lab.collect("s1", "entry", "results");
    assert!(out.status.success(), "{out:?}: {}", lab.run("s1", &["cluster", "logs", "--stderr", &id]));
    assert_eq!(fs::read_to_string(lab.path("results/item")).unwrap(), "hello world --privileged $HOME\n");
    let status = lab.run("s1", &["cluster", "status", &id]);
    assert!(status.contains("Command /bin/sh") && status.contains("--privileged"), "{status}");
    let line: serde_json::Value = serde_json::from_str(&lab.run("s1", &["cluster", "status", &id, "--json"])).unwrap();
    assert!(line["name"].as_str().unwrap().starts_with("/bin/sh"));
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn direct_and_shell_jobs_share_home_defaults_and_overrides() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    for command in [["--cmd", "env"], ["--entrypoint", "/usr/bin/env"]] {
        for home in ["/job", "/custom"] {
            let mut args =
                vec!["cluster", "submit", "--force", "--wait", "--quiet", "--env", "FOO=it's $HOME --privileged"];
            if home == "/custom" {
                args.extend(["--env", "HOME=/custom"]);
            }
            args.extend(command);
            let id = lab.run("s1", &args);
            let env = lab.run("s1", &["cluster", "logs", &id, "--follow"]);
            for expected in
                [format!("HOME={home}"), format!("PODLY_TASK_ID={id}"), "FOO=it's $HOME --privileged".into()]
            {
                assert!(env.lines().any(|line| line == expected), "{command:?} missing {expected}");
            }
        }
    }
    let reserved = lab.ask("s1", &["cluster", "submit", "--env", "PODLY_TASK_ID=fake", "--cmd", "env"]);
    assert!(!reserved.status.success());
    assert!(String::from_utf8_lossy(&reserved.stderr).contains("reserved"));
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn local_export_reports_its_destination_only_on_success() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    let project = lab.path("project");
    fs::create_dir(&project).unwrap();
    // Control the builder's exit status. verification/cluster/images.sh checks real exports.
    program::write_program(&project.join("podman"), "#!/bin/sh\necho COMMIT\ntest \"$1\" = build && test -e ok\n");
    fs::write(project.join("ok"), "").unwrap();
    let build = |dest: &str| {
        lab.command(
            "s1",
            &[
                "tmp",
                "--offline",
                "--cluster",
                "--",
                "env",
                "PATH=.:/usr/local/bin:/usr/bin",
                "podly",
                "cluster",
                "build",
                "--output",
            ],
        )
        .arg(format!("type=local,dest={dest}"))
        .arg(".")
        .current_dir(&project)
        .output()
        .unwrap()
    };
    let out = build("local files");
    assert!(out.status.success() && out.stdout.is_empty(), "{out:?}");
    assert!(String::from_utf8_lossy(&out.stderr).contains("exported to local files"), "{out:?}");
    fs::remove_file(project.join("ok")).unwrap();
    let failed = build("failed");
    let error = String::from_utf8_lossy(&failed.stderr);
    assert!(
        !failed.status.success() && error.contains("image build failed") && !error.contains("exported to failed"),
        "{failed:?}"
    );
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn two_real_sandboxes_only_control_their_own_jobs() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 2, "");
    for name in ["alpha", "beta"] {
        fs::create_dir(lab.path(name)).unwrap();
    }
    let id = lab.id("alpha");
    let sandbox = |project: &str, script: &str| {
        Command::new(env!("CARGO_BIN_EXE_podly"))
            .current_dir(lab.path(project))
            .env("PODLY_STATE_DIR", lab.path("s1"))
            .env("PODLY_CONFIG_DIR", lab.path("config"))
            .args(["tmp", "--cluster", "--offline", "--", "bash", "-euc", script])
            .output()
            .unwrap()
    };
    let first = sandbox(
        "alpha",
        &format!(
            r#"
        test -S /run/podly-cluster/socket
        test ! -e /run/podly-cluster/server.json
        test ! -w /run/podly-cluster/server
        podly info --json | grep -Eq '"cluster_access": *true'
        if podly worker doctor --json 2>why; then exit 1; fi
        grep -q 'podly cluster workers' why
        if podly cluster doctor 2>why; then exit 1; fi
        grep -q 'podly cluster workers' why
        echo private >file
        podly cluster workers --json
        podly cluster submit --force --id {id}@"$(cat /run/podly-cluster/server)" --input file --collect result --cmd 'cat input/file >output/from-agent'
        test "$(cat result/from-agent)" = private
        podly cluster status {id}
        if podly cluster submit --after {id} --after unknown-id --cmd true --force 2>why; then exit 1; fi
        grep -q 'unknown-id' why
    "#
        ),
    );
    assert!(first.status.success(), "{first:?}");
    let other = sandbox(
        "beta",
        &format!(
            r#"
        test "$(podly cluster status --all --json)" = '[]'
        test "$(podly cluster cleanup --older-than 0s --yes --logs --json)" = '[]'
        for command in 'invite' 'remove oak' 'status {id}' 'cancel {id}' 'logs {id}' 'resubmit {id} --cmd true' 'cleanup {id}' 'collect {id}' 'submit --force --cmd true --after {id}'; do
            if podly cluster $command; then echo "allowed $command"; exit 1; fi
        done
        podly cluster submit --force --wait --cmd true
    "#
        ),
    );
    assert!(other.status.success(), "{other:?}");
    assert!(lab.collect("s1", "alpha", "host-result").status.success());
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn host_and_sandbox_builds_share_each_checkout_but_keep_subdirectories_separate() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 2, "");
    let repo = lab.path("repo");
    assert!(Command::new("git").args(["init", "-q"]).arg(&repo).status().unwrap().success());
    for sub in ["one", "two"] {
        fs::create_dir(repo.join(sub)).unwrap();
        fs::write(repo.join(sub).join("file"), "source").unwrap();
    }
    let host = |tree: &str, script: &str| {
        let out = lab
            .command(
                "s1",
                &[
                    "cluster",
                    "submit",
                    "--force",
                    "--worktree",
                    tree,
                    "--incremental",
                    "game",
                    "--time-limit",
                    "60s",
                    "--cmd",
                    script,
                ],
            )
            .current_dir(&repo)
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        String::from_utf8(out.stdout).unwrap().trim().to_owned()
    };
    let root = host(
        ".",
        "echo root >>/witness/starts; while ! test -f /witness/release; do sleep .1; done; touch worktree/root",
    );
    lab.started("root");
    let first = host("one", "test \"$PODLY_INCREMENTAL\" = fresh; touch worktree/one");
    lab.run("s1", &["cluster", "wait", &first, "--timeout", "12s"]);

    // No .podly directory. Changing directory inside the sandbox preserves
    // the project bound to the socket and selects a different worktree.
    let agent = lab.id("agent");
    let script = format!(
        r#"
        podly cluster submit --id {agent}@"$(cat /run/podly-cluster/server)" --worktree . --incremental game \
            --cmd 'test "$PODLY_INCREMENTAL" = reused; test -f worktree/root'
        cd one
        podly cluster submit --worktree . --incremental game --wait --timeout 12s \
            --cmd 'test "$PODLY_INCREMENTAL" = reused; test -f worktree/one'
        cd ../two
        podly cluster submit --worktree . --incremental game --wait --timeout 12s \
            --cmd 'test "$PODLY_INCREMENTAL" = fresh; test ! -e worktree/one; touch worktree/two'
    "#
    );
    let out = Command::new(env!("CARGO_BIN_EXE_podly"))
        .current_dir(&repo)
        .env("PODLY_STATE_DIR", lab.path("s1"))
        .env("PODLY_CONFIG_DIR", lab.path("config"))
        .env_remove("PODLY_CLUSTER_DIR")
        .args(["tmp", "--cluster", "--offline", "--", "bash", "-euc", &script])
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    let status = lab.run("s1", &["cluster", "status", &agent]);
    assert!(status.contains("waiting") && status.contains(&root), "{status}");
    fs::write(lab.path("witness/release"), "").unwrap();
    let second = host("two", "test \"$PODLY_INCREMENTAL\" = reused; test -f worktree/two");
    lab.run("s1", &["cluster", "wait", &root, &agent, &second, "--timeout", "15s"]);
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn private_workspaces_reuse_failed_builds_and_validate_the_saved_sources() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    let repo = lab.path("repo");
    fs::create_dir(&repo).unwrap();
    assert!(Command::new("git").arg("init").arg("-q").arg(&repo).status().unwrap().success());
    fs::write(repo.join(".gitignore"), "generated\n").unwrap();
    let src = repo.join("src");
    let submit = |lab: &Lab, id: &str, name: &str| {
        lab.run(
            "s1",
            &[
                "cluster",
                "submit",
                "--force",
                "--id",
                &lab.id(id),
                "--worktree",
                repo.to_str().unwrap(),
                "--incremental",
                name,
                "--cmd",
                r#"
cd worktree
echo "$PODLY_INCREMENTAL $(cat generated 2>/dev/null || echo empty) $(cat src)" >../output/result
cat src >generated
if grep -q BAD src; then exit 3; fi
if grep -q LINK src; then rm src; ln -s /etc/passwd src; fi
sleep .1"#,
            ],
        );
    };
    let result = |lab: &Lab, id: &str| {
        let out = lab.collect("s1", id, id);
        assert_eq!(out.status.success(), id != "fail", "{out:?}");
        fs::read_to_string(lab.path(id).join("result")).unwrap()
    };
    fs::write(&src, "AAA").unwrap();
    submit(&lab, "a", "game");
    fs::write(&src, "BBB").unwrap();
    fs::File::open(&src).unwrap().set_modified(std::time::SystemTime::UNIX_EPOCH).unwrap();
    submit(&lab, "b", "game");
    submit(&lab, "other", "other");
    lab.work("oak", 3, "");
    assert_eq!(result(&lab, "a"), "fresh empty AAA\n");
    assert_eq!(result(&lab, "b"), "reused AAA BBB\n");
    assert_eq!(result(&lab, "other"), "fresh empty BBB\n");
    lab.kill("oak");
    lab.work("oak", 2, "");
    fs::write(&src, "BAD").unwrap();
    submit(&lab, "fail", "game");
    assert_eq!(result(&lab, "fail"), "reused BBB BAD\n");
    fs::write(&src, "LINK").unwrap();
    submit(&lab, "link", "game");
    assert_eq!(result(&lab, "link"), "reused BAD LINK\n");
    fs::write(&src, "ok").unwrap();
    submit(&lab, "safe", "game");
    assert_eq!(result(&lab, "safe"), "fresh empty ok\n");
    for (id, expected) in [("a", "no_matching_build"), ("link", "reused"), ("safe", "sources_changed")] {
        let status = lab.run("s1", &["cluster", "status", &lab.id(id), "--json"]);
        let row: serde_json::Value = serde_json::from_str(&status).unwrap();
        assert_eq!(row["workspace_reuse"], expected, "{row}");
    }
    let status = lab.run("s1", &["cluster", "status", &lab.id("safe")]);
    assert!(status.contains("fresh (saved sources changed during the previous build)"), "{status}");
    let clean = lab.run(
        "s1",
        &["cluster", "submit", "--worktree", repo.to_str().unwrap(), "--cmd", "test ! -f worktree/generated"],
    );
    lab.run("s1", &["cluster", "wait", &clean]);

    // Removing a stopped worker keeps already delivered files for inspection.
    // A rejoin with the same token must start the next build from scratch.
    lab.kill("oak");
    lab.remove_offline("s1", "oak");
    assert!(lab.collect("s1", "safe", "saved").status.success());
    assert_eq!(fs::read(lab.path("saved/result")).unwrap(), b"fresh empty ok\n");
    let old = lab.id("safe");
    let blocked = lab.ask(
        "s1",
        &[
            "cluster",
            "submit",
            "--force",
            "--after",
            &format!("{old}/result"),
            "--cmd",
            "true",
            "--wait",
            "--timeout",
            "3s",
        ],
    );
    assert_eq!(blocked.status.code(), Some(5), "{blocked:?}");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    submit(&lab, "fresh", "game");
    assert_eq!(result(&lab, "fresh"), "fresh empty ok\n");
    submit(&lab, "again", "game");
    assert_eq!(result(&lab, "again"), "reused ok ok\n");
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_replacement_can_reuse_a_failed_build_without_passing_its_outputs_to_consumers() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    let repo = lab.path("repo");
    assert!(Command::new("git").arg("init").arg("-q").arg(&repo).status().unwrap().success());
    fs::write(repo.join("src"), "first").unwrap();
    let build = ["--force", "--worktree", repo.to_str().unwrap(), "--incremental", "app", "--require-output", "app"];
    let submit = |action: &[&str], command: &str| {
        lab.run("s1", &[&["cluster"][..], action, &build, &["--cmd", command]].concat())
    };
    let bad = submit(&["submit"], "cp worktree/src worktree/built");
    let consumer = lab.run(
        "s1",
        &["cluster", "submit", "--force", "--after", &format!("{bad}/app"), "--cmd", "grep -q fixed input/app"],
    );
    let blocked = lab.ask("s1", &["cluster", "wait", &consumer, "--timeout", "20s"]);
    assert_eq!(blocked.status.code(), Some(5), "{blocked:?}");
    let status: serde_json::Value =
        serde_json::from_str(&lab.run("s1", &["cluster", "status", &bad, "--json"])).unwrap();
    assert_eq!(status["cause"], "missing_output");
    fs::write(repo.join("src"), "fixed").unwrap();
    let next = submit(
        &["resubmit", &bad],
        r#"test "$PODLY_INCREMENTAL" = reused; grep -q first worktree/built; cp worktree/src output/app"#,
    );
    lab.run("s1", &["cluster", "wait", &consumer, "--timeout", "20s"]);
    let status: serde_json::Value =
        serde_json::from_str(&lab.run("s1", &["cluster", "status", &next, "--json"])).unwrap();
    assert_eq!(status["workspace_reuse"], "reused");
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn interrupted_builds_leave_no_reusable_files() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    let repo = lab.path("repo");
    assert!(Command::new("git").arg("init").arg("-q").arg(&repo).status().unwrap().success());
    fs::write(repo.join("src"), "source").unwrap();
    let submit = |name: &str, seconds: &str, command: &str| {
        lab.run(
            "s1",
            &[
                "cluster",
                "submit",
                "--id",
                &lab.id(name),
                "--force",
                "--worktree",
                repo.to_str().unwrap(),
                "--incremental",
                "game",
                "--time-limit",
                seconds,
                "--cmd",
                command,
            ],
        )
    };
    for (name, cause) in [("cancel", "canceled"), ("timeout", "timed_out")] {
        let limit = if cause == "canceled" { "60" } else { "2" };
        let job = submit(name, limit, &format!("touch worktree/partial; echo {name} >>/witness/starts; sleep 30"));
        lab.started(name);
        if cause == "canceled" {
            lab.run("s1", &["cluster", "cancel", &job]);
        }
        assert_eq!(lab.end("s1", name, 0).cause, cause);
        let next =
            submit(&format!("after-{name}"), "10", r#"test "$PODLY_INCREMENTAL" = fresh; test ! -f worktree/partial"#);
        lab.run("s1", &["cluster", "wait", &next, "--timeout", "20s"]);
        let status: serde_json::Value =
            serde_json::from_str(&lab.run("s1", &["cluster", "status", &next, "--json"])).unwrap();
        assert_eq!(status["workspace_reuse"], format!("previous_{cause}"));
    }
    let failed = submit("exit", "10", "exit 127");
    assert_eq!(lab.ask("s1", &["cluster", "wait", &failed]).status.code(), Some(1));
    let next = submit("after-exit", "10", "true");
    let status: serde_json::Value =
        serde_json::from_str(&lab.run("s1", &["cluster", "wait", &next, "--json", "--timeout", "20s"])).unwrap();
    assert_eq!(status["workspace_reuse"], "previous_exit");
    assert_eq!(status["workspace_previous_exit_code"], 127);
    assert!(lab.run("s1", &["cluster", "status", &next]).contains("previous build exited with code 127"));
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn on_the_server_join_runs_a_worker_without_replacing_the_admin() {
    let mut lab = Lab::new();
    lab.start("s1", &["cluster", "init", "--listen", "127.0.0.1:0"], "");
    wait("the server answers", || lab.ask("s1", &["cluster", "status"]).status.success().then_some(()));
    let invite = lab.run("s1", &["cluster", "invite"]);
    let mut worker = lab
        .command(
            "s1",
            &["cluster", "join", "--name", "local-oak", "--no-enforce-resource-limits", "--cpus", "2", "--save"],
        )
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    writeln!(worker.stdin.take().unwrap(), "{invite}").unwrap();
    lab.running.push(("local-oak".into(), worker));
    wait("worker online", || lab.run("s1", &["cluster", "workers"]).contains("online").then_some(()));
    let id = lab.run("s1", &["cluster", "submit", "--cmd", "echo hello"]);
    lab.run("s1", &["cluster", "wait", &id]);
    assert_eq!(lab.run("s1", &["cluster", "logs", &id]), "hello");
    lab.run("s1", &["worker", "stop", "--drain", "--wait"]);
    let config = fs::read_to_string(lab.path("s1/cluster/worker/settings.json")).unwrap();
    let data: serde_json::Value = serde_json::from_str(&config).unwrap();
    assert_eq!(data["cpus"], 2);
    assert_eq!(data["accounting_only"], true);
    lab.run("s1", &["worker", "doctor"]);
    lab.remove_offline("s1", "local-oak");
    let out = lab.ask("s1", &["worker", "doctor", "--json"]);
    assert!(!out.status.success());
    let checks: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout).unwrap();
    assert!(checks.iter().any(|c| c["name"] == "server" && c["ok"] == false));
    lab.run("s1", &["cluster", "invite"]);
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn cleanup_requires_confirmation_and_preserves_logs_by_default() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    let id = lab.run("s1", &["cluster", "submit", "--force", "--cmd", "echo visible; echo data >output/data"]);
    lab.run("s1", &["cluster", "collect", &id, lab.path("first-copy").to_str().unwrap()]);
    let bulk = |options: &[&str]| lab.ask("s1", &[&["cluster", "cleanup", "--older-than", "0s"][..], options].concat());
    assert!(!bulk(&[]).status.success());
    let preview = bulk(&["--dry-run", "--logs", "--json"]);
    assert!(preview.status.success(), "{preview:?}");
    let report: serde_json::Value = serde_json::from_slice(&preview.stdout).unwrap();
    assert_eq!(report[0]["id"], id);
    assert_eq!(report[0]["dry_run"], true);
    assert_eq!(report[0]["logs"], true);
    lab.run("s1", &["cluster", "collect", &id, lab.path("result").to_str().unwrap()]);
    assert_eq!(lab.run("s1", &["cluster", "cleanup", "--older-than", "1d", "--dry-run", "--json"]), "[]");
    let empty = "No files qualify for cleanup.";
    assert_eq!(lab.run("s1", &["cluster", "cleanup", "--older-than", "1d", "--dry-run"]), empty);
    assert_eq!(lab.run("s1", &["cluster", "cleanup", "--older-than", "1d", "--images", "--dry-run"]), empty);
    assert!(!lab.ask("s1", &["cluster", "cleanup", &id, "--images"]).status.success(), "images have no job ID");
    assert_eq!(report[0]["image"], false);
    assert!(bulk(&["--yes"]).status.success());
    assert_eq!(lab.run("s1", &["cluster", "cleanup", "--older-than", "0s", "--dry-run"]), empty);
    let again = bulk(&["--dry-run", "--json"]);
    let report: serde_json::Value = serde_json::from_slice(&again.stdout).unwrap();
    assert_eq!(report[0]["id"], id);
    assert_eq!(report[0]["server"], false);
    let plus_logs = bulk(&["--dry-run", "--json", "--logs"]);
    let report: serde_json::Value = serde_json::from_slice(&plus_logs.stdout).unwrap();
    assert_eq!(report[0]["logs"], true);
    assert_eq!(lab.run("s1", &["cluster", "logs", &id]), "visible");
    assert!(!lab.ask("s1", &["cluster", "collect", &id, lab.path("removed").to_str().unwrap()]).status.success());
    let deleted = lab.ask("s1", &["cluster", "cleanup", "--logs", "no-such-job", &id, "--json"]);
    assert!(!deleted.status.success());
    let report: serde_json::Value = serde_json::from_slice(&deleted.stdout).unwrap();
    assert!(report[0]["error"].is_string());
    for key in ["server", "logs"] {
        assert_eq!(report[0].get(key), Some(&serde_json::Value::Null));
    }
    assert_eq!(report[0]["shared"], false);
    assert_eq!(report[1]["logs"], true);
    let failed = lab.ask("s1", &["cluster", "cleanup", "--clean-shared-output", "no-such-job", "--json"]);
    assert!(!failed.status.success());
    let report: serde_json::Value = serde_json::from_slice(&failed.stdout).unwrap();
    assert_eq!(report[0].get("shared"), Some(&serde_json::Value::Null));
    assert_eq!(report[0]["logs"], false);
    assert!(!lab.ask("s1", &["cluster", "logs", &id]).status.success());
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_local_time_limit_survives_an_unresponsive_server() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    let id = lab.run(
        "s1",
        &[
            "cluster",
            "submit",
            "--force",
            "--time-limit",
            "2s",
            "--cmd",
            "echo started >>/witness/starts; sleep 4; echo late >>/witness/ends",
        ],
    );
    lab.started("started");
    let server = lab.running.iter().find(|(name, _)| name == "s1").unwrap().1.id().to_string();
    let signal = |what: &str| assert!(Command::new("kill").args([what, &server]).status().unwrap().success());
    signal("-STOP");
    sleep(Duration::from_secs(5));
    signal("-CONT");
    let out = lab.ask("s1", &["cluster", "wait", &id, "--timeout", "15s"]);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert!(String::from_utf8_lossy(&out.stdout).contains("time limit"), "{out:?}");
    assert_eq!(lab.seen("ends", "late"), 0);
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_copied_assignment_does_not_reserve_capacity_after_a_worker_moves() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "prepared");
    let id = lab.run("s1", &["cluster", "submit", "--force", "--cmd", "echo once >>/witness/starts"]);
    lab.crashed("oak");
    lab.kill("s1");
    lab.serve("s2", "");
    lab.join("s2", "oak");
    lab.work("oak", 1, "");
    wait("the copied job is lost", || lab.run("s2", &["cluster", "status", "--all"]).contains("lost").then_some(()));
    lab.run("s2", &["cluster", "submit", "--wait", "--timeout", "12", "--cmd", "true"]);
    assert_eq!(lab.seen("starts", "once"), 0);
    lab.run("s2", &["cluster", "resubmit", &id, "--cmd", "echo once >>/witness/starts", "--wait", "--timeout", "12"]);
    assert_eq!(lab.seen("starts", "once"), 1);
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn lost_inputs_do_not_block_cleanup_or_leave_file_consumers_waiting() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    let input = lab.path("previous");
    fs::write(&input, "old bytes").unwrap();
    let id = lab.run(
        "s1",
        &["cluster", "submit", "--force", "--input", input.to_str().unwrap(), "--cmd", "cp input/previous output/file"],
    );
    lab.run("s1", &["cluster", "collect", &id, lab.path("out").to_str().unwrap()]);
    lab.run("oak", &["worker", "stop", "--drain", "--wait"]);
    lab.kill("s1");
    lab.serve("s2", "");
    lab.join("s2", "oak");
    lab.work("oak", 1, "");
    wait("the new server confirms the missing results", || {
        let out = lab.ask("s2", &["cluster", "status", &id, "--json"]);
        let row: serde_json::Value = serde_json::from_slice(&out.stdout).ok()?;
        (row["results"]["delivery"] == "lost").then_some(())
    });
    let out = lab.ask("s2", &["cluster", "submit", "--after", &format!("{id}/file"), "--cmd", "true"]);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert!(out.stdout.is_empty() && String::from_utf8_lossy(&out.stderr).contains(&id), "{out:?}");
    let new =
        lab.run("s2", &["cluster", "submit", "--after", &id, "--cmd", "head -c 1048576 /dev/urandom >output/new"]);
    lab.run("s2", &["cluster", "collect", &new, lab.path("fresh").to_str().unwrap()]);
    let present = || {
        walkdir::WalkDir::new(lab.path("s2/cluster/server/files"))
            .into_iter()
            .flatten()
            .any(|f| f.metadata().is_ok_and(|m| m.len() == 1048576))
    };
    assert!(present());
    lab.run("s2", &["cluster", "cleanup", &new]);
    wait("new result deleted", || (!present()).then_some(()));
}

#[test]
fn retry_advice_is_only_for_a_lost_reply_and_names_the_original_server() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "submitted");
    let input = lab.path("original");
    fs::write(&input, [42; 6144]).unwrap();
    let submit = ["cluster", "submit", "--force", "--cmd", "true", "--input", input.to_str().unwrap()];
    let out = lab.command("s1", &submit).arg("--json").output().unwrap();
    assert!(!out.status.success());
    lab.crashed("s1");
    let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(report["id"].is_null());
    assert!(report["error"].as_str().unwrap().contains("uncertain"));
    let diagnostic = String::from_utf8(out.stderr).unwrap();
    let token = diagnostic.split_once("--id ").unwrap().1.trim();
    assert!(report["error"].as_str().unwrap().contains(token));
    let (id, _) = token.split_once('@').unwrap();
    let retry = [&submit[..], &["--id", token]].concat();
    lab.serve("s2", "");
    let rejected = lab.ask("s2", &retry);
    assert!(!rejected.status.success());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("another server"));
    assert!(!lab.command("s2", &submit).args(["--id", id]).output().unwrap().status.success());
    assert!(!lab.ask("s2", &["cluster", "status", id]).status.success());
    lab.serve("s1", "");
    lab.run("s1", &["cluster", "cancel", id]);
    lab.run("s1", &["cluster", "cleanup", id]);
    wait("the original input is gone", || (lab.stored("s1", "server") == 0).then_some(()));
    assert_eq!(lab.run("s1", &retry), id);
    assert_eq!(lab.stored("s1", "server"), 0);
    let out = lab.ask("s1", &[&submit[..], &["--after", "absent"]].concat());
    let error = String::from_utf8(out.stderr).unwrap();
    assert!(error.contains("unknown upstream") && !error.contains("--id"), "{error}");
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_large_stdin_script_travels_as_a_file_and_does_not_block_the_queue() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    let mut submit = lab
        .command("s1", &["cluster", "submit", "--force", "-"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = submit.stdin.take().unwrap();
    writeln!(stdin, "#{}\ntest -d input\necho large >output/result", "a".repeat(9 << 20)).unwrap();
    drop(stdin);
    let out = submit.wait_with_output().unwrap();
    assert!(out.status.success());
    let id = String::from_utf8(out.stdout).unwrap();
    let next = lab.run("s1", &["cluster", "submit", "--force", "--cmd", "test -d input"]);
    lab.run("s1", &["cluster", "wait", id.trim(), &next, "--timeout", "30s"]);
    lab.run("s1", &["cluster", "collect", id.trim(), lab.path("large").to_str().unwrap()]);
    assert_eq!(fs::read_to_string(lab.path("large/result")).unwrap(), "large\n");
    assert!(lab.run("s1", &["cluster", "status", id.trim(), "--json"]).len() < 4096);
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn stopping_without_a_worker_never_starts_jobs_or_falsely_confirms_a_drain() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    assert!(lab.submit("s1", "alive", 300).status.success());
    lab.started("alive");
    lab.kill("oak");
    let refused = lab.ask("oak", &["worker", "stop", "--drain", "--wait"]);
    assert!(!refused.status.success() && String::from_utf8_lossy(&refused.stderr).contains("resume supervision"));
    assert!(lab.submit("s1", "queued", 1).status.success());
    assert!(!lab.ask("oak", &["worker", "stop", "--wait"]).status.success());
    assert_eq!(lab.seen("starts", "queued"), 0);
    let name = format!("podlyjob-{}", lab.id("alive"));
    assert_eq!(Command::new("podman").args(["container", "exists", &name]).status().unwrap().code(), Some(1));
    lab.work("oak", 1, "");
    assert_eq!(lab.end("s1", "alive", 300).reason, "canceled");
    assert!(succeeded(&lab.end("s1", "queued", 1)));
}

#[test]
fn overview_fetches_every_row_when_long_commands_need_multiple_pages() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    let cmd = format!("#{}", "\"".repeat(65_534));
    for n in 0..20 {
        lab.run("s1", &["cluster", "submit", "--name", &format!("example{n}"), "--force", "--cmd", &cmd]);
    }
    let overview = lab.run("s1", &["cluster", "status", "--json"]);
    assert_eq!(serde_json::from_str::<Vec<serde_json::Value>>(&overview).unwrap().len(), 20);
}

#[test]
fn admin_and_rejoining_workers_use_the_new_listener_address() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    for address in ["127.0.0.2:0", "[::1]:0"] {
        if std::net::TcpListener::bind(address).is_err() {
            continue;
        }
        lab.kill("s1");
        let client = lab.path("s1/cluster/client/server.json");
        fs::remove_file(&client).unwrap();
        lab.start("s1", &["cluster", "init", "--listen", address], "");
        wait("admin configuration", || client.exists().then_some(()));
        assert!(!lab.ask("s1", &["cluster", "remove", "local"]).status.success());
        let invite = lab.run("s1", &["cluster", "invite"]);
        let mut command = lab.command("oak", &["cluster", "join", "--no-start", "--name", "pine"]);
        let mut child = command.stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
        writeln!(child.stdin.take().unwrap(), "{invite}").unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success() && String::from_utf8(output.stdout).unwrap().contains("oak"));
        lab.run("oak", &["cluster", "workers"]);
    }
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn an_unreadable_launcher_lock_does_not_end_a_running_job() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    assert!(lab.submit("s1", "held", 35).status.success());
    lab.started("held");
    lab.kill("oak");
    let folder = lab.path("oak/cluster/worker/jobs").join(lab.id("held"));
    let lock = folder.join("lock");
    let held = folder.join("held");
    fs::rename(&lock, &held).unwrap();
    // Simulate an open error that also works for a privileged test runner.
    std::os::unix::fs::symlink("lock", &lock).unwrap();
    lab.work("oak", 1, "");
    wait("the worker reports the lock error", || {
        lab.log("oak").contains("cannot determine the status of job").then_some(())
    });
    fs::rename(held, lock).unwrap();
    assert!(succeeded(&lab.end("s1", "held", 35)));
}

#[test]
fn a_missing_or_empty_command_cannot_submit_a_job() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    for args in [
        &["--cmd", "--dry-run"][..],
        &["--cmd", ""],
        &["--cmd", " \t\n"],
        &["-"],
        &["--cmd", "true", "--", "arg"],
        &["-", "--", "arg"],
        &["--entrypoint", "./input/tool"],
        &[],
    ] {
        let out = lab.ask("s1", &[&["cluster", "submit", "--force"][..], args].concat());
        assert!(!out.status.success(), "{args:?} {out:?}");
    }
    let conflict = lab.ask("s1", &["cluster", "submit", "--cmd", "true", "--dry-run", "--timeout", "1s"]);
    let message = String::from_utf8_lossy(&conflict.stderr);
    assert_eq!(conflict.status.code(), Some(2));
    assert!(message.contains("--dry-run") && message.contains("cannot be used with '--timeout"), "{message}");
    for (source, hint) in [
        ("worktree", "--worktree"),
        ("shared/data", "--shared-data"),
        ("shared/output", "--shared-data"),
        ("shared-output", "--shared-data"),
    ] {
        for flags in [vec![], vec!["--dry-run"]] {
            let out = lab
                .command("s1", &["cluster", "submit", "--force", "--mount", &format!("{source}:/mnt"), "--cmd", "true"])
                .args(flags)
                .output()
                .unwrap();
            assert!(!out.status.success() && String::from_utf8_lossy(&out.stderr).contains(hint), "{out:?}");
        }
    }
    let preview = lab
        .ask("s1", &["cluster", "submit", "--force", "--dry-run", "--cmd=-tool", "--require-output", "output/bin/app"]);
    let warning = String::from_utf8_lossy(&preview.stderr);
    assert!(
        preview.status.success()
            && warning.contains("checks output/output/bin/app")
            && warning.contains("use --require-output bin/app"),
        "{preview:?}"
    );
    assert!(!warning.contains("Use --force"), "{warning}");
    assert_eq!(lab.run("s1", &["cluster", "status", "--all", "--json"]), "[]");
}

#[test]
fn image_list_and_submission_preview_agree_with_job_details() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    let image = format!("sha256:{}", "a".repeat(64));
    let json = |args: &[&str]| -> serde_json::Value {
        serde_json::from_str(&lab.run("s1", &[args, &["--json"]].concat())).unwrap()
    };
    let list = json(&["cluster", "images"]);
    assert_eq!(list["default"], image);
    assert!(list["images"].as_object().unwrap().is_empty());
    assert!(lab.run("s1", &["cluster", "images"]).contains(&image));

    let id = lab.id("mounts");
    let mounts = ["tmp:/home/dev", "output:/results"];
    let args =
        ["cluster", "submit", "--id", &id, "--force", "--mount", mounts[0], "--mount", mounts[1], "--cmd", "true"];
    let preview = [&args[..], &["--dry-run"]].concat();
    let info = json(&preview);
    assert_eq!(info["image"], image);
    assert_eq!(info.get("image_bytes"), Some(&serde_json::Value::Null));
    assert_eq!(info["dependency_bytes"], 0);
    assert_eq!(info["mounts"], serde_json::to_value(mounts).unwrap());
    let text = lab.run("s1", &preview);
    assert!(json(&["cluster", "status", "--all"]).as_array().unwrap().is_empty());
    assert_eq!(lab.run("s1", &args), id);
    assert_eq!(json(&preview)["image"], image);
    let status = ["cluster", "status", &id];
    let details = &json(&status)["details"];
    assert_eq!(details["image"], info["image"]);
    assert_eq!(details["runtime"]["mounts"], info["mounts"]);
    for output in [text, lab.run("s1", &status)] {
        assert!(output.contains(&image) && mounts.iter().all(|m| output.contains(m)), "{output}");
    }
}

#[test]
fn worktree_skips_tracked_files_behind_an_ignored_link_but_input_follows_the_link() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    let repo = lab.path("repo");
    let conf = repo.join("conf");
    fs::create_dir_all(conf.join("sub")).unwrap();
    fs::write(conf.join("sub/data"), "original").unwrap();
    for args in [["init", "-q"], ["add", "conf/sub/data"]] {
        assert!(Command::new("git").current_dir(&repo).args(args).status().unwrap().success());
    }
    fs::rename(&conf, lab.path("outside")).unwrap();
    fs::write(lab.path("outside/sub/data"), "outside contents").unwrap();
    std::os::unix::fs::symlink("../outside", &conf).unwrap();
    fs::write(repo.join(".gitignore"), "/conf\n").unwrap();

    let submit = ["cluster", "submit", "--force", "--cmd", "true", "--worktree", repo.to_str().unwrap()];
    let store = lab.path("s1/cluster/server/files");
    lab.run("s1", &submit);
    let sent = contents(&store);
    assert!(sent.iter().any(|(_, text)| text.contains("worktree/.gitignore")));
    assert!(!sent.iter().any(|(_, text)| text.contains("worktree/conf") || text == "outside contents"), "{sent:?}");

    let preview = lab.run("s1", &[&submit[..], &["--dry-run", "--json"]].concat());
    let preview: serde_json::Value = serde_json::from_str(&preview).unwrap();
    assert_eq!(preview["bytes"], 6);
    lab.run("s1", &[&submit[..], &["--input", conf.to_str().unwrap()]].concat());
    let sent = contents(&store);
    assert!(sent.iter().any(|(_, text)| text.contains("input/conf/sub/data")));
    assert!(sent.iter().any(|(_, text)| text == "outside contents"));
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn resubmission_applies_only_the_exclusions_given_with_the_new_worktree() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    let repo = lab.path("repo");
    assert!(Command::new("git").args(["init", "-q"]).arg(&repo).status().unwrap().success());
    fs::write(repo.join("bar"), "excluded").unwrap();
    fs::write(repo.join("foo"), "included").unwrap();
    let dir = repo.to_str().unwrap();
    let first = lab.run(
        "s1",
        &["cluster", "submit", "--force", "--cmd", "test -f worktree/bar", "--worktree", dir, "--exclude", "bar"],
    );
    assert_eq!(lab.ask("s1", &["cluster", "wait", &first]).status.code(), Some(1));
    let second = lab.run(
        "s1",
        &["cluster", "resubmit", &first, "--cmd", "test -f worktree/bar", "--worktree", dir, "--exclude", "bar"],
    );
    assert_eq!(lab.ask("s1", &["cluster", "wait", &second]).status.code(), Some(1));
    lab.run("s1", &["cluster", "resubmit", &second, "--cmd", "test -f worktree/bar", "--worktree", dir, "--wait"]);
}

#[test]
fn gpu_mismatches_show_offers_and_requests_without_relaxing_the_match() {
    use podly::cluster::{
        placement::{Capacity, Gpu},
        serve::{Request, Sync, call},
    };
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    let card = Gpu { model: "NVIDIA GeForce RTX 2080 SUPER".into(), memory_mib: 8192 };
    let devices = [(0, card.clone()), (1, card), (2, Gpu { model: "NVIDIA L4".into(), memory_mib: 23034 })];
    for (name, devices) in [("oak", devices.into()), ("elm", Default::default())] {
        lab.join("s1", name);
        let registration = lab.path(&format!("{name}/cluster/client/server.json"));
        let mut worker = serde_json::from_slice(&fs::read(registration).unwrap()).unwrap();
        let capacity = Capacity { cpus: 2, ram_gb: 8, devices, ..Default::default() };
        let sync = Sync { sequence: (1, 0), capacity: Some(capacity), ..Default::default() };
        call(&mut worker, &Request::Sync(sync), &[]).unwrap();
    }
    let args = ["cluster", "submit", "--cmd", "true"];
    let full = "GeForce RTX 2080 SUPER";
    for (flags, required) in [
        (&["--gpus", "1", "--gpu-model", "RTX 2080"][..], r#"matching "RTX 2080""#),
        (&["--gpus", "1", "--gpu-model", full, "--gpu-memory-gb", "9"], "9 GB"),
        (&["--gpus", "3", "--gpu-model", full], "3 GPUs"),
    ] {
        let out = lab.ask("s1", &[&args[..], flags, &["--dry-run", "--json"]].concat());
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        let preview: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert!(preview["matching_workers"].as_array().unwrap().is_empty());
        let reasons = preview["mismatches"].as_array().unwrap();
        for part in ["elm: offers no GPUs", "2 × NVIDIA GeForce RTX 2080 SUPER (8192 MiB)", "NVIDIA L4 (23034 MiB)"] {
            assert!(reasons.iter().any(|r| r.as_str().unwrap().contains(part)), "{reasons:?}");
        }
        assert!(reasons.iter().all(|r| r.as_str().unwrap().contains(required)), "{reasons:?}");
        let rejected = lab.ask("s1", &[&args[..], flags].concat());
        assert_eq!(rejected.status.code(), Some(1));
        let message = String::from_utf8_lossy(&rejected.stderr);
        assert!(message.contains("8192 MiB") && message.contains(required), "{message}");
    }
    let forced = lab.ask("s1", &[&args[..], &["--gpus", "4", "--force", "--dry-run", "--json"]].concat());
    assert!(forced.status.success());
    let preview: serde_json::Value = serde_json::from_slice(&forced.stdout).unwrap();
    assert!(preview["matching_workers"].as_array().unwrap().is_empty());
    assert_eq!(preview["mismatches"].as_array().unwrap().len(), 2);
    assert!(String::from_utf8_lossy(&forced.stderr).contains("may wait indefinitely"));
    let valid = ["--gpus", "2", "--gpu-model", "geforce rtx 2080 super", "--gpu-memory-gb", "8"];
    let preview = lab.run("s1", &[&args[..], &valid, &["--dry-run"]].concat());
    assert!(preview.contains("Available workers: oak") && preview.contains("elm: offers no GPUs"), "{preview}");
    assert_eq!(lab.run("s1", &["cluster", "status", "--all", "--json"]), "[]");
}

#[test]
fn preview_distinguishes_in_use_resources_from_a_worker_that_cannot_match() {
    use podly::cluster::{
        placement::{Capacity, Gpu},
        serve::{Request, Sync, call},
    };
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.run("s1", &["cluster", "submit", "--force", "--gpus", "1", "--cmd", "true"]);
    let mut worker = serde_json::from_slice(&fs::read(lab.path("oak/cluster/client/server.json")).unwrap()).unwrap();
    let capacity = Capacity {
        cpus: 2,
        ram_gb: 8,
        scratch_gb: Some(2),
        devices: [(0, Gpu { model: "L4".into(), memory_mib: 23000 })].into(),
        ..Default::default()
    };
    let sync = Sync { sequence: (1, 0), capacity: Some(capacity), ..Default::default() };
    call(&mut worker, &Request::Sync(sync), &[]).unwrap();

    let args = ["cluster", "submit", "--dry-run", "--cmd", "true"];
    let preview = |extra: &[&str]| -> serde_json::Value {
        serde_json::from_str(&lab.run("s1", &[&args[..], extra, &["--json"]].concat())).unwrap()
    };
    let free = preview(&[]);
    assert_eq!(free["available_workers"][0], "oak");
    assert!(free["unavailable_workers"].as_array().unwrap().is_empty());
    for (flags, reason) in [
        (&["--exclusive"][..], "needs_idle"),
        (&["--cpus", "2"], "cpus"),
        (&["--ram-gb", "8"], "ram"),
        (&["--scratch-gb", "2"], "scratch"),
        (&["--gpus", "1"], "gpus"),
    ] {
        let busy = preview(flags);
        assert_eq!(busy["matching_workers"][0], "oak");
        assert!(busy["available_workers"].as_array().unwrap().is_empty());
        assert!(busy["mismatches"].as_array().unwrap().is_empty());
        assert_eq!(busy["unavailable_workers"][0]["reasons"][0], reason, "{busy}");
    }
    let text = lab.run("s1", &[&args[..], &["--exclusive"]].concat());
    assert!(text.contains("--exclusive needs an idle worker"), "{text}");
    let too_big = preview(&["--cpus", "3", "--force"]);
    assert!(too_big["unavailable_workers"].as_array().unwrap().is_empty());
    assert_eq!(too_big["mismatches"].as_array().unwrap().len(), 1);
}

#[test]
#[ignore = "waits for the scheduler's 30-second grace period"]
fn a_reserved_worker_advertises_and_grants_the_same_spare_capacity() {
    use podly::cluster::{
        placement::{Capacity, GRACE, Gpu},
        serve::{Request, Sync, call},
    };
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    let gpu = ["cluster", "submit", "--force", "--gpus", "1", "--cmd", "true"];
    lab.run("s1", &gpu);
    let protected = lab.run("s1", &gpu);
    let mut worker = serde_json::from_slice(&fs::read(lab.path("oak/cluster/client/server.json")).unwrap()).unwrap();
    let mut report = |number| {
        let capacity = Capacity {
            cpus: 4,
            ram_gb: 16,
            devices: [(0, Gpu { model: "L4".into(), memory_mib: 23000 })].into(),
            ..Default::default()
        };
        let sync = Sync { sequence: (1, number), capacity: Some(capacity), ..Default::default() };
        call(&mut worker, &Request::Sync(sync), &[]).unwrap();
    };
    report(1);
    sleep(GRACE);
    report(2);
    let json = |args: &[&str]| -> serde_json::Value {
        serde_json::from_str(&lab.run("s1", &[args, &["--json"]].concat())).unwrap()
    };
    let workers = json(&["cluster", "workers"]);
    assert_eq!(workers[0]["reserved_for"], protected);
    assert_eq!(workers[0]["free"]["resources"]["cpus"], 2);
    let preview = |cpus| json(&["cluster", "submit", "--dry-run", "--cpus", cpus, "--cmd", "true"]);
    assert_eq!(preview("3")["unavailable_workers"][0]["reserved_for"], protected);
    assert_eq!(preview("2")["available_workers"][0], "oak");
    let build = lab.run("s1", &["cluster", "submit", "--cpus", "2", "--cmd", "true"]);
    report(3);
    assert_eq!(json(&["cluster", "status", &build])["state"], "starting");
    assert_eq!(json(&["cluster", "status", &protected])["state"], "queued");
    assert!(preview("1")["available_workers"].as_array().unwrap().is_empty());
}

#[test]
fn job_status_and_wait_timeout_show_only_the_current_download() {
    use podly::cluster::{
        placement::Capacity,
        serve::{Request, Sync, call},
    };

    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    let id = lab.run("s1", &["cluster", "submit", "--force", "--cmd", "true"]);
    // Use a registered worker's reports so the download stays put throughout the wait.
    let mut worker = serde_json::from_slice(&fs::read(lab.path("oak/cluster/client/server.json")).unwrap()).unwrap();
    let mut report = |number, image, received, rate| {
        let mut sync = Sync {
            sequence: (1, number),
            capacity: Some(Capacity { cpus: 2, ram_gb: 8, ..Default::default() }),
            ..Default::default()
        };
        sync.stats.incoming.resize_with(2, Default::default);
        for (m, job) in sync.stats.incoming.iter_mut().zip(["another", &id]) {
            m.job = job.into();
            m.image = image;
            m.bytes = 8_000_000;
            m.received = if job == "another" { 10 } else { received };
            m.bytes_per_sec = rate;
        }
        call(&mut worker, &Request::Sync(sync), &[]).unwrap();
    };
    report(1, true, 2_000_000, Some(3_000_000));
    let status = ["cluster", "status", &id];
    let text = lab.run("s1", &status);
    assert!(text.contains("Receiving image 2.0 MB / 8.0 MB") && text.contains("3.0 MB/s   ~2s left"), "{text}");
    let json =
        || -> serde_json::Value { serde_json::from_str(&lab.run("s1", &[&status[..], &["--json"]].concat())).unwrap() };
    let info = json();
    assert_eq!(info["state"], "starting");
    assert_eq!(info["incoming"]["image"], true);
    assert_eq!(info["incoming"]["received"], 2_000_000);
    assert_eq!(info["incoming"]["bytes_per_sec"], 3_000_000);
    assert!(info.get("stats").is_none());

    report(2, false, 100, None);
    let text = lab.run("s1", &status);
    assert!(text.contains("Receiving inputs") && !text.contains("left"), "{text}");
    let out = lab.ask("s1", &["cluster", "wait", &id, "--timeout", "1s", "--json"]);
    assert_eq!(out.status.code(), Some(124));
    let line: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(line["incoming"], json()["incoming"]);
    assert_eq!(line["incoming"]["received"], 100);
    report(3, false, 8_000_000, None);
    assert!(json().get("incoming").is_none());
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn job_status_counts_input_paths_once_and_downloads_only_missing_content() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    let (a, b) = (lab.path("foo"), lab.path("bar"));
    fs::write(&a, "abcdef").unwrap();
    fs::copy(&a, &b).unwrap();
    for (run, downloaded) in [("first", 6), ("again", 0)] {
        let id = lab.run(
            "s1",
            &[
                "cluster",
                "submit",
                "--force",
                "--input",
                a.to_str().unwrap(),
                "--input",
                b.to_str().unwrap(),
                "--cmd",
                "true",
            ],
        );
        lab.run("s1", &["cluster", "collect", &id, lab.path(run).to_str().unwrap()]);
        let line: serde_json::Value =
            serde_json::from_str(&lab.run("s1", &["cluster", "status", &id, "--json"])).unwrap();
        let inputs = &line["stats"]["inputs"];
        assert_eq!(inputs["bytes"], 12);
        assert_eq!(inputs["unique_bytes"], 6);
        assert_eq!(inputs["downloaded_bytes"], downloaded);
        assert_eq!(inputs["cached_bytes"], 6 - downloaded);
        let text = lab.run("s1", &["cluster", "status", &id]);
        assert!(text.contains("Inputs 12 bytes total, 6 bytes unique") && text.contains("Delivery "), "{text}");
    }
}

#[test]
fn wait_keeps_each_status_and_bounds_a_stalled_server_reply() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    let id = lab.run("s1", &["cluster", "submit", "--force", "--worker", "spruce", "--cmd", "true"]);
    assert!(lab.run("s1", &["cluster", "status", &id]).contains("requested worker spruce"));
    for args in [&["--json"][..], &[]] {
        let out = lab.command("s1", &["cluster", "status", "missing"]).args(args).output().unwrap();
        assert_eq!(out.status.code(), Some(3), "{out:?}");
    }
    let out = lab.ask("s1", &["cluster", "wait", &id, "missing", "--json"]);
    assert_eq!(out.status.code(), Some(3));
    let rows: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(rows[0]["state"], "queued");
    assert_eq!(rows[1]["id"], "missing");
    assert!(rows[1]["error"].is_string());
    let pid = lab.running[0].1.id().to_string();
    assert!(Command::new("kill").args(["-STOP", &pid]).status().unwrap().success());
    let before = Instant::now();
    let out = lab.ask("s1", &["cluster", "wait", &id, "missing", "--json", "--timeout", "1s"]);
    assert!(Command::new("kill").args(["-CONT", &pid]).status().unwrap().success());
    assert_eq!(out.status.code(), Some(124), "{out:?}");
    assert!(before.elapsed() < Duration::from_secs(3));
    let rows: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(rows[0]["id"], id);
    assert_eq!(rows[1]["id"], "missing");
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn wait_any_selects_the_earliest_end_and_never_treats_file_names_as_cancellation() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    let a = lab.id("aaa");
    let z = lab.id("zzz");
    let failed = lab.ask(
        "s1",
        &["cluster", "submit", "--force", "--id", &a, "--require-output", "canceled", "--wait", "--cmd", "true"],
    );
    assert_eq!(failed.status.code(), Some(1), "{failed:?}");
    lab.run("s1", &["cluster", "submit", "--id", &z, "--wait", "--cmd", "true"]);
    let one = lab.run("s1", &["cluster", "wait", &z, "--any", "--json"]);
    let rows: Vec<serde_json::Value> = serde_json::from_str(&one).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["selected"], true);
    let one = lab.run("s1", &["cluster", "wait", &z, "--json"]);
    assert_eq!(serde_json::from_str::<serde_json::Value>(&one).unwrap()["id"], z);
    for ids in [[&a, &z], [&z, &a]] {
        let out = lab.ask("s1", &["cluster", "wait", ids[0], ids[1], "--any", "--json"]);
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        let rows: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(rows.len(), 2);
        for row in rows {
            assert_eq!(row["selected"], row["id"] == a);
        }
    }
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_returning_build_blocks_new_grants_even_after_another_worker_finished_a_build() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 2, "");
    let repo = lab.path("repo");
    assert!(Command::new("git").args(["init", "-q"]).arg(&repo).status().unwrap().success());
    fs::write(repo.join("file"), "source").unwrap();
    let build = |lab: &Lab, id: &str, worker: &str, cmd: &str| {
        lab.run(
            "s1",
            &[
                "cluster",
                "submit",
                "--force",
                "--worktree",
                repo.to_str().unwrap(),
                "--incremental",
                "game",
                "--worker",
                worker,
                "--id",
                &lab.id(id),
                "--time-limit",
                "60s",
                "--cmd",
                cmd,
            ],
        )
    };
    let a = build(
        &lab,
        "a",
        "oak",
        "echo a >>/witness/starts; while ! test -f /witness/release; do sleep .1; done; touch /witness/done",
    );
    lab.started("a");
    lab.kill("oak");
    lab.remove_offline("s1", "oak");
    lab.join("s1", "elm");
    lab.work("elm", 1, "");
    let b = build(&lab, "b", "elm", "true");
    lab.run("s1", &["cluster", "wait", &b, "--timeout", "12s"]);

    lab.join("s1", "oak");
    lab.work("oak", 2, "");
    wait("oak resumes a", || lab.status("s1", "a").filter(|s| s.state == "running"));
    let c = build(&lab, "c", "oak", "echo c >>/witness/starts; test -f /witness/done");
    lab.run("s1", &["cluster", "submit", "--worker", "oak", "--wait", "--timeout", "12s", "--cmd", "true"]);
    let status = lab.run("s1", &["cluster", "status", &c]);
    assert!(status.contains("waiting") && status.contains(&a), "{status}");
    assert_eq!(lab.seen("starts", "c"), 0);
    fs::write(lab.path("witness/release"), "").unwrap();
    lab.run("s1", &["cluster", "wait", &a, &c, "--timeout", "12s"]);
    assert_eq!(lab.seen("starts", "c"), 1);
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_surviving_build_keeps_its_workspace_and_identity_after_a_server_change_and_rename() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 2, "");
    let repo = lab.path("repo");
    assert!(Command::new("git").args(["init", "-q"]).arg(&repo).status().unwrap().success());
    fs::write(repo.join("file"), "source").unwrap();
    let args = ["cluster", "submit", "--force", "--worktree", repo.to_str().unwrap(), "--incremental", "game"];
    let first = lab.id("first");
    lab.run("s1", &[&args[..],&["--id",&first,"--time-limit","60s","--cmd",
        "echo first >>/witness/starts; while ! test -f /witness/release; do sleep 0.1; done; echo ok >output/game"]].concat());
    lab.started("first");
    lab.kill("oak");
    lab.kill("s1");
    lab.serve("s2", "");
    lab.join("s2", "oak");
    lab.work("oak", 2, "");
    wait("the new server sees the survivor", || lab.status("s2", "first").filter(|j| j.state == "running"));
    lab.kill("oak");
    lab.kill("s2");
    lab.serve("s2", "");
    assert_eq!(lab.status("s2", "first").unwrap().state, "running");
    lab.remove_offline("s2", "oak");
    lab.join_as("s2", "elm", "oak");
    lab.work("elm", 2, "");
    assert_eq!(lab.status("s2", "first").unwrap().state, "lost");
    lab.join_as("s2", "oak", "pine");
    lab.work("oak", 2, "");
    wait("the server recognizes the worker", || lab.status("s2", "first").filter(|j| j.state == "running"));
    let second = lab.run("s2", &[&args[..], &["--cmd", "test -f /witness/release"]].concat());
    lab.run("s2", &["cluster", "submit", "--wait", "--timeout", "8s", "--cmd", "true"]);
    let status = lab.run("s2", &["cluster", "status", &second]);
    assert!(status.contains("waiting") && status.contains(&first), "{status}");
    fs::write(lab.path("witness/release"), "").unwrap();
    lab.run("s2", &["cluster", "wait", &first, &second, "--timeout", "12s"]);
    assert!(lab.collect("s2", "first", "got").status.success());
    assert_eq!(fs::read(lab.path("got/game")).unwrap(), b"ok\n");
    assert_eq!(lab.seen("starts", "first"), 1);
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_worker_announces_readiness_only_after_the_server_accepts_capacity() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.kill("s1");
    lab.work("oak", 1, "");
    wait("the worker notices the outage", || lab.log("oak").contains("Running jobs continue").then_some(()));
    assert!(!lab.log("oak").contains("ready for jobs"));
    lab.serve("s1", "");
    wait("the server accepts capacity", || lab.log("oak").contains("ready for jobs").then_some(()));
    assert!(lab.run("s1", &["cluster", "workers"]).contains("online"));
    let out = lab.ask("oak", &["worker", "stop", "--drain", "--wait"]);
    assert!(out.status.success() && String::from_utf8_lossy(&out.stderr).contains("server confirmation"));
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn stop_reconciles_an_assignment_that_never_reached_the_journal() {
    for offline in [false, true] {
        let mut lab = Lab::new();
        lab.serve("s1", "granted");
        lab.join("s1", "oak");
        lab.work("oak", 1, "");
        assert!(lab.submit("s1", "unseen", 1).status.success());
        lab.crashed("s1");
        lab.kill("oak");
        if !offline {
            lab.serve("s1", "");
            let out = lab.ask("oak", &["worker", "stop", "--drain", "--wait"]);
            assert!(!out.status.success(), "{out:?}");
            assert_eq!(lab.status("s1", "unseen").unwrap().state, "starting");
        }
        let mut stop = lab.command("oak", &["worker", "stop", "--wait"]).stderr(Stdio::piped()).spawn().unwrap();
        assert!(wait_or_kill(&mut stop), "stop made no progress");
        let out = stop.wait_with_output().unwrap();
        assert_eq!(out.status.success(), !offline, "{out:?}");
        assert_eq!(lab.seen("starts", "unseen"), 0);
        if offline {
            assert!(String::from_utf8_lossy(&out.stderr).contains("confirm"));
            lab.serve("s1", "");
        } else {
            assert_eq!(lab.end("s1", "unseen", 1).state, "not started");
            lab.run("oak", &["worker", "service"]);
        }
        assert!(lab.submit("s1", "later", 1).status.success());
        lab.work("oak", 1, "");
        assert!(succeeded(&lab.end("s1", "later", 1)));
        assert_eq!(lab.end("s1", "unseen", 1).reason, "canceled");
        assert_eq!(lab.seen("starts", "unseen"), 0);
    }
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn stop_reconciles_a_worker_with_a_shared_volume() {
    let mut lab = Lab::new();
    lab.shared();
    lab.work("oak", 1, "");
    wait("worker offers capacity", || lab.log("oak").contains("ready for jobs").then_some(()));
    lab.kill("oak");
    lab.run("oak", &["worker", "stop", "--drain", "--wait"]);
    lab.run("oak", &["worker", "service"]);
    assert_eq!(lab.log("oak").matches("ready for jobs").count(), 1);
}

#[test]
fn preview_and_submission_reject_a_replacement_from_another_project() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    for name in ["alpha", "beta"] {
        fs::create_dir(lab.path(name)).unwrap();
    }
    let sent = lab
        .command("s1", &["cluster", "submit", "--force", "--cmd", "true"])
        .current_dir(lab.path("alpha"))
        .output()
        .unwrap();
    assert!(sent.status.success());
    let id = std::str::from_utf8(&sent.stdout).unwrap().trim();
    for extra in [vec!["--dry-run"], vec![]] {
        let out = lab
            .command("s1", &["cluster", "resubmit", id, "--force", "--cmd", "true"])
            .args(extra)
            .current_dir(lab.path("beta"))
            .output()
            .unwrap();
        assert!(!out.status.success() && String::from_utf8_lossy(&out.stderr).contains("same project"), "{out:?}");
    }
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_surviving_job_uses_its_original_shared_volume_for_the_final_check() {
    let mut lab = Lab::new();
    lab.shared();
    lab.run("s1", &["cluster", "config", "set", "shared-output-gb", "1"]);
    lab.work("oak", 1, "");
    let script = "echo old >>/witness/starts; while [ ! -e /witness/release ]; do sleep .1; done; truncate -s 1100000000 /shared-output/large";
    lab.run("s1", &["cluster", "submit", "--force", "--id", &lab.id("old"), "--cmd", script]);
    lab.started("old");
    lab.kill("oak");
    lab.kill("s1");
    lab.serve("s2", "");
    lab.join("s2", "oak");
    lab.work("oak", 1, "");
    fs::write(lab.path("witness/release"), "").unwrap();
    wait("the surviving job ends", || {
        lab.status("s2", "old").filter(|s| s.state == "failed" || s.state == "succeeded")
    });
    assert_eq!(lab.status("s2", "old").unwrap().reason, "job exceeded the shared output limit");
}

#[test]
fn cleanup_never_reports_a_confirmed_skip_after_losing_the_reply() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "cleaned");
    let folder = lab.path("s1/cluster/server/files");
    let shared = lab.path("common");
    fs::write(&shared, "shared bytes").unwrap();
    let submit = ["cluster", "submit", "--force", "--input", shared.to_str().unwrap(), "--cmd", "true"];
    let kept = lab.run("s1", &submit);
    let live = contents(&folder);
    assert!(live.iter().any(|(_, text)| text == "shared bytes"));

    let file = lab.path("input");
    fs::write(&file, vec![42; 4 << 20]).unwrap();
    let id = lab.run("s1", &[&submit[..], &["--input", file.to_str().unwrap()]].concat());
    let extra: Vec<_> =
        contents(&folder).into_iter().filter(|item| !live.contains(item)).map(|(name, _)| folder.join(name)).collect();
    assert_eq!(extra.len(), 2, "the new manifest and one unshared file");
    lab.run("s1", &["cluster", "cancel", &id]);
    let args = ["cluster", "cleanup", &id, "--logs", "--json"];
    let preview = [&args[..], &["--dry-run"]].concat();
    let check = |lab: &Lab, present: bool| {
        let report: serde_json::Value = serde_json::from_str(&lab.run("s1", &preview)).unwrap();
        assert_eq!(report[0]["server"], present);
        assert_eq!(report[0]["logs"], present);
    };
    check(&lab, true);
    let out = lab.ask("s1", &args);
    lab.crashed("s1");
    assert!(!out.status.success());
    let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report[0]["id"], id);
    assert_eq!(report[0].get("server"), Some(&serde_json::Value::Null));
    assert_eq!(report[0].get("logs"), Some(&serde_json::Value::Null));
    assert_eq!(report[0]["shared"], false);
    assert!(report[0]["error"].as_str().unwrap().contains("no reply"));
    assert!(extra.iter().all(|file| file.exists()));
    // Crash a second time after the first unlink. Recovery cannot depend
    // on finding the old manifest, which might already be gone.
    lab.start("s1", &["cluster", "init", "--listen", "127.0.0.1:0"], "erasing");
    lab.crashed("s1");
    assert_eq!(extra.iter().filter(|path| path.exists()).count(), 1);
    lab.serve("s1", "");
    check(&lab, false);
    lab.run("s1", &args);
    wait("the unshared bytes disappear", || extra.iter().all(|path| !path.exists()).then_some(()));
    assert_eq!(contents(&folder), live);
    assert!(lab.run("s1", &["cluster", "status", &kept]).contains("queued"));
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn interrupted_log_cleanup_never_exposes_a_partial_pair_of_streams() {
    let mut lab = Lab::new();
    lab.serve("s1", "erased_log");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    let submit = |script: &str| {
        let id = lab.run("s1", &["cluster", "submit", "--force", "--cmd", script]);
        lab.run("s1", &["cluster", "collect", &id, lab.path(&id).to_str().unwrap()]);
        id
    };
    let kept = submit("echo kept");
    lab.run("s1", &["cluster", "cleanup", &kept]);
    let id = submit("echo out; echo err >&2");
    assert_eq!(lab.run("s1", &["cluster", "logs", &id]), "out");
    assert_eq!(lab.run("s1", &["cluster", "logs", &id, "--stderr"]), "err");
    let args = ["cluster", "cleanup", &id, "--logs", "--json"];
    assert!(!lab.ask("s1", &args).status.success());
    lab.crashed("s1");
    let logs = lab.path("s1/cluster/server/outputs");
    let stdout = logs.join(format!("{id}.stdout"));
    let stderr = logs.join(format!("{id}.stderr"));
    assert!(!stdout.exists());
    assert_eq!(fs::read(&stderr).unwrap(), b"err\n");
    lab.serve("s1", "");
    for flags in [&["--follow"][..], &["--stderr"]] {
        let out = lab.ask("s1", &[&["cluster", "logs", &id][..], flags].concat());
        assert!(!out.status.success() && out.stdout.is_empty(), "{out:?}");
        assert!(String::from_utf8_lossy(&out.stderr).contains("deleted"), "{out:?}");
    }
    wait("both log files disappear", || (!stdout.exists() && !stderr.exists()).then_some(()));
    assert_eq!(lab.run("s1", &["cluster", "logs", &kept]), "kept");
    let retry: serde_json::Value = serde_json::from_str(&lab.run("s1", &args)).unwrap();
    assert_eq!(retry[0]["logs"], false);
    assert_eq!(retry[0]["server"], false);
}

#[test]
fn closing_the_cleanup_pipe_cannot_interrupt_the_batch() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    let ids: Vec<_> = (0..8).map(|_| lab.run("s1", &["cluster", "submit", "--force", "--cmd", "true"])).collect();
    let mut cancel = lab.command("s1", &["cluster", "cancel"]);
    assert!(cancel.args(&ids).output().unwrap().status.success());
    for extra in [&["--dry-run"][..], &[]] {
        let mut child = lab
            .command("s1", &["cluster", "cleanup", "--logs"])
            .args(extra)
            .args(&ids)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        drop(child.stdout.take());
        let out = child.wait_with_output().unwrap();
        assert_ne!(out.status.code(), Some(101), "{out:?}");
        let preview =
            lab.command("s1", &["cluster", "cleanup", "--dry-run", "--logs", "--json"]).args(&ids).output().unwrap();
        let records: Vec<serde_json::Value> = serde_json::from_slice(&preview.stdout).unwrap();
        assert_eq!(records.len(), ids.len());
        assert!(records.iter().all(|r| r["logs"] == !extra.is_empty() && r["error"].is_null()));
    }
}

#[test]
fn json_lookup_errors_keep_the_command_shape_before_contacting_the_server() {
    let lab = Lab::new();
    for sandbox in [false, true] {
        let run = |args: &[&str]| {
            let mut cmd = lab.command("s1", &["cluster"]);
            if sandbox {
                cmd.env("PODLY_CLUSTER_DIR", lab.path("missing"));
            }
            cmd.args(args).output().unwrap()
        };
        for command in ["collect", "status", "wait"] {
            let out = run(&[command, "--json", "example"]);
            assert_eq!(out.status.code(), Some(if command == "wait" { 3 } else { 1 }), "{out:?}");
            let line: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
            assert_eq!(line["id"], "example");
            assert_eq!(line["state"], "error");
            assert!(String::from_utf8_lossy(&out.stderr).contains(line["error"].as_str().unwrap()));
        }
        let plain = run(&["wait", "example"]);
        assert_eq!(plain.status.code(), Some(3), "{plain:?}");
        assert!(plain.stdout.is_empty() && !plain.stderr.is_empty());
        let any = run(&["wait", "--any", "example", "--json"]);
        assert_eq!(any.status.code(), Some(3), "{any:?}");
        let rows: Vec<serde_json::Value> = serde_json::from_slice(&any.stdout).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["id"], "example");
        assert_eq!(rows[0]["state"], "error");
        assert!(String::from_utf8_lossy(&any.stderr).contains(rows[0]["error"].as_str().unwrap()));
        for command in ["wait", "cancel", "cleanup"] {
            let out = run(&[command, "--json", "z", "a"]);
            assert_eq!(out.status.code(), Some(if command == "wait" { 3 } else { 1 }), "{out:?}");
            let rows: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout).unwrap();
            assert_eq!(rows.len(), 2);
            for (row, id) in rows.iter().zip(["z", "a"]) {
                assert_eq!(row["id"], id);
                assert!(String::from_utf8_lossy(&out.stderr).contains(row["error"].as_str().unwrap()));
                if command == "cleanup" {
                    for field in ["server", "shared", "logs", "dry_run"] {
                        assert_eq!(row[field], false);
                    }
                }
            }
        }
    }
}

#[test]
fn rejected_json_submissions_report_the_reason_on_both_streams_without_creating_a_job() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    let rejected = |out: Output, reason: &str| {
        assert!(!out.status.success(), "{out:?}");
        let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(report.get("id"), Some(&serde_json::Value::Null));
        let message = report["error"].as_str().unwrap();
        assert!(message.contains(reason), "{message}");
        assert!(String::from_utf8_lossy(&out.stderr).contains(message));
    };
    let submit = ["cluster", "submit", "--json", "--cmd", "true"];
    rejected(lab.ask("s1", &submit), "cannot read the local cluster registration");
    lab.serve("s1", "");
    rejected(lab.ask("s1", &submit), "--force");
    rejected(lab.ask("s1", &["cluster", "resubmit", "unknown", "--json", "--cmd", "true"]), "unknown");
    rejected(lab.command("s1", &submit).args(["--force", "--after", "absent"]).output().unwrap(), "unknown upstream");
    let file = lab.path("file");
    fs::write(&file, "x").unwrap();
    rejected(
        lab.command("s1", &submit).args(["--force", "--collect"]).arg(file.join("result")).output().unwrap(),
        "cannot create",
    );
    assert_eq!(lab.run("s1", &["cluster", "status", "--json"]), "[]");
}

#[test]
#[ignore = "requires rootless Podman and exercises the real 60-second no-worker timer"]
fn an_unmatched_producer_also_bounds_the_wait_for_its_consumers() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 2, "");
    let script = "echo long >>/witness/starts; while [ ! -f /witness/go ]; do sleep .2; done";
    let long = lab.run("s1", &["cluster", "submit", "--force", "--ram-gb", "1", "--cmd", script]);
    lab.started("long");
    let middle =
        lab.run("s1", &["cluster", "submit", "--force", "--worker", "pine", "--after", &long, "--cmd", "true"]);
    let first = lab.run("s1", &["cluster", "submit", "--force", "--tag", "unavailable", "--cmd", "true"]);
    let after = |a: &str, b: &str| lab.run("s1", &["cluster", "submit", "--cmd", "true", "--after", a, "--after", b]);
    let second = lab.run("s1", &["cluster", "submit", "--cmd", "true", "--after", &first]);
    let third = lab.run("s1", &["cluster", "submit", "--cmd", "true", "--after", &second]);
    let other = lab.run("s1", &["cluster", "submit", "--cmd", "true", "--after", &first]);
    let diamond = after(&second, &other);
    let script = "echo short >>/witness/starts; sleep 12";
    let short = lab.run("s1", &["cluster", "submit", "--ram-gb", "1", "--cmd", script]);
    lab.started("short");
    // One sibling finishes before the deadline and one keeps running. Neither
    // can help a consumer that also requires the unavailable producer.
    let consumers =
        [third, diamond, after(&long, &first), after(&first, &long), after(&short, &first), after(&first, &short)];
    let any = lab
        .command("s1", &["cluster", "wait", "--any", &first, &long, "--timeout", "80s", "--json"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let began = Instant::now();
    let out = lab
        .command("s1", &["cluster", "wait", &middle, &first, "--timeout", "67s", "--json"])
        .args(&consumers)
        .output()
        .unwrap();
    let elapsed = began.elapsed();
    fs::write(lab.path("witness/go"), "").unwrap();
    let winner = any.wait_with_output().unwrap();
    assert_eq!(out.status.code(), Some(4), "{out:?}");
    assert!(elapsed >= Duration::from_secs(60));
    let lines: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(lines.len(), consumers.len() + 2);
    assert!(lines[0]["reason"].as_str().unwrap().contains("requested worker pine"));
    for line in &lines[2..] {
        let reason = line["reason"].as_str().unwrap();
        assert!(reason.contains(&first) && reason.contains("no online worker"), "{line}");
    }
    // The same running job, when explicitly requested, can still win --any.
    assert!(winner.status.success(), "{winner:?}");
    let lines: Vec<serde_json::Value> = serde_json::from_slice(&winner.stdout).unwrap();
    assert_eq!(lines[1]["selected"], true);
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_replacement_cancels_an_assignment_missing_from_a_recovered_queue() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "elm");
    lab.join("s1", "oak");
    let old = lab.id("old");
    lab.run(
        "s1",
        &[
            "cluster",
            "submit",
            "--id",
            &old,
            "--force",
            "--worker",
            "oak",
            "--cmd",
            "echo old >>/witness/starts; sleep 60",
        ],
    );
    // Elm copies the queue and goes offline before Oak gets the assignment.
    lab.work("elm", 1, "");
    wait("Elm copies the queue", || lab.log("elm").contains("ready for jobs").then_some(()));
    lab.kill("elm");
    lab.work("oak", 1, "");
    lab.started("old");
    lab.kill("oak");
    lab.kill("s1");
    lab.serve("s2", "");
    lab.join("s2", "elm");
    lab.work("elm", 1, "");
    wait("the new server sees only the queue entry", || lab.status("s2", "old").filter(|s| s.state == "lost"));
    lab.run("s2", &["cluster", "resubmit", &old, "--force", "--cmd", "true", "--wait", "--timeout", "12s"]);
    lab.kill("s2");
    lab.serve("s2", "");
    lab.join("s2", "oak");
    lab.work("oak", 1, "");
    assert_eq!(lab.end("s2", "old", 0).reason, "canceled");
    assert_eq!(lab.seen("starts", "old"), 1);
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn the_original_server_knows_when_another_server_received_the_results() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    let old = lab.id("old");
    let script =
        "echo old >>/witness/starts; while [ ! -e /witness/release ]; do sleep .1; done; echo ready > output/app";
    lab.run("s1", &["cluster", "submit", "--force", "--id", &old, "--cmd", script]);
    lab.started("old");
    let consumer =
        lab.run("s1", &["cluster", "submit", "--force", "--after", &format!("{old}/app"), "--cmd", "cat input/app"]);
    lab.kill("oak");
    lab.kill("s1");
    lab.serve("s2", "");
    lab.join("s2", "oak");
    lab.work("oak", 1, "");
    fs::write(lab.path("witness/release"), "").unwrap();
    wait("the new server learns about the original", || lab.status("s2", "old"));
    assert!(lab.collect("s2", "old", "second").status.success());
    lab.run("oak", &["worker", "stop", "--drain", "--wait"]);
    lab.kill("oak");
    lab.kill("s2");
    lab.serve("s1", "");
    lab.remove_offline("s1", "oak");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    wait("the original server learns the outcome", || lab.status("s1", "old").filter(|s| s.state == "succeeded"));
    let out = lab.ask("s1", &["cluster", "wait", &consumer, "--timeout", "4s"]);
    assert_eq!(out.status.code(), Some(5), "{out:?}");
    assert_eq!(fs::read(lab.path("second/app")).unwrap(), b"ready\n");
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_mixed_reply_cancels_preparation_before_launch_in_either_order() {
    for cancel_first in [false, true] {
        let mut lab = Lab::new();
        lab.serve("s1", "");
        lab.join("s1", "oak");
        lab.work("oak", 2, "");
        let gate = lab.run(
            "s1",
            &[
                "cluster",
                "submit",
                "--force",
                "--cmd",
                "echo gate >>/witness/starts; while [ ! -f /witness/finish ]; do sleep .02; done",
            ],
        );
        lab.started("gate");
        // B's inspection returns when the worker begins handling A's grant.
        // Delay only the responses. Every inspection and job uses real Podman.
        let bin = lab.path("bin");
        fs::rename(bin.join("podman"), bin.join("original")).unwrap();
        program::write_program(
            &bin.join("podman"),
            r#"#!/bin/sh
set -eu
dir=$(dirname "$0")
if test "$1 $2" = 'image inspect'; then
    if mkdir "$dir/first" 2>/dev/null; then
        "$dir/original" "$@" >"$dir/answer"
        touch "$dir/held"
        for i in $(seq 1 1500); do
            if test -e "$dir/other"; then cat "$dir/answer"; exit 0; fi
            sleep .01
        done
        exit 1
    fi
    touch "$dir/other"
    sleep .08
fi
exec "$dir/original" "$@"
"#,
        );
        let a = lab.id("a");
        let b = lab.id("b");
        for cancel in [cancel_first, !cancel_first] {
            if cancel {
                lab.run("s1", &["cluster", "submit", "--id", &b, "--cmd", "echo b >>/witness/starts"]);
            } else {
                lab.run(
                    "s1",
                    &["cluster", "submit", "--id", &a, "--after", &gate, "--cmd", "echo a >>/witness/starts"],
                );
            }
        }
        wait("first inspection is waiting", || bin.join("held").exists().then_some(()));
        lab.run("s1", &["cluster", "cancel", &b]);
        fs::write(lab.path("witness/finish"), "").unwrap();
        lab.run("s1", &["cluster", "wait", &a, "--timeout", "25s"]);
        assert_eq!(lab.seen("starts", "a"), 1);
        assert_eq!(lab.ask("s1", &["cluster", "wait", &b, "--timeout", "10s"]).status.code(), Some(2));
        assert_eq!(
            lab.status("s1", "b").unwrap(),
            Status { state: "not started".into(), reason: "canceled".into(), cause: "canceled".into() }
        );
        assert_eq!(lab.seen("starts", "b"), 0);
    }
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_job_helper_spawn_failure_does_not_stop_other_jobs() {
    // Linux allows 32 pages for a single argument. The added --env= prefix
    // can make a valid client argument too long for the job helper.
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    let pages = Command::new("getconf").arg("PAGESIZE").output().unwrap();
    let page: usize = std::str::from_utf8(&pages.stdout).unwrap().trim().parse().unwrap();
    if page != 4096 {
        return;
    }
    let env = format!("TEST={}", "a".repeat(32 * page - 6));
    let job = lab.run("s1", &["cluster", "submit", "--force", "--env", &env, "--entrypoint", "/bin/true"]);
    let next = lab.run("s1", &["cluster", "submit", "--force", "--cmd", "echo ok"]);
    lab.run("s1", &["cluster", "wait", &next, "--timeout", "15s"]);
    let out = lab.run("s1", &["cluster", "status", &job, "--json"]);
    let status: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(status["state"], "failed");
    assert!(status["reason"].as_str().unwrap().contains("cannot start the job helper"));
}

#[test]
fn cluster_state_is_private_on_creation_and_restart() {
    use std::os::unix::fs::PermissionsExt;
    let lab = Lab::new();
    for mask in ["022", "077"] {
        let state = lab.path(mask);
        let root = state.join("cluster");
        fs::create_dir(&state).unwrap();
        fs::set_permissions(&state, fs::Permissions::from_mode(0o755)).unwrap();
        for _ in 0..2 {
            let status = Command::new("sh")
                .args(["-c", r#"umask "$1"; exec "$2" cluster status"#, "test", mask, env!("CARGO_BIN_EXE_podly")])
                .env("PODLY_STATE_DIR", &state)
                .env_remove("PODLY_CLUSTER_DIR")
                .output()
                .unwrap();
            assert!(!status.status.success());
            assert_eq!(state.metadata().unwrap().permissions().mode() & 0o777, 0o755);
            assert_eq!(root.metadata().unwrap().permissions().mode() & 0o777, 0o700);
            fs::set_permissions(&root, fs::Permissions::from_mode(0o755)).unwrap();
        }
    }
    let result = lab.ask("fresh", &["worker", "doctor", "--json"]);
    assert!(!result.status.success());
    assert!(lab.path("fresh/cluster/worker").is_dir());
    let _: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn a_successor_uses_the_recorded_producer_and_waits_for_the_surviving_job() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 2, "");
    let a = lab.run("s1", &["cluster", "submit", "--force", "--cmd", "exit 5"]);
    assert_eq!(lab.ask("s1", &["cluster", "wait", &a]).status.code(), Some(1));
    let b = lab.id("b");
    lab.run(
        "s1",
        &[
            "cluster",
            "submit",
            "--force",
            "--id",
            &b,
            "--after",
            &a,
            "--time-limit",
            "30s",
            "--cmd",
            "echo b >>/witness/starts; while ! test -f /witness/release; do sleep .1; done",
        ],
    );
    let x = lab.run("s1", &["cluster", "resubmit", &a, "--force", "--cmd", "true"]);
    lab.started("b");
    lab.kill("oak");
    lab.kill("s1");
    lab.serve("s2", "");
    lab.join("s2", "oak");
    lab.work("oak", 2, "");
    wait("the successor sees b", || lab.status("s2", "b").filter(|s| s.state == "running"));
    let info: serde_json::Value = serde_json::from_str(&lab.run("s2", &["cluster", "status", &b, "--json"])).unwrap();
    assert_eq!(info["resolved_after"][0], x);
    // B has fixed inputs. D was canceled in the queue and still follows A.
    let d = lab.run("s2", &["cluster", "submit", "--force", "--after", &a, "--cmd", "true"]);
    lab.run("s2", &["cluster", "cancel", &d]);
    let replace = ["cluster", "resubmit", &a, "--force", "--cmd", "true", "--after"];
    for flags in [&["--dry-run"][..], &[]] {
        let out = lab.ask("s2", &[&replace[..], &[&d], flags].concat());
        assert!(!out.status.success() && String::from_utf8_lossy(&out.stderr).contains("dependency loop"), "{out:?}");
    }
    lab.run("s2", &[&replace[..], &[&b, "--dry-run"]].concat());
    let replacement = lab.run("s2", &[&replace[..], &[&b]].concat());
    let info: serde_json::Value = serde_json::from_str(&lab.run("s2", &["cluster", "status", &b, "--json"])).unwrap();
    assert_eq!(info["resolved_after"][0], x);
    let c = lab.run("s2", &["cluster", "submit", "--force", "--after", &b, "--cmd", "echo passed"]);
    let result = lab.ask("s2", &["cluster", "wait", &c, "--timeout", "1s"]);
    fs::write(lab.path("witness/release"), "").unwrap();
    assert_eq!(result.status.code(), Some(124), "{result:?}");
    lab.run("s2", &["cluster", "wait", &c, &replacement, "--timeout", "10s"]);
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn an_indirect_copy_allows_replacement_only_in_the_original_project() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    let id = lab.id("failed");
    lab.run("s1", &["cluster", "submit", "--force", "--id", &id, "--cmd", "exit 5"]);
    assert_eq!(lab.collect("s1", "failed", "failed").status.code(), Some(1));
    lab.join("s1", "elm");
    lab.work("elm", 1, "");
    // An assignment to Elm confirms a sync after the completion.
    let proof = lab.run("s1", &["cluster", "submit", "--force", "--worker", "elm", "--cmd", "true"]);
    lab.run("s1", &["cluster", "wait", &proof, "--timeout", "12s"]);
    lab.kill("oak");
    lab.kill("elm");
    lab.kill("s1");
    lab.serve("s2", "");
    lab.join("s2", "elm");
    lab.work("elm", 1, "");
    wait("the successor sees a lost job", || lab.status("s2", "failed").filter(|s| s.state == "lost"));
    let args = ["cluster", "resubmit", &id, "--force", "--cmd", "true"];
    let wrong = lab.command("s2", &args).current_dir(lab.path("witness")).output().unwrap();
    assert!(!wrong.status.success());
    assert!(String::from_utf8_lossy(&wrong.stderr).contains("same project"), "{wrong:?}");
    lab.run("s2", &[&args[..], &["--dry-run"]].concat());
    let replacement = lab.run("s2", &args);
    lab.run("s2", &["cluster", "wait", &replacement, "--timeout", "10s"]);
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn cleanup_skips_unfinished_delivery_and_a_lost_ack_never_recreates_cleaned_results() {
    for crash in ["learned", "delivered"] {
        let mut lab = Lab::new();
        lab.serve("s1", crash);
        lab.join("s1", "oak");
        lab.work("oak", 1, "");
        let id = lab.run(
            "s1",
            &[
                "cluster",
                "submit",
                "--force",
                "--cmd",
                "head -c 6291456 /dev/zero; head -c 262144 /dev/zero >output/file",
            ],
        );
        lab.crashed("s1");
        lab.kill("oak");
        lab.serve("s1", "");
        let other = lab.run("s1", &["cluster", "submit", "--force", "--cmd", "true"]);
        lab.run("s1", &["cluster", "cancel", &other]);
        let result = lab.ask("s1", &["cluster", "cleanup", "--json", &id, &other]);
        let rows: Vec<serde_json::Value> = serde_json::from_slice(&result.stdout).unwrap();
        assert_eq!(rows[1]["server"], true);
        if crash == "learned" {
            assert!(!result.status.success());
            assert!(rows[0]["error"].as_str().unwrap().contains("after delivery"));
            lab.work("oak", 1, "");
            let logs = lab.ask("s1", &["cluster", "logs", "--follow", &id]);
            assert!(logs.status.success());
            assert_eq!(logs.stdout.len(), 6291456);
            lab.run("s1", &["cluster", "collect", &id, lab.path("received").to_str().unwrap()]);
            assert_eq!(lab.path("received/file").metadata().unwrap().len(), 262144);
            lab.run("s1", &["cluster", "cleanup", &id]);
        } else {
            assert!(result.status.success(), "{result:?}");
            wait("server removes the files", || (lab.stored("s1", "server") == 0).then_some(()));
            lab.work("oak", 1, "");
        }
        wait("worker receives confirmation", || (lab.jobs_left("oak") == 0).then_some(()));
        wait("no result bytes remain", || (lab.stored("s1", "server") == 0).then_some(()));
    }
}

#[test]
fn repeated_job_ids_reject_the_whole_batch_and_blocked_follow_reports_the_producer() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    let submit = || lab.run("s1", &["cluster", "submit", "--force", "--cmd", "true"]);
    let a = submit();
    let b = submit();
    for action in ["wait", "cancel", "cleanup"] {
        if action == "cleanup" {
            assert_eq!(lab.ask("s1", &["cluster", "wait", &a, "--timeout", "0s"]).status.code(), Some(124));
            lab.run("s1", &["cluster", "cancel", &a, &b]);
        }
        let plain = lab.ask("s1", &["cluster", action, &a, &b, &b]);
        assert_eq!(plain.status.code(), Some(1), "{plain:?}");
        assert!(plain.stdout.is_empty());
        assert!(String::from_utf8_lossy(&plain.stderr).contains("only once"), "{plain:?}");
        let out = lab.ask("s1", &["cluster", action, &a, &b, &b, "--json"]);
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert!(String::from_utf8_lossy(&out.stderr).contains("only once"), "{out:?}");
        let rows: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(rows.len(), 3);
        for (row, id) in rows.iter().zip([&a, &b, &b]) {
            assert_eq!(row["id"], *id);
            let message = row["error"].as_str().unwrap();
            assert!(message.contains("only once") && String::from_utf8_lossy(&out.stderr).contains(message));
            if action == "wait" {
                assert_eq!(row["state"], "error");
            }
            if action == "cleanup" {
                for key in ["server", "shared", "logs", "dry_run"] {
                    assert_eq!(row[key], false);
                }
            }
        }
    }
    let report = lab.run("s1", &["cluster", "cleanup", &a, &b, "--json", "--dry-run"]);
    let rows: Vec<serde_json::Value> = serde_json::from_str(&report).unwrap();
    assert!(rows.iter().all(|r| r["server"] == true));
    let c = lab.run("s1", &["cluster", "submit", "--force", "--cmd", "true", "--after", &a]);
    let logs = lab.ask("s1", &["cluster", "logs", &c, "--follow"]);
    assert_eq!(logs.status.code(), Some(5));
    assert!(logs.stdout.is_empty());
    assert!(String::from_utf8_lossy(&logs.stderr).contains(&a));
}

#[test]
fn a_forced_job_shows_all_matching_constraints_and_unknown_images_explain_the_default() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    let id = lab.run(
        "s1",
        &[
            "cluster",
            "submit",
            "--cmd",
            "true",
            "--worker",
            "oak",
            "--tag",
            "compiler",
            "--tag",
            "cpp,rust",
            "--gpus",
            "1",
            "--gpu-model",
            "L4",
            "--gpu-memory-gb",
            "8",
            "--exclusive",
            "--force",
        ],
    );
    let status = lab.run("s1", &["cluster", "status", &id]);
    for what in [
        "Required worker oak",
        "Required tag compiler",
        "Required tag cpp,rust",
        "GPU model L4",
        "Minimum memory per GPU 8 GB",
        "Exclusive use",
    ] {
        assert!(status.contains(what), "{status}");
    }
    let consumer = lab.run("s1", &["cluster", "submit", "--force", "--after", &id, "--cmd", "true"]);
    let waiting = lab.run("s1", &["cluster", "status", &consumer]);
    assert!(waiting.contains(&format!("waiting for {id} (no worker online (requested worker oak))")), "{waiting}");
    let bad = lab.ask("s1", &["cluster", "submit", "--force", "--cmd", "true", "--image", "missing"]);
    let why = String::from_utf8_lossy(&bad.stderr);
    assert!(why.contains("cluster sandbox") && why.contains("cluster default"), "{why}");
    let tag = lab.ask("s1", &["cluster", "submit", "--cmd", "true", "--image", "debian:trixie-slim"]);
    let why = String::from_utf8_lossy(&tag.stderr);
    assert!(why.contains("published Podly image") && !why.contains("prefix"), "{why}");
}

/// Stop in the gap between the committed exit and the final log upload.
fn interrupted_delivery(lab: &mut Lab, consumers: bool) -> (String, Vec<String>, Vec<u8>) {
    lab.serve("s1", "learned");
    lab.join("s1", "oak");
    lab.work("oak", 1, "");
    let id = lab.id("build");
    let script = "printf 'start\\0'; while [ ! -f /witness/go ]; do sleep .1; done;
        head -c 6291456 /dev/zero; echo done; echo old >output/file";
    lab.run("s1", &["cluster", "submit", "--force", "--id", &id, "--cmd", script]);
    wait("the server has the prefix", || (lab.ask("s1", &["cluster", "logs", &id]).stdout == b"start\0").then_some(()));
    let waiting = if consumers { downstream(lab, &id) } else { vec![] };
    fs::write(lab.path("witness/go"), "").unwrap();
    lab.crashed("s1");
    lab.kill("oak");
    lab.serve("s1", "");
    assert!(succeeded(&lab.status("s1", "build").unwrap()));
    let before = lab.ask("s1", &["cluster", "cleanup", "--dry-run", &id]);
    assert!(
        !before.status.success() && String::from_utf8_lossy(&before.stderr).contains("after delivery"),
        "{before:?}"
    );
    let prefix = lab.ask("s1", &["cluster", "logs", &id]).stdout;
    assert!(prefix.starts_with(b"start\0") && prefix.len() < 6291467);
    assert_eq!(lab.ask("s1", &["cluster", "wait", &id, "--timeout", "1s"]).status.code(), Some(124));
    let canceled = lab.run("s1", &["cluster", "submit", "--force", "--cmd", "false"]);
    lab.run("s1", &["cluster", "cancel", &canceled]);
    let any = lab.ask("s1", &["cluster", "wait", "--any", &id, &canceled, "--timeout", "2s"]);
    assert_eq!(any.status.code(), Some(2), "{any:?}");
    lab.remove_offline("s1", "oak");
    let snapshot = lab.ask("s1", &["cluster", "logs", &id]);
    assert!(snapshot.status.success() && String::from_utf8_lossy(&snapshot.stderr).contains("incomplete"));
    assert_eq!(snapshot.stdout, prefix);
    for stderr in [false, true] {
        let mut cmd = lab.command("s1", &["cluster", "logs", "--follow", &id]);
        if stderr {
            cmd.arg("--stderr");
        }
        let out = cmd.output().unwrap();
        assert_eq!(out.status.code(), Some(1));
        assert_eq!(out.stdout.as_slice(), if stderr { &[][..] } else { &prefix });
        assert!(String::from_utf8_lossy(&out.stderr).contains("incomplete"));
    }
    assert!(!lab.collect("s1", "build", "missing").status.success());
    (id, waiting, prefix)
}

fn downstream(lab: &Lab, id: &str) -> Vec<String> {
    [(id, "true"), (&format!("{id}/file"), "grep new input/file")]
        .into_iter()
        .map(|(after, cmd)| lab.run("s1", &["cluster", "submit", "--force", "--after", after, "--cmd", cmd]))
        .collect()
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn removal_blocks_both_kinds_of_dependencies_even_after_rejoin_until_explicit_replacement() {
    let mut lab = Lab::new();
    let (id, mut consumers, _) = interrupted_delivery(&mut lab, true);
    lab.join_as("s1", "elm", "oak");
    lab.work("elm", 2, "");
    consumers.extend(downstream(&lab, &id));
    let blocked = |lab: &Lab, consumers: &[String]| {
        for job in consumers {
            let out = lab.ask("s1", &["cluster", "wait", "--timeout", "2s", "--json", job]);
            assert_eq!(out.status.code(), Some(5), "{out:?}");
            let line: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
            let reason = line["reason"].as_str().unwrap();
            assert!(reason.contains(&id) && reason.contains("removed"), "{line}");
            let out =
                lab.ask("s1", &["cluster", "collect", "--timeout", "2s", job, lab.path("blocked").to_str().unwrap()]);
            assert_eq!(out.status.code(), Some(5), "{out:?}");
            assert!(!lab.path("blocked").exists());
        }
    };
    blocked(&lab, &consumers);
    let refused = lab.ask("s1", &["cluster", "cleanup", &id]);
    assert!(String::from_utf8_lossy(&refused.stderr).contains("still needs"), "{refused:?}");
    lab.join_as("s1", "oak", "pine");
    lab.work("oak", 1, "");
    let out = lab.collect("s1", "build", "inspection");
    assert!(out.status.success() && String::from_utf8_lossy(&out.stderr).contains("removed"), "{out:?}");
    assert_eq!(fs::read(lab.path("inspection/file")).unwrap(), b"old\n");
    let out = lab.ask("s1", &["cluster", "logs", "--follow", &id]);
    assert!(out.status.success() && out.stdout.len() == 6291467 && out.stdout.ends_with(b"done\n"));
    assert!(succeeded(&lab.status("s1", "build").unwrap()));
    let status: serde_json::Value =
        serde_json::from_str(&lab.run("s1", &["cluster", "status", "--json", &id])).unwrap();
    assert_eq!(status["invalidated"], true);
    let preview = lab.run("s1", &["cluster", "submit", "--dry-run", "--after", &id, "--cmd", "true"]);
    assert!(preview.contains("removed"), "{preview}");
    consumers.extend(downstream(&lab, &id));
    blocked(&lab, &consumers);
    let replacement =
        lab.run("s1", &["cluster", "resubmit", &id, "--worker", "pine", "--cmd", "echo new >output/file"]);
    for job in &consumers {
        let row: serde_json::Value =
            serde_json::from_str(&lab.run("s1", &["cluster", "wait", "--json", "--timeout", "20s", job])).unwrap();
        assert!(row["resolved_after"][0].as_str().unwrap().starts_with(&replacement), "{row}");
    }
    lab.run("s1", &["cluster", "cleanup", &id]);
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn cleanup_after_worker_removal_is_final_even_if_the_worker_returns() {
    for logs in [false, true] {
        let mut lab = Lab::new();
        let (id, _, prefix) = interrupted_delivery(&mut lab, false);
        if logs {
            lab.run("s1", &["cluster", "cleanup", "--older-than", "0s", "--logs", "--yes"]);
        } else {
            lab.run("s1", &["cluster", "cleanup", &id]);
        }
        lab.kill("s1");
        lab.serve("s1", "");
        lab.join("s1", "oak");
        lab.work("oak", 1, "");
        wait("the worker receives the cleanup acknowledgement", || (lab.jobs_left("oak") == 0).then_some(()));
        let out = lab.ask("s1", &["cluster", "logs", "--follow", &id]);
        assert_eq!(out.status.code(), Some(1));
        assert_eq!(out.stdout.as_slice(), if logs { &[][..] } else { &prefix });
        assert!(String::from_utf8_lossy(&out.stderr).contains(if logs { "deleted" } else { "incomplete" }));
        let status: serde_json::Value =
            serde_json::from_str(&lab.run("s1", &["cluster", "status", "--json", &id])).unwrap();
        assert_eq!(status["results"]["state"], "deleted", "{status}");
        assert!(!lab.collect("s1", "build", "gone").status.success());
        assert_eq!(lab.stored("s1", "server"), 0);
    }
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn incremental_builds_return_to_each_workers_own_products() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    for worker in ["oak", "pine"] {
        lab.join("s1", worker);
        lab.work(worker, 1, "");
    }
    let repo = lab.path("repo");
    assert!(Command::new("git").args(["init", "-q"]).arg(&repo).status().unwrap().success());
    for (i, worker, previous) in
        [(1, "oak", None), (2, "pine", None), (3, "oak", Some(1)), (4, "oak", Some(3)), (5, "pine", Some(2))]
    {
        let (src, deleted) = if i == 1 || i == 4 { ("one.rs", "two.rs") } else { ("two.rs", "one.rs") };
        let _ = fs::remove_file(repo.join(deleted));
        fs::write(repo.join(src), i.to_string()).unwrap();
        let cmd = format!(
            "cd worktree && test ! -e {deleted} && test \"$(cat {src})\" = {i} && test \"$(cat product 2>/dev/null || echo 0)\" = {} && cp {src} product",
            previous.unwrap_or(0)
        );
        let id = lab.run(
            "s1",
            &[
                "cluster",
                "submit",
                "--worker",
                worker,
                "--force",
                "--worktree",
                repo.to_str().unwrap(),
                "--incremental",
                "game",
                "--cmd",
                &cmd,
            ],
        );
        lab.run("s1", &["cluster", "wait", &id, "--timeout", "20s"]);
        let row: serde_json::Value =
            serde_json::from_str(&lab.run("s1", &["cluster", "status", &id, "--json"])).unwrap();
        assert_eq!(row["workspace_reuse"], if previous.is_some() { "reused" } else { "no_matching_build" }, "{row}");
        assert_eq!(row["workspace"], "game");
        assert!(row["assigned_at"].is_number() && row["submitted_at"].is_number());
    }
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn confirmed_outputs_are_cached_locally_and_consumers_get_private_copies() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    let out =
        lab.register("s1", "oak", "oak", &["--no-start", "--save", "--cache-gb", "1", "--no-enforce-resource-limits"]);
    assert!(out.status.success(), "{out:?}");
    let old = lab.path("oak/cluster/worker/workspaces/old");
    fs::create_dir_all(&old).unwrap();
    // A sparse file exercises the saved limit without allocating a gigabyte.
    fs::File::create(old.join("large")).unwrap().set_len(1_100_000_000).unwrap();
    fs::File::open(&old).unwrap().set_modified(std::time::SystemTime::UNIX_EPOCH).unwrap();
    let recent = lab.path("oak/cluster/worker/workspaces/recent");
    fs::create_dir(&recent).unwrap();
    fs::write(recent.join("data"), "small").unwrap();
    lab.work("oak", 1, "");
    wait("the saved cache limit evicts the oversized build at startup", || (!old.exists()).then_some(()));
    let id = lab.run("s1", &["cluster", "submit", "--force", "--cmd", "printf unique-result >output/file"]);
    lab.run("s1", &["cluster", "wait", &id, "--timeout", "15s"]);
    wait("worker retires the producer", || (lab.jobs_left("oak") == 0).then_some(()));
    assert_eq!(fs::read(recent.join("data")).unwrap(), b"small");
    let after = format!("{id}/file");
    let submit = |args: &[&str]| {
        lab.run(
            "s1",
            &[
                &[
                    "cluster",
                    "submit",
                    "--after",
                    &after,
                    "--cmd",
                    "grep unique-result input/file && echo change >input/file",
                    "--json",
                ][..],
                args,
            ]
            .concat(),
        )
    };
    let preview: serde_json::Value = serde_json::from_str(&submit(&["--dry-run"])).unwrap();
    assert_eq!(preview["dependency_bytes"], 13);
    for _ in 0..2 {
        let row: serde_json::Value = serde_json::from_str(&submit(&["--wait", "--timeout", "20s"])).unwrap();
        assert_eq!(row["stats"]["inputs"]["downloaded_bytes"], 0, "{row}");
        assert_eq!(row["stats"]["inputs"]["cached_bytes"], 13);
        assert_eq!(row["results"]["delivery"], "complete");
    }
    assert!(!lab.ask("oak", &["worker", "cache", "--clear"]).status.success());
    lab.run("oak", &["worker", "stop", "--drain", "--wait"]);
    assert!(lab.stored("oak", "worker") > 0);
    lab.run("oak", &["worker", "cache", "--clear"]);
    lab.work("oak", 1, "");
    let row: serde_json::Value = serde_json::from_str(&lab.run(
        "s1",
        &[
            "cluster",
            "submit",
            "--after",
            &after,
            "--cmd",
            "grep unique-result input/file",
            "--wait",
            "--force",
            "--timeout",
            "20s",
            "--json",
        ],
    ))
    .unwrap();
    assert_eq!(row["stats"]["inputs"]["downloaded_bytes"], 13);
}

#[test]
fn default_status_pages_every_queued_job_and_explains_its_position() {
    let mut lab = Lab::new();
    lab.fake_default_image();
    lab.serve("s1", "");
    let mut last = String::new();
    for _ in 0..52 {
        last = lab.run("s1", &["cluster", "submit", "--force", "--cmd", "true"]);
    }
    let rows: Vec<serde_json::Value> = serde_json::from_str(&lab.run("s1", &["cluster", "status", "--json"])).unwrap();
    assert_eq!(rows.len(), 52);
    assert_eq!(rows[51]["id"], last);
    assert_eq!(rows[51]["queue_position"], 52);
    assert_eq!(rows[51]["queue_size"], 52);
    assert!(rows[51]["submitted_at"].is_number());
    assert_eq!(rows[51].get("assigned_at"), Some(&serde_json::Value::Null));
    lab.run("s1", &["cluster", "cancel", rows[0]["id"].as_str().unwrap()]);
    let text = lab.run("s1", &["cluster", "status", &last]);
    assert!(text.contains("51 of 51"), "{text}");
    let second = rows[1]["id"].as_str().unwrap();
    let replacement = lab.run("s1", &["cluster", "resubmit", second, "--force", "--cmd", "true"]);
    let updated: Vec<serde_json::Value> =
        serde_json::from_str(&lab.run("s1", &["cluster", "status", "--json"])).unwrap();
    // Display order still respects the inherited place and the most recent finishes.
    assert_eq!(updated[0]["id"], replacement);
    assert_eq!(updated[50]["id"], last);
    assert_eq!(updated[51]["id"], second);
    assert_eq!(updated[52]["id"], rows[0]["id"]);
    let preview = lab.run(
        "s1",
        &["cluster", "submit", "--force", "--cmd", "true", "--dry-run", "--after", &format!("{last}/result")],
    );
    assert!(preview.contains("before cache savings") && preview.contains("dependencies unknown"), "{preview}");
}

#[test]
fn clearing_a_stopped_cache_leaves_the_journal_and_pending_deliveries_intact() {
    let lab = Lab::new();
    let worker = lab.path("oak/cluster/worker");
    for dir in ["jobs/one", "workspaces/key", "files/new", "images"] {
        fs::create_dir_all(worker.join(dir)).unwrap();
        fs::write(worker.join(dir).join("data"), "bytes").unwrap();
    }
    fs::write(worker.join("journal.db"), "journal").unwrap();
    fs::write(worker.join("settings.json"), r#"{"cache_gb":100}"#).unwrap();
    let text = lab.run("oak", &["worker", "cache"]);
    assert!(text.contains("100 GB") && text.matches("5 bytes").count() == 2, "{text}");
    lab.run("oak", &["worker", "cache", "--clear"]);
    assert!(!worker.join("workspaces").exists());
    assert!(!worker.join("files").exists());
    assert_eq!(fs::read(worker.join("jobs/one/data")).unwrap(), b"bytes");
    assert_eq!(fs::read(worker.join("journal.db")).unwrap(), b"journal");
    assert_eq!(fs::read(worker.join("images/data")).unwrap(), b"bytes");
}

#[test]
#[ignore = "requires rootless Podman and the podly base image"]
fn zero_cache_keeps_only_active_inputs_and_wait_includes_raw_logs() {
    let mut lab = Lab::new();
    lab.serve("s1", "");
    let out =
        lab.register("s1", "oak", "oak", &["--no-start", "--save", "--cache-gb", "0", "--no-enforce-resource-limits"]);
    assert!(out.status.success(), "{out:?}");
    lab.work("oak", 1, "");
    let repo = lab.path("repo");
    assert!(Command::new("git").args(["init", "-q"]).arg(&repo).status().unwrap().success());
    fs::write(repo.join("src"), "source").unwrap();
    for reason in ["no_matching_build", "missing"] {
        let row:serde_json::Value=serde_json::from_str(&lab.run("s1",&[
            "cluster","submit","--force","--worktree",repo.to_str().unwrap(),"--incremental","game",
            "--wait","--timeout","30s","--json","--cmd",
            r#"test "$PODLY_INCREMENTAL" = fresh && test ! -e worktree/product && cp worktree/src worktree/product && cp worktree/product output/product && head -c 2097152 /dev/zero && printf '\377end'"#
        ])).unwrap();
        let id = row["id"].as_str().unwrap();
        assert_eq!(row["workspace_reuse"], reason, "{row}");
        assert_eq!(row["results"]["delivery"], "complete", "{row}");
        assert_eq!(row["stats"]["inputs"]["downloaded_bytes"], 6);
        let logs = lab.ask("s1", &["cluster", "logs", id]);
        assert_eq!(logs.stdout.len(), 2097156);
        assert_eq!(&logs.stdout[2097152..], b"\xffend");
        assert!(logs.stdout[..2097152].iter().all(|&n| n == 0));
        wait("the job is retired", || (lab.jobs_left("oak") == 0).then_some(()));
        assert_eq!(lab.stored("oak", "worker"), 0);
    }
}
