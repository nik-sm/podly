//! Inspect the server's current records. Waiting never modifies the job.
use super::*;
use crate::{
    cluster::after::{After, Pending},
    output::format_duration,
};

impl crate::cluster::placement::Capacity {
    fn gpu_offer(&self) -> String {
        if self.devices.is_empty() {
            return "no GPUs".into();
        }
        let mut counts = std::collections::BTreeMap::new();
        for gpu in self.devices.values() {
            *counts.entry((&gpu.model, gpu.memory_mib)).or_insert(0usize) += 1;
        }
        counts
            .into_iter()
            .map(|((model, mib), count)| format!("{count} × {} ({mib} MiB)", crate::output::plain(model)))
            .collect::<Vec<_>>()
            .join(", ")
    }

    pub(super) fn display_tags(&self) -> String {
        self.tags
            .iter()
            .map(|tag| {
                if tag.contains([',', '"']) || tag.contains(char::is_control) {
                    format!("{tag:?}")
                } else {
                    tag.clone()
                }
            })
            .collect::<Vec<_>>()
            .join(", ")
    }
}

impl crate::cluster::placement::Request {
    fn gpu_request(&self) -> String {
        let mut text = counted(self.gpus, "GPU");
        if let Some(model) = &self.gpu_model {
            text.push_str(&format!(" matching {model:?}"));
        }
        if let Some(gb) = self.gpu_memory_gb {
            text.push_str(&format!(" with at least {gb} GB per GPU"));
        }
        text
    }
}

impl Spec {
    pub(super) fn request_text(&self) -> String {
        let r = &self.resources;
        format!(
            "{}, {} GB RAM, {}, {} GB scratch",
            counted(r.cpus, "CPU"),
            r.ram_gb,
            counted(r.gpus, "GPU"),
            r.scratch_gb
        )
    }

    pub(super) fn command_text(&self) -> Result<String> {
        if let Some(direct) = &self.runtime.direct {
            let program = direct.program.as_deref().unwrap_or("image entrypoint");
            Ok(format!("{program} {}", serde_json::to_string(&direct.args)?))
        } else if self.command_file {
            Ok("bash -euo pipefail /job/command".into())
        } else {
            Ok(self.script.clone())
        }
    }
}

fn dependency(requested: &After, resolved: &After) -> String {
    let original = String::from(requested.clone());
    if requested == resolved {
        original
    } else {
        format!("{original} (resolved to {})", String::from(resolved.clone()))
    }
}

#[derive(Serialize)]
pub(super) struct StatsLine {
    preparation_ms: Option<u64>,
    execution_ms: Option<u64>,
    delivery_ms: Option<u64>,
    pub(super) inputs: Option<InputTotals>,
}

#[derive(Serialize)]
pub(super) struct InputTotals {
    pub(super) bytes: u64,
    pub(super) unique_bytes: u64,
    pub(super) downloaded_bytes: u64,
    pub(super) cached_bytes: u64,
}

impl From<&crate::cluster::metrics::JobStats> for StatsLine {
    fn from(stats: &crate::cluster::metrics::JobStats) -> Self {
        let prep = stats.preparation.as_ref();
        Self {
            preparation_ms: prep.map(|p| p.elapsed_ms),
            execution_ms: stats.execution_ms,
            delivery_ms: stats.delivery_ms,
            inputs: prep.map(|p| InputTotals {
                bytes: p.input_bytes,
                unique_bytes: p.unique_bytes,
                downloaded_bytes: p.downloaded,
                cached_bytes: p.unique_bytes.saturating_sub(p.downloaded),
            }),
        }
    }
}

impl StatsLine {
    pub(super) fn timings(&self) -> Vec<(&'static str, String)> {
        let mut rows = Vec::new();
        for (label, time) in
            [("Preparation", self.preparation_ms), ("Execution", self.execution_ms), ("Delivery", self.delivery_ms)]
        {
            if let Some(ms) = time {
                let time = match ms {
                    0 => "<1 ms".into(),
                    1..1000 => format!("{ms} ms"),
                    1000..60000 => format!("{:.2}s", ms as f64 / 1000.0),
                    _ => format_duration(ms / 1000),
                };
                rows.push((label, time));
            }
        }
        rows
    }

    fn show(&self) {
        if let Some(p) = &self.inputs
            && p.bytes > 0
        {
            println!(
                "Inputs {} total, {} unique, {} downloaded, {} cached",
                size(p.bytes),
                size(p.unique_bytes),
                size(p.downloaded_bytes),
                size(p.cached_bytes)
            );
        }
        let times = self.timings().into_iter().map(|(name, time)| format!("{name} {time}")).collect::<Vec<_>>();
        if !times.is_empty() {
            println!("{}", times.join("   "));
        }
    }
}

impl Incoming {
    pub(super) fn label(&self) -> &'static str {
        if self.image { "Receiving image" } else { "Receiving inputs" }
    }
}

pub(super) fn transfer(done: u64, total: u64, rate: Option<u64>) -> String {
    let mut text = String::new();
    let progress = size(done);
    let amount = size(total);
    if total == 0 {
        text.push_str("pending");
    } else if done < total && progress == amount {
        text.push_str(&format!("{} remaining of {amount}", size(total - done)));
    } else {
        text.push_str(&format!("{progress} / {amount}"));
    }
    if done < total
        && let Some(rate) = rate.filter(|&n| n > 0)
    {
        let left = format_duration((total - done).div_ceil(rate));
        text.push_str(&format!("   {}/s   ~{left} left", size(rate)));
    }
    text
}

impl Line {
    pub(super) fn error(id: &str, message: String) -> Self {
        Self { id: id.into(), state: "error", error: Some(message), ..Default::default() }
    }

    pub(super) fn history(&mut self, histories: &mut HashMap<String, crate::cluster::serve::History>) {
        if let Some(info) = histories.remove(&self.id) {
            if info.recovered && self.state == "lost" {
                self.state = "running";
                self.reason = "waiting for the original worker to reconnect".into();
            }
            self.invalidated = info.invalidated;
            self.submitted_at = info.submitted_at;
            self.assigned_at = info.assigned_at;
            (self.queue_position, self.queue_size) = info.queue.unzip();
            self.finished_at = info.finished_at;
            self.replaced_by = info.replaced_by;
            self.resolved_after = info.resolved_after;
        }
    }

    pub(super) fn warning(&self) -> &'static str {
        if self.invalidated { "worker removed. This job cannot satisfy --after" } else { "" }
    }

    /// Short views omit the separate "Replaced by" row.
    pub(super) fn compact_reason(&self) -> Message {
        match (self.cause, &self.replaced_by) {
            (Some(Cause::Replaced), Some(id)) => format!("replaced by {id}").into(),
            _ => self.reason.clone(),
        }
    }

    /// Keep labels separate so the dashboard can align and wrap the values.
    pub(super) fn detail_rows(&self) -> Result<Vec<(&'static str, String)>> {
        let Some(spec) = &self.details else { return Ok(Vec::new()) };
        let r = &spec.resources;
        let mut rows = Vec::new();
        if let (Some(position), Some(total)) = (self.queue_position, self.queue_size) {
            rows.push(("Queue", format!("{position} of {total}")));
        }
        if let (Some(start), Some(end)) = (self.submitted_at, self.assigned_at)
            && let Ok(seconds) = u64::try_from(end.saturating_sub(start))
        {
            rows.push(("Time in queue", format_duration(seconds)));
        }
        if let Some(worker) = &r.worker {
            rows.push(("Required worker", worker.clone()));
        }
        for tag in &r.tags {
            rows.push(("Required tag", tag.clone()));
        }
        if let Some(model) = &r.gpu_model {
            rows.push(("GPU model", model.clone()));
        }
        if let Some(gb) = r.gpu_memory_gb {
            rows.push(("Minimum memory per GPU", format!("{gb} GB")));
        }
        if r.exclusive {
            rows.push(("Exclusive use", "of the worker".into()));
        }
        if let Some(image) = &spec.image {
            rows.push(("Image", image.clone()));
        }
        for mount in &spec.runtime.mounts {
            rows.push(("Mount", mount.clone()));
        }
        if let Some(build) = &spec.incremental {
            rows.push(("Workspace", build.name.clone()));
            if let Some(reuse) = self.workspace_reuse {
                use crate::cluster::workspace::Reuse;
                let exit;
                let text = match reuse {
                    Reuse::PreviousCanceled => "fresh (previous build canceled)",
                    Reuse::PreviousTimedOut => "fresh (previous build timed out)",
                    Reuse::PreviousInterrupted => "fresh (previous build interrupted)",
                    Reuse::PreviousExit(code) => {
                        exit = format!("fresh (previous build exited with code {code})");
                        &exit
                    }
                    Reuse::Reused => "reused",
                    Reuse::NoMatchingBuild => "fresh (no previous build recorded on this worker)",
                    Reuse::Missing => "fresh (saved workspace missing)",
                    Reuse::HostRebooted => "fresh (worker host rebooted)",
                    Reuse::Unavailable => "fresh (saved workspace unavailable)",
                    Reuse::ImageChanged => "fresh (image changed)",
                    Reuse::InputsChanged => "fresh (inputs outside the worktree changed)",
                    Reuse::SourcesChanged => "fresh (saved sources changed during the previous build)",
                    Reuse::SourceCheckFailed => "fresh (could not restore saved sources)",
                };
                rows.push(("Reuse", text.into()));
            }
        }
        if let Some(old) = &spec.replaces {
            rows.push(("Replaces", old.clone()));
        }
        if let Some(next) = &self.replaced_by {
            rows.push(("Replaced by", next.clone()));
        }
        rows.extend(spec.after.iter().zip(&self.resolved_after).map(|(a, b)| ("After", dependency(a, b))));
        rows.push(("Command", spec.command_text()?));
        Ok(rows)
    }

    pub(super) fn explain(&mut self, pending: Option<Pending>, workers: &[Worker]) {
        if self.state != "queued" {
            return;
        }
        let no_match = |worker: Option<&str>| {
            let reason = if workers.iter().any(|w| w.online) {
                "no online worker offers the requested resources"
            } else {
                "no worker online"
            };
            match worker {
                Some(name) => format!("{reason} (requested worker {name})"),
                None => reason.to_owned(),
            }
        };
        match pending {
            Some(Pending::Preferred(worker)) => {
                let seconds = crate::cluster::placement::GRACE.as_secs();
                self.reason =
                    format!("waiting up to {seconds} seconds for {worker}, which may have a saved build").into();
            }
            Some(Pending::Waiting(by)) => {
                self.state = "waiting";
                self.reason = format!("waiting for {by}").into();
            }
            Some(Pending::Unmatched { job, requested }) => {
                self.state = "waiting";
                self.unmatched = true;
                self.reason = format!("waiting for {job} ({})", no_match(requested.as_deref())).into();
                return;
            }
            Some(pending) => {
                if let Some(reason) = pending.blocker() {
                    self.state = "blocked";
                    self.reason = reason.into();
                }
                return;
            }
            None => {
                let Some(spec) = &self.details else { return };
                let mut reason: String =
                    if let Some(w) = workers.iter().find(|w| w.online && w.reserved_for.as_ref() == Some(&self.id)) {
                        if spec.resources.worker.is_some() {
                            format!("reserving capacity on {}", w.name)
                        } else {
                            format!("reserving capacity on {}. Another matching worker may start the job first", w.name)
                        }
                    } else {
                        "waiting for capacity or earlier jobs".into()
                    };
                if let Some(name) = &spec.resources.worker {
                    reason.push_str(&format!(" (requested worker {name})"));
                }
                self.reason = reason.into();
            }
        }
        // This job still needs a grant, even if a producer is running.
        if let Some(spec) = &self.details
            && !workers.iter().any(|w| w.matches(&spec.resources))
        {
            self.unmatched = true;
            self.reason = no_match(spec.resources.worker.as_deref()).into();
        }
    }

    fn code(&self) -> Option<i32> {
        if self.results.as_ref().is_some_and(|r| r.delivery.is_none() && r.state != "lost") {
            return None;
        }
        match self.state {
            "succeeded" => Some(i32::from(self.results.as_ref()?.delivery != Some(Delivery::Complete))),
            "failed" if self.cause != Some(Cause::Canceled) => Some(1),
            "failed" | "not started" | "lost" => Some(2),
            _ => None,
        }
    }
}

impl Client {
    pub(super) fn workers(&mut self) -> Result<Vec<Worker>> {
        let Reply::Workers(workers) = self.ask(&Request::Workers)?.0 else {
            bail!("unexpected server response to worker list request")
        };
        Ok(workers)
    }

    pub(super) fn lookup(&mut self, id: &str) -> Result<Line> {
        Ok(self.lookup_until(id, None)?.0)
    }

    pub(super) fn lookup_until(&mut self, id: &str, deadline: Option<Instant>) -> Result<(Line, Option<Results>)> {
        let Reply::List { jobs, results, workers, names, mut pending, mut history, .. } =
            self.read_until(Request::Look { job: id.into() }, deadline)?.0
        else {
            bail!("unexpected server response to job status request")
        };
        let job = jobs.into_iter().next().with_context(|| format!("unknown job {id}"))?;
        let result = results.into_iter().next();
        let line = self.describe(job, result.clone(), &workers, &names, &mut pending, &mut history);
        Ok((line, result))
    }

    pub(super) fn wait(
        &mut self,
        jobs: Vec<String>,
        any: bool,
        timeout: Option<u32>,
        json: bool,
        quiet: bool,
    ) -> Result<i32> {
        let deadline = timeout.map(|s| Instant::now() + Duration::from_secs(s.into()));
        let expired = || deadline.is_some_and(|end| Instant::now() >= end);
        let mut no_worker = HashMap::new();
        let mut lines: Vec<_> = jobs.iter().map(|id| Line::error(id, "wait timed out".into())).collect();
        let code = loop {
            for (i, (id, existing)) in jobs.iter().zip(&mut lines).enumerate() {
                // Refresh finished jobs too. A replacement can arrive while other jobs run.
                if expired() {
                    break;
                }
                let mut line = match self.lookup_until(id, deadline) {
                    Ok((line, _)) => line,
                    Err(_) if expired() => break,
                    Err(e) => Line::error(id, format!("{e:#}")),
                };
                if line.unmatched {
                    no_worker.entry(i).or_insert_with(Instant::now);
                } else {
                    no_worker.remove(&i);
                }
                line.details = None;
                *existing = line;
            }
            if expired() {
                break 124;
            }
            if lines.iter().any(|line| line.error.is_some()) {
                break 3;
            }
            if any && lines.iter().any(|line| line.code().is_some()) {
                let winner = self.read_until(Request::First(jobs.clone()), deadline);
                let id = match winner {
                    Ok((Reply::First(Some(id)), _)) => id,
                    Ok((Reply::First(None), _)) => {
                        // Lost jobs have no recorded completion. If only the results
                        // were lost, their worker rejoined between the two reads.
                        let Some(lost) = lines.iter().filter(|l| l.state == "lost").map(|l| &l.id).min() else {
                            continue;
                        };
                        lost.clone()
                    }
                    Err(_) if expired() => break 124,
                    Err(e) => {
                        eprintln!("podly: {e:#}");
                        break 3;
                    }
                    _ => bail!("unexpected server response to completion query"),
                };
                let winner =
                    lines.iter_mut().find(|l| l.id == id).context("server returned an unrequested job ID for --any")?;
                if winner.code().is_none() {
                    *winner = match self.lookup_until(&id, deadline) {
                        Ok((line, _)) => line,
                        Err(_) if expired() => break 124,
                        Err(e) => {
                            *winner = Line::error(&id, format!("{e:#}"));
                            break 3;
                        }
                    };
                    winner.details = None;
                }
                // A rejoin can also make the selected delivery pending again.
                let Some(code) = winner.code() else { continue };
                for line in &mut lines {
                    line.selected = Some(line.id == id);
                }
                break code;
            }
            let active = lines.iter().enumerate().filter(|(_, line)| line.code().is_none());
            if active.clone().next().is_none() {
                break lines.iter().filter_map(Line::code).max().unwrap_or_default();
            }
            if active.clone().all(|(i, line)| {
                line.state == "blocked"
                    || no_worker.get(&i).is_some_and(|start| start.elapsed() >= Duration::from_secs(60))
            }) {
                break if no_worker.is_empty() { 5 } else { 4 };
            }
            let pause = Duration::from_millis(500);
            thread::sleep(deadline.map_or(pause, |end| end.saturating_duration_since(Instant::now()).min(pause)));
        };
        if code == 124 && !json {
            eprintln!("Wait timed out. Podly did not cancel any jobs.");
        }
        if !quiet {
            print_lines(&lines, !any && jobs.len() == 1, json)?;
        }
        Ok(code)
    }

    pub(super) fn logs(&mut self, id: &str, stream: Stream, follow: bool, tail: Option<usize>) -> Result<i32> {
        let mut from = 0;
        let mut tail = tail;
        let mut out = stdout().lock();
        loop {
            // Results follow the last log upload. Read the state first so the
            // last read cannot race that upload.
            let line = self.lookup(id)?;
            let state = line.results.as_ref().map(|r| r.state);
            let mut buffered = Vec::new();
            loop {
                let (_, bytes) = self.ask(&Request::Read { job: id.into(), stream, from })?;
                if bytes.is_empty() {
                    break;
                }
                if tail.is_some() {
                    buffered.extend_from_slice(&bytes)
                } else {
                    out.write_all(&bytes)?
                }
                from += bytes.len() as u64;
            }
            if let Some(n) = tail.take() {
                out.write_all(last_lines(&buffered, n))?;
            }
            out.flush()?;
            let incomplete = if line.state == "lost" || state == Some("lost") {
                Some("log delivery is incomplete or unconfirmed. The results are not on this server".into())
            } else {
                line.results.as_ref().filter(|r| r.missing_logs.contains(&stream)).map(|r| r.problem.clone())
            };
            if let Some(problem) = incomplete {
                eprintln!("podly: job {id}: {problem}");
                return Ok(i32::from(follow || (from == 0 && state == Some("lost"))));
            }
            if follow && line.state == "blocked" {
                eprintln!("podly: job {id} {}", line.reason);
                return Ok(5);
            }
            if !follow
                || (line.state == "failed" && line.results.is_none())
                || line.state == "not started"
                || matches!(state, Some("ready" | "deleted"))
            {
                if !line.logs.is_empty() {
                    eprintln!("podly: job {id}: {}", line.logs);
                }
                return Ok(0);
            }
            thread::sleep(Duration::from_millis(250));
        }
    }
}

fn last_lines(bytes: &[u8], n: usize) -> &[u8] {
    if n == 0 {
        return &[];
    }
    let lines = bytes.strip_suffix(b"\n").unwrap_or(bytes);
    let from = lines.iter().enumerate().rev().filter(|(_, b)| **b == b'\n').nth(n - 1).map_or(0, |(i, _)| i + 1);
    bytes.get(from..).unwrap_or_default()
}

pub(super) fn print_lines(lines: &[Line], single: bool, json: bool) -> Result<()> {
    if json {
        if single {
            println!("{}", serde_json::to_string(lines.first().context("missing job")?)?);
        } else {
            println!("{}", serde_json::to_string(lines)?);
        }
        return Ok(());
    }
    let rows: Vec<_> = lines
        .iter()
        .map(|line| {
            let details = [
                if line.selected == Some(true) { "selected".into() } else { Message::default() },
                match &line.error {
                    Some(error) => error.clone().into(),
                    None if single && line.details.is_some() => line.reason.clone(),
                    None => line.compact_reason(),
                },
                line.warning().into(),
                line.results.as_ref().map(ResultsLine::text).unwrap_or_default().into(),
            ];
            let details = Message::join(&details.each_ref(), ", ");
            let name: String =
                line.name.as_deref().unwrap_or_default().chars().filter(|c| !c.is_control()).take(48).collect();
            [line.id.clone(), name, line.state.into(), line.worker.clone().unwrap_or_default(), details.to_string()]
        })
        .collect();
    print_table(["JOB", "NAME", "STATE", "WORKER", "DETAILS"], &rows);
    if single && let Some(line) = lines.first() {
        if let Some(m) = &line.incoming {
            println!("{} {}", m.label(), transfer(m.received, m.bytes, m.bytes_per_sec));
        }
        if let Some(spec) = &line.details {
            println!("{}", spec.request_text());
            if let Some(stats) = &line.stats {
                stats.show();
            }
        }
        for (label, value) in line.detail_rows()? {
            println!("{label} {}", crate::output::plain(value));
        }
    }
    Ok(())
}

impl Worker {
    fn exclusive(&self) -> bool {
        self.free.as_ref().is_some_and(|f| f.exclusive)
    }

    pub(super) fn display_state(&self, accepting: &'static str) -> &str {
        if self.last_seen_secs.is_none() {
            return "registered";
        }
        if !self.online {
            return "offline";
        }
        if self.capacity.is_none() {
            return match self.stats.state.as_str() {
                "ready" => "recovering",
                "" => "not accepting jobs",
                state => state,
            };
        }
        match (self.exclusive(), self.reserved) {
            (true, true) => "exclusive + reserved",
            (true, false) => "exclusive",
            (false, true) => "reserved",
            (false, false) => accepting,
        }
    }
}

pub(super) fn print_workers(workers: Vec<Worker>, json: bool) -> Result<()> {
    if json {
        println!("{}", serde_json::to_string(&workers)?);
        return Ok(());
    }
    let rows: Vec<_> = workers
        .into_iter()
        .map(|worker| {
            let status = worker.display_state("online").to_owned();
            let (cpus, ram, scratch, gpus, limits, tags) = match (worker.capacity, worker.free) {
                (Some(c), Some(f)) => (
                    format!("{}/{}", f.left.cpus, c.cpus),
                    format!("{}/{}", f.left.ram_gb, c.ram_gb),
                    match (f.left.scratch_gb, c.scratch_gb) {
                        (Some(left), Some(budget)) => format!("{left}/{budget}"),
                        _ => "-".to_owned(),
                    },
                    format!("{}/{}", f.left.devices.len(), c.devices.len()),
                    if c.enforced { "enforced" } else { "accounting only" },
                    c.display_tags(),
                ),
                _ => (String::new(), String::new(), String::new(), String::new(), "", String::new()),
            };
            [worker.name, status, cpus, ram, scratch, gpus, limits.into(), tags]
        })
        .collect();
    print_table(["WORKER", "STATE", "FREE CPU", "RAM GB", "SCRATCH GB", "FREE GPU", "LIMITS", "TAGS"], &rows);
    Ok(())
}

#[test]
fn wait_any_polls_again_if_a_worker_rejoins_during_selection() -> Result<()> {
    use crate::cluster::{End, link::Caller};

    let dir = tempfile::tempdir()?;
    fs::write(dir.path().join("server"), "server")?;
    let listener = std::os::unix::net::UnixListener::bind(dir.path().join("socket"))?;
    let server = thread::spawn(move || -> Result<()> {
        let job = Job {
            id: "job".into(),
            server: "server".into(),
            worker: Some("oak".into()),
            end: Some(End::exited(0)),
            canceled: false,
            spec: String::new(),
            project: String::new(),
            producers: vec![],
            devices: vec![],
        };
        for delivered in [false, true] {
            let mut caller = Caller::local(listener.accept()?.0)?;
            assert!(matches!(caller.request::<Request>(true)?.0, Request::Look { .. }));
            let mut results = vec![];
            if delivered {
                results.push(Results {
                    job: job.id.clone(),
                    list: Some(Content { hash: "0".repeat(64), size: 0 }),
                    files: 0,
                    bytes: 0,
                    report: Report::default(),
                });
            }
            caller.answer(
                &Reply::List {
                    jobs: vec![job.clone()],
                    results,
                    seen: 0,
                    workers: vec![],
                    names: vec![],
                    pending: HashMap::new(),
                    history: HashMap::new(),
                },
                &[],
            )?;
            // Initially oak was removed. It rejoins before First, then delivers.
            let mut caller = Caller::local(listener.accept()?.0)?;
            assert!(matches!(caller.request::<Request>(true)?.0, Request::First(_)));
            caller.answer(&Reply::First(delivered.then(|| job.id.clone())), &[])?;
        }
        Ok(())
    });
    let mut client = Client::sandbox(dir.path())?;
    assert_eq!(client.wait(vec!["job".into()], true, Some(5), true, false)?, 0);
    server.join().unwrap()
}

#[test]
fn preferred_worker_explains_the_wait_for_a_warm_build() {
    let mut line = Line { state: "queued", ..Default::default() };
    line.explain(Some(Pending::Preferred("oak".into())), &[]);
    assert_eq!(line.reason.to_string(), "waiting up to 30 seconds for oak, which may have a saved build");
}

#[test]
fn raw_tail_works_with_and_without_a_final_newline() {
    for bytes in [&b"a\nb\n\xff\n"[..], b"a\nb\n\xff"] {
        assert_eq!(last_lines(bytes, 0), b"");
        assert_eq!(last_lines(bytes, 2), &bytes[2..]);
        assert_eq!(last_lines(bytes, 9), bytes);
    }
}

/// A matching worker can take this request once capacity becomes available.
#[derive(Serialize)]
struct Unavailable {
    worker: String,
    reasons: Vec<Busy>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reserved_for: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Busy {
    Exclusive,
    Reserved,
    NeedsIdle,
    Cpus,
    Ram,
    Scratch,
    Gpus,
    NoReport,
}

impl Unavailable {
    fn new(worker: &Worker, request: &crate::cluster::placement::Request) -> Self {
        let mut reasons = Vec::new();
        if worker.exclusive() {
            reasons.push(Busy::Exclusive);
        }
        if worker.reserved {
            reasons.push(Busy::Reserved);
        }
        if reasons.is_empty() {
            reasons.push(match worker.free.as_ref().map(|f| &f.left) {
                None => Busy::NoReport,
                Some(_) if request.exclusive => Busy::NeedsIdle,
                Some(c) if c.cpus < request.cpus => Busy::Cpus,
                Some(c) if c.ram_gb < request.ram_gb => Busy::Ram,
                Some(c) if c.scratch_gb.is_some_and(|gb| gb < request.scratch_gb) => Busy::Scratch,
                Some(_) => Busy::Gpus,
            });
        }
        Self { worker: worker.name.clone(), reasons, reserved_for: worker.reserved_for.clone() }
    }

    fn explanation(&self) -> String {
        let mut reasons = self
            .reasons
            .iter()
            .map(|reason| match reason {
                Busy::Exclusive => "exclusive job assigned",
                Busy::Reserved => "reserved for an earlier job",
                Busy::NeedsIdle => "--exclusive needs an idle worker",
                Busy::Cpus => "not enough free CPUs",
                Busy::Ram => "not enough free RAM",
                Busy::Scratch => "not enough free scratch space",
                Busy::Gpus => "not enough free matching GPUs",
                Busy::NoReport => "free capacity unknown",
            })
            .collect::<Vec<_>>()
            .join(", ");
        if let Some(id) = &self.reserved_for {
            reasons.push_str(&format!(" ({id})"));
        }
        format!("{}: {reasons}", self.worker)
    }
}

#[derive(Serialize)]
pub(super) struct Preview<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) error: Option<String>,
    pub(super) image: Option<String>,
    pub(super) image_bytes: Option<u64>,
    pub(super) dependency_bytes: Option<u64>,
    pub(super) mounts: Vec<String>,
    pub(super) pending: Option<Pending>,
    pub(super) after: Vec<After>,
    pub(super) resolved_after: Vec<After>,
    resources: &'a crate::cluster::placement::Request,
    files: usize,
    bytes: u64,
    #[serde(skip)]
    online: bool,
    matching_workers: Vec<String>,
    available_workers: Vec<String>,
    unavailable_workers: Vec<Unavailable>,
    mismatches: Vec<String>,
}

impl<'a> Preview<'a> {
    pub(super) fn new(
        resources: &'a crate::cluster::placement::Request,
        tree: &crate::cluster::files::Tree,
        workers: Vec<Worker>,
    ) -> Self {
        let mut info = Self {
            pending: None,
            image: None,
            image_bytes: None,
            dependency_bytes: None,
            mounts: Vec::new(),
            after: Vec::new(),
            resolved_after: Vec::new(),
            error: None,
            resources,
            files: tree.files().count(),
            bytes: tree.bytes(),
            online: workers.iter().any(|w| w.online),
            matching_workers: vec![],
            available_workers: vec![],
            unavailable_workers: vec![],
            mismatches: vec![],
        };
        for worker in workers {
            let name = &worker.name;
            let reason = match &worker.capacity {
                _ if worker.last_seen_secs.is_none() => "registered, no report since server startup".into(),
                _ if !worker.online => "offline".to_owned(),
                None => crate::output::plain(worker.display_state("online")),
                Some(c) if !worker.matches(resources) => {
                    if resources.worker.as_ref().is_some_and(|wanted| wanted != name) {
                        "different worker requested".into()
                    } else if let Some(tag) = resources.tags.iter().find(|t| !c.tags.contains(*t)) {
                        format!("missing tag {tag}")
                    } else if c.cpus < resources.cpus {
                        format!("offers {}, job requires {}", counted(c.cpus, "CPU"), resources.cpus)
                    } else if c.ram_gb < resources.ram_gb {
                        format!("offers {} GB RAM, job requires {} GB", c.ram_gb, resources.ram_gb)
                    } else if c.scratch_gb.is_some_and(|gb| gb < resources.scratch_gb) {
                        "insufficient scratch space".into()
                    } else {
                        format!("offers {}, job requires {}", c.gpu_offer(), resources.gpu_request())
                    }
                }
                Some(_) => {
                    info.matching_workers.push(name.clone());
                    if worker.free.as_ref().is_some_and(|f| f.allocate(name, resources).is_some()) {
                        info.available_workers.push(name.clone());
                    } else {
                        info.unavailable_workers.push(Unavailable::new(&worker, resources));
                    }
                    continue;
                }
            };
            info.mismatches.push(format!("{name}: {reason}"));
        }
        info
    }

    pub(super) fn problem(&self) -> Option<String> {
        if !self.matching_workers.is_empty() {
            return None;
        }
        Some(if !self.online {
            "No worker online".into()
        } else {
            format!("No online worker matches ({})", self.mismatches.join(", "))
        })
    }

    pub(super) fn show(&self, json: bool) -> Result<()> {
        if json {
            println!("{}", serde_json::to_string(self)?);
        } else {
            println!(
                "Local inputs: {}, {}. {}, {} GB RAM, {} GB scratch, {}.",
                counted(self.files, "regular file"),
                size(self.bytes),
                counted(self.resources.cpus, "CPU"),
                self.resources.ram_gb,
                self.resources.scratch_gb,
                self.resources.gpu_request()
            );
            if let Some(image) = &self.image {
                println!("Image {image}");
            }
            let estimate = |bytes: Option<u64>| bytes.map_or_else(|| "unknown".to_owned(), size);
            println!(
                "Estimated downloads before cache savings    Local inputs {}, dependencies {}, image {}",
                size(self.bytes),
                estimate(self.dependency_bytes),
                estimate(self.image_bytes)
            );
            for mount in &self.mounts {
                println!("Mount {}", crate::output::plain(mount));
            }
            for (requested, resolved) in self.after.iter().zip(&self.resolved_after) {
                let source = format!("After {}", dependency(requested, resolved));
                if let Some(name) = requested.target() {
                    println!("{source} → input/{name}");
                } else {
                    println!("{source} succeeds");
                }
            }
            match &self.pending {
                Some(Pending::Blocked(id)) => {
                    println!("Blocked by job {id}. Resubmit {id} to unblock this job.")
                }
                Some(Pending::Removed(id)) => {
                    println!("Blocked by job {id}. The assigned worker was removed. Resubmit {id} to unblock this job.")
                }
                Some(Pending::Waiting(id)) => println!("Waiting for job {id}."),
                _ => {}
            }
            let names = |workers: &[String]| if workers.is_empty() { "none".into() } else { workers.join(", ") };
            println!("Matching workers: {}", names(&self.matching_workers));
            println!("Available workers: {}", names(&self.available_workers));
            for worker in &self.unavailable_workers {
                println!("{}", crate::output::plain(worker.explanation()));
            }
            for reason in &self.mismatches {
                println!("{reason}");
            }
        }
        Ok(())
    }
}

#[test]
fn previews_use_remaining_capacity_even_when_the_waiting_job_id_is_hidden() {
    use crate::cluster::placement::Capacity;
    let capacity = Capacity { cpus: 2, ram_gb: 8, ..Default::default() };
    let request = Default::default();
    let mut worker = Worker {
        name: "oak".into(),
        online: true,
        last_seen_secs: Some(0),
        free: Some(capacity.free()),
        capacity: Some(capacity),
        reserved: true,
        ..Default::default()
    };
    let preview = |w| Preview::new(&request, &Default::default(), vec![w]);
    worker.free.as_mut().unwrap().reserve(&request);
    assert_eq!(preview(worker.clone()).available_workers, ["oak"]);
    worker.free.as_mut().unwrap().hold(&request, &[]);
    let hidden = preview(worker.clone());
    assert_eq!(hidden.matching_workers, ["oak"]);
    assert!(hidden.available_workers.is_empty() && hidden.mismatches.is_empty() && hidden.problem().is_none());
    assert_eq!(hidden.unavailable_workers[0].explanation(), "oak: reserved for an earlier job");
    let json = serde_json::to_value(&hidden).unwrap();
    assert!(json["unavailable_workers"][0].get("reserved_for").is_none());

    worker.reserved_for = Some("build".into());
    worker.free.as_mut().unwrap().hold(&crate::cluster::placement::Request { exclusive: true, ..request.clone() }, &[]);
    let both = preview(worker);
    assert!(both.unavailable_workers[0].explanation().contains("build"));
    let json = serde_json::to_value(&both).unwrap();
    assert_eq!(json["unavailable_workers"][0]["reserved_for"], "build");
    assert_eq!(json["unavailable_workers"][0]["reasons"], serde_json::to_value(["exclusive", "reserved"]).unwrap());
}
