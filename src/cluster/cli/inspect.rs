//! Inspect the server's current records. Waiting never modifies the job.
use super::*;
use crate::cluster::after::{After, Pending};

impl crate::cluster::placement::Capacity {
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

impl Spec {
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
        format!("After {original}")
    } else {
        format!("After {original} (resolved to {})", String::from(resolved.clone()))
    }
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
            self.finished_at = info.finished_at;
            self.replaced_by = info.replaced_by;
            self.resolved_after = info.resolved_after;
        }
    }

    pub(super) fn warning(&self) -> &'static str {
        if self.invalidated { "worker removed. This job cannot satisfy --after" } else { "" }
    }

    pub(super) fn detail_rows(&self) -> Result<Vec<String>> {
        let Some(spec) = &self.details else { return Ok(Vec::new()) };
        let r = &spec.resources;
        let mut rows = vec![format!(
            "{}, {} GB RAM, {}, {} GB scratch",
            counted(r.cpus, "CPU"),
            r.ram_gb,
            counted(r.gpus, "GPU"),
            r.scratch_gb
        )];
        if let Some(worker) = &r.worker {
            rows.push(format!("Required worker {worker}"));
        }
        for tag in &r.tags {
            rows.push(format!("Required tag {tag}"));
        }
        if let Some(model) = &r.gpu_model {
            rows.push(format!("GPU model {model}"));
        }
        if let Some(gb) = r.gpu_memory_gb {
            rows.push(format!("Minimum memory per GPU {gb} GB"));
        }
        if r.exclusive {
            rows.push("Exclusive use of the worker".into());
        }
        if let Some(image) = &spec.image {
            rows.push(format!("Image {image}"));
        }
        if let Some(build) = &spec.incremental {
            rows.push(format!("Workspace {}", build.name));
        }
        if let Some(old) = &spec.replaces {
            rows.push(format!("Replaces {old}"));
        }
        if let Some(next) = &self.replaced_by {
            rows.push(format!("Replaced by {next}"));
        }
        rows.extend(spec.after.iter().zip(&self.resolved_after).map(|(a, b)| dependency(a, b)));
        rows.push(format!("Command {}", spec.command_text()?));
        Ok(rows)
    }

    pub(super) fn explain(&mut self, pending: Option<Pending>, workers: &[Worker]) {
        if self.state != "queued" {
            return;
        }
        match pending {
            Some(Pending::Preferred(worker)) => {
                self.reason = format!("waiting up to 30 seconds for the previous build on {worker}");
            }
            Some(Pending::Waiting(by)) => {
                self.state = "waiting";
                self.reason = format!("waiting for {by}");
                self.waiting_for = Some(by);
            }
            Some(pending) => {
                if let Some(reason) = pending.blocker() {
                    self.state = "blocked";
                    self.reason = reason;
                }
            }
            None => {
                let Some(spec) = &self.details else { return };
                let fits = |w: &Worker| {
                    w.online
                        && w.capacity.as_ref().is_some_and(|c| c.free().allocate(&w.name, &spec.resources).is_some())
                };
                self.reason =
                    if let Some(w) = workers.iter().find(|w| w.online && w.reserved_for.as_ref() == Some(&self.id)) {
                        format!("reserving capacity on {}", w.name)
                    } else if !workers.iter().any(|w| w.online) {
                        self.unmatched = true;
                        "no worker online".into()
                    } else if !workers.iter().any(fits) {
                        self.unmatched = true;
                        "no online worker offers the requested resources".into()
                    } else {
                        "waiting for capacity or earlier jobs".into()
                    };
                if let Some(name) = &spec.resources.worker {
                    self.reason.push_str(&format!(" (requested worker {name})"));
                }
            }
        }
    }

    fn code(&self) -> Option<i32> {
        match self.state {
            "succeeded" => Some(0),
            // The worker may append stdout and stderr diagnostics.
            "failed" if self.reason.split(", ").next() != Some("canceled") => Some(1),
            "failed" | "not started" | "lost" => Some(2),
            _ => None,
        }
    }
}

impl Client {
    pub(super) fn workers(&mut self) -> Result<Vec<Worker>> {
        let Reply::Workers(workers) = self.ask(&Request::Workers)?.0 else { bail!("unexpected answer") };
        Ok(workers)
    }

    pub(super) fn lookup(&mut self, id: &str) -> Result<Line> {
        Ok(self.lookup_until(id, None)?.0)
    }

    pub(super) fn lookup_until(&mut self, id: &str, deadline: Option<Instant>) -> Result<(Line, Option<Results>)> {
        let Reply::List { jobs, results, workers, names, mut pending, mut history, .. } =
            self.read_until(Request::Look { job: id.into() }, deadline)?.0
        else {
            bail!("unexpected answer")
        };
        let job = jobs.into_iter().next().context("unknown job")?;
        let result = results.into_iter().next();
        let line = self.describe(job, result.clone(), &workers, &names, &mut pending, &mut history);
        Ok((line, result))
    }

    pub(super) fn status_line(&mut self, id: &str, deadline: Option<Instant>) -> Result<Line> {
        let (mut line, _) = self.lookup_until(id, deadline)?;
        // The server visits shared dependencies once, so the named producer
        // may itself be waiting. Keep the same deadline across all lookups.
        let mut seen = std::collections::HashSet::new();
        while let Some(by) = line.waiting_for.take()
            && seen.insert(by.clone())
            && let Ok((producer, _)) = self.lookup_until(&by, deadline)
        {
            if producer.unmatched {
                line.unmatched = true;
                line.reason = format!("waiting for {by} ({})", producer.reason);
                break;
            }
            line.waiting_for = producer.waiting_for;
        }
        Ok(line)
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
                let mut line = match self.status_line(id, deadline) {
                    Ok(line) => line,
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
                    // Lost jobs have no recorded completion.
                    Ok((Reply::First(None), _)) => lines
                        .iter()
                        .filter(|l| l.state == "lost")
                        .map(|l| l.id.clone())
                        .min()
                        .context("missing completion")?,
                    Err(_) if expired() => break 124,
                    Err(e) => {
                        eprintln!("podly: {e:#}");
                        break 3;
                    }
                    _ => bail!("unexpected answer"),
                };
                let winner = lines.iter_mut().find(|l| l.id == id).context("unknown completion")?;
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
                let code = winner.code().context("job has no outcome")?;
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
            eprintln!("Wait timed out. The jobs are unchanged.");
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
                Some("log delivery is incomplete or unconfirmed. The results are not on this server")
            } else if let Some(r) = &line.results
                && (r.problem == crate::cluster::server::INCOMPLETE_LOGS
                    || crate::cluster::transfer::missing_log(&r.problem, stream))
            {
                Some(r.problem.as_str())
            } else {
                None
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
                if line.reason.contains("omitted") {
                    eprintln!("{}", line.reason);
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
            let results = line.results.as_ref().map(ResultsLine::text).unwrap_or_default();
            let details: Vec<_> = [
                if line.selected == Some(true) { "selected" } else { "" },
                line.error.as_deref().unwrap_or(&line.reason),
                line.warning(),
                results.as_str(),
            ]
            .into_iter()
            .filter(|t| !t.is_empty())
            .collect();
            let name: String =
                line.name.as_deref().unwrap_or_default().chars().filter(|c| !c.is_control()).take(48).collect();
            [line.id.clone(), name, line.state.into(), line.worker.clone().unwrap_or_default(), details.join(", ")]
        })
        .collect();
    print_table(["JOB", "NAME", "STATE", "WORKER", "DETAILS"], &rows);
    if single && let Some(line) = lines.first() {
        for row in line.detail_rows()? {
            println!("{}", crate::output::plain(row));
        }
    }
    Ok(())
}

impl Worker {
    pub(super) fn online_state(&self) -> &str {
        if self.capacity.is_none() && self.stats.state == "ready" { "recovering" } else { &self.stats.state }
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
            let status = if worker.last_seen_secs.is_none() {
                "registered"
            } else if !worker.online {
                "offline"
            } else if worker.capacity.is_none() {
                worker.online_state()
            } else {
                "online"
            }
            .to_owned();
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
fn raw_tail_works_with_and_without_a_final_newline() {
    for bytes in [&b"a\nb\n\xff\n"[..], b"a\nb\n\xff"] {
        assert_eq!(last_lines(bytes, 0), b"");
        assert_eq!(last_lines(bytes, 2), &bytes[2..]);
        assert_eq!(last_lines(bytes, 9), bytes);
    }
}

#[derive(Serialize)]
pub(super) struct Preview<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) error: Option<String>,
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
            after: Vec::new(),
            resolved_after: Vec::new(),
            error: None,
            resources,
            files: tree.files().count(),
            bytes: tree.bytes(),
            online: workers.iter().any(|w| w.online),
            matching_workers: vec![],
            available_workers: vec![],
            mismatches: vec![],
        };
        for worker in workers {
            let name = &worker.name;
            let reason = match &worker.capacity {
                _ if worker.last_seen_secs.is_none() => "registered, no report since server startup".into(),
                _ if !worker.online => "offline".to_owned(),
                None => "not accepting jobs".into(),
                Some(c) if c.free().allocate(name, resources).is_none() => {
                    if resources.worker.as_ref().is_some_and(|wanted| wanted != name) {
                        "different worker requested".into()
                    } else if let Some(tag) = resources.tags.iter().find(|t| !c.tags.contains(*t)) {
                        format!("missing tag {tag}")
                    } else if c.cpus < resources.cpus {
                        format!("offers {}, need {}", counted(c.cpus, "CPU"), resources.cpus)
                    } else if c.ram_gb < resources.ram_gb {
                        format!("offers {} GB RAM, need {}", c.ram_gb, resources.ram_gb)
                    } else if c.scratch_gb.is_some_and(|gb| gb < resources.scratch_gb) {
                        "insufficient scratch space".into()
                    } else {
                        "insufficient matching GPUs".into()
                    }
                }
                Some(_) => {
                    info.matching_workers.push(name.clone());
                    if !worker.reserved && worker.free.is_some_and(|f| f.allocate(name, resources).is_some()) {
                        info.available_workers.push(name.clone());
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
                counted(self.resources.gpus, "GPU")
            );
            for (requested, resolved) in self.after.iter().zip(&self.resolved_after) {
                let source = dependency(requested, resolved);
                if let Some(name) = requested.target() {
                    println!("{source} → input/{name}");
                } else {
                    println!("{source} succeeds");
                }
            }
            match &self.pending {
                Some(Pending::Blocked(id)) => {
                    println!("Blocked by job {id}. Resubmit the failed dependency before the job can run.")
                }
                Some(Pending::Removed(id)) => {
                    println!("Blocked by job {id} because its worker was removed. Resubmit {id} to continue.")
                }
                Some(Pending::Waiting(id)) => println!("Waiting for job {id}."),
                _ => {}
            }
            let names = |workers: &[String]| if workers.is_empty() { "none".into() } else { workers.join(", ") };
            println!("Matching workers: {}", names(&self.matching_workers));
            println!("Available workers: {}", names(&self.available_workers));
            for reason in &self.mismatches {
                println!("{reason}");
            }
        }
        Ok(())
    }
}
