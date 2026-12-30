use super::*;

impl Client {
    /// Bound a read even if a server stops replying. Only the foreground
    /// thread writes files or publishes the destination directory.
    pub(super) fn read_until(&mut self, request: Request, deadline: Option<Instant>) -> Result<(Reply, Vec<u8>)> {
        let Some(end) = deadline else { return self.ask(&request) };
        let mut reader = Client(self.0.clone());
        let (send, recv) = std::sync::mpsc::channel();
        thread::spawn(move || {
            let _ = send.send(reader.ask(&request));
        });
        recv.recv_timeout(end.saturating_duration_since(Instant::now()))?
    }

    pub(super) fn collect(
        &mut self,
        id: &str,
        folder: &Path,
        only: &[String],
        timeout: Option<u32>,
        json: bool,
    ) -> Result<i32> {
        let deadline = timeout.map(|s| Instant::now() + Duration::from_secs(s.into()));
        match self.collect_until(id, folder, only, deadline, json) {
            Err(_) if deadline.is_some_and(|end| Instant::now() >= end) => {
                if json {
                    println!(
                        "{}",
                        serde_json::to_string(&Response { id: id.into(), error: Some("collection timed out".into()) })?
                    );
                }
                eprintln!("Collection timed out. The job is unchanged.");
                Ok(124)
            }
            result => result,
        }
    }

    fn collect_until(
        &mut self,
        id: &str,
        folder: &Path,
        only: &[String],
        deadline: Option<Instant>,
        json: bool,
    ) -> Result<i32> {
        let mut told = String::new();
        let (outcome, results, line) = loop {
            let Reply::List { jobs, results, workers, names, pending, mut history, .. } =
                self.read_until(Request::Look { job: id.into() }, deadline)?.0
            else {
                bail!("unexpected answer")
            };
            let (job, results) = (jobs.into_iter().next().context("unexpected answer")?, results.into_iter().next());
            if let Some(crate::cluster::after::Pending::Blocked(by)) = pending.get(id) {
                bail!("job {id} is blocked by {by}");
            }
            let outcome = job.end.as_ref().map(|end| end.outcome);
            if let Some(end) = &job.end
                && end.outcome == Outcome::NotStarted
            {
                bail!("job {id} never started. {}", end.reason);
            }
            if let (Some(outcome), Some(results)) = (outcome, &results) {
                let mut line = self.describe(job, Some(results.clone()), &workers, &names);
                line.history(&mut history);
                line.details = None;
                break (outcome, results.clone(), line);
            }
            let line = self.describe(job, results, &workers, &names);
            ensure!(line.state != "lost", "job {id} is lost, {}", line.reason);
            let state = line.results.as_ref().map(|results| results.state);
            ensure!(state != Some("lost"), "the results of job {id} are not on this server");
            // Only what is new, and no more than one line for each state.
            let text = if state == Some("moving") { "copying the results to the server".into() } else { line.reason };
            let text = if text.is_empty() { line.state.into() } else { text };
            if text != told && stderr().is_terminal() {
                notice(format_args!("job {id}: {text}"));
                told = text;
            }
            let pause = Duration::from_millis(500);
            thread::sleep(deadline.map_or(pause, |end| end.saturating_duration_since(Instant::now()).min(pause)));
            ensure!(deadline.is_none_or(|end| Instant::now() < end), "collection timed out");
        };
        ensure!(
            results.problem != crate::cluster::server::LOST_RESULTS,
            "the results of job {id} are not on this server. {}",
            results.problem
        );
        let list = results.list.with_context(|| format!("the files of job {id} are deleted"))?;
        self.fetch(&list, folder, only, deadline)?;
        if json {
            print_lines(&[line], true, true)?;
        }
        if !results.problem.is_empty() {
            notice(format_args!("job {id}: {}", results.problem));
        }
        if outcome != Outcome::Succeeded {
            notice(format_args!("job {id} did not succeed"));
        }
        Ok(i32::from(outcome != Outcome::Succeeded))
    }

    /// Get files from the server into a new folder, which appears when it is complete.
    fn fetch(&mut self, list: &Content, folder: &Path, only: &[String], deadline: Option<Instant>) -> Result<()> {
        let parent = folder.parent().filter(|parent| !parent.as_os_str().is_empty()).unwrap_or(Path::new("."));
        fs::create_dir_all(parent)?;
        let new = tempfile::Builder::new().prefix(".podly-").tempdir_in(parent)?;
        // The files go through a store of their own, which checks them.
        let store = Files::open(&new.path().join("store"), false)?;
        let mut get = |wanted: Vec<(Content, u64)>| {
            let mut left = wanted.iter().map(|(content, _)| content.size).sum();
            let mut progress = Progress::new("getting", left);
            download(
                wanted,
                |parts| Ok(self.read_until(Request::Get(parts), deadline)?.1),
                |part, bytes| {
                    left -= bytes.len() as u64;
                    progress.left(left);
                    store.put(std::slice::from_ref(part), bytes).map(|_| ())
                },
            )
        };
        get(vec![(list.clone(), 0)])?;
        let mut tree = store.tree(list)?;
        if !only.is_empty() {
            let wanted = |path: &str, name: &str| {
                path.strip_prefix(name).is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
            };
            for name in only {
                ensure!(tree.0.contains_key(name.trim_end_matches('/')), "the job left no `{name}`");
            }
            let on_the_way: Vec<_> = only.iter().map(|name| name.trim_end_matches('/')).collect();
            tree.0.retain(|path, _| on_the_way.iter().any(|name| wanted(path, name) || wanted(name, path)));
        }
        // A worker made this list. Do not follow it out of the folder.
        let outside =
            |entry: (&String, &Entry)| matches!(entry.1, Entry::Link(target) if !stays_inside(entry.0, target));
        ensure!(!tree.0.iter().any(outside), "the results have a link to something outside");
        get(store.missing(tree.contents())?)?;
        let results = new.path().join("results");
        fs::create_dir(&results)?;
        store.move_out(&tree, &results)?;
        ensure!(deadline.is_none_or(|end| Instant::now() < end), "collection timed out");
        is_new(folder)?;
        fs::rename(&results, folder).with_context(|| format!("cannot create {}", folder.display()))
    }
}
