use super::*;

impl Client {
    /// Bound a read even if a server stops replying. Only the foreground
    /// thread writes files or publishes the destination directory.
    pub(super) fn read_until(&mut self, request: Request, deadline: Option<Instant>) -> Result<(Reply, Vec<u8>)> {
        let Some(end) = deadline else { return self.ask(&request) };
        let mut reader = Client(self.0.clone());
        let (send, recv) = std::sync::mpsc::channel();
        thread::spawn(move || {
            let answer = reader.ask(&request);
            let _ = send.send((reader, answer));
        });
        let (reader, answer) = recv.recv_timeout(end.saturating_duration_since(Instant::now()))?;
        *self = reader;
        answer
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
        // Each successful lookup replaces this fallback. Never query again after a timeout.
        let mut line = Line { id: id.into(), state: "error", ..Default::default() };
        let code = match self.collect_until(&mut line, folder, only, deadline) {
            Ok(code) => code,
            Err(error) => {
                let timed_out = deadline.is_some_and(|end| Instant::now() >= end);
                line.error = Some(if timed_out {
                    "Collection timed out. Podly did not cancel the job.".to_owned()
                } else {
                    format!("{error:#}")
                });
                if timed_out { 124 } else { 1 }
            }
        };
        if json {
            print_lines(&[line], true, true)?;
        } else if let Some(message) = line.error {
            eprintln!("podly: {message}");
            if code == 124
                && let (Some(position), Some(total)) = (line.queue_position, line.queue_size)
            {
                eprintln!("podly: Last known queue position was {position} of {total}.");
            }
        } else if line.collected.is_none() {
            eprintln!("podly: job {id} {} ({})", line.state, line.compact_reason());
        }
        Ok(code)
    }

    fn collect_until(
        &mut self,
        line: &mut Line,
        folder: &Path,
        only: &[String],
        deadline: Option<Instant>,
    ) -> Result<i32> {
        is_new(folder)?;
        let mut told = String::new();
        let results = loop {
            let (status, results) = self.lookup_until(&line.id, deadline)?;
            *line = status;
            line.details = None;
            if matches!(line.state, "blocked" | "lost" | "not started")
                || (line.state == "failed" && line.results.is_none())
            {
                return Ok(if line.state == "blocked" { 5 } else { 1 });
            }
            if line.results.is_some()
                && let Some(results) = results
            {
                break results;
            }
            let id = &line.id;
            let state = line.results.as_ref().map(|results| results.state);
            ensure!(state != Some("lost"), "the results of job {id} are not on this server");
            // Only what is new, and no more than one line for each state.
            let text = match state {
                Some("moving") => "copying the results to the server".into(),
                _ if line.reason.is_empty() => line.state.into(),
                _ => line.reason.to_string(),
            };
            if text != told && stderr().is_terminal() {
                notice(format_args!("job {id}: {text}"));
                told = text;
            }
            let pause = Duration::from_millis(500);
            thread::sleep(deadline.map_or(pause, |end| end.saturating_duration_since(Instant::now()).min(pause)));
            ensure!(deadline.is_none_or(|end| Instant::now() < end), "collection timed out");
        };
        let id = &line.id;
        ensure!(
            results.report.delivery != Delivery::Lost,
            "the results of job {id} are not on this server. {}",
            results.report.problem
        );
        let list = results.list.with_context(|| format!("result files for job {id} were deleted"))?;
        line.collected = Some(self.fetch(&list, folder, only, deadline)?);
        let failed = line.state != "succeeded";
        if line.invalidated {
            notice(format_args!("job {id}: {}", line.warning()));
        }
        if !results.report.problem.is_empty() {
            notice(format_args!("job {id}: {}", results.report.problem));
        }
        if failed {
            notice(format_args!(
                "job {id} {}. {}. Copied available results to {}",
                line.state,
                line.reason,
                folder.display()
            ));
        }
        Ok(i32::from(failed || results.report.delivery == Delivery::Incomplete))
    }

    /// Get files from the server into a new folder, which appears when it is complete.
    fn fetch(
        &mut self,
        list: &Content,
        folder: &Path,
        only: &[String],
        deadline: Option<Instant>,
    ) -> Result<Collected> {
        let parent = folder.parent().filter(|parent| !parent.as_os_str().is_empty()).unwrap_or(Path::new("."));
        fs::create_dir_all(parent)?;
        let new = tempfile::Builder::new().prefix(".podly-").tempdir_in(parent)?;
        // The files go through a store of their own, which checks them.
        let store = Files::open(&new.path().join("store"), false)?;
        let mut get = |wanted: Vec<(Content, u64)>| {
            let mut left = wanted.iter().map(|(content, _)| content.size).sum();
            let mut progress = Progress::new("downloading", left);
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
            let on_the_way: Vec<_> =
                only.iter().map(|name| name.trim_start_matches("./").trim_end_matches('/')).collect();
            for &name in &on_the_way {
                ensure!(tree.0.contains_key(name), "no result at `{name}`{}", crate::cluster::after::output_hint(name));
            }
            tree.0.retain(|path, _| on_the_way.iter().any(|name| wanted(path, name) || wanted(name, path)));
        }
        // A worker made this list. Do not follow it out of the folder.
        let outside =
            |entry: (&String, &Entry)| matches!(entry.1, Entry::Link(target) if !stays_inside(entry.0, target));
        ensure!(
            !tree.0.iter().any(outside),
            "cannot verify that all symbolic links stay inside the destination directory"
        );
        get(store.missing(tree.contents())?)?;
        let results = new.path().join("results");
        fs::create_dir(&results)?;
        store.move_out(&tree, &results)?;
        let collected = Collected {
            destination: folder.to_str().map(str::to_owned),
            files: tree.files().count(),
            bytes: tree.bytes(),
        };
        ensure!(deadline.is_none_or(|end| Instant::now() < end), "collection timed out");
        publish(&results, folder)?;
        Ok(collected)
    }
}

// The destination may appear while the client downloads the files.
fn publish(results: &Path, folder: &Path) -> Result<()> {
    use rustix::fs::{CWD, RenameFlags, renameat_with};
    renameat_with(CWD, results, CWD, folder, RenameFlags::NOREPLACE)
        .with_context(|| format!("cannot create {}", folder.display()))
}

#[test]
fn collection_preserves_even_an_empty_destination_created_during_download() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let results = temp.path().join("ready");
    let folder = temp.path().join("destination");
    fs::create_dir(&results)?;
    fs::write(results.join("data"), b"complete")?;
    is_new(&folder)?;
    fs::create_dir(&folder)?;
    assert!(publish(&results, &folder).is_err());
    assert!(fs::read_dir(&folder)?.next().is_none());
    assert_eq!(fs::read(results.join("data"))?, b"complete");
    Ok(())
}
