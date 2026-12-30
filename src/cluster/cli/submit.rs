use super::*;

impl Client {
    pub(super) fn queue(&mut self, old: Option<String>, options: Submission) -> Result<i32> {
        let id = if let Some(value) = &options.id {
            let (id, origin) =
                value.split_once('@').context("repeat the full --id JOB_ID@SERVER_ID from the original error")?;
            crate::cluster::check_id(id)?;
            ensure!(
                origin == self.0.server,
                "job {id} was submitted to another server and may have run there. Check the original server"
            );
            id.to_owned()
        } else {
            names::job_id()?
        };
        if let Some(folder) = &options.collect {
            is_new(folder)?;
        }
        let mut spec = if let Some(id) = &old {
            let Reply::List { jobs, results, workers, names, .. } = self.ask(&Request::Look { job: id.clone() })?.0
            else {
                bail!("unexpected answer")
            };
            let job = jobs.into_iter().next().context("unknown job")?;
            let mut spec: Spec =
                serde_json::from_str(&job.spec).context("the original job settings are no longer available")?;
            if spec.input.is_some() && results.first().is_some_and(|r| r.list.is_none()) {
                ensure!(
                    options.worktree.is_some() || !options.input.is_empty() || options.script.is_some(),
                    "the original inputs were deleted. Supply --worktree or --input"
                );
                notice(format_args!("the original inputs were deleted. Using only the supplied files"));
                spec.input = None;
            }
            let line = self.describe(job, results.into_iter().next(), &workers, &names);
            if line.state == "lost" {
                notice(format_args!("job {id} may still run on its original worker"));
            }
            spec
        } else {
            Spec::default()
        };
        if old.is_none() {
            spec.project = project_id(&crate::config::WorkspaceLocation::locate(&std::env::current_dir()?).ws);
        }
        if let Some(label) = options.image {
            let Reply::ImageId(id) = self.ask(&Request::Resolve { project: spec.project.clone(), label })?.0 else {
                bail!("unexpected answer")
            };
            spec.image = Some(id);
        }
        spec.replaces = old;
        options.resources.apply(&mut spec.resources);
        if options.time_limit.is_some() {
            spec.timeout = options.time_limit;
        }
        if !options.after.is_empty() {
            spec.after = options.after;
        }
        if !options.required.is_empty() {
            spec.required = options.required;
        }
        for path in &spec.required {
            ensure!(crate::cluster::after::relative(path), "expected a file name relative to output/");
        }
        for variable in options.env {
            let (key, value) = variable.split_once('=').context("use --env NAME=VALUE")?;
            container::check_variable(key)?;
            spec.env.insert(key.into(), value.into());
        }
        let mut capture = Capture::default();

        if !options.mounts.is_empty() {
            spec.runtime.mounts = options.mounts;
        }
        if options.shm_size.is_some() {
            spec.runtime.shm_size = options.shm_size;
        }
        let direct = options.entrypoint.is_some() || options.image_entrypoint;
        let changed_command = direct || options.script.is_some() || options.cmd.is_some();
        if let Some(name) = options.name {
            spec.name = Some(name);
            spec.automatic_name = false;
        } else if spec.name.is_none() || changed_command && spec.automatic_name {
            spec.name = None;
            spec.automatic_name = true;
        }
        if changed_command {
            spec.command_file = false;
        }
        if direct {
            ensure!(
                !(options.image_entrypoint && options.entrypoint.is_some())
                    && options.cmd.is_none()
                    && options.script.is_none(),
                "select a single command or entrypoint"
            );
            spec.bash = false;
            spec.script.clear();
            spec.runtime.direct =
                Some(crate::cluster::runtime::Direct { program: options.entrypoint, args: options.arguments });
        } else {
            ensure!(options.arguments.is_empty(), "arguments after -- need --entrypoint or --image-entrypoint");
            if options.cmd.is_some() || options.script.is_some() {
                spec.runtime.direct = None;
            }
        }
        spec.runtime.check()?;
        match (options.cmd, options.script) {
            (Some(cmd), None) => {
                spec.bash = true;
                spec.script = cmd;
            }
            (None, Some(path)) if path == Path::new("-") => {
                spec.bash = true;
                spec.script = std::io::read_to_string(stdin())?;
            }
            (None, Some(path)) => {
                spec.script = sources::script(&path, &mut capture)?;
                spec.bash = false;
                if spec.name.is_none() {
                    spec.name = path.file_stem().and_then(|n| n.to_str()).map(str::to_owned);
                }
            }
            (None, None) if direct || spec.replaces.is_some() => {}
            _ => bail!("submit a script or use --cmd"),
        }
        ensure!(!spec.bash || spec.command_file || !spec.script.trim().is_empty(), "the shell command cannot be blank");
        if spec.name.is_none() {
            spec.name =
                spec.command_text()?.lines().find(|s| !s.trim().is_empty()).map(|s| s.chars().take(128).collect());
        }
        for path in &options.input {
            sources::input(path, &mut capture)?;
        }
        if let Some(name) = options.incremental {
            ensure!(!name.is_empty(), "provide a workspace name");
            let dir = options.worktree.as_ref().context("--incremental needs --worktree DIR")?;
            spec.incremental =
                Some(crate::cluster::workspace::Workspace { name, worktree: project_id(&dir.canonicalize()?) });
        }
        if let Some(dir) = &options.worktree {
            if spec.replaces.is_some() && options.exclude.is_empty() {
                notice(format_args!(
                    "refreshing the worktree without exclusions. Repeat --exclude for each path to omit"
                ));
            }
            if let Some(space) = &mut spec.incremental {
                space.worktree = project_id(&dir.canonicalize()?);
            }
            for path in sources::worktree(dir, &options.exclude, &mut capture)? {
                notice(format_args!("left out {path}, which is a repository of its own"));
            }
        }
        if let Some(input) = &spec.input {
            self.inherit(input, &mut capture, options.worktree.is_some())?;
        }
        if changed_command {
            capture.tree.0.remove("command");
        }
        let mut command = None;
        if spec.bash && spec.script.len() > 64 * 1024 {
            let mut file = tempfile::NamedTempFile::new()?;
            file.write_all(spec.script.as_bytes())?;
            capture.add(vec![("command".into(), file.path().to_owned())])?;
            command = Some(file);
            spec.command_file = true;
            spec.script.clear();
        }
        ensure!(
            !spec.command_file || capture.tree.0.contains_key("command"),
            "the original command is missing. Supply --cmd or a script"
        );
        ensure!(spec.resources.tags.iter().all(|t| !t.trim().is_empty()), "a job tag cannot be empty");
        spec.resources.check()?;
        crate::cluster::after::check_names(&spec.after, &capture.tree)?;
        let retry = options.id.is_some() && self.lookup(&id).is_ok();
        if !retry || options.dry_run {
            let resources = spec.resources.clone();
            let mut info = inspect::Preview::new(&resources, &capture.tree, self.workers()?);
            let problem = info.problem();
            if options.dry_run {
                info.pending = self.submit(&id, spec, capture, true)?;
                info.show(options.json)?;
                if let Some(reason) = problem {
                    eprintln!("{reason}. Use --force to queue anyway.");
                    return Ok(i32::from(!options.force));
                }
                return Ok(0);
            }
            if let Some(reason) = problem {
                if !options.force {
                    eprintln!("{reason}. Use --force to queue anyway.");
                    return Ok(1);
                }
                eprintln!("Warning: {reason}. The job may wait indefinitely.");
            }
        }
        self.submit(&id, spec, capture, false)?;
        drop(command);
        if options.wait || options.collect.is_some() && options.json {
            if options.quiet {
                println!("{id}");
                stdout().flush()?;
            } else {
                eprintln!("{id}");
            }
        } else if options.json {
            println!("{}", serde_json::to_string(&Response { id: id.clone(), error: None })?);
        } else {
            println!("{id}");
        }
        if options.wait {
            return self.wait(vec![id], false, options.timeout, options.json, options.quiet);
        }
        if let Some(folder) = options.collect {
            stdout().flush()?;
            return self.collect(&id, &folder, &[], options.timeout, options.json);
        }
        Ok(0)
    }

    /// Only fetch the manifest. Unchanged files stay on the server.
    fn inherit(&mut self, list: &Content, capture: &mut Capture, worktree: bool) -> Result<()> {
        let dir = tempfile::tempdir()?;
        let store = Files::open(dir.path(), false)?;
        if have(&mut self.0, vec![list.clone()])? != [list.size] {
            ensure!(
                worktree || !capture.tree.0.is_empty(),
                "the original inputs are missing. Supply --worktree or --input"
            );
            notice(format_args!("the original inputs are missing. Using only the supplied files"));
            return Ok(());
        }
        download(
            vec![(list.clone(), 0)],
            |parts| Ok(self.ask(&Request::Get(parts))?.1),
            |part, bytes| store.put(std::slice::from_ref(part), bytes).map(|_| ()),
        )
        .context("cannot get the original inputs")?;
        let mut tree = store.tree(list)?;
        tree.0.retain(|name, _| {
            if name == "worktree" || name.starts_with("worktree/") {
                return !worktree;
            }
            let target = name.split('/').nth(1);
            target.is_none_or(|n| !capture.tree.0.contains_key(&format!("input/{n}")))
        });
        capture.tree.0.extend(tree.0);
        Ok(())
    }

    /// Send what the server does not have, and then the job. The server only
    /// accepts a job if it has all its files.
    fn submit(
        &mut self,
        id: &str,
        mut spec: Spec,
        mut capture: Capture,
        preview: bool,
    ) -> Result<Option<crate::cluster::after::Pending>> {
        let list = tempfile::NamedTempFile::new()?;
        spec.input = if capture.tree.0.is_empty() { None } else { Some(capture.save(list.path())?) };
        let spec = serde_json::to_string(&spec)?;
        let request = Request::Submit { preview, server: self.0.server.clone(), job: id.into(), spec };
        if preview {
            let Reply::Preview(pending) = self.ask(&request)?.0 else { bail!("unexpected answer") };
            return Ok(pending);
        }
        let mut upload = Upload::new(capture);
        for _ in 0..5 {
            match ask(&mut self.0, &request, &[]) {
                Err(e) if e.is::<crate::cluster::link::Unanswered>() => {
                    bail!(
                        "{e:#}. Submission of job {id} is uncertain. Check podly cluster status {id}, or repeat the same command with --id {id}@{}",
                        self.0.server
                    );
                }
                Err(e) => return Err(e),
                Ok((Reply::Refused(why), _)) => bail!("{why}"),
                Ok((Reply::Done, _)) => return Ok(None),
                Ok((Reply::Missing, _)) => {}
                _ => bail!("unexpected answer"),
            }
            self.send(&mut upload)?;
        }
        bail!("the server keeps losing the files of this job")
    }

    pub(super) fn send(&mut self, upload: &mut Upload) -> Result<()> {
        upload.compare(|files| have(&mut self.0, files))?;
        let mut progress = Progress::new("sending", upload.missing());
        while !upload.is_done() {
            upload.step(|parts, bytes| match call(&mut self.0, &Request::Put(parts), bytes)?.0 {
                    Reply::Have(sizes) => Ok(sizes),
                    Reply::Full => bail!(
                        "the disk of the server is almost full. Free some space, for example with `podly cluster cleanup ID`"
                    ),
                    _ => bail!("unexpected answer"),
                })?;
            progress.left(upload.missing());
        }
        Ok(())
    }
}
