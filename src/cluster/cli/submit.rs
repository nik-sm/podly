use super::*;
use crate::cluster::runtime::Direct;

// A project socket fixes the project even when the caller changes directory.
// Undo just the sandbox mount prefix on the canonical worktree path.
fn worktree_id(path: &Path, sandbox: bool) -> String {
    if !sandbox {
        return project_id(path);
    }
    match path.strip_prefix(crate::config::SANDBOX_WORKSPACES) {
        Ok(relative) => project_id(&Path::new("/").join(relative)),
        Err(_) => format!("sandbox:{}", project_id(path)),
    }
}

#[test]
fn worktree_identity_removes_one_mount_prefix_only_for_sandbox_paths() {
    let host = |path: &str| worktree_id(Path::new(path), false);
    let sandbox = |path: &str| worktree_id(Path::new(path), true);
    assert_eq!(host("/workspaces/project"), sandbox("/workspaces/workspaces/project"));
    assert_ne!(host("/workspaces/project"), host("/project"));
    assert_ne!(host("/tmp/project"), sandbox("/tmp/project"));
    assert_ne!(sandbox("/workspaces/tmp/project"), sandbox("/tmp/project"));
}

impl Client {
    pub(super) fn queue(&mut self, old: Option<String>, options: Submission) -> Result<i32> {
        let id = if let Some(value) = &options.id {
            let (id, origin) =
                value.split_once('@').context("repeat the full --id JOB_ID@SERVER_ID from the original error")?;
            crate::cluster::check_id(id)?;
            ensure!(
                origin == self.0.server,
                "job {id} belongs to another server and may already have run. Check the job status on the original server"
            );
            id.to_owned()
        } else {
            names::job_id()?
        };
        if let Some(folder) = &options.collect {
            is_new(folder)?;
        }
        if let Some(id) = &old
            && self.lookup(id)?.state == "lost"
        {
            notice(format_args!("job {id} may still run on its original worker"));
        }
        let mut spec = Spec {
            project: current_project()?,
            replaces: old,
            name: options.name,
            resources: options.resources,
            timeout: options.time_limit,
            after: options.after,
            required: options.required,
            ..Default::default()
        };
        if let Some(label) = options.image {
            let Reply::ImageId(id) = self.ask(&Request::Resolve { project: spec.project.clone(), label })?.0 else {
                bail!("unexpected server response to image lookup")
            };
            spec.image = Some(id);
        }
        for path in &mut spec.required {
            *path = path.trim_start_matches("./").to_owned();
            ensure!(crate::cluster::after::relative(path), "--require-output expects a file path relative to output/");
            if let Some(relative) = path.strip_prefix("output/") {
                notice(format_args!(
                    "--require-output {path} checks output/{path}. For {path}, use --require-output {relative}"
                ));
            }
        }
        for variable in options.env {
            let (key, value) = variable.split_once('=').context("use --env NAME=VALUE")?;
            container::check_variable(key)?;
            spec.env.insert(key.into(), value.into());
        }
        let mut capture = Capture::default();

        spec.runtime.mounts = options.mounts;
        spec.runtime.shm_size = options.shm_size;
        let args = options.arguments;
        match (options.script, options.cmd, options.entrypoint) {
            (Some(path), None, None) if path != Path::new("-") => {
                let program = sources::script(&path, &mut capture)?;
                spec.runtime.direct = Some(Direct { program: Some(program), args });
                if spec.name.is_none() {
                    spec.name = path.file_stem().and_then(|n| n.to_str()).map(str::to_owned);
                }
            }
            (None, None, Some(path)) => {
                ensure!(
                    path == "default" || path.starts_with('/'),
                    "--entrypoint requires an absolute path or default"
                );
                spec.runtime.direct = Some(Direct { program: (path != "default").then_some(path), args });
            }
            (Some(_), None, None) => {
                ensure!(args.is_empty(), "arguments after -- require a script file or --entrypoint");
                spec.script = std::io::read_to_string(stdin())?;
            }
            (None, Some(cmd), None) => spec.script = cmd,
            _ => bail!("specify a script, --cmd or --entrypoint"),
        }
        spec.bash = spec.runtime.direct.is_none();
        ensure!(!spec.bash || !spec.script.trim().is_empty(), "the shell command cannot be blank");
        spec.runtime.check()?;
        if spec.runtime.mounts.iter().any(|mount| mount.starts_with("worktree:")) {
            ensure!(options.worktree.is_some(), "--mount worktree:/path requires --worktree DIR");
        }
        if spec.name.is_none() {
            spec.name =
                spec.command_text()?.lines().find(|s| !s.trim().is_empty()).map(|s| s.chars().take(128).collect());
        }
        for path in &options.input {
            sources::input(path, &mut capture)?;
        }
        if let Some(name) = options.incremental {
            ensure!(!name.is_empty(), "--incremental requires a workspace name");
            let dir = options.worktree.as_ref().context("--incremental needs --worktree DIR")?;
            let worktree = worktree_id(&dir.canonicalize()?, self.0.token.is_empty());
            spec.incremental = Some(crate::cluster::workspace::Workspace { name, worktree });
        }
        if let Some(dir) = &options.worktree {
            for path in sources::worktree(dir, &options.exclude, &mut capture)? {
                notice(format_args!("skipped nested Git repository {path}"));
            }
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
        ensure!(spec.resources.tags.iter().all(|t| !t.trim().is_empty()), "a job tag cannot be empty");
        spec.resources.check()?;
        crate::cluster::after::check_names(&spec.after, &capture.tree)?;
        let retry = options.id.is_some() && self.lookup(&id).is_ok();
        if !retry || options.dry_run {
            let resources = spec.resources.clone();
            let mut info = inspect::Preview::new(&resources, &capture.tree, self.workers()?);
            if let Some(reason) = info.problem() {
                if options.force {
                    eprintln!("Warning: {reason}. The job may wait indefinitely.");
                } else {
                    let message = format!("{reason}. Use --force only if you expect a matching worker.");
                    ensure!(options.dry_run, "{message}");
                    eprintln!("{message}");
                    info.error = Some(message);
                }
            }
            if options.dry_run {
                info.after = spec.after.clone();
                info.mounts = spec.runtime.mounts.clone();
                self.submit(&id, spec, capture, Some(&mut info))?;
                info.show(options.json)?;
                return Ok(i32::from(info.error.is_some()));
            }
        }
        self.submit(&id, spec, capture, None)?;
        drop(command);
        if options.wait || options.collect.is_some() && options.json {
            if options.quiet {
                println!("{id}");
                stdout().flush()?;
            } else {
                eprintln!("{id}");
            }
        } else if options.json {
            println!("{}", serde_json::to_string(&Response { id: Some(id.clone()), error: None })?);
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

    /// Send what the server does not have, and then the job. The server only
    /// accepts a job if it has all its files.
    fn submit(
        &mut self,
        id: &str,
        mut spec: Spec,
        mut capture: Capture,
        preview: Option<&mut inspect::Preview<'_>>,
    ) -> Result<()> {
        let list = (!capture.tree.0.is_empty()).then(tempfile::NamedTempFile::new).transpose()?;
        spec.input = list.as_ref().map(|file| capture.save(file.path())).transpose()?;
        let spec = serde_json::to_string(&spec)?;
        let request =
            Request::Submit { preview: preview.is_some(), server: self.0.server.clone(), job: id.into(), spec };
        if let Some(info) = preview {
            let Reply::Preview { image, image_bytes, dependency_bytes, pending, resolved_after } =
                self.ask(&request)?.0
            else {
                bail!("unexpected server response to submission preview")
            };
            info.image = image;
            info.image_bytes = image_bytes;
            info.dependency_bytes = dependency_bytes;
            info.pending = pending;
            info.resolved_after = resolved_after;
            return Ok(());
        }
        let mut upload = Upload::new(capture);
        for attempt in 0..=5 {
            match ask(&mut self.0, &request, &[]) {
                Err(e) if e.is::<crate::cluster::link::Unanswered>() => {
                    bail!(
                        "{e:#}. Submission of job {id} is uncertain. Check podly cluster status {id}, or repeat the same command with --id {id}@{}",
                        self.0.server
                    );
                }
                Err(e) => return Err(e),
                Ok((Reply::Refused(why), _)) => bail!("{why}"),
                Ok((Reply::Submitted(pending), _)) => {
                    if let Some(reason) = pending.and_then(|p| p.blocker()) {
                        notice(format_args!("job {id} is {reason}"));
                    }
                    return Ok(());
                }
                Ok((Reply::Missing, _)) if attempt < 5 => self.send(&mut upload)?,
                Ok((Reply::Missing, _)) => break,
                _ => bail!("unexpected server response to job submission"),
            }
        }
        bail!("the server still reports missing input files for job {id} after five upload attempts")
    }

    pub(super) fn send(&mut self, upload: &mut Upload) -> Result<()> {
        upload.compare(|files| have(&mut self.0, files))?;
        let mut progress = Progress::new("sending", upload.missing());
        while !upload.is_done() {
            upload.step(|parts, bytes| match call(&mut self.0, &Request::Put(parts), bytes)?.0 {
                Reply::Have(sizes) => Ok(sizes),
                Reply::Full => {
                    bail!("server disk is almost full. Free space on the server before uploading more files")
                }
                _ => bail!("unexpected server response to file upload"),
            })?;
            progress.left(upload.missing());
        }
        Ok(())
    }
}
