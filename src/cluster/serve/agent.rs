//! A sandbox gets a local socket bound to a project. Never accept a project
//! identifier, a host path or a membership credential from the sandbox.
use super::*;

impl Service {
    pub(super) fn access(&self, project: Option<&str>, files: &[Content]) -> Result<Vec<bool>> {
        let Some(project) = project else { return Ok(vec![true; files.len()]) };
        let server = self.server.lock();
        let mut known =
            server.store().0.prepare_cached("SELECT EXISTS(SELECT 1 FROM project_files WHERE project=? AND hash=?)")?;
        files.iter().map(|c| Ok(known.query_row([project, &c.hash], |row| row.get(0))?)).collect()
    }

    pub(super) fn remember<'a>(&self, project: &str, files: impl Iterator<Item = &'a Content>) -> Result<()> {
        self.server.lock().store.together(|store| {
            let mut put = store.0.prepare_cached("INSERT OR IGNORE INTO project_files VALUES (?,?)")?;
            for file in files {
                put.execute([project, &file.hash])?;
            }
            Ok(())
        })
    }

    pub(super) fn check_agent(&self, project: &str, request: &Request) -> Result<()> {
        let owns = |id: &str| -> Result<()> {
            ensure!(self.server.lock().owns(project, id)?, "no job {id} in this project");
            Ok(())
        };
        match request {
            Request::Storage
            | Request::Page { .. }
            | Request::DefaultImage
            | Request::Images { .. }
            | Request::Resolve { .. }
            | Request::Publish { .. }
            | Request::OlderThan { .. }
            | Request::CleanImages { .. }
            | Request::Overview { .. }
            | Request::Workers
            | Request::List { .. }
            | Request::Have(_)
            | Request::Put(_) => {}
            Request::First(ids) => {
                for id in ids {
                    owns(id)?;
                }
            }
            Request::Get(parts) => {
                let files: Vec<_> = parts.iter().map(|p| p.content.clone()).collect();
                ensure!(
                    self.access(Some(project), &files)?.into_iter().all(|allowed| allowed),
                    "files unavailable to this project"
                );
            }
            Request::LogTail { job, .. }
            | Request::JobFiles { job, .. }
            | Request::Read { job, .. }
            | Request::Look { job }
            | Request::Cancel { job }
            | Request::Clean { job, .. } => owns(job)?,
            Request::Submit { spec, job, .. } => {
                let spec: Spec = serde_json::from_str(spec)?;
                if self.server.lock().store().get(job)?.is_some() {
                    owns(job)?;
                }
                if let Some(old) = spec.replaces {
                    owns(&old)?;
                }
                for dep in spec.after {
                    owns(&dep.job)?;
                }
            }
            _ => bail!("run this command on the server host, outside the sandbox"),
        }
        Ok(())
    }

    /// Keep aggregate capacity. Do not expose other projects' job IDs.
    pub(super) fn restrict(&self, project: &str, reply: &mut Reply) -> Result<()> {
        let workers = match reply {
            Reply::List { workers, .. } | Reply::Workers(workers) => workers,
            _ => return Ok(()),
        };
        let server = self.server.lock();
        let mine = |id: &str| server.owns(project, id).unwrap_or(false);
        for worker in workers {
            worker.open.retain(|id| mine(id));
            worker.stats.incoming.retain(|m| mine(&m.job));
            worker.moving.retain(|m| mine(&m.job));
            if worker.reserved_for.as_deref().is_some_and(|id| !mine(id)) {
                worker.reserved_for = None;
            }
        }
        Ok(())
    }
}

impl Server {
    fn owns(&self, project: &str, id: &str) -> Result<bool> {
        Ok(self.store().get(id)?.is_some_and(|job| job.project == project))
    }
}

impl Service {
    fn agents(&self) -> Result<PathBuf> {
        Ok(self.outputs.parent().context("server folder missing")?.join("agents"))
    }

    pub(super) fn restore_sockets(self: &Arc<Self>) -> Result<()> {
        let dir = self.agents()?;
        fs::create_dir_all(&dir)?;
        for item in fs::read_dir(dir)? {
            let item = item?;
            if item.file_type()?.is_dir() {
                self.open_socket(item.file_name().to_str().context("invalid project")?)?;
            }
        }
        Ok(())
    }

    pub(super) fn open_socket(self: &Arc<Self>, project: &str) -> Result<()> {
        use std::os::{
            fd::AsRawFd,
            unix::{fs::PermissionsExt, net::UnixListener},
        };
        ensure!(project.len() == 32 && project.bytes().all(|c| c.is_ascii_hexdigit()), "invalid project");
        let mut known = self.sockets.lock();
        if known.contains(project) {
            return Ok(());
        }
        let dir = self.agents()?.join(project);
        fs::create_dir_all(&dir)?;
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))?;
        fs::write(dir.join("server"), &self.key.id)?;
        // Use a short parent name even in long home directories.
        let root = File::open(&dir)?;
        let path = PathBuf::from(format!("/proc/self/fd/{}/socket", root.as_raw_fd()));
        if path.try_exists()? {
            fs::remove_file(&path)?;
        }
        let socket = UnixListener::bind(path)?;
        let service = self.clone();
        let member = Member { role: Role::Agent, id: project.into(), name: "agent".into() };
        thread::Builder::new().spawn(move || {
            for stream in socket.incoming().flatten() {
                let (service, member) = (service.clone(), member.clone());
                let _ = thread::Builder::new().spawn(move || -> Result<()> {
                    let mut caller = Caller::local(stream)?;
                    let (request, bytes) = caller.request(true)?;
                    let (reply, body) = service
                        .answer(&member, request, &bytes)
                        .unwrap_or_else(|e| (Reply::Refused(format!("{e:#}")), Vec::new()));
                    caller.answer(&reply, &body)
                });
            }
        })?;
        known.insert(project.into());
        Ok(())
    }
}
