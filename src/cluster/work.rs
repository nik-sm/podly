//! The worker process. It can end at any moment without harm. Its jobs go on,
//! and the next worker process on the same folder finds them again.
use std::{
    collections::{HashMap, HashSet, VecDeque},
    fs::{self, File, TryLockError},
    io::{Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    process::Child,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, anyhow, bail};

use super::{
    Job, Journal, Membership, Store,
    container::{Containers, Prepared, Stream},
    files::{Files, almost_full, remove_all},
    link::ask,
    serve::{Moving, Reply, Request, Sync},
    step,
    store::shorten,
    transfer::{Delivery, stage},
    volume::{Probe, Volume},
};

const TICK: Duration = Duration::from_millis(100);
const SYNC: Duration = Duration::from_millis(500);
const PAUSE: Duration = Duration::from_secs(2);
const PODMAN: &str = "Podman";
const SERVER: &str = "the server";
const RESULTS: &str = "results";
const DISK: &str = "the disk";
const LOOK_AT_DISK: Duration = Duration::from_secs(10);
/// How much output one request contains.
const PIECE: u64 = 1 << 20;

#[derive(Copy, Clone, PartialEq)]
enum Mode {
    Run,
    Drain,
    Cancel,
}

fn lock_file(dir: &Path) -> Result<File> {
    super::store::local(dir)?;
    Ok(File::options().create(true).truncate(false).read(true).write(true).open(dir.join("running"))?)
}

/// Keep the lock through the last delivery and closure of the journal.
pub(super) fn running(dir: &Path, explicit: bool) -> Result<File> {
    let lock = lock_file(dir)?;
    lock.try_lock().context("a worker is already running")?;
    if !explicit {
        return Ok(lock);
    }
    for request in ["cancel", "drain"] {
        match fs::remove_file(dir.join(request)) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }
    File::open(dir)?.sync_all()?;
    Ok(lock)
}

pub(super) fn stop(dir: &Path, drain: bool, wait: bool) -> Result<()> {
    let lock = lock_file(dir)?;
    let active = match lock.try_lock() {
        Ok(()) => false,
        Err(TryLockError::WouldBlock) => true,
        Err(TryLockError::Error(error)) => return Err(error.into()),
    };
    File::create(dir.join(if drain { "drain" } else { "cancel" }))?.sync_all()?;
    File::open(dir)?.sync_all()?;
    if active {
        if !wait {
            return Ok(());
        }
        eprintln!(
            "Waiting for assigned jobs, result delivery and server confirmation. The worker needs a connection to the server."
        );
        lock.lock()?;
    }
    // An interrupted supervisor can leave the helper and container alive.
    // Inspect the journal under the same lock even if the process died while
    // this command was waiting. Never start a worker to service a stop.
    let path = dir.join("journal.db");
    if !path.try_exists()? {
        return Ok(());
    }
    let journal = Journal::open(&path)?;
    let jobs = dir.join("jobs");
    let open = journal.store().open_jobs()?;
    if !drain {
        for job in &open {
            let folder = jobs.join(&job.id);
            while Containers::look_in(&folder, &job.id)?.is_none() {
                Containers::stop_in(&folder, &job.id, "canceled")?.wait()?;
                thread::sleep(TICK);
            }
        }
    }
    if !open.is_empty() || (jobs.try_exists()? && fs::read_dir(jobs)?.next().transpose()?.is_some()) {
        if drain {
            bail!(
                "the worker is stopped with unfinished jobs or pending results. Run podly worker start to resume supervision, then repeat the drain"
            );
        }
        eprintln!(
            "Local jobs have stopped. The next podly worker start will report their outcomes and return pending results."
        );
    }
    Ok(())
}

pub struct Worker {
    mode: Mode,
    sequence: (i64, u64),
    journal: Journal,
    /// The list of jobs that the servers told this worker about.
    copies: Store,
    containers: Containers,
    /// Copies of files that jobs need, for the next job that needs them.
    files: Arc<Files>,
    /// Jobs that are not started yet, because their files are still on the way.
    preparing: HashMap<String, Preparing>,
    delivery: Delivery,
    capacity: super::placement::Capacity,
    probe: Probe,
    monitor: super::metrics::Monitor,
    sizes: super::volume::Sizes,
    /// Whether the disk was almost full, and when somebody looked.
    full: Option<(Instant, bool)>,
    server: Membership,
    former: Vec<String>,
    /// Records that the server has not confirmed yet, and whether they are from the journal.
    news: VecDeque<(bool, String)>,
    seen: i64,
    /// Jobs that somebody wants to end.
    canceled: HashSet<String>,
    /// Helpers, and calls of Podman that end a job.
    helpers: Vec<Child>,
    stopping: HashMap<String, Child>,
    /// Jobs that are over, but the server may not have all of their output.
    outputs: VecDeque<String>,
    /// How much of each output the server has.
    sent: HashMap<(String, Stream), u64>,
    /// What keeps this worker from its work, so that it says so only once.
    problems: HashMap<&'static str, String>,
}

struct Preparing {
    progress: super::metrics::Progress,
    job: Job,
    canceled: Arc<AtomicBool>,
    thread: JoinHandle<Result<Prepared>>,
}

fn regular_output(root: &Path, name: &str) -> bool {
    let mut path = root.to_owned();
    if !path.symlink_metadata().is_ok_and(|m| m.is_dir()) {
        return false;
    }
    for part in name.split('/') {
        path.push(part);
        if !path.symlink_metadata().is_ok_and(|m| !m.is_symlink()) {
            return false;
        }
    }
    path.is_file()
}

fn is_running(child: &mut Child) -> bool {
    matches!(child.try_wait(), Ok(None))
}

impl Worker {
    pub fn open(folder: &Path, podly: PathBuf, offer: &super::resources::Offer) -> Result<Self> {
        let journal = Journal::open(&folder.join("journal.db"))?;
        // Commit one generation per start. Within a generation the worker
        // increments the second number without writing to disk.
        let db = &journal.store().0;
        db.execute("CREATE TABLE IF NOT EXISTS generation (n INTEGER NOT NULL) STRICT", [])?;
        let generation = db.query_row(
            "INSERT INTO generation(rowid,n) VALUES(1,1) ON CONFLICT(rowid) DO UPDATE SET n=n+1 RETURNING n",
            [],
            |r| r.get(0),
        )?;
        let copies = Store::open(&folder.join("copies.db"))?;
        let mut memberships = journal.memberships()?.into_iter();
        let server =
            memberships.next().context("this machine is not part of a cluster. Join one with `podly cluster join`")?;
        let former = memberships.map(|old| old.token).collect();
        // The server may be a new one, or may have missed something.
        let mut news: VecDeque<_> = copies.jobs()?.into_iter().map(|job| (false, job.id)).collect();
        let own = journal.store().jobs()?;
        news.extend(own.iter().map(|job| (true, job.id.clone())));
        fs::create_dir_all(folder.join("jobs"))?;
        let volume = Volume::load(&folder.join(format!("volume-{}.json", server.id())))?;
        let capacity = offer.capacity()?;
        let containers = Containers {
            enforced: capacity.enforced,
            volume,
            folder: folder.join("jobs"),
            image: offer.image(),
            oci_runtime: offer.runtime(),
            podly,
        };
        // A folder without a journal entry is from a job that never started here.
        for entry in fs::read_dir(&containers.folder)? {
            let path = entry?.path();
            if !own.iter().any(|job| containers.job(&job.id) == path) {
                remove_all(&path)?;
            }
        }
        let over = own.into_iter().filter(|job| job.end.is_some() && containers.job(&job.id).exists());
        let outputs = over.map(|job| job.id).collect();
        let files = Arc::new(Files::open(&folder.join("files"), false)?);
        let delivery = Delivery::start(containers.clone(), server.clone());
        let (seen, canceled, helpers, stopping) = (0, HashSet::new(), Vec::new(), HashMap::new());
        let (sent, problems) = (HashMap::new(), HashMap::new());
        Ok(Self {
            mode: Mode::Run,
            sequence: (generation, 0),
            journal,
            copies,
            containers,
            files,
            preparing: HashMap::new(),
            delivery,
            capacity,
            probe: Probe::default(),
            monitor: Default::default(),
            sizes: Default::default(),
            full: None,
            server,
            former,
            news,
            seen,
            canceled,
            helpers,
            stopping,
            outputs,
            sent,
            problems,
        })
    }

    pub fn check(&mut self) -> Result<()> {
        if self.containers.image == "localhost/podly-base" && super::images::local(&self.containers.image).is_err() {
            let Reply::ImageId(id) = self.ask(&Request::DefaultImage, &[])? else { bail!("unexpected answer") };
            super::images::prepare(&id, &mut self.server, &self.files, &AtomicBool::new(false), &Default::default())?;
            self.containers.image = super::images::hash(&id)?.into();
        }
        self.containers.check(self.capacity.devices.keys().copied())
    }

    pub fn run(&mut self, dir: &Path, stop: &AtomicBool) -> Result<()> {
        println!("local checks passed, connecting to the server");
        let mut announced = false;
        let (mut looked, mut synced) = (None::<Instant>, None::<Instant>);
        let due = |last: Option<Instant>, pause| last.is_none_or(|last| last.elapsed() >= pause);
        while !stop.load(Ordering::Relaxed) {
            let before = self.mode;
            if dir.join("cancel").try_exists()? {
                self.mode = Mode::Cancel;
            } else if dir.join("drain").try_exists()? {
                self.mode = Mode::Drain;
            }
            if before != self.mode {
                synced = None;
                if self.mode == Mode::Cancel {
                    for item in self.preparing.values() {
                        item.canceled.store(true, Ordering::Relaxed);
                    }
                }
            }
            // Do not bother Podman or the server too much while they have a problem.
            if due(looked, if self.problems.contains_key(PODMAN) { PAUSE } else { TICK }) {
                let result = self.watch()?;
                self.note(PODMAN, result);
                looked = Some(Instant::now());
            }
            self.start_prepared()?;
            let trouble = self.delivery.trouble();
            self.note(RESULTS, trouble);
            let troubled = self.problems.contains_key(SERVER);
            if due(synced, if troubled { PAUSE } else { SYNC }) || (!troubled && !self.news.is_empty()) {
                let result = self.sync().and_then(|(accepting, idle)| {
                    if accepting && !announced {
                        println!(
                            "ready for jobs with {} and {} GB RAM, runtime {}",
                            crate::output::counted(self.capacity.cpus, "CPU"),
                            self.capacity.ram_gb,
                            self.containers.oci_runtime.unwrap_or("default")
                        );
                        announced = true;
                    }
                    self.send_outputs()?;
                    Ok(idle)
                });
                if self.mode != Mode::Run
                    && matches!(result, Ok(true))
                    && self.news.is_empty()
                    && self.preparing.is_empty()
                    && self.journal.store().open_jobs()?.is_empty()
                    && self.outputs.is_empty()
                    && self.delivery.moving().is_empty()
                    && self.delivery.trouble().is_ok()
                {
                    return Ok(());
                }
                self.note(SERVER, result.map(|_| ()));
                synced = Some(Instant::now());
            }
            thread::sleep(TICK);
        }
        Ok(())
    }

    fn note(&mut self, about: &'static str, result: Result<()>) {
        let Err(error) = result else {
            if self.problems.remove(about).is_some() {
                eprintln!("podly worker: {about} works again");
            }
            return;
        };
        let text = format!("{error:#}");
        if self.problems.get(about) != Some(&text) {
            eprintln!("podly worker: {about}: {text}. Running jobs continue");
            self.problems.insert(about, text);
        }
    }

    /// See which jobs have ended, and end those that should not go on. The
    /// inner result is a problem with Podman, which can pass.
    fn watch(&mut self) -> Result<Result<()>> {
        let mut problem = Ok(());
        self.helpers.retain_mut(is_running);
        self.stopping.retain(|_, child| is_running(child));
        let running = self.journal.store().open_jobs()?;
        if let Some(volume) = &self.containers.volume {
            self.sizes.check(volume, &running);
        }
        for job in running {
            let checking = self.sizes.checking(&job.id);
            let observed = if checking {
                let Some(gone) = self.sizes.checked(&job.id) else { continue };
                Ok(Some(gone))
            } else {
                self.containers.look(&job.id)
            };
            match observed {
                Ok(Some(mut gone)) => {
                    if gone.end.outcome == super::Outcome::Succeeded {
                        let spec: super::container::Spec = serde_json::from_str(&job.spec)?;
                        if !checking && let (Some(volume), Some(gb)) = (&self.containers.volume, spec.shared_output_gb)
                        {
                            self.sizes.finish(volume, gone, gb);
                            continue;
                        }
                        let root = self.containers.job(&job.id).join("files/output");
                        for name in &spec.required {
                            if !super::after::relative(name) || !regular_output(&root, name) {
                                gone.end = super::End::failed(format!(
                                    "missing required output output/{name}. Give --require-output a path relative to output/"
                                ));
                                break;
                            }
                        }
                        if gone.end.outcome == super::Outcome::Succeeded
                            && spec.incremental.is_some()
                            && let Err(e) = super::workspace::save(&self.containers.job(&job.id), &spec)
                        {
                            eprintln!("Cannot reuse workspace for {}: {e:#}", job.id);
                        }
                    }
                    self.monitor.finish(&job.id, gone.end.outcome == super::Outcome::Succeeded);
                    self.journal.finish(gone)?;
                    step("finished");
                    self.news.push_back((true, job.id.clone()));
                    self.outputs.push_back(job.id.clone());
                }
                Ok(None) if !self.stopping.contains_key(&job.id) => {
                    let why = if self.mode == Mode::Cancel || self.canceled.contains(&job.id) {
                        "canceled"
                    } else if self.sizes.exceeded.contains(&job.id) {
                        "shared output exceeded its limit"
                    } else if self.containers.overdue(&job).unwrap_or(false) {
                        "stopped at its time limit"
                    } else {
                        continue;
                    };
                    self.stopping.insert(job.id.clone(), self.containers.stop(&job.id, why)?);
                }
                Ok(None) => {}
                Err(error) => problem = Err(error.context(format!("cannot tell what became of job {}", job.id))),
            }
        }
        Ok(problem)
    }

    fn ask(&mut self, request: &Request, bytes: &[u8]) -> Result<Reply> {
        match ask(&mut self.server, request, bytes)?.0 {
            Reply::Refused(why) => bail!("{why}"),
            reply => Ok(reply),
        }
    }

    /// Tell the server what is new, and do what it says.
    fn sync(&mut self) -> Result<(bool, bool)> {
        let mut news = Vec::new();
        for (own, id) in self.news.iter().take(500) {
            let store = if *own { self.journal.store() } else { &self.copies };
            news.extend(store.get(id)?);
        }
        shorten(&mut news);
        let mut returned = Vec::new();
        for (job, (own, _)) in news.iter().zip(&self.news) {
            if *own
                && job.server != self.server.server
                && job.end.as_ref().is_some_and(|end| end.outcome != super::Outcome::NotStarted)
                && !self.containers.job(&job.id).try_exists()?
            {
                returned.push(job.id.clone());
            }
        }
        let count = news.len();
        let open = self.journal.store().open_jobs()?.into_iter().map(|job| job.id).collect();
        let available = self.containers.volume.as_ref().is_none_or(|volume| self.probe.ready(volume));
        let capacity = (self.mode == Mode::Run && available && !self.is_full()?).then(|| self.capacity.clone());
        let volume = self.containers.volume.as_ref().map(|v| v.id.clone());
        let mut moving = self.delivery.moving();
        moving.extend(self.outputs.iter().map(|job| Moving::unknown(job)));
        let former = self.former.clone();
        let load = self.monitor.read(
            &self.containers.folder,
            self.containers.volume.as_ref().map(|v| &v.path),
            self.capacity.devices.keys().copied().collect(),
        );
        let state = match self.mode {
            Mode::Cancel => "stopping",
            Mode::Drain => "draining",
            Mode::Run if !available => "checking shared volume",
            Mode::Run if capacity.is_none() => "disk full",
            Mode::Run => "ready",
        };
        let incoming = self.preparing.values().map(|p| p.progress.lock().clone()).collect();
        let stats = super::metrics::Stats { load, incoming, builds: self.monitor.builds.clone(), state: state.into() };
        self.sequence.1 += 1;
        let sync = Sync {
            sequence: self.sequence,
            volume,
            former,
            news,
            returned,
            open,
            capacity,
            seen: self.seen,
            moving,
            stats: Box::new(stats),
        };
        let Reply::Work { accepting, idle, jobs, list, seen } = self.ask(&Request::Sync(sync), &[])? else {
            bail!("unexpected answer")
        };
        self.news.drain(..count);
        self.copies.copy(&list)?;
        self.seen = seen;
        jobs.iter().try_for_each(|job| self.receive(job))?;
        Ok((accepting, idle))
    }

    /// A grant could predate a change in local settings. A remote request
    /// must never expose a device that the operator did not offer.
    fn fits_here(&self, job: &Job) -> Result<bool> {
        let running = self.journal.store().open_jobs()?;
        let held = running.iter().chain(self.preparing.values().map(|item| &item.job));
        let free = super::placement::available(&self.capacity, held)?;
        let mut request = serde_json::from_str::<super::container::Spec>(&job.spec)?.resources;
        request.check()?;
        // Placement by worker name is a server-side constraint.
        request.worker = None;
        Ok(free.permits(&request, &job.devices))
    }

    /// A job that the server has granted to this worker, now or earlier.
    fn receive(&mut self, job: &Job) -> Result<()> {
        super::check_id(&job.id)?;
        if self.journal.store().get(&job.id)?.is_some() {
            if job.canceled {
                self.canceled.insert(job.id.clone());
            }
            return Ok(());
        }
        if job.worker.as_ref() != Some(&self.server.id()) {
            // Old grants can only supervise jobs already in the journal.
            return Ok(());
        }
        if let Some(preparing) = self.preparing.get(&job.id) {
            preparing.canceled.fetch_or(job.canceled, Ordering::Relaxed);
            return Ok(());
        }
        if self.mode == Mode::Cancel || job.canceled {
            return self.refuse(job, "canceled");
        }
        if !self.fits_here(job)? {
            return self.refuse(job, "the job exceeds the resources offered by this worker");
        }
        let canceled = Arc::new(AtomicBool::new(false));
        let (containers, files, mut server) = (self.containers.clone(), self.files.clone(), self.server.clone());
        let (own, stop) = (job.clone(), canceled.clone());
        let progress = super::metrics::Progress::default();
        progress.lock().job = job.id.clone();
        let observed = progress.clone();
        let thread = thread::spawn(move || stage(&containers, &files, &mut server, &own, &stop, &observed));
        // Without files, this takes no time.
        let start = Instant::now();
        while !thread.is_finished() && start.elapsed() < Duration::from_millis(20) {
            thread::sleep(Duration::from_millis(1));
        }
        self.preparing.insert(job.id.clone(), Preparing { job: job.clone(), canceled, thread, progress });
        self.start_prepared()
    }

    /// Start the jobs whose files are here.
    fn start_prepared(&mut self) -> Result<()> {
        let ready = self.preparing.iter().filter(|(_, preparing)| preparing.thread.is_finished());
        for id in ready.map(|(id, _)| id.clone()).collect::<Vec<_>>() {
            let Some(Preparing { job, canceled, thread, progress }) = self.preparing.remove(&id) else { continue };
            let result = thread.join().unwrap_or_else(|_| Err(anyhow!("podly failed to prepare the job")));
            let prepared = match result {
                _ if canceled.load(Ordering::Relaxed) => Err(anyhow!("canceled")),
                result => result,
            };
            match prepared {
                Ok(prepared) => {
                    if progress.lock().fetched_image {
                        self.monitor.builds.fetched_images += 1;
                    } else {
                        self.monitor.builds.local_images += 1;
                    }
                    self.start(&job, prepared)?;
                }
                Err(why) => self.refuse(&job, &format!("{why:#}"))?,
            }
        }
        Ok(())
    }

    fn refuse(&mut self, job: &Job, why: &str) -> Result<()> {
        if self.journal.refuse(job, why)? {
            self.news.push_back((true, job.id.clone()));
        }
        remove_all(&self.containers.job(&job.id))
    }

    fn start(&mut self, job: &Job, prepared: Prepared) -> Result<()> {
        step("prepared");
        if let Some(permit) = self.journal.accept(job)? {
            step("accepted");
            self.sent.extend([Stream::Stdout, Stream::Stderr].map(|stream| ((job.id.clone(), stream), 0)));
            self.news.push_back((true, job.id.clone()));
            if let Some(reused) = prepared.incremental {
                self.monitor.running.insert(job.id.clone(), (Instant::now(), reused));
            }
            self.helpers.push(self.containers.launch(permit, prepared)?);
            step("launched");
        }
        Ok(())
    }

    /// Whether this worker should take no new jobs. First, old copies of files go.
    fn is_full(&mut self) -> Result<bool> {
        if let Some((_, full)) = self.full.filter(|(looked, _)| looked.elapsed() < LOOK_AT_DISK) {
            return Ok(full);
        }
        let folder = self.containers.folder.clone();
        if almost_full(&folder)? {
            self.files.make_room(|| almost_full(&folder))?;
            if almost_full(&folder)? {
                super::workspace::make_room(folder.parent().context("missing worker directory")?, || {
                    almost_full(&folder)
                })?;
            }
        }
        let full = almost_full(&folder)?;
        self.full = Some((Instant::now(), full));
        self.note(DISK, if full { Err(anyhow!("almost full, so this worker takes no new jobs")) } else { Ok(()) });
        Ok(full)
    }

    /// Send output that the server does not have yet. When it has all output
    /// of a job that is over, the results follow.
    fn send_outputs(&mut self) -> Result<()> {
        for job in self.journal.store().open_jobs()? {
            self.send_both(&job.id)?;
        }
        for _ in 0..self.outputs.len().min(16) {
            let Some(id) = self.outputs.pop_front() else { break };
            match self.send_both(&id) {
                Ok(true) => self.delivery.push(id),
                Ok(false) => self.outputs.push_back(id),
                Err(error) => {
                    self.outputs.push_back(id);
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    fn send_both(&mut self, id: &str) -> Result<bool> {
        Ok(self.send_output(id, Stream::Stdout)? & self.send_output(id, Stream::Stderr)?)
    }

    /// Returns whether the server now has everything that is there.
    fn send_output(&mut self, id: &str, stream: Stream) -> Result<bool> {
        let Ok(mut file) = File::open(self.containers.output(id, stream)) else { return Ok(true) };
        let length = file.metadata()?.len();
        let key = (id.to_owned(), stream);
        let known = self.sent.get(&key).copied();
        if known.is_some_and(|have| have >= length) {
            return Ok(true);
        }
        // After a restart, first ask how much the server has.
        let from = known.unwrap_or(length);
        let mut bytes = Vec::new();
        file.seek(SeekFrom::Start(from))?;
        file.take(PIECE).read_to_end(&mut bytes)?;
        let request = Request::Save { job: id.into(), stream, from };
        let Reply::Saved(have) = self.ask(&request, &bytes)? else { bail!("unexpected answer") };
        self.sent.insert(key, have);
        Ok(have >= length)
    }
}
