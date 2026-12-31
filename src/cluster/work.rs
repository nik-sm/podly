//! The worker process. It can end at any moment without harm. Its jobs go on,
//! and the next worker process on the same folder finds them again.
use std::{
    collections::{HashMap, HashSet, VecDeque},
    fs::{self, File, TryLockError},
    io::{Read, Seek, SeekFrom},
    os::unix::fs::PermissionsExt,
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
    Cause, End, Job, Journal, Membership, Message, Store,
    container::{Containers, Prepared, Stream},
    files::{Files, almost_full, remove_all},
    link::ask,
    serve::{Moving, Reply, Request, Sync},
    step,
    store::shorten,
    transfer::{Finished, Sender, stage},
    volume::{Probe, Volume},
};

const TICK: Duration = Duration::from_millis(100);
const SYNC: Duration = Duration::from_millis(500);
const PAUSE: Duration = Duration::from_secs(2);
const PODMAN: &str = "Podman";
const SERVER: &str = "server connection";
const RESULTS: &str = "result delivery";
const DISK: &str = "local disk";
const IMAGES: &str = "image cleanup";
const LOOK_AT_DISK: Duration = Duration::from_secs(10);
/// How much output one request contains.
const PIECE: u64 = 1 << 20;

pub(super) mod cache;
mod control;
use control::Mode;
pub(super) use control::{activate, running, stop, stopped};

pub struct Worker {
    mode: Mode,
    sequence: (i64, u64),
    journal: Journal,
    /// The list of jobs that the servers told this worker about.
    copies: Store,
    containers: Containers,
    /// Copies of files that jobs need, for the next job that needs them.
    files: Arc<Files>,
    cache_limit: u64,
    /// Jobs that are not started yet, because their files are still on the way.
    preparing: HashMap<String, Preparing>,
    delivery: Sender,
    capacity: super::placement::Capacity,
    probe: Probe,
    monitor: super::metrics::Monitor,
    sizes: super::volume::Sizes,
    /// Whether the disk was almost full, and when somebody looked.
    full: Option<(Instant, bool)>,
    server: Membership,
    former: Vec<String>,
    /// Unconfirmed records and whether they are from the journal. Keep live
    /// jobs and pending deliveries separate from the history sent at startup.
    news: VecDeque<(bool, String)>,
    history: VecDeque<(bool, String)>,
    history_next: bool,
    seen: i64,
    /// Jobs that somebody wants to end.
    canceled: HashSet<String>,
    /// Helpers, and calls of Podman that end a job.
    helpers: Vec<Child>,
    stopping: HashMap<String, Child>,
    /// Jobs that are over, but the server may not have all of their output.
    outputs: VecDeque<Finished>,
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
    for part in name.split('/') {
        // The job has ended. Restore traversal only on real parent directories.
        let Ok(parent) = path.symlink_metadata() else { return false };
        if !parent.is_dir() {
            return false;
        }
        if parent.permissions().mode() & 0o100 == 0
            && fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).is_err()
        {
            return false;
        }
        path.push(part);
    }
    path.symlink_metadata().is_ok_and(|file| file.is_file())
}

fn is_running(child: &mut Child) -> bool {
    matches!(child.try_wait(), Ok(None))
}

impl Worker {
    pub fn open(folder: &Path, podly: PathBuf, offer: &super::resources::Offer) -> Result<Self> {
        let journal = Journal::open(&folder.join("journal.db"))?;
        let mut memberships = journal.memberships()?.into_iter();
        let server = memberships.next().context("no worker registration on this machine. Run `podly cluster join`")?;
        // Commit one generation per start. Within a generation the worker
        // increments the second number without writing to disk.
        let generation = control::next_generation(&journal)?;
        let copies = Store::open(&folder.join("copies.db"))?;
        let former = memberships.map(|old| old.token).collect();
        // The server may be a new one, or may have missed something.
        let own = journal.store().jobs()?;
        fs::create_dir_all(folder.join("jobs"))?;
        File::open(folder)?.sync_all()?;
        let volume = Volume::load(&folder.join(format!("volume-{}.json", server.id())))?;
        let mut sizes = super::volume::Sizes::default();
        if let Some(volume) = &volume {
            sizes.register(server.id(), volume.clone());
        }
        for job in own.iter().filter(|job| job.end.is_none()) {
            if let Some(id) = &job.worker
                && id != &server.id()
                && let Some(previous) = Volume::load(&folder.join(format!("volume-{id}.json")))?
            {
                sizes.register(id.clone(), previous);
            }
        }
        let capacity = offer.capacity()?;
        let containers = Containers {
            enforced: capacity.enforced,
            volume,
            folder: folder.join("jobs"),
            image: offer.image(),
            oci_runtime: offer.runtime(),
            podly,
        };
        // A crash can leave a retired folder between rename and sync. Commit
        // any such renames before deleting leftovers and unaccepted jobs.
        File::open(&containers.folder)?.sync_all()?;
        let mut leftovers = HashSet::new();
        for entry in fs::read_dir(&containers.folder)? {
            leftovers.insert(entry?.path());
        }
        let mut outputs = VecDeque::new();
        let mut news = VecDeque::new();
        let mut history = VecDeque::new();
        for job in own {
            let present = leftovers.remove(&containers.job(&job.id));
            if job.end.is_some() && !present {
                history.push_back((true, job.id));
                continue;
            }
            news.push_back((true, job.id.clone()));
            if let Some(end) = job.end {
                let required = if end.outcome == super::Outcome::Succeeded {
                    Some(serde_json::from_str::<super::container::Spec>(&job.spec)?.required)
                } else {
                    None
                };
                outputs.push_back(Finished { id: job.id, required, delivery_start: None });
            }
        }
        history.extend(copies.jobs()?.into_iter().map(|job| (false, job.id)));
        for path in leftovers {
            remove_all(&path)?;
        }
        let files = Arc::new(Files::open(&folder.join("files"), false)?);
        let cache_limit = cache::limit(folder, offer.cache_gb)?;
        let delivery = Sender::start(containers.clone(), server.clone(), (cache_limit > 0).then(|| files.clone()));
        let (seen, canceled, helpers, stopping) = (0, HashSet::new(), Vec::new(), HashMap::new());
        let (sent, problems) = (HashMap::new(), HashMap::new());
        Ok(Self {
            mode: Mode::Run,
            sequence: (generation, 0),
            journal,
            copies,
            containers,
            files,
            cache_limit,
            preparing: HashMap::new(),
            delivery,
            capacity,
            probe: Probe::default(),
            monitor: Default::default(),
            sizes,
            full: None,
            server,
            former,
            news,
            history,
            history_next: false,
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
            let Reply::ImageId(id) = self.ask(&Request::DefaultImage, &[])? else {
                bail!("unexpected server response to default image request")
            };
            let ours = self.containers.images();
            super::images::prepare(
                &id,
                &mut self.server,
                &self.files,
                &ours,
                &AtomicBool::new(false),
                &Default::default(),
            )?;
            self.containers.image = super::images::hash(&id)?.into();
        }
        self.containers.check(self.capacity.devices.keys().copied())
    }

    pub fn run(&mut self, dir: &Path, stop: &AtomicBool) -> Result<()> {
        println!("local checks passed, connecting to the server");
        let mut trimmed = None;
        let mut retry_trim = false;
        let mut announced = false;
        let (mut looked, mut synced) = (None::<Instant>, None::<Instant>);
        let due = |last: Option<Instant>, pause| last.is_none_or(|last| last.elapsed() >= pause);
        while !stop.load(Ordering::Relaxed) {
            if self.update_mode(dir)? {
                synced = None;
            }
            // Do not bother Podman or the server too much while they have a problem.
            if due(looked, if self.problems.contains_key(PODMAN) { PAUSE } else { TICK }) {
                let result = self.watch()?;
                self.note(PODMAN, result);
                looked = Some(Instant::now());
            }
            if self.update_mode(dir)? {
                synced = None;
            }
            self.start_prepared()?;
            // Running jobs have private copies. Only preparations read the cache.
            let periodic = due(trimmed, LOOK_AT_DISK);
            if self.preparing.is_empty()
                && (self.cache_limit == 0 || self.mode != Mode::Run || periodic)
                && (self.files.changed.swap(false, Ordering::Relaxed) || (retry_trim && periodic))
            {
                let result = cache::trim(dir, self.cache_limit);
                retry_trim = result.is_err();
                if let Err(e) = result {
                    eprintln!("podly worker: cannot trim cache: {e:#}");
                }
                trimmed = Some(Instant::now());
            }
            let trouble = self.delivery.trouble();
            self.note(RESULTS, trouble);
            let troubled = self.problems.contains_key(SERVER);
            let pending = !self.news.is_empty() || !self.history.is_empty();
            if due(synced, if troubled { PAUSE } else { SYNC }) || (!troubled && pending) {
                let result = self.sync(dir).and_then(|(accepting, idle)| {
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
                    Ok(!accepting && idle)
                });
                if self.mode != Mode::Run
                    && matches!(result, Ok(true))
                    && self.news.is_empty()
                    && self.history.is_empty()
                    && self.preparing.is_empty()
                    && self.journal.store().open_jobs()?.is_empty()
                    && self.outputs.is_empty()
                    && self.delivery.moving().is_empty()
                    && control::confirmed(dir)? == Mode::Stopped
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

    fn update_mode(&mut self, dir: &Path) -> Result<bool> {
        let before = self.mode;
        self.mode = control::mode(dir)?;
        if self.mode != before && self.mode == Mode::Cancel {
            for item in self.preparing.values() {
                item.canceled.store(true, Ordering::Relaxed);
            }
        }
        Ok(self.mode != before)
    }

    fn note(&mut self, about: &'static str, result: Result<()>) {
        let Err(error) = result else {
            if self.problems.remove(about).is_some() {
                eprintln!("podly worker: {about} recovered");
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
        self.sizes.check(&running);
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
                    let spec: super::container::Spec = serde_json::from_str(&job.spec)?;
                    let folder = self.containers.job(&job.id);
                    if gone.end.outcome == super::Outcome::Succeeded {
                        if !checking && let Some(gb) = spec.shared_output_gb {
                            self.sizes.finish(&job, gone, gb);
                            continue;
                        }
                        let root = folder.join("files/output");
                        for name in &spec.required {
                            if !super::after::relative(name) || !regular_output(&root, name) {
                                gone.end = gone.end.then(End::failed(
                                    Cause::MissingOutput,
                                    format!("missing required output file output/{name}. Give --require-output a regular file path relative to output/"),
                                ));
                                break;
                            }
                        }
                    }
                    if self.cache_limit > 0 && gone.end.keeps_workspace() && spec.incremental.is_some() {
                        if let Err(e) = super::workspace::save(&folder, &spec) {
                            eprintln!("Cannot reuse workspace for {}: {e:#}", job.id);
                        }
                        self.files.changed.store(true, Ordering::Relaxed);
                    }
                    let succeeded = gone.end.outcome == super::Outcome::Succeeded;
                    let required = succeeded.then_some(spec.required);
                    self.monitor.finish(&job.id, succeeded);
                    self.journal.finish(gone)?;
                    step("finished");
                    self.news.push_back((true, job.id.clone()));
                    self.outputs.push_back(Finished { id: job.id, required, delivery_start: Some(Instant::now()) });
                }
                Ok(None) if !self.stopping.contains_key(&job.id) => {
                    let (cause, why) = if self.mode == Mode::Cancel || self.canceled.contains(&job.id) {
                        (Cause::Canceled, "canceled")
                    } else if self.sizes.exceeded.contains(&job.id) {
                        (Cause::Other, super::volume::TOO_LARGE)
                    } else if self.containers.overdue(&job).unwrap_or(false) {
                        (Cause::TimedOut, super::container::LATE)
                    } else {
                        continue;
                    };
                    self.stopping.insert(job.id.clone(), self.containers.stop(&job.id, &End::failed(cause, why))?);
                }
                Ok(None) => {}
                Err(error) => problem = Err(error.context(format!("cannot determine the status of job {}", job.id))),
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
    fn sync(&mut self, dir: &Path) -> Result<(bool, bool)> {
        // Alternate which queue goes first. Fill the rest of the page from
        // the other queue so a successor can learn small histories at once.
        let replay = !self.history.is_empty() && (self.news.is_empty() || self.history_next);
        let (first, second) = if replay { (&self.history, &self.news) } else { (&self.news, &self.history) };
        let pending = first.iter().chain(second);
        let mut news = Vec::new();
        for (own, id) in pending.clone().take(500) {
            let store = if *own { self.journal.store() } else { &self.copies };
            news.push(store.get(id)?.context("missing worker record")?);
        }
        shorten(&mut news);
        let mut returned = Vec::new();
        for (job, (own, _)) in news.iter().zip(pending) {
            // A job can return to the accepting server after delivery
            // to a different server. The recipient keeps any result it has.
            if *own
                && job.end.as_ref().is_some_and(|end| end.outcome != super::Outcome::NotStarted)
                && !self.containers.job(&job.id).try_exists()?
            {
                returned.push(job.id.clone());
            }
        }
        let count = news.len();
        let first_count = count.min(first.len());
        let live_count = if replay { count - first_count } else { first_count };
        let mut open = Vec::new();
        let mut workspaces = Vec::new();
        for job in self.journal.store().open_jobs()? {
            if job.server != self.server.server
                && let Some(key) = serde_json::from_str::<super::container::Spec>(&job.spec)?.workspace()?
            {
                workspaces.push((job.id.clone(), key));
            }
            open.push(job.id);
        }
        let available = self.containers.volume.as_ref().is_none_or(|volume| self.probe.ready(volume));
        let capacity = (self.mode == Mode::Run && available && !self.is_full()?).then(|| self.capacity.clone());
        let volume = self.containers.volume.as_ref().map(|v| v.id.clone());
        let mut moving = self.delivery.moving();
        moving.extend(self.outputs.iter().map(|job| Moving::unknown(&job.id)));
        let former = self.former.clone();
        let load = self.monitor.read(
            &self.containers.folder,
            self.containers.volume.as_ref().map(|v| &v.path),
            self.capacity.devices.keys().copied().collect(),
        );
        let state = match self.mode {
            Mode::Cancel | Mode::Stopped => "stopping",
            Mode::Drain => "draining",
            Mode::Run if !available => "checking shared volume",
            Mode::Run if capacity.is_none() => "disk full",
            Mode::Run => "ready",
        };
        let incoming = self.preparing.values().map(|p| p.progress.lock().snapshot()).collect();
        let stats = super::metrics::Stats { load, incoming, builds: self.monitor.builds.clone(), state: state.into() };
        self.sequence.1 += 1;
        let sync = Sync {
            sequence: self.sequence,
            volume,
            former,
            news,
            returned,
            workspaces,
            open,
            capacity,
            seen: self.seen,
            moving,
            stats: Box::new(stats),
        };
        let Reply::Work { accepting, idle, jobs, list, seen } = self.ask(&Request::Sync(sync), &[])? else {
            bail!("unexpected server response to worker status report")
        };
        // A grant can fail. Apply every cancellation before processing any grants.
        for job in jobs.iter().filter(|job| job.canceled) {
            if let Some(preparing) = self.preparing.get(&job.id) {
                preparing.canceled.store(true, Ordering::Relaxed);
            } else {
                self.canceled.insert(job.id.clone());
            }
        }
        self.update_mode(dir)?;
        self.news.drain(..live_count);
        self.history.drain(..count - live_count);
        self.history_next = !replay;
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
            return Ok(());
        }
        if job.worker.as_ref() != Some(&self.server.id()) {
            // Old grants can only supervise jobs already in the journal.
            return Ok(());
        }
        if self.preparing.contains_key(&job.id) {
            return Ok(());
        }
        if self.mode == Mode::Cancel || job.canceled {
            return self.refuse(job, Cause::Canceled, "canceled");
        }
        if !self.fits_here(job)? {
            return self.refuse(job, Cause::Other, "the job exceeds the resources offered by this worker");
        }
        let canceled = Arc::new(AtomicBool::new(false));
        let (containers, files, mut server) = (self.containers.clone(), self.files.clone(), self.server.clone());
        let (own, stop) = (job.clone(), canceled.clone());
        let progress = super::metrics::Progress::default();
        progress.lock().live.job = job.id.clone();
        let observed = progress.clone();
        let thread = thread::spawn(move || {
            let started = Instant::now();
            let prepared = stage(&containers, &files, &mut server, &own, &stop, &observed)?;
            let mut stats = observed.lock().preparation.clone();
            stats.elapsed_ms = super::metrics::elapsed_ms(started);
            stats.workspace_reuse = prepared.incremental;
            super::metrics::JobStats::save_preparation(&containers.job(&own.id), &stats);
            Ok(prepared)
        });
        self.files.changed.store(true, Ordering::Relaxed);
        self.preparing.insert(job.id.clone(), Preparing { job: job.clone(), canceled, thread, progress });
        Ok(())
    }

    /// Start the jobs whose files are here.
    fn start_prepared(&mut self) -> Result<()> {
        let ready = self.preparing.iter().filter(|(_, preparing)| preparing.thread.is_finished());
        for id in ready.map(|(id, _)| id.clone()).collect::<Vec<_>>() {
            let Some(Preparing { job, canceled, thread, progress }) = self.preparing.remove(&id) else { continue };
            let result = thread.join().unwrap_or_else(|_| Err(anyhow!("job preparation thread failed")));
            match result {
                _ if canceled.load(Ordering::Relaxed) => self.refuse(&job, Cause::Canceled, "canceled")?,
                Ok(prepared) => {
                    if progress.lock().live.fetched_image {
                        self.monitor.builds.fetched_images += 1;
                    } else {
                        self.monitor.builds.local_images += 1;
                    }
                    self.start(&job, prepared)?;
                }
                Err(why) => {
                    let missing = why.is::<super::transfer::NoDependency>();
                    let cause = if missing { Cause::MissingDependency } else { Cause::Other };
                    self.refuse(&job, cause, format!("{why:#}"))?;
                }
            }
        }
        Ok(())
    }

    fn refuse(&mut self, job: &Job, cause: Cause, why: impl Into<Message>) -> Result<()> {
        self.canceled.remove(&job.id);
        if self.journal.refuse(job, cause, why)? {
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
            if let Some(reuse) = prepared.incremental {
                self.monitor.running.insert(job.id.clone(), (Instant::now(), reuse == super::workspace::Reuse::Reused));
            }
            match self.containers.launch(permit, prepared) {
                Ok(child) => {
                    self.helpers.push(child);
                    step("launched");
                }
                Err(error) => super::container::note_stop(
                    &self.containers.job(&job.id),
                    &End::failed(Cause::Other, format!("{error:#}")),
                )?,
            }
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
            if self.preparing.is_empty() {
                self.files.make_room(|| almost_full(&folder))?;
            }
            let result = self.remove_images(&folder);
            self.note(IMAGES, result);
            if almost_full(&folder)? {
                super::workspace::make_room(folder.parent().context("missing worker directory")?, || {
                    almost_full(&folder)
                })?;
            }
        }
        let full = almost_full(&folder)?;
        self.full = Some((Instant::now(), full));
        self.note(
            DISK,
            if full { Err(anyhow!("low disk space. The worker has stopped accepting new jobs")) } else { Ok(()) },
        );
        Ok(full)
    }

    /// Fetching an image again costs less than a build from scratch, so old
    /// images go before the workspaces.
    fn remove_images(&self, folder: &Path) -> Result<()> {
        let mut used = HashSet::from([self.containers.image.clone()]);
        for job in self.journal.store().open_jobs()?.iter().chain(self.preparing.values().map(|item| &item.job)) {
            let image = serde_json::from_str::<super::container::Spec>(&job.spec)?.image;
            used.extend(image.as_deref().map(super::images::hash).transpose()?.map(str::to_owned));
        }
        super::images::make_room(&self.containers.images(), &used, || almost_full(folder))
    }

    /// Send output that the server does not have yet. When it has all output
    /// of a job that is over, the results follow.
    fn send_outputs(&mut self) -> Result<()> {
        for job in self.journal.store().open_jobs()? {
            self.send_both(&job.id)?;
        }
        for _ in 0..self.outputs.len().min(16) {
            let Some(job) = self.outputs.pop_front() else { break };
            let id = &job.id;
            match self.send_both(id) {
                Ok(true) => {
                    self.sent.remove(&(id.clone(), Stream::Stdout));
                    self.sent.remove(&(id.clone(), Stream::Stderr));
                    self.canceled.remove(id);
                    self.delivery.push(job);
                }
                Ok(false) => self.outputs.push_back(job),
                Err(error) => {
                    self.outputs.push_back(job);
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    fn send_both(&mut self, id: &str) -> Result<bool> {
        // A successor must learn the job before it can accept logs. The
        // server also needs the outcome before the worker sends results.
        if self.news.iter().any(|(_, pending)| pending == id) {
            return Ok(false);
        }
        Ok(self.send_output(id, Stream::Stdout)? & self.send_output(id, Stream::Stderr)?)
    }

    /// Returns whether the server now has everything that is there.
    fn send_output(&mut self, id: &str, stream: Stream) -> Result<bool> {
        let mut file = match File::open(self.containers.output(id, stream)) {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(true),
            Err(e) => return Err(e).with_context(|| format!("cannot read {} for job {id}", stream.file())),
        };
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
        let Reply::Saved(have) = self.ask(&request, &bytes)? else { bail!("unexpected server response to log upload") };
        self.sent.insert(key, have);
        Ok(have >= length)
    }
}
