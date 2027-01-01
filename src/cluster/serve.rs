//! The server process, and everything that somebody can ask it.
use std::{
    collections::{HashMap, HashSet},
    fs::{self, File},
    io::{Read, Seek, SeekFrom, Write},
    net::{IpAddr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};

use super::{
    Delivery, Job, Member, Membership, Report, Results, Role, Server,
    container::{LONGEST_OUTPUT, Spec, Stream},
    digest,
    files::{Content, Entry, Files, Part, Tree, almost_full},
    link::{Caller, Key, ask},
    step,
    volume::Volume,
    workspace::ActiveBuilds,
};
use crate::output::bytes;

mod agent;

/// How many connections of unknown machines one address may have.
const STRANGERS: usize = 64;
/// How much output one answer contains.
const PIECE: u64 = 1 << 20;
/// Workers ask much more often than this.
const ONLINE: Duration = Duration::from_secs(10);

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Request {
    Previous {
        job: String,
    },
    Storage,
    JobFiles {
        job: String,
        output: bool,
        skip: usize,
    },
    LogTail {
        job: String,
        stream: Stream,
    },
    Page {
        skip: usize,
    },
    DefaultImage,
    Images {
        project: String,
    },
    Image {
        id: String,
    },
    Publish {
        name: String,
        image: super::images::Image,
    },
    Resolve {
        project: String,
        label: String,
    },
    Access {
        project: String,
    },
    /// Become a member, with the secret of an invitation.
    Join {
        secret: String,
        name: String,
        volume: Option<String>,
    },
    /// A worker tells what is new and asks what to do.
    Sync(Sync),
    /// A worker sends the next bytes of a job's output.
    Save {
        job: String,
        stream: Stream,
        from: u64,
    },
    /// How much of these files the server has.
    Have(Vec<Content>),
    /// Parts of files, which follow.
    Put(Vec<Part>),
    /// Ask for parts of files.
    Get(Vec<Part>),
    /// A worker says that the server has all results of a job now.
    Deliver {
        job: String,
        list: Content,
        report: Report,
    },
    Submit {
        preview: bool,
        server: String,
        job: String,
        spec: String,
    },
    Cancel {
        job: String,
    },
    Overview {
        /// Last submission number on the previous page, or zero.
        skip: i64,
    },
    Workers,
    /// Same view as Workers, but require the server operator for local health checks.
    Doctor,
    /// Jobs that changed after `seen`.
    List {
        seen: i64,
    },
    Sources {
        job: String,
    },
    /// First job whose execution and delivery are over.
    First(Vec<String>),
    /// Only this job.
    Look {
        job: String,
    },
    /// Delete the inputs and results of a job that is over.
    OlderThan {
        logs: bool,
        age: u32,
        after: String,
    },
    Clean {
        logs: bool,
        job: String,
        dry_run: bool,
        shared: bool,
    },
    /// Forget published images that nobody needs any more.
    CleanImages {
        age: u32,
        dry_run: bool,
    },
    /// Output of a job from this byte on.
    Read {
        job: String,
        stream: Stream,
        from: u64,
    },
    SetLimit {
        gb: u32,
    },
    Invite {
        code: bool,
    },
    Remove {
        name: String,
    },
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Sync {
    pub sequence: (i64, u64),
    #[serde(default)]
    pub stats: Box<super::metrics::Stats>,
    /// Tokens from earlier servers. They prove which old jobs this worker had.
    pub former: Vec<String>,
    /// Records from the worker's journal and from its copy of the list.
    pub news: Vec<Job>,
    /// Completed journal entries whose files are no longer on the worker.
    pub returned: Vec<String>,
    /// The worker's open jobs, and how many it takes at once.
    pub open: Vec<String>,
    pub workspaces: Vec<(String, String)>,
    pub capacity: Option<super::placement::Capacity>,
    pub volume: Option<String>,
    /// How much of the list the worker has copied.
    pub seen: i64,
    /// Results that are on their way.
    pub moving: Vec<Moving>,
}

/// Results that a worker is sending.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Moving {
    pub job: String,
    pub bytes: u64,
    pub sent: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes_per_sec: Option<u64>,
    /// The disk of the server is almost full, so they wait.
    pub paused: bool,
}

pub const FILE_PAGE: usize = 100;

/// A page of paths, with totals for the entire manifest.
#[derive(Debug, Serialize, Deserialize)]
pub struct FilePage {
    pub entries: Vec<(String, FileKind)>,
    pub total: usize,
    pub files: usize,
    pub bytes: u64,
}

#[derive(Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum FileKind {
    Folder,
    Link,
    File(u64),
}

impl FilePage {
    fn new(tree: Tree, skip: usize) -> Self {
        let total = tree.0.len();
        let files = tree.files().count();
        let bytes = tree.bytes();
        let entries = tree
            .0
            .into_iter()
            .skip(skip)
            .take(FILE_PAGE)
            .map(|(path, entry)| {
                let kind = match entry {
                    Entry::File { content, .. } => FileKind::File(content.size),
                    Entry::Folder => FileKind::Folder,
                    Entry::Link(_) => FileKind::Link,
                };
                (path, kind)
            })
            .collect();
        Self { entries, total, files, bytes }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Reply {
    First(Option<String>),
    Preview {
        image: Option<String>,
        image_bytes: Option<u64>,
        dependency_bytes: Option<u64>,
        pending: Option<super::after::Pending>,
        resolved_after: Vec<super::after::After>,
    },
    Submitted(Option<super::after::Pending>),
    Previous(super::workspace::Previous),
    Image(super::images::Image),
    ImageId(String),
    Images(super::images::PublishedImages),
    Workers(Vec<Worker>),
    Storage {
        free: u64,
        total: u64,
        /// Shared volume ID and the output limit for new jobs, in GB.
        shared: Option<(String, u32)>,
        image: String,
    },
    Ids(Vec<String>),
    JobFiles(Option<FilePage>),
    /// Job ID and whether all requested server files were already cleaned.
    CleanupPage(Vec<(String, bool)>),
    Cleaned {
        logs: bool,
        server: bool,
        shared: bool,
    },
    Done,
    Joined(String),
    Refused(String),
    Code(String),
    /// The secret of an invitation, and where the server is.
    Invitation {
        secret: String,
        addresses: String,
    },
    /// Open jobs of this worker, and changes of the list.
    Work {
        accepting: bool,
        idle: bool,
        jobs: Vec<Job>,
        list: Vec<Job>,
        seen: i64,
    },
    Sources(Vec<(String, Content)>),
    /// How many bytes of the output the server has.
    Saved(u64),
    List {
        jobs: Vec<Job>,
        results: Vec<Results>,
        seen: i64,
        workers: Vec<Worker>,
        pending: HashMap<String, super::after::Pending>,
        history: HashMap<String, History>,
        names: Vec<(String, String)>,
    },
    /// How much of each file the server has.
    Have(Vec<u64>),
    /// The server needs files that it does not have yet.
    Missing,
    /// The disk of the server is almost full.
    Full,
    /// The bytes follow.
    Output,
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct History {
    pub submitted_at: Option<i64>,
    pub assigned_at: Option<i64>,
    pub queue: Option<(usize, usize)>,
    pub finished_at: Option<i64>,
    pub replaced_by: Option<String>,
    pub resolved_after: Vec<super::after::After>,
    pub position: i64,
    pub recovered: bool,
    pub invalidated: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Worker {
    pub stats: super::metrics::Stats,
    pub name: String,
    pub online: bool,
    pub last_seen_secs: Option<u64>,
    pub capacity: Option<super::placement::Capacity>,
    pub free: Option<super::placement::Free>,
    pub reserved: bool,
    pub reserved_for: Option<String>,
    pub open: Vec<String>,
    pub moving: Vec<Moving>,
}

impl Worker {
    /// A busy worker still counts as a match for a queued job.
    pub(super) fn matches(&self, request: &super::placement::Request) -> bool {
        self.online && self.capacity.as_ref().is_some_and(|c| c.free().allocate(&self.name, request).is_some())
    }
}

impl Moving {
    /// Nobody has looked at these results yet.
    pub fn unknown(job: &str) -> Self {
        Self { job: job.into(), bytes: 0, sent: 0, bytes_per_sec: None, paused: false }
    }
}

/// The server does not answer. This can pass.
#[derive(Debug)]
pub struct Away(String);

impl std::fmt::Display for Away {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Away {}

/// Ask a server. If it refuses, this is an error.
pub fn call(server: &mut Membership, request: &Request, bytes: &[u8]) -> Result<(Reply, Vec<u8>)> {
    match ask(server, request, bytes).map_err(|error| Away(format!("{error:#}")))? {
        (Reply::Refused(why), _) => bail!("{why}"),
        answer => Ok(answer),
    }
}

/// `Have`, as a function.
pub fn have(server: &mut Membership, files: Vec<Content>) -> Result<Vec<u64>> {
    match call(server, &Request::Have(files), &[])?.0 {
        Reply::Have(sizes) => Ok(sizes),
        _ => bail!("unexpected server response to file size query"),
    }
}

/// What a worker said when it last asked.
struct Seen {
    sequence: (i64, u64),
    stats: super::metrics::Stats,
    capacity: Option<super::placement::Capacity>,
    free: Option<super::placement::Free>,
    last: Instant,
    open: Vec<String>,
    moving: Vec<Moving>,
}

#[derive(Default)]
struct Waiting {
    since: Option<Instant>,
    reserved: Option<String>,
    preferred: Option<String>,
}

struct Service {
    default_image: String,
    sweeping: Mutex<Option<HashSet<Content>>>,
    exporting: Mutex<()>,
    sockets: Mutex<HashSet<String>>,
    waiting: Mutex<HashMap<String, Waiting>>,
    volume: Option<Volume>,
    server: Mutex<Server>,
    key: Key,
    addresses: String,
    outputs: PathBuf,
    files: Files,
    /// Whoever refers to files makes sure that nobody deletes them meanwhile.
    using: RwLock<()>,
    workers: Mutex<HashMap<String, Seen>>,
    initial_workers: Vec<String>,
    started: Instant,
    strangers: Mutex<HashMap<IpAddr, usize>>,
}

/// Counts one connection of a stranger.
struct Slot<'a> {
    service: &'a Service,
    address: IpAddr,
}

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        let mut strangers = self.service.strangers.lock();
        if let Some(count) = strangers.get_mut(&self.address) {
            *count -= 1;
            if *count == 0 {
                strangers.remove(&self.address);
            }
        }
    }
}

/// Runs until the process ends. It can end at any moment without harm.
pub fn serve(
    folder: &Path,
    server: Server,
    key: Key,
    listener: &TcpListener,
    addresses: String,
    volume: Option<Volume>,
    default_image: String,
) -> Result<()> {
    server.store().0.execute("INSERT OR IGNORE INTO project_images VALUES ('',?)", [&default_image])?;
    let outputs = folder.join("outputs");
    fs::create_dir_all(&outputs)?;
    let files = Files::open(&folder.join("files"), true)?;
    File::open(folder)?.sync_all()?;
    let initial_workers = server.machines()?;
    let (server, workers, strangers) = (Mutex::new(server), Mutex::default(), Mutex::default());
    let using = RwLock::default();
    let service = Arc::new(Service {
        default_image,
        sweeping: Mutex::default(),
        exporting: Mutex::new(()),
        sockets: Mutex::default(),
        waiting: Mutex::default(),
        volume,
        server,
        key,
        addresses,
        outputs,
        files,
        using,
        workers,
        initial_workers,
        started: Instant::now(),
        strangers,
    });
    service.clone().recover_files()?;
    service.restore_sockets()?;
    for stream in listener.incoming() {
        let service = service.clone();
        let handle = move |stream| {
            if let Err(error) = service.handle(stream) {
                eprintln!("podly server: {error:#}");
            }
        };
        let started = stream.and_then(|stream| thread::Builder::new().spawn(move || handle(stream)));
        if let Err(error) = started {
            // Too many open files or threads. This passes.
            eprintln!("podly server: cannot accept a connection: {error}");
            thread::sleep(Duration::from_millis(100));
        }
    }
    Ok(())
}

impl Service {
    fn handle(self: &Arc<Self>, stream: TcpStream) -> Result<()> {
        let address = stream.peer_addr()?.ip();
        let Some(slot) = self.slot(address) else { return Ok(()) };
        let Some(mut caller) = Caller::accept(stream, &self.key).with_context(|| format!("{address}"))? else {
            return Ok(());
        };
        let member = self.server.lock().member(&digest(caller.token.as_bytes()))?;
        // A stranger keeps the slot to the end.
        let _slot = member.is_none().then_some(slot);
        let (request, bytes) = caller.request(member.is_some())?;
        let (reply, bytes) = match member {
            Some(member) => self.clone().answer(&member, request, &bytes),
            None => self.join(&caller.token, request).map(|name| (Reply::Joined(name), Vec::new())),
        }
        .unwrap_or_else(|error| (Reply::Refused(format!("{error:#}")), Vec::new()));
        caller.answer(&reply, &bytes)
    }

    fn slot(&self, address: IpAddr) -> Option<Slot<'_>> {
        let mut strangers = self.strangers.lock();
        let count = strangers.entry(address).or_default();
        (*count < STRANGERS).then(|| {
            *count += 1;
            Slot { service: self, address }
        })
    }

    fn join(&self, token: &str, request: Request) -> Result<String> {
        let Request::Join { secret, name, volume } = request else {
            if matches!(request, Request::Sync(_)) {
                bail!("worker registration not found on this server. {}", super::REJOIN)
            }
            bail!("unrecognized cluster credentials. Request a new invitation and run `podly cluster join`")
        };
        ensure!(token.len() == 64, "invalid token");
        Volume::check_registration(self.volume.as_ref(), volume.as_deref())?;
        let member = self.server.lock().admit(&secret, &digest(token.as_bytes()), &name)?;
        println!("{} joined", member.name);
        Ok(member.name)
    }

    fn shared_storage(&self, server: &Server) -> Result<Option<(String, u32)>> {
        let Some(volume) = &self.volume else { return Ok(None) };
        let gb = server.store().0.query_row(
            "SELECT coalesce((SELECT value FROM settings WHERE name = 'shared-output-gb'), 100)",
            [],
            |row| row.get(0),
        )?;
        Ok(Some((volume.id.clone(), gb)))
    }

    fn answer(self: Arc<Self>, member: &Member, request: Request, bytes: &[u8]) -> Result<(Reply, Vec<u8>)> {
        let project = (member.role == Role::Agent).then_some(member.id.as_str());
        let allowed = if let Some(project) = project {
            self.check_agent(project, &request)?;
            true
        } else {
            match request {
                Request::Storage
                | Request::JobFiles { .. }
                | Request::LogTail { .. }
                | Request::Page { .. }
                | Request::DefaultImage
                | Request::Images { .. }
                | Request::Resolve { .. }
                | Request::Overview { .. }
                | Request::Workers
                | Request::Join { .. }
                | Request::List { .. }
                | Request::First(_)
                | Request::Look { .. }
                | Request::Read { .. } => true,
                Request::Have(_) | Request::Put(_) | Request::Get(_) => true,
                Request::Publish { .. } => false,
                Request::Previous { .. }
                | Request::Image { .. }
                | Request::Sources { .. }
                | Request::Sync(_)
                | Request::Save { .. }
                | Request::Deliver { .. } => member.role == Role::Machine,
                Request::Doctor
                | Request::Access { .. }
                | Request::Submit { .. }
                | Request::Cancel { .. }
                | Request::OlderThan { .. }
                | Request::Clean { .. }
                | Request::CleanImages { .. }
                | Request::SetLimit { .. }
                | Request::Invite { .. }
                | Request::Remove { .. } => member.role == Role::Admin,
            }
        };
        ensure!(allowed, "run this command on the server host. Workers can inspect jobs and run assigned jobs");
        let mut reply = match request {
            Request::Previous { job } => {
                let server = self.server.lock();
                ensure!(server.had(member, &job)?, "job {job} was not assigned to this worker");
                Reply::Previous(server.reuse(&job)?)
            }
            Request::Storage => {
                let (free, total) = super::files::space(&self.outputs)?;
                Reply::Storage {
                    free,
                    total,
                    shared: self.shared_storage(&self.server.lock())?,
                    image: self.default_image.clone(),
                }
            }
            Request::LogTail { job, stream } => {
                let path = self.output(&job, stream)?;
                let length = path.metadata().map(|m| m.len()).unwrap_or_default();
                return Ok((Reply::Output, self.read(&job, stream, length.saturating_sub(64 * 1024))?));
            }
            Request::JobFiles { job, output, skip } => {
                let manifest = {
                    let server = self.server.lock();
                    let record = server.store().get(&job)?.with_context(|| format!("unknown job {job}"))?;
                    let results = server.results(&job)?;
                    ensure!(!results.as_ref().is_some_and(|r| r.list.is_none()), "files for job {job} were deleted");
                    if output {
                        results.and_then(|r| r.list)
                    } else {
                        serde_json::from_str::<Spec>(&record.spec)?.input
                    }
                };
                let tree = manifest.map(|list| self.files.tree(&list)).transpose()?;
                Reply::JobFiles(tree.map(|tree| FilePage::new(tree, skip)))
            }
            Request::Page { skip } => self.list(project, |server| {
                let mut jobs = server.store.select(
                    r#"WHERE (?1 IS NULL OR project=?1)
                       ORDER BY ("end" IS NOT NULL), (worker IS NULL AND "end" IS NULL),
                       CASE WHEN "end" IS NULL THEN coalesce((SELECT place FROM replacements WHERE new=jobs.id),rowid)
                            ELSE -(SELECT rowid FROM finished WHERE job=jobs.id) END LIMIT 51 OFFSET ?2"#,
                    rusqlite::params![project, i64::try_from(skip)?],
                )?;
                let next = if super::store::page(&mut jobs) { skip + jobs.len() } else { skip };
                Ok((jobs, i64::try_from(next)?))
            })?,
            Request::DefaultImage => Reply::ImageId(self.default_image.clone()),
            Request::Images { project: requested } => {
                Reply::Images(self.server.lock().published_images(project.unwrap_or(&requested), &self.default_image)?)
            }
            Request::Image { id } => Reply::Image(self.export_image(&id)?),
            Request::Publish { name, image } => {
                let _using = self.using.read();
                let contents = image.contents()?;
                ensure!(
                    self.access(project, &contents)?.into_iter().all(|ok| ok) && self.files.ready(&contents)?,
                    "image files are missing"
                );
                self.server.lock().register_image(
                    project.context("build images inside the project sandbox")?,
                    Some(&name),
                    &image,
                )?;
                Reply::ImageId(image.id().to_string())
            }
            Request::Resolve { project: requested, label } => {
                let id = self.server.lock().image_id(project.unwrap_or(&requested), &label, &self.default_image)?;
                Reply::ImageId(id)
            }
            Request::Access { project } => {
                self.open_socket(&project)?;
                Reply::Done
            }
            // The first answer got lost.
            Request::Join { volume, .. } => {
                Volume::check_registration(self.volume.as_ref(), volume.as_deref())?;
                Reply::Joined(member.name.clone())
            }
            Request::Sources { job } => {
                let server = self.server.lock();
                ensure!(server.had(member, &job)?, "job {job} belongs to another worker");
                Reply::Sources(server.sources(&job)?)
            }
            Request::Sync(sync) => self.sync(member, sync)?,
            Request::Save { job, stream, from } => Reply::Saved(self.save(member, &job, stream, from, bytes)?),
            Request::Have(files) => {
                // An interrupted upload may be verified and renamed here.
                let _using = self.using.read();
                let access = self.access(project, &files)?;
                Reply::Have(
                    files
                        .iter()
                        .zip(access)
                        .map(|(c, allowed)| if allowed { self.files.have(c) } else { Ok(0) })
                        .collect::<Result<_>>()?,
                )
            }
            Request::Put(parts) => {
                let _using = self.using.read();
                if almost_full(&self.outputs)? {
                    Reply::Full
                } else {
                    let sizes = self.files.receive(&parts, bytes, project)?;
                    if let Some(id) = project {
                        self.remember(
                            id,
                            parts.iter().zip(&sizes).filter(|(p, n)| p.content.size == **n).map(|(p, _)| &p.content),
                        )?;
                    }
                    Reply::Have(sizes)
                }
            }
            Request::Get(parts) => return Ok((Reply::Output, self.files.get(&parts)?)),
            Request::Deliver { job, list, report } => self.deliver(member, job, list, report)?,
            Request::SetLimit { gb } => {
                ensure!(self.volume.is_some(), "this cluster has no shared volume");
                ensure!(gb > 0, "shared-output-gb must be greater than zero");
                self.server
                    .lock()
                    .store()
                    .0
                    .execute("INSERT OR REPLACE INTO settings VALUES ('shared-output-gb', ?)", [gb])?;
                Reply::Done
            }
            Request::Submit { preview, server, job, spec } => self.submit(project, preview, server, job, spec)?,
            Request::OlderThan { age, after, logs } => {
                Reply::CleanupPage(self.server.lock().older_than(age, &after, project, logs)?)
            }
            Request::Clean { job, dry_run, shared, logs } => self.clean(job, dry_run, shared, logs)?,
            Request::CleanImages { age, dry_run } => {
                // A submission checks its image before it commits the job.
                let using = self.using.write();
                let ids = self.server.lock().clean_images(age, project, &self.default_image, dry_run)?;
                drop(using);
                if !dry_run && !ids.is_empty() {
                    // Another upload may just have found some of the files
                    // here. The sweep leaves those for a day.
                    self.clone().sweep(HashSet::new());
                }
                Reply::Ids(ids)
            }
            Request::Cancel { job } => {
                ensure!(
                    self.server.lock().cancel(&job)?,
                    "cannot cancel job {job}. The job is unknown, finished or already canceled"
                );
                Reply::Done
            }
            Request::Overview { skip } => self.list(project, |server| server.overview(project, skip))?,
            Request::Workers | Request::Doctor => Reply::Workers(self.worker_list(&self.server.lock())?),
            Request::List { seen } => self.list(project, |server| server.store().project_changes(seen, project))?,
            Request::First(ids) => {
                use rusqlite::OptionalExtension;
                // One snapshot, including jobs that ended during the client’s poll.
                let first = self.server.lock().store().0.query_row(
                    r#"SELECT f.job FROM finished f JOIN jobs j ON j.id=f.job
                    WHERE f.job IN (SELECT value FROM json_each(?)) AND (
                        EXISTS (SELECT 1 FROM results WHERE job=f.job)
                        OR json_extract(j."end",'$.outcome')='not_started'
                        OR (NOT EXISTS (SELECT 1 FROM members WHERE id=j.worker)
                            AND NOT EXISTS (SELECT 1 FROM former_ids k JOIN members m ON m.id=k.current_id WHERE k.id=j.worker))
                    ) ORDER BY f.at,f.job LIMIT 1"#,
                    [serde_json::to_string(&ids)?],|row|row.get(0)
                ).optional()?;
                Reply::First(first)
            }
            Request::Look { job } => self.list(project, |server| {
                let found = server.store().get(&job)?.with_context(|| format!("unknown job {job}"))?;
                Ok((vec![found], 0))
            })?,
            Request::Read { job, stream, from } => return Ok((Reply::Output, self.read(&job, stream, from)?)),
            Request::Invite { code: true } => Reply::Code(self.key.codes.issue(self.server.lock().invite()?)?),
            Request::Invite { code: false } => {
                Reply::Invitation { secret: self.server.lock().invite()?, addresses: self.addresses.clone() }
            }
            Request::Remove { name } => {
                // Sync checks the membership and records contact under this same lock.
                let mut server = self.server.lock();
                let mut reports = self.workers.lock();
                if let Some(report) = reports.get(&name) {
                    ensure!(
                        report.last.elapsed() >= ONLINE,
                        "{name} is online. On {name}, run podly worker stop --drain --wait to finish assigned jobs or podly worker stop --wait to cancel assigned jobs. Wait {} seconds after the last worker report before removal",
                        ONLINE.as_secs()
                    );
                } else {
                    // A restart loses report times for existing registrations.
                    ensure!(
                        self.started.elapsed() >= ONLINE || !self.initial_workers.contains(&name),
                        "no report from {name} since the server restart. Wait {} seconds after restart before removal",
                        ONLINE.as_secs()
                    );
                }
                let ids: Vec<_> =
                    server.names()?.into_iter().filter_map(|(id, worker)| (worker == name).then_some(id)).collect();
                let assignments = server.granted(&ids)?.into_iter().map(|job| job.id).collect();
                server.remove(&name)?;
                reports.remove(&name);
                Reply::Ids(assignments)
            }
        };
        if let Some(project) = project {
            self.restrict(project, &mut reply)?;
        }
        Ok((reply, Vec::new()))
    }

    fn submit(&self, project: Option<&str>, preview: bool, server: String, job: String, spec: String) -> Result<Reply> {
        ensure!(server == self.key.id, "job belongs to another server");
        super::check_id(&job)?;
        let _using = self.using.read();
        let mut settings: Spec = serde_json::from_str(&spec).context("invalid job specification")?;
        settings.resources.check()?;
        settings.runtime.check()?;
        if settings.runtime.mounts.iter().any(|mount| mount.starts_with("shared")) {
            ensure!(self.volume.is_some(), "shared mounts require a cluster configured with --shared-data");
        }
        settings.workspace()?;
        ensure!(
            !settings.command_file || (settings.bash && settings.input.is_some() && settings.script.is_empty()),
            "expected a shell command file"
        );
        if let Some(project) = project {
            settings.project = project.to_owned();
        }
        {
            let owner = self.server.lock();
            if let Some(label) = &settings.image {
                settings.image = Some(owner.image_id(&settings.project, label, &self.default_image)?);
            }
            // An exact retry confirms the old submission, even after cleanup.
            // Never ask the client to upload the deleted files again.
            if let Some(original) = owner.store().get(&job)? {
                ensure!(original.server == server, "job ID {job} belongs to another server");
                let prior: Spec = serde_json::from_str(&original.spec)?;
                settings.image = settings.image.or(prior.image);
                settings.shared_output_gb = prior.shared_output_gb;
                ensure!(
                    original.spec == serde_json::to_string(&settings)?,
                    "job ID {job} already belongs to a different submission"
                );
                if preview {
                    let resolved_after = owner.resolved_after(&original, &settings.after);
                    return Ok(Reply::Preview {
                        image_bytes: owner.image_bytes(settings.image.as_deref())?,
                        dependency_bytes: None,
                        image: settings.image,
                        pending: None,
                        resolved_after,
                    });
                }
                return Ok(Reply::Submitted(None));
            }
        }
        if settings.image.is_none() && !self.default_image.is_empty() {
            settings.image = Some(self.default_image.clone());
        }
        if !preview && let Some(input) = &settings.input {
            if !self.access(project, std::slice::from_ref(input))?.into_iter().all(|yes| yes) {
                return Ok(Reply::Missing);
            }
            let Some(tree) = self.files.complete(input)? else { return Ok(Reply::Missing) };
            ensure!(
                !settings.command_file || matches!(tree.0.get("command"), Some(super::files::Entry::File { .. })),
                "missing shell command file"
            );
            let contents: Vec<_> = tree.contents().into_iter().cloned().collect();
            if !self.access(project, &contents)?.into_iter().all(|yes| yes) {
                return Ok(Reply::Missing);
            }
            ensure!(
                project.is_none()
                    || tree.0.iter().all(|(path, entry)| {
                        match path.split_once('/') {
                            None if path == "command" => settings.command_file,
                            None => {
                                matches!(path.as_str(), "input" | "worktree")
                                    && matches!(entry, super::files::Entry::Folder)
                            }
                            Some((dir, _)) => matches!(dir, "input" | "worktree"),
                        }
                    }),
                "expected input or worktree files"
            );
            if project.is_none() && !settings.project.is_empty() {
                self.remember(&settings.project, contents.iter().chain([input]))?;
            }
        }
        let mut owner = self.server.lock();
        let mut pending = None;
        let mut dependency_bytes = Some(0u64);
        if !settings.after.is_empty() {
            if !preview {
                let tree = settings.input.as_ref().map(|c| self.files.tree(c)).transpose()?.unwrap_or_default();
                super::after::check_names(&settings.after, &tree)?;
            }
            pending = owner.pending(&settings.after, None)?;
            for dep in settings.after.iter().filter(|d| d.target().is_some()) {
                let upstream = owner.latest(&dep.job)?;
                if upstream.end.is_some_and(|e| e.outcome == super::Outcome::Succeeded)
                    && !owner.invalidated(&upstream.id)?
                    && let Some(result) = owner.results(&upstream.id)?
                {
                    ensure!(
                        result.report.delivery != Delivery::Lost,
                        "the previous server received the results of job {}. The current server does not have those files",
                        upstream.id
                    );
                    let list = result.list.context("the dependency's output files were deleted")?;
                    let mut selected = Default::default();
                    dep.select(&upstream.id, &self.files.tree(&list)?, &mut selected)?;
                    dependency_bytes = dependency_bytes.and_then(|bytes| bytes.checked_add(selected.bytes()));
                } else {
                    dependency_bytes = None;
                }
            }
        }
        settings.shared_output_gb = self.shared_storage(&owner)?.map(|(_, gb)| gb);
        if preview {
            if let Some(old) = &settings.replaces {
                owner.replaceable(old, &settings)?;
            }
            for dep in &mut settings.after {
                dep.job = owner.latest(&dep.job)?.id;
            }
            return Ok(Reply::Preview {
                image_bytes: owner.image_bytes(settings.image.as_deref())?,
                dependency_bytes,
                image: settings.image,
                pending,
                resolved_after: settings.after,
            });
        }
        if let Some(old) = &settings.replaces {
            owner.replace(&server, &job, old, &settings)?;
        } else {
            owner.submit(&server, &job, &serde_json::to_string(&settings)?)?;
        }
        step("submitted");
        Ok(Reply::Submitted(pending))
    }

    fn clean(self: &Arc<Self>, job: String, dry_run: bool, shared: bool, remove_logs: bool) -> Result<Reply> {
        let known = self.server.lock().store().get(&job)?.with_context(|| format!("unknown job {job}"))?;
        ensure!(
            known.end.is_some(),
            "job {job} has not finished. Wait for completion or cancel the job before cleanup"
        );
        if shared {
            self.server.lock().check_cleanup(&known)?;
        }
        // Never hold the server lock while accessing a network file system.
        let shared =
            shared && self.volume.as_ref().context("this cluster has no shared volume")?.clean(&known, dry_run)?;
        // Keep the manifests until the next sweep has them in its batch.
        let _using = self.using.read();
        let mut server = self.server.lock();
        // Recheck under the commit lock. The worker may have rejoined.
        server.check_cleanup(&known)?;
        let logs = remove_logs && !server.logs_deleted(&job)?;
        let lists = server.lists(Some(&job))?;
        let present = !lists.is_empty() || server.results(&job)?.is_none();
        if !dry_run {
            if present || logs {
                server.clean(&job, logs)?;
            }
            drop(server);
            if present {
                self.clone().sweep(lists);
                step("cleaned");
            }
            if remove_logs {
                for stream in [Stream::Stdout, Stream::Stderr] {
                    Self::unlink_log(&self.outputs.join(format!("{}.{}", known.id, stream.file())))?;
                }
            }
        }
        Ok(Reply::Cleaned { server: present, shared, logs })
    }

    fn export_image(&self, id: &str) -> Result<super::images::Image> {
        let _export = self.exporting.lock();
        let _using = self.using.read();
        if let Some(image) = self.server.lock().image(id)? {
            return Ok(image);
        }
        self.server.lock().image_id("", id, &self.default_image)?;
        let staging = tempfile::tempdir()?;
        let (image, capture) = super::images::Image::export(id, &staging.path().join("oci"))?;
        let mut upload = super::files::Upload::new(capture);
        upload.compare(|files| files.iter().map(|c| self.files.have(c)).collect())?;
        while !upload.is_done() {
            ensure!(!almost_full(&self.outputs)?, "server disk almost full");
            upload.step(|parts, bytes| self.files.put(&parts, bytes))?;
        }
        ensure!(self.files.ready(&image.contents()?)?, "image files are missing");
        self.server.lock().register_image("", None, &image)?;
        Ok(image)
    }

    fn sync(&self, member: &Member, sync: Sync) -> Result<Reply> {
        Volume::check_registration(self.volume.as_ref(), sync.volume.as_deref())?;
        let mut server = self.server.lock();
        ensure!(server.member(&member.id)?.as_ref() == Some(member), "worker registration was removed");
        ensure!(
            self.workers.lock().get(&member.name).is_none_or(|w| sync.sequence > w.sequence),
            "this worker report has been superseded"
        );
        let mut ids = vec![member.id.clone()];
        for token in &sync.former {
            ids.push(digest(token.as_bytes()));
            server.was(member, &digest(token.as_bytes()))?;
        }
        for (job, key) in &sync.workspaces {
            ensure!(sync.open.contains(job), "unreported build");
            server.store().0.execute(
                "INSERT INTO recovering VALUES (?,?,?) ON CONFLICT(job)
                 DO UPDATE SET member=excluded.member WHERE member<>excluded.member",
                [job, &member.id, key],
            )?;
        }
        server.learn(&sync.news, &ids)?;
        for job in sync.returned {
            ensure!(
                sync.news
                    .iter()
                    .any(|j| j.id == job && j.end.is_some() && j.worker.as_ref().is_some_and(|key| ids.contains(key))),
                "invalid previous delivery"
            );
            server.deliver(&Results {
                job,
                list: None,
                files: 0,
                bytes: 0,
                report: Report {
                    delivery: Delivery::Lost,
                    problem: "the worker sent the results to the previous server".into(),
                    ..Default::default()
                },
            })?;
        }
        if sync.news.iter().any(|job| job.end.is_some()) {
            step("learned");
        }
        server.compare(&sync.open)?;
        let held = server.held(&ids, &sync.open)?;
        // A worker catching up with a new server may still have jobs missing
        // from its first batch of news. Wait for their resource reservations.
        let capacity = sync
            .capacity
            .filter(|_| sync.open.iter().all(|id| held.iter().any(|job| &job.id == id && !job.spec.is_empty())));
        if let Some(capacity) = capacity.as_ref() {
            self.schedule(&mut server, member, capacity, &held)?;
        } else {
            for waiting in self.waiting.lock().values_mut() {
                if waiting.reserved.as_ref() == Some(&member.name) {
                    waiting.reserved = None;
                }
            }
        }
        let mut jobs = server.held(&ids, &sync.open)?;
        let accepting = capacity.is_some();
        let idle = jobs.is_empty();
        let free = capacity.as_ref().map(|capacity| super::placement::available(capacity, &jobs)).transpose()?;
        // Account for all assignments, but avoid resending large commands
        // the worker already has. Leave room for a page of changes too.
        jobs.retain(|job| {
            job.canceled || (!sync.open.contains(&job.id) && !sync.stats.incoming.iter().any(|item| item.job == job.id))
        });
        super::store::shorten(&mut jobs);
        self.workers.lock().insert(
            member.name.clone(),
            Seen {
                sequence: sync.sequence,
                stats: *sync.stats,
                last: Instant::now(),
                open: sync.open,
                moving: sync.moving,
                capacity,
                free,
            },
        );
        let (mut list, mut seen) = server.store().changes(sync.seen)?;
        // A single legacy record can exceed the current page size.
        if serde_json::to_vec(&(&jobs, &list))?.len() > 15 << 20 {
            list.clear();
            seen = sync.seen;
        }
        Ok(Reply::Work { accepting, idle, jobs, list, seen })
    }

    fn schedule(
        &self,
        server: &mut Server,
        member: &Member,
        capacity: &super::placement::Capacity,
        held: &[Job],
    ) -> Result<()> {
        let mut free = super::placement::available(capacity, held)?;
        let now = Instant::now();
        let mut waiting = self.waiting.lock();
        let mut builds = ActiveBuilds::default();
        let queue = server.queue()?;
        let queued: HashSet<_> = queue.iter().filter(|j| server.waits(j)).map(|j| &j.id).collect();
        let workers = self.workers.lock();
        // Rebuild this worker's reservation in queue order. A previously
        // blocked job may now be ready ahead of the old reservation.
        waiting.retain(|id, wait| {
            if wait
                .reserved
                .as_ref()
                .is_some_and(|w| w == &member.name || workers.get(w).is_none_or(|seen| seen.last.elapsed() >= ONLINE))
            {
                wait.reserved = None;
            }
            queued.contains(id)
        });
        let mut reserved = false;
        for job in queue.iter().filter(|j| queued.contains(&j.id)) {
            let spec: Spec = serde_json::from_str(&job.spec)?;
            let key = spec.workspace()?;
            if !builds.ready(server, &spec, key.as_deref())? {
                waiting.remove(&job.id);
                continue;
            }
            let wait = waiting.entry(job.id.clone()).or_default();
            let since = *wait.since.get_or_insert(now);
            // Both timers start when dependencies and the workspace are ready.
            wait.preferred = None;
            if now.duration_since(since) < super::placement::GRACE
                && let Some(key) = &key
                && let Some(prior) = server.previous_build(key)?
                && prior.end.is_some_and(|end| end.keeps_workspace())
                && let Some(id) = prior.worker
                && let Some(owner) = server.member(&id)?
                && serde_json::from_str::<Spec>(&prior.spec)?.image == spec.image
                && let Some(seen) = workers.get(&owner.name)
                && seen.last.elapsed() < ONLINE
                && seen.capacity.as_ref().is_some_and(|c| c.free().allocate(&owner.name, &spec.resources).is_some())
            {
                wait.preferred = Some(owner.name);
                if id != member.id {
                    continue;
                }
            }
            let request = spec.resources;
            if let Some(devices) = free.allocate(&member.name, &request) {
                let assigned = if let Some(key) = &key {
                    server.assign_build(job, &member.id, devices.clone(), key, &mut builds)?
                } else {
                    server.assign(&job.id, &member.id, devices.clone())?
                };
                if assigned {
                    free.hold(&request, &devices);
                    waiting.remove(&job.id);
                    step("granted");
                }
                continue;
            }
            if !reserved
                && wait.reserved.is_none()
                && now.duration_since(since) >= super::placement::GRACE
                && capacity.free().allocate(&member.name, &request).is_some()
            {
                wait.reserved = Some(member.name.clone());
                reserved = true;
                free.reserve(&request);
            }
            // A later build on any worker would occupy the workspace.
            if wait.reserved.is_some()
                && let Some(key) = key
            {
                builds.protect(server, key, &job.id)?;
            }
        }
        Ok(())
    }

    fn unlink_log(path: &Path) -> Result<()> {
        match fs::remove_file(path) {
            Ok(()) => step("erased_log"),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        Ok(())
    }

    /// A crash may have left either stream after the deletion was committed.
    fn recover_logs(&self) -> Result<()> {
        for entry in fs::read_dir(&self.outputs)? {
            let entry = entry?;
            let name = entry.file_name();
            if let Some((job, "stdout" | "stderr")) = name.to_str().and_then(|s| s.split_once('.'))
                && self.server.lock().logs_deleted(job)?
            {
                Self::unlink_log(&entry.path())?;
            }
        }
        Ok(())
    }

    fn output(&self, job: &str, stream: Stream) -> Result<PathBuf> {
        // Only an ID that is in the list becomes a path.
        let job = self.server.lock().store().get(job)?.with_context(|| format!("unknown job {job}"))?;
        Ok(self.outputs.join(format!("{}.{}", job.id, stream.file())))
    }

    /// Add output that follows directly on what is there. Returns how much
    /// that is, so that the worker knows how to go on.
    fn save(&self, member: &Member, job: &str, stream: Stream, from: u64, bytes: &[u8]) -> Result<u64> {
        let path = self.output(job, stream)?;
        let server = self.server.lock();
        ensure!(server.had(member, job)?, "job {job} belongs to another worker");
        // A manifest or cleanup record closes both streams. Acknowledge
        // retries without extending a retained prefix or recreating a file.
        if server.results(job)?.is_some() {
            return Ok(LONGEST_OUTPUT as u64);
        }
        let mut file = File::options().create(true).append(true).open(path)?;
        let have = file.metadata()?.len();
        let mut saved = have;
        if from == have && !bytes.is_empty() {
            saved += bytes.len() as u64;
            ensure!(saved <= LONGEST_OUTPUT as u64, "job log exceeds the {LONGEST_OUTPUT}-byte limit per stream");
            file.write_all(bytes)?;
        }
        // A worker can discard the local log after this acknowledgement.
        // A repeated request might follow an interrupted write or sync.
        if saved != 0 {
            file.sync_data()?;
            if have == 0 || from != have {
                File::open(&self.outputs)?.sync_all()?;
            }
        }
        Ok(saved)
    }

    fn read(&self, job: &str, stream: Stream, from: u64) -> Result<Vec<u8>> {
        let path = self.output(job, stream)?;
        // Cleanup cannot unlink the log between the check and the open.
        let server = self.server.lock();
        ensure!(!server.logs_deleted(job)?, "logs for job {job} were deleted");
        let mut bytes = Vec::new();
        let mut file = match File::open(path) {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(bytes),
            Err(e) => return Err(e).context("cannot open the job log on the server"),
        };
        drop(server);
        file.seek(SeekFrom::Start(from))?;
        file.take(PIECE).read_to_end(&mut bytes)?;
        Ok(bytes)
    }

    /// The worker deletes its copy after this. So everything must be here.
    fn deliver(&self, member: &Member, job: String, list: Content, report: Report) -> Result<Reply> {
        let _using = self.using.read();
        {
            let server = self.server.lock();
            ensure!(server.had(member, &job)?, "job {job} belongs to another worker");
            if server.results(&job)?.is_some() {
                return Ok(Reply::Done);
            }
        }
        let Some(tree) = self.files.complete(&list)? else { return Ok(Reply::Missing) };
        let (files, bytes) = (tree.files().count() as u64, tree.bytes());
        let known = self.server.lock().store().get(&job)?.with_context(|| format!("unknown job {job}"))?;
        let spec: Spec =
            serde_json::from_str(&known.spec).context("waiting for the worker to report the job settings")?;
        if !spec.project.is_empty() {
            self.remember(&spec.project, tree.contents().into_iter().chain([&list]))?;
        }
        self.server.lock().deliver(&Results { job, list: Some(list), files, bytes, report })?;
        step("delivered");
        Ok(Reply::Done)
    }

    /// A crash can leave any subset of a cleaned job's files, even after
    /// deleting the manifest. Reclaim everything without a live reference.
    /// Take the lock before opening either listener to new uploads.
    fn recover_files(self: Arc<Self>) -> Result<()> {
        let (started, ready) = std::sync::mpsc::channel();
        thread::Builder::new().spawn(move || {
            let using = self.using.write();
            let _ = started.send(());
            if let Err(error) = self.sweep_now(None) {
                eprintln!("podly server: cannot delete old files: {error:#}");
            }
            drop(using);
            if let Err(error) = self.recover_logs() {
                eprintln!("podly server: cannot delete old logs: {error:#}");
            }
        })?;
        Ok(ready.recv()?)
    }

    /// Delete files that no job needs any more, in the background. Those from
    /// these lists go at once. Others could belong to a job that is just being
    /// submitted, so they stay for a day.
    fn sweep(self: Arc<Self>, old: HashSet<Content>) {
        // Batch concurrent cleanup requests. A thousand finished jobs should
        // not cause a thousand disk walks or a thousand threads.
        let mut next = self.sweeping.lock();
        if let Some(waiting) = next.as_mut() {
            waiting.extend(old);
            return;
        }
        *next = Some(old);
        drop(next);
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(100));
            let _using = self.using.write();
            let Some(old) = self.sweeping.lock().take() else { return };
            if let Err(error) = self.sweep_now(Some(&old)) {
                eprintln!("podly server: cannot delete old files: {error:#}");
            }
        });
    }

    fn sweep_now(&self, old: Option<&HashSet<Content>>) -> Result<()> {
        // If any list is unreadable, delete nothing.
        let hashes = |lists: &HashSet<Content>| -> Result<HashSet<String>> {
            let mut hashes = HashSet::new();
            for list in lists {
                hashes.extend(self.files.tree(list)?.contents().into_iter().map(|content| content.hash.clone()));
                hashes.insert(list.hash.clone());
            }
            Ok(hashes)
        };
        let needed = self.server.lock().lists(None)?;
        let mut needed = hashes(&needed)?;
        needed.extend(self.server.lock().image_files()?);
        let old = old.map(hashes).transpose()?;
        let freed = self.files.sweep(&needed, old.as_ref())?;
        if freed > 0 {
            println!("deleted {}", bytes(freed));
        }
        Ok(())
    }

    fn worker_list(&self, server: &Server) -> Result<Vec<Worker>> {
        let names = server.machines()?;
        let waiting = self.waiting.lock();
        let reports = self.workers.lock();
        let mut workers = Vec::with_capacity(names.len());
        for name in names {
            let mut worker = Worker { name, ..Default::default() };
            if let Some(seen) = reports.get(&worker.name) {
                worker.stats = seen.stats.clone();
                worker.last_seen_secs = Some(seen.last.elapsed().as_secs());
                worker.capacity = seen.capacity.clone();
                worker.free = seen.free.clone();
                if let Some(free) = &mut worker.free
                    && let Some((id, _)) = waiting.iter().find(|(_, w)| w.reserved.as_ref() == Some(&worker.name))
                    && let Some(job) = server.store().get(id)?
                    && server.waits(&job)
                {
                    free.reserve(&serde_json::from_str::<Spec>(&job.spec)?.resources);
                    worker.reserved_for = Some(id.clone());
                    worker.reserved = true;
                }
                worker.online = seen.last.elapsed() < ONLINE;
                worker.open = seen.open.clone();
                worker.moving = seen.moving.clone();
            } else {
                worker.stats.state = "registered".into();
            }
            workers.push(worker);
        }
        Ok(workers)
    }

    // Select jobs and read their history and results under the same lock.
    fn list(&self, project: Option<&str>, select: impl FnOnce(&Server) -> Result<(Vec<Job>, i64)>) -> Result<Reply> {
        let server = self.server.lock();
        let (jobs, seen) = select(&server)?;
        let workers = self.worker_list(&server)?;
        let mut results = Vec::new();
        let mut pending = HashMap::new();
        let mut history = HashMap::new();
        let mut builds = ActiveBuilds::default();
        // Only count visible jobs that still need a grant, including blocked jobs.
        let mut queue = HashMap::new();
        if jobs.iter().any(|j| server.waits(j)) {
            let mut waiting = server.store.0.prepare_cached(
                r#"SELECT id FROM jobs WHERE "end" IS NULL AND worker IS NULL AND NOT canceled
                   AND server=?1 AND (?2 IS NULL OR project=?2)
                   ORDER BY coalesce((SELECT place FROM replacements WHERE new=jobs.id),rowid)"#,
            )?;
            for (index, id) in
                waiting.query_map(rusqlite::params![server.id(), project], |r| r.get::<_, String>(0))?.enumerate()
            {
                queue.insert(id?, index + 1);
            }
        }
        let mut record = server.store.0.prepare_cached(
            r#"SELECT (SELECT at FROM finished WHERE job=?1),
              (SELECT new FROM replacements WHERE old=?1),
              CASE WHEN "end" IS NULL THEN coalesce((SELECT place FROM replacements WHERE new=?1),rowid)
                   ELSE -(SELECT rowid FROM finished WHERE job=jobs.id) END,
              (SELECT submitted FROM job_times WHERE job=?1), (SELECT assigned FROM job_times WHERE job=?1)
              FROM jobs WHERE id=?1"#,
        )?;
        for job in &jobs {
            let mut info = record.query_row([&job.id], |r| {
                Ok(History {
                    submitted_at: r.get(3)?,
                    assigned_at: r.get(4)?,
                    queue: queue.get(&job.id).map(|&i| (i, queue.len())),
                    finished_at: r.get(0)?,
                    replaced_by: r.get(1)?,
                    position: r.get(2)?,
                    recovered: false,
                    invalidated: false,
                    resolved_after: vec![],
                })
            })?;
            // A replacement server knows when it learned about a job, not
            // when the original server accepted or assigned it.
            if job.server != server.id() {
                info.submitted_at = None;
                info.assigned_at = None;
            }
            info.invalidated = job.worker.is_some() && server.invalidated(&job.id)?;
            info.recovered = job.end.is_none() && job.server != server.id() && !server.lost(job)?;
            let spec = if job.spec.is_empty() { Spec::default() } else { serde_json::from_str(&job.spec)? };
            info.resolved_after = server.resolved_after(job, &spec.after);
            history.insert(job.id.clone(), info);
            if server.waits(job) && !job.spec.is_empty() {
                let key = spec.workspace()?;
                if let Some(reason) = builds.pending(&server, &spec, key.as_deref(), &workers)? {
                    pending.insert(job.id.clone(), reason);
                } else if key.is_some()
                    && let Some(name) = self
                        .waiting
                        .lock()
                        .get(&job.id)
                        .filter(|w| w.since.is_some_and(|start| start.elapsed() < super::placement::GRACE))
                        .and_then(|w| w.preferred.clone())
                    && workers.iter().any(|w| w.online && w.name == name && w.capacity.is_some())
                {
                    pending.insert(job.id.clone(), super::after::Pending::Preferred(name));
                }
            }
            results.extend(server.results(&job.id)?);
        }
        Ok(Reply::List { jobs, results, seen, workers, pending, history, names: server.names()? })
    }
}

impl Server {
    // A dry run must never export an image just to estimate its size.
    fn image_bytes(&self, id: Option<&str>) -> Result<Option<u64>> {
        let Some(id) = id else { return Ok(Some(0)) };
        let Some(image) = self.image(id)? else { return Ok(None) };
        Ok(image.contents()?.iter().try_fold(0u64, |bytes, file| bytes.checked_add(file.size)))
    }

    fn resolved_after(&self, job: &Job, requested: &[super::after::After]) -> Vec<super::after::After> {
        let mut resolved = requested.to_vec();
        for (index, dep) in resolved.iter_mut().enumerate() {
            // A replacement server can have an incomplete copy of the history.
            if let Ok(id) = self.producer(job, index, &dep.job) {
                dep.job = id;
            }
        }
        resolved
    }
}

#[cfg(test)]
mod supply;
#[cfg(test)]
mod tests;
