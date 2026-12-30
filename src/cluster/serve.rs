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
    Job, Member, Membership, Results, Role, Server,
    container::{LONGEST_OUTPUT, Spec, Stream},
    digest,
    files::{Content, Files, Part, almost_full},
    link::{Caller, Key, ask},
    step,
    volume::Volume,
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
        problem: String,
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
        skip: usize,
    },
    Workers,
    /// Jobs that changed after `seen`.
    List {
        seen: i64,
    },
    Sources {
        job: String,
    },
    /// Only this job.
    Look {
        job: String,
    },
    /// Delete the inputs and results of a job that is over.
    OlderThan {
        age: u32,
        after: String,
    },
    Clean {
        logs: bool,
        job: String,
        dry_run: bool,
        shared: bool,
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
    Invite,
    Remove {
        name: String,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Sync {
    pub sequence: (i64, u64),
    #[serde(default)]
    pub stats: Box<super::metrics::Stats>,
    /// Tokens from earlier servers. They prove which old jobs this worker had.
    pub former: Vec<String>,
    /// Records from the worker's journal and from its copy of the list.
    pub news: Vec<Job>,
    /// Completed journal entries whose files were returned to a different server.
    pub returned: Vec<String>,
    /// The worker's open jobs, and how many it takes at once.
    pub open: Vec<String>,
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
    /// The disk of the server is almost full, so they wait.
    pub paused: bool,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Reply {
    Previous(Option<String>),
    Image(super::images::Image),
    ImageId(String),
    Workers(Vec<Worker>),
    Storage {
        free: u64,
        total: u64,
        shared_output_gb: Option<u32>,
        image: String,
    },
    Ids(Vec<String>),
    Cleaned {
        logs: bool,
        server: bool,
        shared: bool,
    },
    Done,
    Joined(String),
    Refused(String),
    /// The secret of an invitation, and where the server is.
    Invitation {
        secret: String,
        addresses: String,
    },
    /// Open jobs of this worker, and changes of the list.
    Work {
        jobs: Vec<Job>,
        list: Vec<Job>,
        seen: i64,
    },
    Sources(Vec<Content>),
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
    pub finished_at: Option<i64>,
    pub replaced_by: Option<String>,
    pub resolved_after: Vec<super::after::After>,
    pub position: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Worker {
    pub stats: super::metrics::Stats,
    pub name: String,
    pub online: bool,
    pub last_seen_secs: u64,
    pub capacity: Option<super::placement::Capacity>,
    pub free: Option<super::placement::Free>,
    pub reserved: bool,
    pub reserved_for: Option<String>,
    pub open: Vec<String>,
    pub moving: Vec<Moving>,
}

impl Moving {
    /// Nobody has looked at these results yet.
    pub fn unknown(job: &str) -> Self {
        Self { job: job.into(), bytes: 0, sent: 0, paused: false }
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
        _ => bail!("unexpected answer"),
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
        strangers,
    });
    service.restore_sockets()?;
    service.clone().sweep(HashSet::new());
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
        let mut caller = Caller::accept(stream, &self.key).with_context(|| format!("{address}"))?;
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
            bail!("this server does not know you. Ask for an invitation and join it")
        };
        ensure!(token.len() == 64, "invalid token");
        self.check_volume(volume.as_deref())?;
        let member = self.server.lock().admit(&secret, &digest(token.as_bytes()), &name)?;
        println!("{} joined", member.name);
        Ok(member.name)
    }

    fn shared_output_gb(&self, server: &Server) -> Result<Option<u32>> {
        if self.volume.is_none() {
            return Ok(None);
        }
        Ok(Some(server.store().0.query_row(
            "SELECT coalesce((SELECT value FROM settings WHERE name = 'shared-output-gb'), 100)",
            [],
            |row| row.get(0),
        )?))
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
                | Request::Resolve { .. }
                | Request::Overview { .. }
                | Request::Workers
                | Request::Join { .. }
                | Request::List { .. }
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
                Request::Access { .. }
                | Request::Submit { .. }
                | Request::Cancel { .. }
                | Request::OlderThan { .. }
                | Request::Clean { .. }
                | Request::SetLimit { .. }
                | Request::Invite
                | Request::Remove { .. } => member.role == Role::Admin,
            }
        };
        ensure!(allowed, "only the machine of the server can do this. Other machines can look at jobs and run them");
        let mut reply = match request {
            Request::Previous { job } => {
                let server = self.server.lock();
                ensure!(server.had(member, &job)?, "not assigned to this worker");
                Reply::Previous(server.reuse(&job)?)
            }
            Request::Storage => {
                let (free, total) = super::files::space(&self.outputs)?;
                Reply::Storage {
                    free,
                    total,
                    shared_output_gb: self.shared_output_gb(&self.server.lock())?,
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
                    let record = server.store().get(&job)?.context("unknown job")?;
                    let results = server.results(&job)?;
                    ensure!(!results.as_ref().is_some_and(|r| r.list.is_none()), "files deleted");
                    if output {
                        results.and_then(|r| r.list)
                    } else {
                        serde_json::from_str::<Spec>(&record.spec)?.input
                    }
                };
                let tree = manifest.map(|list| self.files.tree(&list)).transpose()?.unwrap_or_default();
                Reply::Ids(tree.0.into_keys().skip(skip).take(100).collect())
            }
            Request::Page { skip } => {
                let jobs = self.server.lock().store.select(
                    r#"WHERE (?1 IS NULL OR (spec<>'' AND json_extract(spec,'$.project')=?1))
                       ORDER BY ("end" IS NOT NULL), (worker IS NULL AND "end" IS NULL),
                       CASE WHEN "end" IS NULL THEN coalesce((SELECT place FROM replacements WHERE new=jobs.id),rowid)
                            ELSE -(SELECT rowid FROM finished WHERE job=jobs.id) END LIMIT 51 OFFSET ?2"#,
                    rusqlite::params![project, i64::try_from(skip)?],
                )?;
                self.page(jobs, skip)?
            }
            Request::DefaultImage => Reply::ImageId(self.default_image.clone()),
            Request::Image { id } => Reply::Image(self.export_image(&id)?),
            Request::Publish { name, image } => {
                let _using = self.using.read();
                let contents = image.contents()?;
                ensure!(
                    self.access(project, &contents)?.into_iter().all(|ok| ok)
                        && self.files.missing(&contents)?.is_empty(),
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
                self.check_volume(volume.as_deref())?;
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
                if almost_full(&self.outputs)? {
                    Reply::Full
                } else {
                    let _using = self.using.read();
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
            Request::Deliver { job, list, problem } => self.deliver(member, job, list, problem)?,
            Request::SetLimit { gb } => {
                ensure!(self.volume.is_some(), "this cluster has no shared volume");
                ensure!(gb > 0, "the limit must be positive");
                self.server
                    .lock()
                    .store()
                    .0
                    .execute("INSERT OR REPLACE INTO settings VALUES ('shared-output-gb', ?)", [gb])?;
                Reply::Done
            }
            Request::Submit { preview, server, job, spec } => {
                ensure!(server == self.key.id, "job belongs to another server");
                super::check_id(&job)?;
                let _using = self.using.read();
                let mut settings: Spec = serde_json::from_str(&spec).context("cannot understand the job")?;
                settings.resources.check()?;
                settings.runtime.check()?;
                settings.workspace()?;
                ensure!(
                    !settings.command_file || (settings.bash && settings.input.is_some() && settings.script.is_empty()),
                    "expected a shell command file"
                );
                if let Some(project) = project {
                    settings.project = project.to_owned();
                }
                if !preview && let Some(input) = &settings.input {
                    if !self.access(project, std::slice::from_ref(input))?.into_iter().all(|yes| yes) {
                        return Ok((Reply::Missing, Vec::new()));
                    }
                    let Some(tree) = self.files.complete(input)? else { return Ok((Reply::Missing, Vec::new())) };
                    ensure!(
                        !settings.command_file
                            || matches!(tree.0.get("command"), Some(super::files::Entry::File { .. })),
                        "missing shell command file"
                    );
                    let contents: Vec<_> = tree.contents().into_iter().cloned().collect();
                    if !self.access(project, &contents)?.into_iter().all(|yes| yes) {
                        return Ok((Reply::Missing, Vec::new()));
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
                if !settings.after.is_empty() && owner.store().get(&job)?.is_none() {
                    if !preview {
                        let tree = settings.input.as_ref().map(|c| self.files.tree(c)).transpose()?.unwrap_or_default();
                        super::after::check_names(&settings.after, &tree)?;
                    }
                    owner.pending(&settings.after, None)?;
                    for dep in settings.after.iter().filter(|d| d.target().is_some()) {
                        let upstream = owner.latest(&dep.job)?;
                        if upstream.end.is_some_and(|e| e.outcome == super::Outcome::Succeeded)
                            && let Some(result) = owner.results(&upstream.id)?
                        {
                            ensure!(
                                result.problem != super::server::LOST_RESULTS,
                                "the upstream files of {} were lost with the previous server",
                                upstream.id
                            );
                            let list = result.list.context("the upstream files were deleted")?;
                            dep.select(&self.files.tree(&list)?, &mut Default::default())?;
                        }
                    }
                }
                if let Some(label) = settings.image.as_ref() {
                    settings.image = Some(owner.image_id(&settings.project, label, &self.default_image)?);
                } else if !self.default_image.is_empty() {
                    settings.image = Some(if let Some(original) = owner.store().get(&job)? {
                        serde_json::from_str::<Spec>(&original.spec)?
                            .image
                            .unwrap_or_else(|| self.default_image.clone())
                    } else {
                        self.default_image.clone()
                    });
                }
                // A repeated submission with the same ID must see the original limit.
                settings.shared_output_gb = if let Some(old) = owner.store().get(&job)? {
                    serde_json::from_str::<Spec>(&old.spec)?.shared_output_gb
                } else {
                    self.shared_output_gb(&owner)?
                };
                if preview {
                    if let Some(original) = owner.store().get(&job)? {
                        ensure!(
                            original.server == server && original.spec == serde_json::to_string(&settings)?,
                            "there is another job {job}"
                        );
                    } else if let Some(old) = &settings.replaces {
                        owner.replaceable(old, &settings)?;
                    }
                    return Ok((Reply::Done, Vec::new()));
                }
                if let Some(old) = &settings.replaces {
                    owner.replace(&server, &job, old, &settings)?;
                } else {
                    owner.submit(&server, &job, &serde_json::to_string(&settings)?)?;
                }
                step("submitted");
                Reply::Done
            }
            Request::OlderThan { age, after } => Reply::Ids(self.server.lock().older_than(age, &after, project)?),
            Request::Clean { job, dry_run, shared, logs } => {
                let known = self.server.lock().store().get(&job)?.with_context(|| format!("there is no job {job}"))?;
                ensure!(known.end.is_some(), "job {job} is not over. Cancel it first");
                self.server.lock().check_cleanup(&job)?;
                // Never hold the server lock while accessing a network file system.
                let shared = shared
                    && self.volume.as_ref().context("this cluster has no shared volume")?.clean(&known, dry_run)?;
                let mut server = self.server.lock();
                server.check_cleanup(&job)?;
                let logs = logs && !server.logs_deleted(&job)?;
                if logs && !dry_run {
                    // Hold the same lock as log uploads. A delivery in progress must
                    // still complete after cleanup, without recreating the logs.
                    for stream in [Stream::Stdout, Stream::Stderr] {
                        match fs::remove_file(self.outputs.join(format!("{}.{}", known.id, stream.file()))) {
                            Ok(()) => {}
                            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                            Err(e) => return Err(e.into()),
                        }
                    }
                    server.store().0.execute("UPDATE finished SET logs_deleted=1 WHERE job=?", [&job])?;
                }
                let lists = server.lists(&known)?;
                let present = !lists.is_empty() || server.results(&job)?.is_none();
                if !dry_run && present {
                    server.clean(&job)?;
                    drop(server);
                    self.clone().sweep(lists.into_iter().collect());
                }
                Reply::Cleaned { server: present, shared, logs }
            }
            Request::Cancel { job } => {
                ensure!(
                    self.server.lock().cancel(&job)?,
                    "job {job} does not exist, or it is over or canceled already"
                );
                Reply::Done
            }
            Request::Overview { skip } => {
                let jobs = self.server.lock().overview(project)?;
                self.page(jobs.into_iter().skip(skip).collect(), skip)?
            }
            Request::Workers => Reply::Workers(self.worker_list()),
            Request::List { seen } => {
                let (jobs, seen) = self.server.lock().store().project_changes(seen, project)?;
                self.list(jobs, seen)?
            }
            Request::Look { job } => {
                let found = self.server.lock().store().get(&job)?;
                self.list(vec![found.with_context(|| format!("there is no job {job}"))?], 0)?
            }
            Request::Read { job, stream, from } => return Ok((Reply::Output, self.read(&job, stream, from)?)),
            Request::Invite => {
                Reply::Invitation { secret: self.server.lock().invite()?, addresses: self.addresses.clone() }
            }
            Request::Remove { name } => {
                self.server.lock().remove(&name)?;
                self.workers.lock().remove(&name);
                Reply::Done
            }
        };
        if let Some(project) = project {
            self.restrict(project, &mut reply)?;
        }
        Ok((reply, Vec::new()))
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
        self.server.lock().register_image("", None, &image)?;
        Ok(image)
    }

    fn check_volume(&self, id: Option<&str>) -> Result<()> {
        ensure!(
            self.volume.as_ref().map(|v| v.id.as_str()) == id,
            "shared volume mismatch. Join with --shared-data DIR on every machine of a cluster with a shared volume"
        );
        Ok(())
    }

    fn sync(&self, member: &Member, sync: Sync) -> Result<Reply> {
        self.check_volume(sync.volume.as_deref())?;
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
        server.learn(&sync.news, &ids)?;
        for job in sync.returned {
            ensure!(
                sync.news.iter().any(|j| j.id == job
                    && j.server != server.id()
                    && j.end.is_some()
                    && j.worker.as_ref().is_some_and(|key| ids.contains(key))),
                "invalid previous delivery"
            );
            server.deliver(&Results {
                job,
                list: None,
                files: 0,
                bytes: 0,
                problem: super::server::LOST_RESULTS.into(),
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
        Ok(Reply::Work { jobs, list, seen })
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
        let queue = server.queue()?;
        let queued: HashSet<_> = queue.iter().filter(|j| server.waits(j)).map(|j| &j.id).collect();
        waiting.retain(|id, _| queued.contains(id));
        let workers = self.workers.lock();
        for job in queue.iter().filter(|j| queued.contains(&j.id)) {
            let spec: Spec = serde_json::from_str(&job.spec)?;
            if server.pending(&spec.after, None)?.is_some() {
                waiting.remove(&job.id);
                continue;
            }
            let key = spec.workspace()?;
            let prior = key.as_deref().map(|key| server.previous_build(key)).transpose()?.flatten();
            if server.busy(prior.as_ref())? {
                waiting.remove(&job.id);
                continue;
            }
            let wait = waiting.entry(job.id.clone()).or_default();
            let since = *wait.since.get_or_insert(now);
            // Both timers start when dependencies and the workspace are ready.
            wait.preferred = None;
            if now.duration_since(since) < super::placement::GRACE
                && let Some(prior) = prior
                && prior.end.is_some_and(|e| e.outcome == super::Outcome::Succeeded)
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
                    server.assign_build(job, &member.id, devices.clone(), key)?
                } else {
                    server.assign(&job.id, &member.id, devices.clone())?
                };
                if assigned {
                    free.hold(&request, &devices);
                    waiting.remove(&job.id);
                    step("granted");
                }
            } else if capacity.free().allocate(&member.name, &request).is_none() {
                if wait.reserved.as_ref() == Some(&member.name) {
                    wait.reserved = None;
                }
            } else if now.duration_since(since) >= super::placement::GRACE {
                // Only one eligible worker drains. A different worker may run
                // the job sooner if all requested resources become available.
                if wait
                    .reserved
                    .as_ref()
                    .is_none_or(|w| workers.get(w).is_none_or(|seen| seen.last.elapsed() >= ONLINE))
                {
                    wait.reserved = Some(member.name.clone());
                }
                if wait.reserved.as_ref() == Some(&member.name) {
                    break;
                }
            }
        }
        Ok(())
    }

    fn output(&self, job: &str, stream: Stream) -> Result<PathBuf> {
        // Only an ID that is in the list becomes a path.
        let job = self.server.lock().store().get(job)?.with_context(|| format!("there is no job {job}"))?;
        Ok(self.outputs.join(format!("{}.{}", job.id, stream.file())))
    }

    /// Add output that follows directly on what is there. Returns how much
    /// that is, so that the worker knows how to go on.
    fn save(&self, member: &Member, job: &str, stream: Stream, from: u64, bytes: &[u8]) -> Result<u64> {
        let path = self.output(job, stream)?;
        let server = self.server.lock();
        ensure!(server.had(member, job)?, "job {job} belongs to another worker");
        if server.logs_deleted(job)? {
            return Ok(LONGEST_OUTPUT as u64);
        }
        let mut file = File::options().create(true).append(true).open(path)?;
        let have = file.metadata()?.len();
        if from != have {
            return Ok(have);
        }
        ensure!(have + bytes.len() as u64 <= LONGEST_OUTPUT as u64, "the output is too long");
        file.write_all(bytes)?;
        Ok(have + bytes.len() as u64)
    }

    fn read(&self, job: &str, stream: Stream, from: u64) -> Result<Vec<u8>> {
        ensure!(!self.server.lock().logs_deleted(job)?, "the logs of job {job} were deleted");
        let mut bytes = Vec::new();
        if let Ok(mut file) = File::open(self.output(job, stream)?) {
            file.seek(SeekFrom::Start(from))?;
            file.take(PIECE).read_to_end(&mut bytes)?;
        }
        Ok(bytes)
    }

    /// The worker deletes its copy after this. So everything must be here.
    fn deliver(&self, member: &Member, job: String, list: Content, problem: String) -> Result<Reply> {
        let _using = self.using.read();
        ensure!(self.server.lock().had(member, &job)?, "job {job} belongs to another worker");
        let Some(tree) = self.files.complete(&list)? else { return Ok(Reply::Missing) };
        let (files, bytes) = (tree.files().count() as u64, tree.bytes());
        let known = self.server.lock().store().get(&job)?.context("unknown job")?;
        if let Ok(spec) = serde_json::from_str::<Spec>(&known.spec)
            && !spec.project.is_empty()
        {
            self.remember(&spec.project, tree.contents().into_iter().chain([&list]))?;
        }
        self.server.lock().deliver(&Results { job, list: Some(list), files, bytes, problem })?;
        step("delivered");
        Ok(Reply::Done)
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
            loop {
                thread::sleep(Duration::from_millis(100));
                let Some(old) = self.sweeping.lock().as_mut().map(std::mem::take) else { return };
                let _using = self.using.write();
                if let Err(error) = self.sweep_now(&old) {
                    eprintln!("podly server: cannot delete old files: {error:#}");
                }
                let mut next = self.sweeping.lock();
                if next.as_ref().is_none_or(HashSet::is_empty) {
                    *next = None;
                    break;
                }
            }
        });
    }

    fn sweep_now(&self, old: &HashSet<Content>) -> Result<()> {
        // If any list is unreadable, delete nothing.
        let hashes = |lists: &HashSet<Content>| -> Result<HashSet<String>> {
            let mut hashes = HashSet::new();
            for list in lists {
                hashes.extend(self.files.tree(list)?.contents().into_iter().map(|content| content.hash.clone()));
                hashes.insert(list.hash.clone());
            }
            Ok(hashes)
        };
        let mut needed = HashSet::new();
        {
            let server = self.server.lock();
            for job in server.store().jobs()? {
                needed.extend(server.lists(&job)?);
            }
        }
        let mut needed = hashes(&needed)?;
        needed.extend(self.server.lock().image_files()?);
        let freed = self.files.sweep(&needed, &hashes(old)?)?;
        if freed > 0 {
            println!("deleted {}", bytes(freed));
        }
        Ok(())
    }

    fn worker_list(&self) -> Vec<Worker> {
        let waiting = self.waiting.lock();
        let mut workers: Vec<_> = self
            .workers
            .lock()
            .iter()
            .map(|(name, Seen { last, open, moving, capacity, free, stats, .. })| Worker {
                stats: stats.clone(),
                last_seen_secs: last.elapsed().as_secs(),
                capacity: capacity.clone(),
                free: free.clone(),
                reserved: waiting.values().any(|w| w.reserved.as_ref() == Some(name)),
                reserved_for: waiting.iter().find(|(_, w)| w.reserved.as_ref() == Some(name)).map(|(id, _)| id.clone()),
                name: name.clone(),
                online: last.elapsed() < ONLINE,
                open: open.clone(),
                moving: moving.clone(),
            })
            .collect();
        workers.sort_by(|a, b| a.name.cmp(&b.name));
        workers
    }

    // An unchanged offset ends the list. A full page can contain fewer than
    // 50 jobs when the serialized records reach the byte limit.
    fn page(&self, mut jobs: Vec<Job>, skip: usize) -> Result<Reply> {
        let total = jobs.len();
        jobs.truncate(50);
        super::store::shorten(&mut jobs);
        let next = if jobs.len() < total { skip + jobs.len() } else { skip };
        self.list(jobs, i64::try_from(next)?)
    }

    fn list(&self, jobs: Vec<Job>, seen: i64) -> Result<Reply> {
        let server = self.server.lock();
        let workers = self.worker_list();
        let mut results = Vec::new();
        let mut pending = HashMap::new();
        let mut history = HashMap::new();
        let mut record = server.store.0.prepare_cached(
            r#"SELECT (SELECT at FROM finished WHERE job=?1),
              (SELECT new FROM replacements WHERE old=?1),
              CASE WHEN "end" IS NULL THEN coalesce((SELECT place FROM replacements WHERE new=?1),rowid)
                   ELSE -(SELECT rowid FROM finished WHERE job=jobs.id) END FROM jobs WHERE id=?1"#,
        )?;
        for job in &jobs {
            let mut info = record.query_row([&job.id], |r| {
                Ok(History {
                    finished_at: r.get(0)?,
                    replaced_by: r.get(1)?,
                    position: r.get(2)?,
                    resolved_after: vec![],
                })
            })?;
            let spec = if job.spec.is_empty() { Spec::default() } else { serde_json::from_str(&job.spec)? };
            for requested in &spec.after {
                let mut dep = requested.clone();
                // A replacement server can have an incomplete copy of the history.
                if let Ok(upstream) = server.latest(&dep.job) {
                    dep.job = upstream.id;
                }
                info.resolved_after.push(dep);
            }
            history.insert(job.id.clone(), info);
            if server.waits(job) && !job.spec.is_empty() {
                if let Some(reason) = server.pending(&spec.after, None)? {
                    pending.insert(job.id.clone(), reason);
                } else if let Some(key) = spec.workspace()? {
                    let prior = server.previous_build(&key)?;
                    if let Some(active) = &prior
                        && server.busy(prior.as_ref())?
                    {
                        pending.insert(job.id.clone(), super::after::Pending::Waiting(active.id.clone()));
                    } else if let Some(name) = self.waiting.lock().get(&job.id).and_then(|w| w.preferred.clone()) {
                        pending.insert(job.id.clone(), super::after::Pending::Preferred(name));
                    }
                }
            }
            results.extend(server.results(&job.id)?);
        }
        Ok(Reply::List { jobs, results, seen, workers, pending, history, names: server.names()? })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::{
        End, Store,
        files::{Capture, Upload},
    };

    fn service(folder: &Path) -> Arc<Service> {
        let (server, key) = Server::open(&folder.join("server.db")).unwrap();
        let (addresses, outputs) = ("here:1".into(), folder.into());
        let (server, workers, strangers) = (Mutex::new(server), Mutex::default(), Mutex::default());
        let (files, using) = (Files::open(&folder.join("files"), true).unwrap(), RwLock::default());
        Arc::new(Service {
            default_image: String::new(),
            sweeping: Mutex::default(),
            exporting: Mutex::new(()),
            sockets: Mutex::default(),
            waiting: Mutex::default(),
            volume: None,
            server,
            key,
            addresses,
            outputs,
            files,
            using,
            workers,
            strangers,
        })
    }

    fn member(service: &Arc<Service>, token: &str, role: Role) -> Member {
        service.server.lock().add(&digest(token.as_bytes()), token, role).unwrap()
    }

    fn submit(service: &Arc<Service>, job: &str) {
        let mut server = service.server.lock();
        let id = server.id().to_owned();
        server.submit(&id, job, &spec(None)).unwrap();
    }

    fn sync(cpus: u32) -> Sync {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Sync {
            sequence: (1, NEXT.fetch_add(1, Ordering::Relaxed)),
            stats: Default::default(),
            volume: None,
            former: vec![],
            returned: vec![],
            news: vec![],
            open: vec![],
            capacity: Some(super::super::placement::Capacity { cpus, ram_gb: 4 * cpus, ..Default::default() }),
            seen: 0,
            moving: vec![],
        }
    }

    /// Jobs that a worker gets when it asks, and changes of the list.
    fn work(service: &Arc<Service>, worker: &Member, sync: Sync) -> (Vec<Job>, Vec<Job>) {
        match service.clone().answer(worker, Request::Sync(sync), &[]).unwrap().0 {
            Reply::Work { jobs, list, .. } => (jobs, list),
            reply => panic!("{reply:?}"),
        }
    }

    fn ids(jobs: &[Job]) -> Vec<&str> {
        jobs.iter().map(|job| job.id.as_str()).collect()
    }

    #[test]
    fn log_cleanup_discards_late_uploads_even_after_a_server_restart() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let oak = {
            let s = service(dir.path());
            let admin = member(&s, "operator", Role::Admin);
            let oak = member(&s, "oak", Role::Machine);
            submit(&s, "test");
            let job = work(&s, &oak, sync(1)).0.remove(0);
            let news = vec![Job { end: Some(End::failed("")), ..job }];
            work(&s, &oak, Sync { news, ..sync(1) });
            let clean = |dry_run| {
                let request = Request::Clean { job: "test".into(), dry_run, shared: false, logs: true };
                Ok::<_, anyhow::Error>(s.clone().answer(&admin, request, &[])?.0)
            };
            s.save(&oak, "test", Stream::Stdout, 0, b"start")?;
            assert!(matches!(clean(true)?, Reply::Cleaned { logs: true, .. }));
            assert_eq!(s.read("test", Stream::Stdout, 0)?, b"start");
            assert!(matches!(clean(false)?, Reply::Cleaned { logs: true, .. }));
            assert!(matches!(clean(true)?, Reply::Cleaned { logs: false, .. }));
            oak
        };
        let s = service(dir.path());
        for stream in [Stream::Stdout, Stream::Stderr] {
            assert_eq!(s.save(&oak, "test", stream, 0, b"late")?, LONGEST_OUTPUT as u64);
            assert!(!s.output("test", stream)?.exists());
            assert!(s.read("test", stream, 0).is_err());
        }
        Ok(())
    }

    #[test]
    fn a_role_allows_some_requests_and_no_others() {
        let dir = tempfile::tempdir().unwrap();
        let service = service(dir.path());
        submit(&service, "job");
        let text = String::new;
        // The first number says who may send it: 1 any machine, 2 the server's own user.
        let none = || Content { hash: "0".repeat(64), size: 1 };
        let requests: [(u8, &dyn Fn() -> Request); 20] = [
            (1, &|| Request::Sources { job: "job".into() }),
            (1, &|| Request::Sync(sync(0))),
            (1, &|| Request::Save { job: "job".into(), stream: Stream::Stdout, from: 0 }),
            (2, &|| Request::Submit { preview: false, server: text(), job: text(), spec: text() }),
            (2, &|| Request::Cancel { job: text() }),
            (3, &|| Request::Overview { skip: 0 }),
            (3, &|| Request::Workers),
            (3, &|| Request::List { seen: 0 }),
            (3, &|| Request::Read { job: text(), stream: Stream::Stdout, from: 0 }),
            (2, &|| Request::SetLimit { gb: 100 }),
            (2, &|| Request::Access { project: text() }),
            (2, &|| Request::Invite),
            (2, &|| Request::Remove { name: text() }),
            (3, &|| Request::Join { volume: None, secret: text(), name: text() }),
            (3, &|| Request::Look { job: "job".into() }),
            (3, &|| Request::Have(vec![])),
            (3, &|| Request::Put(vec![])),
            (3, &|| Request::Get(vec![])),
            (1, &|| Request::Deliver { job: "job".into(), list: none(), problem: text() }),
            (2, &|| Request::Clean { logs: false, dry_run: false, shared: false, job: "job".into() }),
        ];
        for (bit, role) in [(1, Role::Machine), (2, Role::Admin)] {
            let member = member(&service, &format!("{role:?}"), role);
            for (allowed, request) in &requests {
                let result = service.clone().answer(&member, request(), &[]);
                let refused = result.is_err_and(|error| error.to_string().contains("only the machine of the server"));
                assert_eq!(refused, allowed & bit == 0, "{role:?} {:?}", request());
            }
        }
        // A stranger can do nothing but join, and only with a secret.
        for (_, request) in &requests {
            assert!(service.join(&"x".repeat(64), request()).is_err());
        }
        let secret = service.server.lock().invite().unwrap();
        let join = |token: &str| {
            service.join(token, Request::Join { volume: None, secret: secret.clone(), name: "oak".into() })
        };
        assert!(join("short").is_err() && join(&"x".repeat(64)).is_ok());
    }

    #[test]
    fn a_worker_gets_jobs_in_their_order_and_as_many_as_it_takes() {
        let dir = tempfile::tempdir().unwrap();
        let service = service(dir.path());
        let (oak, elm) = (member(&service, "oak", Role::Machine), member(&service, "elm", Role::Machine));
        ["a", "b", "c", "d", "e"].iter().for_each(|job| submit(&service, job));
        assert_eq!(ids(&work(&service, &oak, sync(0)).0), [""; 0]);
        let (jobs, list) = work(&service, &oak, sync(2));
        assert_eq!((ids(&jobs), list.len()), (vec!["a", "b"], 5));
        assert_eq!(ids(&work(&service, &oak, sync(2)).0), ["a", "b"], "the first answer may have been lost");
        assert_eq!(ids(&work(&service, &elm, sync(1)).0), ["c"]);
        // Jobs of an earlier server take room too.
        let old = Sync { open: vec!["x".into(), "y".into(), "z".into()], ..sync(3) };
        assert_eq!(ids(&work(&service, &oak, old).0), ["a", "b"]);
        // A job that has ended makes room.
        let over = Job { end: Some(End::failed("")), ..jobs[0].clone() };
        assert_eq!(ids(&work(&service, &oak, Sync { news: vec![over], ..sync(2) }).0), ["b", "d"]);
    }

    #[test]
    fn worker_replies_keep_numeric_gpu_indices_and_exclusive_use() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let service = service(dir.path());
        let oak = member(&service, "oak", Role::Machine);
        let mut offer = sync(2);
        offer
            .capacity
            .as_mut()
            .unwrap()
            .devices
            .insert(0, crate::cluster::placement::Gpu { model: "NVIDIA L4".into(), memory_mib: 23000 });
        let mut spec = Spec::default();
        spec.resources.exclusive = true;
        {
            let mut owner = service.server.lock();
            let id = owner.id().to_owned();
            owner.submit(&id, "exclusive", &serde_json::to_string(&spec)?)?;
        }
        work(&service, &oak, offer);
        let encoded = serde_json::to_vec(&Reply::Workers(service.worker_list()))?;
        let Reply::Workers(mut workers) = serde_json::from_slice(&encoded)? else { panic!("expected workers") };
        let free = workers.remove(0).free.unwrap();
        assert!(free.left.devices.contains_key(&0));
        assert!(free.allocate("oak", &Default::default()).is_none());
        Ok(())
    }

    #[test]
    fn a_page_of_large_grants_leaves_room_for_changes_and_the_next_page_progresses() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let service = service(dir.path());
        let oak = member(&service, "oak", Role::Machine);
        let spec = serde_json::to_string(&Spec { script: "x".repeat(1 << 20), ..Default::default() })?;
        {
            let mut server = service.server.lock();
            let id = server.id().to_owned();
            for job in ["a", "b", "c", "d", "e"] {
                server.submit(&id, job, &spec)?;
            }
        }
        let reply = service.sync(&oak, sync(5))?;
        assert!(serde_json::to_vec(&reply)?.len() < 16 << 20);
        let Reply::Work { jobs, list, seen } = reply else { panic!("expected work") };
        assert_eq!(ids(&jobs), ["a", "b", "c"]);
        assert_eq!(ids(&list), ids(&jobs));
        let open = jobs.into_iter().map(|j| j.id).collect();
        let (next, changes) = work(&service, &oak, Sync { open, seen, ..sync(5) });
        assert_eq!(ids(&next), ["d", "e"]);
        assert_eq!(ids(&changes), ids(&next));
        Ok(())
    }

    #[test]
    fn prefer_the_recent_worker_only_while_eligible_and_within_grace() -> Result<()> {
        for scenario in ["elapsed", "offline", "ineligible", "failed", "image", "available"] {
            let dir = tempfile::tempdir()?;
            let service = service(dir.path());
            let oak = member(&service, "oak", Role::Machine);
            let pine = member(&service, "pine", Role::Machine);
            let mut build = Spec {
                incremental: Some(crate::cluster::workspace::Workspace {
                    name: "game".into(),
                    worktree: "tree".into(),
                }),
                input: Some(Content { hash: "a".repeat(64), size: 1 }),
                ..Default::default()
            };
            let enqueue = |job: &str, build: &Spec| -> Result<()> {
                let mut server = service.server.lock();
                let id = server.id().to_string();
                server.submit(&id, job, &serde_json::to_string(build)?)
            };
            enqueue("first", &build)?;
            let mut first = work(&service, &oak, sync(1)).0.remove(0);
            if scenario == "ineligible" {
                build.resources.cpus = 2;
            }
            if scenario == "image" {
                build.image = Some("new".into());
            }
            enqueue("second", &build)?;
            assert!(work(&service, &pine, sync(2)).0.is_empty());
            assert!(service.waiting.lock().is_empty());
            first.end = Some(End {
                outcome: if scenario == "failed" {
                    crate::cluster::Outcome::Failed
                } else {
                    crate::cluster::Outcome::Succeeded
                },
                reason: String::new(),
            });
            service.server.lock().learn(&[first], std::slice::from_ref(&oak.id))?;
            if scenario == "offline" {
                service.workers.lock().get_mut("oak").unwrap().last -= ONLINE;
            }
            if matches!(scenario, "elapsed" | "available") {
                assert!(work(&service, &pine, sync(2)).0.is_empty());
                assert_eq!(service.waiting.lock()["second"].preferred.as_deref(), Some("oak"));
                if scenario == "available" {
                    assert_eq!(ids(&work(&service, &oak, sync(1)).0), ["second"]);
                    continue;
                }
                service.waiting.lock().get_mut("second").unwrap().since =
                    Instant::now().checked_sub(super::super::placement::GRACE);
            }
            assert_eq!(ids(&work(&service, &pine, sync(2)).0), ["second"], "{scenario}");
            assert!(service.server.lock().reuse("second")?.is_none());
        }
        Ok(())
    }

    #[test]
    fn only_one_worker_holds_capacity_for_an_older_job() {
        let dir = tempfile::tempdir().unwrap();
        let service = service(dir.path());
        let (oak, elm) = (member(&service, "oak", Role::Machine), member(&service, "elm", Role::Machine));
        submit(&service, "a");
        let a = work(&service, &oak, sync(2)).0.remove(0);
        submit(&service, "b");
        work(&service, &elm, sync(2));
        let mut big: Spec = serde_json::from_str(&spec(None)).unwrap();
        big.resources.cpus = 2;
        {
            let mut server = service.server.lock();
            let id = server.id().to_owned();
            server.submit(&id, "big", &serde_json::to_string(&big).unwrap()).unwrap();
        }
        submit(&service, "small");
        assert_eq!(ids(&work(&service, &oak, sync(2)).0), ["a", "small"]);
        service.waiting.lock().get_mut("big").unwrap().since =
            Instant::now().checked_sub(super::super::placement::GRACE);
        submit(&service, "other");
        let over = Job { end: Some(End::failed("")), ..a };
        assert_eq!(ids(&work(&service, &oak, Sync { news: vec![over], ..sync(2) }).0), ["small"]);
        assert_eq!(ids(&work(&service, &elm, sync(2)).0), ["b", "other"]);
        let small = work(&service, &oak, sync(2)).0.remove(0);
        let over = Job { end: Some(End::failed("")), ..small };
        assert_eq!(ids(&work(&service, &oak, Sync { news: vec![over], ..sync(2) }).0), ["big"]);
    }

    #[test]
    fn recovery_waits_for_the_journal_and_ignores_unaccepted_copies() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let service = service(dir.path());
        let oak = member(&service, "oak", Role::Machine);
        let job = Job {
            id: "old".into(),
            server: "first".into(),
            worker: Some(digest(b"previous")),
            end: None,
            spec: String::new(),
            devices: vec![],
            canceled: false,
        };
        let report = |news| Sync { former: vec!["previous".into()], open: vec!["old".into()], news, ..sync(1) };
        submit(&service, "new");
        work(&service, &oak, report(vec![job.clone()]));
        assert!(service.worker_list()[0].capacity.is_none());
        let job = Job { spec: spec(None), ..job };
        assert!(work(&service, &oak, report(vec![job.clone()])).0.is_empty());
        assert_eq!(service.worker_list()[0].free.as_ref().unwrap().left.cpus, 0);
        assert!(!service.server.lock().lost(&job)?);
        let ended = Job { end: Some(End::failed("finished")), ..job };
        assert_eq!(ids(&work(&service, &oak, Sync { open: vec![], ..report(vec![ended]) }).0), ["new"]);
        Ok(())
    }

    #[test]
    fn old_jobs_belong_to_whoever_shows_the_old_token() {
        let dir = tempfile::tempdir().unwrap();
        let service = service(dir.path());
        let (oak, elm) = (member(&service, "oak", Role::Machine), member(&service, "elm", Role::Machine));
        let mut store = Store::open(&dir.path().join("old.db")).unwrap();
        let worker = Some(digest(b"old oak"));
        let job = Job {
            devices: vec![],
            id: "a".into(),
            server: "old".into(),
            spec: "".into(),
            canceled: false,
            worker,
            end: None,
        };
        store.copy(std::slice::from_ref(&job)).unwrap();
        let over = Job { end: Some(End::failed("")), ..job };
        let news = || vec![over.clone()];
        let known = || service.server.lock().store().get("a").unwrap().unwrap().end;
        work(&service, &elm, Sync { former: vec!["guess".into()], news: news(), ..sync(0) });
        assert_eq!(known(), None);
        assert!(service.save(&elm, "a", Stream::Stdout, 0, b"x").is_err());
        work(&service, &oak, Sync { former: vec!["old oak".into()], news: news(), ..sync(0) });
        assert_eq!(known(), over.end);
        assert_eq!(service.save(&oak, "a", Stream::Stdout, 0, b"x").unwrap(), 1);
    }

    #[test]
    fn a_delayed_offer_cannot_undo_a_drain() {
        let dir = tempfile::tempdir().unwrap();
        let s = service(dir.path());
        let oak = member(&s, "oak", Role::Machine);
        let late = sync(1);
        work(&s, &oak, Sync { capacity: None, ..sync(0) });
        submit(&s, "new");
        assert!(s.sync(&oak, late).is_err());
        assert!(s.worker_list()[0].capacity.is_none());
        assert!(s.server.lock().latest("new").unwrap().worker.is_none());
        assert_eq!(ids(&work(&s, &oak, Sync { sequence: (2, 0), ..sync(1) }).0), ["new"]);
    }

    #[test]
    fn a_worker_that_stops_asking_is_not_online() {
        let dir = tempfile::tempdir().unwrap();
        let service = service(dir.path());
        for (name, ago) in [("elm", 9), ("oak", 11)] {
            let last = Instant::now().checked_sub(Duration::from_secs(ago)).unwrap();
            service.workers.lock().insert(
                name.into(),
                Seen {
                    sequence: (1, 1),
                    stats: Default::default(),
                    last,
                    open: vec![],
                    moving: vec![],
                    capacity: None,
                    free: None,
                },
            );
        }
        let Reply::List { workers, .. } = service.list(vec![], 0).unwrap() else { panic!("not a list") };
        let online: Vec<_> = workers.iter().map(|worker| (worker.name.as_str(), worker.online)).collect();
        assert_eq!(online, [("elm", true), ("oak", false)]);
    }

    /// Store some files and their list, as a client or a worker does.
    fn store(service: &Arc<Service>, files: &[(&str, &str)]) -> Content {
        let dir = tempfile::tempdir().unwrap();
        let mut capture = Capture::default();
        for (name, text) in files {
            let path = dir.path().join(name);
            fs::write(&path, text).unwrap();
            capture.add(vec![((*name).into(), path)]).unwrap();
        }
        let list = capture.save(&dir.path().join("list")).unwrap();
        let mut upload = Upload::new(capture);
        upload.step(|parts, bytes| service.files.put(&parts, bytes)).unwrap();
        assert!(upload.is_done(), "the small fixture should fit in one request");
        list
    }

    fn spec(input: Option<Content>) -> String {
        serde_json::to_string(&Spec { timeout: Some(1), input, ..Default::default() }).unwrap()
    }

    #[test]
    fn files_stay_as_long_as_a_job_needs_them() {
        let dir = tempfile::tempdir().unwrap();
        let service = service(dir.path());
        let (oak, elm) = (member(&service, "oak", Role::Machine), member(&service, "elm", Role::Machine));
        let admin = member(&service, "local", Role::Admin);
        let id = service.server.lock().id().to_owned();
        let ask = |who: &Member, request| service.clone().answer(who, request, &[]).map(|(reply, _)| reply);
        let submit = |job: &str, input: Option<Content>| {
            ask(&admin, Request::Submit { preview: false, server: id.clone(), job: job.into(), spec: spec(input) })
                .unwrap()
        };
        // A job is only accepted with all its files.
        let nothing = Content { hash: "0".repeat(64), size: 1 };
        assert!(matches!(submit("a", Some(nothing.clone())), Reply::Missing));
        assert!(service.server.lock().store().get("a").unwrap().is_none());
        assert!(
            ask(&admin, Request::Submit { preview: false, server: id.clone(), job: "a".into(), spec: "?".into() })
                .is_err()
        );
        let (first, second) =
            (store(&service, &[("x", "shared"), ("y", "first")]), store(&service, &[("x", "shared")]));
        assert!(matches!(submit("a", Some(first.clone())), Reply::Done));
        assert!(matches!(submit("b", Some(second.clone())), Reply::Done));

        // Results count when everything is here, and only from the worker that had the job.
        let deliver = |who: &Member, list: &Content, problem: &str| {
            ask(who, Request::Deliver { job: "a".into(), list: list.clone(), problem: problem.into() })
        };
        let (jobs, _) = work(&service, &oak, sync(1));
        let made = store(&service, &[("result", "made")]);
        assert!(deliver(&oak, &made, "").unwrap_err().to_string().contains("not over"));
        let over = Job { end: Some(End::failed("")), ..jobs[0].clone() };
        work(&service, &oak, Sync { news: vec![over], ..sync(0) });
        assert!(deliver(&elm, &made, "").unwrap_err().to_string().contains("another worker"));
        assert!(matches!(deliver(&oak, &nothing, "").unwrap(), Reply::Missing));
        assert!(matches!(deliver(&oak, &made, "note").unwrap(), Reply::Done));
        assert!(matches!(deliver(&oak, &second, "").unwrap(), Reply::Done), "the first answer may have been lost");
        let results = |job: &str| service.server.lock().results(job).unwrap();
        let expected =
            Results { job: "a".into(), list: Some(made.clone()), files: 1, bytes: 4, problem: "note".into() };
        assert_eq!(results("a"), Some(expected.clone()));
        let Reply::List { results: shown, .. } = ask(&elm, Request::Look { job: "a".into() }).unwrap() else {
            panic!()
        };
        assert_eq!(shown, [expected]);

        // Nobody deletes the files of an open job, or files that another job needs.
        let is_there = |list: &Content| service.files.complete(list).unwrap().is_some();
        let sweep =
            |lists: &[&Content]| service.sweep_now(&lists.iter().map(|list| (*list).clone()).collect()).unwrap();
        assert!(
            ask(&admin, Request::Clean { logs: false, dry_run: false, shared: false, job: "b".into() })
                .unwrap_err()
                .to_string()
                .contains("not over")
        );
        sweep(&[&first, &second, &made]);
        assert!(is_there(&first) && is_there(&second) && is_there(&made));
        assert!(matches!(
            ask(&admin, Request::Clean { logs: false, dry_run: false, shared: false, job: "a".into() }).unwrap(),
            Reply::Cleaned { logs: false, server: true, shared: false }
        ));
        let start = Instant::now();
        while service.using.try_write().is_none() || service.files.have(&made).unwrap() > 0 {
            assert!(start.elapsed() < Duration::from_secs(10), "the files are still there");
            thread::sleep(Duration::from_millis(5));
        }
        assert!(!is_there(&first) && !is_there(&made) && is_there(&second));
        assert_eq!(results("a").unwrap().list, None);
        assert!(matches!(deliver(&oak, &second, "").unwrap(), Reply::Done), "a late worker changes nothing");
        assert_eq!(results("a").unwrap().list, None);
        assert!(service.server.lock().store().get("a").unwrap().is_some(), "the record stays");
        // A list that cannot be read could name anything, so nothing is deleted.
        let orphan = store(&service, &[("z", "orphan")]);
        fs::remove_dir_all(dir.path().join("files").join(second.hash.split_at(2).0)).unwrap();
        assert!(service.sweep_now(&HashSet::from([orphan.clone()])).is_err() && is_there(&orphan));
    }

    #[test]
    fn output_grows_without_gaps_or_repeats() {
        let dir = tempfile::tempdir().unwrap();
        let service = service(dir.path());
        let (oak, elm) = (member(&service, "oak", Role::Machine), member(&service, "elm", Role::Machine));
        submit(&service, "a");
        let save = |worker, from, bytes: &[u8]| service.save(worker, "a", Stream::Stdout, from, bytes);
        assert!(save(&oak, 0, b"x").is_err(), "nobody has this job yet");
        work(&service, &oak, sync(1));
        assert_eq!(save(&oak, 0, b"one ").unwrap(), 4);
        assert_eq!(save(&oak, 0, b"one ").unwrap(), 4, "the first answer may have been lost");
        assert_eq!(save(&oak, 9, b"three").unwrap(), 4, "something is missing");
        assert_eq!(save(&oak, 4, b"two").unwrap(), 7);
        assert!(save(&elm, 7, b"x").is_err(), "not its job");
        assert!(save(&oak, 7, &vec![0; LONGEST_OUTPUT]).is_err());
        assert_eq!(service.read("a", Stream::Stdout, 0).unwrap(), b"one two");
        assert_eq!(service.read("a", Stream::Stdout, 4).unwrap(), b"two");
        assert_eq!(service.read("a", Stream::Stderr, 0).unwrap(), b"");
        assert!(service.read("../a", Stream::Stdout, 0).is_err());
    }
    #[test]
    fn an_agent_must_actually_supply_the_bytes_of_a_known_file() -> Result<()> {
        use sha2::{Digest, Sha256};
        let dir = tempfile::tempdir()?;
        let service = service(dir.path());
        let bytes = b"private";
        let file = Content { hash: format!("{:x}", Sha256::digest(bytes)), size: bytes.len() as u64 };
        let part = Part { content: file.clone(), length: file.size, from: 0 };
        service.files.put(std::slice::from_ref(&part), bytes)?;
        let agent = Member { id: "project".into(), role: Role::Agent, name: "agent".into() };
        let get = || service.clone().answer(&agent, Request::Get(vec![part.clone()]), &[]);
        assert!(get().is_err());
        let Reply::Have(sizes) = service.clone().answer(&agent, Request::Have(vec![file.clone()]), &[])?.0 else {
            bail!("unexpected answer")
        };
        assert_eq!(sizes, [0]);
        let put = |p, b: &[u8]| service.clone().answer(&agent, Request::Put(vec![p]), b);
        put(Part { from: 7, length: 0, ..part.clone() }, &[])?;
        assert!(get().is_err());
        assert!(put(part.clone(), b"guessed").is_err());
        assert!(get().is_err());
        put(Part { length: 3, ..part.clone() }, b"pri")?;
        assert!(get().is_err());
        put(Part { length: 4, from: 3, ..part.clone() }, b"vate")?;
        assert_eq!(get()?.1, bytes);
        Ok(())
    }
}
