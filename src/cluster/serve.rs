//! The server process, and everything that somebody can ask it.
use std::{
    collections::HashMap,
    fs::{self, File},
    io::{Read, Seek, SeekFrom, Write},
    net::{IpAddr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use super::{
    Job, Member, Role, Server,
    container::{LONGEST_OUTPUT, Stream},
    digest,
    link::{Caller, Key},
    step,
};

/// How many connections of unknown machines one address may have.
const STRANGERS: usize = 64;
/// How much output one answer contains.
const PIECE: u64 = 1 << 20;
/// Workers ask much more often than this.
const ONLINE: Duration = Duration::from_secs(10);

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Request {
    /// Become a member, with the secret of an invitation.
    Join {
        secret: String,
        name: String,
    },
    /// A worker tells what is new and asks what to do.
    Sync(Sync),
    /// A worker sends the next bytes of a job's output.
    Save {
        job: String,
        stream: Stream,
        from: u64,
    },
    Submit {
        server: String,
        job: String,
        spec: String,
    },
    Cancel {
        job: String,
    },
    /// Jobs that changed after `seen`.
    List {
        seen: i64,
    },
    /// Output of a job from this byte on.
    Read {
        job: String,
        stream: Stream,
        from: u64,
    },
    Invite {
        role: Role,
    },
    Remove {
        name: String,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Sync {
    /// Tokens from earlier servers. They prove which old jobs this worker had.
    pub former: Vec<String>,
    /// Records from the worker's journal and from its copy of the list.
    pub news: Vec<Job>,
    /// The worker's open jobs, and how many it takes at once.
    pub open: Vec<String>,
    pub slots: usize,
    /// How much of the list the worker has copied.
    pub seen: i64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Reply {
    Done,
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
    /// How many bytes of the output the server has.
    Saved(u64),
    List {
        jobs: Vec<Job>,
        seen: i64,
        workers: Vec<Worker>,
        names: Vec<(String, String)>,
    },
    /// The bytes follow.
    Output,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Worker {
    pub name: String,
    pub online: bool,
    pub open: Vec<String>,
}

struct Service {
    server: Mutex<Server>,
    key: Key,
    addresses: String,
    outputs: PathBuf,
    /// When each worker last asked, and its open jobs.
    workers: Mutex<HashMap<String, (Instant, Vec<String>)>>,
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
pub fn serve(folder: &Path, server: Server, key: Key, listener: &TcpListener, addresses: String) -> Result<()> {
    let outputs = folder.join("outputs");
    fs::create_dir_all(&outputs)?;
    let (server, workers, strangers) = (Mutex::new(server), Mutex::default(), Mutex::default());
    let service = Arc::new(Service { server, key, addresses, outputs, workers, strangers });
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
    fn handle(&self, stream: TcpStream) -> Result<()> {
        let address = stream.peer_addr()?.ip();
        let Some(slot) = self.slot(address) else { return Ok(()) };
        let mut caller = Caller::accept(stream, &self.key).with_context(|| format!("{address}"))?;
        let member = self.server.lock().member(&digest(caller.token.as_bytes()))?;
        // A stranger keeps the slot to the end.
        let _slot = member.is_none().then_some(slot);
        let (request, bytes) = caller.request(member.is_some())?;
        let (reply, bytes) = match member {
            Some(member) => self.answer(&member, request, &bytes),
            None => self.join(&caller.token, request).map(|()| (Reply::Done, Vec::new())),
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

    fn join(&self, token: &str, request: Request) -> Result<()> {
        let Request::Join { secret, name } = request else {
            bail!("this server does not know you. Ask for an invitation and join it")
        };
        ensure!(token.len() == 64, "invalid token");
        let member = self.server.lock().admit(&secret, &digest(token.as_bytes()), &name)?;
        println!("{} joined", member.name);
        Ok(())
    }

    fn answer(&self, member: &Member, request: Request, bytes: &[u8]) -> Result<(Reply, Vec<u8>)> {
        let allowed = match request {
            Request::Join { .. } => true,
            Request::Sync(_) | Request::Save { .. } => member.role == Role::Worker,
            Request::Submit { .. } | Request::Cancel { .. } | Request::List { .. } | Request::Read { .. } => {
                member.role != Role::Worker
            }
            Request::Invite { .. } | Request::Remove { .. } => member.role == Role::Admin,
        };
        ensure!(allowed, "{} is not allowed to do this", member.name);
        let reply = match request {
            // The first answer got lost.
            Request::Join { .. } => Reply::Done,
            Request::Sync(sync) => self.sync(member, sync)?,
            Request::Save { job, stream, from } => Reply::Saved(self.save(member, &job, stream, from, bytes)?),
            Request::Submit { server, job, spec } => {
                self.server.lock().submit(&server, &job, &spec)?;
                step("submitted");
                Reply::Done
            }
            Request::Cancel { job } => {
                ensure!(
                    self.server.lock().cancel(&job)?,
                    "job {job} does not exist, or it is over or canceled already"
                );
                Reply::Done
            }
            Request::List { seen } => self.list(seen)?,
            Request::Read { job, stream, from } => return Ok((Reply::Output, self.read(&job, stream, from)?)),
            Request::Invite { role } => {
                Reply::Invitation { secret: self.server.lock().invite(role)?, addresses: self.addresses.clone() }
            }
            Request::Remove { name } => {
                self.server.lock().remove(&name)?;
                self.workers.lock().remove(&name);
                Reply::Done
            }
        };
        Ok((reply, Vec::new()))
    }

    fn sync(&self, member: &Member, sync: Sync) -> Result<Reply> {
        let mut server = self.server.lock();
        let mut ids = vec![member.id.clone()];
        for token in &sync.former {
            ids.push(digest(token.as_bytes()));
            server.was(member, &digest(token.as_bytes()))?;
        }
        server.learn(&sync.news, &ids)?;
        if sync.news.iter().any(|job| job.end.is_some()) {
            step("learned");
        }
        server.compare(&sync.open)?;
        // Grant waiting jobs in their order, as long as the worker has room.
        let mut busy = server.granted(&ids)?.len().max(sync.open.len());
        for job in server.store().open_jobs()? {
            if busy < sync.slots && server.grant(&job.id, &member.id)? {
                step("granted");
                busy += 1;
            }
        }
        self.workers.lock().insert(member.name.clone(), (Instant::now(), sync.open));
        let (list, seen) = server.store().changes(sync.seen)?;
        Ok(Reply::Work { jobs: server.granted(&ids)?, list, seen })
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
        let worker = server.store().get(job)?.and_then(|job| job.worker);
        let names = server.names()?;
        let own = names.iter().any(|(id, name)| Some(id) == worker.as_ref() && *name == member.name);
        ensure!(own, "job {job} belongs to another worker");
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
        let mut bytes = Vec::new();
        if let Ok(mut file) = File::open(self.output(job, stream)?) {
            file.seek(SeekFrom::Start(from))?;
            file.take(PIECE).read_to_end(&mut bytes)?;
        }
        Ok(bytes)
    }

    fn list(&self, seen: i64) -> Result<Reply> {
        let server = self.server.lock();
        let (jobs, seen) = server.store().changes(seen)?;
        let mut workers: Vec<_> = self
            .workers
            .lock()
            .iter()
            .map(|(name, (last, open))| Worker {
                name: name.clone(),
                online: last.elapsed() < ONLINE,
                open: open.clone(),
            })
            .collect();
        workers.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(Reply::List { jobs, seen, workers, names: server.names()? })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::{End, Store};

    fn service(folder: &Path) -> Service {
        let (server, key) = Server::open(&folder.join("server.db")).unwrap();
        let (addresses, outputs) = ("here:1".into(), folder.into());
        let (server, workers, strangers) = (Mutex::new(server), Mutex::default(), Mutex::default());
        Service { server, key, addresses, outputs, workers, strangers }
    }

    fn member(service: &Service, token: &str, role: Role) -> Member {
        service.server.lock().add(&digest(token.as_bytes()), token, role).unwrap()
    }

    fn submit(service: &Service, job: &str) {
        let mut server = service.server.lock();
        let id = server.id().to_owned();
        server.submit(&id, job, "").unwrap();
    }

    fn sync(slots: usize) -> Sync {
        Sync { former: vec![], news: vec![], open: vec![], slots, seen: 0 }
    }

    /// Jobs that a worker gets when it asks, and changes of the list.
    fn work(service: &Service, worker: &Member, sync: Sync) -> (Vec<Job>, Vec<Job>) {
        match service.answer(worker, Request::Sync(sync), &[]).unwrap().0 {
            Reply::Work { jobs, list, .. } => (jobs, list),
            reply => panic!("{reply:?}"),
        }
    }

    fn ids(jobs: &[Job]) -> Vec<&str> {
        jobs.iter().map(|job| job.id.as_str()).collect()
    }

    #[test]
    fn a_role_allows_some_requests_and_no_others() {
        let dir = tempfile::tempdir().unwrap();
        let service = service(dir.path());
        submit(&service, "job");
        let text = String::new;
        // The first number says who may send it: 1 worker, 2 client, 4 administrator.
        let requests: [(u8, &dyn Fn() -> Request); 9] = [
            (1, &|| Request::Sync(sync(0))),
            (1, &|| Request::Save { job: "job".into(), stream: Stream::Stdout, from: 0 }),
            (6, &|| Request::Submit { server: text(), job: text(), spec: text() }),
            (6, &|| Request::Cancel { job: text() }),
            (6, &|| Request::List { seen: 0 }),
            (6, &|| Request::Read { job: text(), stream: Stream::Stdout, from: 0 }),
            (4, &|| Request::Invite { role: Role::Admin }),
            (4, &|| Request::Remove { name: text() }),
            (7, &|| Request::Join { secret: text(), name: text() }),
        ];
        for (bit, role) in [(1, Role::Worker), (2, Role::Client), (4, Role::Admin)] {
            let member = member(&service, &format!("{role:?}"), role);
            for (allowed, request) in &requests {
                let result = service.answer(&member, request(), &[]);
                let refused = result.is_err_and(|error| error.to_string().contains("is not allowed to do this"));
                assert_eq!(refused, allowed & bit == 0, "{role:?} {:?}", request());
            }
        }
        // A stranger can do nothing but join, and only with a secret.
        for (_, request) in &requests {
            assert!(service.join(&"x".repeat(64), request()).is_err());
        }
        let secret = service.server.lock().invite(Role::Worker).unwrap();
        let join = |token: &str| service.join(token, Request::Join { secret: secret.clone(), name: "oak".into() });
        assert!(join("short").is_err() && join(&"x".repeat(64)).is_ok());
    }

    #[test]
    fn a_worker_gets_jobs_in_their_order_and_as_many_as_it_takes() {
        let dir = tempfile::tempdir().unwrap();
        let service = service(dir.path());
        let (oak, elm) = (member(&service, "oak", Role::Worker), member(&service, "elm", Role::Worker));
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
    fn old_jobs_belong_to_whoever_shows_the_old_token() {
        let dir = tempfile::tempdir().unwrap();
        let service = service(dir.path());
        let (oak, elm) = (member(&service, "oak", Role::Worker), member(&service, "elm", Role::Worker));
        let mut store = Store::open(&dir.path().join("old.db")).unwrap();
        let worker = Some(digest(b"old oak"));
        let job = Job { id: "a".into(), server: "old".into(), spec: "".into(), canceled: false, worker, end: None };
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
    fn a_worker_that_stops_asking_is_not_online() {
        let dir = tempfile::tempdir().unwrap();
        let service = service(dir.path());
        for (name, ago) in [("elm", 9), ("oak", 11)] {
            let last = Instant::now().checked_sub(Duration::from_secs(ago)).unwrap();
            service.workers.lock().insert(name.into(), (last, vec![]));
        }
        let Reply::List { workers, .. } = service.list(0).unwrap() else { panic!("not a list") };
        let online: Vec<_> = workers.iter().map(|worker| (worker.name.as_str(), worker.online)).collect();
        assert_eq!(online, [("elm", true), ("oak", false)]);
    }

    #[test]
    fn output_grows_without_gaps_or_repeats() {
        let dir = tempfile::tempdir().unwrap();
        let service = service(dir.path());
        let (oak, elm) = (member(&service, "oak", Role::Worker), member(&service, "elm", Role::Worker));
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
}
