//! Take the real code and real databases through every state of a small
//! cluster with one job and two servers. Workers join, crash and reboot, and
//! messages arrive late, again or never. An old server never stops.
//!
//! `verification/cluster/Cluster.tla` describes the same cluster. TLC must find
//! the same number of states and of transitions between them.
use std::collections::{HashMap, HashSet};

use rusqlite::{Connection, params};

use super::*;

const SERVERS: [&str; 2] = ["server 1", "server 2"];
/// A worker gets a new one each time it joins a server.
const TOKENS: [&str; 3] = ["token 1", "token 2", "token 3"];
const ID: &str = "job";

/// The number of a record in `Real::records`. Zero stands for no record.
type Record = usize;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
enum Process {
    #[default]
    None,
    Running,
    Succeeded,
    Failed,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
struct Worker {
    /// One bit for each token. The highest one is in use.
    tokens: u8,
    journal: Record,
    permit: bool,
    /// The launcher runs. The job has not started yet.
    launching: bool,
    process: Process,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
struct World {
    /// The server that the client chose for the job.
    origin: Option<usize>,
    /// The server that each token was made for.
    made_for: [Option<usize>; TOKENS.len()],
    servers: [Record; SERVERS.len()],
    /// A worker's old copy of the job list.
    copy: Record,
    // Messages. They stay, because each can arrive at any time and repeatedly.
    grants: u8,
    reports: [Record; 2],
    workers: [Worker; 2],
    starts: u8,
}

/// What the test asks the real code to do. Tokens are numbers here.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Call {
    Submit(usize),
    Cancel,
    Grant(usize),
    Granted(usize),
    /// A report by the worker that has the job.
    Learn(Record),
    /// A record from an old copy of the list.
    Hear(Record),
    Accept(usize, usize),
    Refuse(usize, usize),
    GiveUp,
    Finish(Outcome),
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Owner {
    Server(usize),
    Worker(u8),
    Copy,
}

/// Runs the real code. Its answer depends only on the content of the database,
/// so each question is asked once.
struct Real {
    records: Vec<Option<Job>>,
    answers: HashMap<(Owner, Record, Call), Option<Record>>,
}

fn memory() -> Store {
    Store::set_up(Connection::open_in_memory().unwrap()).unwrap()
}

fn server(store: Store, me: usize) -> Server {
    store.0.execute_batch(super::server::SCHEMA).unwrap();
    store.0.execute("INSERT INTO server (key) VALUES (x'')", []).unwrap();
    Server { store, id: SERVERS[me].into() }
}

/// A journal of a worker that has joined with each of these tokens.
fn journal(store: Store, tokens: impl Iterator<Item = usize>) -> Journal {
    let journal = Journal::new(store).unwrap();
    for token in tokens {
        let row = params![TOKENS[token], "server", "address", i64::try_from(token).unwrap() + 1];
        journal.store.0.execute("INSERT INTO servers VALUES (?, ?, ?, ?)", row).unwrap();
    }
    journal
}

impl Real {
    fn job(&self, record: Record) -> Option<&Job> {
        self.records[record].as_ref()
    }

    fn end(&self, record: Record) -> Option<Outcome> {
        self.job(record)?.end.as_ref().map(|end| end.outcome)
    }

    fn number(&mut self, job: Option<Job>) -> Record {
        self.records.iter().position(|old| *old == job).unwrap_or_else(|| {
            self.records.push(job);
            self.records.len() - 1
        })
    }

    /// The record afterwards, or nothing if the code did not allow the call.
    fn call(&mut self, owner: Owner, record: Record, call: Call) -> Option<Record> {
        if let Some(answer) = self.answers.get(&(owner, record, call)) {
            return *answer;
        }
        let mut store = memory();
        if let Some(job) = self.job(record) {
            store.put(job).unwrap();
        }
        let (allowed, after) = match owner {
            Owner::Server(me) => {
                let mut server = server(store, me);
                (self.ask_server(&mut server, call), server.store.get(ID).unwrap())
            }
            Owner::Worker(tokens) => {
                let mut journal = journal(store, (0..TOKENS.len()).filter(|token| tokens >> token & 1 == 1));
                (ask_worker(&mut journal, call), journal.store.get(ID).unwrap())
            }
            Owner::Copy => {
                let Call::Hear(list) = call else { panic!("a copy only hears") };
                store.copy(self.job(list).cloned().as_slice()).unwrap();
                (true, store.get(ID).unwrap())
            }
        };
        let after = self.number(after);
        // The code says yes to a decision exactly when it wrote it down.
        assert!(matches!(call, Call::Learn(_) | Call::Hear(_) | Call::Granted(_)) || allowed == (after != record));
        let answer = allowed.then_some(after);
        self.answers.insert((owner, record, call), answer);
        answer
    }

    fn ask_server(&self, server: &mut Server, call: Call) -> bool {
        match call {
            Call::Submit(origin) => {
                let known = !server.store().jobs().unwrap().is_empty();
                let accepted = server.submit(SERVERS[origin], ID, "").is_ok();
                assert_eq!(accepted, server.id == SERVERS[origin], "a server accepts only its own jobs, and repeats");
                accepted && !known
            }
            Call::Cancel => server.cancel(ID).unwrap(),
            Call::Grant(token) => server.grant(ID, &id(token)).unwrap(),
            Call::Granted(token) => !server.granted(&[id(token)]).unwrap().is_empty(),
            Call::Learn(news) => {
                let news = self.job(news).unwrap();
                server.learn(std::slice::from_ref(news), &["another ID".into(), news.worker.clone().unwrap()]).unwrap();
                true
            }
            Call::Hear(copy) => {
                server.learn(self.job(copy).cloned().as_slice(), &["another ID".into()]).unwrap();
                true
            }
            _ => panic!("not for a server"),
        }
    }
}

fn id(token: usize) -> String {
    digest(TOKENS[token].as_bytes())
}

fn granted(origin: usize, token: usize) -> Job {
    Job {
        project: String::new(),
        producers: vec![],
        devices: vec![],
        id: ID.into(),
        server: SERVERS[origin].into(),
        spec: String::new(),
        canceled: false,
        worker: Some(id(token)),
        end: None,
    }
}

fn ask_worker(journal: &mut Journal, call: Call) -> bool {
    match call {
        Call::Accept(origin, token) => journal.accept(&granted(origin, token)).unwrap().is_some(),
        Call::Refuse(origin, token) => journal.refuse(&granted(origin, token), Cause::Canceled, "canceled").unwrap(),
        Call::GiveUp => journal.give_up(Permit { job: ID.into() }).is_ok(),
        Call::Finish(outcome) => journal.finish(Gone { job: ID.into(), end: End::test(outcome) }).is_ok(),
        _ => panic!("not for a worker"),
    }
}

/// Everything that can happen next.
fn steps(w: &World, real: &mut Real, workers: usize, tokens: usize) -> Vec<World> {
    let mut next = Vec::new();
    for s in 0..SERVERS.len() {
        let mut server = |call, change: &dyn Fn(&mut World)| {
            if let Some(record) = real.call(Owner::Server(s), w.servers[s], call) {
                let mut after = *w;
                after.servers[s] = record;
                change(&mut after);
                next.push(after);
            }
        };
        let origin = w.origin.unwrap_or(s);
        server(Call::Submit(origin), &|w| w.origin = Some(origin));
        server(Call::Cancel, &|_| ());
        server(Call::Hear(w.copy), &|_| ());
        w.reports.iter().filter(|report| **report != 0).for_each(|report| server(Call::Learn(*report), &|_| ()));
        for token in (0..tokens).filter(|token| w.made_for[*token] == Some(s)) {
            server(Call::Grant(token), &|_| ());
            // A server also reminds a worker of jobs from another server. They
            // are no grants, because they name a former token.
            if w.origin == Some(s) {
                server(Call::Granted(token), &|w| w.grants |= 1 << token);
            }
        }
        let copy = real.call(Owner::Copy, w.copy, Call::Hear(w.servers[s])).unwrap();
        next.push(World { copy, ..*w });
    }
    for x in 0..workers {
        let me = w.workers[x];
        let mut worker = |change: &dyn Fn(&mut World, &mut Worker)| {
            let mut after = *w;
            let mut me = me;
            change(&mut after, &mut me);
            after.workers[x] = me;
            next.push(after);
        };
        if let Some(token) = w.made_for[..tokens].iter().position(Option::is_none) {
            for s in 0..SERVERS.len() {
                worker(&|w, me| (w.made_for[token], me.tokens) = (Some(s), me.tokens | 1 << token));
            }
        }
        // The real journal decides about everything that it writes down.
        let mut journal = |call| real.call(Owner::Worker(me.tokens), me.journal, call);
        for token in (0..tokens).filter(|token| w.grants >> token & 1 == 1) {
            let origin = w.origin.unwrap();
            if let Some(record) = journal(Call::Accept(origin, token)) {
                worker(&|_, me| (me.journal, me.permit) = (record, true));
            }
            if let Some(record) = journal(Call::Refuse(origin, token)) {
                worker(&|_, me| me.journal = record);
            }
        }
        if me.permit {
            let record = journal(Call::GiveUp).unwrap();
            worker(&|_, me| (me.journal, me.permit) = (record, false));
            worker(&|_, me| (me.permit, me.launching) = (false, true));
        } else if me.journal != 0 && !me.launching && me.process != Process::Running {
            // Nothing is left of the job. Only an exit status proves success.
            let failed = journal(Call::Finish(Outcome::Failed));
            let succeeded = journal(Call::Finish(Outcome::Succeeded)).filter(|_| me.process == Process::Succeeded);
            failed.iter().chain(&succeeded).for_each(|record| worker(&|_, me| me.journal = *record));
        }
        if me.journal != 0 && !w.reports.contains(&me.journal) {
            worker(&|w, me| w.reports[usize::from(w.reports[0] != 0)] = me.journal);
        }
        // The launcher and the job are separate processes.
        if me.launching {
            worker(&|_, me| me.launching = false);
            worker(&|w, me| (w.starts, me.launching, me.process) = (w.starts + 1, false, Process::Running));
        }
        if me.process == Process::Running {
            worker(&|_, me| me.process = Process::Succeeded);
            worker(&|_, me| me.process = Process::Failed);
        }
        worker(&|_, me| me.permit = false);
        worker(&|_, me| {
            (me.permit, me.launching) = (false, false);
            if me.process == Process::Running {
                me.process = Process::Failed;
            }
        });
    }
    next
}

fn check(w: &World, real: &Real, workers: usize) {
    let all = &w.workers[..workers];
    assert!(w.starts <= 1, "the job started twice: {w:?}");
    for (s, record) in w.servers.iter().enumerate() {
        if let Some(end) = real.end(*record) {
            let quiet = |x: &Worker| !x.permit && !x.launching && x.process != Process::Running;
            assert!(all.iter().all(quiet), "the job goes on after its end: {w:?}");
            assert!(end != Outcome::NotStarted || w.starts == 0, "it did start: {w:?}");
            assert!(end != Outcome::Succeeded || all.iter().any(|x| x.process == Process::Succeeded), "{w:?}");
            let other = real.end(w.servers[1 - s]);
            assert!(other.is_none_or(|other| other == end), "two servers show different ends: {w:?}");
        }
        // Every worker has joined this server, and none has the job.
        let joined = |x: &Worker| x.tokens != 0 && w.made_for[x.tokens.ilog2() as usize] == Some(s);
        let foreign = real.job(*record).is_some_and(|job| job.server != SERVERS[s]);
        let lost = foreign && all.iter().all(|x| joined(x) && x.journal == 0);
        assert!(!lost || w.starts == 0, "a lost job has started: {w:?}");
    }
}

/// States, and transitions between different ones.
fn explore(workers: usize, tokens: usize) -> String {
    let mut real = Real { records: vec![None], answers: HashMap::new() };
    let mut seen = HashSet::from([World::default()]);
    let mut open = vec![World::default()];
    let mut transitions = 0;
    while let Some(w) = open.pop() {
        check(&w, &real, workers);
        let next: HashSet<_> = steps(&w, &mut real, workers, tokens).into_iter().filter(|after| *after != w).collect();
        transitions += next.len();
        for after in next {
            for s in 0..SERVERS.len() {
                let end = real.end(w.servers[s]);
                assert!(end.is_none() || end == real.end(after.servers[s]), "a server took back an end: {w:?}");
            }
            if seen.insert(after) {
                open.push(after);
            }
        }
    }
    format!("{} states, {transitions} transitions", seen.len())
}

/// What TLC counted. `verification/check.sh` compares the same file.
fn expected(setup: &str) -> &'static str {
    let all = include_str!("../../verification/cluster/states.txt");
    all.lines().find_map(|line| line.strip_prefix(setup)).unwrap()
}

#[test]
fn one_worker_reaches_the_states_of_the_model() {
    assert_eq!(explore(1, 2), expected("1 worker, 2 keys: "));
}

#[test]
fn two_workers_reach_the_states_of_the_model() {
    assert_eq!(explore(2, 3), expected("2 workers, 3 keys: "));
}

/// Take these calls apart, because the search does not notice if one of them
/// leads to a state that others reach too.
#[test]
fn a_refused_job_is_over() -> Result<()> {
    let mut worker = journal(memory(), 0..1);
    assert!(!worker.refuse(&granted(0, 1), Cause::Other, "no GPU")?, "granted to somebody else");
    assert!(
        worker.refuse(&granted(0, 0), Cause::Other, "no GPU")?
            && !worker.refuse(&granted(0, 0), Cause::Other, "again")?
    );
    assert_eq!(worker.store().jobs()?, [Job { end: Some(End::not_started(Cause::Other, "no GPU")), ..granted(0, 0) }]);
    assert!(worker.accept(&granted(0, 0))?.is_none());
    let mut worker = journal(memory(), 0..1);
    let permit = worker.accept(&granted(0, 0))?.unwrap();
    let guess = Gone { job: ID.into(), end: End::not_started(Cause::Other, "no process") };
    assert!(worker.finish(guess).is_err(), "nobody can know this");
    worker.give_up(permit)?;
    assert_eq!(worker.store().get(ID)?.unwrap().end, Some(End::canceled()));
    Ok(())
}

#[test]
fn a_folder_has_one_user_and_remembers_everything() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("server.db");
    let (mut server, key) = Server::open(&path)?;
    assert_eq!(server.id(), key.id);
    let id = key.id;
    server.submit(&id, "a", "echo")?;
    server.submit(&id, "a", "echo")?;
    assert!(server.submit(&id, "a", "other").is_err(), "one ID stands for one job");
    for bad in ["", "../a", "-a", "A", "a b", &"a".repeat(65)] {
        assert!(server.submit(&id, bad, "").is_err(), "{bad:?}");
    }
    server.submit(&id, "brisk-fern-4x2", "")?;
    assert!(server.grant("a", "worker")? && !server.grant("b", "worker")?);
    let error = Server::open(&path).err().unwrap();
    assert!(format!("{error:#}").contains("another Podly process has the database open"), "{error:#}");
    let before = server.store().jobs()?;
    drop(server);
    let (server, _) = Server::open(&path)?;
    assert_eq!((server.id(), server.store().jobs()?), (id.as_str(), before));
    assert_ne!(Server::open(&dir.path().join("other.db"))?.0.id(), id);
    Ok(())
}

#[test]
fn the_database_refuses_what_must_never_happen() -> Result<()> {
    let mut store = memory();
    let end = Some(End::test(Outcome::NotStarted));
    let job = Job { project: "game".into(), devices: vec![2], producers: vec!["x".into()], end, ..granted(0, 0) };
    store.put(&job)?;
    store.put(&Job { canceled: true, ..job.clone() })?;
    for change in [
        Job { worker: Some(id(1)), ..job.clone() },
        Job { worker: None, ..job.clone() },
        Job { end: None, ..job.clone() },
        Job { devices: vec![], ..job.clone() },
        Job { project: "other".into(), ..job.clone() },
        Job { producers: vec![], ..job },
    ] {
        assert!(store.put(&change).is_err());
    }
    assert!(store.0.execute("DELETE FROM jobs", []).is_err());
    assert!(store.get(ID)?.unwrap().canceled);
    Ok(())
}

/// Somebody restores yesterday's copy of the server's folder.
#[test]
fn a_restored_server_notices_that_it_forgot_something() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (path, copy) = (dir.path().join("server.db"), dir.path().join("copy.db"));
    let (mut server, key) = Server::open(&path)?;
    server.submit(&key.id, "a", "")?;
    drop(server);
    std::fs::copy(&path, &copy)?;

    let (mut server, _) = Server::open(&path)?;
    server.grant("a", "worker")?;
    server.submit(&key.id, "b", "")?;
    let (mut restored, _) = Server::open(&copy)?;
    restored.learn(&restored.store().jobs()?, &[])?;
    restored.submit(&key.id, "c", "")?;
    for (known, proved) in server.store().jobs()?.iter().zip([vec!["worker".to_owned()], vec![]]) {
        server.learn(std::slice::from_ref(known), &proved)?;
        let error = restored.learn(std::slice::from_ref(known), &proved).unwrap_err();
        assert!(format!("{error:#}").contains("restored from a copy"));
    }
    // It also notices if a worker runs a job that it believes to wait.
    let (mut fresh, _) = Server::open(&dir.path().join("fresh.db"))?;
    let id = fresh.id().to_owned();
    fresh.submit(&id, "a", "")?;
    fresh.submit(&id, "b", "")?;
    fresh.grant("b", "worker")?;
    fresh.learn(&[Job { id: "c".into(), worker: None, ..granted(0, 0) }], &[])?;
    fresh.compare(&["unknown".into(), "b".into(), "c".into()])?;
    assert!(fresh.compare(&["a".into()]).is_err() && fresh.grant("a", "worker").is_err());
    // From now on it grants nothing, also after a restart.
    drop(restored);
    assert!(Server::open(&copy)?.0.grant("c", "worker").is_err());
    Ok(())
}

#[test]
fn records_that_contradict_each_other_are_refused() -> Result<()> {
    let mut store = memory();
    let known = Job { end: Some(End::test(Outcome::Failed)), ..granted(0, 0) };
    store.copy(std::slice::from_ref(&known))?;
    for news in [
        Job { server: "other".into(), ..known.clone() },
        Job { worker: Some("other".into()), ..known.clone() },
        Job { end: Some(End::test(Outcome::NotStarted)), ..known.clone() },
    ] {
        assert!(store.copy(std::slice::from_ref(&news)).is_err(), "{news:?}");
        assert_eq!(store.jobs()?, std::slice::from_ref(&known));
    }
    store.copy(&[Job { worker: None, end: None, ..known.clone() }])?;
    assert_eq!(store.jobs()?, [known]);
    Ok(())
}

/// A worker that lies, or is mistaken, must not decide about other jobs.
#[test]
fn only_the_worker_of_a_job_says_how_it_ended() -> Result<()> {
    let (me, other) = (["me".to_owned()], ["other".to_owned()]);
    let end = Some(End::test(Outcome::Succeeded));
    // The first job was granted by this server, the second one by an old one.
    for origin in 0..2 {
        let mut server = server(memory(), 0);
        let job = Job { worker: Some("me".into()), ..granted(origin, 0) };
        server.store.put(&job)?;
        let over = Job { end: end.clone(), ..job.clone() };
        server.learn(std::slice::from_ref(&over), &other)?;
        assert_eq!(server.store().get(ID)?.unwrap(), job, "only the job's own worker can know");
        server.learn(std::slice::from_ref(&over), &me)?;
        assert_eq!(server.store().get(ID)?.unwrap(), over);
    }
    Ok(())
}

#[test]
fn copies_forget_the_command_of_a_job_that_is_over() -> Result<()> {
    let mut copy = memory();
    let job = Job { spec: "secret".into(), ..granted(0, 0) };
    copy.copy(std::slice::from_ref(&job))?;
    assert_eq!(copy.get(ID)?.unwrap().spec, "secret", "somebody may have to start it again");
    copy.copy(&[Job { end: Some(End::test(Outcome::Failed)), ..job.clone() }])?;
    assert_eq!(copy.get(ID)?.unwrap().spec, "");
    copy.copy(std::slice::from_ref(&job))?;
    assert_eq!(copy.get(ID)?.unwrap().spec, "");
    // A server that hears about it from there can still learn the rest.
    let mut server = server(memory(), 1);
    server.learn(&copy.jobs()?, &[])?;
    server.learn(std::slice::from_ref(&job), &[])?;
    assert_eq!(server.store().get(ID)?.unwrap(), job);
    Ok(())
}

#[test]
fn a_reader_gets_every_change_once() -> Result<()> {
    let mut store = memory();
    let job = |n: usize| Job { id: format!("job-{n}"), ..granted(0, 0) };
    for n in 0..1200 {
        store.put(&job(n))?;
    }
    let (mut seen, mut all) = (0, Vec::new());
    loop {
        let (jobs, last) = store.changes(seen)?;
        if jobs.is_empty() {
            assert_eq!(last, seen);
            break;
        }
        all.extend(jobs);
        seen = last;
    }
    assert_eq!(all, (0..1200).map(job).collect::<Vec<_>>());
    store.put(&Job { canceled: true, ..job(7) })?;
    assert_eq!(store.changes(seen)?.0, [Job { canceled: true, ..job(7) }]);
    assert_eq!(store.open_jobs()?.len(), 1200);
    // A message holds a limited amount, but always something.
    for (size, expected) in [(1 << 20, 3), (5 << 20, 1), ((2 << 20) - 1000, 2)] {
        let mut store = memory();
        for n in 0..5 {
            store.put(&Job { spec: "x".repeat(size), ..job(n) })?;
        }
        assert_eq!(store.changes(0)?, (store.jobs()?[..expected].to_vec(), i64::try_from(expected)?));
    }
    Ok(())
}

#[test]
fn an_invitation_lets_machines_join_for_a_while() -> Result<()> {
    let mut server = server(memory(), 0);
    let secret = server.invite()?;
    assert!(server.admit("guess", "1", "oak").is_err() && server.member("1")?.is_none());
    assert!(server.admit(&secret, "1", "local").unwrap_err().to_string().contains("--name"));
    let oak = Member { id: "1".into(), name: "oak".into(), role: Role::Machine };
    assert_eq!(server.admit(&secret, "1", "oak")?, oak);
    assert_eq!(server.admit(&secret, "1", "oak")?, oak, "the first answer may have been lost");
    assert_eq!(server.admit(&secret, "2", "elm")?.name, "elm", "one invitation is enough for all machines");
    assert!(
        format!("{:#}", server.admit(&secret, "3", "oak").unwrap_err())
            .contains("worker name oak is already registered")
    );
    assert!(server.admit(&secret, "3", "").is_err() && server.admit(&secret, "3", "a\nb").is_err());
    server.was(&oak, "0")?;
    assert_eq!(server.names()?, [("0", "oak"), ("1", "oak"), ("2", "elm")].map(|(a, b)| (a.into(), b.into())));
    server.remove("oak")?;
    assert!(server.member("1")?.is_none() && server.remove("oak").is_err());
    let until: i64 = server.store.0.query_row("SELECT until FROM invitations", [], |row| row.get(0))?;
    let left = until - i64::try_from(std::time::UNIX_EPOCH.elapsed()?.as_secs())?;
    assert!((590..=600).contains(&left), "{left}");
    server.store.0.execute("UPDATE invitations SET until = until - 601", [])?;
    assert!(server.admit(&secret, "3", "ash").is_err(), "too old");
    server.invite()?;
    assert_eq!(server.store.0.query_row("SELECT count(*) FROM invitations", [], |row| row.get::<_, i64>(0))?, 1);
    Ok(())
}

#[test]
fn a_worker_moves_only_when_the_new_server_has_confirmed() -> Result<()> {
    let mut journal = journal(memory(), 0..0);
    let first = journal.join("s1", "a:1")?;
    assert!(journal.memberships()?.is_empty() && journal.accept(&granted(0, 0))?.is_none());
    assert_eq!(journal.join("s1", "b:1")?, Membership { addresses: "b:1".into(), ..first.clone() }, "the same token");
    journal.joined(&first)?;
    assert_eq!(journal.memberships()?, std::slice::from_ref(&first));
    let grant = |member: &Membership, id: &str| Job { id: id.into(), worker: Some(member.id()), ..granted(0, 0) };
    // The next server does not answer, so everything stays as it was.
    let second = journal.join("s2", "a:2")?;
    assert!(journal.accept(&grant(&second, "a"))?.is_none() && journal.accept(&grant(&first, "a"))?.is_some());
    let third = journal.join("s3", "a:3")?;
    journal.joined(&third)?;
    journal.joined(&second)?;
    assert_eq!(journal.memberships()?, [second.clone(), third, first.clone()], "the last one confirmed counts");
    assert!(journal.accept(&grant(&first, "b"))?.is_none() && journal.accept(&grant(&second, "b"))?.is_some());
    // The server has a new address, but it is still the same server.
    let moved = journal.join("s2", "b:2")?;
    assert_eq!((moved.token.clone(), moved.id()), (second.token.clone(), second.id()));
    journal.joined(&moved)?;
    assert_eq!(journal.memberships()?[0].addresses, "b:2");
    assert_ne!(journal.join("s1", "a:1")?.token, first.token, "a return needs a new token");
    Ok(())
}

#[test]
fn assigned_devices_survive_a_restart_and_cannot_be_changed() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("server.db");
    let (mut server, key) = Server::open(&path)?;
    server.submit(&key.id, "one", "job")?;
    let mut copy = memory();
    let original = server.store().jobs()?;
    copy.copy(&original)?;
    assert!(server.assign("one", "oak", vec![2, 5])?);
    drop(server);
    let (mut server, _) = Server::open(&path)?;
    let mut job = server.store().get("one")?.unwrap();
    assert_eq!(job.devices, [2, 5]);
    copy.copy(std::slice::from_ref(&job))?;
    copy.copy(&original)?;
    assert_eq!(copy.get("one")?, Some(job.clone()));
    job.devices.pop();
    assert!(server.store.put(&job).is_err());
    assert!(copy.copy(&[job]).is_err());
    Ok(())
}

#[test]
fn replacement_chain_keeps_place_and_never_redirects_a_started_job() -> anyhow::Result<()> {
    use after::Pending::{Blocked, Waiting};
    use container::Spec;
    let me = SERVERS[0];
    let mut s = server(memory(), 0);
    let spec = |after: &str| Spec {
        after: after.split_whitespace().map(|a| a.parse().unwrap()).collect(),
        ..Default::default()
    };
    for (id, needs) in [("a", ""), ("b", "a/file"), ("c", "b"), ("d", "c/result")] {
        s.submit(me, id, &serde_json::to_string(&spec(needs))?)?;
    }
    let order = |s: &Server| s.queue().unwrap().into_iter().map(|j| j.id).collect::<Vec<_>>();
    assert!(s.replace(me, "bad", "a", &spec("c")).is_err());
    assert!(s.replace("other", "bad", "a", &spec("")).is_err());
    s.replace(me, "new", "a", &spec(""))?;
    s.replace(me, "newer", "new", &spec(""))?;
    assert_eq!(order(&s), ["newer", "b", "c", "d"]);
    assert_eq!(s.latest("a")?.id, "newer");
    assert!(s.replace(me, "bad", "a", &spec("")).is_err());
    assert!(s.replace(me, "bad", "newer", &spec("a")).is_err());
    assert!(s.check_cleanup(&s.store.get("newer")?.unwrap()).is_err());
    assert!(s.check_cleanup(&s.store.get("a")?.unwrap()).is_ok());
    let waiting = spec("c");
    assert_eq!(s.pending(&waiting.after, None)?, Some(Waiting("newer".into())));
    s.add("node", "oak", Role::Machine)?;
    s.grant("newer", "node")?;
    assert!(s.replace(me, "bad", "newer", &spec("")).is_err());
    let mut record = s.latest("a")?;
    record.end = Some(End::failed(Cause::Other, "error"));
    s.store.put(&record)?;
    assert_eq!(s.pending(&waiting.after, None)?, Some(Blocked("newer".into())));
    s.replace(me, "fixed", "newer", &spec(""))?;
    assert_eq!(order(&s), ["b", "c", "d", "fixed"]);
    let mut record = s.latest("a")?;
    record.end = Some(End::test(Outcome::Succeeded));
    s.store.put(&record)?;
    assert!(s.replace(me, "bad", "fixed", &spec("")).is_err());
    assert_eq!(s.pending(&spec("a").after, None)?, None);
    assert_eq!(s.pending(&spec("a/file").after, None)?, Some(Waiting("fixed".into())));
    let list = files::Content { hash: "hash".into(), size: 23 };
    s.deliver(&Results {
        job: "fixed".into(),
        list: Some(list.clone()),
        bytes: 0,
        files: 0,
        report: Report::default(),
    })?;
    assert_eq!(s.pending(&spec("a/file").after, None)?, None);
    assert_eq!(s.sources("b")?, [("fixed".to_owned(), list.clone())]);
    s.grant("b", "node")?;
    let mut successor = server(memory(), 1);
    successor.learn(&[s.latest("b")?, s.latest("fixed")?], &["node".into()])?;
    successor.deliver(&s.results("fixed")?.unwrap())?;
    assert_eq!(successor.sources("b")?, [("fixed".to_owned(), list)]);
    s.clean("fixed", false)?;
    assert_eq!(s.pending(&spec("a/file").after, None)?, Some(Blocked("fixed".into())));
    s.grant("d", "node")?;
    s.remove("oak")?;
    assert!(s.check_cleanup(&s.store.get("c")?.unwrap()).is_err());
    s.replace(me, "explicit", "d", &spec(""))?;
    s.check_cleanup(&s.store.get("c")?.unwrap())?;
    assert_eq!(s.latest("d")?.id, "explicit");
    assert!(s.store.get("d")?.unwrap().canceled);
    Ok(())
}

#[test]
fn only_surviving_assignments_keep_their_reservations() -> Result<()> {
    let mut s = server(memory(), 1);
    let member = s.add("current", "oak", Role::Machine)?;
    s.was(&member, "former")?;
    let old = Job { worker: Some("former".into()), ..granted(0, 0) };
    s.store.put(&old)?;
    let ids = vec![member.id, "former".into()];
    assert!(s.held(&ids, &[])?.is_empty());
    assert!(s.lost(&old)?);
    assert_eq!(s.held(&ids, &[ID.into()])?, std::slice::from_ref(&old));
    assert!(!s.lost(&old)?);
    s.submit(SERVERS[1], "new", "")?;
    s.grant("new", "current")?;
    let new = s.latest("new")?;
    assert_eq!(s.held(&ids, &[])?, std::slice::from_ref(&new));
    assert!(!s.lost(&new)?);
    s.remove("oak")?;
    assert!(s.lost(&old)?);
    assert!(s.lost(&new)?);
    Ok(())
}

#[test]
fn an_unassigned_job_from_another_server_requires_explicit_replacement() -> Result<()> {
    let mut s = server(memory(), 1);
    let mut old = granted(0, 0);
    old.worker = None;
    old.spec = serde_json::to_string(&container::Spec::default())?;
    s.store.put(&old)?;
    assert!(!s.waits(&old));
    s.replace(SERVERS[1], "new", ID, &container::Spec::default())?;
    assert!(s.waits(&s.latest(ID)?));
    old.canceled = true;
    assert_eq!(s.store.get(ID)?.unwrap(), old);
    let owner = id(0);
    let assignment = Job { spec: old.spec, ..granted(0, 0) };
    s.learn(&[assignment], std::slice::from_ref(&owner))?;
    let held = s.held(&[owner], &[ID.into()])?;
    assert!(held.first().unwrap().canceled);
    assert!(held.first().unwrap().end.is_none());
    Ok(())
}

#[test]
fn overview_pages_the_whole_queue_and_bounds_history_within_each_project() -> Result<()> {
    let mut server = server(memory(), 0);
    for project in ["first", "second"] {
        let spec = container::Spec { project: project.into(), ..Default::default() };
        for n in 0..50 {
            let id = format!("{project}-{n}");
            server.submit(SERVERS[0], &id, &serde_json::to_string(&spec)?)?;
            if (12..15).contains(&n) {
                server.grant(&id, "worker")?;
            }
        }
        // Finish in the opposite order to submission.
        for n in (0..12).rev() {
            server.cancel(&format!("{project}-{n}"))?;
        }
    }
    let ids = |jobs: Vec<Job>| jobs.into_iter().map(|job| job.id).collect::<Vec<_>>();
    let (page, cursor) = server.overview(None, 0)?;
    assert_eq!(page.len(), 50);
    let (rest, end) = server.overview(None, cursor)?;
    assert_eq!(end, cursor);
    let all = ids([page, rest].concat());
    let mut expected = (12..50).map(|n| format!("first-{n}")).collect::<Vec<_>>();
    expected.extend((0..10).chain(12..50).map(|n| format!("second-{n}")));
    assert_eq!(all, expected);
    let first = (0..10).chain(12..50).map(|n| format!("first-{n}")).collect::<Vec<_>>();
    assert_eq!(ids(server.overview(Some("first"), 0)?.0), first);
    assert_eq!(server.store.project_changes(0, Some("first"))?.0.len(), 50);

    let spec = container::Spec { project: "first".into(), ..Default::default() };
    server.replace(SERVERS[0], "replacement", "first-15", &spec)?;
    server.cancel("first-12")?; // The worker still holds the grant.
    let current = ids(server.overview(Some("first"), 0)?.0);
    assert_eq!(current[0], "first-0");
    assert!(!current.contains(&"first-9".to_string()));
    assert!(current.contains(&"first-15".to_string()));
    assert_eq!(current.last().unwrap(), "replacement");
    server.grant("replacement", "worker")?;
    let granted = server.granted(&["worker".into()])?;
    assert!(granted[0].canceled);
    assert_eq!(
        ids(granted),
        ["first-12", "first-13", "first-14", "second-12", "second-13", "second-14", "replacement"]
    );
    Ok(())
}

#[test]
fn names_cannot_transfer_an_old_workers_jobs() -> Result<()> {
    let mut s = server(memory(), 1);
    let oak = s.add("current", "oak", Role::Machine)?;
    let old = Job { worker: Some("former".into()), ..granted(0, 0) };
    s.store.put(&old)?;
    s.was(&oak, "former")?;
    s.held(&[oak.id.clone(), "former".into()], &[ID.into()])?;
    assert!(s.had(&oak, ID)?);
    s.remove("oak")?;
    let unrelated = s.add("unrelated", "oak", Role::Machine)?;
    assert!(s.lost(&old)?);
    assert!(!s.had(&unrelated, ID)?);
    let pine = s.add("current", "pine", Role::Machine)?;
    s.was(&pine, "former")?;
    assert!(s.had(&pine, ID)?);
    assert!(!s.lost(&old)?);
    s.set_admin("old-admin")?;
    s.set_admin("admin")?;
    assert!(s.member("old-admin")?.is_none());
    assert_eq!(s.member("admin")?.unwrap().role, Role::Admin);
    assert!(s.member("current")?.is_some());
    assert!(s.remove("local").unwrap_err().to_string().contains("reserved"));
    assert!(s.member("admin")?.is_some());
    assert_eq!(s.machines()?, ["oak", "pine"]);
    Ok(())
}

#[test]
fn recovered_workspaces_are_occupied_until_the_original_build_ends() -> Result<()> {
    let mut s = server(memory(), 1);
    let oak = s.add("current", "oak", Role::Machine)?;
    s.was(&oak, "former")?;
    let spec = container::Spec {
        input: Some(files::Content { hash: "f".repeat(64), size: 1 }),
        incremental: Some(workspace::Workspace { name: "game".into(), worktree: "tree".into() }),
        ..Default::default()
    };
    let key = spec.workspace()?.unwrap();
    let spec = serde_json::to_string(&spec)?;
    let mut old = Job { worker: Some("former".into()), spec: spec.clone(), ..granted(0, 0) };
    s.store.put(&old)?;
    let ids = vec![oak.id, "former".into()];
    s.held(&ids, &[ID.into()])?;
    assert!(s.previous_build("another-workspace")?.is_none());
    s.submit(SERVERS[1], "new", &spec)?;
    let next = s.latest("new")?;
    assert!(!s.assign_build(&next, "current", vec![], &key, &mut Default::default())?);
    old.end = Some(End::test(Outcome::Succeeded));
    s.learn(&[old], &ids)?;
    assert!(s.assign_build(&next, "current", vec![], &key, &mut Default::default())?);
    assert!(matches!(s.reuse("new")?, workspace::Previous::Fresh(_)));
    Ok(())
}

#[test]
fn recovered_consumers_cannot_hold_files_and_replayed_reports_preserve_history() -> Result<()> {
    let mut s = server(memory(), 1);
    let mut old = granted(0, 0);
    old.spec = serde_json::to_string(&container::Spec {
        after: vec!["missing/path".parse()?, "first/file".parse()?],
        ..Default::default()
    })?;
    s.store.put(&old)?;
    s.check_cleanup(&Job { id: "first".into(), end: Some(End::canceled()), worker: None, ..old.clone() })?;
    for name in ["first", "second"] {
        s.submit(SERVERS[1], name, "{}")?;
        s.cancel(name)?;
    }
    let (_, seen) = s.store.changes(0)?;
    let mut first = s.latest("first")?;
    s.learn(&[first.clone()], &[])?;
    assert!(s.store.changes(seen)?.0.is_empty());
    first.spec = String::new();
    s.store.put(&first)?;
    let mut query = s.store.0.prepare("SELECT job FROM finished ORDER BY rowid")?;
    let finished = query.query_map([], |row| row.get(0))?.collect::<rusqlite::Result<Vec<String>>>()?;
    assert_eq!(finished, ["first", "second"]);
    Ok(())
}

#[test]
fn replacements_cannot_cross_projects_or_form_cycles_through_canceled_jobs() -> Result<()> {
    let mut s = server(memory(), 0);
    let a = container::Spec { project: "alpha".into(), ..Default::default() };
    let b = container::Spec { after: vec!["a".parse()?], ..a.clone() };
    let me = SERVERS[0];
    s.submit(me, "a", &serde_json::to_string(&a)?)?;
    s.submit(me, "b", &serde_json::to_string(&b)?)?;
    let other = container::Spec { project: "beta".into(), ..a.clone() };
    assert!(s.replaceable("a", &other).is_err());
    assert!(s.replace(me, "new", "a", &other).is_err());
    s.cancel("b")?;
    let cycle = container::Spec { after: vec!["b".parse()?], ..a.clone() };
    assert!(s.replace(me, "new", "a", &cycle).is_err());
    s.replace(me, "new", "a", &a)?;
    Ok(())
}

#[test]
fn a_shared_dependency_is_visited_once_and_a_partial_report_has_no_edges_yet() -> Result<()> {
    let mut s = server(memory(), 0);
    let me = SERVERS[0];
    let deps = |ids: &str| ids.split_whitespace().map(str::parse).collect::<Result<Vec<after::After>>>();
    for (id, upstream) in [("a", ""), ("b", ""), ("c", "a")] {
        let spec = container::Spec { after: deps(upstream)?, ..Default::default() };
        s.submit(me, id, &serde_json::to_string(&spec)?)?;
    }
    // Traversal visits c and its input a first, then b. The repeated edge to
    // a must not hide the last distinct predecessor or expand its tree again.
    assert_eq!(s.pending(&deps("a b c")?, None)?, Some(after::Pending::Waiting("b".into())));
    let partial = Job { spec: String::new(), ..granted(1, 0) };
    s.store.put(&partial)?;
    assert_eq!(s.pending(&deps(&partial.id)?, Some("b"))?, None);
    Ok(())
}

#[test]
fn wait_checks_every_unassigned_producer_and_skips_granted_ones() -> Result<()> {
    use after::Pending::{Blocked, Removed, Unmatched, Waiting};
    let mut s = server(memory(), 0);
    s.add("node", "pine", Role::Machine)?;
    let capacity = placement::Capacity { cpus: 1, ram_gb: 4, ..Default::default() };
    let mut busy = capacity.free();
    busy.hold(&Default::default(), &[]);
    let workers = [
        serve::Worker { name: "pine".into(), capacity: Some(capacity.clone()), ..Default::default() },
        serve::Worker {
            name: "oak".into(),
            online: true,
            capacity: Some(capacity),
            free: Some(busy),
            ..Default::default()
        },
    ];
    let deps = |ids: &str| ids.split_whitespace().map(str::parse).collect::<Result<Vec<after::After>>>();
    let pending = |s: &Server, ids: &str| s.dependencies(&deps(ids)?, None, Some(&workers));
    let missing = |id: &str| Some(Unmatched { job: id.into(), requested: Some("pine".into()) });
    for (id, needs) in [("busy", ""), ("old", ""), ("left", "old"), ("right", "old")] {
        let spec = container::Spec { after: deps(needs)?, ..Default::default() };
        s.submit(SERVERS[0], id, &serde_json::to_string(&spec)?)?;
    }
    assert_eq!(pending(&s, "busy")?, Some(Waiting("busy".into())));
    let mut spec = container::Spec::default();
    spec.resources.worker = Some("pine".into());
    s.replace(SERVERS[0], "new", "old", &spec)?;
    for ids in ["busy left right", "right left busy", "busy right left", "left right busy"] {
        assert_eq!(pending(&s, ids)?, missing("new"));
    }
    s.submit(SERVERS[0], "other", &serde_json::to_string(&spec)?)?;
    for ids in ["other old", "old other"] {
        assert_eq!(pending(&s, ids)?, missing("new"));
    }
    spec.after = deps("busy")?;
    s.submit(SERVERS[0], "middle", &serde_json::to_string(&spec)?)?;
    assert_eq!(pending(&s, "middle")?, missing("middle"));
    // With no matching workers at all, still identify the shared leaf.
    assert_eq!(s.dependencies(&deps("left right")?, None, Some(&[]))?, missing("new"));
    assert!(s.grant("new", "node")?);
    assert_eq!(pending(&s, "old")?, Some(Waiting("new".into())));
    let mut done = s.latest("new")?;
    done.end = Some(End::test(Outcome::Succeeded));
    s.store.put(&done)?;
    assert_eq!(pending(&s, "old/file")?, Some(Waiting("new".into())));
    assert_eq!(pending(&s, "old")?, None);
    s.remove("pine")?;
    assert_eq!(pending(&s, "middle old")?, Some(Removed("new".into())));
    s.cancel("busy")?;
    assert_eq!(pending(&s, "middle")?, Some(Blocked("busy".into())));
    Ok(())
}

#[test]
fn an_open_workspace_is_reserved_before_the_complete_job_description_arrives() -> Result<()> {
    let mut s = server(memory(), 1);
    s.add("current", "oak", Role::Machine)?;
    s.store.0.execute("INSERT INTO recovering VALUES (?,?,?)", [ID, "current", "build"])?;
    let mut builds = workspace::ActiveBuilds::default();
    assert_eq!(builds.pending(&s, &Default::default(), Some("build"), &[])?, Some(after::Pending::Waiting(ID.into())));
    assert_eq!(builds.pending(&s, &Default::default(), Some("other"), &[])?, None);
    s.submit(SERVERS[1], "new", "{}")?;
    let next = s.latest("new")?;
    assert!(!s.assign_build(&next, "another", vec![], "build", &mut Default::default())?);
    s.remove("oak")?;
    assert!(s.invalidated(ID)?);
    assert!(s.assign_build(&next, "another", vec![], "build", &mut Default::default())?);
    Ok(())
}

#[test]
fn recovery_keeps_the_project_and_the_producers_used_at_assignment() -> Result<()> {
    let mut first = server(memory(), 0);
    let mut next = server(memory(), 1);
    let project = container::Spec { project: "game".into(), ..Default::default() };
    first.submit(SERVERS[0], "a", &serde_json::to_string(&project)?)?;
    first.replace(SERVERS[0], "x", "a", &project)?;
    let mut b = project.clone();
    b.after.push("a".parse()?);
    first.submit(SERVERS[0], "b", &serde_json::to_string(&b)?)?;
    first.grant("b", "oak")?;
    let assigned = first.latest("b")?;
    assert_eq!(assigned.producers, ["x"]);
    next.learn(&[first.store.get("a")?.unwrap(), assigned.clone()], &["oak".into()])?;
    let deps = ["b".parse()?];
    assert_eq!(next.pending(&deps, None)?, Some(after::Pending::Blocked("b".into())));
    next.add("oak", "oak", Role::Machine)?;
    assert_eq!(next.pending(&deps, None)?, Some(after::Pending::Waiting("b".into())));
    let replacement = container::Spec { after: deps.into(), ..project.clone() };
    next.replace(SERVERS[1], "new", "a", &replacement)?;
    assert_eq!(next.producer(&next.latest("b")?, 0, "a")?, "x");
    let mut copy = memory();
    copy.copy(&[Job { end: Some(End::failed(Cause::Other, "build")), ..assigned.clone() }])?;
    let reduced = copy.get("b")?.unwrap();
    assert!(reduced.spec.is_empty());
    assert_eq!(reduced.project, "game");
    assert_eq!(reduced.producers, ["x"]);
    for different in
        [Job { project: "other".into(), ..assigned.clone() }, Job { producers: vec!["a".into()], ..assigned.clone() }]
    {
        assert!(copy.copy(&[different]).is_err());
    }
    let mut incomplete = Job { project: String::new(), producers: vec![], ..assigned.clone() };
    incomplete.learn(&assigned)?;
    assert_eq!(incomplete, assigned);
    incomplete.learn(&Job { project: String::new(), producers: vec![], ..assigned.clone() })?;
    assert_eq!(incomplete, assigned);
    let mut successor = server(memory(), 1);
    successor.learn(&[reduced], &[])?;
    assert!(successor.replaceable("b", &Default::default()).is_err());
    successor.replaceable("b", &project)?;
    Ok(())
}

#[test]
fn removal_blocks_existing_grants_as_producers_but_never_rewrites_their_inputs() -> Result<()> {
    use after::Pending::Removed;
    use container::Spec;
    let temp = tempfile::tempdir()?;
    let db = temp.path().join("server");
    let (mut s, key) = Server::open(&db)?;
    let oak = s.add("current", "oak", Role::Machine)?;
    s.was(&oak, "former")?;
    s.add("other", "elm", Role::Machine)?;
    let project = Spec { project: "example".into(), ..Default::default() };
    let list = files::Content { hash: "hash".into(), size: 42 };
    let finish = |s: &mut Server, id: &str| -> Result<()> {
        let mut job = s.latest(id)?;
        job.end = Some(End::test(Outcome::Succeeded));
        s.store.put(&job)?;
        s.deliver(&Results { job: id.into(), list: Some(list.clone()), files: 1, bytes: 42, report: Report::default() })
    };
    for (id, worker) in [("old", "former"), ("current", "current"), ("healthy", "other"), ("late", "current")] {
        s.submit(&key.id, id, &serde_json::to_string(&project)?)?;
        assert!(s.grant(id, worker)?);
        if id != "late" {
            finish(&mut s, id)?;
            assert!(s.pending(&[id.parse()?], None)?.is_none());
            assert!(s.replaceable(id, &project).is_err());
        }
    }
    let spec = Spec { after: vec!["current/file".parse()?], ..project.clone() };
    s.submit(&key.id, "held", &serde_json::to_string(&spec)?)?;
    assert!(s.grant("held", "other")?);
    s.remove("oak")?;
    drop(s);
    let (mut s, _) = Server::open(&db)?;
    s.add("different", "oak", Role::Machine)?;
    let check = |s: &Server| -> Result<()> {
        for id in ["old", "current", "late"] {
            for dep in [id.to_owned(), format!("{id}/file")] {
                assert_eq!(s.pending(&[dep.parse()?], None)?, Some(Removed(id.into())));
            }
        }
        assert!(s.pending(&["healthy".parse()?], None)?.is_none());
        assert!(s.replaceable("healthy", &project).is_err());
        Ok(())
    };
    check(&s)?;
    let reason = s.pending(&["current".parse()?], None)?.unwrap().blocker().unwrap();
    assert!(reason.contains("current") && reason.contains("removed"));
    s.add("current", "pine", Role::Machine)?;
    // A successor may learn an assignment on a later page than the credential.
    let mut delayed = s.latest("old")?;
    delayed.id = "delayed".into();
    delayed.server = "previous".into();
    s.learn(&[delayed], &["current".into(), "former".into()])?;
    assert_eq!(s.pending(&["delayed".parse()?], None)?, Some(Removed("delayed".into())));
    assert!(s.replaceable("late", &project).is_err());
    finish(&mut s, "late")?;
    check(&s)?;
    s.replace(&key.id, "new", "current", &project)?;
    s.grant("new", "current")?;
    finish(&mut s, "new")?;
    assert!(s.pending(&spec.after, None)?.is_none());
    assert_eq!(s.sources("held")?, [("current".into(), list)]);
    assert!(s.check_cleanup(&s.store.get("current")?.unwrap()).is_err());
    Ok(())
}

#[test]
fn programs_read_the_cause_and_people_read_the_message() -> Result<()> {
    assert_eq!(End::exited(0).outcome, Outcome::Succeeded);
    assert_eq!(End::exited(7), End::failed(Cause::Exited(7), "exit code 7"));
    assert_eq!(Cause::Exited(7).name(), "exited");
    let causes = [
        Cause::Canceled,
        Cause::Replaced,
        Cause::TimedOut,
        Cause::MissingOutput,
        Cause::MissingDependency,
        Cause::Other,
    ];
    for cause in causes {
        // The status shows the same names that the database contains.
        assert_eq!(serde_json::to_string(&cause)?, format!("\"{}\"", cause.name()));
    }
    let end = End { logs: "stdout: cut".into(), ..End::exited(7) };
    assert_eq!(end.text().to_string(), "exit code 7, stdout: cut");
    assert_eq!(End::exited(7).text().to_string(), "exit code 7");
    assert!(Message::default().is_empty() && !end.logs.is_empty());
    Ok(())
}
