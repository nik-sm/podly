//! Take the real server through every step of `verification/cluster/Supply.tla`
//! and compare all transitions with those that TLC found, not only their number.
use std::{collections::BTreeSet, sync::OnceLock};

use rusqlite::{Connection, ToSql, types::Value};

use super::{
    super::{Cause, Outcome, Store, server::SCHEMA},
    *,
};

struct Setup {
    name: &'static str,
    jobs: usize,
    workers: usize,
    moves: &'static [&'static str],
    files: bool,
}

const SETUPS: [Setup; 5] = [
    Setup { name: "small", jobs: 2, workers: 1, moves: &["remove", "lose"], files: true },
    Setup { name: "plain", jobs: 4, workers: 1, moves: &[], files: false },
    Setup { name: "workers", jobs: 3, workers: 2, moves: &["remove"], files: false },
    Setup { name: "files", jobs: 3, workers: 1, moves: &["remove", "clean"], files: true },
    Setup { name: "lost", jobs: 3, workers: 1, moves: &["remove", "lose"], files: false },
];

/// What the server keeps next to its jobs.
const TABLES: [&str; 7] =
    ["replacements", "members", "former_ids", "invalidated", "invalidated_former", "survivors", "results"];

#[derive(Clone, Default, PartialEq, Eq, Hash)]
struct World {
    /// The first server has lost its disk, and this is the second one.
    lost: bool,
    jobs: Vec<Job>,
    tables: [Vec<Vec<Option<String>>>; TABLES.len()],
    void: Vec<String>,
    /// What workers know about jobs that the second server has not heard of,
    /// and whether they have already returned the files to the first one.
    unseen: Vec<(Job, bool)>,
}

impl World {
    fn table(&self, name: &str) -> &[Vec<Option<String>>] {
        TABLES.iter().position(|table| *table == name).map(|place| self.tables[place].as_slice()).unwrap()
    }

    fn has(&self, table: &str, key: &str) -> bool {
        self.table(table).iter().any(|row| row[0].as_deref() == Some(key))
    }

    /// The jobs that a worker still has to finish, whoever knows about them.
    fn open(&self, worker: &Worker) -> Vec<String> {
        let all = self.jobs.iter().chain(self.unseen.iter().map(|(job, _)| job));
        all.filter(|job| job.end.is_none() && worker.had(job)).map(|job| job.id.clone()).collect()
    }
}

/// A worker gets a new credential from the second server.
struct Worker {
    number: usize,
    member: Member,
    former: Vec<String>,
}

fn token(number: usize, lost: bool) -> String {
    format!("worker {number}{}", if lost { " again" } else { "" })
}

fn identity(number: usize, lost: bool) -> &'static str {
    static ALL: OnceLock<Vec<[String; 2]>> = OnceLock::new();
    let all = ALL.get_or_init(|| (0..3).map(|n| [false, true].map(|lost| digest(token(n, lost).as_bytes()))).collect());
    &all[number][usize::from(lost)]
}

impl Worker {
    fn new(number: usize, lost: bool) -> Self {
        let member = Member { id: identity(number, lost).into(), name: format!("w{number}"), role: Role::Machine };
        Self { number, member, former: lost.then(|| token(number, false)).into_iter().collect() }
    }

    fn had(&self, job: &Job) -> bool {
        job.worker.as_ref().is_some_and(|id| [false, true].iter().any(|lost| id == identity(self.number, *lost)))
    }
}

/// Both servers, and the files that every job makes.
struct Real {
    services: [Arc<Service>; 2],
    made: Content,
    _dir: tempfile::TempDir,
}

fn keys() -> &'static [Vec<u8>; 2] {
    static KEYS: OnceLock<[Vec<u8>; 2]> = OnceLock::new();
    KEYS.get_or_init(|| [Key::generate().unwrap(), Key::generate().unwrap()])
}

/// The second server submits everything that the first one did not.
fn own(job: &Job) -> bool {
    static SECOND: OnceLock<String> = OnceLock::new();
    job.server == *SECOND.get_or_init(|| Key::load(&keys()[1]).unwrap().id)
}

impl Real {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut made = Content { hash: String::new(), size: 0 };
        let services = keys().each_ref().map(|key| {
            let key = Key::load(key).unwrap();
            let store = Store::set_up(Connection::open_in_memory().unwrap()).unwrap();
            store.0.execute_batch(SCHEMA).unwrap();
            store.0.execute("INSERT INTO server (key) VALUES (x'')", []).unwrap();
            // Only so that one connection can hold one state after the other.
            store
                .0
                .execute_batch("DROP TRIGGER keep_jobs; DROP TRIGGER finish_insert; DROP TRIGGER finish_update")
                .unwrap();
            let folder = dir.path().join(&key.id);
            let source = dir.path().join("file");
            fs::write(&source, "made").unwrap();
            let files = Files::open(&folder, false).unwrap();
            let mut capture = super::super::files::Capture::default();
            capture.add(vec![("file".into(), source)]).unwrap();
            made = capture.save(&dir.path().join("list")).unwrap();
            let mut upload = super::super::files::Upload::new(capture);
            while !upload.is_done() {
                upload.step(|parts, bytes| files.put(&parts, bytes)).unwrap();
            }
            Arc::new(Service {
                default_image: String::new(),
                sweeping: Mutex::default(),
                exporting: Mutex::default(),
                sockets: Mutex::default(),
                waiting: Mutex::default(),
                volume: None,
                server: Mutex::new(Server { store, id: key.id.clone() }),
                key,
                addresses: String::new(),
                outputs: folder,
                files,
                using: RwLock::default(),
                workers: Mutex::default(),
                initial_workers: Vec::new(),
                started: Instant::now(),
                strangers: Mutex::default(),
            })
        });
        Self { services, made, _dir: dir }
    }

    fn load(&self, world: &World) {
        let service = &self.services[usize::from(world.lost)];
        service.workers.lock().clear();
        let mut server = service.server.lock();
        for table in ["jobs"].iter().chain(&TABLES) {
            server.store.0.prepare_cached(&format!("DELETE FROM {table}")).unwrap().execute([]).unwrap();
        }
        for job in &world.jobs {
            server.store.put(job).unwrap();
        }
        for (table, rows) in TABLES.iter().zip(&world.tables) {
            for row in rows {
                let marks = vec!["?"; row.len()].join(",");
                let mut insert =
                    server.store.0.prepare_cached(&format!("INSERT INTO {table} VALUES ({marks})")).unwrap();
                insert.execute(rusqlite::params_from_iter(row.iter().map(|cell| cell as &dyn ToSql))).unwrap();
            }
        }
    }

    fn save(&self, world: &World) -> World {
        let server = self.services[usize::from(world.lost)].server.lock();
        let jobs = server.store.jobs().unwrap();
        let tables = TABLES.map(|table| {
            let mut query = server.store.0.prepare_cached(&format!("SELECT * FROM {table} ORDER BY 1")).unwrap();
            let count = query.column_count();
            let text = |value| match value {
                Value::Null => None,
                Value::Integer(number) => Some(number.to_string()),
                Value::Text(text) => Some(text),
                value => panic!("{value:?}"),
            };
            let row = |row: &rusqlite::Row<'_>| (0..count).map(|cell| Ok(text(row.get(cell)?))).collect();
            query.query_map([], row).unwrap().collect::<Result<_, _>>().unwrap()
        });
        let void = jobs.iter().filter(|job| server.invalidated(&job.id).unwrap()).map(|job| job.id.clone()).collect();
        World { lost: world.lost, jobs, tables, void, unseen: world.unseen.clone() }
    }
}

fn after(job: &Job) -> Vec<super::super::after::After> {
    if job.spec.is_empty() { Vec::new() } else { serde_json::from_str::<Spec>(&job.spec).unwrap().after }
}

/// The state as `graph.py` writes down a state of the model.
fn text(world: &World, setup: &Setup) -> String {
    let set = |ids: Vec<String>| format!("{{{}}}", BTreeSet::from_iter(ids).into_iter().collect::<Vec<_>>().join(","));
    let all = world.jobs.iter().chain(world.unseen.iter().map(|(job, _)| job));
    let old: Vec<_> = all.filter(|job| world.lost && !own(job)).map(|job| job.id.clone()).collect();
    let mut void = world.void.clone();
    let mut columns = vec![Vec::new(); 7];
    let on = |job: &Job| (1..=setup.workers).find(|n| Worker::new(*n, false).had(job)).unwrap_or(0);
    for number in 1..=setup.jobs {
        let id = number.to_string();
        let row = world.jobs.iter().position(|job| job.id == id);
        let unseen = world.unseen.iter().find(|(job, _)| job.id == id);
        let Some(job) = row.map(|row| &world.jobs[row]).or(unseen.map(|(job, _)| job)) else {
            for (column, cell) in columns.iter_mut().zip(["new", "{}", "0", "0", "0", "{}", "none"]) {
                column.push(cell.to_owned());
            }
            continue;
        };
        let state = match &job.end {
            Some(end) if end.outcome == Outcome::Succeeded => "ok",
            Some(end) if end.outcome == Outcome::Failed => "failed",
            Some(end) if end.cause == Cause::Canceled => "canceled",
            Some(_) => "replaced",
            None if job.worker.is_some() => "running",
            None => "queued",
        };
        if row.is_none() && job.worker.as_ref().is_some_and(|worker| world.has("invalidated_former", worker)) {
            void.push(id.clone());
        }
        let link = |column: usize| world.table("replacements").iter().find(|row| row[column].as_deref() == Some(&id));
        let place = link(1).and_then(|row| row[2].clone()).or(row.map(|row| (row + 1).to_string()));
        let results = world.table("results").iter().find(|row| row[0].as_deref() == Some(&id));
        let files = match results.map(|row| row[1].is_some()) {
            Some(true) => "here",
            Some(false) => "gone",
            None if unseen.is_some_and(|(_, returned)| *returned) => "gone",
            None => "none",
        };
        let cells = [
            state.to_owned(),
            set(after(job).into_iter().map(|need| need.job).collect()),
            link(0).and_then(|row| row[1].clone()).unwrap_or("0".into()),
            place.unwrap_or("0".into()),
            on(job).to_string(),
            set(job.producers.clone()),
            files.to_owned(),
        ];
        columns.iter_mut().zip(cells).for_each(|(column, cell)| column.push(cell));
    }
    let numbers = (1..=setup.workers).filter(|n| world.has("members", &Worker::new(*n, world.lost).member.id));
    let members = set(numbers.map(|n| n.to_string()).collect());
    let mut cells: Vec<_> = columns.into_iter().map(|column| column.join(" ")).collect();
    cells.splice(6..6, [members, set(void)]);
    cells.extend([set(old), set(world.unseen.iter().map(|(job, _)| job.id.clone()).collect())]);
    cells.join("|")
}

/// Everything that can happen next. A refused request must change nothing.
fn steps(real: &Real, world: &World, setup: &Setup) -> Vec<World> {
    let service = &real.services[usize::from(world.lost)];
    let mut next = Vec::new();
    let mut loaded = false;
    let mut request = |change: &dyn Fn(&mut World), ask: &dyn Fn() -> Result<bool>| {
        if !loaded {
            real.load(world);
        }
        let writes = || service.server.lock().store.0.total_changes();
        let before = writes();
        loaded = !ask().unwrap_or(false);
        if loaded && writes() == before {
            return;
        }
        let mut after = real.save(world);
        if loaded {
            assert!(after == *world, "a refused request left traces");
        } else {
            change(&mut after);
            next.push(after);
        }
    };
    let same = |_: &mut World| ();
    let can = |what: &str| setup.moves.contains(&what);
    let known: Vec<_> = world.jobs.iter().map(|job| job.id.as_str()).collect();
    let used = known.len() + world.unseen.len();
    if used < setup.jobs {
        let id = (used + 1).to_string();
        let mut wants = vec![Vec::new()];
        for (place, one) in known.iter().enumerate() {
            wants.push(vec![*one]);
            wants.extend(known[place + 1..].iter().map(|two| vec![*one, *two]));
        }
        for want in wants {
            let need = |job: &&str| if setup.files { format!("{job}/file:from-{job}") } else { (*job).to_owned() };
            let after: Vec<_> = want.iter().map(|job| need(job).parse().unwrap()).collect();
            for replaces in std::iter::once(None).chain(known.iter().map(Some)) {
                let spec = Spec {
                    project: "game".into(),
                    after: after.clone(),
                    replaces: replaces.map(|id| (*id).to_owned()),
                    ..Default::default()
                };
                let spec = serde_json::to_string(&spec).unwrap();
                request(&same, &|| {
                    let reply = service.submit(None, false, service.key.id.clone(), id.clone(), spec.clone())?;
                    Ok(matches!(reply, Reply::Submitted(_)))
                });
            }
        }
    }
    let workers: Vec<_> = (1..=setup.workers).map(|number| Worker::new(number, world.lost)).collect();
    let registered = |worker: &&Worker| world.has("members", &worker.member.id);
    let report = |worker: &Worker, news: Job, returned: bool| {
        let mut open = world.open(worker);
        open.retain(|id| *id != news.id || news.end.is_none());
        let former = worker.former.clone();
        let returned = returned.then(|| news.id.clone()).into_iter().collect();
        let sync = Sync { sequence: (1, 1), former, news: vec![news], returned, open, ..Default::default() };
        service.sync(&worker.member, sync).map(|_| true)
    };
    let ends = [super::super::End::exited(0), super::super::End::exited(1)];
    for job in &world.jobs {
        let id = &job.id;
        if job.end.is_none() && job.worker.is_none() {
            // Only for jobs of an earlier server this would be a mere wish.
            if job.server == service.key.id {
                request(&same, &|| service.server.lock().cancel(id));
            }
            for worker in workers.iter().filter(registered) {
                request(&same, &|| {
                    let mut server = service.server.lock();
                    let ready = server.ready(&after(job))?;
                    if server.waits(job) {
                        let why = server.dependencies(&after(job), None, None)?;
                        assert_eq!(ready, why.is_none(), "the explanation must agree with the decision");
                    }
                    Ok(ready && server.assign(id, &worker.member.id, vec![])?)
                });
            }
        }
        for worker in workers.iter().filter(registered).filter(|worker| worker.had(job)) {
            for end in ends.iter().filter(|_| job.end.is_none()) {
                request(&same, &|| report(worker, Job { end: Some(end.clone()), ..job.clone() }, false));
            }
            let succeeded = job.end.as_ref().is_some_and(|end| end.outcome == Outcome::Succeeded);
            if setup.files && succeeded && !world.has("results", id) {
                request(&same, &|| {
                    let reply = service.deliver(&worker.member, id.clone(), real.made.clone(), Report::default())?;
                    Ok(matches!(reply, Reply::Done))
                });
            }
        }
        if can("clean") && job.end.as_ref().is_some_and(|end| end.outcome == Outcome::Succeeded) {
            request(&same, &|| {
                let mut server = service.server.lock();
                server.check_cleanup(job)?;
                server.clean(id, false).map(|()| true)
            });
        }
    }
    for worker in &workers {
        let Member { id, name, role } = &worker.member;
        if can("remove") && registered(&worker) {
            request(&same, &|| service.server.lock().remove(name).map(|()| true));
        }
        if !registered(&worker) {
            request(&same, &|| service.server.lock().add(id, name, *role).map(|_| true));
        }
    }
    let mut elsewhere = Vec::new();
    for (job, returned) in &world.unseen {
        let forget = |world: &mut World| world.unseen.retain(|(unseen, _)| unseen.id != job.id);
        let mut tellers = workers.iter().filter(registered).filter(|worker| job.worker.is_none() || worker.had(job));
        if let Some(worker) = tellers.next() {
            request(&forget, &|| report(worker, job.clone(), *returned));
            for end in ends.iter().filter(|_| job.end.is_none() && job.worker.is_some()) {
                let mut after = world.clone();
                let same = after.unseen.iter_mut().filter(|(unseen, _)| unseen.id == job.id);
                same.for_each(|(job, _)| job.end = Some(end.clone()));
                elsewhere.push(after);
            }
        }
    }
    next.extend(elsewhere);
    if can("lose") && !world.lost && used > 0 {
        let mut lost = World { lost: true, ..Default::default() };
        let returned = |job: &Job| world.has("results", &job.id);
        lost.unseen = world.jobs.iter().map(|job| (job.clone(), returned(job))).collect();
        for (job, _) in &mut lost.unseen {
            // The journal of the worker, or the copy of the list.
            job.canceled &= job.worker.is_none();
            if job.worker.is_none() && job.end.is_some() {
                job.spec.clear();
            }
        }
        next.push(start(&lost, setup));
    }
    next
}

/// All workers are registered. The second server knows who they were.
fn start(world: &World, setup: &Setup) -> World {
    let member = |number| {
        let Member { id, name, role } = Worker::new(number, world.lost).member;
        vec![Some(id), Some(name), Some(serde_json::to_string(&role).unwrap())]
    };
    let mut world = world.clone();
    world.tables[1] = (1..=setup.workers).map(member).collect();
    world.tables[1].sort();
    let was = |number| {
        let worker = Worker::new(number, true);
        vec![Some(identity(number, false).to_owned()), Some(worker.member.id)]
    };
    world.tables[2] = (1..=setup.workers).filter(|_| world.lost).map(was).collect();
    world.tables[2].sort();
    world
}

/// States, transitions between different ones, and a digest of all of these.
fn explore(setup: &Setup) -> String {
    let first = start(&World::default(), setup);
    let mut seen = HashSet::from([first.clone()]);
    let (mut open, mut lines) = (vec![first], BTreeSet::new());
    // One thread. SQLite has a lock for all connections of a process.
    let real = Real::new();
    while let Some(world) = open.pop() {
        let from = text(&world, setup);
        for after in steps(&real, &world, setup) {
            let to = text(&after, setup);
            if from != to {
                lines.insert(format!("{from} => {to}"));
            }
            if seen.insert(after.clone()) {
                open.push(after);
            }
        }
    }
    let states: HashSet<_> = lines.iter().flat_map(|line| line.split(" => ")).collect();
    let all: String = lines.iter().flat_map(|line| [line, "\n"]).collect();
    // To find out what differs from the model.
    if let Some(folder) = std::env::var_os("SUPPLY_LINES") {
        fs::write(Path::new(&folder).join(setup.name), &all).unwrap();
    }
    format!("{}: {} states, {} transitions, {}", setup.name, states.len(), lines.len(), digest(all.as_bytes()))
}

/// `verification/check.sh` compares the same line with what TLC found.
fn compare(name: &str) {
    let setup = SETUPS.iter().find(|setup| setup.name == name).unwrap();
    let all = include_str!("../../../verification/cluster/states.txt");
    let expected = all.lines().find(|line| line.starts_with(&format!("{name}: "))).unwrap();
    assert_eq!(explore(setup), expected, "see SUPPLY_LINES in verification/cluster/README.md");
}

#[test]
fn small_setups_make_the_transitions_of_the_model() {
    compare("small");
}

#[test]
#[ignore = "takes a while without --release"]
fn four_jobs_make_the_transitions_of_the_model() {
    compare("plain");
}

#[test]
#[ignore = "takes a while without --release"]
fn removed_workers_make_the_transitions_of_the_model() {
    compare("workers");
}

#[test]
#[ignore = "takes a while without --release"]
fn cleanup_makes_the_transitions_of_the_model() {
    compare("files");
}

#[test]
#[ignore = "takes a while without --release"]
fn a_lost_server_makes_the_transitions_of_the_model() {
    compare("lost");
}
