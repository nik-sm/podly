use super::*;
use crate::cluster::{
    Cause, End, Outcome, Store,
    files::{Capture, Upload},
};

fn service(folder: &Path) -> Arc<Service> {
    let (server, key) = Server::open(&folder.join("server.db")).unwrap();
    let (addresses, outputs) = ("here:1".into(), folder.into());
    let initial_workers = server.machines().unwrap();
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
        initial_workers,
        started: Instant::now(),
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
        workspaces: vec![],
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
fn status_matches_the_finish_time_before_and_after_cancellation() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let service = service(dir.path());
    let agent = Member { id: "project".into(), role: Role::Agent, name: "agent".into() };
    let spec = Spec { project: agent.id.clone(), ..Default::default() };
    service.server.lock().submit(&service.key.id, "job", &serde_json::to_string(&spec)?)?;
    submit(&service, "other");
    for finished in [false, true] {
        if finished {
            service.clone().answer(&agent, Request::Cancel { job: "job".into() }, &[])?;
        }
        for request in [
            Request::Overview { skip: 0 },
            Request::Page { skip: 0 },
            Request::List { seen: 0 },
            Request::Look { job: "job".into() },
        ] {
            let Reply::List { jobs, history, .. } = service.clone().answer(&agent, request, &[])?.0 else {
                panic!("expected a job list")
            };
            assert_eq!(ids(&jobs), ["job"]);
            assert_eq!(jobs[0].end.is_some(), finished);
            assert_eq!(history["job"].finished_at.is_some(), finished);
            assert_eq!(history["job"].queue, (!finished).then_some((1, 1)));
        }
    }
    Ok(())
}

#[test]
fn changing_an_earlier_job_does_not_hide_the_next_page_of_the_queue() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let service = service(dir.path());
    let admin = member(&service, "operator", Role::Admin);
    for i in 1..=51 {
        submit(&service, &format!("job-{i}"));
    }
    let page = |skip| -> Result<_> {
        let Reply::List { jobs, seen, .. } = service.clone().answer(&admin, Request::Overview { skip }, &[])?.0 else {
            panic!("expected a job list")
        };
        Ok((jobs, seen))
    };
    let (jobs, seen) = page(0)?;
    assert_eq!(jobs.len(), 50);
    service.clone().answer(&admin, Request::Cancel { job: "job-1".into() }, &[])?;
    let (next, _) = page(seen)?;
    assert!(ids(&next).contains(&"job-51"), "{:?}", ids(&next));
    Ok(())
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
        let news = vec![Job { end: Some(End::test(Outcome::Failed)), ..job }];
        work(&s, &oak, Sync { news, ..sync(1) });
        let clean = |dry_run| {
            let request = Request::Clean { job: "test".into(), dry_run, shared: false, logs: true };
            Ok::<_, anyhow::Error>(s.clone().answer(&admin, request, &[])?.0)
        };
        s.save(&oak, "test", Stream::Stdout, 0, b"start")?;
        for preview in [true, false] {
            assert!(clean(preview).unwrap_err().to_string().contains("after delivery"));
        }
        s.save(&oak, "test", Stream::Stdout, 5, b"last")?;
        let list = store(&s, &[("result", "delivered")]);
        s.deliver(&oak, "test".into(), list, Report::default())?;
        assert!(matches!(clean(true)?, Reply::Cleaned { logs: true, .. }));
        assert_eq!(s.read("test", Stream::Stdout, 0)?, b"startlast");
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
    let requests: [(u8, &dyn Fn() -> Request); 24] = [
        (1, &|| Request::Sources { job: "job".into() }),
        (1, &|| Request::Sync(sync(0))),
        (1, &|| Request::Save { job: "job".into(), stream: Stream::Stdout, from: 0 }),
        (2, &|| Request::Submit { preview: false, server: text(), job: text(), spec: text() }),
        (2, &|| Request::Cancel { job: text() }),
        (3, &|| Request::Overview { skip: 0 }),
        (3, &|| Request::Workers),
        (3, &|| Request::Images { project: text() }),
        (2, &|| Request::Doctor),
        (3, &|| Request::List { seen: 0 }),
        (3, &|| Request::Read { job: text(), stream: Stream::Stdout, from: 0 }),
        (2, &|| Request::SetLimit { gb: 100 }),
        (2, &|| Request::Access { project: text() }),
        (2, &|| Request::Invite { code: false }),
        (2, &|| Request::Invite { code: true }),
        (2, &|| Request::Remove { name: text() }),
        (3, &|| Request::Join { volume: None, secret: text(), name: text() }),
        (3, &|| Request::First(vec!["job".into()])),
        (3, &|| Request::Look { job: "job".into() }),
        (3, &|| Request::Have(vec![])),
        (3, &|| Request::Put(vec![])),
        (3, &|| Request::Get(vec![])),
        (1, &|| Request::Deliver { job: "job".into(), list: none(), report: Report::default() }),
        (2, &|| Request::Clean { logs: false, dry_run: false, shared: false, job: "job".into() }),
    ];
    for (bit, role) in [(1, Role::Machine), (2, Role::Admin)] {
        let member = member(&service, &format!("{role:?}"), role);
        for (allowed, request) in &requests {
            let result = service.clone().answer(&member, request(), &[]);
            let refused = result.is_err_and(|error| error.to_string().contains("run this command on the server host"));
            assert_eq!(refused, allowed & bit == 0, "{role:?} {:?}", request());
        }
    }
    // A stranger can do nothing but join, and only with a secret.
    for (_, request) in &requests {
        assert!(service.join(&"x".repeat(64), request()).is_err());
    }
    let secret = service.server.lock().invite().unwrap();
    let join =
        |token: &str| service.join(token, Request::Join { volume: None, secret: secret.clone(), name: "oak".into() });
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
    let over = Job { end: Some(End::test(Outcome::Failed)), ..jobs[0].clone() };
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
    let encoded = serde_json::to_vec(&Reply::Workers(service.worker_list(&service.server.lock())?))?;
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
    let Reply::Work { jobs, list, seen, .. } = reply else { panic!("expected work") };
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
    for scenario in [
        "elapsed",
        "offline",
        "ineligible",
        "failed",
        "missing",
        "interrupted",
        "image",
        "available",
        "removed",
        "rejoined",
    ] {
        let dir = tempfile::tempdir()?;
        let service = service(dir.path());
        let oak = member(&service, "oak", Role::Machine);
        let pine = member(&service, "pine", Role::Machine);
        let mut build = Spec {
            incremental: Some(crate::cluster::workspace::Workspace { name: "game".into(), worktree: "tree".into() }),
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
        first.end = Some(match scenario {
            "failed" => End::exited(101),
            "missing" => End::failed(Cause::MissingOutput, ""),
            "interrupted" => End::failed(Cause::TimedOut, ""),
            _ => End::exited(0),
        });
        service.server.lock().learn(&[first], std::slice::from_ref(&oak.id))?;
        if matches!(scenario, "removed" | "rejoined") {
            service.server.lock().remove("oak")?;
            assert_eq!(member(&service, "oak", Role::Machine), oak);
            if scenario == "rejoined" {
                assert_eq!(ids(&work(&service, &oak, sync(1)).0), ["second"]);
                assert!(matches!(
                    service.server.lock().reuse("second")?,
                    crate::cluster::workspace::Previous::Fresh(_)
                ));
                continue;
            }
        }
        if scenario == "offline" {
            service.workers.lock().get_mut("oak").unwrap().last -= ONLINE;
        }
        if matches!(scenario, "elapsed" | "available" | "failed" | "missing") {
            assert!(work(&service, &pine, sync(2)).0.is_empty());
            assert_eq!(service.waiting.lock()["second"].preferred.as_deref(), Some("oak"));
            let preferred = || {
                let request = Request::Look { job: "second".into() };
                let Reply::List { pending, .. } = service.clone().answer(&pine, request, &[]).unwrap().0 else {
                    panic!("expected list")
                };
                pending.contains_key("second")
            };
            assert!(preferred());
            if matches!(scenario, "failed" | "missing") {
                assert_eq!(ids(&work(&service, &oak, sync(1)).0), ["second"]);
                assert_eq!(
                    service.server.lock().reuse("second")?,
                    crate::cluster::workspace::Previous::Build("first".into())
                );
                continue;
            }
            if scenario == "available" {
                service.workers.lock().get_mut("oak").unwrap().last -= ONLINE;
                assert!(!preferred(), "status cannot depend on a new worker report");
                assert_eq!(ids(&work(&service, &oak, sync(1)).0), ["second"]);
                continue;
            }
            service.waiting.lock().get_mut("second").unwrap().since =
                Instant::now().checked_sub(super::super::placement::GRACE);
            assert!(!preferred());
        }
        assert_eq!(ids(&work(&service, &pine, sync(2)).0), ["second"], "{scenario}");
        assert!(matches!(service.server.lock().reuse("second")?, crate::cluster::workspace::Previous::Fresh(_)));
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
    service.waiting.lock().get_mut("big").unwrap().since = Instant::now().checked_sub(super::super::placement::GRACE);
    submit(&service, "other");
    let over = Job { end: Some(End::test(Outcome::Failed)), ..a };
    assert_eq!(ids(&work(&service, &oak, Sync { news: vec![over], ..sync(2) }).0), ["small"]);
    assert_eq!(ids(&work(&service, &elm, sync(2)).0), ["b", "other"]);
    let small = work(&service, &oak, sync(2)).0.remove(0);
    let over = Job { end: Some(End::test(Outcome::Failed)), ..small };
    assert_eq!(ids(&work(&service, &oak, Sync { news: vec![over], ..sync(2) }).0), ["big"]);
}

#[test]
fn a_busy_gpu_leaves_room_for_independent_builds() -> Result<()> {
    use crate::cluster::placement::{GRACE, Gpu, Request as Resources};
    let dir = tempfile::tempdir()?;
    let service = service(dir.path());
    let oak = member(&service, "oak", Role::Machine);
    let elm = member(&service, "elm", Role::Machine);
    let report = || {
        let mut report = sync(24);
        let capacity = report.capacity.as_mut().unwrap();
        capacity.ram_gb = 48;
        capacity.scratch_gb = Some(10);
        capacity.devices.insert(0, Gpu { model: "L4".into(), memory_mib: 23000 });
        report
    };
    let add = |id, cpus, ram_gb, scratch_gb, gpus, workspace| {
        let mut spec = Spec {
            resources: Resources { cpus, ram_gb, scratch_gb, gpus, ..Default::default() },
            ..Default::default()
        };
        if workspace {
            spec.incremental =
                Some(crate::cluster::workspace::Workspace { name: "game".into(), worktree: "tree".into() });
            spec.input = Some(Content { hash: "a".repeat(64), size: 1 });
        }
        let mut server = service.server.lock();
        let origin = server.id().to_owned();
        server.submit(&origin, id, &serde_json::to_string(&spec)?)
    };
    add("render", 8, 4, 1, 1, false)?;
    add("next", 2, 8, 2, 1, true)?;
    add("later", 2, 8, 2, 1, false)?;
    let mut render = work(&service, &oak, report()).0.remove(0);
    for id in ["next", "later"] {
        service.waiting.lock().get_mut(id).unwrap().since = Instant::now().checked_sub(GRACE);
    }
    add("same-workspace", 1, 4, 1, 0, true)?;
    add("first", 8, 16, 3, 0, false)?;
    // Six CPUs, 20 GB of RAM and 4 GB of scratch remain for later jobs.
    add("too-wide", 7, 1, 1, 0, false)?;
    add("too-much-ram", 2, 21, 1, 0, false)?;
    add("too-much-scratch", 2, 1, 5, 0, false)?;
    add("second", 5, 16, 3, 0, false)?;
    for _ in 0..2 {
        assert_eq!(ids(&work(&service, &oak, report()).0), ["render", "first", "second"]);
        assert!(work(&service, &elm, sync(1)).0.is_empty());
        let workers = service.worker_list(&service.server.lock())?;
        let worker = workers.iter().find(|w| w.name == "oak").unwrap();
        assert_eq!(worker.reserved_for.as_deref(), Some("next"));
        let room = &worker.free.as_ref().unwrap().left;
        assert_eq!((room.cpus, room.ram_gb, room.scratch_gb), (1, 4, Some(1)));
    }
    render.end = Some(End::exited(0));
    let jobs = work(&service, &oak, Sync { news: vec![render], ..report() }).0;
    assert_eq!(jobs.iter().find(|j| j.id == "next").unwrap().devices, [0]);
    assert!(!ids(&jobs).contains(&"same-workspace"));
    Ok(())
}

#[test]
fn a_job_holds_back_only_a_worker_that_could_run_it() {
    let dir = tempfile::tempdir().unwrap();
    let service = service(dir.path());
    let (oak, elm) = (member(&service, "oak", Role::Machine), member(&service, "elm", Role::Machine));
    let add = |id: &str, cpus, worker: Option<&str>| {
        let mut spec: Spec = serde_json::from_str(&spec(None)).unwrap();
        (spec.resources.cpus, spec.resources.worker) = (cpus, worker.map(str::to_owned));
        let mut server = service.server.lock();
        let origin = server.id().to_owned();
        server.submit(&origin, id, &serde_json::to_string(&spec).unwrap()).unwrap();
    };
    let aged = |id: &str| {
        let mut waiting = service.waiting.lock();
        waiting.get_mut(id).unwrap().since = Instant::now().checked_sub(super::super::placement::GRACE);
    };
    let holds = |id: &str| service.waiting.lock().get(id).and_then(|w| w.reserved.clone());
    for worker in [&oak, &elm] {
        submit(&service, &format!("on-{}", worker.name));
        work(&service, worker, sync(2));
    }
    // This waits for elm however long it takes, and one that fits nowhere.
    add("pinned", 2, Some("elm"));
    add("huge", 100, None);
    submit(&service, "small");
    assert!(ids(&work(&service, &oak, sync(1)).0) == ["on-oak"], "no CPU is left");
    aged("pinned");
    aged("huge");
    assert_eq!(ids(&work(&service, &oak, sync(2)).0), ["on-oak", "small"]);
    assert_eq!((holds("pinned"), holds("huge")), (None, None));

    // Oak stops reporting. Elm takes over the reservation.
    service.server.lock().cancel("pinned").unwrap();
    add("wide", 2, None);
    work(&service, &oak, sync(2));
    aged("wide");
    work(&service, &oak, sync(2));
    assert_eq!(holds("wide").as_deref(), Some("oak"));
    // A project must still see the reservation when it cannot see the waiting job.
    let other = Member { id: "other".into(), role: Role::Agent, name: "agent".into() };
    for (reader, visible) in [(&oak, Some("wide")), (&other, None)] {
        let Reply::Workers(workers) = service.clone().answer(reader, Request::Workers, &[]).unwrap().0 else {
            panic!("expected worker reports");
        };
        let worker = workers.iter().find(|w| w.name == "oak").unwrap();
        assert!(worker.reserved);
        assert_eq!(worker.reserved_for.as_deref(), visible);
    }
    work(&service, &elm, sync(2));
    assert_eq!(holds("wide").as_deref(), Some("oak"));
    service.workers.lock().get_mut("oak").unwrap().last = Instant::now().checked_sub(ONLINE).unwrap();
    work(&service, &elm, sync(2));
    assert_eq!(holds("wide").as_deref(), Some("elm"));

    // Oak can still start the job first. Elm's spare CPU is immediately free.
    assert!(ids(&work(&service, &oak, sync(4)).0).contains(&"wide"));
    let workers = service.worker_list(&service.server.lock()).unwrap();
    let elm = workers.iter().find(|w| w.name == "elm").unwrap();
    assert!(!elm.reserved);
    assert_eq!(elm.free.as_ref().unwrap().left.cpus, 1);
}

#[test]
fn a_long_chain_of_jobs_does_not_slow_down_the_workers() {
    let dir = tempfile::tempdir().unwrap();
    let service = service(dir.path());
    let oak = member(&service, "oak", Role::Machine);
    {
        let mut server = service.server.lock();
        let id = server.id().to_owned();
        server.store.0.execute_batch("BEGIN").unwrap();
        for n in 0..3000 {
            let mut spec: Spec = serde_json::from_str(&spec(None)).unwrap();
            spec.after = (n > 0).then(|| format!("job-{}", n - 1).parse().unwrap()).into_iter().collect();
            server.submit(&id, &format!("job-{n}"), &serde_json::to_string(&spec).unwrap()).unwrap();
        }
        server.store.0.execute_batch("COMMIT").unwrap();
    }
    let start = Instant::now();
    assert_eq!(ids(&work(&service, &oak, sync(2)).0), ["job-0"]);
    // Workers ask twice a second. Walking each chain took many times longer.
    assert!(start.elapsed() < Duration::from_secs(2), "{:?}", start.elapsed());
}

#[test]
fn recovery_waits_for_the_journal_and_ignores_unaccepted_copies() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let service = service(dir.path());
    let oak = member(&service, "oak", Role::Machine);
    let job = Job {
        project: String::new(),
        producers: vec![],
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
    assert!(service.worker_list(&service.server.lock())?[0].capacity.is_none());
    let job = Job { spec: spec(None), ..job };
    assert!(work(&service, &oak, report(vec![job.clone()])).0.is_empty());
    assert_eq!(service.worker_list(&service.server.lock())?[0].free.as_ref().unwrap().left.cpus, 0);
    assert!(!service.server.lock().lost(&job)?);
    let ended = Job { end: Some(End::failed(Cause::Other, "finished")), ..job };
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
        project: String::new(),
        producers: vec![],
        devices: vec![],
        id: "a".into(),
        server: "old".into(),
        spec: "".into(),
        canceled: false,
        worker,
        end: None,
    };
    store.copy(std::slice::from_ref(&job)).unwrap();
    let over = Job { end: Some(End::test(Outcome::Failed)), ..job };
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
    assert!(s.worker_list(&s.server.lock()).unwrap()[0].capacity.is_none());
    assert!(s.server.lock().latest("new").unwrap().worker.is_none());
    assert_eq!(ids(&work(&s, &oak, Sync { sequence: (2, 0), ..sync(1) }).0), ["new"]);
}

#[test]
fn a_worker_that_stops_asking_is_not_online() {
    let dir = tempfile::tempdir().unwrap();
    let service = service(dir.path());
    for (name, ago) in [("elm", 9), ("oak", 11)] {
        member(&service, name, Role::Machine);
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
    let admin = member(&service, "local", Role::Admin);
    let reply = service.clone().answer(&admin, Request::List { seen: 0 }, &[]).unwrap().0;
    let Reply::List { workers, .. } = reply else { panic!("not a list") };
    let online: Vec<_> = workers.iter().map(|worker| (worker.name.as_str(), worker.online)).collect();
    assert_eq!(online, [("elm", true), ("oak", false)]);
    let remove = |name: &str| service.clone().answer(&admin, Request::Remove { name: name.into() }, &[]);
    assert!(remove("elm").unwrap_err().to_string().contains("stop --drain --wait"));
    assert!(remove("oak").is_ok());
    assert_eq!(service.server.lock().machines().unwrap(), ["elm"]);
}

/// Store some files and their list, as a client or a worker does.
pub(super) fn store(service: &Arc<Service>, files: &[(&str, &str)]) -> Content {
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
fn job_measurements_survive_repeated_delivery_cleanup_and_restart() -> Result<()> {
    use crate::cluster::metrics::{JobStats, Preparation};

    let dir = tempfile::tempdir()?;
    let s = service(dir.path());
    let oak = member(&s, "oak", Role::Machine);
    submit(&s, "job");
    let job = work(&s, &oak, sync(1)).0.remove(0);
    let news = vec![Job { end: Some(End::test(Outcome::Succeeded)), ..job }];
    work(&s, &oak, Sync { news, ..sync(0) });
    let list = store(&s, &[("done", "test")]);
    let stats = JobStats {
        preparation: Some(Preparation {
            elapsed_ms: 9,
            input_bytes: 6,
            unique_bytes: 4,
            downloaded: 2,
            workspace_reuse: None,
        }),
        execution_ms: Some(1234),
        delivery_ms: Some(50),
    };
    let report = Report { stats: stats.clone(), ..Default::default() };
    assert!(matches!(s.deliver(&oak, "job".into(), list.clone(), report)?, Reply::Done));
    assert!(matches!(s.deliver(&oak, "job".into(), list, Report::default())?, Reply::Done));
    s.server.lock().clean("job", false)?;
    drop(s);
    let reopened = service(dir.path());
    let result = reopened.server.lock().results("job")?.unwrap();
    assert!(result.list.is_none());
    assert_eq!(result.report.stats, stats);
    Ok(())
}

#[test]
fn file_pages_count_each_regular_path_across_the_whole_manifest() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let s = service(dir.path());
    let admin = member(&s, "local", Role::Admin);
    let names: Vec<_> = (0..=FILE_PAGE).map(|i| format!("input-{i:03}")).collect();
    let files: Vec<_> = names.iter().map(|name| (name.as_str(), "same")).collect();
    let list = store(&s, &files);
    s.server.lock().submit(&s.key.id, "job", &spec(Some(list)))?;
    for skip in [0, FILE_PAGE] {
        let request = Request::JobFiles { job: "job".into(), output: false, skip };
        let Reply::JobFiles(Some(page)) = s.clone().answer(&admin, request, &[])?.0 else {
            bail!("missing input page")
        };
        assert_eq!((page.total, page.files, page.bytes), (101, 101, 404));
        assert_eq!(page.entries.len(), (101 - skip).min(FILE_PAGE));
        assert_eq!(page.entries[0], (names[skip].clone(), FileKind::File(4)));
    }
    let request = Request::JobFiles { job: "job".into(), output: true, skip: 0 };
    assert!(matches!(s.answer(&admin, request, &[])?.0, Reply::JobFiles(None)));
    Ok(())
}

fn wait_for_deletion(service: &Service, list: &Content) {
    let start = Instant::now();
    while service.using.try_write().is_none_or(|_using| service.files.have(list).unwrap() > 0) {
        assert!(start.elapsed() < Duration::from_secs(10), "the files are still there");
        thread::sleep(Duration::from_millis(5));
    }
}

// Keep the named file readable but prevent opening its directory for sync.
// Privileged processes may bypass the directory permissions.
fn deny_directory_sync(root: &Path, file: &Content, check: impl FnOnce() -> Result<()>) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let (first, rest) = file.hash.split_at(2);
    let folder = root.join("files").join(first);
    let previous = folder.metadata()?.permissions();
    fs::set_permissions(&folder, fs::Permissions::from_mode(0o100))?;
    File::open(folder.join(rest))?;
    if File::open(&folder).is_err() {
        check()?;
    }
    Ok(fs::set_permissions(&folder, previous)?)
}

#[test]
fn reused_files_need_a_directory_sync_before_submission_or_delivery() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let s = service(dir.path());
    let oak = member(&s, "oak", Role::Machine);
    submit(&s, "producer");
    let job = work(&s, &oak, sync(1)).0.remove(0);
    let news = vec![Job { end: Some(End::test(Outcome::Failed)), ..job }];
    work(&s, &oak, Sync { news, ..sync(0) });

    let list = store(&s, &[("x", "shared")]);
    let tree = s.files.tree(&list)?;
    let file = tree.files().next().unwrap().1;
    let accept = || s.submit(None, false, s.key.id.clone(), "next".into(), spec(Some(list.clone())));
    let deliver = || s.deliver(&oak, "producer".into(), list.clone(), Report::default());
    for content in [file, &list] {
        deny_directory_sync(dir.path(), content, || {
            assert_eq!(s.files.have(content)?, content.size);
            assert!(deliver().is_err());
            assert!(s.server.lock().results("producer")?.is_none());
            assert!(accept().is_err());
            assert!(s.server.lock().store().get("next")?.is_none());
            Ok(())
        })?;
    }
    assert!(matches!(deliver()?, Reply::Done));
    assert!(matches!(accept()?, Reply::Submitted(None)));
    Ok(())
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
        ask(&admin, Request::Submit { preview: false, server: id.clone(), job: job.into(), spec: spec(input) }).unwrap()
    };
    // A job is only accepted with all its files.
    let nothing = Content { hash: "0".repeat(64), size: 1 };
    assert!(matches!(submit("a", Some(nothing.clone())), Reply::Missing));
    assert!(service.server.lock().store().get("a").unwrap().is_none());
    assert!(
        ask(&admin, Request::Submit { preview: false, server: id.clone(), job: "a".into(), spec: "?".into() }).is_err()
    );
    let (first, second) = (store(&service, &[("x", "shared"), ("y", "first")]), store(&service, &[("x", "shared")]));
    assert!(matches!(submit("a", Some(first.clone())), Reply::Submitted(None)));
    assert!(matches!(submit("b", Some(second.clone())), Reply::Submitted(None)));

    // Results count when everything is here, and only from the worker that had the job.
    let deliver = |who: &Member, list: &Content, problem: &str| {
        ask(
            who,
            Request::Deliver {
                job: "a".into(),
                list: list.clone(),
                report: Report { problem: problem.into(), ..Default::default() },
            },
        )
    };
    let (jobs, _) = work(&service, &oak, sync(1));
    let made = store(&service, &[("result", "made")]);
    assert!(deliver(&oak, &made, "").unwrap_err().to_string().contains("has not finished"));
    let over = Job { end: Some(End::test(Outcome::Failed)), ..jobs[0].clone() };
    work(&service, &oak, Sync { news: vec![over], ..sync(0) });
    assert!(deliver(&elm, &made, "").unwrap_err().to_string().contains("another worker"));
    assert!(matches!(deliver(&oak, &nothing, "").unwrap(), Reply::Missing));
    assert!(matches!(deliver(&oak, &made, "note").unwrap(), Reply::Done));
    assert!(matches!(deliver(&oak, &second, "").unwrap(), Reply::Done), "the first answer may have been lost");
    let results = |job: &str| service.server.lock().results(job).unwrap();
    let expected = Results {
        job: "a".into(),
        list: Some(made.clone()),
        files: 1,
        bytes: 4,
        report: Report { problem: "note".into(), ..Default::default() },
    };
    assert_eq!(results("a"), Some(expected.clone()));
    let Reply::List { results: shown, .. } = ask(&elm, Request::Look { job: "a".into() }).unwrap() else { panic!() };
    assert_eq!(shown, [expected]);

    // Nobody deletes the files of an open job, or files that another job needs.
    let is_there = |list: &Content| service.files.complete(list).unwrap().is_some();
    let sweep =
        |lists: &[&Content]| service.sweep_now(Some(&lists.iter().map(|list| (*list).clone()).collect())).unwrap();
    assert!(
        ask(&admin, Request::Clean { logs: false, dry_run: false, shared: false, job: "b".into() })
            .unwrap_err()
            .to_string()
            .contains("has not finished")
    );
    assert_eq!(service.server.lock().lists(Some("a")).unwrap(), HashSet::from([first.clone(), made.clone()]));
    sweep(&[&first, &second, &made]);
    assert!(is_there(&first) && is_there(&second) && is_there(&made));
    assert!(matches!(
        ask(&admin, Request::Clean { logs: false, dry_run: false, shared: false, job: "a".into() }).unwrap(),
        Reply::Cleaned { logs: false, server: true, shared: false }
    ));
    wait_for_deletion(&service, &made);
    assert!(!is_there(&first) && !is_there(&made) && is_there(&second));
    assert!(service.server.lock().lists(Some("a")).unwrap().is_empty());
    assert_eq!(service.server.lock().lists(None).unwrap(), HashSet::from([second.clone()]));
    assert_eq!(results("a").unwrap().list, None);
    assert!(matches!(deliver(&oak, &made, "").unwrap(), Reply::Done));
    assert!(matches!(deliver(&oak, &second, "").unwrap(), Reply::Done), "a late worker changes nothing");
    assert_eq!(results("a").unwrap().list, None);
    assert!(service.server.lock().store().get("a").unwrap().is_some(), "the record stays");
    // A list that cannot be read could name anything, so nothing is deleted.
    let orphan = store(&service, &[("z", "orphan")]);
    let live = service.server.lock().store().get("b").unwrap().unwrap();
    service.server.lock().store.put(&Job { spec: "?".into(), ..live.clone() }).unwrap();
    assert!(service.sweep_now(None).is_err() && is_there(&orphan));
    service.server.lock().store.put(&live).unwrap();
    fs::remove_dir_all(dir.path().join("files").join(second.hash.split_at(2).0)).unwrap();
    assert!(service.sweep_now(None).is_err() && is_there(&orphan));
}

#[test]
fn a_successor_can_reclaim_files_without_the_original_inputs() -> Result<()> {
    let mut job = {
        let dir = tempfile::tempdir()?;
        let old = service(dir.path());
        let worker = member(&old, "previous", Role::Machine);
        let input = store(&old, &[("source", "old bytes")]);
        old.submit(None, false, old.key.id.clone(), "build".into(), spec(Some(input)))?;
        work(&old, &worker, sync(1)).0.remove(0)
    };

    // The worker delivers to the successor. Only the original server had the inputs.
    let dir = tempfile::tempdir()?;
    let s = service(dir.path());
    let worker = member(&s, "oak", Role::Machine);
    job.end = Some(End::failed(Cause::Other, "build failed"));
    work(&s, &worker, Sync { former: vec!["previous".into()], news: vec![job], ..sync(0) });
    let output = store(&s, &[("report", "compiler errors")]);
    s.deliver(&worker, "build".into(), output.clone(), Report::default())?;
    let orphan = store(&s, &[("unclaimed", "interrupted upload")]);
    drop(s);

    let s = service(dir.path());
    s.sweep_now(None)?;
    assert_eq!(s.files.have(&orphan)?, 0);
    assert!(s.files.complete(&output)?.is_some());
    assert!(matches!(s.clean("build".into(), false, false, false)?, Reply::Cleaned { server: true, .. }));
    wait_for_deletion(&s, &output);
    Ok(())
}

/// Two of the files, as if they were an image.
fn image(tree: &crate::cluster::files::Tree) -> Result<crate::cluster::images::Image> {
    let blob = |name: &str, kind: &str| {
        let (_, content, _) = tree.files().find(|(path, _, _)| *path == name).unwrap();
        let kind = format!("application/vnd.oci.image.{kind}");
        format!(r#"{{"mediaType":"{kind}","size":{},"digest":"sha256:{}"}}"#, content.size, content.hash)
    };
    Ok(serde_json::from_str(&format!(
        r#"{{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{},"layers":[{}]}}"#,
        blob("config", "config.v1+json"),
        blob("layer", "layer.v1.tar")
    ))?)
}

#[test]
fn cleanup_forgets_only_old_images_that_nobody_needs() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let s = service(dir.path());
    let agent = |id: &str| Member { id: id.into(), role: Role::Agent, name: "agent".into() };
    let (game, tool) = (agent("game"), agent("tool"));
    let admin = member(&s, "admin", Role::Admin);
    let build = |s: &Arc<Service>, who: &Member, name: &str, text: &str| -> Result<String> {
        let list = store(s, &[("config", &format!("config {text}")), ("layer", text)]);
        let image = image(&s.files.tree(&list)?)?;
        s.remember(&who.id, image.contents()?.iter())?;
        s.clone().answer(who, Request::Publish { name: name.into(), image: image.clone() }, &[])?;
        assert_eq!(s.server.lock().image_bytes(Some(image.id()))?, Some((7 + 2 * text.len()) as u64));
        Ok(image.id().to_owned())
    };
    let sql = |s: &Arc<Service>, text: &str| s.server.lock().store.0.execute_batch(text).unwrap();
    let clean = |s: &Arc<Service>, who: &Member, dry_run| match s
        .clone()
        .answer(who, Request::CleanImages { age: 1000, dry_run }, &[])
        .unwrap()
        .0
    {
        Reply::Ids(ids) => ids,
        reply => panic!("{reply:?}"),
    };
    let run = |s: &Arc<Service>, job: &str, image: &str| {
        let spec = serde_json::to_string(&Spec { image: Some(image.into()), ..Default::default() })?;
        let request = Request::Submit { preview: false, server: s.key.id.clone(), job: job.into(), spec };
        s.clone().answer(&game, request, &[])
    };

    // The name moves on to the second image, and another project has the first one too.
    let first = build(&s, &game, "app", "first")?;
    let second = build(&s, &game, "app", "second")?;
    assert_eq!(build(&s, &tool, "other", "first")?, first);
    // The sandbox socket determines the project even if the client requests another one.
    let names = |who: &Member, project: &str| {
        let request = Request::Images { project: project.into() };
        let Reply::Images(list) = s.clone().answer(who, request, &[]).unwrap().0 else { panic!() };
        list.images
    };
    assert_eq!(names(&game, "tool"), [("app".into(), second.clone())].into());
    assert_eq!(names(&tool, "game"), [("other".into(), first.clone())].into());
    assert_eq!(names(&admin, "game"), names(&game, ""));
    assert!(clean(&s, &admin, false).is_empty(), "both are new");
    let age = "UPDATE images SET published=published-2000; UPDATE finished SET at=at-2000;";
    sql(&s, age);
    assert!(clean(&s, &admin, false).is_empty(), "both have a name");
    build(&s, &tool, "other", "third")?;
    sql(&s, age);

    // A job by ID protects its image until it has been over for that long.
    run(&s, "job", &first)?;
    assert!(clean(&s, &admin, false).is_empty());
    s.server.lock().cancel("job")?;
    assert!(clean(&s, &admin, false).is_empty(), "used a moment ago");
    sql(&s, age);
    // One project gives up its claim. The other one can still use the image.
    assert_eq!(clean(&s, &game, true), [first.as_str()]);
    assert_eq!(clean(&s, &game, false), [first.as_str()]);
    assert!(run(&s, "late", &first).unwrap_err().to_string().contains("unknown image"));
    assert!(s.server.lock().image(&first)?.is_some());
    // The default needs no name.
    assert!(s.server.lock().clean_images(1000, None, &first, false)?.is_empty());

    // Cleanup waits for a submission that has already checked its image.
    let using = s.using.read();
    thread::scope(|scope| {
        let (sent, done) = std::sync::mpsc::channel();
        let (service, admin, clean) = (&s, &admin, &clean);
        scope.spawn(move || sent.send(clean(service, admin, false)));
        assert!(done.recv_timeout(Duration::from_millis(100)).is_err());
        drop(using);
        assert_eq!(done.recv().unwrap(), [first.as_str()]);
    });
    assert!(s.server.lock().image(&first)?.is_none());
    s.sweep_now(None)?;
    let there =
        |text: &str| -> Result<bool> { Ok(s.files.have(&crate::cluster::files::content(text.as_bytes()))? > 0) };
    assert!(!there("first")? && !there("config first")? && there("second")? && there("third")?);
    assert_eq!(s.server.lock().image_id("game", "app", "")?, second);
    Ok(())
}

#[test]
fn startup_reclaims_interrupted_uploads_but_keeps_published_images() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let s = service(dir.path());
    let list = store(&s, &[("config", "cfg"), ("layer", "layer"), ("unique", "unshared")]);
    let tree = s.files.tree(&list)?;
    let image = image(&tree)?;
    let agent = Member { id: "project".into(), role: Role::Agent, name: "agent".into() };
    let contents = image.contents()?;
    s.remember(&agent.id, contents.iter())?;
    let publish = || s.clone().answer(&agent, Request::Publish { name: "tools".into(), image: image.clone() }, &[]);
    for content in &contents {
        deny_directory_sync(dir.path(), content, || {
            assert!(publish().is_err());
            assert!(s.server.lock().image(image.id())?.is_none());
            Ok(())
        })?;
    }
    assert!(matches!(publish()?.0, Reply::ImageId(_)));

    // Only the former manifest disappeared before the server crashed.
    let (first, rest) = list.hash.split_at(2);
    fs::remove_file(dir.path().join("files").join(first).join(rest))?;
    let partial = Content { hash: "0".repeat(64), size: 100 };
    s.files.put(&[Part { content: partial.clone(), from: 0, length: 4 }], b"part")?;
    assert_eq!(s.files.have(&partial)?, 4);
    s.clone().recover_files()?;
    let _using = s.using.read();
    assert_eq!(s.files.have(&partial)?, 0);
    for (name, file, _) in tree.files() {
        assert_eq!(s.files.have(file)?, if name == "unique" { 0 } else { file.size });
    }
    Ok(())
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
    let unreadable = service.output("a", Stream::Stderr).unwrap();
    std::os::unix::fs::symlink(&unreadable, &unreadable).unwrap();
    assert!(service.read("a", Stream::Stderr, 0).is_err());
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

#[test]
fn first_completion_uses_one_snapshot_then_breaks_ties_by_id() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let service = service(dir.path());
    let oak = member(&service, "oak", Role::Machine);
    for id in ["z", "a"] {
        submit(&service, id);
    }
    let first = || -> Result<Option<String>> {
        let req = Request::First(vec!["z".into(), "a".into()]);
        let Reply::First(id) = service.clone().answer(&oak, req, &[])?.0 else { panic!() };
        Ok(id)
    };
    assert_eq!(first()?, None);
    service.server.lock().cancel("z")?;
    assert_eq!(first()?.as_deref(), Some("z"));
    service.server.lock().cancel("a")?;
    service.server.lock().store().0.execute("UPDATE finished SET at=1", [])?;
    assert_eq!(first()?.as_deref(), Some("a"));
    service.server.lock().store().0.execute("UPDATE finished SET at=2 WHERE job='a'", [])?;
    assert_eq!(first()?.as_deref(), Some("z"));
    Ok(())
}

#[test]
fn a_partial_recovery_reserves_the_workspace_before_the_full_job_arrives() -> Result<()> {
    let root = tempfile::tempdir()?;
    let first = service(root.path());
    let oak = member(&first, "oak", Role::Machine);
    let elm = member(&first, "elm", Role::Machine);
    let spec = Spec {
        project: "alpha".into(),
        incremental: Some(crate::cluster::workspace::Workspace { name: "game".into(), worktree: "tree".into() }),
        input: Some(Content { hash: "a".repeat(64), size: 1 }),
        ..Default::default()
    };
    let id = first.server.lock().id().to_owned();
    first.server.lock().submit(&id, "next", &serde_json::to_string(&spec)?)?;
    let mut recovered = Job {
        project: String::new(),
        producers: vec![],
        id: "old".into(),
        worker: Some(digest(b"previous")),
        server: "former".into(),
        spec: String::new(),
        devices: vec![],
        canceled: false,
        end: None,
    };
    let report = |news| Sync {
        former: vec!["previous".into()],
        open: vec!["old".into()],
        workspaces: vec![("old".into(), spec.workspace().unwrap().unwrap())],
        news,
        ..sync(1)
    };
    work(&first, &oak, report(vec![]));
    assert!(work(&first, &elm, sync(2)).0.is_empty());
    drop(first);
    let again = service(root.path());
    assert!(work(&again, &elm, sync(2)).0.is_empty());
    // The same journal can return with a different membership before the
    // description arrives. The first membership no longer holds the key.
    again.server.lock().remove("oak")?;
    let oak = member(&again, "pine", Role::Machine);
    work(&again, &oak, report(vec![]));
    assert!(work(&again, &elm, sync(2)).0.is_empty());
    work(&again, &oak, report(vec![recovered.clone()]));
    assert!(work(&again, &elm, sync(2)).0.is_empty());
    recovered.end = Some(End::failed(Cause::Other, "failed"));
    work(&again, &oak, Sync { former: vec!["previous".into()], news: vec![recovered.clone()], ..sync(0) });
    let list = store(&again, &[("app", "data")]);
    assert!(again.deliver(&oak, "old".into(), list.clone(), Report::default()).is_err());
    recovered.spec = serde_json::to_string(&spec)?;
    work(&again, &oak, Sync { former: vec!["previous".into()], news: vec![recovered], ..sync(0) });
    again.deliver(&oak, "old".into(), list.clone(), Report::default())?;
    assert_eq!(again.access(Some("alpha"), &[list])?, [true]);
    assert_eq!(ids(&work(&again, &elm, sync(2)).0), ["next"]);
    Ok(())
}

#[test]
fn cleanup_of_an_interrupted_delivery_requires_the_original_owner_to_be_absent() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let s = service(dir.path());
    let mut oak = member(&s, "oak", Role::Machine);
    submit(&s, "lost");
    let mut job = work(&s, &oak, sync(1)).0.remove(0);
    job.end = Some(End::failed(Cause::Other, "failed"));
    work(&s, &oak, Sync { news: vec![job], ..sync(1) });
    s.save(&oak, "lost", Stream::Stdout, 0, b"prefix")?;
    let clean = |preview| s.clean("lost".into(), preview, false, false);
    let admin = member(&s, "operator", Role::Admin);
    let first = || -> Result<Option<String>> {
        let req = Request::First(vec!["lost".into()]);
        let Reply::First(id) = s.clone().answer(&admin, req, &[])?.0 else { panic!() };
        Ok(id)
    };
    assert_eq!(first()?, None);
    assert!(clean(false).is_err());
    s.server.lock().remove("oak")?;
    assert_eq!(first()?.as_deref(), Some("lost"));
    assert!(matches!(clean(true)?, Reply::Cleaned { server: true, logs: false, .. }));
    // A proven former credential can resume delivering even before the next report.
    let pine = member(&s, "pine", Role::Machine);
    s.server.lock().was(&pine, &oak.id)?;
    assert_eq!(first()?, None);
    assert!(clean(false).is_err());
    s.server.lock().remove("pine")?;
    assert!(matches!(clean(false)?, Reply::Cleaned { server: true, logs: false, .. }));
    let tombstone = s.server.lock().results("lost")?.unwrap();
    assert!(tombstone.list.is_none() && tombstone.report.delivery == Delivery::Incomplete);
    assert_eq!(tombstone.report.missing_logs, [Stream::Stdout, Stream::Stderr]);
    assert!(!tombstone.report.problem.is_empty());
    oak = member(&s, "oak", Role::Machine);
    assert_eq!(first()?.as_deref(), Some("lost"));
    assert_eq!(s.save(&oak, "lost", Stream::Stdout, 6, b"late")?, LONGEST_OUTPUT as u64);
    assert_eq!(s.read("lost", Stream::Stdout, 0)?, b"prefix");
    let list = store(&s, &[("file", "late")]);
    assert!(matches!(s.deliver(&oak, "lost".into(), list, Report::default())?, Reply::Done));
    assert_eq!(s.server.lock().results("lost")?, Some(tombstone));
    Ok(())
}
