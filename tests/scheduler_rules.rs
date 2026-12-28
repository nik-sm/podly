//! Visit every state that the real scheduling rules can reach in a small setup:
//! three executions that want one name, two jobs (one submitted twice), two GPUs.
//! Every order of every request is tried, also from workers that are long gone.
use std::{
    collections::{HashSet, VecDeque},
    fmt::Write,
};

use podly::scheduler::*;

fn worker(execution: &str, after: Option<&str>) -> Registration {
    Registration {
        name: "oak".into(),
        execution: execution.into(),
        binding: format!("host-{execution}"),
        after: after.map(Into::into),
        cpus: 2,
        ram_gb: 2,
        scratch_gb: None,
        devices: [2, 5].into(),
        tags: Default::default(),
        data: false,
        nested: false,
    }
}

fn job(task: &str, submission: &str, gpus: u32) -> Submission {
    Submission {
        id: TaskId { task: task.into(), submission: submission.into() },
        bundle: submission.into(),
        pin: None,
        tags: Default::default(),
        data: false,
        nested: false,
        exclusive: false,
        cpus: 1,
        ram_gb: 1,
        disk_gb: 0,
        gpus,
        after: Default::default(),
        replaces: None,
        from: None,
    }
}

fn requests() -> Vec<Request> {
    let jobs = [job("one", "a", 1), job("one", "b", 1), job("two", "c", 2)];
    let mut all = vec![
        Request::Register(worker("e1", None)),
        Request::Register(worker("e2", Some("e1"))),
        Request::Register(worker("e3", None)),
    ];
    for j in &jobs {
        all.extend([Request::Submit(j.clone()), Request::Cancel(j.id.clone())]);
    }
    for e in ["e1", "e2", "e3"] {
        all.push(Request::Stop(e.into()));
        for host in ["e1", e] {
            all.push(Request::Retire(Retirement { execution: e.into(), binding: format!("host-{host}") }));
        }
        for (j, nonce) in jobs.iter().flat_map(|j| [(j, "1"), (j, "2")]) {
            let claim = Claim { id: j.id.clone(), execution: e.into(), nonce: nonce.into() };
            all.extend([Request::Claim(claim.clone()), Request::Authorize(claim.clone())]);
            for (status, started) in [(Status::Succeeded, true), (Status::Failed, false), (Status::Failed, true)] {
                let selection = "files".into();
                let claim = claim.clone();
                all.push(Request::Publish(Publication {
                    claim,
                    status,
                    started,
                    selection,
                    delivery_complete: started,
                }));
            }
        }
    }
    all
}

/// The state without its revision numbers, which only count steps.
fn key(state: &State) -> String {
    let mut text = format!("{:?}", state.last("oak").map(|w| &w.registration.execution));
    for (id, w) in state.workers() {
        write!(text, "{id}{}{} ", w.stopped, w.retired).unwrap();
    }
    for t in state.tasks().values() {
        let Task { submission, claim, devices, canceled, authorized, result, heir, .. } = t;
        write!(text, "{:?}{claim:?}{devices:?}{canceled}{authorized}{result:?}{heir:?} ", submission.id).unwrap();
    }
    text
}

fn check_step(old: &State, request: &Request, new: &State) {
    assert!(new.workers().values().filter(|w| !w.retired).count() <= 1, "two workers own one name");
    for (id, before) in old.tasks() {
        let after = &new.tasks()[id];
        assert_eq!(before.submission, after.submission, "a job was replaced");
        assert!(before.claim.is_none() || before.claim == after.claim, "a job was claimed twice");
        assert!(before.result.is_none() || before.result == after.result, "a result changed");
        assert!(after.authorized >= before.authorized && after.canceled >= before.canceled);
        if after.authorized && !before.authorized {
            let owner = &old.workers()[&before.claim.as_ref().unwrap().execution];
            let open = !before.canceled && before.result.is_none() && !owner.stopped && !owner.retired;
            assert!(open, "start permitted too late: {request:?}");
        }
    }
    let mut used = HashSet::new();
    for task in new.tasks().values() {
        if let Some(Terminal::Published(p)) = &task.result {
            assert!(!p.started || task.authorized, "a job started without a permit");
        }
        let Some(claim) = &task.claim else { continue };
        assert_eq!(task.devices.len(), task.submission.gpus as usize);
        if task.result.is_none() {
            assert!(!new.workers()[&claim.execution].retired, "a dead worker still holds a job");
            assert!(task.devices.iter().all(|gpu| used.insert(gpu)), "two jobs share a GPU");
        }
    }
}

#[test]
fn every_order_of_requests_is_safe_and_none_takes_effect_twice() {
    let all = requests();
    // With each state, remember which requests led there.
    let mut seen = HashSet::from([(key(&State::default()), 0u128)]);
    let mut todo = VecDeque::from([(State::default(), 0u128)]);
    while let Some((old, done)) = todo.pop_front() {
        for (i, request) in all.iter().enumerate() {
            let verdict = old.evaluate(request).unwrap();
            // A client that lost the reply can simply ask again.
            assert!(done >> i & 1 == 0 || verdict == Verdict::Recorded, "{request:?} could happen twice");
            if !matches!(verdict, Verdict::Ready(_)) {
                continue;
            }
            let mut new = old.clone();
            let _ = new.apply(request).unwrap();
            check_step(&old, request, &new);
            let done = done | 1 << i;
            if seen.insert((key(&new), done)) {
                todo.push_back((new, done));
            }
        }
    }
    assert!(all.len() <= 128 && seen.len() > 90_000, "only {} states", seen.len());
}

/// One worker and two jobs, where `b` runs after `a`, and everything that
/// somebody could submit to take over from them.
fn dependent_jobs() -> Vec<Submission> {
    let attempt = |task: &str, after: &[&str], replaces: Option<&str>| Submission {
        after: after.iter().map(|id| ((*id).into(), true)).collect(),
        replaces: replaces.map(|old| TaskId { task: old.into(), submission: old.into() }),
        ..job(task, task, 0)
    };
    vec![
        attempt("a", &[], None),
        attempt("b", &["a"], None),
        attempt("a2", &[], Some("a")),
        attempt("a3", &[], Some("a2")),
        attempt("b2", &["a"], Some("b")),
        // These would wait for themselves, directly or through `b`.
        attempt("loop1", &["a"], Some("a")),
        attempt("loop2", &["b"], Some("a")),
    ]
}

/// The properties of verification/scheduler/Depends.tla.
fn check_dependencies(old: &State, new: &State) {
    let id = |t: &Task| t.submission.id.task.clone();
    let started = |t: &Task| t.claim.is_some();
    let mut places = HashSet::new();
    for task in new.tasks().values() {
        let name = id(task);
        let needs: Vec<_> = task.submission.after.keys().map(|need| new.latest(need).unwrap()).collect();
        if started(task) {
            assert!(needs.iter().all(|need| need.succeeded()), "{name} started too early");
        }
        if let Some(heir) = &task.heir {
            assert!(!task.succeeded() && task.result.is_some(), "two attempts at {name} could succeed");
            assert_eq!(new.tasks()[heir].submission.replaces.as_ref().unwrap().task, name);
        }
        let waiting = task.claim.is_none() && task.result.is_none();
        assert!(!waiting || places.insert(task.place), "two jobs have the same place");
        // Nothing waits for itself, at any distance.
        let mut open: Vec<_> = needs.iter().map(|need| id(need)).collect();
        let mut above = HashSet::new();
        while let Some(next) = open.pop() {
            if above.insert(next.clone()) {
                open.extend(new.tasks()[&next].submission.after.keys().map(|need| id(new.latest(need).unwrap())));
            }
        }
        assert!(!above.contains(&name), "{name} waits for itself");
        if waiting {
            let failed = above.iter().any(|up| new.tasks()[up].result.is_some() && !new.tasks()[up].succeeded());
            let expected = |standing| match standing {
                Standing::Blocked(_) => failed,
                Standing::Waiting(_) => !failed && !needs.iter().all(|need| need.succeeded()),
                Standing::Queued => needs.iter().all(|need| need.succeeded()),
            };
            assert!(expected(new.standing(task)), "{name} is not {:?}", new.standing(task));
        }
    }
    for (name, before) in old.tasks() {
        let after = &new.tasks()[name];
        assert_eq!((&before.submission, before.place), (&after.submission, after.place), "{name} was changed");
        assert!(before.result.is_none() || before.result == after.result, "a result changed");
        assert!(before.heir.is_none() || before.heir == after.heir);
        assert!(!old.latest(name).unwrap().succeeded() || new.latest(name).unwrap().succeeded(), "a success was lost");
        if started(before) {
            assert_ne!(after.result, Some(Terminal::Replaced), "a started job was replaced");
        }
        if after.result == Some(Terminal::Replaced) && before.result.is_none() {
            assert_eq!(new.tasks()[after.heir.as_ref().unwrap()].place, before.place, "the place was lost");
        }
    }
}

#[test]
fn jobs_start_only_after_those_they_need_in_every_order_of_requests() {
    // The first worker can die at any time, and a second one replaces it.
    let death = Request::Retire(Retirement { execution: "e1".into(), binding: "host-e1".into() });
    let mut all = vec![death, Request::Register(worker("e2", Some("e1")))];
    for s in dependent_jobs() {
        all.extend([Request::Submit(s.clone()), Request::Cancel(s.id.clone())]);
        for execution in ["e1", "e2"] {
            let claim = Claim { id: s.id.clone(), execution: execution.into(), nonce: "1".into() };
            let publish = |status| {
                let (claim, selection) = (claim.clone(), "files".into());
                Request::Publish(Publication { claim, status, started: true, selection, delivery_complete: true })
            };
            all.extend([Request::Claim(claim.clone()), Request::Authorize(claim.clone())]);
            all.extend([publish(Status::Succeeded), publish(Status::Failed)]);
        }
    }
    let mut start = State::default();
    let _ = start.apply(&Request::Register(worker("e1", None))).unwrap();
    let mut seen = HashSet::from([key(&start)]);
    let mut todo = VecDeque::from([start]);
    let mut endings = HashSet::new();
    while let Some(old) = todo.pop_front() {
        for request in &all {
            if !matches!(old.evaluate(request).unwrap(), Verdict::Ready(_)) {
                continue;
            }
            let mut new = old.clone();
            let _ = new.apply(request).unwrap();
            check_dependencies(&old, &new);
            for task in new.tasks().values().filter(|t| t.succeeded()) {
                endings.insert(task.submission.id.task.clone());
            }
            if seen.insert(key(&new)) {
                todo.push_back(new);
            }
        }
    }
    // Every attempt can succeed, and a loop never gets into the schedule.
    let mut endings: Vec<_> = endings.into_iter().collect();
    endings.sort();
    assert_eq!(endings, ["a", "a2", "a3", "b", "b2"]);
    assert!(seen.len() > 10_000, "only {} states", seen.len());
}

/// verification/scheduler/DependsReplay.tla printed these steps.
#[test]
fn the_rules_reproduce_the_trace_of_the_model() {
    let id = |n: u64| TaskId { task: n.to_string(), submission: n.to_string() };
    let mut state = State::default();
    let _ = state.apply(&Request::Register(worker("e1", None))).unwrap();
    // The model numbers places like the jobs that first had them.
    let mut places = std::collections::HashMap::new();
    let trace = include_str!("scheduler/depends.jsonl");
    // What the script asks a new job to run after. The trace does not repeat it.
    let wants: &[(usize, &[&str])] =
        &[(2, &["1"]), (3, &["2"]), (10, &["1"]), (11, &["3"]), (18, &["1"]), (29, &["1", "7"]), (35, &["4", "3"])];
    for (step, line) in (1..).zip(trace.lines()) {
        let row: Vec<serde_json::Value> = serde_json::from_str(line).unwrap();
        let (kind, job, old, taken) = (row[0].as_str().unwrap(), row[1].as_u64().unwrap(), &row[2], &row[3]);
        let claim = Claim { id: id(job), execution: "e1".into(), nonce: "1".into() };
        let publish = |status| {
            let (claim, selection) = (claim.clone(), "files".into());
            Request::Publish(Publication { claim, status, started: true, selection, delivery_complete: true })
        };
        let request = match kind {
            "submit" | "resubmit" => {
                let after = wants.iter().filter(|(at, _)| *at == step).flat_map(|(_, ids)| *ids);
                Request::Submit(Submission {
                    after: after.map(|id| ((*id).into(), false)).collect(),
                    replaces: old.as_u64().filter(|old| *old > 0).map(id),
                    ..self::job(&job.to_string(), &job.to_string(), 0)
                })
            }
            "cancel" => Request::Cancel(id(job)),
            "start" => Request::Claim(claim.clone()),
            "ok" => publish(Status::Succeeded),
            _ => publish(Status::Failed),
        };
        let verdict = state.apply(&request).unwrap();
        assert_eq!(matches!(verdict, Verdict::Ready(_)), *taken == 1, "step {step}: {verdict:?} for {line}");
        if kind == "start" && *taken == 1 {
            assert!(matches!(state.apply(&Request::Authorize(claim)).unwrap(), Verdict::Ready(_)));
        }
        for (n, cells) in (1..).zip(row[4..].chunks(4)) {
            let Some(task) = state.tasks().get(&n.to_string()) else {
                assert_eq!(cells[0], "new", "step {step}, job {n}");
                continue;
            };
            let standing = || state.standing(task);
            let (phase, fate) = match &task.result {
                Some(Terminal::Published(p)) if p.status == Status::Succeeded => ("ok", "ended"),
                Some(Terminal::CanceledQueued) => ("canceled", "ended"),
                Some(Terminal::Replaced) => ("replaced", "ended"),
                Some(_) => ("failed", "ended"),
                None if task.claim.is_some() => ("running", "wait"),
                None if matches!(standing(), Standing::Blocked(_)) => ("queued", "blocked"),
                None => ("queued", "wait"),
            };
            let heir = task.heir.as_ref().map_or(0, |heir| heir.parse().unwrap());
            let place = *places.entry(task.place).or_insert(n);
            let found = [phase.into(), fate.into(), serde_json::Value::from(heir), serde_json::Value::from(place)];
            assert_eq!(found, cells, "step {step}, job {n}: {line}");
        }
    }
    assert_eq!(trace.lines().count(), 37);
}

/// A long chain and a wide fan, as a script could submit them.
#[test]
fn thousands_of_dependent_jobs_stay_fast() {
    let mut state = State::default();
    let mut submit = |task: String, after: Vec<String>| {
        let after = after.into_iter().map(|id| (id, true)).collect();
        let _ = state.apply(&Request::Submit(Submission { after, ..job(&task, &task, 0) })).unwrap();
    };
    submit("chain0".into(), vec![]);
    (1..2000).for_each(|i| submit(format!("chain{i}"), vec![format!("chain{}", i - 1)]));
    (0..5000).for_each(|i| submit(format!("fan{i}"), vec!["chain0".into()]));
    submit("all".into(), (0..5000).map(|i| format!("fan{i}")).collect());
    let start = std::time::Instant::now();
    assert_eq!(state.downstream("chain0").len(), 1999 + 5001);
    assert_eq!(state.waiting_for("chain0").len(), 5001);
    assert_eq!(state.outputs_in_use().len(), 1999 + 5000);
    let waiting = state.tasks().values().filter(|t| matches!(state.standing(t), Standing::Waiting(_)));
    assert_eq!(waiting.count(), 7000);
    // The dashboard does this every two seconds, also in a debug build.
    assert!(start.elapsed().as_secs() < 20, "{:?}", start.elapsed());
    eprintln!("{:?}", start.elapsed());
}
