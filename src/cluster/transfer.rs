//! How a worker gets the files of its jobs and sends the results, while other
//! jobs run. Nothing here decides whether a job starts.
use std::{
    fs::{self, File},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, anyhow, bail, ensure};
use parking_lot::Mutex;

use super::{
    Delivery, Job, Membership, Report,
    container::{Containers, Prepared, Spec, Stream},
    files::{Content, Entry, Files, Tree, Upload, download, remove_all, results},
    metrics::{JobStats, Rate, elapsed_ms},
    serve::{Away, Moving, Reply, Request, call, have},
    step,
};

/// Another job left no such file. Trying again would not help.
#[derive(Debug)]
pub(super) struct NoDependency;

impl std::fmt::Display for NoDependency {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("cannot supply dependency output")
    }
}

/// Get all files of a job and put them into its folder.
pub fn stage(
    containers: &Containers,
    files: &Files,
    server: &mut Membership,
    job: &Job,
    canceled: &AtomicBool,
    progress: &super::metrics::Progress,
) -> Result<Prepared> {
    let spec: Spec = serde_json::from_str(&job.spec).context("invalid job specification")?;
    if let Some(id) = &spec.image {
        loop {
            match super::images::prepare(id, server, files, &containers.images(), canceled, progress) {
                Err(error) if error.is::<Away>() && !canceled.load(Ordering::Relaxed) => {
                    thread::sleep(Duration::from_secs(1))
                }
                result => {
                    result?;
                    break;
                }
            }
        }
    }
    if spec.input.is_none() && spec.after.iter().all(|d| d.target().is_none()) {
        return containers.prepare(job, None);
    }
    let mut tries = 0;
    loop {
        ensure!(!canceled.load(Ordering::Relaxed), "canceled");
        let result = fetch(files, server, &job.id, &spec, canceled, progress).and_then(|tree| {
            let prior = if spec.incremental.is_some() {
                let Reply::Previous(id) = call(server, &Request::Previous { job: job.id.clone() }, &[])?.0 else {
                    bail!("unexpected server response to previous build lookup")
                };
                id
            } else {
                super::workspace::Previous::Fresh(super::workspace::Reuse::NoMatchingBuild)
            };
            Ok((tree, prior))
        });
        let error = match result {
            Ok((tree, prior)) => match containers.prepare_build(job, Some((files, &tree)), prior) {
                Ok(prepared) => return Ok(prepared),
                Err(error) => error,
            },
            Err(error) if error.is::<NoDependency>() => return Err(error),
            // The job stays with this worker, so wait for the server.
            Err(error) if error.is::<Away>() => {
                thread::sleep(Duration::from_secs(1));
                continue;
            }
            Err(error) => error,
        };
        // A damaged copy is deleted now, and comes again.
        tries += 1;
        if tries == 3 {
            return Err(error.context("cannot prepare job files after three attempts"));
        }
    }
}

pub(super) fn receive(
    files: &Files,
    server: &mut Membership,
    wanted: Vec<(Content, u64)>,
    canceled: &AtomicBool,
    progress: &super::metrics::Progress,
    image: bool,
) -> Result<()> {
    progress.lock().begin(image, &wanted);
    download(
        wanted,
        |parts| {
            ensure!(!canceled.load(Ordering::Relaxed), "canceled");
            Ok(call(server, &Request::Get(parts), &[])?.1)
        },
        |part, bytes| {
            files.put(std::slice::from_ref(part), bytes)?;
            progress.lock().received(bytes.len() as u64);
            Ok(())
        },
    )
}

fn fetch(
    files: &Files,
    server: &mut Membership,
    id: &str,
    spec: &Spec,
    canceled: &AtomicBool,
    progress: &super::metrics::Progress,
) -> Result<Tree> {
    let needs: Vec<_> = spec.after.iter().filter(|d| d.target().is_some()).collect();
    let sources = if needs.is_empty() {
        vec![]
    } else {
        let Reply::Sources(lists) = call(server, &Request::Sources { job: id.into() }, &[])?.0 else {
            bail!("unexpected server response to dependency lookup")
        };
        ensure!(lists.len() == needs.len(), "server returned the wrong number of dependency manifests");
        lists
    };
    let mut get = |wanted| receive(files, server, wanted, canceled, progress, false);
    get(files.missing(spec.input.iter().chain(sources.iter().map(|(_, list)| list)))?)?;
    let mut tree = spec.input.as_ref().map(|c| files.tree(c)).transpose()?.unwrap_or_default();
    for (dep, (producer, source)) in needs.iter().zip(sources) {
        dep.select(&producer, &files.tree(&source)?, &mut tree).context(NoDependency)?;
    }
    tree.check()?;
    let contents = tree.contents();
    let unique_bytes = contents.iter().map(|c| c.size).sum();
    let input_bytes = tree.bytes();
    let result = get(files.missing(contents)?);
    {
        // Count just the file download, not the manifest request above.
        // An interrupted fetch may have filled part of the cache itself.
        let mut progress = progress.lock();
        progress.preparation.input_bytes = input_bytes;
        progress.preparation.unique_bytes = unique_bytes;
        progress.preparation.downloaded = progress.preparation.downloaded.saturating_add(progress.live.received);
    }
    result?;
    Ok(tree)
}

/// Sends results in the background, those that are done first come first.
pub struct Sender {
    shared: Arc<Mutex<Shared>>,
}

pub(super) struct Finished {
    pub id: String,
    /// Unknown if the worker restarted during delivery.
    pub delivery_start: Option<Instant>,
    /// Only a successful job promises both log files and all required results.
    pub required: Option<Vec<String>>,
}

#[derive(Default)]
struct Shared {
    waiting: Vec<Finished>,
    moving: Vec<(Moving, Rate)>,
    trouble: Option<String>,
}

/// The results of one job.
struct Parcel {
    job: String,
    list: Content,
    report: Report,
    upload: Upload,
    delivery_start: Option<Instant>,
    rate: Rate,
    /// Whether the server has said what it already has.
    compared: bool,
    paused: bool,
}

impl Sender {
    pub fn start(containers: Containers, server: Membership, cache: Option<Arc<Files>>) -> Self {
        let shared = Arc::<Mutex<Shared>>::default();
        let own = shared.clone();
        thread::spawn(move || deliver(&containers, server, &own, cache.as_deref()));
        Self { shared }
    }

    /// Send the results of a job, and then delete its folder. Nothing of the
    /// job may be running, and its end must be in the journal.
    pub(super) fn push(&self, job: Finished) {
        self.shared.lock().waiting.push(job);
    }

    /// All results that the server does not have yet.
    pub fn moving(&self) -> Vec<Moving> {
        let shared = self.shared.lock();
        let waiting = shared.waiting.iter().map(|job| Moving::unknown(&job.id));
        let now = Instant::now();
        let sending = shared.moving.iter().cloned().map(|(mut moving, rate)| {
            if !moving.paused && moving.sent < moving.bytes {
                moving.bytes_per_sec = rate.per_second(now);
            }
            moving
        });
        sending.chain(waiting).collect()
    }

    pub fn trouble(&self) -> Result<()> {
        self.shared.lock().trouble.as_ref().map_or(Ok(()), |trouble| Err(anyhow!("{trouble}")))
    }
}

/// Runs until the process ends, which can happen at any moment. The folder of
/// a job is there until the server has everything.
fn deliver(containers: &Containers, mut server: Membership, shared: &Mutex<Shared>, cache: Option<&Files>) {
    let mut parcels: Vec<Parcel> = Vec::new();
    loop {
        let mut later = Vec::new();
        let new = {
            let mut shared = shared.lock();
            let new = std::mem::take(&mut shared.waiting);
            shared.moving.extend(new.iter().map(|job| (Moving::unknown(&job.id), Rate::default())));
            new
        };
        for job in new {
            match pack(&containers.job(&job.id), job.required.as_deref()) {
                Ok(Some(parcel)) => parcels.push(Parcel { job: job.id, delivery_start: job.delivery_start, ..parcel }),
                Ok(None) => {}
                Err(error) => {
                    shared.lock().trouble = Some(format!("cannot read the results of job {}: {error:#}", job.id));
                    later.push(job);
                }
            }
        }
        let moving = |parcel: &Parcel| {
            (
                Moving {
                    job: parcel.job.clone(),
                    bytes: parcel.upload.bytes,
                    sent: parcel.upload.bytes - parcel.upload.missing(),
                    paused: parcel.paused,
                    bytes_per_sec: None,
                },
                parcel.rate,
            )
        };
        // A packing error delays delivery. Keep the job visible to every worker report.
        let retrying = !later.is_empty();
        {
            let mut state = shared.lock();
            state.moving = parcels.iter().map(moving).collect();
            state.waiting.append(&mut later);
        }
        // The one with the least to send. A huge result must not hold up small ones.
        let next = parcels.iter().enumerate().min_by_key(|(_, parcel)| parcel.upload.missing()).map(|(place, _)| place);
        let Some((place, parcel)) = next.and_then(|place| Some((place, parcels.get_mut(place)?))) else {
            thread::sleep(Duration::from_millis(if retrying { 2000 } else { 100 }));
            continue;
        };
        let was_paused = parcel.paused;
        match parcel.advance(&mut server) {
            Ok(false) if parcel.paused => {
                // All have to wait. Small ones may fit when some space gets free.
                parcels.iter_mut().for_each(|parcel| parcel.paused = true);
                shared.lock().moving = parcels.iter().map(moving).collect();
                thread::sleep(Duration::from_secs(3));
            }
            Ok(done) => {
                if was_paused {
                    for parcel in &mut parcels {
                        parcel.paused = false;
                        parcel.rate.start();
                    }
                }
                shared.lock().trouble = None;
                if done {
                    step("confirmed");
                    let parcel = parcels.swap_remove(place);
                    let job = &parcel.job;
                    if let Err(error) = retire(containers, &parcel, cache) {
                        eprintln!(
                            "podly worker: cannot remove job {job}: {error:#}. Cleanup resumes at the next worker start."
                        );
                    }
                }
            }
            Err(error) => {
                parcel.compared = false;
                parcel.rate = Rate::default();
                shared.lock().trouble = Some(format!("cannot send the results of job {}: {error:#}", parcel.job));
                thread::sleep(Duration::from_secs(2));
            }
        }
    }
}

/// A restart redelivers any finished job whose folder still bears its ID.
/// Commit the rename before deleting even one file. No job ID contains a dot.
fn retire(containers: &Containers, parcel: &Parcel, cache: Option<&Files>) -> Result<()> {
    let job = &parcel.job;
    let retired = containers.folder.join(format!(".retired-{job}"));
    fs::rename(containers.job(job), &retired)?;
    File::open(&containers.folder)?.sync_all()?;
    step("retired");
    if let Some(cache) = cache {
        parcel.upload.retain(cache, &containers.job(job), &retired);
    }
    remove_all(&retired)
}

/// Skipped entries only get a note. Without something that the job promised,
/// the delivery is incomplete, whatever the exit code was.
fn pack(folder: &Path, required: Option<&[String]>) -> Result<Option<Parcel>> {
    if !folder.try_exists()? {
        return Ok(None);
    }
    let found = results(&folder.join("files/output"))?;
    let real = found.is_some();
    let (mut capture, skipped) = found.unwrap_or_default();
    let list = capture.save(&folder.join("list"))?;
    let (mut missing_logs, mut lacks) = (Vec::new(), Vec::new());
    if !real {
        lacks.push("output/ is not a directory".to_owned());
    }
    if let Some(required) = required {
        for stream in [Stream::Stdout, Stream::Stderr] {
            if !folder.join(stream.file()).try_exists()? {
                missing_logs.push(stream);
                lacks.push(format!("missing {}", stream.file()));
            }
        }
        let there = |name: &String| matches!(capture.tree.0.get(name), Some(Entry::File { .. }));
        if let Some(name) = required.iter().find(|name| !there(name)) {
            lacks.push(format!("missing required file output/{name}"));
        }
    }
    let delivery = if lacks.is_empty() { Delivery::Complete } else { Delivery::Incomplete };
    let mut notes = Vec::new();
    if !lacks.is_empty() {
        notes.push(format!("incomplete delivery: {}", lacks.join(", ")));
    }
    match skipped.as_slice() {
        [] => {}
        [one] => notes.push(format!("not sent: {one}")),
        [one, more @ ..] => notes.push(format!("not sent: {one}, and {} more", more.len())),
    }
    let report = Report { delivery, missing_logs, problem: notes.join(". ").into(), stats: JobStats::read(folder) };
    let upload = Upload::new(capture);
    Ok(Some(Parcel {
        job: String::new(),
        list,
        report,
        upload,
        delivery_start: None,
        rate: Rate::default(),
        compared: false,
        paused: false,
    }))
}

impl Parcel {
    /// Send a bit more. Returns whether the server has everything and says so.
    fn advance(&mut self, server: &mut Membership) -> Result<bool> {
        // Ask before sending bytes. A previous delivery can have succeeded
        // and the operator can already have cleaned the files.
        if !self.compared || self.upload.is_done() {
            self.report.stats.delivery_ms = self.delivery_start.map(elapsed_ms);
            let (list, report) = (self.list.clone(), self.report.clone());
            let request = Request::Deliver { job: self.job.clone(), list, report };
            match call(server, &request, &[])?.0 {
                Reply::Done => return Ok(true),
                Reply::Missing => {
                    self.upload.compare(|files| have(server, files))?;
                    self.compared = true;
                    self.rate.start();
                    if self.upload.is_done() {
                        return Ok(false);
                    }
                }
                _ => bail!("unexpected server response to result delivery"),
            }
        }
        self.paused = false;
        let paused = &mut self.paused;
        let sent = self.upload.step(|parts, bytes| match call(server, &Request::Put(parts), bytes)?.0 {
            Reply::Have(sizes) => {
                self.rate.add(bytes.len() as u64);
                Ok(sizes)
            }
            Reply::Full => {
                *paused = true;
                bail!("server disk is almost full")
            }
            _ => bail!("unexpected server response to file upload"),
        });
        if self.paused { Ok(false) } else { sent.map(|()| false) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packing_checks_the_files_and_streams_promised_by_success() -> Result<()> {
        let job = tempfile::tempdir()?;
        let folder = job.path();
        fs::create_dir_all(folder.join("files/output"))?;
        let report = |required: Option<&[String]>| pack(folder, required).unwrap().unwrap().report;
        assert_eq!(report(None), Report::default(), "a job may have failed before launch");
        let lacks = |required: &[String], logs: &[Stream]| {
            let report = report(Some(required));
            assert_eq!((report.delivery, report.missing_logs.as_slice()), (Delivery::Incomplete, logs));
            report.problem.to_string()
        };
        lacks(&[], &[Stream::Stdout, Stream::Stderr]);
        fs::write(folder.join("stdout"), "")?;
        lacks(&[], &[Stream::Stderr]);
        fs::write(folder.join("stderr"), "")?;
        assert_eq!(report(Some(&[])), Report::default(), "empty streams are complete");
        let required = ["stdout".to_owned()];
        assert!(lacks(&required, &[]).contains("output/stdout"), "a result with this name is not a log");
        fs::write(folder.join("files/output/stdout"), "")?;
        assert_eq!(report(Some(&required)), Report::default());
        std::os::unix::fs::symlink("/", folder.join("files/output/link"))?;
        let skipped = report(Some(&required));
        assert!(skipped.delivery == Delivery::Complete && !skipped.problem.is_empty());
        fs::remove_dir_all(folder.join("files/output"))?;
        fs::write(folder.join("files/output"), "")?;
        assert!(lacks(&[], &[]).contains("not a directory"));
        Ok(())
    }

    #[test]
    fn a_worker_waits_for_the_files_of_a_job_until_somebody_cancels_it() {
        let dir = tempfile::tempdir().unwrap();
        let containers = Containers {
            enforced: false,
            oci_runtime: None,
            volume: None,
            folder: dir.path().into(),
            image: String::new(),
            podly: "podly".into(),
        };
        let files = Files::open(&dir.path().join("files"), false).unwrap();
        let input = Some(Content { hash: "0".repeat(64), size: 1 });
        let spec = serde_json::to_string(&Spec { timeout: Some(1), input, ..Default::default() }).unwrap();
        let job = Job {
            project: String::new(),
            producers: vec![],
            devices: vec![],
            id: "job".into(),
            server: String::new(),
            spec,
            canceled: false,
            worker: None,
            end: None,
        };
        let canceled = AtomicBool::new(false);
        // Nobody listens there.
        let nowhere = || Membership { token: String::new(), server: String::new(), addresses: "127.0.0.1:1".into() };
        thread::scope(|scope| {
            let stage = scope
                .spawn(|| stage(&containers, &files, &mut nowhere(), &job, &canceled, &Default::default()).map(|_| ()));
            thread::sleep(Duration::from_millis(300));
            assert!(!stage.is_finished(), "the server may come back");
            canceled.store(true, Ordering::Relaxed);
            assert_eq!(stage.join().unwrap().unwrap_err().to_string(), "canceled");
        });
        assert!(!containers.job("job").exists());
    }
}
