//! Stop requests survive a process crash. Only an explicit start can resume offers.
use serde::{Deserialize, Serialize};

use super::*;

#[derive(Copy, Clone, Default, Deserialize, Serialize, PartialEq)]
pub(super) enum Mode {
    #[default]
    Run,
    Drain,
    Cancel,
    Stopped,
}

#[derive(Default, Deserialize, Serialize)]
struct Control {
    mode: Mode,
    /// The operator requested a start with a prior stop still unconfirmed.
    resume: bool,
    /// A stop during preflight revokes this start before the worker can offer capacity.
    #[serde(default)]
    starting: bool,
}

fn read(dir: &Path) -> Result<Control> {
    match fs::read(dir.join("control.json")) {
        Ok(bytes) => Ok(serde_json::from_slice(&bytes)?),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Control::default()),
        Err(error) => Err(error.into()),
    }
}

pub(super) fn mode(dir: &Path) -> Result<Mode> {
    Ok(read(dir)?.mode)
}

/// Whether the last stop is complete and nobody has started the worker since.
pub(crate) fn stopped(dir: &Path) -> Result<bool> {
    Ok(mode(dir)? == Mode::Stopped)
}

// Serialize changes separately from the long-lived supervisor lock. A second
// stop during recovery must revoke an earlier request to resume.
fn update(dir: &Path, change: impl FnOnce(&mut Control) -> Result<()>) -> Result<Mode> {
    let directory = File::open(dir)?;
    directory.lock()?;
    let mut control = read(dir)?;
    change(&mut control)?;
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    serde_json::to_writer(&mut file, &control)?;
    file.as_file().sync_all()?;
    file.persist(dir.join("control.json"))?;
    directory.sync_all()?;
    Ok(control.mode)
}

pub(super) fn confirmed(dir: &Path) -> Result<Mode> {
    update(dir, |state| {
        state.mode = if state.resume { Mode::Run } else { Mode::Stopped };
        state.resume = false;
        Ok(())
    })
}

pub(crate) struct Lock(File);

impl Drop for Lock {
    fn drop(&mut self) {
        // A process that starts at this moment can hold a copy until exec.
        let _ = self.0.unlock();
    }
}

fn lock_file(dir: &Path) -> Result<Lock> {
    crate::cluster::store::local(dir)?;
    Ok(Lock(File::options().create(true).truncate(false).read(true).write(true).open(dir.join("running"))?))
}

/// Cache maintenance must leave stop and start requests alone.
pub(super) fn idle(dir: &Path) -> Result<Lock> {
    let lock = lock_file(dir)?;
    lock.0.try_lock().context("worker is running. Run podly worker stop --drain --wait before clearing its cache")?;
    Ok(lock)
}

/// Keep the lock through the last delivery and closure of the journal.
pub(crate) fn running(dir: &Path, explicit: bool) -> Result<Option<Lock>> {
    let lock = lock_file(dir)?;
    let mode = update(dir, |state| {
        lock.0.try_lock().context(
            "a worker is already running. If the worker is still registered, use podly worker stop --drain --wait first",
        )?;
        state.starting = explicit;
        Ok(())
    })?;
    if !explicit && mode == Mode::Stopped {
        return Ok(None);
    }
    Ok(Some(lock))
}

/// Commit an explicit start only after the worker has validated its settings.
pub(crate) fn activate(dir: &Path) -> Result<bool> {
    let mode = update(dir, |state| {
        if state.starting {
            state.starting = false;
            match state.mode {
                Mode::Run | Mode::Stopped => state.mode = Mode::Run,
                Mode::Cancel | Mode::Drain => state.resume = true,
            }
        }
        Ok(())
    })?;
    Ok(mode != Mode::Stopped)
}

pub(crate) fn stop(dir: &Path, drain: bool, wait: bool) -> Result<()> {
    let lock = lock_file(dir)?;
    let mut active = false;
    let requested = update(dir, |state| {
        active = match lock.0.try_lock() {
            Ok(()) => false,
            Err(TryLockError::WouldBlock) => true,
            Err(TryLockError::Error(error)) => return Err(error.into()),
        };
        if state.mode != Mode::Stopped {
            state.mode = if drain && state.mode != Mode::Cancel { Mode::Drain } else { Mode::Cancel };
        }
        state.resume = false;
        state.starting = false;
        Ok(())
    })?;
    if active {
        if !wait {
            return Ok(());
        }
        eprintln!(
            "Waiting for assigned jobs, result delivery and server confirmation. The worker needs a connection to the server."
        );
        lock.0.lock()?;
    }
    if mode(dir)? == Mode::Stopped {
        return Ok(());
    }
    // The supervisor may have died while stop was waiting. Never create a
    // Worker or issue a launch permit here.
    let path = dir.join("journal.db");
    if path.try_exists()? {
        let mut journal = Journal::open(&path)?;
        let jobs = dir.join("jobs");
        let open = journal.store().open_jobs()?;
        if requested == Mode::Cancel {
            for job in &open {
                let folder = jobs.join(&job.id);
                while Containers::look_in(&folder, &job.id)?.is_none() {
                    Containers::stop_in(&folder, &job.id, &End::failed(Cause::Canceled, "canceled"))?.wait()?;
                    thread::sleep(TICK);
                }
            }
        }
        if !open.is_empty() || (jobs.try_exists()? && fs::read_dir(jobs)?.next().transpose()?.is_some()) {
            bail!(
                "the worker stopped with pending jobs or results. Run `podly worker start` to resume supervision, then repeat `podly worker stop` with the same options"
            );
        }
        if journal.store().0.table_exists(None, "generation")? {
            withdraw(dir, &mut journal, requested).context("cannot confirm the stop with the server. After reconnecting, repeat `podly worker stop` with the same options or run `podly worker start` to resume supervision")?;
        }
    }
    confirmed(dir)?;
    Ok(())
}

pub(super) fn next_generation(journal: &Journal) -> Result<i64> {
    let db = &journal.store().0;
    db.execute("CREATE TABLE IF NOT EXISTS generation (n INTEGER NOT NULL) STRICT", [])?;
    Ok(db.query_row(
        "INSERT INTO generation(rowid,n) VALUES(1,1) ON CONFLICT(rowid) DO UPDATE SET n=n+1 RETURNING n",
        [],
        |r| r.get(0),
    )?)
}

/// An empty journal cannot rule out a grant in transit. Withdraw capacity
/// and report refusals until the server confirms no remaining assignments.
fn withdraw(dir: &Path, journal: &mut Journal, mode: Mode) -> Result<()> {
    let mut server = journal.memberships()?.into_iter().next().context("no registered server")?;
    let volume = Volume::load(&dir.join(format!("volume-{}.json", server.id())))?.map(|volume| volume.id);
    let generation = next_generation(journal)?;
    let mut news = Vec::new();
    let mut report = 0;
    loop {
        report += 1;
        let mut sync = Sync { sequence: (generation, report), volume: volume.clone(), news, ..Default::default() };
        sync.stats.state = "stopped".into();
        let Reply::Work { idle, jobs, .. } = crate::cluster::serve::call(&mut server, &Request::Sync(sync), &[])?.0
        else {
            bail!("unexpected server response to worker shutdown report")
        };
        if idle {
            return Ok(());
        }
        news = Vec::new();
        for job in jobs {
            if mode == Mode::Cancel {
                journal.refuse(&job, Cause::Canceled, "canceled")?;
            }
            let record = journal
                .store()
                .get(&job.id)?
                .context("the worker must run an assigned job before the drain can finish")?;
            news.push(record);
        }
        anyhow::ensure!(!news.is_empty(), "the server still has outstanding assignments");
        shorten(&mut news);
    }
}

#[test]
fn a_process_that_starts_just_now_does_not_extend_the_lock() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let lock = running(temp.path(), true)?.unwrap();
    let _inherited = lock.0.try_clone()?;
    assert!(running(temp.path(), true).is_err());
    drop(lock);
    assert!(running(temp.path(), true)?.is_some());
    Ok(())
}

#[test]
fn an_explicit_restart_cannot_discard_a_pending_stop_or_override_a_later_stop() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let dir = temp.path();
    let first = running(dir, true)?.unwrap();
    stop(dir, true, false)?;
    drop(first);
    let second = running(dir, true)?.unwrap();
    assert!(activate(dir)?);
    assert!(mode(dir)? == Mode::Drain);
    assert!(confirmed(dir)? == Mode::Run);
    stop(dir, false, false)?;
    drop(second);
    let third = running(dir, true)?.unwrap();
    assert!(mode(dir)? == Mode::Cancel);
    stop(dir, true, false)?;
    assert!(mode(dir)? == Mode::Cancel);
    assert!(activate(dir)?);
    assert!(confirmed(dir)? == Mode::Stopped);
    drop(third);
    assert!(running(dir, false)?.is_none());
    let interrupted = running(dir, true)?.unwrap();
    stop(dir, false, false)?;
    assert!(!activate(dir)?);
    drop(interrupted);
    let _last = running(dir, true)?.unwrap();
    assert!(activate(dir)?);
    assert!(mode(dir)? == Mode::Run);
    Ok(())
}
