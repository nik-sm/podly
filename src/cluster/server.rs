//! The job list of a server, and who may use it.
use std::{
    collections::HashSet,
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, bail, ensure};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};

use super::{
    End, Job, Message, OLD_COPY, Store, check_id,
    container::{Spec, Stream},
    digest,
    files::Content,
    link::Key,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// Sees everything and can run jobs, but cannot start, change or cancel any.
    Machine,
    /// The user of the server's own machine, who can do everything else.
    Admin,
    /// Local Unix socket. This role has no network credential.
    Agent,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Member {
    pub id: String,
    pub name: String,
    pub role: Role,
}

/// Whether the server got everything that a job left behind.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Delivery {
    #[default]
    Complete,
    /// A required file, the output folder or a log is missing.
    Incomplete,
    /// The worker gave the files to an earlier server.
    Lost,
}

/// What a worker says about the files of a job.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Report {
    pub delivery: Delivery,
    pub missing_logs: Vec<Stream>,
    /// What could not be sent.
    pub problem: Message,
    #[serde(default)]
    pub stats: super::metrics::JobStats,
}

/// The files that a job left in its folder `output`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Results {
    pub job: String,
    /// Names and contents of the files. `None` if somebody has deleted them.
    pub list: Option<Content>,
    pub files: u64,
    pub bytes: u64,
    pub report: Report,
}

/// A worker proves ownership of former credentials when reporting to a new server.
pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS server (key BLOB NOT NULL, forgot TEXT) STRICT;
CREATE TABLE IF NOT EXISTS members (id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE, role TEXT NOT NULL) STRICT;
CREATE TABLE IF NOT EXISTS former_ids (id TEXT PRIMARY KEY, current_id TEXT NOT NULL) STRICT;
CREATE TABLE IF NOT EXISTS invalidated (job TEXT PRIMARY KEY) STRICT;
CREATE TABLE IF NOT EXISTS invalidated_former (id TEXT PRIMARY KEY) STRICT;
CREATE TABLE IF NOT EXISTS survivors (job TEXT PRIMARY KEY) STRICT;
CREATE TABLE IF NOT EXISTS recovering (job TEXT PRIMARY KEY, member TEXT NOT NULL, workspace TEXT NOT NULL) STRICT;
CREATE TABLE IF NOT EXISTS results (
    job TEXT PRIMARY KEY, list TEXT, files INTEGER NOT NULL, bytes INTEGER NOT NULL, report TEXT NOT NULL
) STRICT;
CREATE TABLE IF NOT EXISTS finished (job TEXT PRIMARY KEY, at INTEGER NOT NULL, logs_deleted INTEGER NOT NULL DEFAULT 0) STRICT;
CREATE TRIGGER IF NOT EXISTS finish_update AFTER UPDATE OF \"end\" ON jobs
WHEN OLD.\"end\" IS NULL AND NEW.\"end\" IS NOT NULL BEGIN
    INSERT OR IGNORE INTO finished(job,at) VALUES(NEW.id,unixepoch());
END;
CREATE TRIGGER IF NOT EXISTS finish_insert AFTER INSERT ON jobs
WHEN NEW.\"end\" IS NOT NULL BEGIN
    INSERT OR IGNORE INTO finished(job,at) VALUES(NEW.id,unixepoch());
END;
CREATE TABLE IF NOT EXISTS workspaces (
    key TEXT NOT NULL, worker TEXT NOT NULL, job TEXT UNIQUE NOT NULL, previous TEXT, PRIMARY KEY(key,worker)
) STRICT;
CREATE TABLE IF NOT EXISTS job_times (job TEXT PRIMARY KEY, submitted INTEGER NOT NULL, assigned INTEGER) STRICT;
CREATE TRIGGER IF NOT EXISTS submission AFTER INSERT ON jobs
WHEN NEW.worker IS NULL AND NEW.\"end\" IS NULL AND NEW.spec<>'' BEGIN
    INSERT INTO job_times VALUES(NEW.id,unixepoch(),NULL);
END;
CREATE TRIGGER IF NOT EXISTS assignment AFTER UPDATE OF worker ON jobs
WHEN OLD.worker IS NULL AND NEW.worker IS NOT NULL BEGIN
    UPDATE job_times SET assigned=unixepoch() WHERE job=NEW.id;
END;
CREATE TABLE IF NOT EXISTS images (id TEXT PRIMARY KEY, description TEXT NOT NULL, published INTEGER NOT NULL) STRICT;
CREATE TABLE IF NOT EXISTS project_images (project TEXT NOT NULL,id TEXT NOT NULL,PRIMARY KEY(project,id)) STRICT;
CREATE TABLE IF NOT EXISTS image_names (project TEXT NOT NULL,name TEXT NOT NULL,id TEXT NOT NULL,PRIMARY KEY(project,name)) STRICT;
CREATE TABLE IF NOT EXISTS project_files (
    project TEXT NOT NULL, hash TEXT NOT NULL, PRIMARY KEY (project,hash)
) STRICT, WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS replacements (old TEXT PRIMARY KEY, new TEXT UNIQUE NOT NULL, place INTEGER NOT NULL) STRICT;
CREATE TABLE IF NOT EXISTS settings (name TEXT PRIMARY KEY, value INTEGER NOT NULL) STRICT;
CREATE TABLE IF NOT EXISTS invitations (secret TEXT PRIMARY KEY, until INTEGER NOT NULL) STRICT;
";
const ADMIN_NAME: &str = "local";

/// Long enough to walk to the other machines.
pub(super) const INVITATION_SECS: u32 = 600;

pub struct Server {
    pub(super) store: Store,
    /// The digest of its public key.
    pub(super) id: String,
}

impl Server {
    /// A new folder is a new server, also if it takes over from another one.
    pub fn open(path: &Path) -> Result<(Self, Key)> {
        let mut store = Store::open(path)?;
        // Earlier servers remembered only one grant per workspace.
        if store.0.table_exists(None, "workspaces")?
            && !store.0.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('workspaces') WHERE name='worker')",
                [],
                |r| r.get::<_, bool>(0),
            )?
        {
            let tx = store.0.transaction()?;
            tx.execute_batch("ALTER TABLE workspaces RENAME TO old_workspaces")?;
            tx.execute_batch(SCHEMA)?;
            tx.execute_batch(
                "INSERT INTO workspaces SELECT w.key,j.worker,w.job,w.previous
                FROM old_workspaces w JOIN jobs j ON j.id=w.job;
                DROP TABLE old_workspaces;",
            )?;
            tx.commit()?;
        } else {
            store.0.execute_batch(SCHEMA)?;
        }
        let saved = || store.0.query_row("SELECT key FROM server", [], |row| row.get::<_, Vec<u8>>(0)).optional();
        if saved()?.is_none() {
            store.0.execute("INSERT INTO server (key) VALUES (?)", [Key::generate()?])?;
        }
        let key = Key::load(&saved()?.context("server database has no key")?)?;
        Ok((Self { store, id: key.id.clone() }, key))
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    /// A server that forgot something must not grant anything any more. It could
    /// start a job a second time.
    pub(super) fn remembers(&self) -> Result<()> {
        let forgot: Option<String> = self.store.0.query_row("SELECT forgot FROM server", [], |row| row.get(0))?;
        match forgot {
            Some(id) => bail!(
                "a worker reported job {id}, but the server has no matching job or assignment record. {OLD_COPY}. Set up a new server"
            ),
            None => Ok(()),
        }
    }

    /// A worker says that it has these jobs. If this server thinks that one of
    /// them still waits, it forgot the grant.
    pub fn compare(&mut self, open: &[String]) -> Result<()> {
        for id in open {
            if self.store.get(id)?.is_some_and(|job| job.server == self.id && job.worker.is_none()) {
                self.store.0.execute("UPDATE server SET forgot = ?", [id])?;
            }
        }
        self.remembers()
    }

    /// Accept a job. The client makes up its ID. If the client gets no answer,
    /// it sends the same request again, however late.
    pub fn submit(&mut self, server: &str, id: &str, spec: &str) -> Result<()> {
        check_id(id)?;
        ensure!(server == self.id, "job {id} belongs to another server and may already have run");
        let job = Job {
            project: serde_json::from_str::<Spec>(spec).map(|s| s.project).unwrap_or_default(),
            producers: vec![],
            devices: vec![],
            id: id.into(),
            server: server.into(),
            spec: spec.into(),
            canceled: false,
            worker: None,
            end: None,
        };
        match self.store.get(id)? {
            None => self.store.put(&job),
            Some(old) => {
                ensure!(
                    old.server == job.server && old.spec == job.spec,
                    "job ID {id} already belongs to a different submission"
                );
                Ok(())
            }
        }
    }

    /// Cancel a job. If a worker may have it, this is only a wish that the
    /// server passes on.
    pub fn cancel(&mut self, id: &str) -> Result<bool> {
        let Some(mut job) = self.store.get(id)?.filter(|job| !job.canceled && job.end.is_none()) else {
            return Ok(false);
        };
        job.canceled = true;
        if job.server == self.id && job.worker.is_none() {
            job.end = Some(End::canceled());
        }
        self.store.put(&job)?;
        Ok(true)
    }

    /// Whether this server may still grant a job.
    pub fn waits(&self, job: &Job) -> bool {
        job.server == self.id && job.worker.is_none() && !job.canceled && job.end.is_none()
    }

    /// Let one worker start a job, once and for all. It must not hear of this
    /// before the call returns.
    #[cfg(test)]
    pub fn grant(&mut self, id: &str, worker: &str) -> Result<bool> {
        self.assign(id, worker, vec![])
    }

    pub fn assign(&mut self, id: &str, worker: &str, devices: Vec<u32>) -> Result<bool> {
        let Some(job) = self.assignment(id, worker, devices)? else { return Ok(false) };
        self.store.put(&job)?;
        Ok(true)
    }

    pub(super) fn assignment(&self, id: &str, worker: &str, devices: Vec<u32>) -> Result<Option<Job>> {
        self.remembers()?;
        let Some(mut job) = self.store.get(id)?.filter(|job| self.waits(job)) else { return Ok(None) };
        job.worker = Some(worker.into());
        job.devices = devices;
        if let Ok(spec) = serde_json::from_str::<Spec>(&job.spec) {
            for dep in spec.after {
                job.producers.push(self.latest(&dep.job)?.id);
            }
        }
        Ok(Some(job))
    }

    /// Open jobs of a worker under any of its IDs. It is safe to send them
    /// again and again.
    pub fn granted(&self, worker: &[String]) -> Result<Vec<Job>> {
        let mut jobs = self.store.open_jobs()?;
        jobs.retain(|job| job.worker.as_ref().is_some_and(|id| worker.contains(id)));
        Ok(jobs)
    }

    /// Only the current membership can accept a grant. Count a previous
    /// membership's grant only if the worker still has an open journal entry.
    pub(super) fn held(&self, ids: &[String], open: &[String]) -> Result<Vec<Job>> {
        let mut held = self.granted(ids)?;
        held.retain(|job| job.worker.as_ref() == ids.first() || open.contains(&job.id));
        for job in &held {
            if job.worker.as_ref() != ids.first() {
                self.store.0.execute("INSERT OR IGNORE INTO survivors VALUES (?)", [&job.id])?;
            }
        }
        Ok(held)
    }

    pub(super) fn lost(&self, job: &Job) -> Result<bool> {
        if job.end.is_some() {
            return Ok(false);
        }
        let Some(worker) = &job.worker else { return Ok(job.server != self.id) };
        if self.member(worker)?.is_some() {
            return Ok(false);
        }
        Ok(!self.store.0.query_row(
            "SELECT EXISTS(SELECT 1 FROM survivors, former_ids f JOIN members m ON m.id=f.current_id
             WHERE survivors.job=? AND f.id=?)",
            params![job.id, worker],
            |row| row.get::<_, bool>(0),
        )?)
    }

    /// Take over what a worker knows about a job. `worker` has all IDs that it
    /// has proved to have. Only the worker that a job was granted to can say
    /// how it ended. Others only have a copy of an old list.
    pub fn learn(&mut self, news: &[Job], worker: &[String]) -> Result<()> {
        // Remember a problem even if nothing else is saved.
        self.store.0.execute_batch("BEGIN IMMEDIATE")?;
        let result = news.iter().try_for_each(|news| self.learn_one(news, worker));
        self.store.0.execute_batch("COMMIT")?;
        result
    }

    fn learn_one(&mut self, news: &Job, worker: &[String]) -> Result<()> {
        check_id(&news.id)?;
        let own_job = news.worker.as_ref().is_some_and(|id| worker.contains(id));
        let known = self.store.get(&news.id)?;
        if news.server == self.id {
            // Nobody can know more than this server about its own grants.
            let remembers = known.as_ref().is_some_and(|job| job.worker.is_some() || news.worker.is_none());
            if !remembers {
                self.store.0.execute("UPDATE server SET forgot = ?", [&news.id])?;
            }
            self.remembers()?;
            if !own_job {
                return Ok(());
            }
        }
        let mut news = news.clone();
        if !own_job && news.worker.is_some() {
            news.end = None;
        }
        let mut job = known.unwrap_or_else(|| news.clone());
        job.learn(&news)?;
        self.store.put(&job)
    }

    /// Whether a member had a job, under any of its IDs.
    pub fn had(&self, member: &Member, job: &str) -> Result<bool> {
        let worker = self.store.get(job)?.and_then(|job| job.worker);
        Ok(self.store.0.query_row(
            "SELECT EXISTS(SELECT 1 FROM members m WHERE m.id=?1 AND m.name=?2 AND
              (m.id=?3 OR EXISTS(SELECT 1 FROM former_ids WHERE id=?3 AND current_id=m.id)))",
            params![member.id, member.name, worker],
            |row| row.get(0),
        )?)
    }

    /// Write down that the results of a job are here. The first list counts.
    pub fn deliver(&mut self, results: &Results) -> Result<()> {
        ensure!(self.is_over(&results.job)?, "job {} has not finished", results.job);
        let Results { job, list, files, bytes, report } = results;
        let list = list.as_ref().map(serde_json::to_string).transpose()?;
        let row = params![job, list, i64::try_from(*files)?, i64::try_from(*bytes)?, serde_json::to_string(report)?];
        self.store.0.execute("INSERT OR IGNORE INTO results VALUES (?, ?, ?, ?, ?)", row)?;
        Ok(())
    }

    pub fn results(&self, job: &str) -> Result<Option<Results>> {
        let mut query = self.store.0.prepare_cached("SELECT list, files, bytes, report FROM results WHERE job = ?")?;
        let row = query
            .query_row([job], |row| {
                Ok((
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })
            .optional()?;
        let Some((list, files, bytes, report)) = row else { return Ok(None) };
        let list = list.map(|list| serde_json::from_str(&list)).transpose()?;
        let (files, bytes) = (files.try_into()?, bytes.try_into()?);
        Ok(Some(Results { job: job.into(), list, files, bytes, report: serde_json::from_str(&report)? }))
    }

    pub fn older_than(&self, age: u32, after: &str, project: Option<&str>, logs: bool) -> Result<Vec<(String, bool)>> {
        // The server never restores deleted files. Include those jobs in the
        // report without sending another cleanup request for each one.
        let mut query = self.store.0.prepare_cached(
            "SELECT f.job, r.job IS NOT NULL AND r.list IS NULL AND (NOT ?4 OR f.logs_deleted)
             FROM finished f LEFT JOIN results r ON r.job=f.job
             WHERE f.job>?1 AND f.at<=unixepoch()-?2
             AND (?3 IS NULL OR (SELECT project FROM jobs WHERE id=f.job)=?3)
             ORDER BY f.job LIMIT 500",
        )?;
        Ok(query
            .query_map(params![after, age, project, logs], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<Result<_, _>>()?)
    }

    pub fn logs_deleted(&self, id: &str) -> Result<bool> {
        Ok(self
            .store
            .0
            .prepare_cached("SELECT EXISTS(SELECT 1 FROM finished WHERE job=? AND logs_deleted)")?
            .query_row([id], |r| r.get(0))?)
    }

    /// A registration can receive a delivery even if its last report is old.
    pub(super) fn has_owner(&self, job: &Job) -> Result<bool> {
        Ok(self.store.0.query_row(
            "SELECT EXISTS(SELECT 1 FROM members
             WHERE id=?1 OR id=(SELECT current_id FROM former_ids WHERE id=?1))",
            [&job.worker],
            |row| row.get(0),
        )?)
    }

    /// Nobody needs the files of a job any more. Its record stays.
    pub fn clean(&mut self, job: &str, logs: bool) -> Result<()> {
        let end = self.store.get(job)?.and_then(|j| j.end).with_context(|| {
            format!("job {job} has not finished. Wait for completion or cancel the job before cleanup")
        })?;
        // Only a missing manifest gets a new diagnostic. The first delivery
        // keeps its recorded counts and any warnings after deletion.
        let report = if end.outcome == super::Outcome::NotStarted {
            Report::default()
        } else {
            Report {
                delivery: Delivery::Incomplete,
                missing_logs: vec![Stream::Stdout, Stream::Stderr],
                problem: "cleanup ended delivery. The logs may be incomplete".into(),
                ..Default::default()
            }
        };
        let report = serde_json::to_string(&report)?;
        self.store.together(|store| {
            let sql = "INSERT INTO results VALUES (?, NULL, 0, 0, ?) ON CONFLICT (job) DO UPDATE SET list = NULL";
            store.0.execute(sql, [job, &report])?;
            if logs {
                store.0.execute("UPDATE finished SET logs_deleted=1 WHERE job=?", [job])?;
            }
            Ok(())
        })
    }

    fn is_over(&self, job: &str) -> Result<bool> {
        Ok(self.store.get(job)?.with_context(|| format!("unknown job {job}"))?.end.is_some())
    }

    /// Live input and output manifests for one job or the whole server.
    pub(super) fn lists(&self, job: Option<&str>) -> Result<HashSet<Content>> {
        // A missing results row keeps the inputs. A null list releases them.
        let filter = if job.is_some() { "AND j.id=?" } else { "" };
        let mut query = self.store.0.prepare_cached(&format!(
            r#"SELECT j.server, j."end" IS NOT NULL, j.spec, r.list
               FROM jobs j LEFT JOIN results r ON r.job=j.id
               WHERE (r.job IS NULL OR r.list IS NOT NULL) {filter}"#
        ))?;
        let mut rows = query.query(rusqlite::params_from_iter(job))?;
        let mut lists = HashSet::new();
        while let Some(row) = rows.next()? {
            let (server, over, spec, output): (String, bool, String, Option<String>) = row.try_into()?;
            // Earlier servers' copies describe their inputs, never ours.
            if server == self.id && !(over && spec.is_empty()) {
                lists.extend(serde_json::from_str::<Spec>(&spec)?.input);
            }
            if let Some(output) = output {
                lists.insert(serde_json::from_str(&output)?);
            }
        }
        Ok(lists)
    }

    /// Let machines join for a while. Returns the secret that they need.
    pub fn invite(&mut self) -> Result<String> {
        let secret = super::secret()?.split_off(32);
        let until = now()? + i64::from(INVITATION_SECS);
        self.store.0.execute("DELETE FROM invitations WHERE until < ?", [now()?])?;
        self.store.0.execute("INSERT INTO invitations VALUES (?, ?)", params![digest(secret.as_bytes()), until])?;
        Ok(secret)
    }

    /// Make the machine with this ID a member. It may ask again if the answer got lost.
    pub fn admit(&mut self, secret: &str, id: &str, name: &str) -> Result<Member> {
        let sql = "SELECT EXISTS (SELECT 1 FROM invitations WHERE secret = ? AND until >= ?)";
        let invited: bool =
            self.store.0.query_row(sql, params![digest(secret.as_bytes()), now()?], |row| row.get(0))?;
        ensure!(
            invited,
            "invalid or expired invitation. Run `podly cluster invite` on the server for a new invitation"
        );
        ensure!(
            name != ADMIN_NAME,
            "{name} is reserved for the server administrator. Use --name NAME to choose another worker name"
        );
        self.add(id, name, Role::Machine)
    }

    pub(super) fn add(&mut self, id: &str, name: &str, role: Role) -> Result<Member> {
        ensure!((1..=64).contains(&name.len()) && !name.contains(char::is_control), "invalid name");
        if let Some(member) = self.member(id)? {
            return Ok(member);
        }
        let taken = "SELECT EXISTS (SELECT 1 FROM members WHERE name = ?)";
        let taken: bool = self.store.0.query_row(taken, [name], |row| row.get(0))?;
        ensure!(!taken, "worker name {name} is already registered. Choose a different name with --name");
        self.store.0.execute("INSERT INTO members VALUES (?, ?, ?)", params![id, name, to_text(role)?])?;
        self.member(id)?.context("member was not saved")
    }

    pub fn member(&self, id: &str) -> Result<Option<Member>> {
        let mut query = self.store.0.prepare_cached("SELECT name, role FROM members WHERE id = ?")?;
        let row = query.query_row([id], |row| Ok((row.get(0)?, row.get::<_, String>(1)?))).optional()?;
        row.map(|(name, role)| Ok(Member { id: id.into(), name, role: serde_json::from_str(&role)? })).transpose()
    }

    pub(super) fn set_admin(&mut self, id: &str) -> Result<()> {
        self.store.0.execute("DELETE FROM members WHERE role=?", [to_text(Role::Admin)?])?;
        self.add(id, ADMIN_NAME, Role::Admin)?;
        Ok(())
    }

    /// A worker may rejoin with the same credential. Invalidate only its
    /// existing assignments. Their outcomes and delivered files stay intact.
    pub fn remove(&mut self, name: &str) -> Result<()> {
        ensure!(name != ADMIN_NAME, "{name} is reserved for the server administrator");
        self.store.together(|store| {
            let id: String = store
                .0
                .query_row(
                    "DELETE FROM members WHERE name=? AND role=? RETURNING id",
                    [name, &to_text(Role::Machine)?],
                    |row| row.get(0),
                )
                .optional()?
                .with_context(|| format!("unknown worker {name}"))?;
            store.0.execute(
                "INSERT OR IGNORE INTO invalidated
                 SELECT id FROM jobs WHERE worker=?1 OR worker IN (SELECT id FROM former_ids WHERE current_id=?1)
                 UNION ALL SELECT job FROM recovering WHERE member=?1",
                [&id],
            )?;
            // Earlier servers' grants can arrive on a later page of history.
            // A former credential can never receive a fresh grant here.
            store.0.execute(
                "INSERT OR IGNORE INTO invalidated_former SELECT id FROM former_ids WHERE current_id=?",
                [id],
            )?;
            store.0.execute("DELETE FROM workspaces WHERE job IN (SELECT job FROM invalidated)", [])?;
            Ok(())
        })
    }

    pub(super) fn invalidated(&self, job: &str) -> Result<bool> {
        Ok(self
            .store
            .0
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM invalidated WHERE job=?1)
                     OR EXISTS(SELECT 1 FROM jobs JOIN invalidated_former f ON f.id=worker
                               WHERE jobs.id=?1 AND server<>?2)",
            )?
            .query_row(params![job, self.id], |row| row.get(0))?)
    }

    /// Remember that a member had this ID at an earlier server.
    pub fn was(&mut self, member: &Member, former: &str) -> Result<()> {
        self.store.0.execute(
            "INSERT INTO former_ids VALUES (?, ?)
            ON CONFLICT(id) DO UPDATE SET current_id=excluded.current_id WHERE current_id<>excluded.current_id",
            [former, &member.id],
        )?;
        Ok(())
    }

    pub(super) fn machines(&self) -> Result<Vec<String>> {
        let mut query = self.store.0.prepare_cached("SELECT name FROM members WHERE role=? ORDER BY name")?;
        Ok(query.query_map([to_text(Role::Machine)?], |row| row.get(0))?.collect::<Result<_, _>>()?)
    }

    /// The names behind the IDs in job records.
    pub fn names(&self) -> Result<Vec<(String, String)>> {
        let mut query =
            self.store.0.prepare_cached("SELECT id, name FROM members UNION SELECT f.id, m.name FROM former_ids f JOIN members m ON m.id=f.current_id")?;
        Ok(query.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?.collect::<Result<_, _>>()?)
    }
}

fn to_text(role: Role) -> Result<String> {
    Ok(serde_json::to_string(&role)?)
}

fn now() -> Result<i64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .context("system time precedes the Unix epoch")?
        .as_secs()
        .try_into()?)
}

#[test]
fn the_finish_time_survives_repeated_reports_and_database_reopen() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = dir.path().join("db");
    let (mut server, _) = Server::open(&db)?;
    let id = server.id().to_owned();
    for job in ["a", "b", "open"] {
        let spec = Spec { project: job.into(), ..Default::default() };
        server.submit(&id, job, &serde_json::to_string(&spec)?)?;
    }
    server.cancel("a")?;
    server.cancel("b")?;
    assert_eq!(server.older_than(0, "", None, false)?, [("a".into(), false), ("b".into(), false)]);
    assert_eq!(server.older_than(0, "a", None, false)?, [("b".into(), false)]);
    server.clean("a", false)?;
    assert_eq!(server.older_than(0, "", Some("a"), false)?, [("a".into(), true)]);
    assert_eq!(server.older_than(0, "", Some("a"), true)?, [("a".into(), false)]);
    server.store.0.execute("UPDATE finished SET at=1 WHERE job='a'", [])?;
    server.store.put(&server.store.get("a")?.unwrap())?;
    drop(server);
    let (server, _) = Server::open(&db)?;
    assert_eq!(server.older_than(3600, "", None, false)?, [("a".into(), true)]);
    assert!(!server.logs_deleted("a")?);
    Ok(())
}
