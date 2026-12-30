//! Records of jobs in a SQLite file. Every write is one statement. It happens
//! completely or not at all, and is on disk before the call returns.
use std::{ffi::CString, io, mem::MaybeUninit, os::unix::ffi::OsStrExt, path::Path};

use anyhow::{Context, Result, bail, ensure};
use rusqlite::{Connection, OptionalExtension, Params, params};

use super::Job;

/// Change this with the tables, and convert older files.
const VERSION: i64 = 3;

/// The triggers hold even if the rest of podly has a mistake.
const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY, server TEXT NOT NULL, spec TEXT NOT NULL,
    canceled INTEGER NOT NULL, worker TEXT, "end" TEXT,
    changed INTEGER NOT NULL UNIQUE
) STRICT;
CREATE INDEX IF NOT EXISTS open_jobs ON jobs (id) WHERE "end" IS NULL;
CREATE TRIGGER IF NOT EXISTS keep_jobs BEFORE DELETE ON jobs
BEGIN SELECT raise(ABORT, 'a job is never deleted'); END;
CREATE TRIGGER IF NOT EXISTS keep_facts BEFORE UPDATE ON jobs
WHEN (old.worker IS NOT NULL AND new.worker IS NOT old.worker)
    OR (old."end" IS NOT NULL AND new."end" IS NOT old."end")
BEGIN SELECT raise(ABORT, 'a grant or an end never changes'); END;
"#;

/// From linux/magic.h and the sources of the file systems. FUSE can be anything,
/// such as SSHFS.
const NOT_LOCAL: &[(i64, &str)] = &[
    (0x6969, "NFS"),
    (0x517b, "SMB"),
    (0xfe53_4d42, "SMB"),
    (0xff53_4d42, "SMB"),
    (0x6573_5546, "FUSE"),
    (0x00c3_6400, "Ceph"),
    (0x0bd0_0bd0, "Lustre"),
    (0x4750_4653, "GPFS"),
    (0x1983_0326, "BeeGFS"),
    (0x5346_414f, "AFS"),
    (0x6b41_4653, "AFS"),
    (0x0102_1997, "9P"),
    (0x0116_1970, "GFS2"),
    (0x7461_636f, "OCFS2"),
    (0x2003_0528, "OrangeFS"),
    (0x786f_4256, "a VirtualBox share"),
];

/// SQLite does not support this kind of database on a network file system. And
/// the locks that keep a job from starting twice can get lost there.
pub(super) fn local(folder: &Path) -> Result<()> {
    check_disk(folder, NOT_LOCAL)
}

fn check_disk(folder: &Path, refused: &[(i64, &str)]) -> Result<()> {
    let path = CString::new(folder.as_os_str().as_bytes())?;
    let mut found = MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: both pointers are valid, and `found` is read only after success.
    #[allow(unsafe_code)]
    let kind = unsafe {
        if libc::statfs(path.as_ptr(), found.as_mut_ptr()) != 0 {
            return Err(io::Error::last_os_error()).with_context(|| format!("cannot look at {}", folder.display()));
        }
        found.assume_init().f_type
    };
    if let Some((_, name)) = refused.iter().find(|(magic, _)| i128::from(*magic) == i128::from(kind)) {
        bail!(
            "{} is on {name}, but the server and the workers need a local disk. Set PODLY_STATE_DIR to a folder on one",
            folder.display()
        );
    }
    Ok(())
}

/// Used by a server for its list, by a worker for its journal, and by a worker
/// for its copy of the server's list.
pub struct Store(pub(super) Connection);

type Columns = (String, String, String, bool, Option<String>, Option<String>, i64, String, String, String);

fn job((id, server, spec, canceled, worker, end, _, devices, project, producers): Columns) -> Result<Job> {
    let end = end.map(|end| serde_json::from_str(&end)).transpose().with_context(|| format!("damaged job {id}"))?;
    Ok(Job {
        id,
        server,
        spec,
        canceled,
        worker,
        end,
        project,
        producers: serde_json::from_str(&producers)?,
        devices: serde_json::from_str(&devices)?,
    })
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        local(path.parent().context("a database needs a folder")?)?;
        let store = Connection::open(path)
            .and_then(Self::set_up)
            .with_context(|| format!("cannot open {}. Is podly already running there?", path.display()))?;
        let version: i64 = store.0.query_row("PRAGMA user_version", [], |row| row.get(0))?;
        ensure!(version == VERSION, "{} was made by another version of podly", path.display());
        Ok(store)
    }

    pub(super) fn set_up(db: Connection) -> rusqlite::Result<Self> {
        // One process at a time. The lock ends with the process, however it ends.
        db.pragma_update(None, "locking_mode", "exclusive")?;
        db.pragma_update(None, "journal_mode", "wal")?;
        db.pragma_update(None, "synchronous", "full")?;
        db.pragma_update(None, "fullfsync", true)?; // Only macOS needs this.
        if !db.table_exists(None, "jobs")? {
            db.execute_batch(SCHEMA)?;
            db.pragma_update(None, "user_version", 1)?;
        }
        if db.pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))? == 1 {
            db.execute_batch(
                "BEGIN IMMEDIATE;
                ALTER TABLE jobs ADD COLUMN devices TEXT NOT NULL DEFAULT '[]';
                CREATE TRIGGER keep_devices BEFORE UPDATE ON jobs
                WHEN old.worker IS NOT NULL AND old.devices IS NOT new.devices
                BEGIN SELECT raise(ABORT, 'a device assignment never changes'); END;
                PRAGMA user_version=2;
                COMMIT;",
            )?;
        }
        if db.pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))? == 2 {
            db.execute_batch(
                "BEGIN IMMEDIATE;
                ALTER TABLE jobs ADD COLUMN project TEXT NOT NULL DEFAULT '';
                ALTER TABLE jobs ADD COLUMN producers TEXT NOT NULL DEFAULT '[]';
                UPDATE jobs SET project=coalesce(json_extract(spec,'$.project'),'') WHERE json_valid(spec);
                CREATE TRIGGER keep_identity BEFORE UPDATE ON jobs
                WHEN (old.project <> '' AND old.project <> new.project)
                  OR (old.producers <> '[]' AND old.producers <> new.producers)
                BEGIN SELECT raise(ABORT, 'a project or assigned producer never changes'); END;
                PRAGMA user_version=3;
                COMMIT;",
            )?;
        }
        Ok(Self(db))
    }

    pub(super) fn select(&self, which: &str, params: impl Params) -> Result<Vec<Job>> {
        let mut query = self.0.prepare_cached(&format!("SELECT * FROM jobs {which}"))?;
        query.query_map(params, |row| Columns::try_from(row))?.map(|row| job(row?)).collect()
    }

    pub fn jobs(&self) -> Result<Vec<Job>> {
        self.select("ORDER BY rowid", [])
    }

    /// Jobs without an end, oldest first.
    pub fn open_jobs(&self) -> Result<Vec<Job>> {
        self.select(r#"WHERE "end" IS NULL ORDER BY rowid"#, [])
    }

    /// Some of the jobs that changed after `seen`, and what to ask for next time.
    pub fn changes(&self, seen: i64) -> Result<(Vec<Job>, i64)> {
        self.project_changes(seen, None)
    }

    pub(super) fn project_changes(&self, seen: i64, project: Option<&str>) -> Result<(Vec<Job>, i64)> {
        let mut jobs = self.select(
            "WHERE changed > ?1 AND (?2 IS NULL OR project=?2) ORDER BY changed LIMIT 500",
            params![seen, project],
        )?;
        shorten(&mut jobs);
        let last = jobs
            .last()
            .map(|job| self.0.query_row("SELECT changed FROM jobs WHERE id = ?", [&job.id], |row| row.get(0)));
        Ok((jobs, last.transpose()?.unwrap_or(seen)))
    }

    /// Do all of this or nothing. It is also much faster than one by one.
    pub(super) fn together<T>(&mut self, work: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        self.0.execute_batch("BEGIN IMMEDIATE")?;
        let result = work(self);
        self.0.execute_batch(if result.is_ok() { "COMMIT" } else { "ROLLBACK" })?;
        result
    }

    /// Keep copies of records. They do not need the command of a job that is over.
    pub fn copy(&mut self, news: &[Job]) -> Result<()> {
        self.together(|store| {
            for news in news {
                let mut known = store.get(&news.id)?.unwrap_or_else(|| news.clone());
                known.learn(news)?;
                if known.end.is_some() {
                    known.spec.clear();
                }
                store.put(&known)?;
            }
            Ok(())
        })
    }

    pub fn get(&self, id: &str) -> Result<Option<Job>> {
        let mut query = self.0.prepare_cached("SELECT * FROM jobs WHERE id = ?")?;
        query.query_row([id], |row| Columns::try_from(row)).optional()?.map(job).transpose()
    }

    pub(super) fn put(&mut self, job: &Job) -> Result<()> {
        let end = job.end.as_ref().map(serde_json::to_string).transpose()?;
        let mut write = self.0.prepare_cached(
            r#"INSERT INTO jobs SELECT ?1, ?2, ?3, ?4, ?5, ?6, coalesce(max(changed), 0) + 1, ?7, ?8, ?9 FROM jobs WHERE true
               ON CONFLICT (id) DO UPDATE
               SET spec = ?3, canceled = ?4, worker = ?5, "end" = ?6, devices = ?7, project = ?8, producers = ?9, changed = excluded.changed
               WHERE (spec,canceled,worker,"end",devices,project,producers) IS NOT (?3,?4,?5,?6,?7,?8,?9)"#,
        )?;
        write.execute(params![
            job.id,
            job.server,
            job.spec,
            job.canceled,
            job.worker,
            end,
            serde_json::to_string(&job.devices)?,
            job.project,
            serde_json::to_string(&job.producers)?
        ])?;
        Ok(())
    }
}

/// Keep as many jobs as fit into one message.
pub(super) fn shorten(jobs: &mut Vec<Job>) {
    let mut size = 0;
    let fits = jobs.iter().take_while(|job| {
        // A JSON string inside a job record escapes quotes and backslashes again.
        const PAGE_BYTES: usize = 4 << 20;
        size += 1 + serde_json::to_vec(job).map_or(PAGE_BYTES, |bytes| bytes.len());
        size < PAGE_BYTES
    });
    let count = fits.count().max(1);
    jobs.truncate(count);
}

/// `verification/machines` tries this with real network file systems.
#[test]
fn a_file_system_is_refused_by_its_number() {
    let proc = &[(1, "something else"), (0x9fa0, "the process list")];
    let error = check_disk(Path::new("/proc"), proc).unwrap_err().to_string();
    assert!(error.contains("/proc is on the process list") && error.contains("PODLY_STATE_DIR"), "{error}");
    assert!(check_disk(Path::new("/proc"), NOT_LOCAL).is_ok());
    assert!(local(Path::new("/no/such/folder")).is_err());
    let dir = tempfile::tempdir().unwrap();
    assert!(Store::open(&dir.path().join("jobs.db")).is_ok());
}

#[test]
fn pages_count_escaped_bytes_and_always_return_the_first_record() {
    let mut job = Job {
        project: String::new(),
        producers: vec![],
        id: "id".into(),
        server: "s".into(),
        spec: String::new(),
        worker: None,
        canceled: false,
        end: None,
        devices: vec![],
    };
    let overhead = serde_json::to_vec(&job).unwrap().len() + 1;
    job.spec = "x".repeat((2 << 20) - overhead);
    let mut page = vec![job.clone(); 2];
    shorten(&mut page);
    assert_eq!(page.len(), 1);
    job.spec.pop();
    let mut page = vec![job.clone(); 2];
    shorten(&mut page);
    assert_eq!(page.len(), 2);
    job.spec = "\"".repeat(1_100_000);
    let mut page = vec![job.clone(); 2];
    shorten(&mut page);
    assert_eq!(page.len(), 1);
    job.spec = "x".repeat(4 << 20);
    let mut page = vec![job; 2];
    shorten(&mut page);
    assert_eq!(page.len(), 1);
}

#[test]
fn upgrading_keeps_old_grants_and_extracts_only_available_projects() -> Result<()> {
    let db = Connection::open_in_memory()?;
    db.execute_batch(SCHEMA)?;
    db.execute_batch(
        r#"
        ALTER TABLE jobs ADD COLUMN devices TEXT NOT NULL DEFAULT '[]';
        PRAGMA user_version=2;
        INSERT INTO jobs VALUES ('a','head','{"project":"game","script":"true"}',0,'oak',NULL,1,'[2]');
        INSERT INTO jobs VALUES ('b','head','',0,'elm',NULL,2,'[]');
    "#,
    )?;
    let mut store = Store::set_up(db)?;
    assert_eq!(store.0.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))?, VERSION);
    let (jobs, seen) = store.project_changes(0, Some("game"))?;
    assert_eq!(seen, 1);
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].project, "game");
    assert_eq!(jobs[0].worker.as_deref(), Some("oak"));
    assert_eq!(jobs[0].devices, [2]);
    assert!(jobs[0].producers.is_empty());
    assert!(store.get("b")?.unwrap().project.is_empty());
    assert!(store.put(&Job { project: "other".into(), ..jobs[0].clone() }).is_err());
    let pinned = Job { producers: vec!["x".into()], ..jobs[0].clone() };
    store.put(&pinned)?;
    assert!(store.put(&jobs[0]).is_err());
    Ok(())
}
