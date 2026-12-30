//! The journal of a worker. It says which jobs the worker may have started.
use std::path::Path;

use anyhow::{Context, Result, ensure};
use rusqlite::params;
use serde::{Deserialize, Serialize};

use super::{Cause, End, Job, Message, Outcome, Store, check_id, digest};

/// The right to start one job, once. It exists only in memory. It cannot be
/// copied, and nothing on disk can bring it back.
#[must_use]
pub struct Permit {
    pub(super) job: String,
}

/// Proof that nothing of a job is left on this machine, and how it ended.
#[derive(Debug, PartialEq)]
#[must_use]
pub struct Gone {
    pub(super) job: String,
    pub(super) end: End,
}

/// How a machine reaches its server, and how the server recognizes it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Membership {
    /// Known only to this machine and its server.
    pub token: String,
    pub server: String,
    /// Host names or IP addresses with ports, to be tried in this order.
    pub addresses: String,
}

impl Membership {
    /// The name of this member that everybody may know.
    pub fn id(&self) -> String {
        digest(self.token.as_bytes())
    }
}

/// `joined` counts up with each join. It is zero until the server has confirmed.
const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS servers (
    token TEXT PRIMARY KEY, server TEXT NOT NULL, addresses TEXT NOT NULL, joined INTEGER NOT NULL
) STRICT;
";

pub struct Journal {
    pub(super) store: Store,
}

impl Journal {
    pub fn open(path: &Path) -> Result<Self> {
        Self::new(Store::open(path)?)
    }

    pub(super) fn new(store: Store) -> Result<Self> {
        store.0.execute_batch(SCHEMA)?;
        Ok(Self { store })
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    fn servers(&self, which: &str) -> Result<Vec<Membership>> {
        let sql = format!("SELECT token, server, addresses FROM servers WHERE {which} ORDER BY joined DESC");
        let mut query = self.store.0.prepare_cached(&sql)?;
        let rows = query
            .query_map([], |row| Ok(Membership { token: row.get(0)?, server: row.get(1)?, addresses: row.get(2)? }))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// The current server first, then former ones.
    pub fn memberships(&self) -> Result<Vec<Membership>> {
        self.servers("joined > 0")
    }

    fn id(&self) -> Result<Option<String>> {
        Ok(self.memberships()?.first().map(Membership::id))
    }

    /// Prepare to join a server. Nothing changes until `joined`, so a server
    /// that refuses costs nothing. A repeated attempt uses the same token.
    pub fn join(&mut self, server: &str, addresses: &str) -> Result<Membership> {
        let current = self.memberships()?.into_iter().next().filter(|m| m.server == server);
        if let Some(member) = current.or(self.servers("joined = 0")?.into_iter().find(|m| m.server == server)) {
            return Ok(Membership { addresses: addresses.into(), ..member });
        }
        let member = Membership { token: super::secret()?, server: server.into(), addresses: addresses.into() };
        let sql = "INSERT INTO servers (token, server, addresses, joined) VALUES (?, ?, ?, 0)";
        self.store.0.execute(sql, params![member.token, member.server, member.addresses])?;
        Ok(member)
    }

    /// The server has confirmed. Grants from any other server are void from now on.
    pub fn joined(&mut self, member: &Membership) -> Result<()> {
        let sql = "UPDATE servers SET joined = (SELECT max(joined) + 1 FROM servers), addresses = ? WHERE token = ?";
        ensure!(self.store.0.execute(sql, [&member.addresses, &member.token])? == 1, "unknown membership");
        Ok(())
    }

    /// Accept a granted job. Only this makes a permit, and only once.
    pub fn accept(&mut self, job: &Job) -> Result<Option<Permit>> {
        Ok(self.enter(job, None)?.then(|| Permit { job: job.id.clone() }))
    }

    /// Never start this granted job.
    pub fn refuse(&mut self, job: &Job, cause: Cause, message: impl Into<Message>) -> Result<bool> {
        self.enter(job, Some(End::not_started(cause, message)))
    }

    fn enter(&mut self, job: &Job, end: Option<End>) -> Result<bool> {
        check_id(&job.id)?;
        if job.worker.is_none() || job.worker != self.id()? || self.store.get(&job.id)?.is_some() {
            return Ok(false);
        }
        self.store.put(&Job { end, ..job.clone() })?;
        Ok(true)
    }

    /// End a job without starting it.
    #[cfg(test)]
    pub fn give_up(&mut self, permit: Permit) -> Result<()> {
        self.end(&permit.job, End::canceled())
    }

    /// Write down how a job ended.
    pub fn finish(&mut self, gone: Gone) -> Result<()> {
        ensure!(gone.end.outcome != Outcome::NotStarted, "job {} may have started", gone.job);
        self.end(&gone.job, gone.end)
    }

    fn end(&mut self, id: &str, end: End) -> Result<()> {
        let mut job = self.store.get(id)?.with_context(|| format!("no job {id}"))?;
        ensure!(job.end.is_none(), "job {id} ended before");
        job.end = Some(end);
        self.store.put(&job)
    }
}
