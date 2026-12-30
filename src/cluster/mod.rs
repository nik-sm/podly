//! A cluster with one server, where a job starts at most once, whatever fails.
//!
//! A [`Server`] accepts jobs and grants each to one worker. The worker writes
//! the job into its [`Journal`] before it may start it. Both exchange the same
//! records, and nobody ever takes back what a record says. So records can be
//! sent again, arrive late, or come from an old copy.
//!
//! The rules come from `verification/cluster/Cluster.tla`. The tests take this
//! code through every state of a small cluster and count as many as TLC.
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub mod after;
pub mod cli;
pub mod container;
pub mod files;
pub mod images;
mod journal;
pub mod link;
mod metrics;
mod names;
pub mod placement;
mod resources;
pub mod runtime;
pub mod serve;
mod server;
pub mod sources;
mod store;
#[cfg(test)]
mod tests;
pub mod transfer;
mod volume;
pub mod work;
pub mod workspace;

pub use journal::{Gone, Journal, Membership, Permit};
pub use server::{Member, Results, Role, Server};
pub use store::Store;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    /// It never ran. Only somebody who can prove that may say so.
    NotStarted,
    Succeeded,
    /// Anything else. After a crash or a power failure, perhaps it never ran.
    Failed,
}

/// How a job ended. In every case nothing of it runs any more.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct End {
    pub outcome: Outcome,
    /// For people, such as "exit code 2".
    pub reason: String,
}

impl End {
    fn not_started(reason: &str) -> Self {
        Self { outcome: Outcome::NotStarted, reason: reason.into() }
    }

    pub fn failed(reason: impl Into<String>) -> Self {
        Self { outcome: Outcome::Failed, reason: reason.into() }
    }
}

/// What a server or a worker knows about one job.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Job {
    pub id: String,
    /// The server that accepted the job. No other server may ever grant it.
    pub server: String,
    /// What to run, as the client wrote it. Copies forget it when the job is over.
    pub spec: String,
    /// Copies keep the project even when they discard the command.
    pub project: String,
    /// Producer IDs in --after order, fixed when the server grants the job.
    pub producers: Vec<String>,
    pub canceled: bool,
    /// The only worker that may start the job.
    pub worker: Option<String>,
    /// GPU indices reserved when the server granted the job.
    pub devices: Vec<u32>,
    pub end: Option<End>,
}

impl Job {
    /// Add what another record says about the same job.
    fn learn(&mut self, news: &Self) -> Result<()> {
        let same = (self.worker.is_none() || news.worker.is_none() || self.devices == news.devices)
            && (self.project == news.project || self.project.is_empty() || news.project.is_empty())
            && (self.producers == news.producers || self.producers.is_empty() || news.producers.is_empty())
            && self.id == news.id
            && self.server == news.server
            && (self.spec == news.spec || self.spec.is_empty() || news.spec.is_empty());
        ensure!(
            same && agree(self.worker.as_ref(), news.worker.as_ref()) && agree(self.end.as_ref(), news.end.as_ref()),
            "two records of job {} contradict each other. {OLD_COPY}",
            self.id
        );
        if self.spec.is_empty() {
            self.spec.clone_from(&news.spec);
        }
        if self.project.is_empty() {
            self.project.clone_from(&news.project);
        }
        if self.producers.is_empty() {
            self.producers.clone_from(&news.producers);
        }
        self.canceled |= news.canceled;
        if self.worker.is_none() {
            self.worker.clone_from(&news.worker);
            self.devices.clone_from(&news.devices);
        }
        self.end = self.end.take().or_else(|| news.end.clone());
        Ok(())
    }
}

const REJOIN: &str = "After removal the server cannot confirm a drain. Press Ctrl-C in the foreground worker terminal. \
    Running jobs continue. For a service, let jobs finish before running systemctl --user stop podly-worker.service. \
    Use a new invitation and the original PODLY_STATE_DIR with podly cluster join --no-start, then run podly worker start";

/// The one thing that can break the rules from outside.
const OLD_COPY: &str = "The folder of a server or worker was restored from a copy, or is used twice";

fn agree<T: PartialEq>(a: Option<&T>, b: Option<&T>) -> bool {
    a.is_none() || b.is_none() || a == b
}

/// A job ID becomes part of paths and container names, on every machine.
fn check_id(id: &str) -> Result<()> {
    let plain = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-';
    ensure!((1..=64).contains(&id.len()) && id.bytes().all(plain) && !id.starts_with('-'), "invalid job ID");
    Ok(())
}

/// A name for something secret or long that everybody may know.
pub fn digest(of: &[u8]) -> String {
    hex(Sha256::digest(of).get(..16).unwrap_or_default())
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// A secret that nobody can guess.
pub fn secret() -> Result<String> {
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes).map_err(|e| anyhow::anyhow!("no random numbers: {e}"))?;
    Ok(hex(&bytes))
}

/// Tests end the process here, as a crash would. Release builds do nothing.
fn step(name: &str) {
    if cfg!(debug_assertions) && std::env::var("PODLY_CRASH").is_ok_and(|at| at == name) {
        std::process::abort();
    }
}
