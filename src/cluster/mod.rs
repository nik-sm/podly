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
pub use server::{Delivery, Member, Report, Results, Role, Server};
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

/// Text for people. It can be shown but has no string methods, because no
/// decision may depend on its words. Add a field or a [`Cause`] for that.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Message(String);

impl Message {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// All that say something, in one line.
    pub fn join(parts: &[&Self], between: &str) -> Self {
        let parts: Vec<_> = parts.iter().filter(|part| !part.is_empty()).map(|part| part.0.as_str()).collect();
        Self(parts.join(between))
    }
}

impl<T: Into<String>> From<T> for Message {
    fn from(text: T) -> Self {
        Self(text.into())
    }
}

impl std::fmt::Display for Message {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Why a job ended, for programs. Add a value only if one needs it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Cause {
    /// The command ended by itself, with this exit code.
    Exited(i32),
    Canceled,
    /// The server replaced this job while it was queued.
    Replaced,
    TimedOut,
    /// The command succeeded without a file that it had promised.
    MissingOutput,
    /// It never ran, because another job left no such file.
    MissingDependency,
    /// Only the message says more.
    Other,
}

impl Cause {
    pub fn name(self) -> &'static str {
        match self {
            Self::Exited(_) => "exited",
            Self::Canceled => "canceled",
            Self::Replaced => "replaced",
            Self::TimedOut => "timed_out",
            Self::MissingOutput => "missing_output",
            Self::MissingDependency => "missing_dependency",
            Self::Other => "other",
        }
    }
}

/// How a job ended. In every case nothing of it runs any more.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct End {
    pub outcome: Outcome,
    pub cause: Cause,
    pub message: Message,
    /// What the saved output lacks. Empty if it is complete.
    pub logs: Message,
}

impl End {
    fn new(outcome: Outcome, cause: Cause, message: impl Into<Message>) -> Self {
        Self { outcome, cause, message: message.into(), logs: Message::default() }
    }

    fn not_started(cause: Cause, message: impl Into<Message>) -> Self {
        Self::new(Outcome::NotStarted, cause, message)
    }

    pub fn failed(cause: Cause, message: impl Into<Message>) -> Self {
        Self::new(Outcome::Failed, cause, message)
    }

    fn canceled() -> Self {
        Self::not_started(Cause::Canceled, "canceled")
    }

    fn exited(code: i32) -> Self {
        let outcome = if code == 0 { Outcome::Succeeded } else { Outcome::Failed };
        Self::new(outcome, Cause::Exited(code), format!("exit code {code}"))
    }

    /// Something else went wrong after the command had ended.
    fn then(self, failure: Self) -> Self {
        Self { logs: self.logs, ..failure }
    }

    #[cfg(test)]
    fn test(outcome: Outcome) -> Self {
        Self::new(outcome, Cause::Other, "")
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
            "conflicting records for job {}. {OLD_COPY}",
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

const REJOIN: &str = "The server cannot confirm a drain for a removed worker. Press Ctrl-C in the foreground worker terminal. \
    Running jobs continue. For a service, let jobs finish before running systemctl --user stop podly-worker.service. \
    With the original PODLY_STATE_DIR, run podly cluster join --no-start with a new invitation, then run podly worker start";

/// The one thing that can break the rules from outside.
const OLD_COPY: &str =
    "A server or worker state directory may have been restored from a copy or shared between instances";

fn agree<T: PartialEq>(a: Option<&T>, b: Option<&T>) -> bool {
    a.is_none() || b.is_none() || a == b
}

/// A job ID becomes part of paths and container names, on every machine.
fn check_id(id: &str) -> Result<()> {
    let plain = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-';
    ensure!(
        (1..=64).contains(&id.len()) && id.bytes().all(plain) && !id.starts_with('-'),
        "invalid job ID. Use 1 to 64 lowercase ASCII letters, digits or hyphens. The first character cannot be a hyphen"
    );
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
    getrandom::fill(&mut bytes).map_err(|e| anyhow::anyhow!("cannot generate a random token: {e}"))?;
    Ok(hex(&bytes))
}

/// Tests end the process here, as a crash would. Release builds do nothing.
fn step(name: &str) {
    if cfg!(debug_assertions) && std::env::var("PODLY_CRASH").is_ok_and(|at| at == name) {
        std::process::abort();
    }
}
