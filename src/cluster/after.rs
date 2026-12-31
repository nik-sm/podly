//! A dependency names an upstream job and, optionally, a result relative to output/.
use std::{collections::BTreeSet, str::FromStr};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};

use super::{
    check_id,
    files::{Entry, Tree, stays_inside},
};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(try_from = "String", into = "String")]
pub struct After {
    pub job: String,
    file: Option<String>,
    name: Option<String>,
}

pub fn relative(path: &str) -> bool {
    path.split('/').all(|part| !matches!(part, "" | "." | "..") && !part.contains([':', '\0']))
}

pub(super) fn output_hint(path: &str) -> String {
    path.strip_prefix("output/")
        .map(|relative| format!(". Paths start inside output/. For {path}, select {relative}"))
        .unwrap_or_default()
}

impl FromStr for After {
    type Err = anyhow::Error;
    fn from_str(text: &str) -> Result<Self> {
        let (job, rest) = text.split_once('/').map_or((text, None), |(job, rest)| (job, Some(rest)));
        check_id(job).context("expected --after ID, ID/PATH or ID/PATH:NAME")?;
        let (file, name) = match rest {
            None => (None, None),
            Some(rest) => {
                let (file, name) = rest.split_once(':').map_or((rest, None), |(file, name)| (file, Some(name)));
                let file = file.trim_start_matches("./").trim_end_matches('/');
                ensure!(relative(file), "name a path relative to output/ for --after");
                ensure!(
                    name.is_none_or(|n| relative(n) && !n.contains('/')),
                    "--after requires a single input name after the colon, without directory components"
                );
                (Some(file.to_owned()), name.map(str::to_owned))
            }
        };
        Ok(Self { job: job.to_owned(), file, name })
    }
}

impl TryFrom<String> for After {
    type Error = anyhow::Error;
    fn try_from(text: String) -> Result<Self> {
        text.parse()
    }
}
impl From<After> for String {
    fn from(a: After) -> Self {
        let mut text = a.job;
        if let Some(file) = a.file {
            text.push('/');
            text += &file;
        }
        if let Some(name) = a.name {
            text.push(':');
            text += &name;
        }
        text
    }
}

impl After {
    pub fn target(&self) -> Option<&str> {
        self.name.as_deref().or_else(|| self.file.as_deref()?.rsplit('/').next())
    }

    /// Select only the requested subtree. A link must still point inside
    /// the selection after the worker has moved and possibly renamed it.
    pub fn select(&self, producer: &str, source: &Tree, inputs: &mut Tree) -> Result<()> {
        let (Some(path), Some(name)) = (&self.file, self.target()) else { return Ok(()) };
        if !source.0.contains_key(path) {
            let hint = output_hint(path);
            if producer != self.job {
                anyhow::bail!("job {producer} replaced {} and has no output {path}{hint}", self.job);
            }
            anyhow::bail!("job {producer} has no output {path}{hint}");
        }
        inputs.0.insert("input".into(), Entry::Folder);
        for (from, entry) in &source.0 {
            let Some(rest) = from.strip_prefix(path) else { continue };
            if !rest.is_empty() && !rest.starts_with('/') {
                continue;
            }
            if let Entry::Link(to) = entry {
                ensure!(
                    !rest.is_empty() && stays_inside(rest.trim_start_matches('/'), to),
                    "link {from} points outside the selected files. Select a directory containing the link and its target"
                );
            }
            let dest = format!("input/{name}{rest}");
            ensure!(inputs.0.insert(dest.clone(), entry.clone()).is_none(), "two inputs at {dest}");
        }
        Ok(())
    }
}

pub fn check_names(after: &[After], tree: &Tree) -> Result<()> {
    let mut names = BTreeSet::new();
    for name in after.iter().filter_map(After::target) {
        ensure!(
            names.insert(name) && !tree.0.contains_key(&format!("input/{name}")),
            "two inputs named {name}. Rename one with --after ID/PATH:NAME"
        );
    }
    Ok(())
}

#[test]
fn paths_and_names_are_unambiguous() {
    for bad in ["", "id/../x", "id//x", "id/x:dir/y", "id/x:", "id/x:..", "id/a:x:y"] {
        assert!(bad.parse::<After>().is_err(), "{bad}");
    }
    assert_eq!("id/./output/x".parse::<After>().unwrap(), "id/output/x".parse().unwrap());
    let dep: After = "one/app/bin:renamed".parse().unwrap();
    assert_eq!(dep.target(), Some("renamed"));
    assert_eq!(String::from(dep.clone()), "one/app/bin:renamed");
    assert!(check_names(&[dep, "two/renamed".parse().unwrap()], &Tree::default()).is_err());
    let mut source = Tree::default();
    source.0.insert("a".into(), Entry::Folder);
    source.0.insert("a/link".into(), Entry::Link("../secret".into()));
    let directory: After = "one/a".parse().unwrap();
    assert!(directory.select("one", &source, &mut Tree::default()).is_err());
}

use super::{Job, Outcome, Server, container::Spec, files::Content, serve::Worker};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum Pending {
    Preferred(String),
    Waiting(String),
    Unmatched { job: String, requested: Option<String> },
    Blocked(String),
    Removed(String),
}

impl Pending {
    pub fn blocker(&self) -> Option<String> {
        match self {
            Self::Blocked(id) => Some(format!("blocked by {id}")),
            Self::Removed(id) => {
                Some(format!("blocked by {id}. The assigned worker was removed. Resubmit {id} to continue"))
            }
            Self::Preferred(_) | Self::Waiting(_) | Self::Unmatched { .. } => None,
        }
    }
}

/// What one producer means for a job that needs it.
enum Supply {
    Ready,
    Waiting,
    Blocked(Pending),
}

impl Server {
    pub fn latest(&self, id: &str) -> Result<Job> {
        use rusqlite::OptionalExtension;
        let mut next = id.to_string();
        let mut query = self.store.0.prepare_cached("SELECT new FROM replacements WHERE old=?")?;
        while let Some(new) = query.query_row([&next], |row| row.get(0)).optional()? {
            next = new;
        }
        self.store.get(&next)?.with_context(|| format!("unknown upstream job {next}"))
    }

    fn supply(&self, need: &After, producer: &Job) -> Result<Supply> {
        let id = || producer.id.clone();
        if self.invalidated(&producer.id)? {
            return Ok(Supply::Blocked(Pending::Removed(id())));
        }
        Ok(match producer.end.as_ref().map(|end| end.outcome) {
            Some(Outcome::Succeeded) if need.target().is_none() => Supply::Ready,
            Some(Outcome::Succeeded) => match self.results(&producer.id)? {
                Some(results) if results.list.is_some() => Supply::Ready,
                Some(_) => Supply::Blocked(Pending::Blocked(id())),
                None => Supply::Waiting,
            },
            None if !self.lost(producer)? => Supply::Waiting,
            _ => Supply::Blocked(Pending::Blocked(id())),
        })
    }

    /// Whether a job has all that it needs. The scheduler asks this for every
    /// queued job, so it looks no further than the direct producers.
    pub(super) fn ready(&self, after: &[After]) -> Result<bool> {
        for need in after {
            if !matches!(self.supply(need, &self.latest(&need.job)?)?, Supply::Ready) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Walk all unfinished predecessors so a distant failure is visible immediately.
    pub fn pending(&self, after: &[After], replacing: Option<&str>) -> Result<Option<Pending>> {
        self.dependencies(after, replacing, None)
    }

    /// Only status supplies a worker snapshot. A missing match changes the
    /// explanation of a wait, never whether a job is ready.
    pub(super) fn dependencies(
        &self,
        after: &[After],
        replacing: Option<&str>,
        workers: Option<&[Worker]>,
    ) -> Result<Option<Pending>> {
        let mut stack = after.to_vec();
        let mut seen = BTreeSet::new();
        let mut waiting = None;
        let mut unmatched = None;
        let mut blocked = None;
        while let Some(need) = stack.pop() {
            let job = self.latest(&need.job)?;
            // A grant fixes the producers. A canceled queue entry still
            // follows replacements, so a cycle can pass through it.
            if let Some(old) = replacing {
                ensure!(job.id != old, "replacement would create a dependency loop");
                if job.worker.is_none() && seen.insert(job.id) && !job.spec.is_empty() {
                    stack.extend(serde_json::from_str::<Spec>(&job.spec)?.after);
                }
                continue;
            }
            match self.supply(&need, &job)? {
                Supply::Ready => continue,
                Supply::Blocked(why) => {
                    blocked = Some(why);
                    continue;
                }
                Supply::Waiting => {}
            }
            if !seen.insert(job.id.clone()) {
                continue;
            }
            waiting = Some(job.id.clone());
            // A granted job already received its producers. A successor can
            // lack the history that made those producers eligible.
            if job.worker.is_none() && !job.spec.is_empty() {
                let spec: Spec = serde_json::from_str(&job.spec)?;
                if workers.is_some_and(|workers| !workers.iter().any(|w| w.matches(&spec.resources))) {
                    // Prefer a leaf, breaking ties by ID regardless of --after order.
                    let candidate = (!spec.after.is_empty(), job.id, spec.resources.worker);
                    unmatched = Some(match unmatched {
                        None => candidate,
                        Some(previous) => candidate.min(previous),
                    });
                }
                stack.extend(spec.after);
            }
        }
        Ok(blocked
            .or_else(|| unmatched.map(|(_, job, requested)| Pending::Unmatched { job, requested }))
            .or_else(|| waiting.map(Pending::Waiting)))
    }

    /// Queued jobs follow replacements. A grant fixes the producer even
    /// when a successor server lacks the full replacement history.
    pub(super) fn producer(&self, job: &Job, index: usize, requested: &str) -> Result<String> {
        if let Some(id) = job.producers.get(index) {
            return Ok(id.clone());
        }
        Ok(self.latest(requested)?.id)
    }

    pub fn sources(&self, id: &str) -> Result<Vec<(String, Content)>> {
        let job = self.store.get(id)?.with_context(|| format!("unknown job {id}"))?;
        let spec: Spec = serde_json::from_str(&job.spec)?;
        spec.after
            .iter()
            .enumerate()
            .filter(|(_, dep)| dep.target().is_some())
            .map(|(index, dep)| {
                let upstream = self.producer(&job, index, &dep.job)?;
                let list = self
                    .results(&upstream)?
                    .and_then(|r| r.list)
                    .with_context(|| format!("missing results of {upstream}"))?;
                Ok((upstream, list))
            })
            .collect()
    }

    /// Whether nobody needs the files of a job that is over any more.
    pub fn check_cleanup(&self, known: &Job) -> Result<()> {
        let id = &known.id;
        let ran = known.end.as_ref().is_none_or(|end| end.outcome != Outcome::NotStarted);
        ensure!(
            !ran || self.results(id)?.is_some() || !self.has_owner(known)?,
            "job {id} has ended but the worker has not finished sending logs and results. Retry cleanup after delivery"
        );
        for job in self.store.open_jobs()? {
            if job.server != self.id || job.canceled || job.spec.is_empty() {
                continue;
            }
            for (index, dep) in serde_json::from_str::<Spec>(&job.spec)?.after.iter().enumerate() {
                if dep.target().is_some() && self.producer(&job, index, &dep.job)? == *id {
                    anyhow::bail!("job {} still needs output files from job {id}", job.id)
                }
            }
        }
        Ok(())
    }
}

impl Server {
    pub fn replaceable(&self, replaces: &str, spec: &Spec) -> Result<Job> {
        let old = self.latest(replaces)?;
        ensure!(old.id == replaces, "{replaces} was already replaced by {}", old.id);
        let queued = self.waits(&old);
        let eligible = match &old.end {
            Some(end) => end.outcome != Outcome::Succeeded || self.invalidated(replaces)?,
            None => queued || self.lost(&old)?,
        };
        ensure!(eligible, "cannot replace a running or successful job");
        ensure!(!old.project.is_empty() || !old.spec.is_empty(), "the original project is unknown for {replaces}");
        ensure!(spec.project == old.project, "run podly cluster resubmit from the same project as job {replaces}");
        self.pending(&spec.after, Some(replaces))?;
        Ok(old)
    }

    /// Commit the old job's end, replacement and place with the new job.
    /// A grant competing with this request takes the same server lock.
    pub fn replace(&mut self, server: &str, id: &str, replaces: &str, spec: &Spec) -> Result<()> {
        check_id(id)?;
        ensure!(server == self.id, "job {id} belongs to another server");
        let encoded = serde_json::to_string(spec)?;
        if self.store.get(id)?.is_some() {
            return self.submit(server, id, &encoded);
        }
        let mut old = self.replaceable(replaces, spec)?;
        let queued = self.waits(&old);
        let new = Job {
            project: spec.project.clone(),
            producers: vec![],
            id: id.into(),
            server: server.into(),
            spec: encoded,
            canceled: false,
            worker: None,
            end: None,
            devices: vec![],
        };
        self.store.together(|store| {
            if queued {
                old.end = Some(super::End::not_started(super::Cause::Replaced, "replaced"));
                store.put(&old)?;
            } else if old.end.is_none() {
                // A recovered queue entry can predate the assignment. Keep
                // cancellation even if the server does not know the worker yet.
                old.canceled = true;
                store.put(&old)?;
            }
            store.put(&new)?;
            let before = if queued { replaces } else { id };
            store.0.execute(
                "INSERT INTO replacements SELECT ?1,?2,
                coalesce((SELECT place FROM replacements WHERE new=?3),rowid) FROM jobs WHERE id=?3",
                rusqlite::params![replaces, id, before],
            )?;
            Ok(())
        })
    }

    /// Page by submission number. A grant or cancellation changes the display
    /// order, but must never move an unseen job behind the cursor.
    pub fn overview(&self, project: Option<&str>, after: i64) -> Result<(Vec<Job>, i64)> {
        let mut jobs = self.store.select(
            r#"WHERE jobs.rowid > ?2 AND jobs.id IN (
                SELECT id FROM jobs WHERE "end" IS NULL AND rowid > ?2 AND (?1 IS NULL OR project=?1)
                UNION ALL SELECT job FROM (
                    SELECT f.job FROM finished f JOIN jobs j ON j.id=f.job
                    WHERE (?1 IS NULL OR j.project=?1) ORDER BY f.rowid DESC LIMIT 10
                )
            ) ORDER BY jobs.rowid LIMIT 51"#,
            rusqlite::params![project, after],
        )?;
        let mut next = after;
        if super::store::page(&mut jobs) {
            let last = jobs.last().context("missing last job on a full page")?;
            next = self.store.0.query_row("SELECT rowid FROM jobs WHERE id=?", [&last.id], |r| r.get(0))?;
        }
        Ok((jobs, next))
    }

    pub fn queue(&self) -> Result<Vec<Job>> {
        self.store.select(
            r#"WHERE "end" IS NULL ORDER BY
            coalesce((SELECT place FROM replacements WHERE new=jobs.id),rowid)"#,
            [],
        )
    }
}

#[test]
fn selection_includes_the_exact_root_and_only_descendants() -> Result<()> {
    let mut tree = Tree::default();
    for name in ["one", "one/sub", "one-other", "one2", "two"] {
        tree.0.insert(name.into(), Entry::Folder);
    }
    tree.0.insert("one/link".into(), Entry::Link("sub".into()));
    let mut inputs = Tree::default();
    let dep: After = "build/one:bundle".parse()?;
    dep.select("one", &tree, &mut inputs)?;
    assert_eq!(
        inputs.0.keys().map(String::as_str).collect::<Vec<_>>(),
        ["input", "input/bundle", "input/bundle/link", "input/bundle/sub"]
    );
    assert!(check_names(std::slice::from_ref(&dep), &inputs).is_err());
    assert!(dep.select("one", &tree, &mut inputs).is_err());
    let absent = "build/absent".parse::<After>()?;
    for (producer, expected) in
        [("build", "job build has no output absent"), ("one", "job one replaced build and has no output absent")]
    {
        let error = absent.select(producer, &tree, &mut Tree::default()).unwrap_err();
        assert_eq!(error.to_string(), expected);
    }
    let prefixed = "build/output/one/sub".parse::<After>()?;
    let hint = prefixed.select("build", &tree, &mut Tree::default()).unwrap_err().to_string();
    assert!(hint.contains("For output/one/sub, select one/sub"), "{hint}");
    assert!("build/one/link".parse::<After>()?.select("one", &tree, &mut Tree::default()).is_err());
    let mut empty = Tree::default();
    "build".parse::<After>()?.select("one", &tree, &mut empty)?;
    assert!(empty.0.is_empty());
    assert_eq!("build/sub/app".parse::<After>()?.target(), Some("app"));
    for path in ["a:b", "a/../file", "./hi", "/root", "a\0b", "a//b", ""] {
        assert!(!relative(path), "{path:?}");
    }
    Ok(())
}
