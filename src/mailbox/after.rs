//! Jobs that run after others, and get files that those wrote.
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
};

use anyhow::{Context, Result, bail, ensure};

use super::{Mailbox, TaskSpec, inputs::seal_copy, validate_id, validate_rel_path};

/// One `--after`, written `ID`, `ID/FILE` or `ID/FILE:NAME`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct After {
    pub job: String,
    /// A file or folder, relative to the job's ./output/.
    pub file: Option<String>,
    name: Option<String>,
}

impl After {
    /// IDs never contain a slash, so this is clear. A colon after the ID would
    /// not work in zsh, which reads `$id:app` as an instruction to change `$id`.
    pub(crate) fn parse(text: &str) -> Result<Self> {
        let expected = || format!("`--after {text}` must be ID, ID/FILE or ID/FILE:NAME");
        let (job, rest) = text.split_once('/').map_or((text, None), |(job, rest)| (job, Some(rest)));
        if let Some((job, _)) = job.split_once(':') {
            let file = text.get(job.len() + 1..).unwrap_or_default();
            bail!("{}. Did you mean `--after {job}/{file}`?", expected());
        }
        validate_id(job).with_context(expected)?;
        let (file, name) = match rest {
            None => (None, None),
            Some(rest) => rest.split_once(':').map_or((Some(rest), None), |(file, name)| (Some(file), Some(name))),
        };
        let file = file.map(|file| file.trim_end_matches('/'));
        if let Some(file) = file {
            validate_rel_path(file).with_context(expected)?;
            if let Some(short) = file.strip_prefix("output/") {
                bail!("files are named relative to ./output/, so write `--after {job}/{short}`");
            }
        }
        if let Some(name) = name {
            ensure!(!name.contains(['/', ':']), expected());
            validate_rel_path(name).with_context(expected)?;
        }
        Ok(Self { job: job.into(), file: file.map(Into::into), name: name.map(Into::into) })
    }

    /// The name of its files under input/.
    pub(crate) fn target(&self) -> Option<&str> {
        self.name.as_deref().or_else(|| self.file.as_deref()?.rsplit('/').next())
    }

    /// Which of these files it asks for, with their paths below the target.
    fn select<'a>(&self, files: &'a [String]) -> Vec<(&'a str, &'a str)> {
        let Some(wanted) = &self.file else { return Vec::new() };
        let below = |file: &'a String| match file.strip_prefix(wanted.as_str())? {
            "" => Some((file.as_str(), "")),
            rest => Some((file.as_str(), rest.strip_prefix('/')?)),
        };
        files.iter().filter_map(below).collect()
    }

    /// The files are known once the job has succeeded.
    pub(crate) fn check(&self, id: &str, files: &[String]) -> Result<()> {
        let Some(wanted) = &self.file else { return Ok(()) };
        let some = files.iter().take(5).map(String::as_str).collect::<Vec<_>>().join(", ");
        let more = if files.len() > 5 { ", …" } else { "" };
        let has = if files.is_empty() { "no output files at all".into() } else { format!("only {some}{more}") };
        ensure!(!self.select(files).is_empty(), "job `{id}` has no output `{wanted}`, {has}");
        Ok(())
    }
}

impl TaskSpec {
    pub(crate) fn needs(&self) -> Result<Vec<After>> {
        self.after.iter().map(|text| After::parse(text)).collect()
    }

    /// What the schedule has to know. Submitting has checked the syntax.
    pub(crate) fn needed_jobs(&self) -> BTreeMap<String, bool> {
        let mut jobs = BTreeMap::new();
        for need in self.needs().unwrap_or_default() {
            *jobs.entry(need.job).or_default() |= need.file.is_some();
        }
        jobs
    }

    /// Files from everywhere end up in one folder.
    pub(crate) fn check_input_names<'a>(&self, inputs: impl Iterator<Item = &'a str>) -> Result<()> {
        let mut names: BTreeSet<_> = inputs.map(ToOwned::to_owned).collect();
        for need in self.needs()? {
            let Some(name) = need.target() else { continue };
            ensure!(
                names.insert(name.into()),
                "two files would become input/{name}. Give this one another name with `--after {}/{}:NAME`",
                need.job,
                need.file.as_deref().unwrap_or_default()
            );
        }
        Ok(())
    }
}

/// Copy what a job asked for from the jobs before it, all of which succeeded.
pub(crate) fn stage(
    mailbox: &Mailbox,
    spec: &TaskSpec,
    work: &Path,
    check: &mut impl FnMut() -> Result<()>,
) -> Result<()> {
    let mut buffer = vec![0; 128 * 1024];
    for need in spec.needs()? {
        let Some(target) = need.target() else { continue };
        let id = mailbox.latest(&need.job)?.with_context(|| format!("job `{}` is not visible", need.job))?;
        let result = mailbox.read_task_result(&id)?.with_context(|| format!("job `{id}` has no visible result"))?;
        // The result names every file. A folder listing could be out of date.
        need.check(&id, &result.output_files)?;
        let output = mailbox.output_dir(&id)?.context("missing delivery")?;
        let gone = || format!("cannot copy the output of job `{id}`. Maybe `podly cluster cleanup` deleted it");
        let root = output.canonicalize().with_context(gone)?;
        for (file, below) in need.select(&result.output_files) {
            check()?;
            let source = root.join(file).canonicalize().with_context(gone)?;
            ensure!(source.starts_with(&root), "output `{file}` of job `{id}` is a link to somewhere else");
            let mut dest = work.join("input").join(target);
            if !below.is_empty() {
                dest.push(below);
            }
            fs::create_dir_all(dest.parent().context("missing input folder")?)?;
            seal_copy(&source, &dest, &mut buffer, check).with_context(gone)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn after_names_a_job_a_file_and_a_new_name() {
        let parse =
            |text: &str| After::parse(text).map(|a| (a.job.clone(), a.file.clone(), a.target().map(String::from)));
        let some = |text: &str| Some(text.to_owned());
        assert_eq!(parse("a").unwrap(), ("a".into(), None, None));
        assert_eq!(parse("a/bin/app").unwrap(), ("a".into(), some("bin/app"), some("app")));
        assert_eq!(parse("a/bin/").unwrap(), ("a".into(), some("bin"), some("bin")));
        assert_eq!(parse("a/bin/app:app-arm").unwrap(), ("a".into(), some("bin/app"), some("app-arm")));
        for bad in ["", "/app", "a/", "a//b", "a/b:", "a/b:c:d", "a//etc", "a/../b", "a/b:c/d", "a/b:..", ".a/b"] {
            assert!(parse(bad).is_err(), "{bad}");
        }
        assert!(parse("a/output/app").unwrap_err().to_string().contains("--after a/app"));
        assert!(parse("a:bin/app").unwrap_err().to_string().contains("mean `--after a/bin/app`"));
    }

    #[test]
    fn a_folder_means_everything_in_it_and_clashes_are_refused() {
        let files = ["app", "bin/x", "bin/sub/y", "binary"].map(String::from);
        let select = |text: &str| After::parse(text).unwrap().select(&files);
        assert_eq!(select("a/bin"), [("bin/x", "x"), ("bin/sub/y", "sub/y")]);
        assert_eq!(select("a/app"), [("app", "")]);
        let missing = After::parse("a/ap").unwrap().check("a", &files).unwrap_err().to_string();
        assert!(missing.contains("no output `ap`, only app, bin/x"), "{missing}");
        assert!(After::parse("a").unwrap().check("a", &[]).is_ok());

        let names = |after: &[&str], inputs: &[&str]| {
            let after = after.iter().map(ToString::to_string).collect();
            TaskSpec { after, ..TaskSpec::default() }.check_input_names(inputs.iter().copied())
        };
        assert!(names(&["a/app", "b/app:app-b", "a", "b"], &["data"]).is_ok());
        let clash = names(&["a/app", "b/bin/app"], &[]).unwrap_err().to_string();
        assert!(clash.contains("input/app") && clash.contains("--after b/bin/app:NAME"), "{clash}");
        assert!(names(&["a/app"], &["app"]).is_err());
        let spec = TaskSpec { after: vec!["a".into(), "b/x".into(), "a/y".into()], ..TaskSpec::default() };
        assert_eq!(spec.needed_jobs(), [("a".into(), true), ("b".into(), true)].into());
    }
}
