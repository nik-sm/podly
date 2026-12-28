//! Submit new jobs, and new jobs that replace earlier ones.
use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, bail, ensure};
use clap::Args;
use serde::Serialize;

use super::{
    INLINE, Scheduling, WaitOptions, cluster_wait, describe, mode_str, parse_seconds, require_mailbox, spec,
    task_argument,
};
use crate::{
    config::resolve_submit_defaults,
    mailbox::{
        Mailbox, TaskSpec,
        inputs::{self, Sources, WorktreeSource},
        validate_id,
        worktree::Worktree,
    },
    output::{heading, hint, notice, plain, print_json},
};

#[derive(Debug, Clone, Default, Args)]
pub struct JobArgs {
    /// JSON overrides for project defaults (flags take priority)
    #[arg(long, value_name = "FILE", help_heading = "Job Input")]
    pub spec: Option<PathBuf>,
    /// Bash command to run
    #[arg(long, value_name = "SHELL_CMD", conflicts_with = "script", help_heading = "Job Input")]
    pub cmd: Option<String>,
    /// Script to run. Its #! line names the program (default: bash)
    #[arg(value_name = "SCRIPT", help_heading = "Job Input")]
    pub script: Option<PathBuf>,
    /// Job name (default: from the script or command)
    #[arg(long, value_name = "NAME", help_heading = "Job Input")]
    pub name: Option<String>,
    /// Copy a git folder to ./worktree/, with uncommitted and new files, without ignored files
    #[arg(long, value_name = "DIR", help_heading = "Job Input")]
    pub worktree: Option<PathBuf>,
    /// Leave out a file or folder of the --worktree folder (repeatable)
    #[arg(long, value_name = "PATH", requires = "worktree", help_heading = "Job Input")]
    pub exclude: Vec<PathBuf>,
    /// Copy a file or folder to ./input/<basename> (repeatable)
    #[arg(long = "input", value_name = "PATH", help_heading = "Job Input")]
    pub inputs: Vec<PathBuf>,
    /// Start after job ID has succeeded. Copy FILE from the ./output/ of job ID
    /// to ./input/, or to ./input/NAME (repeatable)
    #[arg(long, value_name = "ID[/FILE[:NAME]]", help_heading = "Job Input")]
    pub after: Vec<String>,
    /// Set an environment variable (repeatable)
    #[arg(short = 'e', long = "env", value_name = "KEY=VALUE", help_heading = "Job Input")]
    pub envs: Vec<String>,
    /// Run only on this worker
    #[arg(long, value_name = "NAME", help_heading = "Resources & Placement")]
    pub worker: Option<String>,
    /// Logical CPUs to reserve on the worker (default: 1)
    #[arg(long, value_name = "N", help_heading = "Resources & Placement")]
    pub cpus: Option<u32>,
    /// RAM in GB to reserve on the worker (default: 4)
    #[arg(long, value_name = "GB", help_heading = "Resources & Placement")]
    pub ram_gb: Option<u64>,
    /// Exclusive GPUs to reserve (default: 0)
    #[arg(long, value_name = "N", help_heading = "Resources & Placement")]
    pub gpus: Option<u32>,
    /// Local scratch space to reserve in GB (default: 1)
    #[arg(long, value_name = "GB", help_heading = "Resources & Placement")]
    pub disk_gb: Option<u64>,
    /// Reserve the worker's single nested Podman slot alongside ordinary jobs
    #[arg(long, help_heading = "Resources & Placement")]
    pub nested_podman: bool,
    /// Run alone on the worker
    #[arg(long, help_heading = "Resources & Placement")]
    pub exclusive: bool,
    /// Required worker capability tag (repeatable)
    #[arg(long = "tag", value_name = "TAG", help_heading = "Resources & Placement")]
    pub tags: Vec<String>,
    /// Copy a path under /shared-data (repeatable)
    #[arg(long, value_name = "REL_PATH", help_heading = "Data & Limits")]
    pub shared_data: Vec<String>,
    /// Require a file in ./output/ (repeatable)
    #[arg(long = "require-output", value_name = "REL_PATH", help_heading = "Data & Limits")]
    pub required_files: Vec<String>,
    /// Stop the job after this long, such as 90s, 30m or 4h (default: 4h)
    #[arg(long, value_name = "TIME", value_parser = parse_seconds, help_heading = "Data & Limits")]
    pub time_limit: Option<u64>,
}

#[derive(Debug, Clone, Default, Args)]
pub struct LaunchArgs {
    /// Show matching workers, reasons to wait and the files to send, without submitting the job
    #[arg(long, conflicts_with = "wait", help_heading = "Execution & Output")]
    pub dry_run: bool,
    /// Submit even if no online worker matches or an upstream job (--after) did not succeed
    #[arg(long, help_heading = "Execution & Output")]
    pub force: bool,
    /// Wait for the job to finish
    #[arg(long, help_heading = "Execution & Output")]
    pub wait: bool,
    /// With --wait, give up after this long, such as 10m. The job continues
    #[arg(long, requires = "wait", value_name = "TIME", value_parser = parse_seconds, help_heading = "Execution & Output")]
    pub timeout: Option<u64>,
    /// Print only the job ID
    #[arg(short = 'q', long, conflicts_with_all = ["wait", "json", "dry_run"], help_heading = "Execution & Output")]
    pub quiet: bool,
    /// Emit structured JSON output
    #[arg(long, help_heading = "Execution & Output")]
    pub json: bool,
}

#[derive(Debug, Clone, Default, Args)]
#[command(group(clap::ArgGroup::new("source").required(true).args(["cmd", "script"])))]
pub struct SubmitArgs {
    #[command(flatten)]
    pub job: JobArgs,
    #[command(flatten)]
    pub launch: LaunchArgs,
}

#[derive(Debug, Clone, Default, Args)]
pub struct ResubmitArgs {
    /// Job that has not started or did not succeed
    #[arg(value_name = "ID")]
    pub task_id: String,
    #[command(flatten)]
    pub job: JobArgs,
    #[command(flatten)]
    pub launch: LaunchArgs,
}

/// Catch a script that Bash would run by mistake.
fn check_script(path: &Path, script: &[u8]) -> Result<()> {
    let first = script.split(|b| *b == b'\n').next().unwrap_or_default();
    ensure!(
        !first.ends_with(b"\r"),
        "{} has Windows line endings. Convert it, for example with dos2unix",
        path.display()
    );
    let kind = path.extension().and_then(|e| e.to_str()).unwrap_or("sh");
    if !first.starts_with(b"#!") && !matches!(kind, "sh" | "bash") {
        let example = if kind == "py" { "#!/usr/bin/env python3" } else { "#!/usr/bin/env PROGRAM" };
        bail!("{} needs a first line that names its program, such as `{example}`", path.display());
    }
    ensure!(
        !script.contains(&0),
        "{} is a binary, not a script. Use --input for it and --cmd to run it",
        path.display()
    );
    Ok(())
}

/// A job in the making. Options change what was there before.
struct Draft {
    spec: TaskSpec,
    script: Vec<u8>,
    sources: Sources,
}

impl Draft {
    /// Priority: CLI args > `--spec` JSON > what was there before.
    fn apply(&mut self, mailbox: &Mailbox, args: JobArgs) -> Result<()> {
        let Self { spec, script, sources } = self;
        if let Some(path) = args.spec {
            let json = fs::read(&path).with_context(|| format!("read job spec {}", path.display()))?;
            *spec = spec::apply(spec.clone(), &json).with_context(|| format!("invalid job spec {}", path.display()))?;
        }
        if let Some(cmd) = &args.cmd {
            ensure!(!cmd.trim().is_empty(), "--cmd needs a command");
            *script = format!("{INLINE}{cmd}\n").into_bytes();
            spec.script.clear();
        } else if let Some(path) = &args.script {
            *script = fs::read(path).with_context(|| {
                let command = path.to_string_lossy().contains(char::is_whitespace) && !path.exists();
                let hint = if command { " (to run a command, use `--cmd`)" } else { "" };
                format!("cannot read the script `{}`{hint}", path.display())
            })?;
            check_script(path, script)?;
            spec.script = path.file_name().unwrap_or_default().to_string_lossy().into_owned();
        }
        spec.name = args.name.unwrap_or(std::mem::take(&mut spec.name));
        if spec.name.is_empty() {
            // Its own first line tells more than a made-up name.
            let line = args.cmd.iter().flat_map(|c| c.lines()).find(|l| !l.trim().is_empty());
            spec.name = line.unwrap_or("task").trim().into();
        }
        spec.target_worker = args.worker.or(spec.target_worker.take());
        spec.resources.cpus = args.cpus.unwrap_or(spec.resources.cpus);
        spec.resources.ram_gb = args.ram_gb.unwrap_or(spec.resources.ram_gb);
        spec.resources.gpus = args.gpus.unwrap_or(spec.resources.gpus);
        spec.resources.disk_gb = args.disk_gb.unwrap_or(spec.resources.disk_gb);
        spec.resources.exclusive |= args.exclusive;
        spec.resources.nested_podman |= args.nested_podman;
        if !args.tags.is_empty() {
            spec.resources.require_tags = args.tags;
        }
        if !args.after.is_empty() {
            spec.after = args.after;
        }
        spec.time_limit_sec = args.time_limit.unwrap_or(spec.time_limit_sec);
        for (list, more) in
            [(&mut spec.shared_data, args.shared_data), (&mut spec.outputs.required_files, args.required_files)]
        {
            let new: Vec<_> = more.into_iter().filter(|item| !list.contains(item)).collect();
            list.extend(new);
        }
        for pair in args.envs {
            let Some((k, v)) = pair.split_once('=') else {
                bail!("--env expects KEY=VALUE, got `{pair}`");
            };
            spec.env.insert(k.into(), v.into());
        }
        let mut names = BTreeSet::new();
        for src in args.inputs {
            let name = input_name(&src)?;
            ensure!(
                src.is_file() || src.is_dir(),
                "--input must name an existing file or directory: {}",
                src.display()
            );
            ensure!(names.insert(name.clone()), "duplicate --input basename: {}", name.display());
            // A new file takes the place of an earlier one with the same name.
            sources.inputs.retain(|(_, old)| *old != name);
            sources.inputs.push((src, name));
        }
        if let Some(dir) = args.worktree {
            sources.worktree = Some(WorktreeSource::Folder(Worktree::read(&dir, &args.exclude, mailbox.root())?));
        }
        Ok(())
    }
}

/// The project folder, with its path on the host. It tells the jobs of several
/// people and agents apart.
pub(super) fn submitted_from(cwd: &Path) -> String {
    let here = cwd.canonicalize().unwrap_or_else(|_| cwd.into());
    let project = here.ancestors().find(|dir| dir.join(".git").exists() || dir.join(".podly").exists());
    let path = project.unwrap_or(&here);
    let inside = std::env::var_os("PODLY_SANDBOX").is_some_and(|value| value == "1");
    let path = path.strip_prefix("/workspaces").ok().filter(|_| inside).map_or(path.into(), |p| Path::new("/").join(p));
    path.to_string_lossy().into_owned()
}

/// Such as `.`, which has a name of its own only as a full path.
fn input_name(src: &Path) -> Result<PathBuf> {
    let full = src.canonicalize().unwrap_or_default();
    let name = src.file_name().or(full.file_name()).map(PathBuf::from);
    name.with_context(|| format!("invalid --input path {}", src.display()))
}

pub fn cluster_submit(mailbox: &Mailbox, cwd: &Path, args: SubmitArgs) -> Result<i32> {
    let SubmitArgs { job, launch: options } = args;
    let mut spec = resolve_submit_defaults(cwd)?;
    spec.name = job.script.as_deref().and_then(Path::file_stem).unwrap_or_default().to_string_lossy().into_owned();
    ensure!(job.cmd.is_some() || job.script.is_some(), "provide a job script (`./run.sh`) or `--cmd '...'`");
    spec.submitted_from = submitted_from(cwd);
    let mut draft = Draft { spec, script: Vec::new(), sources: Sources::default() };
    let command = job.cmd.clone();
    draft.apply(mailbox, job)?;
    launch(mailbox, &draft, command.as_deref(), &options, None)
}

/// Submit a new job that replaces an earlier one.
pub fn cluster_resubmit(mailbox: &Mailbox, cwd: &Path, args: ResubmitArgs) -> Result<i32> {
    let ResubmitArgs { task_id: id, job, launch: options } = args;
    validate_id(&id)?;
    let mut spec = mailbox.read_task_spec(&id)?.with_context(|| format!("job `{id}` not found"))?;
    // Before anything is copied. The schedule decides again at the end.
    mailbox.check_replaceable(&id, &TaskSpec { after: Vec::new(), ..spec.clone() })?;
    let names = job.inputs.iter().map(|src| input_name(src)).collect::<Result<BTreeSet<_>>>()?;
    let (script, sources) = inputs::again(&mailbox.bundle_dir(&id)?, &names, job.worktree.is_some())?;
    spec.task_id.clear();
    spec.submitted_utc.clear();
    spec.submitted_from = submitted_from(cwd);
    let mut draft = Draft { spec, script, sources };
    draft.apply(mailbox, job)?;
    mailbox.check_replaceable(&id, &draft.spec)?;
    let script = String::from_utf8_lossy(&draft.script).into_owned();
    launch(mailbox, &draft, describe::inline(&draft.spec.script, &script), &options, Some(&id))
}

/// Catch mistakes in --after while somebody is there to see them.
fn check_needs(mailbox: &Mailbox, spec: &TaskSpec, force: bool) -> Result<()> {
    for need in spec.needs()? {
        let id = mailbox.latest(&need.job)?.with_context(|| format!("no job `{}` in this mailbox", need.job))?;
        if need.file.is_some()
            && let Some(result) = mailbox.read_task_result(&id)?.filter(|r| r.status.is_ok())
        {
            need.check(&id, &result.output_files)?;
            let kept = mailbox.output_dir(&id)?.is_some_and(|dir| dir.is_dir());
            ensure!(kept, "the output of job `{id}` was deleted by cleanup");
        }
    }
    let failed = mailbox.view(|s| s.obstacles(&spec.needed_jobs()))?;
    if !failed.is_empty() && !force {
        bail!(
            "this job could not start, because these upstream jobs did not succeed: {}\nResubmit the upstream jobs with `podly cluster resubmit ID`, or pass --force to queue this job anyway",
            failed.join(", ")
        );
    }
    Ok(())
}

fn launch(
    mailbox: &Mailbox,
    draft: &Draft,
    command: Option<&str>,
    args: &LaunchArgs,
    replaces: Option<&str>,
) -> Result<i32> {
    let Draft { spec, script, sources } = draft;
    let tree = match &sources.worktree {
        Some(WorktreeSource::Folder(tree)) => Some(inputs::Contents::unsent(tree)),
        Some(WorktreeSource::Bundle(old)) => inputs::listing(old)?.1,
        None => None,
    };
    let sent = tree.as_ref().map(|tree| describe::total(tree.files, tree.bytes));

    if let Some(tree) = tree.as_ref().filter(|tree| !tree.skipped.is_empty()) {
        notice(format_args!(
            "not sent, because these folders are separate git repositories: {}. To send a folder anyway, use --input",
            tree.skipped.join(", ")
        ));
    }

    spec.prepare_for_submission()?;
    require_mailbox(mailbox)?;
    check_needs(mailbox, spec, args.force)?;

    let scheduling = Scheduling::snapshot(mailbox, spec)?;
    // A job that was accepted before may be tried again while its worker is away.
    if !args.force && replaces.is_none() && scheduling.matching_workers.is_empty() {
        if args.json {
            #[derive(Serialize)]
            struct Rejected<'a> {
                error: &'static str,
                scheduling: &'a Scheduling,
            }
            print_json(&Rejected { error: "no_matching_worker", scheduling: &scheduling })?;
        }
        if scheduling.mismatches.is_empty() {
            bail!(
                "no online workers in {}\nStart one with `podly worker start`, or pass --force to queue anyway.",
                mailbox.root().display()
            );
        }
        let reasons = scheduling.mismatches.iter().map(|(n, r)| format!("  - {n}: {r}")).collect::<Vec<_>>();
        bail!("no online worker matches `{}` (use --force to queue anyway):\n{}", spec.name, reasons.join("\n"));
    }

    if args.dry_run {
        if !spec.task_id.is_empty() {
            mailbox.check_task_id_available(&spec.task_id)?;
        }
        spec.check_input_names(sources.inputs.iter().filter_map(|(_, name)| name.to_str()))?;
        let inputs = inputs::preview(mailbox.root(), &sources.inputs)?;
        if let Some(WorktreeSource::Folder(tree)) = &sources.worktree {
            tree.check_readable()?;
        }
        if args.json {
            #[derive(Serialize)]
            struct DryRun<'a> {
                dry_run: bool,
                command: Option<&'a str>,
                worktree: Option<inputs::Contents>,
                inputs: Vec<inputs::Input>,
                spec: &'a TaskSpec,
                #[serde(flatten)]
                scheduling: Scheduling,
            }
            print_json(&DryRun { dry_run: true, command, worktree: tree, inputs, spec, scheduling })?;
        } else {
            print_submit_summary(&format!("dry-run ok ({})", spec.name), &[], spec, sent.as_deref(), &scheduling, None);
        }
        return Ok(0);
    }

    let old = replaces.map(|id| mailbox.task(id)?.context("job no longer visible")).transpose()?;
    let task_id = mailbox.submit(spec, script, sources, old.as_ref().map(|task| &task.submission.id))?;
    // Say it, because nothing changed for these jobs and nobody would expect it.
    let now_waiting = if replaces.is_some() { mailbox.view(|s| s.waiting_for(&task_id))? } else { Vec::new() };
    let name = plain(&spec.name);
    let headline = match replaces {
        Some(old) => format!("submitted {task_id} ({name}), in place of {old}"),
        None => format!("submitted {task_id} ({name})"),
    };
    let followers: Vec<_> = now_waiting.iter().map(|id| format!("{id} now waits for {task_id}")).collect();
    if args.wait {
        if args.json {
            // The result can take hours, and stdout has only the result. Whoever
            // is interrupted before that still knows the job.
            eprintln!("submitted {task_id}");
        } else if !args.quiet {
            eprintln!("{headline}; waiting...");
            followers.iter().for_each(|line| eprintln!("  {line}"));
            if let Some(sent) = &sent {
                eprintln!("  worktree: {sent}");
            }
            if scheduling.available_workers.is_empty() && spec.after.is_empty() {
                eprintln!(
                    "No worker available at submission. Check `podly cluster status {}`.",
                    task_argument(&task_id)
                );
                for (worker, reason) in &scheduling.blocked_workers {
                    eprintln!("  blocked on {worker}: {}", reason.reason());
                }
            }
        }
        return cluster_wait(
            mailbox,
            std::slice::from_ref(&task_id),
            WaitOptions { json: args.json, timeout_sec: args.timeout, ..WaitOptions::default() },
        );
    }

    if args.json {
        #[derive(Serialize)]
        struct Submitted<'a> {
            task_id: &'a str,
            name: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            replaces: Option<&'a str>,
            /// Jobs that waited for the old job and now wait for this one.
            #[serde(skip_serializing_if = "Option::is_none")]
            now_waiting: Option<&'a [String]>,
            #[serde(flatten)]
            scheduling: Scheduling,
        }
        let now_waiting = replaces.map(|_| now_waiting.as_slice());
        print_json(&Submitted { task_id: &task_id, name: &spec.name, replaces, now_waiting, scheduling })?;
    } else if args.quiet {
        println!("{task_id}");
    } else {
        let next = format!("podly cluster wait {}", task_argument(&task_id));
        print_submit_summary(&headline, &followers, spec, sent.as_deref(), &scheduling, Some(&next));
    }
    Ok(0)
}

fn print_submit_summary(
    header_line: &str,
    followers: &[String],
    spec: &TaskSpec,
    worktree: Option<&str>,
    scheduling: &Scheduling,
    next: Option<&str>,
) {
    let r = &spec.resources;
    let tags = if r.require_tags.is_empty() { "-".into() } else { r.require_tags.join(",") };
    println!("{}", heading(header_line));
    followers.iter().for_each(|line| println!("  {line}"));
    println!("  reqs:   cpus={} ram={}G gpus={} mode={} tags={tags}", r.cpus, r.ram_gb, r.gpus, mode_str(r.exclusive),);
    if r.nested_podman {
        println!("  needs:  nested Podman slot");
    }
    if let Some(sent) = worktree {
        println!("  worktree: {sent}");
    }
    if !spec.after.is_empty() {
        println!("  after:  {}", spec.after.join(", "));
    }
    scheduling.print();
    if let Some(cmd) = next {
        println!("  next:   {}", hint(cmd));
    }
}
