#[cfg(target_os = "linux")]
use std::sync::atomic::AtomicBool;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Result, ensure};
use clap::{
    Arg, ArgAction, Command, CommandFactory, Id, Parser, Subcommand,
    builder::styling::{AnsiColor, Style, Styles},
};
use serde::Serialize;

#[cfg(target_os = "linux")]
use crate::{
    assets::TASK_SPEC_MD,
    cluster_cmd::{
        Age, ResubmitArgs, SubmitArgs, WaitOptions, cluster_cancel, cluster_cleanup, cluster_cleanup_older,
        cluster_dashboard, cluster_logs, cluster_resubmit, cluster_status, cluster_submit, cluster_wait,
        cluster_workers, no_mailbox_to_wait_for, parse_age, parse_seconds, require_mailbox,
    },
    config::resolve_mailbox_dir,
    mailbox::Mailbox,
    worker::run_worker,
    worker_cmd::{
        RegisterArgs, WorkerArgs, WorkerPathGpuArgs, resolve_worker_config, run_worker_doctor, start_worker,
        stop_worker, worker_logs, worker_shell,
    },
};
use crate::{
    config::AppPaths,
    output::{hint, print_json, print_table},
    runner::{HostEnv, Podman},
    sandbox::{
        AllowArgs, SandboxLaunchArgs, TmpArgs, allow_hosts, attach_sandbox, build_all_images, describe_sandbox,
        export_images, import_images, list_sandboxes, run_init, run_once, run_sandbox, stop_sandbox,
    },
};

const HELP_STYLES: Styles = Styles::styled()
    .header(AnsiColor::Yellow.on_default().bold())
    .usage(AnsiColor::Yellow.on_default().bold())
    .literal(AnsiColor::Cyan.on_default().bold())
    .placeholder(AnsiColor::Green.on_default());

/// Color the headings and commands of our own help as Clap colors the rest.
fn styled(help: &str) -> String {
    let paint = |style: &Style, text: &str| format!("{style}{text}{style:#}");
    let line = |line: &str| match line.strip_prefix("  ") {
        Some(entry) => {
            let (command, about) = entry.split_at(entry.find("  ").unwrap_or(entry.len()));
            format!("  {}{about}", paint(HELP_STYLES.get_literal(), command))
        }
        None if line.ends_with(':') => paint(HELP_STYLES.get_header(), line),
        None => line.into(),
    };
    help.lines().map(line).collect::<Vec<_>>().join("\n")
}

#[derive(Debug, Parser)]
#[command(
    styles = HELP_STYLES,
    name = "podly",
    version,
    about = "Podly: sandboxes for coding agents, a job queue for your machines and a small database",
    help_template = "{about}{after-help}\n",
    after_help = styled(include_str!("../docs/cli/podly.txt"))
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Option<TopCommand>,
}

#[derive(Debug, Subcommand)]
pub enum TopCommand {
    /// List all commands, or one and its subcommands
    Commands {
        /// Show only this command, such as `cluster submit`
        #[arg(value_name = "COMMAND")]
        command: Vec<String>,
        /// Describe all arguments and options as JSON
        #[arg(long)]
        json: bool,
    },
    /// Start or re-enter this folder's Podly Sandbox
    Run(SandboxLaunchArgs),
    /// Run a disposable sandbox until the command exits
    Tmp(TmpArgs),
    /// Let this folder's running sandbox reach another site
    Allow(AllowArgs),
    /// Enter a running sandbox by name from `podly ls`
    Attach {
        /// Name of the sandbox in `podly ls`
        name: String,
        /// Command to run after -- (default: zsh)
        #[arg(last = true, value_name = "CMD")]
        cmd: Vec<String>,
    },
    /// Stop this folder's sandbox, or the one named NAME
    Stop {
        /// Optional sandbox name (from `podly ls`)
        name: Option<String>,
    },
    /// List running sandboxes
    Ls {
        /// Emit running sandboxes as JSON
        #[arg(long)]
        json: bool,
    },
    /// Create .podly/ templates in the current directory
    Init,
    /// Show this folder's settings, mounts and blocked hosts
    Info {
        /// Emit resolved settings and sandbox status as JSON
        #[arg(long)]
        json: bool,
    },
    /// Rebuild base, proxy, and project container images
    Build {
        /// Use new or changed .podly/ settings without asking
        #[arg(long)]
        trust: bool,
    },
    /// Copy built images to a host without internet access
    #[command(after_help = "List local images with `podman images`.")]
    Images {
        #[command(subcommand)]
        cmd: ImageCommand,
    },
    /// Keep keys and values in a shared folder, without a server
    #[command(after_help = styled(include_str!("../docs/cli/db.txt")))]
    Db(crate::db::DbArgs),
    /// The new cluster, which nobody should use yet
    #[cfg(target_os = "linux")]
    #[command(hide = true)]
    Next {
        #[command(subcommand)]
        cmd: crate::cluster::cli::Next,
    },
    /// Let this machine run jobs
    #[cfg(target_os = "linux")]
    #[command(after_help = styled(include_str!("../docs/cli/worker.txt")))]
    Worker {
        /// Config (default: ~/.config/podly/worker_config.toml)
        #[arg(long, global = true, value_name = "FILE")]
        config: Option<PathBuf>,
        #[command(subcommand)]
        cmd: WorkerSubcommand,
    },
    /// Submit jobs and follow them
    #[cfg(target_os = "linux")]
    #[command(after_help = styled(include_str!("../docs/cli/cluster.txt")))]
    Cluster {
        /// Mailbox path (overrides PODLY_MAILBOX and config)
        #[arg(long, global = true, value_name = "PATH")]
        mailbox: Option<PathBuf>,
        #[command(subcommand)]
        cmd: ClusterSubcommand,
    },
}

impl TopCommand {
    /// Commands that can stop at any time without leaving work or state behind.
    pub fn only_prints(&self) -> bool {
        match self {
            Self::Commands { .. } | Self::Ls { .. } | Self::Info { .. } => true,
            Self::Db(args) => args.only_prints(),
            #[cfg(target_os = "linux")]
            Self::Cluster { .. } => true,
            #[cfg(target_os = "linux")]
            Self::Worker { cmd, .. } => matches!(cmd, WorkerSubcommand::Doctor { .. } | WorkerSubcommand::Logs { .. }),
            _ => false,
        }
    }
}

#[derive(Debug, Subcommand)]
pub enum ImageCommand {
    /// Save this project's base, proxy and project images to one file
    Export {
        /// File to create
        file: PathBuf,
        /// Use new or changed .podly/ settings without asking
        #[arg(long)]
        trust: bool,
    },
    /// Load images saved by `podly images export` for the same project
    Import {
        /// File from `podly images export`
        file: PathBuf,
        /// Use new or changed .podly/ settings without asking
        #[arg(long)]
        trust: bool,
    },
}

#[cfg(target_os = "linux")]
#[derive(Debug, Subcommand)]
pub enum WorkerSubcommand {
    #[command(hide = true)]
    Supervise { stdout: PathBuf },
    /// Check Podman, host settings, storage and GPUs
    Doctor {
        #[command(flatten)]
        args: WorkerPathGpuArgs,
        /// Emit checks and fixes as JSON (exit 1 on failure)
        #[arg(long)]
        json: bool,
    },
    /// Start a sandboxed worker on this host
    Start(Box<RegisterArgs>),
    /// Stop this host's worker
    ///
    /// Running jobs are canceled unless you add --drain. Safe to repeat.
    Stop(crate::worker_cmd::StopArgs),
    /// Show logs of this machine's worker container
    Logs {
        /// Worker name (default: the one on this machine)
        #[arg(long, value_name = "NAME")]
        name: Option<String>,
        /// Follow live container log output
        #[arg(short = 'f', long)]
        follow: bool,
        /// Show only the last N lines
        #[arg(long, value_name = "N")]
        tail: Option<usize>,
    },
    /// Open a shell or run a command in the worker
    Shell {
        /// Worker name (default: the one on this machine)
        #[arg(long, value_name = "NAME")]
        name: Option<String>,
        /// Command to run after -- (default: zsh)
        #[arg(last = true, value_name = "CMD")]
        cmd: Vec<String>,
    },
    /// Worker container entry point and private test harness
    ///
    /// Use worker start for cluster work. A private test bypasses the
    /// sandbox and runs every submitted script as the current user.
    #[command(hide = true)]
    Run {
        /// Execute scripts here as your user. Only for isolated tests with a private mailbox
        #[arg(long, conflicts_with = "binding")]
        unsandboxed_test: bool,
        #[command(flatten)]
        worker: Box<WorkerArgs>,
        /// GPU model string shown for this worker (e.g. "NVIDIA GPU")
        #[arg(long, value_name = "MODEL", hide = true)]
        gpu_model: Option<String>,
        /// Set by `podly worker start`
        #[arg(long, hide = true)]
        binding: Option<String>,
    },
}

#[cfg(target_os = "linux")]
#[derive(Debug, Subcommand)]
pub enum ClusterSubcommand {
    /// List workers, free resources and health
    Workers {
        /// Emit worker list as JSON
        #[arg(long)]
        json: bool,
    },
    /// Queue a script or a command
    #[command(after_help = styled(include_str!("../docs/cli/submit.txt")))]
    Submit(Box<SubmitArgs>),
    /// Show recent and active jobs, or one job in detail
    Status {
        /// Job to show in full detail
        #[arg(value_name = "ID")]
        task_id: Option<String>,
        /// Show every job, not just the next 20 queued and the latest 10 finished
        #[arg(long)]
        all: bool,
        /// Show only jobs submitted from this project folder
        #[arg(long, conflicts_with = "task_id")]
        mine: bool,
        /// Emit job status as JSON
        #[arg(long)]
        json: bool,
    },
    /// Wait for one or more jobs to finish
    ///
    /// Exit codes: 0 success, 1 failure, 2 worker lost or job canceled or replaced, 3 job or
    /// mailbox not visible, 4 no live worker could run the job for 60 seconds, 5 an upstream
    /// job did not succeed, 124 wait timeout. After 4, 5 and 124 the job still exists.
    Wait {
        /// One or more job IDs to wait for
        #[arg(required = true, value_name = "ID")]
        task_ids: Vec<String>,
        /// Return as soon as any single listed job finishes
        #[arg(long)]
        any: bool,
        /// Give up after this long, such as 10m, and exit 124
        #[arg(long, value_name = "TIME", value_parser = parse_seconds)]
        timeout: Option<u64>,
        /// Emit the results as JSON
        #[arg(long)]
        json: bool,
    },
    /// Cancel one or more queued or running jobs
    ///
    /// Try each ID independently. Exit 1 if any request fails. To change a
    /// queued job, use `podly cluster resubmit ID` instead: the new job keeps
    /// the place in the queue.
    Cancel {
        /// One or more job IDs to cancel
        #[arg(required = true, value_name = "ID")]
        task_ids: Vec<String>,
        /// Emit one outcome per job as JSON
        #[arg(long)]
        json: bool,
    },
    /// Change a job that has not started, or retry a job that did not succeed
    ///
    /// Submits a new job with the script, settings and files of the old job.
    /// Options given here override the settings of the old job. The defaults
    /// named below apply only to `submit`. Downstream jobs of the old job then
    /// wait for the new job. If the old job has not started, the new job takes
    /// the place of the old job in the queue, and the old job never starts.
    #[command(after_help = styled(include_str!("../docs/cli/resubmit.txt")))]
    Resubmit(Box<ResubmitArgs>),
    /// Delete inputs and outputs of finished jobs, here and on the workers
    ///
    /// Copy any outputs you want to keep first. Scripts, results and job IDs
    /// stay in the mailbox, and so do logs unless you add --logs. Nothing is
    /// ever deleted automatically. Jobs that have not finished are left alone.
    /// Workers that are away delete their files when they are back.
    /// Each job is handled independently. Exit 1 if any fails.
    Cleanup {
        /// One or more finished job IDs
        #[arg(required_unless_present = "older_than", value_name = "ID")]
        task_ids: Vec<String>,
        /// Every job that finished at least this long ago, such as 30d or 12h
        #[arg(long, value_name = "AGE", conflicts_with = "task_ids", value_parser = parse_age)]
        older_than: Option<Age>,
        /// Also delete the logs. Results keep the last lines
        #[arg(long)]
        logs: bool,
        /// List what would be removed
        #[arg(long)]
        dry_run: bool,
        /// Do not ask before deleting with --older-than
        #[arg(long, requires = "older_than")]
        yes: bool,
        /// Emit one outcome per job as JSON
        #[arg(long)]
        json: bool,
    },
    /// Print or follow stdout (or --stderr) logs for a job
    Logs {
        /// Job ID whose logs to view
        #[arg(value_name = "ID")]
        task_id: String,
        /// Show stderr.log instead of stdout.log
        #[arg(long)]
        stderr: bool,
        /// Follow log output until the job finishes
        #[arg(short = 'f', long)]
        follow: bool,
        /// Show only the last N lines
        #[arg(long, value_name = "N")]
        tail: Option<usize>,
    },
    /// Watch workers and jobs, and open one for its load and output
    ///
    /// Move with the arrow keys, open with Enter, go back with Esc and quit
    /// with q. It only shows things and never changes anything.
    Dashboard {
        /// Seconds between screen updates
        #[arg(short = 'n', long, default_value_t = 2, value_name = "SEC")]
        interval: u64,
    },
    /// Read the full guide for job scripts and task.json
    Spec,
}

#[derive(Serialize)]
struct CommandInfo {
    command: String,
    about: String,
    usage: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    arguments: Vec<ArgumentInfo>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    options: Vec<ArgumentInfo>,
    /// Exactly one of each group is needed.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    one_of: Vec<Vec<String>>,
}

/// Whatever is not said is left out, to keep this short.
#[derive(Serialize)]
struct ArgumentInfo {
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    short: Option<String>,
    /// What to pass. An option without it is a switch.
    #[serde(skip_serializing_if = "Option::is_none")]
    value: Option<String>,
    help: String,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    required: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    repeatable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    default: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    choices: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    conflicts_with: Vec<String>,
}

fn argument_name(arg: &Arg) -> String {
    let value = || arg.get_value_names().and_then(|names| names.first()).map_or("", |name| name.as_str());
    arg.get_long().map_or_else(|| value().into(), |long| format!("--{long}"))
}

fn describe_argument(cmd: &Command, arg: &Arg) -> ArgumentInfo {
    let clash = |a: &Arg, b: &Arg| cmd.get_arg_conflicts_with(a).iter().any(|other| other.get_id() == b.get_id());
    let others = cmd.get_arguments().filter(|other| !other.is_hide_set() && other.get_id() != arg.get_id());
    let takes_value = arg.get_action().takes_values();
    let text = |values: &[clap::builder::OsStr]| {
        values.iter().map(|value| value.to_string_lossy()).collect::<Vec<_>>().join(" ")
    };
    ArgumentInfo {
        name: argument_name(arg),
        short: arg.get_short().map(|short| format!("-{short}")),
        value: arg.get_value_names().filter(|_| takes_value && !arg.is_positional()).map(|names| names.join(" ")),
        help: arg.get_help().map(ToString::to_string).unwrap_or_default(),
        required: arg.is_required_set(),
        repeatable: takes_value && matches!(arg.get_action(), ArgAction::Append)
            || arg.get_num_args().is_some_and(|n| n.max_values() > 1),
        default: (takes_value && !arg.get_default_values().is_empty()).then(|| text(arg.get_default_values())),
        choices: if takes_value {
            arg.get_possible_values().iter().map(|choice| choice.get_name().into()).collect()
        } else {
            Vec::new()
        },
        conflicts_with: others.filter(|other| clash(arg, other) || clash(other, arg)).map(argument_name).collect(),
    }
}

fn collect_commands(cmd: &mut Command, entries: &mut Vec<CommandInfo>) {
    let usage = cmd.render_usage().to_string();
    let shown = |arg: &&Arg| !arg.is_hide_set() && !matches!(arg.get_action(), ArgAction::Help | ArgAction::HelpShort);
    let (arguments, options): (Vec<_>, Vec<_>) = cmd.get_arguments().filter(shown).partition(|arg| arg.is_positional());
    let describe = |args: Vec<&Arg>| args.into_iter().map(|arg| describe_argument(cmd, arg)).collect();
    let member = |id: &Id| cmd.get_arguments().find(|arg| arg.get_id() == id).map(argument_name);
    entries.push(CommandInfo {
        command: cmd.get_bin_name().unwrap_or(cmd.get_name()).into(),
        about: cmd.get_about().map(ToString::to_string).unwrap_or_default(),
        usage: usage.trim_start_matches("Usage: ").into(),
        arguments: describe(arguments),
        options: describe(options),
        one_of: cmd
            .get_groups()
            .filter(|group| group.is_required_set())
            .map(|group| group.get_args().filter_map(member).collect())
            .collect(),
    });
    for sub in cmd.get_subcommands_mut() {
        if !sub.is_hide_set() && sub.get_name() != "help" {
            collect_commands(sub, entries);
        }
    }
}

fn list_commands(only: &[String], json: bool) -> Result<()> {
    let mut cmd = Cli::command();
    cmd.build(); // Propagate inherited flags such as --mailbox to each subcommand.
    let mut entries = Vec::new();
    collect_commands(&mut cmd, &mut entries);
    let only = only.join(" ");
    if !only.is_empty() {
        let name = format!("podly {}", only.trim_start_matches("podly "));
        entries.retain(|e| e.command.strip_prefix(&name).is_some_and(|rest| rest.is_empty() || rest.starts_with(' ')));
        ensure!(!entries.is_empty(), "there is no `{name}`. List all commands with `podly commands`");
    }
    if json {
        return print_json(&entries);
    }
    let mut rows = Vec::new();
    for entry in entries {
        // Separate the command groups.
        if matches!(entry.command.as_str(), "podly db" | "podly worker" | "podly cluster") {
            rows.push(Default::default());
        }
        rows.push([entry.command, entry.about]);
    }
    print_table(["COMMAND", "DESCRIPTION"], &rows);
    println!("\nAppend {} to any command for usage and options.", hint("--help"));
    Ok(())
}

#[derive(Clone, Copy)]
pub struct App<'a> {
    pub runner: &'a dyn Podman,
    pub env: &'a dyn HostEnv,
    pub paths: &'a AppPaths,
    pub cwd: &'a Path,
}

pub fn dispatch(cli: Cli, runner: Arc<dyn Podman>, env: &dyn HostEnv, cwd: &Path) -> Result<i32> {
    let r = runner.as_ref();
    let paths = || AppPaths::resolve(env);
    let app = |paths| App { runner: r, env, paths, cwd };
    match cli.command {
        Some(TopCommand::Db(args)) => return crate::db::run(args),
        Some(TopCommand::Commands { command, json }) => list_commands(&command, json)?,
        None => Cli::command().print_help()?,
        Some(TopCommand::Run(a)) => return run_sandbox(app(&paths()?), a),
        Some(TopCommand::Tmp(a)) => return run_once(app(&paths()?), a),
        Some(TopCommand::Allow(a)) => allow_hosts(app(&paths()?), a)?,
        Some(TopCommand::Attach { name, cmd }) => return attach_sandbox(app(&paths()?), &name, &cmd),
        Some(TopCommand::Stop { name }) => stop_sandbox(r, &paths()?, cwd, name.as_deref())?,
        Some(TopCommand::Ls { json }) => list_sandboxes(r, json)?,
        Some(TopCommand::Init) => run_init(r, &paths()?, cwd)?,
        Some(TopCommand::Info { json }) => describe_sandbox(app(&paths()?), json)?,
        Some(TopCommand::Build { trust }) => build_all_images(app(&paths()?), trust)?,
        Some(TopCommand::Images { cmd: ImageCommand::Export { file, trust } }) => {
            export_images(app(&paths()?), &file, trust)?
        }
        Some(TopCommand::Images { cmd: ImageCommand::Import { file, trust } }) => {
            import_images(app(&paths()?), &file, trust)?
        }
        #[cfg(target_os = "linux")]
        Some(TopCommand::Next { cmd }) => crate::cluster::cli::run(cmd, &paths()?.state_dir, env)?,
        #[cfg(target_os = "linux")]
        Some(TopCommand::Worker { config, cmd }) => {
            let mut paths = paths()?;
            if let Some(config) = config {
                paths.worker_config_path = config;
            }
            let app = app(&paths);
            match cmd {
                WorkerSubcommand::Supervise { stdout } => crate::worker::supervisor::run(&stdout)?,
                WorkerSubcommand::Doctor { args, json } => return run_worker_doctor(app, args, json),
                WorkerSubcommand::Start(args) => start_worker(app, *args)?,
                WorkerSubcommand::Stop(args) => stop_worker(app, args)?,
                WorkerSubcommand::Logs { name, follow, tail } => {
                    return worker_logs(app, name.as_deref(), follow, tail);
                }
                WorkerSubcommand::Shell { name, cmd } => return worker_shell(app, name.as_deref(), &cmd),
                WorkerSubcommand::Run { worker, gpu_model, unsandboxed_test, binding } => {
                    let registered = binding.is_some()
                        && Path::new("/run/.containerenv").is_file()
                        && env.env_var("PODLY_SANDBOX").as_deref() == Some("1");
                    anyhow::ensure!(
                        registered || unsandboxed_test,
                        "use `podly worker start` to run jobs in a sandbox. Direct execution requires --unsandboxed-test and a private test mailbox"
                    );
                    if unsandboxed_test {
                        eprintln!("podly: unsandboxed test worker. Every job runs as your current user");
                    }
                    let mut cfg = resolve_worker_config(app, *worker, gpu_model, true)?.0;
                    cfg.instance_prefix = binding.as_ref().and_then(|b| b.rsplit('/').next()).map(str::to_owned);
                    cfg.binding = binding;
                    // A direct worker must never clean a host Podman store.
                    let nested = (registered && env.env_var("XDG_RUNTIME_DIR").is_some()).then_some(runner);
                    let _ = signal_hook::flag::register(signal_hook::consts::SIGUSR1, cfg.drain.clone());
                    run_worker(cfg, nested, install_stop_flag())?
                }
            }
        }
        #[cfg(target_os = "linux")]
        Some(TopCommand::Cluster { mailbox, cmd }) => return dispatch_cluster(cmd, mailbox.as_deref(), env, cwd),
    }
    Ok(0)
}

#[cfg(target_os = "linux")]
pub(crate) fn install_stop_flag() -> Arc<AtomicBool> {
    let stop = Arc::new(AtomicBool::new(false));
    for sig in [signal_hook::consts::SIGINT, signal_hook::consts::SIGTERM] {
        let _ = signal_hook::flag::register(sig, Arc::clone(&stop));
    }
    stop
}

/// The other pages are not part of the program, so link to those of this version.
#[cfg(target_os = "linux")]
fn spec_text() -> String {
    let docs = concat!("](", env!("CARGO_PKG_REPOSITORY"), "/blob/v", env!("CARGO_PKG_VERSION"), "/docs/");
    TASK_SPEC_MD.replace("](", docs)
}

#[cfg(target_os = "linux")]
fn dispatch_cluster(cmd: ClusterSubcommand, mailbox: Option<&Path>, env: &dyn HostEnv, cwd: &Path) -> Result<i32> {
    let mb = || {
        let path = resolve_mailbox_dir(mailbox, env)?;
        // A typo must not look like an empty cluster or start a new one.
        anyhow::ensure!(
            path.is_dir(),
            "there is no mailbox folder at {}. Check the path and the mount",
            path.display()
        );
        anyhow::Ok(Mailbox::new(path))
    };
    let used = || {
        let mailbox = mb()?;
        require_mailbox(&mailbox)?;
        anyhow::Ok(mailbox)
    };
    match cmd {
        ClusterSubcommand::Spec => print!("{}", spec_text()),
        ClusterSubcommand::Workers { json } => cluster_workers(&used()?, json)?,
        ClusterSubcommand::Submit(sub) => return cluster_submit(&mb()?, cwd, *sub),
        ClusterSubcommand::Status { task_id, all, mine, json } => {
            cluster_status(&used()?, task_id.as_deref(), all, mine.then_some(cwd), json)?
        }
        ClusterSubcommand::Wait { task_ids, any, timeout, json } => {
            let opts = WaitOptions { any, timeout_sec: timeout, json, ..WaitOptions::default() };
            // Exit code 1 would say that the job failed.
            return match mb().and_then(|mailbox| mailbox.refuse_old().map(|()| mailbox)) {
                Ok(mailbox) => cluster_wait(&mailbox, &task_ids, opts),
                Err(e) => no_mailbox_to_wait_for(&e, json),
            };
        }
        ClusterSubcommand::Resubmit(args) => return cluster_resubmit(&used()?, cwd, *args),
        ClusterSubcommand::Cancel { task_ids, json } => return cluster_cancel(&used()?, &task_ids, json),
        ClusterSubcommand::Cleanup { task_ids, older_than, logs, dry_run, yes, json } => {
            return match older_than {
                Some(age) => cluster_cleanup_older(&used()?, &age, logs, dry_run, yes, json),
                None => cluster_cleanup(&used()?, &task_ids, logs, dry_run, json),
            };
        }
        ClusterSubcommand::Logs { task_id, stderr, follow, tail } => {
            cluster_logs(&used()?, &task_id, stderr, tail, follow)?
        }
        ClusterSubcommand::Dashboard { interval } => cluster_dashboard(mb()?, interval, &install_stop_flag())?,
    }
    Ok(0)
}
