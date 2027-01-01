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
use crate::cluster::cli::{ClusterCommand, WorkerCommand};
use crate::{
    config::AppPaths,
    output::{hint, notice, print_json, print_table},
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
    version = env!("PODLY_VERSION"),
    about = "Podly: sandboxes for coding agents, and a job queue for your machines",
    help_template = "{about}{after-help}\n",
    after_help = styled(include_str!("../docs/cli/podly.txt"))
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Option<TopCommand>,
}

#[derive(Debug, Subcommand)]
pub enum TopCommand {
    /// List all commands or the subcommands of a specific command
    Commands {
        /// Show only this command, such as `cluster submit`
        #[arg(value_name = "COMMAND")]
        command: Vec<String>,
        /// Describe all arguments and options as JSON
        #[arg(long)]
        json: bool,
    },
    /// Start or re-enter the sandbox for the current folder
    ///
    /// Re-entry keeps the running settings. Run podly stop then podly run to apply edits.
    /// Use podly allow HOST to grant access immediately.
    Run(SandboxLaunchArgs),
    /// Run a disposable sandbox until the command exits
    Tmp(TmpArgs),
    /// Allow the running sandbox to reach additional hosts
    Allow(AllowArgs),
    /// Enter a running sandbox by name from `podly ls`
    Attach {
        /// Name of the sandbox in `podly ls`
        name: String,
        /// Command to run after -- (default: zsh)
        #[arg(last = true, value_name = "CMD")]
        cmd: Vec<String>,
    },
    /// Stop the sandbox for the current folder or a named sandbox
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
    /// Show running settings or, when stopped, this project's configuration
    ///
    /// Inside a sandbox, show its cluster access. Run podly info on the host for full settings.
    Info {
        /// Print JSON
        #[arg(long)]
        json: bool,
    },
    /// Rebuild base, proxy, and project container images
    Build {
        /// Approve changes to .podly/, including removals, without asking
        #[arg(long)]
        trust: bool,
    },
    /// Copy built images to a host without internet access
    #[command(after_help = "List local images with `podman images`.")]
    Images {
        #[command(subcommand)]
        cmd: ImageCommand,
    },
    /// Start, stop or check the worker on this machine
    #[cfg(target_os = "linux")]
    #[command(after_help = styled(include_str!("../docs/cli/worker.txt")))]
    Worker {
        #[command(subcommand)]
        cmd: WorkerCommand,
    },
    /// Set up a cluster, submit jobs and monitor progress
    #[cfg(target_os = "linux")]
    #[command(after_help = styled(include_str!("../docs/cli/cluster.txt")))]
    Cluster {
        #[command(subcommand)]
        cmd: Cluster,
    },
}

#[cfg(target_os = "linux")]
#[derive(Debug, Subcommand)]
pub enum Cluster {
    /// Print the offline job guide and examples in Markdown
    Guide,
    #[command(flatten)]
    Command(ClusterCommand),
}

impl TopCommand {
    /// Commands that can stop at any time without leaving work or state behind.
    pub fn only_prints(&self) -> bool {
        match self {
            Self::Commands { .. } | Self::Ls { .. } | Self::Info { .. } => true,
            #[cfg(target_os = "linux")]
            Self::Cluster { cmd: Cluster::Guide } => true,
            #[cfg(target_os = "linux")]
            Self::Cluster { cmd: Cluster::Command(cmd) } => cmd.only_prints(),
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
        /// Approve changes to .podly/, including removals, without asking
        #[arg(long)]
        trust: bool,
    },
    /// Load images saved by `podly images export` for the same project
    Import {
        /// File from `podly images export`
        file: PathBuf,
        /// Approve changes to .podly/, including removals, without asking
        #[arg(long)]
        trust: bool,
    },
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
    /// At least one of each group is needed.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    any_of: Vec<Vec<String>>,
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
    let (mut one_of, mut any_of) = (Vec::new(), Vec::new());
    for group in cmd.get_groups().filter(|group| group.is_required_set()) {
        let choices = if group.clone().is_multiple() { &mut any_of } else { &mut one_of };
        choices.push(group.get_args().filter_map(member).collect());
    }
    entries.push(CommandInfo {
        command: cmd.get_bin_name().unwrap_or(cmd.get_name()).into(),
        about: cmd.get_about().map(ToString::to_string).unwrap_or_default(),
        usage: usage.trim_start_matches("Usage: ").into(),
        arguments: describe(arguments),
        options: describe(options),
        one_of,
        any_of,
    });
    for sub in cmd.get_subcommands_mut() {
        if !sub.is_hide_set() && sub.get_name() != "help" {
            collect_commands(sub, entries);
        }
    }
}

fn list_commands(only: &[String], json: bool) -> Result<()> {
    let mut cmd = Cli::command();
    cmd.build();
    let mut entries = Vec::new();
    collect_commands(&mut cmd, &mut entries);
    let only = only.join(" ");
    if !only.is_empty() {
        let name = format!("podly {}", only.trim_start_matches("podly "));
        entries.retain(|e| e.command.strip_prefix(&name).is_some_and(|rest| rest.is_empty() || rest.starts_with(' ')));
        ensure!(!entries.is_empty(), "unknown command `{name}`. List commands with `podly commands`");
    }
    if json {
        return print_json(&entries);
    }
    let mut rows = Vec::new();
    for entry in entries {
        // Separate the command groups.
        if matches!(entry.command.as_str(), "podly worker" | "podly cluster") {
            rows.push(Default::default());
        }
        rows.push([entry.command, entry.about]);
    }
    print_table(["COMMAND", "DESCRIPTION"], &rows);
    println!("\nAdd {} to a command to see usage and options.", hint("--help"));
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
    if matches!(cli.command, Some(TopCommand::Run(_) | TopCommand::Tmp(_)))
        && env.env_var("PODLY_SANDBOX").as_deref() == Some("1")
    {
        notice("Already inside a Podly sandbox. This command targets a nested sandbox.");
    }
    let r = runner.as_ref();
    let paths = || AppPaths::resolve(env);
    let app = |paths| App { runner: r, env, paths, cwd };
    match cli.command {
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
        Some(TopCommand::Worker { cmd }) => crate::cluster::cli::worker(cmd, &paths()?.state_dir)?,
        #[cfg(target_os = "linux")]
        Some(TopCommand::Cluster { cmd: Cluster::Guide }) => print!("{}", include_str!("../docs/jobs.md")),
        #[cfg(target_os = "linux")]
        Some(TopCommand::Cluster { cmd: Cluster::Command(cmd) }) => {
            return crate::cluster::cli::cluster(cmd, &paths()?.state_dir, env);
        }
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
