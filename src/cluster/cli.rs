//! The commands `podly cluster` and `podly worker`.
use std::{
    collections::HashMap,
    fs,
    io::{IsTerminal, Write, stderr, stdin, stdout},
    net::{IpAddr, TcpListener, UdpSocket},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use serde::Serialize;

use super::{
    Cause, Delivery, Job, Journal, Membership, Message, Outcome, Report, Results, Server, container,
    container::{Spec, Stream},
    files::{Capture, Content, Entry, Files, Upload, download, stays_inside},
    link::ask,
    names, secret,
    serve::{Reply, Request, Worker, call, have, serve},
    sources,
    volume::Volume,
};
use crate::{
    output::{bytes as size, counted, notice, print_table},
    runner::HostEnv,
};

#[derive(Debug, clap::Subcommand)]
pub enum ClusterCommand {
    /// Check the server host. Run podly worker doctor on each worker to test the saved job settings.
    Doctor {
        /// Print JSON
        #[arg(long)]
        json: bool,
    },
    /// Build an image inside podly run --cluster. Workers fetch missing layers on demand.
    ///
    /// Use --image to publish, --output to export files, or both.
    /// Podly prints the immutable ID after the server confirms publication.
    /// A local build failure leaves the name unchanged. If the server reply
    /// is lost, publication is uncertain. Builds use the sandbox network
    /// allowlist. Jobs run offline.
    #[command(after_help = "Examples inside the sandbox:
  image_id=$(podly cluster build --image game game-image)
  podly cluster submit --image \"$image_id\" --image-entrypoint --wait
  podly cluster build --target files --output type=local,dest=./export game-image")]
    #[command(group(clap::ArgGroup::new("destination").required(true).multiple(true).args(["image", "output"])))]
    Build {
        /// Project-local name for the new image
        #[arg(long)]
        image: Option<String>,
        /// Build only up to this Containerfile stage
        #[arg(long)]
        target: Option<String>,
        /// Export the selected stage to a local folder inside the sandbox
        #[arg(long, value_name = "type=local,dest=DIR")]
        output: Option<String>,
        /// Containerfile relative to the build context
        #[arg(long, short = 'f', value_name = "PATH")]
        file: Option<PathBuf>,
        /// Set a build argument (repeatable)
        #[arg(long = "build-arg", value_name = "NAME=VALUE")]
        arguments: Vec<String>,
        /// Build context containing the Containerfile
        #[arg(value_name = "DIR")]
        context: PathBuf,
    },
    /// Start the server in the foreground or install a user service
    ///
    /// Run podly build once for the default image. Workers connect to this
    /// server over TLS on TCP port 7312 by default. Workers need no incoming
    /// Podly ports. Use --listen 127.0.0.1:7312 for local use or SSH forwarding.
    /// Run podly cluster invite in another terminal to add workers.
    #[command(after_help = "On this server in a second terminal:
  podly cluster invite | podly cluster join --name oak")]
    Init {
        /// Install the server as a systemd user service and enable linger for this account.
        /// Stop a foreground server with Ctrl-C first.
        #[arg(long)]
        install_services: bool,
        /// Local image to pin for jobs without --image
        #[arg(long, default_value = "localhost/podly-base")]
        image: String,
        /// Address and port for the other machines
        #[arg(long, value_name = "ADDRESS", default_value = "0.0.0.0:7312")]
        listen: String,
        /// Use an existing shared folder on every machine. Podly remembers the path.
        /// Drain workers and stop the server before enabling shared storage.
        /// Rejoin each worker with --shared-data DIR. Only new jobs get shared mounts.
        #[arg(long, value_name = "DIR")]
        shared_data: Option<PathBuf>,
    },
    /// Show the shared output limit or change the limit for new jobs on the server
    Config {
        #[command(subcommand)]
        command: Option<ConfigCommand>,
    },
    /// Print an invitation for all machines that join in the next ten minutes
    Invite,
    /// Register this machine and start a worker in the foreground by default
    ///
    /// Paste the line from podly cluster invite at the prompt. The invitation
    /// works for ten minutes on any number of machines. Podly saves a separate
    /// credential on each machine. Use podly worker start on later runs.
    /// Rejoin only to a trusted replacement server. The worker sends previous
    /// credentials and job settings during recovery. Use a fresh local
    /// PODLY_STATE_DIR for an unrelated cluster.
    Join {
        /// Install the worker as a systemd user service. Use --save with new worker settings.
        #[arg(long, conflicts_with = "no_start")]
        install_services: bool,
        /// Register this machine without starting the worker. Use --save with new worker settings.
        #[arg(long)]
        no_start: bool,
        /// Remember these worker settings for later runs
        #[arg(long)]
        save: bool,
        #[command(flatten)]
        offer: super::resources::Offer,
        /// Name in the cluster (default: the host name). The server reserves local for administration.
        #[arg(long)]
        name: Option<String>,
        /// Local path of the shared folder that the server uses
        #[arg(long, value_name = "DIR")]
        shared_data: Option<PathBuf>,
    },
    /// Stop and remove both local Podly services. Keep job records and worker settings.
    ///
    /// Run podly worker stop --drain --wait first to let assigned jobs finish.
    /// Podly leaves linger enabled unless the operator requests --disable-linger.
    UninstallServices {
        /// Undo linger if Podly enabled it. This affects every user service on this account.
        #[arg(long)]
        disable_linger: bool,
    },
    /// Revoke the registration of an offline worker and free the name
    ///
    /// For retirement, run podly worker stop --drain --wait on the worker.
    /// The server refuses removal for 10 seconds after the last worker report.
    /// A restart protects existing registrations for another 10 seconds.
    /// Removal marks unfinished assignments lost. A disconnected machine can
    /// still run jobs and write shared output. Removal keeps logs and results.
    /// Waiting and new jobs cannot use any previous assignment with --after,
    /// even after rejoin. Resubmit the producer to unblock waiting jobs.
    Remove {
        /// Name in the cluster
        name: String,
    },
    /// Queue a command or script and print the job ID
    ///
    /// Each job runs offline in a private container. The worker puts submitted
    /// files in input/ and worktree/ under /job. The worker sends output/ after
    /// the job ends, including after failure. Plan periodic cleanup.
    ///
    /// A job reserves 1 CPU, 4 GB RAM, 1 GB scratch space and no GPU by default.
    /// Use --cpus and --ram-gb for parallel builds. A busy worker can accept a
    /// queued job. With no matching online worker, submission requires --force.
    #[command(after_help = "Examples:
  podly cluster submit --cmd 'echo hello'
  podly cluster submit ./run.py
  podly cluster submit --worktree . --incremental game --cmd 'cd worktree && make'
  podly cluster submit --after ID/app:runner --cmd './input/runner'
  podly cluster submit --input ./build.sh --entrypoint /job/input/build.sh -- --test
  podly cluster submit --entrypoint /usr/bin/printf -- '%s' hello
  podly cluster submit --image game --image-entrypoint --wait
  printf 'echo hello\\n' | podly cluster submit -

Podly sends ./run.py as input/run.py and runs ./input/run.py in the job container.
The script needs a shebang and execute permission.
For --cmd or -, the image needs Bash. Podly uses set -euo pipefail. A failed
pipeline fails the job. Use ${NAME:-default} for optional variables.")]
    Submit(Box<Submission>),
    /// Replace a job in the same project. Supply a complete new job with submit defaults.
    ///
    /// Replace a queued, unsuccessful or lost job, or a successful job whose
    /// worker was removed. Waiting jobs follow the replacement.
    /// Specify the complete job as for submit. Podly uses the current files,
    /// image and defaults. Repeat every option the replacement needs.
    /// A queued replacement keeps the original place. The server requests
    /// cancellation of a lost job. Both jobs can run until the worker reconnects.
    #[command(
        override_usage = "podly cluster resubmit <ID> [OPTIONS] <SCRIPT|--cmd COMMAND|--entrypoint PATH|--image-entrypoint> [-- <ARG>...]"
    )]
    #[command(after_help = "Example:\n  podly cluster resubmit ID --worktree . --exclude bar --cpus 4 ./run.sh")]
    Resubmit {
        /// Job to replace
        #[arg(value_name = "ID")]
        old: String,
        #[command(flatten)]
        options: Box<Submission>,
    },
    /// Read-only terminal dashboard. Up and Down select a worker or job, Enter opens details.
    ///
    /// Use a terminal with at least 100 columns and 30 rows.
    /// Left or Shift+Tab selects workers. Right or Tab selects jobs.
    /// Inside a job, the same keys switch to the previous or next tab.
    /// Space toggles worker charts. Press e for all charts.
    /// Esc returns to the list. Press q to quit.
    Dashboard {
        /// Refresh every N seconds
        #[arg(long,short='n',default_value="2",value_parser=clap::value_parser!(u64).range(1..))]
        interval: u64,
    },
    /// Show worker availability, capacity and enforcement
    Workers {
        /// Print JSON
        #[arg(long)]
        json: bool,
    },
    /// Wait for all named jobs. Give each ID only once. A timeout leaves jobs alone.
    ///
    /// Exit codes are 0 for success, 1 for failure, 2 for canceled, lost or
    /// unstarted jobs, 3 for lookup errors, 4 for no matching worker for 60
    /// seconds, 5 for blocked dependencies and 124 for a client timeout.
    Wait {
        /// Job IDs
        #[arg(required = true, value_name = "ID")]
        jobs: Vec<String>,
        /// Select the earliest recorded finish time, then the lowest ID. JSON marks the selected job.
        #[arg(long)]
        any: bool,
        /// Maximum wait, for example 30s or 2h (exit 124 on timeout)
        #[arg(long,value_name="TIME",value_parser=seconds)]
        timeout: Option<u32>,
        /// Print an array for --any or multiple IDs. Otherwise print one JSON object.
        #[arg(long)]
        json: bool,
    },
    /// Show one job or list running jobs, the first 20 queued and the last 10 finished
    ///
    /// Worker names reflect current registrations. The details show
    /// requested and resolved dependencies. JSON includes the
    /// finish time in Unix seconds, the replacement ID and resolved_after.
    Status {
        /// Show the details of one job
        #[arg(value_name = "ID")]
        job: Option<String>,
        /// Include the entire queue and history
        #[arg(long, conflicts_with = "job")]
        all: bool,
        /// Emit JSON
        #[arg(long)]
        json: bool,
    },
    /// Cancel queued or running jobs. Give each job ID only once.
    Cancel {
        /// Job IDs
        #[arg(required = true, value_name = "ID")]
        jobs: Vec<String>,
        /// Report each ID in argument order, including errors
        #[arg(long)]
        json: bool,
    },
    /// Wait for results and copy output/ into a new directory
    ///
    /// The client never overwrites a directory. The client copies available
    /// files and exits 1 for an unsuccessful job or incomplete delivery.
    /// In the JSON, results.delivery is incomplete if a promised file or log is
    /// missing. Read results.problem for the details.
    /// A blocked dependency returns 5 and leaves the destination absent.
    Collect {
        /// ID of the job
        #[arg(value_name = "ID")]
        job: String,
        /// Folder to create (default: the ID)
        #[arg(value_name = "DIR")]
        folder: Option<PathBuf>,
        /// Select a path relative to output/ (repeatable). --only bin/app creates DIR/bin/app.
        /// For a symbolic link, select the target separately.
        #[arg(long, value_name = "PATH")]
        only: Vec<String>,
        /// Limit waiting and downloading, for example 30s or 2h. Exit 124 on timeout.
        #[arg(long, value_name="TIME",value_parser=seconds)]
        timeout: Option<u32>,
        /// Print one JSON status or error on stdout
        #[arg(long)]
        json: bool,
    },
    /// Delete the inputs and results of jobs that are over, to free disk space
    ///
    /// On the server, --older-than selects jobs from all projects. A sandbox
    /// can clean up only the current project. The server keeps job records.
    /// Use --logs to delete logs and --clean-shared-output for shared output.
    /// Preview either operation with --dry-run. Unfinished consumers protect
    /// required server files. Cleanup skips deliveries from registered workers.
    /// After worker removal, cleanup permanently stops unfinished deliveries
    /// and keeps partial logs unless you pass --logs. Give each job ID only once.
    #[command(group(clap::ArgGroup::new("selection").required(true).args(["jobs", "older_than"])))]
    Cleanup {
        /// Select jobs that finished at least this long ago, such as 7d or 24h
        #[arg(long, value_name = "AGE", value_parser = seconds, conflicts_with = "jobs")]
        older_than: Option<u32>,
        /// Confirm deletion with --older-than
        #[arg(long, requires = "older_than")]
        yes: bool,
        /// Also delete stdout and stderr
        #[arg(long)]
        logs: bool,
        /// Report each job as JSON. For named jobs, preserve argument order even on error.
        #[arg(long)]
        json: bool,
        /// Preview changes without removing files
        #[arg(long)]
        dry_run: bool,
        /// Also delete images that nobody has published or used for this long.
        /// Podly keeps named images, the cluster default and images of unfinished jobs.
        #[arg(long, conflicts_with = "jobs")]
        images: bool,
        /// Also delete /shared/output/ID. Other jobs may still read these files.
        #[arg(long)]
        clean_shared_output: bool,
        /// One or more job IDs. Omit IDs with --older-than.
        #[arg(value_name = "ID")]
        jobs: Vec<String>,
    },
    /// Print raw stdout or stderr
    ///
    /// Podly retains up to 64 MiB per stream, keeping both ends of long logs.
    Logs {
        /// ID of the job
        #[arg(value_name = "ID")]
        job: String,
        /// Follow output until delivery ends. Exit 1 for incomplete delivery or 5 for a blocked dependency.
        #[arg(short = 'f', long)]
        follow: bool,
        /// Start with the last N lines
        #[arg(long, value_name = "N")]
        tail: Option<usize>,
        /// Show the error output instead
        #[arg(long)]
        stderr: bool,
    },
}

#[derive(Debug, clap::Args)]
#[command(group(clap::ArgGroup::new("source").required(true).args(["script","cmd","entrypoint","image_entrypoint"])))]
pub struct Submission {
    /// Reuse a private workspace for this --worktree. Builds start clean by default.
    ///
    /// Builds with the same project, worktree and name run in sequence.
    /// Host and sandbox submissions share the mounted checkout's workspace.
    /// Podly updates the sources. The build tool manages generated files.
    /// Podly can wait up to 30 seconds for the previous worker.
    #[arg(long, value_name = "NAME")]
    incremental: Option<String>,
    /// Published project name or registered sha256:ID. Omit --image for the pinned cluster default.
    /// Build a named image inside the project sandbox with podly cluster build --image NAME DIR.
    #[arg(long)]
    image: Option<String>,
    /// Name in status and the dashboard
    #[arg(long)]
    name: Option<String>,
    /// Set a job environment variable (repeatable)
    #[arg(long, short = 'e', value_name = "NAME=VALUE")]
    env: Vec<String>,
    /// Require a regular file relative to output/. Use --require-output app for output/app (repeatable)
    #[arg(long = "require-output", value_name = "PATH")]
    required: Vec<String>,
    /// Queue even when no online worker matches. Podly still warns.
    #[arg(long)]
    force: bool,
    /// Check files, permissions, dependencies and current worker offers without uploading or queuing
    #[arg(long,conflicts_with_all=["wait","collect","timeout"])]
    dry_run: bool,
    /// Print the ID to stderr and the final status to stdout. Use --quiet for just the ID on stdout.
    #[arg(long, conflicts_with = "collect", group = "waiting")]
    wait: bool,
    /// Limit the client wait, including result downloads with --collect. Exit 124 and leave the job running.
    #[arg(long,requires="waiting",value_name="TIME",value_parser=seconds)]
    timeout: Option<u32>,
    /// Print JSON. On rejection, read the error on stdout or stderr. Check the exit code.
    #[arg(long)]
    json: bool,
    /// With --wait, print only the ID on stdout. Plain submission already prints only the ID.
    #[arg(long, short = 'q', conflicts_with_all=["json","dry_run"])]
    quiet: bool,
    /// Wait for success. ID/bin/app copies output/bin/app to input/app.
    /// ID/bin/app:runner changes the destination to input/runner. A colon separates
    /// the path and name. Links must point inside the selected directory.
    /// Targets may be missing. Repeat for more inputs.
    #[arg(long, value_name = "ID[/PATH[:NAME]]")]
    after: Vec<super::after::After>,
    #[command(flatten)]
    resources: super::placement::Request,
    /// Run an absolute container path without a shell. Put arguments after --
    #[arg(long, value_name = "PATH")]
    entrypoint: Option<String>,
    /// Use the image's default entrypoint. Put arguments after --
    #[arg(long)]
    image_entrypoint: bool,
    /// Also mount input, worktree, output, tmp, shared/data, shared/output or shared-output at a container path
    #[arg(long = "mount", value_name = "SOURCE:/PATH")]
    mounts: Vec<String>,
    /// Private /dev/shm size, for example 512m or 2g
    #[arg(long, value_name = "SIZE")]
    shm_size: Option<String>,
    /// Executable script to send, or - to read shell commands from standard input
    #[arg(value_name = "SCRIPT")]
    script: Option<PathBuf>,
    /// Literal arguments for --entrypoint or --image-entrypoint only
    #[arg(last = true, value_name = "ARG")]
    arguments: Vec<String>,
    /// Nonempty Bash command. Use --cmd=-text for a command starting with a hyphen
    #[arg(long, value_name = "COMMAND")]
    cmd: Option<String>,
    /// Copy a file or directory into input/, following links (repeatable)
    #[arg(long, value_name = "PATH")]
    input: Vec<PathBuf>,
    /// Copy tracked and unignored files from a Git worktree into worktree/, preserving symbolic links
    #[arg(long, value_name = "DIR")]
    worktree: Option<PathBuf>,
    /// Exclude a path relative to this worktree. Repeat on each refresh.
    #[arg(long, value_name = "PATH", requires = "worktree")]
    exclude: Vec<PathBuf>,
    /// Copy results to a new folder after exit. With --json, print final status and send the ID to stderr.
    #[arg(long, value_name = "DIR", group = "waiting")]
    collect: Option<PathBuf>,
    /// End the job after a duration such as 90s, 30m, 4h or 2d. Jobs have no time limit by default
    #[arg(long, value_name = "TIME",value_parser=seconds)]
    time_limit: Option<u32>,
    /// Repeat an unanswered submission on the original server. Copy the full value from the error.
    #[arg(long, value_name = "JOB_ID@SERVER_ID")]
    id: Option<String>,
}

fn seconds(raw: &str) -> Result<u32> {
    let (n, multiplier) = match raw.as_bytes().last() {
        Some(b's') => (raw.trim_end_matches('s'), 1),
        Some(b'm') => (raw.trim_end_matches('m'), 60),
        Some(b'h') => (raw.trim_end_matches('h'), 3600),
        Some(b'd') => (raw.trim_end_matches('d'), 86400),
        _ => (raw, 1),
    };
    ensure!(n.len() + 1 >= raw.len(), "use one suffix");
    n.parse::<u32>()?.checked_mul(multiplier).context("duration too long")
}

impl ClusterCommand {
    pub fn only_prints(&self) -> bool {
        matches!(
            self,
            Self::Dashboard { .. } | Self::Status { .. } | Self::Logs { .. } | Self::Workers { .. } | Self::Wait { .. }
        )
    }
}

#[derive(Debug, clap::Subcommand)]
pub enum ConfigCommand {
    /// Set the maximum shared output per job, in GB
    Set {
        /// Setting to change for future submissions
        #[arg(value_parser = ["shared-output-gb"])]
        setting: String,
        /// Maximum shared output per job in GB (default 100)
        #[arg(value_parser=clap::value_parser!(u32).range(1..))]
        gb: u32,
    },
}

#[derive(Debug, clap::Subcommand)]
pub enum WorkerCommand {
    /// Test the saved worker settings, including the runtime and GPUs.
    /// Check the server, service, local storage and shared volume identity.
    Doctor {
        /// Print JSON
        #[arg(long)]
        json: bool,
    },
    /// Start the installed worker service or run the worker in the foreground
    ///
    /// A terminal interrupt leaves jobs running. The worker resumes supervision
    /// on the next start. New service settings require --save.
    Start {
        #[command(flatten)]
        offer: super::resources::Offer,
        /// Remember these worker settings for later runs on this machine
        #[arg(long)]
        save: bool,
    },
    /// Stop taking jobs and cancel current jobs, or finish them with --drain
    ///
    /// Without --wait, stop returns as soon as a running worker has a pending request.
    /// After a crash, stop contacts the server to check outstanding assignments.
    /// Stop never starts a worker. Unconfirmed stops return an error.
    /// The next explicit start handles pending work before offering capacity.
    /// A removed worker cannot confirm a stop. Rejoin with a new invitation.
    Stop {
        /// Finish jobs already assigned to this worker
        #[arg(long)]
        drain: bool,
        /// Wait for result delivery, server confirmation and worker exit. Requires a server connection.
        #[arg(long)]
        wait: bool,
    },
    /// Automatic start. Preserve a prior drain or cancel request.
    #[command(hide = true)]
    Service,
    /// Runs one job for the worker
    #[command(hide = true)]
    JobHelper {
        #[arg(long)]
        time_limit: Option<u32>,
        folder: PathBuf,
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
}

fn folder(state: &Path, name: &str) -> Result<PathBuf> {
    fs::create_dir_all(state)?;
    let root = state.join("cluster");
    fs::DirBuilder::new().recursive(true).mode(0o700).create(&root)?;
    let metadata = root.symlink_metadata()?;
    ensure!(metadata.is_dir(), "{} must be a private directory", root.display());
    if metadata.permissions().mode() & 0o777 != 0o700 {
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700))?;
    }
    let folder = root.join(name);
    fs::create_dir_all(&folder)?;
    Ok(folder)
}

// Only use skipped cleanup reports before sending any requests. A lost
// reply means that the client cannot say which files the server removed.
fn rejected(command: &ClusterCommand, message: &str) -> Result<()> {
    match command {
        ClusterCommand::Wait { jobs, any, json: true, .. } => {
            let lines: Vec<_> = jobs.iter().map(|id| Line::error(id, message.into())).collect();
            print_lines(&lines, !any && jobs.len() == 1, true)?;
        }
        ClusterCommand::Collect { job, json: true, .. } | ClusterCommand::Status { job: Some(job), json: true, .. } => {
            print_lines(&[Line::error(job, message.into())], true, true)?;
        }
        ClusterCommand::Cancel { jobs, json: true } => {
            let rows: Vec<_> =
                jobs.iter().map(|id| Response { id: Some(id.clone()), error: Some(message.into()) }).collect();
            writeln!(stdout().lock(), "{}", serde_json::to_string(&rows)?)?;
        }
        ClusterCommand::Cleanup { jobs, json: true, dry_run, .. } if !jobs.is_empty() => {
            let rows: Vec<_> =
                jobs.iter().map(|id| CleanupReport::skipped(id.clone(), *dry_run, Some(message.into()))).collect();
            writeln!(stdout().lock(), "{}", serde_json::to_string(&rows)?)?;
        }
        _ => {}
    }
    Ok(())
}

pub fn cluster(command: ClusterCommand, state: &Path, env: &dyn HostEnv) -> Result<i32> {
    if let ClusterCommand::Wait { jobs, .. }
    | ClusterCommand::Cancel { jobs, .. }
    | ClusterCommand::Cleanup { jobs, .. } = &command
    {
        let mut unique = std::collections::HashSet::new();
        if jobs.iter().any(|job| !unique.insert(job)) {
            let message = "specify each job only once";
            rejected(&command, message)?;
            bail!("{message}");
        }
    }
    if let Some(directory) = std::env::var_os("PODLY_CLUSTER_DIR") {
        return run_client(command, Client::sandbox(Path::new(&directory)));
    }
    let client = match folder(state, "client") {
        Ok(dir) => dir,
        Err(error) => return run_client(command, Err(error)),
    };
    match command {
        ClusterCommand::Doctor { json } => return doctor::run(state, false, json),
        ClusterCommand::UninstallServices { disable_linger } => services::uninstall(state, disable_linger)?,
        ClusterCommand::Init { listen, shared_data, image, install_services } => {
            let server = folder(state, "server")?;
            if install_services {
                super::store::local(&server)?;
                // A former server can have a worker credential for an unreachable cluster.
                let worker = Client::open(&state.join("cluster/worker")).ok();
                let ready = || {
                    Client::open(&client).is_ok_and(|mut c| {
                        worker.as_ref().is_none_or(|w| w.0.token != c.0.token)
                            && doctor::local_server(&mut c, &server).is_ok()
                    })
                };
                if services::server_active(state)? {
                    ensure!(
                        shared_data.is_none() || Volume::load(&server.join("volume.json"))?.is_some(),
                        "to add shared storage, run systemctl --user stop podly-server.service, then repeat podly cluster init --install-services with --shared-data"
                    );
                } else {
                    ensure!(
                        !ready(),
                        "a local server is already running. Press Ctrl-C in the foreground server terminal, then repeat podly cluster init --install-services"
                    );
                }
                super::images::local(&image)?;
                let message = services::install(
                    state,
                    services::SERVER,
                    &["cluster", "init", "--listen", &listen, "--image", &image],
                    || Volume::server(&server, shared_data.as_deref()).map(|_| ()),
                )?;
                let began = Instant::now();
                while !ready() {
                    ensure!(
                        began.elapsed() < Duration::from_secs(15),
                        "server did not start. Check journalctl --user -u podly-server"
                    );
                    thread::sleep(Duration::from_millis(100));
                }
                println!("{message}");
            } else {
                start_server(&server, &client, &listen, env, shared_data.as_deref(), &image)?
            }
        }
        ClusterCommand::Join { name, shared_data, no_start, offer, save, install_services } => {
            let dir = folder(state, "worker")?;
            if (install_services || no_start) && !save && offer != Default::default() {
                let mode = if install_services { "--install-services" } else { "--no-start" };
                bail!("{mode} requires --save when you specify worker settings. Repeat podly cluster join with --save");
            }
            let offer = if install_services || (no_start && save) {
                let offer = offer.resolve(&dir)?;
                offer.capacity()?;
                offer
            } else {
                offer
            };
            join(&dir, &client, &name.unwrap_or_else(|| env.hostname()), shared_data.as_deref())?;
            if !no_start && !install_services {
                worker(WorkerCommand::Start { offer, save }, state)
                    .context("worker registration succeeded. Correct the problem and run podly worker start with the desired settings")?;
            } else {
                if save {
                    offer.save(&dir)?;
                }
                if install_services {
                    let lock = super::work::running(&dir, true)?;
                    ensure!(super::work::activate(&dir)?, "worker start canceled by stop");
                    drop(lock);
                    println!("{}", services::install(state, services::WORKER, &["worker", "service"], || Ok(()))?);
                }
            }
        }
        command => return run_client(command, Client::open(&client)),
    }
    Ok(0)
}

fn run_client(command: ClusterCommand, client: Result<Client>) -> Result<i32> {
    let json =
        matches!(&command, ClusterCommand::Submit(options) | ClusterCommand::Resubmit { options, .. } if options.json);
    let result = match client {
        Ok(mut client) => client.run(command),
        Err(error) => {
            rejected(&command, &format!("{error:#}"))?;
            if matches!(command, ClusterCommand::Wait { .. }) {
                crate::output::error(format_args!("{error:#}"));
                return Ok(3);
            }
            Err(error)
        }
    };
    if json && let Err(error) = &result {
        let report = Response { id: None, error: Some(format!("{error:#}")) };
        writeln!(stdout().lock(), "{}", serde_json::to_string(&report)?)?;
    }
    result
}

pub fn worker(command: WorkerCommand, state: &Path) -> Result<()> {
    match command {
        WorkerCommand::Doctor { json } => {
            folder(state, "worker")?;
            ensure!(doctor::run(state, true, json)? == 0, "worker checks failed");
            Ok(())
        }
        WorkerCommand::JobHelper { folder, args, time_limit } => {
            container::help(&folder, &args, &crate::cli::install_stop_flag(), time_limit)
        }
        WorkerCommand::Stop { drain, wait } => {
            super::work::stop(&folder(state, "worker")?, drain, wait)?;
            if wait {
                eprintln!("Worker stopped. The worker list can show the last report for up to 10 seconds.");
            }
            Ok(())
        }
        WorkerCommand::Service => run_worker(state, Default::default(), false, false),
        WorkerCommand::Start { offer, save } => {
            if services::installed(state, services::WORKER)? {
                ensure!(
                    save || offer == Default::default(),
                    "use --save to change worker settings for the installed service"
                );
                let dir = folder(state, "worker")?;
                let lock = super::work::running(&dir, true)?;
                let offer = offer.resolve(&dir)?;
                offer.capacity()?;
                if save {
                    offer.save(&dir)?;
                }
                ensure!(super::work::activate(&dir)?, "worker start canceled by stop");
                drop(lock);
                return services::start();
            }
            run_worker(state, offer, save, true)
        }
    }
}

fn run_worker(state: &Path, offer: super::resources::Offer, save: bool, explicit: bool) -> Result<()> {
    let program = PathBuf::from("/proc/self/exe");
    let dir = folder(state, "worker")?;
    let Some(_running) = super::work::running(&dir, explicit)? else { return Ok(()) };
    let offer = offer.resolve(&dir)?;
    let mut worker = super::work::Worker::open(&dir, program, &offer)?;
    let checked = worker.check();
    if save {
        checked.context("Podly did not save the worker settings. Repeat the worker options with --save after correcting the problem")?;
        offer.save(&dir)?;
    } else {
        checked?;
    }
    if explicit && !super::work::activate(&dir)? {
        return Ok(());
    }
    worker.run(&dir, &crate::cli::install_stop_flag())
}

fn start_server(
    folder: &Path,
    client: &Path,
    listen: &str,
    env: &dyn HostEnv,
    shared: Option<&Path>,
    image: &str,
) -> Result<()> {
    let listener = TcpListener::bind(listen).with_context(|| format!("cannot listen on {listen}"))?;
    let (mut server, key) = Server::open(&folder.join("server.db"))?;
    let pin = super::images::local(image)?;
    let volume = Volume::server(folder, shared)?;
    let here = listener.local_addr()?;
    // The user of this machine can do everything.
    let mut admin = here;
    if here.ip().is_unspecified() {
        admin.set_ip(if here.is_ipv4() {
            std::net::Ipv4Addr::LOCALHOST.into()
        } else {
            std::net::Ipv6Addr::LOCALHOST.into()
        });
    }
    let local = Membership { token: secret()?, server: key.id.clone(), addresses: admin.to_string() };
    server.set_admin(&local.id())?;
    save(client, &local)?;
    let addresses = if here.ip().is_unspecified() {
        // The name helps if the IP address changes. Not every network knows it, and asking for it can take long.
        let hosts = own_address().map(|ip| ip.to_string()).into_iter().chain([env.hostname()]);
        hosts.map(|host| format!("{host}:{}", here.port())).collect::<Vec<_>>().join(",")
    } else {
        here.to_string()
    };
    println!("listening on {here}");
    serve(folder, server, key, &listener, addresses, volume, pin)
}

/// The address that other machines most likely see. This sends nothing.
fn own_address() -> Option<IpAddr> {
    let socket = UdpSocket::bind("0.0.0.0:0").ok()?;
    socket.connect("192.0.2.1:9").ok()?;
    Some(socket.local_addr().ok()?.ip()).filter(|ip| !ip.is_unspecified() && !ip.is_loopback())
}

fn save(folder: &Path, member: &Membership) -> Result<()> {
    let new = folder.join("server.new");
    let _ = fs::remove_file(&new);
    let mut file = fs::File::options().create_new(true).write(true).mode(0o600).open(&new)?;
    file.write_all(&serde_json::to_vec(member)?)?;
    file.sync_all()?;
    Ok(fs::rename(new, folder.join("server.json"))?)
}

struct Invitation {
    server: String,
    secret: String,
    addresses: String,
}

/// `podly:SERVER-SECRET@HOST:PORT,HOST:PORT`
fn read_invitation(text: &str) -> Option<Invitation> {
    let line = text.trim().trim_start_matches("\x1b[200~").trim_end_matches("\x1b[201~");
    let (keys, addresses) = line.strip_prefix("podly:")?.split_once('@')?;
    let (server, secret) = keys.split_once('-')?;
    let right = [server, secret].iter().all(|key| key.len() == 32) && !addresses.is_empty();
    let [server, secret, addresses] = [server, secret, addresses].map(String::from);
    right.then_some(Invitation { server, secret, addresses })
}

fn join(worker: &Path, client: &Path, name: &str, shared: Option<&Path>) -> Result<()> {
    // Not an argument, so that it stays out of the shell history.
    let mut line = String::new();
    let interactive = stdin().is_terminal();
    loop {
        if interactive {
            eprint!("Paste the invitation and press Enter: ");
            stderr().flush()?;
        }
        line.clear();
        if stdin().read_line(&mut line)? == 0 || !interactive || !line.trim().is_empty() {
            break;
        }
    }
    let Invitation { server, secret, addresses } = read_invitation(&line).context("this is not an invitation")?;
    if interactive {
        eprintln!("Connecting to {} …", crate::output::plain(&addresses));
    }
    let mut journal = Journal::open(&worker.join("journal.db")).with_context(|| {
        format!(
            "cannot open the worker journal. For a running, registered worker, use podly worker stop --drain --wait first. {}",
            super::REJOIN
        )
    })?;
    let mut member = journal.join(&server, &addresses)?;
    let file = worker.join(format!("volume-{}.json", member.id()));
    let volume = match shared {
        Some(path) => Some(Volume::open(path)?),
        None => Volume::load(&file)?,
    };
    let registered = match ask(
        &mut member,
        &Request::Join { secret, name: name.into(), volume: volume.as_ref().map(|v| v.id.clone()) },
        &[],
    )?
    .0
    {
        Reply::Joined(registered) => registered,
        Reply::Refused(why) => bail!("{why}"),
        _ => bail!("unexpected answer"),
    };
    Volume::save(&file, &volume)?;
    journal.joined(&member)?;
    // Doctor needs the worker credentials even when the local client is an admin.
    save(worker, &member)?;
    // On the server's own machine, the user can do more than this member.
    if !Client::open(client).is_ok_and(|known| known.0.server == server && known.0.token != member.token) {
        save(client, &member)?;
    }
    if registered != name {
        eprintln!("This worker already belongs to the cluster as {registered}. Rejoining keeps the registered name.");
    }
    println!("{registered} joined");
    Ok(())
}

struct Client(Membership);

pub(crate) fn access(state: &Path, ws: &Path) -> Result<PathBuf> {
    let project = project_id(ws);
    let mut client = Client::open(&state.join("cluster/client"))?;
    let Reply::Done = client.ask(&Request::Access { project: project.clone() })?.0 else { bail!("unexpected answer") };
    let dir = state.join("cluster/server/agents").join(project);
    ensure!(dir.join("socket").try_exists()?, "run --cluster on the server machine");
    Ok(dir)
}

pub(crate) fn project_id(ws: &Path) -> String {
    super::digest(ws.as_os_str().as_encoded_bytes())
}

#[derive(Serialize)]
struct Response {
    id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[derive(Serialize)]
struct CleanupReport {
    id: String,
    server: Option<bool>,
    shared: Option<bool>,
    logs: Option<bool>,
    /// Then the ID is that of the image.
    image: bool,
    dry_run: bool,
    error: Option<String>,
}

impl CleanupReport {
    fn skipped(id: String, dry_run: bool, error: Option<String>) -> Self {
        Self { id, server: Some(false), shared: Some(false), logs: Some(false), image: false, dry_run, error }
    }

    fn unchanged(&self) -> bool {
        self.error.is_none() && !self.image && ![self.server, self.shared, self.logs].contains(&Some(true))
    }

    fn print(&self, out: &mut impl Write, explicit: bool) -> Result<()> {
        let job = &self.id;
        if let Some(error) = &self.error {
            eprintln!("{job}: {error}");
            return Ok(());
        }
        let action = if self.dry_run { "would remove" } else { "removed" };
        if self.server == Some(true) {
            writeln!(out, "{job}: {action} server inputs and results")?;
        }
        if self.shared == Some(true) {
            writeln!(out, "{job}: {action} /shared/output/{job}")?;
        }
        if self.logs == Some(true) {
            writeln!(out, "{job}: {action} logs")?;
        }
        if self.image {
            writeln!(out, "{job}: {action} image")?;
        }
        if explicit && self.unchanged() {
            writeln!(out, "{job}: nothing to remove")?;
        }
        Ok(())
    }
}

#[derive(Default, Serialize)]
struct Line {
    #[serde(skip)]
    unmatched: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    selected: Option<bool>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    invalidated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    name: Option<String>,
    finished_at: Option<i64>,
    replaced_by: Option<String>,
    resolved_after: Vec<super::after::After>,
    #[serde(serialize_with = "cause_name")]
    cause: Option<Cause>,
    exit_code: Option<i32>,
    #[serde(skip)]
    logs: Message,
    #[serde(skip_serializing_if = "Option::is_none")]
    details: Option<Spec>,
    id: String,
    state: &'static str,
    worker: Option<String>,
    reason: Message,
    #[serde(skip_serializing_if = "Option::is_none")]
    results: Option<ResultsLine>,
}

/// The exit code has a field of its own.
fn cause_name<S: serde::Serializer>(cause: &Option<Cause>, to: S) -> Result<S::Ok, S::Error> {
    cause.map(Cause::name).serialize(to)
}

/// Where the files are that a job left in `output/`.
#[derive(Serialize)]
struct ResultsLine {
    /// `ready` on the server, `moving` or `paused` on their way there, `away`
    /// on a worker that does not answer now, `deleted`, or `lost`.
    state: &'static str,
    files: Option<u64>,
    bytes: Option<u64>,
    sent: Option<u64>,
    /// Known once the files are here or gone.
    delivery: Option<Delivery>,
    missing_logs: Vec<Stream>,
    problem: Message,
}

impl ResultsLine {
    fn text(&self) -> String {
        let size = size(self.bytes.unwrap_or_default());
        let text = match self.state {
            "ready" if self.files == Some(0) => String::new(),
            "ready" => format!("{}, {size}", counted(self.files.unwrap_or_default(), "regular file")),
            "moving" if self.bytes.is_none() => "results are on their way".into(),
            "moving" => {
                let part = self.sent.unwrap_or_default() as f64 / self.bytes.unwrap_or_default().max(1) as f64;
                format!("results {size}, {:.0}% copied", (part * 100.0).floor())
            }
            "paused" => format!("results {size}, waiting: the server's disk is almost full"),
            "away" => "results are on the worker".into(),
            "deleted" => "files deleted".into(),
            _ => "results are not on this server".into(),
        };
        Message::join(&[&text.into(), &self.problem], ", ").to_string()
    }
}

impl Client {
    fn sandbox(dir: &Path) -> Result<Self> {
        let server = fs::read_to_string(dir.join("server")).context("cannot open the sandbox cluster registration")?;
        let socket = dir.join("socket").to_str().context("invalid cluster directory")?.to_owned();
        Ok(Self(Membership { token: String::new(), server, addresses: format!("unix:{socket}") }))
    }

    fn open(folder: &Path) -> Result<Self> {
        let text = fs::read(folder.join("server.json")).context("this machine is not part of a cluster. Start one with `podly cluster init`, or join with `podly cluster join`")?;
        Ok(Self(serde_json::from_slice(&text)?))
    }

    fn ask(&mut self, request: &Request) -> Result<(Reply, Vec<u8>)> {
        call(&mut self.0, request, &[])
    }

    fn run(&mut self, command: ClusterCommand) -> Result<i32> {
        match command {
            ClusterCommand::Build { image, target, output, file, arguments, context } => {
                self.build_image(image, target, output, file, arguments, context)?;
            }
            ClusterCommand::Submit(options) => return self.queue(None, *options),
            ClusterCommand::Resubmit { old, options } => return self.queue(Some(old), *options),
            ClusterCommand::Collect { job, folder, only, timeout, json } => {
                let folder = folder.unwrap_or_else(|| PathBuf::from(&job));
                return self.collect(&job, &folder, &only, timeout, json);
            }
            ClusterCommand::Cleanup { jobs, dry_run, clean_shared_output, logs, json, yes, older_than, images } => {
                let mut jobs: Vec<_> = jobs.into_iter().map(|id| (id, false)).collect();
                let mut old_images = Vec::new();
                if let Some(age) = older_than {
                    ensure!(yes || dry_run, "preview --older-than with --dry-run or confirm deletion with --yes");
                    if images {
                        let Reply::Ids(ids) = self.ask(&Request::CleanImages { age, dry_run })?.0 else {
                            bail!("unexpected answer")
                        };
                        old_images = ids;
                    }
                    loop {
                        let after = jobs.last().map(|(id, _)| id.clone()).unwrap_or_default();
                        let Reply::CleanupPage(page) = self.ask(&Request::OlderThan { age, after, logs })?.0 else {
                            bail!("unexpected answer")
                        };
                        if page.is_empty() {
                            break;
                        }
                        jobs.extend(page);
                    }
                }
                // Complete all requested operations before writing to a pipe that may close early.
                let mut reports = jobs
                    .into_iter()
                    .map(|(id, already_clean)| {
                        if already_clean && !clean_shared_output {
                            return Ok(CleanupReport::skipped(id, dry_run, None));
                        }
                        let request = Request::Clean { job: id.clone(), dry_run, shared: clean_shared_output, logs };
                        let (server, shared, logs, error) = match self.ask(&request) {
                            Ok((Reply::Cleaned { server, shared, logs }, _)) => {
                                (Some(server), Some(shared), Some(logs), None)
                            }
                            Err(e) => (
                                None,
                                (!clean_shared_output).then_some(false),
                                (!logs).then_some(false),
                                Some(e.to_string()),
                            ),
                            _ => bail!("unexpected answer"),
                        };
                        Ok(CleanupReport { id, server, shared, logs, image: false, dry_run, error })
                    })
                    .collect::<Result<Vec<_>>>()?;
                let image = |id| CleanupReport { image: true, ..CleanupReport::skipped(id, dry_run, None) };
                reports.extend(old_images.into_iter().map(image));
                let mut out = stdout().lock();
                if json {
                    writeln!(out, "{}", serde_json::to_string(&reports)?)?;
                } else if older_than.is_some() && reports.iter().all(CleanupReport::unchanged) {
                    writeln!(out, "No files qualify for cleanup.")?;
                } else {
                    for report in &reports {
                        report.print(&mut out, older_than.is_none())?;
                    }
                }
                return Ok(i32::from(reports.iter().any(|r| r.error.is_some())));
            }
            ClusterCommand::Cancel { jobs, json } => {
                let mut results = Vec::new();
                let mut failed = false;
                for job in jobs {
                    let error = self.ask(&Request::Cancel { job: job.clone() }).err().map(|e| e.to_string());
                    if let Some(e) = &error {
                        failed = true;
                        if !json {
                            eprintln!("{job}: {e}");
                        }
                    }
                    results.push(Response { id: Some(job), error });
                }
                if json {
                    println!("{}", serde_json::to_string(&results)?);
                }
                return Ok(i32::from(failed));
            }
            ClusterCommand::Remove { name } => {
                let Reply::Ids(jobs) = self.ask(&Request::Remove { name: name.clone() })?.0 else {
                    bail!("unexpected answer")
                };
                eprintln!(
                    "Removed registration for {name}. Its previous assignments can no longer satisfy --after. A disconnected worker can still run jobs and write shared output."
                );
                if !jobs.is_empty() {
                    eprintln!("Lost assignments: {}. Check the original worker before resubmitting.", jobs.join(", "));
                }
            }
            ClusterCommand::Config { command: None } => {
                let Reply::Storage { shared, .. } = self.ask(&Request::Storage)?.0 else { bail!("unexpected answer") };
                match shared {
                    Some((_, gb)) => println!("shared-output-gb {gb}"),
                    None => println!("Shared storage is disabled"),
                }
            }
            ClusterCommand::Config { command: Some(ConfigCommand::Set { gb, .. }) } => {
                self.ask(&Request::SetLimit { gb })?;
                println!("Shared output limit for new jobs: {gb} GB");
            }
            ClusterCommand::Invite => {
                let Reply::Invitation { secret, addresses } = self.ask(&Request::Invite)?.0 else {
                    bail!("unexpected answer")
                };
                writeln!(stdout().lock(), "podly:{}-{secret}@{addresses}", self.0.server)
                    .context("cannot write the invitation")?;
            }
            ClusterCommand::Logs { job, stderr, follow, tail } => {
                return self.logs(&job, if stderr { Stream::Stderr } else { Stream::Stdout }, follow, tail);
            }
            ClusterCommand::Wait { jobs, any, timeout, json } => return self.wait(jobs, any, timeout, json, false),
            ClusterCommand::Dashboard { interval } => dashboard::run(self, interval)?,
            ClusterCommand::Workers { json } => print_workers(self.workers()?, json)?,
            ClusterCommand::Status { json, job, all } => {
                if let Some(id) = job {
                    let line = match self.lookup(&id) {
                        Ok(line) => line,
                        Err(e) => {
                            if json {
                                print_lines(&[Line::error(&id, format!("{e:#}"))], true, true)?;
                            } else {
                                eprintln!("podly: {e:#}");
                            }
                            return Ok(3);
                        }
                    };
                    print_lines(&[line], true, json)?;
                } else {
                    print_lines(&self.status(all)?, false, json)?;
                }
            }
            ClusterCommand::Doctor { .. }
            | ClusterCommand::UninstallServices { .. }
            | ClusterCommand::Init { .. }
            | ClusterCommand::Join { .. } => {
                bail!("this command needs the operator on the host. Use podly cluster workers to check capacity")
            }
        }
        Ok(0)
    }

    fn status(&mut self, all_jobs: bool) -> Result<Vec<Line>> {
        let mut waits = HashMap::new();
        let mut histories = HashMap::new();
        let (mut all, mut last, mut delivered) = (HashMap::new(), 0, HashMap::new());
        loop {
            let Reply::List { jobs, results, seen, workers, names, pending, history } = self
                .ask(&if all_jobs {
                    Request::List { seen: last }
                } else {
                    Request::Overview { skip: usize::try_from(last)? }
                })?
                .0
            else {
                bail!("unexpected answer")
            };
            for job in &jobs {
                waits.remove(&job.id);
            }
            waits.extend(pending);
            histories.extend(history);
            delivered.extend(results.into_iter().map(|results| (results.job.clone(), results)));
            // A job that changed in the meantime comes again.
            all.extend(jobs.into_iter().map(|job| (job.id.clone(), job)));
            if seen == last {
                let mut all: Vec<_> = all.into_values().collect();
                all.sort_by_key(|job| {
                    (
                        job.end.is_some(),
                        job.end.is_none() && job.worker.is_none(),
                        histories.get(&job.id).map(|h| h.position),
                    )
                });
                return Ok(all
                    .into_iter()
                    .map(|job| {
                        let results = delivered.remove(&job.id);
                        let mut line = self.describe(job, results, &workers, &names, &mut waits, &mut histories);
                        line.details = None;
                        line
                    })
                    .collect());
            }
            last = seen;
        }
    }

    fn describe(
        &self,
        job: Job,
        results: Option<Results>,
        workers: &[Worker],
        names: &[(String, String)],
        pending: &mut HashMap<String, super::after::Pending>,
        history: &mut HashMap<String, super::serve::History>,
    ) -> Line {
        let own = job.server == self.0.server;
        let holder = workers.iter().find(|worker| worker.open.contains(&job.id));
        let granted = names.iter().find(|(id, _)| Some(id) == job.worker.as_ref()).map(|(_, name)| name.clone());
        let (state, reason) = match (&job.end, holder) {
            (Some(end), _) => {
                let state = match end.outcome {
                    Outcome::Succeeded => "succeeded",
                    Outcome::Failed => "failed",
                    Outcome::NotStarted if end.cause == Cause::MissingDependency => "failed",
                    Outcome::NotStarted => "not started",
                };
                (state, end.text())
            }
            (None, Some(worker)) if worker.online => ("running", Message::default()),
            (None, Some(_)) => ("running", "its worker does not answer now".into()),
            (None, None) if own && job.worker.is_none() => ("queued", Message::default()),
            (None, None) if own && granted.is_some() => ("starting", Message::default()),
            (None, None) if job.worker.is_some() && granted.is_none() => {
                ("lost", "its worker was removed or has not joined this server".into())
            }
            (None, None) => {
                let joined: Vec<_> = workers.iter().map(|worker| worker.name.as_str()).collect();
                let not_on = if joined.is_empty() { "no worker has joined yet".into() } else { joined.join(" and ") };
                ("lost", format!("from an earlier server. These workers do not have it: {not_on}").into())
            }
        };
        let worker = holder.map(|worker| worker.name.clone()).or(granted);
        let ran = job.end.as_ref().is_some_and(|end| end.outcome != Outcome::NotStarted);
        let results = ran.then(|| find_results(&job.id, results, workers, worker.as_deref()));
        let details = serde_json::from_str::<Spec>(&job.spec).ok();
        let name = details.as_ref().and_then(|s| s.name.clone());
        let cause = job.end.as_ref().map(|end| end.cause);
        let exit_code = if let Some(Cause::Exited(code)) = cause { Some(code) } else { None };
        let logs = job.end.map(|end| end.logs).unwrap_or_default();
        let id = job.id;
        let mut line =
            Line { id, state, worker, reason, results, name, cause, exit_code, logs, details, ..Default::default() };
        line.history(history);
        line.explain(pending.remove(&line.id), workers);
        line
    }
}

mod build;
mod collect;
mod dashboard;
mod doctor;
mod inspect;
mod services;
mod submit;
mod terminal;
use inspect::{print_lines, print_workers};

fn find_results(job: &str, results: Option<Results>, workers: &[Worker], had: Option<&str>) -> ResultsLine {
    if let Some(Results { list, files, bytes, report, .. }) = results {
        let state = if list.is_some() {
            "ready"
        } else if report.delivery == Delivery::Lost {
            "lost"
        } else {
            "deleted"
        };
        let Report { delivery, missing_logs, problem, .. } = report;
        let (files, bytes) = (Some(files), Some(bytes));
        return ResultsLine { state, files, bytes, sent: bytes, delivery: Some(delivery), missing_logs, problem };
    }
    let worker = workers.iter().find(|worker| Some(worker.name.as_str()) == had);
    let moving = worker.and_then(|worker| worker.moving.iter().find(|moving| moving.job == job));
    let state = match (worker, moving) {
        (Some(worker), Some(moving)) if worker.online => {
            if moving.paused {
                "paused"
            } else {
                "moving"
            }
        }
        // Only an explicit report of an earlier delivery proves loss. A
        // partial worker report is not proof of a missing result.
        (Some(_), _) => "away",
        // After a restart of the server, nobody knows until the worker asks again.
        (None, _) if had.is_some() => "away",
        (None, _) => "lost",
    };
    // Without a size, nobody has looked at them yet.
    let (bytes, sent) = moving.filter(|moving| moving.bytes > 0).map(|moving| (moving.bytes, moving.sent)).unzip();
    ResultsLine {
        state,
        files: None,
        bytes,
        sent,
        delivery: None,
        missing_logs: Vec::new(),
        problem: Message::default(),
    }
}

fn is_new(folder: &Path) -> Result<()> {
    match folder.symlink_metadata() {
        Ok(_) => bail!("{} exists already. Name a new folder", folder.display()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e).with_context(|| format!("cannot create {}", folder.display())),
    }
}

/// Says on a terminal how much is left, if it takes long.
struct Progress {
    what: &'static str,
    all: u64,
    start: Instant,
    told: Option<Instant>,
}

impl Progress {
    fn new(what: &'static str, all: u64) -> Self {
        Self { what, all, start: Instant::now(), told: None }
    }

    fn left(&mut self, left: u64) {
        let due = self
            .told
            .map_or(self.start.elapsed() > Duration::from_secs(1), |told| told.elapsed() > Duration::from_millis(200));
        if due && stderr().is_terminal() {
            eprint!("\r\x1b[Kpodly: {} {} of {}", self.what, size(self.all - left), size(self.all));
            self.told = Some(Instant::now());
        }
    }
}

impl Drop for Progress {
    fn drop(&mut self) {
        if self.told.is_some() {
            eprint!("\r\x1b[K");
        }
    }
}
