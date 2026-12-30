//! The commands `podly cluster` and `podly worker`.
use std::{
    collections::HashMap,
    fs,
    io::{IsTerminal, Write, stderr, stdin, stdout},
    net::{IpAddr, TcpListener, UdpSocket},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use serde::Serialize;

use super::{
    Job, Journal, Membership, Outcome, Results, Server, container,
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
    /// Check the operator’s host, connectivity, storage, Podman, images and services
    Doctor {
        /// Print JSON
        #[arg(long)]
        json: bool,
    },
    /// Build an image inside podly run --cluster. Workers fetch missing layers on demand.
    ///
    /// Podly prints the immutable ID after a successful upload. A failed build
    /// leaves the previous name unchanged. Only the build can use the sandbox
    /// network allowlist. Jobs run offline.
    #[command(after_help = "Examples inside the sandbox:
  image_id=$(podly cluster build --image game game-image)
  podly cluster submit --image \"$image_id\" --image-entrypoint --wait
  podly cluster build --target files --output type=local,dest=./export game-image")]
    Build {
        /// Project-local name for the new image
        #[arg(long, required_unless_present = "output")]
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
        /// Install the server as a systemd user service and enable linger for this account
        #[arg(long)]
        install_services: bool,
        /// Local image to pin for jobs without --image
        #[arg(long, default_value = "localhost/podly-base")]
        image: String,
        /// Address and port for the other machines
        #[arg(long, value_name = "ADDRESS", default_value = "0.0.0.0:7312")]
        listen: String,
        /// Use an existing shared folder on every machine. Podly remembers the path.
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
        /// Register this machine without starting the worker
        #[arg(long)]
        no_start: bool,
        /// Remember these worker settings for later runs
        #[arg(long)]
        save: bool,
        #[command(flatten)]
        offer: super::resources::Offer,
        /// Name in the cluster (default: the host name)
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
    /// Remove a machine that is gone for good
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
    #[command(group(clap::ArgGroup::new("source").required(true).args(["script","cmd","entrypoint","image_entrypoint"])))]
    #[command(after_help = "Examples:
  podly cluster submit --cmd 'echo hello'
  podly cluster submit ./run.py
  podly cluster submit --input ./run.py --cmd './input/run.py'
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
    /// Replace a queued, unsuccessful or lost job. Downstream jobs follow the replacement.
    ///
    /// Podly prints a new ID and keeps unchanged settings, images and inputs.
    /// To send edited sources, use podly cluster resubmit ID --worktree .
    /// A queued job keeps its place. Supply missing inputs again after disk loss.
    /// Check a lost worker before resubmitting. The original job might still run.
    Resubmit {
        /// Job to replace
        #[arg(value_name = "ID")]
        old: String,
        #[command(flatten)]
        options: Box<Submission>,
    },
    /// Read-only terminal dashboard. Arrows select a worker or job, Enter opens details.
    ///
    /// Space toggles worker charts. Press e for all charts. Tab switches
    /// detail views. Esc returns to the list. Press q to quit.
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
    /// Wait for all named jobs. A client timeout leaves the jobs alone.
    ///
    /// Exit codes are 0 for success, 1 for failure, 2 for canceled, lost or
    /// unstarted jobs, 3 for lookup errors, 4 for no matching worker for 60
    /// seconds, 5 for blocked dependencies and 124 for a client timeout.
    Wait {
        /// Job IDs
        #[arg(required = true, value_name = "ID")]
        jobs: Vec<String>,
        /// Return when the first job ends
        #[arg(long)]
        any: bool,
        /// Maximum wait, for example 30s or 2h (exit 124 on timeout)
        #[arg(long,value_name="TIME",value_parser=seconds)]
        timeout: Option<u32>,
        /// Print JSON
        #[arg(long)]
        json: bool,
    },
    /// Show one job or list running jobs, the first 20 queued and the last 10 finished
    ///
    /// The details show requested and resolved dependencies. JSON includes the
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
    /// Cancel queued or running jobs
    Cancel {
        /// Job IDs
        #[arg(required = true, value_name = "ID")]
        jobs: Vec<String>,
        /// Print JSON
        #[arg(long)]
        json: bool,
    },
    /// Wait for results and copy output/ into a new directory
    ///
    /// The client never overwrites a directory. The client copies available
    /// files even after job failure and exits 1 for an unsuccessful job.
    Collect {
        /// ID of the job
        #[arg(value_name = "ID")]
        job: String,
        /// Folder to create (default: the ID)
        #[arg(value_name = "DIR")]
        folder: Option<PathBuf>,
        /// Only this file or folder (repeatable)
        #[arg(long, value_name = "PATH")]
        only: Vec<String>,
    },
    /// Delete the inputs and results of jobs that are over, to free disk space
    ///
    /// On the server, --older-than selects jobs from all projects. A sandbox
    /// can clean up only the current project. The server keeps job records.
    /// Use --logs to delete logs and
    /// --clean-shared-output to delete shared output. Preview either operation
    /// with --dry-run. Unfinished consumers protect required server files.
    Cleanup {
        /// Select jobs that finished at least this long ago, such as 7d or 24h
        #[arg(long,value_name="AGE",value_parser=seconds,conflicts_with="jobs")]
        older_than: Option<u32>,
        /// Confirm deletion with --older-than
        #[arg(long, requires = "older_than")]
        yes: bool,
        /// Also delete stdout and stderr
        #[arg(long)]
        logs: bool,
        /// Report each job as JSON
        #[arg(long)]
        json: bool,
        /// Preview changes without removing files
        #[arg(long)]
        dry_run: bool,
        /// Also delete /shared/output/ID. Other jobs may still read these files.
        #[arg(long)]
        clean_shared_output: bool,
        /// IDs of the jobs
        #[arg(required_unless_present = "older_than", value_name = "ID")]
        jobs: Vec<String>,
    },
    /// Print raw stdout or stderr
    ///
    /// Podly retains up to 64 MiB per stream, keeping both ends of long logs.
    Logs {
        /// ID of the job
        #[arg(value_name = "ID")]
        job: String,
        /// Continue until the job has sent the last bytes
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

#[derive(Debug, clap::Args, Default)]
pub struct ResourceOptions {
    /// Number of CPUs to reserve (default 1)
    #[arg(long, value_parser=clap::value_parser!(u32).range(1..))]
    pub cpus: Option<u32>,
    /// Memory to reserve in GB (default 4)
    #[arg(long, value_parser=clap::value_parser!(u32).range(1..))]
    pub ram_gb: Option<u32>,
    /// Reserve local scratch space in GB on workers with a scratch budget (default 1, no quota)
    #[arg(long)]
    pub scratch_gb: Option<u32>,
    /// Number of whole GPUs to reserve (default 0). A worker uses --gpus to select indices.
    #[arg(long)]
    pub gpus: Option<u32>,
    /// Require a GPU model, for example L4
    #[arg(long)]
    pub gpu_model: Option<String>,
    /// Minimum memory in GB on each GPU
    #[arg(long)]
    pub gpu_memory_gb: Option<u32>,
    /// Run on this worker only
    #[arg(long)]
    pub worker: Option<String>,
    /// Require this tag on the worker (repeatable)
    #[arg(long = "tag")]
    pub tags: Vec<String>,
    /// Keep other jobs off the worker for the duration of this job
    #[arg(long)]
    pub exclusive: bool,
}

impl ResourceOptions {
    fn apply(self, r: &mut super::placement::Request) {
        r.cpus = self.cpus.unwrap_or(r.cpus);
        r.ram_gb = self.ram_gb.unwrap_or(r.ram_gb);
        r.scratch_gb = self.scratch_gb.unwrap_or(r.scratch_gb);
        r.gpus = self.gpus.unwrap_or(r.gpus);
        if r.gpus == 0 && self.gpus.is_some() {
            r.gpu_model = None;
            r.gpu_memory_gb = None;
        }
        if let Some(model) = self.gpu_model {
            r.gpu_model = Some(model);
        }
        if let Some(memory) = self.gpu_memory_gb {
            r.gpu_memory_gb = Some(memory);
        }
        if let Some(worker) = self.worker {
            r.worker = Some(worker);
        }
        if !self.tags.is_empty() {
            r.tags = self.tags;
        }
        r.exclusive |= self.exclusive;
    }
}

#[derive(Debug, clap::Args)]
pub struct Submission {
    /// Reuse a private workspace for this --worktree. Builds start clean by default.
    ///
    /// Builds with the same project, worktree and name run in sequence.
    /// Podly updates the sources. The build tool manages generated files.
    /// Podly can wait up to 30 seconds for the previous worker.
    #[arg(long, value_name = "NAME")]
    incremental: Option<String>,
    /// Published project name or registered sha256:ID. Omit --image for the pinned cluster default.
    #[arg(long)]
    image: Option<String>,
    /// Name in status and the dashboard
    #[arg(long)]
    name: Option<String>,
    /// Set a job environment variable (repeatable)
    #[arg(long, short = 'e', value_name = "NAME=VALUE")]
    env: Vec<String>,
    /// Fail the job if this file is missing from output/ (repeatable)
    #[arg(long = "require-output", value_name = "PATH")]
    required: Vec<String>,
    /// Queue even when no online worker matches. Podly still warns.
    #[arg(long)]
    force: bool,
    /// Check files, permissions, dependencies and current worker offers without uploading or queuing
    #[arg(long,conflicts_with_all=["wait","collect"])]
    dry_run: bool,
    /// Print the ID to stderr and the final status to stdout. Use --quiet for just the ID on stdout.
    #[arg(long, conflicts_with = "collect", group = "waiting")]
    wait: bool,
    /// Limit the client wait, including result downloads with --collect. Exit 124 and leave the job running.
    #[arg(long,requires="waiting",value_name="TIME",value_parser=seconds)]
    timeout: Option<u32>,
    /// Print JSON
    #[arg(long)]
    json: bool,
    /// Print only the ID on stdout, even with --wait
    #[arg(long, short = 'q', conflicts_with_all=["json","dry_run"])]
    quiet: bool,
    /// Wait for success. Optionally copy output/PATH to input/NAME (repeatable).
    #[arg(long, value_name = "ID[/PATH[:NAME]]")]
    after: Vec<super::after::After>,
    #[command(flatten)]
    resources: ResourceOptions,
    /// Run a program directly without a shell. Put arguments after --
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
    /// Shell command or script text
    #[arg(long, value_name = "COMMAND", allow_hyphen_values = true)]
    cmd: Option<String>,
    /// Copy a file or directory into input/, following links (repeatable)
    #[arg(long, value_name = "PATH")]
    input: Vec<PathBuf>,
    /// Copy tracked and unignored files from a Git worktree into worktree/
    #[arg(long, value_name = "DIR")]
    worktree: Option<PathBuf>,
    /// Leave out a file or folder of the worktree (repeatable)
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
    /// Test the saved worker settings, including the runtime and GPUs. Check storage, server and service.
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
    /// Stop can cancel surviving jobs after a worker interruption. A drain
    /// reports any unfinished jobs or pending deliveries if the worker exited.
    Stop {
        /// Finish jobs already assigned to this worker
        #[arg(long)]
        drain: bool,
        /// Wait until the worker has returned the results and exited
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
    let folder = state.join("cluster").join(name);
    fs::create_dir_all(&folder)?;
    Ok(folder)
}

pub fn cluster(command: ClusterCommand, state: &Path, env: &dyn HostEnv) -> Result<i32> {
    if let Some(directory) = std::env::var_os("PODLY_CLUSTER_DIR") {
        let dir = PathBuf::from(directory);
        let server = fs::read_to_string(dir.join("server"))?;
        let socket = dir.join("socket").to_str().context("invalid cluster directory")?.to_owned();
        return Client(Membership { token: String::new(), server, addresses: format!("unix:{socket}") }).run(command);
    }
    let client = folder(state, "client")?;
    match command {
        ClusterCommand::Doctor { json } => return doctor::run(state, false, json),
        ClusterCommand::UninstallServices { disable_linger } => services::uninstall(state, disable_linger)?,
        ClusterCommand::Init { listen, shared_data, image, install_services } => {
            let server = folder(state, "server")?;
            if install_services {
                super::store::local(&server)?;
                super::images::local(&image)?;
                Volume::server(&server, shared_data.as_deref())?;
                services::install(
                    state,
                    services::SERVER,
                    &["cluster", "init", "--listen", &listen, "--image", &image],
                )?;
                let began = Instant::now();
                while !Client::open(&client).is_ok_and(|mut c| c.workers().is_ok()) {
                    ensure!(
                        began.elapsed() < Duration::from_secs(15),
                        "server did not start. Check journalctl --user -u podly-server"
                    );
                    thread::sleep(Duration::from_millis(100));
                }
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
            join(&dir, &client, &name.unwrap_or_else(|| env.hostname()), shared_data.as_deref())?;
            if !no_start && !install_services {
                worker(WorkerCommand::Start { offer, save }, state)
                    .context("worker registration succeeded. Correct the problem and run podly worker start with the desired settings")?;
            } else if save || install_services {
                let offer = offer.resolve(&dir)?;
                offer.capacity()?;
                if save {
                    offer.save(&dir)?;
                }
                if install_services {
                    drop(super::work::running(&dir, true)?);
                    services::install(state, services::WORKER, &["worker", "service"])?;
                }
            }
        }
        command => return Client::open(&client)?.run(command),
    }
    Ok(0)
}

pub fn worker(command: WorkerCommand, state: &Path) -> Result<()> {
    match command {
        WorkerCommand::Doctor { json } => {
            ensure!(doctor::run(state, true, json)? == 0, "worker checks failed");
            Ok(())
        }
        WorkerCommand::JobHelper { folder, args, time_limit } => {
            container::help(&folder, &args, &crate::cli::install_stop_flag(), time_limit)
        }
        WorkerCommand::Stop { drain, wait } => super::work::stop(&folder(state, "worker")?, drain, wait),
        WorkerCommand::Service => run_worker(state, Default::default(), false, false),
        WorkerCommand::Start { offer, save } => {
            if services::installed(state, services::WORKER)? {
                ensure!(
                    save || offer == Default::default(),
                    "use --save to change worker settings for the installed service"
                );
                let dir = folder(state, "worker")?;
                let _lock = super::work::running(&dir, true)?;
                if save {
                    let offer = offer.resolve(&dir)?;
                    offer.capacity()?;
                    offer.save(&dir)?;
                }
                drop(_lock);
                return services::start();
            }
            run_worker(state, offer, save, true)
        }
    }
}

fn run_worker(state: &Path, offer: super::resources::Offer, save: bool, explicit: bool) -> Result<()> {
    let program = PathBuf::from("/proc/self/exe");
    let dir = folder(state, "worker")?;
    let _running = super::work::running(&dir, explicit)?;
    let offer = offer.resolve(&dir)?;
    let mut worker = super::work::Worker::open(&dir, program, &offer)?;
    let checked = worker.check();
    if save {
        checked.context("Podly did not save the worker settings. Repeat the worker options with --save after correcting the problem")?;
        offer.save(&dir)?;
    } else {
        checked?;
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
    let volume = Volume::server(folder, shared)?;
    let pin = super::images::local(image)?;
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
    let mut journal = Journal::open(&worker.join("journal.db"))?;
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
    Volume::save(&worker.join("current-volume.json"), &volume)?;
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
    id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[derive(Serialize)]
struct Line {
    name: Option<String>,
    finished_at: Option<i64>,
    replaced_by: Option<String>,
    resolved_after: Vec<super::after::After>,
    exit_code: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    details: Option<Spec>,
    id: String,
    state: &'static str,
    worker: Option<String>,
    reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    results: Option<ResultsLine>,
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
    problem: String,
}

impl ResultsLine {
    fn text(&self) -> String {
        let size = size(self.bytes.unwrap_or_default());
        let text = match self.state {
            "ready" if self.files == Some(0) => String::new(),
            "ready" => format!("{}, {size}", counted(self.files.unwrap_or_default(), "file")),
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
        [text.as_str(), self.problem.as_str()]
            .into_iter()
            .filter(|text| !text.is_empty())
            .collect::<Vec<_>>()
            .join(", ")
    }
}

impl Client {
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
            ClusterCommand::Collect { job, folder, only } => {
                let folder = folder.unwrap_or_else(|| PathBuf::from(&job));
                is_new(&folder)?;
                return self.collect(&job, &folder, &only, None, false);
            }
            ClusterCommand::Cleanup { mut jobs, dry_run, clean_shared_output, logs, json, yes, older_than } => {
                if let Some(age) = older_than {
                    ensure!(yes || dry_run, "preview --older-than with --dry-run or confirm deletion with --yes");
                    loop {
                        let after = jobs.last().cloned().unwrap_or_default();
                        let Reply::Ids(page) = self.ask(&Request::OlderThan { age, after })?.0 else {
                            bail!("unexpected answer")
                        };
                        if page.is_empty() {
                            break;
                        }
                        jobs.extend(page);
                    }
                }
                let mut reports = Vec::new();
                let mut failed = false;
                for job in jobs {
                    let request = Request::Clean { job: job.clone(), dry_run, shared: clean_shared_output, logs };
                    let (server, shared, logs, error) = match self.ask(&request) {
                        Ok((Reply::Cleaned { server, shared, logs }, _)) => (server, shared, logs, None),
                        Err(e) => {
                            failed = true;
                            (false, false, false, Some(e.to_string()))
                        }
                        _ => bail!("unexpected answer"),
                    };
                    if json {
                        #[derive(Serialize)]
                        struct CleanupReport {
                            id: String,
                            server: bool,
                            shared: bool,
                            logs: bool,
                            dry_run: bool,
                            error: Option<String>,
                        }
                        reports.push(CleanupReport { id: job, server, shared, logs, dry_run, error });
                    } else if let Some(e) = error {
                        eprintln!("{job}: {e}");
                    } else {
                        let action = if dry_run { "would remove" } else { "removed" };
                        if server {
                            println!("{job}: {action} server inputs and results");
                        }
                        if shared {
                            println!("{job}: {action} /shared/output/{job}");
                        }
                        if logs {
                            println!("{job}: {action} logs");
                        }
                        if !server && !shared && !logs && older_than.is_none() {
                            println!("{job}: nothing to remove");
                        }
                    }
                }
                if json {
                    println!("{}", serde_json::to_string(&reports)?);
                }
                return Ok(i32::from(failed));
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
                    results.push(Response { id: job, error });
                }
                if json {
                    println!("{}", serde_json::to_string(&results)?);
                }
                return Ok(i32::from(failed));
            }
            ClusterCommand::Remove { name } => drop(self.ask(&Request::Remove { name })?),
            ClusterCommand::Config { command: None } => {
                let Reply::Storage { shared_output_gb, .. } = self.ask(&Request::Storage)?.0 else {
                    bail!("unexpected answer")
                };
                match shared_output_gb {
                    Some(gb) => println!("shared-output-gb {gb}"),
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
                self.logs(&job, if stderr { Stream::Stderr } else { Stream::Stdout }, follow, tail)?;
            }
            ClusterCommand::Wait { jobs, any, timeout, json } => return self.wait(jobs, any, timeout, json, false),
            ClusterCommand::Dashboard { interval } => dashboard::run(self, interval)?,
            ClusterCommand::Workers { json } => print_workers(self.workers()?, json)?,
            ClusterCommand::Status { json, job, all } => {
                if let Some(id) = job {
                    print_lines(&[self.lookup(&id)?], true, json)?;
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

    fn queue(&mut self, old: Option<String>, options: Submission) -> Result<i32> {
        let id = if let Some(value) = &options.id {
            let (id, origin) =
                value.split_once('@').context("repeat the full --id JOB_ID@SERVER_ID from the original error")?;
            super::check_id(id)?;
            ensure!(
                origin == self.0.server,
                "job {id} was submitted to another server and may have run there. Check the original server"
            );
            id.to_owned()
        } else {
            names::job_id()?
        };
        if let Some(folder) = &options.collect {
            is_new(folder)?;
        }
        let mut spec = if let Some(id) = &old {
            let Reply::List { jobs, results, workers, names, .. } = self.ask(&Request::Look { job: id.clone() })?.0
            else {
                bail!("unexpected answer")
            };
            let job = jobs.into_iter().next().context("unknown job")?;
            let mut spec: Spec =
                serde_json::from_str(&job.spec).context("the original job settings are no longer available")?;
            if spec.input.is_some() && results.first().is_some_and(|r| r.list.is_none()) {
                ensure!(
                    options.worktree.is_some() || !options.input.is_empty() || options.script.is_some(),
                    "the original inputs were deleted. Supply --worktree or --input"
                );
                notice(format_args!("the original inputs were deleted. Using only the supplied files"));
                spec.input = None;
            }
            let line = self.describe(job, results.into_iter().next(), &workers, &names);
            if line.state == "lost" {
                notice(format_args!("job {id} may still run on its original worker"));
            }
            spec
        } else {
            Spec::default()
        };
        if old.is_none() {
            spec.project = project_id(&crate::config::WorkspaceLocation::locate(&std::env::current_dir()?).ws);
        }
        if let Some(label) = options.image {
            let Reply::ImageId(id) = self.ask(&Request::Resolve { project: spec.project.clone(), label })?.0 else {
                bail!("unexpected answer")
            };
            spec.image = Some(id);
        }
        spec.replaces = old;
        options.resources.apply(&mut spec.resources);
        if options.time_limit.is_some() {
            spec.timeout = options.time_limit;
        }
        if !options.after.is_empty() {
            spec.after = options.after;
        }
        if !options.required.is_empty() {
            spec.required = options.required;
        }
        for path in &spec.required {
            ensure!(super::after::relative(path), "expected a file name relative to output/");
        }
        for variable in options.env {
            let (key, value) = variable.split_once('=').context("use --env NAME=VALUE")?;
            container::check_variable(key)?;
            spec.env.insert(key.into(), value.into());
        }
        let mut capture = Capture::default();

        if !options.mounts.is_empty() {
            spec.runtime.mounts = options.mounts;
        }
        if options.shm_size.is_some() {
            spec.runtime.shm_size = options.shm_size;
        }
        let direct = options.entrypoint.is_some() || options.image_entrypoint;
        let changed_command = direct || options.script.is_some() || options.cmd.is_some();
        if let Some(name) = options.name {
            spec.name = Some(name);
            spec.automatic_name = false;
        } else if spec.name.is_none() || changed_command && spec.automatic_name {
            spec.name = None;
            spec.automatic_name = true;
        }
        if changed_command {
            spec.command_file = false;
        }
        if direct {
            ensure!(
                !(options.image_entrypoint && options.entrypoint.is_some())
                    && options.cmd.is_none()
                    && options.script.is_none(),
                "select a single command or entrypoint"
            );
            spec.bash = false;
            spec.script.clear();
            spec.runtime.direct = Some(super::runtime::Direct { program: options.entrypoint, args: options.arguments });
        } else {
            ensure!(options.arguments.is_empty(), "arguments after -- need --entrypoint or --image-entrypoint");
            if options.cmd.is_some() || options.script.is_some() {
                spec.runtime.direct = None;
            }
        }
        spec.runtime.check()?;
        match (options.cmd, options.script) {
            (Some(cmd), None) => {
                spec.bash = true;
                spec.script = cmd;
            }
            (None, Some(path)) if path == Path::new("-") => {
                spec.bash = true;
                spec.script = std::io::read_to_string(stdin())?;
            }
            (None, Some(path)) => {
                spec.script = sources::script(&path, &mut capture)?;
                spec.bash = false;
                if spec.name.is_none() {
                    spec.name = path.file_stem().and_then(|n| n.to_str()).map(str::to_owned);
                }
            }
            (None, None) if direct || spec.replaces.is_some() => {}
            _ => bail!("submit a script or use --cmd"),
        }
        if spec.name.is_none() {
            spec.name =
                spec.command_text()?.lines().find(|s| !s.trim().is_empty()).map(|s| s.chars().take(128).collect());
        }
        for path in &options.input {
            sources::input(path, &mut capture)?;
        }
        if let Some(name) = options.incremental {
            ensure!(!name.is_empty(), "provide a workspace name");
            let dir = options.worktree.as_ref().context("--incremental needs --worktree DIR")?;
            spec.incremental = Some(super::workspace::Workspace { name, worktree: project_id(&dir.canonicalize()?) });
        }
        if let Some(dir) = &options.worktree {
            if let Some(space) = &mut spec.incremental {
                space.worktree = project_id(&dir.canonicalize()?);
            }
            for path in sources::worktree(dir, &options.exclude, &mut capture)? {
                notice(format_args!("left out {path}, which is a repository of its own"));
            }
        }
        if let Some(input) = &spec.input {
            self.inherit(input, &mut capture, options.worktree.is_some())?;
        }
        if changed_command {
            capture.tree.0.remove("command");
        }
        let mut command = None;
        if spec.bash && spec.script.len() > 64 * 1024 {
            let mut file = tempfile::NamedTempFile::new()?;
            file.write_all(spec.script.as_bytes())?;
            capture.add(vec![("command".into(), file.path().to_owned())])?;
            command = Some(file);
            spec.command_file = true;
            spec.script.clear();
        }
        ensure!(
            !spec.command_file || capture.tree.0.contains_key("command"),
            "the original command is missing. Supply --cmd or a script"
        );
        ensure!(spec.resources.tags.iter().all(|t| !t.trim().is_empty()), "a job tag cannot be empty");
        spec.resources.check()?;
        super::after::check_names(&spec.after, &capture.tree)?;
        let retry = options.id.is_some() && self.lookup(&id).is_ok();
        if !retry || options.dry_run {
            let resources = spec.resources.clone();
            let info = inspect::Preview::new(&resources, &capture.tree, self.workers()?);
            let problem = info.problem();
            if options.dry_run {
                self.submit(&id, spec, capture, true)?;
                info.show(options.json)?;
                if let Some(reason) = problem {
                    eprintln!("{reason}. Use --force to queue anyway.");
                    return Ok(i32::from(!options.force));
                }
                return Ok(0);
            }
            if let Some(reason) = problem {
                if !options.force {
                    eprintln!("{reason}. Use --force to queue anyway.");
                    return Ok(1);
                }
                eprintln!("Warning: {reason}. The job may wait indefinitely.");
            }
        }
        self.submit(&id, spec, capture, false)?;
        drop(command);
        if options.wait || options.collect.is_some() && options.json {
            if options.quiet {
                println!("{id}");
                stdout().flush()?;
            } else {
                eprintln!("{id}");
            }
        } else if options.json {
            println!("{}", serde_json::to_string(&Response { id: id.clone(), error: None })?);
        } else {
            println!("{id}");
        }
        if options.wait {
            return self.wait(vec![id], false, options.timeout, options.json, options.quiet);
        }
        if let Some(folder) = options.collect {
            stdout().flush()?;
            return self.collect(&id, &folder, &[], options.timeout, options.json);
        }
        Ok(0)
    }

    /// Only fetch the manifest. Unchanged files stay on the server.
    fn inherit(&mut self, list: &Content, capture: &mut Capture, worktree: bool) -> Result<()> {
        let dir = tempfile::tempdir()?;
        let store = Files::open(dir.path(), false)?;
        if have(&mut self.0, vec![list.clone()])? != [list.size] {
            ensure!(
                worktree || !capture.tree.0.is_empty(),
                "the original inputs are missing. Supply --worktree or --input"
            );
            notice(format_args!("the original inputs are missing. Using only the supplied files"));
            return Ok(());
        }
        download(
            vec![(list.clone(), 0)],
            |parts| Ok(self.ask(&Request::Get(parts))?.1),
            |part, bytes| store.put(std::slice::from_ref(part), bytes).map(|_| ()),
        )
        .context("cannot get the original inputs")?;
        let mut tree = store.tree(list)?;
        tree.0.retain(|name, _| {
            if name == "worktree" || name.starts_with("worktree/") {
                return !worktree;
            }
            let target = name.split('/').nth(1);
            target.is_none_or(|n| !capture.tree.0.contains_key(&format!("input/{n}")))
        });
        capture.tree.0.extend(tree.0);
        Ok(())
    }

    /// Send what the server does not have, and then the job. The server only
    /// accepts a job if it has all its files.
    fn submit(&mut self, id: &str, mut spec: Spec, mut capture: Capture, preview: bool) -> Result<()> {
        let list = tempfile::NamedTempFile::new()?;
        spec.input = if capture.tree.0.is_empty() { None } else { Some(capture.save(list.path())?) };
        let spec = serde_json::to_string(&spec)?;
        let request = Request::Submit { preview, server: self.0.server.clone(), job: id.into(), spec };
        if preview {
            self.ask(&request)?;
            return Ok(());
        }
        let mut upload = Upload::new(capture);
        for _ in 0..5 {
            match ask(&mut self.0, &request, &[]) {
                Err(e) if e.is::<super::link::Unanswered>() => {
                    bail!(
                        "{e:#}. Submission of job {id} is uncertain. Check podly cluster status {id}, or repeat the same command with --id {id}@{}",
                        self.0.server
                    );
                }
                Err(e) => return Err(e),
                Ok((Reply::Refused(why), _)) => bail!("{why}"),
                Ok((Reply::Done, _)) => return Ok(()),
                Ok((Reply::Missing, _)) => {}
                _ => bail!("unexpected answer"),
            }
            self.send(&mut upload)?;
        }
        bail!("the server keeps losing the files of this job")
    }

    fn send(&mut self, upload: &mut Upload) -> Result<()> {
        upload.compare(|files| have(&mut self.0, files))?;
        let mut progress = Progress::new("sending", upload.missing());
        while !upload.is_done() {
            upload.step(|parts, bytes| match call(&mut self.0, &Request::Put(parts), bytes)?.0 {
                    Reply::Have(sizes) => Ok(sizes),
                    Reply::Full => bail!(
                        "the disk of the server is almost full. Free some space, for example with `podly cluster cleanup ID`"
                    ),
                    _ => bail!("unexpected answer"),
                })?;
            progress.left(upload.missing());
        }
        Ok(())
    }

    /// Bound a read even if a server stops replying. Only the foreground
    /// thread writes files or publishes the destination directory.
    fn read_until(&mut self, request: Request, deadline: Option<Instant>) -> Result<(Reply, Vec<u8>)> {
        let Some(end) = deadline else { return self.ask(&request) };
        let mut reader = Client(self.0.clone());
        let (send, recv) = std::sync::mpsc::channel();
        thread::spawn(move || {
            let _ = send.send(reader.ask(&request));
        });
        recv.recv_timeout(end.saturating_duration_since(Instant::now()))?
    }

    fn collect(&mut self, id: &str, folder: &Path, only: &[String], timeout: Option<u32>, json: bool) -> Result<i32> {
        let deadline = timeout.map(|s| Instant::now() + Duration::from_secs(s.into()));
        match self.collect_until(id, folder, only, deadline, json) {
            Err(_) if deadline.is_some_and(|end| Instant::now() >= end) => {
                if json {
                    println!(
                        "{}",
                        serde_json::to_string(&Response { id: id.into(), error: Some("collection timed out".into()) })?
                    );
                }
                eprintln!("Collection timed out. The job is unchanged.");
                Ok(124)
            }
            result => result,
        }
    }

    fn collect_until(
        &mut self,
        id: &str,
        folder: &Path,
        only: &[String],
        deadline: Option<Instant>,
        json: bool,
    ) -> Result<i32> {
        let mut told = String::new();
        let (outcome, results, line) = loop {
            let Reply::List { jobs, results, workers, names, pending, mut history, .. } =
                self.read_until(Request::Look { job: id.into() }, deadline)?.0
            else {
                bail!("unexpected answer")
            };
            let (job, results) = (jobs.into_iter().next().context("unexpected answer")?, results.into_iter().next());
            if let Some(super::after::Pending::Blocked(by)) = pending.get(id) {
                bail!("job {id} is blocked by {by}");
            }
            let outcome = job.end.as_ref().map(|end| end.outcome);
            if let Some(end) = &job.end
                && end.outcome == Outcome::NotStarted
            {
                bail!("job {id} never started. {}", end.reason);
            }
            if let (Some(outcome), Some(results)) = (outcome, &results) {
                let mut line = self.describe(job, Some(results.clone()), &workers, &names);
                line.history(&mut history);
                line.details = None;
                break (outcome, results.clone(), line);
            }
            let line = self.describe(job, results, &workers, &names);
            ensure!(line.state != "lost", "job {id} is lost, {}", line.reason);
            let state = line.results.as_ref().map(|results| results.state);
            ensure!(state != Some("lost"), "the results of job {id} are not on this server");
            // Only what is new, and no more than one line for each state.
            let text = if state == Some("moving") { "copying the results to the server".into() } else { line.reason };
            let text = if text.is_empty() { line.state.into() } else { text };
            if text != told && stderr().is_terminal() {
                notice(format_args!("job {id}: {text}"));
                told = text;
            }
            let pause = Duration::from_millis(500);
            thread::sleep(deadline.map_or(pause, |end| end.saturating_duration_since(Instant::now()).min(pause)));
            ensure!(deadline.is_none_or(|end| Instant::now() < end), "collection timed out");
        };
        ensure!(
            results.problem != super::server::LOST_RESULTS,
            "the results of job {id} are not on this server. {}",
            results.problem
        );
        let list = results.list.with_context(|| format!("the files of job {id} are deleted"))?;
        self.fetch(&list, folder, only, deadline)?;
        if json {
            print_lines(&[line], true, true)?;
        }
        if !results.problem.is_empty() {
            notice(format_args!("job {id}: {}", results.problem));
        }
        if outcome != Outcome::Succeeded {
            notice(format_args!("job {id} did not succeed"));
        }
        Ok(i32::from(outcome != Outcome::Succeeded))
    }

    /// Get files from the server into a new folder, which appears when it is complete.
    fn fetch(&mut self, list: &Content, folder: &Path, only: &[String], deadline: Option<Instant>) -> Result<()> {
        let parent = folder.parent().filter(|parent| !parent.as_os_str().is_empty()).unwrap_or(Path::new("."));
        fs::create_dir_all(parent)?;
        let new = tempfile::Builder::new().prefix(".podly-").tempdir_in(parent)?;
        // The files go through a store of their own, which checks them.
        let store = Files::open(&new.path().join("store"), false)?;
        let mut get = |wanted: Vec<(Content, u64)>| {
            let mut left = wanted.iter().map(|(content, _)| content.size).sum();
            let mut progress = Progress::new("getting", left);
            download(
                wanted,
                |parts| Ok(self.read_until(Request::Get(parts), deadline)?.1),
                |part, bytes| {
                    left -= bytes.len() as u64;
                    progress.left(left);
                    store.put(std::slice::from_ref(part), bytes).map(|_| ())
                },
            )
        };
        get(vec![(list.clone(), 0)])?;
        let mut tree = store.tree(list)?;
        if !only.is_empty() {
            let wanted = |path: &str, name: &str| {
                path.strip_prefix(name).is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
            };
            for name in only {
                ensure!(tree.0.contains_key(name.trim_end_matches('/')), "the job left no `{name}`");
            }
            let on_the_way: Vec<_> = only.iter().map(|name| name.trim_end_matches('/')).collect();
            tree.0.retain(|path, _| on_the_way.iter().any(|name| wanted(path, name) || wanted(name, path)));
        }
        // A worker made this list. Do not follow it out of the folder.
        let outside =
            |entry: (&String, &Entry)| matches!(entry.1, Entry::Link(target) if !stays_inside(entry.0, target));
        ensure!(!tree.0.iter().any(outside), "the results have a link to something outside");
        get(store.missing(tree.contents())?)?;
        let results = new.path().join("results");
        fs::create_dir(&results)?;
        store.move_out(&tree, &results)?;
        ensure!(deadline.is_none_or(|end| Instant::now() < end), "collection timed out");
        is_new(folder)?;
        fs::rename(&results, folder).with_context(|| format!("cannot create {}", folder.display()))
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
                        let reason = waits.remove(&job.id);
                        let mut line = self.describe(job, results, &workers, &names);
                        line.history(&mut histories);
                        line.explain(reason, &workers);
                        line.details = None;
                        line
                    })
                    .collect());
            }
            last = seen;
        }
    }

    fn describe(&self, job: Job, results: Option<Results>, workers: &[Worker], names: &[(String, String)]) -> Line {
        let own = job.server == self.0.server;
        let holder = workers.iter().find(|worker| worker.open.contains(&job.id));
        let granted = names.iter().find(|(id, _)| Some(id) == job.worker.as_ref()).map(|(_, name)| name.clone());
        let (state, reason) = match (&job.end, holder) {
            (Some(end), _) => match end.outcome {
                Outcome::Succeeded => ("succeeded", end.reason.clone()),
                Outcome::Failed => ("failed", end.reason.clone()),
                Outcome::NotStarted if end.reason.starts_with(super::transfer::DEPENDENCY_ERROR) => {
                    ("failed", end.reason.clone())
                }
                Outcome::NotStarted => ("not started", end.reason.clone()),
            },
            (None, Some(worker)) if worker.online => ("running", String::new()),
            (None, Some(_)) => ("running", "its worker does not answer now".into()),
            (None, None) if own && job.worker.is_none() => ("queued", String::new()),
            (None, None) if own && granted.is_some() => ("starting", String::new()),
            (None, None) if job.worker.is_some() && granted.is_none() => {
                ("lost", "its worker was removed or has not joined this server".into())
            }
            (None, None) => {
                let joined: Vec<_> = workers.iter().map(|worker| worker.name.as_str()).collect();
                let not_on = if joined.is_empty() { "no worker has joined yet".into() } else { joined.join(" and ") };
                ("lost", format!("from an earlier server. These workers do not have it: {not_on}"))
            }
        };
        let worker = holder.map(|worker| worker.name.clone()).or(granted);
        let ran = job.end.as_ref().is_some_and(|end| end.outcome != Outcome::NotStarted);
        let results = ran.then(|| find_results(&job.id, results, workers, worker.as_deref()));
        let details = serde_json::from_str::<Spec>(&job.spec).ok();
        let name = details.as_ref().and_then(|s| s.name.clone());
        let exit_code = reason.strip_prefix("exit code ").and_then(|s| s.split_whitespace().next()?.parse().ok());
        Line {
            id: job.id,
            state,
            worker,
            reason,
            results,
            name,
            exit_code,
            details,
            finished_at: None,
            replaced_by: None,
            resolved_after: vec![],
        }
    }
}

mod build;
mod dashboard;
mod doctor;
mod inspect;
mod services;
mod terminal;
use inspect::{print_lines, print_workers};

fn find_results(job: &str, results: Option<Results>, workers: &[Worker], had: Option<&str>) -> ResultsLine {
    if let Some(Results { list, files, bytes, problem, .. }) = results {
        let state = if list.is_some() {
            "ready"
        } else if problem == super::server::LOST_RESULTS {
            "lost"
        } else {
            "deleted"
        };
        return ResultsLine { state, files: Some(files), bytes: Some(bytes), sent: Some(bytes), problem };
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
        // They stayed with an earlier server.
        (Some(worker), None) if worker.online => "lost",
        (Some(_), _) => "away",
        // After a restart of the server, nobody knows until the worker asks again.
        (None, _) if had.is_some() => "away",
        (None, _) => "lost",
    };
    // Without a size, nobody has looked at them yet.
    let (bytes, sent) = moving.filter(|moving| moving.bytes > 0).map(|moving| (moving.bytes, moving.sent)).unzip();
    ResultsLine { state, files: None, bytes, sent, problem: String::new() }
}

fn is_new(folder: &Path) -> Result<()> {
    ensure!(folder.symlink_metadata().is_err(), "{} exists already. Name a new folder", folder.display());
    Ok(())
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
