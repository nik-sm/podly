//! The commands `podly cluster` and `podly worker`.
use std::{
    fs,
    io::{Write, stderr, stdin},
    net::{IpAddr, TcpListener, UdpSocket},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, bail};
use serde::Serialize;

use super::{
    Job, Journal, Membership, Outcome, Role, Server, container,
    container::{Spec, Stream},
    link::ask,
    names, secret,
    serve::{Reply, Request, Worker, serve},
};
use crate::{output::print_table, runner::HostEnv};

#[derive(Debug, clap::Subcommand)]
pub enum ClusterCommand {
    /// Run the server of a cluster here, until you stop it
    Serve {
        /// Address and port for the other machines
        #[arg(long, value_name = "ADDRESS", default_value = "0.0.0.0:7312")]
        listen: String,
    },
    /// Print an invitation for all machines that join in the next ten minutes
    Invite {
        /// For machines that submit jobs. Without it, for workers
        #[arg(long)]
        client: bool,
    },
    /// Let this machine submit jobs. Asks for an invitation
    Join {
        /// Name in the cluster (default: the host name)
        #[arg(long)]
        name: Option<String>,
    },
    /// Remove a machine that is gone for good
    Remove {
        /// Name in the cluster
        name: String,
    },
    /// Queue a command, and print the ID of the job
    Submit {
        /// Shell command or script text
        #[arg(long, value_name = "COMMAND", allow_hyphen_values = true)]
        cmd: String,
        /// End the job after this many seconds
        #[arg(long, value_name = "SECONDS", default_value_t = 86_400)]
        time_limit: u32,
        /// Repeat a submission that got no answer
        #[arg(long)]
        id: Option<String>,
    },
    /// Show all jobs and how they ended
    Status {
        /// Emit all jobs as JSON
        #[arg(long)]
        json: bool,
    },
    /// Cancel a queued or running job
    Cancel {
        /// ID of the job
        #[arg(value_name = "ID")]
        job: String,
    },
    /// Print the output of a job
    Logs {
        /// ID of the job
        #[arg(value_name = "ID")]
        job: String,
        /// Show the error output instead
        #[arg(long)]
        stderr: bool,
    },
}

impl ClusterCommand {
    pub fn only_prints(&self) -> bool {
        matches!(self, Self::Status { .. } | Self::Logs { .. })
    }
}

#[derive(Debug, clap::Subcommand)]
pub enum WorkerCommand {
    /// Join a cluster as a worker. Asks for an invitation
    Join {
        /// Name in the cluster (default: the host name)
        #[arg(long)]
        name: Option<String>,
    },
    /// Run jobs here, until you stop it. Running jobs go on
    Run {
        /// Image for all jobs. `podly build` makes the default one
        #[arg(long, default_value = "localhost/podly-base")]
        image: String,
        /// How many jobs may run at once
        #[arg(long, value_name = "N", default_value_t = 1)]
        slots: usize,
    },
    /// Runs one job for the worker
    #[command(hide = true)]
    JobHelper {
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

pub fn cluster(command: ClusterCommand, state: &Path, env: &dyn HostEnv) -> Result<()> {
    let client = folder(state, "client")?;
    match command {
        ClusterCommand::Serve { listen } => start_server(&folder(state, "server")?, &client, &listen, env),
        ClusterCommand::Join { name } => join_as_client(&client, &name.unwrap_or_else(|| env.hostname())),
        command => Client::open(&client)?.run(command),
    }
}

pub fn worker(command: WorkerCommand, state: &Path, env: &dyn HostEnv) -> Result<()> {
    match command {
        WorkerCommand::JobHelper { folder, args } => container::help(&folder, &args, &crate::cli::install_stop_flag()),
        WorkerCommand::Join { name } => {
            join_as_worker(&folder(state, "worker")?, &name.unwrap_or_else(|| env.hostname()))
        }
        WorkerCommand::Run { image, slots } => {
            let program = PathBuf::from("/proc/self/exe");
            let mut worker = super::work::Worker::open(&folder(state, "worker")?, image, program, slots)?;
            worker.run(&crate::cli::install_stop_flag())
        }
    }
}

fn start_server(folder: &Path, client: &Path, listen: &str, env: &dyn HostEnv) -> Result<()> {
    let listener = TcpListener::bind(listen).with_context(|| format!("cannot listen on {listen}"))?;
    let (mut server, key) = Server::open(&folder.join("server.db"))?;
    let here = listener.local_addr()?;
    // The user of this machine can do everything.
    let local =
        Membership { token: secret()?, server: key.id.clone(), addresses: format!("127.0.0.1:{}", here.port()) };
    let _ = server.remove("local");
    server.add(&local.id(), "local", Role::Admin)?;
    save(client, &local)?;
    let addresses = if here.ip().is_unspecified() {
        // The name helps if the IP address changes. Not every network knows it, and asking for it can take long.
        let hosts = own_address().map(|ip| ip.to_string()).into_iter().chain([env.hostname()]);
        hosts.map(|host| format!("{host}:{}", here.port())).collect::<Vec<_>>().join(",")
    } else {
        here.to_string()
    };
    println!("listening on {here}");
    serve(folder, server, key, &listener, addresses)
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
    role: Role,
    server: String,
    secret: String,
    addresses: String,
}

/// `worker:SERVER-SECRET@HOST:PORT,HOST:PORT`
fn read_invitation(text: &str) -> Option<Invitation> {
    let (role, rest) = text.trim().split_once(':')?;
    let role = match role {
        "worker" => Role::Worker,
        "client" => Role::Client,
        _ => return None,
    };
    let (keys, addresses) = rest.split_once('@')?;
    let (server, secret) = keys.split_once('-')?;
    let right = [server, secret].iter().all(|key| key.len() == 32) && !addresses.is_empty();
    let [server, secret, addresses] = [server, secret, addresses].map(String::from);
    right.then_some(Invitation { role, server, secret, addresses })
}

fn ask_for_invitation(role: Role) -> Result<Invitation> {
    // Not an argument, so that it stays out of the shell history.
    eprint!("Invitation: ");
    stderr().flush()?;
    let mut line = String::new();
    stdin().read_line(&mut line)?;
    let invitation = read_invitation(&line).context("this is not an invitation")?;
    match (role, invitation.role) {
        (Role::Worker, Role::Client) => {
            bail!("this invitation is for a machine that submits jobs. Use it with `podly cluster join`")
        }
        (Role::Client, Role::Worker) => bail!("this invitation is for a worker. Use it with `podly worker join`"),
        _ => Ok(invitation),
    }
}

/// Tell the server about the new member. It is fine to repeat this.
fn enter(member: &mut Membership, invitation: Invitation, name: &str) -> Result<()> {
    let request = Request::Join { secret: invitation.secret, name: name.into() };
    match ask(member, &request, &[])?.0 {
        Reply::Done => Ok(()),
        Reply::Refused(why) => bail!("{why}"),
        _ => bail!("unexpected answer"),
    }
}

fn join_as_worker(folder: &Path, name: &str) -> Result<()> {
    let invitation = ask_for_invitation(Role::Worker)?;
    let mut journal = Journal::open(&folder.join("journal.db"))?;
    let mut member = journal.join(&invitation.server, &invitation.addresses)?;
    enter(&mut member, invitation, name)?;
    journal.joined(&member)?;
    println!("{name} joined");
    Ok(())
}

fn join_as_client(folder: &Path, name: &str) -> Result<()> {
    let invitation = ask_for_invitation(Role::Client)?;
    let (server, addresses) = (invitation.server.clone(), invitation.addresses.clone());
    let mut member = Membership { token: secret()?, server, addresses };
    enter(&mut member, invitation, name)?;
    save(folder, &member)?;
    println!("{name} joined");
    Ok(())
}

struct Client(Membership);

#[derive(Serialize)]
struct Line {
    id: String,
    state: &'static str,
    worker: Option<String>,
    reason: String,
}

impl Client {
    fn open(folder: &Path) -> Result<Self> {
        let text = fs::read(folder.join("server.json")).context("this machine is not part of a cluster. Start one with `podly cluster serve`, or join with `podly cluster join`")?;
        Ok(Self(serde_json::from_slice(&text)?))
    }

    fn ask(&mut self, request: &Request) -> Result<(Reply, Vec<u8>)> {
        match ask(&mut self.0, request, &[])? {
            (Reply::Refused(why), _) => bail!("{why}"),
            answer => Ok(answer),
        }
    }

    fn run(&mut self, command: ClusterCommand) -> Result<()> {
        match command {
            ClusterCommand::Submit { cmd, time_limit, id } => {
                let id = id.map_or_else(names::job_id, Ok)?;
                let spec = serde_json::to_string(&Spec { script: cmd, timeout: time_limit })?;
                let request = Request::Submit { server: self.0.server.clone(), job: id.clone(), spec };
                self.ask(&request).with_context(|| {
                    format!("no answer, so job {id} may exist or not. Check the status, or repeat this with --id {id}")
                })?;
                println!("{id}");
            }
            ClusterCommand::Cancel { job } => drop(self.ask(&Request::Cancel { job })?),
            ClusterCommand::Remove { name } => drop(self.ask(&Request::Remove { name })?),
            ClusterCommand::Invite { client } => {
                let role = if client { Role::Client } else { Role::Worker };
                let Reply::Invitation { secret, addresses } = self.ask(&Request::Invite { role })?.0 else {
                    bail!("unexpected answer")
                };
                println!("{}:{}-{secret}@{addresses}", if client { "client" } else { "worker" }, self.0.server);
            }
            ClusterCommand::Logs { job, stderr } => {
                let stream = if stderr { Stream::Stderr } else { Stream::Stdout };
                let mut from = 0;
                loop {
                    let (_, bytes) = self.ask(&Request::Read { job: job.clone(), stream, from })?;
                    if bytes.is_empty() {
                        break;
                    }
                    std::io::stdout().write_all(&bytes)?;
                    from += bytes.len() as u64;
                }
            }
            ClusterCommand::Status { json } => {
                let lines = self.status()?;
                if json {
                    println!("{}", serde_json::to_string(&lines)?);
                } else {
                    let rows: Vec<_> = lines
                        .into_iter()
                        .map(|line| [line.id, line.state.into(), line.worker.unwrap_or_default(), line.reason])
                        .collect();
                    print_table(["JOB", "STATE", "WORKER", "DETAILS"], &rows);
                }
            }
            ClusterCommand::Serve { .. } | ClusterCommand::Join { .. } => bail!("not a request"),
        }
        Ok(())
    }

    fn status(&mut self) -> Result<Vec<Line>> {
        let (mut all, mut last) = (Vec::<Job>::new(), 0);
        loop {
            let Reply::List { jobs, seen, workers, names } = self.ask(&Request::List { seen: last })?.0 else {
                bail!("unexpected answer")
            };
            if seen == last {
                return Ok(all.into_iter().map(|job| self.describe(job, &workers, &names)).collect());
            }
            // A job that changed in the meantime comes again.
            all.retain(|old| !jobs.iter().any(|job| job.id == old.id));
            all.extend(jobs);
            last = seen;
        }
    }

    fn describe(&self, job: Job, workers: &[Worker], names: &[(String, String)]) -> Line {
        let own = job.server == self.0.server;
        let holder = workers.iter().find(|worker| worker.open.contains(&job.id));
        let granted = names.iter().find(|(id, _)| Some(id) == job.worker.as_ref()).map(|(_, name)| name.clone());
        let (state, reason) = match (&job.end, holder) {
            (Some(end), _) => match end.outcome {
                Outcome::Succeeded => ("succeeded", end.reason.clone()),
                Outcome::Failed => ("failed", end.reason.clone()),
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
        Line { id: job.id, state, worker, reason }
    }
}
