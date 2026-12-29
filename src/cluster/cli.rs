//! Temporary commands, hidden as `podly next`. They get their final names when
//! the old cluster commands are removed.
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
    secret,
    serve::{Reply, Request, Worker, serve},
};
use crate::{output::print_table, runner::HostEnv};

#[derive(Debug, clap::Subcommand)]
pub enum Next {
    /// Run a server
    Serve {
        #[arg(long, default_value = "0.0.0.0:7312")]
        listen: String,
    },
    /// Print an invitation for workers, or for a machine that submits jobs
    Invite {
        #[arg(long)]
        client: bool,
    },
    /// Join a server. Asks for the invitation
    Join {
        #[arg(long)]
        name: Option<String>,
    },
    /// Remove a machine that is gone for good
    Remove {
        name: String,
    },
    /// Run jobs
    Work {
        #[arg(long, default_value = "localhost/podly-base")]
        image: String,
        #[arg(long, default_value_t = 1)]
        slots: usize,
    },
    /// Run a shell script as a job
    Submit {
        script: String,
        /// In seconds
        #[arg(long, default_value_t = 86_400)]
        timeout: u32,
        /// Repeat a submission that got no answer
        #[arg(long)]
        id: Option<String>,
    },
    Status {
        #[arg(long)]
        json: bool,
    },
    Cancel {
        job: String,
    },
    /// Print the output of a job
    Log {
        job: String,
        #[arg(long)]
        stderr: bool,
    },
    /// Used by the worker
    #[command(hide = true)]
    JobHelper {
        folder: PathBuf,
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
}

pub fn run(command: Next, state: &Path, env: &dyn HostEnv) -> Result<()> {
    let folder = |name| -> Result<PathBuf> {
        let folder = state.join("cluster").join(name);
        fs::create_dir_all(&folder)?;
        Ok(folder)
    };
    match command {
        Next::JobHelper { folder, args } => container::help(&folder, &args, &crate::cli::install_stop_flag()),
        Next::Serve { listen } => start_server(&folder("server")?, &folder("client")?, &listen, env),
        Next::Join { name } => join(&folder("worker")?, &folder("client")?, &name.unwrap_or_else(|| env.hostname())),
        Next::Work { image, slots } => {
            let program = PathBuf::from("/proc/self/exe");
            let mut worker = super::work::Worker::open(&folder("worker")?, image, program, slots)?;
            worker.run(&crate::cli::install_stop_flag())
        }
        command => Client::open(&folder("client")?)?.run(command),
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
        let mut names = vec![format!("{}:{}", env.hostname(), here.port())];
        names.extend(own_address().map(|ip| format!("{ip}:{}", here.port())));
        names.join(",")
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

/// `worker:SERVER-SECRET@HOST:PORT,HOST:PORT`
fn read_invitation(text: &str) -> Option<(Role, &str, &str, &str)> {
    let (role, rest) = text.trim().split_once(':')?;
    let role = match role {
        "worker" => Role::Worker,
        "client" => Role::Client,
        _ => return None,
    };
    let (keys, addresses) = rest.split_once('@')?;
    let (server, secret) = keys.split_once('-')?;
    let right = [server, secret].iter().all(|key| key.len() == 32) && !addresses.is_empty();
    right.then_some((role, server, secret, addresses))
}

fn join(worker: &Path, client: &Path, name: &str) -> Result<()> {
    // Not an argument, so that it stays out of the shell history.
    eprint!("Invitation: ");
    stderr().flush()?;
    let mut line = String::new();
    stdin().read_line(&mut line)?;
    let (role, server, invited, addresses) = read_invitation(&line).context("this is not an invitation")?;
    let request = Request::Join { secret: invited.into(), name: name.into() };
    let enter = |member: &Membership| -> Result<()> {
        match ask(addresses, server, &member.token, &request, &[])?.0 {
            Reply::Done => Ok(()),
            Reply::Refused(why) => bail!("{why}"),
            _ => bail!("unexpected answer"),
        }
    };
    if role == Role::Worker {
        let mut journal = Journal::open(&worker.join("journal.db"))?;
        let member = journal.join(server, addresses)?;
        enter(&member)?;
        journal.joined(&member)?;
    } else {
        let member = Membership { token: secret()?, server: server.into(), addresses: addresses.into() };
        enter(&member)?;
        save(client, &member)?;
    }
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
        let text = fs::read(folder.join("server.json")).context("this machine has not joined a server yet")?;
        Ok(Self(serde_json::from_slice(&text)?))
    }

    fn ask(&self, request: &Request) -> Result<(Reply, Vec<u8>)> {
        let Membership { token, server, addresses } = &self.0;
        match ask(addresses, server, token, request, &[])? {
            (Reply::Refused(why), _) => bail!("{why}"),
            answer => Ok(answer),
        }
    }

    fn run(&self, command: Next) -> Result<()> {
        match command {
            Next::Submit { script, timeout, id } => {
                let id = id.map_or_else(crate::mailbox::unique_id, Ok)?;
                let spec = serde_json::to_string(&Spec { script, timeout })?;
                let request = Request::Submit { server: self.0.server.clone(), job: id.clone(), spec };
                self.ask(&request).with_context(|| {
                    format!("no answer, so job {id} may exist or not. Check the status, or repeat this with --id {id}")
                })?;
                println!("{id}");
            }
            Next::Cancel { job } => drop(self.ask(&Request::Cancel { job })?),
            Next::Remove { name } => drop(self.ask(&Request::Remove { name })?),
            Next::Invite { client } => {
                let role = if client { Role::Client } else { Role::Worker };
                let Reply::Invitation { secret, addresses } = self.ask(&Request::Invite { role })?.0 else {
                    bail!("unexpected answer")
                };
                println!("{}:{}-{secret}@{addresses}", if client { "client" } else { "worker" }, self.0.server);
            }
            Next::Log { job, stderr } => {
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
            Next::Status { json } => {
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
            _ => bail!("not a client command"),
        }
        Ok(())
    }

    fn status(&self) -> Result<Vec<Line>> {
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
