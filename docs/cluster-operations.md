# Operate a Podly cluster

A trusted operator controls the server and workers. Use the same Podly build and rootless Podman on each Linux machine. Each machine needs a local `PODLY_STATE_DIR`. The default is `~/.local/state/podly`. Podly refuses network filesystems for the databases and worker locks.

## Start in the foreground

On the server, build the default image once and start the server.

```sh
podly build
podly cluster init
```

The server listens on TCP port 7312. Allow connections to that port from the workers. Podly uses TLS 1.3. Workers need no incoming Podly port and never connect to one another. The server pins the local `localhost/podly-base` image at startup. The operator can select a different local image with `--image`. Workers fetch missing job images automatically.

In another server terminal, print an invitation.

```sh
podly cluster invite
```

An invitation contains the server identity, addresses and a secret. Keep the line private. Any number of machines can use the same line for ten minutes.

On each worker, run the next command and paste the invitation once at the prompt.

```sh
podly cluster join
```

The worker verifies the server identity, saves a separate credential and starts in the foreground. Use `--no-start` to register a machine for inspection only. Joined machines can inspect all jobs, logs and results. Only the server and authorized project sandboxes can submit or change jobs.

For a worker on the server itself, use a second terminal on the server.

```sh
podly cluster invite | podly cluster join --name oak
```

## Optional SSH tunnel

Use direct TLS when workers can reach port 7312. If the firewall permits only SSH, start the server on loopback. This example uses a server named `oak`.

```sh
podly cluster init --listen 127.0.0.1:7312
```

On each remote worker, open a tunnel to the server. Replace `oak` with the SSH host name. Leave the SSH command running.

```sh
ssh -N -o ExitOnForwardFailure=yes -L 127.0.0.1:7312:127.0.0.1:7312 oak
```

Run `podly cluster invite` on the server. Run `podly cluster join` in another terminal on the worker and paste the new invitation. The invitation points to `127.0.0.1:7312`. SSH forwards that address to the server. Podly still verifies the server key and encrypts the traffic.

If SSH disconnects, running jobs can finish. The worker waits to deliver results. Restart the SSH command to restore the connection. Podly services leave tunnel management to the operator.

## Set capacity

By default a worker leaves one CPU for the host and offers at least one CPU. The worker offers up to 95% of RAM and leaves at least 2 GB for the host when possible. The worker offers no GPUs by default. The next example sets a budget on a stopped worker. The worker remembers options only with `--save`.

```sh
podly worker start --cpus 2 --ram-gb 8 --scratch-gb 10 --tag build --save
```

Use `--gpus auto` or a comma-separated list of NVIDIA device indices. Podly needs `nvidia-smi` and Podman access to the selected devices through CDI. Scratch reservations affect placement when the worker has a scratch budget. The worker does not enforce a scratch quota.

The worker tests CPU and memory enforcement in a real container. Hosts without delegated cgroups v2 support, including many AlmaLinux 8 installations, need explicit consent for accounting alone. The next command allows jobs to exceed reservations for this run. Add `--save` to remember that choice.

```sh
podly worker start --no-enforce-resource-limits
```

## Install or remove services

For automatic startup, install the server and print an invitation on the server machine.

```sh
podly cluster init --install-services
podly cluster invite
```

Install the worker on a different machine and paste the invitation. New settings require `--save`.

```sh
podly cluster join --install-services --cpus 2 --ram-gb 8 --save
```

The systemd user manager starts the services for the current Linux account. Keep the Podly executable at the installation path. Podly explains and requests linger for this account. Linger starts the user service manager at boot and keeps all user services available after logout. If Linux refuses permission, Podly prints the command for the administrator. Foreground mode leaves linger unchanged.

```sh
podly cluster doctor
podly worker doctor --json
podly cluster dashboard
```

Run each doctor on the corresponding machine. The worker check uses saved settings. The dashboard shows live settings. Use the arrow keys and Enter for details, Tab for job views, Space for charts, Esc to go back and q to quit. A chart gap indicates a missing measurement.

```sh
podly worker stop --drain --wait
podly worker start
```

Drain stops new assignments and finishes assigned jobs. A plain `podly worker stop` cancels assigned jobs. A terminal interrupt leaves jobs running. A subsequent worker start resumes supervision. Drain workers before removing services. Run the following command on each machine.

```sh
podly cluster uninstall-services
```

Podly removes the local Podly units and keeps job data, settings and linger. Use `--disable-linger` only if Podly enabled linger and no other user service needs linger.

## Optional shared storage

Mount the same shared filesystem on every machine. Pass `--shared-data DIR` to the server and to each joining machine. The local paths may differ. The operator supplies datasets in `DIR/data` or approves an agent mount for staging data.

| Job path | Access | Source |
|---|---|---|
| `/shared/data` | Read only | Operator datasets |
| `/shared/output/JOB_ID` | Read only | Live output from any project |
| `/shared-output` | Read and write | The current job's directory under `/shared/output` |

The worker periodically checks each job’s shared output and stops jobs over the limit. The default limit is 100 GB per job. A job can briefly exceed the limit. Change the limit for new jobs on the server, then resubmit the failed job.

```sh
podly cluster config set shared-output-gb 200
```

The worker checks the shared volume before taking jobs. A missing or stalled volume prevents new work. The worker continues to supervise running jobs.

## Failure and recovery

Never copy, restore or share a server or worker state directory, including through a VM snapshot. An old copy can allow a second start. Back up collected results separately.

Restart a failed server with the same state and address. If the server disk is lost, start a new server with fresh state and rejoin the workers. Workers report known jobs. The new server marks unclaimed waiting jobs as lost. The old server's finished results may be gone. Remove a permanently lost machine only after checking whether the original jobs can still run. The server never retries a job automatically. See [cluster design](cluster-design.md) for the recovery rules.
