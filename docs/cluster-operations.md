# Operate a Podly cluster

For a first installation or to switch from foreground processes to services, follow the [cluster setup runbook](cluster-setup.md).

A trusted operator controls the server and workers. Use the same Podly build and rootless Podman on each Linux machine. Each machine needs a local `PODLY_STATE_DIR`. The default is `~/.local/state/podly`. Podly refuses network filesystems for the databases and worker locks.

Run `podly --version` on each host to compare installed binaries. With Git available at build time, a checkout build includes the short commit ID. A `-dirty` suffix means tracked files had uncommitted changes.

Before upgrading a development build, finish jobs, collect results and stop the cluster. If Podly reports an incompatible database version, choose a fresh local `PODLY_STATE_DIR` on each machine, initialize a new server and join each worker again. Never copy old state into the new directories.

## Start in the foreground

On the server, build the default image once and start the server.

```sh
podly build
podly cluster init
```

For direct connections, workers need TCP access to port 7312 on the server. If you already have SSH access, you can use an [SSH tunnel](#optional-ssh-tunnel) without opening a Podly port in the firewall. Podly uses TLS 1.3 in both cases. Workers need no incoming Podly port and never connect to one another.

The server pins the local `localhost/podly-base` image at startup. The operator can select a different local image with `--image`. Workers fetch missing job images automatically.

In another server terminal, print a private code.

```sh
podly cluster invite
```

On each worker, replace `oak` with the server name or IP address and enter the code when prompted. Include the port if it differs from 7312, e.g. `oak:8000`.

```sh
podly cluster join oak
```

A code looks like `K7PMX-4RTWN`. Lowercase and an omitted hyphen work too. Several workers can use a code for ten minutes. A new code, a server restart or eight failed or abandoned attempts invalidate it.

The worker verifies the server identity, saves a separate credential and starts in the foreground. Use `--no-start` to register a machine for inspection only. New worker settings with `--no-start` require `--save`. The workers list shows `registered` until the server receives a report after startup. A registered worker offers no capacity before the first report. Joined machines can inspect all jobs, logs and results. Only the server and authorized project sandboxes can submit or change jobs.

The worker name defaults to the host name. The server reserves `local` for administration. Use `--name oak` to choose another name.

If registration succeeds and startup fails, correct the reported problem and run `podly worker start` with the desired settings. The worker already has a credential.

When piped or redirected, `invite` prints a full private invitation including the server addresses. Omit the host on `join`. For a local worker, run this in a second server terminal.

```sh
podly cluster invite | podly cluster join --name oak
```

## Optional SSH tunnel

Start the server on loopback. Piped invitations will point to `127.0.0.1:7312`. Podly still verifies the server key and encrypts the traffic.

```sh
podly cluster init --listen 127.0.0.1:7312
```

To switch a running cluster, first drain each worker with `podly worker stop --drain --wait` while the old server is reachable. Stop the foreground server with Ctrl-C, then restart with the command above, keeping the same state directory and image. Rejoin each worker, including the server's local worker, with a new invitation to update the saved address. Repeat any unsaved worker options.

Choose the direction that matches your SSH access. Use one tunnel per remote worker.

**From the server to a worker.** If the server can SSH to a worker named `elm`, run this command on the server. It opens the tunnel, passes the invitation on standard input and starts the worker. Both machines need the same Podly build on PATH.

The worker's SSH server must allow remote forwarding and bind the forwarded port to loopback. OpenSSH's default [GatewayPorts](https://man.openbsd.org/sshd_config.5#GatewayPorts) setting keeps the port on loopback. If the setting is `yes`, use the worker-to-server direction below to avoid exposing the forwarded port on all interfaces.

```sh
podly cluster invite | ssh -T -o ExitOnForwardFailure=yes \
  -R 127.0.0.1:7312:127.0.0.1:7312 elm 'podly cluster join --name elm'
```

Leave the terminal open. In a second terminal on the server, check the connection with `podly cluster workers`.

**From a worker to the server.** On the worker, open a tunnel to the server named `oak`. Leave the SSH command running.

```sh
ssh -N -o ExitOnForwardFailure=yes -L 127.0.0.1:7312:127.0.0.1:7312 oak
```

Run `podly cluster invite` on the server. Run `podly cluster join 127.0.0.1` in another terminal on the worker and enter the code.

If SSH disconnects, running jobs can finish. Result delivery needs the tunnel. Restore the tunnel with `ssh -N` and the same forwarding options. If the worker exited, run `podly worker start` on the worker with the original options. Podly services leave tunnel management to the operator.

## Set capacity

Run one worker per machine. Two workers with different `PODLY_STATE_DIR` directories would each offer the whole machine.

By default a worker leaves one CPU for the host and offers at least one CPU. The worker offers up to 95% of RAM and leaves at least 2 GB for the host when possible. The worker offers no GPUs by default. The next example sets a budget on a stopped worker. The worker remembers options only with `--save`.

```sh
podly worker start --cpus 2 --ram-gb 8 --scratch-gb 10 --tag build --save
```

The worker and the job both use `--scratch-gb`. The worker offers a total budget. Each job reserves part of the budget. Without a budget, the scheduler ignores scratch requests. The worker checks free disk space independently. A zero budget excludes the default 1 GB request. The worker never enforces a disk quota.

One or more `--tag` options replace the entire saved custom tag list for the run. Use `--tag cpp --tag rust` for two tags. The option `--tag cpp,rust` sets one tag containing a comma. The worker keeps automatic tags such as the CPU architecture. Add `--save` to store the new list.

The worker tests CPU and memory enforcement in a real container. Hosts without delegated cgroups v2 support, including many AlmaLinux 8 installations, need explicit consent for accounting alone. The next command allows jobs to exceed reservations for this run. Add `--save` to remember that choice.

```sh
podly worker start --no-enforce-resource-limits
```

Use `--enforce-resource-limits` to require CPU and RAM enforcement again. Add `--save` to keep the change. Use `--reset` to ignore all saved options for one run. With `--reset --save`, Podly replaces the saved options with the defaults plus any options on the same command. Stop the worker before changing settings.

## Manage the worker cache

Run these commands on the worker host.

```sh
podly worker cache                     # show sizes and the saved target
podly worker stop --drain --wait
podly worker cache --clear             # optional, while stopped
podly worker start --cache-gb 100 --save
```

Podly counts file sizes, including the full length of sparse files. The default target is 10% of the worker filesystem, up to 50 GB. Use `podly worker start --cache-gb 0 --save` to disable retention. The target includes partial downloads and cached image layers. It excludes Podman's image store, active jobs, pending deliveries and shared storage.

The worker trims the cache when no jobs are preparing. Continuous preparations can delay cleanup, even with a zero target. The worker discards idle builds it cannot measure, then removes the oldest files and builds as needed.

Leave room for private job copies and outputs. A 40 GB download can take 80 GB with the job copy. Periodic low-space checks cannot prevent a running job from filling the disk. Use a separate local filesystem for `PODLY_STATE_DIR` to bound its use of host storage.

## Choose a container runtime and GPUs

Podman uses a program called an **OCI runtime** to start each container. Podly uses Podman’s default runtime unless the operator selects `runc` or `crun` with `--runtime` on `cluster join` or `worker start`. The choice applies only to this worker’s jobs and checks.

The worker’s `--image` selects the startup test image. It must provide `sh`. The server pins each job image. Its [interpreter requirements](jobs.md#scripts-and-files) depend on the job.

Install the selected runtime on the worker. On a registered, stopped worker, save the choice for foreground runs and the installed service.

```sh
podly worker start --runtime runc --save
```

Omit `--save` to try a runtime for one foreground run. The foreground worker saves settings only after the startup checks pass. With `--no-start` or `--install-services`, Podly saves settings before the first container check.

Run `podly worker doctor` in another terminal to test the **saved** runtime and GPUs. A running worker can use different settings. To restore Podman’s choice and keep the other saved settings, stop the worker and run the next command.

```sh
podly worker start --runtime default --save
```

For NVIDIA GPUs, install `nvidia-smi` and configure NVIDIA CDI for rootless Podman. Add `--gpus 0` to offer the first GPU. Workers also accept a list of indices such as `0,2`, `auto` for all GPUs or `none` to withdraw all GPUs. Jobs request a count, so `cluster submit --gpus 1` requests one GPU.

The worker tests each selected GPU in a read-only container at startup. If `nvidia-cdi-hook` fails, try `--runtime runc` or install [crun 1.26 or later](https://github.com/containers/crun/releases/tag/1.26) with the [read-only mount fix](https://github.com/containers/crun/issues/1924). Use `--gpus none` to run CPU jobs while correcting GPU setup.

## Install or remove services

For automatic startup, install the server and print an invitation on the server machine. If the server runs in the foreground, press Ctrl-C in the server terminal first. Keep the same `PODLY_STATE_DIR` and repeat any `--listen` and `--image` options.

```sh
podly cluster init --install-services
podly cluster invite
```

Install the worker on a different machine and enter the code. Replace `oak` with the server name. New settings require `--save`.

```sh
podly cluster join oak --install-services --cpus 2 --ram-gb 8 --save
```

The systemd user manager starts the services for the current Linux account. Keep the Podly executable at the installation path. Podly explains and requests linger for this account. Linger starts the user service manager at boot and keeps all user services available after logout. If Linux refuses permission, Podly prints the command for the administrator. Foreground mode leaves linger unchanged.

If installation fails before startup, Podly removes the new unit. After a failed start, Podly removes the new unit only if systemd confirms the service is inactive or failed. Podly keeps existing units. Check `systemctl --user status podly-worker.service` if Podly reports an uncertain start. After a successful registration, `podly worker start` uses the installed service or starts a foreground worker if no unit remains.

```sh
podly cluster doctor
podly worker doctor --json
podly cluster dashboard
```

Run `podly cluster doctor` on the server. The check requires a local server database and an administrator connection. Run `podly worker doctor` on each worker. The worker check uses the saved worker settings and the worker’s own registration, even on the server machine.

The dashboard needs at least 100 columns and 30 rows. Use Up and Down to select a row and Enter to open it. In the jobs list, d and u move down and up half a page. PgDn and PgUp move a full page. Left or Shift+Tab selects workers, and Right or Tab selects jobs. Inside a job, the same keys switch to the previous or next tab, wrapping at either end. Press Esc to return to the list and q to quit. Space toggles charts for the selected worker and e toggles all charts. Gaps indicate missing readings.

**Server disk** shows used and total space on the filesystem holding the server's job data. **Shared volume** shows the same figures for the optional `--shared-data` filesystem, as reported by an online worker. Both figures include files outside Podly. **Default image** is the first 12 characters of the image ID the server pinned for jobs submitted without `--image`.

**Host CPU** and **Host RAM** measure the whole machine, including processes outside Podly. **GPU AVG** averages utilization across the offered GPUs that reported a reading. Each reading includes all processes using that GPU. The overview and worker details show the same charts, including one chart per GPU.

The ticks on the CPU and RAM bars and the edge markers (`›` and `‹`) on the charts show **Podly limits** as a percentage of the host. A worker offering 24 of 32 CPUs has a mark at 75%. The mark stays fixed as jobs start and finish. Host usage can exceed the mark. Older workers that omit host totals show no marks.

**Podly free / offered** shows unreserved capacity divided by the worker's offer. For example, `2/8 CPU` means jobs have reserved six of the eight CPUs offered to Podly. The host CPU chart can still show low usage while those jobs wait for I/O.

An **exclusive** assignment blocks all other jobs on that worker. A **reserved** worker sets aside resources for one ready job that has waited 30 seconds. Free counts exclude those resources. Later jobs can use the remainder. Another worker can still take the waiting job first. Both states can apply at once. A sandbox sees the reservation even when the waiting job belongs to another project.

Worker and job details show progress for incoming images, inputs and outgoing results. During a transfer, the worker estimates time remaining from the average payload rate for the current transfer. Short transfers may finish before a rate appears. Paused transfers and offline workers have no estimate.

After delivery, the **Job** tab shows how long the worker spent preparing the job, running the container and delivering results. Delivery includes waiting for the server, sending final logs and packing files. The dashboard omits unavailable times, for example when the worker restarted during delivery.

**Input size** includes local files and inputs from earlier jobs. **Downloaded** counts file data the worker received, excluding images and manifests. **Cached** shows how much of the unique input data the worker could reuse. Two paths with the same content count twice toward input size and once toward unique bytes.

The **stdout** and **stderr** tabs show the last 64 KiB of each stream. They support standard, bright, 256-color and RGB foregrounds and backgrounds, plus bold, dim, italic and underline. The dashboard ignores other terminal commands. Use `NO_COLOR=1 podly cluster dashboard` to disable styling. Press G to follow new output.

**Local inputs** and **Results** show sizes by path and totals for all regular files across all pages. Local inputs cover only the files submitted with this job. Use Up and Down to scroll, d and u for half a screen, and PgDn and PgUp to change file pages.

```sh
podly worker stop --drain --wait
podly worker start
```

The worker announces readiness after local checks pass and the server accepts the worker’s capacity. A terminal interrupt leaves running jobs alone. The next start resumes supervision.

`worker stop` requests cancellation. Add `--drain` to finish assigned jobs instead. A running worker handles the request in the background. Add `--wait` to wait for the jobs, delivery of results, confirmation from the server and worker exit. A server outage can delay confirmation until the connection returns. After confirmation, the worker list can show the last report for up to ten seconds.

After a supervisor crash, a plain stop can cancel surviving containers and report assignments that never started. The stop command never starts a worker. If Podly cannot confirm the stop, Podly returns an error. Retry the stop after reconnecting. If jobs or deliveries still need supervision, run `podly worker start`. The worker handles the pending stop before accepting new jobs. Repeat the stop to take the worker out of service.

Drain workers before removing services. Run the following command on each machine.

```sh
podly cluster uninstall-services
```

Podly removes the local Podly units and keeps job data, settings and linger. Use `--disable-linger` only if Podly enabled linger and no other user service needs linger.

## Optional shared storage

Mount the same shared filesystem on every machine. Pass `--shared-data DIR` to the server and to each joining machine. The local paths may differ. The operator supplies datasets in `DIR/data` or approves an agent mount for staging data.

To enable shared storage on an existing cluster, keep each machine’s original `PODLY_STATE_DIR`.

1. Run `podly worker stop --drain --wait` on each worker while the server is still running. A worker with a different volume setting cannot confirm a drain.
2. Stop the foreground server with Ctrl-C or run `systemctl --user stop podly-server.service`. Repeat `podly cluster init` with the original `--listen` and `--image` settings and add `--shared-data DIR`. For a service, include `--install-services` again. Podly checks the image before saving the folder. Service installation also checks the unit settings and user service manager. The saved setting remains in effect if the service fails to start.
3. Run `podly cluster invite` on the server. On each stopped worker, run `podly cluster join HOST --no-start --shared-data DIR` with the server name and the local path to the same volume. Enter the code. Keep the existing registration.
4. Run `podly worker doctor` on each worker. All checks must pass. The `shared volume` check compares the saved volume ID with the server’s and must report the expected path as available. The `worker service` check reports an installed worker as stopped on request.
5. Run `podly worker start` on each worker. On the server, use `podly cluster workers` to confirm online capacity.

If the server already changed and a drain cannot complete, [stop the old supervisor](#rejoin-a-removed-worker), then follow steps 3 through 5. The worker handles the pending stop before offering capacity.

Only jobs submitted after the server enables sharing get the following mounts. Jobs already in the queue keep their original settings.

| Job path | Access | Source |
|---|---|---|
| `/shared/data` | Read only | Operator datasets |
| `/shared/output/JOB_ID` | Read only | Live output from any project |
| `/shared-output` | Read and write | The current job's directory under `/shared/output` |

The worker checks shared output periodically and before reporting success. The default limit is 100 GB per job. The worker sums logical file sizes. A job can exceed the limit between checks. The final scan runs separately and can take time for many files or a stalled mount. A periodic scan error produces a warning. A final scan error fails the job. Either scan fails the job if the total exceeds the limit. The worker leaves the shared files for inspection. Use `podly cluster cleanup JOB_ID --clean-shared-output` to remove the shared files and ordinary results. Change the limit for new jobs on the server, then resubmit the failed job.

```sh
podly cluster config
podly cluster config set shared-output-gb 200
```

Keep the shared filesystem mounted at a stable path while Podman creates containers. The worker checks the shared volume before taking jobs. A missing or stalled volume prevents new work. The worker continues to supervise running jobs.

## Free server disk space

The server pauses uploads when free space falls below the smaller of 5% of disk capacity and 20 GB. On the server host, preview old jobs across all projects with `podly cluster cleanup --older-than 7d --dry-run`. Collect any results you need, then replace `--dry-run` with `--yes`. The server removes references to the selected inputs and results, then deletes unused files in the background.

Every rebuild of a job image leaves the previous version on the server. Add `--images` to the same command to remove images that nobody has published or used for that long. Podly keeps every image with a name, the cluster default and the images of unfinished jobs.

A worker checks the same threshold about every ten seconds while offering capacity. It reclaims cached files between preparations, then unused images that Podly fetched and idle build directories. A worker never removes an image that you built, pulled or tagged. If the space stays low, the worker takes no new jobs.

If an upload stops before the server records the result, unreferenced files can remain until a later cleanup sweep finds them more than 24 hours old. Repeating cleanup on already cleaned jobs schedules no sweep.

To reclaim space sooner, restart the server with the original `PODLY_STATE_DIR` and settings. Startup needs space for database writes. If the filesystem is full, free space outside Podly’s state directory or expand the filesystem first. Uploads wait for the startup scan. Workers resend missing results. Clients may need to repeat interrupted uploads.

## Retire a worker

For maintenance, stop the worker and keep the registration. For retirement, run `podly worker stop --drain --wait` on the worker. To cancel the jobs, use `podly worker stop --wait`. After the worker stops, wait for `podly cluster workers` to show the worker offline. On the server, run `podly cluster remove NAME` to revoke the registration and free the name. The server refuses removal for ten seconds after the last worker report. A restart protects existing registrations for ten seconds even if the worker list shows `registered`. Each new report starts another ten-second interval. A worker registered after startup with `--no-start` can be removed immediately before the first report.

**Removal invalidates all existing assignments on the worker, including successes.** Waiting and new jobs cannot use those assignments with `--after`. Already assigned jobs keep their inputs. Removal keeps the logs and results for inspection. Rejoining can finish delivery but cannot restore the old jobs as dependencies. Use `podly cluster resubmit ID` with a complete new job to unblock waiting consumers.

Use removal after permanent machine loss or a reinstall. A disconnected worker can still run jobs and write to the shared volume. The server marks unfinished assignments lost. Removal leaves shared files in place. Check the original machine before resubmitting work. If the original machine returns, rejoin the worker with the original state directory to report surviving jobs and results.

### Rejoin a removed worker

A removed worker cannot confirm a drain. Interrupt any pending `podly worker stop --wait` with Ctrl-C. Stop the old supervisor before rejoining.

- In the foreground worker terminal, press Ctrl-C. Running jobs continue.
- For an installed worker, let jobs finish before running `systemctl --user stop podly-worker.service`. Stopping the service can interrupt job helpers.

On the server, run `podly cluster invite`. On the worker, use the original `PODLY_STATE_DIR` and enter the new code when prompted. Replace `HOST` with the server and `oak` with an available worker name.

```sh
podly cluster join HOST --no-start --name oak
podly worker start
```

The worker resumes supervision and handles any pending stop before offering capacity. Check the original jobs before resubmitting.

## Failure and recovery

Podly restricts the cluster directory to the owner on creation and restart. Never copy, restore or share a server or worker state directory, including through a VM snapshot. An old copy can allow a second start. Back up collected results separately.

**Rejoin an existing worker only to a trusted successor.** The worker sends earlier credentials, job commands and environment values to the new server during recovery. For an unrelated cluster, use a fresh local `PODLY_STATE_DIR` on each machine.

Restart a failed server with the same state and address. If the server disk is lost, start a new server with fresh state and rejoin the workers. Workers report known jobs. The new server has no record of the previous server’s removal decisions. Rejoin only workers you trust. The new server marks unclaimed waiting jobs as lost. The old server's finished results may be gone. Remove a permanently lost machine only after checking whether the original jobs can still run. The server never retries a job automatically. See [cluster design](cluster-design.md) for the recovery rules.

Workers report job history in batches. A replacement server can show a running job before the producer jobs appear. If the server does not recognize an old job ID, allow time for recovery and check `podly cluster status JOB_ID` again.
