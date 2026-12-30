# Operate a Podly cluster

A trusted operator controls the server and workers. Use the same Podly build and rootless Podman on each Linux machine. Each machine needs a local `PODLY_STATE_DIR`. The default is `~/.local/state/podly`. Podly refuses network filesystems for the databases and worker locks.

If you ran an earlier development build, v0.4.0 refuses the old SQLite databases on both the server and the workers. Use the old build to finish jobs, collect results and stop the cluster. Choose a fresh local `PODLY_STATE_DIR` on each machine, initialize a new server and join each worker again. Never copy the old state into the new directories.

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

The worker verifies the server identity, saves a separate credential and starts in the foreground. Use `--no-start` to register a machine for inspection only. New worker settings with `--no-start` require `--save`. The workers list shows `registered` until the server receives a report after startup. A registered worker offers no capacity before the first report. Joined machines can inspect all jobs, logs and results. Only the server and authorized project sandboxes can submit or change jobs.

The worker name defaults to the host name. The server reserves `local` for administration. Use `--name oak` to choose another name.

If registration succeeds and startup fails, correct the reported problem and run `podly worker start` with the desired settings. The worker already has a credential.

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

## Choose a container runtime and GPUs

Podman uses a program called an **OCI runtime** to start each container. Podly uses Podman’s default runtime unless the operator selects `runc` or `crun` with `--runtime` on `cluster join` or `worker start`. The choice applies only to this worker’s jobs and checks. The worker’s `--image` selects the test image. The server pins each job image.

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

Install the worker on a different machine and paste the invitation. New settings require `--save`.

```sh
podly cluster join --install-services --cpus 2 --ram-gb 8 --save
```

The systemd user manager starts the services for the current Linux account. Keep the Podly executable at the installation path. Podly explains and requests linger for this account. Linger starts the user service manager at boot and keeps all user services available after logout. If Linux refuses permission, Podly prints the command for the administrator. Foreground mode leaves linger unchanged.

If installation fails before startup, Podly removes the new unit. After a failed start, Podly removes the new unit only if systemd confirms the service is inactive or failed. Podly keeps existing units. Check `systemctl --user status podly-worker.service` if Podly reports an uncertain start. After a successful registration, `podly worker start` uses the installed service or starts a foreground worker if no unit remains.

```sh
podly cluster doctor
podly worker doctor --json
podly cluster dashboard
```

Run `podly cluster doctor` on the server. The check requires a local server database and an administrator connection. Run `podly worker doctor` on each worker. The worker check uses the saved worker settings and the worker’s own registration, even on the server machine.

The dashboard needs at least 100 columns and 30 rows. Use Up and Down to select a row and Enter to open it. Left or Shift+Tab selects workers, and Right or Tab selects jobs. Inside a job, the same keys switch to the previous or next tab, wrapping at either end. Press Esc to return to the list and q to quit. Space toggles charts for the selected worker and e toggles all charts. Gaps indicate missing readings.

Worker and job details show progress for incoming images, inputs and outgoing results. During a transfer, the worker estimates time remaining from the average payload rate for the current transfer. Short transfers may finish before a rate appears. Paused transfers and offline workers have no estimate.

After delivery, the **Job** tab shows how long the worker spent preparing the job, running the container and delivering results. Delivery includes waiting for the server, sending final logs and packing files. The dashboard omits unavailable times, for example when the worker restarted during delivery.

**Input size** includes local files and inputs from earlier jobs. **Downloaded** counts file data the worker received, excluding images and manifests. **Cached** shows how much of the unique input data the worker could reuse. Two paths with the same content count twice toward input size and once toward unique bytes.

**Local inputs** and **Results** show sizes by path and totals for all regular files across all pages. Local inputs cover only the files submitted with this job. Use Up and Down to scroll and PgUp and PgDn to change pages on long lists.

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
3. Run `podly cluster invite` on the server. On each stopped worker, run `podly cluster join --no-start --shared-data DIR` with the local path to the same volume and paste the invitation. Keep the existing registration.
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

A worker below the same threshold deletes cached files, then unused images that Podly fetched, then idle build directories. A worker never removes an image that you built, pulled or tagged. If the space stays low, the worker takes no new jobs.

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

On the server, run `podly cluster invite`. On the worker, use the original `PODLY_STATE_DIR` and paste the new invitation when prompted. Replace `oak` with an available name.

```sh
podly cluster join --no-start --name oak
podly worker start
```

The worker resumes supervision and handles any pending stop before offering capacity. Check the original jobs before resubmitting.

## Failure and recovery

Podly restricts the cluster directory to the owner on creation and restart. Never copy, restore or share a server or worker state directory, including through a VM snapshot. An old copy can allow a second start. Back up collected results separately.

**Rejoin an existing worker only to a trusted successor.** The worker sends earlier credentials, job commands and environment values to the new server during recovery. For an unrelated cluster, use a fresh local `PODLY_STATE_DIR` on each machine.

Restart a failed server with the same state and address. If the server disk is lost, start a new server with fresh state and rejoin the workers. Workers report known jobs. The new server has no record of the previous server’s removal decisions. Rejoin only workers you trust. The new server marks unclaimed waiting jobs as lost. The old server's finished results may be gone. Remove a permanently lost machine only after checking whether the original jobs can still run. The server never retries a job automatically. See [cluster design](cluster-design.md) for the recovery rules.

Workers report job history in batches. A replacement server can show a running job before the producer jobs appear. If the server does not recognize an old job ID, allow time for recovery and check `podly cluster status JOB_ID` again.
