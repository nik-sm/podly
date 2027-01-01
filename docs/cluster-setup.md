# Set up a Podly cluster

Run the server and one worker on `oak`, plus a second worker on `elm`. Replace the names with yours. Join only trusted machines. Each worker can read every job, log and result.

Install the [same Podly release](../README.md#install) and rootless Podman on both Linux machines. Use a local disk for `PODLY_STATE_DIR` (default `~/.local/state/podly`). These steps use systemd user services. For a temporary cluster, see [Start in the foreground](cluster-operations.md#start-in-the-foreground).

## 1. Check the connection

Workers connect to the server on TCP port 7312. No worker needs an incoming Podly port. On `oak`, find the LAN IPv4 address and start a temporary listener with [Python 3.8 or newer](https://docs.python.org/3/library/socket.html#socket.create_server). If Podly already listens on this port, skip the Python command on `oak`.

```sh
hostname -I
python3 -c 'import socket; socket.create_server(("",7312)).accept()'
```

On `elm`, replace `IP` with the LAN IPv4 address of `oak`.

```sh
python3 -c 'import socket; socket.create_connection(("IP",7312),3)' && echo OK
```

- **OK** means the worker can reach the server on port 7312. No firewall change is needed for this connection.
- **Connection refused** — Check the address and make sure the listener is still running.
- **Timed out** — Check the address, route and firewall. If direct connections are blocked, ask your network administrator or use the [SSH tunnel setup](cluster-operations.md#optional-ssh-tunnel).

The temporary listener exits after one connection. Repeat both commands for each additional remote worker. If the listener is still waiting after a failed test, press Ctrl-C before starting Podly.

## 2. Start the server and workers

On `oak`, run these commands from outside a project. The last command requires `podly` on the remote shell's `PATH`. SSH carries the private invitation once. The worker then connects directly to the server.

By default, each worker offers all but one CPU (at least one), up to 95% of RAM and no GPUs. To change capacity or runtime, add options such as `--cpus 24 --ram-gb 48 --gpus 0 --runtime runc --save` to that worker's `join` command. Put remote options inside the quotes. See [GPU and runtime requirements](cluster-operations.md#choose-a-container-runtime-and-gpus).

```sh
podly build
podly cluster init --install-services
podly cluster invite | podly cluster join --install-services
podly cluster invite | ssh -T elm 'podly cluster join --install-services'
```

Without SSH, replace the last command with `podly cluster invite` on `oak`. Run `podly cluster join oak --install-services` on `elm` and enter the private code within ten minutes. If the name does not resolve, use the server IP address.

## 3. Verify and log out

Run on `oak`. Without SSH, run the second worker check directly on `elm`. Allow time for the remote worker to fetch its first image.

```sh
podly cluster doctor
podly worker doctor
ssh elm 'podly worker doctor'
podly cluster workers
```

Check for `enabled and active, linger on` on each service and two `online` workers with the expected capacity. You can now close the terminals. The services survive logout and start at boot. Keep the Podly binary at its installation path. If linger failed, ask an administrator to enable it for your account on that machine.

Use `podly cluster dashboard` on `oak` to monitor the cluster. Start an agent's sandbox with `podly run --cluster` in the project on `oak`. See [Run jobs](jobs.md) and [Cluster operations](cluster-operations.md).

## Switch a foreground cluster to services

1. While the server is running, run `podly worker stop --drain --wait` on each worker, including the one on the server.
2. Press Ctrl-C in the server terminal. Keep the same `PODLY_STATE_DIR` on each machine.
3. [Start the services](#2-start-the-server-and-workers) with fresh invitations. Skip `podly build`. Keep the original `--listen` and `--image` options on `init`. Repeat any unsaved worker options on `join` with `--save`.
4. [Verify the services](#3-verify-and-log-out). If you use SSH tunnels, keep the tunnels running separately.
