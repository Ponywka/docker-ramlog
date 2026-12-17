# ramlog — a Docker log driver that keeps logs in RAM only

All containers write into **one shared ring buffer** of a fixed size. When it fills up, new records
overwrite the oldest ones, regardless of which container they belong to. `docker logs`
(`--tail`, `--since`, `--until`, `-f`, `-t`) works as usual. Nothing is written to disk and, with `mlock`,
nothing is swapped out.

## Install

### Option 1 (recommended): systemd service — survives plugin restarts and crashes

```sh
CGO_ENABLED=0 go build -o /usr/local/bin/ramlog .
sudo cp systemd/ramlog.socket systemd/ramlog.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now ramlog.socket     # socket: /run/docker/plugins/ramlog.sock
sudo systemctl restart docker                 # once, so dockerd discovers the driver
```

Set the buffer size with `Environment=BUFFER_SIZE=...` in `ramlog.service` (`systemctl edit ramlog`).

The buffer lives in a `memfd`, together with the container table and the write positions. systemd keeps
that descriptor, and the pipes (FIFOs) the plugin reads logs from, in its file descriptor store
(`FileDescriptorStore`). So `systemctl restart ramlog`, a binary upgrade and even `kill -9` lose no logs and
break no pipes: whatever the Docker daemon writes during the restart stays in the pipe and is drained by the
new process, and Docker's requests wait in the socket queue. `systemctl stop ramlog` deliberately drops everything.

Verified on Docker 29.10: `systemctl restart` and `kill -9` while a container was printing continuously
caused no lost or missing lines, the container never blocked and `docker rm -f` did not hang. Clients running
`docker logs -f` are disconnected and have to be restarted. Changing `BUFFER_SIZE` starts with an empty buffer.

Caveat: while the process is down (a fraction of a second during a restart) the buffer pages are not locked
and could in theory be swapped out; they are locked again after startup.

### Option 2: Docker managed plugin — does NOT survive a plugin restart

The plugin runs in its own container, and `docker plugin disable` kills it together with its memory; there is
nobody to hand the descriptors to. Use this only if plugin restarts do not matter to you.

```sh
make plugin                                  # build and install the managed plugin `ramlog`
docker plugin disable ramlog
docker plugin set ramlog BUFFER_SIZE=512m    # size of the shared buffer
docker plugin enable ramlog
```

Install the driver only one way: if you use the systemd variant, remove the managed plugin first
(`docker plugin rm -f ramlog`).

## Usage

```sh
docker run --log-driver ramlog alpine echo hi
```

```yaml
# compose
services:
  app:
    logging:
      driver: ramlog
```

To make it the default for all containers, put `{"log-driver": "ramlog"}` in `/etc/docker/daemon.json`.

## Settings

Environment variables: in `ramlog.service` for the systemd variant, `docker plugin set` for the managed plugin.

| Variable      | Default | Description |
|---------------|---------|-------------|
| `BUFFER_SIZE` | `256m`  | Size of the shared buffer (`k`, `m`, `g`), minimum 8m. |
| `MLOCK`       | `lazy`  | `lazy`: pages are locked in RAM as the buffer fills (a failure only logs a warning); `full`: the whole buffer is locked at startup and the driver refuses to start if that fails; `off`: no locking. |

## How it works

- The buffer is anonymous shared memory (`memfd`, no file on disk) mapped and `mlock`ed, so its pages are not
  swapped out. Memory is committed as the buffer fills, not up front. It is excluded from core dumps
  (`MADV_DONTDUMP`, `PR_SET_DUMPABLE=0`). Locking needs `CAP_IPC_LOCK` (granted to the managed plugin; root
  has it under systemd).
- Records are stored back to back: a header (time, stream, partial-message metadata, a link to the previous
  record of the same container) followed by the line. Eviction just advances the tail of the buffer.
- Reading walks the chain of links from the container's newest record, so `--tail N` does not scan the whole
  buffer. Stale links are detected by position (`pos < tail`) and never need cleaning up.
- A record is published by advancing the head first and linking it from its container second, so a crash at
  any point leaves a consistent buffer.
- A container's metadata is forgotten once all of its records have been evicted.

## Limitations

- Logs are lost on `systemctl stop ramlog`, when dockerd is restarted without `live-restore` (containers are
  stopped), and on host reboot. That follows from the "RAM only" requirement. With the systemd install,
  restarting or crashing the plugin itself does **not** lose logs.
- With the managed plugin (option 2), restarting the plugin wipes the logs, running containers stop being
  logged and `docker rm -f` hangs for them until the container or dockerd is restarted (verified on Docker 29.10).
- With `live-restore=true`, restarting dockerd reopens the pipes and no logs are lost.
- Timestamps shown by `docker logs -t` use the local time zone of dockerd (e.g. `+03:00`) instead of UTC (`Z`) as with
  `json-file` and `local`. This comes from the daemon, not the driver: its plugin adapter calls
  `time.Unix(0, TimeNano)` without `.UTC()` (`daemon/logger/adapter.go`), and the protocol has no way to change that.
  Some clients (for example the JetBrains Docker plugin) then show the timestamp as part of the message.
  Workaround: run dockerd with `TZ=UTC`:

  ```sh
  sudo mkdir -p /etc/systemd/system/docker.service.d
  printf '[Service]\nEnvironment=TZ=UTC\n' | sudo tee /etc/systemd/system/docker.service.d/tz-utc.conf
  sudo systemctl daemon-reload
  sudo systemctl restart docker
  ```

  Verify with `docker run -d --name tz --log-driver ramlog alpine echo hi && docker logs -t tz`: the timestamp should end
  in `Z`. To undo, remove `tz-utc.conf` and repeat the last two commands. This also makes dockerd's own log
  (`journalctl -u docker`) use UTC; the time zone inside containers is not affected.

- One buffer for everyone: a noisy container can push out the logs of quiet ones. This is intentional.
- The buffer holds its RAM and the kernel will not reclaim it; keep that in mind when choosing `BUFFER_SIZE`.

## Tests

`make test`

## License

[0BSD](LICENSE)
