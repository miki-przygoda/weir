# Installation

> **TL;DR** — build from source (`cargo build --release -p weir-server`),
> grab a pre-built binary from the
> [GitHub Releases](https://github.com/miki-przygoda/weir/releases), or use the
> container image (`docker compose -f deploy/docker/docker-compose.yml up`).
> or `cargo install weir-server` (see below) — the crates are published.

Several install paths are covered below — from source, container image,
`cargo install`, or a pre-built release binary. They all produce the same
`weir-server` daemon; the choice is purely about how you want to build,
deploy, and update it. (The systemd section below is for *running* an
already-installed binary as a bare-metal service, not a separate install
method.)

## From source (Cargo)

### Prerequisites

- **Rust 1.88+** (edition 2024) — the declared MSRV (`rust-version` in
  `Cargo.toml`, enforced in CI). `rustup default stable` is enough.
- A Unix host (Linux or macOS) to **run** the daemon. There is no Windows
  build: the whole listener layer is `#[cfg(unix)]`, so a Windows `weir-server`
  never serves. Releases through v2.0.4 attached a `weir-server.exe` anyway;
  2.0.5 stopped building it.
- **Producers are a different matter.** `weir-core` is genuinely
  cross-platform, and since 2.0.3 the client's TCP + mutual-TLS transport is
  too — the `windows` CI job builds `weir-client --features tls` there on every
  push. A Windows producer against a Linux/macOS daemon over the mTLS listener
  is a supported configuration; only `WeirClient::connect`, the Unix-socket
  constructor, stays Unix-only.
- ~500 MB free disk (build artifacts).

### Storage prerequisites — the part that decides whether weir works

Everything above is about getting a binary. This is about whether that binary
can keep the promise it makes. weir's entire guarantee is "a `Durable` ack means
the record is on stable storage", and that reduces to one `fsync` on the WAB
directory's filesystem — so the WAB's storage *is* weir's durability.

- **Put the WAB on a local block device.** Not NFS, not SMB, not EFS, not a
  virtiofs share. Those are untested here and unwise regardless: the argument
  rests on `fsync` semantics a network filesystem does not necessarily provide,
  and a lie there is a silent lie — weir acks, and the record is not there.
- **Give it its own filesystem, or at least its own headroom.** A full disk
  turns every push into a Nack. Set
  [`wab_max_bytes`](../operations/configuration.md#wab_max_bytes) so weir
  refuses before the device does, which is a visible failure rather than a
  confusing one.
- **Run production data paths on Linux.** On macOS the WAB record path uses
  `F_BARRIERFSYNC`, an ordering barrier that does not force the drive's volatile
  cache to the medium, so **macOS is not power-loss safe at any durability
  tier** — the daemon warns about this at startup. macOS is a fine development
  platform and a poor durability one. See
  [Platform support](../platform-support.md#durability-by-platform).
- **A drive that lies about flushing defeats everything above.** Most consumer
  SSDs have a volatile write cache; `fdatasync` returning is only a durability
  claim if the device honours cache-flush. Enterprise drives with
  power-loss-protected cache, or a battery/capacitor-backed controller, are what
  makes the `Durable` tier mean what it says on hardware you do not control.
- **`Buffered` is not power-loss durable, by design.** It acks before any fsync.
  A process crash survives — the bytes are in the page cache and the kernel
  writes them out — but a power cut or kernel panic is a loss window. Choose it
  per record where the data is replaceable; the tier is a per-record wire byte,
  so one connection can mix both.

### Build

```bash
git clone https://github.com/miki-przygoda/weir.git
cd weir
cargo build --release -p weir-server
```

The binary lands at `./target/release/weir-server`. It's a single
statically-linked-ish executable (links libc and libdl; everything else
is in the binary). Strip with `strip target/release/weir-server` if
you care about size (~9.5 MB → ~8.3 MB).

#### Minimal build (smaller dep tree)

The default build enables the `http-sink`, `mysql-sink`, and `postgres-sink`
features, which pull in the full MySQL and PostgreSQL client stacks (and several
duplicate-version transitive crates — `cargo tree -d` shows them, largely pinned
by `mysql_async` / `postgres-protocol`). If you only need one sink, build with
just that feature for a much smaller dependency tree and faster compile:

```bash
# HTTP sink only (no SQL client stacks):
cargo build --release -p weir-server --no-default-features --features http-sink
# noop only (soak-testing, no sinks compiled in):
cargo build --release -p weir-server --no-default-features
```

Available sink features: `http-sink`, `mysql-sink`, `postgres-sink`,
`clickhouse-sink` and `s3-sink` (the `noop` sink is always compiled in). The
default build has `http-sink`, `mysql-sink` and `postgres-sink`; `clickhouse-sink`
and `s3-sink` are opt-in. Trimming the *default*
feature set is a breaking change deferred to a future major version, so those three
stay the default for now — use `--no-default-features` to opt out today.

### Install to PATH

```bash
sudo install -m 0755 target/release/weir-server /usr/local/bin/
```

Or symlink for development:

```bash
sudo ln -s "$(pwd)/target/release/weir-server" /usr/local/bin/weir-server
```

### Verify

```bash
weir-server --help    # prints the full flag/option reference
weir-server --wab-dir /tmp/wab-test --socket-path /tmp/weir-test.sock
# Ctrl-C to stop.
```

See [quickstart.md](quickstart.md) for the full first-run walkthrough.

### Updating

```bash
cd /path/to/weir
git pull
cargo build --release -p weir-server
sudo install -m 0755 target/release/weir-server /usr/local/bin/
```

Restart the daemon to pick up a new binary or any config change. The only
hot-reload is `SIGHUP` (or `weir-ctl reload`), which reloads **TLS cert/key/CA
only**, and only when `tcp_bind` is set on a build with the `tls` feature;
otherwise it is a logged no-op and the daemon keeps running — see
`docs/operations/configuration.md`. Every other setting requires a restart.
Shutdown is bounded: at most `shutdown_timeout_secs` (30 s) for open
connections, then `drain_shutdown_budget_secs` (10 s) of delivery, so give the
stop at least 45 s. What the drain did not deliver stays sealed on disk and is
delivered by the next start.

### Building other crates

```bash
cargo build --release -p weir-client    # client library (lib)
cargo build --release                   # the whole workspace
```

To exercise the daemon end-to-end without writing producer code, build and
run the `push_simple` example:

```bash
cargo run --release -p weir-client --example push_simple -- \
    --socket /run/weir/weir.sock --count 5
```

`weir-core` (wire protocol types) is built transitively.

## Container

The repository ships a multi-stage Dockerfile under
`deploy/docker/Dockerfile`. The image is hardened for production use
(non-root user, pinned UID 10001, STOPSIGNAL, HEALTHCHECK, supply-chain
considerations). See [container hardening](../security/container.md)
for the security review.

### Build the image

```bash
docker build -f deploy/docker/Dockerfile -t weir:latest .
```

(This is a manual build tagged `weir:latest`. Note that `docker compose`
builds and tags its own image `weir-server:local` — a different tag — so
the two don't collide and `docker rmi weir:latest` won't remove the
compose image.)

The build uses BuildKit's cache mounts where available. First build
takes ~3–5 minutes; subsequent builds with unchanged dependencies are
~30 seconds.

### Run with Docker Compose

```bash
docker compose -f deploy/docker/docker-compose.yml up
```

This stores the WAB in a named Docker volume (`wab_data`, mounted at
`/var/lib/weir/wab`) and exposes the metrics port on `127.0.0.1:9185`. The
healthcheck sends `GET /livez`, and `stop_grace_period: 45s` covers the
bounded shutdown. One WAB volume serves one daemon: a second container on
`wab_data` refuses to start (`locked by`), so do not `--scale` the service.
Configuration goes in
`deploy/docker/weir.toml.example` — copy to your own path and
bind-mount it at `/etc/weir/weir.toml`. The image's CMD is `weir-server`
with no `--config`: it reads `/etc/weir/weir.toml` when that file exists and
otherwise runs on `WEIR_*` env vars and defaults. Pass `--config` only for a
file at another path; a `--config` file that does not exist refuses to start.

### Run with bare `docker run`

For a production-leaning invocation:

```bash
docker run \
    --read-only \
    --tmpfs /tmp:rw,noexec,nosuid,size=64m \
    --cap-drop=ALL \
    --security-opt no-new-privileges:true \
    --pids-limit 256 \
    --memory 512m \
    --cpus 2 \
    -v weir-wab:/var/lib/weir/wab \
    -v weir-run:/run/weir \
    -v $(pwd)/weir.toml:/etc/weir/weir.toml:ro \
    --tmpfs /run/weir-admin:rw,noexec,nosuid,size=1m,uid=10001,gid=10001,mode=0700 \
    -e WEIR_ADMIN_SOCKET_PATH=/run/weir-admin/wab.admin.sock \
    -e WEIR_METRICS_BIND=0.0.0.0 \
    -p 127.0.0.1:9185:9185 \
    --stop-timeout 45 \
    --name weir \
    weir:latest
```

`--read-only` makes `/var/lib/weir` unwritable, so the admin socket (default
`/var/lib/weir/wab.admin.sock`) moves to a private tmpfs; without that the
daemon runs on with the `admin_unavailable` condition and no
`weir-ctl status`/`reload`/`drain`. `WEIR_METRICS_BIND=0.0.0.0` is what makes
the mapped port reachable from the host (the `127.0.0.1:` side keeps it
local). See [container hardening](../security/container.md) for the rationale
behind each flag.

### Image variants

Only one image variant is currently built. Future plans:

- A `distroless` variant on `gcr.io/distroless/cc-debian12` for the
  smallest possible attack surface.
- An `alpine` variant for size-constrained deployments (~20 MB
  total).

Neither is published yet.

## systemd (bare-metal / VM)

For a non-container host, a ready-to-adapt hardened unit ships in
[`deploy/systemd/`](https://github.com/miki-przygoda/weir/tree/main/deploy/systemd):

- `weir.service` — graceful-shutdown wiring (`TimeoutStopSec=45`: at least
  `shutdown_timeout_secs + drain_shutdown_budget_secs + 5`),
  `RuntimeDirectory`/`StateDirectory` for the socket and WAB dirs, an
  `ExecStartPre` that creates the `wab/` subdir (the daemon refuses to start
  if `wab_dir` is missing), resource limits, and the sandbox the
  [threat model](../security/threat-model.md) recommends.
- `weir.toml` — companion config (no secrets) referenced via
  `--config /etc/weir/weir.toml`; without that file the unit fails to start
  (`config file /etc/weir/weir.toml (passed with --config) does not exist`).
- `weir.env.example` — `EnvironmentFile` pattern for keeping the sink URL /
  bearer token off-disk and out of `argv` (set it mode `0600`, never commit real
  secrets).
- `weir-readiness.sh` — a readiness check: the daemon's own `/readyz` (or
  `weir-ctl status` when installed), with the same exit codes as `weir-ctl status`.

See `deploy/systemd/README.md` for install, enable, and shutdown-tuning steps.

## `cargo install`

> **Status:** published. All ten crates are on crates.io (4.2.0, the release
> these docs ship with). This works today:

```bash
cargo install weir-server
```

It will fetch the latest published version, build it with the host's Rust
toolchain, and install to `~/.cargo/bin/weir-server`. `cargo install weir-ctl`
installs the operator CLI the same way. The wire protocol has not changed since
1.0 (`WIRE_VERSION` is still `1`); the crates' Rust APIs follow Semantic
Versioning.

## Pre-built release binaries

The `release.yml` GitHub Actions workflow builds and attaches `weir-server`
binaries for `x86_64-linux`, `aarch64-linux`, `x86_64-macos` and
`aarch64-macos` to each version tag's
[GitHub Release](https://github.com/miki-przygoda/weir/releases). Each one is
a single bare binary, `weir-server-<target>`, not an archive: download the
binary for your platform, or use the from-source or container paths above.

### Checking a download

Each release after 4.2.0 also carries a `SHA256SUMS` file and a signed build
provenance attestation for every binary. Check both before running one:

```bash
# Set the release tag and your target.
V=vX.Y.Z T=x86_64-unknown-linux-gnu
curl -fLO https://github.com/miki-przygoda/weir/releases/download/$V/weir-server-$T
curl -fLO https://github.com/miki-przygoda/weir/releases/download/$V/SHA256SUMS

# 1. The file is the one the release lists (catches a corrupted or swapped
#    download; macOS: `shasum -a 256 -c --ignore-missing SHA256SUMS`).
sha256sum -c --ignore-missing SHA256SUMS

# 2. The binary was built by this repository's release workflow from the
#    tagged commit (needs the GitHub CLI, 2.49 or later).
gh attestation verify weir-server-$T --repo miki-przygoda/weir

chmod +x weir-server-$T
```

The two checks answer different questions. `SHA256SUMS` sits on the same
release page as the binaries, so it proves the download is intact, not who
built it. The attestation is signed through Sigstore with the release
workflow's GitHub identity, so it proves the binary came out of
`.github/workflows/release.yml` in `miki-przygoda/weir` at the tag, which a
swapped release asset cannot fake. Releases up to and including 4.2.0 have neither.

> **`x86_64-windows` was removed in 2.0.5.** Releases up to and including
> v2.0.4 carried a `weir-server.exe`. It was a non-functional stub — no
> Unix-socket listener, and the mTLS listener is `#[cfg(all(unix, ...))]` too,
> so it had no ingest path at all — and it was the only artifact with no smoke
> test, because the smoke test asserts the binary was built with `tls`, which
> on Windows it could not be. If you were downloading it, it was not doing
> anything. Run the daemon on Linux or macOS; a Windows *producer* over
> [TCP + mutual TLS](../operations/tcp-mtls.md) is still supported.

## Verifying the install

After installing via any method:

```bash
# The daemon does not create its directories (Postgres model) — make them first.
mkdir -p /tmp/weir-verify/wab /tmp/weir-verify/run && chmod 0700 /tmp/weir-verify/run
weir-server --wab-dir /tmp/weir-verify/wab --socket-path /tmp/weir-verify/run/weir.sock &
DAEMON_PID=$!

# Wait a moment for startup.
sleep 1

# Readiness: prints "ok" once the daemon can take ingest.
curl -fsS http://localhost:9185/readyz

# Metrics endpoint should respond. weir_drain_state is pre-initialised on
# startup, so it has data on the very first scrape (no producer needed).
curl -fsS http://localhost:9185/metrics | grep '^weir_drain_state'

# Clean up.
kill -TERM $DAEMON_PID
wait $DAEMON_PID
rm -rf /tmp/weir-verify
```

Expected output: `ok` from `/readyz`, then the drain states (exactly one is
`1.0`; gauge values render as floats and the lines may appear in any order):

```
weir_drain_state{state="draining"} 1.0
weir_drain_state{state="retrying_transient"} 0.0
weir_drain_state{state="blocked_dead_letter_full"} 0.0
weir_drain_state{state="stopped"} 0.0
```

That confirms the daemon started and the metrics endpoint is live. (Counter
families like `weir_records_accepted_total` only emit a data line once a record
of that durability tier has been pushed, so they won't appear yet — that's
expected.)

## Uninstalling

### From source / cargo install

```bash
sudo rm /usr/local/bin/weir-server
# Or, if you used cargo install:
cargo uninstall weir-server
```

### Container

```bash
docker compose -f deploy/docker/docker-compose.yml down
# Compose tags its image weir-server:local; remove that one:
docker rmi weir-server:local
# (If you ran the manual `docker build -t weir:latest .` above, also: docker rmi weir:latest)
```

### Data

The WAB directory and dead-letter directory are **not** removed by
any of the above. If you want a full wipe:

```bash
sudo rm -rf /var/lib/weir       # production default
rm -rf /tmp/weir-quickstart     # if you followed quickstart.md
```

## Next steps

- [Quickstart](quickstart.md) — first run + push a record.
- [Configuration reference](../operations/configuration.md) — every option.
- [Container hardening](../security/container.md) — production
  deployment recommendations.
