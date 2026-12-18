# Contributing to weir

Thanks for your interest in weir. This guide covers how to build, test, and
submit changes. If you're new to the codebase, read
[`docs/architecture.md`](docs/architecture.md) first — it maps the pipeline
module by module — and [`docs/security/threat-model.md`](docs/security/threat-model.md)
before touching any trust-boundary code.

## The one invariant

weir exists to make one promise: **an ack is never a false ack.** A record
the daemon has acknowledged to a producer is durably recorded and will be
delivered to the sink at least once, even across a crash. Almost every design
choice — group fsync, the WAB, segment confirmation before reclaim,
crash-recovery replay — serves that promise.

When you change anything on the ingest → WAB → ack → drain path, the bar is:
*could this cause the daemon to ack a record it has not durably written, or to
drop a record it has acked?* If you can't rule that out, the change isn't ready.

## Prerequisites

- **Rust 1.88+** (edition 2024) — the declared MSRV (`rust-version` in
  `Cargo.toml`, enforced in CI). `rustup default stable` is enough.
- **A Unix host** (Linux or macOS) to **run** `weir-server` — it uses
  Unix-only socket APIs. It is no longer built for Windows at all: the binary
  had no ingest path, and 2.0.5 dropped it. `weir-core` is genuinely
  cross-platform; `weir-client`
  compiles everywhere, and as of 2.0.3 its TCP + mutual-TLS transport (the
  `tls` feature) builds and works on Windows too — only the Unix-socket
  constructor (`WeirClient::connect`) is Unix-only.
- **Docker** (with the `docker compose` plugin) — only for the optional
  sink-integration and monitoring suites below.

## Recommended: run CI locally before you push

The gate below is the quick subset to run while iterating. Before pushing, it is
worth running **everything CI runs**, in Docker, against the same toolchain — it
catches the red builds that cost a ten-minute round trip and Actions minutes to
discover, and it catches the ones this gate structurally cannot see.

Use [`act`](https://nektosact.com), which runs `.github/workflows/ci.yml` in
Docker:

```bash
brew install act
act -W .github/workflows/ci.yml -j lint     # one job
act -W .github/workflows/ci.yml             # everything runnable
```

Runner images are pinned in [`.actrc`](.actrc), so a fresh clone needs no
configuration. act executes the workflow's *actions* — `actions/setup-go@v5`,
`dtolnay/rust-toolchain` — rather than a transcription of them, so a local run
cannot drift from CI in either its command list or its toolchain.

[`deploy/ci-local/README.md`](deploy/ci-local/README.md) has the detail: which
two jobs genuinely cannot run in a Linux container and why saying so matters
more than skipping them, plus the arm64, `cargo-deny` index and copy-vs-bind
traps that bite in practice.

## The pre-PR gate

Run this before opening a PR. It covers CI's Rust jobs (`.github/workflows/ci.yml`),
so running it locally first avoids most red CI round-trips. It does not cover the
`conformance` job's tracked and batch runners, the lint job's crypto-provider and
systemd `flock` checks, or the container jobs; run those with `act` (see
[`deploy/ci-local/README.md`](deploy/ci-local/README.md)):

```bash
# Formatting
cargo fmt --check

# Lints across the whole feature matrix (CI denies warnings on all four).
# A lint that only trips under clickhouse/tls/s3-sink must still be fixed.
cargo clippy --all-targets -- -D warnings
cargo clippy --all-targets --all-features -- -D warnings
cargo clippy --all-targets --no-default-features -- -D warnings
cargo clippy --all-targets --features s3-sink -- -D warnings

# The demo bundle's version banner is GENERATED from [workspace.package]
# version. CI's lint job regenerates it and fails on any diff, so a version
# bump that forgets this turns the whole lint job red — and every job that
# depends on lint (test, dst, load, build, monitoring, bench) then SKIPS.
./scripts/sync-demo-version.sh && git diff --exit-code demo/version.js

# The alert rules parse, and their promtool unit tests pass (needs Docker).
docker run --rm --entrypoint promtool -v "$PWD/deploy/prometheus:/r:ro" -w /r \
    prom/prometheus:v3.14.0 check rules weir-alerts.yml
docker run --rm --entrypoint promtool -v "$PWD/deploy/prometheus:/r:ro" -w /r \
    prom/prometheus:v3.14.0 test rules weir-alerts_test.yml

# Tests. weir-server's bin unit tests MUST run serially: socket::bind_hardened
# mutates the process-global umask around bind(2), and a directory created by
# another thread in that window loses its execute bit. See
# docs/security/socket-bind.md. Running them in parallel produces ~66 spurious
# PermissionDenied failures and leaves proptest-regressions/ unwritable.
cargo test --workspace --exclude weir-server
cargo test -p weir-server --lib --test system --test docs_drift --test demo_drift --test deploy --test load --test load_tls --test tls_client --test tls_listener
cargo test -p weir-server --bins -- --test-threads=1

# The same three, across the full feature matrix (compiles + runs the
# clickhouse-sink and tls test code the default set never builds).
cargo test --workspace --exclude weir-server --all-features
cargo test -p weir-server --lib --test system --test docs_drift --test demo_drift --test deploy --test load --test load_tls --test tls_client --test tls_listener --all-features
cargo test -p weir-server --bins --all-features -- --test-threads=1

# Wire-protocol conformance: the vectors' own reference codec, plus the five
# from-spec demo clients (Python, Go, C, Java, TypeScript). The Rust decoder
# is already covered above (crates/weir-core/tests/conformance.rs). This is
# what catches a durability-tier rename breaking all five clients at once —
# which happened, unseen, in 2.0.0.
python3 docs/conformance/run_vectors.py
python3 demos/py-wire-client/tests/test_conformance.py
(cd demos/go-wire-client && go test ./...)
(cd demos/c-wire-client && make check)
(cd demos/java-wire-client && javac -d out $(find src -name '*.java') && java -cp out dev.weir.client.ConformanceRunner ../../docs/conformance/wire_v1_vectors.json)
(cd demos/ts-wire-client && node src/conformance.ts)

# Dependency advisories, license, bans, and sources.
# Install once: cargo install cargo-deny
# cargo-deny reads a CACHED crates.io index, so a local run can pass while CI
# fails on a newly-yanked crate. Refresh first: `cargo deny fetch` (or
# `cargo update -w` without --offline). This bit a real PR.
cargo deny check advisories bans licenses sources

# Minimum supported Rust version, and that Cargo.lock is consistent.
# --locked is what catches a lockfile edited without a matching manifest.
rustup toolchain install 1.88 --profile minimal   # once
rustup run 1.88 cargo check --workspace --all-features --locked

# Deterministic simulation sweep, and that the load and drain suites still
# compile.
cargo test -p weir-server --bin weir-server --features dst "wab::dst::" -- --test-threads=1
cargo test -p weir-server --test load --no-run
cargo test -p weir-server --test load_drain --no-run

# The docs book, with link checking. THIS IS PART OF CI AND WAS MISSING HERE
# until 2026-08-31, when a PR went red on two link errors no local gate could
# have caught: a page linked from inside the book but absent from SUMMARY.md,
# and a link escaping the book root. Both are errors, not warnings.
# Install once (match .github/workflows/docs.yml exactly):
#   mdbook 0.4.40 and mdbook-linkcheck 0.7.7
mdbook build
```

All of the above must pass. CI builds `weir-server` on all four release targets:
Linux (x86_64 + aarch64) and macOS (x86_64 + aarch64). On the targets it can run
natively it then starts the freshly built binary to confirm the TCP+mTLS listener
actually compiled in.

**Windows is a separate `windows` job, and it does not build the daemon.** It
builds `weir-client --features tls` — the supported Windows-producer
configuration — and `cargo check`s the four published libraries (`weir-core`,
`weir-wab`, `weir-sink-sdk`, `weir-status`). **Cfg-gate any Unix-only code in those five
crates** or that job breaks. `weir-server` and `weir-ctl` are exempt: they are
Unix-only by design, and 2.0.5 stopped building the Windows `weir-server.exe`
that had no ingest path.

None of that cross-compilation is practical to reproduce locally — treat a
change to `weir-client`'s platform gating as needing the CI round-trip.

## Heavier suites (run when your change touches them)

These run in their own CI jobs; run them locally when relevant:

```bash
# Deterministic simulation sweep of the WAB durability invariants.
# Replays the pinned regression seeds in tests/dst_seeds/ plus a random sweep.
# A violated invariant prints a WEIR_DST_SEED you can replay. Run this for any
# change to the WAB, recovery, flusher, or drain.
WEIR_DST_SWEEP=300 cargo test -p weir-server --bin weir-server \
    --features dst "wab::dst::" -- --test-threads=1

# Load / benchmark scenarios (release build; emits BENCH: JSONL).
cargo test -p weir-server --test load --release -- --nocapture

# Delivery-side counterpart to the load scenarios above: measures how fast
# the buffer drains rather than how fast it ingests, and asserts no record is
# lost between the WAB and the sink across a sink outage (a correctness gate,
# not only a number).
cargo test -p weir-server --test load_drain --release -- --nocapture

# A6 wire-batching throughput: PushBatch against single Push, same operating
# point, so the amortisation is attributable. Nine scenarios; prints BENCH: lines.
cargo test -p weir-server --test load_batch --release -- --nocapture

# Limit-finding experiments rather than gates: sustained throughput over hours,
# the compression cost/benefit curve, payload-size sweeps, recovery-vs-backlog.
# All `#[ignore]`, operator-run, and they honour WEIR_RESEARCH_SECS /
# WEIR_RESEARCH_SAMPLE_SECS / WEIR_BENCH_WAB_DIR.
cargo test -p weir-server --test research --release -- --ignored --nocapture \
  --test-threads=1 <test_name>

# Sink end-to-end tests against real MySQL, Postgres, ClickHouse and MinIO (S3)
# (brings up and tears down a docker-compose stack; needs ports 33306, 55432,
# 18123 and 19000 free).
bash deploy/run-sink-integration-tests.sh

# Observability end-to-end: weir + Prometheus + Grafana stack smoke test.
deploy/monitoring/smoke-test.sh --teardown

# The daemon on its own, end to end: builds weir-server, pushes across both
# durability tiers, checks /healthz and /metrics, shuts down and checks the
# WAB on disk. No Docker. RELEASE=1 for a release build.
bash deploy/smoke-test.sh

# Fuzzing the trust-boundary parsers (needs nightly Rust + cargo-fuzz).
# Targets live in fuzz/fuzz_targets/ — see docs/testing/fuzzing.md. `fuzz/` is
# a standalone workspace (see fuzz/Cargo.toml), so it is exempt from the
# "these run in their own CI jobs" claim above: the `harnesses` CI job only
# COMPILES the three targets (cargo +nightly build --all-targets), which
# catches a target that stops building. It does not run any of them --
# actually fuzzing needs a time budget you choose, so that stays manual:
cargo +nightly fuzz run envelope_parse

# The chaos orchestrator's own unit suite — 466 tests, stdlib only, ~4 s, no
# root and no device-mapper. This is the ORACLE: I1/I2/I3, quiescence, the
# canary and the report's verdicts are all Python, so a change to any of them
# should run this before it runs a real episode. It IS in the `harnesses` CI
# job. An actual chaos RUN is the part that stays manual, because it needs root
# and a real dm stack — see chaos/README.md.
(cd chaos/orchestrator && python3 -m unittest discover -p 'test_*.py')
```

## Releasing

Cutting a release is its own checklist — publish order, the eight version
occurrences that bump together, the three lockfiles, and publish-before-tag. See
[`RELEASING.md`](RELEASING.md).

## Stability and what's frozen

weir follows [Semantic Versioning](https://semver.org/). The **v1 wire
protocol** is frozen and unchanged in 2.0. The **on-disk WAB segment format**
(`weir-wab`) gained a version 2 in 2.0 — segments are still written as v1 unless
compression is enabled, and readers accept both. The **public Rust API**
(`weir-core`, `weir-client`, `weir-sink-sdk`, `weir-wab`) is under SemVer: a
breaking change is a major, not a PR. The wire format has a language-neutral
conformance suite
([`docs/conformance.md`](docs/conformance.md)); if you touch the codec, the
vectors in `docs/conformance/wire_v1_vectors.json` must still pass unchanged.
**Additive** growth within v1 — a new Nack reason byte, a new message type — goes
in its own vectors file rather than into that one: a decoder that does not
implement the addition is *correct* to reject it, so putting the vector in the
frozen file would fail five conformant clients at once. There are two worked
examples: `PushTracked` / `AckTracked` in `wire_v1_tracked_vectors.json`, and
`PushBatch` / `AckBatch` in `wire_v1_batch_vectors.json` (4.0.0). A new Nack
reason byte follows the same rule — `BadBatchFraming` (`0x0B`) is assigned and
currently has no vector anywhere, which is a gap rather than a precedent.

**Done in 2.0:** `Sink::Record` / the `SinkRecord` trait was an
over-generalisation — the only implementation was the identity on `Payload`, and
every built-in sink used `type Record = Payload`, so the drain's generic
conversion was a no-op everywhere. Being part of the frozen `Sink` trait, it
could not be removed without a major version. 2.0 removes it: records are
`Payload`, `CommitResult` is no longer generic, and `commit` takes a
`SinkBatch` carrying the batch's dedup token.

For the design rationale behind the crate split and the configuration surface, see
the [Architecture doc](docs/architecture.md#workspace--crate-boundaries).

## Tests and commits

- **Demonstrate, don't assert.** A test for a fix should fail before the fix
  and pass after. Never write a test that locks in behaviour you believe is
  wrong — if you find a logic bug while adding coverage, flag it rather than
  encoding it.
- **One logical change per commit.** Use a conventional-commit-style subject
  (`fix(wab): …`, `docs(monitoring): …`, `test(dst): …`). Keep the working
  tree clean — no unrelated churn in a PR.
- **Update the docs in the same change.** `docs/` is the source of truth; if
  you change a config option, metric, or wire behaviour, update the relevant
  reference page in the same PR.
- **Note the verification you ran** in the PR description — which suites from
  the gate above, and any heavier suite you exercised.

## Reporting bugs and security issues

- **Bugs / features:** open a GitHub issue with a minimal reproduction and the
  weir version (or commit).
- **Security vulnerabilities:** do **not** open a public issue — follow
  [`SECURITY.md`](SECURITY.md) (private advisory or direct contact).

## License

weir is licensed under the Apache License 2.0 ([`LICENSE`](LICENSE)). By
contributing, you agree your contributions are licensed under the same terms.
