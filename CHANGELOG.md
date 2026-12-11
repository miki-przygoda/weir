# Changelog

All notable changes to `weir` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

From v1.0 onward, `weir` follows Semantic Versioning: a breaking change to the
public Rust API of a published crate (`weir-core`, `weir-client`,
`weir-sink-sdk`, `weir-wab`) or to the wire protocol requires a major version
bump. Wire protocol version changes are tracked separately under **Wire
protocol** below.

---

## [Unreleased]

### Security

- **`url` bumped 2.5.8 -> 2.5.9** (lockfile only; `form_urlencoded` 1.2.2 ->
  1.2.3 comes with it) for
  [RUSTSEC-2026-0592](https://rustsec.org/advisories/RUSTSEC-2026-0592): a
  stack overflow in `Url::origin()` on nested `blob:` URLs. Not reached by
  Weir's code as far as checked: Weir has no direct `url` dependency and
  never calls `Url::origin()`.
- **`serde_json` bumped 1.0.150 -> 1.0.157** (lockfile only) for
  [RUSTSEC-2026-0649](https://rustsec.org/advisories/RUSTSEC-2026-0649)
  (deserializing `RawValue` from a map skips JSON validation),
  [RUSTSEC-2026-0650](https://rustsec.org/advisories/RUSTSEC-2026-0650)
  (parsing a `Value` from untrusted input can overflow the stack) and
  [RUSTSEC-2026-0659](https://rustsec.org/advisories/RUSTSEC-2026-0659)
  (a `bool` map key can produce a non-UTF-8 error message). Weir depends on
  `serde_json` directly; whether its own paths reach these wasn't assessed in
  this change.
- **`pin-project-lite` 0.2.17 -> 0.2.19** (lockfile only): 0.2.17 was yanked.

## [4.2.0] - 2026-11-14

### Changed

- The HTTP sink now prints only the `scheme://host[:port]` of `sink_url`
  in its startup `sink: http` log line, its transport-error retries, its
  health `Down` reason and the admin status text. A 3xx dead-letter reason
  names only the origin of its `Location`, and a 4xx/5xx body excerpt has
  the configured path and query cut out. A webhook token in the path or a
  presigned signature in any query key used to be printed in full, because
  the redactor only knew userinfo and ten query keys, and an http-to-https
  redirect or an echoing error body (`Cannot POST /path`) printed it too.
  On upgrade: nothing to migrate, but a log search or alert that matched
  the full URL in these lines no longer matches.
- A config file that does not parse now names the line and column (or the
  key) and what was expected, without quoting the offending line or value.
  A TOML syntax error used to print the whole source line to stderr, and a
  wrongly typed value was quoted, so a credential on that line was logged.
  On upgrade: a config that parses is unaffected; only the wording of the
  error for one that does not changes.
- The ClickHouse sink's `insert_deduplication_token` and the HTTP sink's
  NDJSON-mode `Idempotency-Key` are now a sha256 of the batch's place in
  the buffer (segment `created_at`, first `RecordId`, record count; see
  `docs/sinks/batch-keys.md`) instead of the batch's `DedupToken`. Two
  segments that each held a byte-identical record, such as a heartbeat
  every 30 s, shared a key, so ClickHouse dropped the second block with a
  200 and an idempotent endpoint replayed its cached 2xx, and weir deleted
  acked records with no error. After upgrading, a batch that was in flight
  at the upgrade is re-sent once under the new key, so ClickHouse and an
  idempotent HTTP endpoint may see it twice, once. HTTP per-record mode is
  unchanged. The sink-SDK docs and the integration guide no longer offer
  `DedupToken` as a downstream key where a duplicate is cheap: a custom
  sink should key on `record_ids()` or build the same coordinate key. The
  example config's `sink_send_idempotency_key` comment and the
  `clickhouse-sink` feature comment now say so too.
  A batch built without segment context still sends its `DedupToken`,
  whose digest is unchanged from 1.x and is pinned again in both
  `weir-sink-sdk` and the ClickHouse sink tests.
- An explicit `admin_socket_path` reached through a symlink to `wab_dir`
  (`/data/wab/admin.sock` when `/data` links to `/mnt/x`) is now refused at
  startup as inside `wab_dir`. The check compared the path as written with
  the canonical `wab_dir`, so the admin socket could be bound inside the WAB.
  On upgrade: a deployment whose `admin_socket_path` resolves into `wab_dir`
  this way fails to start until the path is moved outside `wab_dir`.
- Every `RecordId` now names the segment instance, `shard_NN/<file>@<the
  segment header's created_at as 16 hex digits>`, not just its file name.
  Segment names restart at `seg_00000001` once a shard drains empty and the
  daemon restarts, or a pod is redeployed without its volume, so a
  byte-identical record such as a heartbeat got the id of one already
  delivered: a Postgres/MySQL `id_column` table dropped it, an idempotent
  HTTP endpoint replayed its cached 2xx in per-record mode, and weir deleted
  an acked record with no error. Every `RecordId` value changes once at the
  upgrade, so per-record HTTP `Idempotency-Key`s, `id_column` values, S3
  object names and the ClickHouse/NDJSON batch keys (which include the first
  `RecordId`) differ for records delivered after it. A record in flight at
  the upgrade is re-sent once under its new id, so an `id_column` table may
  hold it twice, once. A tracked push's coordinate keeps its `segment`
  string; its `record_id` follows the new form. `weir-attest` still chains
  over the bare `<shard>/<segment>` so existing `.attest` sidecars keep
  verifying, which means an attest head can no longer be recomputed from a
  downstream's `id_column` values or `Idempotency-Key`s, and the docs that
  said it could now say so.
- An explicit `--config` naming a file that does not exist now refuses to
  start: `config file <path> (passed with --config) does not exist`, exit
  status 1, before preflight, the WAB lock or any socket bind, so nothing is
  touched on disk. 4.1.0 only WARNed, and a mistyped path could still run the
  daemon on defaults (the `noop` sink, acking and discarding every record).
  With no `--config`, a missing `/etc/weir/weir.toml` still starts on
  `WEIR_*` env and defaults: the `config source` INFO line says the file was
  not loaded, and the `NOOP SINK` WARN remains when the sink resolves to
  `noop`. On upgrade: the systemd unit passes `--config
  /etc/weir/weir.toml`, so a systemd host without that file now fails to
  start with this error in the journal; create the file or edit the unit.
  The Docker image's CMD no longer passes `--config` (it is plain
  `weir-server`, which still reads a bind-mounted `/etc/weir/weir.toml`), so
  env-only containers keep working; a container or compose file that passes
  `--config` itself needs the file to exist.
- `ClientError::PayloadTooLarge` now means bytes only: a single record, or a
  whole `push_batch` body, over the 16 MiB protocol hard cap. A `push_batch`
  of more than 2,048 records (`MAX_BATCH_RECORDS_HARD_CAP`) now returns the
  new `ClientError::TooManyRecords { count, limit }` (`too many records:
  {count} exceeds the {limit}-record batch hard cap`), where it returned
  `PayloadTooLarge` with the record count in `len`. Like that return, it is
  local and recoverable: no bytes are sent and the connection stays usable.
  On upgrade: code that matched `PayloadTooLarge` to catch an over-long batch
  must also match `TooManyRecords`. `ClientError` is `#[non_exhaustive]`, so
  the new variant is additive.

### Fixed

- The system test `sigterm_unlinks_the_socket_at_once_and_metrics_stay_up_until_exit`
  now makes one HealthCheck round-trip on its idle connection before
  SIGTERM. It sent SIGTERM before the daemon had accepted that connection,
  so on a loaded machine the kernel reset it from the listen backlog
  (ECONNRESET) and the test failed, though the lame duck promises EOF only
  to accepted idle connections.
- A daemon whose startup WAB size scan failed with `wab_max_bytes` set now
  nacks pushes until a scan succeeds, and accepts them again when the first
  poll scan that succeeds finds the WAB below the cap. The first push
  released the fail-closed flag, judging the unscanned WAB as 0 bytes, so a
  WAB already over the cap took writes, without bound while every later scan
  failed. And once a scan succeeded, the flag went through the cap's
  hysteresis, so a WAB between low water (90% of the cap) and the cap could
  keep pushes nacked and `/readyz` at 503 `wab_cap_rejecting`.
- `deploy/smoke-test.sh` now says it pushes and acks 20 records across
  both durability tiers. It said 30 across three, though `push_simple`
  pushes only `Durable` and `Buffered` since the `Batched` tier was retired.
- An unknown `sink_type` (a typo such as `s4`) is now rejected with a
  message that lists `s3` among the valid sink types. The list named
  only `noop`, `http`, `mysql`, `postgres` and `clickhouse`, though
  `--help` and the parser both accept `s3`.
- A `PushBatch` the daemon refuses whole at admission (the `wab_max_bytes`
  cap rejecting, or the `wab_dir` lost to another instance) now adds its
  record count to `weir_records_nack_total{reason="internal_error"}` and
  `weir_records_nack_internal_total{cause}`. It added 1 per frame, while both
  are per-record counters, so rate panels undercounted refused records by up
  to the batch size.
- `--sink-mysql-id-column` and `--sink-postgres-id-column` on a build
  without the matching sink feature are now rejected with a message naming
  the feature to rebuild with, as `--help` says. They got the generic
  "unknown arguments" error, because the feature-gated flag table did not
  list them.
- A manual run of the "Publish docs" workflow on `main` now deploys the
  site, as its `workflow_dispatch` comment says. The Pages upload step and
  the deploy job ran only on a push, so a manual run built the book and
  published nothing.
- The TypeScript and Python demo wire clients now treat a Nack frame
  with an empty payload as a stream desync and close the connection, as
  the Rust client does. Both read the missing reason byte as
  `InternalError`, the one transient reason, so a caller kept using a
  desynced connection. The Python client's `health_check` does the same:
  it returned `False` on an empty Nack and kept the stream open. CI's
  conformance job now runs both regression tests (`test_empty_nack.py`,
  `desync_empty_nack.ts`).
- The TypeScript demo wire client and the Python client's `health_check`
  now treat a reply of the wrong kind as a stream desync, as the Rust
  client does. The TypeScript client (a `HealthCheckResponse` to a Push,
  an `Ack` to a HealthCheck, either to a PushTracked, an `AckTracked` to a
  Push or HealthCheck, a reply of an unknown type) rejects the request it
  answered and closes the connection. It resolved a Push answered with a
  `HealthCheckResponse` as acked, a false ack, and left a request answered
  with an untracked `AckTracked` or an unknown type pending forever, past
  its timeout. The Python `health_check` (an `Ack`, an `AckTracked` or an
  unknown type) closes the connection and raises `WeirError`; it returned
  `False` and kept the stream open. CI's conformance job now runs the
  regression tests (`desync_crossed_reply.ts`, and `test_empty_nack.py`
  for the Python case).
- The chaos harness's `run-soak.sh` banner and the `SETUP.md` that
  `capture-setup.sh` writes into each run directory now state the fault
  the schedule runs, from the orchestrator's own `faults.describe`. Both
  said "Phase 1, `kill -9` only, no dm-flakey" for every schedule, so a
  `power_loss` or lifecycle-trigger run archived a record claiming it
  had cut no power.
- `deploy/run_bare_metal_bench.sh` now reports the mount options of the
  filesystem that holds the WAB test directory. It looked the device name up
  in `/proc/mounts` and took the first match, so on a tmpfs `/tmp` the header
  printed `/run`'s options.
- The test that `weir_drain_state` and `weir_sink_health` exist on the first
  scrape now matches each whole sample line. It matched bare words such as
  `draining`, which the `weir_drain_state` HELP text contains, so it passed
  with the `draining` label never created.
- The `weir starting` log line and the admin config view no longer print a
  `sink_url` or `sink_s3_endpoint` whose userinfo has no `@host` after it
  (`mysql://weir:password`). The `user:password` was taken for `host:port`
  and printed in full; such a URL now shows as `<unparseable>`.
- The configuration reference no longer says `max_batch_records` and
  `max_payload_bytes` multiply. `max_payload_bytes` caps a whole `PushBatch`
  body, so a batch whose records each fit but whose body does not gets
  `Nack(PayloadTooLarge)` and a closed connection; the docs now say so.
- `WeirClient::push_batch` now rejects a batch whose encoded body exceeds
  the 16 MiB protocol hard cap locally, as a recoverable
  `ClientError::PayloadTooLarge`, even when every record fits. It used to
  send the frame, get `Nack(PayloadTooLarge)` back and poison the
  connection. A batch over the record cap is `TooManyRecords` (see
  **Changed**).
- `weir-ctl attest seal` and `attest verify` now treat only `shard_<N>`
  directories under `wab_dir` as shards, as the daemon does. A foreign
  directory the weir user cannot read, such as a root-owned `lost+found` when
  `wab_dir` is a mount root, no longer makes every `seal` exit 1 with no shard
  chained, nor every `verify` exit 2 with `weir_attest_verify_failures` above 0.
  `weir-ctl segments` (with or without `--files`) and the offline
  `weir-ctl status` scan use the same rule, so such a directory no longer
  shows as a phantom empty shard row.
- The MySQL sink now strands, rather than dead-letters, a batch that fails
  with server error `1040` (`ER_CON_COUNT_ERROR`, too many connections),
  `1203` (`ER_TOO_MANY_USER_CONNECTIONS`) or `1053` (`ER_SERVER_SHUTDOWN`), as
  the Postgres sink already does for pool errors and `57P01`. A server at its
  `max_connections` limit, or a routine MySQL restart, no longer dead-letters
  acked records.
- The Postgres sink now strands, rather than dead-letters, a batch the
  server rejects with SQLSTATE `25006` (`read_only_sql_transaction`), as the
  MySQL sink already does for its read-only error `1290`. A sink URL that
  points at a hot standby after a failover, or a database with
  `default_transaction_read_only = on` during maintenance, no longer
  dead-letters the acked backlog while the condition lasts. The
  configuration reference and the sink's module doc list `25006` as
  transient.
- The S3 sink now strands, rather than dead-letters, a batch that S3 or
  MinIO rejects with `400 AuthorizationHeaderMalformed`, the answer to a
  request signed for the wrong region. A `sink_s3_region` that does not match
  the bucket or endpoint, such as the `us-east-1` default for a bucket in
  `eu-west-1`, no longer dead-letters the whole acked backlog.
- Startup now refuses, in preflight and before recovery, a `socket_path`
  whose parent directory is missing, not a directory, or not writable by the
  daemon user. Before, the refusal came only at the producer-socket bind,
  after the drain had begun replaying the backlog, so under
  `Restart=on-failure` each restart re-delivered the head of the oldest
  unconfirmed segment.
- The ClickHouse sink now redacts its transport errors, so a password
  passed as a `?password=` query parameter in the sink URL no longer appears
  in the drain's WARN retry log, the sink failure status, the health
  probe's error or the startup error for a non-http(s) URL such as a
  `tcp://` native-protocol DSN.
- The ClickHouse sink's 3xx dead-letter reason now names only the
  `scheme://host[:port]` of the response's `Location`, as the HTTP sink's
  does. A redirector that echoed the request (an http-to-https proxy
  answering `301 https://$host$request_uri`) put the `?password=` query
  auth, or a `user:pass@`, into the ERROR log and the dead-letter store.
- A failed timed seal (`segment_max_age` or `segment_max_lifetime`) no longer
  logs that the segment "stays active" and will be retried: it was already
  retired, so its acked records were silently stranded in the unsealed `.wab`
  until a restart. The failure is now logged at ERROR saying so, and every
  failed seal is counted in the new `weir_wab_seal_failures_total`.
- Startup recovery and replay now treat only `shard_<N>` directories under
  `wab_dir` as shards, so a foreign directory the daemon cannot read, such as
  a root-owned `lost+found` when `wab_dir` is a mount root, no longer fails
  startup, no longer marks every drain rescan incomplete, and no longer fails
  every WAB size scan, which with `wab_max_bytes` set refused every push for
  good.
- Recovery now fsyncs `wab_dir` after creating `quarantine/`, so the copy of
  a mid-file-corrupt segment, the only place the acked records after the
  corruption survive once the original is truncated, can no longer be lost
  with the directory on power loss. A failed fsync leaves the segment
  untouched.
- Startup now fsyncs `wab_dir` after creating the `shard_NN` directories, so
  the first `Durable` acks on a fresh `wab_dir` no longer land in a shard
  directory whose own entry a power loss could still remove. A failed fsync
  fails startup.
- A `WEIR_*` environment variable that is not valid UTF-8 no longer has its
  value printed in the startup error: the message names the variable only, so
  a secret such as `WEIR_SINK_URL`'s credentials or
  `WEIR_SINK_S3_SECRET_ACCESS_KEY` no longer reaches stderr or the journal.
- A misspelt `log_level` such as `warning` or `information` no longer turns
  every log line off without a word: `tracing` took a bare unknown word as a
  target name, so nothing from weir matched. A bare word must now be a level
  name; anything else is logged as a WARN and the daemon logs at `info`. A
  single target is still written `target=level`.
- The monitoring smoke test's "drain state = Draining" check now fails when a
  non-chaos instance that Prometheus scrapes has a stopped drain or no
  `weir_drain_state` series, or when fewer instances are up than the run
  started (the core `weir`, plus four with `--levels`): it summed only the
  `retrying_transient` and `blocked_dead_letter_full` states, so a drain that
  had exited passed. The check counts instances from `up`, not from the drain
  series under test, and lives in `deploy/monitoring/drain-check.sh` so the
  `deploy` tests run it against a stub Prometheus.
- `deploy/smoke-test.sh` now fails when `weir-server` exits non-zero or
  crashes on SIGTERM, and prints its log: the shutdown step only polled
  `kill -0` and never read the exit status, so a failed shutdown passed as
  "exited cleanly".
- The chaos harness's Foundations gate (`chaos/orchestrator/gate.py`) now
  refuses a run dir named twice: `runs/A` and `runs/A/` (or a symlink to it)
  were keyed apart, so the run's cuts counted twice and a campaign could pass
  the 1,000-cut and 200-per-schedule floors with half the cuts.
- `deploy/smoke-test.sh` no longer reports a metric that is present as
  missing from `/metrics` on about half its runs: it piped `echo | grep -q`
  under `pipefail`, so `grep -q` exiting on the first match failed `echo` with
  SIGPIPE. It now reads the body from a here-string, as `docker.yml` does.
- Crash recovery no longer destroys acked records behind a corrupted record
  length that is under the cap but runs past the end of the segment: it took
  the short payload read for a torn tail and truncated with only a WARN. When
  a shorter prefix of the bytes on disk matches the record's CRC, the segment
  is now copied to `quarantine/` and counted, as the CRC-mismatch,
  oversized-length and zero-length branches already did.
- The DST repro line, `WEIR_DST_SEED=0x… cargo test -p weir-server
  --features dst dst::`, now replays the failing seed: the random-seed sweep
  reads `WEIR_DST_SEED` and runs only that seed. Nothing read the variable,
  so the command reran the default 16-seed sweep and passed green while the
  invariant violation was still there.

## [4.1.0] - 2026-10-26

The safety floor: the defects through which an operator mistake, a local disk
fault or a sink quirk could cost acked records, re-deliver without bound, or
kill the daemon. The mechanisms are under **Fixed**, the new key, exit code,
files and metrics under **Added**, and **Changed** collects every behaviour an
operator can notice on upgrade. **Upgrading from 4.0.x**, at the end, lists
every new reason a deployment that ran 4.0.x can be refused at startup, with
the message it prints and the fix. The wire protocol (`WIRE_VERSION` 1), the WAB
segment format, the `.confirmed` sidecar format and `weir-ctl`'s `--json`
output are unchanged, and downgrading to 4.0.x is safe: an old binary skips
`.weir.lock` (not a directory) and `*.confirmed.tmp` (not `.wab.sealed`), and
nothing new is persisted.

Foundations: weir can be observed and steered while it runs, and it starts
and stops within bounds. Health routes and a typed status document say *why*
a daemon is not ready, an admin socket pauses and resumes delivery, startup
no longer waits on the sink, and shutdown is bounded. The wire protocol, the
WAB format, `HealthCheck`, every existing metric and every existing `--json`
shape (including `weir-ctl attest`) are unchanged. Downgrading is safe:
older releases warn about and ignore the new config keys, and never read
`wab.admin.sock`.

### Fixed

- **A second daemon on the same `wab_dir` turned the first one's `Durable`
  acks into false acks.** Reproduced on 4.0.1: daemon B, started on a running
  daemon A's `wab_dir` with its own socket and metrics port, ran startup
  recovery on A's *active* segment, sealed it, and its drain delivered,
  confirmed and deleted it. A then acked 50 more `Durable` records into the
  unlinked inode; none was delivered, nothing remained on disk, and A's
  shutdown seal logged "No such file or directory". Nothing in the tree called
  `flock`, and the WAB's safety argument assumes a single writer.

  `weir-server` now takes an exclusive `flock` on `<wab_dir>/.weir.lock` right
  after the "weir starting" line, before the metrics registry and before
  anything reads the WAB. The file is opened `O_NOFOLLOW`, mode 0600, must be a
  regular file, and is never unlinked or released, so the kernel drops the lock
  at process exit (a `SIGKILL`ed daemon's successor starts normally). A lock
  file with more than one hard link (writing the record would truncate every
  other name for it) or owned by another uid (that user could hold it while
  the daemon is down) is refused before the `flock`, untouched; the owner
  refusal names the uid and the `chown` that fixes it, which is what a
  root-owned file left by a `sudo weir-server` run needs. (On a mount that
  maps owners, such as NFS `root_squash` or CIFS/FUSE `uid=`, the daemon's own
  new file reports another owner and is refused too; that fails closed.) A
  file of ours with a loose mode is set to 0600 once held. A holder record
  (pid, host, start time, boot id, version, socket, metrics address) is
  written only after the lock is taken, so a refused contender never touches
  it. Read back, the record is untrusted: only 4 KiB is parsed, control and
  bidi formatting characters are stripped, and a value over 256 bytes is
  dropped rather than printed. Contention refuses to start with exit status 1 and a message naming the
  holder: `wab_dir <dir> is locked by another weir-server (pid … on host …,
  started …, version …, socket …)`. The regression test is the reproduction: B
  exits 1, A's tree is byte-identical, all 70 records reach the sink; with the
  `flock` call removed, B is still running after 5 s.

- **Deleting `.weir.lock` under a running daemon re-opened the same hole.** A
  second daemon started afterwards locks a fresh file and recovers the first
  one's active segments. The daemon now re-checks its lock once a second
  (`lstat` against the held fd's `(dev, ino)`, and a re-`flock` of the held fd,
  which reports `EWOULDBLOCK` after an NFS lease loss). A deleted file is
  re-created with `O_EXCL` (a file planted there is never adopted), and a
  replaced file nobody holds is re-locked, each with an ERROR and
  `weir_wab_dir_lock_integrity_failures_total` +1. The replacement's record is
  read before anything is written: a record naming another daemon proves one
  held the directory (and may have recovered this daemon's segments before
  exiting), so it is treated like contention and left in place as evidence.
  The `flock` and that read come before the hard-link and owner checks, which
  gate only writing this daemon's record: a second daemon running as another
  uid owns its file, and that is proof of a lost lock, not an error to retry
  while acks continue. A
  path whose `lstat` id differs from the held fd's but which opens to the
  same file (overlayfs before Linux 4.19) is recognised as the held lock, not
  reported as a rival holding this daemon's own pid. If the re-lock meets
  contention, another instance provably owns the directory: the daemon NACKs
  every new push with the existing `InternalError` (one `Relaxed` atomic load
  per push; no wire change), sets `weir_wab_dir_lock_held` to 0, logs
  `CRITICAL: wab_dir ownership lost: another weir-server (…) holds or held the
  lock on this wab_dir …`, and exits **3** at once, without sealing, because the
  segments are the other daemon's now. The check runs on its own thread from
  right after the lock is taken, so it also covers recovery and a long startup
  replay, when the socket and metrics port are not bound yet and a duplicate
  with an identical config would pass preflight; proven loss there exits 3
  before anything is served. Detection does not close the window between the
  unlink and the next tick (at most about a second); only never deleting
  `.weir.lock` does.

- **A daemon that had to refuse to start re-delivered on every restart.** A
  taken metrics port, a live socket, bad TLS material or a taken `tcp_bind`
  was found only after recovery, the drain and the replay had started, so
  `main` returned with the drain mid-commit. Under `Restart=on-failure` or
  compose `restart: unless-stopped`, every restart re-delivered the head of the
  oldest unconfirmed segment and died before confirming it: unbounded duplicate
  delivery at the restart cadence. A preflight now runs right after the lock
  and before recovery: the socket path (format, `sun_path` length, a non-socket
  entry, then a connect-only liveness probe that never unlinks), a test-bind of
  the metrics address, and with `tcp_bind` a throwaway TLS load and a test-bind
  of the TCP address. The real binds share the preflight's refusal messages,
  so a late failure is now only a race. The system test starts the refused
  duplicate on a seeded backlog and asserts the sink sees zero connections.

- **A second daemon silently took over a live socket.** Startup unlinked any
  socket at `socket_path`, including one a running daemon was listening on, so
  the first daemon lost every new producer; shutdown went through the same
  function and could unlink a successor's socket. Startup now probes before
  unlinking: a refused connection (stale) is removed with INFO `removed stale
  socket`, a live one refuses with `socket_path '<path>' is in use by a running
  process; refusing to remove it. Stop the other weir-server or choose another
  socket_path.`, and an errno the probe cannot read refuses too. Shutdown
  removes the socket only if the path still names the inode this daemon bound
  (pinned on Linux by an `O_PATH` fd held for the listener's life); otherwise it
  WARNs and leaves the file. On non-Linux targets `ECONNREFUSED` can also mean
  a live listener with a full backlog, so there a refused socket is removed only
  if a datagram connect to it is refused too. Any bound socket answers that
  with `EPROTOTYPE`, whatever its backlog, so a live daemon whose accept loop
  is stalled keeps its socket.

- **`SIGHUP` killed every daemon without TLS.** Only a TLS build with
  `tcp_bind` installed a handler, and only once the runtime was up, so
  `kill -HUP`, a log-rotation script or a terminal hang-up killed the daemon
  outright, skipping the seal and the drain; a TLS daemon also died to a HUP
  during recovery or replay. `SIGHUP` is now ignored from before config load
  and then handled by one reload path: with TLS it reloads the certificates as
  before (fail-safe, still counted in `weir_tls_config_reloads_total`);
  otherwise it is a counted no-op logged as `SIGHUP received: nothing
  reloadable in this build/config (config is read once at startup); nothing
  changed`. Reloads go through a bounded queue of 8; a flood drops and counts
  the excess rather than growing memory. `weir.service` still has no
  `ExecReload`.

- **A corrupt sealed segment header was retried forever.** Bad magic, version
  0 and a short header were all classified transient: retried, stranded,
  re-queued by every rescan for the life of the process, and replayed on every
  restart. They are now quarantined on the first attempt. A header with a
  version above what this build reads, or a v2 header with a flags bit this
  build does not know (where a later weir adds a feature without bumping the
  version), is a segment from a newer weir: it is parked as
  `unsupported_version`, left untouched and replayed on the next start, so a
  rollback does not push newer-format segments into manual recovery.

- **An I/O blip mid-segment quarantined a good segment.** Any read error
  committed the readable prefix and quarantined the rest, so an `EIO`, a stale
  handle or descriptor pressure pushed a good, often fully delivered, segment
  into `weir-ctl quarantine requeue`. Only `InvalidData`/`UnexpectedEof`
  (corruption) still take that path. Any other read error, mid-segment or on
  the footer, is a transient local-read failure that commits nothing partial
  and resumes past the durable prefix. A persistent error escalates once it
  has lasted both 3 strand cycles (`(sink_max_retries + 1) × 3` failures) and
  10 minutes since the segment's first local read failure in the run: a
  media-class error (`EIO` and similar) delivers the prefix once and
  quarantines, a permission-class error (`EACCES`, a directory at the sealed
  path) parks the segment as `local_read_failed`. The 10 minutes keep a device
  blip (a remount, a path flap, a `chown -R` during maintenance) from
  quarantining or parking a good segment, which the cycle count alone did
  about a minute in at the defaults; the segment keeps retrying and delivers
  once the fault clears. Process-class errors (`EMFILE`, `ENOMEM`) never
  escalate, so fd pressure heals as before.

- **A strand re-delivered a segment's committed prefix.** The resume cursor now
  survives a strand within a run: it is pinned to the file's `(dev, ino)` in a
  drain-owned ledger that also outlives a drain panic and respawn, so a
  re-admitted segment resumes past what it already committed. Every path the
  drain receives, from its queue or the rescan, passes one admission filter,
  so a copy of a path still in the channel can no longer bypass a disposition,
  a park or a cool-down. The pin is checked on every attempt, including the
  retry and the unblock that carry the cursor in the drain's state, so a file
  replaced at the same path is processed from its first record. The duplicate
  window for a stranded segment is now a restart, not every strand
  (`docs/sinks/s3.md` says so).

- **A `.confirmed` sidecar that could not be written re-delivered the whole
  segment every health poll, and a torn one got a delivered segment
  quarantined.** The sidecar is now written as `seg_X.wab.confirmed.tmp`
  (0600), fsynced, renamed into place and the shard directory fsynced, so the
  final name only ever holds complete, durable contents. A failed sidecar or
  delete is retried on its own on every health poll (and once on exit) and the
  segment is never re-delivered meanwhile. Stale `*.confirmed.tmp` files are
  deleted by the scan. A sidecar torn by 4.0.x is still quarantined once, as
  before.

- **A failed quarantine move re-delivered the prefix every poll.** With
  `quarantine/` unwritable (`ENOSPC`, `EACCES`, a regular file squatting on the
  name) the segment stayed sealed and unconfirmed, and the rescan sent its
  readable prefix again every `health_poll_interval_secs`. The move is now
  retried on its own and the segment is never delivered again this run.

- **The dead-letter path re-committed records the sink had already accepted.**
  The sink commits a sub-batch before its rejected records reach
  `dead_letter/`; when that write could not happen the cursor stayed before the
  sub-batch, so: with dead-letter headroom anywhere in `[cap - needed, cap)` the
  drain unblocked, re-committed and blocked again every
  `dead_letter_check_interval_secs`; a failed write (`ENOSPC`) re-committed on
  every retry and strand; and an `rm -rf dead_letter/` never unblocked the
  drain (the rescan failed, and only startup created the directory). The
  rejected records are now carried in the ledger (bounded at 64 MiB in total;
  past that, the sub-batch is re-committed once with a WARN) and written
  before the next attempt without asking the sink again, the drain unblocks on
  the predicate that blocked it, and a missing `dead_letter/` is re-created;
  `wab_dir` is fsynced before any record is written into it.

- **A plain-mode duplicate key livelocked the MySQL and Postgres sinks.** With
  `insert_mode = "plain"`, `ER_DUP_ENTRY` (1062) and `unique_violation`
  (23505) were transient, and the multi-row `INSERT` is all-or-nothing, so the
  drain re-sent the identical statement forever. No concurrent writer is
  needed: a commit that timed out after the server applied it makes the retry
  collide with its own rows. With an `id_column`, one lookup moves rows whose
  `RecordId` is already present to committed (the id is the WAB coordinate, so
  they are this record, already delivered) and one `INSERT` writes the rest.
  Without one, the batch is bisected and each row that is still a duplicate on
  its own is dead-lettered with `duplicate key (insert_mode=plain, no
  id_column): <server message>`. If the id lookup itself fails (Postgres
  `42501`: an ingest role without `SELECT`), the error is logged and the
  dead-letter reason says the lookup failed rather than blaming the id.

- **Every strand ended in a wait nobody needed.** The drain served the full
  final backoff, up to 300 s under a server's `Retry-After`, before noticing
  the retry budget was spent, with every other segment queued behind it on the
  one drain thread. It now strands at once and records that delay as the
  segment's `not_before`: other segments deliver during the cool-down, the
  stranded one resumes past its cursor afterwards, and a `Retry-After` is still
  honoured. The three strand log lines gain a `cool_down` field.

- **A segment that panicked the drain stopped delivery for every segment.**
  The supervisor respawned the drain, the rescan re-queued the same segment,
  and after 10 panics delivery stopped until restart. The panic is now
  charged to the segment in flight, and at its second panic the segment is
  parked as `drain_panic` with an ERROR naming the path; the count survives
  respawns.

- **A slow sink or a slow disk read as a wedged drain.** The heartbeat moved
  only at the drain loop's head and in its deliberate waits, so one long
  segment commit, sidecar fsync or directory walk produced a "wedged, restart"
  WARN, and a restart re-delivers from record 0 and fixes neither. The drain
  now publishes what it is busy with: a sink call up to the drain's commit
  timeout (at least 60 s, and at least twice `sink_timeout_secs`) plus 15 s is
  an INFO with no restart advice, local I/O of any duration is a WARN pointing
  at the device, and only a sink call past that bound or a freeze with nothing
  busy is a wedge. An escalating verdict logs at
  once instead of waiting out the 300 s rate limit the previous verdict set.
  The verdict no longer goes silent when the WAB scan fails.

- **A mistyped `--config` path ran the daemon silently on defaults.** A missing
  config file was read as an empty layer with no log line, so with nothing
  else setting a sink the daemon ran the `noop` sink: every record acked and
  discarded. It now WARNs naming the path (prefixed `NOOP SINK:` when the sink
  resolved to `noop`) and logs `config source` at INFO. Not yet an error: the
  Docker image always passes `--config`, so env-only containers would fail to
  start.

- **Two scan defects in the drain.** A shard directory the rescan could not
  list blocked resuming every other shard; it is now skipped with a WARN
  (startup replay still fails fast). And a directory-entry error while sizing
  the WAB was flattened away, undercounting it and lifting the `wab_max_bytes`
  cap by the bytes it missed; the size is now reported unknown instead.

- **Three stale spots in the README, all of them claims about the project's own
  release state.** The badge row carried a placeholder comment saying crates.io
  and docs.rs badges would arrive "with the first crates.io publish" — nine
  crates have been published since; the row now carries both badges. The demo
  section ended with "*(Hosted version coming with the public launch.)*" directly
  below a link to the already-hosted demo. And a paragraph opening "**2.0 is a
  major release and the wire protocol did not break**" sat under a 4.0 status
  block, reading as though 2.0 were current, with `Sync`/`Batched` tier detail
  that belongs in this file. It is replaced by the claim that actually holds for
  every major so far: the wire protocol has not broken since 1.0, `WIRE_VERSION`
  is still `1`, and a 1.x producer still works against a 4.x daemon — verified
  against `durability.rs`, whose `try_from` still accepts the retired `0x02`
  precisely so that stays true.

- **The benchmark vintage went stale the moment 4.0.1 landed, and the guard
  caught it.** The `load` job regenerates `docs/benchmarks/latest.md` on every
  push to `main` and commits it with `[skip ci]`, so the first PR after a release
  always trips `docs_drift`'s vintage checks. `docs/benchmarks.md` now carries the
  v4.0.1 figures rather than v4.0.0's — **and the prose that reasons from them**,
  which is the part the guard exists to force: the single-thread-vs-48-thread gap
  is still ~12x (3,670 → 43,000 rec/s), and 1 ÷ 3,670 = 273 µs still lands between
  that run's `Durable` p50 of 259 µs and its mean of 283 µs. One claim had to be
  rewritten rather than renumbered: the index said CI distorts the tail by 62x
  (p99 22.4 ms over a p50 of 359 µs), but this run's p99/p50 is **2.2x** —
  *tighter* than the bare-metal capture's 3.4x. The distortion moved outward, to a
  7.6 ms p99.9, so the paragraph now says which percentile the noise lands on
  varies between runs and is not a property of weir.

- **The root markdown files had been missed by the 4.0.1 documentation sweep.**
  That sweep partitioned `docs/`, the crate READMEs, the demo pages and the
  security docs across six auditors, and the repo-root files fell between the
  slices — so the single most-read file in the project went unchecked.
  `README.md`'s status line still read "3.0 (stable), heading to 4.0.0", two
  releases behind; its crate table listed eight of the ten crates, omitting
  `weir-attest` and `weir-rs` (both published); and its `weir-ctl` row named
  neither `quarantine` nor `attest`. `CONTRIBUTING.md` gave `PushTracked` as
  *the* worked example of additive wire-v1 growth without mentioning
  `PushBatch`/`AckBatch` and its vectors file, and its heavier-suite list
  predated `load_batch.rs` and `research.rs`. Two version headings
  (`[2.0.1]`, `[0.4.0]`) had no compare link at the foot of this file.

- **With `shard_count = 1`, a dead flusher left a zombie daemon**: the drain
  exited as if shutting down, so nothing was ingested or delivered while the
  process still ran. The drain's lifetime is now explicit; it keeps
  delivering the on-disk backlog until told to stop.

- **A large backlog behind a slow sink kept the producer socket and
  `/metrics` down during startup**, so `WeirInstanceDown` fired through every
  recovery.

- **`weir-readiness.sh` stayed NOT READY until a restart** after one
  recovered flusher panic or one fsync failure, because it gated on lifetime
  counters.

- **The Docker `HEALTHCHECK` passed for anything listening on 9185.**

- **ACK_TIMEOUT nacks of durable records were read as a storage problem.**
  They are usually the drain channel backing up into the flushers; the
  `drain_backpressure` condition and `WeirDrainBackpressure` now say so.

- **`/metrics` died at the start of shutdown instead of the end**, so the
  last scrapes of a stopping daemon failed. The runtime now outlives the
  worker and flusher joins.

### Added

- **`wab_dir_lock = "required" | "best-effort"`** (env `WEIR_WAB_DIR_LOCK`,
  CLI `--wab-dir-lock`; default `"required"`). It only decides what happens on
  a filesystem that cannot lock (`ENOLCK`, `EOPNOTSUPP`, `ENOTSUP`, `ENOSYS`,
  `EINVAL`): `required` refuses to start, `best-effort` WARNs and runs without
  the guard (and keeps orphaned sealed files, since nothing proves the daemon
  is alone). A lock held by another process always refuses; no setting
  overrides it. NFS may grant weaker locks and is not a supported guard.

- **Exit status 3**: the daemon lost its `wab_dir` to another instance. Exit
  status 1 is still every startup refusal.

- **On-disk files.** `<wab_dir>/.weir.lock` (0600, regular file, holds the
  holder record, never unlinked; do not delete it) and the transient
  `seg_X.wab.confirmed.tmp` that exists only during a sidecar write. Every WAB
  walker in the daemon and in `weir-ctl` ignores both; `weir-ctl` never locks.

- **Metrics.** Every `weir_drain_*` series below is pre-initialised to 0, so it
  exists before its first event:
  - `weir_wab_dir_lock_held` (gauge): 1 while the lock is held; 0 under
    `best-effort` without a lock, or just before exit 3. Alert on 0.
  - `weir_wab_dir_lock_integrity_failures_total`: lock-file checks that found
    it deleted, replaced or unreadable.
  - `weir_config_reloads_total{trigger,outcome}`: `trigger` is `sighup`
    or `admin` (`weir-ctl reload`); `outcome` is `ok`, `failed`, `noop` or `dropped`.
  - `weir_drain_local_io_strands_total{cause}`: strands caused by local I/O,
    `cause="read"` (reading the sealed segment) or `cause="write"` (the
    dead-letter write).
  - `weir_drain_segments_parked{reason}` (gauge): `local_read_failed`,
    `unsupported_version`, `drain_panic`. Parked segments stay on disk and
    replay on the next start.
  - `weir_drain_segments_disposition_pending{kind}` (gauge): `confirm` or
    `quarantine` steps still owed and retried each health poll; these segments
    are never re-delivered.
  - `weir_drain_confirm_failures_total{stage}`: `sidecar` or `delete`.
  - `weir_drain_quarantine_failures_total`: segments whose quarantine move
    failed, counted once each.
  - `weir_drain_dead_letter_write_failures_total`.
  - `weir_drain_busy_seconds{kind}` (gauge): how long the drain thread has
    been in its current operation; `kind` is `sink_commit`, `sink_probe`,
    `segment_read`, `local_fsync`, `dead_letter_write`, `quarantine_move` or
    `dir_scan`, and only the current kind is non-zero.

- **Two alert rules for what `WeirSegmentStranded` can no longer see**, each
  with a `promtool` test in both directions and a runbook in
  `docs/monitoring.md`: `WeirDrainLocalIoStrands` (warning) on
  `increase(weir_drain_local_io_strands_total[15m]) > 0`, local WAB or
  dead-letter device trouble; and `WeirSegmentParked` (critical) on
  `weir_drain_segments_parked > 0` for 5m, acked data that is not delivered
  until a restart.

- **A config-load WARN for `insert_mode = "plain"` without an `id_column`**
  (MySQL and Postgres), naming the cost (every duplicate-key row is
  dead-lettered; an all-duplicate batch can exceed `sink_timeout_secs`) and
  both fixes. Plain mode with an `id_column` needs `SELECT` on the table.

- **A CI check that systemd's `@system-service` syscall set still contains
  `flock`.** The shipped `weir.service` sets
  `SystemCallFilter=@system-service` with `SystemCallErrorNumber=EPERM`; were
  `flock` ever filtered, the lock would fail with `EPERM` and every daemon
  under the unit would refuse to start.

- **A status model the whole daemon shares (`weir-status`).** A new published crate holds the
  `weir.status/v1` types, the 30-code Conditions catalogue and one pure evaluator. The daemon
  publishes its live state to a wait-free status board, and a 5 s task evaluates it into new
  gauges: `weir_ready`, `weir_live`, `weir_condition_active{code,severity}` (one series per code),
  `weir_startup_phase{phase}`, `weir_wab_shard_up{shard}`, `weir_worker_up{worker}`,
  `weir_wab_undelivered_{segments,records}`, `weir_wab_oldest_undelivered_age_seconds`,
  `weir_build_info` and the `weir_config_*` effective-config gauges, among 34 new families (see
  docs/monitoring.md "Status, lifecycle and conditions"). Missing evidence makes a condition
  *unevaluated*, never healthy.
- `weir_records_nack_internal_total{cause}` splits the transient `InternalError` nacks into
  `queue_full`, `write_failed`, `sender_dropped`, `ack_timeout`, `wab_cap`, `coordinate` and
  `ownership_lost`. The wire bytes are unchanged.
- `/livez`, `/readyz`, `/startupz` and `/status` on the metrics listener (exact paths, GET/HEAD;
  every other path still returns metrics byte for byte); the `livez_checks` key
  (`--livez-checks`, `WEIR_LIVEZ_CHECKS`); `weir_http_requests_dropped_total{reason}`.
  They answer within milliseconds of start, through recovery and through
  shutdown.
- **Conditions everywhere.** The `weir-status` evaluator's condition codes
  (30 the daemon evaluates, from `starting` to `admin_unavailable`, each with
  a severity, what it affects and whether it gates readiness) are what
  `/status`, `/readyz`, `/livez`, `weir_condition_active{code,severity}`,
  `weir-readiness.sh` and `weir-ctl status` all read, so they agree.
  Runbooks for every code are in `docs/monitoring.md#conditions`.
- **An admin socket**, `<parent(wab_dir)>/<basename(wab_dir)>.admin.sock`
  (`/var/lib/weir/wab.admin.sock` in the image and the systemd unit), mode
  0600, daemon uid or root only. Verbs: `status`, `reload` (TLS, the same
  path as SIGHUP), `drain.pause`, `drain.resume`, `drain.retry_stranded`.
  A pause stops delivery before the next commit batch, keeps ingest
  buffering, and is in memory only: a restart resumes.
- **`weir-ctl status`** (admin socket, then `/status`, then metrics and disk;
  exit 0 ready, 1 not ready, 2 unreachable, 3 ready with a critical
  condition), **`weir-ctl reload`**, and **`weir-ctl drain pause`**,
  `resume` and `retry-stranded`.
- **Config keys** `admin_socket_enabled` (default true, env
  `WEIR_ADMIN_SOCKET_ENABLED`) and `admin_socket_path` (`--admin-socket-path`,
  `WEIR_ADMIN_SOCKET_PATH`), beside `drain_shutdown_budget_secs` (default 10,
  under **Changed**) and `livez_checks` (default none, above).
- **Metrics** for the admin socket and shutdown: `weir_admin_requests_total`,
  `weir_admin_socket_up`, `weir_config_drain_shutdown_budget_seconds`,
  `weir_drain_shutdown_deadline_seconds`, and the drain channel's
  `weir_drain_channel_depth` and `weir_drain_channel_capacity`. All new
  families; see the metric reference in `docs/monitoring.md`.
- **Alert rules**, each with `promtool` tests in both directions and a
  runbook: `WeirNotReady`, `WeirConditionCritical`, `WeirDrainPausedLong`,
  `WeirOldestUndeliveredAge`, `WeirDrainBackpressure`,
  `WeirAdminUnavailable`.

### Changed

Behaviour an operator can notice on upgrade:

- **`weir-server` refuses to start**, before recovery reads a byte of the WAB,
  when another instance holds the `wab_dir`, when the filesystem cannot lock
  (under the default `wab_dir_lock = "required"`), when a live socket is at
  `socket_path`, when the metrics port or `tcp_bind` is taken, or when the TLS
  material is invalid. Under compose, a second replica on the same `wab_data`
  volume refuses with `locked by`, and `restart: unless-stopped` crash-loops
  it: safe, but noisy. With the shipped compose file, Docker's fixed host port
  mapping (`127.0.0.1:9185:9185`) stops `--scale weir=2` before weir runs.
- **It exits 3** when, while running, it finds another instance holding its
  `wab_dir` lock (a startup refusal exits 1).
- **`SIGHUP` no longer exits** any daemon; without TLS it is a counted no-op.
- **Corrupt sealed segment headers are quarantined on the first attempt**;
  newer-format segments are parked as `unsupported_version` instead.
- **Transient read errors no longer quarantine.** Media errors that persist
  for 3 strand cycles and at least 10 minutes quarantine; permission errors
  that persist as long park. An error at segment open, which 4.0.x retried
  for the life of the process, is now one of them.
- **The drain's resume cursor survives strands** within a run.
- **Orphaned sealed files are deleted**: a `.wab.sealed` beside a valid,
  fsynced `.confirmed` is removed at startup and by the rescan, and the
  sidecar stays. Only while the lock is held.
- **Plain-mode duplicate keys**: with an `id_column`, a duplicate whose id is
  already present counts as committed (other duplicates are dead-lettered);
  without one, every duplicate row is dead-lettered.
- **Strand timing**: no final backoff is served before a strand; the delay
  becomes the segment's per-segment `not_before`, during which other segments
  deliver.
- **`weir_drain_segments_stranded_total` no longer counts local-I/O strands.**
  Those move to `weir_drain_local_io_strands_total` and no longer mark the sink
  down. The counter now means what its help text always said: the sink is
  failing.
- **Delivery order.** Per-connection order is the order records enter the WAB;
  strands, cool-downs, parking, requeue and the HTTP sink's concurrent POSTs
  can reorder delivery. The README and `weir-client` docs now say so.
- **The `wab_max_bytes` cap clears without traffic.** The 5 s size scan now re-evaluates the cap,
  so a daemon that drained below 90% of the cap resumes accepting before the next push arrives.
  A failed scan leaves the flag as it was (fail-closed).
- **A restart over the cap rejects from the first push.** A synchronous size scan runs after
  recovery, before the socket binds. If that scan fails with a cap set, pushes nack until a
  scan succeeds.
- `weir_dead_letter_bytes_on_disk` and `weir_quarantine_bytes_on_disk` are also refreshed by the
  5 s task.
- Logging: the "weir starting" line carries `version`, `wire_version` and the effective config
  (no secrets: sink URLs are reduced to scheme://host:port). Colour is emitted only when stdout
  is a terminal. An invalid `log_level` is logged as a WARN instead of silently becoming `info`.
  Commit-path log lines name their segment. A dead-letter-blocked episode WARNs when it starts.
- Build: `arc-swap` is always compiled (it was optional behind `tls`).
- **Shutdown is bounded.** After SIGTERM the daemon goes lame duck, waits at
  most `shutdown_timeout_secs` for open connections, seals and hands off every
  active segment, then gives the drain `drain_shutdown_budget_secs` (new key,
  default 10, range 0-3600). Whatever is still undelivered stays sealed and
  unconfirmed on disk and is delivered by the next start; the exit status is
  0. The segment abandoned at the deadline re-delivers its committed prefix on
  replay (at-least-once, the same window as a crash). A flusher blocked on a
  full drain channel gives up its hand-off after 1 s, and that segment
  replays too. At most one segment per shutdown is abandoned mid-delivery;
  records it dead-lettered are dead-lettered again on replay.
- **Lame duck at the first signal.** The producer socket is unlinked
  (inode-checked) and the TCP listener closed at once, so new connects fail
  fast instead of queueing for `shutdown_timeout_secs`, and `/readyz` answers
  503 at once. Idle connections still get EOF; a frame already read is still
  acked.
- **A second SIGTERM/SIGINT forces the exit.** Open connections are aborted and
  the drain deadline becomes "now"; the worker and flusher joins still run, so
  no acked record is lost. A third signal only logs. It used to be swallowed.
- **Startup no longer waits on the sink.** `/metrics` answers before WAB
  recovery and reports `weir_startup_phase`; the replay backlog is handed to
  the drain in memory, so a slow or unreachable sink no longer delays the
  producer socket, and the backlog interleaves with new traffic. A daemon
  restarted over `wab_max_bytes` is not ready from its first probe.
- **SIGHUP is served from before WAB recovery**, because the runtime and its
  handler now start right after the lock and preflight. It used to be ignored
  through recovery and the startup replay.
- **The shipped grace periods are 45 s** (`shutdown_timeout_secs +
  drain_shutdown_budget_secs + 5`): systemd `TimeoutStopSec` 35 → 45, compose
  `stop_grace_period: 45s`. Raise them with either key.
- A metrics client must send its complete request head within 1 s or is
  closed; `metrics_max_connections` now counts concurrent scrapes after the
  head, and probes use their own pool of 4. A peer that connects and closes
  or errors without sending a byte is now closed without a response (it used
  to get the metrics body).
- **New connections go only to live shards.** A connection is still pinned
  to one shard for its life; a shard that is down is skipped at accept.
- **`weir-readiness.sh`** decides on `/readyz` (or `weir-ctl status` when
  installed). It no longer gates on sink health, drain state or lifetime
  counters, which are now `WARN` lines. Exit 1 means exactly "`/readyz`
  answers 503"; exit 3 needs `--fail-on-critical`. `--socket` is ignored.
- **The image's `HEALTHCHECK`** sends `GET /livez` instead of opening a TCP
  connection, with a 10 s start period. The systemd unit still has no
  `ExecReload=`, on purpose.
- **`WeirSegmentQuarantined`** now fires on `weir_quarantine_bytes_on_disk >
  0`, so it keeps firing across a restart until the quarantine is dealt with.
  `WeirAckTimeout` and `WeirQueueSaturation` now point at the drain hand-off
  before storage.
- Logging: the flusher's "drain channel closed" WARN is INFO while shutting
  down.

### Security

- **Dependency advisories cleared** (lockfile only; no weir source changed,
  and 4.0.1 carries the affected versions). `rustls` 0.23.45 -> 0.23.46 for
  [RUSTSEC-2026-0346](https://rustsec.org/advisories/RUSTSEC-2026-0346),
  [-0347](https://rustsec.org/advisories/RUSTSEC-2026-0347),
  [-0348](https://rustsec.org/advisories/RUSTSEC-2026-0348) and
  [-0349](https://rustsec.org/advisories/RUSTSEC-2026-0349): `Debug` impls on
  client session values exposed TLS secrets, buffered application data went
  to the outer server after an ECH rejection, Brotli certificate
  decompression could allocate up to 1 GiB before authentication, and an
  unauthenticated ServerHello could downgrade later connections to classical
  key exchange. `tokio` 1.52.3 -> 1.54.1 for
  [RUSTSEC-2026-0386](https://rustsec.org/advisories/RUSTSEC-2026-0386)
  (unsound: `AsyncFd::new` and related constructors violated I/O safety; 1.52
  has no fixed release). `rustls-webpki` 0.103.15 -> 0.103.16 for
  [RUSTSEC-2026-0382](https://rustsec.org/advisories/RUSTSEC-2026-0382) and
  `webpki-roots` 1.0.7 -> 1.0.11 for
  [RUSTSEC-2026-0381](https://rustsec.org/advisories/RUSTSEC-2026-0381)
  (certificate paths through the distrusted emSign intermediates).
  `ctutils` 0.4.2 -> 0.4.5 for
  [RUSTSEC-2026-0385](https://rustsec.org/advisories/RUSTSEC-2026-0385)
  (const mask helpers and `u128` comparisons were not constant-time). Every
  new version builds on the 1.88 MSRV.

### Dependencies

- **`zstd` 0.13 -> 0.14** in `weir-wab`, `weir-server` and `weir-sink-s3`
  (0.13.3 -> 0.14.3, with `zstd-safe` 7.2.4 -> 8.2.0 and `zstd-sys` 2.0.16 ->
  2.1.2). Both bundle libzstd 1.5.7. On a fixed corpus, the calls weir makes
  (`bulk::compress` at levels 1, 3 and 19, and `encode_all`) write
  byte-identical frames under both versions, and each version decodes the
  other's. So WAB segments and S3 objects read back unchanged across an
  upgrade or a downgrade. 0.14's breaking changes (the
  `with_prepared_dictionary()` borrow, and `Decoder::finish()` reading to the
  end of the frame) are in APIs weir does not call, and no zstd type appears
  in a weir public API. The three zstd crates are now BSD-3-Clause, where they
  were MIT (`zstd`) and MIT or Apache-2.0; `deny.toml` already allows it. They
  build on the 1.88 MSRV (zstd 0.14 needs Rust 1.64).

### Upgrading from 4.0.x

Each refusal below exits with status 1 **before recovery reads the WAB**, so
nothing is replayed or delivered and nothing is lost; under systemd's
`Restart=on-failure` or compose's `restart: unless-stopped` the unit simply
loops on the same message until the cause is fixed. Check for these before
rolling the upgrade out. A `SIGKILL`ed predecessor is not one of them: the
kernel drops its `flock` at exit, and its stale socket is removed as before.

New refusals, where 4.0.x started:

- **A `wab_dir` on a filesystem that cannot `flock`** (NFSv3 without
  `lockd`/`statd`, some FUSE or CIFS mounts: `ENOLCK`, `EOPNOTSUPP`, `ENOTSUP`,
  `ENOSYS`, `EINVAL`). Message: `wab_dir <dir> is on a filesystem that cannot
  take an exclusive lock on <dir>/.weir.lock (<error>). … Move the WAB to a
  local filesystem that supports flock, or set wab_dir_lock = "best-effort" to
  run without this guard.` Moving `wab_dir` to local storage is the fix. To keep
  the old behaviour instead, set `wab_dir_lock = "best-effort"` (env
  `WEIR_WAB_DIR_LOCK=best-effort`, CLI `--wab-dir-lock best-effort`): the
  daemon WARNs on every start, `weir_wab_dir_lock_held` stays 0 and
  `WeirWabDirUnlocked` fires, and nothing stops a second daemon on the same
  directory, exactly as in 4.0.x.

- **A `.weir.lock` owned by another uid.** 4.0.x had no lock file, so this
  appears after the upgrade, the first time weir-server runs against the
  directory as someone else: a one-off `sudo weir-server` to debug leaves
  `<wab_dir>/.weir.lock` owned by root (mode 0600, never unlinked by design),
  and every later start as the service user is refused. A container image
  whose weir user changed uid does the same. Message: ``cannot lock wab_dir
  <dir>: <dir>/.weir.lock is owned by uid <owner>, not by this daemon's uid
  <euid>. … If no weir-server is running on this wab_dir, either run
  weir-server as uid <owner>, or give the file to this daemon's user as root:
  `chown <euid> <dir>/.weir.lock`.`` Run the `chown` it names, as root, once
  no weir-server is running there. On a mount that maps owners (NFS
  `root_squash`, CIFS or FUSE `uid=`) even the daemon's own new file reports
  another owner, and `chown` cannot help: move `wab_dir` to local storage.

- **A stale socket at `socket_path` this daemon's uid cannot connect to**, for
  example one left by a run as root, or by an image whose weir uid changed, on
  a persistent socket volume (the shipped compose file keeps `/run/weir` in the
  `weir_socket` volume). 4.0.x unlinked it; the liveness probe now gets
  `EACCES`, cannot tell stale from live, and refuses: `cannot tell whether
  socket_path '<path>' is in use: the liveness probe's connect failed with
  Permission denied (os error 13) (errno 13); refusing to remove it. If no
  weir-server is using it, remove the file manually and start again.` Confirm
  nothing is serving it, then `rm` the socket.

- **Two daemons on one `wab_dir` during a rolling update.** A Kubernetes
  Deployment's default `RollingUpdate` (`maxSurge: 25%`) starts the new pod
  while the old one still holds the volume; a compose or swarm service with
  `update_config.order: start-first` does the same. In 4.0.x that overlap was
  the false-ack bug under **Fixed**; now the new daemon is refused with
  `wab_dir <dir> is locked by another weir-server (pid … on host …, started …,
  version …, socket …). Two daemons on one wab_dir corrupt each other's
  segments and can lose acked records. Stop the other instance or point this
  one at a different wab_dir.` It crash-loops until the old daemon exits, and
  with `maxUnavailable: 0` the rollout stalls. Use `strategy: {type:
  Recreate}`, or `RollingUpdate` with `maxSurge: 0` (and `maxUnavailable: 1`);
  for swarm, `order: stop-first`. Plain `docker compose up` already stops the
  old container before starting the new one.

- **A live socket at `socket_path`.** 4.0.x unlinked it and took the path over,
  silently cutting the running daemon off from new producers. Now: `socket_path
  '<path>' is in use by a running process; refusing to remove it. Stop the
  other weir-server or choose another socket_path.` Give each daemon on a host
  its own `socket_path`.

Refusals 4.0.x also made, but only after recovery and the drain had started
(so each restart re-delivered the head of the oldest unconfirmed segment), and
which now come before recovery:

- **A taken metrics port**: `failed to bind metrics endpoint to <bind>:<port>
  (<error>) — another process (often another weir-server instance) is using
  that port. Change it with --metrics-port / WEIR_METRICS_PORT (or
  --metrics-bind / WEIR_METRICS_BIND).` A taken `tcp_bind` reads the same way
  (`failed to bind the TCP+mTLS listener to tcp_bind <addr> (<error>) …`).
- **Invalid TLS material** with `tcp_bind` set: `failed to load TLS config:
  <error>`, naming the file that did not load. A `SIGHUP` reload of bad
  material is still fail-safe and keeps the old certificates.
- **A `socket_path` longer than the platform's `sun_path`**, or a non-socket
  entry (a file, directory or symlink) at `socket_path`: refused as before,
  with the same fix, but before recovery.

One change needs action although it refuses nothing:

- **SIGTERM no longer delivers the whole backlog.** It delivers for at most
  `drain_shutdown_budget_secs` (10 s) once ingest is sealed; the rest is
  delivered by the next start. Before decommissioning a host, stop the
  producers and wait for `weir_wab_undelivered_segments` to reach 0, or raise
  `drain_shutdown_budget_secs` for that stop. Raise your orchestrator's grace
  period to at least 45 s.

## [4.0.1] - 2026-09-28

### Added

- **`RELEASING.md`** — the release process was undocumented and lived only in one
  maintainer's notes: the publish order, the fact that all seven `Cargo.toml`
  version occurrences bump together (3.0.0 bumped one and needed a follow-up),
  that `demo/version.js` is generated, that **all three** lockfiles need
  refreshing because the harness steps now run `--locked`, and that publishing
  must precede tagging. Includes a snippet that derives the publish order from
  the dependency graph, so it cannot go stale silently.

- **Three benchmark documents from the overnight limit-finding runs**, each an
  operator-run capture on named hardware and listed in `environments.md`:

  - **`docs/benchmarks/sustained-load.md`** — what `Durable` does over hours
    rather than seconds. One producer measures **877 rec/s** in a short run and
    **352 rec/s** averaged over four and a half hours, because fsync latency
    oscillates between 1,210 µs and 5,557 µs on a **272 s** cycle, spending 76%
    of the time slow. It is steady state, not decay: no downward trend across
    4.5 h. Three controls place it in the storage and not in weir — it vanishes
    on tmpfs, vanishes at the `Buffered` tier, and does not reproduce at all on
    APFS/NVMe (1.17x spread over 44 minutes against beast's 5.14x).

  - **`docs/benchmarks/compression.md`** — what `wab_compression` costs and
    buys, which **inverts with record size**. At ~150-byte records zstd level 1
    costs 28% of throughput for 15% space. At ~4 KiB on a SATA SSD it is a **net
    throughput win of 29%**, because compressing 4,011 bytes to ~137 leaves far
    less for the flush to push; even level 9 beats no compression there. On
    NVMe the same setting merely breaks even — the slower the storage, the more
    compression wins.

  - **`docs/benchmarks/buffering-and-recovery.md`** — how much burst weir
    absorbs before backpressure reaches `push`, and what a restart costs.
    Answers the sizing rule A6 §8 required and shipped without.

- **The WAB's overload ceiling is characterised.** Ingest outrunning the drain
  does not grow the buffer without limit: it settles at ~259 segments, after
  which the producer advances at exactly the drain rate. The constant is
  `main.rs`'s `crossbeam_channel::bounded::<PathBuf>(256)`. Three candidate
  explanations were tested and two refuted — the bounded work queue (payload
  sweep moves record count 57x at constant bytes) and a byte limit (segment
  sweep moves bytes 8x at constant segment count) — and `shard_count` does not
  enter it at all. **This does not make the default safe:**
  `wab_segment_max_bytes` defaults to 256 MiB, so ~259 segments is ~66 GB and
  the disk fills first.

- **Restart cost against a held backlog**, which had no published number:
  linear at ~0.19 ms per MiB on beast (536 MB back in 100 ms) and ~0.64 ms per
  MiB on an M3 Max.

- **The chaos harness can now fault-inject A6's batched ack path**, via a new
  `[load].wire_batch_size` schedule key. Every power-loss episode weir has ever
  survived was driven by a load generator that called single-record `push` only,
  so the entire 687.7M-record Phase 2 corpus said nothing about `PushBatch` —
  whose reply is a bitmap, and whose set bit carries the same crown invariant as
  a single-record `Ack`. The oracle reasons per record: one batched call yields
  `wire_batch_size` verdicts and the ledger gets one row each. A set bit records
  `Acked` and is held to I1; a clear bit records `Unknown`, because it means
  exactly what `Nack(InternalError)` means ("retry; it may nonetheless have been
  written") and recording it as `Nacked` would make I2 fire on a legitimate
  replay. Absent or `1`, the key keeps the single-`push` call site byte for byte,
  so every existing schedule stays comparable with the Phase 2 corpus. Two
  schedules ship with it: `chaos/schedules/smoke-batch.toml` (`kill -9`,
  plumbing) and `chaos/schedules/powerloss-batch.toml` (durability).

### Fixed

- **The living docs had drifted from 4.0.0, in one case normatively.**
  `wire_protocol.md`'s Nack table stopped at `0x09` and declared `0x0A`–`0xFF`
  reserved, but `BadBatchFraming = 0x0B` is assigned and is what a client gets
  for most malformed `PushBatch` frames — so a third-party client built from the
  spec would treat a real reason byte as unknown. The table, the
  `BatchError`→`NackReason` mapping and the reason `0x0A` must stay unassigned
  (the frozen vector `nack_reserved_reason` *is* `0x0A`) are all documented now;
  `conformance.md` names the remaining gap, that `0x0B` has no vector in any
  file. Six crate READMEs were stale on crates.io, where they are the public
  face: `weir-core` claimed "Frozen at 1.0 under SemVer" on a 4.0.0 crate,
  `weir-rs` pinned `"2.0"` and shipped an example that did not compile,
  `weir-client` was missing `push_tracked`/`push_batch`, `weir-server` omitted
  the `s3` sink, `weir-wab` applied the 1.0 freeze to format v2, and `weir-ctl`
  never gained `attest`. `SECURITY.md` still supported "the latest `1.x`";
  `architecture.md` had no mention of the TCP+mTLS transport and described the
  pre-partitioning work queue; `examples.html` taught the removed pre-2.0 `Sink`
  trait; `c.html` claimed 112 conformance checks against a measured 114;
  `test-audit.md` counted 44 tests against 70. Drifted line-number citations
  were replaced with symbol references — `socket-bind.md`'s had moved ~250 lines,
  which made a true claim read as false.

- **`Buffered`'s exposure ceiling was published in seconds, and the seconds are
  not the invariant.** Phase 2 measured a ceiling of 126,782 records and rendered
  it as "1.76 s of acknowledged writes" by dividing by that run's ~72,000 rec/s,
  then described the bound as "one writeback interval" — a reading the same run
  could not test. A batched `Buffered` power-loss run (747 episodes, canary `bit`
  in 747/747, clean stop at `slack=0`) raised throughput 1.45x and measured a
  record ceiling of **123,664** — unmoved, −2.5% — in **1.18 s**, against the
  184,200 a time-bound ceiling predicts. So the ceiling is a quantity of data and
  the duration is throughput-specific: a sizing rule of the form "budget for
  1.76 s of acked writes" is wrong for any producer faster than that run.
  `README.md`, `chaos/README.md` and the Phase 2 write-up now quote records and
  say what the seconds depend on. The uniform distribution holds in both runs.
  **Still open:** both runs used 256-byte records, so records and bytes are
  proportional and indistinguishable; 123,664 × 256 B ≈ 31.7 MB has the shape of
  a dirty-page limit, and the zstd comparison agrees, but a record-size sweep is
  what would settle it.

- **`chaos/README.md` said "any survivor is an anomaly", which `run.py` has never
  done.** Quarantined segments under power loss are the documented correct
  outcome — `drop_writes` tears the active segment and recovery parks the torn
  tail rather than truncating it — and are exempted from the alarm while still
  being recorded. A 747-episode `Buffered` run ended with 2,902 of them, ~3.9 per
  episode: one per shard per cut. Non-empty active segments and dead-letter files
  are never exempt, and the README now says all of that.

- **A full WAB device manufactured a false durability violation against weir.**
  The chaos disk floor measured `run_dir` — the filesystem holding the two
  ledgers — and never the mounted test device holding the WAB, which is orders of
  magnitude smaller. Found on run `1813189325188119`: 1,189 batched `Durable`
  power-loss episodes passed, then the 2 GiB device filled while the host still
  had 153 GiB free, so the guard never fired. What followed was, in order —
  weir hit `ENOSPC` copying a mid-file-corrupt segment into quarantine and
  **refused to truncate it**, because the corrupt tail may hold acked-durable
  records ("segment left UNTOUCHED for retry"), which is correct fail-closed
  behaviour; recovery therefore never completed, the drain never settled, and the
  episode hit its quiescence timeout; and the oracle ran I1 anyway and reported
  the 25,577 records weir had deliberately **preserved** as records it had lost.
  A new `device_stop_reason` floor watches the WAB mount (128 MiB default,
  `min_free_device_bytes` per schedule) and stops between episodes, keeping the
  final pass, the report and the WAB post-mortem. Seven tests, including one that
  scrapes `main()` to prove the guard is wired *and* measures the mount rather
  than `run_dir` — both failure modes mutation-verified.

- **MinIO withdrew its public images and the `sink integration` job went red on
  every PR.** Every tag on `quay.io/minio/{minio,mc}` now answers `401
  UNAUTHORIZED` to an anonymous pull — including the release the test rig pinned —
  and `docker.io/minio/minio` answers `object not found`. The job failed in 12 s,
  before running one test. The rig now uses Bitnami's archive of the same MinIO
  server, which matters more than it looks: these five tests are what hold weir's
  **hand-rolled SigV4** to account, so an S3 mock that does not verify signatures
  would leave the job green while testing nothing. Verified rather than assumed —
  the replacement answers a deliberately bad signature with
  `SignatureDoesNotMatch`, and all five `s3_sink` tests pass against it unchanged.

- **The MinIO init container raced the server's startup.** Bitnami's entrypoint
  starts MinIO, configures `mc` against it, then stops it and starts it again,
  where the upstream image started once. `depends_on: service_healthy` is
  therefore satisfiable by the first, throwaway instance, and the init container
  was released into the ~1 s window where nothing was listening: the
  anonymous-download policy went unset and four of the five `s3_sink` tests failed
  in their LIST helper with a bare 403 that named no cause. The alias step now
  retries, which removes the race whatever the server does, where a longer
  `start_period` would only have made it rarer.

- **`recovery_time_vs_backlog_size` measured nothing on beast.** It scraped
  `weir_wab_bytes_on_disk` the instant the fill loop returned, but `Buffered`
  acks on the memory write, so the flusher had not necessarily put anything on
  disk yet — the gauge read 0 and the test's own guard aborted it. It now polls
  for a non-empty WAB and prints the WAB and drain metrics if it times out. The
  guard was added in the first place because an earlier version silently timed
  an empty daemon's startup; it fired correctly here.

- **`docs/benchmarks.md` still described `drain-throughput.md` as mixed-basis**
  with two superseded Linux rows. Those were re-measured on 2026-09-18 and the
  file has been on a single basis since.

- **Both harness lockfiles sat at `3.0.0` for the whole of 4.0.0, and CI could
  not see it.** `fuzz/` and `chaos/` are separate Cargo workspaces with their own
  `Cargo.lock`, and those locks pin the weir path deps by version, so a workspace
  version bump leaves them stale. The `harnesses` job compiled without
  `--locked`, so cargo silently rewrote the lock in CI and passed. Both locks are
  refreshed to `4.0.0` and both steps now pass `--locked`, so a stale harness
  lock fails the gate instead. Verified by mutation: reverting either lock to
  `3.0.0` fails its own step.

- **The chaos orchestrator's 301-test unit suite had never run in CI.** The
  `harnesses` job compiled the two Rust binaries and stopped there — but the
  orchestrator *is* the oracle: I1, I2, I3, quiescence, the canary verdict and
  the report's pass/fail rules are all Python. Every guard in them was only as
  good as whoever last remembered to run the suite by hand. It is stdlib-only,
  needs no root and no device-mapper, and takes ~3 s, so there was never a cost
  reason for the omission. Now a step in the same job, verified non-vacuous by
  mutation: breaking one assertion in `test_verify.py` fails it.

- **The chaos suite's one real-device test skipped on GitHub and failed
  locally.** It gated on `root and Linux`, which is necessary and not
  sufficient: `act` runs the `harnesses` job as root in a container, so the test
  ran there and died on `losetup: cannot find an unused loop device`, while
  GitHub's `ubuntu-latest` runs the job as a non-root user and skipped it. A
  gate that passes remotely and fails locally teaches you to ignore the local
  run. It also left a dangling `weir-chaos-flakey-1234` dm mapping behind, which
  the teardown warning itself says blocks that seed from running again — free on
  a disposable container, not free on the machine the real runs happen on. The
  gate now probes what `setup()` actually needs: `losetup`, `dmsetup`,
  `mkfs.ext4`, and a loop device it can really claim, naming whichever is
  missing in the skip reason.

- **A misspelled schedule key was silently ignored.** `load_schedule` now
  refuses any table or key that nothing reads, because the default it would
  otherwise take is invisible in the report: `wire_batch_size` typed
  `wire_batchsize` runs every episode down the single-`push` path and then
  claims coverage of the batched ack path having never sent one batch, and
  `[fault]` for `[faults]` runs a Phase 1 `kill -9` episode under a Phase 2
  power-loss schedule. `[weir]` keys are checked against what `Daemon.start`
  actually passes through, not against weir's config surface — the harness
  writes no config file, so weir's own unknown-key advisory never sees a
  schedule typo. Six mutation cases and a test that every shipped schedule
  still loads.

- **Nothing pinned the flags `run.py` sends its own load generator.** The
  existing contract test covers the weir-server flags, where an unrecognised
  flag makes the daemon refuse to start; loadgen's hand-rolled `parse_args`
  takes a *default* instead, so a `--batch-size` it never learned would run the
  schedule unbatched and pass. Now scraped and pinned both ways, including that
  the wire-batch default is 1 on both sides.

- **The chaos orchestrator's frontier slack was too small for batched load.**
  loadgen checks its ledger flush threshold *after* appending, so a batched
  thread can append `wire_batch_size` rows in one step and sit at
  `LEDGER_FLUSH_THRESHOLD + wire_batch_size - 1` unflushed. The bound is now
  `threads * (LEDGER_FLUSH_THRESHOLD + wire_batch_size - 1)`, which is unchanged
  at `wire_batch_size = 1`; without it a batched run would report I3 violations
  against a load generator that was merely still buffering.


- **`docs/benchmarks/bare-metal.md` holds a capture, and the release gate it
  describes is operable for the first time.** beast (i9-9900K, ext4 on a Samsung
  850 EVO SATA SSD), weir 4.0.0, 2026-09-18. Until now `environments.md` said, in
  its own words, that weir had "claimable numbers and no operable performance
  gate" — the file had existed since the benchmark surfaces were split and had
  never once been captured.

- **The bare-metal thresholds are validated against a measured noise floor.**
  `bare-metal.md` required "at least three back-to-back captures of identical
  code" before its gates could bind; four were taken. Single-thread `Sync` moves
  **1.8%** run to run against a 10% gate, `Sync` p99 reads 3.7 ms in all four
  against a 20% gate, and both saturation ramps reproduce their drop counts
  exactly (16 at 64 threads, 48 at 96). Two scenarios are now excluded from
  gating because their own spread exceeds the threshold: `connection_churn`
  (23.3%) and `thundering_herd_64_threads` at 2 ms (11.0%). `load.rs` already
  warned about the second; the first is new, and is the widest spread in the
  suite.

- **The six ⚠ superseded Linux rows in `docs/benchmarks/drain-throughput.md` are
  re-measured**, so every row in that table is on one basis for the first time
  since the 2026-09-12 window correction, and every ratio derived from them has
  been recomputed rather than carried forward. The correction's own prediction
  held: `drain_slow_sink` was the scenario the old basis understated, by **+25.1%**
  on ext4 and **+53.9%** on tmpfs, against the +60.5% the mac re-measure showed.
  A numeric prediction that file made — that the superseded `linux-ssd` slow-sink
  row understated by ~25% and would re-measure at 11,012 rec/s — lands at
  **11,042**, 0.3% away.

- **`crates/weir-server/tests/load_batch.rs`** — the A6 wire-batching throughput
  harness, which did not exist. A6 shipped in 4.0.0 with its throughput modelled
  and never measured, and the design doc said so explicitly: "no A6 throughput
  number has been published, because the beast run that would justify one has not
  happened." Operator-run, absent from CI by design, compile-guarded by the lint
  job's `clippy --all-targets`.

- **`docs/benchmarks/wire-batching.md` — A6's throughput, measured.** The design
  document refused a second significant figure until someone ran it, and nobody
  had. On beast: **165,546 rec/s** at a 1024-record frame against a same-box
  unbatched `Durable` control of 878 — **189x**. At the `batch_size = 256`
  configuration §9 actually modelled, 108,868 rec/s, which falls **outside** that
  section's own ±40% band of 42,000-98,000: the model was conservative, not
  optimistic. Batched `Buffered`, recorded there as never measured, is
  **975,492 rec/s** against 49,360 unbatched — confirming that the 49,725 figure
  earlier notes called a ceiling was a latency reciprocal and low by an order of
  magnitude.

- **A6's premise is confirmed structurally, not just numerically.** Records per
  fsync reachable without wire batching is bounded by *connections per shard*,
  because the daemon acks frame N before reading frame N+1 — so at most one
  record per connection is ever in flight. Beast attains 5.22 at 8 producers and
  16.58 at 32, only 52-65% of even that ceiling, and the fraction falls as
  producers are added. Reaching the `0.6 × 256 ≈ 154` gate by concurrency needs
  ~300 producers pinned to one shard; one producer using `push_batch` reaches
  232. The earlier macOS figures were treated as a lower bound; they were not.

- **`crates/weir-server/tests/research.rs`** — limit-finding experiments
  (sustained-load fsync behaviour, payload-size sweep, recovery time against WAB
  size). All `#[ignore]`; they answer open questions rather than gate anything.

- **`docs_drift` now pins that `bare-metal.md` actually holds a capture**, not
  merely that the file exists. `environments.md` lists it as citable, and that is
  only defensible while it has numbers in it.

- **A bare-metal capture recorded no storage device.** `block_device_line()` took
  the first six rows of `lsblk`, which on any host with snaps installed are all
  loop devices — so the capture named `loop1`-`loop5` and not one real disk. The
  storage is the single field `environments.md` requires a citation to disclose,
  and the fsync primitive it implies is most of what a `Durable` number means.

- **The bare-metal capture stamped itself "CI numbers, not a baseline. These come
  from a shared 2-vCPU runner."** `avg_benchmarks.py` renders both `latest.md` and
  the bare-metal capture and hardcoded the CI disclaimer, so weir's one citable
  performance surface told the reader to discount it — on an i9-9900K. It also
  stamped `Version: dev`, because the capture script never set `WEIR_VERSION`.
  The renderer is now surface-aware; the CI path is byte-identical to before.

- **The documented capture procedure destroyed the document.** `bare-metal.md`
  said to run `run_bare_metal_bench.sh > docs/benchmarks/bare-metal.md`, which
  replaces the whole file — deleting the regression policy, the capture procedure
  and the environment annotations that make the numbers interpretable. The
  capture now lives between explicit markers.

- **`docs/benchmarks.md` and `README.md` cited v3.0.0 while `latest.md` was at
  v4.0.0**, which `docs_drift` catches and which had gone unnoticed because the
  `load` job regenerates `latest.md` and commits it with `[skip ci]` — so no CI
  run ever saw the drift it introduced. Both refreshed, headline figures and the
  reasoning that depends on them included, as that guard requires.

- **`load_batch.rs` emitted `BENCH:` lines that `grep '^BENCH: '` could not
  match.** Under the `--test-threads=1` the file itself mandates, libtest writes
  `test <name> ... ` with no trailing newline, so the line arrives as
  `test push_single_durable ... BENCH: {...}` and the project-wide extraction
  used by `run_bare_metal_bench.sh`, the CI drain job and `avg_benchmarks.py`
  silently captured nothing. `tests/load.rs` never hit this because nothing runs
  it single-threaded.

## [4.0.0] - 2026-09-17

### Breaking

- **`MessageType` becomes `#[non_exhaustive]`.** Adding that attribute to a
  public enum is itself a breaking change to a published crate's Rust API: a
  downstream exhaustive `match` on it no longer compiles without a wildcard arm.
  Under this file's own rule that requires a major bump, so the next release is
  **4.0.0**, not a minor.

  It is worth the break precisely once. A new message type is additive on the
  wire — bytes `0x0A`–`0xFF` are reserved and an unknown one draws
  `Nack(UnknownMessage)` — but it was *not* additive in the Rust API, which is
  what forced 3.0.0 when `PushTracked`/`AckTracked` were added. With
  `#[non_exhaustive]` in place, 4.0.0 is the last major release a new message
  type ever forces.

### Added

- **Wire-level batching: `PushBatch` (`0x08`) / `AckBatch` (`0x09`).** N records
  in one frame, answered once with a positional bitmap. Additive within wire v1
  — `WIRE_VERSION` stays 1, the 30 frozen conformance vectors are byte-identical,
  and a daemon or client that does not implement it answers or receives
  `Nack(UnknownMessage)`, which is an actionable permanent error rather than a
  misparse. The Rust-API cost of the two new variants is covered by the
  `#[non_exhaustive]` change above, which ships in the same release.

  `weir-client` gains `push_batch`, returning a `BatchOutcome` rather than
  `Result<(), _>`: a batch can partially succeed, and a caller that wants to
  retry needs to know *which* records to retry. It is `#[must_use]`, so the
  partial case cannot be dropped by writing `let _ =`.

  **A set bit inherits the crown invariant; a clear bit does not.** Bit 1 means
  the record is durable at the requested tier. Bit 0 means *not durable as of
  this reply* — retry it, and expect that it may nonetheless have been written,
  exactly as a single-record `Nack(InternalError)` already means. Treating clear
  bits as "definitely not written" builds exactly-once retry on a foundation
  that does not support it.

  The bitmap is **LSB-first**: bit `i` is byte `i / 8`, mask `1 << (i % 8)`. This
  is the one bug in the feature that nothing detects — a reader using the
  opposite convention produces a well-formed frame, valid CRCs and correct
  length, that reports failures as successes. `ack_bitmap_asymmetric_n9` exists
  to catch it, since every pattern with N ≤ 8 and every symmetric pattern at any
  N encodes identically under both conventions.

  The 2048-record hard cap was chosen so the `AckBatch` reply (259 bytes) stays
  under the 298-byte `AckTracked` bound weir already published: **batching
  introduces no new largest response**, so no client gains a new allocation
  maximum. `max_batch_records` (default 1024) may lower it, never raise it.

- **26 batch conformance vectors** in a third file,
  `docs/conformance/wire_v1_batch_vectors.json`, with a generator, a Rust suite,
  a pure-Python codec in `run_vectors.py`, and an independent implementation in
  **all five polyglot demo clients** — C, Go, Java, Python and TypeScript. None
  of the six is ported from the Rust reference, which is the only way a bitmap
  convention can actually be checked rather than agreed with itself.

- **`weir_batch_records`** (histogram) and **`weir_batch_partial`** (counter) for
  the batch path, and **`weir_wab_group_commit_records`** (histogram) for the
  fsync amortisation factor — the number that says whether a slow producer is
  round-trip-bound or fsync-bound, and therefore whether batching or concurrency
  is the answer.

- **`weir-attest`: a hash chain over sealed WAB segments, and `weir-ctl attest
  seal|verify|head` to drive it.** What it proves, in one line: a sealed
  buffer was not edited after the fact. That covers offline tampering (a
  segment copied to backup, archive, or another host and edited there), a
  different UID on the same host, an edit made on a shared or network
  filesystem where `weir-wab`'s own docs already say the guarantees do not
  hold, and silent corruption that happens to pass CRC32 — a 32-bit checksum
  recomputes cleanly in microseconds after an edit; a SHA-256 chain over each
  record's already-frozen `RecordId` does not. It is an audit and compliance
  property, not tamper-*prevention*.

  What it does not prove: authorship. A hash chain is not a signature, and
  non-repudiation stays explicitly out of scope. It does not defend against a
  process running as the daemon UID either — already out of scope in the
  threat model, and nothing here changes that: such a process can rewrite the
  segment, the `.attest` sidecar, and the stdout line that announces its
  head, in one motion. Nothing here stops a write; this is detection, after
  the fact, and only once the anchor below has actually been observed —
  never prevention.

  **A sidecar sitting next to the segment it protects is not evidence.**
  Anyone who can edit the segment can recompute the sidecar to match. The
  chain becomes evidence only once its head has left the host. The anchor is
  a plain line, `weir.attest.head`, that `weir-ctl attest seal` prints to its
  own stdout — not a `tracing` event, not timestamped, and not shipped
  anywhere on its own; the daemon is never involved, and it is only as good
  as whatever the operator does to capture and ship that stdout off-host
  (`systemd-cat`, `logger`, a unit with `StandardOutput=journal` — see
  `docs/monitoring.md` for a schedule that runs `seal` at all, not just
  `verify`, since `verify` alone attests nothing). The four companion gauges
  (`weir_attest_segments`, `weir_attest_verify_failures`,
  `weir_attest_chain_origins`, `weir_attest_missing_sidecar`) are written by
  a `weir-ctl attest verify --metrics-file` cron/timer job onto the
  node_exporter textfile collector, never by the daemon, and deliberately
  carry no `_total` suffix — they are gauges overwritten wholesale on each
  run, not counters, so an `increase()`-based alert would go quiet one
  evaluation window into a standing incident. `weir_attest_missing_sidecar`
  exists specifically so "nobody ever ran `seal`" is distinguishable from
  "everything is clean" — both otherwise read as `verify_failures 0` forever.
  Exit codes distinguish `0` (verified, no broken links), `1` (a chain
  diverged, or a segment's recorded link to its predecessor did not match
  reality — tampering or corruption either way), and `2` (could not even
  check), so the cron job can page differently on "tampered" than on "I
  could not tell."

  Ships as a ninth published crate, `weir-attest`, built as a consumer of
  `weir-wab`'s already-public `SegmentReader` / `verify_sealed_segment`
  surface: no daemon change, no `FORMAT_VERSION` bump, no migration, no touch
  to the ack path or the frozen conformance vectors — chaining happens after a
  segment is sealed, which is exactly why records in an *active* segment stay
  unchained until the next seal. Publish order is now
  `core → wab → sink-sdk → attest → sink-s3 → client → rs → server → ctl`.

- **Tracked push in all five polyglot demo clients.** `PushTracked`/`AckTracked`
  went onto the wire in 3.0.0 with only a Rust implementation; C, Go, Java,
  Python and TypeScript now speak it too. Each was written from
  `docs/wire_protocol.md` rather than ported from the Rust client, which is the
  only way a spec gets checked rather than agreed with itself. Two of them
  needed what their standard libraries do not provide: C ships no UTF-8
  validator, and Java has no unsigned 64-bit integer, so a segment index above
  `Long.MAX_VALUE` arrives negative — the conformance vectors exercise
  `u64::MAX` precisely so that cannot be forgotten quietly.

- **`WeirDrainNotConfirming`, and the first alert-state assertions this repo has
  ever had.** Seventeen rules shipped without a single one being demonstrated to
  fire: `promtool check rules` only parses, and nothing in `deploy/` or
  `.github/` had ever read `ALERTS` or queried Alertmanager. The new rule closes
  a real hole — the four existing drain rules all read `weir_drain_state` or
  `weir_sink_health`, both written *only* by the drain thread, so when that
  thread wedges they freeze at their last healthy-looking value and every one of
  them stays silent. `WeirDrainNotConfirming` compares two counters that
  different threads write: it fires when segments are still being *sealed* at a
  nonzero rate while none are being *confirmed*. A wedged drain thread cannot
  fake that, because it is not the thread doing the sealing. The `monitoring` job's
  comment claiming it "validates the dashboard, alert rules, and the image build
  end to end" is corrected rather than left making the claim.

### Fixed

- **A failed record in a WAB batch nacked innocent records alongside it.**
  `flush_batch` drained all pending acks as failures whenever the segment write
  returned an error, without distinguishing "this record was rejected, the
  segment is intact" from "the segment is gone". An empty payload or a zstd
  failure in one record therefore nacked every other record in the same group
  commit. Those records had not failed, and since a nack is at-least-once the
  producer retries them — so the visible symptom was duplicate delivery, not
  loss. Writes now classify their failure, and only a dropped segment fails the
  whole group.

- **The frozen-vectors guard could go stale.** The check that no extension frame
  reaches `wire_v1_vectors.json` enumerated the message types that existed when
  it was written; it now asserts nothing above `0x05` (plus the deliberate
  `0xFF` example), so the next extension is covered the day its byte is assigned.
  The same enumeration bug was present in all five polyglot clients' response-cap
  guards, which iterated `{0x01…0x06, 0xFF}` and would have passed while a newly
  assigned type had the wrong cap; they now sweep all 256 bytes.

- **A committed macOS binary.** `demos/go-wire-client/weir-wire-client`, a 3.4 MB
  arm64 Mach-O, had been tracked since `e023a14`. Its sibling `c-wire-client`
  had a `.gitignore` written after exactly this accident, describing how a
  committed binary breaks a Linux CI runner; the Go directory had none. Now
  untracked and ignored.

- **A parallel-test flake that could fail 89 tests at once.**
  `bind_hardened` holds `umask 0o177` process-wide for its `bind(2)`, and any
  test creating a directory inside that window got mode `0o600` — no execute
  bit, so everything under it failed `EACCES`. The pid-scoped scratch
  directories then *persisted* with the bad mode, making a transient race
  permanently reproducible for any later run that reused the pid.

- **A stale write classification could produce a false ack.** This is a
  crown-invariant defect: at the `Durable` tier an ack must never be a false
  ack. `write_record` has five `Err` paths; four set `last_write_failure` and
  the rotation path — `self.active.take().unwrap().seal()?` — set nothing,
  while the field was never cleared on success. The classification therefore
  outlived the failure that produced it. One `RecordRejected` (a zstd failure
  in production) latched the field for the life of the shard's `ShardWriter`,
  which lives as long as the process; a later write that rotated and whose
  `seal()` then failed had already had its segment `take()`n and never reached
  the durability commit point, but `flush_batch` read the stale
  `RecordRejected` as "the segment is intact, spare its neighbours" and left
  `pending_acks` un-nacked. Those records were acked and were not on stable
  storage. Every success path now clears the field, and the rotation path sets
  `SegmentDropped`.

- **A stack buffer overflow in the C demo client.** `weir_recv_response` read
  `payload_len + 4` bytes into a 6-byte `tail` buffer with no bound check.
  Correct until 3.0, when the response cap became dependent on the declared
  message type (298 for `AckTracked`, later 259 for `AckBatch`); the sibling
  `weir_recv_tracked_response` was widened to match and this caller was not.
  **No hostile peer is required** — a conformant daemon's `AckTracked`
  overflows it, and the client now ships a batch codec with no receiver of its
  own, so a program following its own API reads an `AckBatch` through this
  function. Reproduced under AddressSanitizer with a well-formed 298-byte
  `AckTracked`: `WRITE of size 302`.

- **A peer's declared `payload_len` could choose the client's allocation.** Two
  of the five polyglot clients bounded a *response* payload by the cap on a
  *record being sent*, or by nothing at all. Against a fake daemon answering
  with a well-formed Nack header declaring 8 MiB and then sending no body,
  Python peaked at 8,389,574 bytes allocated and Go at a TotalAlloc delta of
  8,442,992 — both off one 4-byte header field, before a single byte of body
  arrived. The declared length is now bounded by the cap for its own message
  type first, in every client.

- **`create_dir_private` did not deliver the mode it promises.**
  `DirBuilder::mode(0o700)` is masked by the process umask like any other
  `mkdir(2)`; only `chmod(2)` is umask-independent. Under the daemon's own
  `umask 0o177` the directory came out `0o600` — no execute bit — so nothing
  under it could be traversed. The mode is now applied with an explicit `chmod`
  after creation.

- **A permanent batch rejection was counted as a transient one.** The metric
  conflated "this record will never be accepted" with "try again", which is the
  distinction an operator uses to decide whether to page.

- **`rustls` 0.23.45 for RUSTSEC-2026-0285.**

- **The doc-drift guards ran in no CI job at all.** 3.0.0 advertised ten guards
  "each with a test that fails without the fix" while `grep -rn docs_drift
  .github/ scripts/ deploy/` returned nothing anywhere — the `test` job
  enumerates targets explicitly and `docs_drift` was in neither its default nor
  its `--all-features` line. Two of the ten were red on `main` at the time (both
  stale benchmark vintages). The vintages are corrected and the target is wired
  into both lines, so the mechanism built to stop published claims going stale
  is itself now executed. A guard is theatre until it is wired.

- **Alert rules that no test could distinguish from a deleted rule.**
  `WeirFsyncLatencyHigh`, `WeirFsyncLatencyCritical` and `WeirHighNackRate`
  shipped with no assertion in either direction, and two more were pinned only
  in the firing direction: `promtool test rules` checks the assertions that
  exist, so a rule with none passes, and deleting those three outright left the
  gate green. All five are now pinned both ways, and
  `every_alert_rule_has_a_unit_test` derives the rule set from the rules file so
  the next rule is covered the day it is added. The fsync tests had also pinned
  a quantile that rounds differently per architecture — `49.96ms` on arm64
  against `49.95ms` on amd64 — and now land on a bucket boundary instead.

- **Every workspace member must appear in the Docker builder.** Adding a member
  without updating `deploy/docker/Dockerfile` fails the image build outright, in
  the `docker` workflow that the Rust gate never runs. It had happened twice.
  `every_workspace_member_is_in_the_docker_builder` now derives the member set
  from the root manifest and checks each of the three obligations — the `COPY`
  line, the `mkdir -p` list, and the source stub — against the region of the
  Dockerfile that carries it, rather than against the file as a whole.


## [3.0.0] - 2026-09-10

Three capabilities the idea fleet found weir could not do, one P0 data-loss fix
in the S3 sink, one silent-loss defect in the SQL sinks' own reference schema,
and eleven published claims that were wrong.

### Breaking

- **`MessageType` gains two variants**, `PushTracked = 0x06` and
  `AckTracked = 0x07`. The enum is `pub` in `weir-core` and is not
  `#[non_exhaustive]`, so a downstream exhaustive `match` on it no longer
  compiles. That is a breaking change to a published crate's Rust API under
  this file's own rule, and is why this is 3.0.0 rather than 2.2.0 — the
  practical blast radius is small, since a producer uses `weir-client::push`
  rather than matching on the wire enum, but the rule does not have an
  "unless we think nobody is affected" clause.

  **`WIRE_VERSION` stays 1.** The wire protocol is not broken: a message type
  is additive the same way `NackReason` bytes `0x0A–0xFF` already are. An
  existing client never sends `0x06`, so it never receives an `0x07`, and its
  `Push` still gets the same frozen twenty-byte `Ack`. All 30 frozen
  conformance vectors pass byte-identical, as do all five polyglot demo
  clients.

### Added

- **A producer can learn the address of the record it just pushed.**
  `push_tracked` returns a `RecordCoordinate` — segment identity, 1-based index
  within that segment, and the record's `RecordId`. Previously `push()` returned
  a bare `Result`, so a producer knew its record was accepted but never which
  record it was.

  **What this is not:** a per-producer sequence. The coordinate is a *buffer
  address*; other producers interleave in the same segment, so any one
  producer's indices have holes by construction. It does not satisfy the
  gap-free numbering that fiscalisation regimes require, and the wire and client
  docs say so rather than letting it look as though it does.

- **`wab_segment_max_lifetime_secs`** — a genuine maximum age, measured from
  segment creation and never reset. `wab_segment_max_age_secs` is an *idle*
  timer whose clock restarts on every flush, so a steady trickle postpones it
  forever: one record a minute against a 300-second setting resets it four times
  over, and the segment grows toward 256 MiB as if the knob were `0` — roughly
  two years at 500 bytes a minute. Both knobs are upper bounds on delivery
  latency, so whichever comes due first seals.

- **`sink_postgres_id_column` / `sink_mysql_id_column`** — write each record's
  `RecordId` as a second column, so the `UNIQUE` constraint sits on a per-record
  key.

### Fixed

- **A bucket-wide S3 Object Lock retention dead-lettered every acked record.**
  AWS rejects any `PutObject` landing inside a retention period without
  `Content-MD5` or an `x-amz-checksum-*` header — a bucket *default* retention
  included. weir sent neither, S3 answered `400 InvalidRequest`, and that code
  was classified Permanent, so the whole backlog was dead-lettered while
  `health()` still reported Healthy because `HeadBucket` kept succeeding.
  `PutObject` now sends `x-amz-checksum-sha256`, and `InvalidRequest` strands
  rather than dead-letters.

- **The SQL sinks' reference schema silently discarded distinct records.** This
  project documented `UNIQUE (payload_sha256)` on Postgres and
  `UNIQUE KEY uniq_payload` on MySQL. That is *content* identity, so paired with
  the default `ON CONFLICT DO NOTHING` / `INSERT IGNORE` two genuinely distinct
  records that share bytes collapse to one row — and for a metering event
  ("one unit consumed") sharing bytes is the normal case. Measured against live
  Postgres and MySQL, eight byte-identical records: coordinate-keyed keeps 8,
  content-keyed keeps 1. The reference schema now keys on `record_id`, and the
  old schema is retained in the test stack so the comparison is demonstrated
  rather than described.

- **No batch-level key can survive re-batching**, because a batch key is a
  function of the batch. `DedupToken`'s constant-`sink_max_batch_size`
  precondition is inherent rather than incidental; the escape hatch is
  `RecordId`, built from the record's absolute index in its segment, which does
  not move when the batch size changes.

### Changed

- **Local CI now runs the real workflow, via [`act`](https://nektosact.com).**
  `.actrc` at the repo root pins the runner images, so a fresh clone can run
  `act -W .github/workflows/ci.yml -j lint` with no configuration — act
  otherwise prompts for an image on first run and dies under any
  non-interactive invocation.

  The previous approach parsed `ci.yml` and executed its `run:` steps inside a
  hand-built image, which closes the drift hole in the *command list* and leaves
  it open in the *toolchain*: that image carried Debian's `go1.19.8` against a
  `go.mod` requiring `go 1.26.3`, so the polyglot conformance step it existed to
  run had become a step that always failed. act runs `actions/setup-go@v5` and
  `dtolnay/rust-toolchain` themselves, so there is no image to keep in step.

  `sink-integration` and `monitoring` turn out to run fine under act — it binds
  the Docker socket and uses `network="host"`, so their `docker compose`
  services come up as siblings with reachable ports. Only `windows` and the
  macOS half of `build` genuinely cannot run in a Linux container, and
  `deploy/ci-local/README.md` still says so rather than skipping them silently.

### Fixed

- **A bucket-wide S3 Object Lock retention dead-lettered every acked record.**
  AWS rejects any `PutObject` landing inside a retention period without
  `Content-MD5` or an `x-amz-checksum-*` header — a bucket *default* retention
  included. weir sent neither, S3 answered `400 InvalidRequest`, and that code
  was classified Permanent, so the whole backlog was dead-lettered while
  `health()` still reported Healthy because `HeadBucket` kept succeeding.
  `PutObject` now sends `x-amz-checksum-sha256` (the payload digest is already
  computed for SigV4, so this costs one base64 and no new dependency), and
  `InvalidRequest` now strands rather than dead-letters — a provider rejecting a
  request under that code for any other reason must not displace acked data
  either.

### Documentation

- Published claims corrected, each with a test that fails without the fix
  (`crates/weir-server/tests/docs_drift.rs`): the README's sink list omitted
  `s3`, its benchmark vintage was two releases stale, and its 1.4 ms SATA
  citation pointed at a file reporting 1.5 ms.
- `docs/benchmarks.md` published a single-thread `Durable` rate in the same
  column as a saturation ceiling with no concurrency stated. It is a latency
  reciprocal — one synchronous producer pays one fsync per record — and the same
  tier on the same runner reaches 18× that across 48 connections.
- `docs/benchmarks/drain-throughput.md` compared beast's drain against an M3 Max
  client's ingest, which `environments.md` forbids. Against the same box's own
  ingest the drain is 2.1× wider at one connection and *narrower* than
  concurrent `Buffered` ingest — which is the case weir exists for.
- The Grafana dashboard's durable-write panel quoted Linux `fdatasync`
  baselines with no macOS caveat; `F_BARRIERFSYNC` and `F_FULLFSYNC` are
  different primitives, not a slower disk.
- `environments.md`'s rule that external claims cite `bare-metal.md` was
  unsatisfiable — that file has never held a capture — so it forbade every
  performance statement the project makes. It now names the property meant and
  lists the captures that satisfy it.
- `wab_segment_max_age_secs` is an **idle** timer, not a maximum age: the clock
  restarts on every flush, so a steady trickle never idle-seals at all. Now
  documented at the knob and in the S3 sink guide.
- `docs/sinks/s3.md` gained Object Lock and versioned-bucket behaviour, the KMS
  grant an SSE-KMS deployment needs, the boundary of the key's append-only
  property, and the low-volume seal interaction.
- **New: [`docs/platform-support.md`](docs/platform-support.md)** — daemon and
  library support tables, released binaries, durability by platform, and an
  explicit *Untested and unsupported* section. Facts that were previously spread
  across ten places in six files, plus two that were written down nowhere: the
  test suite runs on Linux only, and a daemon on any other Unix (Android, the
  BSDs, illumos) compiles, starts, and then refuses every connection, because
  `peer_uid` has no implementation there and the accept loop fails closed.
- The quickstart's macOS durability pointer led to `architecture.md`, which never
  mentions macOS; `configuration.md` implied a Windows binary 2.0.5 removed; the
  README's `weir-ctl` row carried no platform marker though its table siblings
  all do, and its copy-pasteable quickstart had no platform line at all.
- The 2026-06-13 snapshots framed `F_BARRIERFSYNC` vs `fdatasync` as an ~11×
  *speed* difference. It is a difference in guarantee — a barrier is not a flush
  — and reading it as speed suggests "buy an NVMe and `Durable` gets 11×
  cheaper", which is false.

- The wire protocol, `integrating.md` and the README now say that the durability
  tier is a **per-record** wire byte, so one connection can interleave `Durable`
  and `Buffered` freely — true since 1.0, stated nowhere, and tested nowhere
  until now. The Ack frame's durability byte is always `0x01`; the protocol doc
  now warns non-Rust clients not to read it as confirmation of the tier.
- `install.md` had no durability prerequisites at all — nothing about local
  storage, network filesystems, headroom, drive write caches, or the macOS
  barrier — for a system whose whole guarantee is one `fsync`.
- The README's "an ack is never a false ack" was stated unconditionally; it
  holds at the `Durable` tier. The chaos figure now also carries the `Buffered`
  result measured in the same runs (uniform loss, 1.76 s ceiling) and the
  platform it was measured on.
- `batch-tuning.md`'s "3.6–7.9× throughput improvement" is a 3-trial median on
  the shared sandbox the file's own caveat calls too noisy to quote, computed
  against a nominal default the project never actually ran. Against the config
  CI used, the same table shows ~4%.

### Fixed (tooling)

- `deploy/avg_benchmarks.py` read `WEIR_VERSION` inside the history-writing
  branch only, so `history.md` was stamped and `latest.md` was not — leaving
  every hand-written "as of" line in the tree free to drift.
- Benchmark rows poisoned by a descheduled CI runner (single-thread `Sync` p99
  of 28.2 ms, 35.5 ms and 98.9 ms, against a healthy ceiling near 3.6 ms) sat
  unannotated in the published trend. The generator now marks them `(!)` at
  write time, and the three existing rows are backfilled.

---

## [2.1.0] - 2026-09-07

Two independent pieces: the S3 sink (a new published crate and a minor version
bump), and the second-sweep fixes below.

### Added

- **`wab_segment_max_lifetime_secs` — a segment seal a steady producer cannot
  postpone.** When > 0, the active segment is sealed and drained this many
  seconds after it was *created*, however busy the producer has been. `0`
  (default) is off, so no existing deployment changes behaviour on upgrade.

  This exists because `wab_segment_max_age_secs` is named like a maximum age and
  is an **idle timer**: its clock restarts on every flush, so a producer writing
  one record a minute against a 300-second setting resets it four times over
  before it can expire. That segment never seals on the timer at all — it grows
  toward `wab_segment_max_bytes` (256 MiB) exactly as if the knob were `0`, which
  at 500 bytes a minute is roughly two years before anything reaches a sink. The
  trap selects precisely for weir's low-volume deployments: an S3 archive, a
  meter, a field station, a till.

  The existing knob is **unchanged** — renaming or redefining it would silently
  alter delivery timing for anyone relying on idle semantics. The two are
  independent, and with both set **whichever comes due first seals**: they are
  upper bounds on delivery latency, so they compose by taking the minimum and
  adding one can only make delivery earlier. The configuration reference now
  carries a side-by-side of the two clocks, since telling them apart from the
  names alone is not reasonably possible.

  CLI `--wab-segment-max-lifetime-secs`, env `WEIR_WAB_SEGMENT_MAX_LIFETIME_SECS`,
  TOML `wab_segment_max_lifetime_secs`. Range `0`–`86400`.

- **A durable coordinate for a pushed record — `WeirClient::push_tracked`.**
  `push()` tells a producer its record was accepted; it has never said *which*
  record it was. `push_tracked()` returns a `RecordCoordinate`: the WAB segment
  the record landed in, its 1-based index within that segment, and the
  `record_id` derived from both plus the payload. That `record_id` is
  byte-identical to the per-record idempotency key the drain hands a sink (the
  HTTP sink's `Idempotency-Key: sha256:<hex>`, the S3 sink's object name), so a
  producer can finally reconcile what it sent against what the downstream
  received — without carrying its own sequence inside the payload.

  **The wire protocol is unchanged for every existing client.** The feature is
  two new, additive message types — `PushTracked` (`0x06`) answered by
  `AckTracked` (`0x07`). A client that does not implement them never sends
  `0x06`, so it never receives an `0x07`, and its `Push` still gets the same
  20 constant bytes. `WIRE_VERSION` stays 1;
  `docs/conformance/wire_v1_vectors.json` is byte-identical and all five
  polyglot demo clients pass it unchanged. Negotiation needs no handshake: a
  daemon that predates the type answers `Nack(UnknownMessage 0x08)` and closes,
  which is the protocol's existing permanent-error path for version skew.

  New in `weir-core`: `RecordCoordinate` and its payload codec, plus the
  `MessageType::PushTracked` / `AckTracked` variants. New in `weir-client`:
  `push_tracked` / `push_tracked_default`, and a response pre-allocation cap now
  chosen by message type — a client that never asks for a coordinate still
  accepts at most the 2 bytes it always did. Conformance vectors for the
  extension live in a **separate** `wire_v1_tracked_vectors.json`, because a
  decoder that implements only types `0x01`–`0x05` is *correct* to reject a
  `0x06` frame and must stay conformant.

  **What this is not**, stated plainly because the distinction matters: it is a
  buffer address, not a per-producer sequence. Records from other producers
  interleave, so one producer's indices have holes — this does **not** provide
  the gap-free sequential numbering some fiscal statutes require. An
  `AckTracked` is not a delivery receipt (the record is durably buffered, not
  yet drained), and a `Buffered` push gets a coordinate without getting
  durability. See
  [`docs/wire_protocol.md`](docs/wire_protocol.md#tracked-push--pushtracked--acktracked).

- **`weir-sink-s3` — an S3-API object-storage sink**, behind `weir-server`'s
  opt-in `s3-sink` feature. Targets the S3 *API* rather than AWS specifically,
  so MinIO, Cloudflare R2, Backblaze B2 and Ceph work on the same code path with
  a configurable endpoint. Each commit batch becomes one object, NDJSON-framed
  and zstd-compressed by default, so Athena, DuckDB, Spark and Glue read the
  bucket with no weir-specific tooling. Full guide: [`docs/sinks/s3.md`](docs/sinks/s3.md).

  It is also weir's **first sink built outside the daemon**, against
  `weir-sink-sdk` alone and under the same constraints a third party would face
  — which is the first real test of the claim that the SDK is an implementable
  contract. One cost surfaced immediately and is recorded in the crate: the
  daemon's log-hygiene helpers are `pub(crate)`, so the crate carries its own
  copies rather than weir publishing an API it never intended.

  **The object key is replay-stable and collision-free, so the downstream needs
  no dedup support at all** — no `ON CONFLICT`, no `Idempotency-Key`, no
  engine-side dedup window. That is true of no other weir sink. It is built from
  the WAB segment header's `created_at` (for both the Hive partition and a
  segment-instance discriminator) plus the batch's first `RecordId` and its
  record count. Every component is read from disk or derived from a WAB
  coordinate, so none of them moves under a crash-replay.

  Two things this deliberately does **not** use, each because it silently loses
  or duplicates data:

  - **Wall-clock for the partition.** A replayed batch would land under a new
    partition path and appear twice in every query.
  - **The batch's `DedupToken` for the object name.** A `DedupToken` is a pure
    content hash, so two batches of byte-identical records share one — and an S3
    key is last-write-wins, so the second batch would *destroy* the first. A
    heartbeat producer triggers that within one partition hour with no crash
    involved. `RecordId` mixes the WAB coordinate in, which is exactly the
    uniqueness a content hash cannot carry.

  SigV4 is hand-rolled rather than taken from `aws-sdk-s3`, which adds 68 crates
  and pulls `aws-lc-sys` into a workspace that deliberately unified on `ring`.
  Correctness is bought back with AWS's own published vectors: 31 of the 38
  cases run and all 31 pass, the seven excluded being the `*-normalized` path
  cases an S3 signer must not satisfy. CI gains a guard that the tree stays
  ring-only.

  Credentials resolve from static config, the environment, web identity (IRSA),
  then IMDSv2. IMDSv1 is deliberately absent — it is the unauthenticated variant
  reachable through any SSRF bug in a co-located process. ECS task roles and EKS
  Pod Identity are detected and **refused** rather than ignored, because
  silently continuing would authenticate as the *node* role instead of the pod's.

- **`SinkBatch::with_segment_context` and `SinkBatch::segment_created_at`** in
  `weir-sink-sdk`. The drain now supplies the owning WAB segment's creation time
  alongside the records, dedup token and record ids. Additive: fields were
  already private, every existing constructor still exists unchanged, and a
  2.0-era third-party sink compiles untouched.

  **Note for sink authors comparing batches in tests:** `SinkBatch` derives
  `PartialEq`, so a batch from `new()` or `with_record_ids()` no longer compares
  equal to one from `with_segment_context()` carrying the same records. The
  drain used `with_record_ids` up to 2.0.5, so a test that reconstructed the
  drain's expected batch used exactly that constructor.

  A sink deriving object names or partition paths from `SystemTime::now()`
  should switch to this value. It is the only timestamp on the batch that
  survives a replay.

- **`sink_postgres_id_column` and `sink_mysql_id_column`** — an opt-in column
  receiving each record's `RecordId` as 64 lower-hex characters, so the
  operator's `UNIQUE` constraint can sit on a **per-record** idempotency key
  instead of on the payload.

  ```toml
  sink_postgres_id_column = "record_id"    # CHAR(64), UNIQUE
  ```

  ```sql
  CREATE TABLE weir_records (
      id BIGSERIAL PRIMARY KEY,
      record_id CHAR(64) NOT NULL,
      payload BYTEA NOT NULL,
      UNIQUE (record_id)
  );
  ```

  The schema these sinks previously documented put the `UNIQUE` on the payload
  or a generated `sha256(payload)`, because payload bytes were all the sink
  wrote. That is **content** identity and it is wrong in both directions:

  - It **loses**. Two genuinely distinct records that carry identical bytes — a
    metering "one unit consumed" event, a heartbeat, any fixed-shape event —
    collide, and `ON CONFLICT DO NOTHING` / `INSERT IGNORE` discards the second.
    weir acked it, wrote it to disk and delivered it; the recommended schema
    dropped it. The MySQL form (`UNIQUE KEY uq_payload (payload(255))`) collided
    on a shared 255-byte *prefix*, which is broader still.
  - It does not survive a re-batch. Nor does the batch's `DedupToken`: a
    batch-level key is a function of the batch, and the drain re-reads
    `sink_max_batch_size` on every call, so changing it re-splits an unconfirmed
    segment at new boundaries and every batch-level key changes with them. A
    `RecordId` is built from the record's WAB coordinate — its segment plus its
    absolute index *within that segment* — so it does not move.

  Opt-in, because it needs a column the deployed table does not have. **With the
  knob unset every statement weir generates is byte-identical to 2.1.0**, pinned
  by a test in each sink. Rejected at startup rather than at first commit: an id
  column equal to the payload column (Postgres `42701` / MySQL
  `ER_FIELD_SPECIFIED_TWICE` are permanent, so the drain would dead-letter every
  batch), and any value failing identifier validation. A batch carrying no ids,
  or a count that does not match the records, is a permanent error naming both
  numbers — only a hand-built `SinkBatch` can produce one, and every alternative
  to failing writes a dedup key that is a lie.

  Postgres binds two parameters per row with this set. `sink_max_batch_size` is
  already capped at 10 000, so the worst case is 20 000 against the protocol's
  65 535 — no new limit, and the reasoning is recorded next to the field so a
  future raise of that cap trips over it.

  **This does not change any published crate's API.** `weir-sink-sdk` is
  untouched apart from documentation, `weir-wab` is untouched, and the WAB
  on-disk format does not move — a re-batch-stable identity needs no on-disk
  field, only the coordinate `RecordId` already carries.

### Fixed

Findings from a second exploration sweep over the published 2.0.5 tree. The
three fixes below are one shape: a safety mechanism that failed silently *in the
safe-looking direction* — the cap reporting an empty WAB, the probe reporting a
recovered sink, the replay pass reporting a quarantine that never happened.

- **A failed WAB scan reported an empty WAB and lifted the `wab_max_bytes` cap.**
  `compute_wab_bytes_on_disk` answered `0` when it could not read the WAB
  directory, and `0` is a success — it was published to the gauge and stored in
  the atomic checked before accepting a record, so the only gate stopping weir
  acking into an unbounded buffer was lifted by the very condition that should
  have closed it. The growth warning stayed quiet too, because the gauge also
  read empty. Now returns `Option<u64>`, where `None` means "could not look" and
  is handled exactly as a join failure already was: keep the last known size,
  move nothing. Every error path returns `None`, including a per-shard one — an
  unreadable shard is an undercount, and an undercount lifts the cap by the bytes
  it failed to see. A `metadata` NotFound is exempt, since the drain deletes
  confirmed segments continuously and that race is routine.

- **A sink that came back DEGRADED never un-stranded its backlog.** The HTTP
  probe maps any 4xx outside 401/403/405/501 to `Degraded`, which includes the
  **404** a method-routed framework returns for HEAD on a POST-only ingest path.
  The drain treated only `Healthy` as recovered, so the recovery edge — the code's
  own "only in-run rescan" — could never fire again, and acked segments stayed
  undelivered for the life of the process while new ones flowed past them. This
  made `Degraded` a *stickier* failure than `Down`. `Degraded` now counts as
  deliverable, matching what the probe's own comment ("the real signal is commit
  success") and the shipped alert rule both already said. The rescan also no
  longer depends on an edge when the drain is idle: a segment strands on transient
  *commit* failures, which need not change what the *probe* answers, so a sink
  holding one health state throughout stranded a segment with no edge on either
  side of it.

- **An unreadable `.confirmed` sidecar dropped acked records from the replay
  pass.** An I/O error reading the sidecar propagated from before any quarantine
  ran, so the segment was not quarantined, was silently omitted from replay, and
  the operator was pointed at a quarantine directory that did not contain it.
  Since weir is at-least-once, a sidecar that cannot be read proves nothing about
  delivery and the segment now replays: a duplicate is absorbed by the contract
  and the sink's idempotency key, silent non-delivery is absorbed by nothing. It
  is deliberately not quarantined — an environment fault is not corruption.

### Documentation

- `sink_max_batch_size` told operators to freeze the knob for ClickHouse and then
  exempted HTTP: "the HTTP sink's per-record `Idempotency-Key` is unaffected".
  That is false in `ndjson` mode, where one POST carries the whole batch and the
  key is the batch's `DedupToken` — so the mode carrying the batch-split hazard
  was the one told it had none. This matters beyond accuracy: raising this knob
  is the cheapest fix for the NDJSON round-trip ceiling, so the exemption was
  booby-trapping its own remedy.
- The 2.0.5 entry still said it was not published to crates.io, steering readers
  to 2.0.4 — the release with the `dl requeue` path that destroys acked records.
- `weir.toml.example` described the `Idempotency-Key` as a hash "of the payload",
  which is the scheme 2.0.3 removed as a defect.
- `deploy/ci-local` gained no "cannot run locally" entry when 2.0.5 split the
  Windows client check into its own job, so a local runner listed it as runnable
  and passed it on the wrong operating system.
- **The `sink_max_batch_size` precondition was stated as if it were a property of
  weir rather than of batch-scoped keys.** `DedupToken`'s rustdoc and
  `docs/sinks/s3.md` both said the guarantee holds only while the setting is
  stable, and neither pointed at the escape hatch sitting in the same struct.
  Both now say *why* no batch-level key can survive a re-split (the key is a
  function of the batch; re-batching changes the batch), why making the token
  segment-scoped would be worse than the problem — every sub-batch of a segment
  would share a value, and a dedup-capable sink would discard all but the first —
  and that `SinkBatch::record_ids()` is the key for anything a duplicate is
  expensive for. `docs/sinks/s3.md` gains a per-sink table of which keys survive
  a changed batch size and which do not; S3's does not, because one object per
  batch means the object key *is* a batch name.
- `docs/getting-started/integrating.md` gained a "Choosing an idempotency key"
  section: the two handles side by side, when each is right, and why a payload
  hash is not a third option (it discards genuinely distinct records that share
  bytes).
- `SinkBatch::record_ids()` documented `None` as "fall back to whatever key you
  used before". That is right for a sink where ids are an optimisation and wrong
  for one whose correctness rests on them; it now says the drain always supplies
  them, so `None` means a hand-built batch, and says which sinks should fail
  loudly instead.

### Tests

- **Nothing pinned the per-record identity against a re-batch.** The drain builds
  `RecordId` from `read_index` — the record's absolute ordinal within its
  segment — three lines from `batch.len()` and `max_batch`, so the plausible
  refactor to a batch-relative index would have reintroduced the double-charge
  hazard with the whole suite still green.
  `record_ids_survive_a_changed_sink_max_batch_size` drains one sealed segment
  twice, at batch sizes 3 and 7, and asserts the ids are identical — after first
  asserting the boundaries really moved (4 sub-batches vs 2), so it cannot pass
  against a drain that ignored the setting. Its companion,
  `the_dedup_token_deliberately_does_not_survive_a_changed_batch_size`, pins the
  opposite for the token and records why that is correct, so a reader who saw
  only the first test does not conclude the token is safe too. Both were
  falsified before being kept.

---

## [2.0.5] - 2026-09-04

Seven verified defects from an overnight exploration sweep, one of them a
data-loss path in an operator tool, plus a measurement fix that invalidates
several published performance numbers. Every fix is mutation-checked: the test
was confirmed to fail against the shipped behaviour before it was kept.

> **Published to crates.io.** All seven crates are live at 2.0.5. Upgrade from
> 2.0.4, which contains the `weir-ctl dl requeue` path that destroys acked
> records and the cross-shard `RecordId` collision below.

### Fixed

- **`weir-ctl dl requeue` destroyed acked records (CRITICAL).** A zero length
  prefix *is* the end-of-records sentinel, so an interior zeroed prefix — disk
  damage, a partial overwrite — makes `SegmentReader` stop early and report a
  *clean* termination. The torn-tail guard passed, only the prefix was
  returned, and the caller then deleted the file. Demonstrated end to end: 3
  records in, 1 requeued, `"skipped_segments": 0`, file gone, 2 acked records
  destroyed. The daemon's own recovery was hardened against this exact shape
  (61fb0c9, then 70bebc1, which replaced a size heuristic with a footer
  cross-check); `weir-ctl` drives `SegmentReader` directly and inherited
  neither, so the operator tool destroyed what the daemon would have
  quarantined. `read_segment_records` now cross-checks the footer's
  `record_count` against the walk and refuses the segment on any mismatch,
  leaving it on disk for inspection.

- **`RecordId` collided across shards, so a sink dropped distinct records.**
  2.0.3 introduced `RecordId` precisely to stop two records with identical
  bytes sharing an idempotency key, and moved the collision rather than
  removing it. The drain hashed `segment.file_name()`; every `ShardWriter`
  starts its counter at 1 and names files `seg_{counter:08}` inside its *own*
  shard directory, so `shard_00/seg_00000001.wab.sealed` and
  `shard_01/seg_00000001.wab.sealed` share a basename. Two matching payloads
  at the same index in different shards produced one `RecordId`, which the
  HTTP sink sends as `Idempotency-Key` — so a correct endpoint keeps one and
  silently drops the other. Shipped in 2.0.3 and 2.0.4. Default `shard_count`
  is 1, so a stock deployment never hit it; any deployment tuned for
  throughput uses more. The identity is now `<shard-dir>/<file-name>`.

- **`verify_sealed_segment` condemned valid compressed segments.** It compared
  a *stored* length against the *plaintext* cap, so it rejected v2/ZSTD
  segments that `SegmentReader` reads back byte-perfect (zstd's stored worst
  case is `n + n/255 + 16`). `SegmentReader` and `recovery_reader` already
  keyed this on the header; this was the only site that did not.

- **`Client::health_check` broke the poisoning invariant.** It propagated a
  write failure with a bare `?` while `push` poisons first, so the client
  returned a non-recoverable error while `is_poisoned()` said `false` — the
  crate documents those two as equivalent, in two places. A partial write of
  the 20-byte frame also desyncs the stream, which is the case poisoning
  exists to prevent a caller ignoring.

- **The client's response cap was 16 MiB.** It compared against
  `MAX_PAYLOAD_HARD_CAP`, the cap on a *record* travelling the other way.
  Every weir response is at most 2 bytes, and `docs/wire_protocol.md`'s
  producer checklist tells every other implementer to cap "at a few bytes" —
  the reference client was violating the checklist it publishes. A desynced or
  hostile peer could make it allocate 16 MiB and, with the default
  `read_timeout` of `None`, block forever.

- **`dl requeue` promised a dedup that 2.0.3 removed.** Both the `--help` text
  and the line printed immediately before an operator types `--yes` said "the
  sink's idempotency key dedupes identical payloads". True until 2.0.3, false
  since: a requeue re-pushes through the socket into a *new* segment, so the
  record presents a new key and a dedup-capable sink accepts both copies. The
  sibling `quarantine requeue` was corrected for this exact reason; `dl
  requeue` was missed, and the wrong text is what an operator reads
  mid-incident. The wording now lives in `DL_REQUEUE_DUPLICATE_WARNING` so the
  two cannot drift apart.

- **The `load` CI job could not fail, and published its results anyway.** The
  per-run `|| true` is deliberate — a benchmark should not gate on timing
  flake — but with no `pipefail` and stderr discarded, a suite that panicked
  halfway produced a partial JSONL that was averaged and pushed to `main` as
  the new reference numbers. Failures are now counted, their stderr shown, and
  the commit step gated on a clean run set.

### Removed

- **The `x86_64-pc-windows-msvc` release binary.** Releases up to and including
  v2.0.4 attached a `weir-server.exe` that could not accept a record by any
  route: `mod socket` is `#[cfg(unix)]`, the TCP+mTLS listener is
  `#[cfg(all(unix, feature = "tls"))]`, and `main.rs`'s `#[cfg(not(unix))]` arm
  simply awaits shutdown under the comment *"On non-Unix builds weir-server is
  not supported"*. It was also the only release target with no smoke test — the
  smoke test asserts the binary was built **with** `tls`, which on Windows it
  cannot be. The target is gone from both `ci.yml`'s build matrix and
  `release.yml`.

  **This changes what a release contains.** Anything scripted against the
  `weir-server-x86_64-pc-windows-msvc.exe` asset will 404 on the next tag. The
  binary was inert, so nothing that worked stops working.

- **Nothing was lost from the Windows *client* guarantee.** The old matrix entry
  also built `weir-client --features tls` for Windows — the "A4 proof" behind
  the documented Windows-producer configuration, and the only thing enforcing
  it. That now has its own `windows` CI job, which additionally `cargo check`s
  the three published libraries (`weir-core`, `weir-wab`, `weir-sink-sdk`) for
  Windows. Those compiled there already, incidentally, because they are
  `weir-server`'s dependencies; the check is now explicit rather than a side
  effect of building an unusable binary. A Windows producer talking to a
  Linux/macOS daemon over [TCP + mutual TLS](docs/operations/tcp-mtls.md)
  remains supported.

### Changed — measurement

- **The drain benchmark was measuring a backoff timer and an idle timer.** The
  published delivery figures were 3.4–5.4× too low with a 2.6–4.1× run-to-run
  spread; neither was the drain. The clock started when the mock sink was
  flipped healthy, but the drain was asleep in its retry backoff and woke
  8–38 ms later — a sleep inside a window of roughly its own size. The window
  now opens at the first delivered record. Separately, `bulk()` asked for 75%
  of the fill while a 64 KiB segment holds only ~242 framed 256-byte records
  and only whole rotated segments seal, so the wait ran past the sealed data
  onto the 1 s idle-seal timer — `drain_slow_sink_1ms_conc16` was returning
  1,004/1,010/1,010 ms, three digits of timer. Median of five runs after the
  fix: NDJSON **40,710 rec/s** (was 7,457), per-record **24,381** (was 5,961),
  1 ms sink **4,977** (was 5,130), spread now 1.15–1.30×.

- **"Delivery is the narrower half" is withdrawn.** It compared ~6,000 rec/s
  against an ingest number measured differently. The drain sustains ~40,700
  NDJSON, above a single client's ~32,000 Buffered and ~5,700 Durable. That
  claim was load-bearing for arguing A6's priority, so the argument has to be
  remade.

- Every drain result line now records what the WAB sat on, and
  `WEIR_BENCH_WAB_DIR` points it at a tmpfs. The confirm path calls
  `sync_all` — `F_FULLFSYNC` on macOS, 3,965 µs against 238 µs for the barrier
  used for record data — so a delivery number without its storage is not
  interpretable. All figures here are macOS; a bare-metal Linux run is the
  outstanding follow-up.

### Documentation

Two agents audited every performance claim in the tree against the runs that
produced it. The pattern: numbers outlived their runs, and several were never
produced by a run at all.

- **`configuration.md`'s example config claimed a "measured 1.4× throughput
  gain over single shard".** No such measurement exists anywhere in
  `docs/benchmarks/`, and the only published sweep found the opposite
  direction — one agent at 29,012 against two at 26,233. The example survives;
  the number is replaced with a note to measure it on your own hardware.
- `benchmarks.md`'s headline table was stale by up to 40% and claimed to be
  regenerated on every push when the script says it is hand-maintained.
- `bare-metal.md` called itself "the ship gate" with 10%/20% thresholds while
  holding zero captures.
- `environments.md` asserted a "±10%" cross-environment tolerance that
  measurement puts at 2.3×.
- `agent-count-tuning.md` attributed a trough to CPU saturation when its own
  min/max ranges overlap across every count.
- `batch-tuning.md` stated a per-fsync amortisation mechanism that cannot hold
  when one connection gets 1.00 records per fsync.
- `monitoring.md`'s fsync share went from "≈100%" to the measured 90–98%, and
  now says the Mac and SATA figures differ by *primitive* as well as medium —
  macOS `F_BARRIERFSYNC` is a barrier, not a full flush.
- `integrating.md` attributed the single-connection ceiling to round-trip
  time. It is not RTT — the daemon will not read frame N+1 before acking N, so
  Durable gets ~1 fsync per record however the client is written. Fan-out
  measures 5.2× and 9.4×.
- The getting-started path still told every new user "weir isn't on crates.io
  yet" and handed them a git dependency. All seven crates are published;
  `quickstart` now shows `weir-client = "2.0"`.
- `weir-client`'s crate docs claimed a batched-push frame "and a pooled
  client" would need a `WIRE_VERSION` bump. The pool half is false — the
  protocol already permits frames in flight — and it shipped to docs.rs in
  2.0.4, steering readers away from the only option that works today.
- `avg_benchmarks.py`'s templated blockquote asserted the CI numbers are a
  baseline where a ~10% move warrants investigation, while the same version's
  rows in `history.md` span ~1.45× RPS with no code change between them. Left
  alone, the next CI run would have undone the corresponding doc fix.

---

## [2.0.4] - 2026-09-02

**Documentation and CI. No runtime behaviour changed** — the library and daemon
code is byte-for-byte 2.0.3. It is a separate release because each crate's
`README.md` is packaged into its crates.io artifact, and several of those were
wrong.

### Fixed

- **The `drain` CI job could not fail.** It ran `cargo test | grep | tee` with no
  `shell:` key, and GitHub's default `run:` shell is `bash -e` *without*
  `pipefail` — so the step's exit status was `tee`'s, which is always 0. The job
  reported success regardless of the suite's result, including on
  `load_drain.rs`'s assertion that no record is lost between the WAB and the sink
  across a sink outage, which is the reason it is a gate rather than a
  benchmark. Now `set -euo pipefail`, matching the `bench` job that had it right
  all along. stderr is no longer discarded either: panics go there.

- **`weir-rs`'s README told people to depend on `weir-rs = "1.3"`** — in four
  places, on the crate's own crates.io landing page, two majors behind.

- **`weir-ctl`'s README documented no `quarantine` subcommand.** `list`,
  `inspect` and `requeue` — the tooling that makes a corrupt segment
  recoverable — were missing entirely, as was `--json`.

- **The dead-letter runbook (`docs/monitoring.md`) told operators the opposite of
  what now happens.** It said an interrupted `weir-ctl dl requeue` would be
  deduplicated downstream by the HTTP sink's idempotency key. That was true of
  the pre-2.0.3 `sha256(payload)` key. Since 2.0.3 the key is derived from the
  record's WAB coordinate, and `dl requeue` re-pushes records into a *new*
  segment — so a re-run now presents new keys and delivers duplicates. This is
  the intended trade (delivery is at-least-once; the old behaviour silently
  dropped distinct records), and it is now recorded under 2.0.3 as well.

- **Operator docs still told readers to build from source for mTLS.**
  `docs/operations/configuration.md`, `docs/operations/tcp-mtls.md`,
  `docs/security/container.md` and the monitoring stack all predated 2.0.3
  shipping `--features tls` in the release binaries and the Docker image.

- **The threat model overstated the cost of a memory-amplification attack.** Its
  "aggregate memory" row described a ceiling reachable only by streaming real
  data; before 2.0.3 a client could reserve it for free by lying in the header.
  It now describes the two-phase allocation and the actual
  free-of-data-transfer floor.

- **`CONTRIBUTING.md`'s pre-PR gate claimed to be "exactly what CI enforces"**
  and was missing the `conformance` and `drain` jobs. It also now warns that
  `cargo deny` reads a *cached* crates.io index, so a local pass can precede a
  CI failure on a newly-yanked crate — which happened on PR #29.

- **The client's platform support was documented backwards** in `README.md`,
  `docs/getting-started/quickstart.md`, `docs/getting-started/install.md` and
  `CONTRIBUTING.md`, all of which still said Windows had no usable client. 2.0.3
  made the TCP + mutual-TLS transport build on Windows; only
  `WeirClient::connect`, the Unix-socket constructor, is Unix-only. The Windows
  *server* binary remains a non-functional stub.

### Added

- `drain` CI results are retained as a 30-day build artifact.
  `docs/benchmarks/drain-throughput.md` and `docs/benchmarks/environments.md`
  now state the tracking gap plainly: delivery numbers reach neither
  `latest.md` nor `history.md`, so a gradual regression would go unnoticed.
  Closing that means teaching `deploy/avg_benchmarks.py` about scenarios with no
  deadline suffix; deliberately left as its own change.

---

## [2.0.3] - 2026-09-02

**Every item below was found by an internal audit of the 2.0.1 tree — none was
reported by a user.** Two are defects a user would have hit; two are hardening;
one is a measurement the project had never taken.

*(2.0.2 was never released; this branch carried all five gaps together.)*

### Fixed

- **Published binaries and the Docker image had no network ingest listener.**
  The TCP+mTLS listener is behind the non-default `tls` feature, and neither
  `release.yml` nor the Dockerfile passed `--features tls`. Every release
  artifact and every published image was therefore Unix-socket-only, while the
  docs described a TCP+mTLS ingest path they could not open — in a container,
  not a degraded mode but a useless one, since the socket lives inside the
  container's filesystem. Both build paths now pass the feature, and CI and the
  release job run the binary they are about to upload to prove the listener is
  compiled in.

  Windows is excluded deliberately: `mod socket` is `#[cfg(unix)]`, so the
  listener layer does not exist there and `tls` has nothing to switch on. That
  also means `--features tls` on Windows did not merely do nothing — it named
  `crate::socket` and failed to compile. All four sites are now gated
  `all(unix, feature = "tls")`, and the `tcp_bind` config guard was tightened to
  match so it cannot accept a listener the binary has no way to run.

- **Two distinct records carrying identical bytes were given the same
  `Idempotency-Key`.** The per-record key was `sha256(payload)` and nothing
  else, so a producer emitting repetitive records — a heartbeat, a status ping,
  any fixed-shape event — handed the endpoint one key for many events, and a
  correctly-implemented idempotent endpoint kept the first and dropped the rest.
  weir acked them and wrote them to disk; they were then discarded downstream by
  weir's own header.

  Fixed with a **new value rather than a changed one**, because a retry token
  must be *stable* across a re-send while an idempotency key must be *unique*
  across records, and one digest cannot be both. See **Added** below.
  `DedupToken` is untouched and its 1.x compatibility pin still passes.

  **Operator-visible consequence.** Because the key is now derived from where a
  record sits in the WAB, it no longer deduplicates across a
  `weir-ctl dl requeue`: a requeue re-pushes records through the socket, so they
  land in a new segment and present a new key. Previously — keyed on payload
  bytes alone — an interrupted requeue re-run happened to be deduplicated
  downstream. The drain's own retry of a segment is unaffected and still
  deduplicates, because it re-reads the same coordinate.

  This is the intended trade, not a regression: delivery is documented
  at-least-once, so a duplicate is within contract, whereas the old behaviour
  silently *dropped* distinct records, which never was. `docs/monitoring.md`'s
  dead-letter runbook has been corrected — it previously told operators the
  opposite.

- **A client could reserve 16 MiB per connection by lying in its header.** The
  payload buffer was allocated from the client-declared length before any body
  byte arrived, so N connections each declaring the maximum reserved
  `N × 16 MiB` — bounded by the connection semaphore, but at a figure nobody
  chose. A bounded first slice is now allocated and the remainder reserved only
  once the client has delivered it; the read timeout is unchanged, so a slow
  peer faces exactly the deadline it did before.

### Added

- **`weir_sink_sdk::RecordId`** — a per-record identity that mixes the record's
  WAB coordinate (segment file name plus index within it) into the digest, so
  identical bytes at different coordinates are different ids while a re-read of
  the same record is the same id. The HTTP sink's per-record mode now keys on
  it. A batch built without ids falls back to the payload digest, so existing
  sink-author tests are unaffected.

- **`SinkBatch::with_record_ids`, `SinkBatch::record_ids`,
  `SinkBatch::into_records_with_ids`** — additive; `SinkBatch::new` still builds
  a batch carrying no ids.

- **`weir_client::DefaultTransport`** — the transport `WeirClient` uses when no
  type parameter is given. Still `UnixStream` on Unix, so `WeirClient` means
  exactly what it always did.

- **A delivery-side load suite** (`tests/load_drain.rs`) and its baseline
  (`docs/benchmarks/drain-throughput.md`). Every one of the fifteen existing
  load scenarios measures ingest; nothing measured how fast the buffer empties,
  which for a write buffer is the half that decides whether it ever does. First
  numbers: NDJSON 7,457 rec/s, per-record 5,961 rec/s, 5,130 rec/s against a
  1 ms sink. NDJSON's advantage is ~1.25×, not the order of magnitude its
  framing implies — against a loopback mock there is little per-request overhead
  for batching to remove. The suite also asserts that no record is lost between
  the WAB and the sink across a sink outage.

### Dependencies

- `mysql_async` 0.37.0 → **0.37.1**. 0.37.0 was **yanked upstream** on
  2026-09-01; `deny.toml` sets `yanked = "deny"`, so this is a hard CI failure
  that appeared with no local change. `arc-swap` 1.9.1 → **1.9.2** because
  mysql_async 0.37.1 requires it — bumping either alone does not resolve.
  Lockfile only; no manifest requirement changed.

### Changed

- **The mTLS client now builds on Windows.** `weir-client`'s `tls` module uses
  `TcpStream` and rustls and contains no Unix-only API, but was gated
  `#[cfg(all(unix, feature = "tls"))]` because it imports `ClientError` and
  `WeirClient`, which lived in the `#[cfg(unix)]` `unix` module. Those types
  moved to a transport-agnostic `client` module; `unix` keeps only the
  `UnixStream` constructors. `tls` is now gated on the feature alone, and CI
  builds `weir-client --features tls` on every target in the matrix.

  No existing signature changes. Half of "weir is Rust-only and Unix-only" was
  a file in the wrong place.

## [2.0.1] - 2026-09-01

**Patch release. Every item below was found by an internal audit of the 2.0.0
tree — none was reported by a user.** Six are silent-failure fixes on the
ingest → WAB → ack → drain path; one is a demo/conformance-suite defect with
no effect on the wire format itself. If you have not seen the symptoms
described below, you were most likely not affected; read each entry's
trigger condition to check. Sections below cover a new detection-only
addition and one operator-facing timing change, called out separately.

### Fixed

- **A crash could silently destroy records the daemon had already acked as
  durable.** Recovery treated *every* zero length-prefix (the sentinel the
  writer emits only at a genuine partial seal) as the end of the segment,
  truncated the file there with no quarantine, and rewrote the footer's
  record count to match the truncated prefix — which is exactly what let the
  drain's record-count cross-check pass over the loss without noticing, and
  the only log output was an INFO line ("found sentinel during recovery —
  file was partially sealed") indistinguishable from the ordinary case.
  Recovery now decides the question on the tail's *content*, not its size: a
  genuine seal writes exactly the sentinel followed by a 32-byte footer whose
  `record_count`, `data_bytes`, and `file_crc32` describe precisely the records
  just replayed, so only two shapes are accepted as a real partial seal — no
  trailing bytes at all (a crash between the sentinel and the footer), or
  exactly a footer that cross-checks against the replay (a crash between the
  seal's fsync and its rename). Every other tail — unparseable, footer-sized
  but contradicting the replay, or too long to be a footer — is treated as
  corruption: the whole original segment is copied to `quarantine/` for
  forensics and logged at ERROR, and only the valid prefix in front of the
  sentinel is sealed for delivery. Nothing is truncated away unseen. **Check:**
  if you ever saw the "found sentinel..." INFO log after an unclean shutdown,
  on a segment that also lost acked records, you were affected.

- **`wab_compression = "zstd"` deployments only: an oversized-but-legal
  record, acked durable, could vanish on the very next crash.** The writer
  bounds a stored record at `compress_bound(16 MiB)` (~16,843,025 bytes)
  when zstd is enabled, but recovery checked every record — regardless of
  compression — against the flat, uncompressed cap of 16,777,216 bytes.
  zstd applied to already-incompressible data can produce output a few
  hundred bytes over that flat cap while staying well under the writer's
  real limit, so such a record would be written, fsynced, and acked `true`
  — and then the next crash recovery would call it corrupt and truncate it,
  along with every acked record behind it in the segment. Recovery now
  derives its cap from the segment's own compression flag, the same way the
  writer does. **Check:** this can only have bitten deployments running
  `wab_compression = "zstd"` with records near the 16 MiB ceiling.

- **A failed `fsync` could leave the very next batch acked `true` over a
  hole.** `ShardWriter::fsync_current` left the segment marked active after
  a failed sync. On Linux, a writeback error is reported once per file
  descriptor and the kernel then discards the failed dirty pages as clean —
  so the *next* `fsync` on that same handle reports success even though nothing
  new reached disk under it, and the batch that follows the failure would be
  acked `true` over data that was never durably written. The failing batch
  itself was, and still is, correctly nacked — this only affects the batch
  immediately after it. The segment is now retired on any fsync failure,
  matching the daemon's existing behavior for a failed write. **Trade-off, and
  it is a real one:** retiring the segment leaves it on disk as an unsealed
  `.wab`, and nothing at runtime rescans those — only crash recovery, at
  startup, does. So any already-acked, already-fsynced records still in that
  segment (up to `wab_segment_max_bytes`, 256 MiB by default) are **stranded
  until the daemon is restarted**, where before the fix they would have rotated
  into delivery. Stranded is strictly better than false-acked — no ack is
  falsified and nothing is lost, delivery is deferred — but it is a deferral,
  not a no-op: after an fsync failure, clear the storage fault and restart the
  daemon to release the segment. The ERROR log at the failure says so.
  **Check:** this requires an underlying storage fault (a real writeback error)
  to trigger at all; if your disks and filesystem have been healthy, you were
  not exposed.

- **A drain respawn after a panic could leave already-queued work stranded
  until the next process restart, while health metrics read fine.** A panic
  in the drain (a sink bug, a corrupt segment, the dead-letter failure below,
  …) is caught and the drain thread is respawned automatically — but the
  respawn never rescanned disk, so any segment that was sitting in the
  drain's in-memory backlog at panic time waited for a full process restart
  to be delivered, even though `weir_drain_state` reported healthy again
  immediately after the respawn. A respawn now starts in a not-yet-healthy
  state, so its first healthy probe re-queues the backlog from disk instead
  of assuming it is empty. **Check:** relevant only if `weir_drain_panics`
  has ever incremented on your deployment; look for segments that appeared
  stuck until the next restart around the same time.

- **A dead-letter-directory hiccup at drain startup could make the daemon
  accept and ack producers forever while delivering nothing, with no error
  after the first log line.** If opening the dead-letter writer failed when
  the drain (re)started — a transient `ENOENT` racing its own directory scan
  is enough — the drain thread returned normally instead of panicking. The
  supervisor reads a normal return as "the channel closed, shutdown is
  complete," so it neither respawned nor counted a failure: no further log
  output, no metric change, just a daemon that keeps binding its socket and
  acknowledging every producer while nothing is ever delivered. This failure
  now panics like any other drain failure, so it goes through the same
  supervised-respawn path as everything else and — being persistent —
  exhausts the respawn budget and reaches the loud, unmistakable
  "delivery is stopped" error instead. See "Behavioral change" below for the
  timing this introduces. **Check:** if you have ever seen a single
  "drain: failed to open dead-letter writer" log line with no follow-up
  panic or respawn logging after it, you were affected.

- **All five reference conformance clients in `demos/` (Python, Go, C, Java,
  TypeScript) failed the wire-protocol conformance vectors as shipped in
  2.0.0, and nothing in CI caught it.** Two independent causes: the 2.0.0
  wire-vector data renamed the durable tier's label from `Sync` to
  `Durable` and `demos/` was not updated to match, and separately, none of
  the five clients decoded the retired `0x02` byte permissively to the
  durable tier the way `docs/wire_protocol.md` and `weir-core`'s own
  `Durability` type require. This is a demo/reference-client defect only:
  no encoder logic changed, `docs/conformance/wire_v1_vectors.json` has zero
  diff, and the wire format and `weir-client` crate are unaffected. A new
  `conformance` CI job now runs the Rust vectors plus all five client suites
  on every change, so a regression like this cannot ship unnoticed again.
  **Check:** only affects anyone who copied one of the `demos/` reference
  clients as a starting point for their own producer; the published
  `weir-client` crate was never affected.

### Detection added, not a fix

- **A sink that blocks its thread instead of yielding can wedge the drain
  forever, and until now this was completely invisible.** The drain runs on
  a current-thread tokio runtime, so `tokio::time::timeout` around both
  `commit_timeout` and `health_probe_timeout` can only fire if the wedged
  future actually yields — a sink that blocks the thread (a blocking DB
  driver, `std::fs`, a spin loop) never does, which defeats *both* timeouts
  simultaneously. `drain_state` and `sink_health` freeze at their last
  healthy reading, which also silences the WAB-growth warning, since it
  reads the same frozen gauge. A new heartbeat — bumped at the drain loop's
  head *and* inside its two long deliberate waits (the transient-retry backoff
  and the dead-letter-full block), so that waiting-but-alive still reads as
  alive — is observed independently from the metrics-poll task on the daemon's
  own multi-thread runtime, and a stall past a grace period now logs a warning.
  The warning names what actually happened: a frozen heartbeat while
  `drain_state` still reports a live state is reported as a wedge, while a
  frozen heartbeat alongside `drain_state{stopped}` is reported as a drain that
  has *exited* (respawn budget exhausted, or shutdown) — the operator is told to
  restart rather than sent hunting a blocked sink call that does not exist.
  **This does not fix the wedge** — a sink that truly never yields still hangs
  delivery indefinitely; it only gives an operator a signal where previously
  there was none. The real fix is moving sink calls onto a multi-thread runtime,
  which is source-breaking and out of scope for a patch release.

### Behavioral change

- **Reaching `weir_drain_state{state="stopped"}` for a permanently-unusable
  dead-letter directory now takes the full respawn ladder instead of being
  immediate.** This is a direct, intended consequence of the dead-letter fix
  above: since that failure now goes through the same panic-supervision path
  as every other drain failure rather than returning early, it costs up to
  `MAX_DRAIN_RESPAWNS` (10) respawn attempts at `100ms * attempt` backoff
  between them — about 4.5 seconds in the real default — before
  `drain_state` reaches `stopped`. `deploy/systemd/weir-readiness.sh` keys
  its NOT-READY exit specifically on that gauge, so a readiness probe or
  orchestrator health check watching it for this exact scenario should
  expect a bounded ~4.5 s delay rather than an immediate transition. No other
  condition that script checks is affected.

---

## [2.0.0] - 2026-08-31

**This is a major release.** The `Sink` trait changes shape and `Durability`
collapses from three tiers to two. The wire protocol is unaffected, so **no
producer needs recompiling** and no existing deployment's clients are
affected; a downstream Rust crate with an exhaustive `match` over
`Durability`'s old three variants, or over the old `Sink::Record` associated
type, needs a small source change — see Breaking below.

### Breaking

- **The `tier` metric label changed** from `sync`/`batched`/`buffered` to
  `durable`/`buffered`. A panel or alert selecting `tier="sync"` or
  `tier="batched"` returns no data — **silently**: a blank panel, not an
  error. See `docs/monitoring.md`.
- **`Durability` has two tiers, not three.** `Sync` and `Batched` carried the
  same guarantee since both moved to the batch-boundary group fsync. They are
  now one tier, `Durable`. `Durability::Sync` and `Durability::Batched`
  remain as deprecated aliases, so code that *constructs* a tier keeps
  compiling with a warning. An exhaustive `match` over the old three variants
  still compiles too — associated consts are legal match patterns, and
  `Sync`/`Batched`/`Buffered` still cover the value space, so exhaustiveness
  passes — but the `Batched` arm becomes unreachable dead code: an
  `unreachable_patterns` **warning**, not an error. If you dispatched on
  `Sync` vs `Batched` differently, that distinction is now silently gone —
  grep for it rather than relying on the compiler to catch it.
- **The one hard compile error: importing the variant by name.**
  `use weir_core::Durability::Sync;` was legal while `Sync` was an enum
  variant; it is not legal for an associated const, so it is now a hard
  error:
  ```
  error[E0432]: unresolved import `weir_core::Durability::Sync`
    |
    | use weir_core::Durability::Sync;
    |     ^^^^^^^^^^^^^^^^^^^^^^^^^^^ no `Sync` in `durability::Durability`
    |
  help: consider importing this trait instead
    |
  - use weir_core::Durability::Sync;
  + use std::marker::Sync;
  ```
  rustc's suggestion — importing `std::marker::Sync` instead — is unrelated
  and actively misleading; do not take it. `use Durability::{Sync, Batched,
  Buffered};` fails the same way on two of the three names while `Buffered`
  resolves fine, which can make the failure read as two typos rather than an
  API change. Fix: `use weir_core::Durability;` and reference
  `Durability::Durable` at the call site.
- Wire compatibility is **preserved**: `0x02` still decodes to `Durable`, so
  producers built against 1.x keep working. The encoder only ever emits
  `0x01`, and `0x02` is permanently reserved.

### Security

- **Dependency advisories cleared before release.** `h2` updated 0.4.14 -> 0.4.19
  for [RUSTSEC-2026-0258](https://rustsec.org/advisories/RUSTSEC-2026-0258) —
  the crate queued empty HTTP/2 DATA frames without limit, so an undrained
  stream could grow memory unboundedly or panic on length overflow. Low
  severity, and transitive: it reaches `weir-server` only through
  `reqwest -> hyper -> h2`, so it applies to deployments using the HTTP sink.
  `chacha20` moved 0.10.0 -> 0.10.2 off a yanked release. Lockfile only; no
  weir source changed.

### License

- **weir is now licensed under the Apache License 2.0**, changed from MIT. The
  `LICENSE` file carries the canonical Apache-2.0 text and every crate's
  `license` metadata is updated. Apache-2.0 is permissive like MIT and adds an
  explicit patent grant; the one practical consequence to know is that
  **Apache-2.0 is incompatible with GPLv2**, so a GPLv2 project can no longer
  vendor weir (GPLv3 is fine). Releases up to and including 1.3.1 remain
  available under MIT — this change is not retroactive.

### Added

- **The durability tiers are now measured against real power loss, not just
  described.** Every prior durability result came from `kill -9`, which does
  **not** lose the page cache — so the central claim had never met the fault it
  is written for. 6,129 simulated power-loss episodes over 687,712,504
  acknowledged records, injected with `dm-flakey drop_writes` on ext4, with a
  per-episode canary confirming the fault actually fired in every one. Full
  method and results:
  `docs/benchmarks/chaos-phase2/2026-08-28-first-power-loss-measurement.md`.

  - **`Durable` lost nothing across 5,311 power cuts** (42,814,591 acked
    records, 24 hours). No I1 violation, no I2 leak, and the WAB was completely
    empty at shutdown — nothing quarantined, unconfirmed, or dead-lettered,
    because it has already `fdatasync`ed everything it acknowledged. Stated as
    a bound rather than proof: this puts the per-episode violation rate under
    ~0.06% at 95% confidence, on one machine, one filesystem, one kernel.

  - **`Buffered`'s exposure now has a number.** Loss is *uniformly distributed*
    between zero and one writeback interval — mean and standard deviation both
    land within 2% of a uniform distribution's `max/2` and `max/√12`. On the
    reference hardware at ~72,000 records/s that is a **ceiling of 1.76 seconds
    of acknowledged writes**, median 0.89 s. The ceiling, not the median, is
    the number to size risk against. What generalises is the shape: one
    writeback interval of your throughput, which does not grow with uptime or
    queue depth.

- **`wab_compression = "zstd"` roughly triples `Buffered`'s power-loss
  exposure.** Correctness is unaffected — zero violations, and recovery parses
  a torn zstd frame as reliably as a torn plain record — but the loss
  distribution stops being uniform and becomes **bimodal**, with the ceiling
  rising from 124,897 records (~1.8 s) to 449,876 (~5.7 s) in a 40-episode
  controlled comparison. Compression packs more records behind each unflushed
  byte, so a cut that catches the larger unit takes proportionally more with
  it. Treat the multiplier as indicative: the load generator's payload is far
  more compressible than real data, so the mechanism is demonstrated and its
  magnitude on a realistic workload is not. `Durable` is unaffected either way.

- **`weir-sink-sdk` — `SinkBatch` and `DedupToken`.** Every sink now receives a
  content-derived, batch-scoped idempotency handle alongside its records:
  `sha256(len(p₀) ++ p₀ ++ …)` with 8-byte little-endian length prefixes, in
  delivery order. The length prefix is load-bearing — without it `["ab","c"]`
  and `["a","bc"]` collide, and a dedup-capable sink would drop the second as a
  duplicate. `DedupToken::to_prefixed_hex()` yields the `sha256:<hex>` form an
  HTTP `Idempotency-Key` wants.

  The digest is byte-identical to the token 1.x's ClickHouse sink computed
  privately, pinned by known-answer vectors in **both** crates (two deliberately
  independent copies, so editing one alone turns the build red). **The guarantee
  holds only while `sink_max_batch_size` is stable** — changing it across a
  restart re-splits replayed segments into differently sized batches whose
  tokens will not match.

- **`wab_max_bytes` — a soft cap on live WAB bytes, off by default.** Until now
  the WAB was unbounded: when the drain gave up, its own log said *"delivery is
  stopped and the WAB will accumulate on disk until restart"* — while producers
  kept receiving successful acks. Every acked record really was on disk, so this
  was never a false ack, but it was its nearest neighbour: a disk filling behind
  a green light.

  Over the cap, pushes are Nacked with `NackReason::InternalError` — the
  existing byte, not a new one. That is deliberate: the client treats
  `InternalError` as recoverable but an unknown Nack reason as fatal, so a new
  byte would make every client built before it tear down and reconnect precisely
  when the daemon is already under strain. The cost is that cap rejections share
  a reason byte with queue saturation; `weir_wab_cap_rejections_total`
  distinguishes them.

  **It is a soft high-water mark.** The value is refreshed every 5 seconds, so
  the WAB can overshoot by up to 5 seconds of peak ingest — leave headroom.

  **Size it against `shard_count`, not against one segment.** Validation
  requires `wab_max_bytes / 10 * 9 > shard_count * wab_segment_max_bytes` and
  names the minimum it would accept. Below that bound the cap can never release
  itself: each shard's *open* active segment counts toward the cap but seals only
  on a write that crosses `wab_segment_max_bytes`, so once the cap rejects, no
  write happens, nothing seals, nothing drains, and live bytes never fall back
  under the resume line — ingest stays wedged until restart even with a healthy
  sink. `wab_segment_max_age_secs > 0` (idle-seal) is worth enabling alongside it.

  Because it defaults to off, the daemon also **warns when the WAB is growing
  while the sink is unhealthy and no cap is set**, rate-limited to once every 5
  minutes. That warning deliberately does not fire under a healthy drain, where
  sustained growth is just a fast producer.

- **`weir_drain_state{state="stopped"}` — a new value in an existing one-hot
  gauge family.** The drain supervisor previously left `weir_drain_state` and
  `weir_sink_health` reading *draining* and *healthy* after it exited for good,
  because both are written only by the drain thread itself. An operator scraping
  a daemon whose drain had given up saw a green dashboard over a WAB filling the
  disk. The supervisor now sets `stopped` on every exit path — clean shutdown,
  respawn budget exhausted, and the dead-letter writer failing to open — and it
  is terminal: nothing is delivered until the daemon restarts.
  `weir_sink_health` is deliberately left where it was, because once nobody is
  probing the sink its health is unknown rather than down — which also means
  **that gauge is not trustworthy while `stopped` is set.** The shipped
  `WeirDrainStopped` alert rule, the Grafana drain-state panels, and
  `weir-readiness.sh` all know about the new value; a dashboard pinned from an
  earlier release will render it as an unmapped `3`.

- **Quarantined records are reachable again.** When crash recovery meets
  mid-file corruption it seals and delivers the valid prefix, then copies the
  whole segment to `quarantine/` — precisely because acked records may sit
  *after* the corrupt one. Those records exist nowhere else, and until now
  nothing could read them: `weir-ctl` had no quarantine command at all, and the
  only quarantine metrics were per-process counters that vanished on restart.

  New `weir-ctl quarantine list | inspect | requeue`, built on a new
  `weir-wab::RecoveryReader` that continues past a corrupt record instead of
  stopping at it. It never fabricates records: a declared length above the
  stored cap, or a run of consecutive verification failures, ends the read
  (`Desynced`) rather than guessing where the next record begins — and
  `requeue` never deletes a segment that desynced, however many records it
  recovered first, because the unread bytes past that point might still hold
  data.

  `requeue` **does** re-send records that already reached the sink — the
  delivered prefix and the preserved tail live in the same file — so the dry
  run prints that count before you pass `--yes`. A dedup-capable sink will not
  filter them either: the dedup token covers a batch's contents *and* its
  boundaries, and a requeue re-batches. A segment that yields no recoverable
  records is also left in place rather than deleted. See
  `docs/operations/quarantine-recovery.md` for the full triage procedure.

  Also adds `weir_quarantine_bytes_on_disk` (a gauge, so it survives a
  restart — the one signal that moves on every quarantine event) and
  `weir_recovery_segments_failed_total`, for the recovery arm that previously
  only logged.

### Changed

- **BREAKING — the `Sink` trait is reshaped.** `commit` takes a `SinkBatch`
  instead of `Vec<Self::Record>`, and **`SinkRecord` / `Sink::Record` are
  removed** — records are `Payload`, as every implementation that ever existed
  already assumed. `CommitResult` loses its type parameter accordingly.
  Migrating a sink written against 1.x is one deleted line and one added line:

  ```rust
  impl Sink for MySink {
  -   type Record = Payload;
      type Error = MyError;
      async fn commit(&self, batch: SinkBatch) -> Result<CommitResult, MyError> {
  +       let batch = batch.into_records();
          // ... the rest of your 1.x body, unchanged
  ```

  A sink whose downstream can deduplicate should instead read
  `batch.dedup_token()`. Dropping the associated type also removes a per-batch
  allocation and clone in the drain: `map(S::Record::from_payload)` was the
  identity in every implementation, and the dead-letter path's matching
  `into_payload` is gone with it. It also removes a real footgun — the two
  dead-letter paths recovered bytes differently, so a non-byte-preserving
  `from_payload`/`into_payload` round-trip made them disagree.

- **BREAKING (behaviour) — the HTTP sink's ndjson `Idempotency-Key` changed
  value.** It was `sha256:<hex>` of the joined NDJSON request body; it is now
  the batch dedup token, `sha256:<hex>` of the length-delimited payloads. The
  header is still present and still `sha256:`-prefixed, but **an endpoint
  deduplicating on the old key will not recognise a retry that spans the
  upgrade** — a batch in flight across the upgrade can be delivered twice.
  Per-record mode is unchanged: it still sends a per-record key, since a batch
  token means nothing there.

- **WAB format v2 and opt-in zstd compression.** Header byte `[5]`, reserved and
  zero since v1, becomes a flags byte; bit 0 means every record in the segment is
  a zstd frame. Record framing, the sentinel, the footer and the `.confirmed`
  sidecar are byte-for-byte unchanged, and the per-record CRC still covers the
  **stored** bytes — so recovery, `verify_sealed_segment` and the footer
  cross-check need no compression awareness, and decompression happens in exactly
  one place. Two new config knobs: `wab_compression` (`none` | `zstd`) and
  `wab_compression_level` (`1..=19`).

  **Off by default, and that keeps rollback free.** With `wab_compression = none`
  a 2.0 daemon writes v1 segments byte-identical to 1.x, so upgrading and rolling
  back is a non-event. Enabling compression is the one-way door: a 1.x reader
  refuses a v2 segment with `InvalidData`, which the drain preserves for retry
  and recovery quarantines — data is stranded and loud, never lost and quiet.

  **The benefit is capacity, not latency — and it is smaller than it sounds.**
  At weir's batch sizes the fsync floor is per-call rather than per-byte, and
  zstd adds CPU *in front of* the fsync: measured `p50` ack latency rose 3.0% /
  4.3% / 4.0% across the sync, batched and buffered load scenarios. What it buys
  is WAB headroom during a sink outage. But each record is framed independently,
  so there is **no cross-record dictionary** and the ratio depends entirely on
  redundancy within a single record. Measured at level 1: a 5-byte payload
  *expands* to 14 bytes (0.36×), a 106-byte log line is unchanged (1.00×), a
  122-byte JSON event reaches 1.08×, and only at 691 bytes of nested JSON does it
  reach 5.01×. **Below roughly 200 bytes per record, leave it off.**
  `weir_wab_record_logical_bytes_total` / `weir_wab_record_stored_bytes_total`
  gives the live ratio.

- **BREAKING — `weir-wab`: `FORMAT_VERSION` is removed.** It meant both "the
  version we write" and "the version we accept" and can no longer mean both. Use
  `FORMAT_VERSION_V1`, `FORMAT_VERSION_V2`, or `FORMAT_VERSION_MAX_SUPPORTED`;
  there is deliberately no "version we write" constant, because that is now a
  function of config. `build_segment_header` takes a `Compression` argument,
  `SegmentHeaderMeta` gains a `compression` field and is now `#[non_exhaustive]`,
  and `SegmentFooterMeta::data_bytes` is documented as **stored** bytes
  (post-compression in a v2 segment).

- **`ClickHouseSink` uses the shared token** instead of its own private
  `dedup_token`. `insert_deduplication_token` is byte-for-byte unchanged, so a
  ClickHouse deployment deduplicates correctly across the upgrade. The wire test
  previously asserted only that the parameter was *present*; it now asserts its
  value, so a changed digest cannot pass unnoticed.

---

Defects found by the chaos fault-injection harness (`chaos/`) on its first live
run — 20 episodes, 20 `kill -9`s, 86 replayed segments. No data-loss defects;
both are observability / behaviour-under-shutdown fixes.

### Fixed

- **`weir_wab_segments_total{state="sealed"}` now counts crash-recovery seals.**
  Recovery finalises an unsealed `.wab` (sentinel + footer + fsync), renames it
  to `.wab.sealed` and hands it to the drain — a real `open → sealed` transition
  — but never incremented the counter, while the drain's confirm always
  incremented `state="confirmed"`. The family was therefore **non-conserving
  across a restart**: `confirmed` ran permanently ahead of `sealed` by one
  segment per shard for the whole life of the process, so the obvious backlog
  alert ("`sealed − confirmed` is growing ⇒ the drain is falling behind") gave a
  permanently wrong answer after the first crash. The increment sits after the
  rename + parent fsync, so only a segment that really became a `.wab.sealed` is
  counted: a quarantined segment (bad header, failed quarantine copy) is not,
  and a mid-file-corrupt segment counts **both** `quarantined` (the preserved
  forensic copy) and `sealed` (the truncated valid prefix, which is still
  delivered). Segments sealed by an *earlier* process and merely replayed at
  startup are still **not** counted — a replay is not a transition — so the
  family remains per-process; `docs/monitoring.md` now states that caveat
  explicitly and points at `weir_wab_bytes_on_disk` / `weir-ctl segments` for
  the live backlog.

### Reliability

- **Shutdown no longer burns the whole sink-retry budget with zero delay.**
  During a transient-error retry the drain consumes its backoff by polling the
  drain channel, and on `Disconnected` — which is how it learns of shutdown — it
  stopped waiting entirely. The effect the harness measured: at shutdown all
  `sink_max_retries` attempts for a segment fired back-to-back and the segment
  was then logged as stranded — four segments burned their whole budget in
  **0.4 ms** between them. A unit test reproduces it independently: with a 5 s
  base delay the entire retry episode took **3.2 ms**. Attempts that close
  together against a sink needing milliseconds to answer fail identically for
  the same reason, so the budget bought one effective attempt, not three, and
  forced a strand a brief delay might have avoided.

  The shutdown wait is now **clamped to 250 ms** rather than eliminated, so each
  retry is an independent sample, drawn from a **1 s total budget** per process
  so the added time cannot compound across segments or resume cycles. Worst case
  this adds 1 s to shutdown — small against the per-attempt
  `sink_commit_timeout_secs` (default 30 s) the shutdown path already tolerates
  — and at the default `sink_retry_base_delay_ms` of 100 the clamp barely bites
  (100/200/400 ms → 100/200/250 ms). Not a data-loss fix either way: a stranded
  segment stays on disk and is replayed on the next start.

  **Side effect worth knowing:** because a shutdown retry episode can now outlast
  `health_poll_interval`, a segment that strands during shutdown may be picked up
  by the stranded-segment auto-resume and *delivered* before the daemon exits,
  where previously it was always left for the next start. That is a better
  outcome (fewer segments deferred to restart) and it is bounded — once the
  1 s budget is spent, retries fire immediately again exactly as before.

### Testing

- **Five chaos soaks across three venues and two architectures:
  100,606,180 acked records over 1,226 `kill -9` crashes, zero durability
  violations, zero records excused by the frontier exemption.** Recovery
  truncated exactly 4.000 torn tails per kill in all 1,226. See
  `docs/benchmarks/chaos-soak/2026-08-26-three-venue-comparison.md`.
- Known gap: **power loss remains untested.** Every fault above is a process
  kill, which does not lose the page cache.
- Known gap: **`wab_max_bytes`, announced above, has no chaos coverage.**
  Per the soak doc: *"The WAB cap and growth warning never fired. `nacked = 0`
  in every run and no growth WARN appeared, so neither path executed."*
- Known gap: **the quarantine tooling announced above has no chaos coverage
  either.** Per the soak doc: *"The quarantine path was never entered... The
  quarantine tooling shipped in 2.0 still has no chaos coverage."* `kill -9`
  truncates cleanly; quarantine exists for mid-file corruption, which none of
  these runs produced.
- Known gap: **`Buffered` — the tier this release's headline type change is
  named after — has zero chaos coverage.** Per the soak doc: *"Only the
  `Sync` tier ran. `Buffered` — which by design acks before fsync and
  explicitly does not uphold 'ack ⇒ durable' — has zero chaos coverage.
  `Batched` is today identical to `Sync` in behaviour, so it is covered
  transitively."*
- **The documented pre-PR gate now passes.** `cargo test` had been failing on
  `main` with ~66 spurious `PermissionDenied` errors: `socket::bind_hardened`
  tightens the **process-global** umask to `0o177` around `bind(2)`, and any
  other thread creating a directory in that window gets mode `0o600` — no
  execute bit, so nothing can be created inside it. Explicit mode bits do not
  help; `mkdir(2)` and `open(2)` both mask the requested mode, so
  `WabSegment::create`'s `.mode(0o600)` would land at `0o400`. It also left
  `proptest-regressions/` unwritable, so proptest could not record failing
  seeds. `CONTRIBUTING.md` and CI now run `weir-server`'s bin unit tests with
  `--test-threads=1` (~13 s versus ~1.5 s; the debug load tests dominate the job
  either way). Two source comments claiming the window was harmless — one
  asserting explicit modes escape umask, one asserting startup is
  single-threaded — are corrected, and `docs/security/socket-bind.md` records
  the limitation and what a real fix would have to analyse. No daemon behaviour
  change: the window is unreachable in production because no producer can
  connect before the socket exists.
- **A drain test made flaky by the shutdown-backoff clamp above is now
  deterministic.** `multiple_segments_second_processed_after_first_exhausts_retries`
  asserts a stranded segment is still on disk when the drain exits, justified by
  "the drain never reaches the idle poll" — which the clamp made untrue. Under
  parallel load the retry sleeps overshot the 50 ms health poll, the
  stranded-segment auto-resume delivered the segment, and the assertion failed
  in roughly two runs out of three. The test now pins `health_poll_interval` for
  its own run rather than asserting the pre-clamp outcome; the resume path stays
  covered by `stranded_segment_resumes_when_sink_recovers`.

---

## [1.3.1] - 2026-06-23

Test/CI-robustness patch. **No functional change to any published crate** — the
library and daemon code is byte-identical to 1.3.0.

### Added

- **New `weir-rs` facade crate.** Re-exports the published library crates under
  short module names behind features (`weir_rs::core` always on; `client`,
  `sink-sdk`, `wab`, plus `full` and `tls`), so a consumer can depend on a
  single crate and a single version line. Published as `weir-rs` because the
  bare `weir` name is already taken on crates.io by an unrelated project; the
  import root is `weir_rs`. Purely additive — the six existing crates are
  unchanged (the byte-identical note above still holds), and the daemon
  (`weir-server`) and CLI (`weir-ctl`) remain `cargo install` binaries that are
  intentionally not re-exported.

### Fixed

- **`batch_deadline_timer_keeps_latency_bounded` is no longer flaky.** Its
  per-sample tail assertion (every one of 100 Sync pushes within 5× the batch
  deadline) tripped on a single OS scheduling hiccup on a loaded CI runner.
  Replaced with distribution bounds — median ≤ 2× deadline (the primary
  starvation guard) and **p95** ≤ 5× deadline (the tail, tolerant of jitter
  outliers). A real starvation regression still trips it; transient CI jitter
  no longer does.

---

## [1.3.0] - 2026-06-22

Hardening + test-completeness release from four pre-publication sweeps (three
adversarial bug-hunts plus a per-logic-layer action audit covering all 204
actions on two axes: behavioural test coverage and "the operator cannot
accidentally break their own system"). Two operator-foolproofing guardrails, a
few additive APIs, and ~30 new tests. No wire, on-disk-format, or existing-API
breaks — a clean minor.

### Added

- **weir-core — `From<MessageType> for u8`**, completing the symmetric
  `TryFrom<u8>` ⇄ `From<Self>` pair the other frozen wire enums (`Durability`,
  `NackReason`) already expose.
- **weir-wab — `SegmentVerifyError::FooterMismatch`** (the enum is
  `#[non_exhaustive]`): `verify_sealed_segment` now cross-checks the footer's
  `record_count` / `data_bytes` against the records actually walked — the one
  segment region the whole-file CRC does not cover.
- **`weir_recovery_quarantine_copy_failed_total`** metric — an alertable signal
  that recovery is stuck on a corrupt segment it cannot preserve (see Reliability).
- **weir-core — `NackReason` is now `#[non_exhaustive]`** so promoting a reserved
  reason byte (`0x0A`–`0xFF`) is an additive, not breaking, change.

### Reliability

- **Recovery fails closed on an un-preservable corrupt tail.** When a mid-file
  corrupt segment's quarantine *copy* fails (disk full / read-only mount / inode
  exhaustion), recovery no longer truncates the valid prefix — that discarded any
  acked-durable records sitting after the corruption. It now leaves the segment
  untouched, returns an error (left for manual inspection), and bumps
  `weir_recovery_quarantine_copy_failed_total`, so the crown invariant (an acked
  record is never lost) holds even when preservation is impossible.
- **`tls_handshake_timeout_secs` is range-validated `[1, 300]`.** A `0` (a
  plausible fat-finger) previously made every TLS handshake time out instantly,
  silently rejecting all TCP/mTLS clients while the daemon looked healthy.
- **WAB segment + shard-directory ordering is numeric, not lexicographic** — the
  documented "ascending counter order" held only while every name shared the same
  zero-pad width.
- **weir-ctl `dl requeue` skips a torn / unsealed `.wab.sealed` tail** instead of
  pushing its readable prefix and then deleting the file (which silently dropped
  the torn remainder).
- **Accept loop reaps finished connection handlers** each iteration (the `JoinSet`
  was only drained at shutdown, growing unbounded under many short connections).

### Wire protocol & conformance

- **Canonical decode order is length-before-magic** across the Rust reference and
  all five polyglot demo decoders; the Java decoder's field-parse order was fixed
  to match (`message_type` → `durability` → reserved flags). The conformance suite
  grew to **30 vectors** (`reject_partial_magic_short`,
  `reject_flags_and_unknown_durability`) to pin both precedences. No wire-format
  change — only which rejection tag a malformed frame carries.

### Tests

- **Per-layer action audit** added ~30 tests across all 11 layers, closing the
  coverage + secure-by-design gaps it surfaced: the client mTLS `connect_tls`
  trust boundary (previously zero-coverage), DST mid-batch rotation ack-fate +
  seal-error-during-rotation, client refuse-and-poison on hostile daemon
  responses, sink bearer / basic-auth delivery on the wire, the drain
  commit-timeout-resumes-past-cursor + supervisor give-up paths, recovery
  symlink / format-version trust boundaries, and the config range / zero guards.

### Docs

- Truth-ups: the architecture durability-tier claim (Buffered does **not** uphold
  "ack ⇒ durable"), the README throughput headline, the README→architecture DST
  cross-reference plus a "Deterministic Simulation Testing" section, version-
  agnostic crates.io-publish framing, and the conformance-vector counts across the
  demos.

---

## [1.2.0] - 2026-06-21

Additive operability + ecosystem release from the post-1.1 finalization sweeps: a
public `weir-wab` forensics read surface, machine-readable `weir-ctl --json`, a
Prometheus-label accessor on `NackReason`, a recoverable client-side empty-payload
guard, a Buffered-throughput fix, and a 5-language polyglot demo showcase. All
backward compatible — no wire, on-disk-format, or existing-API breaks (a clean
minor). The new `weir-wab` error enums are `#[non_exhaustive]` so future variants
stay additive.

### Added

- **weir-wab — public forensics read surface.** `verify_sealed_segment` (streamed
  whole-file CRC check) returning `SegmentVerification` / `SegmentVerifyError`;
  `list_segment_files` → `SegmentState` (Active/Sealed/Confirmed); `parse_segment_header`
  / `parse_segment_footer` / `crc32` with `SegmentHeaderMeta` / `SegmentFooterMeta`;
  and `SegmentReader::header()` / `into_inner()` / `get_ref()` / `terminated_cleanly()`.
- **weir-ctl — opt-in `--json`** global flag for machine-readable output on
  `health` / `metrics` / `segments` / `push` / `dl` (human tables stay the default).
- **weir-core — `NackReason::as_metric_label()` / `from_metric_label()`** mapping wire
  reasons to the Prometheus `reason=` labels (the wire byte `0x07` is unchanged).
- **weir-client — `ClientError::EmptyPayload`**, a recoverable local pre-send guard in
  `WeirClient::push` (an empty payload is rejected before any bytes are sent, leaving
  the connection usable, mirroring the oversized-payload guard).
- **demos/ — 5-language polyglot wire clients** (C, Java, TypeScript, Python, Go) built
  from the spec + conformance vectors with no weir-crate dependency, each passing all
  30 conformance vectors, plus per-client subpages in the demo bundle.

### Changed

- **Tier-aware coalesce.** A Buffered-only batch no longer pays the worker's Phase-2
  coalesce window (it has no group-fsync to amortise), restoring single-shard Buffered
  throughput (~8–12× when connections co-locate); per-shard FIFO and durability are
  unchanged.
- **Drain stranded-segment auto-resume** now runs from the `BlockedDeadLetterFull` and
  `RetryingTransient` states as well as `Draining`; a strand→resume reprocesses the
  whole segment (documented whole-segment at-least-once — sinks already dedupe).
- **Demo bundle restyled** to the personal-site "hr2" palette (dark neutral + sky/violet/
  green, Inter + JetBrains Mono).
- **Docs** — protocol/ops/monitoring truth-ups, decoder-tag→Nack-byte table, consumer
  rustdoc + integrating guide, conformance/sink-integration; **publish order corrected to
  `weir-core → weir-wab → weir-sink-sdk → weir-client / weir-server / weir-ctl`**
  (`weir-testkit` is `publish = false`).

### Fixed

- WAB mid-record truncation now surfaces a contextual error (preserving the
  `UnexpectedEof` kind); `verify_sealed_segment` rejects trailing bytes after the footer.
- weir-ctl: a missing wab dir now errors (instead of an empty-OK), `dl requeue`
  skip-semantics documented, `--socket-path` alias made visible, `--json` failures emit a
  JSON error object.
- weir-server: a one-shot warning when the HTTP sink runs unauthenticated, absolute
  socket-path help text, `weir_drain_state` / nack-counter metric truth-ups (nack series
  pre-initialised at 0).
- config: range guards asserted on every bounded scalar knob.

## [1.1.0] - 2026-06-19

Additive operability features, a recovery hardening, and extensive doc truth-ups
from the post-1.0 hands-on usage sweeps (Tier-4 features plus several rounds of
"build a real app against the crates" persona sweeps). All backward compatible —
no wire, on-disk, or API breaks.

### Added

- **Auto-resume for stranded segments** (drain). When the sink exhausts its
  transient-retry budget on a segment, the segment is left durably on disk
  ("stranded"). The drain now re-queues stranded segments automatically when the
  sink health recovers (a down→up edge at the idle health-poll), instead of
  waiting for a daemon restart. New `weir_drain_segments_resumed_total` metric.
- **Configurable sink retry budget** (config). `sink_max_retries` (default 3) and
  `sink_retry_base_delay_ms` (default 100) are now exposed via CLI/env/TOML; they
  were previously hardcoded.
- **HTTP sink NDJSON batch mode** (`sink_http_batch = none | ndjson`, default
  `none`). `ndjson` sends a whole commit batch as one newline-delimited POST
  (`application/x-ndjson`) with a single per-batch `Idempotency-Key` — the
  framing Loki / Elasticsearch `_bulk` ingesters expect — collapsing the
  per-record round-trip cost for sustained forwarding. The default per-record
  mode is unchanged.
- **`weir-ctl dl requeue`** re-submits dead-lettered records back through the
  daemon's socket and deletes each segment once all its records are re-accepted.
  Re-delivery is at-least-once (the HTTP sink's idempotency key dedupes identical
  payloads if a run is interrupted). Defaults to a dry run; `--yes` to apply.
- **New crate `weir-wab`** — the on-disk WAB segment format and `SegmentReader`,
  extracted so `weir-ctl` can read dead-letter segments with the *same* parser
  the daemon uses, without depending on the daemon's async/sink dependency tree.
  `FORMAT_VERSION = 1` is frozen under the SemVer promise above.
- **Client reconnect helpers** — `WeirClient::is_poisoned()` and
  `ClientError::is_recoverable()` let a long-lived or async-bridged producer
  decide when to drop and rebuild a connection without matching the
  `#[non_exhaustive]` `ClientError` enum.
- **`weir-server --version` / `-V`** (previously only `weir-ctl` had it).
- **`weir-wab` re-exports `Payload`** so a `weir-wab`-only consumer can name the
  `SegmentReader` item type without a direct `weir-core` dependency; the
  bad-segment-magic error is now human-readable (ASCII rendering + expected magic).
- **systemd deployment artifacts** (`deploy/systemd/`) — a hardened `weir.service`
  unit, an `EnvironmentFile` secret pattern, and a liveness+readiness probe
  script, for bare-metal / VM operators (the deploy story was previously
  Docker-only).

### Reliability

- **Active-segment crash recovery now quarantines a mid-file-corrupt tail**
  instead of silently truncating it. On a CRC mismatch in the *middle* of a
  recovered active segment (bit-rot, not a torn trailing write), recovery now
  copies the whole segment to `quarantine/`, bumps
  `weir_recovery_segments_quarantined_total`, and logs at ERROR — so acked
  records sitting after the corruption are preserved and surfaced rather than
  silently dropped, symmetric with the sealed-segment drain path. The normal
  torn-tail crash case is unchanged (clean truncate, no quarantine).

### Fixed

- **`docker build` was broken** — the Dockerfile's dependency-stub stage omitted
  the new `weir-wab` workspace member, failing the build; the `weir-wab` stub is
  now included.
- **docker-compose** used a `wget` healthcheck (absent from the
  `ca-certificates`-only runtime image) and did not set
  `WEIR_METRICS_BIND=0.0.0.0`, so the mapped metrics port was unscrapeable from
  the host while the container still reported healthy. Both fixed.
- **systemd readiness probe** compared gauge values as `"1"` while the daemon
  emits `1.0`, so the sink-down / drain-blocked not-ready paths never tripped;
  it also exited 1 silently on a wrong-but-live `/metrics` target. Both fixed.

### Documentation

- Extensive truth-ups from the persona sweeps: an async-producer guide (the
  blocking-`push()`-starves-the-runtime trap + the recommended dedicated-thread
  bridge); accurate `Durability` tier rustdoc (Sync and Batched both
  group-`fdatasync` at the batch boundary before ack); the Windows /
  cross-platform story (`weir-client`'s client type is Unix-only); a
  concurrency-aware tuning note (`shard_count` is non-monotonic, not a throughput
  dial); the transient-strands vs permanent-dead-letters distinction; the
  `weir_sink_health` HEAD-probe lag; and a quarantined-segment recovery recipe.
  The startup `shard_count` advisory no longer claims raising it "can unlock
  additional throughput."

---

## [1.0.0] - 2026-06-15

The 1.0 release. `weir` is now stable: the v1 wire protocol and the public Rust
API are frozen, backed by Semantic Versioning. This release is the culmination of
the post-0.9 hardening arc — four code-review passes, a deterministic-simulation
campaign, and two deliberate freeze passes (wire, then API) — that closed every
known data-loss path and locked the surfaces a 1.0 promises not to break.

The headline is stability, not features. If you built against 0.9, the breaking
changes below are small and mechanical; in exchange, everything you depend on at
1.0 carries a SemVer guarantee.

### Stability

- **Wire protocol v1 is frozen.** The 16-byte frame, message types, durability
  tiers, and Nack reason bytes are fixed. A new
  [language-neutral conformance suite](docs/conformance.md)
  (`docs/conformance/wire_v1_vectors.json`, 26 canonical vectors covering every
  message type, all nine Nack reasons, and every decode-rejection case) lets a
  non-Rust client or daemon prove byte-compatibility. `weir-core`'s own decoder
  is tested against it.
- **Public Rust API is frozen.** `weir-core`, `weir-client`, and `weir-sink-sdk`
  carry the SemVer promise above. The public error enums (`DecodeError`,
  `WeirError`, `ClientError`, `SinkHealth`) and `CommitResult` are
  `#[non_exhaustive]`, so the model can grow post-1.0 without a breaking change.
- **WAB on-disk format is stable** and crash-recovery replays unconfirmed
  segments on restart, as before.

### Breaking

These are the only source-level breaks versus 0.9, all in service of the freeze:

- **`Header::new` drops the `payload_len` argument** — its signature is now
  `Header::new(message_type, durability, flags)`. `Envelope` is the single source
  of truth for the on-wire length, so a header whose declared length disagrees
  with its payload is unrepresentable.
- **`Header` / `Envelope` fields are private**, accessed via methods
  (`header.message_type()`, `envelope.payload()`, …) rather than field access.
- **`Payload` is a newtype** (`struct Payload(Bytes)`) instead of a
  `type Payload = bytes::Bytes` alias. It derefs to `[u8]` and converts from
  `Vec<u8>` / `&[u8]` / `Bytes`, so most call sites are unaffected; its `Debug`
  prints only the length, never the bytes.
- **`CommitResult` is constructed with `CommitResult::new(committed, dead_lettered)`**
  instead of a struct literal (it is now `#[non_exhaustive]`).
- **The wire decoder is stricter:** a nonzero reserved `flags` byte and bytes
  trailing a complete frame are now rejected (`ReservedFlagsSet`,
  `TrailingBytes`) rather than ignored.

### Added

- **Conformance vectors** — `docs/conformance/wire_v1_vectors.json` plus a
  generator and a Rust suite (`cargo test -p weir-core --test conformance`); see
  [docs/conformance.md](docs/conformance.md).
- **Two new Nack reasons** — `UnknownMessage` (0x08) for a CRC-valid header with
  an unknown `message_type`/`durability` (a permanent, connection-closing error,
  distinct from the transient keep-open `InternalError`), and `ReservedFlagsSet`
  (0x09) for a nonzero reserved `flags` byte.
- **Concurrent HTTP sink delivery** — the HTTP sink issues up to
  `sink_http_concurrency` (default 8) per-record POSTs in flight, ordered, while
  keeping per-record idempotency keys and dead-lettering.
- **Client read/write timeouts** — opt-in `set_read_timeout` / `set_write_timeout`
  on the Unix and TLS clients turn a silent stalled-daemon hang into a clean
  error; the client also poisons itself on a desync so a stale frame can never be
  read as the next call's reply.
- **Symmetric `Payload` equality** (`slice == payload` as well as
  `payload == slice`) and crate-root re-exports of the wire `TryFrom` error
  structs (`UnknownMessageType`, `UnknownDurability`, `UnknownNackReason`).

### Reliability

The hardening passes found and fixed several latent **silent data-loss** paths
that could acknowledge or confirm a record that was never durable:

- **Recovery no longer resets the segment counter** after restart — the scan now
  parses the counter from the `seg_NNNNNNNN` prefix across all extensions, so a
  freshly recovered, undrained sealed segment can't be clobbered by the next seal.
- **The drain never confirms-and-deletes a segment whose records weren't
  delivered** — failed dead-letter writes, transient reader-open failures,
  mid-segment read errors (now quarantined), and partial commit results are all
  caught before a segment is reclaimed.
- **The HTTP/SQL/ClickHouse sinks no longer false-ack** — redirects are not
  followed (a redirected POST that returns 2xx is treated as undelivered),
  backpressure (408/429) and 5xx are retried, and 4xx are dead-lettered.
- **A torn write mid-batch can no longer ride another segment's fsync** — acks
  are split by segment fate, surfaced by the deterministic-simulation harness.
- **The drain thread is panic-supervised** (respawn capped at 10), parent
  directories are fsynced after seal/rename, and empty Push payloads (which alias
  the WAB end-of-records sentinel) are rejected at ingest.

### Fixed

- Numerous smaller correctness and robustness fixes across config parsing,
  credential handling (URLs split at the last `@`; passwords redacted from
  `Debug` and build errors), `accept(2)` resource-exhaustion backoff, quarantine
  namespacing across shards, metrics accounting, and `weir-ctl` dead-letter
  handling. Full detail in the git history for the `v1/phase-4-cleanup` branch.

### Changed

- **Drain retry resumes mid-segment** rather than reprocessing already-committed
  sub-batches, so a transient failure partway through a large segment no longer
  re-dead-letters earlier records on retry.

---

## [0.9.0] - 2026-06-14

The consolidation release — everything from the v1 development arc since 0.5.0,
gathered into one publishable cut and the last release before 1.0. Highlights: a
published **Sink SDK** and an **admin CLI** (`weir-ctl`), a **ClickHouse sink**, a
**performance pass** that proved the durable write path is fsync-bound, a
**deterministic simulation-testing (DST) harness** for the WAB that found and
fixed a real durability bug, and a full **observability package** (Grafana +
Prometheus + a turnkey monitoring stack). The public API is expected to be stable
but is not yet frozen — that promise lands at 1.0.

### Added

- **`weir-sink-sdk` crate** — the `Sink` trait and its `SinkError` / `CommitResult`
  contract, extracted into a standalone published crate so downstream authors can
  implement custom sinks without depending on the server internals.
- **`weir-ctl` admin CLI** — a separate binary for operating a running daemon:
  `health`, `push`, and `metrics`; `segments` for per-shard on-disk WAB
  inspection; and `dl` to list/drop entries in the dead-letter store.
- **ClickHouse sink** (feature `clickhouse-sink`, opt-in) — HTTP
  `INSERT … FORMAT RowBinary` batch inserts via reqwest, with a content-derived
  sha256 `insert_deduplication_token` per batch so a crash-replayed byte-identical
  batch is deduplicated by a `Replicated*MergeTree` engine. Reuses `sql_common`
  (identifier validation, password redaction, `SqlSinkError`). Config:
  `sink_type = "clickhouse"`, `sink_clickhouse_{database,table,column}`.
- **Observability package** (`deploy/`) — a Prometheus + Grafana stack you can
  drop in, deliverables-as-config:
  - a Grafana **overview dashboard** (`deploy/grafana/weir-dashboard.json`) — an
    at-a-glance health strip + Ingest / Durability / Drain / System rows;
  - **per-instance dashboards** generated DRY from one panel definition by
    `deploy/grafana/gen-dashboards.py` (latency percentiles + an fsync heatmap,
    per-tier throughput, segment lifecycle, sink/drain detail);
  - **Prometheus alert rules** (`deploy/prometheus/weir-alerts.yml`, 14 rules /
    4 groups, `promtool`-validated), each linking a per-alert runbook in the new
    operator guide `docs/monitoring.md`;
  - a **turnkey `docker compose` demo** (`deploy/monitoring/`) — weir + Prometheus
    + Grafana + load generators — with opt-in `levels` (min/med/high/max usage
    comparison, a dashboard per level) and `chaos` (dead-letter / degraded-sink /
    peer-UID faults) profiles, plus an end-to-end `smoke-test.sh` that runs in CI.
- **Per-stage latency instrumentation** (`bench-trace` feature, off by default,
  Stream A). Records enqueue → worker-flush → flusher → ack stage timings as
  Prometheus histograms (`weir_stage_*_seconds`) so the load suite can attribute
  latency to a pipeline stage. Also widens the latency-percentile samples
  (500 → 2000) with per-run σ, and adds a Sync-tier saturation ramp. Zero cost
  when the feature is off.

### Reliability

- **Deterministic Simulation Testing (DST) harness for the WAB.** The flusher's
  durability path is driven under a virtual clock against a fault-injecting
  segment store, with a causality ledger and an invariant oracle whose central
  assertion is that **an ack is never a false ack** — every record reported
  durable is recoverable. Injectable seams (`SegmentStore`, `BlockingClock`) let
  the sim model fsync errors, torn writes, a crash between sync and rename, ENOSPC
  at shutdown, and flusher panics; a cooperative scheduler (`SimExecutor`) explores
  thread interleavings deterministically. Pinned regression seeds replay in CI and
  any failure prints a `WEIR_DST_SEED=…` reproduction, alongside a random-seed
  sweep.
- **Fixed a false-ack durability bug** surfaced by the DST harness: after a write
  error dropped the active segment mid-batch, the group-fsync could cover the
  wrong segment and ack records that were not actually durable. Records in a
  segment dropped mid-batch are now Nacked, never falsely acked.
- **Drain backstop timeout** around `Sink::commit`, so a sink that hangs forever
  can no longer wedge the drain indefinitely — the commit times out and the
  segment is retried.

### Performance

A performance pass (Phase 3). The headline finding, proven with the new per-stage
instrumentation across a macOS dev box and a real Linux machine: the durable write
path is **fsync-bound** — `fdatasync` is ~89% of Sync latency on NVMe and ~99% on
a SATA SSD. The changes below make the software pipeline leaner and fully
measurable; the fsync floor itself is storage-bound.

- **Bridge-thread removal (Stream B).** The per-shard "bridge" thread that
  converted `Batch` → `WabRecord` is gone; the worker now feeds the WAB flusher
  directly over a single `Batch` channel per shard (the `WabRecord` type was
  removed). One fewer OS thread + channel hop per shard. Per-shard FIFO,
  group-fsync coalescing, panic supervision, and graceful shutdown are unchanged
  and verified.
- **`bytes::Bytes` payload (Stream C).** `Payload` changed from `Vec<u8>` to
  ref-counted `bytes::Bytes`, making payload clones O(1). Eliminates the drain's
  per-batch payload copy in `commit_batch` and the HTTP sink's `to_vec()`. Wire
  and on-disk formats are byte-identical (verified by the codec, crash-recovery,
  and fuzz suites).
- **Vectored WAB writes (Stream D).** `WabSegment::write_record` now issues one
  `writev` instead of three `write_all` syscalls per record — the per-record
  write stage drops ~60%. (`write_all_vectored` is still unstable, so a single
  `write_vectored` + poison-on-short-write is used.) Total latency is fsync-bound
  and unchanged.
- **io_uring evaluated and rejected.** A direct micro-benchmark on Linux showed
  io_uring (batched writes + IO_DRAIN datasync fsync) is never faster than
  `writev`+`fdatasync` for the WAB write+fsync pattern — the cost is the
  storage-bound fsync, which io_uring cannot accelerate (and its ring bookkeeping
  adds overhead). Not pursued; `write_vectored` already captured the portable
  write-syscall win.
- **Adaptive coalesce window (Stream E).** The worker's coalesce window is now
  sized from an exponential moving average (alpha=1/4) of observed fsync
  latency, fed back via a shared lock-free `Arc<AtomicU64>`, clamped to
  [50 µs, 2 ms]. On fast NVMe it converges near the old fixed 200 µs; the
  intended benefit is on slower storage where a fixed window fragments batches.
  (A/B on a SATA SSD shows it is marginal — helps low concurrency, neutral-to-
  slightly-worse at high concurrency.)

### Changed

- **Sinks are now feature-gated** — `http-sink`, `mysql-sink`, `postgres-sink`,
  `clickhouse-sink` (`noop` is always compiled). `default = ["http-sink",
  "mysql-sink", "postgres-sink"]`, so the default daemon build is unchanged;
  library consumers can trim the dependency tree with `default-features = false`.
  Requesting an unbuilt sink via `sink_type` now fails with a clear
  "requires the 'X-sink' feature" error.
- **`worker_count` defaults to `shard_count`** — no idle worker thread when the
  two are left unset.

### Fixed

- The Docker image build now includes the `weir-sink-sdk` and `weir-ctl`
  workspace members (stub manifests + sources) so `cargo build -p weir-server`
  resolves the full workspace.

### Publishing

- crates.io metadata (`keywords`, `categories`, docs.rs config) added to the
  published crates, under the **MIT** license. Publish order:
  `weir-core → weir-sink-sdk → weir-client / weir-server / weir-ctl`;
  `weir-testkit` is `publish = false` (dev-only).

## [0.5.0] - 2026-06-10

### Added

- **TCP listener with mandatory mutual TLS** (`weir-server --features tls`).
  Remote producers across an untrusted network can now connect over TCP using
  rustls (aws-lc-rs provider). Key properties:

  - **Mutual TLS — client cert required.** Every TCP client must present a
    certificate signed by the configured CA (`tls_client_ca_path`). Anonymous
    or cert-less clients are rejected at the TLS handshake. Trust model: CA
    issuance is the gate — issuing a client cert from the CA authorises that
    producer.
  - **Plaintext TCP is never exposed.** Setting `tcp_bind` without a complete
    TLS configuration is a fatal startup error; the daemon never opens a
    cleartext TCP socket.
  - **Concurrent with the Unix socket.** The TCP listener runs alongside the
    existing Unix socket listener and feeds the same pipeline. Both listeners
    share **one** global connection semaphore sized `max_connections`, so the
    total concurrent connections across both transports is bounded by
    `max_connections` (not 2×).
  - **Handshake-slowloris guard.** `tls_handshake_timeout_secs` (default 10s)
    bounds TLS-handshake duration; the connection permit is held across the
    handshake so a flood of stalled TCP connections is bounded by the existing
    connection cap.
  - **Wire protocol unchanged.** TLS wraps the existing weir frame protocol
    byte-for-byte. The on-wire format, CRC checks, payload caps, and frame
    semantics are identical to the Unix socket path.
  - **Default-off.** The feature is behind a `tls` Cargo feature on
    `weir-server` (and `weir-client`). A standard `cargo build` produces a
    Unix-only binary with no TLS code compiled in.

  **New config keys** (all follow the standard CLI > env > TOML > default
  merge order):

  | TOML key | CLI flag | Env var | Default |
  |----------|----------|---------|---------|
  | `tcp_bind` | `--tcp-bind` | `WEIR_TCP_BIND` | none (TCP disabled) |
  | `tls_cert_path` | `--tls-cert` | `WEIR_TLS_CERT` | none (required when `tcp_bind` set) |
  | `tls_key_path` | `--tls-key` | `WEIR_TLS_KEY` | none (required when `tcp_bind` set) |
  | `tls_client_ca_path` | `--tls-client-ca` | `WEIR_TLS_CLIENT_CA` | none (required when `tcp_bind` set) |
  | `tls_handshake_timeout_secs` | `--tls-handshake-timeout-secs` | `WEIR_TLS_HANDSHAKE_TIMEOUT_SECS` | `10` |

  **SIGHUP cert rotation.** `kill -HUP <pid>` reloads the TLS cert, key, and
  CA from the configured paths without dropping active connections. Reload is
  fail-safe: on any error (missing file, invalid PEM) the daemon keeps serving
  the previous TLS configuration, logs an error, and increments
  `weir_tls_config_reloads_total{outcome="failed"}`. A successful reload
  increments `{outcome="ok"}`. **SIGHUP reloads TLS material only** — all
  other configuration stays read-once-at-startup.

  **New metrics** (added by the `tls` feature):

  - `weir_tls_handshake_failures_total{reason}` — reason ∈ {`no_client_cert`,
    `bad_cert`, `timeout`, `other`}.
  - `weir_tls_config_reloads_total{outcome}` — outcome ∈ {`ok`, `failed`}.

- **`WeirClient::connect_tls`** (`weir-client --features tls`). Mutual-TLS
  client connector. `connect_tls(addr, ClientTlsConfig { client_cert,
  client_key, ca_cert, server_name, default_durability })` opens a TLS
  connection to a `weir-server` TCP listener, presenting the client cert and
  validating the server cert against the provided CA. The `server_name` must
  match a SAN in the server certificate.

- **Per-connection durability default** (`weir-client`). `connect_with_default`
  and `ClientTlsConfig.default_durability` set a per-connection fallback
  durability tier. `client.push_default(payload)` uses that tier without
  repeating the argument per-push; `client.set_default_durability(tier)`
  updates it at runtime. Plain `push(payload, tier)` is unchanged.

- **`crates/weir-client/examples/push_tls.rs`** — runnable example of a TLS
  client pushing records to a TCP-enabled daemon.

### Performance

This release ships a focused optimisation pass on the push hot path.
Sandbox numbers (4-core; not CI-bare-metal) across 3-trial medians,
baseline vs after the full series:

| Scenario                | Baseline RPS | After RPS  | Improvement |
|-------------------------|-------------:|-----------:|:-----------:|
| single_thread_buffered  |          732 |     ~5,900 | **8.0×**    |
| single_thread_sync      |          432 |     ~1,150 | **2.7×**    |
| thundering_herd_8       |        2,091 |     ~2,810 | 1.34×       |
| thundering_herd_32      |        1,774 |    ~10,790 | **6.1×**    |
| thundering_herd_64      |        2,643 |    ~19,900 | **7.5×**    |

Sandbox absolute values are lower than the CI bare-metal numbers in
`docs/benchmarks/latest.md` (which were captured before this work);
the *relative* multipliers above are the meaningful signal until CI
republishes on the next merge.

The five commits making up this pass:

- **`perf(connection): try_push fast path + cached Ack/HealthCheck frames`** —
  `handle_push` used to wrap every successful queue push in
  `task::spawn_blocking` so the tokio worker wouldn't stall on a
  potentially-blocking `crossbeam::Sender::send`. But crossbeam's send is
  wait-free when the partition has capacity (the steady-state case under
  normal load). Now: try the non-blocking `try_push` first; only fall
  back to `spawn_blocking + push_timeout` when the partition is genuinely
  full. Separately, the 20-byte `Ack` frame and `HealthCheckResponse`
  frame are entirely constant — memoised once via `OnceLock` so the
  steady-state ack path writes a borrowed `&'static [u8]` instead of
  allocating + CRC-ing + encoding identical bytes per response.
- **`perf(wab): group-fsync Sync records within a batch (was per-record)`** —
  the largest single lever. `flush_batch` used to fsync once per Sync
  record, which made Sync's per-record contract the bottleneck whenever
  multiple producers were hitting the same shard. Sync's contract is
  "fsync before ack" — NOT "fsync syscall per record" — and one fsync at
  the end of the batch covers every record written during it, so the
  contract is upheld with up to `batch_size×` fewer fsyncs under
  concurrent Sync load. Single-producer Sync is unchanged (a serial push
  pattern keeps batch size = 1 per fsync by construction).
- **`perf(worker): eager drain + adaptive coalesce window`** — two
  iterations landed: first a fixed-50 μs window after the wait-free drain
  (un-bounds single-thread RPS from the batch deadline), then an adaptive
  variant that predicts whether to wait by remembering whether the
  previous batch had ≥ 2 records. Bench-validated single_thread_buffered
  improves ~8×; multi-producer batching stays intact thanks to the
  prediction (self-correcting — one bad batch flips the predictor back).
- **`perf(connection): wrap socket reads in BufReader`** — every Push
  used three `read_exact` syscalls (header, payload, CRC) where the
  kernel typically buffers the whole frame from a single client
  `write_all` into one packet. `BufReader` collapses those to one
  syscall in the common case.
- **`chore(profile): release profile uses lto = "fat" + codegen-units = 1`** —
  standard production-release hygiene. Small gain on this codebase
  (the hot path is syscall-bound, which LTO can't optimise) but
  defensible for production-released binaries. `panic = "abort"`
  deliberately NOT enabled — would break the F15 flusher panic
  supervisor (`catch_unwind` requires unwinding panics).

### Changed

- **`Sync` durability now group-fsyncs at the batch boundary** instead of
  per-record. The wire contract (ack ⇒ durable) is unchanged: every Sync
  ack still fires only after a fsync covering that record completes. The
  observable difference is metric-shaped: under concurrent Sync load,
  `weir_wab_fsync_duration_seconds_count` increments slower (records per
  fsync rises from ~1 to up to `batch_size`). Single-producer serial Sync
  is unaffected — the batch only ever holds one record.

### Refactored

- **Shared SQL-sink infrastructure** (`crates/weir-server/src/sink/sql_common.rs`).
  Extracted from the now-near-twin `mysql.rs` and `postgres.rs` modules:
  - `validate_identifier(field, value, max_len)` — strict
    `[A-Za-z_][A-Za-z0-9_]{0,max_len-1}` validation, parametric on
    dialect (MySQL = 64, Postgres = 63). Single source of truth for the
    chokepoint that makes `format!("INSERT INTO {table} ...")` safe;
    drift between the two sinks here would be a SQL-injection vector.
    Per-sink build-error enums adopt a 3-line `From<InvalidIdentifier>`
    impl and supply their own `IDENTIFIER_MAX_LEN` constant.
  - `redact_password(url)` — URL password redaction used by both sinks'
    `Debug` impls. Identical implementation in both, now identical
    type. Drift here would leak credentials into log lines.
  - `SqlSinkError` — the runtime `commit()` error returned by both
    sinks. Same `Transient` / `Permanent` / `Timeout` shape as the old
    per-sink enums. The new enum's variants carry
    `driver: &'static str` so error messages still distinguish
    `"mysql sink transient: …"` from `"postgres sink transient: …"`.
    No external code names the old per-sink error types (the drain
    consumes sinks via `Sink::Error`), so collapsing them was a clean
    rename behind the abstraction.
  - Comprehensive shared test coverage moved here: identifier
    validation including a 16-case injection-attempt sweep, redaction
    of both `mysql://` and `postgres://` URLs, malformed-URL safety,
    URL-encoded password redaction, and driver-tag preservation in
    `SqlSinkError`'s `Display`.

  The driver-specific glue stays per-sink: the `classify` function
  (different `mysql_async::Error` vs `tokio_postgres::Error` shapes),
  the transient-codes table (MySQL error numbers vs Postgres
  SQLSTATEs), the `Sink` trait impl, the SQL-string builder, the
  config struct, the build-error enum's per-driver extras (Postgres'
  `PoolBuild` variant).

  Net production-code delta: −119 LOC across the two sinks, +147 LOC
  in `sql_common`, so +28 LOC; the future-payoff is that the next SQL
  sink (ClickHouse, SQLite, …) lands as ~150 LOC of driver glue
  instead of ~600 LOC of copy-pasted infrastructure.

  321 tests pass (up from 315: 6 new sql_common tests for coverage
  not present in either sink before).

### Added (tests)

- **`postgres_sink_end_to_end` + docker-compose harness for the SQL
  sink integration suite.** The Postgres sink shipped without an
  end-to-end test against a real Postgres (the MySQL sink had one,
  `#[ignore]`-marked); the recent SQL-sink refactor commit
  (`bf5f047`) flagged the docker-compose harness as a "clean
  follow-up." This commit closes both:
  - **`postgres_sink_end_to_end`** (`crates/weir-server/tests/system.rs`)
    mirrors `mysql_sink_end_to_end`: 100 Sync pushes, asserts the
    sink committed all of them and did so with ≥10:1 records-per-commit
    IOPS compression. `#[ignore]`-marked; reads `WEIR_TEST_POSTGRES_URL`.
  - **`deploy/docker/test/docker-compose.yml`** (new) — a separate
    compose file (not entangled with the deployment example at
    `deploy/docker/docker-compose.yml`) that spins up `mysql:8.0` on
    `127.0.0.1:33306` and `postgres:16` on `127.0.0.1:55432` with
    the reference schemas pre-seeded from
    `init-mysql.sql` / `init-postgres.sql`. Healthchecks gate the
    runner script on init-completion.
  - **`deploy/run-sink-integration-tests.sh`** (new) — brings up the
    compose stack, polls each service's `docker compose ps`
    health status (timeout: 120 s per service), exports
    `WEIR_TEST_MYSQL_URL` and `WEIR_TEST_POSTGRES_URL`, runs both
    ignored tests via `cargo test -- --ignored --exact`, tears
    down on exit via `trap`. `RELEASE=1` env var switches to a
    release build (matches CI).
  - **`docs/testing/sink-integration.md`** (new) — operator-facing
    guide: quickstart, what the runner does, manual-setup
    fallback, what's deliberately out of scope (CI wiring,
    TLS-enabled containers).

  CI wiring (a `.github/workflows/sink-integration.yml`) is
  deliberately deferred — adds GitHub Actions service-container
  complexity that deserves its own review. The harness ships
  locally-runnable today.

- **Three drain-pipeline end-to-end tests + extended `MockSink`
  introspection** (`crates/weir-server/src/drain/mod.rs::tests`). The
  existing `MockSink` was canned (returned pre-baked
  `CommitResult`s) and gave tests no way to verify the drain
  actually passed the right payloads through to the sink, or that
  the drain's retry-after handling actually slept the wall-clock
  duration the hint asked for. The mock now captures every
  `commit()` call's timestamp and the committed / dead-lettered
  payloads it reported, with helper methods (`call_timestamps()`,
  `committed_records()`, `dead_lettered_records()`) for test
  introspection. The new tests:

  1. **`mock_captures_show_exact_payloads_pass_through_drain`** —
     three records into the segment, mock returns a 2-committed +
     1-dead-lettered split, asserts the mock's view, the metric
     counts, AND the dead-letter file on disk all agree. Catches
     a regression where the drain duplicates, drops, or reorders
     records between segment-read and sink-commit.
  2. **`drain_waits_retry_after_hint_before_retrying`** — first
     commit returns `MockError::TransientWithRetryAfter(75ms)`,
     second returns Ok; asserts the wall-clock gap between the two
     calls is ≥ 60 ms (well above the 1 ms `fast_config` default,
     allowing for sandbox jitter). The existing `next_retry_delay`
     tests verified the helper's math; this verifies the drain
     loop ACTUALLY USES that math.
  3. **`confirmed_file_only_appears_after_successful_commit_not_during_retries`** —
     three transient failures followed by Ok; asserts the
     `.confirmed` sidecar doesn't appear until the final success.
     Catches a regression where the drain optimistically writes
     `.confirmed` before the sink actually acks.

  Three `MockError` machinery additions: a
  `TransientWithRetryAfter(Duration)` variant, a `SinkError::retry_after`
  impl on `MockError` that returns the Duration, and three
  `Mutex<Vec<...>>` capture fields on `MockSink`. The existing
  tests' canned flow is unchanged.

### Documentation

- **`docs/testing/test-audit.md` refreshed.** Two items the audit
  flagged as STRENGTHEN / RENAME-with-ENOSPC-variant have since been
  implemented in code (the `weir_recovery_records_replayed_total`
  assertion in `wab_data_preserved_across_crash_restart`, and the
  `efbig_returns_nack_not_crash` rename + `enospc_returns_nack_not_crash`
  sibling test). The audit doc still carried the original
  recommendations as if pending; verdicts updated to KEEP and the top
  findings summary now strikes through the closed items. Audit
  remains useful as a record of what was found and what was done.

### Added (tooling)

- **`fuzz/` directory + cargo-fuzz infrastructure for the trust-boundary
  parsers.** Two coverage-guided fuzz targets ship the on-disk and
  on-wire byte parsers — both reach attacker-controlled bytes (the
  WAB confirmed-file is on-disk-trustworthy only as long as the host
  isn't compromised, and the wire envelope decoder reads every byte
  off an unauthenticated socket):
  - **`wab_confirmed`** —
    `weir_server::wab::format::parse_confirmed`. Reached at startup
    by the drain's directory scan and at runtime by confirmation
    writes.
  - **`envelope_parse`** — `weir_core::Envelope::decode`. Every
    connected client gets to feed this function arbitrary bytes.

  Property under test (both targets): never panic on any input.
  Errors are expected for most random inputs; panics are not.

  The existing proptest harness in
  `crates/weir-core/tests/reference_frames.rs` covers the
  *round-trip* direction (encode → decode of valid envelopes
  yields the original); the fuzz targets cover the *inverse*
  (arbitrary input never panics, regardless of whether it
  round-trips).

  **`docs/testing/fuzzing.md`** ships as operator-facing
  documentation: how to install nightly + cargo-fuzz, how to
  invoke each target, how to seed a corpus from existing
  reference frames, and what's deliberately deferred (CI
  integration, the SegmentReader target — see the doc for
  rationale).

  Cargo-fuzz needs nightly Rust, so the fuzz crate lives outside
  the workspace (`fuzz/Cargo.toml` declares its own
  `[workspace]`) and stable users invoking `cargo build` from
  the repo root don't get pulled into nightly.

  A minimal `weir-server` library facade
  (`crates/weir-server/src/lib.rs`) was added to expose the
  format parsers to the fuzz crate without leaking
  internal types. The surface is deliberately narrow — only
  `wab::format` — to keep the production binary's
  `pub(crate)` boundary intact.

### Changed

- **WAB flusher: panic respawn replaces "offline until daemon restart."**
  Previously, a panic inside the flusher loop ran through
  `run_with_panic_supervision` (`crates/weir-server/src/wab/mod.rs:87`)
  which logged + incremented `weir_wab_flusher_panics` and then let
  the thread die. The shard stayed offline (every record routed to it
  Nack-ing) until daemon restart — the CHANGELOG explicitly marked
  respawn as a follow-up.

  Now: the supervisor wraps the body in `catch_unwind` AND a respawn
  loop bounded by `MAX_FLUSHER_RESPAWNS = 10` with linear backoff
  (10 ms × attempt). Channels, paths, and the metrics handle live in
  the outer scope and are cloned for each attempt — crossbeam
  channels share a queue under `Clone`, so in-flight `WabRecord`s
  buffered in the bounded queue survive the panic and the respawned
  flusher drains them in the original order. After 10 unsuccessful
  respawns the shard goes permanently offline (the previous behaviour,
  just delayed by ~0.5 s of attempts) and the final log promotes to
  `error` level.

  Failure-mode hierarchy:
  - Transient panic (rare): logged at `warn`, metric bumped, flusher
    respawns and steady state recovers within a few hundred ms.
  - Deterministic panic (logical bug in the flusher): every respawn
    panics on the same condition, the cap trips, the shard goes
    offline with a single loud `error` log. Identical end state to
    the pre-respawn implementation.

  Tests: `flusher_panic_respawn_recovers_within_cap` exercises the
  recoverable path (3 transient panics, then clean); the existing
  `supervisor_catches_*` tests are adapted to the new body-factory
  shape. New `flusher_panic_loop_caps_out_after_max_respawns` proves
  the loop terminates and that the metric records every attempt.

### Added

- **Postgres sink: TLS support via `?sslmode=require` in the URL.**
  The initial Postgres sink shipped with a `NoTls` connector and the
  CHANGELOG noted TLS as a "planned follow-up via
  `tokio-postgres-rustls`." This commit implements the opt-in:

  - **URL-based opt-in.** `?sslmode=require` triggers
    `tokio-postgres-rustls::MakeRustlsConnect` (webpki-roots bundle,
    aws-lc-rs crypto provider, explicitly selected via
    `ClientConfig::builder_with_provider`). The default
    (`SslMode::Prefer`) and explicit `?sslmode=disable` both keep
    the cleartext path — an upgrade does not silently enable TLS on
    a previously cleartext deployment.
  - **Dep surface.** Three new direct deps:
    `tokio-postgres-rustls = "0.14"` (default-features off,
    `["aws-lc-rs", "webpki-roots"]`), `rustls = "0.23"`,
    `webpki-roots = "1"`. All three are already in the lockfile
    transitively via reqwest / mysql_async; naming them as direct
    deps lets `postgres.rs` construct the `ClientConfig` /
    `RootCertStore` explicitly.
  - **Explicit provider selection.** The workspace pulls both `ring`
    (via reqwest's older default) and `aws-lc-rs` (via the new
    tokio-postgres-rustls feature), which causes rustls's
    auto-detect to panic with "could not determine CryptoProvider."
    `build_tls_connector` uses
    `ClientConfig::builder_with_provider(aws_lc_rs::default_provider())`
    to pick deterministically without touching the process-global
    default, so it's safe to call alongside other rustls users in
    the same binary.
  - **Three new unit tests** in `src/sink/postgres.rs::tests`:
    - `sslmode_require_builds_sink_with_tls_connector` — pins the
      TLS-required build path.
    - `default_sslmode_prefer_does_not_enable_tls_silently` —
      pins the non-breaking default behaviour with an assertion on
      `pg_config.get_ssl_mode() == SslMode::Prefer`.
    - `sslmode_disable_builds_sink_with_no_tls` — pins the
      explicit-disable path.
  - **`docs/operations/configuration.md`** updated: the "TLS is not
    yet supported" section is replaced with the opt-in recipe and
    a sample URL.

  Live TLS handshake testing is deferred to the sink integration
  suite (`deploy/run-sink-integration-tests.sh`) — a future
  follow-up will add a TLS-enabled Postgres variant to the
  compose stack.

### Fixed

- **`weir_wab_segments_total{state="open"}` metric now actually
  increments**
  (`crates/weir-server/src/wab/segment.rs::ShardWriter::ensure_open`).
  The counter has been registered in `metrics/mod.rs` since the
  metric set was introduced but was never wired — the other three
  states (`sealed`, `confirmed`, `quarantined`) bump at their
  respective lifecycle points (`flush_batch`, drain confirmation,
  recovery quarantine) but `open` had no caller. `ShardWriter::new`
  now takes an `Arc<Metrics>`, and `ensure_open` bumps the counter
  every time a new segment file is created. Closes the
  open → sealed → confirmed/quarantined observability gap so
  operators get a complete state-transition count. New unit test
  `open_segment_counter_increments_when_ensure_open_creates_segment`
  pins the wiring.

- **Stale `validate_path` duplication note in
  `docs/architecture.md`.** The doc claimed `validate_path` lived in
  both `src/config/mod.rs` (canonical) and `src/wab/mod.rs` (local
  copy "with a TODO to consolidate"). A grep confirms only the
  canonical version actually exists; the WAB-side copy was removed
  long ago. The doc paragraph has been updated to reflect the
  current single-source-of-truth reality.

- **Stale `TODO(perf)` comment in `tests/load.rs`** removed. It
  listed planned improvement areas (end-to-end latency,
  thundering-herd queue contention, batching efficiency, connection
  setup cost) all of which were addressed by the post-v0.4
  performance pass. Future perf work belongs in the CHANGELOG, not
  inline in the load-test module-doc.

### Added

- **`PostgresSink` — Postgres counterpart to the MySQL sink**
  (`crates/weir-server/src/sink/postgres.rs`). Direct mirror of
  `MySqlSink`'s shape: multi-row INSERT, identifier validation,
  transient/permanent error classification, pooled connections, health
  probe. Replaces MySQL idioms with their Postgres equivalents —
  `ON CONFLICT DO NOTHING` in place of `INSERT IGNORE`, `$N`
  positional parameters in place of `?`, double-quoted identifiers in
  place of backticks, SQLSTATE-based transient classification (`40P01`
  `deadlock_detected`, `55P03` `lock_not_available`, `57014`
  `query_canceled`, `57P01`/`57P02`/`57P03` shutdown family, `23505`
  `unique_violation` under Plain mode only). Driver is `tokio-postgres`
  with a `deadpool-postgres` pool (max 4 connections). New config knobs
  `sink_postgres_table` / `sink_postgres_column` /
  `sink_postgres_insert_mode` mirror the existing MySQL ones; `sink_url`
  carries the `postgres://user:pass@host:5432/db` connection string and
  is required when `sink_type = "postgres"`. 15 unit tests cover
  identifier validation, password redaction, SQL generation in both
  insert modes, and SQLSTATE classification.
  - **TLS deliberately omitted in v1** — the initial sink ships with a
    `NoTls` connector to keep the dependency surface minimal. Cleartext
    is fine on private networks; deployments that need TLS should plumb
    a TLS-terminating proxy in front of the Postgres server. Native TLS
    via `tokio-postgres-rustls` is a planned follow-up.
- **Startup advisory for `shard_count` / `worker_count` vs core count**
  (`crates/weir-server/src/main.rs::advise_agent_count`). On boot the
  daemon compares the configured agent count against
  `recommended_agent_count(cores) = max(2, cores - 2) / 2` and emits a
  `WARN` (if oversubscribed by 2×+) or `INFO` (if under-utilising by 4×+
  on a host with ≥ 4 recommended agents). Advisory only — daemon starts
  normally regardless; operator config wins. Empirical basis is a sweep
  in `tests/load.rs::sweep_agent_count_vs_throughput` (ignored by
  default, run with `--ignored`): on a 4-core sandbox the
  Sync-herd-64 peak sits at `agent_count = 1`, **14% above** the current
  bench-preset default of 4. Two compounding effects: ~2 OS threads per
  agent compete with the tokio runtime once `agent_count ≥ cores`, and
  fewer shards mean each flusher sees more concurrent producers per
  group-fsync (records_per_fsync went from ~7 at 4 agents to ~60 at 1
  agent in the investigation trace). Heuristic validated at 4 cores;
  extrapolates linearly but unproven at higher core counts — labelled
  honestly in the advisory's source comment.
- **`weir-testkit` crate** (`crates/weir-testkit/`, `publish = false`). New
  workspace member that consolidates the test harness previously duplicated
  across `tests/system.rs` and `tests/load.rs`. Exposes a `WeirServer` handle
  + `WeirServerBuilder` covering all the spawn variants (`shard_count`,
  `worker_count`, `batch_size`, `batch_deadline_ms`, `max_connections`,
  `shutdown_timeout_secs`, `log_level`, `extra_config(line)`, `env(k,v)`,
  `wab_dir(path)`, `silence_logs()`, `unsafe pre_exec(closure)`,
  `bench_preset()`), plus `process_lock()` and `free_port()` helpers and
  a `weir_server!(tag)` macro that wires `env!("CARGO_BIN_EXE_weir-server")`
  at the call site. Refactor net: -766 LOC across `system.rs`/`load.rs`,
  +703 LOC in testkit, identical on-disk + on-wire behaviour.
- **`WeirClient::from_stream`** constructor in `crates/weir-client`. Wraps
  an already-connected `UnixStream` instead of opening one via `connect`.
  Used by the new client proptest harness (`UnixStream::pair`) and useful
  in production for callers managing their own connection setup (systemd
  socket activation, pre-authenticated file descriptors). One-liner; no
  behavioural change to `connect`.
- **Property-based tests for `WeirClient` response handling**
  (`crates/weir-client/tests/proptest_client.rs`). 5 tests (3 proptest
  properties × 256 cases + 2 deterministic regressions). Property: arbitrary
  byte sequences from the daemon must never make `push` / `health_check`
  panic. Complements weir-core's existing proptest_envelope.rs which proves
  the decoder is panic-free at the type level.
- **Four more reference frame vectors** in
  `crates/weir-core/tests/reference_frames.rs`: `Nack(VersionMismatch)` with
  the daemon-version byte, `Nack(BadHeaderCrc)`, `HealthCheck`,
  `HealthCheckResponse`. Total reference-frame coverage: 9 byte-exact
  assertions covering every shape the wire protocol defines. Non-Rust
  client implementers can copy any of the `REFERENCE_*` constants verbatim
  into their own test suite.
- **`MySqlSink` — first IOPS-compression sink**
  (`crates/weir-server/src/sink/mysql.rs`). Writes a whole batch with one
  multi-row `INSERT` statement: N records → 1 prepared statement → 1
  server-side commit. This is the headline claim weir was extracted to
  deliver; `HttpSink` (one POST per record) was a stepping stone, not the
  destination. Features:
  - `INSERT IGNORE` by default so at-least-once retries are idempotent
    against a `UNIQUE`-constrained target table; opt out via
    `sink_mysql_insert_mode = "plain"`.
  - Connection URL read from env (`WEIR_SINK_URL`), redacted from `Debug`,
    never sourced from the TOML file. rustls-only TLS (no system OpenSSL).
  - Table/column identifiers validated to
    `[A-Za-z_][A-Za-z0-9_]{0,63}` at build time — single source of truth,
    zero SQL-injection surface via configuration.
  - Conservative transient/permanent classification (1205/1213/1290/1317
    transient; 1062 transient in `plain` mode only; everything else
    permanent and dead-lettered with the server-supplied message).
  - Per-query timeout, surfaced as its own `MySqlSinkError::Timeout`
    variant so the drain can distinguish "endpoint slow" from "endpoint
    broken".
  - 17 unit tests + an `#[ignore]`'d `mysql_sink_end_to_end` system test
    gated on `WEIR_TEST_MYSQL_URL` (docker-compose recipe in the test
    docstring).
  - Dep cost: `mysql_async 0.34` with `default-features = false +
    ["minimal-rust", "rustls-tls"]`.
- **`compression_ratio_records_per_commit` load-suite scenario**
  (`crates/weir-server/tests/load.rs`). Configures the daemon so segments
  seal under bench load, pushes 5000 records, polls Prometheus until the
  committed counter plateaus, and emits a single BENCH line with the
  literal ratio. Asserts ≥ 10× compression (observed locally: 249×).
- **`wab_segment_max_bytes` config knob**. The WAB segment rotation
  threshold is now configurable end-to-end (CLI / env / TOML); default
  remains 256 MiB. Range 4 KiB – 4 GiB. Required for the compression
  scenario to demonstrate the ratio at bench scale; useful in production
  for storage-constrained deployments and high-volume deployments that
  want to amortise the seal cost over more records.
- **Configuration reference now documents three sinks** (`noop` / `http` /
  `mysql`), with a comparison table, MySQL-specific subsection including
  the recommended schema, error-classification table, and credential
  guidance.
- **System test suite audited** (`docs/testing/test-audit.md`). Per-test
  analysis of all 41 system tests against the "what regression does this
  prevent?" question. Verdicts: KEEP 25 / STRENGTHEN 10 / DELETE 3 /
  RENAME 2 / REWRITE 1.

### Fixed

- **Three HIGH-severity correctness fixes from the post-v0.4 audit.**
  An exploratory audit of the post-v0.4 codebase surfaced three issues
  that the existing test surface didn't catch. All three landed as
  separate commits with verification, fix, unit + integration tests,
  and honest disclosure of trade-offs:

  - **Partial-write corruption (audit F1, `wab/segment.rs`).**
    `WabSegment::write_record` issued three separate `write_all` calls
    (payload_len, crc32, payload); on partial failure (most likely
    ENOSPC mid-record) the OS file offset advanced past stray bytes
    that the in-memory `bytes_written` / `file_crc_hasher` /
    `record_count` accounting never observed. Subsequent records were
    written at the wrong offset over garbage; the segment's
    `file_crc32` footer didn't cover the stray bytes; the drain reader
    stopped at the first invalid record on replay, silently dropping
    every record that came after the partial write. Fix: added
    `poisoned: bool` to `WabSegment`; chained the three `write_all`s
    so any failure trips the flag; `ShardWriter::write_record` now
    drops the active segment on error so the next write opens a fresh
    file with a new counter. The orphaned poisoned file is left on
    disk and re-read at crash recovery up to the first invalid
    record — records written successfully before the failure remain
    drainable.
  - **Unsupervised flusher panics (audit F15, `wab/mod.rs`).**
    `flusher_thread` was spawned without `catch_unwind`. A panic
    (e.g. one of the five `expect("…overflow")` calls in `segment.rs`
    triggering, however unreachable in practice) silently killed the
    thread, dropped its `Receiver<WabRecord>`, and the corresponding
    `Sender` held inside `WabHandle.shard_txs` became a sender-to-
    dead-channel — every subsequent `worker.rs` batch routed to that
    shard was silently swallowed by `.ok()`. Producers saw
    `Nack(InternalError)` for that shard forever, with no metric, no
    tracing log of the underlying cause, no signal to operators that
    one shard was wedged. Fix: new `run_with_panic_supervision`
    helper wraps every flusher in `std::panic::catch_unwind`; on
    panic it logs the payload via `tracing::error!` with the
    `shard_id` and increments a new
    `weir_wab_flusher_panics` counter metric whose help text
    explicitly tells operators "any non-zero value requires attention."
    The shard remains offline until daemon restart (respawn would
    require keeping the receiver outside the panic scope; left as a
    follow-up), but the failure is now observable.
  - **Ordering across concurrent producers on the same shard
    (audit F3, `queue.rs` / `worker.rs` / `socket/connection.rs`).**
    The single MPMC work queue let multiple workers race for items
    destined for the same shard; the workers' independent per-shard
    batch buffers could flush to the shard's flusher channel in
    arbitrary order. Per-producer ordering was always preserved
    (the request/response protocol blocks a producer until the
    previous record is acked, and the ack post-dates the WAB write),
    but cross-producer ordering on a shared shard was undefined.
    `docs/architecture.md`'s unqualified "per-shard record ordering"
    overpromised; the existing
    `per_shard_records_appear_in_submission_order` system test only
    covered single-producer. Fix: replaced the MPMC queue with N
    partitioned sub-channels (one per worker), routed by
    `shard_id % worker_count`. Each shard now lands in exactly one
    worker's partition; partition receivers, intra-shard batch
    buffers, and per-shard flusher channels are all FIFO. New system
    test `concurrent_producers_to_same_shard_preserve_per_producer_order`
    pins the property. Trade-off documented in the
    `Config::worker_count` docstring: with `worker_count >
    shard_count` (e.g. the default `shard_count=1, worker_count=2`)
    excess workers idle; operators should set
    `worker_count == shard_count` for full parallelism.

- **fsync errors are now observable** (audit MED finding,
  `wab/mod.rs::flush_batch`). The two `writer.fsync_current().is_ok()`
  callsites discarded the underlying `io::Error`, leaving operators with
  no signal when the kernel buffered a write but couldn't push it to
  stable storage ("fsyncgate" hazard). Extracted a `fsync_observed`
  helper that emits a `tracing::error!` with `shard_id` + the
  `io::Error` string, and increments a new `weir_wab_fsync_failures`
  counter whose help text explicitly tells operators non-zero values
  are alertable. Behaviour on failure is unchanged (record nacked,
  segment continues); the change is purely observability.

- **`ack_rx.await` is now bounded by `ACK_TIMEOUT` (30s)** (audit LOW
  finding, correctness F5, `socket/connection.rs`). The handler's wait
  on the WAB ack channel was unbounded. A flusher that hadn't panicked
  but was wedged (stuck on a slow fsync, lock contention, kernel I/O
  stall) would never fire its oneshot, and the connection handler
  would sit in `.await` forever — holding a semaphore permit, blocking
  new connections, with no signal to operators. Now wraps the await in
  `tokio::time::timeout`; on elapse the producer receives
  `Nack(InternalError)` and the new `weir_ack_timeout` counter
  increments. `ACK_TIMEOUT` is plumbed through `ConnectionConfig` so
  tests pass tight values (100ms) without mocking the clock. The
  daemon's default 30s shutdown timeout has enough headroom to drain
  ack-timeouts naturally.

- **Graceful shutdown drain** (audit MED finding, correctness F8,
  `socket/mod.rs`). The previous shutdown sequence waited up to
  `shutdown_timeout_secs` for join_set to drain, then
  `join_set.abort_all()`'d whatever remained. Aborted tasks were torn
  down mid-await: a task awaiting `ack_rx` had its oneshot Receiver
  dropped, so even if the flusher subsequently wrote the record, the
  producer never received an ack/nack and could not tell whether the
  push had been durably accepted. Replaced with a `tokio::sync::watch`
  broadcast: every connection handler races its `read_exact` against
  the watch in a biased select, so idle connections exit immediately
  on shutdown signal and active connections complete their current
  request (capped by `ACK_TIMEOUT`) before exiting on the next loop
  iteration. `abort_all` becomes an emergency fallback with its own
  `weir_connections_aborted_at_shutdown` counter. New
  `idle_connection_exits_promptly_on_shutdown` test pins that an idle
  connection exits in <500ms even though `read_timeout` is 30s.

- **`compute_wab_bytes_on_disk` moved to `spawn_blocking`** (audit LOW
  finding, `main.rs`). The 5-second background scanner did `read_dir`
  + `metadata` per entry synchronously on a tokio worker. With many
  shards or many segments per shard, the walk blocked the runtime in
  proportion to segment count. Now wrapped in `tokio::task::spawn_blocking`.

### Security

- **Metrics endpoint defaults to `127.0.0.1`** (audit MED finding,
  `main.rs` + `metrics/server.rs`). Previously bound to `0.0.0.0` and
  was reachable from anything that could route to the daemon's metrics
  port. On multi-tenant hosts that leaked decode-error oracles
  (`weir_records_nack{reason=...}`) and internal sizing
  (`weir_connection_idle_timeout`, `weir_max_payload_bytes`) to the
  LAN. New config knobs: `metrics_bind` (default `127.0.0.1`; set to
  `0.0.0.0` to expose intentionally) and `metrics_max_connections`
  (default 8, range 1-1024). Server holds an `Arc<Semaphore>` and
  `try_acquire_owned`s per connection; cap-exhausted scrapes drop
  immediately rather than queueing.

- **`SO_PEERCRED` check on accept** (audit MED finding,
  `socket/peer.rs` (new) + `socket/mod.rs`). Defense-in-depth on top of
  the socket file's `0o600` mode: if those bits are loosened by
  operator error, or a peer reaches the socket some other way, the
  daemon now refuses the connection unless the peer's effective uid
  matches the daemon's. New `peer_uid_check: bool` config knob
  (default `true`); new `weir_connection_rejected_peer_uid` counter.
  Platform impls in `socket/peer.rs` use Linux's `SO_PEERCRED` →
  `libc::ucred` and macOS's `getpeereid`. Operators with multi-uid
  producer setups can opt out, but the default is the secure one.

- **CRC32 algorithm doc clarifies it's integrity, not authentication**
  (`docs/wire_protocol.md`). One paragraph in the CRC32 section
  explicitly states the algorithm is keyless, anyone with socket
  access can compute a valid CRC for any payload, and the trust
  boundary is the socket file's `0o600` mode — not the CRC.

### Changed

- **Multi-shard routing now actually fans out across connections.** The
  socket-layer accept loop previously hardcoded `shard_id: 0` in every
  `WorkUnit`, so `shard_count > 1` configurations spawned the extra
  flusher threads but funnelled every record into shard 0. The accept
  loop now assigns shard IDs round-robin (`accept_counter %
  shard_count`); each connection is pinned to a single shard for its
  lifetime — no per-record routing decision on the hot path. Single-shard
  deployments are unaffected (counter `% 1` is always 0).
- **System test suite refactored from audit findings**: 3 theatre tests
  deleted (`health_check_on_separate_connection_from_push`,
  `wab_segment_rotation_creates_multiple_segments`,
  `stale_socket_removed_automatically_on_restart`); 2 renamed
  (`binary_payload_round_trips` →
  `arbitrary_binary_payload_accepted`,
  `disk_full_returns_nack_not_crash` →
  `efbig_returns_nack_not_crash`); 1 split into two strict-assertion
  tests (`metrics_consistent_across_crash_restart` →
  `metrics_internally_consistent_per_session` +
  `metrics_reset_to_zero_after_restart`). All 10 STRENGTHEN items from
  `docs/testing/test-audit.md` actioned — each test now actually
  exercises the property its name claims (e.g.
  `all_durability_tiers_behave_per_contract` reads the
  `weir_wab_fsync_duration_seconds_count` histogram to verify the
  tiers differ in fsync behaviour, not just that they all return Ok).
  Top-finding #1 (happy-path over-testing) addressed: 2 redundant
  `push().unwrap()` loops deleted
  (`multiple_sequential_pushes_same_connection`,
  `all_pushes_acked_with_multiple_shards`); 3 stress tests
  (`concurrent_producers_all_acked`,
  `sustained_load_1000_records_single_client`,
  `mixed_durability_under_concurrent_load`) gained per-tier ack-count
  assertions so a silent-drop or tier-mis-routing regression now fails
  the test instead of slipping past unwrap()s.
- **`readonly_wab_dir_prevents_startup` is now harness-portable**: spawns
  the child with `setuid(65534)` when the test runner is root so the
  `chmod 0o000` it asserts on actually bites. Was silently broken in
  rootful containers.

- **Refactor pass on `weir-server`'s connection layer.** Four contained
  cleanups, each behind a separate commit and verified against the full
  test suite:
  - **`NackReason` mapping unified** (`socket/connection.rs`). Two
    parallel match tables on `DecodeError` collapsed into one function
    returning `(WireNack, MetricNack, &'static [u8])`. Adding a new
    `DecodeError` variant now touches one match instead of three files.
  - **Server-side framing collapsed onto `Envelope::encode`**
    (`socket/connection.rs`). `send_ack` / `send_nack` / the
    HealthCheck-response arm previously hand-assembled the frame
    (3 `write_all` calls each); now use the same single-write
    encode path the client and load tests already used. One syscall
    per response instead of 2-3.
  - **`MysqlInsertMode` deduped against `sink::mysql::InsertMode`**
    (`config/mod.rs` + `main.rs`). Two parallel enums with a one-shot
    manual `match` between them collapsed into one. Config now stores
    `sink::mysql::InsertMode` directly; the bridge in `main.rs` is gone.
  - **`.confirmed` sidecar I/O extracted to `drain/confirmed.rs`**
    (`drain/mod.rs` → 1481 → 1430 LOC). The four sidecar functions
    (`write_confirmed_file`, `confirmed_path`, `read_sealed_at_nanos`,
    `confirm_and_delete`) live in a new 83-line file with module-level
    docs explaining the crash semantics. State machine, drain loop, and
    retry helper stay in `mod.rs` adjacent to the doc-comment diagram
    they're documented in.

- **Sink error types migrated to `thiserror`.** `NoopError`,
  `HttpSinkError`, `HttpSinkBuildError`, `MySqlSinkBuildError`,
  `MySqlSinkError` previously hand-rolled `Display` + `Error`. Replaced
  with `#[derive(thiserror::Error)]` + per-variant `#[error("...")]`
  attributes. Net -40 LOC across the three sink files; public API
  byte-identical (same variant names, same Display output, same
  `SinkError::is_transient` / `retry_after` impls). Added `#[from]` on
  `HttpSinkBuildError::ClientBuild(reqwest::Error)` for ergonomic `?`
  propagation. `weir-core` deliberately keeps its hand-rolled impls
  (the comment in its Cargo.toml explains the security-sensitive
  trade-off); `weir-server` already pulls syn/quote/proc-macro2
  transitively via reqwest and mysql_async, so the build-time cost in
  weir-server is zero.

- **Dead-code cleanup.** Seven `#[allow(dead_code)]` markers triaged:
  4 methods deleted (`QueueSender::is_empty`, `QueueSender::partitions`,
  `WabSegment::bytes_written`, `WabSegment::path`); 2 moved under
  `#[cfg(test)]` (`QueueSender::push`, `WabSegment::record_count`);
  1 field (`Batch::shard_id`) kept with an explanatory docstring.

- **`tests/system.rs` audit pass.** Deleted
  `wab_writes_nonzero_bytes_to_disk_after_sync_pushes` (strict subset
  of `records_written_to_wab_on_disk`). Renamed
  `metrics_all_19_families_registered` →
  `metrics_all_families_registered` and refreshed its expected list
  (5 metrics from this branch's earlier work were missing). Added a
  drift-detector that counts `# HELP weir_` lines vs the expected list
  length so a future metric added without updating the test fails
  loudly with a "did a new metric land?" message.

- **Pedantic clippy triage.** Two real lints fixed:
  `clippy::zombie_processes` (one site in `tests/system.rs` where
  `child.wait()` ran on only one branch of the loop's exit) and 5
  `clippy::manual_let_else` sites modernized to `let … else`. The
  other 300+ pedantic warnings (cast family on intentional u32→usize,
  doc_markdown on wire-format tables, missing_errors_doc) are
  documented in the commit as intentionally not addressed.

### Removed

- **`weir-bench` crate deleted; bench coverage consolidated on
  `crates/weir-server/tests/load.rs`.** The standalone binary
  duplicated the load suite (same `BENCH:` JSONL format consumed by
  `deploy/avg_benchmarks.py`); the CI bench job and the bare-metal
  script had already diverged (bare-metal used `cargo test --test load`,
  CI used the binary). CI bench job rewritten to use
  `cargo test --release --test load -- --nocapture | grep '^BENCH: '`.
  Docker smoke test uses the existing `push_simple` example from
  `weir-client/examples/`. `Dockerfile` simplified (one less crate
  to copy + stub). Net: -359 LOC from the binary + ~80 across docs/CI.

### Added (tests)

- **`recovery_replays_records_after_crash`**: closes the audit gap that
  `weir_recovery_records_replayed_total` was registered but never
  asserted by any test.
- **`enospc_returns_nack_not_crash`** (`#[ignore]`'d, requires
  `WEIR_TEST_ENOSPC_DIR` pointing at a small pre-mounted tmpfs): the
  production-shaped variant of the EFBIG test; setup recipe in the
  docstring.

### Documentation

- **Wire protocol now has an implementer guide.** `docs/wire_protocol.md`
  gains four new sections targeting non-Rust client authors: the exact
  CRC-32 variant (IEEE/ISO 3309 — *not* CRC-32C; same algorithm as zlib,
  PNG, Ethernet, Java `CRC32`, Python `zlib.crc32`); the connection
  lifecycle table (which events keep the connection open vs close it);
  socket setup conventions; byte-by-byte worked examples of a Push, an
  Ack, and a Nack; and a minimum-producer checklist. Three frame
  test-vector constants live in
  `crates/weir-core/tests/reference_frames.rs` and are asserted against
  the encoder on every `cargo test` — the doc and code can't drift
  silently. Implementers can copy the constants verbatim into a non-Rust
  test suite to confirm byte-identical encoding.

- **CHANGELOG entry for this branch.** This `[Unreleased]` section now
  records every commit on the post-v0.4 branch (~30 commits): the three
  HIGH-severity audit fixes, the seven-fix security pass, four refactor
  cleanups, `weir-testkit` extraction, `weir-bench` removal, reference
  frame coverage expansion, client proptest, `thiserror` migration, and
  the clippy triage. Sequenced by section rather than chronologically.

### Infrastructure

- **`docs/benchmarks/bare-metal.md` scaffold** plus
  **`deploy/run_bare_metal_bench.sh`** — script captures CPU / kernel /
  filesystem / device / governor / SMT / turbo / dirty-page state and
  runs the load suite 5× at each of two batch deadlines, producing a
  self-contained markdown doc on stdout. Regression policy now split
  explicitly between CI (order-of-magnitude floor) and bare-metal
  (ship gate: 10% RPS / 20% p99 / any saturation level loss).
  Documented in `docs/benchmarks/environments.md`.

---

## [0.4.0] - 2026-05-26

### Added

- **Periodic `Sink::health()` polling**. The drain now polls health on a
  wall-clock interval (30 s) in addition to the existing per-segment
  polling. Covers two gaps that left `weir_sink_health{state}` stale:
  (a) idle deployment where no segments are flowing, so health was
  never re-checked; (b) `BlockedDeadLetterFull` state where no
  segments are processed until cap clears. The drain's blocking
  `drain_rx.recv()` is now a `recv_timeout` loop so the daemon
  wakes for health checks while idle. Degraded / Down health states
  now also log the sink-supplied reason at warn / error so operators
  can see *why* the sink is unhappy without `--log-level debug`.
- **`Retry-After` header honoring on the HTTP sink**. Transient responses
  (408 / 429 / 5xx) with a `Retry-After: <seconds>` header now propagate
  the hint through the new default-implemented `SinkError::retry_after()`
  method. The drain uses the hint as the next retry delay instead of its
  exponential-backoff default, capped at 5 minutes so a misbehaving
  endpoint can't stall the drain. HTTP-date form not supported in v0 (it's
  rare in practice and adding a date parser would inflate the dep tree).
- **`Idempotency-Key: sha256:<hex>` header on the HTTP sink (default on)**.
  Lets endpoints deduplicate the records that the drain re-POSTs on a
  retry. New config option `sink_send_idempotency_key` (default true) to
  disable for endpoints that can't tolerate the extra header. Adds the
  `sha2` crate (RustCrypto, no system dependency).
- **`HttpSink` — first real sink implementation**
  (`crates/weir-server/src/sink/http.rs`). Replaces the placeholder
  `NoopSink` as the recommended production sink. POSTs each record as an
  `application/octet-stream` body to a configurable URL, with strict
  transient/permanent classification:
  - 2xx → committed
  - 4xx (except 408 and 429) → dead-lettered with a body excerpt for
    operator debugging
  - 408, 429, 5xx, connect/timeout/transport failures → transient
    (drain retries the whole segment via the existing exponential
    backoff)
  Holds a reusable `reqwest::Client` (rustls TLS — no system OpenSSL
  dependency) with keep-alive pooling. Optional bearer token via
  `WEIR_SINK_BEARER_TOKEN` env var; never sourced from config files
  and redacted from `Debug` output. New config options
  `sink_type` (`"noop"` | `"http"`, default `"noop"`), `sink_url`,
  `sink_timeout_secs` (default 10, range 1-300),
  `sink_max_batch_size` (default 100, range 1-10_000), wired through
  CLI / env / file / defaults. 12 unit tests covering happy path,
  every classification bucket, connect-refused, mixed batch outcomes,
  and transient-mid-batch retry semantics. Documented in
  `docs/operations/configuration.md` (full reference with bearer-token
  security rationale).
- **`sink::noop::NoopSink`** extracted from `main.rs` into its own
  module for symmetry with the new `sink::http::HttpSink`.
- **Hardened socket bind sequence** (`bind_hardened` in
  `crates/weir-server/src/socket/mod.rs`). Replaces the original
  `lstat → check → remove → bind → set_permissions` pattern with a
  dirfd-pinned sequence: `O_PATH | O_DIRECTORY | O_NOFOLLOW` on the
  parent, `unlinkat` for stale-socket cleanup with
  `AT_SYMLINK_NOFOLLOW`, tightened umask (0o177) so `bind(2)` itself
  creates the socket inode at mode 0o600 directly (no post-bind chmod
  to redirect), and an inode-equality check between two `fstatat`
  calls to catch a late rename swap. 9 unit tests + 1 stress test in
  `socket::tests`. Full threat model in
  [`docs/security/socket-bind.md`](docs/security/socket-bind.md).
- **Slowloris guard**: new `connection_read_timeout_secs` config
  (default 30 s, range 1–600). Wraps every `read_exact` in the
  connection handler with `tokio::time::timeout`; idle connections
  past the timeout are dropped silently and increment
  `weir_connection_idle_timeout_total`. Wired through all four config
  layers (CLI flag `--connection-read-timeout`, env
  `WEIR_CONNECTION_READ_TIMEOUT_SECS`, TOML file, defaults). 2 unit
  tests in `socket::connection::tests`.
- **Startup `umask(0o077)`** in `weir-server::main`. Defense-in-depth:
  every file-creation path in weir today specifies mode bits
  explicitly, but a tighter daemon-wide umask means any future code
  that forgets gets daemon-private permissions by default.
- **WAB segment mode audit on recovery**: `audit_segment_modes` in
  `crates/weir-server/src/wab/recovery.rs` walks each shard directory
  during `recover_open_segments` and warns on any
  `.wab`/`.wab.sealed`/`.wab.confirmed` file whose permissions are not
  `0o600`. Increments `weir_wab_unexpected_mode_total`. Does not refuse
  startup — visibility-first signal. 2 unit tests.
- **`weir_accept_latency_seconds` histogram**: time from socket accept
  to handler spawn. Visibility into queueing delay introduced by the
  `Semaphore` cap, the `tokio::spawn` task creation cost, and the
  `task::spawn_blocking` initial dispatch.
- **Proptest suite for the wire protocol parser**
  (`crates/weir-core/tests/proptest_envelope.rs`, 12 properties):
  round-trip correctness for `Header` and `Envelope`, never-panic on
  arbitrary input, specific error-path correctness (`BadMagic`,
  `VersionMismatch`, `HeaderCrcMismatch`, `PayloadCrcMismatch`,
  `PayloadTooLarge`, `TruncatedFrame`), and a DoS pre-allocation
  guard (oversize `payload_len` rejected before any payload-sized
  allocation). `proptest` added as a dev-dependency on `weir-core`.
- **Security documentation tree** under `docs/security/`:
  [`threat-model.md`](docs/security/threat-model.md) (trust boundary,
  in-scope/out-of-scope threats, operator assumptions),
  [`socket-bind.md`](docs/security/socket-bind.md) (190-line TOCTOU
  analysis), [`container.md`](docs/security/container.md) (Dockerfile
  review + hardening guidance + recommended `docker run`).
- **`SECURITY.md`** at the repo root. GitHub Security tab destination
  with reporting policy and "what counts / what does not" lists.
- **`docs/operations/configuration.md`** — canonical configuration
  reference. Every option: type, default, range, CLI flag, env var,
  TOML key, what it controls, when to tune. Includes minimal-config
  and production-config examples.
- **`docs/getting-started/install.md`** and
  **`docs/getting-started/quickstart.md`** — install paths (source,
  container, planned `cargo install`) and a 5-minute first-run
  walkthrough.
- **`docs/README.md`** — docs sitemap and doc-conventions reference.

### Changed

- **`batch_size` default changed from 1000 to 256**, and
  **`batch_deadline_ms` default changed from 100 to 1**. Backed by the
  empirical batch-tuning sweep in
  [`docs/benchmarks/batch-tuning.md`](docs/benchmarks/batch-tuning.md):
  `(256, 1ms)` is the sweet spot for both latency (4–6× p50
  improvement over the old defaults) and throughput (3–6× across every
  concurrency level measured). Also updates `WabConfig::Default` for
  consistency.
- **Metrics HTTP server bind address: `127.0.0.1` → `0.0.0.0`** to
  make the endpoint reachable from container hosts and sidecars
  without `docker exec`. The bind is no longer the access control —
  use firewall rules or port mapping.
- **Dockerfile hardening** (`deploy/docker/Dockerfile`):
  `rust:slim-bookworm` → `rust:1-slim-bookworm` (bound to Rust 1.x);
  `cargo build` gains `--locked` flag (refuses lockfile updates
  during build, supply-chain hardening); daemon UID/GID pinned to
  10001 (was unspecified — drifted across rebuilds and broke
  bind-mounted volumes); `/run/weir` and `/var/lib/weir/wab` chmodded
  to 0o700 in the image; `STOPSIGNAL SIGTERM` made explicit;
  `HEALTHCHECK` added using bash `/dev/tcp` against the metrics port
  (no extra packages installed). Full review in
  [`docs/security/container.md`](docs/security/container.md).
- **README slimmed** from 94 lines to 56 (one-paragraph pitch + status
  callout + quickstart command + documentation index by role + crates
  + non-goals + license). Detail moved to dedicated docs under
  `docs/`. Optimised for both human evaluators landing on the GitHub
  page and AI agents loading it as initial context.
- **`docs/architecture.md` metrics count** updated from 16 → 19 to
  reflect three new metric families
  (`weir_accept_latency_seconds`, `weir_connection_idle_timeout_total`,
  `weir_wab_unexpected_mode_total`).
- **CI clippy** bumped from `cargo clippy -- -D warnings` to
  `cargo clippy --all-targets -- -D warnings` so integration-test
  clippy violations fail CI instead of accumulating (six had built up
  in `tests/load.rs` and `tests/system.rs` before this change).

### Fixed

- **Shutdown deadlock when a TCP scrape connection is mid-flight**:
  the tokio runtime is now dropped before joining pipeline threads.
  Background tokio tasks (queue depth poller, metrics server) hold
  `QueueSender` clones; without the explicit runtime drop, the
  pipeline join would wait for those tasks, which were waiting on
  runtime shutdown to be triggered. Surfaces during graceful shutdown
  with an active `/metrics` scrape connection.
- **`bind_cleanup` race window** that allowed an attacker with write
  access to the socket's parent directory to swap a symlink between
  the daemon's `bind(2)` and `set_permissions` calls, leaving the
  real socket inode at its bind-time mode (typically 0o755 under
  umask 022) while the path-based chmod silently operated on an
  attacker-controlled file. Fixed by `bind_hardened` (see Added).
- **Architecture.md bind-sequence description** that still documented
  the old, vulnerable `S_ISSOCK + chmod 0o600 after bind` pattern.
- **`docs/architecture.md`** metrics table out of sync with code (was
  describing 17 metrics; code had 18, then 19).

### Security

- TOCTOU window in socket bind closed (`bind_hardened`).
- Slowloris DoS vector closed (`connection_read_timeout_secs`).
- Defense-in-depth: startup umask, WAB segment mode audit.
- Container image hardened (pinned UID, supply-chain pin guidance,
  STOPSIGNAL, HEALTHCHECK, 0o700 on data directories).

---

## [0.3.0] - 2026-05-25

### Added

- **`weir-client`**: client library implementing the wire protocol over a Unix
  socket. `WeirClient::connect(path)` returns a connected client;
  `push(payload, durability)` sends a Push frame and awaits Ack/Nack;
  `health_check()` sends a HealthCheck frame. `ClientError` variants:
  `Io`, `Protocol`, `Nack(NackReason)`, `UnknownNack(u8)`.
- **CI pipeline** (`.github/workflows/ci.yml`): four jobs — `lint` (fmt +
  clippy), `test` (full test suite), `load` (5 × 1ms + 5 × 2ms deadline runs,
  benchmark result averaged and committed to `docs/benchmarks.md` on `main`),
  and `build` (cross-compiled release binaries for five targets: `x86_64-linux`,
  `aarch64-linux`, `x86_64-macos`, `aarch64-macos`, `x86_64-windows`).
- **Release pipeline** (`.github/workflows/release.yml`): triggered on version
  tags (`v*`); builds and attaches binaries to a GitHub release.
- **Docker infrastructure** (`deploy/Dockerfile`): multi-stage build —
  `rust:1-slim-bookworm` builder, `gcr.io/distroless/cc-debian12` runtime.
  `deploy/docker-compose.yml` mounts a local WAB directory and socket path.
  `deploy/smoke-test.sh` pushes five records via `weir-client` and checks the
  health endpoint; exits non-zero on any failure.
- **Load benchmark suite** (`crates/weir-server/tests/load.rs`): 9 scenarios
  across two batch deadlines (`WEIR_BENCH_DEADLINE` env var). Each scenario
  emits `BENCH: {json}` lines consumed by `deploy/avg_benchmarks.py`.
  Scenarios: `single_thread_buffered`, `single_thread_sync`,
  `thundering_herd_{8,32,64}_threads`, `connection_churn`,
  `fire_and_forget_overload`, `latency_sync`, and saturation ramp
  (`ramp_{8,16,32,48,64,96}_threads`).
- **`deploy/avg_benchmarks.py`**: averages `BENCH:` lines from multiple CI
  runs, renders deadline-comparison throughput table, latency percentile table,
  and saturation ramp table, and writes `docs/benchmarks.md`.
- **`docs/benchmarks.md`**: CI-populated throughput and latency baseline.
  Updated automatically on every push to `main`.
- **Systems hardening test suite** (10 new tests in
  `crates/weir-server/tests/system.rs`): graceful shutdown under load,
  stalled-client isolation, partial frame injection, disk-full nacks
  (`RLIMIT_FSIZE=0`), WAB byte-level integrity after SIGKILL, socket-takeover
  WAB data safety, fd-limit exhaustion (`RLIMIT_NOFILE=128`), per-shard record
  ordering, batch deadline timer accuracy, and metrics consistency across
  crash-restart cycles. Total system test count: 41.
- **`deploy/docker/weir.toml.example`**: annotated example config with all
  fields, defaults, valid ranges, and `WEIR_*` env-var equivalents.

---

## [0.2.0] - 2026-05-24

### Added
- Config (`weir-server::config`): three-layer configuration system (CLI >
  env > TOML file > defaults). `Config::load()` reads `pico-args` CLI flags,
  `WEIR_*` env vars, and an optional TOML file (default:
  `/etc/weir/weir.toml`), merges them in precedence order, and validates all
  values. `ConfigError` — manual `impl std::error::Error` with variants
  `InvalidValue`, `ParseError`, `IoError`, `PathInvalid`. Unknown TOML keys
  produce a `warn!` log; a missing config file is not an error. Paths
  validated at load time: absolute, no `..`, no null bytes, `canonicalize()`
  re-validated.
- Main loop (`weir-server::main`): full pipeline assembly — queue → workers →
  bridge threads (one per shard, converts `Batch<WorkUnit>` → `WabRecord`) →
  WAB flushers → drain (`NoopSink` placeholder). Graceful shutdown sequence:
  `SIGTERM`/`Ctrl-C` fires shutdown signal → socket layer drains connections →
  `queue_tx` dropped → workers flush → bridges exit → WAB seals segments →
  drain confirms remaining segments. Metrics HTTP server bound before socket
  accept loop.
- `deploy/docker/weir.toml.example`: annotated example config file with all
  fields documented with their defaults, valid ranges, and env-var equivalents.

### Changed
- `WorkUnit` gains `durability: Durability` field. The socket layer now
  passes the wire-frame durability tier through to the WAB instead of
  discarding it. Bridge threads propagate it from `WorkUnit` to `WabRecord`.
- `WabRecord.ack_tx` type changed from
  `crossbeam_channel::Sender<Result<(), io::Error>>` to
  `tokio::sync::oneshot::Sender<bool>`, matching `WorkUnit.ack_tx`. Bridge
  threads convert `WorkUnit → WabRecord` directly with no channel adaptation.
  WAB `flush_batch` sends `true`/`false` instead of `Ok(())`/`Err(e)`.

### Added
- `weir-core`: wire protocol types — `Envelope`, `Header`, `MessageType`,
  `Durability`, `NackReason`, `DecodeError`, `Payload`. See
  [docs/wire_protocol.md](docs/wire_protocol.md).
- WAB subsystem (`weir-server::wab`): write-ahead buffer with per-shard
  segment files, three durability tiers, and crash recovery. See
  [docs/wab_format.md](docs/wab_format.md).
- Work queue (`weir-server::queue`): bounded MPMC channel with blocking
  backpressure (`QUEUE_CAPACITY = 65 536`) and a `push_timeout` variant
  for the socket layer.
- Worker pool (`weir-server::worker`): per-shard batching layer between
  the queue and WAB; `ack_tx` travels intact to the drain.
- Socket manager (`weir-server::socket`): Unix socket accept loop with
  `Semaphore`-based connection cap and configurable shutdown timeout.
  Frame parser enforces the decode order specified in
  [docs/wire_protocol.md](docs/wire_protocol.md).
- Sink trait (`weir-server::sink`): `Sink`, `SinkRecord`, `SinkError`,
  `CommitResult`, and `SinkHealth` — the interface between the drain and
  any downstream store. Uses native async fn in trait (AFIT, no
  `async-trait` dep). Implementations classify errors as transient
  (retried with exponential backoff) or permanent (dead-lettered).
- Drain (`weir-server::drain`): three-state machine — `Draining`,
  `RetryingTransient` (exponential backoff, up to `MAX_RETRIES = 3`),
  and `BlockedDeadLetterFull` (waits for dead-letter cap headroom before
  retrying the preserved segment). Runs on a dedicated `std::thread` with
  a single-threaded Tokio runtime for async sink calls. Writes
  `.confirmed` sidecars after successful drain; deletes WAB segments only
  after confirmation. At-least-once delivery: sinks must be idempotent.
- Dead-letter writer (`weir-server::drain::dead_letter`): permanently
  rejected records are appended to sealed WAB segments under
  `<wab_dir>/dead_letter/` (shard ID `0xFFFF`), readable by
  `SegmentReader` without a separate parser. Cap enforced via a running
  byte total; rescanned from disk on each blocked-state wake to detect
  operator-deleted files.
- Metrics (`weir-server::metrics`): 16 Prometheus metrics covering all
  subsystems, registered with a `prometheus-client` registry. Includes
  counters (`weir_records_accepted_total`, `weir_sink_commit_records_total`,
  `weir_dead_letter_full_total`, etc.), gauges (`weir_drain_state`,
  `weir_dead_letter_blocked_duration_seconds`, etc.), and histograms
  (`weir_wab_fsync_duration_seconds`, `weir_sink_commit_duration_seconds`).
- Metrics HTTP server (`weir-server::metrics::server`): minimal tokio
  TCP server exposing `GET /metrics` in OpenMetrics text format
  (`application/openmetrics-text; version=1.0.0; charset=utf-8`).
  Binds to `127.0.0.1:{metrics_port}`; accepts a `TcpListener` for
  testability with OS-assigned ports.

### Security
- Segment files created with mode `0o600`; shard and quarantine
  directories with `0o700`.
- `O_NOFOLLOW` on segment creation and on the crash-recovery write pass
  to prevent symlink TOCTOU attacks.
- Socket bind refuses to remove a non-socket file at the configured path.
- Payload length cap (`MAX_PAYLOAD_HARD_CAP = 16 MiB`) enforced before
  any heap allocation in the frame parser and during WAB replay.
- WAB and socket paths validated: must be absolute, free of `..`
  components and null bytes.

### Notes
- Adapted from HTDIP (Hardware-Tuned Data Ingestion Pipeline). The WAB
  design and crash-recovery algorithm carry over; domain coupling,
  Rails integration, and MySQL-specific drain logic do not.

---

## Wire protocol

| Version | Status            | Notes                                              |
|---------|-------------------|----------------------------------------------------|
| v1      | current (frozen at 1.0) | See [docs/wire_protocol.md](docs/wire_protocol.md) and the [conformance vectors](docs/conformance.md) |

---

[4.2.0]: https://github.com/miki-przygoda/weir/compare/v4.1.0...v4.2.0
[4.1.0]: https://github.com/miki-przygoda/weir/compare/v4.0.1...v4.1.0
[4.0.1]: https://github.com/miki-przygoda/weir/compare/v4.0.0...v4.0.1
[4.0.0]: https://github.com/miki-przygoda/weir/compare/v3.0.0...v4.0.0
[3.0.0]: https://github.com/miki-przygoda/weir/compare/v2.1.0...v3.0.0
[2.1.0]: https://github.com/miki-przygoda/weir/compare/v2.0.5...v2.1.0
[2.0.5]: https://github.com/miki-przygoda/weir/compare/v2.0.4...v2.0.5
[2.0.4]: https://github.com/miki-przygoda/weir/compare/v2.0.3...v2.0.4
[2.0.3]: https://github.com/miki-przygoda/weir/compare/v2.0.0...v2.0.3
[2.0.1]: https://github.com/miki-przygoda/weir/compare/v2.0.0...v2.0.1
[2.0.0]: https://github.com/miki-przygoda/weir/compare/v1.3.1...v2.0.0
[1.3.1]: https://github.com/miki-przygoda/weir/compare/v1.3.0...v1.3.1
[1.3.0]: https://github.com/miki-przygoda/weir/compare/v1.2.0...v1.3.0
[1.2.0]: https://github.com/miki-przygoda/weir/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/miki-przygoda/weir/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/miki-przygoda/weir/compare/v0.9.0...v1.0.0
[0.9.0]: https://github.com/miki-przygoda/weir/compare/v0.5.0...v0.9.0
[0.5.0]: https://github.com/miki-przygoda/weir/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/miki-przygoda/weir/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/miki-przygoda/weir/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/miki-przygoda/weir/compare/v0.1.0...v0.2.0
