//! Three-layer configuration: CLI > env > file > defaults.
//!
//! Call `Config::load()` once at startup. It reads CLI flags (pico-args), env
//! vars (`WEIR_*`), and an optional TOML config file, merges them in precedence
//! order, then validates all values.

mod cli;
mod env;
mod file;

pub(crate) use cli::ConfigPath;

use std::{
    fmt,
    net::{IpAddr, SocketAddr},
    path::{Component, Path, PathBuf},
};

use weir_core::MAX_PAYLOAD_HARD_CAP;

// ── Error type ────────────────────────────────────────────────────────────────

pub enum ConfigError {
    InvalidValue {
        field: &'static str,
        reason: String,
    },
    ParseError {
        field: &'static str,
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    IoError {
        source: std::io::Error,
    },
    PathInvalid {
        field: &'static str,
        reason: String,
    },
    /// `--config <path>` was passed and the file does not exist (spec §3.4,
    /// D10). Only the path is printed, never file contents or env values.
    ConfigFileMissing {
        path: PathBuf,
    },
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConfigError::InvalidValue { field, reason } => {
                write!(f, "invalid config value for '{field}': {reason}")
            }
            ConfigError::ParseError { field, source } => {
                write!(f, "failed to parse config for '{field}': {source}")
            }
            ConfigError::IoError { source } => write!(f, "config I/O error: {source}"),
            ConfigError::PathInvalid { field, reason } => {
                write!(f, "invalid path for '{field}': {reason}")
            }
            ConfigError::ConfigFileMissing { path } => write!(
                f,
                "config file {} (passed with --config) does not exist",
                path.display()
            ),
        }
    }
}

impl fmt::Debug for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl std::error::Error for ConfigError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ConfigError::ParseError { source, .. } => Some(source.as_ref()),
            ConfigError::IoError { source } => Some(source),
            _ => None,
        }
    }
}

/// Which built-in sink the daemon should run with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SinkType {
    Noop,
    #[cfg(feature = "http-sink")]
    Http,
    #[cfg(feature = "mysql-sink")]
    Mysql,
    #[cfg(feature = "postgres-sink")]
    Postgres,
    #[cfg(feature = "clickhouse-sink")]
    ClickHouse,
    #[cfg(feature = "s3-sink")]
    S3,
}

impl SinkType {
    /// The wire/config name of this sink type (inverse of [`SinkType::parse`]),
    /// used for the `weir_sink_info{sink_type=…}` metric label.
    pub fn as_str(&self) -> &'static str {
        match self {
            SinkType::Noop => "noop",
            #[cfg(feature = "http-sink")]
            SinkType::Http => "http",
            #[cfg(feature = "mysql-sink")]
            SinkType::Mysql => "mysql",
            #[cfg(feature = "postgres-sink")]
            SinkType::Postgres => "postgres",
            #[cfg(feature = "clickhouse-sink")]
            SinkType::ClickHouse => "clickhouse",
            #[cfg(feature = "s3-sink")]
            SinkType::S3 => "s3",
        }
    }

    fn parse(s: &str) -> Result<Self, ConfigError> {
        match s {
            "noop" => Ok(SinkType::Noop),
            #[cfg(feature = "http-sink")]
            "http" => Ok(SinkType::Http),
            #[cfg(not(feature = "http-sink"))]
            "http" => Err(ConfigError::InvalidValue {
                field: "sink_type",
                reason: "sink_type 'http' requires the 'http-sink' feature; \
                         this binary was built without it"
                    .to_string(),
            }),
            #[cfg(feature = "mysql-sink")]
            "mysql" => Ok(SinkType::Mysql),
            #[cfg(not(feature = "mysql-sink"))]
            "mysql" => Err(ConfigError::InvalidValue {
                field: "sink_type",
                reason: "sink_type 'mysql' requires the 'mysql-sink' feature; \
                         this binary was built without it"
                    .to_string(),
            }),
            #[cfg(feature = "postgres-sink")]
            "postgres" => Ok(SinkType::Postgres),
            #[cfg(not(feature = "postgres-sink"))]
            "postgres" => Err(ConfigError::InvalidValue {
                field: "sink_type",
                reason: "sink_type 'postgres' requires the 'postgres-sink' feature; \
                         this binary was built without it"
                    .to_string(),
            }),
            #[cfg(feature = "s3-sink")]
            "s3" => Ok(SinkType::S3),
            #[cfg(not(feature = "s3-sink"))]
            "s3" => Err(ConfigError::InvalidValue {
                field: "sink_type",
                reason: "sink_type 's3' requires the 's3-sink' feature; \
                         this binary was built without it"
                    .to_string(),
            }),
            #[cfg(feature = "clickhouse-sink")]
            "clickhouse" => Ok(SinkType::ClickHouse),
            #[cfg(not(feature = "clickhouse-sink"))]
            "clickhouse" => Err(ConfigError::InvalidValue {
                field: "sink_type",
                reason: "sink_type 'clickhouse' requires the 'clickhouse-sink' feature; \
                         this binary was built without it"
                    .to_string(),
            }),
            other => Err(ConfigError::InvalidValue {
                field: "sink_type",
                reason: format!(
                    "'{other}' is not a valid sink type; expected 'noop', 'http', \
                     'mysql', 'postgres', 'clickhouse', or 's3'"
                ),
            }),
        }
    }
}

/// Parses the `sink_mysql_insert_mode` config string into the sink-layer enum.
///
/// `InsertMode` lives in `sink::mysql` (where the variants are used to phrase
/// SQL); this function is the config-layer adapter that turns user-facing
/// strings into that enum so the config doesn't have to maintain a parallel
/// copy of the variants.
#[cfg(feature = "mysql-sink")]
fn parse_mysql_insert_mode(s: &str) -> Result<crate::sink::mysql::InsertMode, ConfigError> {
    use crate::sink::mysql::InsertMode;
    match s {
        "ignore" => Ok(InsertMode::Ignore),
        "plain" => Ok(InsertMode::Plain),
        other => Err(ConfigError::InvalidValue {
            field: "sink_mysql_insert_mode",
            reason: format!("'{other}' is not a valid insert mode; expected 'ignore' or 'plain'"),
        }),
    }
}

/// Parses the `sink_postgres_insert_mode` config string into the sink-layer
/// enum. Mirror of [`parse_mysql_insert_mode`] for the Postgres sink.
#[cfg(feature = "postgres-sink")]
fn parse_postgres_insert_mode(s: &str) -> Result<crate::sink::postgres::InsertMode, ConfigError> {
    use crate::sink::postgres::InsertMode;
    match s {
        "on_conflict_do_nothing" => Ok(InsertMode::OnConflictDoNothing),
        "plain" => Ok(InsertMode::Plain),
        other => Err(ConfigError::InvalidValue {
            field: "sink_postgres_insert_mode",
            reason: format!(
                "'{other}' is not a valid insert mode; expected \
                 'on_conflict_do_nothing' or 'plain'"
            ),
        }),
    }
}

/// Parses `wab_dir_lock`. Only the two documented spellings: a typo must not
/// silently pick a policy, and `best-effort` removes a safety guard.
fn parse_wab_dir_lock(s: &str) -> Result<crate::wab::lock::LockPolicy, ConfigError> {
    use crate::wab::lock::LockPolicy;
    match s {
        "required" => Ok(LockPolicy::Required),
        "best-effort" => Ok(LockPolicy::BestEffort),
        other => Err(ConfigError::InvalidValue {
            field: "wab_dir_lock",
            reason: format!("wab_dir_lock must be \"required\" or \"best-effort\", got {other:?}"),
        }),
    }
}

/// Parses `livez_checks`: a comma-separated subset of the five liveness
/// checks a restart can fix (spec §12). Empty, the default, means `/livez`
/// answers 200 whenever the runtime answers. Duplicates fold, and the result
/// is in catalogue order so the rendered list is stable.
fn parse_livez_checks(s: &str) -> Result<Vec<weir_status::LivezCheck>, ConfigError> {
    use weir_status::LivezCheck;
    let mut out: Vec<LivezCheck> = Vec::new();
    for raw in s.split(',').map(str::trim).filter(|t| !t.is_empty()) {
        let Some(check) = LivezCheck::parse(raw) else {
            return Err(ConfigError::InvalidValue {
                field: "livez_checks",
                reason: format!(
                    "{raw:?} is not a liveness check; expected a subset of {}",
                    LivezCheck::ALL
                        .iter()
                        .map(|c| c.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
            });
        };
        if !out.contains(&check) {
            out.push(check);
        }
    }
    out.sort_by_key(|c| LivezCheck::ALL.iter().position(|a| a == c));
    Ok(out)
}

// ── Partial config (one layer) ────────────────────────────────────────────────

#[derive(Default)]
pub(crate) struct PartialConfig {
    pub socket_path: Option<PathBuf>,
    pub wab_dir: Option<PathBuf>,
    pub shard_count: Option<usize>,
    pub worker_count: Option<usize>,
    pub batch_size: Option<usize>,
    pub batch_deadline_ms: Option<u64>,
    pub wab_segment_max_bytes: Option<u64>,
    pub wab_segment_max_age_secs: Option<u64>,
    pub wab_segment_max_lifetime_secs: Option<u64>,
    pub wab_max_bytes: Option<u64>,
    pub wab_compression: Option<String>,
    pub wab_compression_level: Option<i32>,
    pub wab_dir_lock: Option<String>,
    pub max_connections: Option<usize>,
    pub max_payload_bytes: Option<usize>,
    pub max_batch_records: Option<usize>,
    pub metrics_port: Option<u16>,
    pub metrics_bind: Option<String>,
    pub metrics_max_connections: Option<usize>,
    pub livez_checks: Option<String>,
    pub peer_uid_check: Option<bool>,
    pub admin_socket_enabled: Option<bool>,
    pub admin_socket_path: Option<PathBuf>,
    pub shutdown_timeout_secs: Option<u64>,
    pub drain_shutdown_budget_secs: Option<u64>,
    pub connection_read_timeout_secs: Option<u64>,
    pub sink_type: Option<String>,
    pub sink_url: Option<String>,
    pub sink_timeout_secs: Option<u64>,
    pub sink_max_batch_size: Option<usize>,
    pub sink_send_idempotency_key: Option<bool>,
    pub sink_http_concurrency: Option<usize>,
    pub sink_http_batch: Option<String>,
    pub sink_max_retries: Option<u32>,
    pub sink_retry_base_delay_ms: Option<u64>,
    #[cfg(feature = "mysql-sink")]
    pub sink_mysql_table: Option<String>,
    #[cfg(feature = "mysql-sink")]
    pub sink_mysql_column: Option<String>,
    #[cfg(feature = "mysql-sink")]
    pub sink_mysql_id_column: Option<String>,
    #[cfg(feature = "mysql-sink")]
    pub sink_mysql_insert_mode: Option<String>,
    #[cfg(feature = "postgres-sink")]
    pub sink_postgres_table: Option<String>,
    #[cfg(feature = "postgres-sink")]
    pub sink_postgres_column: Option<String>,
    #[cfg(feature = "postgres-sink")]
    pub sink_postgres_id_column: Option<String>,
    #[cfg(feature = "postgres-sink")]
    pub sink_postgres_insert_mode: Option<String>,
    #[cfg(feature = "clickhouse-sink")]
    pub sink_clickhouse_database: Option<String>,
    #[cfg(feature = "clickhouse-sink")]
    pub sink_clickhouse_table: Option<String>,
    #[cfg(feature = "clickhouse-sink")]
    pub sink_clickhouse_column: Option<String>,

    pub sink_s3_bucket: Option<String>,
    pub sink_s3_region: Option<String>,
    pub sink_s3_endpoint: Option<String>,
    pub sink_s3_force_path_style: Option<bool>,
    pub sink_s3_prefix: Option<String>,
    pub sink_s3_partition: Option<String>,
    pub sink_s3_framing: Option<String>,
    pub sink_s3_compression: Option<String>,
    pub sink_s3_access_key_id: Option<String>,
    pub sink_s3_secret_access_key: Option<String>,
    pub sink_s3_storage_class: Option<String>,
    pub sink_s3_sse: Option<String>,
    pub sink_s3_sse_kms_key_id: Option<String>,
    pub dead_letter_max_bytes: Option<u64>,
    pub dead_letter_check_interval_secs: Option<u64>,
    pub health_poll_interval_secs: Option<u64>,
    pub log_level: Option<String>,
    pub tcp_bind: Option<String>,
    pub tls_cert_path: Option<PathBuf>,
    pub tls_key_path: Option<PathBuf>,
    pub tls_client_ca_path: Option<PathBuf>,
    pub tls_handshake_timeout_secs: Option<u64>,
}

impl PartialConfig {
    pub(crate) fn empty() -> Self {
        Self::default()
    }
}

// ── Final config ──────────────────────────────────────────────────────────────

/// The sink URL, wrapped so the derived `Config: Debug` cannot leak the
/// password component into a `?config` log line — the same operator-credentials
/// hygiene the SQL sink configs apply to their own `Debug` impls (F59). Derefs
/// to the inner `Option<String>` for transparent read access.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct RedactedUrl(pub Option<String>);

impl std::ops::Deref for RedactedUrl {
    type Target = Option<String>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl fmt::Debug for RedactedUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Some(url) => write!(f, "Some({:?})", crate::sink::redact_url_password(url)),
            None => f.write_str("None"),
        }
    }
}

/// A secret that never appears in `Debug` output.
///
/// [`RedactedUrl`] is not a substitute: it scrubs the userinfo and credential
/// query parameters of a *URL*, and would print a bare secret access key
/// verbatim. `Config` derives `Debug`, so a plain `String` here would put the
/// key in any diagnostic that formats the config.
#[derive(Clone, Default)]
pub struct RedactedSecret(pub String);

impl std::ops::Deref for RedactedSecret {
    type Target = String;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl fmt::Debug for RedactedSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_empty() {
            f.write_str("\"\"")
        } else {
            f.write_str("\"<redacted>\"")
        }
    }
}

#[derive(Debug)]
pub struct Config {
    /// Absolute path to the Unix socket file.
    pub socket_path: PathBuf,
    /// Absolute canonicalized path to the WAB directory (must exist at startup).
    pub wab_dir: PathBuf,
    pub shard_count: usize,
    /// Number of worker threads draining the work queue. The queue is
    /// partitioned by `shard_id`, so each shard is owned by exactly one
    /// worker (`worker_idx = shard_id % worker_count`). For best throughput
    /// set `worker_count == shard_count` — values above `shard_count` leave
    /// the excess workers idle (no shard ever routes to them), values below
    /// share a worker across multiple shards (still correct, lower
    /// parallelism per shard).
    pub worker_count: usize,
    pub batch_size: usize,
    pub batch_deadline_ms: u64,
    pub wab_segment_max_bytes: u64,
    /// Idle-seal threshold in seconds. `0` (default) disables it: the active
    /// segment seals only at `wab_segment_max_bytes` or shutdown. When > 0, a
    /// segment idle for this long is sealed and drained — timely delivery for
    /// low-volume deployments.
    pub wab_segment_max_age_secs: u64,
    /// Maximum-lifetime seal threshold in seconds. `0` (default) disables it.
    /// When > 0, a segment is sealed and drained this long after it was
    /// *created*, however busy the producer has been.
    ///
    /// The distinction from `wab_segment_max_age_secs` is the whole point of
    /// having both: that one measures from the last flush and is restarted by
    /// every write, so a steady trickle holds a segment open indefinitely. This
    /// one measures from segment creation and nothing restarts it. With both
    /// set, whichever comes due first seals.
    pub wab_segment_max_lifetime_secs: u64,
    /// Soft upper bound on live WAB bytes on disk. `0` (default) disables it.
    ///
    /// When exceeded, pushes are Nacked with `NackReason::InternalError` rather
    /// than acked into a WAB that cannot be drained. This closes the case where
    /// a dead or slow drain lets the disk fill while producers keep receiving
    /// successful acks.
    ///
    /// **This is a SOFT high-water mark.** The value it is checked against is
    /// refreshed every 5 seconds, so the WAB can overshoot by up to 5 seconds of
    /// peak ingest. Leave at least that much headroom below actual free space.
    pub wab_max_bytes: u64,
    /// How WAB records are stored on disk: `"none"` (default) or `"zstd"`.
    ///
    /// **Default off is load-bearing.** With `none`, segments are written at
    /// on-disk format v1 and are byte-identical to weir 1.x, so upgrading and
    /// rolling back is a non-event. Turning compression on writes format v2,
    /// which a 1.x daemon refuses to read — it strands those segments loudly
    /// rather than misreading them, but they stay stranded until a 2.x reads
    /// them. Treat enabling it as a one-way door.
    ///
    /// The benefit is **WAB capacity**, not latency: a given compression ratio
    /// is that much longer a sink outage absorbed in the same disk budget, plus
    /// fewer segment seals. See `docs/operations/configuration.md`.
    pub wab_compression: String,
    /// zstd compression level, `1..=19`. Only read when `wab_compression` is
    /// `"zstd"`. Not stored on disk — zstd frames are self-describing for
    /// decompression, so changing this affects only segments written afterwards.
    ///
    /// Capped at 19 rather than zstd's maximum of 22: levels above 19 are the
    /// "ultra" tier, which needs materially more memory to both compress and
    /// decompress.
    pub wab_compression_level: i32,
    /// What to do when the filesystem under `wab_dir` cannot take an exclusive
    /// `flock` on `<wab_dir>/.weir.lock`: `"required"` (default) refuses to
    /// start, `"best-effort"` WARNs and runs with no guard against a second
    /// daemon on the same `wab_dir`. Contention (another weir-server holds the
    /// lock) is refused under both.
    pub wab_dir_lock: crate::wab::lock::LockPolicy,
    pub max_connections: usize,
    pub max_payload_bytes: usize,
    pub max_batch_records: usize,
    pub metrics_port: u16,
    /// IP address the metrics HTTP endpoint binds to. Default `127.0.0.1`
    /// — localhost-only so an operator who runs weir on a multi-tenant host
    /// doesn't accidentally expose internal counters to the LAN. Override to
    /// `0.0.0.0` (or a specific interface) only after deciding that the
    /// metrics surface is safe to publish: the `weir_records_nack` family by
    /// reason exposes a decode-error oracle, and there is no authentication.
    pub metrics_bind: IpAddr,
    /// Cap on concurrent metrics-endpoint connections. Default 8 — a scrape
    /// is a single request/response, and a real Prometheus deployment never
    /// runs more than a handful of scrapers in parallel. Bounds the
    /// fork-bomb surface so a misconfigured (or hostile) client can't spawn
    /// unbounded tokio tasks against the endpoint.
    pub metrics_max_connections: usize,
    /// Liveness checks `/livez` fails on (spec §12). Empty (default): `/livez`
    /// is 200 whenever the runtime answers. Only states a restart fixes are
    /// selectable; every check is evaluated only while the phase is `serving`.
    pub livez_checks: Vec<weir_status::LivezCheck>,
    /// When true (default), the accept loop reads the peer's effective uid
    /// via SO_PEERCRED (Linux) / getpeereid (macOS) and refuses connections
    /// whose uid does not match the daemon's effective uid. Defense-in-depth
    /// on top of the socket file's `0o600` mode: if those bits are ever
    /// loosened by operator error or a producer reaches the socket inode
    /// some other way, mismatched-uid connections are still refused.
    ///
    /// Set to false only in environments where producers legitimately run
    /// under a different uid than the daemon AND the socket directory's
    /// permissions are the chosen trust boundary.
    pub peer_uid_check: bool,
    /// Serve the admin Unix socket (Foundations spec §11). Default `true`.
    pub admin_socket_enabled: bool,
    /// The operator-set admin socket path, already validated. `None` means
    /// the path derived from `wab_dir`; resolve with [`Config::admin_socket`].
    pub admin_socket_path: Option<PathBuf>,
    pub shutdown_timeout_secs: u64,
    /// How long the drain may keep delivering after every flusher has joined
    /// (spec §7 T2). At the deadline the in-flight segment is abandoned without
    /// a `.confirmed` and everything left replays on the next start. 0 =
    /// abandon at once. Default 10.
    pub drain_shutdown_budget_secs: u64,
    pub connection_read_timeout_secs: u64,
    pub sink_type: SinkType,
    // These fields are read by the non-noop sink arms in sink/select.rs (http / mysql /
    // postgres / clickhouse — see require_sink_url's four-feature gate). When NONE
    // of those features is enabled they are dead code; the allow keeps
    // `cargo clippy -- -D warnings` clean on a noop-only / no-default-features
    // build. The gate must match require_sink_url's feature set (incl.
    // clickhouse-sink), else a clickhouse-only build would wrongly suppress (G07).
    #[cfg_attr(
        not(any(
            feature = "http-sink",
            feature = "mysql-sink",
            feature = "postgres-sink",
            feature = "clickhouse-sink"
        )),
        allow(dead_code)
    )]
    pub sink_url: RedactedUrl,
    #[cfg_attr(
        not(any(
            feature = "http-sink",
            feature = "mysql-sink",
            feature = "postgres-sink",
            feature = "clickhouse-sink"
        )),
        allow(dead_code)
    )]
    pub sink_timeout_secs: u64,
    #[cfg_attr(
        not(any(
            feature = "http-sink",
            feature = "mysql-sink",
            feature = "postgres-sink",
            feature = "clickhouse-sink"
        )),
        allow(dead_code)
    )]
    pub sink_max_batch_size: usize,
    // sink_send_idempotency_key is only consumed by the http-sink arm.
    #[cfg_attr(not(feature = "http-sink"), allow(dead_code))]
    pub sink_send_idempotency_key: bool,
    /// Max HTTP POSTs the http sink keeps in flight per `commit()` batch.
    /// Only consumed by the http-sink arm.
    #[cfg_attr(not(feature = "http-sink"), allow(dead_code))]
    pub sink_http_concurrency: usize,
    /// HTTP request framing: `"none"` (per-record POSTs, default) or `"ndjson"`
    /// (one newline-delimited POST per commit batch). Validated at load to one
    /// of those two literals; mapped to `HttpBatchMode` in the http-sink arm.
    /// Only consumed by the http-sink arm.
    #[cfg_attr(not(feature = "http-sink"), allow(dead_code))]
    pub sink_http_batch: String,
    /// Transient-retry attempts per segment before it is stranded on disk
    /// (left for the recovery rescan / restart to re-drain).
    pub sink_max_retries: u32,
    /// Base (first) transient-retry backoff in milliseconds; doubles each retry.
    pub sink_retry_base_delay_ms: u64,
    #[cfg(feature = "mysql-sink")]
    pub sink_mysql_table: String,
    #[cfg(feature = "mysql-sink")]
    pub sink_mysql_column: String,
    /// Column receiving each record's `RecordId` hex — the per-record
    /// idempotency key. Unset keeps the historical single-column INSERT.
    #[cfg(feature = "mysql-sink")]
    pub sink_mysql_id_column: Option<String>,
    #[cfg(feature = "mysql-sink")]
    pub sink_mysql_insert_mode: crate::sink::mysql::InsertMode,
    #[cfg(feature = "postgres-sink")]
    pub sink_postgres_table: String,
    #[cfg(feature = "postgres-sink")]
    pub sink_postgres_column: String,
    /// Column receiving each record's `RecordId` hex — the per-record
    /// idempotency key. Unset keeps the historical single-column INSERT.
    #[cfg(feature = "postgres-sink")]
    pub sink_postgres_id_column: Option<String>,
    #[cfg(feature = "postgres-sink")]
    pub sink_postgres_insert_mode: crate::sink::postgres::InsertMode,
    #[cfg(feature = "clickhouse-sink")]
    pub sink_clickhouse_database: String,
    #[cfg(feature = "clickhouse-sink")]
    pub sink_clickhouse_table: String,
    #[cfg(feature = "clickhouse-sink")]
    pub sink_clickhouse_column: String,

    /// Target bucket. Required when `sink_type = "s3"`.
    #[cfg_attr(not(feature = "s3-sink"), allow(dead_code))]
    pub sink_s3_bucket: String,
    /// Signing region.
    #[cfg_attr(not(feature = "s3-sink"), allow(dead_code))]
    pub sink_s3_region: String,
    /// Scheme + authority. Empty means the AWS regional endpoint.
    #[cfg_attr(not(feature = "s3-sink"), allow(dead_code))]
    pub sink_s3_endpoint: String,
    /// Bucket in the path rather than the hostname. Required by MinIO.
    #[cfg_attr(not(feature = "s3-sink"), allow(dead_code))]
    pub sink_s3_force_path_style: bool,
    /// Key prefix, no leading `/`.
    #[cfg_attr(not(feature = "s3-sink"), allow(dead_code))]
    pub sink_s3_prefix: String,
    /// Partition template: `%Y`, `%m`, `%d`, `%H`, rendered in UTC.
    #[cfg_attr(not(feature = "s3-sink"), allow(dead_code))]
    pub sink_s3_partition: String,
    /// `ndjson` or `length-prefixed`.
    #[cfg_attr(not(feature = "s3-sink"), allow(dead_code))]
    pub sink_s3_framing: String,
    /// `none`, `zstd` or `gzip`.
    #[cfg_attr(not(feature = "s3-sink"), allow(dead_code))]
    pub sink_s3_compression: String,
    /// Static access key id; prefer the environment, IRSA or an instance role.
    #[cfg_attr(not(feature = "s3-sink"), allow(dead_code))]
    pub sink_s3_access_key_id: String,
    /// Static secret access key.
    #[cfg_attr(not(feature = "s3-sink"), allow(dead_code))]
    pub sink_s3_secret_access_key: RedactedSecret,
    /// `x-amz-storage-class`, empty to omit.
    #[cfg_attr(not(feature = "s3-sink"), allow(dead_code))]
    pub sink_s3_storage_class: String,
    /// `x-amz-server-side-encryption`, empty to omit.
    #[cfg_attr(not(feature = "s3-sink"), allow(dead_code))]
    pub sink_s3_sse: String,
    /// `x-amz-server-side-encryption-aws-kms-key-id`, empty to omit.
    #[cfg_attr(not(feature = "s3-sink"), allow(dead_code))]
    pub sink_s3_sse_kms_key_id: String,
    pub dead_letter_max_bytes: u64,
    pub dead_letter_check_interval_secs: u64,
    /// How often (seconds) the drain re-probes sink health and rescans for
    /// stranded segments to re-drain. Wall-clock cadence (fires under load too).
    pub health_poll_interval_secs: u64,
    pub log_level: String,
    /// TCP listen address for the mTLS listener (e.g. `0.0.0.0:7100`).
    /// `None` ⇒ no TCP listener; Unix-only. When `Some`, the three `tls_*`
    /// paths are required and the binary must be built with `--features tls`.
    // These fields are read by the `#[cfg(feature = "tls")]` TCP block in
    // main.rs. On the default (no-tls) build that block is compiled out, so
    // the fields are unused and the lint must be suppressed for that build
    // only. On tls builds they ARE read, so no suppression is needed there.
    #[cfg_attr(not(feature = "tls"), allow(dead_code))]
    pub tcp_bind: Option<SocketAddr>,
    #[cfg_attr(not(feature = "tls"), allow(dead_code))]
    pub tls_cert_path: Option<PathBuf>,
    #[cfg_attr(not(feature = "tls"), allow(dead_code))]
    pub tls_key_path: Option<PathBuf>,
    #[cfg_attr(not(feature = "tls"), allow(dead_code))]
    pub tls_client_ca_path: Option<PathBuf>,
    #[cfg_attr(not(feature = "tls"), allow(dead_code))]
    pub tls_handshake_timeout_secs: u64,
}

/// The WARN for a missing implicit default config file (spec §3.4, D10), or
/// `None` when there is nothing to warn about.
///
/// An explicit `--config` that does not exist never gets here: it is a startup
/// error ([`ConfigError::ConfigFileMissing`]). A missing default file is not:
/// env-only deployments (the Docker image's CMD passes no `--config`) run
/// without one, and `main`'s INFO `config source` line says it was not loaded.
/// The one case that still WARNs is a `sink_type` that resolved to `noop`,
/// which acks and drops every record: a deployment that meant the file to set
/// the sink would otherwise discard silently.
fn missing_config_file_warning(source: &ConfigSource, sink_type: &SinkType) -> Option<String> {
    debug_assert!(!source.explicit, "an explicit missing --config is an error");
    if !matches!(sink_type, SinkType::Noop) {
        return None;
    }
    Some(format!(
        "NOOP SINK: no config file at the default path {}; running on command-line \
         flags, WEIR_* environment variables and built-in defaults only. sink_type \
         resolved to \"noop\": every record is acknowledged and then DISCARDED, and \
         nothing reaches a downstream system. If a config file was meant to set the \
         sink, check the path",
        source.path.display()
    ))
}

/// Where the config came from, for the startup INFO line (spec §3.4).
///
/// `Config::load` runs before the tracing subscriber exists, so it returns
/// this rather than logging it; `main` logs it once the subscriber is up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigSource {
    /// The config file path that was read (or looked for).
    pub path: PathBuf,
    /// `true` when the operator passed `--config`; `false` for the default.
    pub explicit: bool,
    /// `true` when the file existed and was parsed.
    pub found: bool,
}

// ── Admin socket path (Foundations spec §11) ─────────────────────────────────

/// Where (and whether) the admin socket binds. Resolved once at startup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AdminSocketSetting {
    /// `admin_socket_enabled = false`.
    Disabled,
    /// `admin_socket_path` was set: any bind failure is fatal.
    Explicit(PathBuf),
    /// `<parent(wab_dir)>/<basename(wab_dir)>.admin.sock`: a bind failure
    /// disables admin with `admin_unavailable` instead.
    Derived(PathBuf),
    /// The derived default breaks a static rule (`reason_code` is one of
    /// `no_parent`, `path_too_long`, `under_wab_dir`,
    /// `collides_with_socket_path`).
    DerivedUnusable {
        reason_code: &'static str,
        path: Option<PathBuf>,
    },
}

/// A static rule an admin socket path breaks (see [`admin_path_problem`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AdminPathProblem {
    TooLong,
    UnderWabDir,
    SameAsSocketPath,
}

impl AdminPathProblem {
    /// Public-safe reason code (spec §9.1: codes, never free text).
    pub(crate) fn reason_code(self) -> &'static str {
        match self {
            AdminPathProblem::TooLong => "path_too_long",
            AdminPathProblem::UnderWabDir => "under_wab_dir",
            AdminPathProblem::SameAsSocketPath => "collides_with_socket_path",
        }
    }

    fn message(self, p: &Path) -> String {
        match self {
            AdminPathProblem::TooLong => format!(
                "'{}' is longer than {} bytes, the longest Unix socket path every \
                 supported platform can bind",
                p.display(),
                weir_status::admin::MAX_SOCKET_PATH_BYTES
            ),
            AdminPathProblem::UnderWabDir => format!(
                "'{}' is inside wab_dir; put the admin socket outside the WAB",
                p.display()
            ),
            AdminPathProblem::SameAsSocketPath => format!(
                "'{}' is the same path as socket_path; the admin socket needs its own path",
                p.display()
            ),
        }
    }
}

/// The static (no-I/O) rules every admin socket path must pass, explicit or
/// derived (spec §11). The (dev, ino) collision check is done at bind time.
///
/// `wab_dir` is compared component-wise (`/x/wab2.sock` is not under
/// `/x/wab`), and both comparisons use [`weir_status::admin::lexical_normalize`]
/// so `/run/weir/./weir.sock` collides with `/run/weir/weir.sock`.
pub(crate) fn admin_path_problem(
    p: &Path,
    wab_dir: &Path,
    socket_path: &Path,
) -> Option<AdminPathProblem> {
    use weir_status::admin::{MAX_SOCKET_PATH_BYTES, lexical_normalize};
    if p.as_os_str().as_encoded_bytes().len() > MAX_SOCKET_PATH_BYTES {
        return Some(AdminPathProblem::TooLong);
    }
    let n = lexical_normalize(p);
    if n.starts_with(lexical_normalize(wab_dir)) {
        return Some(AdminPathProblem::UnderWabDir);
    }
    if n == lexical_normalize(socket_path) {
        return Some(AdminPathProblem::SameAsSocketPath);
    }
    None
}

/// Whether `p`, with its parent directory resolved through symlinks, is under
/// the canonical `wab_dir`. A parent that does not exist (yet) cannot be
/// resolved and is left to the lexical rule in [`admin_path_problem`].
fn admin_path_resolves_under(p: &Path, wab_dir: &Path) -> bool {
    let (Some(parent), Some(name)) = (p.parent(), p.file_name()) else {
        return false;
    };
    std::fs::canonicalize(parent)
        .map(|parent| parent.join(name).starts_with(wab_dir))
        .unwrap_or(false)
}

impl Config {
    /// Loads config from all three layers (CLI > env > file > defaults) and
    /// validates.
    ///
    /// Returns the validated config plus any **advisory warnings** collected
    /// during loading (unknown TOML keys, feature-gated keys, the small
    /// dead-letter-cap advisory, the NOOP SINK WARN for a missing default
    /// config file). An explicit `--config` file that does not exist is
    /// [`ConfigError::ConfigFileMissing`] (D10). The caller is expected
    /// to replay them through `tracing` *after* the subscriber is initialised —
    /// `load()` runs before the subscriber exists, so emitting them here would
    /// silently drop them and a TOML typo would take defaults unnoticed (F54).
    /// The [`ConfigSource`] is returned for the same reason: the caller logs it.
    pub fn load() -> Result<(Self, Vec<String>, ConfigSource), ConfigError> {
        let (cli, config_path) = cli::parse()?;
        Self::load_from(cli, config_path, env::read)
    }

    /// The body of [`Config::load`] with the CLI layer already parsed and the
    /// env layer behind a closure, so tests can drive it without touching the
    /// real argv or environment. `env` runs after the file is read, keeping the
    /// error precedence `load` always had (a bad file is reported before a bad
    /// env var).
    pub(crate) fn load_from(
        cli: PartialConfig,
        config_path: ConfigPath,
        env: impl FnOnce() -> Result<PartialConfig, ConfigError>,
    ) -> Result<(Self, Vec<String>, ConfigSource), ConfigError> {
        let (file, warnings, found) = match file::read(&config_path.path)? {
            Some((file, warnings)) => (file, warnings, true),
            // D10: an explicit --config that does not exist refuses to start,
            // before the env layer, preflight, recovery or any bind.
            None if config_path.explicit => {
                return Err(ConfigError::ConfigFileMissing {
                    path: config_path.path,
                });
            }
            None => (PartialConfig::empty(), Vec::new(), false),
        };
        let env = env()?;
        let (config, mut warnings) = Self::from_layers_with_warnings(cli, env, file, warnings)?;
        let source = ConfigSource {
            path: config_path.path,
            explicit: config_path.explicit,
            found,
        };
        if !found && let Some(w) = missing_config_file_warning(&source, &config.sink_type) {
            warnings.push(w);
        }
        Ok((config, warnings, source))
    }

    /// [`Config::from_layers`] plus the post-validation advisories, appended to
    /// the `warnings` already collected while reading the file. It is split out
    /// so tests can assert a warning really reaches the caller, not just that
    /// it is computed; [`Config::load_from`] adds the config-source warning on
    /// top.
    pub(crate) fn from_layers_with_warnings(
        cli: PartialConfig,
        env: PartialConfig,
        file: PartialConfig,
        mut warnings: Vec<String>,
    ) -> Result<(Self, Vec<String>), ConfigError> {
        let config = Self::from_layers(cli, env, file)?;

        // Post-validation advisory: a tiny dead-letter cap causes frequent
        // BlockedDeadLetterFull transitions. Collected here (not warn!'d inside
        // from_layers) so it rides the same deferred-emit path as the file
        // warnings and so from_layers stays subscriber-agnostic.
        if config.dead_letter_max_bytes < 1_048_576 {
            warnings.push(format!(
                "dead_letter_max_bytes ({}) is very small; consider increasing to avoid \
                 frequent BlockedDeadLetterFull transitions",
                config.dead_letter_max_bytes
            ));
        }
        warnings.extend(config.advisory_warnings());

        Ok((config, warnings))
    }

    /// Merges three partial-config layers (CLI > env > file) against defaults.
    /// Testable without touching real CLI args or env.
    pub(crate) fn from_layers(
        cli: PartialConfig,
        env: PartialConfig,
        file: PartialConfig,
    ) -> Result<Self, ConfigError> {
        macro_rules! merge {
            ($field:ident) => {
                cli.$field.or(env.$field).or(file.$field)
            };
        }

        // ── Paths ─────────────────────────────────────────────────────────────

        let socket_path =
            merge!(socket_path).unwrap_or_else(|| PathBuf::from("/run/weir/weir.sock"));
        validate_path_format("socket_path", &socket_path)?;

        let wab_dir_raw = merge!(wab_dir).unwrap_or_else(|| PathBuf::from("/var/lib/weir/wab"));
        let wab_dir = validate_path("wab_dir", &wab_dir_raw)?;

        // Admin socket (Foundations spec §11). The static rules run here; the
        // (dev, ino) collision check with socket_path runs at bind time.
        let admin_socket_enabled = merge!(admin_socket_enabled).unwrap_or(true);
        let admin_socket_path = merge!(admin_socket_path);
        if let Some(p) = &admin_socket_path {
            validate_path_format("admin_socket_path", p)?;
            if let Some(problem) = admin_path_problem(p, &wab_dir, &socket_path) {
                return Err(ConfigError::InvalidValue {
                    field: "admin_socket_path",
                    reason: problem.message(p),
                });
            }
            // `wab_dir` is canonical, so a path spelled through a symlink to
            // it passes the lexical rule: resolve the parent and check again.
            if admin_path_resolves_under(p, &wab_dir) {
                return Err(ConfigError::InvalidValue {
                    field: "admin_socket_path",
                    reason: AdminPathProblem::UnderWabDir.message(p),
                });
            }
        }

        // ── Integer fields with bounds ────────────────────────────────────────

        let shard_count = merge!(shard_count).unwrap_or(1);
        check_range("shard_count", shard_count, 1, 256)?;

        // worker_count defaults to the shard count (one worker per shard is the
        // throughput sweet spot), but capped at the field's own max of 64 — a
        // valid shard_count of 65..=256 would otherwise produce a defaulted
        // worker_count that fails the range check below with a misleading error,
        // rejecting a config where the user only set shard_count (F53). An
        // EXPLICIT worker_count > 64 is still (correctly) rejected.
        let worker_count = merge!(worker_count).unwrap_or_else(|| shard_count.min(64));
        check_range("worker_count", worker_count, 1, 64)?;

        // Defaults from docs/benchmarks/batch-tuning.md: (256, 1ms) is the sweet
        // spot for both latency and throughput across the sweep grid.
        let batch_size = merge!(batch_size).unwrap_or(256);
        check_range("batch_size", batch_size, 1, 100_000)?;

        let batch_deadline_ms = merge!(batch_deadline_ms).unwrap_or(1);
        check_range("batch_deadline_ms", batch_deadline_ms, 1, 60_000)?;

        // Default 256 MiB matches the historical hard-coded behaviour.
        // Lower bound 4 KiB so the segment header (one page) fits;
        // upper bound 4 GiB so a single sealed segment can't exceed 32-bit
        // file-offset assumptions downstream.
        let wab_compression = merge!(wab_compression).unwrap_or_else(|| "none".to_string());
        if !matches!(wab_compression.as_str(), "none" | "zstd") {
            return Err(ConfigError::InvalidValue {
                field: "wab_compression",
                reason: format!(
                    "wab_compression must be \"none\" or \"zstd\", got {wab_compression:?}"
                ),
            });
        }
        let wab_compression_level = merge!(wab_compression_level).unwrap_or(1);
        check_range("wab_compression_level", wab_compression_level, 1, 19)?;
        let wab_dir_lock =
            parse_wab_dir_lock(&merge!(wab_dir_lock).unwrap_or_else(|| "required".to_string()))?;
        let wab_segment_max_bytes = merge!(wab_segment_max_bytes).unwrap_or(256 * 1024 * 1024);
        if !(4096..=4 * 1024 * 1024 * 1024).contains(&wab_segment_max_bytes) {
            return Err(ConfigError::InvalidValue {
                field: "wab_segment_max_bytes",
                reason: format!(
                    "{wab_segment_max_bytes} is outside the supported range [4096, 4294967296]"
                ),
            });
        }
        // 0 = disabled. Otherwise the cap must clear the *un-drainable floor*
        // with room left to resume, or it wedges ingest permanently.
        //
        // The floor is one full active segment PER SHARD. The bytes the cap is
        // checked against include every shard's open `.wab`, and an active
        // segment seals only when a write crosses `wab_segment_max_bytes`
        // (idle-seal, `wab_segment_max_age_secs`, is off by default). So once the
        // cap starts rejecting there are no writes; nothing seals; nothing
        // reaches the drain; and the byte total can never fall back below the
        // resume line — ingest stays dead until a restart, with a perfectly
        // healthy sink and drain.
        //
        // The resume line is written `cap / 10 * 9` so it reads identically to
        // the hysteresis low-water mark in `socket::connection::over_wab_cap`.
        // The two must stay in agreement: this check exists to guarantee that
        // mark is reachable.
        let wab_max_bytes = merge!(wab_max_bytes).unwrap_or(0);
        if wab_max_bytes != 0 {
            let floor = wab_segment_max_bytes.saturating_mul(shard_count as u64);
            if wab_max_bytes / 10 * 9 <= floor {
                // Smallest cap `c` satisfying `c / 10 * 9 > floor`: integer
                // division means only multiples of 10 raise `c / 10`, so the
                // minimum is `(floor / 9 + 1) * 10`.
                let minimum = (floor / 9).saturating_add(1).saturating_mul(10);
                return Err(ConfigError::InvalidValue {
                    field: "wab_max_bytes",
                    reason: format!(
                        "wab_max_bytes ({wab_max_bytes}) must be 0 (disabled) or at least \
                         {minimum}: its resume threshold (wab_max_bytes / 10 * 9) has to \
                         clear the bytes that cannot be drained away — one full active \
                         segment per shard, i.e. shard_count ({shard_count}) * \
                         wab_segment_max_bytes ({wab_segment_max_bytes}) = {floor} bytes — \
                         because an active segment seals only when a write crosses the size \
                         threshold, and over the cap there are no writes"
                    ),
                });
            }
        }
        // Idle-seal threshold. 0 = disabled (historical behaviour); otherwise seal
        // an idle active segment after this many seconds. Capped at a day.
        let wab_segment_max_age_secs = merge!(wab_segment_max_age_secs).unwrap_or(0);
        check_range(
            "wab_segment_max_age_secs",
            wab_segment_max_age_secs,
            0,
            86_400,
        )?;
        // Maximum-lifetime seal threshold, measured from segment creation and
        // never restarted by a write — the bound `wab_segment_max_age_secs`
        // reads like but is not. 0 = disabled; same day cap, and the two are
        // deliberately independent: a lifetime below the idle interval just
        // makes the idle timer unreachable, which is a legitimate choice rather
        // than a misconfiguration, so there is no cross-check between them.
        let wab_segment_max_lifetime_secs = merge!(wab_segment_max_lifetime_secs).unwrap_or(0);
        check_range(
            "wab_segment_max_lifetime_secs",
            wab_segment_max_lifetime_secs,
            0,
            86_400,
        )?;

        let max_connections = merge!(max_connections).unwrap_or(256);
        check_range("max_connections", max_connections, 1, 512)?;

        let max_payload_bytes = merge!(max_payload_bytes).unwrap_or(MAX_PAYLOAD_HARD_CAP);
        // 1024 by default; the hard cap of 2048 keeps the AckBatch reply inside
        // the 298-byte response bound weir already has, so no client gains a new
        // maximum to allocate for.
        let max_batch_records = merge!(max_batch_records).unwrap_or(1024);
        check_range(
            "max_batch_records",
            max_batch_records,
            1,
            weir_core::MAX_BATCH_RECORDS_HARD_CAP,
        )?;
        if max_payload_bytes == 0 {
            return Err(ConfigError::InvalidValue {
                field: "max_payload_bytes",
                reason: "must be at least 1".into(),
            });
        }
        if max_payload_bytes > MAX_PAYLOAD_HARD_CAP {
            return Err(ConfigError::InvalidValue {
                field: "max_payload_bytes",
                reason: format!(
                    "{max_payload_bytes} exceeds MAX_PAYLOAD_HARD_CAP ({MAX_PAYLOAD_HARD_CAP})"
                ),
            });
        }

        let metrics_port = merge!(metrics_port).unwrap_or(9185);
        if metrics_port == 0 {
            return Err(ConfigError::InvalidValue {
                field: "metrics_port",
                reason: "port 0 is not valid; use 1-65535".into(),
            });
        }

        // Default 127.0.0.1: localhost-only. See Config::metrics_bind docs for
        // the security reasoning. Operators who want LAN-visible metrics must
        // explicitly set "0.0.0.0" (or a specific interface address).
        let metrics_bind_str = merge!(metrics_bind).unwrap_or_else(|| "127.0.0.1".to_string());
        let metrics_bind =
            metrics_bind_str
                .parse::<IpAddr>()
                .map_err(|_| ConfigError::InvalidValue {
                    field: "metrics_bind",
                    reason: format!(
                        "'{metrics_bind_str}' is not a valid IP address (expected e.g. \
                     '127.0.0.1', '0.0.0.0', '::1', or a specific interface address)"
                    ),
                })?;

        let metrics_max_connections = merge!(metrics_max_connections).unwrap_or(8);
        check_range("metrics_max_connections", metrics_max_connections, 1, 1024)?;
        let livez_checks = parse_livez_checks(&merge!(livez_checks).unwrap_or_default())?;

        let peer_uid_check = merge!(peer_uid_check).unwrap_or(true);

        let shutdown_timeout_secs = merge!(shutdown_timeout_secs).unwrap_or(30);
        if shutdown_timeout_secs == 0 {
            return Err(ConfigError::InvalidValue {
                field: "shutdown_timeout_secs",
                reason: "must be at least 1".into(),
            });
        }

        // Bounded shutdown (Foundations §7): the drain's budget after the
        // flusher joins. 0 is legal (seal, hand off, abandon what is in
        // flight); the hour cap keeps a typo from turning SIGTERM back into
        // "deliver the whole backlog".
        let drain_shutdown_budget_secs = merge!(drain_shutdown_budget_secs).unwrap_or(10);
        check_range(
            "drain_shutdown_budget_secs",
            drain_shutdown_budget_secs,
            0,
            3600,
        )?;

        // Per-connection read timeout. Caps how long a connection handler can
        // sit in read_exact waiting for the next byte. Without this a slow or
        // silent client can hold a semaphore permit indefinitely (slowloris).
        // Default 30 s is generous for legitimate clients doing batched
        // sends but cuts off a stalled connection promptly.
        let connection_read_timeout_secs = merge!(connection_read_timeout_secs).unwrap_or(30);
        check_range(
            "connection_read_timeout_secs",
            connection_read_timeout_secs,
            1,
            600,
        )?;

        // ── Sink ──────────────────────────────────────────────────────────────

        let sink_type_str = merge!(sink_type).unwrap_or_else(|| "noop".to_string());
        let sink_type = SinkType::parse(&sink_type_str)?;

        let sink_url = merge!(sink_url);
        // Validate that sink_url is set whenever a sink type that requires it
        // is selected. Each check is guarded by the matching feature so the
        // variant only exists when the feature is compiled in.
        #[cfg(feature = "http-sink")]
        if matches!(sink_type, SinkType::Http) && sink_url.as_deref().unwrap_or("").is_empty() {
            return Err(ConfigError::InvalidValue {
                field: "sink_url",
                reason: "sink_url must be set when sink_type = \"http\"".to_string(),
            });
        }
        #[cfg(feature = "mysql-sink")]
        if matches!(sink_type, SinkType::Mysql) && sink_url.as_deref().unwrap_or("").is_empty() {
            return Err(ConfigError::InvalidValue {
                field: "sink_url",
                reason: "sink_url must be set when sink_type = \"mysql\"".to_string(),
            });
        }
        #[cfg(feature = "postgres-sink")]
        if matches!(sink_type, SinkType::Postgres) && sink_url.as_deref().unwrap_or("").is_empty() {
            return Err(ConfigError::InvalidValue {
                field: "sink_url",
                reason: "sink_url must be set when sink_type = \"postgres\"".to_string(),
            });
        }
        #[cfg(feature = "clickhouse-sink")]
        if matches!(sink_type, SinkType::ClickHouse) && sink_url.as_deref().unwrap_or("").is_empty()
        {
            return Err(ConfigError::InvalidValue {
                field: "sink_url",
                reason: "sink_url must be set when sink_type = \"clickhouse\"".to_string(),
            });
        }

        let sink_timeout_secs = merge!(sink_timeout_secs).unwrap_or(10);
        check_range("sink_timeout_secs", sink_timeout_secs, 1, 300)?;

        let sink_max_batch_size = merge!(sink_max_batch_size).unwrap_or(100);
        check_range("sink_max_batch_size", sink_max_batch_size, 1, 10_000)?;

        // Default true: at-least-once delivery means retries re-POST records
        // that may have been accepted; the Idempotency-Key header lets the
        // endpoint dedupe without computing the hash itself.
        let sink_send_idempotency_key = merge!(sink_send_idempotency_key).unwrap_or(true);

        // HTTP sink concurrency: the drain is single-threaded but the POSTs are
        // async, so up to N run concurrently per commit batch — the I/O waits
        // overlap, collapsing a segment's serial RTT cost. Default 8.
        let sink_http_concurrency = merge!(sink_http_concurrency).unwrap_or(8);
        check_range("sink_http_concurrency", sink_http_concurrency, 1, 1024)?;
        // HTTP request framing: "none" = one POST per record (default), "ndjson"
        // = one newline-delimited POST per commit batch. Validated here (even when
        // the http-sink feature is off) so a typo fails fast at load; the http-sink
        // arm maps the literal to HttpBatchMode.
        let sink_http_batch = merge!(sink_http_batch).unwrap_or_else(|| "none".to_string());
        if !matches!(sink_http_batch.as_str(), "none" | "ndjson") {
            return Err(ConfigError::InvalidValue {
                field: "sink_http_batch",
                reason: format!(
                    "sink_http_batch must be \"none\" or \"ndjson\", got {sink_http_batch:?}"
                ),
            });
        }
        // Transient-retry budget per segment before it is stranded (left on disk,
        // re-drained when the sink recovers or on restart). 0 = strand on the
        // first transient failure. Default 3.
        let sink_max_retries = merge!(sink_max_retries).unwrap_or(crate::drain::MAX_RETRIES);
        check_range("sink_max_retries", sink_max_retries, 0, 100)?;
        let sink_retry_base_delay_ms = merge!(sink_retry_base_delay_ms).unwrap_or(100);
        check_range(
            "sink_retry_base_delay_ms",
            sink_retry_base_delay_ms,
            1,
            60_000,
        )?;

        // MySQL sink: identifier validation happens inside MySqlSink::new at
        // startup (strict [A-Za-z_][A-Za-z0-9_]{0,63} rule, single source of
        // truth so future identifier-policy changes only touch one file).
        #[cfg(feature = "mysql-sink")]
        let sink_mysql_table =
            merge!(sink_mysql_table).unwrap_or_else(|| "weir_records".to_string());
        #[cfg(feature = "mysql-sink")]
        let sink_mysql_column = merge!(sink_mysql_column).unwrap_or_else(|| "payload".to_string());
        // Left as an Option all the way to the sink: "unset" is a distinct
        // state, not a default value. Its identifier is validated inside
        // MySqlSink::new alongside `table`/`column`, so there is nothing to
        // check here.
        #[cfg(feature = "mysql-sink")]
        let sink_mysql_id_column = merge!(sink_mysql_id_column);
        #[cfg(feature = "mysql-sink")]
        let sink_mysql_insert_mode_str =
            merge!(sink_mysql_insert_mode).unwrap_or_else(|| "ignore".to_string());
        #[cfg(feature = "mysql-sink")]
        let sink_mysql_insert_mode = parse_mysql_insert_mode(&sink_mysql_insert_mode_str)?;

        // Postgres sink: same identifier-validation story as MySQL; happens
        // inside PostgresSink::new at startup. Default insert mode is
        // `on_conflict_do_nothing` (idempotent under crash-recovery retries
        // when paired with a UNIQUE constraint).
        #[cfg(feature = "postgres-sink")]
        let sink_postgres_table =
            merge!(sink_postgres_table).unwrap_or_else(|| "weir_records".to_string());
        #[cfg(feature = "postgres-sink")]
        let sink_postgres_column =
            merge!(sink_postgres_column).unwrap_or_else(|| "payload".to_string());
        // Option-through, same as the MySQL id column above.
        #[cfg(feature = "postgres-sink")]
        let sink_postgres_id_column = merge!(sink_postgres_id_column);
        #[cfg(feature = "postgres-sink")]
        let sink_postgres_insert_mode_str = merge!(sink_postgres_insert_mode)
            .unwrap_or_else(|| "on_conflict_do_nothing".to_string());
        #[cfg(feature = "postgres-sink")]
        let sink_postgres_insert_mode = parse_postgres_insert_mode(&sink_postgres_insert_mode_str)?;

        // ClickHouse sink: HTTP RowBinary inserts; identifier validation happens
        // inside ClickHouseSink::new at startup. Defaults mirror the SQL sinks.
        #[cfg(feature = "clickhouse-sink")]
        let sink_clickhouse_database =
            merge!(sink_clickhouse_database).unwrap_or_else(|| "default".to_string());
        #[cfg(feature = "clickhouse-sink")]
        let sink_clickhouse_table =
            merge!(sink_clickhouse_table).unwrap_or_else(|| "weir_records".to_string());
        #[cfg(feature = "clickhouse-sink")]
        let sink_clickhouse_column =
            merge!(sink_clickhouse_column).unwrap_or_else(|| "payload".to_string());

        // ── S3 sink ──────────────────────────────────────────────────────────
        let sink_s3_bucket = merge!(sink_s3_bucket).unwrap_or_default();
        let sink_s3_region = merge!(sink_s3_region).unwrap_or_else(|| "us-east-1".to_string());
        let sink_s3_endpoint = merge!(sink_s3_endpoint).unwrap_or_default();
        let sink_s3_force_path_style = merge!(sink_s3_force_path_style).unwrap_or(false);
        let sink_s3_prefix = merge!(sink_s3_prefix).unwrap_or_default();
        // Hive-style, so Athena/Spark/Glue partition-prune for free. Rendered in
        // UTC: a local-time render would make the key depend on the host's TZ,
        // and a replay after a DST change would duplicate the object.
        let sink_s3_partition =
            merge!(sink_s3_partition).unwrap_or_else(|| "dt=%Y-%m-%d/hour=%H".to_string());
        let sink_s3_framing = merge!(sink_s3_framing).unwrap_or_else(|| "ndjson".to_string());
        if !matches!(sink_s3_framing.as_str(), "ndjson" | "length-prefixed") {
            return Err(ConfigError::InvalidValue {
                field: "sink_s3_framing",
                reason: format!("expected 'ndjson' or 'length-prefixed', got '{sink_s3_framing}'"),
            });
        }
        let sink_s3_compression = merge!(sink_s3_compression).unwrap_or_else(|| "zstd".to_string());
        if !matches!(sink_s3_compression.as_str(), "none" | "zstd" | "gzip") {
            return Err(ConfigError::InvalidValue {
                field: "sink_s3_compression",
                reason: format!("expected 'none', 'zstd' or 'gzip', got '{sink_s3_compression}'"),
            });
        }
        let sink_s3_access_key_id = merge!(sink_s3_access_key_id).unwrap_or_default();
        let sink_s3_secret_access_key =
            RedactedSecret(merge!(sink_s3_secret_access_key).unwrap_or_default());
        // Both or neither: a lone key id silently falls through to the
        // environment or an instance role, which is a confusing way to end up
        // authenticated as something other than what the config names.
        if sink_s3_access_key_id.is_empty() != sink_s3_secret_access_key.is_empty() {
            return Err(ConfigError::InvalidValue {
                field: "sink_s3_access_key_id",
                reason: "sink_s3_access_key_id and sink_s3_secret_access_key must be set \
                         together, or both left unset to use the environment, IRSA, or an \
                         EC2 instance role"
                    .to_string(),
            });
        }
        let sink_s3_storage_class = merge!(sink_s3_storage_class).unwrap_or_default();
        let sink_s3_sse = merge!(sink_s3_sse).unwrap_or_default();
        let sink_s3_sse_kms_key_id = merge!(sink_s3_sse_kms_key_id).unwrap_or_default();

        let dead_letter_max_bytes = merge!(dead_letter_max_bytes).unwrap_or(1_073_741_824);
        if dead_letter_max_bytes == 0 {
            return Err(ConfigError::InvalidValue {
                field: "dead_letter_max_bytes",
                reason: "must be greater than 0".into(),
            });
        }
        // The "very small dead_letter_max_bytes" advisory is emitted by load()
        // (collected, then replayed after the tracing subscriber inits) so it
        // can't be silently dropped — see Config::load (F54).

        let dead_letter_check_interval_secs = merge!(dead_letter_check_interval_secs).unwrap_or(30);
        check_range(
            "dead_letter_check_interval_secs",
            dead_letter_check_interval_secs,
            1,
            3_600,
        )?;
        // Sink health-poll + stranded-segment rescan cadence (default = the
        // HEALTH_POLL_INTERVAL const). Lower it for faster stranded-segment
        // recovery; raise it to probe a flaky sink less often.
        let health_poll_interval_secs = merge!(health_poll_interval_secs)
            .unwrap_or_else(|| crate::drain::HEALTH_POLL_INTERVAL.as_secs());
        check_range(
            "health_poll_interval_secs",
            health_poll_interval_secs,
            1,
            3_600,
        )?;

        // Treat an empty / whitespace-only value as unset → "info". Otherwise an
        // empty WEIR_LOG_LEVEL="" wins the merge and main's EnvFilter::try_new("")
        // builds an empty filter that disables ALL logging silently (F58).
        let log_level = merge!(log_level)
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "info".into());

        // ── TCP + TLS ────────────────────────────────────────────────────────────
        let tcp_bind_str = merge!(tcp_bind);
        let tls_cert_path = merge!(tls_cert_path);
        let tls_key_path = merge!(tls_key_path);
        let tls_client_ca_path = merge!(tls_client_ca_path);
        let tls_handshake_timeout_secs = merge!(tls_handshake_timeout_secs).unwrap_or(10);
        // Floor at 1s like every other timeout knob: a 0 here (a plausible
        // fat-finger or a "disable the timeout" misunderstanding) makes
        // tokio::time::timeout fire IMMEDIATELY on every handshake, silently
        // rejecting 100% of TLS clients while the daemon looks healthy. Reject
        // it (and absurdly large values) at startup with a named error.
        check_range(
            "tls_handshake_timeout_secs",
            tls_handshake_timeout_secs,
            1,
            300,
        )?;

        let tcp_bind = match tcp_bind_str {
            None => None,
            Some(s) => {
                let addr = s.parse::<SocketAddr>().map_err(|_| ConfigError::InvalidValue {
                    field: "tcp_bind",
                    reason: format!(
                        "'{s}' is not a valid socket address (expected e.g. '0.0.0.0:7100' or '[::]:7100')"
                    ),
                })?;
                // Must match main.rs's `all(unix, feature = "tls")` gate exactly.
                // Testing the feature alone would accept tcp_bind on a Windows
                // build that has no listener layer to run it — config would say
                // yes and the daemon would then listen on nothing, which is the
                // silent failure this check exists to prevent.
                if !cfg!(all(unix, feature = "tls")) {
                    return Err(ConfigError::InvalidValue {
                        field: "tcp_bind",
                        reason: if cfg!(unix) {
                            "tcp_bind is set but this binary was built without the 'tls' \
                             feature; rebuild with --features tls \
                             (plaintext TCP is never exposed)"
                        } else {
                            "tcp_bind is set but this is a non-Unix build, where weir-server \
                             has no listener layer at all; the 'tls' feature cannot change that"
                        }
                        .to_string(),
                    });
                }
                // Validate each required TLS path field individually so we
                // can produce `&'static str` field names for ConfigError.
                macro_rules! require_tls_path {
                    ($fname:literal, $opt:expr) => {{
                        let path = $opt.as_ref().ok_or(ConfigError::InvalidValue {
                            field: $fname,
                            reason: concat!($fname, " is required when tcp_bind is set")
                                .to_string(),
                        })?;
                        // Format-validate (absolute, no `..`, no null bytes) like
                        // socket_path/wab_dir, which the TLS paths previously skipped
                        // (S42), before the existence check.
                        validate_path_format($fname, path)?;
                        if !path.exists() {
                            return Err(ConfigError::InvalidValue {
                                field: $fname,
                                reason: format!("{} '{}' does not exist", $fname, path.display()),
                            });
                        }
                    }};
                }
                require_tls_path!("tls_cert_path", tls_cert_path);
                require_tls_path!("tls_key_path", tls_key_path);
                require_tls_path!("tls_client_ca_path", tls_client_ca_path);
                Some(addr)
            }
        };

        Ok(Config {
            socket_path,
            wab_dir,
            shard_count,
            worker_count,
            batch_size,
            batch_deadline_ms,
            wab_segment_max_bytes,
            wab_segment_max_age_secs,
            wab_segment_max_lifetime_secs,
            wab_max_bytes,
            wab_compression,
            wab_compression_level,
            wab_dir_lock,
            max_connections,
            max_payload_bytes,
            max_batch_records,
            metrics_port,
            metrics_bind,
            metrics_max_connections,
            livez_checks,
            peer_uid_check,
            admin_socket_enabled,
            admin_socket_path,
            shutdown_timeout_secs,
            drain_shutdown_budget_secs,
            connection_read_timeout_secs,
            sink_type,
            sink_url: RedactedUrl(sink_url),
            sink_timeout_secs,
            sink_max_batch_size,
            sink_send_idempotency_key,
            sink_http_concurrency,
            sink_http_batch,
            sink_max_retries,
            sink_retry_base_delay_ms,
            #[cfg(feature = "mysql-sink")]
            sink_mysql_table,
            #[cfg(feature = "mysql-sink")]
            sink_mysql_column,
            #[cfg(feature = "mysql-sink")]
            sink_mysql_id_column,
            #[cfg(feature = "mysql-sink")]
            sink_mysql_insert_mode,
            #[cfg(feature = "postgres-sink")]
            sink_postgres_table,
            #[cfg(feature = "postgres-sink")]
            sink_postgres_column,
            #[cfg(feature = "postgres-sink")]
            sink_postgres_id_column,
            #[cfg(feature = "postgres-sink")]
            sink_postgres_insert_mode,
            #[cfg(feature = "clickhouse-sink")]
            sink_clickhouse_database,
            #[cfg(feature = "clickhouse-sink")]
            sink_clickhouse_table,
            #[cfg(feature = "clickhouse-sink")]
            sink_clickhouse_column,
            sink_s3_bucket,
            sink_s3_region,
            sink_s3_endpoint,
            sink_s3_force_path_style,
            sink_s3_prefix,
            sink_s3_partition,
            sink_s3_framing,
            sink_s3_compression,
            sink_s3_access_key_id,
            sink_s3_secret_access_key,
            sink_s3_storage_class,
            sink_s3_sse,
            sink_s3_sse_kms_key_id,
            dead_letter_max_bytes,
            dead_letter_check_interval_secs,
            health_poll_interval_secs,
            log_level,
            tcp_bind,
            tls_cert_path,
            tls_key_path,
            tls_client_ca_path,
            tls_handshake_timeout_secs,
        })
    }
}

// ── Path validation ───────────────────────────────────────────────────────────

impl Config {
    /// The drain's backstop commit timeout: at least 60 s and at least twice
    /// the sink's own timeout, so it fires only when a sink ignores its own.
    pub(crate) fn commit_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.sink_timeout_secs.saturating_mul(2).max(60))
    }

    /// Resolves the admin socket setting (Foundations spec §11, §6 step 7):
    /// disabled, the operator's explicit path (already validated by
    /// `from_layers`), or the path derived from `wab_dir`, which is
    /// `DerivedUnusable` when it breaks a static rule so admin is disabled
    /// rather than startup failing.
    pub(crate) fn admin_socket(&self) -> AdminSocketSetting {
        if !self.admin_socket_enabled {
            return AdminSocketSetting::Disabled;
        }
        if let Some(p) = &self.admin_socket_path {
            return AdminSocketSetting::Explicit(p.clone());
        }
        let Some(p) = weir_status::admin::default_socket_path(&self.wab_dir) else {
            return AdminSocketSetting::DerivedUnusable {
                reason_code: "no_parent",
                path: None,
            };
        };
        match admin_path_problem(&p, &self.wab_dir, &self.socket_path) {
            None => AdminSocketSetting::Derived(p),
            Some(problem) => AdminSocketSetting::DerivedUnusable {
                reason_code: problem.reason_code(),
                path: Some(p),
            },
        }
    }

    /// Post-validation advisories about a valid but risky configuration,
    /// replayed through `tracing` by the caller like the other load warnings.
    ///
    /// Plain insert mode without an `id_column` (spec §4.7, D6): a duplicate
    /// key can then only be resolved by bisecting the batch, and every
    /// duplicate row is dead-lettered because it is not provably the record
    /// already stored. That is lossless but fills the DL, and an all-duplicate
    /// batch whose 2N−1 statements outrun `sink_timeout_secs` never completes.
    /// With an `id_column` a duplicate is recognised as the same record and
    /// counts as committed.
    pub(crate) fn advisory_warnings(&self) -> Vec<String> {
        match self.sink_type {
            #[cfg(feature = "mysql-sink")]
            SinkType::Mysql
                if self.sink_mysql_insert_mode == crate::sink::mysql::InsertMode::Plain
                    && self.sink_mysql_id_column.is_none() =>
            {
                vec![plain_without_id_column("mysql", "ignore")]
            }
            #[cfg(feature = "postgres-sink")]
            SinkType::Postgres
                if self.sink_postgres_insert_mode == crate::sink::postgres::InsertMode::Plain
                    && self.sink_postgres_id_column.is_none() =>
            {
                vec![plain_without_id_column(
                    "postgres",
                    "on_conflict_do_nothing",
                )]
            }
            _ => Vec::new(),
        }
    }
}

/// The advisory for [`Config::advisory_warnings`]: names the setting, the cost
/// and both fixes.
#[cfg(any(feature = "mysql-sink", feature = "postgres-sink"))]
fn plain_without_id_column(sink: &str, idempotent_mode: &str) -> String {
    format!(
        "sink_{sink}_insert_mode = \"plain\" without sink_{sink}_id_column: every \
         duplicate-key row will be dead-lettered (it cannot be proven to be the \
         record already stored), and an all-duplicate batch can exceed \
         sink_timeout_secs and be retried indefinitely; set sink_{sink}_id_column \
         to a UNIQUE column, or use insert_mode = \"{idempotent_mode}\""
    )
}

/// Validates a directory path that must already exist.
/// Returns the canonicalized path.
pub(crate) fn validate_path(field: &'static str, path: &Path) -> Result<PathBuf, ConfigError> {
    validate_path_format_inner(field, path)?;

    let canonical = std::fs::canonicalize(path).map_err(|e| ConfigError::PathInvalid {
        field,
        reason: format!("cannot canonicalize '{}': {e}", path.display()),
    })?;

    if !canonical.is_absolute() {
        return Err(ConfigError::PathInvalid {
            field,
            reason: format!(
                "canonicalized path '{}' is not absolute",
                canonical.display()
            ),
        });
    }
    if canonical.components().any(|c| c == Component::ParentDir) {
        return Err(ConfigError::PathInvalid {
            field,
            reason: format!(
                "canonicalized path '{}' contains '..' components",
                canonical.display()
            ),
        });
    }

    Ok(canonical)
}

/// Format-only check (absolute, no `..`, no null bytes). Does not require the
/// path to exist — used for socket_path which is created at bind time.
fn validate_path_format(field: &'static str, path: &Path) -> Result<(), ConfigError> {
    validate_path_format_inner(field, path).map(|_| ())
}

fn validate_path_format_inner<'a>(
    field: &'static str,
    path: &'a Path,
) -> Result<&'a Path, ConfigError> {
    if !path.is_absolute() {
        return Err(ConfigError::PathInvalid {
            field,
            reason: format!("'{}' is not absolute", path.display()),
        });
    }
    if path.components().any(|c| c == Component::ParentDir) {
        return Err(ConfigError::PathInvalid {
            field,
            reason: format!("'{}' contains '..' components", path.display()),
        });
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        if path.as_os_str().as_bytes().contains(&0u8) {
            return Err(ConfigError::PathInvalid {
                field,
                reason: "path contains a null byte".into(),
            });
        }
    }
    Ok(path)
}

// ── Bound checking helper ─────────────────────────────────────────────────────

fn check_range<T>(field: &'static str, value: T, min: T, max: T) -> Result<(), ConfigError>
where
    T: PartialOrd + fmt::Display,
{
    if value < min || value > max {
        Err(ConfigError::InvalidValue {
            field,
            reason: format!("{value} is out of range [{min}, {max}]"),
        })
    } else {
        Ok(())
    }
}

// ── Boolean parsing helper ──────────────────────────────────────────────────────

/// Lenient boolean parse for env-var and CLI string values. Accepts the common
/// spellings (`true`/`false`, `1`/`0`, `yes`/`no`, `on`/`off`) case-insensitively
/// and trims surrounding whitespace.
///
/// `bool::from_str` — the previous parser for these fields — accepted only the
/// exact lowercase `true`/`false`, so `WEIR_PEER_UID_CHECK=1` or
/// `--sink-send-idempotency-key TRUE` aborted startup with an opaque parse error
/// (F57). TOML booleans are unaffected (they have a native bool type).
pub(crate) fn parse_bool(field: &'static str, raw: &str) -> Result<bool, ConfigError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        _ => Err(ConfigError::InvalidValue {
            field,
            reason: format!(
                "'{}' is not a valid boolean; use true/false, 1/0, yes/no, or on/off",
                raw.trim()
            ),
        }),
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn tmp_dir(label: &str) -> PathBuf {
        let dir = crate::testutil::scratch_dir(&format!("cfg_{label}"));
        crate::testutil::mkdir_p(&dir);
        dir
    }

    fn layers_with_wab(wab_dir: PathBuf) -> Result<Config, ConfigError> {
        Config::from_layers(
            PartialConfig {
                wab_dir: Some(wab_dir),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig::empty(),
        )
    }

    #[test]
    fn defaults_applied_for_non_path_fields() {
        let dir = tmp_dir("defaults");
        let c = layers_with_wab(dir.clone()).unwrap();
        assert_eq!(c.shard_count, 1);
        // worker_count defaults to shard_count (1 by default) — no idle worker.
        assert_eq!(c.worker_count, 1);
        assert_eq!(c.batch_size, 256);
        assert_eq!(c.batch_deadline_ms, 1);
        assert_eq!(c.wab_segment_max_bytes, 256 * 1024 * 1024);
        assert_eq!(c.wab_segment_max_age_secs, 0);
        // Both seal timers are opt-in. A default that sealed on a timer would
        // change delivery timing for every existing deployment on upgrade.
        assert_eq!(c.wab_segment_max_lifetime_secs, 0);
        assert_eq!(c.max_connections, 256);
        assert_eq!(c.max_payload_bytes, MAX_PAYLOAD_HARD_CAP);
        assert_eq!(c.metrics_port, 9185);
        // Secure-by-design: /metrics binds localhost by default, never 0.0.0.0 —
        // catches a regression that would expose the unauthenticated endpoint.
        assert_eq!(
            c.metrics_bind,
            std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)
        );
        assert_eq!(c.shutdown_timeout_secs, 30);
        assert_eq!(c.connection_read_timeout_secs, 30);
        assert_eq!(c.sink_type, SinkType::Noop);
        assert!(c.sink_url.is_none());
        assert_eq!(c.sink_timeout_secs, 10);
        assert_eq!(c.sink_max_batch_size, 100);
        assert!(c.sink_send_idempotency_key);
        assert_eq!(c.sink_http_concurrency, 8);
        assert_eq!(c.sink_http_batch, "none");
        assert_eq!(c.sink_max_retries, 3);
        assert_eq!(c.sink_retry_base_delay_ms, 100);
        #[cfg(feature = "mysql-sink")]
        assert_eq!(c.sink_mysql_table, "weir_records");
        #[cfg(feature = "mysql-sink")]
        assert_eq!(c.sink_mysql_column, "payload");
        #[cfg(feature = "mysql-sink")]
        assert_eq!(
            c.sink_mysql_insert_mode,
            crate::sink::mysql::InsertMode::Ignore
        );
        assert_eq!(c.dead_letter_max_bytes, 1_073_741_824);
        assert_eq!(c.dead_letter_check_interval_secs, 30);
        assert_eq!(c.health_poll_interval_secs, 30);
        assert_eq!(c.log_level, "info");
        fs::remove_dir_all(dir).ok();
    }

    /// When `worker_count` is not explicitly set, it defaults to the resolved
    /// `shard_count`. This ensures there is no idle worker in the default
    /// single-shard config, and that scaling shard_count automatically scales
    /// the worker pool.
    #[test]
    fn worker_count_defaults_to_shard_count() {
        let dir = tmp_dir("worker_follows_shard");
        // shard_count=4, worker_count unset → resolved worker_count must be 4.
        let c = Config::from_layers(
            PartialConfig::empty(),
            PartialConfig::empty(),
            PartialConfig {
                wab_dir: Some(dir.clone()),
                shard_count: Some(4),
                ..PartialConfig::empty()
            },
        )
        .unwrap();
        assert_eq!(c.shard_count, 4);
        assert_eq!(
            c.worker_count, 4,
            "worker_count should default to shard_count (4) when not explicitly set"
        );
        fs::remove_dir_all(dir).ok();
    }

    /// F53: a valid shard_count of 65..=256 with worker_count unset must NOT be
    /// rejected. The defaulted worker_count is capped at its own max (64) instead
    /// of inheriting the larger shard_count and failing the range check.
    #[test]
    fn large_shard_count_with_defaulted_worker_count_is_accepted() {
        let dir = tmp_dir("large_shard");
        let c = Config::from_layers(
            PartialConfig::empty(),
            PartialConfig::empty(),
            PartialConfig {
                wab_dir: Some(dir.clone()),
                shard_count: Some(128),
                ..PartialConfig::empty()
            },
        )
        .expect("shard_count=128 with defaulted worker_count must be accepted");
        assert_eq!(c.shard_count, 128);
        assert_eq!(c.worker_count, 64, "defaulted worker_count caps at 64");
        fs::remove_dir_all(dir).ok();
    }

    /// An EXPLICIT worker_count above the max is still rejected.
    #[test]
    fn explicit_worker_count_over_max_is_rejected() {
        let dir = tmp_dir("explicit_worker_over");
        let err = Config::from_layers(
            PartialConfig::empty(),
            PartialConfig::empty(),
            PartialConfig {
                wab_dir: Some(dir.clone()),
                shard_count: Some(128),
                worker_count: Some(128),
                ..PartialConfig::empty()
            },
        )
        .unwrap_err();
        assert!(err.to_string().contains("worker_count"), "{err}");
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn file_layer_overrides_defaults() {
        let dir = tmp_dir("file_override");
        let c = Config::from_layers(
            PartialConfig::empty(),
            PartialConfig::empty(),
            PartialConfig {
                wab_dir: Some(dir.clone()),
                shard_count: Some(4),
                worker_count: Some(8),
                log_level: Some("debug".into()),
                ..PartialConfig::empty()
            },
        )
        .unwrap();
        assert_eq!(c.shard_count, 4);
        assert_eq!(c.worker_count, 8);
        assert_eq!(c.log_level, "debug");
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn env_layer_overrides_file() {
        let dir = tmp_dir("env_override");
        let c = Config::from_layers(
            PartialConfig::empty(),
            PartialConfig {
                wab_dir: Some(dir.clone()),
                shard_count: Some(2),
                ..PartialConfig::empty()
            },
            PartialConfig {
                wab_dir: Some(dir.clone()),
                shard_count: Some(8),
                ..PartialConfig::empty()
            },
        )
        .unwrap();
        assert_eq!(c.shard_count, 2, "env should override file");
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn cli_layer_overrides_env() {
        let dir = tmp_dir("cli_override");
        let c = Config::from_layers(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                shard_count: Some(1),
                ..PartialConfig::empty()
            },
            PartialConfig {
                wab_dir: Some(dir.clone()),
                shard_count: Some(4),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
        )
        .unwrap();
        assert_eq!(c.shard_count, 1, "CLI should override env");
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn shard_count_out_of_range_rejected() {
        let dir = tmp_dir("range_shard");
        let err = Config::from_layers(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                shard_count: Some(0),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig::empty(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("shard_count"), "{err}");
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn max_payload_bytes_above_hard_cap_rejected() {
        let dir = tmp_dir("payload_cap");
        let err = Config::from_layers(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                max_payload_bytes: Some(MAX_PAYLOAD_HARD_CAP + 1),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig::empty(),
        )
        .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("MAX_PAYLOAD_HARD_CAP"), "{msg}");
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn dead_letter_max_bytes_zero_rejected() {
        let dir = tmp_dir("dl_zero");
        let err = Config::from_layers(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                dead_letter_max_bytes: Some(0),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig::empty(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("dead_letter_max_bytes"), "{err}");
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn dead_letter_check_interval_out_of_range_rejected() {
        let dir = tmp_dir("dl_interval");
        let err = Config::from_layers(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                dead_letter_check_interval_secs: Some(3601),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig::empty(),
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("dead_letter_check_interval_secs"),
            "{err}"
        );
        fs::remove_dir_all(dir).ok();
    }

    // ── wab_segment_max_bytes ─────────────────────────────────────────────────

    #[test]
    fn wab_segment_max_bytes_below_minimum_rejected() {
        let dir = tmp_dir("seg_too_small");
        let err = Config::from_layers(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                wab_segment_max_bytes: Some(4095),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig::empty(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("wab_segment_max_bytes"), "{err}");
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn wab_segment_max_bytes_above_maximum_rejected() {
        let dir = tmp_dir("seg_too_big");
        let err = Config::from_layers(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                wab_segment_max_bytes: Some(4 * 1024 * 1024 * 1024 + 1),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig::empty(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("wab_segment_max_bytes"), "{err}");
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn wab_segment_max_bytes_accepts_in_range_values() {
        let dir = tmp_dir("seg_ok");
        let c = Config::from_layers(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                wab_segment_max_bytes: Some(64 * 1024),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig::empty(),
        )
        .unwrap();
        assert_eq!(c.wab_segment_max_bytes, 64 * 1024);
        fs::remove_dir_all(dir).ok();
    }

    // ── Bounded scalar knobs: every check_range-guarded field ──────────────────

    /// Sets one knob to an out-of-range value on an otherwise-default config and
    /// asserts `from_layers` rejects it, naming the field in the error.
    fn assert_knob_rejected(label: &str, field: &str, mutate: impl FnOnce(&mut PartialConfig)) {
        let dir = tmp_dir(label);
        let mut p = PartialConfig {
            wab_dir: Some(dir.clone()),
            ..PartialConfig::empty()
        };
        mutate(&mut p);
        let err =
            Config::from_layers(p, PartialConfig::empty(), PartialConfig::empty()).unwrap_err();
        assert!(
            err.to_string().contains(field),
            "{field}: out-of-range value must be rejected and name the field, got: {err}"
        );
        fs::remove_dir_all(dir).ok();
    }

    /// Pins the range guard on every bounded scalar knob that the dedicated
    /// shard_count / wab_segment_max_bytes / dead_letter_* tests above don't
    /// already cover. They share the `check_range` helper (range tested there),
    /// but each call wires a distinct field+bounds — this catches a future edit
    /// that drops or mis-wires one knob's guard. Each case sets exactly one knob
    /// just past a bound; all others default to in-range, so only the target
    /// field's check fires.
    /// Drift guard: every sink the daemon accepts must be named in the README's
    /// "Built-in sinks" line.
    ///
    /// This exists because it already went wrong. The 2.1.0 release added the S3
    /// sink, updated the README's sink *count* and its crates table, and left the
    /// prose list saying five — so the README announced `s3` in one paragraph and
    /// omitted it from the list 27 lines later. A count is easy to grep for and
    /// remember; a prose list is not, which is exactly why it needs a test.
    ///
    /// Gated on the full sink feature set so the assertion is exhaustive: under a
    /// partial build `SinkType::parse` rejects the absent sinks and the test would
    /// silently check less than it claims. CI runs `--all-features`.
    #[cfg(all(
        feature = "http-sink",
        feature = "mysql-sink",
        feature = "postgres-sink",
        feature = "clickhouse-sink",
        feature = "s3-sink"
    ))]
    #[test]
    fn readme_lists_every_sink_the_daemon_accepts() {
        const README: &str = include_str!("../../../../README.md");
        // The canonical set. Adding a sink means adding it here, which is the
        // prompt to add it to the README in the same change.
        const SINKS: &[&str] = &["noop", "http", "mysql", "postgres", "clickhouse", "s3"];

        let line = README
            .lines()
            .find(|l| l.contains("Built-in sinks:"))
            .expect("README must carry a 'Built-in sinks:' line");
        // The list wraps, so take it and the following few lines.
        let start = README.find(line).unwrap();
        let block: String = README[start..]
            .lines()
            .take(4)
            .collect::<Vec<_>>()
            .join(" ");

        for sink in SINKS {
            assert!(
                SinkType::parse(sink).is_ok(),
                "{sink} is in the canonical list but the daemon rejects it"
            );
            assert!(
                block.contains(&format!("`{sink}`")),
                "the README's 'Built-in sinks' block does not name `{sink}`:\n{block}"
            );
        }
    }

    /// An unknown `sink_type` (a typo such as `s4`) must list every sink the
    /// daemon accepts, so the operator can see the one they meant. The list
    /// once left out `s3`, which `--help` and `SinkType::parse` both accept.
    #[test]
    fn unknown_sink_type_error_lists_every_sink() {
        let err = SinkType::parse("s4").unwrap_err().to_string();
        for sink in ["noop", "http", "mysql", "postgres", "clickhouse", "s3"] {
            assert!(
                err.contains(&format!("'{sink}'")),
                "the unknown-sink-type error does not name '{sink}': {err}"
            );
        }
    }

    #[test]
    fn bounded_scalar_knobs_reject_out_of_range() {
        assert_knob_rejected("rng_batch_size", "batch_size", |p| p.batch_size = Some(0));
        assert_knob_rejected("rng_batch_deadline", "batch_deadline_ms", |p| {
            p.batch_deadline_ms = Some(0)
        });
        assert_knob_rejected("rng_seg_age", "wab_segment_max_age_secs", |p| {
            p.wab_segment_max_age_secs = Some(86_401)
        });
        assert_knob_rejected("rng_seg_life", "wab_segment_max_lifetime_secs", |p| {
            p.wab_segment_max_lifetime_secs = Some(86_401)
        });
        assert_knob_rejected("rng_max_conn", "max_connections", |p| {
            p.max_connections = Some(0)
        });
        assert_knob_rejected("rng_metrics_conn", "metrics_max_connections", |p| {
            p.metrics_max_connections = Some(0)
        });
        assert_knob_rejected("rng_read_to", "connection_read_timeout_secs", |p| {
            p.connection_read_timeout_secs = Some(0)
        });
        assert_knob_rejected("rng_hs_to", "tls_handshake_timeout_secs", |p| {
            p.tls_handshake_timeout_secs = Some(0)
        });
        assert_knob_rejected("rng_sink_to", "sink_timeout_secs", |p| {
            p.sink_timeout_secs = Some(0)
        });
        assert_knob_rejected("rng_sink_batch", "sink_max_batch_size", |p| {
            p.sink_max_batch_size = Some(0)
        });
        assert_knob_rejected("rng_sink_conc", "sink_http_concurrency", |p| {
            p.sink_http_concurrency = Some(0)
        });
        assert_knob_rejected("rng_sink_retries", "sink_max_retries", |p| {
            p.sink_max_retries = Some(101)
        });
        assert_knob_rejected("rng_retry_delay", "sink_retry_base_delay_ms", |p| {
            p.sink_retry_base_delay_ms = Some(0)
        });
        assert_knob_rejected("rng_health_poll", "health_poll_interval_secs", |p| {
            p.health_poll_interval_secs = Some(3_601)
        });
        // Bespoke `== 0` guards (not check_range, but the same "a 0 must not boot a
        // broken daemon" contract): a zero payload cap, metrics port, or shutdown
        // timeout is a foreseeable fat-finger that would break ingest / metrics /
        // graceful drain.
        assert_knob_rejected("rng_max_payload", "max_payload_bytes", |p| {
            p.max_payload_bytes = Some(0)
        });
        assert_knob_rejected("rng_metrics_port", "metrics_port", |p| {
            p.metrics_port = Some(0)
        });
        assert_knob_rejected("rng_shutdown_to", "shutdown_timeout_secs", |p| {
            p.shutdown_timeout_secs = Some(0)
        });
    }

    // ── Sink: MySQL ───────────────────────────────────────────────────────────

    #[cfg(feature = "mysql-sink")]
    #[test]
    fn sink_type_mysql_requires_url() {
        let dir = tmp_dir("mysql_no_url");
        let err = Config::from_layers(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                sink_type: Some("mysql".into()),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig::empty(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("sink_url"), "{err}");
        fs::remove_dir_all(dir).ok();
    }

    #[cfg(feature = "mysql-sink")]
    #[test]
    fn sink_type_mysql_accepts_url() {
        let dir = tmp_dir("mysql_url");
        let c = Config::from_layers(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                sink_type: Some("mysql".into()),
                sink_url: Some("mysql://u:p@host/db".into()),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig::empty(),
        )
        .unwrap();
        assert_eq!(c.sink_type, SinkType::Mysql);
        assert_eq!(
            c.sink_mysql_insert_mode,
            crate::sink::mysql::InsertMode::Ignore
        );
        fs::remove_dir_all(dir).ok();
    }

    #[cfg(feature = "mysql-sink")]
    #[test]
    fn sink_mysql_insert_mode_parses() {
        for (input, expected) in [
            ("ignore", crate::sink::mysql::InsertMode::Ignore),
            ("plain", crate::sink::mysql::InsertMode::Plain),
        ] {
            let dir = tmp_dir(&format!("mysql_mode_{input}"));
            let c = Config::from_layers(
                PartialConfig {
                    wab_dir: Some(dir.clone()),
                    sink_type: Some("mysql".into()),
                    sink_url: Some("mysql://u:p@h/d".into()),
                    sink_mysql_insert_mode: Some(input.into()),
                    ..PartialConfig::empty()
                },
                PartialConfig::empty(),
                PartialConfig::empty(),
            )
            .unwrap();
            assert_eq!(c.sink_mysql_insert_mode, expected);
            fs::remove_dir_all(dir).ok();
        }
    }

    /// Spec §4.7 (D6): plain mode without an `id_column` dead-letters every
    /// duplicate row, and an all-duplicate batch can outrun the sink timeout.
    /// The operator hears about it at startup, not from a full DL.
    #[cfg(all(feature = "mysql-sink", feature = "postgres-sink"))]
    #[test]
    fn plain_mode_without_an_id_column_warns_at_config_load() {
        let load = |sink: &str, mode: Option<&str>, id: Option<&str>| {
            let dir = tmp_dir(&format!("plain_warn_{sink}_{mode:?}_{id:?}"));
            let mut cli = PartialConfig {
                wab_dir: Some(dir.clone()),
                sink_type: Some(sink.into()),
                sink_url: Some(format!("{sink}://u:p@h/d")),
                ..PartialConfig::empty()
            };
            match sink {
                "mysql" => {
                    cli.sink_mysql_insert_mode = mode.map(Into::into);
                    cli.sink_mysql_id_column = id.map(Into::into);
                }
                _ => {
                    cli.sink_postgres_insert_mode = mode.map(Into::into);
                    cli.sink_postgres_id_column = id.map(Into::into);
                }
            }
            // Through the same assembly `load()` returns, so a WARN that
            // never reaches the operator fails here too.
            let (_, w) = Config::from_layers_with_warnings(
                cli,
                PartialConfig::empty(),
                PartialConfig::empty(),
                Vec::new(),
            )
            .unwrap();
            fs::remove_dir_all(dir).ok();
            w
        };

        for sink in ["mysql", "postgres"] {
            let w = load(sink, Some("plain"), None);
            assert_eq!(w.len(), 1, "{sink}: {w:?}");
            assert!(
                w[0].contains(&format!("sink_{sink}_insert_mode = \"plain\""))
                    && w[0].contains(&format!("sink_{sink}_id_column"))
                    && w[0].contains("dead-letter"),
                "{sink}: the warning must name the setting, the fix and the cost: {}",
                w[0]
            );
            assert!(
                load(sink, Some("plain"), Some("record_id")).is_empty(),
                "{sink}"
            );
            assert!(
                load(sink, None, None).is_empty(),
                "{sink}: the default mode is idempotent"
            );
        }
        // The idempotent alternatives are named in the advice.
        assert!(load("mysql", Some("plain"), None)[0].contains("\"ignore\""));
        assert!(load("postgres", Some("plain"), None)[0].contains("\"on_conflict_do_nothing\""));
        // A mysql setting is irrelevant to a postgres sink and vice versa.
        let dir = tmp_dir("plain_warn_other_sink");
        let c = Config::from_layers(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                sink_type: Some("postgres".into()),
                sink_url: Some("postgres://u:p@h/d".into()),
                sink_mysql_insert_mode: Some("plain".into()),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig::empty(),
        )
        .unwrap();
        fs::remove_dir_all(dir).ok();
        assert!(c.advisory_warnings().is_empty());
    }

    #[cfg(feature = "mysql-sink")]
    #[test]
    fn sink_mysql_insert_mode_rejects_garbage() {
        let dir = tmp_dir("mysql_bad_mode");
        let err = Config::from_layers(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                sink_type: Some("mysql".into()),
                sink_url: Some("mysql://u:p@h/d".into()),
                sink_mysql_insert_mode: Some("upsert".into()),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig::empty(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("sink_mysql_insert_mode"), "{err}");
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn unknown_sink_type_rejected_with_helpful_message() {
        let dir = tmp_dir("bad_sink_type");
        let err = Config::from_layers(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                // Was "postgres" — now a valid sink type. Pick something
                // that won't ever be a real backend name to keep the test
                // forward-stable.
                sink_type: Some("definitely-not-a-real-sink".into()),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig::empty(),
        )
        .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("sink_type"), "{msg}");
        // The error message for a completely-unknown sink type always names
        // all four backends regardless of which features are compiled in,
        // because that arm fires only when the string doesn't match any of
        // the known names (known names return feature-dependent errors).
        assert!(msg.contains("noop"), "{msg}");
        assert!(msg.contains("http"), "{msg}");
        assert!(msg.contains("mysql"), "{msg}");
        assert!(msg.contains("postgres"), "{msg}");
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn invalid_sink_http_batch_rejected() {
        // A typo'd framing mode must fail fast at load (validated regardless of
        // which sink features are compiled in).
        let dir = tmp_dir("bad_http_batch");
        let err = Config::from_layers(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                sink_http_batch: Some("jsonl".into()),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig::empty(),
        )
        .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("sink_http_batch"), "{msg}");
        assert!(msg.contains("ndjson"), "{msg}");
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn sink_http_batch_ndjson_accepted() {
        let dir = tmp_dir("ndjson_http_batch");
        let c = Config::from_layers(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                sink_http_batch: Some("ndjson".into()),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig::empty(),
        )
        .unwrap();
        assert_eq!(c.sink_http_batch, "ndjson");
        fs::remove_dir_all(dir).ok();
    }

    // ── validate_path ─────────────────────────────────────────────────────────

    #[test]
    fn validate_path_rejects_relative() {
        let err = validate_path("wab_dir", Path::new("relative/path")).unwrap_err();
        assert!(err.to_string().contains("wab_dir"), "{err}");
        assert!(err.to_string().contains("not absolute"), "{err}");
    }

    #[test]
    fn validate_path_rejects_dotdot() {
        let err = validate_path("wab_dir", Path::new("/valid/../escape")).unwrap_err();
        assert!(err.to_string().contains("wab_dir"), "{err}");
        assert!(err.to_string().contains("'..'"), "{err}");
    }

    #[test]
    fn validate_path_rejects_nonexistent() {
        let err =
            validate_path("wab_dir", Path::new("/weir_cfg_test_no_such_dir_xyzzy")).unwrap_err();
        assert!(err.to_string().contains("wab_dir"), "{err}");
    }

    #[test]
    fn validate_path_accepts_existing_dir() {
        let dir = tmp_dir("vp_ok");
        assert!(validate_path("wab_dir", &dir).is_ok());
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn validate_path_format_rejects_relative() {
        let err = validate_path_format("socket_path", Path::new("relative.sock")).unwrap_err();
        assert!(err.to_string().contains("socket_path"), "{err}");
    }

    #[test]
    fn validate_path_format_accepts_nonexistent_absolute() {
        assert!(validate_path_format("socket_path", Path::new("/run/weir/weir.sock")).is_ok());
    }

    #[test]
    fn validate_path_format_matches_shared_vector() {
        // Drift guard: the same cases must produce the same accept/reject from
        // socket::validate_socket_path — see socket's twin test.
        for (path, should_pass) in crate::path_validation_test_vectors::CASES {
            assert_eq!(
                validate_path_format("test", Path::new(path)).is_ok(),
                *should_pass,
                "validate_path_format({path:?})"
            );
        }
        #[cfg(unix)]
        for (path, should_pass) in crate::path_validation_test_vectors::UNIX_ONLY_CASES {
            assert_eq!(
                validate_path_format("test", Path::new(path)).is_ok(),
                *should_pass,
                "validate_path_format({path:?})"
            );
        }
    }

    #[test]
    #[cfg(unix)]
    fn missing_config_file_reads_as_absent_not_an_error() {
        // The file layer reports "absent" (not an error, not an empty layer that
        // looks like a real file): Config::load turns it into a WARN (§3.4).
        let read =
            file::read(Path::new("/weir_test_no_such_config_file_xyzzy_12345.toml")).unwrap();
        assert!(read.is_none(), "a missing file must read as absent");
    }

    // ── §3.4 (D10): a missing config file ────────────────────────────────────

    type Loaded = Result<(Config, Vec<String>, ConfigSource), ConfigError>;

    /// Drives `Config::load_from` with a CLI layer that only sets `wab_dir`
    /// (plus `extra`), the given config path, and an empty env layer.
    fn try_load_missing(label: &str, explicit: bool, extra: PartialConfig) -> (Loaded, PathBuf) {
        let dir = tmp_dir(label);
        let path = dir.join("no-such-weir.toml");
        let cli = PartialConfig {
            wab_dir: Some(dir.clone()),
            ..extra
        };
        let result = Config::load_from(
            cli,
            ConfigPath {
                path: path.clone(),
                explicit,
            },
            || Ok(PartialConfig::empty()),
        );
        (result, path)
    }

    /// The implicit default path missing: loads, it is not an error (D10).
    fn load_missing_default(
        label: &str,
        extra: PartialConfig,
    ) -> (Config, Vec<String>, ConfigSource, PathBuf) {
        let (result, path) = try_load_missing(label, false, extra);
        let (config, warnings, source) = result
            .map_err(|e| e.to_string())
            .expect("a missing default config file must not be an error (D10)");
        (config, warnings, source, path)
    }

    fn missing_warnings<'a>(warnings: &'a [String], path: &Path) -> Vec<&'a String> {
        let p = path.display().to_string();
        warnings.iter().filter(|w| w.contains(&p)).collect()
    }

    #[cfg(feature = "http-sink")]
    fn http_sink() -> PartialConfig {
        PartialConfig {
            sink_type: Some("http".to_string()),
            sink_url: Some("http://127.0.0.1:9/ingest".to_string()),
            ..PartialConfig::empty()
        }
    }

    /// An operator's `--config <path>` that does not exist refuses to start
    /// (D10): a mistyped path must not turn a durable pipeline into a discard.
    /// It fails whatever the sink, and before the env layer is read.
    #[test]
    fn missing_explicit_config_is_an_error() {
        let (result, path) = try_load_missing("missing_explicit", true, PartialConfig::empty());
        match result {
            Err(ConfigError::ConfigFileMissing { path: p }) => assert_eq!(p, path),
            Err(e) => panic!("wrong error for a missing --config file: {e}"),
            Ok(_) => panic!("a missing --config file must be an error (D10)"),
        }

        #[cfg(feature = "http-sink")]
        {
            let (result, _) = try_load_missing("missing_explicit_http", true, http_sink());
            assert!(
                matches!(result, Err(ConfigError::ConfigFileMissing { .. })),
                "a configured sink does not excuse a missing --config file"
            );
        }

        // The file is checked before the env layer: a bad env var does not
        // mask the missing file.
        let dir = tmp_dir("missing_explicit_env");
        let path = dir.join("no-such-weir.toml");
        let result = Config::load_from(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                ..PartialConfig::empty()
            },
            ConfigPath {
                path: path.clone(),
                explicit: true,
            },
            || panic!("the env layer must not be read when --config is missing"),
        );
        assert!(
            matches!(result, Err(ConfigError::ConfigFileMissing { .. })),
            "a missing --config file must be the D10 error"
        );
    }

    /// The D10 error names the path and that it came from `--config`, and
    /// nothing else (no file contents, no env values).
    #[test]
    fn missing_explicit_config_error_display() {
        let err = ConfigError::ConfigFileMissing {
            path: PathBuf::from("/etc/weir/missing.toml"),
        };
        assert_eq!(
            err.to_string(),
            "config file /etc/weir/missing.toml (passed with --config) does not exist"
        );
        // Debug is Display: `main` returning the error prints this.
        assert_eq!(format!("{err:?}"), err.to_string());
        assert!(std::error::Error::source(&err).is_none());
    }

    /// The implicit default path missing with a real sink configured loads with
    /// no WARN at all: `main`'s INFO `config source` line says the file was not
    /// loaded. It is not an error and does not claim `--config` was passed.
    #[test]
    #[cfg(feature = "http-sink")]
    fn missing_default_config_with_a_sink_does_not_warn() {
        let (_, warnings, source, path) = load_missing_default("missing_default", http_sink());
        assert!(
            missing_warnings(&warnings, &path).is_empty(),
            "a configured sink needs no missing-file WARN: {warnings:?}"
        );
        assert_eq!(
            source,
            ConfigSource {
                path: path.clone(),
                explicit: false,
                found: false
            }
        );
    }

    /// With the default file missing and nothing else configuring a sink,
    /// `sink_type` resolves to `noop`, which acks and discards every record.
    /// That is the one WARN left: NOOP SINK, naming the default path.
    #[test]
    fn missing_default_config_with_noop_sink_warns_loudly() {
        let (config, warnings, source, path) =
            load_missing_default("missing_noop", PartialConfig::empty());
        assert!(matches!(config.sink_type, SinkType::Noop));
        let hits = missing_warnings(&warnings, &path);
        assert_eq!(hits.len(), 1, "exactly one NOOP SINK warning: {warnings:?}");
        assert!(hits[0].starts_with("NOOP SINK:"), "{hits:?}");
        assert!(hits[0].contains("default"), "{hits:?}");
        assert!(hits[0].contains("noop"), "{hits:?}");
        assert!(hits[0].contains("DISCARDED"), "{hits:?}");
        assert!(
            !hits[0].contains("--config"),
            "the default path was not passed explicitly: {hits:?}"
        );
        assert!(
            !hits[0].contains("future minor release"),
            "the old deprecation sentence is gone: {hits:?}"
        );
        assert!(!source.explicit && !source.found, "{source:?}");
    }

    /// A config file that exists produces no missing-file warning and reports
    /// itself as found.
    #[test]
    fn present_config_file_does_not_warn_missing() {
        let dir = tmp_dir("present_cfg");
        let path = dir.join("weir.toml");
        fs::write(&path, "[server]\nshard_count = 2\n").unwrap();
        let (config, warnings, source) = Config::load_from(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                ..PartialConfig::empty()
            },
            ConfigPath {
                path: path.clone(),
                explicit: true,
            },
            || Ok(PartialConfig::empty()),
        )
        .map_err(|e| e.to_string())
        .unwrap();
        assert_eq!(config.shard_count, 2);
        assert!(
            missing_warnings(&warnings, &path).is_empty(),
            "an existing file must not warn: {warnings:?}"
        );
        assert!(source.found && source.explicit, "{source:?}");
    }

    // ── TCP + TLS config ──────────────────────────────────────────────────────

    #[test]
    fn tcp_bind_invalid_addr_is_rejected() {
        let dir = tmp_dir("tcp_bad_addr");
        let mut cli = PartialConfig::empty();
        cli.tcp_bind = Some("not-an-addr".to_string());
        let err = Config::from_layers(
            cli,
            PartialConfig::empty(),
            PartialConfig {
                wab_dir: Some(dir.clone()),
                ..PartialConfig::empty()
            },
        )
        .expect_err("bad addr must fail");
        assert!(err.to_string().contains("tcp_bind"), "{err}");
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn no_tcp_bind_defaults_to_unix_only() {
        let dir = tmp_dir("tcp_none");
        let cfg = Config::from_layers(
            PartialConfig::empty(),
            PartialConfig::empty(),
            PartialConfig {
                wab_dir: Some(dir.clone()),
                ..PartialConfig::empty()
            },
        )
        .unwrap();
        assert!(cfg.tcp_bind.is_none());
        assert_eq!(cfg.tls_handshake_timeout_secs, 10);
        fs::remove_dir_all(dir).ok();
    }

    // Gated to match the guard: on a non-Unix build the feature check fires
    // first, so path validation is never reached and this test would fail.
    #[cfg(all(unix, feature = "tls"))]
    #[test]
    fn tcp_bind_without_tls_paths_is_rejected() {
        let dir = tmp_dir("tcp_no_certs");
        let mut cli = PartialConfig::empty();
        cli.tcp_bind = Some("127.0.0.1:7100".to_string());
        let err = Config::from_layers(
            cli,
            PartialConfig::empty(),
            PartialConfig {
                wab_dir: Some(dir.clone()),
                ..PartialConfig::empty()
            },
        )
        .expect_err("tcp_bind without certs must fail");
        assert!(err.to_string().contains("tls_cert_path"), "{err}");
        fs::remove_dir_all(dir).ok();
    }

    #[cfg(not(all(unix, feature = "tls")))]
    #[test]
    fn tcp_bind_without_tls_feature_is_rejected() {
        let dir = tmp_dir("tcp_no_feature");
        let mut cli = PartialConfig::empty();
        cli.tcp_bind = Some("127.0.0.1:7100".to_string());
        let err = Config::from_layers(
            cli,
            PartialConfig::empty(),
            PartialConfig {
                wab_dir: Some(dir.clone()),
                ..PartialConfig::empty()
            },
        )
        .expect_err("tcp_bind without tls feature must fail");
        // Assert the error names the missing FEATURE specifically, so this test
        // isolates the compile-time feature guard from the "path missing" error
        // (which would also contain the substring "tls").
        assert!(err.to_string().contains("feature"), "{err}");
        // And that it names the RIGHT reason for this platform: telling a
        // Windows user to "rebuild with --features tls" would send them after a
        // fix that cannot work, since the listener layer is `#[cfg(unix)]`.
        if cfg!(unix) {
            assert!(err.to_string().contains("--features tls"), "{err}");
        } else {
            assert!(err.to_string().contains("non-Unix build"), "{err}");
        }
        fs::remove_dir_all(dir).ok();
    }

    // ── parse_bool (F57) ──────────────────────────────────────────────────────

    #[test]
    fn parse_bool_truthy_values() {
        for t in [
            "true", "TRUE", "True", "1", "yes", "YES", "on", "ON", "  true  ",
        ] {
            assert!(parse_bool("field", t).unwrap(), "input {t:?}");
        }
    }

    #[test]
    fn parse_bool_falsey_values() {
        for f in [
            "false", "FALSE", "False", "0", "no", "NO", "off", "OFF", "  0  ",
        ] {
            assert!(!parse_bool("field", f).unwrap(), "input {f:?}");
        }
    }

    #[test]
    fn parse_bool_rejects_garbage_with_helpful_message() {
        let err = parse_bool("peer_uid_check", "maybe").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("peer_uid_check"), "{msg}");
        assert!(msg.contains("not a valid boolean"), "{msg}");
        // The message lists the accepted spellings.
        assert!(msg.contains("true/false"), "{msg}");
    }

    // ── RedactedUrl Debug (F59) ───────────────────────────────────────────────

    #[test]
    fn config_debug_redacts_sink_url_password() {
        let dir = tmp_dir("debug_redact");
        let c = Config::from_layers(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                // A credentialed URL — the password must never appear in Debug.
                sink_url: Some("mysql://admin:s3cr3t@db.internal:3306/weir".into()),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig::empty(),
        )
        .unwrap();
        let dbg = format!("{c:?}");
        assert!(!dbg.contains("s3cr3t"), "password leaked in Debug: {dbg}");
        assert!(
            dbg.contains("<redacted>"),
            "redaction marker missing: {dbg}"
        );
        // Scheme/user/host stay visible for operator diagnostics.
        assert!(dbg.contains("admin"), "{dbg}");
        assert!(dbg.contains("db.internal"), "{dbg}");
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn redacted_url_debug_none_is_none() {
        assert_eq!(format!("{:?}", RedactedUrl(None)), "None");
    }

    #[test]
    fn redacted_url_debug_unauthenticated_url_unchanged() {
        // No userinfo ⇒ nothing to redact; the URL is shown as-is.
        let r = RedactedUrl(Some("https://example.com/ingest".into()));
        let dbg = format!("{r:?}");
        assert!(dbg.contains("https://example.com/ingest"), "{dbg}");
        assert!(!dbg.contains("<redacted>"), "{dbg}");
    }

    /// Coverage gap (T06 / F58): an empty or whitespace-only log_level must fall
    /// back to "info", not pass an empty string through to EnvFilter::try_new("")
    /// (which would disable ALL logging).
    #[test]
    fn empty_log_level_falls_back_to_info_not_silent() {
        let dir = tmp_dir("loglevel_empty");
        let c = Config::from_layers(
            PartialConfig::empty(),
            PartialConfig::empty(),
            PartialConfig {
                wab_dir: Some(dir.clone()),
                log_level: Some(String::new()),
                ..PartialConfig::empty()
            },
        )
        .unwrap();
        assert_eq!(
            c.log_level, "info",
            "empty log_level must fall back to info"
        );
        fs::remove_dir_all(&dir).ok();

        let dir = tmp_dir("loglevel_ws");
        let c = Config::from_layers(
            PartialConfig::empty(),
            PartialConfig::empty(),
            PartialConfig {
                wab_dir: Some(dir.clone()),
                log_level: Some("   ".to_string()),
                ..PartialConfig::empty()
            },
        )
        .unwrap();
        assert_eq!(
            c.log_level, "info",
            "whitespace-only log_level must fall back to info (trim, not just is_empty)"
        );
        fs::remove_dir_all(&dir).ok();
    }

    /// Coverage gap (T14): a non-IpAddr metrics_bind is rejected at load, naming
    /// the field; a valid bare IP parses through.
    #[test]
    fn metrics_bind_invalid_ip_rejected_and_valid_parsed() {
        use std::net::{IpAddr, Ipv4Addr};
        let dir = tmp_dir("metrics_bind_bad");
        let err = Config::from_layers(
            PartialConfig::empty(),
            PartialConfig::empty(),
            PartialConfig {
                wab_dir: Some(dir.clone()),
                metrics_bind: Some("not-an-ip".to_string()),
                ..PartialConfig::empty()
            },
        )
        .unwrap_err();
        assert!(err.to_string().contains("metrics_bind"), "{err}");
        fs::remove_dir_all(&dir).ok();

        let dir = tmp_dir("metrics_bind_ok");
        let c = Config::from_layers(
            PartialConfig::empty(),
            PartialConfig::empty(),
            PartialConfig {
                wab_dir: Some(dir.clone()),
                metrics_bind: Some("0.0.0.0".to_string()),
                ..PartialConfig::empty()
            },
        )
        .unwrap();
        assert_eq!(c.metrics_bind, IpAddr::V4(Ipv4Addr::UNSPECIFIED));
        fs::remove_dir_all(&dir).ok();
    }

    /// Coverage gap (T10 / S42): when tcp_bind is set, a relative or
    /// `..`-traversing tls_*_path is rejected with PathInvalid naming the field —
    /// the same format validation socket_path/wab_dir get.
    #[cfg(feature = "tls")]
    #[test]
    fn tcp_bind_rejects_relative_or_traversing_tls_paths() {
        let dir = tmp_dir("tls_path_fmt");
        let abs_ok = dir.join("ok.pem");
        fs::write(&abs_ok, b"x").unwrap();
        let build = |cert: PathBuf, key: PathBuf, ca: PathBuf| {
            let mut cli = PartialConfig::empty();
            cli.tcp_bind = Some("127.0.0.1:7100".to_string());
            cli.tls_cert_path = Some(cert);
            cli.tls_key_path = Some(key);
            cli.tls_client_ca_path = Some(ca);
            Config::from_layers(
                cli,
                PartialConfig::empty(),
                PartialConfig {
                    wab_dir: Some(dir.clone()),
                    ..PartialConfig::empty()
                },
            )
        };

        let err = build(
            PathBuf::from("relative/cert.pem"),
            abs_ok.clone(),
            abs_ok.clone(),
        )
        .expect_err("a relative tls_cert_path must be rejected (S42)");
        assert!(matches!(err, ConfigError::PathInvalid { .. }), "{err}");
        assert!(err.to_string().contains("tls_cert_path"), "{err}");

        let err = build(abs_ok.clone(), dir.join("../escape.pem"), abs_ok.clone())
            .expect_err("a traversing tls_key_path must be rejected (S42)");
        assert!(matches!(err, ConfigError::PathInvalid { .. }), "{err}");
        assert!(err.to_string().contains("tls_key_path"), "{err}");

        fs::remove_dir_all(&dir).ok();
    }

    // ── WAB compression ───────────────────────────────────────────────────────

    #[test]
    fn wab_compression_defaults_to_none() {
        // Default OFF is load-bearing: it keeps segments at format v1, so a
        // 2.0 daemon's WAB is byte-identical to 1.x and rollback is a non-event.
        let dir = tmp_dir("compression_default");
        let c = Config::from_layers(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig::empty(),
        )
        .unwrap();
        assert_eq!(c.wab_compression, "none");
        assert_eq!(c.wab_compression_level, 1);
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn wab_compression_zstd_accepted() {
        let dir = tmp_dir("compression_zstd");
        let c = Config::from_layers(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                wab_compression: Some("zstd".into()),
                wab_compression_level: Some(9),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig::empty(),
        )
        .unwrap();
        assert_eq!(c.wab_compression, "zstd");
        assert_eq!(c.wab_compression_level, 9);
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn invalid_wab_compression_rejected() {
        let dir = tmp_dir("bad_compression");
        let err = Config::from_layers(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                wab_compression: Some("lz4".into()),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig::empty(),
        )
        .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("wab_compression"), "{msg}");
        assert!(msg.contains("zstd"), "{msg}");
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn livez_checks_defaults_to_empty() {
        let dir = tmp_dir("livez_default");
        let c = layers_with_wab(dir.clone()).unwrap();
        assert!(c.livez_checks.is_empty(), "liveness is opt-in (spec §12)");
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn livez_checks_parse_dedup_and_catalogue_order() {
        use weir_status::LivezCheck;
        let dir = tmp_dir("livez_parse");
        let c = Config::from_layers(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                livez_checks: Some(" worker_exited,no_live_shard , worker_exited,".into()),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig::empty(),
        )
        .unwrap();
        assert_eq!(
            c.livez_checks,
            vec![LivezCheck::NoLiveShard, LivezCheck::WorkerExited]
        );
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn livez_checks_rejects_an_unselectable_code() {
        let dir = tmp_dir("livez_bad");
        // `sink_down` is a real condition but never a liveness check: a restart
        // does not fix a down sink (spec §12).
        for bad in ["sink_down", "No_Live_Shard", "starting"] {
            let err = Config::from_layers(
                PartialConfig {
                    wab_dir: Some(dir.clone()),
                    livez_checks: Some(bad.into()),
                    ..PartialConfig::empty()
                },
                PartialConfig::empty(),
                PartialConfig::empty(),
            )
            .map(|_| ())
            .unwrap_err()
            .to_string();
            assert!(err.contains("livez_checks"), "{err}");
            assert!(
                err.contains("no_live_shard"),
                "the error lists the valid checks: {err}"
            );
        }
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn wab_dir_lock_defaults_to_required() {
        use crate::wab::lock::LockPolicy;
        let dir = tmp_dir("wab_dir_lock_default");
        let c = layers_with_wab(dir.clone()).unwrap();
        assert_eq!(c.wab_dir_lock, LockPolicy::Required);
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn wab_dir_lock_best_effort_accepted_and_cli_overrides_file() {
        use crate::wab::lock::LockPolicy;
        let dir = tmp_dir("wab_dir_lock_best_effort");
        let c = Config::from_layers(
            PartialConfig::empty(),
            PartialConfig::empty(),
            PartialConfig {
                wab_dir: Some(dir.clone()),
                wab_dir_lock: Some("best-effort".into()),
                ..PartialConfig::empty()
            },
        )
        .unwrap();
        assert_eq!(c.wab_dir_lock, LockPolicy::BestEffort);

        let c = Config::from_layers(
            PartialConfig {
                wab_dir_lock: Some("required".into()),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig {
                wab_dir: Some(dir.clone()),
                wab_dir_lock: Some("best-effort".into()),
                ..PartialConfig::empty()
            },
        )
        .unwrap();
        assert_eq!(
            c.wab_dir_lock,
            LockPolicy::Required,
            "CLI wins over the file"
        );
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn invalid_wab_dir_lock_rejected() {
        let dir = tmp_dir("bad_wab_dir_lock");
        // `best_effort` (underscore) is a plausible typo; it must not silently
        // select either policy.
        for bad in ["best_effort", "off", ""] {
            let err = Config::from_layers(
                PartialConfig {
                    wab_dir: Some(dir.clone()),
                    wab_dir_lock: Some(bad.into()),
                    ..PartialConfig::empty()
                },
                PartialConfig::empty(),
                PartialConfig::empty(),
            )
            .unwrap_err();
            let msg = err.to_string();
            assert!(msg.contains("wab_dir_lock"), "{msg}");
            assert!(msg.contains("best-effort"), "{msg}");
        }
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn wab_compression_level_range_is_enforced() {
        // 1..=19. Above 19 is zstd's "ultra" tier, which needs materially more
        // memory to both compress and decompress.
        assert_knob_rejected("comp_level_zero", "wab_compression_level", |p| {
            p.wab_compression_level = Some(0)
        });
        assert_knob_rejected("comp_level_ultra", "wab_compression_level", |p| {
            p.wab_compression_level = Some(20)
        });
        assert_knob_rejected("comp_level_neg", "wab_compression_level", |p| {
            p.wab_compression_level = Some(-1)
        });
    }

    #[test]
    fn wab_max_bytes_defaults_to_disabled() {
        let dir = tmp_dir("cap_default");
        let c = Config::from_layers(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig::empty(),
        )
        .unwrap();
        assert_eq!(
            c.wab_max_bytes, 0,
            "default must preserve existing behaviour"
        );
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn wab_max_bytes_accepts_a_value_that_clears_every_shard_active_segment() {
        let dir = tmp_dir("cap_ok");
        // 4 shards x 1 MiB active segments = 4 MiB un-drainable; a 64 MiB cap
        // resumes at 57.6 MiB, well clear of it.
        let c = Config::from_layers(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                shard_count: Some(4),
                wab_segment_max_bytes: Some(1024 * 1024),
                wab_max_bytes: Some(64 * 1024 * 1024),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig::empty(),
        )
        .unwrap();
        assert_eq!(c.wab_max_bytes, 64 * 1024 * 1024);
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn wab_max_bytes_below_one_segment_is_rejected() {
        // A cap under the rotation threshold would reject before a single
        // segment could fill — a configuration error, not a policy.
        let dir = tmp_dir("cap_too_small");
        let err = Config::from_layers(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                wab_segment_max_bytes: Some(64 * 1024 * 1024),
                wab_max_bytes: Some(1024),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig::empty(),
        )
        .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("wab_max_bytes"), "{msg}");
        assert!(msg.contains("wab_segment_max_bytes"), "{msg}");
        fs::remove_dir_all(dir).ok();
    }

    /// The wedge the whole-branch review reproduced: `wab_max_bytes ==
    /// wab_segment_max_bytes` passed the old `cap >= one segment` check, but with
    /// two shards the two active `.wab` files together sat above the cap while
    /// each stayed below its own rotation threshold. Nothing sealed, nothing
    /// drained, and bytes never fell back under the resume line — ingest was dead
    /// until restart with a healthy sink. Config must refuse it up front.
    #[test]
    fn wab_max_bytes_sized_for_one_shard_is_rejected_when_there_are_more() {
        let dir = tmp_dir("cap_one_shard_many");
        let err = Config::from_layers(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                shard_count: Some(2),
                wab_segment_max_bytes: Some(65536),
                wab_max_bytes: Some(65536),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig::empty(),
        )
        .unwrap_err();
        let msg = err.to_string();
        // The operator needs all three inputs and the number to set, not just
        // "you were wrong".
        assert!(msg.contains("wab_max_bytes"), "{msg}");
        assert!(msg.contains("wab_segment_max_bytes"), "{msg}");
        assert!(msg.contains("shard_count"), "{msg}");
        // floor = 2 * 65536 = 131072; minimum = (131072 / 9 + 1) * 10 = 145640.
        assert!(
            msg.contains("145640"),
            "the error must state the minimum that would be accepted: {msg}"
        );
        fs::remove_dir_all(dir).ok();
    }

    /// The stated minimum must actually be accepted, and one step below it must
    /// not — otherwise the message sends operators to a value that still fails.
    #[test]
    fn wab_max_bytes_minimum_from_the_error_message_is_exactly_the_boundary() {
        let build = |dir: &PathBuf, cap: u64| {
            Config::from_layers(
                PartialConfig {
                    wab_dir: Some(dir.clone()),
                    shard_count: Some(2),
                    wab_segment_max_bytes: Some(65536),
                    wab_max_bytes: Some(cap),
                    ..PartialConfig::empty()
                },
                PartialConfig::empty(),
                PartialConfig::empty(),
            )
        };
        let dir = tmp_dir("cap_boundary");
        assert!(
            build(&dir, 145_640).is_ok(),
            "the minimum the error names must be accepted"
        );
        assert!(
            build(&dir, 145_639).is_err(),
            "one byte below the named minimum must still be rejected"
        );
        fs::remove_dir_all(dir).ok();
    }

    /// A single-shard cap set exactly at one segment is now rejected too: the
    /// resume line is `cap / 10 * 9`, which is below the one active segment that
    /// cannot seal, so that config wedges just as surely as the multi-shard one.
    #[test]
    fn wab_max_bytes_equal_to_one_segment_is_rejected_even_on_a_single_shard() {
        let dir = tmp_dir("cap_equal_one_seg");
        let err = Config::from_layers(
            PartialConfig {
                wab_dir: Some(dir.clone()),
                shard_count: Some(1),
                wab_segment_max_bytes: Some(65536),
                wab_max_bytes: Some(65536),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig::empty(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("wab_max_bytes"), "{err}");
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn drain_shutdown_budget_defaults_to_ten_seconds() {
        let dir = tmp_dir("budget_default");
        let c = layers_with_wab(dir.clone()).unwrap();
        // Spec §13: 10 s, counted from the flusher joins (owner decision).
        assert_eq!(c.drain_shutdown_budget_secs, 10);
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn drain_shutdown_budget_accepts_zero_and_an_hour_and_rejects_more() {
        for ok in [0u64, 3600] {
            let dir = tmp_dir(&format!("budget_ok_{ok}"));
            let c = Config::from_layers(
                PartialConfig {
                    wab_dir: Some(dir.clone()),
                    drain_shutdown_budget_secs: Some(ok),
                    ..PartialConfig::empty()
                },
                PartialConfig::empty(),
                PartialConfig::empty(),
            )
            .unwrap();
            // 0 is legal: "seal, hand off, abandon whatever is in flight".
            assert_eq!(c.drain_shutdown_budget_secs, ok);
            fs::remove_dir_all(dir).ok();
        }
        assert_knob_rejected("rng_drain_budget", "drain_shutdown_budget_secs", |p| {
            p.drain_shutdown_budget_secs = Some(3601)
        });
    }

    // ── admin socket (Foundations spec §11, Task 6.2) ─────────────────────────

    #[test]
    fn admin_socket_defaults_to_enabled_and_derived() {
        let dir = tmp_dir("admin_default");
        let c = layers_with_wab(dir.clone()).unwrap();
        assert!(c.admin_socket_enabled);
        assert_eq!(c.admin_socket_path, None);
        let want = weir_status::admin::default_socket_path(&c.wab_dir).unwrap();
        assert_eq!(c.admin_socket(), AdminSocketSetting::Derived(want));
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn admin_socket_can_be_disabled_from_the_file() {
        let dir = tmp_dir("admin_disabled");
        let c = Config::from_layers(
            PartialConfig::empty(),
            PartialConfig::empty(),
            PartialConfig {
                wab_dir: Some(dir.clone()),
                admin_socket_enabled: Some(false),
                admin_socket_path: Some(PathBuf::from("/run/weir-admin/a.sock")),
                ..PartialConfig::empty()
            },
        )
        .unwrap();
        assert_eq!(c.admin_socket(), AdminSocketSetting::Disabled);
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn an_explicit_admin_path_is_used_verbatim() {
        let dir = tmp_dir("admin_explicit");
        let c = Config::from_layers(
            PartialConfig {
                admin_socket_path: Some(PathBuf::from("/run/weir-admin/a.sock")),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig {
                wab_dir: Some(dir.clone()),
                ..PartialConfig::empty()
            },
        )
        .unwrap();
        assert_eq!(
            c.admin_socket(),
            AdminSocketSetting::Explicit(PathBuf::from("/run/weir-admin/a.sock"))
        );
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn invalid_explicit_admin_paths_are_rejected() {
        let dir = tmp_dir("admin_invalid");
        // wab_dir is canonicalized by `validate_path` (/var -> /private/var on
        // macOS), so the "inside wab_dir" case must use the canonical form.
        let under_wab = std::fs::canonicalize(&dir).unwrap().join("admin.sock");
        let long = PathBuf::from(format!("/{}", "a".repeat(103)));
        let cases: Vec<(PathBuf, &str)> = vec![
            (PathBuf::from("relative.sock"), "not absolute"),
            (PathBuf::from("/run/../weir/a.sock"), "'..'"),
            (long, "103"),
            (under_wab, "inside wab_dir"),
            (
                PathBuf::from("/run/weir//./weir.sock"),
                "same path as socket_path",
            ),
        ];
        for (p, needle) in cases {
            let err = Config::from_layers(
                PartialConfig {
                    admin_socket_path: Some(p.clone()),
                    ..PartialConfig::empty()
                },
                PartialConfig::empty(),
                PartialConfig {
                    wab_dir: Some(dir.clone()),
                    ..PartialConfig::empty()
                },
            )
            .expect_err(&format!("{} must be rejected", p.display()))
            .to_string();
            assert!(err.contains("admin_socket_path"), "{err}");
            assert!(err.contains(needle), "{}: {err}", p.display());
        }
        fs::remove_dir_all(dir).ok();
    }

    /// An admin path spelled through a symlinked `wab_dir` still lands in the
    /// WAB: the under-wab_dir rule resolves the path's parent before comparing
    /// it with the canonical `wab_dir`.
    #[cfg(unix)]
    #[test]
    fn an_admin_path_through_a_symlinked_wab_dir_is_rejected() {
        let base = tmp_dir("adm_sym");
        let real = base.join("real");
        fs::create_dir_all(real.join("wab")).unwrap();
        let link = base.join("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        for wab_dir in [link.join("wab"), real.join("wab")] {
            let err = Config::from_layers(
                PartialConfig {
                    admin_socket_path: Some(link.join("wab").join("admin.sock")),
                    ..PartialConfig::empty()
                },
                PartialConfig::empty(),
                PartialConfig {
                    wab_dir: Some(wab_dir.clone()),
                    ..PartialConfig::empty()
                },
            )
            .expect_err(&format!("wab_dir {}: must be rejected", wab_dir.display()))
            .to_string();
            assert!(err.contains("inside wab_dir"), "{err}");
        }
        // A sibling of the WAB through the same symlink is still accepted.
        Config::from_layers(
            PartialConfig {
                admin_socket_path: Some(link.join("wab.admin.sock")),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig {
                wab_dir: Some(link.join("wab")),
                ..PartialConfig::empty()
            },
        )
        .expect("a sibling of wab_dir is outside the WAB");
        fs::remove_dir_all(base).ok();
    }

    /// A derived default that breaks a static rule disables admin; it never
    /// fails startup (spec §6 step 7).
    #[test]
    fn a_derived_default_that_collides_is_unusable_not_fatal() {
        let dir = tmp_dir("adm_dc"); // short: the derived path must stay <= 103 bytes on macOS
        let canonical = std::fs::canonicalize(&dir).unwrap();
        let derived = weir_status::admin::default_socket_path(&canonical).unwrap();
        let c = Config::from_layers(
            PartialConfig {
                socket_path: Some(derived.clone()),
                ..PartialConfig::empty()
            },
            PartialConfig::empty(),
            PartialConfig {
                wab_dir: Some(dir.clone()),
                ..PartialConfig::empty()
            },
        )
        .expect("the producer socket_path itself is valid");
        assert_eq!(
            c.admin_socket(),
            AdminSocketSetting::DerivedUnusable {
                reason_code: "collides_with_socket_path",
                path: Some(derived),
            }
        );
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn admin_path_problem_table() {
        let wab = Path::new("/var/lib/weir/wab");
        let sock = Path::new("/run/weir/weir.sock");
        assert_eq!(
            admin_path_problem(Path::new("/var/lib/weir/wab.admin.sock"), wab, sock),
            None
        );
        assert_eq!(
            admin_path_problem(Path::new("/var/lib/weir/wab/x.sock"), wab, sock),
            Some(AdminPathProblem::UnderWabDir)
        );
        assert_eq!(
            admin_path_problem(Path::new("/var/lib/weir/wab2.sock"), wab, sock),
            None,
            "component-wise, not string prefix"
        );
        assert_eq!(
            admin_path_problem(Path::new("/run/weir/./weir.sock"), wab, sock),
            Some(AdminPathProblem::SameAsSocketPath)
        );
        assert_eq!(AdminPathProblem::TooLong.reason_code(), "path_too_long");
    }
}
