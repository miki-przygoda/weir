use std::path::{Path, PathBuf};

use serde::Deserialize;

use super::{ConfigError, PartialConfig};

#[derive(Deserialize)]
struct RawConfig {
    #[serde(default)]
    server: Option<RawServer>,
}

#[derive(Deserialize, Default)]
struct RawServer {
    socket_path: Option<String>,
    wab_dir: Option<String>,
    shard_count: Option<usize>,
    worker_count: Option<usize>,
    batch_size: Option<usize>,
    batch_deadline_ms: Option<u64>,
    wab_segment_max_bytes: Option<u64>,
    wab_segment_max_age_secs: Option<u64>,
    wab_segment_max_lifetime_secs: Option<u64>,
    wab_max_bytes: Option<u64>,
    max_connections: Option<usize>,
    max_payload_bytes: Option<usize>,
    max_batch_records: Option<usize>,
    metrics_port: Option<u16>,
    metrics_bind: Option<String>,
    metrics_max_connections: Option<usize>,
    livez_checks: Option<Vec<String>>,
    peer_uid_check: Option<bool>,
    admin_socket_enabled: Option<bool>,
    admin_socket_path: Option<String>,
    shutdown_timeout_secs: Option<u64>,
    drain_shutdown_budget_secs: Option<u64>,
    connection_read_timeout_secs: Option<u64>,
    sink_type: Option<String>,
    sink_url: Option<String>,
    sink_timeout_secs: Option<u64>,
    sink_max_batch_size: Option<usize>,
    sink_send_idempotency_key: Option<bool>,
    sink_http_concurrency: Option<usize>,
    wab_compression: Option<String>,
    wab_compression_level: Option<i32>,
    wab_dir_lock: Option<String>,
    sink_http_batch: Option<String>,
    sink_max_retries: Option<u32>,
    sink_retry_base_delay_ms: Option<u64>,
    #[cfg(feature = "mysql-sink")]
    sink_mysql_table: Option<String>,
    #[cfg(feature = "mysql-sink")]
    sink_mysql_column: Option<String>,
    #[cfg(feature = "mysql-sink")]
    sink_mysql_id_column: Option<String>,
    #[cfg(feature = "mysql-sink")]
    sink_mysql_insert_mode: Option<String>,
    #[cfg(feature = "postgres-sink")]
    sink_postgres_table: Option<String>,
    #[cfg(feature = "postgres-sink")]
    sink_postgres_column: Option<String>,
    #[cfg(feature = "postgres-sink")]
    sink_postgres_id_column: Option<String>,
    #[cfg(feature = "postgres-sink")]
    sink_postgres_insert_mode: Option<String>,
    #[cfg(feature = "clickhouse-sink")]
    sink_clickhouse_database: Option<String>,
    #[cfg(feature = "clickhouse-sink")]
    sink_clickhouse_table: Option<String>,
    #[cfg(feature = "clickhouse-sink")]
    sink_clickhouse_column: Option<String>,
    sink_s3_bucket: Option<String>,
    sink_s3_region: Option<String>,
    sink_s3_endpoint: Option<String>,
    sink_s3_prefix: Option<String>,
    sink_s3_partition: Option<String>,
    sink_s3_framing: Option<String>,
    sink_s3_compression: Option<String>,
    sink_s3_access_key_id: Option<String>,
    sink_s3_secret_access_key: Option<String>,
    sink_s3_storage_class: Option<String>,
    sink_s3_sse: Option<String>,
    sink_s3_sse_kms_key_id: Option<String>,
    sink_s3_force_path_style: Option<bool>,
    dead_letter_max_bytes: Option<u64>,
    dead_letter_check_interval_secs: Option<u64>,
    health_poll_interval_secs: Option<u64>,
    log_level: Option<String>,
    #[serde(default)]
    tcp_bind: Option<String>,
    #[serde(default)]
    tls_cert_path: Option<PathBuf>,
    #[serde(default)]
    tls_key_path: Option<PathBuf>,
    #[serde(default)]
    tls_client_ca_path: Option<PathBuf>,
    #[serde(default)]
    tls_handshake_timeout_secs: Option<u64>,
}

/// `[server]` keys present in `RawServer` on every build, regardless of which
/// sink features are compiled in.
const BASE_SERVER_KEYS: &[&str] = &[
    "socket_path",
    "wab_dir",
    "shard_count",
    "worker_count",
    "batch_size",
    "batch_deadline_ms",
    "wab_segment_max_bytes",
    "wab_segment_max_age_secs",
    "wab_segment_max_lifetime_secs",
    "wab_max_bytes",
    "max_connections",
    "max_payload_bytes",
    "max_batch_records",
    "metrics_port",
    "metrics_bind",
    "metrics_max_connections",
    "livez_checks",
    "peer_uid_check",
    "admin_socket_enabled",
    "admin_socket_path",
    "shutdown_timeout_secs",
    "drain_shutdown_budget_secs",
    "connection_read_timeout_secs",
    "sink_type",
    "sink_url",
    "sink_timeout_secs",
    "sink_max_batch_size",
    "sink_send_idempotency_key",
    "sink_http_concurrency",
    "wab_compression",
    "wab_compression_level",
    "wab_dir_lock",
    "sink_http_batch",
    "sink_max_retries",
    "sink_retry_base_delay_ms",
    "dead_letter_max_bytes",
    "dead_letter_check_interval_secs",
    "health_poll_interval_secs",
    "log_level",
    "tcp_bind",
    "tls_cert_path",
    "tls_key_path",
    "tls_client_ca_path",
    "tls_handshake_timeout_secs",
];

/// `[server]` keys that exist in `RawServer` only when their sink feature is
/// compiled in, mapped to that feature. On a build WITHOUT the feature, serde
/// silently drops the key (RawServer has no field for it). Previously such a
/// key was also in the flat `KNOWN_SERVER_KEYS` list, so `collect_unknown_key_warnings`
/// stayed silent — the operator got no signal that their setting was ignored
/// (F55). We now warn that the key needs a feature.
const FEATURE_GATED_SERVER_KEYS: &[(&str, &str)] = &[
    ("sink_mysql_table", "mysql-sink"),
    ("sink_mysql_column", "mysql-sink"),
    ("sink_mysql_id_column", "mysql-sink"),
    ("sink_mysql_insert_mode", "mysql-sink"),
    ("sink_postgres_table", "postgres-sink"),
    ("sink_postgres_column", "postgres-sink"),
    ("sink_postgres_id_column", "postgres-sink"),
    ("sink_postgres_insert_mode", "postgres-sink"),
    ("sink_clickhouse_database", "clickhouse-sink"),
    ("sink_clickhouse_table", "clickhouse-sink"),
    ("sink_clickhouse_column", "clickhouse-sink"),
    ("sink_s3_bucket", "s3-sink"),
    ("sink_s3_region", "s3-sink"),
    ("sink_s3_endpoint", "s3-sink"),
    ("sink_s3_prefix", "s3-sink"),
    ("sink_s3_partition", "s3-sink"),
    ("sink_s3_framing", "s3-sink"),
    ("sink_s3_compression", "s3-sink"),
    ("sink_s3_access_key_id", "s3-sink"),
    ("sink_s3_secret_access_key", "s3-sink"),
    ("sink_s3_storage_class", "s3-sink"),
    ("sink_s3_sse", "s3-sink"),
    ("sink_s3_sse_kms_key_id", "s3-sink"),
    ("sink_s3_force_path_style", "s3-sink"),
];

/// Whether the named sink feature is compiled into this binary.
// The arms map each feature name to its own `cfg!`, which differ per build
// (e.g. on the default build clickhouse-sink is false). clippy only sees the
// match-like-matches shape on an all-features build where every `cfg!` happens
// to be `true`; collapsing to `matches!` there would silently change behaviour
// on every other feature set, so the lint is suppressed rather than applied.
#[allow(clippy::match_like_matches_macro)]
fn feature_compiled(feature: &str) -> bool {
    match feature {
        "mysql-sink" => cfg!(feature = "mysql-sink"),
        "postgres-sink" => cfg!(feature = "postgres-sink"),
        "clickhouse-sink" => cfg!(feature = "clickhouse-sink"),
        "s3-sink" => cfg!(feature = "s3-sink"),
        _ => false,
    }
}

/// A config-file error that names where the problem is but not what was
/// written there. `toml::de::Error`'s Display quotes the offending source line
/// on a syntax error and serde quotes the offending value on a type error
/// (`invalid type: string "..."`); either can be a credential, and `main`
/// prints the error to stderr. This keeps the position, the parser's message
/// and the key path, and drops the line and the value.
#[derive(Debug)]
struct RedactedTomlError(String);

impl RedactedTomlError {
    /// A syntax error from parsing `contents`: line and column plus the
    /// parser's message, never the line itself.
    fn syntax(e: &toml::de::Error, contents: &str) -> Self {
        let message = e.message().trim_end();
        let Some(start) = e.span().map(|s| s.start) else {
            return Self(format!("TOML syntax error: {message}"));
        };
        let before = contents.get(..start).unwrap_or(contents);
        let line = before.matches('\n').count() + 1;
        let column = before.rsplit('\n').next().map_or(0, |l| l.chars().count()) + 1;
        Self(format!(
            "TOML syntax error at line {line}, column {column}: {message}"
        ))
    }

    /// A value that does not fit its key: the key path and what was expected,
    /// never the value given.
    fn value(e: &toml::de::Error) -> Self {
        // serde's messages are "<what was given>, expected <what fits>"; the
        // first half can quote the value, so only the second half is kept.
        let expected = e
            .message()
            .rsplit_once(", expected ")
            .map(|(_, exp)| exp.trim_end());
        // With no source span, the Display is the message followed by an
        // `in `<key path>`` line. The message is a prefix and is dropped.
        let shown = e.to_string();
        let key = shown
            .strip_prefix(e.message())
            .and_then(|rest| rest.lines().find_map(|l| l.trim().strip_prefix("in ")))
            .map(str::to_owned);
        Self(match (key, expected) {
            (Some(k), Some(exp)) => format!("invalid value for {k}: expected {exp}"),
            (Some(k), None) => format!("invalid value for {k}"),
            (None, Some(exp)) => format!("invalid value: expected {exp}"),
            (None, None) => "invalid value".to_owned(),
        })
    }
}

impl std::fmt::Display for RedactedTomlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for RedactedTomlError {}

/// Reads the TOML config file, returning the parsed layer plus any advisory
/// warnings (unknown / feature-gated keys). Warnings are returned rather than
/// `warn!`'d because this runs before the tracing subscriber is initialised;
/// `Config::load` replays them afterward (F54).
///
/// A file that does not exist is `Ok(None)` here; `Config::load` decides what
/// that means (spec §3.4, D10): an explicit `--config` is a startup error, the
/// implicit default path is not (env-only deployments, such as the Docker
/// image, run without one).
pub(super) fn read(path: &Path) -> Result<Option<(PartialConfig, Vec<String>)>, ConfigError> {
    let contents = match std::fs::read_to_string(path) {
        Ok(c) => c,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(ConfigError::IoError { source: e }),
    };

    let value: toml::Value = toml::from_str(&contents).map_err(|e| ConfigError::ParseError {
        field: "config file",
        source: Box::new(RedactedTomlError::syntax(&e, &contents)),
    })?;

    let warnings = collect_unknown_key_warnings(&value);

    let raw: RawConfig =
        value
            .try_into()
            .map_err(|e: toml::de::Error| ConfigError::ParseError {
                field: "config file",
                source: Box::new(RedactedTomlError::value(&e)),
            })?;

    let s = raw.server.unwrap_or_default();
    Ok(Some((
        PartialConfig {
            socket_path: s.socket_path.map(PathBuf::from),
            wab_dir: s.wab_dir.map(PathBuf::from),
            shard_count: s.shard_count,
            worker_count: s.worker_count,
            batch_size: s.batch_size,
            batch_deadline_ms: s.batch_deadline_ms,
            wab_segment_max_bytes: s.wab_segment_max_bytes,
            wab_segment_max_age_secs: s.wab_segment_max_age_secs,
            wab_segment_max_lifetime_secs: s.wab_segment_max_lifetime_secs,
            wab_max_bytes: s.wab_max_bytes,
            max_connections: s.max_connections,
            max_payload_bytes: s.max_payload_bytes,
            max_batch_records: s.max_batch_records,
            metrics_port: s.metrics_port,
            metrics_bind: s.metrics_bind,
            metrics_max_connections: s.metrics_max_connections,
            livez_checks: s.livez_checks.map(|v| v.join(",")),
            peer_uid_check: s.peer_uid_check,
            admin_socket_enabled: s.admin_socket_enabled,
            admin_socket_path: s.admin_socket_path.map(PathBuf::from),
            shutdown_timeout_secs: s.shutdown_timeout_secs,
            drain_shutdown_budget_secs: s.drain_shutdown_budget_secs,
            connection_read_timeout_secs: s.connection_read_timeout_secs,
            sink_type: s.sink_type,
            sink_url: s.sink_url,
            sink_timeout_secs: s.sink_timeout_secs,
            sink_max_batch_size: s.sink_max_batch_size,
            sink_send_idempotency_key: s.sink_send_idempotency_key,
            sink_http_concurrency: s.sink_http_concurrency,
            wab_compression: s.wab_compression,
            wab_compression_level: s.wab_compression_level,
            wab_dir_lock: s.wab_dir_lock,
            sink_http_batch: s.sink_http_batch,
            sink_max_retries: s.sink_max_retries,
            sink_retry_base_delay_ms: s.sink_retry_base_delay_ms,
            #[cfg(feature = "mysql-sink")]
            sink_mysql_table: s.sink_mysql_table,
            #[cfg(feature = "mysql-sink")]
            sink_mysql_column: s.sink_mysql_column,
            #[cfg(feature = "mysql-sink")]
            sink_mysql_id_column: s.sink_mysql_id_column,
            #[cfg(feature = "mysql-sink")]
            sink_mysql_insert_mode: s.sink_mysql_insert_mode,
            #[cfg(feature = "postgres-sink")]
            sink_postgres_table: s.sink_postgres_table,
            #[cfg(feature = "postgres-sink")]
            sink_postgres_column: s.sink_postgres_column,
            #[cfg(feature = "postgres-sink")]
            sink_postgres_id_column: s.sink_postgres_id_column,
            #[cfg(feature = "postgres-sink")]
            sink_postgres_insert_mode: s.sink_postgres_insert_mode,
            #[cfg(feature = "clickhouse-sink")]
            sink_clickhouse_database: s.sink_clickhouse_database,
            #[cfg(feature = "clickhouse-sink")]
            sink_clickhouse_table: s.sink_clickhouse_table,
            #[cfg(feature = "clickhouse-sink")]
            sink_clickhouse_column: s.sink_clickhouse_column,
            sink_s3_bucket: s.sink_s3_bucket,
            sink_s3_region: s.sink_s3_region,
            sink_s3_endpoint: s.sink_s3_endpoint,
            sink_s3_prefix: s.sink_s3_prefix,
            sink_s3_partition: s.sink_s3_partition,
            sink_s3_framing: s.sink_s3_framing,
            sink_s3_compression: s.sink_s3_compression,
            sink_s3_access_key_id: s.sink_s3_access_key_id,
            sink_s3_secret_access_key: s.sink_s3_secret_access_key,
            sink_s3_storage_class: s.sink_s3_storage_class,
            sink_s3_sse: s.sink_s3_sse,
            sink_s3_sse_kms_key_id: s.sink_s3_sse_kms_key_id,
            sink_s3_force_path_style: s.sink_s3_force_path_style,
            dead_letter_max_bytes: s.dead_letter_max_bytes,
            dead_letter_check_interval_secs: s.dead_letter_check_interval_secs,
            health_poll_interval_secs: s.health_poll_interval_secs,
            log_level: s.log_level,
            tcp_bind: s.tcp_bind,
            tls_cert_path: s.tls_cert_path,
            tls_key_path: s.tls_key_path,
            tls_client_ca_path: s.tls_client_ca_path,
            tls_handshake_timeout_secs: s.tls_handshake_timeout_secs,
        },
        warnings,
    )))
}

/// Collects advisory warnings for unknown top-level keys, unknown `[server]`
/// keys, and `[server]` keys that need a Cargo feature this binary lacks.
/// Returns the messages instead of emitting them — see [`read`] (F54).
fn collect_unknown_key_warnings(value: &toml::Value) -> Vec<String> {
    let mut warnings = Vec::new();
    let Some(top) = value.as_table() else {
        return warnings;
    };
    for key in top.keys() {
        if key != "server" {
            warnings.push(format!("unknown top-level config key '{key}'; ignoring"));
        }
    }
    if let Some(server_val) = top.get("server")
        && let Some(server_table) = server_val.as_table()
    {
        for key in server_table.keys() {
            let k = key.as_str();
            if BASE_SERVER_KEYS.contains(&k) {
                continue;
            }
            if let Some(entry) = FEATURE_GATED_SERVER_KEYS
                .iter()
                .find(|(name, _)| *name == k)
            {
                let feature = entry.1;
                // Feature compiled in ⇒ RawServer has the field and serde applied
                // it; nothing to warn about. Feature absent ⇒ the value was
                // silently dropped, so tell the operator which feature it needs.
                if !feature_compiled(feature) {
                    warnings.push(format!(
                        "[server] config key '{k}' requires the '{feature}' Cargo feature, \
                         which this binary was built without; ignoring"
                    ));
                }
                continue;
            }
            warnings.push(format!("unknown [server] config key '{k}'; ignoring"));
        }
    }
    warnings
}

#[cfg(test)]
mod tests {
    use super::*;

    /// F55 drift guard: the base and feature-gated key sets must stay disjoint
    /// (a key in both would make the gated branch unreachable), and every gated
    /// key must name a feature `feature_compiled` actually knows about (a typo'd
    /// feature name would silently warn on every build).
    #[test]
    fn base_and_feature_gated_key_sets_are_disjoint_and_well_formed() {
        for (key, feature) in FEATURE_GATED_SERVER_KEYS {
            assert!(
                !BASE_SERVER_KEYS.contains(key),
                "{key} is in both BASE and FEATURE_GATED"
            );
            assert!(
                matches!(
                    *feature,
                    "mysql-sink" | "postgres-sink" | "clickhouse-sink" | "s3-sink"
                ),
                "{key} names an unknown feature {feature}"
            );
        }
    }

    /// A `[server]` table containing a feature-gated key and a wholly-unknown key
    /// is tolerated (warn-only) — `read` must not error on either. This is the
    /// long-standing behaviour; F55 only changed which keys get a warning, not
    /// whether parsing fails.
    #[test]
    fn livez_checks_is_a_known_array_key() {
        let dir = crate::testutil::scratch_dir("filecfg_livez");
        crate::testutil::mkdir_p(&dir);
        let path = dir.join("weir.toml");
        std::fs::write(
            &path,
            "[server]\nlivez_checks = [\"no_live_shard\", \"listener_down\"]\n",
        )
        .unwrap();
        let (partial, warnings) = read(&path).unwrap().expect("the file exists");
        assert_eq!(
            partial.livez_checks.as_deref(),
            Some("no_live_shard,listener_down")
        );
        assert!(
            warnings.iter().all(|w| !w.contains("livez_checks")),
            "{warnings:?}"
        );
        std::fs::remove_file(&path).ok();
    }

    #[test]
    fn wab_dir_lock_is_a_known_key() {
        let dir = crate::testutil::scratch_dir("filecfg_lock");
        crate::testutil::mkdir_p(&dir);
        let path = dir.join("weir.toml");
        std::fs::write(&path, "[server]\nwab_dir_lock = \"best-effort\"\n").unwrap();
        let (partial, warnings) = read(&path).unwrap().expect("the file exists");
        assert_eq!(partial.wab_dir_lock.as_deref(), Some("best-effort"));
        assert!(
            warnings.iter().all(|w| !w.contains("wab_dir_lock")),
            "wab_dir_lock must not be reported as unknown: {warnings:?}"
        );
        std::fs::remove_file(&path).ok();
    }

    #[test]
    fn read_tolerates_feature_gated_and_unknown_keys() {
        let dir = crate::testutil::scratch_dir("filecfg");
        crate::testutil::mkdir_p(&dir);
        let path = dir.join("weir.toml");
        std::fs::write(
            &path,
            "[server]\n\
             shard_count = 2\n\
             sink_clickhouse_table = \"events\"\n\
             totally_made_up_key = 99\n",
        )
        .unwrap();

        let (partial, warnings) = read(&path)
            .expect("warn-only keys must not fail the parse")
            .expect("the file exists");
        // The recognised base key still applies.
        assert_eq!(partial.shard_count, Some(2));
        // The unknown key is reported as a collected warning (F54) — not silently
        // dropped — so Config::load can replay it after the subscriber inits.
        assert!(
            warnings.iter().any(|w| w.contains("totally_made_up_key")),
            "unknown key must surface as a collected warning: {warnings:?}"
        );
        // On a build without clickhouse-sink the gated key is also a warning
        // naming the feature.
        #[cfg(not(feature = "clickhouse-sink"))]
        assert!(
            warnings
                .iter()
                .any(|w| w.contains("sink_clickhouse_table") && w.contains("clickhouse-sink")),
            "feature-gated key must surface a feature-naming warning: {warnings:?}"
        );
        std::fs::remove_file(&path).ok();
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn drain_shutdown_budget_is_a_known_key() {
        let dir = crate::testutil::scratch_dir("filecfg_budget");
        crate::testutil::mkdir_p(&dir);
        let path = dir.join("weir.toml");
        std::fs::write(&path, "[server]\ndrain_shutdown_budget_secs = 7\n").unwrap();
        let (partial, warnings) = read(&path).unwrap().expect("the file exists");
        assert_eq!(partial.drain_shutdown_budget_secs, Some(7));
        assert!(
            warnings
                .iter()
                .all(|w| !w.contains("drain_shutdown_budget_secs")),
            "drain_shutdown_budget_secs must not be reported as unknown: {warnings:?}"
        );
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn admin_socket_keys_are_known() {
        let dir = crate::testutil::scratch_dir("filecfg_admin");
        crate::testutil::mkdir_p(&dir);
        let path = dir.join("weir.toml");
        std::fs::write(
            &path,
            "[server]\nadmin_socket_enabled = false\nadmin_socket_path = \"/run/weir-admin/a.sock\"\n",
        )
        .unwrap();
        let (partial, warnings) = read(&path).unwrap().expect("the file exists");
        assert_eq!(partial.admin_socket_enabled, Some(false));
        assert_eq!(
            partial.admin_socket_path,
            Some(PathBuf::from("/run/weir-admin/a.sock"))
        );
        assert!(
            warnings.iter().all(|w| !w.contains("admin_socket")),
            "admin keys must not be reported as unknown: {warnings:?}"
        );
        std::fs::remove_dir_all(dir).ok();
    }

    /// Reads `contents` as a config file and returns the error `main` would
    /// print, in the `{:?}` form `main`'s `?` uses.
    fn read_err(tag: &str, contents: &str) -> String {
        let dir = crate::testutil::scratch_dir(tag);
        crate::testutil::mkdir_p(&dir);
        let path = dir.join("weir.toml");
        std::fs::write(&path, contents).unwrap();
        let err = match read(&path) {
            Ok(_) => panic!("{tag}: the config must not parse"),
            Err(e) => e,
        };
        std::fs::remove_dir_all(&dir).ok();
        format!("{err:?}")
    }

    /// A TOML syntax error must not echo the offending line: toml's Display
    /// prints it verbatim, and a credential on that line went to stderr. The
    /// position must still be there for the operator to find it.
    #[test]
    fn syntax_error_does_not_echo_the_offending_line() {
        let err = read_err(
            "filecfg_syntax_secret",
            "[server]\nsink_s3_secret_access_key = \"wJalrXUtnFEMI/K7MDENG\" x\n",
        );
        assert!(!err.contains("wJalrXUtnFEMI"), "secret printed: {err}");
        assert!(err.contains("line 2"), "position lost: {err}");

        let err = read_err(
            "filecfg_syntax_url",
            "[server]\nsink_url = \"https://u:hunter2@h/x\n",
        );
        assert!(!err.contains("hunter2"), "secret printed: {err}");
        assert!(err.contains("line 2"), "position lost: {err}");
    }

    /// A value of the wrong type must not echo the value either: serde's
    /// "invalid type: string \"...\"" quotes it. The key must still be named.
    #[test]
    fn type_error_does_not_echo_the_value() {
        let err = read_err(
            "filecfg_type_secret",
            "[server]\nshard_count = \"wJalrXUtnFEMI/K7MDENG\"\n",
        );
        assert!(!err.contains("wJalrXUtnFEMI"), "value printed: {err}");
        assert!(err.contains("shard_count"), "key lost: {err}");

        let err = read_err(
            "filecfg_type_int",
            "[server]\nsink_s3_secret_access_key = 918273645\n",
        );
        assert!(!err.contains("918273645"), "value printed: {err}");
        assert!(err.contains("sink_s3_secret_access_key"), "key lost: {err}");
    }
}
