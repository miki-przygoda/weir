use std::path::PathBuf;

use super::{ConfigError, PartialConfig};

pub(super) fn read() -> Result<PartialConfig, ConfigError> {
    Ok(PartialConfig {
        socket_path: env_path("WEIR_SOCKET_PATH")?,
        wab_dir: env_path("WEIR_WAB_DIR")?,
        shard_count: env_parse("WEIR_SHARD_COUNT")?,
        worker_count: env_parse("WEIR_WORKER_COUNT")?,
        batch_size: env_parse("WEIR_BATCH_SIZE")?,
        batch_deadline_ms: env_parse("WEIR_BATCH_DEADLINE_MS")?,
        wab_segment_max_bytes: env_parse("WEIR_WAB_SEGMENT_MAX_BYTES")?,
        wab_segment_max_age_secs: env_parse("WEIR_WAB_SEGMENT_MAX_AGE_SECS")?,
        wab_segment_max_lifetime_secs: env_parse("WEIR_WAB_SEGMENT_MAX_LIFETIME_SECS")?,
        wab_max_bytes: env_parse("WEIR_WAB_MAX_BYTES")?,
        max_connections: env_parse("WEIR_MAX_CONNECTIONS")?,
        max_payload_bytes: env_parse("WEIR_MAX_PAYLOAD_BYTES")?,
        max_batch_records: env_parse("WEIR_MAX_BATCH_RECORDS")?,
        metrics_port: env_parse("WEIR_METRICS_PORT")?,
        metrics_bind: env_string("WEIR_METRICS_BIND")?,
        metrics_max_connections: env_parse("WEIR_METRICS_MAX_CONNECTIONS")?,
        livez_checks: env_string("WEIR_LIVEZ_CHECKS")?,
        peer_uid_check: env_bool("WEIR_PEER_UID_CHECK")?,
        admin_socket_enabled: env_bool("WEIR_ADMIN_SOCKET_ENABLED")?,
        // Spelled out because tests/docs_drift.rs reads this file for it; the
        // test below pins it to weir-ctl's constant (spec §11, audit #26).
        admin_socket_path: env_path("WEIR_ADMIN_SOCKET_PATH")?,
        shutdown_timeout_secs: env_parse("WEIR_SHUTDOWN_TIMEOUT_SECS")?,
        drain_shutdown_budget_secs: env_parse("WEIR_DRAIN_SHUTDOWN_BUDGET_SECS")?,
        connection_read_timeout_secs: env_parse("WEIR_CONNECTION_READ_TIMEOUT_SECS")?,
        sink_type: env_string("WEIR_SINK_TYPE")?,
        sink_url: env_string("WEIR_SINK_URL")?,
        sink_timeout_secs: env_parse("WEIR_SINK_TIMEOUT_SECS")?,
        sink_max_batch_size: env_parse("WEIR_SINK_MAX_BATCH_SIZE")?,
        sink_send_idempotency_key: env_bool("WEIR_SINK_SEND_IDEMPOTENCY_KEY")?,
        sink_http_concurrency: env_parse("WEIR_SINK_HTTP_CONCURRENCY")?,
        wab_compression: env_string("WEIR_WAB_COMPRESSION")?,
        wab_compression_level: env_parse("WEIR_WAB_COMPRESSION_LEVEL")?,
        wab_dir_lock: env_string("WEIR_WAB_DIR_LOCK")?,
        sink_http_batch: env_string("WEIR_SINK_HTTP_BATCH")?,
        sink_max_retries: env_parse("WEIR_SINK_MAX_RETRIES")?,
        sink_retry_base_delay_ms: env_parse("WEIR_SINK_RETRY_BASE_DELAY_MS")?,
        #[cfg(feature = "mysql-sink")]
        sink_mysql_table: env_string("WEIR_SINK_MYSQL_TABLE")?,
        #[cfg(feature = "mysql-sink")]
        sink_mysql_column: env_string("WEIR_SINK_MYSQL_COLUMN")?,
        #[cfg(feature = "mysql-sink")]
        sink_mysql_id_column: env_string("WEIR_SINK_MYSQL_ID_COLUMN")?,
        #[cfg(feature = "mysql-sink")]
        sink_mysql_insert_mode: env_string("WEIR_SINK_MYSQL_INSERT_MODE")?,
        #[cfg(feature = "postgres-sink")]
        sink_postgres_table: env_string("WEIR_SINK_POSTGRES_TABLE")?,
        #[cfg(feature = "postgres-sink")]
        sink_postgres_column: env_string("WEIR_SINK_POSTGRES_COLUMN")?,
        #[cfg(feature = "postgres-sink")]
        sink_postgres_id_column: env_string("WEIR_SINK_POSTGRES_ID_COLUMN")?,
        #[cfg(feature = "postgres-sink")]
        sink_postgres_insert_mode: env_string("WEIR_SINK_POSTGRES_INSERT_MODE")?,
        #[cfg(feature = "clickhouse-sink")]
        sink_clickhouse_database: env_string("WEIR_SINK_CLICKHOUSE_DATABASE")?,
        #[cfg(feature = "clickhouse-sink")]
        sink_clickhouse_table: env_string("WEIR_SINK_CLICKHOUSE_TABLE")?,
        #[cfg(feature = "clickhouse-sink")]
        sink_clickhouse_column: env_string("WEIR_SINK_CLICKHOUSE_COLUMN")?,
        sink_s3_bucket: env_string("WEIR_SINK_S3_BUCKET")?,
        sink_s3_region: env_string("WEIR_SINK_S3_REGION")?,
        sink_s3_endpoint: env_string("WEIR_SINK_S3_ENDPOINT")?,
        sink_s3_prefix: env_string("WEIR_SINK_S3_PREFIX")?,
        sink_s3_partition: env_string("WEIR_SINK_S3_PARTITION")?,
        sink_s3_framing: env_string("WEIR_SINK_S3_FRAMING")?,
        sink_s3_compression: env_string("WEIR_SINK_S3_COMPRESSION")?,
        sink_s3_access_key_id: env_string("WEIR_SINK_S3_ACCESS_KEY_ID")?,
        sink_s3_secret_access_key: env_string("WEIR_SINK_S3_SECRET_ACCESS_KEY")?,
        sink_s3_storage_class: env_string("WEIR_SINK_S3_STORAGE_CLASS")?,
        sink_s3_sse: env_string("WEIR_SINK_S3_SSE")?,
        sink_s3_sse_kms_key_id: env_string("WEIR_SINK_S3_SSE_KMS_KEY_ID")?,
        sink_s3_force_path_style: env_bool("WEIR_SINK_S3_FORCE_PATH_STYLE")?,
        dead_letter_max_bytes: env_parse("WEIR_DEAD_LETTER_MAX_BYTES")?,
        dead_letter_check_interval_secs: env_parse("WEIR_DEAD_LETTER_CHECK_INTERVAL_SECS")?,
        health_poll_interval_secs: env_parse("WEIR_HEALTH_POLL_INTERVAL_SECS")?,
        log_level: env_string("WEIR_LOG_LEVEL")?,
        tcp_bind: env_string("WEIR_TCP_BIND")?,
        tls_cert_path: env_path("WEIR_TLS_CERT")?,
        tls_key_path: env_path("WEIR_TLS_KEY")?,
        tls_client_ca_path: env_path("WEIR_TLS_CLIENT_CA")?,
        tls_handshake_timeout_secs: env_parse("WEIR_TLS_HANDSHAKE_TIMEOUT_SECS")?,
    })
}

fn env_string(key: &'static str) -> Result<Option<String>, ConfigError> {
    match std::env::var(key) {
        Ok(v) => Ok(Some(v)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        // Not `ParseError` around the `VarError`: `NotUnicode`'s Display
        // prints the raw value, and the var may hold a secret.
        Err(std::env::VarError::NotUnicode(_)) => Err(ConfigError::InvalidValue {
            field: key,
            reason: "the value is not valid UTF-8 (not shown: it may be a secret)".into(),
        }),
    }
}

fn env_path(key: &'static str) -> Result<Option<PathBuf>, ConfigError> {
    Ok(env_string(key)?.map(PathBuf::from))
}

/// Parses a boolean env var leniently (`true/false`, `1/0`, `yes/no`, `on/off`).
/// See [`super::parse_bool`] — `env_parse::<bool>` would reject everything but
/// exact `true`/`false` (F57).
fn env_bool(key: &'static str) -> Result<Option<bool>, ConfigError> {
    match env_string(key)? {
        None => Ok(None),
        Some(v) => super::parse_bool(key, &v).map(Some),
    }
}

fn env_parse<T>(key: &'static str) -> Result<Option<T>, ConfigError>
where
    T: std::str::FromStr,
    T::Err: std::error::Error + Send + Sync + 'static,
{
    match env_string(key)? {
        None => Ok(None),
        Some(v) => v
            .parse::<T>()
            .map(Some)
            .map_err(|e| ConfigError::ParseError {
                field: key,
                source: Box::new(e),
            }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Audit #26: the daemon and weir-ctl read the admin socket path from one
    /// env var (spec §11). weir-ctl takes `weir_status::admin::ENV_SOCKET_PATH`;
    /// the daemon's spelling above must be that constant, so a rename on
    /// either side fails here instead of leaving them reading different vars.
    #[test]
    fn the_admin_socket_env_var_is_weir_ctls() {
        let src = include_str!("env.rs");
        let read = format!("env_path(\"{}\")", weir_status::admin::ENV_SOCKET_PATH);
        assert!(
            src.contains(&format!("admin_socket_path: {read}?")),
            "config/env.rs must read the admin socket path as {read}"
        );
    }

    /// Coverage gap (T15 / F57): env bools go through the lenient parse_bool
    /// (1/0, yes/no, on/off, case-insensitive), not bool::from_str; an
    /// unrecognised spelling errors; an unset var is None.
    #[test]
    fn env_bool_accepts_lenient_spellings() {
        // Unique key so this doesn't clobber real config env vars.
        let k = "WEIR_TEST_LENIENT_BOOL_COVERAGE";
        // SAFETY: serial test, key is unique and removed at the end.
        unsafe { std::env::set_var(k, "1") }
        assert_eq!(env_bool(k).unwrap(), Some(true));
        unsafe { std::env::set_var(k, "off") }
        assert_eq!(env_bool(k).unwrap(), Some(false));
        unsafe { std::env::set_var(k, "TRUE") }
        assert_eq!(
            env_bool(k).unwrap(),
            Some(true),
            "env bools must use lenient parse_bool, not bool::from_str"
        );
        unsafe { std::env::set_var(k, "garbage") }
        assert!(
            env_bool(k).is_err(),
            "an unrecognised bool spelling must surface a ConfigError"
        );
        unsafe { std::env::remove_var(k) }
        assert_eq!(env_bool(k).unwrap(), None, "an unset var is None");
    }

    /// Coverage gap (T15): a non-numeric integer env var surfaces a
    /// ConfigError::ParseError naming the field, not a panic or silent default.
    #[test]
    fn env_parse_wraps_parse_errors_with_field_name() {
        let k = "WEIR_TEST_PARSE_INT_COVERAGE";
        unsafe { std::env::set_var(k, "not-a-number") }
        let err = env_parse::<usize>(k).unwrap_err();
        match err {
            ConfigError::ParseError { field, .. } => assert_eq!(field, k),
            other => panic!("expected ParseError, got {other:?}"),
        }
        unsafe { std::env::remove_var(k) }
    }

    /// A non-UTF-8 env var must not echo its value: std's
    /// `VarError::NotUnicode` Display prints the raw bytes, and the var may
    /// be a secret (`WEIR_SINK_URL` credentials, the S3 secret key).
    #[cfg(unix)]
    #[test]
    fn env_string_non_utf8_error_does_not_print_the_value() {
        use std::os::unix::ffi::OsStrExt;
        let k = "WEIR_TEST_NON_UTF8_SECRET_COVERAGE";
        let v = std::ffi::OsStr::from_bytes(b"http://u:FAKE-SECRET\xff@h/");
        // SAFETY: serial test, key is unique and removed at the end.
        unsafe { std::env::set_var(k, v) }
        let err = env_string(k).unwrap_err();
        unsafe { std::env::remove_var(k) }
        let shown = format!("{err} / {err:?}");
        assert!(shown.contains(k), "the error must name the field: {shown}");
        assert!(
            !shown.contains("FAKE-SECRET"),
            "the error must not print the value: {shown}"
        );
    }
}
