//! What the HTTP and ClickHouse sinks share about reading a response: which
//! statuses are worth a retry, and how a redirect target is cut down before it
//! is logged.
//!
//! Both used to carry their own copy, and the copies already disagreed (a
//! 256-character redirect excerpt in one, 500 in the other). The danger was a
//! future redaction fix landing in one sink only; with one copy it lands in
//! both (audit #9).

use reqwest::StatusCode;
use reqwest::header::HeaderValue;

/// The most characters of a redirect target a sink puts in a log line or a
/// dead-letter reason. The target is already cut to its origin, so this only
/// bounds a hostile, oversized host name.
pub(crate) const REDIRECT_EXCERPT_MAX_CHARS: usize = 256;

/// Whether a sink should retry an HTTP status (`true`) or dead-letter it.
///
/// 408 Request Timeout is the server's own hint to retry; 429 Too Many Requests
/// is back-pressure (ClickHouse returns it under `max_concurrent_queries`, and a
/// fronting proxy or load balancer commonly returns 429 or 503); every 5xx is a
/// server-side failure. Any other status, redirects included, is permanent.
pub(crate) fn status_is_transient(status: StatusCode) -> bool {
    status == StatusCode::REQUEST_TIMEOUT
        || status == StatusCode::TOO_MANY_REQUESTS
        || status.is_server_error()
}

/// The redirect target a sink may print: only `scheme://host[:port]` of the
/// `Location`, resolved against the request URL when it is relative, then
/// sanitised and bounded to [`REDIRECT_EXCERPT_MAX_CHARS`].
///
/// Only the origin, because an http-to-https upgrade echoes the configured path
/// and query, which can carry a webhook secret (security-r4-01), and a
/// ClickHouse target can carry auth in its query or userinfo
/// (second:security-01); a denylist of query keys would miss one it does not
/// name. Sanitised because the header is downstream-controlled and reaches the
/// log line and the dead-letter reason (S29); reqwest already rejects CR/LF in
/// header values, so that part is defence in depth.
pub(crate) fn redirect_location_excerpt(
    request_url: &reqwest::Url,
    location: Option<&HeaderValue>,
) -> String {
    let location = match location.and_then(|v| v.to_str().ok()) {
        Some(raw) => request_url.join(raw).map_or_else(
            |_| "<unparseable>".to_string(),
            |u| crate::status::config_view::url_origin(u.as_str()),
        ),
        None => "<no Location header>".to_string(),
    };
    let bounded: String = location.chars().take(REDIRECT_EXCERPT_MAX_CHARS).collect();
    crate::sink::text::sanitize_log_excerpt(&bounded)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn url(s: &str) -> reqwest::Url {
        reqwest::Url::parse(s).unwrap()
    }

    #[test]
    fn transient_statuses_are_408_429_and_5xx() {
        for s in [
            StatusCode::REQUEST_TIMEOUT,
            StatusCode::TOO_MANY_REQUESTS,
            StatusCode::INTERNAL_SERVER_ERROR,
            StatusCode::BAD_GATEWAY,
            StatusCode::SERVICE_UNAVAILABLE,
            StatusCode::GATEWAY_TIMEOUT,
        ] {
            assert!(status_is_transient(s), "{s}");
        }
        for s in [
            StatusCode::MOVED_PERMANENTLY,
            StatusCode::TEMPORARY_REDIRECT,
            StatusCode::BAD_REQUEST,
            StatusCode::UNAUTHORIZED,
            StatusCode::FORBIDDEN,
            StatusCode::NOT_FOUND,
            StatusCode::CONFLICT,
            StatusCode::PAYLOAD_TOO_LARGE,
        ] {
            assert!(!status_is_transient(s), "{s}");
        }
    }

    #[test]
    fn a_redirect_target_is_cut_to_its_origin() {
        let req = url("http://ingest.example/hook?token=s3cret");
        let loc = HeaderValue::from_static("https://ingest.example:8443/hook?token=s3cret");
        assert_eq!(
            redirect_location_excerpt(&req, Some(&loc)),
            "https://ingest.example:8443"
        );
    }

    #[test]
    fn a_relative_redirect_is_resolved_against_the_request_url() {
        let req = url("http://user:pw@ch.example:8123/?password=s3cret");
        let loc = HeaderValue::from_static("/elsewhere?password=s3cret");
        let out = redirect_location_excerpt(&req, Some(&loc));
        assert_eq!(out, "http://ch.example:8123");
        assert!(!out.contains("s3cret") && !out.contains("pw"), "{out}");
    }

    #[test]
    fn a_missing_or_unparseable_location_says_so() {
        let req = url("http://ingest.example/");
        assert_eq!(
            redirect_location_excerpt(&req, None),
            "<no Location header>"
        );
        let bad = HeaderValue::from_static("http://[::1");
        assert_eq!(redirect_location_excerpt(&req, Some(&bad)), "<unparseable>");
    }

    /// Both sinks bound the excerpt the same way now; ClickHouse used 500.
    #[test]
    fn an_oversized_redirect_host_is_bounded() {
        let req = url("http://ingest.example/");
        let host = "a".repeat(600);
        let loc = HeaderValue::from_str(&format!("https://{host}.example/")).unwrap();
        let out = redirect_location_excerpt(&req, Some(&loc));
        assert_eq!(out.chars().count(), REDIRECT_EXCERPT_MAX_CHARS, "{out}");
        assert!(out.starts_with("https://aaa"));
    }
}
