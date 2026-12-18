//! Reading samples out of a Prometheus text scrape (`WeirServer::scrape_metrics`).

use std::str::FromStr;

/// The value of exactly `series` (a metric name, with its full label set if it
/// has one, e.g. `weir_ready` or `weir_drain_state{state="draining"}`): the
/// first line that is `series` followed by a space. `foo` never matches
/// `foo_bar` or `foo{…}`.
pub fn series_sample<T: FromStr>(body: &str, series: &str) -> Option<T> {
    body.lines()
        .find(|l| {
            l.strip_prefix(series)
                .is_some_and(|rest| rest.starts_with(' '))
        })
        .and_then(|l| l.split_whitespace().next_back())
        .and_then(|v| v.parse().ok())
}

/// The value of the first line that starts with `prefix` and whose last field
/// parses as `T`; a line whose value does not parse (`20.0` read as `u64`) is
/// skipped. A bare prefix: `foo` also matches `foo_bar` and `foo{…}`, which
/// callers use to pick a series by a leading label (`name{tier="durable"`).
/// Prefer [`series_sample`] for a full series name.
pub fn prefixed_sample<T: FromStr>(body: &str, prefix: &str) -> Option<T> {
    body.lines()
        .filter(|l| l.starts_with(prefix))
        .find_map(|l| {
            l.split_whitespace()
                .next_back()
                .and_then(|v| v.parse().ok())
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    const BODY: &str = "# HELP foo_bar x\n\
                        foo_bar 7\n\
                        foo 3\n\
                        h_sum 20.0\n\
                        h_sum_extra 4\n\
                        tier{tier=\"durable\",shard=\"0\"} 5\n";

    #[test]
    fn series_sample_matches_the_whole_series_only() {
        assert_eq!(series_sample::<u64>(BODY, "foo"), Some(3));
        assert_eq!(series_sample::<f64>(BODY, "h_sum"), Some(20.0));
        assert_eq!(series_sample::<u64>(BODY, "tier{tier=\"durable\""), None);
        assert_eq!(series_sample::<u64>(BODY, "absent"), None);
    }

    #[test]
    fn prefixed_sample_takes_the_first_prefix_whose_value_parses() {
        assert_eq!(prefixed_sample::<u64>(BODY, "foo"), Some(7));
        assert_eq!(prefixed_sample::<u64>(BODY, "h_sum"), Some(4));
        assert_eq!(prefixed_sample::<f64>(BODY, "h_sum"), Some(20.0));
        assert_eq!(
            prefixed_sample::<u64>(BODY, "tier{tier=\"durable\""),
            Some(5)
        );
        assert_eq!(prefixed_sample::<u64>(BODY, "# HELP"), None);
    }
}
