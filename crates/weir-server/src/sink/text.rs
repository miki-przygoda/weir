//! Making untrusted text safe to log, and cutting it to size.
//!
//! One copy of each, for every place in the daemon that prints text it does not
//! control: sink response bodies and redirect targets, the drain's admin-view
//! messages, the WAB lock's holder record. They used to be four hand-rolled
//! copies, and they had already drifted: the lock record stripped Unicode bidi
//! and zero-width formatting, the sinks did not. A sanitiser fix now lands
//! everywhere at once (audit #14).
//!
//! `weir-sink-s3` (`redact.rs`) keeps its own copy because it cannot depend on
//! this crate; its tests pin the same character set. `weir-status` keeps its
//! own char-boundary `truncate` (`rules.rs`) for the same reason: it has no
//! workspace dependencies.

/// Characters that must not reach a log line, a dead-letter reason or a
/// terminal verbatim: every control character (newlines forge log records, ESC
/// starts terminal escape sequences, C1 controls), and the Unicode bidi and
/// zero-width formatting characters that make a line display differently from
/// what it contains.
pub(crate) fn is_log_unsafe(c: char) -> bool {
    c.is_control()
        || matches!(c,
            '\u{200B}'..='\u{200F}' | '\u{202A}'..='\u{202E}'
            | '\u{2066}'..='\u{2069}' | '\u{FEFF}')
}

/// Replaces every [`is_log_unsafe`] character with `.`, keeping the length of
/// the text recognisable (S29).
pub(crate) fn sanitize_log_excerpt(s: &str) -> String {
    s.chars()
        .map(|c| if is_log_unsafe(c) { '.' } else { c })
        .collect()
}

/// The longest prefix of `s` that is at most `max` bytes and ends on a `char`
/// boundary.
pub(crate) fn truncate_on_char_boundary(s: &str, max: usize) -> &str {
    if s.len() <= max {
        return s;
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_log_excerpt_strips_control_chars() {
        assert_eq!(
            sanitize_log_excerpt("ok\n2026 INFO forged log line\r\x1b[31m"),
            "ok.2026 INFO forged log line..[31m"
        );
        // Normal text and non-control Unicode pass through untouched.
        assert_eq!(sanitize_log_excerpt("plain café"), "plain café");
    }

    /// A right-to-left override makes `evil\u{202E}gnp.exe` display as
    /// `evilexe.png`; a zero-width space hides inside a word. Both are what the
    /// lock record already stripped and the sinks did not.
    #[test]
    fn sanitize_log_excerpt_replaces_bidi_and_zero_width_formatting() {
        assert_eq!(sanitize_log_excerpt("evil\u{202E}gnp.exe"), "evil.gnp.exe");
        assert_eq!(
            sanitize_log_excerpt("a\u{200B}b\u{2066}c\u{FEFF}d"),
            "a.b.c.d"
        );
        for c in ['\u{200E}', '\u{200F}', '\u{202A}', '\u{2069}'] {
            assert!(is_log_unsafe(c), "{c:?}");
        }
        for c in ['a', 'é', '\u{2010}', '\u{2070}', '\u{202F}'] {
            assert!(!is_log_unsafe(c), "{c:?}");
        }
    }

    #[test]
    fn truncate_on_char_boundary_never_splits_a_char() {
        assert_eq!(truncate_on_char_boundary("short", 10), "short");
        assert_eq!(truncate_on_char_boundary("exact", 5), "exact");
        // 'é' is two bytes: a cut at byte 2 would land inside it.
        assert_eq!(truncate_on_char_boundary("aé", 2), "a");
        assert_eq!(truncate_on_char_boundary("aé", 3), "aé");
        assert_eq!(truncate_on_char_boundary("€", 2), "");
        assert_eq!(truncate_on_char_boundary("", 0), "");
    }
}
