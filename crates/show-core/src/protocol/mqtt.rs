//! MQTT sensor payloads: a plain number as UTF-8 text (`"0.42"`, `"1"`,
//! `" 7.5e-1\n"`). JSON numbers are the same text, so JSON publishers work
//! unchanged.

/// Parse a payload into a finite reading. `None` means malformed.
pub fn parse_payload(payload: &[u8]) -> Option<f32> {
    let v: f32 = std::str::from_utf8(payload).ok()?.trim().parse().ok()?;
    v.is_finite().then_some(v)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_numbers_and_rejects_junk() {
        assert_eq!(parse_payload(b"0.42"), Some(0.42));
        assert_eq!(parse_payload(b" 1\n"), Some(1.0));
        assert_eq!(parse_payload(b"7.5e-1"), Some(0.75));
        for bad in [&b""[..], b"abc", b"NaN", b"inf", b"{\"v\":1}", b"\xff"] {
            assert_eq!(parse_payload(bad), None, "{bad:?}");
        }
    }
}
