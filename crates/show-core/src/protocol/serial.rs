//! Newline-delimited serial sensor frames, as sent by ESP32/Arduino sketches:
//!
//! ```text
//! <sensor_id>:<float_value>\n      e.g.  sonar:0.42\r\n
//! ```
//!
//! [`LineFramer`] splits an arbitrary byte stream into lines using a fixed
//! buffer (no allocation), discarding over-long lines instead of growing.
//! [`parse_frame`] validates one line. Malformed input is reported, never
//! fatal.

/// Longest accepted line, excluding the terminator.
pub const MAX_LINE: usize = 128;

/// Why a line was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameError {
    /// Not `<id>:<value>`, empty id, non-UTF-8, or unparsable/non-finite value.
    Malformed,
    /// Longer than [`MAX_LINE`]; the line was dropped.
    TooLong,
}

/// Parse `<sensor_id>:<float_value>` (surrounding whitespace and `\r` allowed).
pub fn parse_frame(line: &[u8]) -> Result<(&str, f32), FrameError> {
    let line = std::str::from_utf8(line)
        .map_err(|_| FrameError::Malformed)?
        .trim();
    let (id, value) = line.split_once(':').ok_or(FrameError::Malformed)?;
    let id = id.trim();
    if id.is_empty() {
        return Err(FrameError::Malformed);
    }
    let value: f32 = value.trim().parse().map_err(|_| FrameError::Malformed)?;
    if !value.is_finite() {
        return Err(FrameError::Malformed);
    }
    Ok((id, value))
}

/// Incremental, fixed-capacity line splitter.
pub struct LineFramer {
    buf: [u8; MAX_LINE],
    len: usize,
    /// Currently discarding the tail of an over-long line.
    overflowed: bool,
}

impl Default for LineFramer {
    fn default() -> Self {
        Self::new()
    }
}

impl LineFramer {
    pub const fn new() -> Self {
        Self {
            buf: [0; MAX_LINE],
            len: 0,
            overflowed: false,
        }
    }

    /// Feed bytes; `on_line` is called for every complete line (without the
    /// `\n`). Empty lines are skipped.
    pub fn push(&mut self, bytes: &[u8], mut on_line: impl FnMut(Result<&[u8], FrameError>)) {
        for &b in bytes {
            if b == b'\n' {
                if self.overflowed {
                    on_line(Err(FrameError::TooLong));
                } else if self.len > 0 {
                    on_line(Ok(&self.buf[..self.len]));
                }
                self.len = 0;
                self.overflowed = false;
            } else if self.overflowed {
                // keep discarding until the next newline
            } else if self.len == MAX_LINE {
                self.overflowed = true;
            } else {
                self.buf[self.len] = b;
                self.len += 1;
            }
        }
    }

    /// Drop any partial line (e.g. after a disconnect).
    pub fn reset(&mut self) {
        self.len = 0;
        self.overflowed = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lines(chunks: &[&[u8]]) -> Vec<Result<String, FrameError>> {
        let mut f = LineFramer::new();
        let mut out = Vec::new();
        for c in chunks {
            f.push(c, |l| {
                out.push(l.map(|b| String::from_utf8_lossy(b).into_owned()))
            });
        }
        out
    }

    #[test]
    fn parses_valid_frames() {
        assert_eq!(parse_frame(b"sonar:0.42"), Ok(("sonar", 0.42)));
        assert_eq!(parse_frame(b"  sonar : 1 \r"), Ok(("sonar", 1.0)));
        assert_eq!(parse_frame(b"x:-3e-1"), Ok(("x", -0.3)));
    }

    #[test]
    fn rejects_malformed_frames() {
        for bad in [
            &b"sonar"[..],
            b":0.5",
            b"sonar:",
            b"sonar:abc",
            b"sonar:NaN",
            b"sonar:inf",
            b"\xff:1",
        ] {
            assert_eq!(parse_frame(bad), Err(FrameError::Malformed), "{bad:?}");
        }
    }

    #[test]
    fn frames_across_arbitrary_chunking() {
        let got = lines(&[b"a:1\nb:", b"0.5\r\n\n\nc", b":0.25\n"]);
        assert_eq!(
            got,
            vec![Ok("a:1".into()), Ok("b:0.5\r".into()), Ok("c:0.25".into())]
        );
    }

    #[test]
    fn over_long_lines_are_dropped_not_grown() {
        let long = vec![b'z'; MAX_LINE + 50];
        let got = lines(&[&long, b"\nok:1\n"]);
        assert_eq!(got, vec![Err(FrameError::TooLong), Ok("ok:1".into())]);
        // Exactly MAX_LINE is fine.
        let max = vec![b'y'; MAX_LINE];
        assert_eq!(lines(&[&max, b"\n"]).len(), 1);
        assert!(lines(&[&max, b"\n"])[0].is_ok());
    }

    #[test]
    fn reset_discards_partial_line() {
        let mut f = LineFramer::new();
        let mut n = 0;
        f.push(b"half", |_| n += 1);
        f.reset();
        f.push(b"a:1\n", |l| {
            assert_eq!(l, Ok(&b"a:1"[..]));
            n += 1;
        });
        assert_eq!(n, 1);
    }
}
