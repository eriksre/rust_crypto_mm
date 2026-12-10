//! Zero-allocation single-pass RFC-8259 JSON cursor for hot-path venue frame parsers.
//!
//! Designed strictly for flat/shallow market-data frames (BBO, trades, L2 deltas) to avoid
//! double-parsing (`&RawValue`) and intermediate `Vec` allocations while preserving full
//! JSON syntax compliance (arbitrary whitespace, arbitrary field order, unknown-field skipping).
//! Any string containing backslash escapes returns `FastJsonErr::NeedsFallback` so the caller
//! can transparently delegate to its typed `serde_json` path.

const MAX_SKIP_DEPTH: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FastJsonErr {
    /// Encountered an escaped string or unhandled construct; fall back to typed `serde_json`.
    NeedsFallback,
    /// Malformed JSON syntax.
    Syntax,
}

#[derive(Clone, Copy)]
pub(crate) struct JsonCursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> JsonCursor<'a> {
    #[inline(always)]
    pub(crate) fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    #[inline(always)]
    pub(crate) fn skip_ws(&mut self) {
        let buf = self.buf;
        let mut p = self.pos;
        while p < buf.len() {
            match buf[p] {
                b' ' | b'\t' | b'\n' | b'\r' => p += 1,
                _ => break,
            }
        }
        self.pos = p;
    }

    #[inline(always)]
    pub(crate) fn peek(&mut self) -> Option<u8> {
        self.skip_ws();
        self.buf.get(self.pos).copied()
    }

    #[inline(always)]
    pub(crate) fn expect_byte(&mut self, expected: u8) -> Result<(), FastJsonErr> {
        self.skip_ws();
        if self.pos < self.buf.len() && self.buf[self.pos] == expected {
            self.pos += 1;
            Ok(())
        } else {
            Err(FastJsonErr::Syntax)
        }
    }

    /// Consumes trailing whitespace and verifies the entire frame was consumed.
    #[inline(always)]
    pub(crate) fn expect_eof(&mut self) -> Result<(), FastJsonErr> {
        self.skip_ws();
        if self.pos == self.buf.len() {
            Ok(())
        } else {
            Err(FastJsonErr::Syntax)
        }
    }

    /// Reads an unescaped JSON string and returns the raw inner bytes (excluding quotes).
    /// Returns `FastJsonErr::NeedsFallback` if the string contains a backslash escape.
    #[inline]
    pub(crate) fn read_raw_str(&mut self) -> Result<&'a [u8], FastJsonErr> {
        self.skip_ws();
        let buf = self.buf;
        let mut p = self.pos;
        if p >= buf.len() || buf[p] != b'"' {
            return Err(FastJsonErr::Syntax);
        }
        p += 1;
        let start = p;
        while p < buf.len() {
            let b = buf[p];
            if b == b'"' {
                self.pos = p + 1;
                return Ok(&buf[start..p]);
            }
            if b == b'\\' {
                return Err(FastJsonErr::NeedsFallback);
            }
            if b < 0x20 {
                return Err(FastJsonErr::Syntax);
            }
            p += 1;
        }
        Err(FastJsonErr::Syntax)
    }

    #[inline]
    pub(crate) fn read_str(&mut self) -> Result<&'a str, FastJsonErr> {
        let bytes = self.read_raw_str()?;
        std::str::from_utf8(bytes).map_err(|_| FastJsonErr::Syntax)
    }

    /// Reads a JSON object key followed by `:`.
    #[inline]
    pub(crate) fn read_key(&mut self) -> Result<&'a [u8], FastJsonErr> {
        let key = self.read_raw_str()?;
        self.expect_byte(b':')?;
        Ok(key)
    }

    /// Reads an unsigned integer token directly from ASCII bytes.
    #[inline]
    pub(crate) fn read_u64(&mut self) -> Result<u64, FastJsonErr> {
        self.skip_ws();
        let buf = self.buf;
        let mut p = self.pos;
        if p >= buf.len() {
            return Err(FastJsonErr::Syntax);
        }
        let mut acc: u64 = 0;
        let start = p;
        while p < buf.len() {
            let d = buf[p].wrapping_sub(b'0');
            if d <= 9 {
                acc = acc
                    .checked_mul(10)
                    .and_then(|v| v.checked_add(d as u64))
                    .ok_or(FastJsonErr::Syntax)?;
                p += 1;
            } else {
                break;
            }
        }
        if p == start {
            return Err(FastJsonErr::Syntax);
        }
        self.pos = p;
        Ok(acc)
    }

    /// Reads a signed integer token directly from ASCII bytes.
    #[inline]
    pub(crate) fn read_i64(&mut self) -> Result<i64, FastJsonErr> {
        self.skip_ws();
        let buf = self.buf;
        let mut p = self.pos;
        if p >= buf.len() {
            return Err(FastJsonErr::Syntax);
        }
        let neg = if buf[p] == b'-' {
            p += 1;
            true
        } else {
            false
        };
        let mut acc: u64 = 0;
        let start = p;
        while p < buf.len() {
            let d = buf[p].wrapping_sub(b'0');
            if d <= 9 {
                acc = acc
                    .checked_mul(10)
                    .and_then(|v| v.checked_add(d as u64))
                    .ok_or(FastJsonErr::Syntax)?;
                p += 1;
            } else {
                break;
            }
        }
        if p == start {
            return Err(FastJsonErr::Syntax);
        }
        self.pos = p;
        if neg {
            if acc == (i64::MAX as u64) + 1 {
                Ok(i64::MIN)
            } else if acc <= i64::MAX as u64 {
                Ok(-(acc as i64))
            } else {
                Err(FastJsonErr::Syntax)
            }
        } else if acc <= i64::MAX as u64 {
            Ok(acc as i64)
        } else {
            Err(FastJsonErr::Syntax)
        }
    }

    /// Reads a JSON boolean (`true` or `false`).
    #[inline]
    pub(crate) fn read_bool(&mut self) -> Result<bool, FastJsonErr> {
        self.skip_ws();
        let rem = &self.buf[self.pos..];
        if rem.starts_with(b"true") {
            self.pos += 4;
            Ok(true)
        } else if rem.starts_with(b"false") {
            self.pos += 5;
            Ok(false)
        } else {
            Err(FastJsonErr::Syntax)
        }
    }

    /// Reads a JSON string or raw JSON number and returns the inner numeric ASCII bytes
    /// (without surrounding quotes) suitable for `parse_fixed_e8`.
    #[inline]
    pub(crate) fn read_num_or_str_bytes(&mut self) -> Result<&'a [u8], FastJsonErr> {
        self.skip_ws();
        let buf = self.buf;
        let p = self.pos;
        if p >= buf.len() {
            return Err(FastJsonErr::Syntax);
        }
        if buf[p] == b'"' {
            self.read_raw_str()
        } else {
            let start = p;
            let mut end = p;
            while end < buf.len() {
                match buf[end] {
                    b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E' => end += 1,
                    _ => break,
                }
            }
            if end == start {
                return Err(FastJsonErr::Syntax);
            }
            self.pos = end;
            Ok(&buf[start..end])
        }
    }

    /// Parses a JSON `null` token, returning `true` if `null` was consumed.
    #[inline]
    pub(crate) fn try_read_null(&mut self) -> bool {
        self.skip_ws();
        if self.buf[self.pos..].starts_with(b"null") {
            self.pos += 4;
            true
        } else {
            false
        }
    }

    /// Advances past an object `{ ... }`, invoking `on_field(key, cursor)` for each key/value pair.
    #[inline]
    pub(crate) fn read_object<F>(&mut self, mut on_field: F) -> Result<(), FastJsonErr>
    where
        F: FnMut(&'a [u8], &mut JsonCursor<'a>) -> Result<(), FastJsonErr>,
    {
        self.expect_byte(b'{')?;
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(());
        }
        loop {
            let key = self.read_key()?;
            on_field(key, self)?;
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                }
                Some(b'}') => {
                    self.pos += 1;
                    return Ok(());
                }
                _ => return Err(FastJsonErr::Syntax),
            }
        }
    }

    /// Advances past an array `[ ... ]`, invoking `on_elem(cursor)` for each element.
    #[inline]
    pub(crate) fn read_array<F>(&mut self, mut on_elem: F) -> Result<(), FastJsonErr>
    where
        F: FnMut(&mut JsonCursor<'a>) -> Result<(), FastJsonErr>,
    {
        self.expect_byte(b'[')?;
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(());
        }
        loop {
            on_elem(self)?;
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                }
                Some(b']') => {
                    self.pos += 1;
                    return Ok(());
                }
                _ => return Err(FastJsonErr::Syntax),
            }
        }
    }

    /// Skips any valid JSON value (string, number, bool, null, array, or object).
    #[inline]
    pub(crate) fn skip_value(&mut self) -> Result<(), FastJsonErr> {
        self.skip_value_depth(0)
    }

    /// Skips one JSON value and returns its raw bytes (zero-copy), for envelopes whose fields
    /// needed to interpret `data` (a timestamp, a sequence) come after it.
    #[inline]
    pub(crate) fn read_raw_value(&mut self) -> Result<&'a [u8], FastJsonErr> {
        self.skip_ws();
        let start = self.pos;
        self.skip_value_depth(0)?;
        Ok(&self.buf[start..self.pos])
    }

    fn skip_value_depth(&mut self, depth: usize) -> Result<(), FastJsonErr> {
        if depth > MAX_SKIP_DEPTH {
            return Err(FastJsonErr::NeedsFallback);
        }
        self.skip_ws();
        let buf = self.buf;
        let mut p = self.pos;
        if p >= buf.len() {
            return Err(FastJsonErr::Syntax);
        }
        match buf[p] {
            b'"' => {
                p += 1;
                while p < buf.len() {
                    let b = buf[p];
                    if b == b'"' {
                        self.pos = p + 1;
                        return Ok(());
                    }
                    if b == b'\\' {
                        p += 2;
                        continue;
                    }
                    if b < 0x20 {
                        return Err(FastJsonErr::Syntax);
                    }
                    p += 1;
                }
                Err(FastJsonErr::Syntax)
            }
            b'{' => {
                self.pos = p + 1;
                if self.peek() == Some(b'}') {
                    self.pos += 1;
                    return Ok(());
                }
                loop {
                    self.skip_string_for_skip()?;
                    self.expect_byte(b':')?;
                    self.skip_value_depth(depth + 1)?;
                    match self.peek() {
                        Some(b',') => self.pos += 1,
                        Some(b'}') => {
                            self.pos += 1;
                            return Ok(());
                        }
                        _ => return Err(FastJsonErr::Syntax),
                    }
                }
            }
            b'[' => {
                self.pos = p + 1;
                if self.peek() == Some(b']') {
                    self.pos += 1;
                    return Ok(());
                }
                loop {
                    self.skip_value_depth(depth + 1)?;
                    match self.peek() {
                        Some(b',') => self.pos += 1,
                        Some(b']') => {
                            self.pos += 1;
                            return Ok(());
                        }
                        _ => return Err(FastJsonErr::Syntax),
                    }
                }
            }
            b't' => {
                if buf[p..].starts_with(b"true") {
                    self.pos = p + 4;
                    Ok(())
                } else {
                    Err(FastJsonErr::Syntax)
                }
            }
            b'f' => {
                if buf[p..].starts_with(b"false") {
                    self.pos = p + 5;
                    Ok(())
                } else {
                    Err(FastJsonErr::Syntax)
                }
            }
            b'n' => {
                if buf[p..].starts_with(b"null") {
                    self.pos = p + 4;
                    Ok(())
                } else {
                    Err(FastJsonErr::Syntax)
                }
            }
            b'-' | b'0'..=b'9' => {
                p += 1;
                while p < buf.len() {
                    match buf[p] {
                        b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-' => p += 1,
                        _ => break,
                    }
                }
                self.pos = p;
                Ok(())
            }
            _ => Err(FastJsonErr::Syntax),
        }
    }

    #[inline]
    fn skip_string_for_skip(&mut self) -> Result<(), FastJsonErr> {
        self.skip_ws();
        let buf = self.buf;
        let mut p = self.pos;
        if p >= buf.len() || buf[p] != b'"' {
            return Err(FastJsonErr::Syntax);
        }
        p += 1;
        while p < buf.len() {
            let b = buf[p];
            if b == b'"' {
                self.pos = p + 1;
                return Ok(());
            }
            if b == b'\\' {
                p += 2;
                continue;
            }
            if b < 0x20 {
                return Err(FastJsonErr::Syntax);
            }
            p += 1;
        }
        Err(FastJsonErr::Syntax)
    }
}

/// Parses an ASCII unsigned integer from raw bytes (zero allocation, no UTF-8 check needed).
#[inline]
pub(crate) fn parse_ascii_u64(bytes: &[u8]) -> Option<u64> {
    if bytes.is_empty() {
        return None;
    }
    let mut acc: u64 = 0;
    for &b in bytes {
        let d = b.wrapping_sub(b'0');
        if d > 9 {
            return None;
        }
        acc = acc.checked_mul(10)?.checked_add(d as u64)?;
    }
    Some(acc)
}

/// Parses an ASCII signed integer from raw bytes (zero allocation, no UTF-8 check needed).
#[inline]
pub(crate) fn parse_ascii_i64(bytes: &[u8]) -> Option<i64> {
    if bytes.is_empty() {
        return None;
    }
    let (neg, digits) = if bytes[0] == b'-' {
        (true, &bytes[1..])
    } else {
        (false, bytes)
    };
    let mag = parse_ascii_u64(digits)?;
    if neg {
        if mag == (i64::MAX as u64) + 1 {
            Some(i64::MIN)
        } else if mag <= i64::MAX as u64 {
            Some(-(mag as i64))
        } else {
            None
        }
    } else if mag <= i64::MAX as u64 {
        Some(mag as i64)
    } else {
        None
    }
}
