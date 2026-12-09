//! Minimal proleptic-Gregorian UTC calendar helpers (Howard Hinnant's `days_from_civil`).
//!
//! Used for ledger `ts_utc` stamps and knowledge-base `YYYY-MM-DD` dates. Kept dependency-free
//! because the crate only needs date <-> epoch-day conversion, never time zones.

const MS_PER_DAY: i64 = 86_400_000;

/// Days since `1970-01-01` for a civil date. Caller must pass a valid date.
pub fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let m = i64::from(month);
    let d = i64::from(day);
    let y = if m <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = if m > 2 { m - 3 } else { m + 9 };
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Civil `(year, month, day)` for days since `1970-01-01`.
pub fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

fn is_leap(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

/// Returns `true` when `(year, month, day)` is a real calendar date.
pub fn is_valid_date(year: i64, month: u32, day: u32) -> bool {
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap(year) => 29,
        2 => 28,
        _ => return false,
    };
    (1..=max_day).contains(&day)
}

/// Formats Unix epoch milliseconds as RFC 3339 UTC with millisecond precision
/// (`2026-12-09T10:15:30.123Z`).
pub fn format_rfc3339_millis(unix_ms: i64) -> String {
    let days = unix_ms.div_euclid(MS_PER_DAY);
    let ms_of_day = unix_ms.rem_euclid(MS_PER_DAY);
    let (y, m, d) = civil_from_days(days);
    let hh = ms_of_day / 3_600_000;
    let mm = (ms_of_day / 60_000) % 60;
    let ss = (ms_of_day / 1_000) % 60;
    let ms = ms_of_day % 1_000;
    format!("{y:04}-{m:02}-{d:02}T{hh:02}:{mm:02}:{ss:02}.{ms:03}Z")
}

/// Finds the first valid `YYYY-MM-DD` date in free text and returns its UTC midnight as Unix ms.
pub fn find_iso_date_ms(text: &str) -> Option<i64> {
    let bytes = text.as_bytes();
    if bytes.len() < 10 {
        return None;
    }
    for start in 0..=bytes.len() - 10 {
        let w = &bytes[start..start + 10];
        let shape_ok = w[4] == b'-'
            && w[7] == b'-'
            && w[..4].iter().all(u8::is_ascii_digit)
            && w[5..7].iter().all(u8::is_ascii_digit)
            && w[8..].iter().all(u8::is_ascii_digit);
        // Reject digits glued to either side (e.g. part of a longer number or hash).
        let left_ok = start == 0 || !bytes[start - 1].is_ascii_digit();
        let right_ok = start + 10 == bytes.len() || !bytes[start + 10].is_ascii_digit();
        if !(shape_ok && left_ok && right_ok) {
            continue;
        }
        let num = |s: &[u8]| s.iter().fold(0u32, |acc, b| acc * 10 + u32::from(b - b'0'));
        let (y, m, d) = (i64::from(num(&w[..4])), num(&w[5..7]), num(&w[8..]));
        if is_valid_date(y, m, d) {
            return Some(days_from_civil(y, m, d) * MS_PER_DAY);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn epoch_and_known_dates_round_trip() {
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        // 2026-12-09T00:00:00Z == 1_796_774_400 s == 20_796 days * 86_400 (Python datetime cross-check).
        assert_eq!(days_from_civil(2026, 12, 9), 20_796);
        assert_eq!(civil_from_days(20_796), (2026, 12, 9));
        // Leap day and pre-epoch dates survive the round trip.
        for days in [-719_468, -1, 11_016, 19_417, 20_796, 2_932_896] {
            let (y, m, d) = civil_from_days(days);
            assert!(is_valid_date(y, m, d));
            assert_eq!(days_from_civil(y, m, d), days);
        }
    }

    #[test]
    fn rfc3339_formatting_is_utc_millis() {
        assert_eq!(format_rfc3339_millis(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(
            format_rfc3339_millis(1_796_774_400_000 + 3_723_045),
            "2026-12-09T01:02:03.045Z"
        );
        assert_eq!(format_rfc3339_millis(-1), "1969-12-31T23:59:59.999Z");
    }

    #[test]
    fn iso_date_search_rejects_impossible_and_glued_dates() {
        assert_eq!(
            find_iso_date_ms("Prior to `2026-12-08` (recorded)"),
            Some(days_from_civil(2026, 12, 8) * MS_PER_DAY)
        );
        assert_eq!(find_iso_date_ms("2026-02-30"), None);
        assert_eq!(find_iso_date_ms("12026-12-08"), None);
        assert_eq!(find_iso_date_ms("no date here"), None);
        assert_eq!(
            find_iso_date_ms("bad 2026-13-01 then 2024-02-29"),
            Some(days_from_civil(2024, 2, 29) * MS_PER_DAY)
        );
    }
}
