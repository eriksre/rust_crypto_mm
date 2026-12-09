//! Venue server-time extraction, timestamp granularity, and NTP-style clock offset estimation.
//!
//! Offset = server time minus the local wall clock at the request midpoint, taken from the
//! sample with the smallest round trip (least queueing, tightest bound). The result is only as
//! good as `rtt/2 + resolution/2`, which we report as the uncertainty instead of hiding it.

use mm_ingest::parse_iso8601_utc_ns;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TimeUnit {
    S,
    Ms,
    Us,
    Ns,
    /// ISO-8601 UTC string (`2026-12-09T01:02:03.456Z`).
    Iso,
}

impl TimeUnit {
    const fn unit_ns(self) -> u64 {
        match self {
            Self::S => 1_000_000_000,
            Self::Ms => 1_000_000,
            Self::Us => 1_000,
            Self::Ns => 1,
            Self::Iso => 1_000_000_000,
        }
    }
}

/// Where a venue's time endpoint puts its timestamp (RFC 6901 JSON pointer, `""` = whole body).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeSpec {
    pub pointer: String,
    pub unit: TimeUnit,
}

impl TimeSpec {
    pub fn new(pointer: &str, unit: TimeUnit) -> Self {
        Self {
            pointer: pointer.to_string(),
            unit,
        }
    }
}

/// One decoded server timestamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerStamp {
    pub utc_ns: i64,
    /// Finest increment this particular sample can express (declared unit, refined by trailing
    /// zeros: Bybit `timeNano` ending in `000` really ticks in microseconds).
    pub resolution_ns: u64,
}

/// Extracts the timestamp at `spec.pointer` from a JSON body.
pub fn extract_server_time(body: &[u8], spec: &TimeSpec) -> Result<ServerStamp, String> {
    let doc: serde_json::Value = serde_json::from_slice(body).map_err(|e| {
        format!(
            "time body is not JSON ({e}): {}",
            crate::stage::snippet(body, 120)
        )
    })?;
    let node = doc
        .pointer(&spec.pointer)
        .ok_or_else(|| format!("JSON pointer '{}' not found", spec.pointer))?;
    let text = match node {
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Number(n) => {
            if n.is_f64() && spec.unit != TimeUnit::S {
                return Err(format!(
                    "fractional {:?} timestamp {n} would lose precision through f64",
                    spec.unit
                ));
            }
            n.to_string()
        }
        other => {
            return Err(format!(
                "timestamp at '{}' is not scalar: {other}",
                spec.pointer
            ));
        }
    };
    parse_stamp(&text, spec.unit)
}

/// Parses one timestamp string in `unit` into UTC ns plus its per-sample resolution.
pub fn parse_stamp(text: &str, unit: TimeUnit) -> Result<ServerStamp, String> {
    let text = text.trim();
    if unit == TimeUnit::Iso {
        let utc_ns =
            parse_iso8601_utc_ns(text).ok_or_else(|| format!("invalid ISO-8601 UTC '{text}'"))?;
        // Trailing zeros carry no resolution: `.123000Z` ticks in milliseconds.
        let frac_digits = text
            .split_once('.')
            .map(|(_, f)| {
                let digits = &f[..f.bytes().take_while(u8::is_ascii_digit).count()];
                digits.trim_end_matches('0').len()
            })
            .unwrap_or(0);
        let resolution_ns = 10u64.pow(9u32.saturating_sub(frac_digits as u32));
        return Ok(ServerStamp {
            utc_ns,
            resolution_ns,
        });
    }

    let (int_part, frac_part) = text.split_once('.').unwrap_or((text, ""));
    if int_part.is_empty()
        || !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(format!("invalid {unit:?} timestamp '{text}'"));
    }
    let unit_ns = unit.unit_ns();
    let frac_digits = frac_part.len() as u32;
    let frac_scale = 10u64
        .checked_pow(frac_digits)
        .filter(|s| *s <= unit_ns)
        .ok_or_else(|| format!("timestamp '{text}' has more decimals than {unit:?} supports"))?;
    let int_val: i64 = int_part
        .parse()
        .map_err(|_| format!("timestamp '{text}' overflows i64"))?;
    let frac_val: i64 = if frac_part.is_empty() {
        0
    } else {
        frac_part.parse().expect("validated digits")
    };
    let utc_ns = int_val
        .checked_mul(unit_ns as i64)
        .and_then(|v| v.checked_add(frac_val * (unit_ns / frac_scale) as i64))
        .ok_or_else(|| format!("timestamp '{text}' overflows i64 nanoseconds"))?;

    let digits: String = format!("{int_part}{frac_part}");
    let trailing_zeros = digits.bytes().rev().take_while(|b| *b == b'0').count() as u32;
    let base = unit_ns / frac_scale;
    let resolution_ns = base
        .saturating_mul(10u64.saturating_pow(trailing_zeros))
        .min(1_000_000_000);
    Ok(ServerStamp {
        utc_ns,
        resolution_ns,
    })
}

/// One timed request against a time endpoint, already converted to local wall-clock ns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClockSample {
    pub sent_wall_ns: i64,
    pub recv_wall_ns: i64,
    pub server: ServerStamp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct ClockEstimate {
    /// `server - local`; positive means the venue clock is ahead of ours.
    pub offset_ns: i64,
    /// `best_rtt/2 + resolution/2`: the true offset lies within `offset ± uncertainty`.
    pub uncertainty_ns: u64,
    pub best_rtt_ns: u64,
    /// Finest timestamp increment observed across samples.
    pub effective_resolution_ns: u64,
    pub samples: usize,
}

/// NTP-style offset from the minimum-RTT sample.
///
/// Venue clocks truncate to their resolution, so the true server instant lies in
/// `[stamp, stamp + resolution)`; we center it before differencing. Samples whose receive time
/// precedes their send time are discarded; `None` if no usable sample remains or the
/// arithmetic would overflow.
pub fn estimate_offset(samples: &[ClockSample]) -> Option<ClockEstimate> {
    let effective_resolution_ns = samples.iter().map(|s| s.server.resolution_ns).min()?;
    let (best, rtt) = samples
        .iter()
        .filter_map(|s| {
            let rtt = s.recv_wall_ns.checked_sub(s.sent_wall_ns)?;
            u64::try_from(rtt).ok().map(|rtt| (s, rtt))
        })
        .min_by_key(|(_, rtt)| *rtt)?;
    let local_mid = best
        .sent_wall_ns
        .checked_add(i64::try_from(rtt / 2).ok()?)?;
    let server_mid = best
        .server
        .utc_ns
        .checked_add(i64::try_from(effective_resolution_ns / 2).ok()?)?;
    Some(ClockEstimate {
        offset_ns: server_mid.checked_sub(local_mid)?,
        uncertainty_ns: rtt / 2 + effective_resolution_ns / 2,
        best_rtt_ns: rtt,
        effective_resolution_ns,
        samples: samples.len(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_venue_time_shapes() {
        let ms = extract_server_time(
            br#"{"serverTime":1733700000123}"#,
            &TimeSpec::new("/serverTime", TimeUnit::Ms),
        )
        .unwrap();
        assert_eq!(ms.utc_ns, 1_733_700_000_123_000_000);
        assert_eq!(ms.resolution_ns, 1_000_000);

        // Bybit-style nested string nanoseconds that really tick in microseconds.
        let ns = extract_server_time(
            br#"{"retCode":0,"result":{"timeSecond":"1733700000","timeNano":"1733700000123456000"}}"#,
            &TimeSpec::new("/result/timeNano", TimeUnit::Ns),
        )
        .unwrap();
        assert_eq!(ns.utc_ns, 1_733_700_000_123_456_000);
        assert_eq!(ns.resolution_ns, 1_000);

        // OKX-style array path and bare-number body (Backpack).
        let okx = extract_server_time(
            br#"{"code":"0","data":[{"ts":"1733700000123"}]}"#,
            &TimeSpec::new("/data/0/ts", TimeUnit::Ms),
        )
        .unwrap();
        assert_eq!(okx.utc_ns, 1_733_700_000_123_000_000);
        let bare = extract_server_time(b"1733700000123", &TimeSpec::new("", TimeUnit::Ms)).unwrap();
        assert_eq!(bare.utc_ns, okx.utc_ns);

        let iso = extract_server_time(
            br#"{"iso":"2024-12-08T23:20:00.123Z"}"#,
            &TimeSpec::new("/iso", TimeUnit::Iso),
        )
        .unwrap();
        assert_eq!(iso.resolution_ns, 1_000_000);

        // Padding zeros do not make the clock finer.
        let padded = parse_stamp("2024-12-08T23:20:00.123000Z", TimeUnit::Iso).unwrap();
        assert_eq!(padded.resolution_ns, 1_000_000);
        let whole = parse_stamp("2024-12-08T23:20:00.000Z", TimeUnit::Iso).unwrap();
        assert_eq!(whole.resolution_ns, 1_000_000_000);
    }

    #[test]
    fn negative_rtt_samples_are_discarded_not_clamped_to_zero() {
        let stamp = ServerStamp {
            utc_ns: 1_000_000_000_000,
            resolution_ns: 1_000_000,
        };
        let backwards = ClockSample {
            sent_wall_ns: 1_000_000_500_000,
            recv_wall_ns: 1_000_000_000_000,
            server: stamp,
        };
        let good = ClockSample {
            sent_wall_ns: 1_000_000_000_000,
            recv_wall_ns: 1_000_000_400_000,
            server: stamp,
        };
        let est = estimate_offset(&[backwards, good]).unwrap();
        assert_eq!(est.best_rtt_ns, 400_000);
        assert_eq!(est.samples, 2);
        assert!(estimate_offset(&[backwards]).is_none());
    }

    #[test]
    fn extreme_server_stamp_does_not_overflow() {
        let s = ClockSample {
            sent_wall_ns: 0,
            recv_wall_ns: 1_000,
            server: ServerStamp {
                utc_ns: i64::MAX,
                resolution_ns: 1_000_000,
            },
        };
        assert!(estimate_offset(&[s]).is_none());
    }

    #[test]
    fn missing_pointer_and_garbage_fail_loudly() {
        assert!(
            extract_server_time(br#"{"a":1}"#, &TimeSpec::new("/serverTime", TimeUnit::Ms))
                .is_err()
        );
        assert!(extract_server_time(b"<html>", &TimeSpec::new("", TimeUnit::Ms)).is_err());
        assert!(parse_stamp("-5", TimeUnit::Ms).is_err());
        assert!(parse_stamp("1.5", TimeUnit::Ns).is_err());
    }

    #[test]
    fn fractional_seconds_are_exact() {
        let s = parse_stamp("1733700000.250", TimeUnit::S).unwrap();
        assert_eq!(s.utc_ns, 1_733_700_000_250_000_000);
        assert_eq!(
            s.resolution_ns, 10_000_000,
            "trailing zero means 10ms ticks"
        );
    }

    #[test]
    fn offset_uses_min_rtt_sample_and_bounds_truth() {
        // Venue clock is +2.5 ms ahead of ours; it truncates to whole ms.
        let true_offset: i64 = 2_500_000;
        let mk = |sent: i64, rtt: i64, server_at_frac: f64| {
            let server_true = sent + (rtt as f64 * server_at_frac) as i64 + true_offset;
            ClockSample {
                sent_wall_ns: sent,
                recv_wall_ns: sent + rtt,
                server: ServerStamp {
                    utc_ns: server_true - server_true.rem_euclid(1_000_000),
                    resolution_ns: 1_000_000,
                },
            }
        };
        let samples = [
            mk(1_000_000_000_000, 9_000_000, 0.9), // slow, asymmetric
            mk(1_000_100_000_000, 400_000, 0.5),   // fastest
            mk(1_000_200_000_000, 3_000_000, 0.1),
        ];
        let est = estimate_offset(&samples).unwrap();
        assert_eq!(est.best_rtt_ns, 400_000);
        assert_eq!(est.effective_resolution_ns, 1_000_000);
        assert_eq!(est.uncertainty_ns, 200_000 + 500_000);
        assert!(
            (est.offset_ns - true_offset).unsigned_abs() <= est.uncertainty_ns,
            "offset {} not within ±{} of truth {}",
            est.offset_ns,
            est.uncertainty_ns,
            true_offset
        );
    }

    #[test]
    fn effective_resolution_is_finest_seen() {
        let mk = |text: &str| ClockSample {
            sent_wall_ns: 0,
            recv_wall_ns: 1_000,
            server: parse_stamp(text, TimeUnit::Ms).unwrap(),
        };
        // One sample ends in "000" by chance; the others prove 1 ms ticks.
        let est = estimate_offset(&[
            mk("1733700001000"),
            mk("1733700001123"),
            mk("1733700001457"),
        ])
        .unwrap();
        assert_eq!(est.effective_resolution_ns, 1_000_000);
    }
}
