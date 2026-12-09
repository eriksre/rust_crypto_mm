//! `mm replay --calibrate-shadow`: replaying a shadow capture's own tick stream and diffing the
//! replay's fills against the fills the shadow session recorded.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

use mm_core::{
    EventTimings, MarketEvent, NormalizedEvent, SCALE, Side, SymbolRegistry, TickSink, VenueId,
};
use mm_recorder::{ArchiveHeader, TickWriter};
use mm_replay::{
    CalibrationReport, InstrumentSpec, ReplayReport, SHADOW_CAPTURE_FORMAT_VERSION, ShadowCapture,
    ShadowSessionManifest, write_shadow_capture,
};

static SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("mm_calib_cli_{label}_{}_{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn e8(v: f64) -> i64 {
    (v * SCALE as f64).round() as i64
}

/// Writes a lead-lag tape (Binance/Bybit lead Gate by ~80ms, Gate then prints through) as a
/// one-segment capture directory, exactly as `mm shadow --record-out` lays it out.
fn write_tape(dir: &Path) {
    let registry = SymbolRegistry::from_symbols(&["BTC-USDT"]).expect("registry");
    let sym = registry.get("BTC-USDT").expect("BTC-USDT");
    let origin_wall: i64 = 1_796_800_000_000_000_000;
    let header = ArchiveHeader::from_registry(origin_wall, &registry);
    let mut writer =
        TickWriter::create(dir.join("ticks_000000.mmtick.zst"), &header, 3).expect("writer");

    let mut seq = 0;
    let mut write = |venue: VenueId, t_ms: u64, payload: MarketEvent| {
        seq += 1;
        let mono = t_ms * 1_000_000;
        writer
            .write_event(&NormalizedEvent {
                venue,
                symbol: sym,
                seq,
                timings: EventTimings {
                    exchange_ts_ns: origin_wall + mono as i64,
                    wire_recv_mono_ns: mono,
                    wire_recv_wall_ns: origin_wall + mono as i64,
                    parsed_mono_ns: mono,
                    deduped_mono_ns: mono,
                    winner_conn_id: 0,
                },
                payload,
            })
            .expect("write event");
    };
    let book = |mid: f64| MarketEvent::Bbo {
        bid_px: e8(mid - 0.01),
        bid_qty: e8(25.0),
        ask_px: e8(mid + 0.01),
        ask_qty: e8(25.0),
    };
    let print = |px: f64, aggressor: Side| MarketEvent::Trade {
        price: e8(px),
        qty: e8(10.0),
        aggressor_side: aggressor,
        trade_id: 0,
    };
    let venues = [
        VenueId::BinanceFutures,
        VenueId::BybitLinear,
        VenueId::GateFutures,
    ];

    let mut t = 100;
    let mut mid = 100.0_f64;
    for _ in 0..4 {
        for v in venues {
            write(v, t, book(mid));
            t += 10;
        }
    }
    for cycle in 0..12 {
        let dir = if cycle % 2 == 0 { 1.0 } else { -1.0 };
        let new_mid = mid + dir * 0.25;
        write(VenueId::BinanceFutures, t, book(new_mid));
        write(VenueId::BybitLinear, t + 2, book(new_mid));
        write(VenueId::GateFutures, t + 15, book(mid));
        write(VenueId::GateFutures, t + 80, book(new_mid));
        write(
            VenueId::GateFutures,
            t + 350,
            print(new_mid - 0.06, Side::Ask),
        );
        write(
            VenueId::GateFutures,
            t + 420,
            print(new_mid + 0.06, Side::Bid),
        );
        for v in venues {
            write(v, t + 600, book(new_mid));
        }
        mid = new_mid;
        t += 1_000;
    }
    for step in 1..=5 {
        write(VenueId::GateFutures, t + step * 500, book(mid));
    }
    writer.finish().expect("finish segment");
}

fn mm(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_mm"))
        .args(args)
        .output()
        .expect("run mm")
}

fn replay_args<'a>(input: &'a str, extra: &[&'a str]) -> Vec<&'a str> {
    let mut args = vec![
        "replay",
        "--input",
        input,
        "--venue",
        "gate-futures",
        "--symbol",
        "BTC-USDT",
        "--strategy",
        "lead-lag-maker",
        "--submit-ms",
        "1",
        "--cancel-ms",
        "1",
        "--json",
    ];
    args.extend_from_slice(extra);
    args
}

fn manifest_for(report: &ReplayReport) -> ShadowSessionManifest {
    ShadowSessionManifest {
        format_version: SHADOW_CAPTURE_FORMAT_VERSION,
        strategy: "lead-lag-maker".to_string(),
        target_venue: VenueId::GateFutures,
        symbol: "BTC-USDT".to_string(),
        instrument: InstrumentSpec::default(),
        events_observed: report.stats.events_processed,
        tick_events_dropped: 0,
        orders_submitted: report.stats.intents_emitted,
        fills_recorded: report.fills.len() as u64,
        fills_dropped: 0,
    }
}

#[derive(serde::Deserialize)]
struct CalibratedReplay {
    replay: ReplayReport,
    calibration: CalibrationReport,
}

#[test]
fn replay_of_a_shadow_capture_calibrates_against_its_recorded_fills() {
    let dir = TempDir::new("roundtrip");
    write_tape(&dir.0);
    let input = dir.0.to_str().expect("utf8 path");

    let plain = mm(&replay_args(input, &[]));
    assert!(
        plain.status.success(),
        "{}",
        String::from_utf8_lossy(&plain.stderr)
    );
    let report: ReplayReport = serde_json::from_slice(&plain.stdout).expect("ReplayReport JSON");
    assert!(
        report.fills.len() >= 2,
        "need fills to calibrate, got {}",
        report.fills.len()
    );

    // A shadow session that saw this stream and produced exactly the replay's fills.
    write_shadow_capture(
        &dir.0,
        &ShadowCapture {
            manifest: manifest_for(&report),
            fills: report.fills.clone(),
        },
    )
    .expect("write capture");
    let out = mm(&replay_args(input, &["--calibrate-shadow", input]));
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let calibrated: CalibratedReplay = serde_json::from_slice(&out.stdout).expect("JSON");
    assert_eq!(calibrated.replay.fills, report.fills);
    let c = &calibrated.calibration;
    assert_eq!(c.abs_shadow_minus_replay_markout_bps, Some(0.0));
    assert_eq!(c.abs_shadow_minus_replay_fill_rate_pct, Some(0.0));

    // A shadow session that missed the last fill's order: the diff reports the fill-rate gap.
    let mut fewer = report.fills.clone();
    let dropped_order = fewer.last().expect("fill").client_order_id;
    fewer.retain(|f| f.client_order_id != dropped_order);
    let mut manifest = manifest_for(&report);
    manifest.fills_recorded = fewer.len() as u64;
    write_shadow_capture(
        &dir.0,
        &ShadowCapture {
            manifest,
            fills: fewer,
        },
    )
    .expect("write capture");
    let out = mm(&replay_args(input, &["--calibrate-shadow", input]));
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let c = serde_json::from_slice::<CalibratedReplay>(&out.stdout)
        .expect("JSON")
        .calibration;
    let orders = report.stats.intents_emitted as f64;
    assert_eq!(c.shadow_filled_orders + 1, c.replay_filled_orders);
    let expected_gap = 100.0 / orders;
    let gap = c.abs_shadow_minus_replay_fill_rate_pct.expect("orders > 0");
    assert!(
        (gap - expected_gap).abs() < 1e-9,
        "gap {gap} != {expected_gap}"
    );
}

#[test]
fn calibration_refuses_incomplete_or_mismatched_shadow_captures() {
    let dir = TempDir::new("refuse");
    write_tape(&dir.0);
    let input = dir.0.to_str().expect("utf8 path");
    let plain = mm(&replay_args(input, &[]));
    assert!(
        plain.status.success(),
        "{}",
        String::from_utf8_lossy(&plain.stderr)
    );
    let report: ReplayReport = serde_json::from_slice(&plain.stdout).expect("ReplayReport JSON");

    let expect_failure = |manifest: ShadowSessionManifest, needle: &str| {
        write_shadow_capture(
            &dir.0,
            &ShadowCapture {
                manifest,
                fills: report.fills.clone(),
            },
        )
        .expect("write capture");
        let out = mm(&replay_args(input, &["--calibrate-shadow", input]));
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success(),
            "expected failure containing '{needle}'"
        );
        assert!(stderr.contains(needle), "expected '{needle}' in: {stderr}");
    };

    let mut dropped_ticks = manifest_for(&report);
    dropped_ticks.tick_events_dropped = 3;
    expect_failure(dropped_ticks, "incomplete capture");

    let mut other_strategy = manifest_for(&report);
    other_strategy.strategy = "lead-lag-taker".to_string();
    expect_failure(other_strategy, "strategy lead-lag-taker != lead-lag-maker");

    let mut other_stream = manifest_for(&report);
    other_stream.events_observed += 1;
    expect_failure(other_stream, "must be the shadow capture's own tick stream");
}
