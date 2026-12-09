//! `mm zoom` end to end: anomalies found with `--anomalies --json` can be fed straight back
//! into `--around-ns` / `--venues` to see the exact events behind them.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use mm_core::{
    EventTimings, MarketEvent, NormalizedEvent, SymbolId, TickSink, VenueId, parse_fixed_e8,
};
use mm_metrics::microscope::{AnomalyReport, TapePayload, WindowTape};
use mm_recorder::{ArchiveHeader, TickWriter};

const BASE_NS: i64 = 1_800_000_000_000_000_000;
const MS: i64 = 1_000_000;

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!("mm_zoom_cli_{label}_{}", std::process::id()));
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

fn e8(s: &str) -> i64 {
    parse_fixed_e8(s.as_bytes()).expect("decimal")
}

fn bbo(venue: VenueId, offset_ns: i64, bid: &str, ask: &str) -> NormalizedEvent {
    let mono = 1_000_000_000 + offset_ns as u64;
    NormalizedEvent {
        venue,
        symbol: SymbolId(0),
        seq: 0,
        timings: EventTimings {
            exchange_ts_ns: BASE_NS + offset_ns - 2 * MS,
            wire_recv_mono_ns: mono,
            wire_recv_wall_ns: BASE_NS + offset_ns,
            parsed_mono_ns: mono + 3_000,
            deduped_mono_ns: mono + 3_400,
            winner_conn_id: 1,
        },
        payload: MarketEvent::Bbo {
            bid_px: e8(bid),
            bid_qty: e8("2"),
            ask_px: e8(ask),
            ask_qty: e8("1.5"),
        },
    }
}

/// 3s of BTC quotes every 10ms on Binance and Lighter. Lighter's bid crosses Binance's ask
/// for 30ms starting at 1.000s.
fn write_recording(path: &Path) {
    let header = ArchiveHeader::new(
        BASE_NS,
        vec!["BTC-USDT".to_string(), "ETH-USDT".to_string()],
    );
    let mut writer = TickWriter::create(path, &header, 1).expect("writer");
    for i in 0..300i64 {
        let t = i * 10 * MS;
        writer
            .write_event(&bbo(VenueId::BinanceFutures, t, "100.00", "100.10"))
            .expect("write");
        let lighter_bid = if (100..103).contains(&i) {
            "100.30"
        } else {
            "99.95"
        };
        writer
            .write_event(&bbo(VenueId::Lighter, t + 2 * MS, lighter_bid, "100.40"))
            .expect("write");
    }
    writer.finish().expect("finish");
}

fn mm(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_mm"))
        .args(args)
        .output()
        .expect("run mm")
}

fn stdout_ok(out: &Output) -> String {
    assert!(
        out.status.success(),
        "mm failed: {}\nstderr: {}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout.clone()).expect("utf8 stdout")
}

#[test]
fn anomalies_json_chains_into_an_around_ns_tape() {
    let dir = TempDir::new("chain");
    let rec = dir.0.join("rec.mmtick.zst");
    write_recording(&rec);
    let rec = rec.to_str().expect("utf8 path");

    let json = stdout_ok(&mm(&[
        "zoom",
        "--input",
        rec,
        "--symbol",
        "BTC-USDT",
        "--anomalies",
        "--json",
    ]));
    let report: AnomalyReport = serde_json::from_str(&json).expect("AnomalyReport JSON");
    assert_eq!(report.crossed_books.total_windows, 1);
    let window = &report.crossed_books.top[0];
    assert_eq!(window.zoom_ns, BASE_NS + 1_000 * MS + 2 * MS);
    assert_eq!(window.duration_ns, 30 * MS);

    // Chain exactly what an agent would read from the JSON: zoom_ns and the venue name.
    let raw: serde_json::Value = serde_json::from_str(&json).expect("json value");
    let zoom_ns = raw["crossed_books"]["top"][0]["zoom_ns"]
        .as_i64()
        .expect("zoom_ns");
    let sell_venue = raw["crossed_books"]["top"][0]["sell_venue"]
        .as_str()
        .expect("venue");
    assert_eq!(sell_venue, "lighter");

    let zoom_arg = zoom_ns.to_string();
    let tape_json = stdout_ok(&mm(&[
        "zoom",
        "--input",
        rec,
        "--around-ns",
        &zoom_arg,
        "--window-ms",
        "5",
        "--venues",
        sell_venue,
        "--json",
    ]));
    let tape: WindowTape = serde_json::from_str(&tape_json).expect("WindowTape JSON");
    assert_eq!(tape.rows.len(), 1, "one Lighter quote within +/-5ms");
    let row = &tape.rows[0];
    assert_eq!(row.wire_recv_ns, zoom_ns);
    assert_eq!(row.venue, VenueId::Lighter);
    assert_eq!(row.parse_ns, Some(3_000));
    let TapePayload::Bbo { book } = &row.payload else {
        panic!("expected BBO row");
    };
    assert_eq!(book.bid_px_e8, e8("100.30"));
}

#[test]
fn human_tables_show_the_anomaly_and_the_tape() {
    let dir = TempDir::new("human");
    let rec = dir.0.join("rec.mmtick.zst");
    write_recording(&rec);
    let rec = rec.to_str().expect("utf8 path");

    let open_ns = (BASE_NS + 1_002 * MS).to_string();
    let table = stdout_ok(&mm(&["zoom", "--input", rec, "--anomalies"]));
    let arb_line = table
        .lines()
        .find(|l| l.starts_with(&open_ns))
        .unwrap_or_else(|| panic!("no crossed-book row for {open_ns} in:\n{table}"));
    assert!(arb_line.contains("lighter") && arb_line.contains("binance-futures"));
    assert!(table.contains("zoom in: mm zoom --input"));

    let tape = stdout_ok(&mm(&[
        "zoom",
        "--input",
        rec,
        "--around-ns",
        &open_ns,
        "--window-ms",
        "1",
    ]));
    let row = tape
        .lines()
        .find(|l| l.starts_with(&open_ns))
        .unwrap_or_else(|| panic!("no tape row at {open_ns} in:\n{tape}"));
    assert!(
        row.contains("bid 100.3 x 2 | ask 100.4 x 1.5"),
        "row: {row}"
    );
}

#[test]
fn bad_inputs_fail_loudly() {
    let dir = TempDir::new("bad");
    let rec = dir.0.join("rec.mmtick.zst");
    write_recording(&rec);
    let rec = rec.to_str().expect("utf8 path");

    let out = mm(&["zoom", "--input", rec, "--around-ns", "1", "--from-ns", "0"]);
    assert!(
        !out.status.success(),
        "--around-ns and --from-ns must conflict"
    );

    let out = mm(&["zoom", "--input", rec, "--symbol", "SOL-USDT"]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("SOL-USDT") && stderr.contains("BTC-USDT, ETH-USDT"),
        "{stderr}"
    );

    let out = mm(&["zoom", "--input", rec, "--from-ns", "10", "--to-ns", "5"]);
    assert!(!out.status.success(), "inverted window must be rejected");
}

#[test]
fn flags_for_the_other_mode_are_rejected_instead_of_ignored() {
    let dir = TempDir::new("mode_flags");
    let rec = dir.0.join("rec.mmtick.zst");
    write_recording(&rec);
    let rec = rec.to_str().expect("utf8 path");

    for scan_flag in [
        ["--stall-ms", "250"],
        ["--top-k", "5"],
        ["--move-bps", "3"],
        ["--max-stale-ms", "100"],
        ["--reorder-ms", "50"],
    ] {
        let out = mm(&["zoom", "--input", rec, scan_flag[0], scan_flag[1]]);
        assert!(
            !out.status.success(),
            "{} without --anomalies must fail, not print a tape",
            scan_flag[0]
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains("--anomalies"), "{stderr}");
    }

    let out = mm(&["zoom", "--input", rec, "--anomalies", "--limit", "10"]);
    assert!(!out.status.success(), "--limit only applies to the tape");
    assert!(String::from_utf8_lossy(&out.stderr).contains("--limit"));

    let out = mm(&["zoom", "--input", rec, "--from-ns", "0"]);
    assert!(!out.status.success(), "wire times are positive epoch ns");
}
