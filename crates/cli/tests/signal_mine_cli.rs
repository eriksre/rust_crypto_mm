use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use mm_core::{
    EventTimings, MarketEvent, NormalizedEvent, SCALE, Side, SymbolRegistry, TickSink, VenueId,
};
use mm_pricing::SignalMineReport;
use mm_recorder::{ArchiveHeader, TickWriter};

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path = std::env::temp_dir().join(format!("mm_signal_mine_cli_{label}_{pid}_{seq}"));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn mm_bin() -> &'static str {
    env!("CARGO_BIN_EXE_mm")
}

struct DetRng(u64);

impl DetRng {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn next_normal(&mut self) -> f64 {
        let u1 = ((self.next_u64() >> 11) as f64 / ((1u64 << 53) as f64)).clamp(1e-12, 1.0 - 1e-12);
        let u2 = ((self.next_u64() >> 11) as f64 / ((1u64 << 53) as f64)).clamp(1e-12, 1.0 - 1e-12);
        (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos()
    }
}

fn write_test_archive(path: &Path) {
    let registry = SymbolRegistry::from_symbols(&["BTC-USDT"]).expect("valid symbol");
    let btc = registry.get("BTC-USDT").expect("BTC-USDT");
    let base_wall_ns: i64 = 1_796_800_000_000_000_000;
    let header = ArchiveHeader::from_registry(base_wall_ns, &registry);
    let mut writer = TickWriter::create(path, &header, 3).expect("create TickWriter");

    let mut rng = DetRng(0x000A_11CE_5194);
    let step_ns = 250_000_000_i64;
    let mut mid_f = 65_000.0_f64;
    let mut seq = 1u64;

    for i in 0..360 {
        let ts = base_wall_ns + i * step_ns;
        let s1 = rng.next_normal().clamp(-2.5, 2.5);
        let s2 = rng.next_normal().clamp(-2.5, 2.5);
        let mid_e8 = (mid_f * (SCALE as f64)).round() as i64;
        let half_sp = ((mid_f * 0.0002) * (SCALE as f64)).round() as i64;
        let obi = (s1 / 3.0).clamp(-0.8, 0.8);

        writer
            .write_event(&NormalizedEvent {
                venue: VenueId::GateFutures,
                symbol: btc,
                seq,
                timings: EventTimings::from_wire((i * step_ns + 1) as u64, ts, 0),
                payload: MarketEvent::Bbo {
                    bid_px: mid_e8 - half_sp,
                    bid_qty: ((10.0 * (1.0 + obi)) * (SCALE as f64)) as i64,
                    ask_px: mid_e8 + half_sp,
                    ask_qty: ((10.0 * (1.0 - obi)) * (SCALE as f64)) as i64,
                },
            })
            .expect("write gate bbo");
        seq += 1;

        let lead_mid_e8 = (mid_f * (1.0 + (20.0 + 2.5 * s2) / 10_000.0) * (SCALE as f64)) as i64;
        writer
            .write_event(&NormalizedEvent {
                venue: VenueId::BinanceFutures,
                symbol: btc,
                seq,
                timings: EventTimings::from_wire((i * step_ns + 10) as u64, ts, 0),
                payload: MarketEvent::Bbo {
                    bid_px: lead_mid_e8 - half_sp,
                    bid_qty: 10 * SCALE,
                    ask_px: lead_mid_e8 + half_sp,
                    ask_qty: 10 * SCALE,
                },
            })
            .expect("write binance bbo");
        seq += 1;

        writer
            .write_event(&NormalizedEvent {
                venue: VenueId::GateFutures,
                symbol: btc,
                seq,
                timings: EventTimings::from_wire((i * step_ns + 20) as u64, ts, 0),
                payload: MarketEvent::Trade {
                    price: mid_e8,
                    qty: 5 * SCALE,
                    aggressor_side: if s1 >= 0.0 { Side::Bid } else { Side::Ask },
                    trade_id: seq,
                },
            })
            .expect("write trade");
        seq += 1;

        mid_f *= 1.0 + (1.8 * s1 + 1.8 * s2 + 5.0 * rng.next_normal()) / 10_000.0;
    }

    writer.finish().expect("finish archive");
}

#[test]
fn cli_signal_mine_runs_end_to_end_json_out_and_human_tables() {
    let dir = TempDir::new("e2e");
    let archive = dir.path().join("ticks.mmtick.zst");
    let json_out = dir.path().join("report.json");
    write_test_archive(&archive);

    // 1. JSON mode with --out
    let out = Command::new(mm_bin())
        .args([
            "signal-mine",
            "--input",
            archive.to_str().unwrap(),
            "--target-venue",
            "gate-futures",
            "--symbol",
            "BTC-USDT",
            "--sample-ms",
            "250",
            "--horizons-ms",
            "250,500",
            "--train-frac",
            "0.5",
            "--val-frac",
            "0.25",
            "--json",
            "--out",
            json_out.to_str().unwrap(),
        ])
        .output()
        .expect("run mm signal-mine --json --out");

    assert!(
        out.status.success(),
        "mm signal-mine --json --out failed: stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let raw_json = std::fs::read_to_string(&json_out).expect("read report.json");
    let report: SignalMineReport = serde_json::from_str(&raw_json).expect("valid report JSON");
    assert_eq!(report.target_venue, VenueId::GateFutures);
    assert_eq!(report.symbol_name.as_deref(), Some("BTC-USDT"));
    assert_eq!(report.horizons_ms, vec![250, 500]);
    assert!(report.observed_leaders.contains(&VenueId::BinanceFutures));

    // 2. Human table mode to stdout
    let out_txt = Command::new(mm_bin())
        .args([
            "signal-mine",
            "--input",
            archive.to_str().unwrap(),
            "--target-venue",
            "gate-futures",
            "--symbol",
            "BTC-USDT",
            "--sample-ms",
            "250",
            "--horizons-ms",
            "250,500",
        ])
        .output()
        .expect("run mm signal-mine table");

    assert!(
        out_txt.status.success(),
        "mm signal-mine failed: stderr={}",
        String::from_utf8_lossy(&out_txt.stderr)
    );
    let stdout = String::from_utf8_lossy(&out_txt.stdout);
    assert!(stdout.contains("Weak-Signal Mining & Orthogonal Stacking: gate-futures (BTC-USDT"));
    assert!(stdout.contains("Standalone Signal Leaderboard"));
    assert!(stdout.contains("Stacking Comparison"));
    assert!(stdout.contains("MkrUB*"));
    assert!(stdout.contains("Ranked by Peak |Val IC|"));
    assert!(stdout.contains("=== Verdict ==="));
    assert!(!stdout.contains("maker_viable"));
}

#[test]
fn cli_signal_mine_fee_overrides_and_diagnostic_warnings() {
    let dir = TempDir::new("warnings");
    let seg_dir = dir.path().join("segments");
    std::fs::create_dir_all(&seg_dir).expect("create segment dir");

    // Segment 1: only ETH-USDT (lacks BTC-USDT -> CLI must warn about skipped segment).
    let seg1 = seg_dir.join("0001_eth_only.mmtick.zst");
    {
        let reg = SymbolRegistry::from_symbols(&["ETH-USDT"]).expect("valid symbol");
        let eth = reg.get("ETH-USDT").expect("ETH-USDT");
        let base_wall_ns: i64 = 1_796_800_000_000_000_000;
        let header = ArchiveHeader::from_registry(base_wall_ns, &reg);
        let mut writer = TickWriter::create(&seg1, &header, 3).expect("create seg1");
        writer
            .write_event(&NormalizedEvent {
                venue: VenueId::GateFutures,
                symbol: eth,
                seq: 1,
                timings: EventTimings::from_wire(1, base_wall_ns, 0),
                payload: MarketEvent::Bbo {
                    bid_px: 3_000 * SCALE,
                    bid_qty: 10 * SCALE,
                    ask_px: 3_001 * SCALE,
                    ask_qty: 10 * SCALE,
                },
            })
            .expect("write eth");
        writer.finish().expect("finish seg1");
    }

    // Segment 2: BTC-USDT with injected out-of-order events.
    let seg2 = seg_dir.join("0002_btc_ooo.mmtick.zst");
    {
        let reg = SymbolRegistry::from_symbols(&["BTC-USDT"]).expect("valid symbol");
        let btc = reg.get("BTC-USDT").expect("BTC-USDT");
        let base_wall_ns: i64 = 1_796_800_000_000_000_000;
        let header = ArchiveHeader::from_registry(base_wall_ns, &reg);
        let mut writer = TickWriter::create(&seg2, &header, 3).expect("create seg2");

        let mut rng = DetRng(0x000B_BEEF_1111);
        let step_ns = 250_000_000_i64;
        let mut mid_f = 65_000.0_f64;
        let mut seq = 1u64;
        for i in 0..360 {
            let ts = base_wall_ns + i * step_ns;
            let s1 = rng.next_normal().clamp(-2.5, 2.5);
            let mid_e8 = (mid_f * (SCALE as f64)).round() as i64;
            let half_sp = ((mid_f * 0.0002) * (SCALE as f64)).round() as i64;
            let obi = (s1 / 3.0).clamp(-0.8, 0.8);
            writer
                .write_event(&NormalizedEvent {
                    venue: VenueId::GateFutures,
                    symbol: btc,
                    seq,
                    timings: EventTimings::from_wire((i * step_ns + 1) as u64, ts, 0),
                    payload: MarketEvent::Bbo {
                        bid_px: mid_e8 - half_sp,
                        bid_qty: ((10.0 * (1.0 + obi)) * (SCALE as f64)) as i64,
                        ask_px: mid_e8 + half_sp,
                        ask_qty: ((10.0 * (1.0 - obi)) * (SCALE as f64)) as i64,
                    },
                })
                .expect("write gate bbo");
            seq += 1;

            // Every 5th step inject a 20ms-late out-of-order trade (clamped, triggers high OOO warning).
            if i > 0 && i % 5 == 0 {
                writer
                    .write_event(&NormalizedEvent {
                        venue: VenueId::GateFutures,
                        symbol: btc,
                        seq,
                        timings: EventTimings::from_wire(
                            (i * step_ns - 20_000_000) as u64,
                            ts - 20_000_000,
                            0,
                        ),
                        payload: MarketEvent::Trade {
                            price: mid_e8,
                            qty: 2 * SCALE,
                            aggressor_side: if s1 >= 0.0 { Side::Bid } else { Side::Ask },
                            trade_id: seq,
                        },
                    })
                    .expect("write ooo trade");
                seq += 1;
            }
            mid_f *= 1.0 + (1.5 * s1 + 4.0 * rng.next_normal()) / 10_000.0;
        }
        writer.finish().expect("finish seg2");
    }

    let json_out = dir.path().join("override_report.json");
    let out = Command::new(mm_bin())
        .args([
            "signal-mine",
            "--input",
            seg_dir.to_str().unwrap(),
            "--target-venue",
            "gate-futures",
            "--symbol",
            "BTC-USDT",
            "--sample-ms",
            "250",
            "--horizons-ms",
            "250,5000",
            "--maker-fee-bps",
            "-0.5",
            "--taker-fee-bps",
            "4.0",
            "--max-samples",
            "320",
            "--json",
            "--out",
            json_out.to_str().unwrap(),
        ])
        .output()
        .expect("run mm signal-mine with overrides & warnings");

    assert!(
        out.status.success(),
        "mm signal-mine failed: stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("skipped 1/2 segment(s) lacking symbol 'BTC-USDT'"),
        "expected missing-symbol segment warning in stderr, got: {stderr}"
    );
    assert!(
        stderr.contains("sample cap hit"),
        "expected sample-cap warning in stderr, got: {stderr}"
    );
    assert!(
        stderr.contains("high out-of-order clamping"),
        "expected high OOO clamping warning in stderr, got: {stderr}"
    );
    assert!(
        stderr.contains("excluded horizon 5000ms"),
        "expected excluded-horizon warning in stderr, got: {stderr}"
    );

    let raw_json = std::fs::read_to_string(&json_out).expect("read override_report.json");
    let report: SignalMineReport = serde_json::from_str(&raw_json).expect("valid report JSON");
    assert_eq!(report.maker_fee_bps, -0.5);
    assert_eq!(report.taker_fee_bps, 4.0);
    assert_eq!(report.horizons_ms, vec![250]);
    assert_eq!(report.excluded_horizons.len(), 1);
    assert_eq!(report.excluded_horizons[0].horizon_ms, 5_000);
    assert!(report.diagnostics.ooo_clamped_events >= 70);
    assert!(report.diagnostics.dropped_samples_cap > 0);
}
