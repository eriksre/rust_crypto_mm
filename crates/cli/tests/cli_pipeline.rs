use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use mm_core::{
    EventTimings, MarketEvent, NormalizedEvent, SCALE, Side, SymbolId, SymbolRegistry, TickSink,
    VenueId,
};
use mm_metrics::{LeadLagMatrix, StageProfileReport};
use mm_recorder::{ArchiveHeader, CSV_HEADER, RecordSummary, TickWriter};
use mm_replay::{ReplayReport, StressSuiteReport};
use mm_risk::RiskLimits;

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path = std::env::temp_dir().join(format!("mm_cli_test_{label}_{pid}_{seq}"));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create temp test dir");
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

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root two levels above crates/cli")
        .to_path_buf()
}

fn mm_bin() -> &'static str {
    env!("CARGO_BIN_EXE_mm")
}

/// Generates a deterministic multi-venue `.mmtick.zst` recording where `BinanceFutures`
/// leads `GateFutures` by 200ms on `BTC-USDT`, including trades, dual-connection race winners,
/// realistic internal parse/dedup latencies, and a deliberate 800ms stall gap on `GateFutures`.
fn generate_synthetic_recording(archive_path: &Path) -> u64 {
    let registry =
        SymbolRegistry::from_symbols(&["BTC-USDT", "ETH-USDT"]).expect("valid canonical symbols");
    let btc = registry.get("BTC-USDT").expect("BTC-USDT id");

    let base_wall_ns: i64 = 1_796_800_000_000_000_000;
    let base_mono_ns: u64 = 10_000_000_000;
    let header = ArchiveHeader::from_registry(base_wall_ns, &registry);
    let mut writer = TickWriter::create(archive_path, &header, 3).expect("create TickWriter");

    // 120 steps at 100ms cadence (12 seconds) with deterministic oscillating price trend
    let steps: usize = 120;
    let step_ns: i64 = 100_000_000; // 100ms
    let base_mid_e8: i64 = 65_000 * SCALE;
    let mut leader_mids: Vec<i64> = Vec::with_capacity(steps);

    let mut cur_mid = base_mid_e8;
    for i in 0..steps {
        // Structured wave + impulse steps so lead-lag correlation and strategy triggers fire clearly.
        let delta_bps: i64 = match i % 20 {
            0..=4 => 4,
            5..=9 => -3,
            10..=14 => 5,
            _ => -4,
        };
        cur_mid += (base_mid_e8 / 10_000) * delta_bps;
        leader_mids.push(cur_mid);
    }

    let mut events_written = 0u64;
    let mut seq_gate = 1u64;
    let half_spread_e8: i64 = (base_mid_e8 / 10_000) * 2; // 2 bps half spread

    for (i, &lead_mid) in leader_mids.iter().enumerate() {
        let offset_ns = (i as i64) * step_ns;
        let wire_wall = base_wall_ns + offset_ns;
        let wire_mono = base_mono_ns + (offset_ns as u64);

        // BinanceFutures (leader) BBO — alternating winner conn 0 and 1
        let lead_ev = NormalizedEvent {
            venue: VenueId::BinanceFutures,
            symbol: btc,
            seq: (i as u64) + 1,
            timings: EventTimings {
                exchange_ts_ns: wire_wall - 2_500_000, // +2.5ms transit
                wire_recv_mono_ns: wire_mono,
                wire_recv_wall_ns: wire_wall,
                parsed_mono_ns: wire_mono + 4_000, // 4us parse
                deduped_mono_ns: wire_mono + 5_500, // 1.5us dedup
                winner_conn_id: (i % 2) as u8,
            },
            payload: MarketEvent::Bbo {
                bid_px: lead_mid - half_spread_e8,
                bid_qty: 2 * SCALE,
                ask_px: lead_mid + half_spread_e8,
                ask_qty: 2 * SCALE,
            },
        };
        writer.write_event(&lead_ev).expect("write leader bbo");
        events_written += 1;

        // GateFutures (follower) lags BinanceFutures by 2 steps (200ms).
        // Introduce an intentional 800ms silence gap around i in 52..59 to verify stall counting.
        if !(52..59).contains(&i) {
            let lagged_mid = if i >= 2 {
                leader_mids[i - 2]
            } else {
                leader_mids[0]
            };
            let gate_wall = wire_wall + 1_000_000;
            let gate_mono = wire_mono + 1_000_000;

            let gate_bbo = NormalizedEvent {
                venue: VenueId::GateFutures,
                symbol: btc,
                seq: seq_gate,
                timings: EventTimings {
                    exchange_ts_ns: gate_wall - 6_000_000, // +6ms transit
                    wire_recv_mono_ns: gate_mono,
                    wire_recv_wall_ns: gate_wall,
                    parsed_mono_ns: gate_mono + 6_500,
                    deduped_mono_ns: gate_mono + 8_000,
                    winner_conn_id: ((i + 1) % 2) as u8,
                },
                payload: MarketEvent::Bbo {
                    bid_px: lagged_mid - half_spread_e8 * 2,
                    bid_qty: 3 * SCALE,
                    ask_px: lagged_mid + half_spread_e8 * 2,
                    ask_qty: 3 * SCALE,
                },
            };
            seq_gate += 1;
            writer.write_event(&gate_bbo).expect("write gate bbo");
            events_written += 1;

            // Emit periodic trade on GateFutures to exercise trade export & passive fills
            if i % 3 == 0 {
                let trade_side = if i % 6 == 0 { Side::Bid } else { Side::Ask };
                let trade_px = match trade_side {
                    Side::Bid => lagged_mid + half_spread_e8 * 4,
                    Side::Ask => lagged_mid - half_spread_e8 * 4,
                };
                let gate_trade = NormalizedEvent {
                    venue: VenueId::GateFutures,
                    symbol: btc,
                    seq: seq_gate,
                    timings: EventTimings {
                        exchange_ts_ns: gate_wall - 5_000_000,
                        wire_recv_mono_ns: gate_mono + 50_000,
                        wire_recv_wall_ns: gate_wall + 50_000,
                        parsed_mono_ns: gate_mono + 55_000,
                        deduped_mono_ns: gate_mono + 57_000,
                        winner_conn_id: 0,
                    },
                    payload: MarketEvent::Trade {
                        price: trade_px,
                        qty: SCALE / 2,
                        aggressor_side: trade_side,
                        trade_id: seq_gate,
                    },
                };
                seq_gate += 1;
                writer.write_event(&gate_trade).expect("write gate trade");
                events_written += 1;
            }
        }
    }

    let finished = writer.finish().expect("finalize synthetic recording");
    assert_eq!(finished, events_written);
    events_written
}

#[test]
fn risk_example_yaml_loads_and_validates() {
    let risk_path = repo_root().join("config/risk.example.yaml");
    let limits = RiskLimits::from_yaml_file(&risk_path)
        .unwrap_or_else(|e| panic!("failed to load {}: {e}", risk_path.display()));

    assert!(limits.max_order_notional_e8 > 0);
    assert!(limits.max_order_notional_e8 <= limits.max_symbol_position_notional_e8);
    assert!(limits.max_symbol_position_notional_e8 <= limits.max_portfolio_gross_notional_e8);
    assert!(limits.max_daily_loss_e8 > 0);
    assert!(limits.max_orders_per_window > 0);
    assert!(limits.max_price_deviation_bps > 0);
}

#[test]
fn venues_command_lists_every_implemented_venue() {
    let out = Command::new(mm_bin())
        .args(["venues", "--json"])
        .output()
        .expect("run `mm venues --json`");
    assert!(
        out.status.success(),
        "mm venues --json failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let rows: Vec<serde_json::Value> =
        serde_json::from_slice(&out.stdout).expect("valid JSON from mm venues");
    assert_eq!(rows.len(), VenueId::COUNT);
    assert!(rows.iter().all(|r| r["adapter_wired"] == true));
    let leaders = rows.iter().filter(|r| r["category"] == "leader").count();
    let long_tail = rows.iter().filter(|r| r["category"] == "long-tail").count();
    let signal_only = rows.iter().filter(|r| r["category"] == "signal-only").count();
    assert_eq!(leaders + long_tail + signal_only, VenueId::COUNT);
    assert!(leaders > 0 && long_tail > 0);

    // KRW spot and the bank FX/metals feed are public reference feeds, never execution venues.
    for name in ["upbit-spot", "bithumb-spot", "swissquote-ecn"] {
        let row = rows
            .iter()
            .find(|r| r["venue"] == name)
            .unwrap_or_else(|| panic!("`mm venues` is missing {name}"));
        assert_eq!(row["category"], "signal-only", "{name}");
    }

    // Tokyo same-AZ perp DEXs (M-012) are listed as live long-tail venues.
    for name in ["aevo", "extended"] {
        let row = rows
            .iter()
            .find(|r| r["venue"] == name)
            .unwrap_or_else(|| panic!("`mm venues` is missing {name}"));
        assert_eq!(row["category"], "long-tail", "{name}");
        assert_eq!(row["adapter_wired"], true, "{name}");
        let maker = row["maker_bps"].as_f64().unwrap();
        let taker = row["taker_bps"].as_f64().unwrap();
        assert!(maker >= 0.0 && maker <= taker, "{name}: maker {maker} taker {taker}");
    }
}

#[test]
fn offline_cli_pipeline_end_to_end() {
    let dir = TempDir::new("pipeline");
    let archive_path = dir.path().join("ticks_synthetic.mmtick.zst");
    let expected_events = generate_synthetic_recording(&archive_path);
    let risk_cfg = repo_root().join("config/risk.example.yaml");

    // 1. `mm inspect --input <file> --json`
    let inspect_out = Command::new(mm_bin())
        .args([
            "inspect",
            "--input",
            archive_path.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run mm inspect");
    assert!(
        inspect_out.status.success(),
        "mm inspect failed: {}",
        String::from_utf8_lossy(&inspect_out.stderr)
    );
    let summary: RecordSummary =
        serde_json::from_slice(&inspect_out.stdout).expect("parse RecordSummary JSON");
    assert_eq!(summary.segments, 1);
    assert_eq!(summary.total_events, expected_events);
    assert!(summary.compression_ratio > 1.0);
    assert!(summary.events_by_venue.contains_key("binance-futures"));
    assert!(summary.events_by_venue.contains_key("gate-futures"));
    assert_eq!(summary.events_by_symbol.get("BTC-USDT"), Some(&expected_events));

    // 2. `mm export --format csv` and `--format ndjson`
    let csv_path = dir.path().join("out.csv");
    let export_csv = Command::new(mm_bin())
        .args([
            "export",
            "--input",
            archive_path.to_str().unwrap(),
            "--format",
            "csv",
            "--out",
            csv_path.to_str().unwrap(),
        ])
        .output()
        .expect("run mm export csv");
    assert!(
        export_csv.status.success(),
        "mm export csv failed: {}",
        String::from_utf8_lossy(&export_csv.stderr)
    );
    let csv_contents = std::fs::read_to_string(&csv_path).expect("read exported csv");
    let csv_lines: Vec<&str> = csv_contents.lines().collect();
    assert_eq!(csv_lines[0], CSV_HEADER);
    assert_eq!(csv_lines.len() as u64, expected_events + 1);

    let ndjson_path = dir.path().join("out.ndjson");
    let export_ndjson = Command::new(mm_bin())
        .args([
            "export",
            "--input",
            archive_path.to_str().unwrap(),
            "--format",
            "ndjson",
            "--out",
            ndjson_path.to_str().unwrap(),
        ])
        .output()
        .expect("run mm export ndjson");
    assert!(
        export_ndjson.status.success(),
        "mm export ndjson failed: {}",
        String::from_utf8_lossy(&export_ndjson.stderr)
    );
    let ndjson_contents = std::fs::read_to_string(&ndjson_path).expect("read exported ndjson");
    let ndjson_lines: Vec<&str> = ndjson_contents.lines().collect();
    assert_eq!(ndjson_lines.len() as u64, expected_events);
    let first_row: serde_json::Value =
        serde_json::from_str(ndjson_lines[0]).expect("valid NDJSON line");
    assert_eq!(first_row["symbol"], "BTC-USDT");

    // 3. `mm profile --input <dir> --stall-ms 500 --json` (also verifies directory streaming)
    let profile_out = Command::new(mm_bin())
        .args([
            "profile",
            "--input",
            dir.path().to_str().unwrap(),
            "--stall-ms",
            "500",
            "--json",
        ])
        .output()
        .expect("run mm profile");
    assert!(
        profile_out.status.success(),
        "mm profile failed: {}",
        String::from_utf8_lossy(&profile_out.stderr)
    );
    let profile: StageProfileReport =
        serde_json::from_slice(&profile_out.stdout).expect("parse StageProfileReport JSON");
    assert_eq!(profile.total_events, expected_events);
    let binance_prof = profile
        .venue(VenueId::BinanceFutures)
        .expect("binance-futures profile");
    assert_eq!(binance_prof.winner_connections.len(), 2);
    assert_eq!(binance_prof.stall_count, 0);
    let gate_prof = profile
        .venue(VenueId::GateFutures)
        .expect("gate-futures profile");
    assert!(
        gate_prof.stall_count >= 1,
        "expected deliberate 800ms gap on gate-futures to register >=1 stall at 500ms threshold"
    );

    // 4. `mm lead-lag --input <file> --symbol BTC-USDT --step-ms 100 --json`
    let ll_out = Command::new(mm_bin())
        .args([
            "lead-lag",
            "--input",
            archive_path.to_str().unwrap(),
            "--symbol",
            "BTC-USDT",
            "--step-ms",
            "100",
            "--json",
        ])
        .output()
        .expect("run mm lead-lag");
    assert!(
        ll_out.status.success(),
        "mm lead-lag failed: {}",
        String::from_utf8_lossy(&ll_out.stderr)
    );
    let matrix: LeadLagMatrix =
        serde_json::from_slice(&ll_out.stdout).expect("parse LeadLagMatrix JSON");
    assert_eq!(matrix.symbol, SymbolId(0));
    let top_leader = matrix.leader().expect("leaderboard non-empty");
    assert_eq!(top_leader.venue, VenueId::BinanceFutures);
    let pair = matrix
        .pair(VenueId::BinanceFutures, VenueId::GateFutures)
        .expect("binance -> gate pair");
    assert!(
        pair.peak_lag_ms > 0,
        "expected binance-futures to lead gate-futures with positive peak_lag_ms, got {}",
        pair.peak_lag_ms
    );

    // 5. `mm replay` single run (with config/risk.example.yaml)
    let replay_single = Command::new(mm_bin())
        .args([
            "replay",
            "--input",
            archive_path.to_str().unwrap(),
            "--venue",
            "gate-futures",
            "--symbol",
            "BTC-USDT",
            "--strategy",
            "lead-lag-maker",
            "--fill-model",
            "pessimistic",
            "--submit-ms",
            "15",
            "--cancel-ms",
            "15",
            "--risk-config",
            risk_cfg.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run mm replay single");
    assert!(
        replay_single.status.success(),
        "mm replay failed: {}",
        String::from_utf8_lossy(&replay_single.stderr)
    );
    let single_report: ReplayReport =
        serde_json::from_slice(&replay_single.stdout).expect("parse ReplayReport JSON");
    assert_eq!(single_report.strategy_name, "lead-lag-maker");
    assert_eq!(single_report.stats.events_processed, expected_events);

    // 6. `mm replay --stress` (4-scenario stress suite + PromotionVerdict)
    let replay_stress = Command::new(mm_bin())
        .args([
            "replay",
            "--input",
            dir.path().to_str().unwrap(),
            "--venue",
            "gate-futures",
            "--symbol",
            "BTC-USDT",
            "--strategy",
            "lead-lag-maker",
            "--fill-model",
            "pessimistic",
            "--submit-ms",
            "15",
            "--cancel-ms",
            "15",
            "--risk-config",
            risk_cfg.to_str().unwrap(),
            "--stress",
            "--json",
        ])
        .output()
        .expect("run mm replay --stress");
    assert!(
        replay_stress.status.success(),
        "mm replay --stress failed: {}",
        String::from_utf8_lossy(&replay_stress.stderr)
    );
    let suite: StressSuiteReport =
        serde_json::from_slice(&replay_stress.stdout).expect("parse StressSuiteReport JSON");
    assert_eq!(suite.strategy_name, "lead-lag-maker");
    assert_eq!(suite.baseline.stats.events_processed, expected_events);
    assert_eq!(suite.fee_2x.stats.events_processed, expected_events);
    assert_eq!(suite.latency_50ms.stats.events_processed, expected_events);
    assert_eq!(suite.combined.stats.events_processed, expected_events);
    assert!(suite.fee_2x.config.fee_multiplier > suite.baseline.config.fee_multiplier);
    assert!(
        suite.latency_50ms.config.latency.submit_latency_ns
            > suite.baseline.config.latency.submit_latency_ns
    );
}

#[test]
fn ship_r2_fails_loudly_without_env_credentials() {
    let dir = TempDir::new("ship_env");
    let out = Command::new(mm_bin())
        .args(["ship-r2", "--dir", dir.path().to_str().unwrap()])
        .env_remove("R2_ACCOUNT_ID")
        .env_remove("R2_ACCESS_KEY_ID")
        .env_remove("R2_SECRET_ACCESS_KEY")
        .env_remove("R2_BUCKET")
        .output()
        .expect("run mm ship-r2 without env vars");
    assert!(
        !out.status.success(),
        "mm ship-r2 must fail loudly when R2 env vars are missing"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("R2_ACCOUNT_ID") || stderr.contains("R2 configuration"),
        "expected missing env var guidance in stderr, got: {stderr}"
    );
}

/// Runs `mm lead-lag --json` on `archive` with `extra` flags; fails the test unless it succeeds.
fn lead_lag_json(archive: &Path, extra: &[&str]) -> serde_json::Value {
    let out = Command::new(mm_bin())
        .args(["lead-lag", "--input"])
        .arg(archive)
        .args(["--symbol", "BTC-USDT", "--step-ms", "100", "--json"])
        .args(extra)
        .output()
        .expect("run mm lead-lag");
    assert!(
        out.status.success(),
        "mm lead-lag {extra:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).expect("lead-lag --json is JSON")
}

#[test]
fn lead_lag_json_says_when_and_where_max_samples_truncated_the_input() {
    let dir = TempDir::new("lead_lag_truncation");
    let archive = dir.path().join("ticks.mmtick.zst");
    generate_synthetic_recording(&archive);

    let full = lead_lag_json(&archive, &[]);
    assert_eq!(full["truncated"], false, "{full}");
    assert_eq!(full["dropped_samples"], 0);
    assert_eq!(full["max_samples_per_venue"], 500_000);
    assert_eq!(full["truncated_venues"], serde_json::json!([]));
    // The matrix fields stay at the top level for existing readers.
    let matrix: LeadLagMatrix = serde_json::from_value(full).expect("still a LeadLagMatrix");
    assert_eq!(matrix.leader().unwrap().venue, VenueId::BinanceFutures);

    // Binance publishes 120 BBO mids; a 50-sample cap keeps the first 50.
    let capped = lead_lag_json(&archive, &["--max-samples", "50"]);
    assert_eq!(capped["truncated"], true, "{capped}");
    assert_eq!(capped["max_samples_per_venue"], 50);
    let venues = capped["truncated_venues"].as_array().unwrap();
    let dropped_for = |venue: &str| {
        venues
            .iter()
            .find(|v| v["venue"] == venue)
            .and_then(|v| v["dropped_samples"].as_u64())
    };
    assert_eq!(dropped_for("BinanceFutures"), Some(70), "{capped}");
    assert!(
        dropped_for("GateFutures").is_some_and(|d| d > 0),
        "{capped}"
    );
    let per_venue_total: u64 = venues
        .iter()
        .map(|v| v["dropped_samples"].as_u64().unwrap())
        .sum();
    assert_eq!(capped["dropped_samples"].as_u64(), Some(per_venue_total));

    let zero = Command::new(mm_bin())
        .args(["lead-lag", "--input"])
        .arg(&archive)
        .args(["--symbol", "BTC-USDT", "--max-samples", "0"])
        .output()
        .expect("run mm lead-lag");
    assert!(!zero.status.success(), "--max-samples 0 must be refused");
}

#[test]
fn cli_signal_mine_exports_model_with_dsr_and_replay_consumes_it_deterministically() {
    let dir = TempDir::new("signal_model_cli");
    let archive_path = dir.path().join("stacked_cli.mmtick.zst");
    let model_path = dir.path().join("stacked_model.json");

    // Generate a 60s deterministic multi-venue archive with leader + target + trades.
    let registry = SymbolRegistry::from_symbols(&["BTC-USDT"]).expect("valid symbol");
    let btc = registry.get("BTC-USDT").expect("btc id");
    let base_wall_ns: i64 = 1_796_800_000_000_000_000;
    let base_mono_ns: u64 = 10_000_000_000;
    let header = ArchiveHeader::from_registry(base_wall_ns, &registry);
    let mut writer = TickWriter::create(&archive_path, &header, 3).expect("TickWriter");

    let steps = 240usize; // 60s at 250ms
    let step_ns: i64 = 250_000_000;
    let mut mid = 65_000 * SCALE;
    let mut prev_mid = mid;
    for (seq, i) in (1u64..).zip(0..steps) {
        let delta_bps: i64 = match i % 12 {
            0..=2 => 3,
            3..=5 => -2,
            6..=8 => 4,
            _ => -3,
        };
        let next_mid = mid + (65_000 * SCALE / 10_000) * delta_bps;
        let off = (i as i64) * step_ns;
        let w = base_wall_ns + off;
        let m = base_mono_ns + off as u64;
        let hs = (65_000 * SCALE / 10_000) * 2;
        let obi_shift = if next_mid > prev_mid { 2 * SCALE } else { -2 * SCALE };

        writer
            .write_event(&NormalizedEvent {
                venue: VenueId::BinanceFutures,
                symbol: btc,
                seq,
                timings: EventTimings::from_wire(m, w, 0),
                payload: MarketEvent::Bbo {
                    bid_px: next_mid - hs,
                    bid_qty: 5 * SCALE,
                    ask_px: next_mid + hs,
                    ask_qty: 5 * SCALE,
                },
            })
            .unwrap();
        writer
            .write_event(&NormalizedEvent {
                venue: VenueId::GateFutures,
                symbol: btc,
                seq,
                timings: EventTimings::from_wire(m + 2_000_000, w + 2_000_000, 0),
                payload: MarketEvent::Bbo {
                    bid_px: prev_mid - hs,
                    bid_qty: 5 * SCALE + obi_shift,
                    ask_px: prev_mid + hs,
                    ask_qty: 5 * SCALE - obi_shift,
                },
            })
            .unwrap();
        let side = if i % 2 == 0 { Side::Bid } else { Side::Ask };
        let tpx = if side == Side::Bid {
            prev_mid + hs * 3
        } else {
            prev_mid - hs * 3
        };
        writer
            .write_event(&NormalizedEvent {
                venue: VenueId::GateFutures,
                symbol: btc,
                seq: seq + 10_000,
                timings: EventTimings::from_wire(m + 10_000_000, w + 10_000_000, 0),
                payload: MarketEvent::Trade {
                    price: tpx,
                    qty: 2 * SCALE,
                    aggressor_side: side,
                    trade_id: seq,
                },
            })
            .unwrap();
        prev_mid = mid;
        mid = next_mid;
    }
    writer.finish().expect("finish archive");

    // 1. Run `mm signal-mine` with `--ledger-trials 25 --model-out <path> --json`
    let mine = Command::new(mm_bin())
        .args([
            "signal-mine",
            "--input",
            archive_path.to_str().unwrap(),
            "--target-venue",
            "gate-futures",
            "--symbol",
            "BTC-USDT",
            "--sample-ms",
            "250",
            "--horizons-ms",
            "250,500",
            "--embargo-ms",
            "1000",
            "--ledger-trials",
            "25",
            "--model-out",
            model_path.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run mm signal-mine");
    assert!(
        mine.status.success(),
        "mm signal-mine failed: {}",
        String::from_utf8_lossy(&mine.stderr)
    );
    let mine_report: mm_pricing::SignalMineReport =
        serde_json::from_slice(&mine.stdout).expect("parse SignalMineReport JSON");
    assert_eq!(mine_report.ledger_trials, 25);
    assert_eq!(mine_report.verdict.ledger_trials, 25);
    assert!(mine_report.verdict.psr_prob.is_some());
    assert!(mine_report.verdict.deflated_sharpe.is_some());

    let artifact =
        mm_pricing::SignalModelArtifact::from_json_file(&model_path).expect("load exported model");
    assert_eq!(artifact.target_venue, VenueId::GateFutures);
    assert_eq!(artifact.symbol, "BTC-USDT");
    assert_eq!(artifact.provenance.ledger_trials, 25);
    assert!(artifact.provenance.dataset_index_sha256.is_some());

    // 2. Run `mm replay --strategy stacked-signal-maker --model <path> --json`
    let replay = Command::new(mm_bin())
        .args([
            "replay",
            "--input",
            archive_path.to_str().unwrap(),
            "--venue",
            "gate-futures",
            "--symbol",
            "BTC-USDT",
            "--strategy",
            "stacked-signal-maker",
            "--model",
            model_path.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run mm replay stacked-signal-maker");
    assert!(
        replay.status.success(),
        "mm replay stacked-signal-maker failed: {}",
        String::from_utf8_lossy(&replay.stderr)
    );
    let rep: ReplayReport = serde_json::from_slice(&replay.stdout).expect("parse ReplayReport");
    assert_eq!(rep.strategy_name, "stacked-signal-maker");
    assert!(!rep.fills.is_empty(), "expected stacked-signal-maker fills");

    // 3. Fail-closed CLI check: missing --model for stacked-signal-maker must exit non-zero.
    let missing_model = Command::new(mm_bin())
        .args([
            "replay",
            "--input",
            archive_path.to_str().unwrap(),
            "--venue",
            "gate-futures",
            "--symbol",
            "BTC-USDT",
            "--strategy",
            "stacked-signal-maker",
        ])
        .output()
        .expect("run mm replay without --model");
    assert!(!missing_model.status.success());
    assert!(
        String::from_utf8_lossy(&missing_model.stderr).contains("--model"),
        "stderr must mention --model"
    );

    // 4. Fail-closed CLI check: --ledger-trials 0 must exit non-zero.
    let zero_trials = Command::new(mm_bin())
        .args([
            "signal-mine",
            "--input",
            archive_path.to_str().unwrap(),
            "--target-venue",
            "gate-futures",
            "--symbol",
            "BTC-USDT",
            "--ledger-trials",
            "0",
        ])
        .output()
        .expect("run mm signal-mine --ledger-trials 0");
    assert!(!zero_trials.status.success());

    // 5. Fail-closed CLI check: `mm shadow` with a funding-dependent model targeting a venue
    //    without live MarkFunding support (`paradex`) must exit non-zero before opening sockets.
    let funding_model_path = dir.path().join("paradex_funding_model.json");
    let funding_artifact = mm_pricing::SignalModelArtifact {
        schema_version: mm_pricing::SIGNAL_MODEL_SCHEMA_VERSION,
        target_venue: VenueId::Paradex,
        symbol: "BTC-USDT".to_string(),
        primary_horizon_ms: 500,
        sample_ms: 250,
        ensemble_kind: mm_pricing::EnsembleKind::Ridge,
        chosen_lambda: 1.0,
        intercept: 0.0,
        include_intercept_in_signal: false,
        features: vec![mm_pricing::ModelFeatureSpec {
            name: "funding_rate_bps".to_string(),
            mean: 0.0,
            std: 1.0,
            weight: 0.5,
        }],
        feature_config: mm_pricing::SignalFeatureConfig::for_target(VenueId::Paradex),
        required_streams: mm_pricing::RequiredStreams { funding: true },
        regime_gates: None,
        provenance: mm_pricing::ModelProvenance {
            git_sha: None,
            dataset_index_sha256: None,
            oos_ic: None,
            deflated_sharpe: None,
            psr_prob: None,
            ledger_trials: 1,
            train_samples: 100,
            val_samples: 50,
            test_samples: 50,
        },
    };
    funding_artifact
        .write_json_file(&funding_model_path)
        .expect("write funding model JSON");

    let shadow_reject = Command::new(mm_bin())
        .args([
            "shadow",
            "--venues",
            "paradex",
            "--target-venue",
            "paradex",
            "--symbol",
            "BTC-USDT",
            "--strategy",
            "stacked-signal-maker",
            "--model",
            funding_model_path.to_str().unwrap(),
            "--seconds",
            "1",
        ])
        .output()
        .expect("run mm shadow with unsupported funding venue");
    assert!(!shadow_reject.status.success());
    let stderr = String::from_utf8_lossy(&shadow_reject.stderr);
    assert!(
        stderr.contains("MarkFunding"),
        "mm shadow must fail closed with MarkFunding error, got stderr={stderr}"
    );
}
