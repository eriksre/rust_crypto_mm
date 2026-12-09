//! Behavioral promises of the adaptive slow-shard churn policy (`ShardScoreboard`).

use std::time::{Duration, Instant};

use mm_ingest::{ShardChurnConfig, ShardScoreboard};

fn cfg() -> ShardChurnConfig {
    ShardChurnConfig {
        eval_interval: Duration::from_secs(60),
        cooldown: Duration::from_secs(120),
        min_contested: 500,
        max_loser_win_share: 0.15,
        min_loser_lag_p50: Duration::from_micros(250),
    }
}

/// `winner` beats `loser` `n` times by `lag_ns` in racing group 0.
fn races(board: &mut ShardScoreboard, winner: u8, loser: u8, n: u64, lag_ns: u64) {
    for _ in 0..n {
        board.record_contest(0, winner, loser, lag_ns);
    }
}

#[test]
fn a_socket_that_loses_nearly_every_race_by_a_material_lag_is_recycled_and_the_winner_kept() {
    let t0 = Instant::now();
    let mut board = ShardScoreboard::new(1, 2, t0);
    // conn 1 wins 95% of 1,000 races; conn 0 trails by 1 ms whenever it loses.
    races(&mut board, 1, 0, 950, 1_000_000);
    races(&mut board, 0, 1, 50, 100_000);

    let decisions = board.evaluate(&cfg(), t0 + Duration::from_secs(60));
    assert_eq!(decisions.len(), 1);
    let d = &decisions[0];
    assert_eq!((d.group, d.conn_id, d.top_conn_id), (0, 0, 1));
    assert_eq!(d.contested, 1_000);
    assert!((d.win_share - 0.05).abs() < 1e-9);
    assert!(
        (990_000..=1_010_000).contains(&d.loss_lag_p50_ns),
        "median loss lag ~1 ms, got {}",
        d.loss_lag_p50_ns
    );
    assert_eq!(board.churns_total(), 1);
}

#[test]
fn evenly_matched_or_photo_finish_shards_are_never_churned() {
    let t0 = Instant::now();
    let at = t0 + Duration::from_secs(60);

    // 50/50 split with large lags: neither socket is a persistent loser.
    let mut even = ShardScoreboard::new(1, 2, t0);
    races(&mut even, 0, 1, 500, 5_000_000);
    races(&mut even, 1, 0, 500, 5_000_000);
    assert!(even.evaluate(&cfg(), at).is_empty());

    // conn 0 loses 99% of races but only by 20 us: a near-equal shard, not a slow one.
    let mut photo = ShardScoreboard::new(1, 2, t0);
    races(&mut photo, 1, 0, 990, 20_000);
    races(&mut photo, 0, 1, 10, 20_000);
    assert!(photo.evaluate(&cfg(), at).is_empty());
    assert_eq!(photo.churns_total(), 0);
}

#[test]
fn with_several_trailing_sockets_only_the_worst_is_recycled_and_never_the_top_winner() {
    let t0 = Instant::now();
    let mut board = ShardScoreboard::new(1, 3, t0);
    // conn 2 is the fast shard. The dedup attributes every duplicate to the original winner,
    // so both trailing sockets record only losses (win share 0); the deeper lag decides.
    races(&mut board, 2, 0, 600, 400_000);
    races(&mut board, 2, 1, 600, 3_000_000);

    let decisions = board.evaluate(&cfg(), t0 + Duration::from_secs(60));
    assert_eq!(
        decisions.len(),
        1,
        "at most one churn per group per evaluation"
    );
    assert_eq!(decisions[0].conn_id, 1);
    assert_eq!(decisions[0].top_conn_id, 2);
}

#[test]
fn too_little_evidence_or_too_short_a_window_never_churns_and_keeps_accumulating() {
    let t0 = Instant::now();
    let mut board = ShardScoreboard::new(1, 2, t0);
    races(&mut board, 1, 0, 300, 2_000_000);

    // Window not yet one eval_interval old.
    assert!(
        board
            .evaluate(&cfg(), t0 + Duration::from_secs(30))
            .is_empty()
    );
    // Old enough, but only 300 of the required 500 contested races.
    assert!(
        board
            .evaluate(&cfg(), t0 + Duration::from_secs(60))
            .is_empty()
    );

    // The window kept its 300 races, so 200 more complete the evidence.
    races(&mut board, 1, 0, 200, 2_000_000);
    let decisions = board.evaluate(&cfg(), t0 + Duration::from_secs(120));
    assert_eq!(decisions.len(), 1);
    assert_eq!(decisions[0].contested, 500);
}

#[test]
fn cooldown_blocks_back_to_back_churns_in_the_same_group() {
    let t0 = Instant::now();
    let mut board = ShardScoreboard::new(1, 2, t0);
    races(&mut board, 1, 0, 1_000, 2_000_000);
    let first = t0 + Duration::from_secs(60);
    assert_eq!(board.evaluate(&cfg(), first).len(), 1);

    // The replacement socket also lands on a slow shard immediately.
    races(&mut board, 1, 0, 1_000, 2_000_000);
    assert!(
        board
            .evaluate(&cfg(), first + Duration::from_secs(119))
            .is_empty(),
        "second churn inside the 120 s cooldown"
    );
    // Cooldown over and the window (unreset by the blocked evaluation) still holds the evidence.
    assert_eq!(
        board
            .evaluate(&cfg(), first + Duration::from_secs(120))
            .len(),
        1
    );
    assert_eq!(board.churns_total(), 2);
}

#[test]
fn a_reconnect_in_the_group_discards_races_against_shards_that_no_longer_exist() {
    let t0 = Instant::now();
    let mut board = ShardScoreboard::new(1, 2, t0);
    races(&mut board, 1, 0, 1_000, 2_000_000);

    let reconnect = t0 + Duration::from_secs(50);
    board.on_group_reconnected(0, reconnect);
    assert!(
        board
            .evaluate(&cfg(), t0 + Duration::from_secs(60))
            .is_empty()
    );

    // Fresh evidence after the reconnect is judged on its own window.
    races(&mut board, 0, 1, 600, 900_000);
    let decisions = board.evaluate(&cfg(), reconnect + Duration::from_secs(60));
    assert_eq!(decisions.len(), 1);
    assert_eq!(decisions[0].conn_id, 1);
}

#[test]
fn racing_groups_are_judged_independently_and_single_socket_groups_never() {
    let t0 = Instant::now();
    let at = t0 + Duration::from_secs(60);

    let mut board = ShardScoreboard::new(2, 2, t0);
    for _ in 0..1_000 {
        board.record_contest(1, 0, 1, 2_000_000);
    }
    let decisions = board.evaluate(&cfg(), at);
    assert_eq!(decisions.len(), 1);
    assert_eq!((decisions[0].group, decisions[0].conn_id), (1, 1));

    let mut solo = ShardScoreboard::new(1, 1, t0);
    assert!(solo.evaluate(&cfg(), at).is_empty());
}

#[test]
fn invalid_thresholds_are_rejected() {
    let mut bad = cfg();
    bad.max_loser_win_share = 0.5;
    assert!(
        bad.validate().is_err(),
        "0.5 would let a 2-socket group nominate both"
    );
    let mut bad = cfg();
    bad.min_contested = 0;
    assert!(bad.validate().is_err());
    let mut bad = cfg();
    bad.eval_interval = Duration::ZERO;
    assert!(bad.validate().is_err());
    assert!(cfg().validate().is_ok());
    assert!(ShardChurnConfig::default().validate().is_ok());
}
