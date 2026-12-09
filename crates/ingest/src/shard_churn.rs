//! Adaptive load-balancer shard churn ("connection lottery hunter") for [`crate::MultiConnRacer`].
//!
//! `M-011` measured two sockets on the *same* `fstream.binance.com` IP landing on backend shards
//! with a 40× win-rate gap (27.9% vs 0.7%). A racing group therefore keeps score per connection
//! and, once per epoch, reconnects only the connection that trails the group's best by a wide
//! margin, so the lottery is redrawn for the loser while the proven winner keeps its socket.
//!
//! Scoring is pairwise: every duplicate a connection delivers after another connection already won
//! that frame counts one loss for it and one win for the winner. With two connections a
//! connection's win rate is exactly `M-011`'s share of contested frames won. A sequenced update
//! that arrives after another connection already superseded it (trailing beyond the dedup seen
//! window, `DedupOutcome::Stale`) also counts as a loss, so the slowest shards stay visible.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use mm_core::VenueId;
use parking_lot::Mutex;
use tokio::sync::watch;
use tokio::time::{MissedTickBehavior, interval_at};
use tracing::info;

use crate::dedup::PacketDeduplicator;

/// Adaptive slow-shard churn settings for [`crate::RacerConfig::shard_churn`].
#[derive(Debug, Clone)]
pub struct ShardChurnConfig {
    /// Length of one scoring epoch. Each venue churns at most one connection per epoch, and every
    /// epoch starts from zeroed scores, so this is also the per-venue churn cooldown.
    pub interval: Duration,
    /// Contested deliveries (wins + losses) that both the best and the slowest connection need
    /// within one epoch before they are compared.
    pub min_contested: u64,
    /// The slowest connection is churned when its win rate is below `loser_ratio` × the best
    /// connection's win rate (`0 < loser_ratio < 1`).
    pub loser_ratio: f64,
}

impl Default for ShardChurnConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(120),
            min_contested: 200,
            loser_ratio: 0.35,
        }
    }
}

impl ShardChurnConfig {
    pub(crate) fn validate(&self) -> Result<(), String> {
        if self.interval.is_zero() {
            return Err("shard_churn.interval must be > 0".to_string());
        }
        if self.min_contested == 0 {
            return Err("shard_churn.min_contested must be > 0".to_string());
        }
        if !(self.loser_ratio > 0.0 && self.loser_ratio < 1.0) {
            return Err(format!(
                "shard_churn.loser_ratio must be in (0, 1), got {}",
                self.loser_ratio
            ));
        }
        Ok(())
    }
}

struct ConnSlot {
    connected: AtomicBool,
    /// Bumped to ask this connection's task to close its socket and reconnect.
    churn_tx: watch::Sender<u64>,
}

/// Lock-free race score for one racing group (one URL × `conns_per_venue` sockets).
///
/// Contests are kept pairwise (`winner × loser`), so a reconnect forgets exactly the contests
/// its old socket took part in. Per-connection totals would leave a surviving socket carrying the
/// losses it took against a dead fast socket into the next comparison, against that socket's
/// slower replacement.
pub(crate) struct ShardGroup {
    conns: usize,
    /// `contests[winner * conns + loser]`: frames `loser` delivered after `winner` delivered them,
    /// this epoch.
    contests: Box<[AtomicU64]>,
    slots: Box<[ConnSlot]>,
}

impl ShardGroup {
    pub(crate) fn new(conns: u8) -> Self {
        let conns = conns as usize;
        let contests = (0..conns * conns).map(|_| AtomicU64::new(0)).collect();
        let slots = (0..conns)
            .map(|_| ConnSlot {
                connected: AtomicBool::new(false),
                churn_tx: watch::channel(0).0,
            })
            .collect();
        Self {
            conns,
            contests,
            slots,
        }
    }

    pub(crate) fn churn_receiver(&self, conn_id: u8) -> watch::Receiver<u64> {
        self.slots[conn_id as usize].churn_tx.subscribe()
    }

    /// Hot path: `loser` delivered a frame that `winner` had already delivered.
    #[inline]
    pub(crate) fn record_contest(&self, winner: u8, loser: u8) {
        let (winner, loser) = (winner as usize, loser as usize);
        debug_assert!(winner < self.conns && loser < self.conns);
        self.contests[winner * self.conns + loser].fetch_add(1, Ordering::Relaxed);
    }

    /// A fresh socket is a fresh shard draw: every contest it took part in is forgotten, on both
    /// sides, while contests between the other connections keep counting.
    pub(crate) fn mark_connected(&self, conn_id: u8) {
        let conn = conn_id as usize;
        for other in 0..self.conns {
            self.contests[conn * self.conns + other].store(0, Ordering::Relaxed);
            self.contests[other * self.conns + conn].store(0, Ordering::Relaxed);
        }
        self.slots[conn].connected.store(true, Ordering::Release);
    }

    pub(crate) fn mark_disconnected(&self, conn_id: u8) {
        self.slots[conn_id as usize]
            .connected
            .store(false, Ordering::Release);
    }

    /// Reads and zeroes every contest, starting a new epoch.
    fn take_epoch(&self) -> Vec<ConnEpoch> {
        let n = self.conns;
        let mut epoch: Vec<ConnEpoch> = self
            .slots
            .iter()
            .map(|s| ConnEpoch {
                wins: 0,
                losses: 0,
                connected: s.connected.load(Ordering::Acquire),
            })
            .collect();
        for winner in 0..n {
            for loser in 0..n {
                let won = self.contests[winner * n + loser].swap(0, Ordering::Relaxed);
                if epoch[winner].connected && epoch[loser].connected {
                    epoch[winner].wins += won;
                    epoch[loser].losses += won;
                }
            }
        }
        epoch
    }

    fn request_churn(&self, conn_id: u8) {
        self.slots[conn_id as usize]
            .churn_tx
            .send_modify(|generation| *generation += 1);
    }
}

/// One connection's score over a finished epoch.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct ConnEpoch {
    pub wins: u64,
    pub losses: u64,
    pub connected: bool,
}

impl ConnEpoch {
    fn contested(&self) -> u64 {
        self.wins + self.losses
    }

    fn win_rate(&self) -> f64 {
        self.wins as f64 / self.contested() as f64
    }
}

/// Which connection to churn, and the evidence for it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct ChurnDecision {
    pub loser: u8,
    pub winner: u8,
    pub loser_win_rate: f64,
    pub winner_win_rate: f64,
    /// The loser's contested deliveries (the denominator of `loser_win_rate`).
    pub contested_samples: u64,
}

/// Picks the slowest connection to churn, if one trails the best by more than `loser_ratio`.
///
/// Only connections that are up right now and have `min_contested` deliveries this epoch are
/// compared, so a group with a single live connection never churns, and the best connection is
/// by construction live when the loser is dropped.
pub(crate) fn pick_slow_shard(
    epoch: &[ConnEpoch],
    cfg: &ShardChurnConfig,
) -> Option<ChurnDecision> {
    let mut eligible = epoch
        .iter()
        .enumerate()
        .filter(|(_, c)| c.connected && c.contested() >= cfg.min_contested);
    let first = eligible.next()?;
    let (mut best, mut worst) = (first, first);
    for cand in eligible {
        if cand.1.win_rate() > best.1.win_rate() {
            best = cand;
        }
        if cand.1.win_rate() < worst.1.win_rate() {
            worst = cand;
        }
    }
    if best.0 == worst.0 {
        return None;
    }
    let (winner_win_rate, loser_win_rate) = (best.1.win_rate(), worst.1.win_rate());
    if loser_win_rate >= cfg.loser_ratio * winner_win_rate {
        return None;
    }
    Some(ChurnDecision {
        loser: worst.0 as u8,
        winner: best.0 as u8,
        loser_win_rate,
        winner_win_rate,
        contested_samples: worst.1.contested(),
    })
}

/// Scores every racing group of one venue once per epoch and churns at most one connection: the
/// most lopsided loser across the venue's groups.
pub(crate) async fn run_shard_churn_supervisor(
    venue: VenueId,
    groups: Vec<Arc<ShardGroup>>,
    cfg: ShardChurnConfig,
    dedup: Arc<Mutex<PacketDeduplicator>>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut tick = interval_at(tokio::time::Instant::now() + cfg.interval, cfg.interval);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            res = shutdown_rx.changed() => {
                // `Err`: the racer handle is gone without a shutdown signal. Returning (rather than
                // re-polling a closed channel, which resolves immediately) keeps this from spinning.
                if res.is_err() || *shutdown_rx.borrow() {
                    return;
                }
                // A non-shutdown value change is not an epoch boundary.
                continue;
            }
        }

        let mut chosen: Option<(usize, ChurnDecision)> = None;
        for (url_idx, group) in groups.iter().enumerate() {
            let Some(decision) = pick_slow_shard(&group.take_epoch(), &cfg) else {
                continue;
            };
            let gap = decision.loser_win_rate / decision.winner_win_rate;
            let more_lopsided = chosen
                .as_ref()
                .is_none_or(|(_, c)| gap < c.loser_win_rate / c.winner_win_rate);
            if more_lopsided {
                chosen = Some((url_idx, decision));
            }
        }
        let Some((url_idx, d)) = chosen else {
            continue;
        };

        dedup.lock().record_shard_churn(venue);
        info!(
            venue = %venue,
            url_idx,
            churned_conn_id = d.loser,
            winner_conn_id = d.winner,
            loser_win_rate = d.loser_win_rate,
            winner_win_rate = d.winner_win_rate,
            contested_samples = d.contested_samples,
            "shard churn: reconnecting slow load-balancer shard"
        );
        groups[url_idx].request_churn(d.loser);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn up(wins: u64, losses: u64) -> ConnEpoch {
        ConnEpoch {
            wins,
            losses,
            connected: true,
        }
    }

    fn cfg() -> ShardChurnConfig {
        ShardChurnConfig {
            min_contested: 100,
            ..ShardChurnConfig::default()
        }
    }

    #[test]
    fn churns_the_trailing_connection_and_never_the_winner() {
        // M-011-shaped split: conn 1 wins 10% of 1,000 contested frames.
        let d =
            pick_slow_shard(&[up(900, 100), up(100, 900)], &cfg()).expect("lopsided split churns");
        assert_eq!((d.loser, d.winner, d.contested_samples), (1, 0, 1_000));
        assert!((d.loser_win_rate - 0.1).abs() < 1e-9);
        assert!((d.winner_win_rate - 0.9).abs() < 1e-9);

        // Three connections: only the slowest goes.
        let d = pick_slow_shard(&[up(400, 600), up(950, 50), up(20, 980)], &cfg()).unwrap();
        assert_eq!((d.loser, d.winner), (2, 1));
    }

    #[test]
    fn keeps_every_connection_when_split_is_close_or_evidence_is_thin() {
        assert_eq!(pick_slow_shard(&[up(550, 450), up(450, 550)], &cfg()), None);
        // Exactly at the threshold is not "significantly trailing".
        let at_threshold = ShardChurnConfig {
            loser_ratio: 0.5,
            ..cfg()
        };
        assert_eq!(
            pick_slow_shard(&[up(200, 100), up(100, 200)], &at_threshold),
            None
        );
        // Loser below min_contested (e.g. it reconnected late in the epoch).
        assert_eq!(pick_slow_shard(&[up(990, 10), up(1, 98)], &cfg()), None);
    }

    #[test]
    fn never_churns_when_only_one_connection_is_up() {
        let down_loser = ConnEpoch {
            connected: false,
            ..up(10, 990)
        };
        assert_eq!(pick_slow_shard(&[up(990, 10), down_loser], &cfg()), None);
        let down_winner = ConnEpoch {
            connected: false,
            ..up(990, 10)
        };
        assert_eq!(pick_slow_shard(&[down_winner, up(10, 990)], &cfg()), None);
    }

    fn contest(group: &ShardGroup, winner: u8, loser: u8, times: u64) {
        for _ in 0..times {
            group.record_contest(winner, loser);
        }
    }

    #[test]
    fn a_prior_winner_reconnecting_onto_a_slower_shard_does_not_get_the_survivor_churned() {
        let group = ShardGroup::new(2);
        group.mark_connected(0);
        group.mark_connected(1);
        // Conn 0 sits on a fast shard and beats conn 1 for most of the epoch...
        contest(&group, 0, 1, 900);
        // ...then drops and reconnects onto a shard a little slower than conn 1's.
        group.mark_disconnected(0);
        group.mark_connected(0);
        contest(&group, 1, 0, 60);
        contest(&group, 0, 1, 40);

        let epoch = group.take_epoch();
        // Conn 1's 900 losses were against a socket that no longer exists.
        assert_eq!(epoch, vec![up(40, 60), up(60, 40)]);
        assert_eq!(
            pick_slow_shard(&epoch, &cfg()),
            None,
            "conn 1 now wins 60% and must keep its socket"
        );
        assert_eq!(group.take_epoch(), vec![up(0, 0), up(0, 0)], "epoch resets");
    }

    #[test]
    fn disconnected_peer_contests_are_excluded_from_live_scores_at_epoch_end() {
        let group = ShardGroup::new(3);
        group.mark_connected(0);
        group.mark_connected(1);
        group.mark_connected(2);
        // Conn 0 dominates both peers, then conn 2 reconnects (clearing 0 vs 2 only),
        // then conn 0 disconnects and stays down past epoch end.
        contest(&group, 0, 1, 1_000);
        contest(&group, 0, 2, 1_000);
        group.mark_disconnected(2);
        group.mark_connected(2);
        group.mark_disconnected(0);
        // Between surviving peers, conn 1 beats conn 2 60% vs 40%.
        contest(&group, 1, 2, 150);
        contest(&group, 2, 1, 100);

        let epoch = group.take_epoch();
        assert!(!epoch[0].connected);
        assert_eq!((epoch[1].wins, epoch[1].losses), (150, 100));
        assert_eq!((epoch[2].wins, epoch[2].losses), (100, 150));
        assert_eq!(
            pick_slow_shard(&epoch, &cfg()),
            None,
            "stale losses against disconnected conn 0 must not churn faster conn 1"
        );
    }

    #[test]
    fn a_reconnect_keeps_the_contests_between_the_other_connections() {
        let group = ShardGroup::new(3);
        for conn in 0..3 {
            group.mark_connected(conn);
        }
        contest(&group, 1, 2, 300);
        contest(&group, 0, 2, 100);
        group.mark_connected(0);

        let epoch = group.take_epoch();
        assert_eq!(epoch, vec![up(0, 0), up(300, 0), up(0, 300)]);
        let d = pick_slow_shard(&epoch, &cfg()).expect("conn 2 still trails conn 1");
        assert_eq!((d.loser, d.winner), (2, 1));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn supervisor_exits_when_the_shutdown_sender_is_gone_without_a_signal() {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        drop(shutdown_tx);
        let supervisor = tokio::spawn(run_shard_churn_supervisor(
            VenueId::BinanceFutures,
            vec![Arc::new(ShardGroup::new(2))],
            ShardChurnConfig::default(),
            Arc::new(Mutex::new(PacketDeduplicator::default())),
            shutdown_rx,
        ));
        tokio::time::timeout(Duration::from_secs(2), supervisor)
            .await
            .expect("a closed shutdown channel must end the supervisor, not spin it")
            .expect("supervisor must not panic");
    }

    #[test]
    fn config_rejects_values_that_would_storm_or_never_fire() {
        assert!(ShardChurnConfig::default().validate().is_ok());
        for bad in [
            ShardChurnConfig {
                interval: Duration::ZERO,
                ..ShardChurnConfig::default()
            },
            ShardChurnConfig {
                min_contested: 0,
                ..ShardChurnConfig::default()
            },
            ShardChurnConfig {
                loser_ratio: 1.0,
                ..ShardChurnConfig::default()
            },
            ShardChurnConfig {
                loser_ratio: f64::NAN,
                ..ShardChurnConfig::default()
            },
        ] {
            assert!(bad.validate().is_err(), "{bad:?} must be rejected");
        }
    }
}
