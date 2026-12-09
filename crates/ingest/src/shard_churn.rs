//! Adaptive slow-shard churn for [`MultiConnRacer`](crate::MultiConnRacer).
//!
//! Exchange WebSocket load balancers pin each TCP connection to one backend shard for its whole
//! life, and shards behind the very same IP differ by 40-400x in how often they deliver a tick
//! first (`M-011`; Squad 2 §3B measured Bybit `1,424:0`, OKX `400x`, Hyperliquid losers trailing
//! `40-55 ms` p50). A racer whose sockets drew slow shards stays slow until something reconnects.
//!
//! [`ShardScoreboard`] watches every contested event (one socket delivered it first, a sibling
//! delivered the duplicate later) per racing group, and [`ShardScoreboard::evaluate`] nominates at
//! most one persistently trailing socket per group for a reconnect onto a fresh TCP tuple / next
//! contender host. The group's top winner is never nominated, a nominated socket must both lose
//! almost every race AND trail by a material median lag, and a per-group cooldown stops thrash.

use std::time::{Duration, Instant};

use hdrhistogram::Histogram;

/// Highest lag recorded per lost race (60 s), matching the race-savings histogram cap.
const MAX_LAG_NS: u64 = 60_000_000_000;

/// Thresholds for [`ShardScoreboard::evaluate`].
#[derive(Debug, Clone, PartialEq)]
pub struct ShardChurnConfig {
    /// How often each racing group is evaluated (also the minimum observation window).
    pub eval_interval: Duration,
    /// Minimum time between two churns in the same racing group.
    pub cooldown: Duration,
    /// Contested events (wins + losses) a socket needs inside the window before it is judged.
    pub min_contested: u64,
    /// A socket is a slow shard only if its pairwise win share (`wins / (wins + losses)`) is at or
    /// below this fraction. Must be `< 0.5` so a two-socket group can never nominate both.
    pub max_loser_win_share: f64,
    /// ...and only if its median lag behind the winner, over the races it lost, is at least this.
    /// Protects near-equal shards that merely lose photo finishes.
    pub min_loser_lag_p50: Duration,
}

impl Default for ShardChurnConfig {
    /// Conservative defaults: judge once a minute on >= 500 contested events, churn a socket that
    /// wins <= 15% of races while trailing by >= 250 us at the median, at most once per 2 minutes.
    fn default() -> Self {
        Self {
            eval_interval: Duration::from_secs(60),
            cooldown: Duration::from_secs(120),
            min_contested: 500,
            max_loser_win_share: 0.15,
            min_loser_lag_p50: Duration::from_micros(250),
        }
    }
}

impl ShardChurnConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.eval_interval.is_zero() {
            return Err("shard_churn.eval_interval must be > 0".to_string());
        }
        if self.cooldown.is_zero() {
            return Err("shard_churn.cooldown must be > 0".to_string());
        }
        if self.min_contested == 0 {
            return Err("shard_churn.min_contested must be >= 1".to_string());
        }
        if !(0.0..0.5).contains(&self.max_loser_win_share) {
            return Err(format!(
                "shard_churn.max_loser_win_share must be in [0.0, 0.5), got {}",
                self.max_loser_win_share
            ));
        }
        Ok(())
    }
}

/// One socket nominated for a reconnect by [`ShardScoreboard::evaluate`].
#[derive(Debug, Clone, PartialEq)]
pub struct ChurnDecision {
    /// Racing group (index into the adapter's `ws_urls`).
    pub group: usize,
    pub conn_id: u8,
    pub win_share: f64,
    pub contested: u64,
    pub loss_lag_p50_ns: u64,
    /// The group's top winner, which keeps its socket.
    pub top_conn_id: u8,
    pub top_win_share: f64,
}

struct ConnScore {
    wins: u64,
    losses: u64,
    loss_lag_ns: Histogram<u32>,
}

impl ConnScore {
    fn new() -> Self {
        Self {
            wins: 0,
            losses: 0,
            loss_lag_ns: Histogram::new_with_bounds(1, MAX_LAG_NS, 2)
                .expect("valid lag histogram bounds"),
        }
    }

    fn reset(&mut self) {
        self.wins = 0;
        self.losses = 0;
        self.loss_lag_ns.reset();
    }

    fn contested(&self) -> u64 {
        self.wins + self.losses
    }

    fn win_share(&self) -> f64 {
        let contested = self.contested();
        if contested == 0 {
            0.0
        } else {
            self.wins as f64 / contested as f64
        }
    }

    fn loss_lag_p50_ns(&self) -> u64 {
        if self.loss_lag_ns.is_empty() {
            0
        } else {
            self.loss_lag_ns.value_at_quantile(0.5)
        }
    }
}

struct GroupScore {
    window_start: Instant,
    last_churn: Option<Instant>,
    conns: Vec<ConnScore>,
}

impl GroupScore {
    fn reset_window(&mut self, now: Instant) {
        self.window_start = now;
        for conn in &mut self.conns {
            conn.reset();
        }
    }
}

/// Per-venue race scoreboard: `groups x conns_per_group` fixed-size counters + lag histograms.
pub struct ShardScoreboard {
    groups: Vec<GroupScore>,
    churns_total: u64,
}

impl ShardScoreboard {
    pub fn new(groups: usize, conns_per_group: u8, now: Instant) -> Self {
        let groups = (0..groups)
            .map(|_| GroupScore {
                window_start: now,
                last_churn: None,
                conns: (0..conns_per_group).map(|_| ConnScore::new()).collect(),
            })
            .collect();
        Self {
            groups,
            churns_total: 0,
        }
    }

    /// Records one contested event in `group`: `winner` delivered it first and `loser` delivered
    /// the duplicate `lag_ns` later. Self-duplicates (`winner == loser`) are not races.
    pub fn record_contest(&mut self, group: usize, winner: u8, loser: u8, lag_ns: u64) {
        if winner == loser {
            return;
        }
        let Some(g) = self.groups.get_mut(group) else {
            debug_assert!(false, "contest for unknown racing group {group}");
            return;
        };
        let (w, l) = (winner as usize, loser as usize);
        if w >= g.conns.len() || l >= g.conns.len() {
            debug_assert!(false, "contest for unknown conn ids {winner}/{loser}");
            return;
        }
        g.conns[w].wins += 1;
        let loser_score = &mut g.conns[l];
        loser_score.losses += 1;
        loser_score
            .loss_lag_ns
            .saturating_record(lag_ns.clamp(1, MAX_LAG_NS));
    }

    /// Restarts `group`'s observation window: its socket set changed, so earlier races describe
    /// shards that no longer exist.
    pub fn on_group_reconnected(&mut self, group: usize, now: Instant) {
        if let Some(g) = self.groups.get_mut(group) {
            g.reset_window(now);
        }
    }

    /// Total sockets nominated for churn since start.
    pub fn churns_total(&self) -> u64 {
        self.churns_total
    }

    /// Judges every group whose window is at least `eval_interval` old and outside its cooldown,
    /// returning at most one [`ChurnDecision`] per group.
    ///
    /// A judged window (>= 2 sockets with `min_contested` races) always restarts afterwards, so a
    /// later decision never rests on stale races; a window without enough races keeps growing.
    pub fn evaluate(&mut self, cfg: &ShardChurnConfig, now: Instant) -> Vec<ChurnDecision> {
        let mut decisions = Vec::new();
        for (group_idx, g) in self.groups.iter_mut().enumerate() {
            if g.conns.len() < 2 {
                continue;
            }
            if g.last_churn
                .is_some_and(|t| now.saturating_duration_since(t) < cfg.cooldown)
            {
                continue;
            }
            if now.saturating_duration_since(g.window_start) < cfg.eval_interval {
                continue;
            }

            let judged: Vec<(u8, &ConnScore)> = g
                .conns
                .iter()
                .enumerate()
                .filter(|(_, c)| c.contested() >= cfg.min_contested)
                .map(|(id, c)| (id as u8, c))
                .collect();
            if judged.len() < 2 {
                continue;
            }

            let (top_id, top) = judged
                .iter()
                .copied()
                .max_by(|(ia, a), (ib, b)| {
                    a.win_share()
                        .total_cmp(&b.win_share())
                        .then_with(|| ib.cmp(ia))
                })
                .expect("judged has >= 2 sockets");
            let min_lag_ns = cfg.min_loser_lag_p50.as_nanos().min(u64::MAX as u128) as u64;
            let worst = judged
                .iter()
                .copied()
                .filter(|(id, c)| {
                    *id != top_id
                        && c.win_share() <= cfg.max_loser_win_share
                        && c.loss_lag_p50_ns() >= min_lag_ns
                })
                .min_by(|(_, a), (_, b)| {
                    a.win_share()
                        .total_cmp(&b.win_share())
                        .then_with(|| b.loss_lag_p50_ns().cmp(&a.loss_lag_p50_ns()))
                });

            if let Some((conn_id, c)) = worst {
                decisions.push(ChurnDecision {
                    group: group_idx,
                    conn_id,
                    win_share: c.win_share(),
                    contested: c.contested(),
                    loss_lag_p50_ns: c.loss_lag_p50_ns(),
                    top_conn_id: top_id,
                    top_win_share: top.win_share(),
                });
                g.last_churn = Some(now);
                self.churns_total += 1;
            }
            g.reset_window(now);
        }
        decisions
    }
}
