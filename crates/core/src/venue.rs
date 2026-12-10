use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Retail default maker/taker fees in basis points (positive = fee paid, negative = rebate).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FeeSchedule {
    pub maker_bps: f64,
    pub taker_bps: f64,
}

/// Supported centralized and decentralized trading venues.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum VenueId {
    BinanceFutures = 0,
    BinanceSpot = 1,
    BybitLinear = 2,
    OkxSwap = 3,
    GateFutures = 4,
    MexcFutures = 5,
    BitgetFutures = 6,
    KucoinFutures = 7,
    HtxLinear = 8,
    KrakenFutures = 9,
    BingxSwap = 10,
    CoinbaseSpot = 11,
    Hyperliquid = 12,
    Lighter = 13,
    DydxV4 = 14,
    Paradex = 15,
    Backpack = 16,
    Deribit = 17,
    Aevo = 18,
    Extended = 19,
    /// Upbit KRW/USDT spot (Korea). `SIGNAL_ONLY`: KRW rails need Korean resident accounts.
    UpbitSpot = 20,
    /// Bithumb KRW spot (Korea). `SIGNAL_ONLY`: KRW rails need Korean resident accounts.
    BithumbSpot = 21,
    /// Swissquote bank FX/metals ECN quote feed. `SIGNAL_ONLY`: a reference quote, not a venue
    /// we trade.
    SwissquoteEcn = 22,
}

impl VenueId {
    pub const COUNT: usize = 23;

    pub const ALL: [VenueId; Self::COUNT] = [
        VenueId::BinanceFutures,
        VenueId::BinanceSpot,
        VenueId::BybitLinear,
        VenueId::OkxSwap,
        VenueId::GateFutures,
        VenueId::MexcFutures,
        VenueId::BitgetFutures,
        VenueId::KucoinFutures,
        VenueId::HtxLinear,
        VenueId::KrakenFutures,
        VenueId::BingxSwap,
        VenueId::CoinbaseSpot,
        VenueId::Hyperliquid,
        VenueId::Lighter,
        VenueId::DydxV4,
        VenueId::Paradex,
        VenueId::Backpack,
        VenueId::Deribit,
        VenueId::Aevo,
        VenueId::Extended,
        VenueId::UpbitSpot,
        VenueId::BithumbSpot,
        VenueId::SwissquoteEcn,
    ];

    #[inline]
    pub const fn all() -> &'static [VenueId] {
        &Self::ALL
    }

    #[inline]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    #[inline]
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::BinanceFutures),
            1 => Some(Self::BinanceSpot),
            2 => Some(Self::BybitLinear),
            3 => Some(Self::OkxSwap),
            4 => Some(Self::GateFutures),
            5 => Some(Self::MexcFutures),
            6 => Some(Self::BitgetFutures),
            7 => Some(Self::KucoinFutures),
            8 => Some(Self::HtxLinear),
            9 => Some(Self::KrakenFutures),
            10 => Some(Self::BingxSwap),
            11 => Some(Self::CoinbaseSpot),
            12 => Some(Self::Hyperliquid),
            13 => Some(Self::Lighter),
            14 => Some(Self::DydxV4),
            15 => Some(Self::Paradex),
            16 => Some(Self::Backpack),
            17 => Some(Self::Deribit),
            18 => Some(Self::Aevo),
            19 => Some(Self::Extended),
            20 => Some(Self::UpbitSpot),
            21 => Some(Self::BithumbSpot),
            22 => Some(Self::SwissquoteEcn),
            _ => None,
        }
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BinanceFutures => "binance-futures",
            Self::BinanceSpot => "binance-spot",
            Self::BybitLinear => "bybit-linear",
            Self::OkxSwap => "okx-swap",
            Self::GateFutures => "gate-futures",
            Self::MexcFutures => "mexc-futures",
            Self::BitgetFutures => "bitget-futures",
            Self::KucoinFutures => "kucoin-futures",
            Self::HtxLinear => "htx-linear",
            Self::KrakenFutures => "kraken-futures",
            Self::BingxSwap => "bingx-swap",
            Self::CoinbaseSpot => "coinbase-spot",
            Self::Hyperliquid => "hyperliquid",
            Self::Lighter => "lighter",
            Self::DydxV4 => "dydx-v4",
            Self::Paradex => "paradex",
            Self::Backpack => "backpack",
            Self::Deribit => "deribit",
            Self::Aevo => "aevo",
            Self::Extended => "extended",
            Self::UpbitSpot => "upbit-spot",
            Self::BithumbSpot => "bithumb-spot",
            Self::SwissquoteEcn => "swissquote-ecn",
        }
    }

    /// True for venues wired strictly as public reference feeds (`SIGNAL_ONLY`): the operator
    /// cannot execute there under the AU-resident constraint, or the feed is a quote reference
    /// rather than a market. Never build an execution gateway for these.
    #[inline]
    pub const fn is_signal_only(self) -> bool {
        matches!(self, Self::UpbitSpot | Self::BithumbSpot | Self::SwissquoteEcn)
    }

    /// Returns true for mid-tier, regional, or DEX venues that typically lag tier-1 price discovery.
    #[inline]
    pub const fn is_long_tail(self) -> bool {
        !matches!(
            self,
            Self::BinanceFutures
                | Self::BinanceSpot
                | Self::BybitLinear
                | Self::OkxSwap
                | Self::CoinbaseSpot
                | Self::Hyperliquid
                | Self::Deribit
        )
    }

    /// Default retail VIP-0 maker/taker fee schedule in basis points.
    #[inline]
    pub const fn default_retail_fees(self) -> FeeSchedule {
        match self {
            Self::BinanceFutures => FeeSchedule {
                maker_bps: 2.0,
                taker_bps: 5.0,
            },
            Self::BinanceSpot => FeeSchedule {
                maker_bps: 10.0,
                taker_bps: 10.0,
            },
            Self::BybitLinear => FeeSchedule {
                maker_bps: 2.0,
                taker_bps: 5.5,
            },
            Self::OkxSwap => FeeSchedule {
                maker_bps: 2.0,
                taker_bps: 5.0,
            },
            Self::GateFutures => FeeSchedule {
                maker_bps: 2.0,
                taker_bps: 5.0,
            },
            Self::MexcFutures => FeeSchedule {
                maker_bps: 0.0,
                taker_bps: 2.0,
            },
            Self::BitgetFutures => FeeSchedule {
                maker_bps: 2.0,
                taker_bps: 6.0,
            },
            Self::KucoinFutures => FeeSchedule {
                maker_bps: 2.0,
                taker_bps: 6.0,
            },
            Self::HtxLinear => FeeSchedule {
                maker_bps: 2.0,
                taker_bps: 5.0,
            },
            Self::KrakenFutures => FeeSchedule {
                maker_bps: 2.0,
                taker_bps: 5.0,
            },
            Self::BingxSwap => FeeSchedule {
                maker_bps: 2.0,
                taker_bps: 5.0,
            },
            Self::CoinbaseSpot => FeeSchedule {
                maker_bps: 40.0,
                taker_bps: 60.0,
            },
            Self::Hyperliquid => FeeSchedule {
                maker_bps: 1.5,
                taker_bps: 4.5,
            },
            Self::Lighter => FeeSchedule {
                maker_bps: 0.0,
                taker_bps: 0.0,
            },
            Self::DydxV4 => FeeSchedule {
                maker_bps: 1.0,
                taker_bps: 5.0,
            },
            Self::Paradex => FeeSchedule {
                maker_bps: 0.0,
                taker_bps: 3.0,
            },
            Self::Backpack => FeeSchedule {
                maker_bps: 2.0,
                taker_bps: 5.0,
            },
            Self::Deribit => FeeSchedule {
                maker_bps: 0.0,
                taker_bps: 5.0,
            },
            // Official perpetuals schedule (aevo.xyz/docs .../fees/perpetuals-fees): 0.035% maker /
            // 0.065% taker on every perp, before staking discounts or volume cashback.
            Self::Aevo => FeeSchedule {
                maker_bps: 3.5,
                taker_bps: 6.5,
            },
            // Official fee page (docs.extended.exchange .../trading-fees-and-rebates, re-read
            // 2026-12-10): 0% maker on every market; Tier-0 crypto-perp taker 0.035% (falls to
            // 0.021% with 30-day volume; RWA perps 0.015%, spot 0.055%). The older third-party
            // 0.025% figure is stale. Verify against `GET fees` on the first live fill.
            Self::Extended => FeeSchedule {
                maker_bps: 0.0,
                taker_bps: 3.5,
            },
            // SIGNAL_ONLY venues are never traded; these are their published retail schedules,
            // kept only so replay/fee code has a defined value. [ASSUMPTION] not re-verified.
            // Upbit KRW market: 0.05% maker and taker.
            Self::UpbitSpot => FeeSchedule {
                maker_bps: 5.0,
                taker_bps: 5.0,
            },
            // Bithumb: 0.04% maker and taker (standard tier).
            Self::BithumbSpot => FeeSchedule {
                maker_bps: 4.0,
                taker_bps: 4.0,
            },
            // A bank quote feed has no order book to pay fees on; its cost is the quoted spread.
            Self::SwissquoteEcn => FeeSchedule {
                maker_bps: 0.0,
                taker_bps: 0.0,
            },
        }
    }
}

impl fmt::Display for VenueId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
#[error("unknown venue '{0}'")]
pub struct VenueParseError(pub String);

impl FromStr for VenueId {
    type Err = VenueParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let norm = s.trim().to_ascii_lowercase().replace('_', "-");
        match norm.as_str() {
            "binance-futures" | "binance-usdm" | "binancef" => Ok(Self::BinanceFutures),
            "binance-spot" | "binances" => Ok(Self::BinanceSpot),
            "bybit-linear" | "bybit" => Ok(Self::BybitLinear),
            "okx-swap" | "okx" => Ok(Self::OkxSwap),
            "gate-futures" | "gate" | "gateio" => Ok(Self::GateFutures),
            "mexc-futures" | "mexc" => Ok(Self::MexcFutures),
            "bitget-futures" | "bitget" => Ok(Self::BitgetFutures),
            "kucoin-futures" | "kucoin" => Ok(Self::KucoinFutures),
            "htx-linear" | "htx" | "huobi" => Ok(Self::HtxLinear),
            "kraken-futures" | "kraken" => Ok(Self::KrakenFutures),
            "bingx-swap" | "bingx" => Ok(Self::BingxSwap),
            "coinbase-spot" | "coinbase" => Ok(Self::CoinbaseSpot),
            "hyperliquid" | "hl" => Ok(Self::Hyperliquid),
            "lighter" => Ok(Self::Lighter),
            "dydx-v4" | "dydx" => Ok(Self::DydxV4),
            "paradex" => Ok(Self::Paradex),
            "backpack" => Ok(Self::Backpack),
            "deribit" => Ok(Self::Deribit),
            "aevo" => Ok(Self::Aevo),
            "extended" | "x10" => Ok(Self::Extended),
            "upbit-spot" | "upbit" => Ok(Self::UpbitSpot),
            "bithumb-spot" | "bithumb" => Ok(Self::BithumbSpot),
            "swissquote-ecn" | "swissquote" => Ok(Self::SwissquoteEcn),
            _ => Err(VenueParseError(s.to_string())),
        }
    }
}
