pub mod binance_futures;
pub mod bybit_linear;
pub mod okx_swap;

use std::sync::Arc;

use mm_core::VenueId;

use crate::adapter::VenueAdapter;

pub use binance_futures::BinanceFuturesAdapter;
pub use bybit_linear::BybitLinearAdapter;
pub use okx_swap::OkxSwapAdapter;

/// Returns the registered [`VenueAdapter`] for `venue`, if implemented.
///
/// Wave 2 agents add new venue modules in `crates/ingest/src/venues/` and wire them here.
pub fn adapter_for_venue(venue: VenueId) -> Option<Arc<dyn VenueAdapter>> {
    match venue {
        VenueId::BinanceFutures => Some(Arc::new(BinanceFuturesAdapter)),
        VenueId::BybitLinear => Some(Arc::new(BybitLinearAdapter)),
        VenueId::OkxSwap => Some(Arc::new(OkxSwapAdapter)),
        _ => None,
    }
}

/// Lists all venues currently wired with live market-data adapters.
pub fn implemented_venues() -> &'static [VenueId] {
    &[
        VenueId::BinanceFutures,
        VenueId::BybitLinear,
        VenueId::OkxSwap,
    ]
}
