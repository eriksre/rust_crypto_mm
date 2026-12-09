//! Binary `.defitick.zst` tick recording/reading, JSON/JSONL fixture loading, deterministic
//! delay-sensitivity & gas-stress replay simulator, and `PaperShadowExecutor`.

pub mod format;
pub mod paper;
pub mod simulator;

pub use format::{
    DEFI_FORMAT_VERSION_V1, DEFI_MAGIC_V1, DEFI_SEGMENT_EXTENSION, DefiArchiveHeader,
    DefiReplayError, DefiTickReader, DefiTickWriter, DefiWriterFinishStats, MAX_DEFI_FRAME_BYTES,
    read_fixture_events,
};
pub use paper::{PaperPosition, PaperShadowExecutor, PaperShadowSummary};
pub use simulator::{
    DelayRunReport, ReplayStressConfig, ReplaySuiteReport, run_replay_with_delays,
    run_replay_with_factory,
};
