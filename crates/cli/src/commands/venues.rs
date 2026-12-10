use anyhow::Result;
use clap::Args;
use mm_core::VenueId;
use mm_ingest::adapter_for_venue;
use serde::Serialize;

#[derive(Args, Debug)]
pub struct VenuesArgs {
    /// Emit machine-readable JSON instead of a formatted table.
    #[arg(long)]
    pub json: bool,
}

#[derive(Serialize)]
struct VenueRow {
    id: u8,
    venue: &'static str,
    category: &'static str,
    maker_bps: f64,
    taker_bps: f64,
    adapter_wired: bool,
}

pub fn run(args: VenuesArgs) -> Result<()> {
    let rows: Vec<VenueRow> = VenueId::all()
        .iter()
        .map(|&v| {
            let fees = v.default_retail_fees();
            VenueRow {
                id: v.as_u8(),
                venue: v.as_str(),
                category: if v.is_signal_only() {
                    "signal-only"
                } else if v.is_long_tail() {
                    "long-tail"
                } else {
                    "leader"
                },
                maker_bps: fees.maker_bps,
                taker_bps: fees.taker_bps,
                adapter_wired: adapter_for_venue(v).is_some(),
            }
        })
        .collect();

    if args.json {
        println!("{}", serde_json::to_string_pretty(&rows)?);
        return Ok(());
    }

    let leader_count = rows.iter().filter(|r| r.category == "leader").count();
    let signal_only_count = rows.iter().filter(|r| r.category == "signal-only").count();
    let long_tail_count = rows.len() - leader_count - signal_only_count;

    println!(
        "Implemented Venues ({} total: {} leaders, {} long-tail, {} signal-only)",
        rows.len(),
        leader_count,
        long_tail_count,
        signal_only_count
    );
    println!(
        "{:<4} {:<18} {:<11} {:>10} {:>10} {:>8}",
        "ID", "VENUE", "CATEGORY", "MAKER(bps)", "TAKER(bps)", "ADAPTER"
    );
    println!("{}", "-".repeat(66));
    for r in &rows {
        println!(
            "{:<4} {:<18} {:<11} {:>10.2} {:>10.2} {:>8}",
            r.id,
            r.venue,
            r.category,
            r.maker_bps,
            r.taker_bps,
            if r.adapter_wired { "live" } else { "missing" }
        );
    }
    println!();
    println!("Presets for --venues: all | leaders | long-tail | <comma-separated-venues>");
    println!(
        "signal-only venues (upbit-spot, bithumb-spot, swissquote-ecn) are never in a preset: name them"
    );

    Ok(())
}
