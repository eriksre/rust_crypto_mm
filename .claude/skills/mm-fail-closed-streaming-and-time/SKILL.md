---
name: mm-fail-closed-streaming-and-time
description: Use when writing or reviewing rust_crypto_mm code that parses venue frames, keeps books or quotes, records or replays ticks, or computes anything from event times, such as latency, lead-lag, markouts, forward returns or zoom anomalies. Also use when a review finds phantom quotes, negative or 1 ns leads, or a missing value read as zero.
---

# Fail-closed streaming data and time

AGENTS.md owns the base rules: fail loudly, fixed-point money, monotonic receive stamps, bounded
queues, explicit timeouts. These are the judgment calls that keep coming back in review on top of
them.

## Books and quotes

- A book is unseeded until a snapshot arrives. A delta before the snapshot, a delta with a
  non-positive price, or a sequence gap keeps the book out of the quote
  (`QuoteUpdate::UnseededDelta`) until a new snapshot seeds it.
- Reset only what broke. A sequence gap unseeds its own (venue, symbol); a resync resets the venue;
  connect, disconnect and degraded events reset no book.
- When a venue streams BBO for a symbol, that stream alone sets the quote. A bad L2 delta must not
  clear a live BBO; an empty, one-sided or crossed L2 book clears an L2-derived BBO.
- Check values in the adapter: price > 0, size >= 0, timestamps with the expected digit count, and
  unit conversions with `checked_mul`.

## Unknown is not zero

- A missing timestamp, sequence number or fee is unknown: `None`, a parse error or a counted drop,
  never 0. `exchange_ts_ns == 0` carries no ordering; a frame without its required sequence number
  is a parse error.
- Equal stamps or tied win rates mean no leader. Never award a 1 ns lead; a saving you cannot
  measure is recorded as zero and kept out of the histograms.

## Event time across connections

- Racing connections and recorder tasks deliver slightly out of order. Before any time difference,
  reorder in a bounded window (`reorder_window_ms`) or clamp to the previous stamp, reject
  far-future jumps, and count late, clamped and rejected events. Never drop deltas to restore order.
- Label a forward return with the quote in force at t+h. Drop and count samples whose quote is older
  than the staleness limit, per horizon.

## Connections and identity

- On disconnect or a failed request, drop that connection's state (`VenueAdapter::on_disconnect`)
  and replace the socket. A late reply must never be timed or credited as the next request's reply.
- Time-limit every send as well as every read, including ping, pong, subscribe and close frames.
  Treat a socket silent for about two heartbeats as dead.
- Read a capped payload to limit + 1 bytes, so exactly the limit passes and one byte more fails.
  Shrink retained buffers after an oversized frame.
- Canonicalize identity keys (lowercase hosts and symbols, merged venue aliases), put the trade id
  in trade dedup hashes, and never treat a sparse or per-connection id as a sequence number.

## Proving it

Pin each rule a change touches with a test that feeds the bad input, such as a delta before its
snapshot, reversed stamps, a tie, a missing field or a limit + 1 payload, and asserts the counted
outcome rather than only the absence of a panic.
