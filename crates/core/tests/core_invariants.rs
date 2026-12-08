use mm_core::{
    BookLevel, L2Book, MonotonicClock, Price, Qty, SCALE, Side, SymbolRegistry, VenueId,
    parse_fixed_e8,
};

#[test]
fn fixed_point_parser_handles_standard_and_edge_cases() {
    assert_eq!(parse_fixed_e8(b"0"), Some(0));
    assert_eq!(parse_fixed_e8(b"0.00000000"), Some(0));
    assert_eq!(parse_fixed_e8(b"-0.0"), Some(0));
    assert_eq!(parse_fixed_e8(b"1"), Some(SCALE));
    assert_eq!(parse_fixed_e8(b"95123.45"), Some(9_512_345_000_000));
    assert_eq!(parse_fixed_e8(b"-0.00000001"), Some(-1));
    assert_eq!(parse_fixed_e8(b"+42.5"), Some(4_250_000_000));
    // Half-away-from-zero rounding on 9th fractional digit
    assert_eq!(parse_fixed_e8(b"0.000000005"), Some(1));
    assert_eq!(parse_fixed_e8(b"0.000000004"), Some(0));
    assert_eq!(parse_fixed_e8(b"-0.000000005"), Some(-1));
    // Scientific notation (emitted by some exchanges for micro-cap coins)
    assert_eq!(parse_fixed_e8(b"1e-5"), Some(1_000));
    assert_eq!(parse_fixed_e8(b"2.5E-4"), Some(25_000));
    assert_eq!(parse_fixed_e8(b"1.25e3"), Some(125_000_000_000));
    assert_eq!(parse_fixed_e8(b"1e-12"), Some(0));
    // Wide boundary & i64::MIN / i64::MAX edges across fast u64 and wide i128 paths
    assert_eq!(parse_fixed_e8(b"92233720368.54775807"), Some(i64::MAX));
    assert_eq!(parse_fixed_e8(b"-92233720368.54775808"), Some(i64::MIN));
    assert_eq!(parse_fixed_e8(b"92233720368.54775808"), None);
    assert_eq!(parse_fixed_e8(b"92233720359.99999999"), Some(9_223_372_035_999_999_999));
    assert_eq!(parse_fixed_e8(b"1.5e-5"), Some(1_500));
    assert_eq!(parse_fixed_e8(b"-1.5e-5"), Some(-1_500));
    // Reject invalid / non-numeric / overflow inputs
    assert_eq!(parse_fixed_e8(b""), None);
    assert_eq!(parse_fixed_e8(b"-"), None);
    assert_eq!(parse_fixed_e8(b"."), None);
    assert_eq!(parse_fixed_e8(b"1.2.3"), None);
    assert_eq!(parse_fixed_e8(b"NaN"), None);
    assert_eq!(parse_fixed_e8(b"inf"), None);
    assert_eq!(parse_fixed_e8(b"123abc"), None);
    assert_eq!(parse_fixed_e8(b"1.00000000abc"), None);
    assert_eq!(parse_fixed_e8(b" 10.5"), None);
    assert_eq!(parse_fixed_e8(b"1e35"), None);
    assert_eq!(parse_fixed_e8(b"999999999999999999999999"), None);
}

#[test]
fn fixed_point_wide_decimals_with_over_8_frac_digits_do_not_underflow_or_misround() {
    // 10-digit integer + 9 fractional digits (fast path)
    assert_eq!(
        parse_fixed_e8(b"9223372036.000000001"),
        Some(922_337_203_600_000_000)
    );
    assert_eq!(
        parse_fixed_e8(b"-9223372036.000000001"),
        Some(-922_337_203_600_000_000)
    );
    assert_eq!(
        parse_fixed_e8(b"9223372036.999999999"),
        Some(922_337_203_700_000_000)
    );
    assert_eq!(
        parse_fixed_e8(b"-9223372036.999999999"),
        Some(-922_337_203_700_000_000)
    );

    // 11-digit integer > FAST_INT_LIMIT * 10 + 9 (forces parse_fixed_e8_wide with >=9 frac digits)
    assert_eq!(
        parse_fixed_e8(b"92233720360.000000001"),
        Some(9_223_372_036_000_000_000)
    );
    assert_eq!(
        parse_fixed_e8(b"-92233720360.000000001"),
        Some(-9_223_372_036_000_000_000)
    );
    assert_eq!(
        parse_fixed_e8(b"92233720360.999999999"),
        Some(9_223_372_036_100_000_000)
    );
    assert_eq!(
        parse_fixed_e8(b"-92233720360.999999999"),
        Some(-9_223_372_036_100_000_000)
    );
    // Many fractional digits (>12) on wide path
    assert_eq!(
        parse_fixed_e8(b"92233720360.12345678912345"),
        Some(9_223_372_036_012_345_679)
    );

    // Exact i64::MAX / i64::MIN rounding boundaries on wide path
    assert_eq!(parse_fixed_e8(b"92233720368.547758074"), Some(i64::MAX));
    assert_eq!(parse_fixed_e8(b"92233720368.547758075"), None);
    assert_eq!(parse_fixed_e8(b"-92233720368.547758075"), Some(i64::MIN));
    assert_eq!(parse_fixed_e8(b"-92233720368.547758084"), Some(i64::MIN));
    assert_eq!(parse_fixed_e8(b"-92233720368.547758085"), None);
}

#[test]
fn fixed_point_display_and_notional_are_exact() {
    let px = Price::from_str_fast("100000.25").unwrap();
    let qty = Qty::from_str_fast("0.02").unwrap();
    assert_eq!(px.to_string(), "100000.25");
    assert_eq!(qty.to_string(), "0.02");
    // 100000.25 * 0.02 = 2000.005 -> 200_000_500_000 in 1e-8 units
    assert_eq!(qty.notional_e8(px), Some(200_000_500_000));
    assert_eq!(Price::from_raw(-50_000_000).to_string(), "-0.5");
}

#[test]
fn l2_book_enforces_ordering_capacity_and_delta_invariants() {
    let mut book: L2Book<3> = L2Book::new();
    assert!(book.bbo().is_none());

    // Unsorted snapshot with zero-qty entry and >DEPTH levels
    book.apply_snapshot(
        &[
            BookLevel::new(100 * SCALE, 5 * SCALE),
            BookLevel::new(102 * SCALE, 2 * SCALE),
            BookLevel::new(99 * SCALE, 10 * SCALE),
            BookLevel::new(101 * SCALE, 3 * SCALE),
            BookLevel::new(103 * SCALE, 0), // must be ignored
        ],
        &[
            BookLevel::new(106 * SCALE, 4 * SCALE),
            BookLevel::new(104 * SCALE, 6 * SCALE),
            BookLevel::new(105 * SCALE, 2 * SCALE),
            BookLevel::new(107 * SCALE, SCALE),
        ],
        10,
    );

    assert_eq!(book.last_seq(), 10);
    assert_eq!(book.bids().len(), 3);
    assert_eq!(book.asks().len(), 3);
    // Strict descending bids: 102, 101, 100 (99 evicted by capacity=3)
    assert_eq!(book.bids()[0], BookLevel::new(102 * SCALE, 2 * SCALE));
    assert_eq!(book.bids()[1], BookLevel::new(101 * SCALE, 3 * SCALE));
    assert_eq!(book.bids()[2], BookLevel::new(100 * SCALE, 5 * SCALE));
    // Strict ascending asks: 104, 105, 106 (107 evicted)
    assert_eq!(book.asks()[0], BookLevel::new(104 * SCALE, 6 * SCALE));
    assert_eq!(book.asks()[1], BookLevel::new(105 * SCALE, 2 * SCALE));
    assert_eq!(book.asks()[2], BookLevel::new(106 * SCALE, 4 * SCALE));
    assert!(!book.is_crossed());
    assert_eq!(book.mid_e8(), Some(103 * SCALE));
    assert_eq!(book.spread_e8(), Some(2 * SCALE));

    // Microprice: (102 * 6 + 104 * 2) / (2 + 6) = 820 / 8 = 102.5
    let mp = book.microprice_f64().unwrap();
    assert!((mp - 102.5).abs() < 1e-9);
    // Imbalance: (2 - 6) / (2 + 6) = -0.5
    let imb = book.imbalance().unwrap();
    assert!((imb - (-0.5)).abs() < 1e-9);

    // Update existing level qty
    book.apply_delta(Side::Bid, 102 * SCALE, 8 * SCALE, 11);
    assert_eq!(book.best_bid(), Some(BookLevel::new(102 * SCALE, 8 * SCALE)));

    // Remove best bid via qty = 0 -> promotes 101 to best bid
    book.apply_delta(Side::Bid, 102 * SCALE, 0, 12);
    assert_eq!(book.best_bid(), Some(BookLevel::new(101 * SCALE, 3 * SCALE)));
    assert_eq!(book.bids().len(), 2);

    // Insert new better ask that crosses book
    book.apply_delta(Side::Ask, 101 * SCALE, SCALE, 13);
    assert!(book.is_crossed());
}

#[test]
fn symbol_registry_and_venue_roundtrip() {
    let reg = SymbolRegistry::with_defaults();
    let btc = reg.get("BTC-USDT").unwrap();
    assert_eq!(reg.resolve_venue_symbol("BTCUSDT"), Some(btc));
    assert_eq!(reg.resolve_venue_symbol("btcusdt"), Some(btc));
    assert_eq!(reg.resolve_venue_symbol("BTC_USDT"), Some(btc));
    assert_eq!(reg.resolve_venue_symbol("BTC-USDT-SWAP"), Some(btc));
    assert_eq!(reg.resolve_venue_symbol("UNKNOWN-USDT"), None);

    for &v in VenueId::all() {
        let parsed: VenueId = v.as_str().parse().unwrap();
        assert_eq!(parsed, v);
        assert_eq!(VenueId::from_u8(v.as_u8()), Some(v));
    }

    let clk = MonotonicClock::new();
    let (m1, w1) = clk.now_pair();
    let (m2, w2) = clk.now_pair();
    assert!(m2 >= m1);
    assert!(w2 >= w1);
}
