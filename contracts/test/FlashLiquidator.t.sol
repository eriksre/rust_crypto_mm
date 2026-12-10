// SPDX-License-Identifier: MIT
pragma solidity ^0.8.28;

import {FlashLiquidator, MarketParams} from "../FlashLiquidator.sol";
import {
    HyperEvmForkBase,
    ITestERC20,
    ITestMorpho,
    ITestAavePool,
    ITestAaveDataProvider,
    ITestAaveOracle,
    ITestAToken
} from "./HyperEvmForkBase.sol";

// Live HyperEVM fork tests for `contracts/FlashLiquidator.sol`.
//
//   forge test -vv
//
// `foundry.toml` points `eth_rpc_url` at a public HyperEVM RPC, so every test runs against real
// Morpho Blue, HyperLend, Algebra Integral and Uniswap V3 contracts at the latest block. Each
// scenario contract opens its own borrower position and lowers the market oracle with `mockCall`
// in `setUp()`; the test body then sends only the liquidation, so the measured gas is a cold-storage
// transaction like the one the bot broadcasts.

/// @notice Morpho Blue kHYPE/USD₮0 (62.5% LLTV) liquidations by `repaidShares`, unwound through
///         kHYPE -> WHYPE (Algebra) -> USDC (UniV3) -> USD₮0 (Algebra).
contract MorphoShareLiquidationForkTest is HyperEvmForkBase {
    FlashLiquidator internal liq;
    MarketParams internal mp;
    address internal bigBorrower;
    address internal smallBorrower;

    bytes internal bigCall;
    bytes internal smallCall;
    uint256 internal bigMinSeized;
    uint256 internal smallMinSeized;
    /// `toAssetsUp(borrowShares)` from the setUp snapshot: what the old flash-loan design borrowed
    /// (plus a 25 bps buffer) before Morpho accrued any idle interest.
    uint256 internal bigSnapshotDebtUp;
    uint256 internal constant OLD_FLASH_BUFFER_BPS = 25;
    uint256 internal constant MIN_PROFIT = 1e6; // 1 USD₮0

    function setUp() public {
        _requireHyperEvmFork();
        liq = new FlashLiquidator(address(this));
        mp = _marketParams(MARKET_KHYPE_USDT0);
        bigBorrower = vm.addr(0xB16);
        smallBorrower = vm.addr(0x5A11);
        vm.label(bigBorrower, "bigBorrower");
        vm.label(smallBorrower, "smallBorrower");

        // ~$6.5k of kHYPE collateral at 99.5% of the LLTV limit, and a ~$1k position just above
        // the strategy's $500 dust floor (small positions are where 1-wei rounding bites, H-H a).
        _openMorphoPosition(MARKET_KHYPE_USDT0, bigBorrower, 100e18, 9_950);
        _openMorphoPosition(MARKET_KHYPE_USDT0, smallBorrower, 25e18, 9_950);

        // A 3% oracle drop takes both positions to HF ~0.975.
        uint256 price = _mockMorphoOraclePriceBps(MARKET_KHYPE_USDT0, 9_700);

        // Build calldata exactly as the Rust strategy does from its block snapshot.
        (, , uint128 totalBorrowAssets, uint128 totalBorrowShares, , ) =
            ITestMorpho(MORPHO).market(MARKET_KHYPE_USDT0);
        (, uint128 bigShares, ) = ITestMorpho(MORPHO).position(MARKET_KHYPE_USDT0, bigBorrower);
        bigSnapshotDebtUp = (uint256(bigShares) * (uint256(totalBorrowAssets) + 1) + uint256(totalBorrowShares) + 1e6 - 1)
            / (uint256(totalBorrowShares) + 1e6);
        (bigCall, bigMinSeized) = _shareModeCall(bigBorrower, price, totalBorrowAssets, totalBorrowShares);
        (smallCall, smallMinSeized) = _shareModeCall(smallBorrower, price, totalBorrowAssets, totalBorrowShares);
    }

    function _shareModeCall(address borrower, uint256 price, uint256 totalBorrowAssets, uint256 totalBorrowShares)
        internal
        view
        returns (bytes memory callData, uint256 minSeized)
    {
        (, uint128 borrowShares, ) = ITestMorpho(MORPHO).position(MARKET_KHYPE_USDT0, borrower);
        minSeized = _rustMinSeizedCollateral(borrowShares, totalBorrowAssets, totalBorrowShares, price, mp.lltv);
        FlashLiquidator.MorphoLiqParams memory p = FlashLiquidator.MorphoLiqParams({
            morpho: MORPHO,
            marketParams: mp,
            borrower: borrower,
            seizedAssets: 0,
            repaidShares: borrowShares,
            minSeizedCollateral: minSeized,
            minProfitLoanToken: MIN_PROFIT,
            swapPath: _khypeToUsdt0Path()
        });
        callData = abi.encodeCall(FlashLiquidator.executeMorphoLiquidation, (p));
    }

    function _assertLiquidated(address borrower, uint256 usdt0Before, uint256 txGas, string memory label) internal view {
        uint256 profit = ITestERC20(USDT0).balanceOf(address(liq)) - usdt0Before;
        (, uint128 borrowShares, ) = ITestMorpho(MORPHO).position(MARKET_KHYPE_USDT0, borrower);
        _log(string.concat(label, " tx gas"), txGas);
        _log(string.concat(label, " net profit (USDT0 1e-6)"), profit);
        vm.assertGe(profit, MIN_PROFIT, "net USDT0 profit must clear minProfit");
        vm.assertLt(txGas, HYPEREVM_SMALL_BLOCK_GAS_CAP, "liquidation must fit the HyperEVM 1.8M small-block cap");
        vm.assertEq(uint256(borrowShares), 0, "borrower debt fully repaid");
        vm.assertEq(ITestERC20(USDT0).allowance(address(liq), MORPHO), 0, "no allowance left to Morpho");
        vm.assertEq(ITestERC20(KHYPE).balanceOf(address(liq)), 0, "all seized kHYPE sold");
        vm.assertEq(ITestERC20(WHYPE).balanceOf(address(liq)), 0, "no WHYPE stranded mid-route");
        vm.assertEq(ITestERC20(USDC).balanceOf(address(liq)), 0, "no USDC stranded mid-route");
    }

    /// Test 1 (+ Test 2 same-block case): the borrower's position was opened in this block, so
    /// Morpho accrues zero interest and the seize is exactly the downward-rounded share math.
    function test_liquidatesByShares_sameBlockZeroInterest_threeHopUnwind_underGasCap() public {
        (, , , , uint128 lastUpdate, ) = ITestMorpho(MORPHO).market(MARKET_KHYPE_USDT0);
        vm.assertEq(uint256(lastUpdate), block.timestamp, "same block: no interest accrues before liquidate");
        uint256 before = ITestERC20(USDT0).balanceOf(address(liq));
        uint256 txGas = _callMeasured(address(liq), bigCall);
        _assertLiquidated(bigBorrower, before, txGas, "morpho shares same-block");
    }

    /// Test 2 (small position): ~$1k debt keeps the 2 wei / 2 bps min-seize tolerance meaningful.
    function test_liquidatesSmallPosition_sameBlock_minSeizedRoundingHolds() public {
        uint256 before = ITestERC20(USDT0).balanceOf(address(liq));
        uint256 txGas = _callMeasured(address(liq), smallCall);
        _assertLiquidated(smallBorrower, before, txGas, "morpho shares small");
    }

    /// Test 2 (idle market, H-H c): parameters come from a snapshot taken before the market sat
    /// idle; Morpho accrues the idle interest inside `liquidate` and the callback repays exactly
    /// the accrued amount Morpho asks for.
    function test_liquidatesByShares_after24hIdleMarketAccrual() public {
        uint256 accruedBps = _liquidateAfterIdle(1 days, "morpho shares idle-24h");
        vm.assertGt(accruedBps, 0, "a day of interest accrued inside liquidate");
    }

    /// The old flash-loan design pre-borrowed `toAssetsUp(shares) + 25 bps` from the snapshot, so
    /// any idle accrual beyond 25 bps reverted on allowance. 120 idle days at this market's rate
    /// crosses that line; the callback design still succeeds because it never pre-sizes repayment.
    function test_liquidatesByShares_afterIdleAccrualBeyondOld25BpsFlashBuffer() public {
        uint256 accruedBps = _liquidateAfterIdle(120 days, "morpho shares idle-120d");
        vm.assertGt(accruedBps, OLD_FLASH_BUFFER_BPS, "accrual exceeds the old 25 bps flash buffer");
    }

    function _liquidateAfterIdle(uint256 idleSeconds, string memory label) internal returns (uint256 accruedBps) {
        vm.warp(block.timestamp + idleSeconds);
        uint256 before = ITestERC20(USDT0).balanceOf(address(liq));
        vm.recordLogs();
        uint256 txGas = _callMeasured(address(liq), bigCall);
        (uint256 repaid, ) = _liquidationEvent(address(liq));
        accruedBps = (repaid - bigSnapshotDebtUp) * 10_000 / bigSnapshotDebtUp;
        (, , , , uint128 lastUpdate, ) = ITestMorpho(MORPHO).market(MARKET_KHYPE_USDT0);
        vm.assertEq(uint256(lastUpdate), block.timestamp, "Morpho accrued the idle interval inside liquidate");
        _log(string.concat(label, " repaid (USDT0 1e-6)"), repaid);
        _log(string.concat(label, " snapshot debt (USDT0 1e-6)"), bigSnapshotDebtUp);
        _log(string.concat(label, " idle interest accrued (bps)"), accruedBps);
        _assertLiquidated(bigBorrower, before, txGas, label);
    }
}

/// @notice H-H (b): when the borrower's collateral is worth less than `debt * LIF`, share-mode
///         liquidation of the full debt would seize more collateral than exists. Seize-by-assets
///         takes all collateral and lets Morpho realise the remaining bad debt.
contract MorphoCollateralCappedLiquidationForkTest is HyperEvmForkBase {
    FlashLiquidator internal liq;
    MarketParams internal mp;
    address internal borrower;
    uint256 internal collateral;
    bytes internal seizeByAssetsCall;
    bytes internal fullSharesCall;
    uint256 internal expectedRepaidAssets;
    uint256 internal constant MIN_PROFIT = 1e6;

    function setUp() public {
        _requireHyperEvmFork();
        liq = new FlashLiquidator(address(this));
        mp = _marketParams(MARKET_KHYPE_USDT0);
        borrower = vm.addr(0xCA99);
        _openMorphoPosition(MARKET_KHYPE_USDT0, borrower, 100e18, 9_950);

        // Debt is ~62.2% of collateral value at open; a 34% oracle drop leaves collateral (66%)
        // above the debt but below debt * LIF (1.1268) -> collateral-capped, still solvent.
        uint256 price = _mockMorphoOraclePriceBps(MARKET_KHYPE_USDT0, 6_600);
        (, uint128 borrowShares, uint128 coll) = ITestMorpho(MORPHO).position(MARKET_KHYPE_USDT0, borrower);
        collateral = coll;
        (, , uint128 tba, uint128 tbs, , ) = ITestMorpho(MORPHO).market(MARKET_KHYPE_USDT0);
        uint256 debt = uint256(borrowShares) * (uint256(tba) + 1) / (uint256(tbs) + 1e6);
        uint256 collateralValue = collateral * price / ORACLE_PRICE_SCALE;
        vm.assertGt(collateralValue, debt, "scenario must stay solvent");
        vm.assertLt(collateralValue, debt * _morphoLif(mp.lltv) / WAD, "scenario must be collateral-capped");

        // Mirror of Rust `morpho_repay_for_seized_assets` (Morpho's own seize-by-assets rounding).
        uint256 seizedQuotedUp = _mulDivUp(collateral, price, ORACLE_PRICE_SCALE);
        uint256 repaidShares = _mulDivUp(_mulDivUp(seizedQuotedUp, WAD, _morphoLif(mp.lltv)), uint256(tbs) + 1e6, uint256(tba) + 1);
        expectedRepaidAssets = _mulDivUp(repaidShares, uint256(tba) + 1, uint256(tbs) + 1e6);
        _log("capped golden: seized collateral (kHYPE 1e-18)", collateral);
        _log("capped golden: oracle price (1e36 scale)", price);
        _log("capped golden: totalBorrowAssets", tba);
        _log("capped golden: totalBorrowShares", tbs);
        _log("capped golden: lltv", mp.lltv);
        _log("capped golden: expected repaid shares", repaidShares);
        _log("capped golden: expected repaid assets (USDT0 1e-6)", expectedRepaidAssets);

        seizeByAssetsCall = abi.encodeCall(
            FlashLiquidator.executeMorphoLiquidation,
            (FlashLiquidator.MorphoLiqParams({
                morpho: MORPHO,
                marketParams: mp,
                borrower: borrower,
                seizedAssets: collateral,
                repaidShares: 0,
                minSeizedCollateral: collateral,
                minProfitLoanToken: MIN_PROFIT,
                swapPath: _khypeToUsdt0Path()
            }))
        );
        fullSharesCall = abi.encodeCall(
            FlashLiquidator.executeMorphoLiquidation,
            (FlashLiquidator.MorphoLiqParams({
                morpho: MORPHO,
                marketParams: mp,
                borrower: borrower,
                seizedAssets: 0,
                repaidShares: borrowShares,
                minSeizedCollateral: 0,
                minProfitLoanToken: MIN_PROFIT,
                swapPath: _khypeToUsdt0Path()
            }))
        );
    }

    function _mulDivUp(uint256 x, uint256 y, uint256 d) internal pure returns (uint256) {
        return (x * y + (d - 1)) / d;
    }

    function test_collateralCapped_seizeByAssets_liquidatesAllCollateral() public {
        uint256 before = ITestERC20(USDT0).balanceOf(address(liq));
        vm.recordLogs();
        uint256 txGas = _callMeasured(address(liq), seizeByAssetsCall);
        (uint256 repaid, ) = _liquidationEvent(address(liq));
        vm.assertEq(repaid, expectedRepaidAssets, "Morpho repaid exactly the Rust-mirrored seize-by-assets amount");
        uint256 profit = ITestERC20(USDT0).balanceOf(address(liq)) - before;
        (, uint128 borrowShares, uint128 coll) = ITestMorpho(MORPHO).position(MARKET_KHYPE_USDT0, borrower);
        _log("morpho capped seize-by-assets tx gas", txGas);
        _log("morpho capped seize-by-assets net profit (USDT0 1e-6)", profit);
        vm.assertEq(uint256(coll), 0, "all collateral seized");
        vm.assertEq(uint256(borrowShares), 0, "remaining debt realised as Morpho bad debt");
        vm.assertGe(profit, MIN_PROFIT, "net USDT0 profit must clear minProfit");
        vm.assertLt(txGas, HYPEREVM_SMALL_BLOCK_GAS_CAP, "fits the 1.8M small-block cap");
        vm.assertEq(ITestERC20(KHYPE).balanceOf(address(liq)), 0, "all seized kHYPE sold");
    }

    /// Documents the revert the old strategy hit: share-mode for a capped position underflows
    /// Morpho's collateral accounting, so the Rust strategy must switch to seize-by-assets.
    function test_collateralCapped_fullShareMode_reverts() public {
        vm.expectRevert();
        (bool ok, ) = address(liq).call(fullSharesCall);
        ok;
    }
}

/// @notice HyperLend (Aave v3) WHYPE-collateral / USDC-debt liquidation through
///         `flashLoanSimple` -> `liquidationCall` -> WHYPE/USDC UniV3 unwind.
contract HyperLendLiquidationForkTest is HyperEvmForkBase {
    FlashLiquidator internal liq;
    address internal borrower;
    bytes internal liquidationCall;
    uint256 internal debtToCover;
    uint256 internal expectedCollateralToLiquidator;
    uint256 internal expectedProtocolFee;
    address internal whypeAToken;
    address internal treasury;
    uint256 internal constant MIN_PROFIT = 1e6; // 1 USDC

    function setUp() public {
        _requireHyperEvmFork();
        liq = new FlashLiquidator(address(this));
        borrower = vm.addr(0x4E4D);
        vm.label(borrower, "hyperlendBorrower");

        _dealWhype(borrower, 100e18);
        vm.startPrank(borrower);
        ITestERC20(WHYPE).approve(HYPERLEND_POOL, 100e18);
        ITestAavePool(HYPERLEND_POOL).supply(WHYPE, 100e18, borrower, 0);
        (, , uint256 availableBorrowsBase, , , ) = ITestAavePool(HYPERLEND_POOL).getUserAccountData(borrower);
        uint256 usdcPrice = ITestAaveOracle(HYPERLEND_ORACLE).getAssetPrice(USDC);
        uint256 borrowUsdc = availableBorrowsBase * 99 / 100 * 1e6 / usdcPrice;
        ITestAavePool(HYPERLEND_POOL).borrow(USDC, borrowUsdc, 2, 0, borrower);
        vm.stopPrank();

        // A 22% WHYPE oracle drop takes HF from ~1.25 to ~0.98 (50% close factor band).
        uint256 whypePrice = ITestAaveOracle(HYPERLEND_ORACLE).getAssetPrice(WHYPE) * 7_800 / 10_000;
        vm.mockCall(
            HYPERLEND_ORACLE,
            abi.encodeWithSelector(ITestAaveOracle.getAssetPrice.selector, WHYPE),
            abi.encode(whypePrice)
        );
        (, uint256 totalDebtBase, , , , uint256 hf) = ITestAavePool(HYPERLEND_POOL).getUserAccountData(borrower);
        vm.assertLt(hf, 1e18, "position must be liquidatable");
        _log("hyperlend health factor (1e18)", hf);

        // Rust `hyperlend_liquidation_quote`: close factor 50% for HF >= 0.95, else 100%.
        (, , address usdcVariableDebt) = ITestAaveDataProvider(HYPERLEND_DATA_PROVIDER).getReserveTokensAddresses(USDC);
        uint256 debt = ITestERC20(usdcVariableDebt).balanceOf(borrower);
        debtToCover = debt * (hf < 0.95e18 ? 10_000 : 5_000) / 10_000;
        _log("hyperlend borrower debt (USDC 1e-6)", debt);
        _log("hyperlend debtToCover (USDC 1e-6)", debtToCover);
        _log("hyperlend total debt base (1e-8 USD)", totalDebtBase);

        // Expected collateral split, mirroring Aave v3 `_calculateAvailableCollateralToLiquidate`.
        uint256 config = ITestAavePool(HYPERLEND_POOL).getConfiguration(WHYPE);
        uint256 bonus = (config >> 32) & 0xFFFF;
        uint256 protocolFeeBps = (config >> 152) & 0xFFFF;
        uint256 baseCollateral = (usdcPrice * debtToCover * 1e18) / (whypePrice * 1e6);
        uint256 collateralAmount = _percentMul(baseCollateral, bonus);
        uint256 bonusCollateral = collateralAmount - _percentDiv(collateralAmount, bonus);
        expectedProtocolFee = _percentMul(bonusCollateral, protocolFeeBps);
        expectedCollateralToLiquidator = collateralAmount - expectedProtocolFee;
        _log("hyperlend WHYPE liquidation bonus (bps)", bonus);
        _log("hyperlend WHYPE protocol fee (bps of bonus)", protocolFeeBps);
        _log("hyperlend usdc price (1e-8)", usdcPrice);
        _log("hyperlend mocked whype price (1e-8)", whypePrice);
        _log("hyperlend expected collateral to liquidator (WHYPE 1e-18)", expectedCollateralToLiquidator);
        _log("hyperlend expected protocol fee (WHYPE 1e-18)", expectedProtocolFee);

        (whypeAToken, , ) = ITestAaveDataProvider(HYPERLEND_DATA_PROVIDER).getReserveTokensAddresses(WHYPE);
        treasury = ITestAToken(whypeAToken).RESERVE_TREASURY_ADDRESS();

        liquidationCall = abi.encodeCall(
            FlashLiquidator.executeHyperLendLiquidation,
            (FlashLiquidator.HyperLendLiqParams({
                pool: HYPERLEND_POOL,
                collateralAsset: WHYPE,
                debtAsset: USDC,
                borrower: borrower,
                debtToCover: debtToCover,
                minProfitDebtToken: MIN_PROFIT,
                swapPath: _whypeToUsdcPath()
            }))
        );
    }

    /// Aave v3 `PercentageMath.percentMul` (half-up rounding, 1e4 = 100%).
    function _percentMul(uint256 value, uint256 percentage) internal pure returns (uint256) {
        return (value * percentage + 5_000) / 10_000;
    }

    /// Aave v3 `PercentageMath.percentDiv` (half-up rounding, 1e4 = 100%).
    function _percentDiv(uint256 value, uint256 percentage) internal pure returns (uint256) {
        return (value * 10_000 + percentage / 2) / percentage;
    }

    function test_liquidatesWhypeUsdc_viaFlashLoanSimple_netOfProtocolFee_underGasCap() public {
        uint256 usdcBefore = ITestERC20(USDC).balanceOf(address(liq));
        uint256 borrowerATokenBefore = ITestERC20(whypeAToken).balanceOf(borrower);
        uint256 treasuryATokenBefore = ITestERC20(whypeAToken).balanceOf(treasury);

        uint256 txGas = _callMeasured(address(liq), liquidationCall);

        uint256 profit = ITestERC20(USDC).balanceOf(address(liq)) - usdcBefore;
        uint256 collateralTaken = borrowerATokenBefore - ITestERC20(whypeAToken).balanceOf(borrower);
        uint256 feeToTreasury = ITestERC20(whypeAToken).balanceOf(treasury) - treasuryATokenBefore;
        _log("hyperlend tx gas", txGas);
        _log("hyperlend net profit (USDC 1e-6)", profit);
        _log("hyperlend borrower collateral taken (WHYPE 1e-18)", collateralTaken);
        _log("hyperlend protocol fee to treasury (aWHYPE 1e-18)", feeToTreasury);

        vm.assertGe(profit, MIN_PROFIT, "net USDC profit after the 4 bps flash premium");
        vm.assertLt(txGas, HYPEREVM_SMALL_BLOCK_GAS_CAP, "fits the 1.8M small-block cap");
        // aToken balances are scaled by the liquidity index, so allow 2 wei of index rounding.
        vm.assertLe(_absDiff(collateralTaken, expectedCollateralToLiquidator + expectedProtocolFee), 2, "collateral split");
        vm.assertLe(_absDiff(feeToTreasury, expectedProtocolFee), 2, "protocol fee goes to treasury, not liquidator");
        vm.assertEq(ITestERC20(WHYPE).balanceOf(address(liq)), 0, "all seized WHYPE sold");
        vm.assertEq(ITestERC20(USDC).allowance(address(liq), HYPERLEND_POOL), 0, "flash repayment consumed approval");
    }

    function _absDiff(uint256 a, uint256 b) internal pure returns (uint256) {
        return a > b ? a - b : b - a;
    }
}

/// @notice Test 4: access control, callback spoofing, and atomic minProfit reverts.
contract FlashLiquidatorSecurityForkTest is HyperEvmForkBase {
    FlashLiquidator internal liq;
    MarketParams internal mp;
    address internal borrower;
    address internal attacker;
    uint256 internal borrowShares;

    uint256 internal constant PRINCIPAL_USDT0 = 1_000e6;
    uint256 internal constant PRINCIPAL_USDC = 1_000e6;

    function setUp() public {
        _requireHyperEvmFork();
        liq = new FlashLiquidator(address(this));
        mp = _marketParams(MARKET_KHYPE_USDT0);
        borrower = vm.addr(0x5EC);
        attacker = vm.addr(0xBAD);
        _openMorphoPosition(MARKET_KHYPE_USDT0, borrower, 100e18, 9_950);
        _mockMorphoOraclePriceBps(MARKET_KHYPE_USDT0, 9_700);
        (, uint128 shares, ) = ITestMorpho(MORPHO).position(MARKET_KHYPE_USDT0, borrower);
        borrowShares = shares;

        // Operator capital already sitting in the contract must survive every failed attempt.
        _dealErc20(USDT0, address(liq), PRINCIPAL_USDT0);
        _dealErc20(USDC, address(liq), PRINCIPAL_USDC);
    }

    function _morphoParams(uint256 minProfit) internal view returns (FlashLiquidator.MorphoLiqParams memory) {
        return FlashLiquidator.MorphoLiqParams({
            morpho: MORPHO,
            marketParams: mp,
            borrower: borrower,
            seizedAssets: 0,
            repaidShares: borrowShares,
            minSeizedCollateral: 0,
            minProfitLoanToken: minProfit,
            swapPath: _khypeToUsdt0Path()
        });
    }

    function _hyperLendParams() internal view returns (FlashLiquidator.HyperLendLiqParams memory) {
        return FlashLiquidator.HyperLendLiqParams({
            pool: HYPERLEND_POOL,
            collateralAsset: WHYPE,
            debtAsset: USDC,
            borrower: borrower,
            debtToCover: 100e6,
            minProfitDebtToken: 0,
            swapPath: _whypeToUsdcPath()
        });
    }

    function _assertPrincipalIntact() internal view {
        vm.assertEq(ITestERC20(USDT0).balanceOf(address(liq)), PRINCIPAL_USDT0, "USDT0 principal intact");
        vm.assertEq(ITestERC20(USDC).balanceOf(address(liq)), PRINCIPAL_USDC, "USDC principal intact");
        vm.assertEq(ITestERC20(KHYPE).balanceOf(address(liq)), 0, "no kHYPE left behind");
        vm.assertEq(ITestERC20(USDT0).allowance(address(liq), MORPHO), 0, "no USDT0 allowance left behind");
        (, uint128 shares, ) = ITestMorpho(MORPHO).position(MARKET_KHYPE_USDT0, borrower);
        vm.assertEq(uint256(shares), borrowShares, "borrower position untouched");
    }

    function test_nonOwnerCannotExecuteWithdrawOrTransferOwnership() public {
        FlashLiquidator.MorphoLiqParams memory mParams = _morphoParams(0);
        FlashLiquidator.HyperLendLiqParams memory hParams = _hyperLendParams();
        FlashLiquidator.EulerLiqParams memory eParams;

        vm.startPrank(attacker);
        vm.expectRevert(FlashLiquidator.Unauthorized.selector);
        liq.executeMorphoLiquidation(mParams);
        vm.expectRevert(FlashLiquidator.Unauthorized.selector);
        liq.executeHyperLendLiquidation(hParams);
        vm.expectRevert(FlashLiquidator.Unauthorized.selector);
        liq.executeEulerLiquidation(eParams);
        vm.expectRevert(FlashLiquidator.Unauthorized.selector);
        liq.withdrawToken(USDT0, attacker, 1);
        vm.expectRevert(FlashLiquidator.Unauthorized.selector);
        liq.withdrawNative(payable(attacker), 0);
        vm.expectRevert(FlashLiquidator.Unauthorized.selector);
        liq.transferOwnership(attacker);
        vm.expectRevert(FlashLiquidator.Unauthorized.selector);
        liq.acceptOwnership();
        vm.stopPrank();

        _assertPrincipalIntact();
    }

    function test_ownershipTransferIsTwoStep() public {
        address newOwner = vm.addr(0x0E1);
        liq.transferOwnership(newOwner);
        vm.assertEq(liq.owner(), address(this), "owner unchanged until accepted");
        vm.prank(newOwner);
        liq.acceptOwnership();
        vm.assertEq(liq.owner(), newOwner, "pending owner accepted");
        vm.expectRevert(FlashLiquidator.Unauthorized.selector);
        liq.withdrawToken(USDT0, address(this), 1);
    }

    /// Callbacks are only honoured from the lender/pool this contract is currently calling, so
    /// neither a random caller nor the real Morpho/HyperLend/pool contracts can trigger them
    /// outside an owner-initiated liquidation.
    function test_callbacksRejectDirectAndSpoofedCallers() public {
        bytes memory morphoData = abi.encode(_morphoParams(0), uint256(0), uint256(0));
        bytes memory hyperLendData = abi.encode(_hyperLendParams());
        address[4] memory callers = [attacker, MORPHO, HYPERLEND_POOL, POOL_WHYPE_USDC_UNIV3];
        for (uint256 i = 0; i < callers.length; i++) {
            vm.startPrank(callers[i]);
            vm.expectRevert(FlashLiquidator.InvalidCallbackCaller.selector);
            liq.onMorphoLiquidate(1e6, morphoData);
            vm.expectRevert(FlashLiquidator.InvalidCallbackCaller.selector);
            liq.onMorphoFlashLoan(1e6, morphoData);
            vm.expectRevert(FlashLiquidator.InvalidCallbackCaller.selector);
            liq.executeOperation(USDC, 100e6, 1, address(liq), hyperLendData);
            vm.expectRevert(FlashLiquidator.InvalidCallbackCaller.selector);
            liq.uniswapV3SwapCallback(int256(PRINCIPAL_USDT0), 0, "");
            vm.expectRevert(FlashLiquidator.InvalidCallbackCaller.selector);
            liq.algebraSwapCallback(int256(PRINCIPAL_USDT0), int256(PRINCIPAL_USDT0), "");
            vm.stopPrank();
        }
        _assertPrincipalIntact();
    }

    function test_morphoMinProfitTooHighRevertsAtomicallyWithPrincipalIntact() public {
        // The liquidation itself is profitable (~$600), but not by $1M.
        FlashLiquidator.MorphoLiqParams memory p = _morphoParams(1_000_000e6);
        vm.expectPartialRevert(FlashLiquidator.InsufficientProfit.selector);
        liq.executeMorphoLiquidation(p);
        _assertPrincipalIntact();
    }

    function test_hyperLendMinProfitTooHighRevertsAtomicallyWithPrincipalIntact() public {
        // Open and break a HyperLend position for this test only.
        address hlBorrower = vm.addr(0x4E4E);
        _dealWhype(hlBorrower, 50e18);
        vm.startPrank(hlBorrower);
        ITestERC20(WHYPE).approve(HYPERLEND_POOL, 50e18);
        ITestAavePool(HYPERLEND_POOL).supply(WHYPE, 50e18, hlBorrower, 0);
        (, , uint256 available, , , ) = ITestAavePool(HYPERLEND_POOL).getUserAccountData(hlBorrower);
        uint256 borrowUsdc = available * 99 / 100 * 1e6 / ITestAaveOracle(HYPERLEND_ORACLE).getAssetPrice(USDC);
        ITestAavePool(HYPERLEND_POOL).borrow(USDC, borrowUsdc, 2, 0, hlBorrower);
        vm.stopPrank();
        vm.mockCall(
            HYPERLEND_ORACLE,
            abi.encodeWithSelector(ITestAaveOracle.getAssetPrice.selector, WHYPE),
            abi.encode(ITestAaveOracle(HYPERLEND_ORACLE).getAssetPrice(WHYPE) * 7_800 / 10_000)
        );

        FlashLiquidator.HyperLendLiqParams memory p = _hyperLendParams();
        p.borrower = hlBorrower;
        p.debtToCover = borrowUsdc / 2;
        p.minProfitDebtToken = 1_000_000e6;
        vm.expectPartialRevert(FlashLiquidator.InsufficientProfit.selector);
        liq.executeHyperLendLiquidation(p);
        _assertPrincipalIntact();
    }

    function test_rejectsInconsistentMorphoModeAndMisroutedSwapPath() public {
        FlashLiquidator.MorphoLiqParams memory both = _morphoParams(0);
        both.seizedAssets = 1e18;
        vm.expectRevert(FlashLiquidator.InconsistentMorphoInput.selector);
        liq.executeMorphoLiquidation(both);

        FlashLiquidator.MorphoLiqParams memory neither = _morphoParams(0);
        neither.repaidShares = 0;
        vm.expectRevert(FlashLiquidator.InconsistentMorphoInput.selector);
        liq.executeMorphoLiquidation(neither);

        // A route that does not end in the loan token must not leave the contract holding WHYPE.
        FlashLiquidator.MorphoLiqParams memory misrouted = _morphoParams(0);
        FlashLiquidator.SwapHop[] memory shortPath = new FlashLiquidator.SwapHop[](1);
        shortPath[0] = _khypeToUsdt0Path()[0];
        misrouted.swapPath = shortPath;
        vm.expectRevert(FlashLiquidator.InvalidSwapPath.selector);
        liq.executeMorphoLiquidation(misrouted);

        _assertPrincipalIntact();
    }
}
