// SPDX-License-Identifier: MIT
pragma solidity ^0.8.28;

import {FlashLiquidator, MarketParams} from "../FlashLiquidator.sol";

/// @dev The subset of Foundry's cheatcode interface these tests use (selectors match forge-std's
///      `Vm.sol`), so the suite needs no git submodules or vendored libraries.
interface Vm {
    struct Log {
        bytes32[] topics;
        bytes data;
        address emitter;
    }

    function recordLogs() external;
    function getRecordedLogs() external returns (Log[] memory logs);
    function prank(address msgSender) external;
    function startPrank(address msgSender) external;
    function stopPrank() external;
    function deal(address account, uint256 newBalance) external;
    function mockCall(address callee, bytes calldata data, bytes calldata returnData) external;
    function warp(uint256 newTimestamp) external;
    function record() external;
    function accesses(address target) external returns (bytes32[] memory readSlots, bytes32[] memory writeSlots);
    function load(address target, bytes32 slot) external view returns (bytes32 data);
    function store(address target, bytes32 slot, bytes32 value) external;
    function expectRevert() external;
    function expectRevert(bytes4 revertData) external;
    function expectRevert(bytes calldata revertData) external;
    function expectPartialRevert(bytes4 revertData) external;
    function label(address account, string calldata newLabel) external;
    function addr(uint256 privateKey) external pure returns (address keyAddr);
    function assertEq(uint256 left, uint256 right, string calldata message) external pure;
    function assertEq(address left, address right, string calldata message) external pure;
    function assertGt(uint256 left, uint256 right, string calldata message) external pure;
    function assertGe(uint256 left, uint256 right, string calldata message) external pure;
    function assertLt(uint256 left, uint256 right, string calldata message) external pure;
    function assertLe(uint256 left, uint256 right, string calldata message) external pure;
    function assertTrue(bool condition, string calldata message) external pure;
}

interface ITestERC20 {
    function balanceOf(address account) external view returns (uint256);
    function allowance(address owner, address spender) external view returns (uint256);
    function approve(address spender, uint256 value) external returns (bool);
    function transfer(address to, uint256 value) external returns (bool);
}

interface ITestWETH {
    function deposit() external payable;
}

interface ITestMorpho {
    function idToMarketParams(bytes32 id)
        external
        view
        returns (address loanToken, address collateralToken, address oracle, address irm, uint256 lltv);
    function market(bytes32 id)
        external
        view
        returns (
            uint128 totalSupplyAssets,
            uint128 totalSupplyShares,
            uint128 totalBorrowAssets,
            uint128 totalBorrowShares,
            uint128 lastUpdate,
            uint128 fee
        );
    function position(bytes32 id, address user)
        external
        view
        returns (uint256 supplyShares, uint128 borrowShares, uint128 collateral);
    function supplyCollateral(MarketParams memory marketParams, uint256 assets, address onBehalf, bytes memory data)
        external;
    function borrow(
        MarketParams memory marketParams,
        uint256 assets,
        uint256 shares,
        address onBehalf,
        address receiver
    ) external returns (uint256, uint256);
}

interface ITestMorphoOracle {
    function price() external view returns (uint256);
}

interface ITestAavePool {
    function supply(address asset, uint256 amount, address onBehalfOf, uint16 referralCode) external;
    function borrow(address asset, uint256 amount, uint256 interestRateMode, uint16 referralCode, address onBehalfOf)
        external;
    function getUserAccountData(address user)
        external
        view
        returns (
            uint256 totalCollateralBase,
            uint256 totalDebtBase,
            uint256 availableBorrowsBase,
            uint256 currentLiquidationThreshold,
            uint256 ltv,
            uint256 healthFactor
        );
    function getConfiguration(address asset) external view returns (uint256);
    function FLASHLOAN_PREMIUM_TOTAL() external view returns (uint128);
}

interface ITestAaveDataProvider {
    function getReserveTokensAddresses(address asset)
        external
        view
        returns (address aTokenAddress, address stableDebtTokenAddress, address variableDebtTokenAddress);
}

interface ITestAaveOracle {
    function getAssetPrice(address asset) external view returns (uint256);
}

interface ITestAToken {
    function RESERVE_TREASURY_ADDRESS() external view returns (address);
}

/// @dev Live HyperEVM (chain 999) addresses, shared fork helpers and Rust-mirror math.
abstract contract HyperEvmForkBase {
    Vm internal constant vm = Vm(address(uint160(uint256(keccak256("hevm cheat code")))));
    address internal constant CONSOLE = 0x000000000000000000636F6e736F6c652e6c6f67;

    // --- Protocols ---
    address internal constant MORPHO = 0x68e37dE8d93d3496ae143F2E900490f6280C57cD;
    address internal constant HYPERLEND_POOL = 0x00A89d7a5A02160f20150EbEA7a2b5E4879A1A8b;
    address internal constant HYPERLEND_DATA_PROVIDER = 0x4f4d4cA1e0a8A21FE0B460613bEbe917f2eb4326;
    address internal constant HYPERLEND_ORACLE = 0xC9Fb4fbE842d57EAc1dF3e641a281827493A630e;

    // --- Tokens ---
    address internal constant KHYPE = 0xfD739d4e423301CE9385c1fb8850539D657C296D;
    address internal constant WHYPE = 0x5555555555555555555555555555555555555555;
    address internal constant USDC = 0xb88339CB7199b77E23DB6E890353E22632Ba630f;
    address internal constant USDT0 = 0xB8CE59FC3717ada4C02eaDF9682A9e934F625ebb;

    // --- Unwind pools (same as config/defi_isolated_liquidator.example.yaml) ---
    address internal constant POOL_KHYPE_WHYPE_ALGEBRA = 0xA83D60b1a9CA6Dd1d0D2d9275c700114F2F3a8d6;
    address internal constant POOL_WHYPE_USDC_UNIV3 = 0x6c9A33E3b592C0d65B3Ba59355d5Be0d38259285;
    address internal constant POOL_USDC_USDT0_ALGEBRA = 0x613bC619741354a6171692B04228C9640373e54b;

    /// @dev Morpho kHYPE/USD₮0 62.5% LLTV market (`allowed_markets[0]` in the example YAML).
    bytes32 internal constant MARKET_KHYPE_USDT0 = 0x78f6b57d825ef01a5dc496ad1f426a6375c685047d07a30cd07ac5107ffc7976;

    uint256 internal constant HYPEREVM_SMALL_BLOCK_GAS_CAP = 1_800_000;
    uint256 internal constant WAD = 1e18;
    uint256 internal constant ORACLE_PRICE_SCALE = 1e36;

    // Mirrors of `mm_defi_evm::protocols::lending::{MORPHO_MIN_SEIZED_TOLERANCE_BPS, ..._MIN_TOLERANCE_WEI}`.
    uint256 internal constant MIN_SEIZED_TOLERANCE_BPS = 2;
    uint256 internal constant MIN_SEIZED_MIN_TOLERANCE_WEI = 2;

    uint8 internal constant POOL_KIND_UNIV3 = 0;
    uint8 internal constant POOL_KIND_ALGEBRA = 1;

    function _requireHyperEvmFork() internal view {
        vm.assertEq(block.chainid, 999, "run on a HyperEVM fork: forge test (foundry.toml sets eth_rpc_url)");
    }

    // ---------------------------------------------------------------------
    // Logging (forge prints console.log calls under -vv)
    // ---------------------------------------------------------------------

    function _log(string memory label, uint256 value) internal view {
        (bool ok, ) = CONSOLE.staticcall(abi.encodeWithSignature("log(string,uint256)", label, value));
        ok;
    }

    // ---------------------------------------------------------------------
    // Token funding
    // ---------------------------------------------------------------------

    /// @dev Sets `to`'s ERC-20 balance by finding the storage slot `balanceOf(to)` reads (the same
    ///      technique as forge-std's `deal`), so proxied and namespaced-storage tokens both work.
    function _dealErc20(address token, address to, uint256 amount) internal {
        vm.record();
        ITestERC20(token).balanceOf(to);
        (bytes32[] memory reads, ) = vm.accesses(token);
        for (uint256 i = reads.length; i > 0; i--) {
            bytes32 slot = reads[i - 1];
            bytes32 previous = vm.load(token, slot);
            vm.store(token, slot, bytes32(amount));
            if (ITestERC20(token).balanceOf(to) == amount) return;
            vm.store(token, slot, previous);
        }
        revert("dealErc20: balance slot not found");
    }

    function _dealWhype(address to, uint256 amount) internal {
        vm.deal(to, amount);
        vm.prank(to);
        ITestWETH(WHYPE).deposit{value: amount}();
    }

    // ---------------------------------------------------------------------
    // Morpho helpers
    // ---------------------------------------------------------------------

    function _marketParams(bytes32 id) internal view returns (MarketParams memory mp) {
        (mp.loanToken, mp.collateralToken, mp.oracle, mp.irm, mp.lltv) = ITestMorpho(MORPHO).idToMarketParams(id);
    }

    /// @dev Opens a Morpho position with `collateral` kHYPE borrowing `ltvOfMaxBps` of the LLTV limit.
    function _openMorphoPosition(bytes32 id, address borrower, uint256 collateral, uint256 ltvOfMaxBps)
        internal
        returns (uint256 borrowed)
    {
        MarketParams memory mp = _marketParams(id);
        _dealErc20(mp.collateralToken, borrower, collateral);
        uint256 price = ITestMorphoOracle(mp.oracle).price();
        uint256 maxBorrow = (collateral * price / ORACLE_PRICE_SCALE) * mp.lltv / WAD;
        borrowed = maxBorrow * ltvOfMaxBps / 10_000;
        vm.startPrank(borrower);
        ITestERC20(mp.collateralToken).approve(MORPHO, collateral);
        ITestMorpho(MORPHO).supplyCollateral(mp, collateral, borrower, "");
        ITestMorpho(MORPHO).borrow(mp, borrowed, 0, borrower, borrower);
        vm.stopPrank();
    }

    /// @dev Scales the market's live oracle price by `priceBps / 10_000` via `mockCall`.
    function _mockMorphoOraclePriceBps(bytes32 id, uint256 priceBps) internal returns (uint256 mocked) {
        MarketParams memory mp = _marketParams(id);
        mocked = ITestMorphoOracle(mp.oracle).price() * priceBps / 10_000;
        vm.mockCall(mp.oracle, abi.encodeWithSelector(ITestMorphoOracle.price.selector), abi.encode(mocked));
    }

    /// @dev Morpho Blue liquidation incentive factor, exactly as `Morpho.liquidate` computes it.
    function _morphoLif(uint256 lltv) internal pure returns (uint256) {
        uint256 lif = WAD * WAD / (WAD - (3e17 * (WAD - lltv) / WAD));
        return lif < 1.15e18 ? lif : 1.15e18;
    }

    /// @dev Mirror of Rust `morpho_min_seized_collateral_down` (share-mode minimum seize with the
    ///      2 bps / 2 wei tolerance), computed from the snapshot totals the strategy saw.
    function _rustMinSeizedCollateral(
        uint256 repaidShares,
        uint256 totalBorrowAssets,
        uint256 totalBorrowShares,
        uint256 oraclePrice,
        uint256 lltv
    ) internal pure returns (uint256) {
        uint256 repaidAssetsDown = repaidShares * (totalBorrowAssets + 1) / (totalBorrowShares + 1e6);
        uint256 seizedDown = (repaidAssetsDown * _morphoLif(lltv) / WAD) * ORACLE_PRICE_SCALE / oraclePrice;
        uint256 bpsTol = (seizedDown * MIN_SEIZED_TOLERANCE_BPS + 9_999) / 10_000;
        uint256 tol = bpsTol > MIN_SEIZED_MIN_TOLERANCE_WEI ? bpsTol : MIN_SEIZED_MIN_TOLERANCE_WEI;
        return seizedDown > tol ? seizedDown - tol : 0;
    }

    /// @dev The verified 3-hop kHYPE -> WHYPE (Algebra) -> USDC (UniV3) -> USD₮0 (Algebra) route.
    function _khypeToUsdt0Path() internal pure returns (FlashLiquidator.SwapHop[] memory path) {
        path = new FlashLiquidator.SwapHop[](3);
        path[0] = FlashLiquidator.SwapHop(POOL_KHYPE_WHYPE_ALGEBRA, KHYPE, WHYPE, 100, false, POOL_KIND_ALGEBRA);
        path[1] = FlashLiquidator.SwapHop(POOL_WHYPE_USDC_UNIV3, WHYPE, USDC, 500, true, POOL_KIND_UNIV3);
        path[2] = FlashLiquidator.SwapHop(POOL_USDC_USDT0_ALGEBRA, USDC, USDT0, 20, true, POOL_KIND_ALGEBRA);
    }

    function _whypeToUsdcPath() internal pure returns (FlashLiquidator.SwapHop[] memory path) {
        path = new FlashLiquidator.SwapHop[](1);
        path[0] = FlashLiquidator.SwapHop(POOL_WHYPE_USDC_UNIV3, WHYPE, USDC, 500, true, POOL_KIND_UNIV3);
    }

    // ---------------------------------------------------------------------
    // Gas accounting
    // ---------------------------------------------------------------------

    /// @dev Full transaction gas for `callData` given its measured execution gas: execution plus
    ///      the 21,000 base cost plus EIP-2028 calldata cost (4 gas per zero byte, 16 per non-zero).
    function _txGas(bytes memory callData, uint256 executionGas) internal pure returns (uint256) {
        uint256 calldataGas;
        for (uint256 i = 0; i < callData.length; i++) {
            calldataGas += callData[i] == 0 ? 4 : 16;
        }
        return 21_000 + calldataGas + executionGas;
    }

    /// @dev Returns `(debtRepaid, profit)` from the single `LiquidationExecuted` event recorded
    ///      since `vm.recordLogs()`.
    function _liquidationEvent(address liq) internal returns (uint256 debtRepaid, uint256 profit) {
        Vm.Log[] memory logs = vm.getRecordedLogs();
        bytes32 topic = FlashLiquidator.LiquidationExecuted.selector;
        uint256 found;
        for (uint256 i = 0; i < logs.length; i++) {
            if (logs[i].emitter == liq && logs[i].topics[0] == topic) {
                (debtRepaid, profit) = abi.decode(logs[i].data, (uint256, uint256));
                found++;
            }
        }
        vm.assertEq(found, 1, "exactly one LiquidationExecuted event");
    }

    /// @dev Calls `target` with `callData`, requires success, and returns full transaction gas.
    ///      Scenario contracts read every input in `setUp()` (a separate transaction), so all
    ///      protocol storage is cold here exactly as it is for a real liquidation transaction.
    function _callMeasured(address target, bytes memory callData) internal returns (uint256 txGas) {
        uint256 g0 = gasleft();
        (bool ok, bytes memory ret) = target.call(callData);
        uint256 executionGas = g0 - gasleft();
        if (!ok) {
            assembly {
                revert(add(ret, 32), mload(ret))
            }
        }
        txGas = _txGas(callData, executionGas);
    }
}
