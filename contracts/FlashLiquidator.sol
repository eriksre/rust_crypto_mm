// SPDX-License-Identifier: MIT
pragma solidity ^0.8.28;

/// @title FlashLiquidator
/// @notice Owner-only atomic liquidator for:
///         - Morpho Blue (HyperEVM 999 & Monad 143) through Morpho's own `onMorphoLiquidate`
///           callback: Morpho sends the seized collateral first, this contract sells it inside the
///           callback, and Morpho then pulls exactly `repaidAssets`. No flash loan and no repay
///           buffer, so interest accrued while a market sat idle can never cause an allowance revert.
///         - HyperLend Aave-v3 Pool (HyperEVM 999) funded by `flashLoanSimple` (4 bps premium).
///         - Euler v2 EVC + EVault (Monad 143) funded by a 0 bps Morpho Blue `flashLoan`.
///
/// @dev Security invariants (each one is exercised by `contracts/test/FlashLiquidator.t.sol`):
///      1. Entrypoints and withdrawals are `onlyOwner` (2-step ownership transfer).
///      2. Callbacks only run while this contract is mid-call into the expected lender or pool:
///         the expected caller lives in transient storage, so it is cleared at the end of every
///         transaction even if a path forgets to reset it.
///      3. Every path reverts atomically unless the debt-token balance ends at least
///         `minProfit` above where it started after repaying the lender.
///      4. A swap callback pays only the active pool, only in that hop's input token, at most the
///         hop's `amountIn`, and only once per hop.
///      5. Unwinds call pools directly (no router) so a 3-hop HyperEVM unwind stays far below the
///         1.8M small-block gas cap.
///      6. Approvals are exact and consumed by the lender pull, so no allowance is left behind.
///
/// NOTE: Audit independently before mainnet deployment.

interface IERC20 {
    function balanceOf(address account) external view returns (uint256);
    function transfer(address to, uint256 value) external returns (bool);
    function approve(address spender, uint256 value) external returns (bool);
}

interface IERC4626 {
    function asset() external view returns (address);
    function redeem(uint256 shares, address receiver, address owner) external returns (uint256 assets);
    function balanceOf(address account) external view returns (uint256);
}

struct MarketParams {
    address loanToken;
    address collateralToken;
    address oracle;
    address irm;
    uint256 lltv;
}

interface IMorphoBlue {
    function liquidate(
        MarketParams memory marketParams,
        address borrower,
        uint256 seizedAssets,
        uint256 repaidShares,
        bytes memory data
    ) external returns (uint256, uint256);

    function flashLoan(address token, uint256 assets, bytes calldata data) external;
}

interface IHyperLendPool {
    function liquidationCall(
        address collateralAsset,
        address debtAsset,
        address user,
        uint256 debtToCover,
        bool receiveAToken
    ) external;

    function flashLoanSimple(
        address receiverAddress,
        address asset,
        uint256 amount,
        bytes calldata params,
        uint16 referralCode
    ) external;
}

struct BatchItem {
    address targetContract;
    address onBehalfOfAccount;
    uint256 value;
    bytes data;
}

interface IEulerEvc {
    function enableController(address account, address vault) external;
    function batch(BatchItem[] calldata items) external payable;
}

interface IEulerVault {
    function liquidate(
        address violator,
        address collateral,
        uint256 repayAssets,
        uint256 minYieldBalance
    ) external;
    function repay(uint256 amount, address receiver) external returns (uint256);
    function disableController() external;
}

/// @dev Uniswap V3 and Algebra Integral pools share this exact `swap` signature; only the name of
///      the callback they invoke differs (`uniswapV3SwapCallback` vs `algebraSwapCallback`).
interface IConcentratedLiquidityPool {
    function swap(
        address recipient,
        bool zeroForOne,
        int256 amountSpecified,
        uint160 sqrtPriceLimitX96,
        bytes calldata data
    ) external returns (int256 amount0, int256 amount1);
}

interface IUniswapV2Pair {
    function getReserves() external view returns (uint112 reserve0, uint112 reserve1, uint32 blockTimestampLast);
    function swap(uint256 amount0Out, uint256 amount1Out, address to, bytes calldata data) external;
}

contract FlashLiquidator {
    // -------------------------------------------------------------------------
    // Constants
    // -------------------------------------------------------------------------

    uint8 internal constant POOL_KIND_UNIV3 = 0;
    uint8 internal constant POOL_KIND_ALGEBRA = 1;
    uint8 internal constant POOL_KIND_UNIV2 = 2;

    uint8 internal constant PROTOCOL_MORPHO = 0;
    uint8 internal constant PROTOCOL_HYPERLEND = 1;
    uint8 internal constant PROTOCOL_EULER = 2;

    /// @dev Uniswap V3 / Algebra MIN_SQRT_RATIO + 1
    uint160 internal constant MIN_SQRT_RATIO_PLUS_ONE = 4295128740;
    /// @dev Uniswap V3 / Algebra MAX_SQRT_RATIO - 1
    uint160 internal constant MAX_SQRT_RATIO_MINUS_ONE =
        1461446703485210103287273052203988822378723970341;

    // -------------------------------------------------------------------------
    // Structs (1-to-1 ABI match with `mm_defi_evm::protocols::lending::IFlashLiquidator`)
    // -------------------------------------------------------------------------

    struct SwapHop {
        address pool;
        address tokenIn;
        address tokenOut;
        uint24 feePpm;
        bool zeroForOne;
        uint8 poolKind;
    }

    /// @dev Exactly one of `seizedAssets` / `repaidShares` must be non-zero (Morpho's own rule):
    ///      - `repaidShares > 0`: repay the borrower's shares; Morpho rounds the seize DOWN.
    ///      - `seizedAssets > 0`: seize this much collateral (used when the borrower's collateral
    ///        is smaller than the full-debt seize, i.e. the "collateral-capped" crash case).
    struct MorphoLiqParams {
        address morpho;
        MarketParams marketParams;
        address borrower;
        uint256 seizedAssets;
        uint256 repaidShares;
        uint256 minSeizedCollateral;
        uint256 minProfitLoanToken;
        SwapHop[] swapPath;
    }

    struct HyperLendLiqParams {
        address pool;
        address collateralAsset;
        address debtAsset;
        address borrower;
        uint256 debtToCover;
        uint256 minProfitDebtToken;
        SwapHop[] swapPath;
    }

    struct EulerLiqParams {
        address evc;
        address liabilityVault;
        address collateralVault;
        address violator;
        address flashLender;
        address debtAsset;
        uint256 repayAssets;
        uint256 minYieldShares;
        uint256 minProfitDebtToken;
        SwapHop[] swapPath;
    }

    // -------------------------------------------------------------------------
    // Custom Errors
    // -------------------------------------------------------------------------

    error Unauthorized();
    error ZeroAddress();
    error ReentrantCall();
    error InvalidCallbackCaller();
    error InvalidPoolKind(uint8 poolKind);
    error InvalidSwapPath();
    error InvalidSwapCallbackAmount(int256 owed, uint256 maxIn);
    error MissingSwapCallback(address pool);
    error SwapAmountTooLarge(uint256 amountIn);
    error InconsistentMorphoInput();
    error InsufficientSeizedCollateral(uint256 actual, uint256 minRequired);
    error InsufficientProfit(uint256 profit, uint256 minProfit);
    error InsufficientRepayBalance(uint256 balance, uint256 required);
    error TokenTransferFailed();
    error TokenApproveFailed();
    error NativeTransferFailed();
    error ZeroSwapOutput();
    error InsufficientYieldShares(uint256 actual, uint256 minRequired);

    // -------------------------------------------------------------------------
    // Events
    // -------------------------------------------------------------------------

    event OwnershipTransferStarted(address indexed previousOwner, address indexed newOwner);
    event OwnershipTransferred(address indexed previousOwner, address indexed newOwner);
    event LiquidationExecuted(
        uint8 indexed protocolKind,
        address indexed borrower,
        address indexed debtAsset,
        uint256 debtRepaid,
        uint256 profit
    );

    // -------------------------------------------------------------------------
    // Storage
    // -------------------------------------------------------------------------

    address public owner;
    address public pendingOwner;

    // Per-transaction execution context (EIP-1153 transient storage; HyperEVM is Cancun).
    bool private transient _locked;
    address private transient _activeLender;
    address private transient _activeSwapPool;
    address private transient _activeSwapTokenIn;
    bool private transient _activeSwapZeroForOne;
    uint256 private transient _activeSwapMaxIn;

    // -------------------------------------------------------------------------
    // Modifiers
    // -------------------------------------------------------------------------

    modifier onlyOwner() {
        if (msg.sender != owner) revert Unauthorized();
        _;
    }

    modifier nonReentrant() {
        if (_locked) revert ReentrantCall();
        _locked = true;
        _;
        _locked = false;
    }

    constructor(address initialOwner) {
        if (initialOwner == address(0)) revert ZeroAddress();
        owner = initialOwner;
        emit OwnershipTransferred(address(0), initialOwner);
    }

    receive() external payable {}

    // -------------------------------------------------------------------------
    // Ownership & Treasury Withdrawals
    // -------------------------------------------------------------------------

    function transferOwnership(address newOwner) external onlyOwner {
        if (newOwner == address(0)) revert ZeroAddress();
        pendingOwner = newOwner;
        emit OwnershipTransferStarted(owner, newOwner);
    }

    function acceptOwnership() external {
        if (msg.sender != pendingOwner) revert Unauthorized();
        address prev = owner;
        owner = pendingOwner;
        pendingOwner = address(0);
        emit OwnershipTransferred(prev, owner);
    }

    function withdrawToken(address token, address to, uint256 amount) external onlyOwner {
        if (to == address(0)) revert ZeroAddress();
        _safeTransfer(token, to, amount);
    }

    function withdrawNative(address payable to, uint256 amount) external onlyOwner {
        if (to == address(0)) revert ZeroAddress();
        (bool ok, ) = to.call{value: amount}("");
        if (!ok) revert NativeTransferFailed();
    }

    // -------------------------------------------------------------------------
    // Execution Entrypoints
    // -------------------------------------------------------------------------

    /// @notice Liquidates a Morpho Blue borrower and unwinds the seized collateral inside
    ///         Morpho's `onMorphoLiquidate` callback; Morpho then pulls exactly `repaidAssets`.
    function executeMorphoLiquidation(MorphoLiqParams calldata params)
        external
        onlyOwner
        nonReentrant
    {
        if ((params.seizedAssets == 0) == (params.repaidShares == 0)) revert InconsistentMorphoInput();
        address loanToken = params.marketParams.loanToken;
        uint256 loanBefore = IERC20(loanToken).balanceOf(address(this));
        uint256 collatBefore = IERC20(params.marketParams.collateralToken).balanceOf(address(this));

        _activeLender = params.morpho;
        (, uint256 repaidAssets) = IMorphoBlue(params.morpho).liquidate(
            params.marketParams,
            params.borrower,
            params.seizedAssets,
            params.repaidShares,
            abi.encode(params, loanBefore, collatBefore)
        );
        _activeLender = address(0);

        // The callback already enforced `minProfitLoanToken` before Morpho pulled `repaidAssets`.
        uint256 profit = IERC20(loanToken).balanceOf(address(this)) - loanBefore;
        emit LiquidationExecuted(PROTOCOL_MORPHO, params.borrower, loanToken, repaidAssets, profit);
    }

    /// @notice Executes an atomic HyperLend `flashLoanSimple` liquidation + multi-hop unwind.
    function executeHyperLendLiquidation(HyperLendLiqParams calldata params)
        external
        onlyOwner
        nonReentrant
    {
        _activeLender = params.pool;
        IHyperLendPool(params.pool).flashLoanSimple(
            address(this),
            params.debtAsset,
            params.debtToCover,
            abi.encode(params),
            0
        );
        _activeLender = address(0);
    }

    /// @notice Executes an atomic Euler v2 reverse Dutch auction liquidation funded via Morpho flashLoan.
    function executeEulerLiquidation(EulerLiqParams calldata params)
        external
        onlyOwner
        nonReentrant
    {
        _activeLender = params.flashLender;
        IMorphoBlue(params.flashLender).flashLoan(params.debtAsset, params.repayAssets, abi.encode(params));
        _activeLender = address(0);
    }

    // -------------------------------------------------------------------------
    // Lender Callbacks
    // -------------------------------------------------------------------------

    /// @notice Morpho Blue `liquidate` callback: runs after Morpho transferred the seized
    ///         collateral and before it pulls `repaidAssets` of the loan token.
    function onMorphoLiquidate(uint256 repaidAssets, bytes calldata data) external {
        if (msg.sender != _activeLender || msg.sender == address(0)) revert InvalidCallbackCaller();

        (MorphoLiqParams memory p, uint256 loanBefore, uint256 collatBefore) =
            abi.decode(data, (MorphoLiqParams, uint256, uint256));
        address loanToken = p.marketParams.loanToken;
        address collateralToken = p.marketParams.collateralToken;

        uint256 seized = IERC20(collateralToken).balanceOf(address(this)) - collatBefore;
        if (seized < p.minSeizedCollateral) {
            revert InsufficientSeizedCollateral(seized, p.minSeizedCollateral);
        }
        _unwind(seized, collateralToken, loanToken, p.swapPath);

        uint256 balance = IERC20(loanToken).balanceOf(address(this));
        uint256 repayFloor = loanBefore + repaidAssets;
        if (balance < repayFloor) revert InsufficientRepayBalance(balance, repayFloor);
        uint256 profit = balance - repayFloor;
        if (profit < p.minProfitLoanToken) revert InsufficientProfit(profit, p.minProfitLoanToken);

        _safeApprove(loanToken, msg.sender, repaidAssets);
    }

    /// @notice Morpho Blue `flashLoan` callback (funds the Monad Euler v2 path only).
    function onMorphoFlashLoan(uint256 assets, bytes calldata data) external {
        if (msg.sender != _activeLender || msg.sender == address(0)) revert InvalidCallbackCaller();
        EulerLiqParams memory p = abi.decode(data, (EulerLiqParams));
        _handleEulerLiquidation(assets, p);
    }

    /// @notice HyperLend / Aave v3 `flashLoanSimple` callback.
    function executeOperation(
        address asset,
        uint256 amount,
        uint256 premium,
        address initiator,
        bytes calldata params
    ) external returns (bool) {
        if (
            msg.sender != _activeLender ||
            msg.sender == address(0) ||
            initiator != address(this)
        ) {
            revert InvalidCallbackCaller();
        }

        _handleHyperLendLiquidation(asset, amount, amount + premium, abi.decode(params, (HyperLendLiqParams)));
        return true;
    }

    function _handleHyperLendLiquidation(
        address asset,
        uint256 amount,
        uint256 amountOwed,
        HyperLendLiqParams memory p
    ) internal {
        uint256 balBefore = IERC20(asset).balanceOf(address(this)) - amount;
        uint256 collatBefore = IERC20(p.collateralAsset).balanceOf(address(this));

        _safeApprove(asset, msg.sender, amount);
        IHyperLendPool(msg.sender).liquidationCall(p.collateralAsset, asset, p.borrower, p.debtToCover, false);

        // The seized amount is net of HyperLend's liquidation protocol fee (Aave v3 sends that slice
        // of the bonus to the treasury), so the unwind only ever sells collateral this contract got.
        _unwind(
            IERC20(p.collateralAsset).balanceOf(address(this)) - collatBefore,
            p.collateralAsset,
            asset,
            p.swapPath
        );

        uint256 requiredTotal = balBefore + amountOwed;
        uint256 balAfter = IERC20(asset).balanceOf(address(this));
        if (balAfter < requiredTotal) revert InsufficientRepayBalance(balAfter, requiredTotal);
        uint256 profit = balAfter - requiredTotal;
        if (profit < p.minProfitDebtToken) revert InsufficientProfit(profit, p.minProfitDebtToken);

        _safeApprove(asset, msg.sender, amountOwed);
        emit LiquidationExecuted(PROTOCOL_HYPERLEND, p.borrower, asset, amount, profit);
    }

    // -------------------------------------------------------------------------
    // Euler v2 (Monad) handler
    // -------------------------------------------------------------------------

    function _handleEulerLiquidation(uint256 assets, EulerLiqParams memory p) internal {
        uint256 balBefore = IERC20(p.debtAsset).balanceOf(address(this)) - assets;
        uint256 sharesBefore = IERC4626(p.collateralVault).balanceOf(address(this));

        _safeApprove(p.debtAsset, p.liabilityVault, assets);

        // EVC batch:
        // 0. Enable liabilityVault as controller for address(this) (EVC self-call uses address(0)).
        // 1. Liquidate violator, inheriting debt + collateralVault shares (`minYieldShares` in shares).
        // 2. Repay inherited liability in full.
        // 3. Disable controller before deferred EVC account-status checks run.
        BatchItem[] memory items = new BatchItem[](4);
        items[0] = BatchItem({
            targetContract: p.evc,
            onBehalfOfAccount: address(0),
            value: 0,
            data: abi.encodeCall(IEulerEvc.enableController, (address(this), p.liabilityVault))
        });
        items[1] = BatchItem({
            targetContract: p.liabilityVault,
            onBehalfOfAccount: address(this),
            value: 0,
            data: abi.encodeCall(
                IEulerVault.liquidate,
                (p.violator, p.collateralVault, p.repayAssets, p.minYieldShares)
            )
        });
        items[2] = BatchItem({
            targetContract: p.liabilityVault,
            onBehalfOfAccount: address(this),
            value: 0,
            data: abi.encodeCall(IEulerVault.repay, (type(uint256).max, address(this)))
        });
        items[3] = BatchItem({
            targetContract: p.liabilityVault,
            onBehalfOfAccount: address(this),
            value: 0,
            data: abi.encodeCall(IEulerVault.disableController, ())
        });
        IEulerEvc(p.evc).batch(items);

        // Clear any leftover approval on liabilityVault so no dangling allowance remains.
        _safeApprove(p.debtAsset, p.liabilityVault, 0);

        // Redeem seized EVault ERC-4626 collateral shares into underlying collateral asset.
        uint256 seizedShares = IERC4626(p.collateralVault).balanceOf(address(this)) - sharesBefore;
        if (seizedShares < p.minYieldShares) {
            revert InsufficientYieldShares(seizedShares, p.minYieldShares);
        }
        uint256 seizedAssets = seizedShares > 0
            ? IERC4626(p.collateralVault).redeem(seizedShares, address(this), address(this))
            : 0;
        _unwind(seizedAssets, IERC4626(p.collateralVault).asset(), p.debtAsset, p.swapPath);

        uint256 balAfter = IERC20(p.debtAsset).balanceOf(address(this));
        uint256 requiredTotal = balBefore + assets;
        if (balAfter < requiredTotal) revert InsufficientRepayBalance(balAfter, requiredTotal);
        uint256 profit = balAfter - requiredTotal;
        if (profit < p.minProfitDebtToken) revert InsufficientProfit(profit, p.minProfitDebtToken);

        _safeApprove(p.debtAsset, p.flashLender, assets);
        emit LiquidationExecuted(PROTOCOL_EULER, p.violator, p.debtAsset, assets, profit);
    }

    // -------------------------------------------------------------------------
    // Direct Multi-Hop AMM Unwind (UniV3 / Algebra / UniV2)
    // -------------------------------------------------------------------------

    /// @dev Sells `amountIn` of `tokenIn` along `path` into `tokenOut`. Same-token positions need an
    ///      empty path; otherwise the path must start at `tokenIn`, chain hop-to-hop, and end at
    ///      `tokenOut`, so a misconfigured route reverts with `InvalidSwapPath` instead of leaving
    ///      the contract holding an unexpected token.
    function _unwind(uint256 amountIn, address tokenIn, address tokenOut, SwapHop[] memory path)
        internal
        returns (uint256 current)
    {
        uint256 len = path.length;
        if (tokenIn == tokenOut) {
            if (len != 0) revert InvalidSwapPath();
            return amountIn;
        }
        if (len == 0 || path[0].tokenIn != tokenIn || path[len - 1].tokenOut != tokenOut) {
            revert InvalidSwapPath();
        }
        if (amountIn == 0) return 0;

        current = amountIn;
        for (uint256 i = 0; i < len; ) {
            SwapHop memory hop = path[i];
            if (i > 0 && hop.tokenIn != path[i - 1].tokenOut) revert InvalidSwapPath();
            if (hop.poolKind == POOL_KIND_UNIV3 || hop.poolKind == POOL_KIND_ALGEBRA) {
                current = _swapConcentrated(hop, current);
            } else if (hop.poolKind == POOL_KIND_UNIV2) {
                current = _swapUniV2(hop, current);
            } else {
                revert InvalidPoolKind(hop.poolKind);
            }
            if (current == 0) revert ZeroSwapOutput();
            unchecked {
                ++i;
            }
        }
    }

    function _swapConcentrated(SwapHop memory hop, uint256 amountIn) internal returns (uint256 amountOut) {
        _activeSwapPool = hop.pool;
        _activeSwapTokenIn = hop.tokenIn;
        _activeSwapZeroForOne = hop.zeroForOne;
        _activeSwapMaxIn = amountIn;
        uint160 sqrtLimit = hop.zeroForOne ? MIN_SQRT_RATIO_PLUS_ONE : MAX_SQRT_RATIO_MINUS_ONE;
        // forge-lint: disable-next-line(unsafe-typecast) int256.max is positive and fits uint256
        if (amountIn > uint256(type(int256).max)) revert SwapAmountTooLarge(amountIn);
        (int256 amount0, int256 amount1) = IConcentratedLiquidityPool(hop.pool).swap(
            address(this),
            hop.zeroForOne,
            // forge-lint: disable-next-line(unsafe-typecast) bounded by the check above
            int256(amountIn),
            sqrtLimit,
            ""
        );
        // The callback clears `_activeSwapPool` after paying; a pool that never asked to be paid
        // did not execute the swap we expect.
        if (_activeSwapPool != address(0)) revert MissingSwapCallback(hop.pool);
        int256 outDelta = hop.zeroForOne ? amount1 : amount0;
        if (outDelta >= 0) revert ZeroSwapOutput();
        // forge-lint: disable-next-line(unsafe-typecast) outDelta < 0, so -outDelta is positive
        amountOut = uint256(-outDelta);
    }

    function _swapUniV2(SwapHop memory hop, uint256 amountIn) internal returns (uint256 amountOut) {
        (uint112 r0, uint112 r1, ) = IUniswapV2Pair(hop.pool).getReserves();
        (uint256 rIn, uint256 rOut) = hop.zeroForOne
            ? (uint256(r0), uint256(r1))
            : (uint256(r1), uint256(r0));
        uint256 amountInWithFee = amountIn * (1_000_000 - uint256(hop.feePpm));
        amountOut = (amountInWithFee * rOut) / (rIn * 1_000_000 + amountInWithFee);
        _safeTransfer(hop.tokenIn, hop.pool, amountIn);
        (uint256 a0Out, uint256 a1Out) = hop.zeroForOne
            ? (uint256(0), amountOut)
            : (amountOut, uint256(0));
        IUniswapV2Pair(hop.pool).swap(a0Out, a1Out, address(this), "");
    }

    /// @notice Uniswap V3 swap callback.
    function uniswapV3SwapCallback(int256 amount0Delta, int256 amount1Delta, bytes calldata) external {
        _paySwapCallback(amount0Delta, amount1Delta);
    }

    /// @notice Algebra Integral (HyperSwap / Project X style) swap callback.
    function algebraSwapCallback(int256 amount0Delta, int256 amount1Delta, bytes calldata) external {
        _paySwapCallback(amount0Delta, amount1Delta);
    }

    function _paySwapCallback(int256 amount0Delta, int256 amount1Delta) internal {
        address pool = _activeSwapPool;
        if (msg.sender != pool || pool == address(0)) revert InvalidCallbackCaller();
        int256 owed = _activeSwapZeroForOne ? amount0Delta : amount1Delta;
        uint256 maxIn = _activeSwapMaxIn;
        if (owed <= 0) revert InvalidSwapCallbackAmount(owed, maxIn);
        // forge-lint: disable-next-line(unsafe-typecast) owed > 0 checked above
        uint256 payment = uint256(owed);
        if (payment > maxIn) revert InvalidSwapCallbackAmount(owed, maxIn);
        _activeSwapPool = address(0);
        _safeTransfer(_activeSwapTokenIn, pool, payment);
    }

    // -------------------------------------------------------------------------
    // Safe ERC-20 Helpers (Handles non-standard USDT0/legacy bool returns)
    // -------------------------------------------------------------------------

    function _safeTransfer(address token, address to, uint256 value) internal {
        (bool ok, bytes memory data) =
            token.call(abi.encodeWithSelector(IERC20.transfer.selector, to, value));
        if (!ok || (data.length != 0 && !abi.decode(data, (bool)))) {
            revert TokenTransferFailed();
        }
    }

    function _safeApprove(address token, address spender, uint256 value) internal {
        // Reset-to-zero pattern avoids revert on legacy USDT-like tokens when allowance > 0.
        (bool ok0, ) = token.call(abi.encodeWithSelector(IERC20.approve.selector, spender, 0));
        if (!ok0) revert TokenApproveFailed();
        (bool ok, bytes memory data) =
            token.call(abi.encodeWithSelector(IERC20.approve.selector, spender, value));
        if (!ok || (data.length != 0 && !abi.decode(data, (bool)))) {
            revert TokenApproveFailed();
        }
    }
}
