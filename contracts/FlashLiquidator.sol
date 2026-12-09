// SPDX-License-Identifier: MIT
pragma solidity ^0.8.24;

/// @title FlashLiquidator
/// @notice Minimal, <1.6M-gas atomic flash-loan liquidator for:
///         - Morpho Blue (HyperEVM 999 & Monad 143, 0 bps flashLoan)
///         - HyperLend Aave-v3 Pool (HyperEVM 999, 4 bps flashLoanSimple)
///         - Euler v2 EVC + EVault Reverse Dutch Auction (Monad 143)
///
/// @dev Security invariants:
///      1. Strictly `onlyOwner` entrypoints and withdrawals (2-step ownership transfer).
///      2. Transient callback lock (`_activeFlashLender` / `_activeSwapPool`) ensures only the
///         expected lender or pool currently mid-execution can invoke callbacks.
///      3. Every liquidation path enforces `profit >= minProfit` on-chain and reverts atomically
///         if post-unwind debt-token balance fails to cover `repay + flashFee + minProfit`.
///      4. Direct pool `swap()` callbacks (Uniswap V3, Algebra, Uniswap V2) avoid router overhead
///         so 3-hop HyperEVM unwinds stay comfortably below the 1.8M small-block gas cap.
///      5. Zero unlimited approvals left dangling after flash-loan repayment.
///
/// NOTE: Audit independently before mainnet deployment.

interface IERC20 {
    function balanceOf(address account) external view returns (uint256);
    function transfer(address to, uint256 value) external returns (bool);
    function approve(address spender, uint256 value) external returns (bool);
}

interface IERC4626 {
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

interface IUniswapV3Pool {
    function swap(
        address recipient,
        bool zeroForOne,
        int256 amountSpecified,
        uint160 sqrtPriceLimitX96,
        bytes calldata data
    ) external returns (int256 amount0, int256 amount1);
}

interface IAlgebraPool {
    function swap(
        address recipient,
        bool zeroForOne,
        int256 amountSpecified,
        uint160 limitSqrtPrice,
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

    uint8 internal constant FLASH_KIND_MORPHO = 1;
    uint8 internal constant FLASH_KIND_EULER = 2;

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

    struct MorphoLiqParams {
        address morpho;
        MarketParams marketParams;
        address borrower;
        uint256 flashBorrowAssets;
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
    error InsufficientSeizedCollateral(uint256 actual, uint256 minRequired);
    error InsufficientProfit(uint256 profit, uint256 minProfit);
    error InsufficientRepayBalance(uint256 balance, uint256 required);
    error TokenTransferFailed();
    error TokenApproveFailed();
    error NativeTransferFailed();
    error ZeroSwapOutput();
    error ZeroRepaidShares();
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

    uint256 private _locked;
    address private _activeFlashLender;
    address private _activeSwapPool;
    address private _activeSwapTokenIn;

    // -------------------------------------------------------------------------
    // Modifiers
    // -------------------------------------------------------------------------

    modifier onlyOwner() {
        if (msg.sender != owner) revert Unauthorized();
        _;
    }

    modifier nonReentrant() {
        if (_locked == 1) revert ReentrantCall();
        _locked = 1;
        _;
        _locked = 0;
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

    /// @notice Executes an atomic 0-bps Morpho Blue flash-loan liquidation (by `repaidShares`) + multi-hop unwind.
    /// @dev Flash-borrows `flashBorrowAssets` (exact `toAssetsUp(repaidShares)` + safety buffer) so
    ///      Morpho upward rounding and 1-block interest accrual never revert on allowance; unused
    ///      loan tokens remain in `address(this)` and are returned cleanly when Morpho pulls `assets`.
    function executeMorphoLiquidation(MorphoLiqParams calldata params)
        external
        onlyOwner
        nonReentrant
    {
        if (params.repaidShares == 0) revert ZeroRepaidShares();
        _activeFlashLender = params.morpho;
        bytes memory payload = abi.encode(FLASH_KIND_MORPHO, params);
        IMorphoBlue(params.morpho).flashLoan(
            params.marketParams.loanToken,
            params.flashBorrowAssets,
            payload
        );
        _activeFlashLender = address(0);
    }

    /// @notice Executes an atomic HyperLend `flashLoanSimple` liquidation + multi-hop unwind.
    function executeHyperLendLiquidation(HyperLendLiqParams calldata params)
        external
        onlyOwner
        nonReentrant
    {
        _activeFlashLender = params.pool;
        bytes memory payload = abi.encode(params);
        IHyperLendPool(params.pool).flashLoanSimple(
            address(this),
            params.debtAsset,
            params.debtToCover,
            payload,
            0
        );
        _activeFlashLender = address(0);
    }

    /// @notice Executes an atomic Euler v2 reverse Dutch auction liquidation funded via Morpho flashLoan.
    function executeEulerLiquidation(EulerLiqParams calldata params)
        external
        onlyOwner
        nonReentrant
    {
        _activeFlashLender = params.flashLender;
        bytes memory payload = abi.encode(FLASH_KIND_EULER, params);
        IMorphoBlue(params.flashLender).flashLoan(
            params.debtAsset,
            params.repayAssets,
            payload
        );
        _activeFlashLender = address(0);
    }

    // -------------------------------------------------------------------------
    // Flash-Loan Callbacks
    // -------------------------------------------------------------------------

    /// @notice Morpho Blue flashLoan callback (serves both Morpho liquidations and Monad Euler v2).
    function onMorphoFlashLoan(uint256 assets, bytes calldata data) external {
        if (msg.sender != _activeFlashLender || _activeFlashLender == address(0)) {
            revert InvalidCallbackCaller();
        }

        uint8 flashKind = abi.decode(data, (uint8));
        if (flashKind == FLASH_KIND_MORPHO) {
            (, MorphoLiqParams memory p) = abi.decode(data, (uint8, MorphoLiqParams));
            _handleMorphoLiquidation(assets, p);
        } else if (flashKind == FLASH_KIND_EULER) {
            (, EulerLiqParams memory p) = abi.decode(data, (uint8, EulerLiqParams));
            _handleEulerLiquidation(assets, p);
        } else {
            revert InvalidCallbackCaller();
        }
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
            msg.sender != _activeFlashLender ||
            _activeFlashLender == address(0) ||
            initiator != address(this)
        ) {
            revert InvalidCallbackCaller();
        }

        HyperLendLiqParams memory p = abi.decode(params, (HyperLendLiqParams));
        uint256 balBefore = IERC20(asset).balanceOf(address(this)) - amount;
        uint256 collatBefore = IERC20(p.collateralAsset).balanceOf(address(this));

        _safeApprove(asset, p.pool, amount);
        IHyperLendPool(p.pool).liquidationCall(
            p.collateralAsset,
            asset,
            p.borrower,
            p.debtToCover,
            false
        );

        uint256 seized = IERC20(p.collateralAsset).balanceOf(address(this)) - collatBefore;
        if (p.collateralAsset != asset && seized > 0) {
            _unwindPath(seized, p.swapPath);
        }

        uint256 amountOwed = amount + premium;
        uint256 balAfter = IERC20(asset).balanceOf(address(this));
        uint256 requiredTotal = balBefore + amountOwed;
        if (balAfter < requiredTotal) {
            revert InsufficientRepayBalance(balAfter, requiredTotal);
        }
        uint256 profit = balAfter - requiredTotal;
        if (profit < p.minProfitDebtToken) {
            revert InsufficientProfit(profit, p.minProfitDebtToken);
        }

        _safeApprove(asset, p.pool, amountOwed);
        emit LiquidationExecuted(1, p.borrower, asset, amount, profit);
        return true;
    }

    // -------------------------------------------------------------------------
    // Internal Liquidation Handlers
    // -------------------------------------------------------------------------

    function _handleMorphoLiquidation(uint256 assets, MorphoLiqParams memory p) internal {
        address loanToken = p.marketParams.loanToken;
        address collateralToken = p.marketParams.collateralToken;

        uint256 balBefore = IERC20(loanToken).balanceOf(address(this)) - assets;
        uint256 collatBefore = IERC20(collateralToken).balanceOf(address(this));

        _safeApprove(loanToken, p.morpho, assets);
        // Liquidate strictly by `repaidShares` (`seizedAssets = 0`) so Morpho computes exact
        // `repaidAssets = toAssetsUp(repaidShares)` without share-underflow or allowance reverts.
        // Any unused safety buffer (`assets - repaidAssets`) remains in this contract and is
        // returned to Morpho as part of the full `assets` flash-loan repayment below.
        (uint256 seizedAssets, uint256 repaidAssets) = IMorphoBlue(p.morpho).liquidate(
            p.marketParams,
            p.borrower,
            0,
            p.repaidShares,
            ""
        );

        uint256 seized = IERC20(collateralToken).balanceOf(address(this)) - collatBefore;
        if (seized < p.minSeizedCollateral || seizedAssets < p.minSeizedCollateral) {
            revert InsufficientSeizedCollateral(seized, p.minSeizedCollateral);
        }

        if (collateralToken != loanToken && seized > 0) {
            _unwindPath(seized, p.swapPath);
        }

        uint256 balAfter = IERC20(loanToken).balanceOf(address(this));
        uint256 requiredTotal = balBefore + assets;
        if (balAfter < requiredTotal) {
            revert InsufficientRepayBalance(balAfter, requiredTotal);
        }
        uint256 profit = balAfter - requiredTotal;
        if (profit < p.minProfitLoanToken) {
            revert InsufficientProfit(profit, p.minProfitLoanToken);
        }

        // Exact approval for Morpho Blue `transferFrom` flash-loan repayment (resets unused
        // liquidation allowance to 0 first; 0 bps flash fee).
        _safeApprove(loanToken, p.morpho, assets);
        emit LiquidationExecuted(0, p.borrower, loanToken, repaidAssets, profit);
    }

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

        if (seizedAssets > 0 && p.swapPath.length > 0) {
            _unwindPath(seizedAssets, p.swapPath);
        }

        uint256 balAfter = IERC20(p.debtAsset).balanceOf(address(this));
        uint256 requiredTotal = balBefore + assets;
        if (balAfter < requiredTotal) {
            revert InsufficientRepayBalance(balAfter, requiredTotal);
        }
        uint256 profit = balAfter - requiredTotal;
        if (profit < p.minProfitDebtToken) {
            revert InsufficientProfit(profit, p.minProfitDebtToken);
        }

        _safeApprove(p.debtAsset, p.flashLender, assets);
        emit LiquidationExecuted(2, p.violator, p.debtAsset, assets, profit);
    }

    // -------------------------------------------------------------------------
    // Direct Multi-Hop AMM Unwind (UniV3 / Algebra / UniV2)
    // -------------------------------------------------------------------------

    function _unwindPath(uint256 amountIn, SwapHop[] memory path) internal returns (uint256 current) {
        current = amountIn;
        uint256 len = path.length;
        for (uint256 i = 0; i < len; ) {
            SwapHop memory hop = path[i];
            if (hop.poolKind == POOL_KIND_UNIV3) {
                current = _swapUniV3(hop, current);
            } else if (hop.poolKind == POOL_KIND_ALGEBRA) {
                current = _swapAlgebra(hop, current);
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

    function _swapUniV3(SwapHop memory hop, uint256 amountIn) internal returns (uint256 amountOut) {
        _activeSwapPool = hop.pool;
        _activeSwapTokenIn = hop.tokenIn;
        uint160 sqrtLimit = hop.zeroForOne ? MIN_SQRT_RATIO_PLUS_ONE : MAX_SQRT_RATIO_MINUS_ONE;
        (int256 amount0, int256 amount1) = IUniswapV3Pool(hop.pool).swap(
            address(this),
            hop.zeroForOne,
            int256(amountIn),
            sqrtLimit,
            ""
        );
        _activeSwapPool = address(0);
        _activeSwapTokenIn = address(0);
        amountOut = uint256(-(hop.zeroForOne ? amount1 : amount0));
    }

    function _swapAlgebra(SwapHop memory hop, uint256 amountIn) internal returns (uint256 amountOut) {
        _activeSwapPool = hop.pool;
        _activeSwapTokenIn = hop.tokenIn;
        uint160 sqrtLimit = hop.zeroForOne ? MIN_SQRT_RATIO_PLUS_ONE : MAX_SQRT_RATIO_MINUS_ONE;
        (int256 amount0, int256 amount1) = IAlgebraPool(hop.pool).swap(
            address(this),
            hop.zeroForOne,
            int256(amountIn),
            sqrtLimit,
            ""
        );
        _activeSwapPool = address(0);
        _activeSwapTokenIn = address(0);
        amountOut = uint256(-(hop.zeroForOne ? amount1 : amount0));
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

    /// @notice Uniswap V3 callback paying exact `tokenIn` to the active pool.
    function uniswapV3SwapCallback(int256 amount0Delta, int256 amount1Delta, bytes calldata) external {
        if (msg.sender != _activeSwapPool || _activeSwapPool == address(0)) {
            revert InvalidCallbackCaller();
        }
        uint256 amountToPay = amount0Delta > 0 ? uint256(amount0Delta) : uint256(amount1Delta);
        _safeTransfer(_activeSwapTokenIn, msg.sender, amountToPay);
    }

    /// @notice Algebra / HyperSwap / PRJX dynamic-fee pool callback.
    function algebraSwapCallback(int256 amount0Delta, int256 amount1Delta, bytes calldata) external {
        if (msg.sender != _activeSwapPool || _activeSwapPool == address(0)) {
            revert InvalidCallbackCaller();
        }
        uint256 amountToPay = amount0Delta > 0 ? uint256(amount0Delta) : uint256(amount1Delta);
        _safeTransfer(_activeSwapTokenIn, msg.sender, amountToPay);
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
