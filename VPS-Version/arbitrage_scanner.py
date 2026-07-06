"""
arbitrage_scanner.py — Scans pool pairs for arbitrage opportunities.

For every token with both a PumpSwap pool and at least one Meteora pool
(DLMM or DAMM V2), compute:
  - Real-time price on PumpSwap (CP AMM)
  - Real-time price on Meteora (DLMM bin-walking / DAMM V2 CL math)
  - Profit after all fees: JupLend (0.05%) + PumpSwap (1.25%) + Meteora fees
    + tx fees + Raptor fee
  - Ternary search for optimal entry size
  - Pick the most profitable trade across all pairs

All math uses float approximations. On-chain truncation/rounding is handled
by Raptor at execution time.
"""

from __future__ import annotations

import time
from typing import Optional

from pool_decoder import (
    dlmm_price_from_active_id,
    dlmm_quote_swap,
    damm_v2_price_from_sqrt,
    damm_v2_quote_swap,
    SOL_MINT_STR,
)

# ── Fee constants ───────────────────────────────────────────────────────
JUPLEND_FEE_FRAC = 0.0005   # 0.05%
PUMPSWAP_FEE_FRAC = 0.0125  # 1.25%
TX_FEE_SOL = 0.000015        # ~0.000015 SOL per tx
RAPTOR_FEE_FRAC = 0.0        # Configurable, taken from output

TERNARY_ITERATIONS = 60


class ArbitrageScanner:
    """Continuously evaluates all token pairs for arbitrage opportunities.

    Usage:
        scanner = ArbitrageScanner(state_manager, sol_price_feed)
        opp = scanner.find_best_opportunity()  # call in hot loop
    """

    def __init__(self, state_manager, sol_price_feed):
        self.state = state_manager
        self.sol_price = sol_price_feed

    # ── Price from single pool ──────────────────────────────────────────
    def _get_pumpswap_price(self, pool: dict) -> Optional[float]:
        return float(pool.get("price", 0) or 0)

    def _get_dlmm_price(self, pool: dict) -> Optional[float]:
        active_id = pool.get("active_id", 0)
        bin_step = pool.get("bin_step", 25)
        return dlmm_price_from_active_id(active_id, bin_step)

    def _get_damm_v2_price(self, pool: dict) -> Optional[float]:
        sqrt_price = pool.get("sqrt_price", 0)
        if sqrt_price:
            return damm_v2_price_from_sqrt(int(sqrt_price))
        return float(pool.get("price", 0) or 0)

    # ── Quote helpers ───────────────────────────────────────────────────
    def _quote_pumpswap(self, pool: dict, amount_in: float, swap_for_y: bool) -> float:
        """Constant-product quote. swap_for_y=True: token→quote (sell)."""
        if amount_in <= 0:
            return 0.0
        token_reserve = float(pool.get("base_reserve", 0) or 0)
        quote_reserve = float(pool.get("quote_reserve", 0) or 0)
        if token_reserve <= 0 or quote_reserve <= 0:
            return 0.0

        fee_frac = PUMPSWAP_FEE_FRAC
        eff_in = amount_in * (1 - fee_frac)

        if swap_for_y:
            # Selling token for quote
            return (quote_reserve * eff_in) / (token_reserve + eff_in)
        else:
            # Buying token with quote
            return (token_reserve * eff_in) / (quote_reserve + eff_in)

    def _quote_dlmm(self, pool: dict, amount_in: float, swap_for_y: bool) -> float:
        """DLMM bin-walking quote. Uses pool's stored bins or falls back to price."""
        active_id = pool.get("active_id", 0)
        bin_step = pool.get("bin_step", 25)
        bins = pool.get("bins", [])
        if bins:
            return dlmm_quote_swap(amount_in, swap_for_y, active_id, bin_step, bins)
        # Fallback: approximate from price
        price = self._get_dlmm_price(pool)
        if price <= 0:
            return 0.0
        fee_frac = float(pool.get("fee_pct", 0.3) or 0.3) / 100
        eff_in = amount_in * (1 - fee_frac)
        return eff_in * price if swap_for_y else eff_in / price

    def _quote_damm_v2(self, pool: dict, amount_in: float, swap_for_y: bool) -> float:
        """DAMM V2 concentrated-liquidity quote."""
        sqrt_price = int(pool.get("sqrt_price", 0))
        liquidity = float(pool.get("liquidity", 0) or 0)
        sqrt_min = int(pool.get("sqrt_min_price", 0))
        sqrt_max = int(pool.get("sqrt_max_price", 0))
        fee_pct = float(pool.get("fee_pct", 0.3) or 0.3)

        return damm_v2_quote_swap(
            amount_in, swap_for_y, sqrt_price, liquidity,
            sqrt_min, sqrt_max, fee_pct,
        )

    # ── Meteora fee extraction ──────────────────────────────────────────
    def _get_meteora_fee_pct(self, pool: dict) -> float:
        """Extract the total fee percent from a Meteora pool."""
        base_fee = pool.get("base_fee_pct") or pool.get("pool_fees", {}).get("base_fee_pct")
        max_fee = pool.get("max_fee_pct") or pool.get("pool_fees", {}).get("max_fee_pct")
        dynamic_fee = pool.get("dynamic_fee_pct") or pool.get("pool_fees", {}).get("dynamic_fee_pct")
        total_fee = pool.get("total_fee_pct") or pool.get("pool_fees", {}).get("total_fee_pct")

        if total_fee is not None:
            return float(total_fee)
        if dynamic_fee is not None:
            fee = float(dynamic_fee)
            if max_fee is not None:
                fee = min(fee, float(max_fee))
            return fee
        if base_fee is not None:
            fee = float(base_fee)
            if dynamic_fee is not None:
                fee += float(dynamic_fee)
            if max_fee is not None:
                fee = min(fee, float(max_fee))
            return fee
        # No fee info — use a reasonable default for Meteora pools
        return 0.3

    # ── Unified quote dispatcher ────────────────────────────────────────
    def _quote_pool(self, pool: dict, amount_in: float, borrow_asset: str,
                    direction: str) -> float:
        """
        Quote a swap through any pool type.
        direction="buy": spend borrow_asset to get token (quote → token)
        direction="sell": sell token to get borrow_asset (token → quote)
        """
        pool_type = pool.get("pool_type")
        quote_mint = pool.get("quote_mint", SOL_MINT_STR)

        if direction == "buy":
            swap_for_y = (quote_mint == SOL_MINT_STR or quote_mint == "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v")
        else:
            swap_for_y = not (quote_mint == SOL_MINT_STR or quote_mint == "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v")

        if pool_type == "pumpswap":
            return self._quote_pumpswap(pool, amount_in, swap_for_y)
        elif pool_type == "dlmm":
            return self._quote_dlmm(pool, amount_in, swap_for_y)
        elif pool_type == "damm_v2":
            return self._quote_damm_v2(pool, amount_in, swap_for_y)
        # Fallback: CP
        return self._quote_pumpswap(pool, amount_in, swap_for_y)

    # ── Profit calculation ──────────────────────────────────────────────
    def _profit_2hop(self, x: float, buy_pool: dict, sell_pool: dict,
                     borrow_asset: str) -> float:
        """2-hop profit: borrow → buy token → sell token → repay."""
        # Leg 1: buy token on cheap pool
        tokens_out = self._quote_pool(buy_pool, x, borrow_asset, "buy")
        if tokens_out <= 0:
            return -999999.0

        # Leg 2: sell token on expensive pool
        quote_back = self._quote_pool(sell_pool, tokens_out, borrow_asset, "sell")
        if quote_back <= 0:
            return -999999.0

        juplend = x * JUPLEND_FEE_FRAC
        tx_fee = TX_FEE_SOL if borrow_asset == "SOL" else (TX_FEE_SOL * 150.0)
        raptor_fee = quote_back * RAPTOR_FEE_FRAC

        return quote_back - x - juplend - tx_fee - raptor_fee

    def _profit_3hop(self, x: float, buy_pool: dict, sell_pool: dict,
                     borrow_asset: str, other_asset: str) -> float:
        """3-hop profit: borrow X → buy token → sell for Y → bridge back to X."""
        tokens_out = self._quote_pool(buy_pool, x, borrow_asset, "buy")
        if tokens_out <= 0:
            return -999999.0

        other_out = self._quote_pool(sell_pool, tokens_out, other_asset, "sell")
        if other_out <= 0:
            return -999999.0

        sol_price = self.sol_price.latest_price
        if borrow_asset == "SOL":
            borrow_back = other_out / sol_price if sol_price > 0 else 0
        else:
            borrow_back = other_out * sol_price if sol_price > 0 else 0

        juplend = x * JUPLEND_FEE_FRAC
        tx_fee = TX_FEE_SOL if borrow_asset == "SOL" else (TX_FEE_SOL * 150.0)
        raptor_fee = borrow_back * RAPTOR_FEE_FRAC

        return borrow_back - x - juplend - tx_fee - raptor_fee

    # ── Ternary search for optimal entry ────────────────────────────────
    def _find_optimal_entry(self, buy_pool: dict, sell_pool: dict,
                            borrow_asset: str) -> dict:
        """Find optimal entry size via ternary search (2-hop)."""
        reserve = float(buy_pool.get("quote_reserve", 0) or 0)
        if reserve <= 0:
            reserve = float(sell_pool.get("quote_reserve", 0) or 0)
        hi = max(1e-9, reserve * 0.5)
        if hi <= 0:
            return {"entry": 0, "profit": 0}

        lo = 0.0
        for _ in range(TERNARY_ITERATIONS):
            m1 = lo + (hi - lo) / 3
            m2 = hi - (hi - lo) / 3
            p1 = self._profit_2hop(m1, buy_pool, sell_pool, borrow_asset)
            p2 = self._profit_2hop(m2, buy_pool, sell_pool, borrow_asset)
            if p1 < p2:
                lo = m1
            else:
                hi = m2

        entry = (lo + hi) / 2
        profit = self._profit_2hop(entry, buy_pool, sell_pool, borrow_asset)
        return {"entry": entry, "profit": profit}

    def _find_optimal_entry_3hop(self, buy_pool: dict, sell_pool: dict,
                                  borrow_asset: str, other_asset: str) -> dict:
        reserve = float(buy_pool.get("quote_reserve", 0) or 0)
        if reserve <= 0:
            reserve = float(sell_pool.get("quote_reserve", 0) or 0)
        hi = max(1e-9, reserve * 0.5)
        if hi <= 0:
            return {"entry": 0, "profit": 0}

        lo = 0.0
        for _ in range(TERNARY_ITERATIONS):
            m1 = lo + (hi - lo) / 3
            m2 = hi - (hi - lo) / 3
            p1 = self._profit_3hop(m1, buy_pool, sell_pool, borrow_asset, other_asset)
            p2 = self._profit_3hop(m2, buy_pool, sell_pool, borrow_asset, other_asset)
            if p1 < p2:
                lo = m1
            else:
                hi = m2

        entry = (lo + hi) / 2
        profit = self._profit_3hop(entry, buy_pool, sell_pool, borrow_asset, other_asset)
        return {"entry": entry, "profit": profit}

    # ── Opportunity scanner ─────────────────────────────────────────────
    def find_best_opportunity(self, min_profit: float = 0.01) -> Optional[dict]:
        """
        Scan all tracked pools and return the single most profitable trade.
        Returns None if no trade meets the minimum profit threshold.
        """
        pools = self.state.pools
        sol_price = self.sol_price.latest_price

        # Group pools by token mint
        by_mint: dict = {}

        for pool_type in ("pumpswap", "dlmm", "damm_v2"):
            for addr, pool in pools.get(pool_type, {}).items():
                mint = pool.get("mint") or pool.get("base_mint") or pool.get("token_x_mint") or pool.get("token_a_mint")
                if not mint:
                    continue
                # Extract quote mint to determine asset
                quote_mint = pool.get("quote_mint") or pool.get("token_y_mint") or pool.get("token_b_mint", SOL_MINT_STR)
                is_sol = quote_mint == SOL_MINT_STR
                is_usdc = quote_mint == "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"

                if not (is_sol or is_usdc):
                    continue

                asset = "SOL" if is_sol else "USDC"
                if mint not in by_mint:
                    by_mint[mint] = {"sol": [], "usdc": []}
                by_mint[mint][asset.lower()].append((addr, pool_type, pool))

        best_opp = None
        best_profit = -999999.0

        for mint, groups in by_mint.items():
            # ── 2-hop: same asset pair ──
            for asset_name in ("SOL", "USDC"):
                asset_key = asset_name.lower()
                pools_list = groups.get(asset_key, [])
                if len(pools_list) < 2:
                    continue

                for i in range(len(pools_list)):
                    for j in range(len(pools_list)):
                        if i == j:
                            continue
                        addr1, type1, pool1 = pools_list[i]
                        addr2, type2, pool2 = pools_list[j]

                        # Determine buy/sell based on price
                        price1 = self._get_price(pool1, type1)
                        price2 = self._get_price(pool2, type2)
                        if price1 <= 0 or price2 <= 0:
                            continue

                        if price1 < price2:
                            buy_pool, sell_pool = pool1, pool2
                        else:
                            buy_pool, sell_pool = pool2, pool1

                        result = self._find_optimal_entry(buy_pool, sell_pool, asset_name)
                        net_profit = result["profit"]

                        if net_profit > best_profit and net_profit >= min_profit:
                            best_profit = net_profit
                            best_opp = {
                                "mode": "2hop",
                                "mint": mint,
                                "borrow_asset": asset_name,
                                "buy_pool_address": buy_pool.get("pool_address"),
                                "sell_pool_address": sell_pool.get("pool_address"),
                                "buy_pool_type": buy_pool.get("pool_type"),
                                "sell_pool_type": sell_pool.get("pool_type"),
                                "opt_entry": result["entry"],
                                "opt_profit": net_profit,
                                "price_diff_pct": abs(price2 - price1) / min(price1, price2) * 100 if min(price1, price2) > 0 else 0,
                            }

            # ── 3-hop: cross-asset (SOL pool ↔ USDC pool) ──
            sol_pools = groups.get("sol", [])
            usdc_pools = groups.get("usdc", [])
            if sol_pools and usdc_pools:
                # Borrow SOL, buy on SOL pool, sell on USDC pool
                for buy_addr, buy_type, buy_pool in sol_pools:
                    for sell_addr, sell_type, sell_pool in usdc_pools:
                        result = self._find_optimal_entry_3hop(buy_pool, sell_pool, "SOL", "USDC")
                        if result["profit"] > best_profit and result["profit"] >= min_profit:
                            best_profit = result["profit"]
                            best_opp = {
                                "mode": "3hop",
                                "mint": mint,
                                "borrow_asset": "SOL",
                                "other_asset": "USDC",
                                "buy_pool_address": buy_pool.get("pool_address"),
                                "sell_pool_address": sell_pool.get("pool_address"),
                                "buy_pool_type": buy_pool.get("pool_type"),
                                "sell_pool_type": sell_pool.get("pool_type"),
                                "opt_entry": result["entry"],
                                "opt_profit": result["profit"],
                            }

                # Borrow USDC, buy on USDC pool, sell on SOL pool
                for buy_addr, buy_type, buy_pool in usdc_pools:
                    for sell_addr, sell_type, sell_pool in sol_pools:
                        result = self._find_optimal_entry_3hop(buy_pool, sell_pool, "USDC", "SOL")
                        if result["profit"] > best_profit and result["profit"] >= min_profit:
                            best_profit = result["profit"]
                            best_opp = {
                                "mode": "3hop",
                                "mint": mint,
                                "borrow_asset": "USDC",
                                "other_asset": "SOL",
                                "buy_pool_address": buy_pool.get("pool_address"),
                                "sell_pool_address": sell_pool.get("pool_address"),
                                "buy_pool_type": buy_pool.get("pool_type"),
                                "sell_pool_type": sell_pool.get("pool_type"),
                                "opt_entry": result["entry"],
                                "opt_profit": result["profit"],
                            }

        return best_opp

    def _get_price(self, pool: dict, pool_type: str) -> float:
        if pool_type == "pumpswap":
            price = self._get_pumpswap_price(pool)
        elif pool_type == "dlmm":
            price = self._get_dlmm_price(pool)
        elif pool_type == "damm_v2":
            price = self._get_damm_v2_price(pool)
        else:
            price = float(pool.get("price", 0) or 0)
        return price
