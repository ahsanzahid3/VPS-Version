"""
compute_layer.py — Pre-computes accurate swap quotes using real Python pool math.

Architecture:
  Browser (index.html) ──ws:8877──▶ compute_layer ──ws:8765──▶ Feed
                                         │
                                         ├── unified_meteora_damm_v2.py (DAMM V2)
                                         └── unified_dlmm.py (DLMM)

- Forwards ALL feed messages transparently to the browser (same format, same flow)
- Unified "precomputed_opportunities" messages carry accurate optimal-entry values
  for candidate pairs where at least one pool needs non-CP math (DLMM or DAMM V2)
- Each pool's quote uses the correct math: DLMM bin-walking, DAMM V2 CL, CP fallback
- Also broadcasts "damm_v2_opportunities" + "dlmm_opportunities" subsets for
  backward compatibility with existing browser handlers

Usage:
    cd Interface
    python compute_layer.py
  Then connect browser to ws://localhost:8877 (was ws://localhost:8765).
"""

import asyncio
import json
import sys
import os
import time
import traceback
import websockets
import websockets.exceptions  # noqa: F811
from websockets.protocol import State
import logging
from typing import Optional

# ── Path setup: import real pool math from the working Trade-Execution folder ──
TRADE_EXEC_DIR = r"D:\Trading Bots\Test Arbitrage Self\ArbBot-New\Trade-Execution"
if TRADE_EXEC_DIR not in sys.path:
    sys.path.insert(0, TRADE_EXEC_DIR)

# ── Imports ──
from solders.pubkey import Pubkey
from dex_common import _config

# DAMM V2
from unified_meteora_damm_v2 import (
    fetch_damm_v2_pool_keys,
    damm_v2_quote,
    DammV2PoolKeys,
)

# DLMM
from unified_dlmm import (
    fetch_dlmm_pool_keys,
    fetch_bin_arrays_for_swap,
    swap_quote as dlmm_swap_quote,
    DlmmPoolKeys,
    BN as DlmmBN,
)

# ── Constants ──
FEED_URL = "ws://localhost:8765"
COMPUTE_PORT = 8877

SOL_MINT = "So11111111111111111111111111111111111111112"
USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"

# Fixed fees matching the browser's constants
PUMPSWAP_FEE_FRAC = 0.0125
JUPLEND_FEE_FRAC = 0.0005
TX_FEE_SOL = 0.000015

# Number of ternary search iterations for findOptimalEntry
TERNARY_ITERATIONS = 60

# Cache TTLs
DAMM_V2_KEYS_TTL = 60        # seconds
DLMM_CACHE_TTL = 10           # seconds (shorter — bin arrays change with active_id)

# ── Logging ──
logging.basicConfig(
    level=logging.INFO,
    format="[ComputeLayer] %(asctime)s %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("compute")


# ═══════════════════════════════════════════════════════════════════════════
#  Pool cache — mirrors what the browser has (from feed messages)
# ═══════════════════════════════════════════════════════════════════════════
class PoolCache:
    """In-memory pool state, populated from feed messages."""

    def __init__(self):
        # pool_address -> dict with platform, protocol, token_mint, quote_mint,
        #                  quote_asset, price, token_reserve, quote_reserve, fee_pct
        self.pools = {}
        # Reference SOL/USDC price, updated from any SOL/USDC pair pool
        self.sol_usdc_price = 175.0  # sensible default, updated live

    def handle_pumpswap_update(self, data: dict):
        """Store/update a PumpSwap pool from a feed message."""
        if not data or not data.get("pool_address"):
            return
        pa = data["pool_address"]
        quote_mint = data.get("quote_mint", "")
        if quote_mint not in (SOL_MINT, USDC_MINT):
            return
        quote_asset = "SOL" if quote_mint == SOL_MINT else "USDC"
        token_mint = data.get("base_mint") or data.get("mint")

        self.pools[pa] = {
            "pool_address": pa,
            "platform": "pumpswap",
            "protocol": "pump_swap",
            "token_mint": token_mint,
            "quote_mint": quote_mint,
            "quote_asset": quote_asset,
            "price": float(data.get("price", 0) or 0),
            "token_reserve": float(data.get("base_reserve", 0) or 0),
            "quote_reserve": float(data.get("quote_reserve", 0) or 0),
            "fee_pct": PUMPSWAP_FEE_FRAC * 100,
            "updated_at": time.time(),
        }

        # Update SOL/USDC reference price from this pool if it's a SOL/USDC pair
        self._update_sol_usdc_price(token_mint, quote_mint, float(data.get("price", 0) or 0))

    def _update_sol_usdc_price(self, token_mint, quote_mint, price):
        """Track SOL/USDC reference price from any SOL/USDC pool."""
        if token_mint == SOL_MINT and quote_mint == USDC_MINT and price > 0:
            self.sol_usdc_price = price
        elif token_mint == USDC_MINT and quote_mint == SOL_MINT and price > 0:
            self.sol_usdc_price = 1.0 / price if price > 0 else self.sol_usdc_price

    def handle_meteora_update(self, data: dict):
        """Store/update Meteora pools from a feed message."""
        pools_list = data.get("pools", [])
        for raw in pools_list:
            norm = self._normalize_meteora_pool(raw)
            if norm:
                self.pools[norm["pool_address"]] = norm
                # Update SOL/USDC reference price from this pool if it's a SOL/USDC pair
                self._update_sol_usdc_price(
                    norm.get("token_mint"), norm.get("quote_mint"), norm.get("price", 0))

    def _normalize_meteora_pool(self, raw: dict) -> Optional[dict]:
        """Same logic as browser's normalizeMeteoraPool() — extract pool data."""
        addr = raw.get("pool_address") or raw.get("address") or raw.get("pair_address") or raw.get("pool")
        if not addr:
            return None

        def is_quote(m):
            return m == SOL_MINT or m == USDC_MINT

        token_mint = raw.get("base_mint") or raw.get("token_x_mint") or raw.get("tokenXMint")
        if not token_mint and raw.get("token_x"):
            token_mint = raw["token_x"].get("address")
        quote_mint = raw.get("quote_mint") or raw.get("token_y_mint") or raw.get("tokenYMint")
        if not quote_mint and raw.get("token_y"):
            quote_mint = raw["token_y"].get("address")

        # Handle mints array (DAMM v1 style)
        mints = raw.get("pool_token_mints")
        if (not token_mint or not quote_mint) and mints and len(mints) == 2:
            if is_quote(mints[0]):
                quote_mint, token_mint = mints[0], mints[1]
            elif is_quote(mints[1]):
                quote_mint, token_mint = mints[1], mints[0]
            else:
                token_mint, quote_mint = mints[0], mints[1]

        if not token_mint or not quote_mint:
            return None

        token_is_quote = is_quote(token_mint)
        quote_is_quote = is_quote(quote_mint)
        if token_is_quote and quote_is_quote:
            return None
        if not token_is_quote and not quote_is_quote:
            return None
        if token_is_quote and not quote_is_quote:
            token_mint, quote_mint = quote_mint, token_mint

        quote_asset = "SOL" if quote_mint == SOL_MINT else "USDC"

        # Reserves
        token_reserve = raw.get("base_reserve")
        quote_reserve = raw.get("quote_reserve")
        if token_reserve is None and raw.get("token_x") and raw.get("token_x_amount") is not None:
            if raw["token_x"]["address"] == token_mint:
                token_reserve = raw["token_x_amount"]
                quote_reserve = raw["token_y_amount"]
            else:
                token_reserve = raw["token_y_amount"]
                quote_reserve = raw["token_x_amount"]

        token_reserve = float(token_reserve or 0)
        quote_reserve = float(quote_reserve or 0)

        # Price
        price = float(raw.get("current_price") or raw.get("price") or raw.get("pool_price") or 0)
        if not price and token_reserve > 0:
            price = quote_reserve / token_reserve
        if not price:
            return None

        # Fee
        meteora_type = raw.get("meteora_pool_type", "")
        total_fee_pct = raw.get("total_fee_pct")
        base_fee_pct = raw.get("pool_config", {}).get("base_fee_pct") if raw.get("pool_config") else raw.get("base_fee_pct")
        dlmm_dynamic = raw.get("dynamic_fee_pct")
        dynamic_init = raw.get("pool_config", {}).get("dynamic_fee_initialized", False) if raw.get("pool_config") else False
        max_fee_pct = raw.get("pool_config", {}).get("max_fee_pct") if raw.get("pool_config") else raw.get("max_fee_pct")
        onchain_fee_pct = raw.get("onchain_fee_pct")

        fee_pct = None
        if total_fee_pct is not None:
            fee_pct = float(total_fee_pct)
        elif meteora_type == "DLMM" and dlmm_dynamic is not None:
            fee_pct = float(dlmm_dynamic)
            if max_fee_pct is not None:
                fee_pct = min(fee_pct, float(max_fee_pct))
        elif meteora_type == "DAMM v2":
            if onchain_fee_pct is not None:
                fee_pct = float(onchain_fee_pct)
            elif not dynamic_init and base_fee_pct is not None:
                fee_pct = float(base_fee_pct)
        elif base_fee_pct is not None:
            fee_pct = float(base_fee_pct)
            if max_fee_pct is not None:
                fee_pct = min(fee_pct, float(max_fee_pct))

        proto_map = {"DLMM": "dlmm", "DAMM v2": "damm_v2", "DAMM v1": "damm"}
        protocol = proto_map.get(meteora_type, "damm")

        return {
            "pool_address": addr,
            "platform": "meteora",
            "protocol": protocol,
            "meteora_type": meteora_type,
            "token_mint": token_mint,
            "quote_mint": quote_mint,
            "quote_asset": quote_asset,
            "price": price,
            "token_reserve": token_reserve,
            "quote_reserve": quote_reserve,
            "fee_pct": fee_pct,
            "updated_at": time.time(),
        }


# ═══════════════════════════════════════════════════════════════════════════
#  DAMM V2 on-chain pool key fetcher (cached, async wrapper)
# ═══════════════════════════════════════════════════════════════════════════
_damm_v2_keys_cache = {}  # pool_address -> {"pk": DammV2PoolKeys, "fetched_at": float}
_damm_v2_fetching = set()  # prevent concurrent fetches


async def get_damm_v2_pool_keys(pool_address: str) -> Optional[DammV2PoolKeys]:
    """Fetch DAMM V2 pool keys with caching. Runs the RPC call in a thread."""
    now = time.time()
    cached = _damm_v2_keys_cache.get(pool_address)
    if cached and now - cached["fetched_at"] < DAMM_V2_KEYS_TTL:
        return cached["pk"]

    if pool_address in _damm_v2_fetching:
        return None

    _damm_v2_fetching.add(pool_address)
    try:
        pk = await asyncio.get_event_loop().run_in_executor(
            None, fetch_damm_v2_pool_keys, pool_address
        )
        if pk:
            log.info(f"Fetched on-chain keys for DAMM V2 pool {pool_address[:8]}... (fee={pk.base_fee_pct:.4f}%)")
            _damm_v2_keys_cache[pool_address] = {"pk": pk, "fetched_at": now}
            return pk
        else:
            # Fetch returned falsy — keep old cache if it exists, just mark stale
            if pool_address not in _damm_v2_keys_cache:
                _damm_v2_keys_cache[pool_address] = {"pk": None, "fetched_at": now}
            return None
    except Exception as e:
        log.warning(f"DAMM V2 fetch error for {pool_address[:8]}...: {e}")
        # Keep previous successful cache entry on transient failures; never regress to None
        if pool_address not in _damm_v2_keys_cache:
            _damm_v2_keys_cache[pool_address] = {"pk": None, "fetched_at": now}
        return None
    finally:
        _damm_v2_fetching.discard(pool_address)


# ═══════════════════════════════════════════════════════════════════════════
#  DLMM on-chain pool state + bin array cache (cached, async wrapper)
# ═══════════════════════════════════════════════════════════════════════════
_dlmm_cache = {}       # pool_address -> {"pk": DlmmPoolKeys, "pool_state": dict,
                        #                 "bin_arrays_forward": list, "bin_arrays_reverse": list,
                        #                 "fetched_at": float}
_dlmm_fetching = set()  # prevent concurrent fetches


async def get_dlmm_pool_state(pool_address: str) -> Optional[dict]:
    """Fetch DLMM pool keys + bin arrays (both directions) with caching."""
    now = time.time()
    cached = _dlmm_cache.get(pool_address)
    if cached and now - cached["fetched_at"] < DLMM_CACHE_TTL:
        return cached

    if pool_address in _dlmm_fetching:
        return None

    _dlmm_fetching.add(pool_address)

    def _fetch_sync():
        """Synchronous fetch (runs in thread pool)."""
        try:
            pk = fetch_dlmm_pool_keys(pool_address)
            if not pk or not pk.pool_state:
                return None

            state = pk.pool_state

            # Fetch bin arrays for both swap directions
            arrs_forward, _ = fetch_bin_arrays_for_swap(pk.address, state, True)
            arrs_reverse, _ = fetch_bin_arrays_for_swap(pk.address, state, False)

            return {
                "pk": pk,
                "pool_state": state,
                "bin_arrays_forward": arrs_forward,   # swap_for_y=True  (token_x->token_y)
                "bin_arrays_reverse": arrs_reverse,   # swap_for_y=False (token_y->token_x)
                "fetched_at": time.time(),
            }
        except Exception as e:
            log.warning(f"DLMM state fetch error for {pool_address[:8]}...: {e}")
            return None

    try:
        result = await asyncio.get_event_loop().run_in_executor(None, _fetch_sync)
        if result:
            active_id = result["pool_state"]["active_id"]
            log.info(f"Fetched DLMM pool {pool_address[:8]}... "
                     f"(active_id={active_id}, fwd={len(result['bin_arrays_forward'])}, "
                     f"rev={len(result['bin_arrays_reverse'])})")
            _dlmm_cache[pool_address] = result
            return result
        else:
            # Keep old cache on transient failure; only init None for never-seen-before
            if pool_address not in _dlmm_cache:
                _dlmm_cache[pool_address] = {"pk": None, "pool_state": None,
                                              "bin_arrays_forward": [], "bin_arrays_reverse": [],
                                              "fetched_at": now}
            return None
    except Exception as e:
        log.warning(f"DLMM state fetch error for {pool_address[:8]}...: {e}")
        # Keep previous successful cache entry on transient failures
        if pool_address not in _dlmm_cache:
            _dlmm_cache[pool_address] = {"pk": None, "pool_state": None,
                                          "bin_arrays_forward": [], "bin_arrays_reverse": [],
                                          "fetched_at": now}
        return None
    finally:
        _dlmm_fetching.discard(pool_address)


# ═══════════════════════════════════════════════════════════════════════════
#  Unified swap quoting — dispatches each pool to its correct math
# ═══════════════════════════════════════════════════════════════════════════

def _is_quote_mint(mint_str: str) -> bool:
    return mint_str == SOL_MINT or mint_str == USDC_MINT


def cp_swap_out(pool: dict, amount_in_ui: float, swap_for_y: bool) -> float:
    """
    Constant-product swap math (PumpSwap fallback).
    swap_for_y=True means swapping token_reserve -> quote_reserve (sell).
    swap_for_y=False means swapping quote_reserve -> token_reserve (buy).
    """
    if amount_in_ui <= 0:
        return 0.0

    fee_pct = (pool.get("fee_pct", 0.3) or 0.3) / 100
    eff_in = amount_in_ui * (1 - fee_pct)

    if swap_for_y:
        # Selling token for quote (token in, quote out)
        if pool["token_reserve"] + eff_in <= 0:
            return 0.0
        return (pool["quote_reserve"] * eff_in) / (pool["token_reserve"] + eff_in)
    else:
        # Buying token with quote (quote in, token out)
        if pool["quote_reserve"] + eff_in <= 0:
            return 0.0
        return (pool["token_reserve"] * eff_in) / (pool["quote_reserve"] + eff_in)


def damm_v2_swap_out(pk: DammV2PoolKeys, amount_in_ui: float, swap_for_y: bool) -> float:
    """Swap through DAMM V2 pool using real concentrated-liquidity math."""
    if amount_in_ui <= 0:
        return 0.0
    mint_in = pk.token_a_mint if swap_for_y else pk.token_b_mint
    try:
        amount_out_ui, _, _ = damm_v2_quote(pk, mint_in, amount_in_ui)
        return amount_out_ui
    except Exception as e:
        log.warning(f"damm_v2_quote failed for {str(pk.pool)[:8]}...: {e}")
        return 0.0


def dlmm_swap_out(cached: dict, amount_in_ui: float, swap_for_y: bool) -> float:
    """
    Swap through DLMM pool using real bin-walking math.
    Uses pre-fetched bin arrays from cache.
    """
    if amount_in_ui <= 0:
        return 0.0

    pk = cached["pk"]
    state = cached["pool_state"]
    bin_arrays = cached["bin_arrays_forward"] if swap_for_y else cached["bin_arrays_reverse"]

    if not bin_arrays:
        return 0.0

    # Determine input/output decimals based on swap direction
    decimals_in = pk.decimal_x if swap_for_y else pk.decimal_y
    decimals_out = pk.decimal_y if swap_for_y else pk.decimal_x

    raw_in = int(amount_in_ui * (10 ** decimals_in))
    if raw_in <= 0:
        return 0.0

    try:
        result = dlmm_swap_quote(
            state, bin_arrays, DlmmBN(raw_in), swap_for_y,
            allowed_slippage_bps=10000,  # max for quoting
            is_partial_fill=True,
            lb_pair_address=pk.address,
        )
        raw_out = result["outAmount"].v
        return raw_out / (10 ** decimals_out)
    except Exception as e:
        log.warning(f"dlmm_swap_quote failed for {str(pk.address)[:8]}...: {e}")
        return 0.0


def _quote_pool(pool: dict, amount_in_ui: float, borrow_asset: str,
                direction: str) -> float:
    """
    Unified quote dispatcher: uses the correct math for each pool type.

    Args:
        pool: Pool cache entry dict
        amount_in_ui: Amount to swap (in borrow_asset or token units)
        borrow_asset: "SOL" or "USDC"
        direction: "buy" (borrow_asset -> token) or "sell" (token -> borrow_asset)

    Returns:
        amount_out_ui (tokens for buy, borrow_asset for sell)
    """
    proto = pool.get("protocol")
    pool_addr = pool["pool_address"]

    # Determine swap_for_y for this pool based on which mint is which
    if direction == "buy":
        # borrowing quote_asset to buy tokens
        swap_for_y = True  # default: assume token_x is quote
    else:
        # selling tokens to get back quote_asset
        swap_for_y = False  # default: assume token_x is quote

    if proto == "damm_v2":
        pk_entry = _damm_v2_keys_cache.get(pool_addr, {})
        pk = pk_entry.get("pk") if pk_entry else None
        if pk:
            quote_mint_str = SOL_MINT if borrow_asset == "SOL" else USDC_MINT
            if direction == "buy":
                swap_for_y = str(pk.token_a_mint) == quote_mint_str
            else:
                swap_for_y = str(pk.token_a_mint) != quote_mint_str
            return damm_v2_swap_out(pk, amount_in_ui, swap_for_y)

    elif proto == "dlmm":
        cached = _dlmm_cache.get(pool_addr)
        if cached and cached.get("pk"):
            pk = cached["pk"]
            quote_mint_str = SOL_MINT if borrow_asset == "SOL" else USDC_MINT
            if direction == "buy":
                # Buy = spend quote to get token
                # swap_for_y=True  means token_x->token_y (buy when quote=token_x)
                # swap_for_y=False means token_y->token_x (buy when quote=token_y)
                swap_for_y = str(pk.token_x_mint) == quote_mint_str
            else:
                # Sell = sell token to get quote back
                # swap_for_y=True  means token_x->token_y (sell token_x to get quote=token_y)
                # swap_for_y=False means token_y->token_x (sell token_y to get quote=token_x)
                swap_for_y = str(pk.token_y_mint) == quote_mint_str
            return dlmm_swap_out(cached, amount_in_ui, swap_for_y)

    # CP fallback for PumpSwap or any pool without on-chain keys loaded
    if direction == "buy":
        return cp_swap_out(pool, amount_in_ui, False)  # buy: quote in, token out
    else:
        return cp_swap_out(pool, amount_in_ui, True)   # sell: token in, quote out


def _profit_at(x: float, buy_pool: dict, sell_pool: dict,
               borrow_asset: str) -> float:
    """
    Compute profit for a candidate pair using per-pool correct math.
    Matches browser's profitAt() but with accurate quoting.
    """
    # Hop 1: buy token on cheapest pool
    tokens_out = _quote_pool(buy_pool, x, borrow_asset, "buy")
    if tokens_out <= 0:
        return -999999.0

    # Hop 2: sell token on highest pool
    quote_back = _quote_pool(sell_pool, tokens_out, borrow_asset, "sell")
    if quote_back <= 0:
        return -999999.0

    # JupLend + tx fees (matching browser constants)
    juplend = x * JUPLEND_FEE_FRAC
    tx_fee = TX_FEE_SOL if borrow_asset == "SOL" else (TX_FEE_SOL * 150.0)

    return quote_back - x - juplend - tx_fee


def _profit_3hop(x: float, buy_pool: dict, sell_pool: dict,
                  borrow_asset: str, other_asset: str,
                  sol_usdc_price: float) -> float:
    """
    3-hop profit: borrow X → buy token on cheap pool (borrow_asset pair)
    → sell token on expensive pool (other_asset pair) → bridge back.

    Example: borrow SOL → buy token on PumpSwap (SOL pair)
    → sell token on Meteora (USDC pair) → swap USDC → SOL → repay.
    """
    # Leg 1: Buy token on cheap pool (borrow_asset → token)
    tokens_out = _quote_pool(buy_pool, x, borrow_asset, "buy")
    if tokens_out <= 0:
        return -999999.0

    # Leg 2: Sell token on expensive pool (token → other_asset)
    other_out = _quote_pool(sell_pool, tokens_out, other_asset, "sell")
    if other_out <= 0:
        return -999999.0

    # Leg 3: Bridge other_asset → borrow_asset via SOL/USDC ref price
    if borrow_asset == "SOL":
        # other_out is USDC, convert back to SOL
        borrow_back = other_out / sol_usdc_price
    else:
        # other_out is SOL, convert back to USDC
        borrow_back = other_out * sol_usdc_price

    # Fees (same as _profit_at)
    juplend = x * JUPLEND_FEE_FRAC
    tx_fee = TX_FEE_SOL if borrow_asset == "SOL" else (TX_FEE_SOL * 150.0)

    return borrow_back - x - juplend - tx_fee


def _find_optimal_entry_3hop(
    buy_pool: dict, sell_pool: dict,
    borrow_asset: str, other_asset: str,
    sol_usdc_price: float,
) -> dict:
    """
    Ternary search for optimal entry size for a 3-hop arb.
    buy_pool is the borrow_asset-quoted pool (where we buy token)
    sell_pool is the other_asset-quoted pool (where we sell token).
    """
    reserve = buy_pool.get("quote_reserve", 0) or 0
    if reserve <= 0:
        reserve = sell_pool.get("quote_reserve", 0) or 0
    hi = max(1e-9, reserve * 0.5)
    if hi <= 0:
        return {"entry": 0, "profit": 0}

    lo = 0.0
    for _ in range(TERNARY_ITERATIONS):
        m1 = lo + (hi - lo) / 3
        m2 = hi - (hi - lo) / 3
        p1 = _profit_3hop(m1, buy_pool, sell_pool, borrow_asset, other_asset, sol_usdc_price)
        p2 = _profit_3hop(m2, buy_pool, sell_pool, borrow_asset, other_asset, sol_usdc_price)
        if p1 < p2:
            lo = m1
        else:
            hi = m2

    entry = max(0, (lo + hi) / 2)
    profit = _profit_3hop(entry, buy_pool, sell_pool, borrow_asset, other_asset, sol_usdc_price)
    return {"entry": entry, "profit": profit}


def _find_optimal_entry(buy_pool: dict, sell_pool: dict,
                        borrow_asset: str) -> dict:
    """
    Ternary search for optimal entry size using per-pool correct math.
    Search bound uses 50% of the buy pool's quote reserve (matching browser).
    """
    reserve = buy_pool.get("quote_reserve", 0) or 0
    if reserve <= 0:
        reserve = sell_pool.get("quote_reserve", 0) or 0
    hi = max(1e-9, reserve * 0.5)
    if hi <= 0:
        return {"entry": 0, "profit": 0}

    lo = 0.0
    for _ in range(TERNARY_ITERATIONS):
        m1 = lo + (hi - lo) / 3
        m2 = hi - (hi - lo) / 3
        p1 = _profit_at(m1, buy_pool, sell_pool, borrow_asset)
        p2 = _profit_at(m2, buy_pool, sell_pool, borrow_asset)
        if p1 < p2:
            lo = m1
        else:
            hi = m2

    entry = max(0, (lo + hi) / 2)
    profit = _profit_at(entry, buy_pool, sell_pool, borrow_asset)
    return {"entry": entry, "profit": profit}


# ═══════════════════════════════════════════════════════════════════════════
#  Unified opportunity builder — all pool types, correct math per pool
# ═══════════════════════════════════════════════════════════════════════════

def build_precomputed_opportunities(pool_cache: PoolCache) -> dict:
    """
    Build opportunities for pairs where at least one pool needs non-CP math.
    Returns both unified + protocol-specific subsets.

    Returns:
        {
            "precomputed": [...]  # all enriched opportunities
            "has_damm_v2": bool,  # at least one has damm_v2 pool
            "has_dlmm": bool,     # at least one has dlmm pool
        }
    """
    # Group pools by token_mint
    by_mint = {}
    for pa, pool in pool_cache.pools.items():
        mint = pool.get("token_mint")
        if not mint:
            continue
        if mint not in by_mint:
            by_mint[mint] = {"sol": [], "usdc": []}
        asset = pool.get("quote_asset")
        if asset == "SOL":
            by_mint[mint]["sol"].append(pa)
        elif asset == "USDC":
            by_mint[mint]["usdc"].append(pa)

    all_opps = []
    has_damm_v2 = False
    has_dlmm = False

    sol_usdc_price = pool_cache.sol_usdc_price

    for mint, groups in by_mint.items():
        # ── Same-asset 2-hop pairs (existing logic) ──
        for asset_name, asset_pools in [("SOL", groups["sol"]), ("USDC", groups["usdc"])]:
            if len(asset_pools) < 2:
                continue

            # Check if ANY pool in this group needs non-CP math
            needs_math = False
            for pa in asset_pools:
                p = pool_cache.pools[pa]
                proto = p.get("protocol")
                if proto == "damm_v2":
                    needs_math = True
                    has_damm_v2 = True
                elif proto == "dlmm":
                    needs_math = True
                    has_dlmm = True

            if not needs_math:
                continue

            best_pair = None
            best_profit = -999999.0

            for buy_pa in asset_pools:
                for sell_pa in asset_pools:
                    if buy_pa == sell_pa:
                        continue
                    buy = pool_cache.pools[buy_pa]
                    sell = pool_cache.pools[sell_pa]

                    # Skip if pool with special math doesn't have its cache loaded
                    if buy.get("protocol") == "damm_v2":
                        pk_entry = _damm_v2_keys_cache.get(buy_pa)
                        if not pk_entry or pk_entry.get("pk") is None:
                            continue
                    if sell.get("protocol") == "damm_v2":
                        pk_entry = _damm_v2_keys_cache.get(sell_pa)
                        if not pk_entry or pk_entry.get("pk") is None:
                            continue
                    if buy.get("protocol") == "dlmm":
                        cached = _dlmm_cache.get(buy_pa)
                        if not cached or cached.get("pk") is None:
                            continue
                    if sell.get("protocol") == "dlmm":
                        cached = _dlmm_cache.get(sell_pa)
                        if not cached or cached.get("pk") is None:
                            continue

                    result = _find_optimal_entry(buy, sell, asset_name)
                    if result["profit"] > best_profit:
                        best_profit = result["profit"]
                        cheapest_price = buy.get("price", 0) or 0
                        highest_price = sell.get("price", 0) or 0
                        price_diff = 0.0
                        if cheapest_price > 0:
                            price_diff = abs(((highest_price - cheapest_price) / cheapest_price) * 100)

                        best_pair = {
                            "mode": "2hop",
                            "pair_key": f"{mint}-{asset_name}",
                            "token_mint": mint,
                            "borrow_asset": asset_name,
                            "cheapest_pool_address": buy_pa,
                            "highest_pool_address": sell_pa,
                            "opt_entry_sol": result["entry"],
                            "opt_profit_sol": result["profit"],
                            "price_diff_pct": price_diff,
                            # Protocol flags for browser filtering
                            "cheapest_protocol": buy.get("protocol"),
                            "highest_protocol": sell.get("protocol"),
                        }

            if best_pair:
                all_opps.append(best_pair)

        # ── Cross-asset 3-hop pairs: buy on SOL pool, sell on USDC pool (or vice versa) ──
        sol_pools = groups["sol"]
        usdc_pools = groups["usdc"]
        if not sol_pools or not usdc_pools:
            continue

        # Try both directions: borrow SOL (buy SOL-pool, sell USDC-pool) and borrow USDC
        for borrow_asset, other_asset, buy_pools, sell_pools in [
            ("SOL", "USDC", sol_pools, usdc_pools),
            ("USDC", "SOL", usdc_pools, sol_pools),
        ]:
            needs_math = False
            for pa in buy_pools + sell_pools:
                p = pool_cache.pools[pa]
                proto = p.get("protocol")
                if proto in ("damm_v2", "dlmm"):
                    needs_math = True
                    if proto == "damm_v2":
                        has_damm_v2 = True
                    else:
                        has_dlmm = True
            if not needs_math:
                continue

            best_3hop = None
            best_3hop_profit = -999999.0

            for buy_pa in buy_pools:
                for sell_pa in sell_pools:
                    buy = pool_cache.pools[buy_pa]
                    sell = pool_cache.pools[sell_pa]

                    # Skip uncached special pools
                    if buy.get("protocol") == "damm_v2":
                        pk_entry = _damm_v2_keys_cache.get(buy_pa)
                        if not pk_entry or pk_entry.get("pk") is None:
                            continue
                    if sell.get("protocol") == "damm_v2":
                        pk_entry = _damm_v2_keys_cache.get(sell_pa)
                        if not pk_entry or pk_entry.get("pk") is None:
                            continue
                    if buy.get("protocol") == "dlmm":
                        cached = _dlmm_cache.get(buy_pa)
                        if not cached or cached.get("pk") is None:
                            continue
                    if sell.get("protocol") == "dlmm":
                        cached = _dlmm_cache.get(sell_pa)
                        if not cached or cached.get("pk") is None:
                            continue

                    result = _find_optimal_entry_3hop(
                        buy, sell, borrow_asset, other_asset, sol_usdc_price)
                    if result["profit"] > best_3hop_profit:
                        best_3hop_profit = result["profit"]
                        cheapest_price = buy.get("price", 0) or 0
                        highest_price = sell.get("price", 0) or 0
                        price_diff = 0.0
                        if cheapest_price > 0:
                            price_diff = abs(((highest_price - cheapest_price) / cheapest_price) * 100)

                        best_3hop = {
                            "mode": "3hop",
                            "pair_key": f"{mint}-3hop-{borrow_asset}",
                            "token_mint": mint,
                            "borrow_asset": borrow_asset,
                            "cheapest_pool_address": buy_pa,
                            "highest_pool_address": sell_pa,
                            "other_asset": other_asset,
                            "opt_entry_sol": result["entry"],
                            "opt_profit_sol": result["profit"],
                            "price_diff_pct": price_diff,
                            "cheapest_protocol": buy.get("protocol"),
                            "highest_protocol": sell.get("protocol"),
                        }

            if best_3hop and best_3hop["opt_profit_sol"] > 0:
                all_opps.append(best_3hop)

    return {
        "precomputed": all_opps,
        "has_damm_v2": has_damm_v2,
        "has_dlmm": has_dlmm,
    }


def _extract_damm_v2_opps(opps: list) -> list:
    """Extract subset where at least one pool is DAMM V2 (backward compat)."""
    return [
        o for o in opps
        if o.get("cheapest_protocol") == "damm_v2"
        or o.get("highest_protocol") == "damm_v2"
    ]


def _extract_dlmm_opps(opps: list) -> list:
    """Extract subset where at least one pool is DLMM."""
    return [
        o for o in opps
        if o.get("cheapest_protocol") == "dlmm"
        or o.get("highest_protocol") == "dlmm"
    ]


# ═══════════════════════════════════════════════════════════════════════════
#  WebSocket server — proxies feed to browser + sends enrichment
# ═══════════════════════════════════════════════════════════════════════════

class ComputeServer:
    """WebSocket server that proxies feed messages and enriches them."""

    def __init__(self):
        self.browser_connections = set()
        self.feed_ws = None
        self.pool_cache = PoolCache()
        self._last_compute_time = 0
        self._compute_interval = 2.0

    async def start(self):
        """Start the server and connect to the feed with retries."""
        # Retry loop for initial connection (feed may not be up yet)
        self.feed_ws = None
        for attempt in range(30):
            try:
                self.feed_ws = await websockets.connect(FEED_URL, ping_interval=20, ping_timeout=10)
                log.info(f"Connected to feed at {FEED_URL}")
                break
            except Exception as e:
                log.warning(f"Feed not ready (attempt {attempt+1}/30): {e}")
                await asyncio.sleep(2)
        if not self.feed_ws:
            log.error(f"Could not connect to feed after 30 attempts. Giving up.")
            return

        asyncio.create_task(self._forward_feed())
        asyncio.create_task(self._periodic_compute())

        server = await websockets.serve(
            self._handle_browser,
            "0.0.0.0",
            COMPUTE_PORT,
            ping_interval=20,
            ping_timeout=10,
        )
        log.info(f"Serving browser clients on ws://localhost:{COMPUTE_PORT}")
        await server.wait_closed()

    async def _handle_browser(self, websocket):
        """Handle a new browser connection."""
        self.browser_connections.add(websocket)
        log.info(f"Browser connected (total: {len(self.browser_connections)})")

        try:
            await websocket.send(json.dumps({
                "type": "compute_hello",
                "version": "2.0",
                "damm_v2_enabled": True,
                "dlmm_enabled": True,
                "message": "Compute layer active — DAMM V2 + DLMM opportunities will be enriched with accurate on-chain quotes.",
            }))
        except Exception:
            pass

        try:
            async for message in websocket:
                if self.feed_ws and self.feed_ws.state == State.OPEN:
                    try:
                        await self.feed_ws.send(message)
                    except (websockets.exceptions.ConnectionClosed, ConnectionError) as _fe:
                        log.warning(f"Feed unavailable while forwarding browser msg: {_fe}")
                        # Don't disconnect the browser — feed may come back
                else:
                    log.debug("Browser msg queued (feed down), discarding")
        except websockets.exceptions.ConnectionClosed:
            pass
        except Exception as e:
            log.warning(f"Browser handler error: {e}")
        finally:
            self.browser_connections.discard(websocket)
            log.info(f"Browser disconnected (total: {len(self.browser_connections)})")

    async def _forward_feed(self):
        """Forward feed messages to browsers + ingest into pool cache."""
        while True:
            try:
                if not self.feed_ws or self.feed_ws.state != State.OPEN:
                    log.warning("Feed disconnected, reconnecting (with backoff)...")
                    _retry_sec = 1
                    for _ba in range(5):
                        try:
                            await asyncio.sleep(min(_retry_sec, 5))
                            self.feed_ws = await websockets.connect(
                                FEED_URL, ping_interval=20, ping_timeout=10
                            )
                            log.info("Reconnected to feed")
                            break
                        except Exception:
                            _retry_sec *= 2  # 1, 2, 4, 8 → capped at 5s
                            if _ba == 4:
                                log.warning("Feed reconnect exhausted, will retry later")
                    continue

                message = await self.feed_ws.recv()
                if self.browser_connections:
                    websockets.broadcast(self.browser_connections, message)

                try:
                    msg = json.loads(message)
                    self._update_pool_cache(msg)
                except (json.JSONDecodeError, Exception):
                    pass

            except websockets.exceptions.ConnectionClosed:
                log.warning("Feed connection closed, reconnecting...")
                self.feed_ws = None
                # No sleep: reconnect happens on next loop iteration
                # with the backoff delay in the reconnect block above
            except Exception as e:
                log.error(f"Feed forwarding error: {e}")
                await asyncio.sleep(1)

    def _update_pool_cache(self, msg: dict):
        """Update internal pool cache from a feed message + trigger on-chain fetches."""
        msg_type = msg.get("type")
        data = msg.get("data", {})
        if msg_type == "pumpswap_update":
            self.pool_cache.handle_pumpswap_update(data)
        elif msg_type == "meteora_update":
            self.pool_cache.handle_meteora_update(data)
            # Trigger on-chain state fetching for special pool types
            pools_list = data.get("pools", [])
            for raw in pools_list:
                mtype = raw.get("meteora_pool_type", "")
                addr = raw.get("pool_address") or raw.get("address") or raw.get("pair_address") or raw.get("pool")
                if not addr:
                    continue
                if mtype == "DAMM v2":
                    cached = _damm_v2_keys_cache.get(addr)
                    # Trigger if never fetched, or last fetch failed + cooldown passed
                    if cached is None or (cached.get("pk") is None and time.time() - cached.get("fetched_at", 0) > 10):
                        asyncio.create_task(get_damm_v2_pool_keys(addr))
                elif mtype == "DLMM":
                    cached = _dlmm_cache.get(addr)
                    if cached is None or (cached.get("pk") is None and time.time() - cached.get("fetched_at", 0) > 10):
                        asyncio.create_task(get_dlmm_pool_state(addr))

    async def _periodic_compute(self):
        """Periodically refresh DLMM cache + recompute opportunities."""
        await asyncio.sleep(3)

        while True:
            try:
                now = time.time()
                if now - self._last_compute_time >= self._compute_interval:
                    self._last_compute_time = now
                    # Refresh DLMM cache for any DLMM pools in our pool cache
                    await self._refresh_dlmm_cache()
                    await self._compute_and_broadcast()
            except Exception as e:
                log.error(f"Periodic compute error: {e}")
                traceback.print_exc()
            await asyncio.sleep(self._compute_interval)

    async def _refresh_dlmm_cache(self):
        """Refresh DLMM cache entries that have expired."""
        now = time.time()
        for pa in list(self.pool_cache.pools.keys()):
            pool = self.pool_cache.pools.get(pa)
            if not pool or pool.get("protocol") != "dlmm":
                continue
            cached = _dlmm_cache.get(pa)
            if cached and now - cached.get("fetched_at", 0) < DLMM_CACHE_TTL:
                continue  # still fresh
            # Trigger async refresh
            asyncio.create_task(get_dlmm_pool_state(pa))

    async def _compute_and_broadcast(self):
        """Build and broadcast enriched opportunities."""
        if not self.browser_connections:
            return

        # Only compute if we have at least some on-chain data cached
        if not _damm_v2_keys_cache and not _dlmm_cache:
            return

        result = build_precomputed_opportunities(self.pool_cache)
        opps = result["precomputed"]
        if not opps:
            return

        log.info(f"Broadcasting {len(opps)} pre-computed opportunity/ies "
                 f"(DAMM V2={result['has_damm_v2']}, DLMM={result['has_dlmm']})")

        # Broadcast unified + protocol-specific subsets
        messages = []

        # Unified message (preferred for new handlers)
        messages.append(json.dumps({
            "type": "precomputed_opportunities",
            "data": {"opportunities": opps},
        }))

        # DAMM V2 subset (backward compat)
        damm_opps = _extract_damm_v2_opps(opps)
        if damm_opps:
            messages.append(json.dumps({
                "type": "damm_v2_opportunities",
                "data": {"opportunities": damm_opps},
            }))

        # DLMM subset (new handler)
        dlmm_opps = _extract_dlmm_opps(opps)
        if dlmm_opps:
            messages.append(json.dumps({
                "type": "dlmm_opportunities",
                "data": {"opportunities": dlmm_opps},
            }))

        for m in messages:
            websockets.broadcast(self.browser_connections, m)


# ═══════════════════════════════════════════════════════════════════════════
#  Entry point
# ═══════════════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    log.info("Starting Compute Layer (DAMM V2 + DLMM) on port %d...", COMPUTE_PORT)
    log.info("Feed URL: %s", FEED_URL)
    log.info("Browser should connect to ws://localhost:%d instead of ws://localhost:8765", COMPUTE_PORT)

    server = ComputeServer()
    asyncio.run(server.start())
