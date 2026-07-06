"""
pool_decoder.py — Decode PumpSwap, DLMM, and DAMM V2 pool state from raw
on-chain account bytes and gRPC events.

No external dependencies beyond base58/base64. Uses the hand-written
AnchorIdlCoder from anchor_borsh.py for generic IDL-driven decoding when
available, with hand-written decoders for PumpSwap (non-Anchor).
"""

from __future__ import annotations

import base64
from typing import Any, Optional

try:
    import base58
except ImportError:
    base58 = None


def _b58(s: bytes) -> str:
    return base58.b58encode(s).decode("ascii") if base58 else s.hex()


# ═══════════════════════════════════════════════════════════════════════
# PumpSwap Pool Decoder
# ═══════════════════════════════════════════════════════════════════════

POOL_DISCRIMINATOR = bytes([241, 154, 109, 4, 17, 177, 109, 188])
GLOBAL_CONFIG_DISCRIMINATOR = bytes([149, 8, 156, 202, 160, 252, 176, 217])

SOL_MINT_STR = "So11111111111111111111111111111111111111112"


def decode_pumpswap_pool(data: bytes) -> Optional[dict]:
    """Decode a PumpSwap pool account from raw bytes."""
    if not data or len(data) < 245 or data[:8] != POOL_DISCRIMINATOR:
        return None
    return {
        "base_mint": _parse_pubkey(data, 43),
        "quote_mint": _parse_pubkey(data, 75),
        "lp_mint": _parse_pubkey(data, 107),
        "base_vault": _parse_pubkey(data, 139),
        "quote_vault": _parse_pubkey(data, 171),
        "lp_supply": int.from_bytes(data[203:211], "little"),
        "coin_creator": _parse_pubkey(data, 211),
        "is_mayhem_mode": bool(data[243]),
        "is_cashback_coin": bool(data[244]),
    }


def decode_pumpswap_global_config(data: bytes) -> Optional[dict]:
    if not data or len(data) < 907 or data[:8] != GLOBAL_CONFIG_DISCRIMINATOR:
        return None
    return {
        "admin": _parse_pubkey(data, 8),
        "lp_fee_bps": int.from_bytes(data[40:48], "little"),
        "protocol_fee_bps": int.from_bytes(data[48:56], "little"),
        "disable_flags": data[56],
        "coin_creator_fee_bps": int.from_bytes(data[313:321], "little"),
        "mayhem_mode_enabled": bool(data[417]),
        "is_cashback_enabled": bool(data[642]),
        "buyback_basis_points": int.from_bytes(data[899:907], "little"),
    }


def _parse_pubkey(data: bytes, off: int) -> str:
    from solders.pubkey import Pubkey
    return str(Pubkey.from_bytes(data[off:off + 32]))


def parse_spl_token_balance(data: bytes) -> int:
    return int.from_bytes(data[64:72], "little") if data and len(data) >= 72 else 0


def parse_mint_decimals(data: bytes) -> int:
    return data[44] if data and len(data) > 44 else 6


def compute_pumpswap_price(pool: dict, base_reserve: float, quote_reserve: float,
                           base_decimals: int, quote_decimals: int) -> dict:
    """Given decoded vault balances + mint decimals, compute reserves and price."""
    bal_a = base_reserve / (10 ** base_decimals)
    bal_b = quote_reserve / (10 ** quote_decimals)
    if bal_a <= 0 or bal_b <= 0:
        return {"price": 0, "base_reserve": 0, "quote_reserve": 0}

    if pool.get("quote_mint") == SOL_MINT_STR:
        base_r, quote_r = bal_a, bal_b
        base_d, quote_d = base_decimals, quote_decimals
        raw_base, raw_quote = int(base_reserve), int(quote_reserve)
    else:
        base_r, quote_r = bal_b, bal_a
        base_d, quote_d = quote_decimals, base_decimals
        raw_base, raw_quote = int(quote_reserve), int(base_reserve)

    price = round(quote_r / base_r, 12) if base_r > 0 else 0.0
    return {
        "price": price,
        "base_mint": pool.get("base_mint"),
        "quote_mint": pool.get("quote_mint", SOL_MINT_STR),
        "base_reserve": round(base_r, 8),
        "quote_reserve": round(quote_r, 8),
        "raw_base_reserve": raw_base,
        "raw_quote_reserve": raw_quote,
        "base_decimals": base_d,
        "quote_decimals": quote_d,
    }


# ═══════════════════════════════════════════════════════════════════════
# DLMM Pool Price Calculator (from gRPC events)
# ═══════════════════════════════════════════════════════════════════════

def dlmm_price_from_active_id(active_id: int, bin_step: int) -> float:
    """Compute DLMM price from active bin id and bin step.
    P = (1 + bin_step/10000)^active_id
    Returns price of token Y in terms of token X (Y per X)."""
    if bin_step <= 0:
        return 0.0
    return (1.0 + bin_step / 10_000) ** active_id


def dlmm_bin_price(bin_id: int, bin_step: int) -> float:
    return (1.0 + bin_step / 10_000) ** bin_id


def dlmm_quote_swap(
    amount_in: float,
    swap_for_y: bool,
    active_id: int,
    bin_step: int,
    bins: list[dict],
) -> float:
    """
    Simple DLMM swap quote: walk bins until amount_in is consumed.
    swap_for_y=True: spend token X, get token Y.
    swap_for_y=False: spend token Y, get token X.
    Each bin has fixed price = (1+bin_step/10000)^bin_id, constant-sum liquidity.
    """
    if amount_in <= 0:
        return 0.0

    amount_out = 0.0
    remaining = amount_in
    # Sort bins by distance from active_id
    sorted_bins = sorted(bins, key=lambda b: abs(b["bin_id"] - active_id))

    for b in sorted_bins:
        if remaining <= 0:
            break
        p = dlmm_bin_price(b["bin_id"], bin_step)
        bin_liquidity_x = float(b.get("amount_x", 0))
        bin_liquidity_y = float(b.get("amount_y", 0))

        if swap_for_y:
            # Spend X → get Y at rate Y = X * P
            if bin_liquidity_x <= 0:
                continue
            max_swap_x = bin_liquidity_x
            swap_x = min(remaining, max_swap_x)
            out_y = swap_x * p
            remaining -= swap_x
            amount_out += out_y
        else:
            # Spend Y → get X at rate X = Y / P
            if bin_liquidity_y <= 0 or p <= 0:
                continue
            max_swap_y = bin_liquidity_y
            swap_y = min(remaining, max_swap_y)
            out_x = swap_y / p
            remaining -= swap_y
            amount_out += out_x

    return amount_out


# ═══════════════════════════════════════════════════════════════════════
# DAMM V2 Pool Price Calculator
# ═══════════════════════════════════════════════════════════════════════

def damm_v2_price_from_sqrt(sqrt_price: int) -> float:
    """Convert Q64.64 sqrt price to float price (token B per token A)."""
    if sqrt_price <= 0:
        return 0.0
    price = (sqrt_price / (1 << 64)) ** 2
    return price


def damm_v2_quote_swap(
    amount_in: float,
    swap_for_y: bool,
    sqrt_price: int,
    liquidity: float,
    sqrt_min: int,
    sqrt_max: int,
    fee_pct: float = 0.0,
) -> float:
    """
    Simple DAMM V2 swap quote using concentrated liquidity math.
    swap_for_y=True: token A → token B (spend A, get B).
    swap_for_y=False: token B → token A (spend B, get A).
    """
    if amount_in <= 0 or liquidity <= 0 or sqrt_price <= 0:
        return 0.0

    amount_in_after_fee = amount_in * (1 - fee_pct / 100)
    if amount_in_after_fee <= 0:
        return 0.0

    sqrt_price_f = sqrt_price / (1 << 64)
    sqrt_min_f = sqrt_min / (1 << 64) if sqrt_min > 0 else 0.0
    sqrt_max_f = sqrt_max / (1 << 64) if sqrt_max > 0 else float("inf")

    if swap_for_y:
        # Swap A → B: delta_B = delta_A * sqrt(P)
        max_in = liquidity * (1 / sqrt_price_f - 1 / sqrt_max_f) if sqrt_max_f > 0 else float("inf")
        actual_in = min(amount_in_after_fee, max_in)
        amount_out = actual_in * sqrt_price_f
    else:
        # Swap B → A: delta_A = delta_B / sqrt(P)
        max_in = liquidity * (sqrt_price_f - sqrt_min_f) if sqrt_min_f > 0 else float("inf")
        actual_in = min(amount_in_after_fee, max_in)
        amount_out = actual_in / sqrt_price_f if sqrt_price_f > 0 else 0.0

    return max(amount_out, 0.0)


# ═══════════════════════════════════════════════════════════════════════
# Unified pool state (from gRPC events → dict for JSON state)
# ═══════════════════════════════════════════════════════════════════════

def normalize_pumpswap_pool(pool: dict, reserves: dict, config: dict) -> dict:
    """Build a unified PumpSwap pool entry for JSON state."""
    global_config = config or {}
    flags = global_config.get("disable_flags", 0)
    return {
        "mint": pool.get("base_mint"),
        "pool_address": pool.get("pool_address") or pool.get("base_mint"),
        "base_mint": pool.get("base_mint"),
        "quote_mint": pool.get("quote_mint", SOL_MINT_STR),
        "base_reserve": reserves.get("base_reserve", 0),
        "quote_reserve": reserves.get("quote_reserve", 0),
        "raw_base_reserve": reserves.get("raw_base_reserve", 0),
        "raw_quote_reserve": reserves.get("raw_quote_reserve", 0),
        "base_decimals": reserves.get("base_decimals", 6),
        "quote_decimals": reserves.get("quote_decimals", 9),
        "price": reserves.get("price", 0),
        "base_vault": pool.get("base_vault", ""),
        "quote_vault": pool.get("quote_vault", ""),
        "lp_mint": pool.get("lp_mint", ""),
        "lp_supply": pool.get("lp_supply", 0),
        "coin_creator": pool.get("coin_creator", ""),
        "is_mayhem_mode": pool.get("is_mayhem_mode", False),
        "is_cashback_coin": pool.get("is_cashback_coin", False),
        "buy_disabled": bool(flags & (1 << 3)),
        "sell_disabled": bool(flags & (1 << 4)),
        "lp_fee_bps": global_config.get("lp_fee_bps", 20),
        "protocol_fee_bps": global_config.get("protocol_fee_bps", 5),
        "creator_fee_bps": global_config.get("coin_creator_fee_bps", 5),
        "buyback_bps": global_config.get("buyback_basis_points", 5000),
        "program": "pumpswap",
        "pool_type": "pumpswap",
    }


def normalize_dlmm_pool(event: dict) -> dict:
    """Build a unified DLMM pool entry from a pool_created event."""
    price = dlmm_price_from_active_id(
        event.get("active_id", 0),
        event.get("bin_step", 25),
    )
    return {
        "mint": event.get("token_x_mint") or event.get("token_y_mint"),
        "pool_address": event["pool_address"],
        "token_x_mint": event.get("token_x_mint"),
        "token_y_mint": event.get("token_y_mint"),
        "bin_step": event.get("bin_step", 25),
        "active_id": event.get("active_id", 0),
        "price": price,
        "token_x_amount": event.get("token_x_amount", 0),
        "token_y_amount": event.get("token_y_amount", 0),
        "program": "meteora",
        "pool_type": "dlmm",
    }


def normalize_damm_v2_pool(event: dict) -> dict:
    """Build a unified DAMM V2 pool entry from a pool_created event."""
    sqrt_price = event.get("sqrt_price", 0)
    price = damm_v2_price_from_sqrt(int(sqrt_price)) if sqrt_price else 0.0
    return {
        "mint": event.get("token_a_mint") or event.get("token_b_mint"),
        "pool_address": event["pool_address"],
        "token_a_mint": event.get("token_a_mint"),
        "token_b_mint": event.get("token_b_mint"),
        "price": price,
        "sqrt_price": sqrt_price,
        "sqrt_min_price": event.get("sqrt_min_price", 0),
        "sqrt_max_price": event.get("sqrt_max_price", 0),
        "liquidity": event.get("liquidity", 0),
        "token_a_amount": event.get("token_a_amount", 0),
        "token_b_amount": event.get("token_b_amount", 0),
        "pool_fees": event.get("pool_fees", {}),
        "program": "meteora",
        "pool_type": "damm_v2",
    }
