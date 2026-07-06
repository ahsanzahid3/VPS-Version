"""
Async PumpSwap Migration Monitor, Arbitrage Scanner & Live UI Broadcaster
"""

import asyncio
import websockets
import websockets.exceptions  # newer websockets versions lazy-load submodules -
                               # `websockets.exceptions.ConnectionClosed` (used in
                               # send_to_client below) is NOT reachable off the
                               # top-level `websockets` module without this
import json
import csv
import os
import ssl
import sys
import time
import base64
import subprocess
import urllib.request
import threading
import concurrent.futures
from collections import deque
from datetime import datetime, timezone
from solders.pubkey import Pubkey

# ── Constants ──────────────────────────────────────────────────────────
PUMPSWAP_PROGRAM_ID = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
PUMP_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
SOL_MINT_STR = "So11111111111111111111111111111111111111112"
USDC_MINT_STR = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
USDT_MINT_STR = "Es9vMFfzaCRmTrVqr5c4EXbQ18Un9kxDq1sCm3HqzJK9"
CANONICAL_POOL_INDEX = 0
POOL_DISCRIMINATOR = bytes([241, 154, 109, 4, 17, 177, 109, 188])
GLOBAL_CONFIG_DISCRIMINATOR = bytes([149, 8, 156, 202, 160, 252, 176, 217])

PUMP_PROG = Pubkey.from_string(PUMP_PROGRAM_ID)
AMM_PROG = Pubkey.from_string(PUMPSWAP_PROGRAM_ID)
SOL_PK = Pubkey.from_string(SOL_MINT_STR)

# We can keep CSV logging active as a backup historical record
PUMPSWAP_CSV = "migrations-pumpswap.csv"
METEORA_CSV = "migrations-meteora.csv"

# ── End-to-end trace logging (Runner -> Interface -> Executioner) ──────
# Mirrors dex_common.log_trace() in Trade-Execution/ - duplicated here (not
# imported) since this is a separate standalone process with no import path
# to that folder. Both append ms-precision JSON lines to the SAME shared
# trace.jsonl at the project root (this file already lives there), keyed by
# mint, so a single trade's full timeline can be reconstructed by grepping
# one file instead of watching three consoles at once. Best-effort only:
# never raises into the hot detection path.
_TRACE_LOG_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "trace.jsonl")
_trace_log_lock = threading.Lock()


def log_trace(stage: str, event: str, mint: str = None, **extra) -> None:
    record = {"ts_ms": int(time.time() * 1000), "stage": stage, "event": event, "mint": mint}
    record.update({k: v for k, v in extra.items() if v is not None})
    try:
        with _trace_log_lock:
            with open(_TRACE_LOG_PATH, "a") as f:
                f.write(json.dumps(record) + "\n")
    except Exception:
        pass


# ── UI WebSocket Connections ───────────────────────────────────────────
CONNECTED_UI_CLIENTS = set()

async def ui_handler(websocket):
    """Registers web interfaces that connect to view the live data stream.

    HISTORY: this used to be pure broadcast - `await websocket.wait_closed()`
    and nothing else - because the Interface never sent anything back. That
    changed with the "Load Recent Pools" button (see handle_fetch_recent_pools
    below): the Interface now sends `{"type": "fetch_recent_pools", ...}` on
    this same socket and expects a response. `async for message in websocket`
    already blocks exactly like `wait_closed()` did (it ends when the
    connection closes) while ALSO yielding any messages the client sends in
    the meantime, so this is a drop-in replacement, not a behavior change for
    every other message type this socket has never needed to read."""
    CONNECTED_UI_CLIENTS.add(websocket)
    try:
        async for message in websocket:
            try:
                data = json.loads(message)
            except (json.JSONDecodeError, TypeError):
                continue
            msg_type = data.get("type")
            if msg_type == "fetch_recent_pools":
                # Fire-and-forget: runs the scan subprocess and streams
                # results back on ITS OWN schedule without blocking this
                # handler from receiving/relaying other traffic in the
                # meantime (a scan can take tens of seconds for 100 mints).
                asyncio.create_task(handle_fetch_recent_pools(websocket, data.get("data") or {}))
    finally:
        CONNECTED_UI_CLIENTS.remove(websocket)

async def broadcast_to_ui(payload_type: str, data: dict):
    """Pushes data straight into the UI's memory space instantly."""
    if CONNECTED_UI_CLIENTS:
        message = json.dumps({"type": payload_type, "data": data})
        # Broadcast to all open UI dashboard tabs simultaneously
        await asyncio.gather(*[client.send(message) for client in CONNECTED_UI_CLIENTS], return_exceptions=True)

async def send_to_client(websocket, payload_type: str, data: dict):
    """Same shape as broadcast_to_ui, but targets exactly ONE client socket -
    used for request/response traffic (like fetch_recent_pools) that should
    only answer the tab that asked, not spam every other open Interface tab
    with the same 100-mint dump."""
    try:
        await websocket.send(json.dumps({"type": payload_type, "data": data}))
    except websockets.exceptions.ConnectionClosed:
        pass

# ── Helius Setup ───────────────────────────────────────────────────────
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
HELIUS_PATH = os.path.join(BASE_DIR, "Helius.txt")

try:
    with open(HELIUS_PATH) as f:
        _HELIUS_KEYS = [line.strip() for line in f if line.strip()]
except FileNotFoundError:
    print("[!] Helius.txt not found. Please create it and add your API keys.")
    import sys
    sys.exit(1)

_KEY_IDX = 0
_KEY_LOCK = threading.Lock()

def _next_url() -> str:
    global _KEY_IDX
    with _KEY_LOCK:
        url = f"https://mainnet.helius-rpc.com/?api-key={_HELIUS_KEYS[_KEY_IDX % len(_HELIUS_KEYS)]}"
        _KEY_IDX += 1
    return url

# ── Synchronous RPC & Decoding Logic ───────────────────────────────────
def rpc_call(method: str, params: list, retries: int = 3) -> dict | None:
    for _ in range(retries):
        url = _next_url()
        data = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
        req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                result = json.loads(resp.read())
                if "error" in result:
                    return None
                return result.get("result")
        except Exception:
            time.sleep(0.5) 
            continue
    return None

def derive_pool_pda(mint_str: str) -> str | None:
    try:
        mint_pk = Pubkey.from_string(mint_str)
    except ValueError:
        return None
    pool_auth, _ = Pubkey.find_program_address([b"pool-authority", bytes(mint_pk)], PUMP_PROG)
    idx_bytes = CANONICAL_POOL_INDEX.to_bytes(2, "little")
    pool_addr, _ = Pubkey.find_program_address([b"pool", idx_bytes, bytes(pool_auth), bytes(mint_pk), bytes(SOL_PK)], AMM_PROG)
    return str(pool_addr)

def derive_global_config_pda() -> str:
    gc_addr, _ = Pubkey.find_program_address([b"global_config"], AMM_PROG)
    return str(gc_addr)

def parse_pubkey(data: bytes, off: int) -> str:
    return str(Pubkey.from_bytes(data[off:off + 32]))

def decode_pool(data: bytes) -> dict | None:
    if not data or len(data) < 245 or data[:8] != POOL_DISCRIMINATOR:
        return None
    return {
        "base_mint": parse_pubkey(data, 43),
        "quote_mint": parse_pubkey(data, 75),
        "lp_mint": parse_pubkey(data, 107),
        "base_vault": parse_pubkey(data, 139),
        "quote_vault": parse_pubkey(data, 171),
        "lp_supply": int.from_bytes(data[203:211], "little"),
        "coin_creator": parse_pubkey(data, 211),
        "is_mayhem_mode": bool(data[243]),
        "is_cashback_coin": bool(data[244]),
    }

def decode_global_config(data: bytes) -> dict | None:
    if not data or len(data) < 907 or data[:8] != GLOBAL_CONFIG_DISCRIMINATOR:
        return None
    return {
        "admin": parse_pubkey(data, 8),
        "lp_fee_bps": int.from_bytes(data[40:48], "little"),
        "protocol_fee_bps": int.from_bytes(data[48:56], "little"),
        "disable_flags": data[56],
        "coin_creator_fee_bps": int.from_bytes(data[313:321], "little"),
        "mayhem_mode_enabled": bool(data[417]),
        "is_cashback_enabled": bool(data[642]),
        "buyback_basis_points": int.from_bytes(data[899:907], "little"),
    }

def parse_spl_token_balance(data: bytes) -> int:
    return int.from_bytes(data[64:72], "little") if data and len(data) >= 72 else 0

def parse_mint_decimals(data: bytes) -> int:
    return data[44] if data and len(data) > 44 else 6

# ── Meteora Execution Logic ───────────────────────────────────────────
# ── PumpSwap Pipeline ──────────────────────────────────────────────────
CSV_FIELDS = [
    "signature", "mint", "traderPublicKey", "txType", "initialBuy", 
    "pool_address", "base_mint", "quote_mint", "price",
    "base_reserve", "quote_reserve", "raw_base_reserve", "raw_quote_reserve", 
    "base_decimals", "quote_decimals", "buy_disabled", "sell_disabled", 
    "is_mayhem_mode", "is_cashback_coin", "lp_fee_bps", "protocol_fee_bps", 
    "creator_fee_bps", "buyback_bps", "coin_creator", "base_vault", 
    "quote_vault", "lp_mint", "program", "scanned_at_utc"
]

async def async_rpc_call(method: str, params: list) -> dict | None:
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(None, rpc_call, method, params)

async def process_migration(ws_data: dict, global_config: dict, csv_lock: asyncio.Lock):
    """Analyzes token migration data from Test.py."""
    mint_str = ws_data.get("mint")
    if not mint_str:
        return

    pool_addr = derive_pool_pda(mint_str)
    if not pool_addr:
        return
    
    pool = None
    for attempt in range(4):
        result = await async_rpc_call("getMultipleAccounts", [[pool_addr], {"encoding": "base64", "commitment": "processed"}])
        if result and result.get("value") and result["value"][0]:
            raw = base64.b64decode(result["value"][0]["data"][0])
            pool = decode_pool(raw)
            if pool:
                break
        await asyncio.sleep(1.0)
        
    if not pool:
        return

    bv = pool["base_vault"]
    qv = pool["quote_vault"]
    bm = pool["base_mint"]
    qm = pool["quote_mint"]
    
    deps = [bv, qv, bm, qm]
    dep_result = await async_rpc_call("getMultipleAccounts", [deps, {"encoding": "base64", "commitment": "processed"}])
    if not dep_result or not dep_result.get("value"):
        return
        
    vals = dep_result["value"]
    raw_bal_a = parse_spl_token_balance(base64.b64decode(vals[0]["data"][0])) if vals[0] else 0
    raw_bal_b = parse_spl_token_balance(base64.b64decode(vals[1]["data"][0])) if vals[1] else 0
    if vals[2]:
        dec_a = parse_mint_decimals(base64.b64decode(vals[2]["data"][0]))
    else:
        print(f"  [!] WARNING: mint account for base/quote mint at index 2 not returned "
              f"by getMultipleAccounts (pool {pool_addr}) -- GUESSING 6 decimals instead "
              f"of reading the real value. Reserve/price numbers for this pool may be wrong.")
        dec_a = 6
    if vals[3]:
        dec_b = parse_mint_decimals(base64.b64decode(vals[3]["data"][0]))
    else:
        print(f"  [!] WARNING: mint account for base/quote mint at index 3 not returned "
              f"by getMultipleAccounts (pool {pool_addr}) -- GUESSING 6 decimals instead "
              f"of reading the real value. Reserve/price numbers for this pool may be wrong.")
        dec_b = 6

    bal_a = raw_bal_a / (10 ** dec_a)
    bal_b = raw_bal_b / (10 ** dec_b)
    if bal_a <= 0 or bal_b <= 0:
        return

    if qm == SOL_MINT_STR:
        base_mint, quote_mint, base_r, quote_r = bm, qm, bal_a, bal_b
        base_d, quote_d = dec_a, dec_b
        raw_base_r, raw_quote_r = raw_bal_a, raw_bal_b
    else:
        base_mint, quote_mint, base_r, quote_r = qm, bm, bal_b, bal_a
        base_d, quote_d = dec_b, dec_a
        raw_base_r, raw_quote_r = raw_bal_b, raw_bal_a

    price = round(quote_r / base_r, 12) if base_r > 0 else 0.0
    flags = global_config.get("disable_flags", 0)

    row_data = {
        **ws_data,
        "pool_address": pool_addr,
        "base_mint": base_mint,
        "quote_mint": quote_mint,
        "price": price,
        "base_reserve": round(base_r, 8),
        "quote_reserve": round(quote_r, 8),
        "raw_base_reserve": raw_base_r,
        "raw_quote_reserve": raw_quote_r,
        "base_decimals": base_d,
        "quote_decimals": quote_d,
        "buy_disabled": bool(flags & (1 << 3)),
        "sell_disabled": bool(flags & (1 << 4)),
        "is_mayhem_mode": pool.get("is_mayhem_mode", False),
        "is_cashback_coin": pool.get("is_cashback_coin", False),
        "lp_fee_bps": global_config.get("lp_fee_bps", 0),
        "protocol_fee_bps": global_config.get("protocol_fee_bps", 0),
        "creator_fee_bps": global_config.get("coin_creator_fee_bps", 0),
        "buyback_bps": global_config.get("buyback_basis_points", 0),
        "coin_creator": pool.get("coin_creator", ""),
        "base_vault": bv,
        "quote_vault": qv,
        "lp_mint": pool.get("lp_mint", ""),
        "program": "pumpswap_amm",
        "scanned_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }

    # Stream parsed PumpSwap analytics straight to the User Interface. Stamp
    # the forwarding time too (row_data already carries
    # `_runner_migration_detected_ms` via the `**ws_data` spread above) so
    # the Interface can log both "when the Runner first saw this" and "when
    # the Runner finished PumpSwap analysis and forwarded it".
    row_data["_runner_forwarded_ms"] = int(time.time() * 1000)
    log_trace("runner", "pumpswap_ready_forwarded", mint=mint_str,
              migration_detected_ms=row_data.get("_runner_migration_detected_ms"))
    await broadcast_to_ui("pumpswap_update", row_data)

    # Historical Log
    async with csv_lock:
        file_exists = os.path.isfile(PUMPSWAP_CSV)
        with open(PUMPSWAP_CSV, mode='a', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=CSV_FIELDS, extrasaction='ignore')
            if not file_exists or os.path.getsize(PUMPSWAP_CSV) == 0:
                writer.writeheader()
            writer.writerow(row_data)
            f.flush()

# ── Pool-detail caching (DAMM v2 / DLMM), fired on first detection ───────
# The first time a NEW pool is seen (below), fire off a background,
# best-effort call that fetches and caches its static details to
# <project_root>/pool_cache/<protocol>/<pool_address>.json - see
# Trade-Execution/pool_cache.py for exactly what gets cached.
#
# HISTORY: this used to shell out to `python pool_cache.py <protocol> <addr>`
# via subprocess.run() for process isolation from Trade-Execution's import
# graph/Helius key rotation/_config singleton. In practice that isolation
# cost far more than it bought: every single call had to spin up a brand
# new C:\Python...\python.exe interpreter, re-import the (heavy) solana/
# solders stack from scratch, and open a fresh RPC connection - on Windows
# that alone routinely blew past the 30s timeout under any real concurrent
# load (5-10 pools detected close together), which is exactly the
# "Pool detail cache failed ... timed out after 30 seconds" spam seen live.
# None of dex_common's import-time side effects are actually dangerous to
# share with this process (checked: _config is a lazy wrapper that only
# touches Keypair/Client on first use, which nothing here triggers; the
# only background thread it can start - the blockhash refresher - is only
# started by an explicit start_blockhash_refresher() call this file never
# makes). So: import pool_cache directly and call its functions in-process,
# still off the asyncio event loop via run_in_executor at every call site,
# same as before.
_TRADE_EXECUTION_DIR = os.path.join(BASE_DIR, "Trade-Execution")
if _TRADE_EXECUTION_DIR not in sys.path:
    sys.path.insert(0, _TRADE_EXECUTION_DIR)
import pool_cache as _pool_cache  # noqa: E402  (path insert above must run first)
from unified_meteora_damm_v2 import fetch_damm_v2_pool_keys as _fetch_damm_v2_pool_keys  # noqa: E402

_METEORA_TYPE_TO_CACHE_PROTOCOL = {"DAMM v2": "damm_v2", "DLMM": "dlmm"}


def _cache_pool_details(protocol: str, pool_address: str):
    try:
        if protocol == "damm_v2":
            _pool_cache.cache_damm_v2_pool(pool_address)
        elif protocol == "dlmm":
            _pool_cache.cache_dlmm_pool(pool_address)
    except Exception as e:
        print(f"  [!] Pool detail cache failed for {pool_address} ({protocol}): {type(e).__name__}: {e}")


# ── On-chain price fallback for pools the Data API hasn't indexed yet ────
# Meteora's Data API is the normal, cheap (one batched HTTP call covers up
# to 30 mints) source of a pool's price. But a pool created moments ago can
# come back with current_price/token_x_amount/token_y_amount all reading
# exactly 0 - not because the pool is empty, but because the API's crawler
# hasn't caught up yet (confirmed live: vault_x/vault_y come back as empty
# strings for these pools too). Rather than let the Interface fall back to a
# rough token-USD-price ratio, compute the REAL price directly from the
# on-chain account here - via pool_cache.py's onchain_price(), reusing the
# exact formulas from DAMM-V2-Formulas.txt / DLMM-V3-Formulas.txt that
# unified_meteora_damm_v2.py/unified_dlmm.py already implement for real
# trading - and patch it into the pool dict before broadcasting.
# Deliberately only triggered when the Data API price is genuinely unusable
# (checked by the caller) - this costs one real RPC round trip per call,
# unlike the free/batched Data API poll, so it must stay rare. Never
# blocks/breaks broadcast if it fails - the Interface's existing
# token-USD-price fallback still applies if this comes back empty.
#
# HISTORY: previously shelled out to
# `python pool_cache.py onchain_price <protocol> <addr>` per pool via
# subprocess.run(), same process-spawn cost problem as _cache_pool_details
# above - a fresh interpreter + full solana/solders re-import per pool,
# which is exactly why this was hitting its 15s timeout under load ("On-
# chain price fallback failed ... timed out after 15 seconds" in the log).
# Fixed the same way: call pool_cache.onchain_price() directly, in-process.
def _fill_onchain_price_fallback(pools: list):
    for p in pools:
        current_price = p.get("current_price") or p.get("price")
        if current_price:
            continue  # Data API price is usable - don't spend an RPC call
        protocol = _METEORA_TYPE_TO_CACHE_PROTOCOL.get(p.get("meteora_pool_type"))
        pool_addr = p.get("address", p.get("pool_address"))
        token_x = (p.get("token_x") or {}).get("address")
        token_y = (p.get("token_y") or {}).get("address")
        if not (protocol and pool_addr and token_x and token_y):
            continue
        try:
            data = _pool_cache.onchain_price(protocol, pool_addr)
            if not data:
                continue
            # Orient the decoder's a/b or x/y ordering to match THIS pool
            # dict's token_x/token_y ordering (not guaranteed to be the
            # same ordering the on-chain decoder happened to return).
            if protocol == "damm_v2":
                if data.get("token_a_mint") == token_x and data.get("token_b_mint") == token_y:
                    p["current_price"] = data["price_b_per_a"]
                elif data.get("token_a_mint") == token_y and data.get("token_b_mint") == token_x:
                    if data["price_b_per_a"] > 0:
                        p["current_price"] = 1.0 / data["price_b_per_a"]
            else:  # dlmm
                if data.get("token_x_mint") == token_x and data.get("token_y_mint") == token_y:
                    p["current_price"] = data["price_y_per_x"]
                elif data.get("token_x_mint") == token_y and data.get("token_y_mint") == token_x:
                    if data["price_y_per_x"] > 0:
                        p["current_price"] = 1.0 / data["price_y_per_x"]
            if p.get("current_price"):
                print(f"  [i] On-chain price fallback used for {pool_addr} ({protocol}): "
                      f"{p['current_price']} (Data API hadn't indexed this pool's price yet)")
        except Exception as e:
            print(f"  [!] On-chain price fallback failed for {pool_addr} ({protocol}): {e}")
            continue


# ── On-chain fee decode for DAMM v2 pools with dynamic fees ─────────────
# Meteora's Data API only exposes a DAMM v2 pool's STATIC base_fee_pct, plus
# a `dynamic_fee_initialized` boolean - it never reports the actual current
# fee once dynamic (volatility-based) fees are active. The Interface used to
# leave fee_pct null in that case and silently fall back to a flat 0.3%
# estimate for arbitrage-profit math (see normalizeMeteoraPool in
# Interface/index.html) - confirmed live to be wildly wrong: real decoded
# fees on live pools have been seen at 46-65%, not 0.3%, which was making
# the Interface report profits many times larger than what a real trade
# would actually clear.
#
# fetch_damm_v2_pool_keys() already decodes the pool's REAL current fee
# on-chain (base + the volatility-based dynamic component, exact same
# _decode_current_fee_pct math the Executioner uses at trade time - see
# unified_meteora_damm_v2.py) as part of building its pool-keys result; this
# just reuses that one on-chain fetch and attaches the number as
# `onchain_fee_pct` on the pool dict before it's broadcast, so the Interface
# can use the real value directly instead of guessing. Only called for DAMM
# v2 pools that actually have dynamic fees initialized - a pool with static
# fees already reports an accurate base_fee_pct from the Data API for free,
# no RPC round trip needed. DLMM isn't touched here: its Data API response
# already includes an accurate, already-current `dynamic_fee_pct` field
# (documented as base+variable combined), so it never had this gap.
def _fill_onchain_fee(pools: list):
    for p in pools:
        if p.get("meteora_pool_type") != "DAMM v2":
            continue
        if not (p.get("pool_config") or {}).get("dynamic_fee_initialized"):
            continue  # static fee only - the Data API's own base_fee_pct is already accurate
        pool_addr = p.get("address", p.get("pool_address"))
        if not pool_addr:
            continue
        try:
            keys = _fetch_damm_v2_pool_keys(pool_addr)
            if keys is not None and keys.base_fee_pct is not None:
                p["onchain_fee_pct"] = keys.base_fee_pct
        except Exception as e:
            print(f"  [!] On-chain fee decode failed for {pool_addr} (damm_v2): {type(e).__name__}: {e}")


# ── "Load Recent Pools" button (Interface -> Runner request/response) ───
# Backs the Interface button that asks for the most recent N PumpSwap-
# migrated mints that already have a Meteora pool, with LIVE current
# reserves, so already-drained ones (below 0.05 SOL / 5 USDC) don't show up
# as if they were still tradeable. The actual CSV-join/live-reserve/dead-
# pool-persistence work happens in Trade-Execution/recent_pools_scan.py, run
# as a SEPARATE SUBPROCESS rather than imported in-process - that script
# needs unified_pump_swap.py's real PumpSwap pool decoder for a correct
# reserve read, but importing that here would drag in dex_common.py's
# eager Helius-keyed RPC client pool (see recent_pools_scan.py's docstring
# for the full reasoning) - something this long-lived Runner process
# deliberately never does. A subprocess per button click is a one-time,
# user-triggered cost, not a per-5-second hot path, so the isolation is
# free in practice.
RECENT_POOLS_SCRIPT = os.path.join(_TRADE_EXECUTION_DIR, "recent_pools_scan.py")
RECENT_POOLS_LIMIT_DEFAULT = 100
RECENT_POOLS_TIMEOUT_SEC = 180  # generous: up to 100 mints x (1 Meteora HTTP + maybe 1 PumpSwap RPC) each


async def handle_fetch_recent_pools(websocket, request_data: dict):
    limit = request_data.get("limit") or RECENT_POOLS_LIMIT_DEFAULT
    try:
        limit = max(1, min(int(limit), 500))  # sane bounds regardless of what the client sends
    except (TypeError, ValueError):
        limit = RECENT_POOLS_LIMIT_DEFAULT

    await send_to_client(websocket, "recent_pools_status", {"phase": "started", "limit": limit})
    print(f"  [i] Load Recent Pools: scanning up to {limit} mint(s)...")

    try:
        proc = await asyncio.create_subprocess_exec(
            sys.executable, RECENT_POOLS_SCRIPT, str(limit),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=RECENT_POOLS_TIMEOUT_SEC)
    except asyncio.TimeoutError:
        try:
            proc.kill()
        except Exception:
            pass
        print(f"  [!] Load Recent Pools: scan timed out after {RECENT_POOLS_TIMEOUT_SEC}s")
        await send_to_client(websocket, "recent_pools_error", {"message": f"Scan timed out after {RECENT_POOLS_TIMEOUT_SEC}s"})
        return
    except Exception as e:
        print(f"  [!] Load Recent Pools: failed to launch scan subprocess: {type(e).__name__}: {e}")
        await send_to_client(websocket, "recent_pools_error", {"message": f"Failed to launch scan: {e}"})
        return

    # recent_pools_scan.py sends its own progress/diagnostics to stderr and
    # exactly one JSON line to stdout - relay stderr to this process's own
    # console for visibility (same place every other subprocess's [i]/[!]
    # lines already show up), and parse stdout as the actual result.
    stderr_text = stderr.decode(errors="replace").strip()
    if stderr_text:
        for line in stderr_text.splitlines():
            print(f"  [recent-pools-scan] {line}")

    # Diagnostic: if the scan's stdout ever comes back empty/unparseable
    # again, the exit code tells us WHY at a glance - e.g. a negative code on
    # Windows (like -1073741819 / 0xC0000005, access violation) means a
    # native crash in a Rust-backed dependency (solders, etc.), which no
    # amount of Python-level try/except in recent_pools_scan.py could ever
    # catch, vs. a small positive code meaning the script's own top-level
    # exception guard ran (and should have still produced valid JSON - if it
    # didn't, that guard itself has a bug).
    if proc.returncode not in (0, None):
        print(f"  [!] Load Recent Pools: scan subprocess exited with code {proc.returncode} "
              f"(non-zero/negative usually means it was killed or crashed natively, not a "
              f"normal Python exception - see stderr above for the last thing it logged)")

    # recent_pools_scan.py is contractually supposed to print EXACTLY one
    # JSON line to stdout, but a prior bug showed this can't be fully
    # guaranteed - a library it imports (unified_pump_swap.py) had its own
    # plain print() calls that landed on stdout ahead of the real JSON line,
    # corrupting a naive json.loads(stdout.strip()) even though the JSON
    # itself, later in the stream, was perfectly valid. That specific leak
    # is now plugged at the source (stdout redirected to stderr around the
    # library calls in recent_pools_scan.py), but parsing only the LAST
    # non-empty line here is a cheap, permanent defense-in-depth against
    # any future stray stdout write from a dependency this script doesn't
    # control - the intentional print(json.dumps(...)) call is always the
    # final thing recent_pools_scan.py writes to stdout before exiting.
    stdout_text = stdout.decode(errors="replace").strip()
    stdout_lines = [line for line in stdout_text.splitlines() if line.strip()]
    last_line = stdout_lines[-1] if stdout_lines else ""
    try:
        payload = json.loads(last_line)
    except Exception as e:
        print(f"  [!] Load Recent Pools: could not parse scan output: {type(e).__name__}: {e} "
              f"(exit code: {proc.returncode}, stdout bytes: {len(stdout)}, stderr bytes: {len(stderr)}, "
              f"stdout lines: {len(stdout_lines)})")
        if len(stdout_lines) > 1:
            print(f"  [!] Load Recent Pools: stdout had {len(stdout_lines)} lines instead of the "
                  f"expected 1 - something wrote extra text to stdout ahead of the JSON line; "
                  f"first stray line: {stdout_lines[0][:200]!r}")
        await send_to_client(websocket, "recent_pools_error", {"message": "Scan produced no usable output - check Runner console for details"})
        return

    results = payload.get("results", [])
    print(f"  [i] Load Recent Pools: {len(results)} mint(s) survived the liquidity floor "
          f"(checked={payload.get('checked')}, newly_dead={payload.get('newly_dead')}, "
          f"already_dead_skipped={payload.get('already_dead_skipped')})")

    loop = asyncio.get_running_loop()
    for entry in results:
        meteora_pools = entry.get("meteora_pools") or []
        # Reuse the SAME accuracy passes the live 5s poll loop applies -
        # avoids re-implementing fee-decode/price-fallback a second time in
        # the subprocess (which would risk drifting from the real trade math
        # over time). Both are safe to call from here: same in-process
        # pool_cache/unified_meteora_damm_v2 imports the Runner already made
        # at startup.
        await loop.run_in_executor(None, _fill_onchain_price_fallback, meteora_pools)
        await loop.run_in_executor(None, _fill_onchain_fee, meteora_pools)

        pumpswap_row = dict(entry.get("pumpswap") or {})
        if pumpswap_row:
            await send_to_client(websocket, "pumpswap_update", pumpswap_row)

        if meteora_pools:
            await send_to_client(websocket, "meteora_update", {
                "mint": entry.get("mint"),
                "pools": meteora_pools,
                "_runner_migration_detected_ms": None,
                "_runner_meteora_detected_ms": int(time.time() * 1000),
                # This is a bulk historical load, not a live "just detected a
                # new pool" event - suppress the per-pool "Found N pool(s)"
                # Live Console spam for what could be up to 100 mints at
                # once (see handleMeteoraUpdate in Interface/index.html).
                "_is_refresh": True,
            })

    await send_to_client(websocket, "recent_pools_status", {
        "phase": "done",
        "returned": len(results),
        "checked": payload.get("checked"),
        "newly_dead": payload.get("newly_dead"),
        "already_dead_skipped": payload.get("already_dead_skipped"),
    })


# ── Recurring Meteora pool-detection poll (5s, parallel per-mint) ────────
# A single check at migration time isn't enough: a mint's Meteora pool
# doesn't necessarily exist the instant migration fires, and a mint isn't
# limited to one pool (it can pick up several - DLMM, DAMM v2, sometimes
# more than one of the same type - over time). So every migrated mint gets
# tracked here and re-checked every 5 seconds until it expires out of the
# tracking window. Only pools not already seen for a given mint get
# forwarded, so this never re-broadcasts something already reported.
#
# HISTORY: this used to try to batch multiple mints into one request via
# `filter_by=token_x=[m1,m2,...]`. That approach is dead - confirmed live
# that Meteora's datapi does NOT reliably support bulk/batched filtering:
# beyond the earlier '|' vs ',' separator bug, batching enough mints into one
# URL also started throwing SSL errors under load (SSLEOFError / connection
# resets) once the tracked-mint count grew past ~15-18. The user independently
# confirmed (via the working Meteora-Scanner.py / Meteora-Scanner-2.py
# scripts) that Meteora's API does NOT support bulk fetching at all - only
# single-mint queries via the generic `?query=<mint>` parameter are reliable,
# and Meteora's documented rate limit is 25 requests/second.
#
# THE FIX: query every tracked mint INDIVIDUALLY (exactly like
# Meteora-Scanner.py's proven-working get_meteora_pools_all_details), but run
# those individual queries CONCURRENTLY across a bounded thread pool so a
# growing tracked-mint list doesn't blow through the 5-second poll interval.
# _METEORA_RATE_LIMITER caps the combined request rate (across DLMM + DAMM v2
# + every thread) to a safe 20/sec - comfortably under Meteora's 25/sec cap,
# leaving headroom for the on-chain price fallback / pool-detail-cache
# subprocesses that also run around the same time.
# Lowered from 5.0s to 1.0s for faster pool detection right after migration.
# This is safe from overlapping polls WITHOUT any extra locking/guard: the
# loop below is a single sequential coroutine (`while True: await
# asyncio.sleep(...); <do a full poll tick>`) - the sleep happens BEFORE the
# tick's work, and the next sleep can't start until the ENTIRE current tick
# (every mint's requests, price/fee fallback, broadcasts, CSV writes) has
# finished. So the true cadence is always `max(METEORA_POLL_INTERVAL_SEC,
# actual tick duration) `, never less - if a tick ever takes longer than 1s
# (more likely as the tracked-mint count grows), the next one simply starts
# later, it can NEVER start while the previous one is still running. The
# _METEORA_RATE_LIMITER further caps the actual outbound request rate to
# Meteora regardless of how often this loop wakes up, so a faster wake-up
# interval only shortens the GAP between ticks when there's little work to
# do (e.g. right after a Runner restart, few mints tracked) - it can't cause
# request bursts or overlapping in-flight polls under load.
# ── Tracked mints (from PumpPortal) ──────────────────────────
_TRACKED_MINTS: set = set()  # mint addresses reported by PumpPortal
_GRPC_DAEMON_WS_URL = "ws://127.0.0.1:8790"

async def _handle_meteora_pool_from_daemon(mint_address: str, msg: dict, csv_lock: asyncio.Lock):
    """Process a Meteora pool_created event from the gRPC daemon and broadcast to UI."""
    protocol = msg.get("protocol")
    pool_address = msg.get("pool_address")
    meteora_type = "DLMM" if protocol == "dlmm" else "DAMM v2"

    pool = {"address": pool_address, "meteora_pool_type": meteora_type}
    if protocol == "dlmm":
        pool["token_x_mint"] = msg.get("token_x_mint")
        pool["token_y_mint"] = msg.get("token_y_mint")
        pool["current_price"] = None
        pool["bin_step"] = msg.get("bin_step")
        pool["active_id"] = msg.get("active_id")
        pool["token_x_amount"] = msg.get("token_x_amount")
        pool["token_y_amount"] = msg.get("token_y_amount")
    elif protocol == "damm_v2":
        pool["token_a_mint"] = msg.get("token_a_mint")
        pool["token_b_mint"] = msg.get("token_b_mint")
        pool["pool_fees"] = msg.get("pool_fees")
        pool["current_price"] = None

    loop = asyncio.get_running_loop()
    await loop.run_in_executor(None, _fill_onchain_price_fallback, [pool])
    if protocol == "damm_v2":
        await loop.run_in_executor(None, _fill_onchain_fee, [pool])

    cache_protocol = _METEORA_TYPE_TO_CACHE_PROTOCOL.get(meteora_type)
    if cache_protocol and pool_address:
        loop.run_in_executor(None, _cache_pool_details, cache_protocol, pool_address)

    meteora_detected_ms = int(time.time() * 1000)
    print(f"  \u26a1 [Meteora Match] Found {meteora_type} pool {pool_address} for {mint_address} (gRPC)")
    log_trace("runner", "meteora_pool_detected", mint=mint_address,
              meteora_detected_ms=meteora_detected_ms, pool_count=1)

    await broadcast_to_ui("meteora_update", {
        "mint": mint_address, "pools": [pool],
        "_runner_meteora_detected_ms": meteora_detected_ms,
    })

    async with csv_lock:
        file_exists = os.path.isfile(METEORA_CSV)
        with open(METEORA_CSV, mode="a", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            if not file_exists or os.path.getsize(METEORA_CSV) == 0:
                writer.writerow(["timestamp", "mint", "pool_type", "pool_address"])
            writer.writerow([
                datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                mint_address, meteora_type, pool_address,
            ])


async def daemon_ws_listener(csv_lock: asyncio.Lock):
    """Connects to the local gRPC stream daemon at ws://127.0.0.1:8790
    and processes pool_created events for PumpPortal-tracked mints.
    Replaces the old Meteora HTTP poll loop. Auto-reconnects on drop."""
    while True:
        try:
            async with websockets.connect(_GRPC_DAEMON_WS_URL, ping_interval=None) as ws:
                print("[*] Connected to gRPC daemon WebSocket at", _GRPC_DAEMON_WS_URL)
                async for raw in ws:
                    try:
                        msg = json.loads(raw)
                    except json.JSONDecodeError:
                        continue

                    msg_type = msg.get("type")
                    if msg_type == "pool_created":
                        protocol = msg.get("protocol")
                        if protocol == "pumpswap":
                            continue  # handled by process_migration from PumpPortal

                        # Meteora: check if mint is PumpPortal-tracked
                        mint_a = msg.get("token_x_mint") or msg.get("token_a_mint")
                        mint_b = msg.get("token_y_mint") or msg.get("token_b_mint")
                        tracked = mint_a if mint_a in _TRACKED_MINTS else (mint_b if mint_b in _TRACKED_MINTS else None)
                        if tracked:
                            asyncio.create_task(_handle_meteora_pool_from_daemon(tracked, msg, csv_lock))

                    elif msg_type == "pool_tx":
                        pass  # live price updates — future

        except (websockets.ConnectionClosed, OSError, Exception) as e:
            print(f"[!] Daemon WS disconnected: {type(e).__name__}: {e}. Reconnecting in 5s...")
            await asyncio.sleep(5)


async def mint_consumer(queue: asyncio.Queue, global_config: dict, csv_lock: asyncio.Lock):
    while True:
        ws_data = await queue.get()
        mint_str = ws_data.get("mint")
        if mint_str:
            migration_detected_ms = ws_data.get("_runner_migration_detected_ms")
            asyncio.create_task(process_migration(ws_data, global_config, csv_lock))
            _TRACKED_MINTS.add(mint_str)
        queue.task_done()

async def websocket_listener(queue: asyncio.Queue):
    uri = "wss://pumpportal.fun/api/data?b8rkjvb26h47cj2nanv30bud9d4m4ybg6wt38tu36nx4yeakf8tqmdhr75vmeu2a9n846gafed16rnv98tx6mpbka5hqexaef9kn4ujcexnk8vthdnn4ac275xun0h3c611qmvka84yku6t86cvtmd5hkgc9ndrt3evurd8d5j70k2e9ncpwt3ud143ektf9n74mrbf5dkkuf8"
    ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ssl_context.check_hostname = False
    ssl_context.verify_mode = ssl.CERT_NONE

    async with websockets.connect(uri, ping_interval=None, ssl=ssl_context) as websocket:
        await websocket.send(json.dumps({"method": "subscribeMigration"}))
        print("[*] Subscribed to PumpPortal migrations. System fully operational.")
        async for message in websocket:
            data = json.loads(message)
            if "mint" in data:
                # Stamp the exact millisecond this migration was detected, and
                # carry it through `data` (spread into row_data in
                # process_migration below) so every downstream stage can log
                # against the same original detection timestamp.
                data["_runner_migration_detected_ms"] = int(time.time() * 1000)
                log_trace("runner", "migration_detected", mint=data.get("mint"),
                          signature=data.get("signature") or data.get("txSignature"))
                await queue.put(data)

# ── Main Entrypoint ────────────────────────────────────────────────────
async def main():
    print("=" * 60)
    print("  Engine Operating Room - Routing To Local UI Dashboard")
    print("=" * 60)

    import concurrent.futures
    loop = asyncio.get_running_loop()
    max_rpc_workers = (len(_HELIUS_KEYS) * 2 if '_HELIUS_KEYS' in globals() else 20) + 15
    loop.set_default_executor(concurrent.futures.ThreadPoolExecutor(max_workers=max_rpc_workers))

    # Initializing global configuration setup from Test.py
    gc_addr = derive_global_config_pda()
    gc_result = rpc_call("getAccountInfo", [gc_addr, {"encoding": "base64", "commitment": "processed"}])
    global_config = {}
    if gc_result and gc_result.get("value"):
        raw_gc = base64.b64decode(gc_result["value"]["data"][0])
        decoded_gc = decode_global_config(raw_gc)
        if decoded_gc:
            global_config = decoded_gc

    queue = asyncio.Queue()
    csv_lock = asyncio.Lock()

    # Start the local outbound UI connection server
    ui_server = await websockets.serve(ui_handler, "localhost", 8765)
    print("[*] Local UI stream server active at: ws://localhost:8765")

    await asyncio.gather(
        websocket_listener(queue),
        mint_consumer(queue, global_config, csv_lock),
        daemon_ws_listener(csv_lock),
        ui_server.wait_closed()
    )

if __name__ == "__main__":
    asyncio.run(main())