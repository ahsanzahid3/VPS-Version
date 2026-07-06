"""
ws_trade_engine.py — WebSocket front door for the swap-execution engine.

*** COMPLETELY REWRITTEN ***
Replaced all custom pool modules (unified_*.py, dex_router.py, bridge_daemon.mjs,
Jito sender, ALT tables) with Raptor DEX Aggregator running in WSL.

Raptor handles:
  - Route finding across 23 DEXes (Raydium, Meteora, PumpSwap, etc.)
  - Pool state indexing via Yellowstone gRPC (no custom decode)
  - Swap instruction building with tokenLedger for arb composition
  - Transaction submission via Yellowstone Jet TPU (no Jito bundle)
  - Address lookup table management

This module RETAINS the same WebSocket protocol on ws://localhost:8899 so the
browser Interface does not change. The only difference is the execution backend.

Responsibilities
-----------------
1. Accept commands from the UI:    (IDENTICAL to old engine)
     {"type": "execute_direct", ...}
     {"type": "execute",        ...}
     {"type": "execute_all",    ...}
     {"type": "stop_all"}
     {"type": "update_settings", ...}
     {"type": "get_settings"}
2. Execute trades via Raptor + JupLend flash loan subprocess
3. Broadcast status to every connected UI client
4. Periodically broadcast wallet balances

Run: python ws_trade_engine.py
"""

from __future__ import annotations

import asyncio
import base64
import json
import os
import socket
import sys
import time
import traceback
from concurrent.futures import ThreadPoolExecutor

import websockets
from solders.keypair import Keypair  # type: ignore
from solders.pubkey import Pubkey  # type: ignore
from solders.hash import Hash

# ── Raptor backend (replaces dex_router.py + all unified_*.py) ────────
import wsl_raptor_manager as raptor_mgr
import raptor_client as raptor
from dex_common import _config, get_all_token_balances, RPC, start_blockhash_refresher, log_trace, get_cached_blockhash

def _force_kill_port(port: int):
    """Kill any Windows process holding the given TCP port.
    Prevents stale processes from blocking the new instance."""
    import subprocess as _sp
    try:
        out = _sp.check_output(
            ["netstat", "-ano"],
            text=True, stderr=_sp.DEVNULL, timeout=5
        )
        for line in out.splitlines():
            if f":{port}" in line and "LISTENING" in line:
                parts = line.strip().split()
                if parts:
                    pid = parts[-1]
                    try:
                        _sp.run(["taskkill", "/F", "/PID", pid],
                                capture_output=True, timeout=3)
                        print(f"[Engine] Killed stale process PID {pid} on port {port}")
                    except Exception:
                        pass
    except Exception:
        pass


WSOL = "So11111111111111111111111111111111111111112"
USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"


async def _wait_for_raptor(poll_sec: float = 1.0):
    """Poll Raptor until it can serve a real quote.

    The user is expected to have started the Raptor WSL binary manually.
    First waits for /health to respond, then polls /quote until it
    returns something other than 503 (warming up).
    Runs indefinitely (no timeout, no retry limit).
    """
    import aiohttp
    health_url = "http://localhost:8080/health"
    quote_url = "http://localhost:8080/quote"
    attempt = 0
    print(f"[Engine] Polling {health_url} every {poll_sec}s — start Raptor in WSL to proceed...")
    async with aiohttp.ClientSession() as session:
        # Phase 1: wait for /health
        while True:
            attempt += 1
            try:
                async with session.get(health_url, timeout=aiohttp.ClientTimeout(total=5)) as resp:
                    if resp.status == 200:
                        print(f"[Engine] ✅ /health OK after {attempt} attempt(s)")
                        break
                    else:
                        print(f"[Engine] ⚠ /health → {resp.status} (attempt {attempt})")
            except asyncio.TimeoutError:
                print(f"[Engine] ⏱ /health timeout (attempt {attempt})")
            except aiohttp.ClientError as e:
                print(f"[Engine] 🔌 /health connection failed: {type(e).__name__} (attempt {attempt})")
            await asyncio.sleep(poll_sec)

        # Phase 2: wait until /quote returns a non-503 response
        print(f"[Engine] 📡 /health OK, now waiting for /quote to be ready... (503 = still warming up)")
        while True:
            attempt += 1
            try:
                async with session.get(quote_url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    if resp.status == 503:
                        print(f"[Engine] ⏳ /quote → 503 warming up (attempt {attempt})")
                    elif resp.status < 500:
                        print(f"[Engine] ✅ /quote ready after {attempt} attempt(s) (status {resp.status})")
                        return
                    else:
                        print(f"[Engine] ⚠ /quote → {resp.status} (attempt {attempt})")
            except (asyncio.TimeoutError, aiohttp.ClientError) as e:
                print(f"[Engine] 🔌 /quote error: {type(e).__name__} (attempt {attempt})")
            await asyncio.sleep(poll_sec)

# ── Cached USDC→SOL bridge quote (3-hop leg 3, route never changes) ──
_USDC_SOL_BRIDGE_QUOTE: dict | None = None

HOST = "0.0.0.0"
PORT = 8899

# ── Trade executor thread pool ────────────────────────────────────────
MAX_CONCURRENCY_CAP = 16
EXECUTOR = ThreadPoolExecutor(max_workers=MAX_CONCURRENCY_CAP + 4)

# ── Connected UI clients ──────────────────────────────────────────────
CLIENTS: set = set()

# ── Runtime state ─────────────────────────────────────────────────────
SETTINGS = {
    "min_profit_sol": 0.0001,
    "min_profit_usd": 0.0,
    "slippage_pct": 5,
    "max_concurrent_trades": 3,
    "max_tx_fee_sol": 0.000005,
    "max_priority_fee_sol": 0.000005,
    "priority_fee_lamports": 5000,
}
STOP_FLAG = False

_SEM_LOCK = asyncio.Lock()
_semaphore: asyncio.Semaphore | None = None
_semaphore_capacity: int | None = None

LATENCY_WARN_SEC = 0.015


async def get_semaphore() -> asyncio.Semaphore:
    global _semaphore, _semaphore_capacity
    async with _SEM_LOCK:
        n = max(1, min(MAX_CONCURRENCY_CAP, int(SETTINGS.get("max_concurrent_trades", 3))))
        if _semaphore is None or _semaphore_capacity != n:
            _semaphore = asyncio.Semaphore(n)
            _semaphore_capacity = n
    return _semaphore


def _now() -> float:
    return time.time()


def _disable_nagle(websocket):
    try:
        transport = getattr(websocket, "transport", None)
        sock = transport.get_extra_info("socket") if transport else None
        if sock is not None:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except Exception:
        pass


async def broadcast(msg: dict):
    msg.setdefault("ts", _now())
    if not CLIENTS:
        return
    data = json.dumps(msg)
    await asyncio.gather(*[c.send(data) for c in CLIENTS], return_exceptions=True)


async def status(pair_key: str, kind: str, message: str = "", details: str = "", **extra):
    payload = {"type": kind, "pair_key": pair_key, "message": message, "details": details}
    payload.update(extra)
    await broadcast(payload)


def _borrow_mint(asset: str) -> str:
    return USDC_MINT if str(asset).upper() == "USDC" else WSOL


# ═══════════════════════════════════════════════════════════════════════
# Raptor Trade Execution (blocking — always via run_in_executor)
# ═══════════════════════════════════════════════════════════════════════

def _swap_decimals(mint_str: str) -> int:
    return 9 if mint_str == WSOL else (6 if mint_str == USDC_MINT else 9)


async def _raptor_direct_swap(
    direction: str,
    pool_address: str,
    amount: float,
    slippage: int,
    quote: str,
) -> tuple[bool, str]:
    """Single-hop direct swap via Raptor.
    
    "quote" is the quote_mint symbol ("SOL" or "USDC"). The actual
    pool's mints are resolved via Raptor's route finding — we just
    tell Raptor what we want to swap.
    """
    borrow_asset = quote if quote else "SOL"
    borrow_mint = _borrow_mint(borrow_asset)

    # Determine input/output mint based on direction
    if direction == "buy":
        input_mint = borrow_mint
        output_mint = pool_address  # This is wrong — pool_address is the pool, not the token!
        # FIXME: We need the token mint, not the pool address
        return False, "Direct swap requires token mint, not pool address. Use a pair_key instead."
    elif direction == "sell":
        input_mint = pool_address
        output_mint = borrow_mint
        return False, "Direct swap requires token mint, not pool address. Use a pair_key instead."

    return False, f"Unknown direction: {direction}"


async def _raptor_direct_swap_v2(
    token_mint: str,
    borrow_mint: str,
    amount: float,
    slippage: int,
    is_sell: bool,
) -> tuple[bool, str]:
    """Direct swap via Raptor, given explicit token mints."""
    keypair = _config.payer_keypair
    user_pubkey_str = str(keypair.pubkey())
    slippage_bps = int(slippage * 100)
    amount_raw = int(amount * (10 ** _swap_decimals(borrow_mint)))

    if is_sell:
        input_mint = token_mint
        output_mint = borrow_mint
        # For sells, amount must be in token decimals
        sell_decimals = 9  # We don't always know this — Raptor will handle it
        # Pass amount in SOL equivalent for now
        amount_raw = int(amount * 10 ** 9)
        input_mint = token_mint
        output_mint = borrow_mint
    else:
        input_mint = borrow_mint
        output_mint = token_mint

    # Get quote
    q = await raptor.quote(input_mint, output_mint, amount_raw, slippage_bps)
    if q is None:
        return False, "Raptor /quote failed"
    if not q.get("routePlan"):
        return False, "No route found"

    # Get transaction, sign, send
    success, details = await raptor.build_and_send_direct_swap(
        q, user_pubkey_str, keypair,
        priority_fee_lamports=SETTINGS.get("priority_fee_lamports", 5000),
    )
    return success, details


async def _raptor_2hop(
    token_mint: str,
    borrow_mint: str,
    borrow_amount: float,
    slippage: int,
    trace_mint: str = None,
    interface_estimate: dict = None,
) -> tuple[bool, str]:
    """2-hop flash-loan arbitrage via Raptor + JupLend flash loan.
    
    Leg 1: borrow_mint → token_mint  (buy the token)
    Leg 2: token_mint → borrow_mint  (sell the token, repay)
    
    Uses Raptor's tokenLedgerInstruction for the buy leg so the sell
    leg adapts to whatever the buy leg actually produced on-chain.
    """
    keypair = _config.payer_keypair
    user_pubkey_str = str(keypair.pubkey())
    borrow_decimals = _swap_decimals(borrow_mint)
    borrow_raw = int(borrow_amount * (10 ** borrow_decimals))
    slippage_bps = int(slippage * 100)

    # Log trace: flash loan build started
    log_trace("executioner", "flash_loan_prep", mint=trace_mint,
              borrow_amount=borrow_amount, borrow_asset=borrow_mint)

    # ── Step 1: Build JupLend flash loan instructions ──
    flash = await asyncio.get_running_loop().run_in_executor(
        EXECUTOR, raptor.build_flash_loan_ixs,
        borrow_raw, borrow_mint, user_pubkey_str,
    )
    if flash is None:
        return False, "Flash loan instruction building failed"

    log_trace("executioner", "flash_loan_ix_ready", mint=trace_mint,
              payback_raw=flash.get("paybackRaw"))

    # ── Step 2: Quote buy leg only (no sell quote needed —
    #    the sell route is the reverse of the buy route, and
    #    tokenLedger handles runtime amount resolution) ──
    buy_quote = await raptor.quote(borrow_mint, token_mint, borrow_raw, slippage_bps)
    if buy_quote is None:
        return False, "Raptor /quote failed for buy leg"
    if not buy_quote.get("routePlan"):
        return False, f"No route found for {fmtMint(borrow_mint)} → {fmtMint(token_mint)}"

    buy_out = int(buy_quote.get("outAmount", "0"))
    if buy_out <= 0:
        return False, f"Buy leg quote returned zero outAmount"

    log_trace("executioner", "quotes_ready", mint=trace_mint,
              buy_out_raw=buy_out)

    # ── Step 3: Quote sell leg AND get buy swap-instructions IN PARALLEL ──
    async def _do_sell_quote():
        q = await raptor.quote(token_mint, borrow_mint, buy_out, slippage_bps)
        if q is None:
            return None
        if not q.get("routePlan"):
            return None
        return q

    async def _do_buy_ix():
        ix = await raptor.swap_instructions(buy_quote, user_pubkey_str, compute_token_ledger=True)
        if ix is None:
            return None
        return ix

    buy_ix_task = asyncio.create_task(_do_buy_ix())
    sell_quote = await _do_sell_quote()
    if sell_quote is None:
        return False, "Raptor /quote failed for sell leg"
    buy_ix = await buy_ix_task
    if buy_ix is None:
        return False, "Raptor /swap-instructions failed for buy leg"

    # ── Step 4: Get sell swap-instructions ──
    sell_ix = await raptor.swap_instructions(sell_quote, user_pubkey_str)
    if sell_ix is None:
        return False, "Raptor /swap-instructions failed for sell leg"

    log_trace("executioner", "swap_ix_ready", mint=trace_mint)

    # ── Step 5: Assemble, sign, send ──
    blockhash = await asyncio.get_running_loop().run_in_executor(
        EXECUTOR, get_cached_blockhash,
    )

    priority_lamports = SETTINGS.get("priority_fee_lamports", 5000)

    success, details = await raptor.build_and_send_arb(
        flash, buy_ix, sell_ix, keypair, Hash.from_string(str(blockhash)),
        priority_fee_lamports=priority_lamports,
        compute_unit_budget=600_000,
    )

    # Log trace outcome
    log_trace("executioner", "tx_confirmed" if success else "tx_failed",
              mint=trace_mint, details=details[:200] if details else "")

    return success, details


async def _raptor_3hop(
    token_mint: str,
    borrow_mint: str,
    repay_mint: str,
    borrow_amount: float,
    slippage: int,
    trace_mint: str = None,
) -> tuple[bool, str]:
    """3-hop flash-loan arbitrage via Raptor.
    
    Leg 1: borrow_mint → token_mint (buy token on PumpSwap — SOL pair)
    Leg 2: token_mint → repay_mint  (sell token for USDC on Meteora)
    Leg 3: repay_mint → borrow_mint (bridge USDC → SOL — cached, route never changes)
    
    NOTE: Most arb opportunities use 2 hop. The 3-hop is only needed
    when the token is quoted in USDC but we borrow in SOL (or vice versa).
    """
    keypair = _config.payer_keypair
    user_pubkey_str = str(keypair.pubkey())
    borrow_decimals = _swap_decimals(borrow_mint)
    borrow_raw = int(borrow_amount * (10 ** borrow_decimals))
    slippage_bps = int(slippage * 100)

    log_trace("executioner", "3hop_flash_loan_prep", mint=trace_mint)

    # Flash loan instructions
    flash = await asyncio.get_running_loop().run_in_executor(
        EXECUTOR, raptor.build_flash_loan_ixs,
        borrow_raw, borrow_mint, user_pubkey_str,
    )
    if flash is None:
        return False, "Flash loan instruction building failed"

    # ── Step 1: Quote leg 1 (borrow → token) ──
    q1 = await raptor.quote(borrow_mint, token_mint, borrow_raw, slippage_bps)
    if not q1 or not q1.get("routePlan"):
        return False, "No route for leg 1"

    leg1_out = int(q1.get("outAmount", "0"))
    if leg1_out <= 0:
        return False, "Leg 1 quote zero outAmount"

    # ── Step 2: Parallel — leg1 swap-instructions + leg2 quote ──
    async def _do_leg1_ix():
        return await raptor.swap_instructions(q1, user_pubkey_str, compute_token_ledger=True)

    async def _do_leg2_quote():
        q = await raptor.quote(token_mint, repay_mint, leg1_out, slippage_bps)
        if q is None or not q.get("routePlan"):
            return None
        return q

    leg1_ix_task = asyncio.create_task(_do_leg1_ix())
    q2 = await _do_leg2_quote()
    if q2 is None:
        return False, "No route for leg 2"
    leg2_out = int(q2.get("outAmount", "0"))
    if leg2_out <= 0:
        return False, "Leg 2 quote zero outAmount"
    ix1 = await leg1_ix_task
    if ix1 is None:
        return False, "Leg 1 swap-instructions failed"

    # ── Step 3: Parallel — leg2 swap-instructions + leg3 (cached bridge) ──
    # Leg 3 is USDC→SOL. The route for this highly-liquid pair never changes,
    # so we use a cached quote warmed on startup instead of a live quote.
    global _USDC_SOL_BRIDGE_QUOTE
    leg3_quote = _USDC_SOL_BRIDGE_QUOTE
    if leg3_quote is None:
        # Still warm it with the best available amount estimate
        leg3_quote = await raptor.quote(USDC_MINT, WSOL, leg2_out, slippage_bps)
        _USDC_SOL_BRIDGE_QUOTE = leg3_quote

    async def _do_leg2_ix():
        return await raptor.swap_instructions(q2, user_pubkey_str)

    async def _do_leg3_ix():
        return await raptor.swap_instructions(leg3_quote, user_pubkey_str)

    ix2_task = asyncio.create_task(_do_leg2_ix())
    ix3 = await _do_leg3_ix()
    ix2 = await ix2_task
    if any(x is None for x in (ix2, ix3)):
        return False, "Failed to get swap instructions for leg 2 or leg 3"

    log_trace("executioner", "3hop_swap_ix_ready", mint=trace_mint)

    # ── Step 4: Assemble, sign, send ──
    blockhash = await asyncio.get_running_loop().run_in_executor(
        EXECUTOR, get_cached_blockhash,
    )
    blockhash_hash = Hash.from_string(str(blockhash))

    from solders.instruction import Instruction as _Ins
    from solders.compute_budget import set_compute_unit_limit, set_compute_unit_price
    from solders.message import MessageV0
    from solders.transaction import VersionedTransaction

    priority_lamports = SETTINGS.get("priority_fee_lamports", 5000)
    cu_budget = 800_000  # 3-hop needs more CU
    cu_price = max(1, int(round(priority_lamports * 1_000_000 / cu_budget)))

    ixs = [
        set_compute_unit_price(cu_price),
        set_compute_unit_limit(cu_budget),
    ]

    # Setup (dedup)
    seen_setup = set()
    for src in (ix1, ix2, ix3):
        for raw in src.get("setupInstructions", []):
            key = (raw["programId"], raw["data"])
            if key not in seen_setup:
                seen_setup.add(key)
                ixs.append(raptor._deserialize_instruction(raw))

    # Borrow
    ixs.append(raptor._deserialize_instruction(flash["borrowIx"]))

    # Token ledger
    if "tokenLedgerInstruction" in ix1:
        ixs.append(raptor._deserialize_instruction(ix1["tokenLedgerInstruction"]))

    # Swap legs 1, 2, 3
    ixs.append(raptor._deserialize_instruction(ix1["swapInstruction"]))
    ixs.append(raptor._deserialize_instruction(ix2["swapInstruction"]))
    ixs.append(raptor._deserialize_instruction(ix3["swapInstruction"]))

    # Payback
    ixs.append(raptor._deserialize_instruction(flash["paybackIx"]))

    # Cleanup
    seen_cleanup = set()
    for src in (ix1, ix2, ix3):
        for raw in src.get("cleanupInstruction", []):
            key = (raw["programId"], raw["data"])
            if key not in seen_cleanup:
                seen_cleanup.add(key)
                ixs.append(raptor._deserialize_instruction(raw))

    # ALTs
    alt_addrs = list(set(
        Pubkey.from_string(a) for src in (ix1, ix2, ix3)
        for a in src.get("addressLookupTableAddresses", [])
    ))

    message = MessageV0.try_compile(user_pubkey_str, ixs, alt_addrs, blockhash_hash)
    tx = VersionedTransaction(message, [keypair])
    tx_b64 = base64.b64encode(bytes(tx.serialize())).decode()

    # Send
    result = await raptor.send_transaction(tx_b64)
    if result is None:
        return False, "Raptor /send-transaction failed"

    sig = result.get("signature", "unknown")
    confirm = await raptor.confirm_transaction(sig)
    status = confirm.get("status")

    log_trace("executioner", "tx_confirmed" if status == "confirmed" else "tx_failed",
              mint=trace_mint, signature=sig)

    if status == "confirmed":
        return True, f"Confirmed: {sig}"
    return False, f"Transaction {status}: {sig}"


def fmtMint(mint: str) -> str:
    if not mint:
        return "?"
    if mint == WSOL:
        return "SOL"
    if mint == USDC_MINT:
        return "USDC"
    return mint[:4] + "..." + mint[-4:]


# ═══════════════════════════════════════════════════════════════════════
# Async trade orchestration (same protocol handlers as old engine)
# ═══════════════════════════════════════════════════════════════════════

async def execute_trade(trade: dict):
    """Execute one trade. Same interface as old engine — the browser
    doesn't know the backend changed."""
    pair_key = trade.get("pair_key") or trade.get("pool_1", {}).get("address", "?")
    mode = trade.get("mode", "2hop")
    client_ts = trade.get("client_ts")

    # Trace correlation
    trace_mint = trade.get("mint")
    trace_in = trade.get("trace") or {}
    log_trace(
        "executioner", "trade_received", mint=trace_mint,
        runner_migration_detected_ms=trace_in.get("runner_migration_detected_ms"),
        runner_meteora_detected_ms=trace_in.get("runner_meteora_detected_ms"),
        interface_pumpswap_received_ms=trace_in.get("interface_pumpswap_received_ms"),
        interface_meteora_received_ms=trace_in.get("interface_meteora_received_ms"),
        interface_dispatched_ms=trace_in.get("interface_dispatched_ms"),
        executioner_received_ms=trade.get("_recv_ts_ms"),
    )

    # Latency diagnostic
    recv_perf = trade.get("_recv_perf")
    if recv_perf is not None:
        gap = time.perf_counter() - recv_perf
        if gap > LATENCY_WARN_SEC:
            print(f"[Engine] WARNING: {gap*1000:.2f}ms receive-to-dispatch gap for {pair_key}")

    if STOP_FLAG:
        await status(pair_key, "skipped", "Stopped by user before execution", client_ts=client_ts)
        return

    sem = await get_semaphore()
    async with sem:
        if STOP_FLAG:
            await status(pair_key, "skipped", "Stopped by user before execution", client_ts=client_ts)
            return

        await status(pair_key, "executing", f"Raptor {mode} trade...", client_ts=client_ts)

        try:
            if mode == "direct":
                # Direct swap via Raptor
                direction = trade.get("direction", "buy")
                token_mint = trade.get("token_mint") or trade.get("pool_address", "")
                borrow_asset = trade.get("quote", "SOL")
                borrow_mint = _borrow_mint(borrow_asset)
                amount = float(trade.get("amount", 0))
                slippage = int(trade.get("slippage", SETTINGS["slippage_pct"]))
                is_sell = direction == "sell"

                ok, details = await _raptor_direct_swap_v2(
                    token_mint, borrow_mint, amount, slippage, is_sell,
                )

            elif mode == "3hop":
                token_mint = trade.get("mint") or ""
                borrow_asset = trade.get("borrow_asset", "SOL")
                borrow_mint = _borrow_mint(borrow_asset)
                # Bridge asset: if borrowing SOL, we need to go back through USDC;
                # if borrowing USDC, we need to go back through SOL.
                repay_mint = str(USDC_MINT) if borrow_mint == str(WSOL) else str(WSOL)
                # Example: token has PumpSwap pool (SOL pair) + Meteora pool (USDC pair).
                # Raptor handles all route finding from mints — no pool addresses needed.
                borrow_amount = float(trade.get("borrow_amount", 0))
                slippage = int(trade.get("slippage", SETTINGS["slippage_pct"]))

                ok, details = await _raptor_3hop(
                    token_mint, borrow_mint, repay_mint,
                    borrow_amount, slippage, trace_mint,
                )

            else:  # "2hop"
                token_mint = trade.get("mint") or ""
                borrow_asset = trade.get("borrow_asset", "SOL")
                borrow_mint = _borrow_mint(borrow_asset)
                borrow_amount = float(trade.get("borrow_amount", 0))
                slippage = int(trade.get("slippage", SETTINGS["slippage_pct"]))

                ok, details = await _raptor_2hop(
                    token_mint, borrow_mint, borrow_amount, slippage,
                    trace_mint, trade.get("expected") or {},
                )

        except Exception as e:
            ok, details = False, f"{type(e).__name__}: {e}\n{traceback.format_exc(limit=4)}"

        if ok:
            await status(pair_key, "success", details[:100], client_ts=client_ts,
                         entry_sol=trade.get("borrow_amount", 0))
        else:
            await status(pair_key, "failed", "Trade failed", details=details,
                         client_ts=client_ts)


async def execute_all(trades: list[dict]):
    global STOP_FLAG
    STOP_FLAG = False
    await broadcast({"type": "auto_status", "auto_running": True})
    for t in trades:
        await status(t.get("pair_key", "?"), "queued", "Queued for execution",
                     client_ts=t.get("client_ts"))
    tasks = [asyncio.create_task(execute_trade(t)) for t in trades]
    await asyncio.gather(*tasks, return_exceptions=True)
    await broadcast({"type": "auto_status", "auto_running": False})


# ═══════════════════════════════════════════════════════════════════════
# Wallet balance broadcaster (identical to old engine)
# ═══════════════════════════════════════════════════════════════════════

def _read_balances() -> dict:
    try:
        lamports = _config.client.get_balance(_config.payer_keypair.pubkey()).value
        sol = lamports / 1_000_000_000
    except Exception:
        sol = None
    try:
        tokens = get_all_token_balances()
    except Exception:
        tokens = []
    return {"sol_balance": sol, "tokens": tokens}


async def balance_loop():
    loop = asyncio.get_running_loop()
    while True:
        try:
            bal = await loop.run_in_executor(EXECUTOR, _read_balances)
            await broadcast({"type": "balances", **bal})
        except Exception:
            pass
        await asyncio.sleep(20)


# ═══════════════════════════════════════════════════════════════════════
# WebSocket handler (identical protocol to old engine)
# ═══════════════════════════════════════════════════════════════════════

async def handler(websocket):
    global STOP_FLAG
    CLIENTS.add(websocket)
    _disable_nagle(websocket)
    print(f"[Engine] UI client connected ({len(CLIENTS)} total)")
    try:
        await websocket.send(json.dumps({"type": "settings_updated", "settings": SETTINGS}))
        async for raw in websocket:
            recv_perf = time.perf_counter()
            recv_ts_ms = int(time.time() * 1000)
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                continue
            mtype = msg.get("type")

            if mtype == "execute_direct":
                asyncio.create_task(execute_trade({
                    **msg, "mode": "direct",
                    "_recv_perf": recv_perf, "_recv_ts_ms": recv_ts_ms,
                }))
            elif mtype == "execute":
                asyncio.create_task(execute_trade({
                    **msg, "mode": msg.get("mode", "2hop"),
                    "_recv_perf": recv_perf, "_recv_ts_ms": recv_ts_ms,
                }))
            elif mtype == "execute_all":
                trades = msg.get("trades", [])
                for t in trades:
                    t["_recv_perf"] = recv_perf
                    t["_recv_ts_ms"] = recv_ts_ms
                asyncio.create_task(execute_all(trades))
            elif mtype == "stop_all":
                STOP_FLAG = True
                await broadcast({"type": "auto_status", "auto_running": False})
                print("[Engine] Stop all requested")
            elif mtype == "update_settings":
                SETTINGS.update(msg.get("settings", {}))
                await broadcast({"type": "settings_updated", "settings": SETTINGS})
            elif mtype == "get_settings":
                await websocket.send(json.dumps({"type": "settings_updated", "settings": SETTINGS}))
            else:
                print(f"[Engine] Unknown command type: {mtype}")
    except websockets.ConnectionClosed:
        pass
    finally:
        CLIENTS.discard(websocket)
        print(f"[Engine] UI client disconnected ({len(CLIENTS)} remaining)")


# ═══════════════════════════════════════════════════════════════════════
# Main + Raptor lifecycle
# ═══════════════════════════════════════════════════════════════════════

async def main():
    print("=" * 60)
    print(f"  Trade Engine v2 — Raptor DEX Aggregator backend")
    print(f"  Listening on ws://localhost:{PORT}")
    print(f"  Raptor WSL: http://localhost:8080")
    print("=" * 60)

    # ── Wait for Raptor in WSL (user starts this manually) ──
    print("[Engine] Waiting for Raptor WSL on http://localhost:8080/healthy...")
    print("[Engine] Start the Raptor binary manually in WSL, then this will proceed.")
    await _wait_for_raptor()
    print("[Engine] Raptor health check passed — engine is ready.")

    # ── Start background blockhash refresher ──
    start_blockhash_refresher()
    print("[Engine] Background blockhash refresher started (2s interval).")

    # ── Warm the USDC→SOL bridge cache (3-hop leg 3 route never changes) ──
    global _USDC_SOL_BRIDGE_QUOTE
    print("[Engine] Warming USDC→SOL bridge cache (3-hop leg 3)...")
    _USDC_SOL_BRIDGE_QUOTE = await raptor.quote(
        USDC_MINT, WSOL, 1_000_000,  # 1 USDC as reference amount
        500,
    )
    if _USDC_SOL_BRIDGE_QUOTE:
        print(f"[Engine] USDC→SOL bridge cached (route: {len(_USDC_SOL_BRIDGE_QUOTE.get('routePlan', []))} hops)")
    else:
        print("[Engine] Warning: USDC→SOL bridge cache failed (will warm on first 3-hop)")

    # ── Kill stale process on our port (from a previous session) ──
    _force_kill_port(PORT)

    # ── Start WS server ──
    try:
        async with websockets.serve(handler, HOST, PORT, max_size=4 * 1024 * 1024):
            await asyncio.gather(balance_loop(), asyncio.Future())
    finally:
        await raptor.close()
        raptor_mgr.stop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
    finally:
        raptor_mgr.stop()
