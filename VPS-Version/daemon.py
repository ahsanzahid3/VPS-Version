#!/usr/bin/env python3
"""
daemon.py — Single-process arbitrage daemon for Linux VPS.

Integrates:
  1. Yellowstone gRPC stream (migration detection + pool tracking)
  2. Binance SOL price feed
  3. JSON state persistence
  4. Real-time arbitrage scanning
  5. Raptor Binary execution
  6. Rich terminal UI

For 1ms loop latency: no asyncio.sleep() in the scan-evaluate-execute path.
The main loop runs at maximum speed, only yielding when awaiting on I/O
(gRPC, RPC, Raptor HTTP calls).

Usage:
    python daemon.py
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from pathlib import Path

from dotenv import load_dotenv
from solders.keypair import Keypair
from solders.pubkey import Pubkey

# ── Project imports ─────────────────────────────────────────────────────
from grpc_client import GrpcClient
from pool_decoder import (
    decode_pumpswap_pool,
    decode_pumpswap_global_config,
    parse_spl_token_balance,
    parse_mint_decimals,
    compute_pumpswap_price,
    normalize_pumpswap_pool,
    normalize_dlmm_pool,
    normalize_damm_v2_pool,
    SOL_MINT_STR,
)
from state_manager import StateManager
from sol_price import SolPriceFeed
from arbitrage_scanner import ArbitrageScanner
from terminal_ui import TerminalUI
import executor as exec_mod

# ── Environment ─────────────────────────────────────────────────────────
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(BASE_DIR, ".env"))

RPC_URL = os.getenv("RPC_URL", "https://api.mainnet-beta.solana.com")
GRPC_ENDPOINT = os.getenv("EPRC_gRPC", "http://grpc-fra1-burst.erpc.global")
GRPC_TOKEN = os.getenv("ERPC_GRPC_TOKEN")

WALLET_PRIVATE_KEY = os.getenv("WALLET_PRIVATE_KEY", "")
WALLET_PUBLIC_KEY = os.getenv("WALLET_PUBLIC_KEY", "")

PUMP_SWAP_PROGRAM = os.getenv("PUMP_SWAP_PROGRAM", "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA")
PUMP_FUN_PROGRAM = os.getenv("PUMP_FUN_PROGRAM", "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P")
METEORA_DLMM_PROGRAM = os.getenv("METEORA_DLMM_PROGRAM", "LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo")
METEORA_DAMM_PROGRAM = os.getenv("METEORA_DAMM_PROGRAM", "cpamdpZCGKUy5JxQXB4dcpGPiikHawvSWAd6mEn1sGG")

# Pump.fun PDA seeds
CANONICAL_POOL_INDEX = 0
PUMP_PROG = Pubkey.from_string(PUMP_FUN_PROGRAM)
AMM_PROG = Pubkey.from_string(PUMP_SWAP_PROGRAM)
SOL_PK = Pubkey.from_string(SOL_MINT_STR)
USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"


def derive_pool_pda(mint_str: str) -> str | None:
    try:
        mint_pk = Pubkey.from_string(mint_str)
    except ValueError:
        return None
    pool_auth, _ = Pubkey.find_program_address([b"pool-authority", bytes(mint_pk)], PUMP_PROG)
    idx_bytes = CANONICAL_POOL_INDEX.to_bytes(2, "little")
    pool_addr, _ = Pubkey.find_program_address(
        [b"pool", idx_bytes, bytes(pool_auth), bytes(mint_pk), bytes(SOL_PK)], AMM_PROG
    )
    return str(pool_addr)


def derive_global_config_pda() -> str:
    gc_addr, _ = Pubkey.find_program_address([b"global_config"], AMM_PROG)
    return str(gc_addr)


# ═══════════════════════════════════════════════════════════════════════
# Daemon
# ═══════════════════════════════════════════════════════════════════════

class ArbitrageDaemon:
    """Single-process arbitrage daemon orchestrating all components."""

    def __init__(self):
        self.state = StateManager(BASE_DIR)
        self.sol_price = SolPriceFeed()
        self.grpc = GrpcClient(GRPC_ENDPOINT, GRPC_TOKEN)
        self.scanner = ArbitrageScanner(self.state, self.sol_price)
        self.ui = TerminalUI()

        # Wallet
        self.wallet_keypair = None
        self.wallet_pubkey = None
        self._init_wallet()

        # RPC client (for initial state load)
        self._rpc_client = None

        # Global config cache (PumpSwap)
        self.pumpswap_config = {}
        self.pumpswap_config_addr = derive_global_config_pda()

        # Tracked mints (tokens that migrated from Pump.fun)
        self.tracked_mints: set = set()

        # Metrics
        self.grpc_skipped_migrations = set()  # mints we've already seen migrate
        self.last_grpc_event_time = time.time()

    def _init_wallet(self):
        if WALLET_PRIVATE_KEY:
            try:
                key_bytes = json.loads(WALLET_PRIVATE_KEY)
                self.wallet_keypair = Keypair.from_bytes(bytes(key_bytes))
                self.wallet_pubkey = str(self.wallet_keypair.pubkey())
                print(f"[daemon] Wallet loaded: {self.wallet_pubkey}")
            except Exception as e:
                print(f"[daemon] Could not load wallet keypair: {e}")
        if not self.wallet_pubkey and WALLET_PUBLIC_KEY:
            self.wallet_pubkey = WALLET_PUBLIC_KEY

    # ── RPC helpers (initial state load) ────────────────────────────────
    async def _rpc_call(self, method: str, params: list) -> dict | None:
        import urllib.request
        import urllib.error

        data = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
        req = urllib.request.Request(
            RPC_URL, data=data,
            headers={"Content-Type": "application/json"},
        )
        try:
            loop = asyncio.get_running_loop()
            result = await loop.run_in_executor(
                None, lambda: json.loads(urllib.request.urlopen(req, timeout=10).read())
            )
            if "error" in result:
                return None
            return result.get("result")
        except Exception:
            return None

    async def _rpc_get_multiple_accounts(self, addresses: list) -> list:
        result = await self._rpc_call("getMultipleAccounts", [
            addresses, {"encoding": "base64", "commitment": "processed"}
        ])
        if result and result.get("value"):
            return result["value"]
        return []

    # ── Step 1: Initial pool state refresh via RPC ──────────────────────
    async def _refresh_initial_state(self) -> None:
        """On startup, fetch current state of all known pools from RPC."""
        print("[daemon] Step 1: Refreshing pool state from RPC...")

        # 1a. Load PumpSwap global config
        gc_result = await self._rpc_call("getAccountInfo", [
            self.pumpswap_config_addr,
            {"encoding": "base64", "commitment": "processed"},
        ])
        if gc_result and gc_result.get("value"):
            import base64
            raw_gc = base64.b64decode(gc_result["value"]["data"][0])
            decoded = decode_pumpswap_global_config(raw_gc)
            if decoded:
                self.pumpswap_config = decoded
                print(f"[daemon] PumpSwap global config loaded (lp_fee={decoded.get('lp_fee_bps', 0)}bps)")
        else:
            print("[daemon] Warning: Could not load PumpSwap global config")

        # 1b. Refresh PumpSwap pools
        pumpswap_pools = list(self.state.pools.get("pumpswap", {}).values())
        if pumpswap_pools:
            print(f"[daemon] Refreshing {len(pumpswap_pools)} PumpSwap pools...")
            updated_pools = []
            for pool_entry in pumpswap_pools:
                pool_addr = pool_entry.get("pool_address")
                if not pool_addr:
                    continue
                result = await self._rpc_get_multiple_accounts([pool_addr])
                if result and result[0]:
                    import base64
                    raw = base64.b64decode(result[0]["data"][0])
                    pool_data = decode_pumpswap_pool(raw)
                    if pool_data:
                        bv = pool_data["base_vault"]
                        qv = pool_data["quote_vault"]
                        bm = pool_data["base_mint"]
                        qm = pool_data["quote_mint"]
                        vaults_and_mints = await self._rpc_get_multiple_accounts([bv, qv, bm, qm])
                        if vaults_and_mints and len(vaults_and_mints) >= 4:
                            raw_bal_a = parse_spl_token_balance(
                                base64.b64decode(vaults_and_mints[0]["data"][0])) if vaults_and_mints[0] else 0
                            raw_bal_b = parse_spl_token_balance(
                                base64.b64decode(vaults_and_mints[1]["data"][0])) if vaults_and_mints[1] else 0
                            dec_a = parse_mint_decimals(
                                base64.b64decode(vaults_and_mints[2]["data"][0])) if vaults_and_mints[2] else 6
                            dec_b = parse_mint_decimals(
                                base64.b64decode(vaults_and_mints[3]["data"][0])) if vaults_and_mints[3] else 6
                            reserves = compute_pumpswap_price(pool_data, raw_bal_a, raw_bal_b, dec_a, dec_b)
                            normalized = normalize_pumpswap_pool(pool_data, reserves, self.pumpswap_config)
                            updated_pools.append(normalized)

                            # Track this account via gRPC
                            self.grpc.track_pump_accounts(
                                [bv, qv, bm, qm], pool_address=pool_addr
                            )

            if updated_pools:
                await self.state.upsert_pools_batch("pumpswap", updated_pools)
            print(f"[daemon] ✅ {len(updated_pools)} PumpSwap pools refreshed")

        # 1c. Note counts
        await self.ui.update_pool_counts(
            self.state.pool_counts["pumpswap"],
            self.state.pool_counts["dlmm"],
            self.state.pool_counts["damm_v2"],
        )

    # ── Step 2: gRPC subscription ───────────────────────────────────────
    async def _run_grpc(self) -> None:
        """Start gRPC stream. Sets up subscriptions for all 4 programs."""
        # Track PumpSwap accounts already known
        for pool_type in ("pumpswap", "dlmm", "damm_v2"):
            for addr, pool in self.state.pools.get(pool_type, {}).items():
                for key in ("base_vault", "quote_vault", "base_mint", "quote_mint"):
                    val = pool.get(key)
                    if val and len(str(val)) > 30:
                        self.grpc.track_pump_accounts([str(val)], pool_address=addr)

        if self.grpc.tracked_pump_accounts:
            self.grpc.resubscribe()

        # Start gRPC in background
        await self.grpc.connect()

    # ── Step 3: Process migration events from gRPC ──────────────────────
    async def _process_migrations(self) -> None:
        """Consume migration events from gRPC queue."""
        while True:
            event = await self.grpc.migration_queue.get()
            mint = event.get("mint")
            if not mint or mint in self.grpc_skipped_migrations:
                continue
            self.grpc_skipped_migrations.add(mint)
            self.tracked_mints.add(mint)

            # Log migration
            await self.state.append_log("migration", {
                "signature": event.get("signature"),
                "mint": mint,
                "migration_type": event.get("migration_type"),
                "detected_ms": event.get("detected_ms", int(time.time() * 1000)),
                "pool_address": derive_pool_pda(mint),
            })

            # Update UI
            await self.ui.update_migration(
                self.state.total_migrations,
                len(self.state.logs["migration"]),
            )

            # Verify PumpSwap pool and add to state
            pool_addr = derive_pool_pda(mint)
            if pool_addr:
                result = await self._rpc_get_multiple_accounts([pool_addr])
                if result and result[0]:
                    import base64
                    raw = base64.b64decode(result[0]["data"][0])
                    pool_data = decode_pumpswap_pool(raw)
                    if pool_data:
                        bv = pool_data["base_vault"]
                        qv = pool_data["quote_vault"]
                        bm = pool_data["base_mint"]
                        qm = pool_data["quote_mint"]
                        vaults = await self._rpc_get_multiple_accounts([bv, qv, bm, qm])
                        if vaults and len(vaults) >= 4:
                            raw_bal_a = parse_spl_token_balance(
                                base64.b64decode(vaults[0]["data"][0])) if vaults[0] else 0
                            raw_bal_b = parse_spl_token_balance(
                                base64.b64decode(vaults[1]["data"][0])) if vaults[1] else 0
                            dec_a = parse_mint_decimals(
                                base64.b64decode(vaults[2]["data"][0])) if vaults[2] else 6
                            dec_b = parse_mint_decimals(
                                base64.b64decode(vaults[3]["data"][0])) if vaults[3] else 6
                            reserves = compute_pumpswap_price(pool_data, raw_bal_a, raw_bal_b, dec_a, dec_b)
                            normalized = normalize_pumpswap_pool(pool_data, reserves, self.pumpswap_config)
                            normalized["pool_address"] = pool_addr
                            await self.state.upsert_pool("pumpswap", normalized)

                            # Track via gRPC for live updates
                            self.grpc.track_pump_accounts(
                                [bv, qv, bm, qm], pool_address=pool_addr
                            )

            print(f"[daemon] 🚀 Migration detected: {mint}")

    # ── Step 4: Process pool creation events from gRPC ──────────────────
    async def _process_pool_creations(self) -> None:
        """Consume pool creation events from gRPC queue."""
        while True:
            event = await self.grpc.pool_created_queue.get()
            protocol = event.get("protocol")
            mint_a = event.get("token_x_mint") or event.get("token_a_mint") or ""
            mint_b = event.get("token_y_mint") or event.get("token_b_mint") or ""

            # Check if either mint is a tracked Pump.fun token
            tracked = mint_a if mint_a in self.tracked_mints else \
                      mint_b if mint_b in self.tracked_mints else None

            if not tracked:
                continue

            # Normalize and add to state
            if protocol == "dlmm":
                normalized = normalize_dlmm_pool(event)
                await self.state.upsert_pool("dlmm", normalized)
            elif protocol == "damm_v2":
                normalized = normalize_damm_v2_pool(event)
                await self.state.upsert_pool("damm_v2", normalized)

            # Log pool detection
            await self.state.append_log("meteora_pool", {
                "mint": tracked,
                "pool_type": protocol,
                "pool_address": event.get("pool_address"),
                "detected_ms": int(time.time() * 1000),
            })

            print(f"[daemon] 🔗 Pool found: {protocol} pool for {tracked}")

            # Update UI
            await self.ui.update_meteora_pools(
                self.state.pool_counts["dlmm"],
                self.state.pool_counts["damm_v2"],
                len(self.state.logs["meteora_pool"]),
            )

    # ── gRPC status monitor ─────────────────────────────────────────────
    async def _grpc_status_monitor(self) -> None:
        while True:
            await asyncio.sleep(2)
            last_event = self.grpc.last_event_time
            ago = time.time() - last_event if last_event > 0 else 999
            ago_str = f"{ago:.1f}s ago" if last_event > 0 else "N/A"
            progs = [p["key"] for p in __import__("grpc_client", fromlist=["PROGRAMS"]).PROGRAMS]
            await self.ui.update_grpc_status(
                self.grpc.connected,
                progs + (["PumpSwap(accounts)"] if self.grpc.tracked_pump_accounts else []),
                ago_str,
            )

    # ── Step 5: Scan and execute ────────────────────────────────────────
    async def _scan_and_execute(self) -> None:
        """Continuously scan for arbitrage opportunities and execute."""
        print("[daemon] 📡 Arbitrage scanner active — no sleep in hot path")

        while True:
            # Find best opportunity
            opp = self.scanner.find_best_opportunity(min_profit=0.01)

            if opp:
                mint = opp.get("mint", "?")
                profit = opp.get("opt_profit", 0)
                entry = opp.get("opt_entry", 0)
                mode = opp.get("mode", "2hop")
                borrow_asset = opp.get("borrow_asset", "SOL")
                borrow_mint = SOL_MINT_STR if borrow_asset == "SOL" else USDC_MINT

                print(f"[daemon] ⚡ Profitable trade: {mint} | ${profit:.4f} | {entry:.2f} {borrow_asset}")

                # Update UI: profitable found
                await self.ui.update_trade(
                    mint, profit, entry, borrow_asset,
                    "pending",
                    self.state.total_profitable_trades + 1,
                    self.state.attempted_trades,
                )

                # Execute
                if mode == "3hop":
                    other_asset = opp.get("other_asset", "USDC")
                    repay_mint = USDC_MINT if borrow_asset == "SOL" else SOL_MINT_STR
                    success, details, exec_result = await exec_mod.execute_3hop(
                        mint, borrow_mint, repay_mint, entry,
                        wallet_keypair=self.wallet_keypair,
                        wallet_pubkey=self.wallet_pubkey,
                    )
                else:
                    success, details, exec_result = await exec_mod.execute_2hop(
                        mint, borrow_mint, entry,
                        wallet_keypair=self.wallet_keypair,
                        wallet_pubkey=self.wallet_pubkey,
                    )

                # Record trade
                status = "success" if success else "failed"
                await self.state.record_trade_attempt({
                    "mint": mint,
                    "mode": mode,
                    "borrow_asset": borrow_asset,
                    "borrow_amount": entry,
                    "expected_profit": profit,
                    "detected_ms": exec_result.get("detected_ms", int(time.time() * 1000)),
                    "sent_to_raptor_ms": exec_result.get("sent_to_raptor_ms", 0),
                    "status": status,
                    "details": details[:200] if details else "",
                })

                print(f"[daemon] {'✅' if success else '❌'} Trade {status}: {details[:100]}")

                await self.ui.update_trade(
                    mint, profit, entry, borrow_asset,
                    status,
                    self.state.total_profitable_trades,
                    self.state.attempted_trades,
                )

            # Update UI with pool counts periodically
            await self.ui.update_pool_counts(
                self.state.pool_counts["pumpswap"],
                self.state.pool_counts["dlmm"],
                self.state.pool_counts["damm_v2"],
            )

    # ── Main ────────────────────────────────────────────────────────────
    async def run(self) -> None:
        """Start all components."""
        print("=" * 60)
        print("  VPS Arbitrage Daemon — Pump.fun → Meteora")
        print("  Single-process | gRPC Raptor Binary")
        print("=" * 60)

        # Load persisted state
        await self.state.load_all()

        # Start SOL price feed
        asyncio.create_task(self.sol_price.run())

        # Step 1: Initial RPC refresh
        await self._refresh_initial_state()

        # If gRPC tracked accounts changed, reconnect with updated filter
        if self.grpc.tracked_pump_accounts:
            self.grpc.resubscribe()

        # Step 2-4: gRPC processing
        asyncio.create_task(self._run_grpc())
        asyncio.create_task(self._process_migrations())
        asyncio.create_task(self._process_pool_creations())
        asyncio.create_task(self._grpc_status_monitor())

        # Give gRPC a moment to connect
        await asyncio.sleep(2)

        # Step 5: Start scanning + execution
        asyncio.create_task(self._scan_and_execute())

        # Start terminal UI (blocks)
        await self.ui.run()


async def main():
    daemon = ArbitrageDaemon()
    try:
        await daemon.run()
    except KeyboardInterrupt:
        print("\n[daemon] Shutting down...")
        daemon.ui.stop()
    except Exception as e:
        print(f"\n[daemon] Fatal error: {type(e).__name__}: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
