"""
grpc_client.py — Yellowstone gRPC subscription manager for Linux VPS.

Subscribes to:
  - Pump.fun program (migrate/migrate_v2 instructions → migration detection)
  - PumpSwap program (accounts filter for tracked pool addresses)
  - Meteora DLMM program (transactions → pool creation + swap events)
  - Meteora DAMM V2 program (transactions → pool creation + swap events)

No WebSocket bridges, no inter-process communication. Feeds decoded events
directly into shared asyncio queues consumed by the daemon loop.
"""

from __future__ import annotations

import asyncio
import base64
import json
import os
import time
from typing import Optional
from urllib.parse import urlparse

import base58

# Proto compilation — same approach as original grpc_stream_daemon.py
PROTO_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "proto")


def _ensure_geyser_stubs(target_dir: str) -> None:
    targets = ["geyser_pb2.py", "geyser_pb2_grpc.py", "solana_storage_pb2.py"]
    proto_files = ["geyser.proto", "solana-storage.proto"]
    missing = [t for t in targets if not os.path.isfile(os.path.join(target_dir, t))]
    need_build = bool(missing)
    if not need_build:
        try:
            newest_proto = max(os.path.getmtime(os.path.join(PROTO_DIR, p)) for p in proto_files)
            oldest_generated = min(os.path.getmtime(os.path.join(target_dir, t)) for t in targets)
            need_build = newest_proto > oldest_generated
        except OSError:
            need_build = True
    if not need_build:
        return
    print(f"[grpc] Compiling proto files in {PROTO_DIR}...")
    try:
        from grpc_tools import protoc
        import pkg_resources
        wkt_include = pkg_resources.resource_filename("grpc_tools", "_proto")
    except ImportError:
        raise RuntimeError("Need: pip install grpcio grpcio-tools")
    args = [
        "protoc",
        f"-I{wkt_include}",
        f"-I{PROTO_DIR}",
        f"--python_out={target_dir}",
        f"--grpc_python_out={target_dir}",
        os.path.join(PROTO_DIR, "geyser.proto"),
        os.path.join(PROTO_DIR, "solana-storage.proto"),
    ]
    ret = protoc.main(args)
    if ret != 0:
        raise RuntimeError(f"protoc failed (exit {ret})")


_target = os.path.dirname(os.path.abspath(__file__))
_ensure_geyser_stubs(_target)

import grpc.aio
import geyser_pb2
import geyser_pb2_grpc
from anchor_borsh import AnchorIdlCoder, BorshDecodeError, EVENT_IX_TAG, jsonify

# ── Program IDs ────────────────────────────────────────────────────────
PUMP_FUN_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
PUMPSWAP_PROGRAM_ID = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
DLMM_PROGRAM_ID = "LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo"
DAMM_V2_PROGRAM_ID = "cpamdpZCGKUy5JxQXB4dcpGPiikHawvSWAd6mEn1sGG"

# ── IDLs ────────────────────────────────────────────────────────────────
IDL_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "IDLs")


def _load_idl(name: str) -> dict:
    path = os.path.join(IDL_DIR, name)
    with open(path, "r") as f:
        return json.load(f)


PUMP_FUN_IDL = _load_idl("pump_swap_amm.json")
DLMM_IDL = _load_idl("meteora-dlmm.json")
DAMM_V2_IDL = _load_idl("meteora-cpamm-damm-2.json")

pump_fun_coder = AnchorIdlCoder(PUMP_FUN_IDL)
dlmm_coder = AnchorIdlCoder(DLMM_IDL)
damm_v2_coder = AnchorIdlCoder(DAMM_V2_IDL)

# ── gRPC Program configs ────────────────────────────────────────────────
PROGRAMS = [
    {
        "key": "dlmm",
        "program_id": DLMM_PROGRAM_ID,
        "coder": dlmm_coder,
        "subscribe_transactions": True,
    },
    {
        "key": "damm_v2",
        "program_id": DAMM_V2_PROGRAM_ID,
        "coder": damm_v2_coder,
        "subscribe_transactions": True,
    },
    {
        "key": "pump_fun",
        "program_id": PUMP_FUN_PROGRAM_ID,
        "coder": pump_fun_coder,
        "subscribe_transactions": True,
    },
]

# Pump.fun migrate instruction names (from Anchor IDL)
PUMP_MIGRATE_IX_NAMES = {"migrate", "migrate_v2"}

# DLMM create-pool instruction names
DLMM_CREATE_IX_NAMES = {
    "initialize_lb_pair2", "initialize_lb_pair", "initialize_permission_lb_pair",
}

# DAMM V2 create-pool instruction names
DAMM_V2_CREATE_IX_NAMES = {
    "initialize_pool_with_dynamic_config", "initialize_pool", "initialize_customizable_pool",
}


class GrpcClient:
    """Manages the Yellowstone gRPC stream and dispatches decoded events."""

    def __init__(
        self,
        grpc_endpoint: str,
        grpc_token: Optional[str] = None,
        reconnect_delay: float = 3.0,
    ):
        self.endpoint = grpc_endpoint
        self.token = grpc_token
        self.reconnect_delay = reconnect_delay

        # Outbound event queues (consumed by daemon.py)
        self.migration_queue: asyncio.Queue = asyncio.Queue()
        self.pool_created_queue: asyncio.Queue = asyncio.Queue()
        self.pool_tx_queue: asyncio.Queue = asyncio.Queue()
        self.account_update_queue: asyncio.Queue = asyncio.Queue()

        # Tracked PumpSwap accounts for real-time updates
        self.tracked_pump_accounts: set = set()
        self.pump_account_to_pool: dict = {}

        # Registered pools (address → pool_type)
        self.registered_pools: dict = {}

        # Generation counter for re-subscribe
        self._generation = 0
        self._current_call = None

        # Connection stats
        self.connected = False
        self.last_event_time = 0.0

    # ── PumpSwap account tracking ──────────────────────────────────────
    def track_pump_accounts(self, addresses: list, pool_address: str = None) -> None:
        for addr in addresses:
            self.tracked_pump_accounts.add(addr)
            if pool_address:
                self.pump_account_to_pool[addr] = pool_address

    def untrack_pump_accounts(self, addresses: list) -> None:
        for addr in addresses:
            self.tracked_pump_accounts.discard(addr)
            self.pump_account_to_pool.pop(addr, None)

    # ── gRPC connection ────────────────────────────────────────────────
    def _parse_endpoint(self, ep: str):
        parsed = urlparse(ep)
        scheme = parsed.scheme or "http"
        host = parsed.hostname
        port = parsed.port
        if port is None:
            port = 443 if scheme == "https" else 80
        return scheme, host, port

    def _make_channel(self):
        scheme, host, port = self._parse_endpoint(self.endpoint)
        target = f"{host}:{port}"
        opts = [
            ("grpc.max_receive_message_length", 64 * 1024 * 1024),
            ("grpc.max_send_message_length", 64 * 1024 * 1024),
        ]
        if scheme == "https":
            ch = grpc.aio.secure_channel(target, grpc.ssl_channel_credentials(), options=opts)
        else:
            ch = grpc.aio.insecure_channel(target, options=opts)
        return ch, target

    def _metadata(self):
        return (("x-token", self.token),) if self.token else None

    def _build_subscribe_request(self):
        req = geyser_pb2.SubscribeRequest()
        # Transactions subscription for DLMM, DAMM V2, and Pump.fun
        for prog in PROGRAMS:
            f = req.transactions[prog["key"]]
            f.vote = False
            f.failed = False
            f.account_include.append(prog["program_id"])
        # Accounts subscription for PumpSwap tracked accounts
        if self.tracked_pump_accounts:
            af = req.accounts["pumpswap_tracked"]
            af.account.extend(list(self.tracked_pump_accounts))
        req.commitment = geyser_pb2.PROCESSED
        return req

    def _active_pump_accounts_snapshot(self) -> set:
        return set(self.tracked_pump_accounts)

    async def connect(self) -> None:
        """Connect to gRPC and process events forever. Auto-reconnects."""
        while True:
            try:
                await self._connect_once()
            except asyncio.CancelledError:
                return
            except Exception as e:
                print(f"[grpc] Connection error: {type(e).__name__}: {e}")
                await asyncio.sleep(self.reconnect_delay)

    async def _connect_once(self) -> None:
        self._generation += 1
        my_gen = self._generation
        channel = None
        try:
            channel, target = self._make_channel()
            stub = geyser_pb2_grpc.GeyserStub(channel)
            req = self._build_subscribe_request()

            def _iter(r):
                yield r

            call = stub.Subscribe(_iter(req), metadata=self._metadata())
            if my_gen != self._generation:
                call.cancel()
                return
            self._current_call = call
            self.connected = True
            print(f"[grpc] ✅ Connected to {self.endpoint} (→ {target})")
            print(f"[grpc] Subscribed programs: DLMM, DAMM V2, Pump.fun"
                  + (f" | {len(self.tracked_pump_accounts)} PumpSwap account(s)" if self.tracked_pump_accounts else ""))

            async for update in call:
                if my_gen != self._generation:
                    break
                self.last_event_time = time.time()
                await self._handle_update(update)

            self.connected = False
            if my_gen == self._generation:
                print(f"[grpc] Stream ended, reconnecting in {self.reconnect_delay}s...")
                await asyncio.sleep(self.reconnect_delay)

        except grpc.aio.AioRpcError as e:
            self.connected = False
            if my_gen == self._generation:
                print(f"[grpc] gRPC error: {e.code()}: {e.details()}")
                await asyncio.sleep(self.reconnect_delay)
        except Exception as e:
            self.connected = False
            if my_gen == self._generation:
                print(f"[grpc] Error: {type(e).__name__}: {e}")
                await asyncio.sleep(self.reconnect_delay)
        finally:
            if channel:
                try:
                    await channel.close()
                except Exception:
                    pass

    def resubscribe(self) -> None:
        """Force a reconnect (used after PumpSwap account filter changes)."""
        self._generation += 1
        if self._current_call:
            try:
                self._current_call.cancel()
            except Exception:
                pass
        asyncio.create_task(self.connect())

    # ── Update handler ─────────────────────────────────────────────────
    async def _handle_update(self, update) -> None:
        which = update.WhichOneof("update_oneof")
        if which == "transaction":
            await self._handle_transaction(update.transaction)
        elif which == "account":
            await self._handle_account(update.account)

    # ── Transaction handler ────────────────────────────────────────────
    def _extract_account_keys(self, tx_info) -> list:
        msg = tx_info.transaction.message
        keys = [base58.b58encode(bytes(k)).decode() for k in msg.account_keys]
        meta = tx_info.meta
        keys += [base58.b58encode(bytes(k)).decode() for k in meta.loaded_writable_addresses]
        keys += [base58.b58encode(bytes(k)).decode() for k in meta.loaded_readonly_addresses]
        return keys

    def _extract_instructions(self, tx_info, account_keys: list) -> list:
        out = []
        msg = tx_info.transaction.message
        n = len(account_keys)
        for ix in msg.instructions:
            idx = ix.program_id_index
            if idx < n:
                out.append((account_keys[idx], bytes(ix.data)))
        for inner in tx_info.meta.inner_instructions:
            for ix in inner.instructions:
                idx = ix.program_id_index
                if idx < n:
                    out.append((account_keys[idx], bytes(ix.data)))
        return out

    @staticmethod
    def _decode_ix_safe(coder: AnchorIdlCoder, data: bytes):
        try:
            return coder.decode_instruction(data)
        except (BorshDecodeError, Exception):
            return None

    @staticmethod
    def _decode_event_safe(coder: AnchorIdlCoder, data: bytes):
        try:
            return coder.decode_event_from_self_cpi_ix_data(data)
        except (BorshDecodeError, Exception):
            return None

    async def _handle_transaction(self, tx_update) -> None:
        tx_info = tx_update.transaction
        if not tx_info.signature:
            return
        try:
            signature = base58.b58encode(bytes(tx_info.signature)).decode()
        except Exception:
            signature = None

        account_keys = self._extract_account_keys(tx_info)
        if not account_keys:
            return
        instructions = self._extract_instructions(tx_info, account_keys)
        if not instructions:
            return

        slot = tx_update.slot

        # Process each program's instructions
        for prog in PROGRAMS:
            relevant = [ix for ix in instructions if ix[0] == prog["program_id"]]
            if not relevant:
                continue

            pid = prog["program_id"]

            # Decode instructions AND events
            decoded_ixs = []
            decoded_events = []
            for _, data in relevant:
                d = self._decode_ix_safe(prog["coder"], data)
                if d:
                    decoded_ixs.append(d)
                e = self._decode_event_safe(prog["coder"], data)
                if e:
                    decoded_events.append(e)

            # ── Pump.fun: migration detection ──
            if pid == PUMP_FUN_PROGRAM_ID:
                for dix in decoded_ixs:
                    if dix["name"] in PUMP_MIGRATE_IX_NAMES:
                        mint = (dix.get("data") or {}).get("mint") or \
                               (dix.get("data") or {}).get("params", {}).get("mint")
                        if mint:
                            await self.migration_queue.put({
                                "type": "migration",
                                "signature": signature,
                                "slot": slot,
                                "mint": mint,
                                "migration_type": dix["name"],
                                "detected_ms": int(time.time() * 1000),
                                "program": "pump_fun",
                            })

            # ── DLMM: pool creation + activity ──
            elif pid == DLMM_PROGRAM_ID:
                create_ix = next(
                    (d for d in decoded_ixs if d["name"] in DLMM_CREATE_IX_NAMES), None
                )
                if create_ix:
                    create_evt = next(
                        (e for e in decoded_events if e["name"] == "LbPairCreate"), None
                    )
                    if create_evt:
                        cd = create_evt["data"]
                        pool_addr = cd["lb_pair"]
                        self.registered_pools[pool_addr] = "dlmm"
                        amount_x, amount_y = 0, 0
                        for e in decoded_events:
                            if e["name"] == "AddLiquidity" and e["data"].get("lb_pair") == pool_addr:
                                amts = e["data"]["amounts"]
                                amount_x += int(amts[0])
                                amount_y += int(amts[1])
                        active_id = self._extract_active_id(create_ix)
                        await self.pool_created_queue.put({
                            "type": "pool_created",
                            "protocol": "dlmm",
                            "pool_address": pool_addr,
                            "token_x_mint": cd["token_x"],
                            "token_y_mint": cd["token_y"],
                            "bin_step": cd["bin_step"],
                            "active_id": active_id,
                            "token_x_amount": amount_x,
                            "token_y_amount": amount_y,
                            "signature": signature,
                            "slot": slot,
                        })
                else:
                    # Activity events
                    for ev in decoded_events:
                        pool_field = ev["data"].get("lb_pair")
                        if pool_field and pool_field in self.registered_pools:
                            await self.pool_tx_queue.put({
                                "type": "pool_tx",
                                "protocol": "dlmm",
                                "pool_address": pool_field,
                                "event_name": ev["name"],
                                "event_data": jsonify(ev["data"]),
                                "signature": signature,
                                "slot": slot,
                            })

            # ── DAMM V2: pool creation + activity ──
            elif pid == DAMM_V2_PROGRAM_ID:
                create_ix = next(
                    (d for d in decoded_ixs if d["name"] in DAMM_V2_CREATE_IX_NAMES), None
                )
                if create_ix:
                    create_evt = next(
                        (e for e in decoded_events if e["name"] == "EvtInitializePool"), None
                    )
                    if create_evt:
                        d = create_evt["data"]
                        pool_addr = d["pool"]
                        self.registered_pools[pool_addr] = "damm_v2"
                        await self.pool_created_queue.put({
                            "type": "pool_created",
                            "protocol": "damm_v2",
                            "pool_address": pool_addr,
                            "token_a_mint": d["token_a_mint"],
                            "token_b_mint": d["token_b_mint"],
                            "pool_fees": jsonify(d["pool_fees"]),
                            "sqrt_min_price": d["sqrt_min_price"],
                            "sqrt_max_price": d["sqrt_max_price"],
                            "liquidity": d["liquidity"],
                            "sqrt_price": d["sqrt_price"],
                            "token_a_amount": d["token_a_amount"],
                            "token_b_amount": d["token_b_amount"],
                            "total_amount_a": d["total_amount_a"],
                            "total_amount_b": d["total_amount_b"],
                            "signature": signature,
                            "slot": slot,
                        })
                else:
                    for ev in decoded_events:
                        pool_field = ev["data"].get("pool")
                        if pool_field and pool_field in self.registered_pools:
                            await self.pool_tx_queue.put({
                                "type": "pool_tx",
                                "protocol": "damm_v2",
                                "pool_address": pool_field,
                                "event_name": ev["name"],
                                "event_data": jsonify(ev["data"]),
                                "signature": signature,
                                "slot": slot,
                            })

    @staticmethod
    def _extract_active_id(decoded_ix) -> Optional[int]:
        d = decoded_ix.get("data") if decoded_ix else None
        if not d:
            return None
        if d.get("active_id") is not None:
            return d["active_id"]
        params = d.get("params")
        if isinstance(params, dict) and params.get("active_id") is not None:
            return params["active_id"]
        ix_data = d.get("ix_data")
        if isinstance(ix_data, dict) and ix_data.get("active_id") is not None:
            return ix_data["active_id"]
        return None

    # ── Account update handler (PumpSwap real-time balances) ──────────
    async def _handle_account(self, acct_update) -> None:
        info = acct_update.account
        if not info.pubkey:
            return
        try:
            address = base58.b58encode(bytes(info.pubkey)).decode()
            owner = base58.b58encode(bytes(info.owner)).decode() if info.owner else ""
            data = bytes(info.data)
            sig = None
            if info.HasField("txn_signature") and info.txn_signature:
                sig = base58.b58encode(bytes(info.txn_signature)).decode()
        except Exception:
            return
        pool_address = self.pump_account_to_pool.get(address, address)
        await self.account_update_queue.put({
            "type": "pump_account_update",
            "pool_address": pool_address,
            "account": address,
            "owner": owner,
            "data_b64": base64.b64encode(data).decode(),
            "signature": sig,
            "slot": acct_update.slot,
        })
