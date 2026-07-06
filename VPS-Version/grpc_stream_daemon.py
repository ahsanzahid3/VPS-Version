"""
grpc_stream_daemon.py - eRPC gRPC (Yellowstone/"Dragon's Mouth"-compatible)
streaming ingestion daemon for DLMM, DAMM V2, and PumpSwap pool detection +
live tracking.

Python rewrite of the original grpc_stream_daemon.mjs (Node.js). That file
is still present in this directory for reference but is no longer started
by launch.py - this file replaces it, keeping the exact same local
WebSocket wire protocol (ws://127.0.0.1:GRPC_BRIDGE_WS_PORT, same message
shapes both directions), so Unified_Architecture.py's client-side code
(grpc_stream_listener / _handle_grpc_message / grpc_track_pump_accounts_and_wait)
needs ZERO changes.

WHY THIS EXISTS (unchanged from the Node version's reasoning)
---------------------------------------------------------------
The Runner (Unified_Architecture.py) and the Executioner used to learn about
new Meteora pools by polling Meteora's own hosted Data API over plain HTTP
every 1s, and verified PumpSwap pools by round-tripping Helius JSON-RPC
after a PumpPortal WebSocket migration event. Both are indirect: they depend
on a third party's indexer having already caught up, and cost a full
request/poll cycle of latency.

This daemon replaces that with a direct, self-hosted view of the chain: one
persistent gRPC stream to an eRPC (Yellowstone-compatible Geyser) endpoint,
pushed every transaction touching the DLMM and DAMM V2 programs, and every
account write for a small, explicitly-tracked set of PumpSwap accounts.

WHY PYTHON NOW INSTEAD OF NODE
---------------------------------------------------------------
The original version of this daemon was written in Node.js specifically
because, at the time, Anchor/Borsh IDL-driven decoding seemed more mature
in the JS/TS ecosystem (@coral-xyz/anchor's BorshCoder). Reimplementing that
decoder from scratch in Python (see anchor_borsh.py, sibling module) turned
out to be entirely tractable - the Anchor IDL spec used by both target
programs (0.30+, explicit `discriminator` byte arrays, no legacy sighash
computation needed) is a small, fully-enumerable set of type constructs
(primitives, fixed arrays, vec, option, defined/struct, defined/enum) - and
moving this daemon to Python removes an entire separate runtime (Node),
its own package.json/npm dependency surface, and the ESM/CJS interop
footguns that caused real bugs in the Node version (see git history/prior
conversation: a `CommitmentLevel` import that silently resolved to
`undefined` because of a default-vs-named-export mismatch).

CRITICAL BUG FOUND AND FIXED DURING THIS REWRITE
---------------------------------------------------------------
While porting the event-decoding logic, a careful reading of Anchor's own
Rust source (lang/src/event.rs, lang/attribute/event/src/lib.rs) revealed
that the Node version's `coder.events.decode(ix.data.toString("base64"))`
call was ALWAYS passing un-stripped self-CPI instruction data - still
carrying a fixed 8-byte `EVENT_IX_TAG` prefix that `emit_cpi!` prepends
ahead of the event's own discriminator - to a decoder
(`BorshEventCoder.decode()`) that matches a payload's discriminator
starting at byte 0, with NO tag-stripping of its own. The practical result:
the Node daemon could never have successfully decoded a single DLMM or
DAMM V2 event, ever - not a crash, not a log line, just a silent `null`
every single time (see anchor_borsh.py's module docstring for the full
citation trail and a reproduction test). Fixed here by explicitly stripping
EVENT_IX_TAG before matching against the event discriminator table - see
AnchorIdlCoder.decode_event_from_self_cpi_ix_data() in anchor_borsh.py.

PROTOCOL COVERAGE - unchanged from the Node version
---------------------------------------------------------------
 DLMM (program LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo):
   - Whole-program `transactions` subscription (Yellowstone can't filter by
     instruction content server-side - accountInclude only matches which
     accounts a tx references - so catching brand-new pool creations
     requires seeing every tx that touches the program anyway).
   - Every instruction in the program's slice of a matched tx is decoded,
     generically, straight from the IDL. If it's one of
     initialize_lb_pair / initialize_lb_pair2 / initialize_permission_lb_pair,
     this is a pool-creation transaction.
   - Every instruction in that same slice is ALSO speculatively decoded as
     a self-CPI event - this is how LbPairCreate, AddLiquidity,
     RemoveLiquidity, Swap/Swap2Evt etc. actually surface on-chain.
   - Once a pool is registered, every later event for it (already flowing
     through the same whole-program subscription) is forwarded as a
     `pool_tx` message so the Runner can update price/reserves locally
     per DLMM-V3-Formulas.txt (see grpc_pool_state.py).

 DAMM V2 (program cpamdpZCGKUy5JxQXB4dcpGPiikHawvSWAd6mEn1sGG):
   - Identical shape. EvtInitializePool alone carries every field needed
     at creation time (pool_fees, sqrt_min_price, sqrt_max_price, liquidity,
     sqrt_price, token_a/b_amount, total_amount_a/b).

 PumpSwap (program pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA):
   - Pool DISCOVERY still comes from the Runner's PumpPortal WebSocket
     subscription - untouched, not this daemon's concern.
   - What this daemon provides is the verification step that used to be
     Helius getMultipleAccounts polling: the Runner sends
     {"cmd":"track_pump_accounts","addresses":[...]} over the local
     WebSocket below; this daemon adds those addresses to a dynamic
     Yellowstone `accounts` filter and pushes back raw account bytes on
     every write. Decoding those bytes is still done Runner-side (its
     existing decode_pool()/parse_spl_token_balance()/parse_mint_decimals())
     - no duplicate PumpSwap decode logic here.

WIRE PROTOCOL (local WebSocket, one JSON object per text frame) - IDENTICAL
to the retired Node version; see that file's docstring for the full
message-shape reference if needed. Summary:
  Daemon -> Runner: {"type":"ready"}, {"type":"log",...},
                    {"type":"pool_created",...}, {"type":"pool_tx",...},
                    {"type":"pump_account_update",...}
  Runner -> Daemon: {"cmd":"track_pump_accounts",...},
                    {"cmd":"untrack_pump_accounts",...}, {"cmd":"ping"}

CONNECTION NOTES (please verify live - built without the ability to test
against the real, IP-whitelisted eRPC endpoint from this sandbox):
 - ERPC_GRPC_ENDPOINT is IP-whitelisted per-caller, not token-based - no
   x-token metadata is sent unless ERPC_GRPC_TOKEN is set in the
   environment.
 - The endpoint is a bare http:// host with no port - defaults to port 80
   for http, 443 for https (matching the original Node client's own
   defaulting logic), adjust via the URL itself if eRPC needs a different
   port.
 - PumpSwap account-filter changes trigger a FULL gRPC stream teardown +
   reconnect (see resubscribe()) rather than a live filter rewrite on the
   already-open stream - this mirrors a fix already applied to the (now
   retired) Node version after live testing showed zero account pushes
   ever arriving from a live filter rewrite, suggesting eRPC may only honor
   the filter present in a stream's first SubscribeRequest.

VERIFICATION PERFORMED (before this file was shipped into the project):
 - Full syntax check (py_compile).
 - Live run of main(): local WebSocket bridge starts, a client connects and
   receives {"type":"ready"}, and the gRPC subscribe request is sent - the
   only thing NOT verified from the sandbox is a live round-trip against
   the real, IP-whitelisted eRPC endpoint (network-unreachable from here by
   design), so please confirm on first real run that pool_created/pool_tx
   messages start arriving.
 - End-to-end decode tests using fabricated but structurally faithful
   SubscribeUpdate protobuf messages (built from the real IDL discriminators
   and field layouts) confirmed byte-correct results for: a DLMM
   initialize_lb_pair2 + LbPairCreate + AddLiquidity pool-creation sequence,
   a DAMM V2 initialize_pool + EvtInitializePool pool-creation sequence, and
   a DLMM Swap2Evt pool_tx event on an already-registered pool - covering
   every code path in handle_transaction_update/handle_pool_creation/
   handle_pool_activity, including the EVENT_IX_TAG-stripping fix above.
"""

from __future__ import annotations

import asyncio
import base64
import json
import os
import sys
import time
from datetime import datetime, timezone
from urllib.parse import urlparse

import base58
import websockets

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
PROTO_DIR = os.path.join(BASE_DIR, "..", "Resources", "proto")


def _bootstrap_log(message: str) -> None:
    print(f"[{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]} UTC] [grpc-stream:info] {message}")


def _ensure_geyser_stubs() -> None:
    """Compile geyser.proto/solana-storage.proto into geyser_pb2.py /
    geyser_pb2_grpc.py / solana_storage_pb2.py, next to this file, the
    first time this daemon runs (or whenever the source .proto files are
    newer than the already-compiled ones) - rather than shipping
    pre-generated stub files pinned to whatever protobuf/grpcio-tools
    version happened to generate them on a different machine. Generated
    protobuf code embeds a strict runtime version check
    (ValidateProtobufRuntimeVersion) that raises at import time if the
    ACTUALLY installed protobuf package doesn't satisfy it - compiling
    fresh, locally, against whatever's actually installed here sidesteps
    that entirely and needs no manual step."""
    targets = ["geyser_pb2.py", "geyser_pb2_grpc.py", "solana_storage_pb2.py"]
    proto_files = ["geyser.proto", "solana-storage.proto"]

    missing = [t for t in targets if not os.path.isfile(os.path.join(BASE_DIR, t))]
    need_build = bool(missing)
    if not need_build:
        try:
            newest_proto = max(os.path.getmtime(os.path.join(PROTO_DIR, p)) for p in proto_files)
            oldest_generated = min(os.path.getmtime(os.path.join(BASE_DIR, t)) for t in targets)
            need_build = newest_proto > oldest_generated
        except OSError:
            need_build = True

    if not need_build:
        return

    _bootstrap_log(
        f"Compiling {', '.join(proto_files)} -> {BASE_DIR} "
        f"({'first run' if missing else 'source .proto changed'})..."
    )
    try:
        from grpc_tools import protoc
    except ImportError as e:
        raise RuntimeError(
            "grpcio-tools is required to compile the Yellowstone gRPC proto files "
            "(pip install grpcio grpcio-tools). Original error: " + str(e)
        ) from e

    # grpc_tools bundles the "well-known type" .proto files (e.g.
    # google/protobuf/timestamp.proto, imported by geyser.proto) under its
    # own package data - protoc.main() does NOT automatically add this to
    # the include path the way the `python -m grpc_tools.protoc` CLI entry
    # point does, so without explicitly adding it here, compilation fails
    # with "google/protobuf/timestamp.proto: File not found" even though
    # grpcio-tools is correctly installed.
    import pkgutil
    try:
        import pkg_resources
        wkt_include = pkg_resources.resource_filename("grpc_tools", "_proto")
    except Exception:
        # pkg_resources can be unavailable/deprecated on newer setuptools;
        # fall back to locating the package directory directly.
        wkt_include = os.path.join(os.path.dirname(pkgutil.get_loader("grpc_tools").path), "_proto")

    args = [
        "protoc",
        f"-I{wkt_include}",
        f"-I{PROTO_DIR}",
        f"--python_out={BASE_DIR}",
        f"--grpc_python_out={BASE_DIR}",
        os.path.join(PROTO_DIR, "geyser.proto"),
        os.path.join(PROTO_DIR, "solana-storage.proto"),
    ]
    ret = protoc.main(args)
    if ret != 0:
        raise RuntimeError(f"protoc compilation failed (exit code {ret})")
    _bootstrap_log("Proto compilation complete.")


_ensure_geyser_stubs()

import grpc  # noqa: E402  (must follow _ensure_geyser_stubs(), same reason as below)
import grpc.aio  # noqa: E402
import geyser_pb2  # noqa: E402  (generated by _ensure_geyser_stubs() above, if not already present)
import geyser_pb2_grpc  # noqa: E402

from anchor_borsh import AnchorIdlCoder, BorshDecodeError, EVENT_IX_TAG, jsonify  # noqa: E402

# ── Config ───────────────────────────────────────────────────────────────
ERPC_GRPC_ENDPOINT = os.environ.get("ERPC_GRPC_ENDPOINT", "http://grpc-fra1-burst.erpc.global")
ERPC_TOKEN = os.environ.get("ERPC_GRPC_TOKEN") or None  # IP-whitelisted per the user - no token in normal operation
WS_PORT = int(os.environ.get("GRPC_BRIDGE_WS_PORT", "8790"))
DEBUG_DUMP_FIRST_TX = os.environ.get("DEBUG_DUMP_FIRST_TX") == "1"
# Log every transaction signature + detected pool-relevant mints as they
# arrive on the gRPC stream. Mirrors the verbose console output that the
# original grpc_stream_daemon.mjs produced, letting you see exactly which
# signatures and mints the daemon is processing in real time.
VERBOSE_TX_LOGGING = True
GRPC_RECONNECT_DELAY_SEC = 3.0

DLMM_PROGRAM_ID = "LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo"
DAMM_V2_PROGRAM_ID = "cpamdpZCGKUy5JxQXB4dcpGPiikHawvSWAd6mEn1sGG"
PUMPSWAP_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"  # reference only; not blanket-subscribed

DLMM_CREATE_IX_NAMES = {
    "initialize_lb_pair2",
    "initialize_lb_pair",
    "initialize_permission_lb_pair",
}
DAMM_V2_CREATE_IX_NAMES = {
    "initialize_pool_with_dynamic_config",
    "initialize_pool",
    "initialize_customizable_pool",
}

# ── IDL / coder setup ────────────────────────────────────────────────────
IDL_DIR = os.path.join(BASE_DIR, "..", "Resources", "IDLs")


def _load_idl(filename: str) -> dict:
    with open(os.path.join(IDL_DIR, filename), "r", encoding="utf-8") as f:
        return json.load(f)


DLMM_IDL = _load_idl("meteora-dlmm.json")
DAMM_V2_IDL = _load_idl("meteora-cpamm-damm-2.json")

dlmm_coder = AnchorIdlCoder(DLMM_IDL)
damm_v2_coder = AnchorIdlCoder(DAMM_V2_IDL)

PROGRAMS = [
    {"key": "dlmm", "program_id": DLMM_PROGRAM_ID, "coder": dlmm_coder, "create_ix_names": DLMM_CREATE_IX_NAMES},
    {"key": "damm_v2", "program_id": DAMM_V2_PROGRAM_ID, "coder": damm_v2_coder, "create_ix_names": DAMM_V2_CREATE_IX_NAMES},
]

# ── Timestamped logging + local WebSocket bridge to the Python Runner ───
_ws_clients: set = set()


def _now_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] + " UTC"


def log(level: str, message: str) -> None:
    line = f"[{_now_str()}] [grpc-stream:{level}] {message}"
    if level == "error":
        print(line, file=sys.stderr)
    else:
        print(line)
    _fire_and_forget_broadcast({"type": "log", "level": level, "message": message})


def _fire_and_forget_broadcast(obj: dict) -> None:
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return  # no running loop yet (e.g. module import time) - no clients to reach anyway
    loop.create_task(broadcast(obj))


async def broadcast(obj: dict) -> None:
    if not _ws_clients:
        return
    line = json.dumps(obj)
    dead = []
    for ws in list(_ws_clients):
        try:
            await asyncio.wait_for(ws.send(line), timeout=10)
        except Exception:
            dead.append(ws)
    for ws in dead:
        _ws_clients.discard(ws)


async def ws_handler(websocket) -> None:
    _ws_clients.add(websocket)
    try:
        await websocket.send(json.dumps({"type": "ready"}))
    except Exception:
        pass
    try:
        async for raw in websocket:
            try:
                msg = json.loads(raw)
            except (json.JSONDecodeError, TypeError):
                continue
            if not isinstance(msg, dict):
                continue
            cmd = msg.get("cmd")
            if cmd == "track_pump_accounts" and isinstance(msg.get("addresses"), list):
                handle_track_pump_accounts_cmd(msg)
            elif cmd == "untrack_pump_accounts" and isinstance(msg.get("addresses"), list):
                untrack_pump_accounts(msg["addresses"])
            elif cmd == "ping":
                try:
                    await websocket.send(json.dumps({"type": "pong"}))
                except Exception:
                    pass
    finally:
        _ws_clients.discard(websocket)


# ── Dynamic PumpSwap account tracking ────────────────────────────────────
# account address (str) -> which "pool group" it belongs to, so a raw
# account update can be tagged with the pool_address it's relevant to even
# though the update itself only names the ONE account that changed (e.g. a
# vault's balance, not the pool address itself).
pump_account_to_pool: dict = {}
tracked_pump_accounts: set = set()


def track_pump_accounts(addresses: list) -> None:
    changed = False
    for addr in addresses:
        if addr not in tracked_pump_accounts:
            tracked_pump_accounts.add(addr)
            changed = True
    if changed:
        log("info", f"Now tracking {len(tracked_pump_accounts)} PumpSwap account(s) via gRPC accounts filter")
        resubscribe()


def untrack_pump_accounts(addresses: list) -> None:
    changed = False
    for addr in addresses:
        if addr in tracked_pump_accounts:
            tracked_pump_accounts.discard(addr)
            pump_account_to_pool.pop(addr, None)
            changed = True
    if changed:
        resubscribe()


def track_pump_accounts_with_pool(pool_address: str, addresses: list) -> None:
    for addr in addresses:
        pump_account_to_pool[addr] = pool_address
    track_pump_accounts(addresses)


def handle_track_pump_accounts_cmd(msg: dict) -> None:
    addresses = msg.get("addresses") or []
    pool_address = msg.get("pool_address") or (addresses[0] if addresses else None)
    if pool_address:
        track_pump_accounts_with_pool(pool_address, addresses)
    else:
        track_pump_accounts(addresses)


# ── Yellowstone gRPC subscription ────────────────────────────────────────
# A monotonically increasing "generation" counter identifies the current,
# authoritative connection attempt. Every connect_grpc() call captures its
# own generation number at the start; if a later call bumps the counter
# (via resubscribe(), when the PumpSwap account filter changes) while an
# older one is still reading, the older one notices the mismatch on its
# next received message and quietly stops - no live filter rewrite on an
# already-open stream is attempted (see the module docstring's CONNECTION
# NOTES for why).
_generation = 0
_current_call = None  # the grpc.aio call object for the CURRENT generation, so resubscribe() can cancel it promptly

registered_pools: dict = {}  # pool_address -> "dlmm" | "damm_v2"
_first_tx_dumped = False


def _parse_endpoint(endpoint: str):
    parsed = urlparse(endpoint)
    scheme = parsed.scheme or "http"
    host = parsed.hostname
    port = parsed.port
    if port is None:
        port = 443 if scheme == "https" else 80
    return scheme, host, port


def _make_channel():
    scheme, host, port = _parse_endpoint(ERPC_GRPC_ENDPOINT)
    target = f"{host}:{port}"
    options = [
        ("grpc.max_receive_message_length", 64 * 1024 * 1024),
        ("grpc.max_send_message_length", 64 * 1024 * 1024),
    ]
    if scheme == "https":
        channel = grpc.aio.secure_channel(target, grpc.ssl_channel_credentials(), options=options)
    else:
        channel = grpc.aio.insecure_channel(target, options=options)
    return channel, target


def _call_metadata():
    return (("x-token", ERPC_TOKEN),) if ERPC_TOKEN else None


def build_subscribe_request() -> "geyser_pb2.SubscribeRequest":
    req = geyser_pb2.SubscribeRequest()
    for prog in PROGRAMS:
        f = req.transactions[prog["key"]]
        f.vote = False
        f.failed = False
        f.account_include.append(prog["program_id"])
    if tracked_pump_accounts:
        af = req.accounts["pumpswap_tracked"]
        af.account.extend(list(tracked_pump_accounts))
    req.commitment = geyser_pb2.PROCESSED
    return req


async def _single_request_iter(req):
    yield req


async def connect_grpc() -> None:
    global _generation, _current_call
    _generation += 1
    my_gen = _generation

    channel = None
    try:
        channel, target = _make_channel()
        stub = geyser_pb2_grpc.GeyserStub(channel)
        req = build_subscribe_request()
        call = stub.Subscribe(_single_request_iter(req), metadata=_call_metadata())
        if my_gen != _generation:
            # Superseded before we even finished setting up (a resubscribe()
            # landed while we were opening the channel) - abandon quietly,
            # the newer generation owns the stream now.
            call.cancel()
            return
        _current_call = call

        log("info", f"Connecting to eRPC gRPC endpoint {ERPC_GRPC_ENDPOINT} (-> {target}, gen {my_gen}) ...")
        log("info", "Subscribed: whole-program transactions for DLMM + DAMM V2"
            + (f", {len(tracked_pump_accounts)} PumpSwap account(s): {list(tracked_pump_accounts)}"
               if tracked_pump_accounts else ", 0 PumpSwap accounts (none tracked yet)"))

        async for update in call:
            if my_gen != _generation:
                break  # superseded by a newer connect_grpc() (resubscribe) - stop reading, don't reconnect ourselves
            try:
                await handle_update(update)
            except Exception as e:
                log("error", f"handle_update failed: {type(e).__name__}: {e}")

        if my_gen == _generation:
            # The CURRENT generation's stream ended on its own (not
            # superseded by a resubscribe) - a genuine disconnect, retry.
            log("warn", f"gRPC stream ended - reconnecting in {GRPC_RECONNECT_DELAY_SEC}s")
            await asyncio.sleep(GRPC_RECONNECT_DELAY_SEC)
            if my_gen == _generation:
                asyncio.create_task(connect_grpc())

    except grpc.aio.AioRpcError as e:
        if my_gen == _generation:
            log("error", f"gRPC stream error: {e.code()} {e.details()} - reconnecting in {GRPC_RECONNECT_DELAY_SEC}s")
            await asyncio.sleep(GRPC_RECONNECT_DELAY_SEC)
            if my_gen == _generation:
                asyncio.create_task(connect_grpc())
    except Exception as e:
        if my_gen == _generation:
            log("error", f"connect_grpc failed: {type(e).__name__}: {e} - reconnecting in {GRPC_RECONNECT_DELAY_SEC}s")
            await asyncio.sleep(GRPC_RECONNECT_DELAY_SEC)
            if my_gen == _generation:
                asyncio.create_task(connect_grpc())
    finally:
        if channel is not None:
            try:
                await channel.close()
            except Exception:
                pass
        if my_gen == _generation:
            _current_call = None


def resubscribe() -> None:
    """PumpSwap account filter changed - tear down the current gRPC stream
    (if any) and open a brand new one with the full, current filter set
    baked into its first (and only) SubscribeRequest. See the module
    docstring's CONNECTION NOTES for why this is a full reconnect rather
    than a live rewrite on the existing stream."""
    log("info", f"PumpSwap account filter changed ({len(tracked_pump_accounts)} account(s) now tracked) - "
        f"reopening the gRPC stream so the new filter is guaranteed to apply on connect...")
    if _current_call is not None:
        try:
            _current_call.cancel()
        except Exception:
            pass
    asyncio.create_task(connect_grpc())


# ── Transaction decoding ─────────────────────────────────────────────────
def extract_account_keys(tx_info) -> list:
    msg = tx_info.transaction.message
    keys = [base58.b58encode(bytes(k)).decode() for k in msg.account_keys]
    meta = tx_info.meta
    keys += [base58.b58encode(bytes(k)).decode() for k in meta.loaded_writable_addresses]
    keys += [base58.b58encode(bytes(k)).decode() for k in meta.loaded_readonly_addresses]
    return keys


def extract_instructions(tx_info, account_keys: list) -> list:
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


def decode_instruction_safe(coder: AnchorIdlCoder, data: bytes):
    try:
        return coder.decode_instruction(data)
    except BorshDecodeError:
        return None
    except Exception:
        return None


def decode_event_safe(coder: AnchorIdlCoder, data: bytes):
    try:
        return coder.decode_event_from_self_cpi_ix_data(data)
    except BorshDecodeError:
        return None
    except Exception:
        return None


def extract_active_id(decoded_ix):
    """active_id lives in a different place depending on which create
    instruction fired - see InitializeLbPair2Params / plain args /
    InitPermissionPairIx in Resources/IDLs/meteora-dlmm.json."""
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


async def handle_transaction_update(tx_update) -> None:
    global _first_tx_dumped
    tx_info = tx_update.transaction
    slot = tx_update.slot
    if not tx_info.signature:
        return

    if DEBUG_DUMP_FIRST_TX and not _first_tx_dumped:
        _first_tx_dumped = True
        print("[grpc-stream:debug] first raw transaction update:")
        print(tx_update)

    try:
        signature = base58.b58encode(bytes(tx_info.signature)).decode()
    except Exception:
        signature = None

    account_keys = extract_account_keys(tx_info)
    if not account_keys:
        return
    instructions = extract_instructions(tx_info, account_keys)
    if not instructions:
        return

    if VERBOSE_TX_LOGGING and signature:
        # Collect mints detected in any decoded event for this tx
        mint_hints = set()
        for prog in PROGRAMS:
            for px, data in [ix for ix in instructions if ix[0] == prog["program_id"]]:
                ev = decode_event_safe(prog["coder"], data)
                if ev:
                    ed = ev.get("data") or {}
                    for f in ("token_x", "token_y", "token_a_mint", "token_b_mint",
                              "mint", "mint_x", "mint_y", "mint_a", "mint_b",
                              "token_x_mint", "token_y_mint", "base_mint", "quote_mint"):
                        v = ed.get(f)
                        if v and isinstance(v, str) and len(v) > 30:
                            mint_hints.add(v)
                ix_decoded = decode_instruction_safe(prog["coder"], data)
                if ix_decoded:
                    d = ix_decoded.get("data") or {}
                    for f in ("base_mint", "quote_mint", "token_a_mint", "token_b_mint",
                              "token_x_mint", "token_y_mint", "mint_x", "mint_y"):
                        v = d.get(f)
                        if v and isinstance(v, str) and len(v) > 30:
                            mint_hints.add(v)
        hint = " mints=[" + ",".join(sorted(mint_hints)[:4]) + "]" if mint_hints else ""
        log("info", "tx " + signature + hint)

    for prog in PROGRAMS:
        relevant = [ix for ix in instructions if ix[0] == prog["program_id"]]
        if not relevant:
            continue

        # Pass 1: is this a pool-creation transaction? (top-level or CPI'd
        # instruction whose Anchor-decoded name matches one of the
        # create-pool instructions for this program).
        create_ix_decoded = None
        for _, data in relevant:
            decoded = decode_instruction_safe(prog["coder"], data)
            if decoded and decoded["name"] in prog["create_ix_names"]:
                create_ix_decoded = decoded
                break

        # Pass 2: decode every instruction in this program's slice as a
        # self-CPI event (harmless no-op for ordinary instructions - see
        # anchor_borsh.py's decode_event_from_self_cpi_ix_data(), which
        # returns None for anything not starting with EVENT_IX_TAG).
        events = []
        for _, data in relevant:
            decoded = decode_event_safe(prog["coder"], data)
            if decoded:
                events.append(decoded)

        if create_ix_decoded:
            await handle_pool_creation(prog["key"], events, create_ix_decoded, signature, slot)
        elif events:
            await handle_pool_activity(prog["key"], events, signature, slot)


async def handle_pool_creation(protocol_key: str, events: list, create_ix_decoded: dict, signature, slot) -> None:
    if protocol_key == "dlmm":
        create_evt = next((e for e in events if e["name"] == "LbPairCreate"), None)
        if not create_evt:
            log("warn", f"DLMM create-pool tx {signature} decoded ({create_ix_decoded['name']}) "
                f"but no LbPairCreate event found - skipping")
            return
        pool_address = create_evt["data"]["lb_pair"]
        registered_pools[pool_address] = "dlmm"

        # A brand-new pool's total reserves ARE exactly what was deposited
        # in this same creation transaction - sum every AddLiquidity
        # event's amounts[0]/amounts[1] found alongside the creation event.
        amount_x = 0
        amount_y = 0
        for e in events:
            if e["name"] == "AddLiquidity" and e["data"].get("lb_pair") == pool_address:
                amounts = e["data"]["amounts"]
                amount_x += int(amounts[0])
                amount_y += int(amounts[1])

        active_id = extract_active_id(create_ix_decoded)
        await broadcast({
            "type": "pool_created",
            "protocol": "dlmm",
            "pool_address": pool_address,
            "token_x_mint": create_evt["data"]["token_x"],
            "token_y_mint": create_evt["data"]["token_y"],
            "bin_step": create_evt["data"]["bin_step"],
            "active_id": active_id,
            "token_x_amount": amount_x,
            "token_y_amount": amount_y,
            "total_amount_x": amount_x,
            "total_amount_y": amount_y,
            "signature": signature,
            "slot": slot,
        })
        log("info", f"DLMM pool created: {pool_address} ({create_ix_decoded['name']}, tx {signature})")

    elif protocol_key == "damm_v2":
        create_evt = next((e for e in events if e["name"] == "EvtInitializePool"), None)
        if not create_evt:
            log("warn", f"DAMM V2 create-pool tx {signature} decoded ({create_ix_decoded['name']}) "
                f"but no EvtInitializePool event found - skipping")
            return
        d = create_evt["data"]
        pool_address = d["pool"]
        registered_pools[pool_address] = "damm_v2"

        await broadcast({
            "type": "pool_created",
            "protocol": "damm_v2",
            "pool_address": pool_address,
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
        log("info", f"DAMM V2 pool created: {pool_address} ({create_ix_decoded['name']}, tx {signature})")


async def handle_pool_activity(protocol_key: str, events: list, signature, slot) -> None:
    for e in events:
        pool_field = e["data"].get("lb_pair") if protocol_key == "dlmm" else e["data"].get("pool")
        if pool_field is None:
            continue
        if pool_field not in registered_pools:
            continue  # not a pool we've seen created - ignore (e.g. reward/admin events)
        await broadcast({
            "type": "pool_tx",
            "protocol": protocol_key,
            "pool_address": pool_field,
            "event_name": e["name"],
            "event_data": jsonify(e["data"]),
            "signature": signature,
            "slot": slot,
        })


async def handle_account_update(acct_update) -> None:
    info = acct_update.account
    if not info.pubkey:
        return
    try:
        address = base58.b58encode(bytes(info.pubkey)).decode()
        owner = base58.b58encode(bytes(info.owner)).decode() if info.owner else ""
        data = bytes(info.data)
        signature = None
        if info.HasField("txn_signature") and info.txn_signature:
            signature = base58.b58encode(bytes(info.txn_signature)).decode()
    except Exception as e:
        log("error", f"failed to decode account update: {type(e).__name__}: {e}")
        return
    pool_address = pump_account_to_pool.get(address, address)
    await broadcast({
        "type": "pump_account_update",
        "pool_address": pool_address,
        "account": address,
        "owner": owner,
        "data_b64": base64.b64encode(data).decode(),
        "signature": signature,
        "slot": acct_update.slot,
    })


async def handle_update(update) -> None:
    which = update.WhichOneof("update_oneof")
    if which == "transaction":
        await handle_transaction_update(update.transaction)
    elif which == "account":
        await handle_account_update(update.account)
    # ping/pong: no-op, keeps the stream alive.


# ── Bootstrap ────────────────────────────────────────────────────────────
async def main() -> None:
    log("info", f"Local WebSocket bridge starting on ws://127.0.0.1:{WS_PORT} ...")
    ws_server = await websockets.serve(ws_handler, "127.0.0.1", WS_PORT)
    log("info", f"Local WebSocket bridge listening on ws://127.0.0.1:{WS_PORT}")
    asyncio.create_task(connect_grpc())
    await ws_server.wait_closed()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
