"""
anchor_borsh.py - generic Anchor-IDL-driven Borsh decoder for Python.

Mirrors what @coral-xyz/anchor's BorshCoder does client-side in JS/TS: given
an Anchor IDL JSON (0.30+ format, with per-item `discriminator` byte arrays
already present in the IDL itself - no sighash computation needed), decode
instructions, events (including the newer `emit_cpi!` self-CPI convention),
and accounts generically, from the IDL's own type definitions - no
hand-written per-event parsing required for any type this IDL format can
express (primitives, fixed arrays, vec, option, defined/struct, defined/enum).

Only decoding is implemented - this project only ever reads on-chain data.

CRITICAL DETAIL - self-CPI event unwrapping (read this before touching
decode_event_from_self_cpi_ix_data):
Modern Anchor programs emit events via `emit_cpi!`, which appears on-chain
as an inner instruction (self-CPI: programId == the emitting program's own
ID) whose data is:

    [8-byte EVENT_IX_TAG] + [8-byte event discriminator] + [borsh(event)]

EVENT_IX_TAG = sha256("anchor:event")[..8], a FIXED constant, identical for
every event of every Anchor program using event-cpi - confirmed directly
from Anchor's own Rust source (lang/src/event.rs: `pub const EVENT_IX_TAG:
u64 = 0x1d9acb512ea545e4;`) and the `emit_cpi!` macro expansion (lang/
attribute/event/src/lib.rs), which builds the CPI instruction's data as
`EVENT_IX_TAG_LE.chain(Event::data(&event))` where `Event::data()` itself
is `[8-byte event discriminator] + borsh(event)`.

@coral-xyz/anchor's own `BorshEventCoder.decode()` (ts/packages/anchor/src/
coder/borsh/event.ts) does NOT strip this tag - it matches a payload's event
discriminator starting at byte 0 of whatever you hand it. Any caller who
passes it the raw, un-stripped self-CPI inner-instruction data (i.e. still
carrying the EVENT_IX_TAG prefix) will get `null` back for literally every
event, forever, with no exception ever raised - decode() only returns None
on a failed match, it doesn't distinguish "wrong bytes" from "wrong shape".
This is exactly what an earlier Node.js implementation of this daemon did
(passed raw inner-instruction data straight to `coder.events.decode()`
without stripping EVENT_IX_TAG first) - meaning it could never have
successfully decoded a single DLMM/DAMM V2 event in production, silently.
Fixed here by explicitly checking for and stripping EVENT_IX_TAG before
attempting to match the remaining bytes against the event discriminator
table - see decode_event_from_self_cpi_ix_data().
"""

from __future__ import annotations

import base64
import struct
from typing import Any, Optional

try:
    import base58
except ImportError:  # pragma: no cover - base58 is a hard runtime dependency;
    base58 = None    # this fallback only exists so the module can be imported
                      # (e.g. for a quick syntax check) without it installed.

EVENT_IX_TAG = bytes.fromhex("e445a52e51cb9a1d")


class BorshDecodeError(Exception):
    """Raised when the byte buffer doesn't match the expected IDL shape
    (ran out of bytes, unknown type, unknown enum variant index, etc.) -
    always caught by the daemon's decode_*_safe() wrappers, matching the
    original Node daemon's decodeInstructionSafe()/decodeEventSafe()
    behavior of returning None on any decode failure rather than crashing
    the whole transaction-handling loop over one malformed/unexpected ix."""


def _b58encode(raw: bytes) -> str:
    if base58 is None:
        raise BorshDecodeError("base58 package not installed")
    return base58.b58encode(raw).decode("ascii")


class _Cursor:
    """Tiny helper so every _decode_* function doesn't have to thread
    (buf, offset) -> (value, new_offset) tuples by hand."""

    __slots__ = ("buf", "pos")

    def __init__(self, buf: bytes, pos: int = 0):
        self.buf = buf
        self.pos = pos

    def take(self, n: int) -> bytes:
        end = self.pos + n
        if end > len(self.buf):
            raise BorshDecodeError(
                f"buffer underrun: need {n} bytes at offset {self.pos}, "
                f"only {len(self.buf) - self.pos} remain (buffer len={len(self.buf)})"
            )
        chunk = self.buf[self.pos:end]
        self.pos = end
        return chunk


_PRIMITIVE_SIZES = {
    "bool": 1, "u8": 1, "i8": 1,
    "u16": 2, "i16": 2,
    "u32": 4, "i32": 4, "f32": 4,
    "u64": 8, "i64": 8, "f64": 8,
    "u128": 16, "i128": 16,
    "pubkey": 32, "publicKey": 32,
}


def _decode_primitive(kind: str, cur: _Cursor) -> Any:
    if kind == "bool":
        return cur.take(1)[0] != 0
    if kind in ("u8", "u16", "u32", "u64", "u128"):
        n = _PRIMITIVE_SIZES[kind]
        return int.from_bytes(cur.take(n), "little", signed=False)
    if kind in ("i8", "i16", "i32", "i64", "i128"):
        n = _PRIMITIVE_SIZES[kind]
        return int.from_bytes(cur.take(n), "little", signed=True)
    if kind == "f32":
        return struct.unpack("<f", cur.take(4))[0]
    if kind == "f64":
        return struct.unpack("<d", cur.take(8))[0]
    if kind in ("pubkey", "publicKey"):
        return _b58encode(cur.take(32))
    if kind == "string":
        length = int.from_bytes(cur.take(4), "little")
        return cur.take(length).decode("utf-8")
    if kind == "bytes":
        length = int.from_bytes(cur.take(4), "little")
        return cur.take(length)
    raise BorshDecodeError(f"unsupported primitive type: {kind!r}")


class AnchorIdlCoder:
    """One instance per IDL. Builds a name -> type-def lookup once, then
    decodes instructions/events/accounts against it on demand. Field names
    are kept exactly as the IDL spells them (snake_case, same as the Rust
    source) - NOT camelCased - matching what @coral-xyz/anchor's BorshCoder
    actually produces (it preserves IDL field names verbatim) and what the
    rest of this project (grpc_pool_state.py) already expects, e.g.
    `lb_pair`, `active_bin_id`, `reserve_a_amount`."""

    def __init__(self, idl: dict):
        self.idl = idl
        self.types_by_name: dict[str, dict] = {
            t["name"]: t["type"] for t in idl.get("types", []) if "type" in t
        }
        # discriminator (bytes) -> instruction def, and name -> def, both
        # directions are useful (decode-by-bytes; occasionally debug-by-name).
        self.instructions_by_disc: dict[bytes, dict] = {}
        self.instructions_by_name: dict[str, dict] = {}
        for ix in idl.get("instructions", []):
            disc = bytes(ix["discriminator"])
            self.instructions_by_disc[disc] = ix
            self.instructions_by_name[ix["name"]] = ix

        self.events_by_disc: dict[bytes, dict] = {}
        self.events_by_name: dict[str, dict] = {}
        for ev in idl.get("events", []):
            disc = bytes(ev["discriminator"])
            self.events_by_disc[disc] = ev
            self.events_by_name[ev["name"]] = ev

        self.accounts_by_disc: dict[bytes, dict] = {}
        for acc in idl.get("accounts", []):
            if "discriminator" in acc:
                self.accounts_by_disc[bytes(acc["discriminator"])] = acc

    # ── type-spec decoding (recursive) ──────────────────────────────────
    def _decode_type(self, type_spec, cur: _Cursor) -> Any:
        if isinstance(type_spec, str):
            return _decode_primitive(type_spec, cur)

        if not isinstance(type_spec, dict):
            raise BorshDecodeError(f"malformed type spec: {type_spec!r}")

        if "array" in type_spec:
            elem_type, count = type_spec["array"]
            if elem_type == "u8":
                # Fixed byte arrays (e.g. BaseFeeParameters.data: [u8;27]) -
                # return as `bytes` rather than a list of 27 individual
                # Python ints. Purely a representation choice (the raw byte
                # values are identical either way) but much more compact
                # once JSON-serialized (see jsonify() below, which hex-
                # encodes any `bytes` it finds) and avoids ambiguity with
                # genuinely numeric fixed arrays like `[u64; 2]` amounts,
                # which callers (grpc_pool_state.py) index into as numbers.
                return bytes(cur.take(count))
            return [self._decode_type(elem_type, cur) for _ in range(count)]

        if "vec" in type_spec:
            length = int.from_bytes(cur.take(4), "little")
            return [self._decode_type(type_spec["vec"], cur) for _ in range(length)]

        if "option" in type_spec:
            flag = cur.take(1)[0]
            if flag == 0:
                return None
            if flag != 1:
                raise BorshDecodeError(f"invalid Option tag byte: {flag}")
            return self._decode_type(type_spec["option"], cur)

        if "defined" in type_spec:
            # Two IDL spellings seen in the wild: {"defined": "Name"} (older)
            # and {"defined": {"name": "Name"}} (0.30+, used by both IDLs
            # this project ships) - support both defensively.
            defined = type_spec["defined"]
            name = defined["name"] if isinstance(defined, dict) else defined
            type_def = self.types_by_name.get(name)
            if type_def is None:
                raise BorshDecodeError(f"defined type not found in IDL: {name!r}")
            return self._decode_named_type(type_def, cur)

        raise BorshDecodeError(f"unsupported type spec: {type_spec!r}")

    def _decode_named_type(self, type_def: dict, cur: _Cursor) -> Any:
        kind = type_def.get("kind")
        if kind == "struct":
            fields = type_def.get("fields") or []
            out = {}
            for f in fields:
                # Anchor struct fields are always named in these IDLs (no
                # tuple structs observed in either shipped IDL) - if a field
                # is unnamed (rare/older IDL styles), fall back to its index.
                key = f.get("name", f"_{len(out)}")
                out[key] = self._decode_type(f["type"], cur)
            return out
        if kind == "enum":
            variants = type_def.get("variants") or []
            idx = cur.take(1)[0]
            if idx >= len(variants):
                raise BorshDecodeError(
                    f"enum variant index {idx} out of range (only {len(variants)} variants)"
                )
            variant = variants[idx]
            v_fields = variant.get("fields")
            if not v_fields:
                # Unit variant - no payload.
                return {"__variant__": variant["name"]}
            if isinstance(v_fields[0], dict) and "name" in v_fields[0]:
                # Struct-style variant: named fields.
                data = {f["name"]: self._decode_type(f["type"], cur) for f in v_fields}
                return {"__variant__": variant["name"], **data}
            # Tuple-style variant: positional, unnamed types.
            data = [self._decode_type(t, cur) for t in v_fields]
            return {"__variant__": variant["name"], "__values__": data}
        raise BorshDecodeError(f"unsupported defined-type kind: {kind!r}")

    # ── public decode entry points ──────────────────────────────────────
    def decode_instruction(self, data: bytes) -> Optional[dict]:
        """Top-level (or CPI'd, but NOT self-CPI-event) Anchor instruction:
        [8-byte discriminator][borsh(args)] - discriminator matched directly
        against the IDL's own `instructions[].discriminator`, no self-CPI
        tag involved (that's only for events - see module docstring)."""
        if len(data) < 8:
            return None
        disc = data[:8]
        ix_def = self.instructions_by_disc.get(disc)
        if ix_def is None:
            return None
        cur = _Cursor(data, 8)
        args_def = ix_def.get("args") or []
        parsed = {a["name"]: self._decode_type(a["type"], cur) for a in args_def}
        return {"name": ix_def["name"], "data": parsed}

    def decode_event_from_self_cpi_ix_data(self, data: bytes) -> Optional[dict]:
        """Decode an `emit_cpi!` self-CPI inner instruction's raw data.
        MUST be given the FULL, un-stripped instruction data (still
        carrying the leading 8-byte EVENT_IX_TAG) - stripping it is done
        here, exactly once, in the one place that needs to know about it.
        See the module docstring for why this specific detail matters."""
        if len(data) < 16 or data[:8] != EVENT_IX_TAG:
            return None
        return self._decode_event_disc_and_payload(data[8:])

    def decode_event_from_log_data(self, base64_log: str) -> Optional[dict]:
        """Decode the OLDER `emit!` log-based event convention: a base64
        blob from a `Program data: <base64>` log line, containing
        [8-byte event discriminator][borsh(event)] directly - no
        EVENT_IX_TAG wrapper (that's only added by the newer emit_cpi!
        self-CPI path). Not currently used by grpc_stream_daemon.py (both
        target programs use event-cpi), provided for completeness/reuse."""
        try:
            raw = base64.b64decode(base64_log)
        except Exception:
            return None
        return self._decode_event_disc_and_payload(raw)

    def _decode_event_disc_and_payload(self, payload: bytes) -> Optional[dict]:
        if len(payload) < 8:
            return None
        disc = payload[:8]
        ev_def = self.events_by_disc.get(disc)
        if ev_def is None:
            return None
        type_def = self.types_by_name.get(ev_def["name"])
        if type_def is None:
            return None
        cur = _Cursor(payload, 8)
        parsed = self._decode_named_type(type_def, cur)
        return {"name": ev_def["name"], "data": parsed}

    def decode_account(self, data: bytes) -> Optional[dict]:
        """Anchor account data: [8-byte discriminator][borsh(account state)].
        Not used by grpc_stream_daemon.py today (PumpSwap accounts are
        decoded by Unified_Architecture.py's own hand-written decode_pool(),
        and DLMM/DAMM V2 pool STATE is tracked incrementally from events,
        not re-read from account bytes) - implemented for completeness."""
        if len(data) < 8:
            return None
        disc = data[:8]
        acc_def = self.accounts_by_disc.get(disc)
        if acc_def is None:
            return None
        type_def = self.types_by_name.get(acc_def["name"])
        if type_def is None:
            return None
        cur = _Cursor(data, 8)
        parsed = self._decode_named_type(type_def, cur)
        return {"name": acc_def["name"], "data": parsed}


def jsonify(value: Any) -> Any:
    """Deep-convert a decoded value tree into something json.dumps() can
    serialize directly. Unlike the Node daemon's equivalent (which had to
    stringify big integers because JS numbers are IEEE-754 doubles that
    silently lose precision above 2^53), Python's `int` and `json` module
    both handle arbitrary-precision integers exactly - so u64/u128 fields
    decoded above are already plain Python ints and need no special-casing
    here; only `bytes` (raw byte arrays - see the `array` u8 special case
    above) need converting, to a hex string."""
    if isinstance(value, bytes):
        return value.hex()
    if isinstance(value, dict):
        return {k: jsonify(v) for k, v in value.items()}
    if isinstance(value, list):
        return [jsonify(v) for v in value]
    return value
