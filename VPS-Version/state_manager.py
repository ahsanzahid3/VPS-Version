"""
state_manager.py — JSON state file persistence for pools and logs.

Maintains three pool state files and three log files, all append/update
in real-time with asyncio locking to prevent concurrent write corruption.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from typing import Any, Optional


class StateManager:
    """Thread-safe JSON state persistence.

    Pool files:
      - pumpswap_pools.json
      - meteora_dlmm_pools.json
      - meteora_damm_v2_pools.json

    Log files:
      - pumpswap_migration_log.json
      - meteora_pool_log.json
      - trade_log.json
    """

    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)
        self._locks: dict[str, asyncio.Lock] = {}

        self._pool_files = {
            "pumpswap": "pumpswap_pools.json",
            "dlmm": "meteora_dlmm_pools.json",
            "damm_v2": "meteora_damm_v2_pools.json",
        }
        self._log_files = {
            "migration": "pumpswap_migration_log.json",
            "meteora_pool": "meteora_pool_log.json",
            "trade": "trade_log.json",
        }

        # In-memory cache (pool_address → pool dict)
        self.pools: dict[str, dict] = {
            "pumpswap": {},
            "dlmm": {},
            "damm_v2": {},
        }
        # Log entries (list)
        self.logs: dict[str, list] = {
            "migration": [],
            "meteora_pool": [],
            "trade": [],
        }

        # Counters for terminal UI
        self.pool_counts: dict[str, int] = {"pumpswap": 0, "dlmm": 0, "damm_v2": 0}
        self.total_migrations = 0
        self.total_pools_found = 0
        self.total_profitable_trades = 0
        self.attempted_trades = 0

    def _lock(self, name: str) -> asyncio.Lock:
        if name not in self._locks:
            self._locks[name] = asyncio.Lock()
        return self._locks[name]

    def _path(self, filename: str) -> str:
        return os.path.join(self.data_dir, filename)

    # ── Load initial state from disk ───────────────────────────────────
    async def load_all(self) -> None:
        for kind, filename in self._pool_files.items():
            await self._load_pool_file(kind, filename)
        for kind, filename in self._log_files.items():
            await self._load_log_file(kind, filename)

    async def _load_pool_file(self, kind: str, filename: str) -> None:
        path = self._path(filename)
        if not os.path.isfile(path):
            return
        try:
            async with self._lock(f"pool_{kind}"):
                with open(path, "r") as f:
                    data = json.load(f)
                pools = data.get("pools", {})
                self.pools[kind] = pools
                self.pool_counts[kind] = len(pools)
        except (json.JSONDecodeError, IOError) as e:
            print(f"[state] Could not load {filename}: {e}")

    async def _load_log_file(self, kind: str, filename: str) -> None:
        path = self._path(filename)
        if not os.path.isfile(path):
            return
        try:
            async with self._lock(f"log_{kind}"):
                with open(path, "r") as f:
                    data = json.load(f)
                self.logs[kind] = data.get("entries", [])
        except (json.JSONDecodeError, IOError) as e:
            print(f"[state] Could not load {filename}: {e}")

    # ── Pool updates ──────────────────────────────────────────────────
    async def upsert_pool(self, pool_type: str, pool_entry: dict) -> None:
        """Insert or update a pool in the given type's state file."""
        pool_addr = pool_entry.get("pool_address")
        if not pool_addr:
            return

        async with self._lock(f"pool_{pool_type}"):
            self.pools[pool_type][pool_addr] = {
                **self.pools[pool_type].get(pool_addr, {}),
                **pool_entry,
                "last_updated_ms": int(time.time() * 1000),
            }
            self.pool_counts[pool_type] = len(self.pools[pool_type])

        await self._flush_pools(pool_type)

    async def remove_pool(self, pool_type: str, pool_address: str) -> None:
        async with self._lock(f"pool_{pool_type}"):
            self.pools[pool_type].pop(pool_address, None)
            self.pool_counts[pool_type] = len(self.pools[pool_type])
        await self._flush_pools(pool_type)

    async def _flush_pools(self, pool_type: str) -> None:
        filename = self._pool_files.get(pool_type)
        if not filename:
            return
        path = self._path(filename)
        try:
            async with self._lock(f"pool_{pool_type}"):
                with open(path, "w") as f:
                    json.dump({
                        "updated_at_ms": int(time.time() * 1000),
                        "pools": self.pools[pool_type],
                    }, f, indent=2)
        except IOError as e:
            print(f"[state] Error writing {filename}: {e}")

    # ── Log appends ───────────────────────────────────────────────────
    async def append_log(self, log_type: str, entry: dict) -> None:
        """Append an entry to the specified log file."""
        filename = self._log_files.get(log_type)
        if not filename:
            return

        async with self._lock(f"log_{log_type}"):
            self.logs[log_type].append(entry)

            if log_type == "migration":
                self.total_migrations = len(self.logs[log_type])
            elif log_type == "meteora_pool":
                self.total_pools_found = len(self.logs[log_type])

        path = self._path(filename)
        try:
            async with self._lock(f"log_{log_type}"):
                with open(path, "w") as f:
                    json.dump({"entries": self.logs[log_type]}, f, indent=2)
        except IOError as e:
            print(f"[state] Error writing {filename}: {e}")

    async def record_trade_attempt(self, trade_entry: dict) -> None:
        """Record a trade attempt and increment counters."""
        await self.append_log("trade", trade_entry)
        self.total_profitable_trades += 1
        self.attempted_trades += 1

    # ── Batch helpers ─────────────────────────────────────────────────
    async def upsert_pools_batch(self, pool_type: str, entries: list[dict]) -> None:
        """Batch upsert pools (used during initial RPC refresh)."""
        if not entries:
            return
        async with self._lock(f"pool_{pool_type}"):
            for entry in entries:
                addr = entry.get("pool_address")
                if addr:
                    self.pools[pool_type][addr] = {
                        **self.pools[pool_type].get(addr, {}),
                        **entry,
                        "last_updated_ms": int(time.time() * 1000),
                    }
            self.pool_counts[pool_type] = len(self.pools[pool_type])
        await self._flush_pools(pool_type)

    # ── Query helpers ─────────────────────────────────────────────────
    def get_all_mints(self) -> set:
        """Return all unique token mints across all pool types."""
        mints = set()
        for pt in ("pumpswap", "dlmm", "damm_v2"):
            for addr, pool in self.pools.get(pt, {}).items():
                for key in ("mint", "base_mint", "token_x_mint", "token_a_mint"):
                    val = pool.get(key)
                    if val and len(str(val)) > 30:
                        mints.add(str(val))
        return mints
