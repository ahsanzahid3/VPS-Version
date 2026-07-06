"""
sol_price.py — Binance WebSocket for real-time SOL/USDT price.

Delivers the latest SOL price via an asyncio.Queue consumed by the daemon.
Auto-reconnects on disconnect.
"""

from __future__ import annotations

import asyncio
import json

import websockets


BINANCE_WS_URL = "wss://stream.binance.com:9443/ws/solusdt@ticker"


class SolPriceFeed:
    """Binance WebSocket SOL/USDT price feed.

    Usage:
        feed = SolPriceFeed()
        asyncio.create_task(feed.run())
        price = feed.latest_price  # atomic float read
    """

    def __init__(self):
        self._price = 175.0  # sensible default
        self._lock = asyncio.Lock()
        self.update_queue: asyncio.Queue = asyncio.Queue(maxsize=1)

    @property
    def latest_price(self) -> float:
        return self._price

    async def _set_price(self, price: float) -> None:
        async with self._lock:
            self._price = price
        # Put on queue for consumers (drop old if not consumed)
        try:
            self.update_queue.put_nowait(price)
        except asyncio.QueueFull:
            pass

    async def run(self) -> None:
        """Connect to Binance and maintain the price feed. Runs forever."""
        while True:
            try:
                async with websockets.connect(
                    BINANCE_WS_URL,
                    ping_interval=20,
                    ping_timeout=10,
                ) as ws:
                    print("[solprice] ✅ Connected to Binance SOL/USDT")
                    async for message in ws:
                        try:
                            data = json.loads(message)
                            if "c" in data:  # current price field
                                price = float(data["c"])
                                await self._set_price(price)
                        except (json.JSONDecodeError, KeyError, ValueError):
                            continue
            except websockets.ConnectionClosed:
                print("[solprice] Disconnected, reconnecting...")
            except Exception as e:
                print(f"[solprice] Error: {type(e).__name__}: {e}")
            await asyncio.sleep(5)
