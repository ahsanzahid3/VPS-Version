"""
terminal_ui.py — Live terminal dashboard using the `rich` library.

5-panel layout:

  ┌─────────────────────────────────────────────────────┐
  │  Step 1: Pool Update Counts                        │
  │  PumpSwap: 47 | DLMM: 12 | DAMM V2: 8             │
  ├─────────────────────────────────────────────────────┤
  │  Step 2: gRPC Subscription Status                  │
  │  ✅ LIVE | Pump.fun, PumpSwap, Meteora DLMM, DAMMV2│
  ├─────────────────────────────────────────────────────┤
  │  Step 3: Migrations Detected                       │
  │  Total: 1,247 | Migration Log: 1,247 entries       │
  ├─────────────────────────────────────────────────────┤
  │  Step 4: Meteora Pools Found                       │
  │  DLMM: 23 | DAMM V2: 15 | Pool Log: 38 entries     │
  ├─────────────────────────────────────────────────────┤
  │  Step 5: Trade Activity                            │
  │  ⚡ Profitable: 3 | Attempted: 2                   │
  │  Last: $0.0234 (500.00 SOL) @ 14:32:17.456         │
  └─────────────────────────────────────────────────────┘

Updates in real-time via asyncio queues.
"""

from __future__ import annotations

import asyncio
import time
from collections import deque
from typing import Optional

from rich.console import Console
from rich.layout import Layout
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.text import Text
from rich.align import Align


class TerminalUI:
    """Live terminal dashboard with 5 information panels."""

    def __init__(self):
        self.console = Console()

        # Step 1: Counters
        self.pumpswap_count = 0
        self.dlmm_count = 0
        self.damm_v2_count = 0

        # Step 2: gRPC status
        self.grpc_connected = False
        self.grpc_subscribed_programs: list[str] = []
        self.grpc_last_event_ago = "N/A"

        # Step 3: Migrations
        self.total_migrations = 0
        self.migration_log_entries = 0

        # Step 4: Meteora pools
        self.dlmm_pools_found = 0
        self.damm_v2_pools_found = 0
        self.meteora_log_entries = 0

        # Step 5: Trades
        self.profitable_trades = 0
        self.attempted_trades = 0
        self.last_trade_info = "No trades yet"
        self.trade_history: deque = deque(maxlen=20)

        # Update queues
        self.update_queue: asyncio.Queue = asyncio.Queue()

        # Live rendering
        self._live: Optional[Live] = None
        self._running = False

        # Startup timestamp
        self.startup_time = time.time()

    def _make_layout(self) -> Layout:
        layout = Layout()
        layout.split_column(
            Layout(name="step1", size=4),
            Layout(name="step2", size=4),
            Layout(name="step3", size=4),
            Layout(name="step4", size=4),
            Layout(name="step5", size=8),
        )
        return layout

    def _step1_panel(self) -> Panel:
        text = Text()
        text.append(f"PumpSwap Pools: ", style="bold cyan")
        text.append(f"{self.pumpswap_count}", style="bold green")
        text.append(f"\nDLMM Pools:     ", style="bold cyan")
        text.append(f"{self.dlmm_count}", style="bold yellow")
        text.append(f"\nDAMM V2 Pools:  ", style="bold cyan")
        text.append(f"{self.damm_v2_count}", style="bold magenta")
        return Panel(
            Align.left(text),
            title="[bold white]Step 1: Pool Update Counts (via RPC)",
            border_style="green",
        )

    def _step2_panel(self) -> Panel:
        status_icon = "✅ LIVE" if self.grpc_connected else "❌ DISCONNECTED"
        status_style = "bold green" if self.grpc_connected else "bold red"

        programs = self.grpc_subscribed_programs
        programs_str = ", ".join(programs) if programs else "None"

        text = Text()
        text.append(f"Status: ", style="bold")
        text.append(f"{status_icon}", style=status_style)
        text.append(f"\nSubscribed Programs: ", style="bold cyan")
        text.append(f"{programs_str}", style="white")
        text.append(f"\nLast Event: ", style="bold cyan")
        text.append(f"{self.grpc_last_event_ago}", style="white")
        text.append(f"\nUptime: ", style="bold cyan")
        text.append(f"{self._uptime_str()}", style="white")

        return Panel(
            Align.left(text),
            title="[bold white]Step 2: gRPC Subscription Status",
            border_style="blue",
        )

    def _step3_panel(self) -> Panel:
        text = Text()
        text.append(f"Total Migrations Detected: ", style="bold cyan")
        text.append(f"{self.total_migrations}", style="bold green")
        text.append(f"\nMigration Log Entries: ", style="bold cyan")
        text.append(f"{self.migration_log_entries}", style="bold yellow")

        return Panel(
            Align.left(text),
            title="[bold white]Step 3: Pump.fun Migration Detection",
            border_style="yellow",
        )

    def _step4_panel(self) -> Panel:
        text = Text()
        text.append(f"DLMM Pools Found:    ", style="bold cyan")
        text.append(f"{self.dlmm_pools_found}", style="bold yellow")
        text.append(f"\nDAMM V2 Pools Found: ", style="bold cyan")
        text.append(f"{self.damm_v2_pools_found}", style="bold magenta")
        text.append(f"\nPool Log Entries:    ", style="bold cyan")
        text.append(f"{self.meteora_log_entries}", style="bold white")

        return Panel(
            Align.left(text),
            title="[bold white]Step 4: Meteora Pools for Migrated Tokens",
            border_style="magenta",
        )

    def _step5_panel(self) -> Panel:
        table = Table(show_header=True, header_style="bold cyan", box=None)
        table.add_column("Metric", style="cyan")
        table.add_column("Value", style="green")

        table.add_row("Profitable Trades Found", str(self.profitable_trades))
        table.add_row("Trades Attempted", str(self.attempted_trades))
        table.add_row("Last Trade", self.last_trade_info)

        # Recent trades table
        trade_table = Table(show_header=True, header_style="bold yellow", box=None)
        trade_table.add_column("Time", style="dim", width=14)
        trade_table.add_column("Mint", style="cyan", width=12)
        trade_table.add_column("Profit", style="green", width=10)
        trade_table.add_column("Size", style="white", width=12)
        trade_table.add_column("Status", style="bold", width=10)

        for t in list(self.trade_history)[-10:]:
            ts = t.get("ts", "?")
            mint = (t.get("mint", "?") or "?")[:8] + "..." if t.get("mint") and len(t.get("mint", "")) > 8 else t.get("mint", "?")
            profit = f"${t.get('profit', 0):.4f}"
            size = f"{t.get('size', 0):.2f} {t.get('asset', 'SOL')}"
            status = t.get("status", "?")
            status_style = "green" if status == "success" else ("red" if status == "failed" else "yellow")
            trade_table.add_row(ts, mint, profit, size, f"[{status_style}]{status}[/{status_style}]")

        if not self.trade_history:
            trade_table.add_row("—", "—", "—", "—", "—")

        from rich.layout import Layout
        from rich import box
        inner = Layout()
        inner.split_column(
            Layout(Panel(table, title="Summary", border_style="cyan"), size=6),
            Layout(Panel(trade_table, title="Recent Trades", border_style="yellow")),
        )
        return Panel(
            inner,
            title="[bold white]Step 5: Trade Activity",
            border_style="red",
        )

    def _uptime_str(self) -> str:
        elapsed = int(time.time() - self.startup_time)
        hours = elapsed // 3600
        minutes = (elapsed % 3600) // 60
        seconds = elapsed % 60
        if hours > 0:
            return f"{hours}h {minutes}m {seconds}s"
        return f"{minutes}m {seconds}s"

    def _build_layout(self) -> Layout:
        layout = self._make_layout()
        layout["step1"].update(self._step1_panel())
        layout["step2"].update(self._step2_panel())
        layout["step3"].update(self._step3_panel())
        layout["step4"].update(self._step4_panel())
        layout["step5"].update(self._step5_panel())
        return layout

    async def run(self) -> None:
        """Start the live terminal UI. Blocks until cancelled."""
        self._running = True
        with Live(self._build_layout(), refresh_per_second=4, screen=True) as live:
            self._live = live
            try:
                while self._running:
                    # Process any pending updates
                    try:
                        while True:
                            update = self.update_queue.get_nowait()
                            self._apply_update(update)
                    except asyncio.QueueEmpty:
                        pass

                    # Refresh display
                    live.update(self._build_layout())
                    await asyncio.sleep(0.25)
            except asyncio.CancelledError:
                pass

    def _apply_update(self, update: dict) -> None:
        """Apply an update dict to the UI state."""
        update_type = update.get("type")

        if update_type == "pool_counts":
            self.pumpswap_count = update.get("pumpswap", self.pumpswap_count)
            self.dlmm_count = update.get("dlmm", self.dlmm_count)
            self.damm_v2_count = update.get("damm_v2", self.damm_v2_count)

        elif update_type == "grpc_status":
            self.grpc_connected = update.get("connected", self.grpc_connected)
            progs = update.get("programs")
            if progs is not None:
                self.grpc_subscribed_programs = progs
            self.grpc_last_event_ago = update.get("last_event_ago", self.grpc_last_event_ago)

        elif update_type == "migration":
            self.total_migrations = update.get("total", self.total_migrations)
            self.migration_log_entries = update.get("log_entries", self.migration_log_entries)

        elif update_type == "meteora_pools":
            self.dlmm_pools_found = update.get("dlmm", self.dlmm_pools_found)
            self.damm_v2_pools_found = update.get("damm_v2", self.damm_v2_pools_found)
            self.meteora_log_entries = update.get("log_entries", self.meteora_log_entries)

        elif update_type == "trade":
            self.profitable_trades = update.get("profitable", self.profitable_trades)
            self.attempted_trades = update.get("attempted", self.attempted_trades)
            mint = update.get("mint", "?")
            profit = update.get("profit", 0)
            size = update.get("size", 0)
            asset = update.get("asset", "SOL")
            status = update.get("status", "pending")
            ts = update.get("ts", time.strftime("%H:%M:%S", time.localtime()))

            self.trade_history.append({
                "ts": ts,
                "mint": mint,
                "profit": profit,
                "size": size,
                "asset": asset,
                "status": status,
            })
            self.last_trade_info = f"${profit:.4f} ({size:.2f} {asset}) @ {ts} | Status: {status}"

    # ── Public update methods (called from daemon.py) ──────────────────
    async def update_pool_counts(self, pumpswap: int, dlmm: int, damm_v2: int) -> None:
        await self.update_queue.put({
            "type": "pool_counts",
            "pumpswap": pumpswap,
            "dlmm": dlmm,
            "damm_v2": damm_v2,
        })

    async def update_grpc_status(self, connected: bool, programs: list[str], last_event_ago: str = "N/A") -> None:
        await self.update_queue.put({
            "type": "grpc_status",
            "connected": connected,
            "programs": programs,
            "last_event_ago": last_event_ago,
        })

    async def update_migration(self, total: int, log_entries: int) -> None:
        await self.update_queue.put({
            "type": "migration",
            "total": total,
            "log_entries": log_entries,
        })

    async def update_meteora_pools(self, dlmm: int, damm_v2: int, log_entries: int) -> None:
        await self.update_queue.put({
            "type": "meteora_pools",
            "dlmm": dlmm,
            "damm_v2": damm_v2,
            "log_entries": log_entries,
        })

    async def update_trade(self, mint: str, profit: float, size: float, asset: str,
                           status: str, profitable: int, attempted: int) -> None:
        ts = time.strftime("%H:%M:%S", time.localtime())
        await self.update_queue.put({
            "type": "trade",
            "mint": mint,
            "profit": profit,
            "size": size,
            "asset": asset,
            "status": status,
            "profitable": profitable,
            "attempted": attempted,
            "ts": ts,
        })

    def stop(self) -> None:
        self._running = False
