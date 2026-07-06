# VPS Arbitrage Daemon — Linux Edition

Single-process arbitrage bot for Pump.fun → PumpSwap → Meteora pools.

## Architecture

```
                          ┌──────────────────────────────┐
                          │      daemon.py (main)        │
                          │                              │
  ┌───────────────────┐   │  ┌────────────────────────┐  │
  │  Yellowstone gRPC  │───┼─▶│  Migration Detection   │  │
  │  (grpc_client.py)  │   │  │  Pool Tracking         │  │
  │                    │   │  │  Real-time Events      │  │
  │  • Pump.fun        │   │  └────────────────────────┘  │
  │  • PumpSwap        │   │           │                  │
  │  • Meteora DLMM    │   │           ▼                  │
  │  • Meteora DAMM V2 │   │  ┌────────────────────────┐  │
  └───────────────────┘   │  │  State Manager         │  │
                          │  │  (JSON files on disk)   │  │
  ┌───────────────────┐   │  └────────────────────────┘  │
  │  Binance WebSocket │───┼─▶  SOL Price Feed          │
  │  (sol_price.py)    │   │           │                  │
  └───────────────────┘   │           ▼                  │
                          │  ┌────────────────────────┐  │
                          │  │  Arbitrage Scanner     │  │
                          │  │  (no sleep, <1ms loop)  │  │
                          │  └────────────────────────┘  │
                          │           │                  │
                          │           ▼                  │
                          │  ┌────────────────────────┐  │
                          │  │  Raptor Binary         │  │
                          │  │  (HTTP :8080)          │  │
                          │  │  Route finding         │  │
                          │  │  JupLend Flash Loan    │  │
                          │  │  Jet TPU Submission    │  │
                          │  └────────────────────────┘  │
                          │           │                  │
                          │           ▼                  │
                          │  ┌────────────────────────┐  │
                          │  │  Terminal UI (rich)    │  │
                          │  │  5-step live dashboard │  │
                          │  └────────────────────────┘  │
                          └──────────────────────────────┘
```

## How It Works

### Step 1: RPC Refresh (Startup)
- Loads all previously known PumpSwap, DLMM, and DAMM V2 pools from JSON
- Fetches current reserves/prices via RPC `getMultipleAccounts`
- Updates JSON state files with latest data

### Step 2: gRPC Subscription
- Connects to Yellowstone-compatible gRPC endpoint
- Subscribes to transactions for:
  - **Pump.fun** — monitors `migrate`/`migrate_v2` instructions
  - **Meteora DLMM** — monitors pool creation + swap events
  - **Meteora DAMM V2** — monitors pool creation + swap events
- Subscribes to accounts for:
  - **PumpSwap** — vault balances for tracked pools (real-time reserve updates)

### Step 3: Migration Detection
- gRPC intercepts Pump.fun `migrate`/`migrate_v2` instructions
- Extracts mint address, derives PumpSwap pool PDA
- Verifies pool via RPC, decodes reserves, appends to state
- Logs to `pumpswap_migration_log.json`

### Step 4: Pool Detection
- gRPC intercepts Meteora `initialize_lb_pair*` (DLMM) and `initialize_pool*` (DAMM V2) events
- If either token mint matches a tracked Pump.fun token:
  - Pool data decoded, price computed
  - Appended to `meteora_dlmm_pools.json` or `meteora_damm_v2_pools.json`
  - Logged to `meteora_pool_log.json`

### Step 5: Arbitrage Execution
- Continuous scan (no sleep — pure asyncio, <1ms loop)
- For every token with both a PumpSwap and Meteora pool:
  1. Compute real-time price on both pools
  2. Apply all fees (JupLend 0.05%, PumpSwap 1.25%, Meteora fees, tx fees, Raptor fee)
  3. Ternary search for optimal entry size
  4. If net profit ≥ $0.01 → send to Raptor Binary
- **Priority:** always executes the most profitable trade across all pairs
- **Atomic transactions:** Raptor handles flash loan → swap → repay atomically

## Fee Structure

| Fee | Rate | Paid By |
|-----|------|---------|
| JupLend Flash Loan | 0.05% | Borrow amount |
| PumpSwap Fee | 1.25% | Swap input |
| Meteora DLMM | Per-pool (base + variable) | Swap input |
| Meteora DAMM V2 | Per-pool (base + dynamic) | Swap input |
| Transaction Fee | ~0.000015 SOL | Per transaction |
| Raptor Fee | Configurable (taken from output) | Swap output |

**Threshold:** Net profit ≥ $0.01 after ALL fees.

## JSON State Files

| File | Schema | Purpose |
|------|--------|---------|
| `pumpswap_pools.json` | `{updated_at, pools: {addr: {mint, reserves, price, ...}}}` | Current PumpSwap pool state |
| `meteora_dlmm_pools.json` | Same pattern | Current DLMM pool state |
| `meteora_damm_v2_pools.json` | Same pattern | Current DAMM V2 pool state |
| `pumpswap_migration_log.json` | `{entries: [{signature, mint, migration_type, detected_ms, ...}]}` | Migration history |
| `meteora_pool_log.json` | `{entries: [{mint, pool_type, pool_address, detected_ms, ...}]}` | Meteora pool detection history |
| `trade_log.json` | `{entries: [{mint, mode, profit, status, detected_ms, sent_ms, ...}]}` | Trade execution history |

## Files

```
VPS-Version/
├── daemon.py              # Main entrypoint (orchestrates everything)
├── grpc_client.py         # Yellowstone gRPC subscription manager
├── pool_decoder.py        # Pool state decoding (all 3 pool types)
├── state_manager.py       # JSON file persistence (async-safe)
├── sol_price.py           # Binance WebSocket SOL/USDT feed
├── arbitrage_scanner.py   # Opportunity detection + profit math
├── executor.py            # Trade execution via Raptor Binary
├── raptor_client.py       # Raptor HTTP API client
├── terminal_ui.py         # Rich terminal dashboard
│
├── anchor_borsh.py        # Generic Anchor IDL decoder
├── IDLs/                  # Anchor IDL definitions
├── proto/                 # Yellowstone gRPC proto definitions
│
├── .env                   # Configuration
├── deploy-linux.sh        # One-shot setup script
├── README-linux.md        # This file
│
├── pumpswap_pools.json    # Auto-generated state
├── meteora_dlmm_pools.json
├── meteora_damm_v2_pools.json
├── pumpswap_migration_log.json
├── meteora_pool_log.json
└── trade_log.json
```

## vs Original (Windows) Architecture

| Feature | Original (Windows) | New (Linux VPS) |
|---------|-------------------|-----------------|
| Processes | 6 (gRPC + Raptor WSL + Runner + Executor + Compute + UI) | 2 (daemon + Raptor binary) |
| Inter-process comms | WebSocket bridges (4 WS ports) | Direct asyncio queues |
| Migration detection | PumpPortal WebSocket (3rd party) | gRPC native (Pump.fun program) |
| Pool tracking | HTTP polling (data API) | gRPC native events |
| Wallet/RPC | Helius.txt key rotation | Direct RPC single endpoint |
| Flash loan | Node.js subprocess | Raptor native |
| UI | HTML browser (serve.py) | Rich terminal (no browser) |
| Platform | Windows + WSL | Linux native |
| Scan loop | 1s sleep | No sleep (event-driven) |

## Quick Start

```bash
# 1. Setup
bash deploy-linux.sh

# 2. Edit configuration
nano .env          # Add wallet + RPC keys
export RPC_URL="https://..."
export YELLOWSTONE_ENDPOINT="..."
export YELLOWSTONE_TOKEN="..."   # if needed

# 3. Start Raptor (background)
./raptor --enable-yellowstone-jet &

# 4. Run daemon
source venv/bin/activate
python daemon.py
```

Ctrl+C to stop. Trades are logged to `trade_log.json` for post-hoc analysis.
