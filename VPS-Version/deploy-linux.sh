#!/usr/bin/env bash
# deploy-linux.sh — One-shot setup for the VPS Arbitrage Daemon on Linux
set -euo pipefail

echo "=== VPS Arbitrage Daemon — Linux Setup ==="

# ── Python ──────────────────────────────────────────────────────────────
if ! command -v python3 &>/dev/null; then
    echo "Installing Python 3..."
    sudo apt-get update -qq && sudo apt-get install -y -qq python3 python3-pip python3-venv
fi

# ── Dependencies ────────────────────────────────────────────────────────
echo "Installing Python dependencies..."
python3 -m venv venv
source venv/bin/activate
pip install --quiet --upgrade pip
pip install --quiet \
    solders \
    base58 \
    websockets \
    protobuf \
    grpcio \
    grpcio-tools \
    rich \
    aiohttp \
    python-dotenv

# ── Raptor Binary ───────────────────────────────────────────────────────
if [ ! -f ./raptor ]; then
    echo "Downloading Raptor Binary..."
    curl -L -o raptor \
        https://github.com/solanatracker/raptor/releases/latest/download/raptor-linux-amd64
    chmod +x raptor
    echo "Raptor downloaded."
else
    echo "Raptor already present."
fi

# ── Environment ─────────────────────────────────────────────────────────
if [ ! -f .env ]; then
    echo "Creating .env from template..."
    cat > .env << 'ENVEOF'
WALLET_PRIVATE_KEY=""
WALLET_PUBLIC_KEY=""

SOLANA_RPC_URL="https://edge.erpc.global?api-key=YOUR_KEY"
YELLOWSTONE_GRPC_ENDPOINT="http://grpc-fra1-burst.erpc.global"
YELLOWSTONE_GRPC_TOKEN=""

PUMP_FUN_PROGRAM=6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P
PUMP_SWAP_PROGRAM=pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA
METEORA_DLMM_PROGRAM=LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo
METEORA_DAMM_PROGRAM=cpamdpZCGKUy5JxQXB4dcpGPiikHawvSWAd6mEn1sGG
ENVEOF
    echo "Edit .env with your RPC keys and wallet before running."
else
    echo ".env already exists."
fi

echo ""
echo "=== Setup Complete ==="
echo ""
echo "1. Edit .env with your RPC keys and wallet"
echo "2. Start Raptor:   ./raptor --enable-yellowstone-jet &"
echo "3. Run daemon:     source venv/bin/activate && python daemon.py"
echo ""
echo "Raptor env vars needed:"
echo "  export RPC_URL=<your-rpc>"
echo "  export YELLOWSTONE_ENDPOINT=<your-grpc>"
echo "  export YELLOWSTONE_TOKEN=<your-token>  (if required)"
