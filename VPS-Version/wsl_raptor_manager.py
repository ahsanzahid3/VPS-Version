"""
wsl_raptor_manager.py — Manages the Raptor DEX Aggregator process in WSL.

Spawns Raptor as a WSL subprocess, monitors its health via HTTP ping, and
cleans up on shutdown. Raptor replaces the entire custom trade execution
pipeline (dex_router.py, unified_*.py, bridge_daemon.mjs, Jito sender).

Raptor binary location (WSL): /home/ahsan/raptor
API listens on:               http://localhost:8080 (WSL -> Windows bridge)
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
import threading
import shlex
import socket
import urllib.request
import urllib.error

# ── Config ────────────────────────────────────────────────────────────
RAPTOR_WSL_PATH = "/home/ahsan/raptor"
RAPTOR_BIND = "0.0.0.0:8080"
RAPTOR_HTTP_URL = "http://localhost:8080"
HEALTH_CHECK_URL = f"{RAPTOR_HTTP_URL}/v0/healthy"  # may differ; fallback to /quote

RAPTOR_STARTUP_TIMEOUT_SEC = 30   # max time to wait for HTTP 200
RAPTOR_HEALTH_POLL_SEC = 0.25    # how often to poll during startup
RAPTOR_CRASH_RESTART_DELAY = 5   # seconds before restarting a crashed instance

# ── State ─────────────────────────────────────────────────────────────
_proc: subprocess.Popen | None = None
_monitor_thread: threading.Thread | None = None
_stop_event = threading.Event()
_lock = threading.Lock()


def _build_env_kv() -> tuple[list[str], dict[str, str]]:
    """Build (env_var_args, extra_env) for Raptor.

    WSL does NOT reliably forward Windows environment variables to the Linux
    binary when using subprocess.Popen(env=...). Using the full env= replacement
    can break WSL's internal PATH resolution. Instead we pass environment
    variables explicitly on the command line via:

        wsl env RPC_URL=x YELLOWSTONE_ENDPOINT=y /home/ahsan/raptor

    Returns:
        env_args: list of "KEY=VALUE" strings for the `wsl env ...` prefix
        extra_env: env dict for subprocess's `env=` *system* variables (like PATH)
    """
    from dex_common import EDGE_RPC_URL

    rpc_url = os.environ.get("RPC_URL") or EDGE_RPC_URL
    yellowstone = os.environ.get("YELLOWSTONE_ENDPOINT", "http://grpc-fra1-burst.erpc.global")
    yellowstone_token = os.environ.get("YELLOWSTONE_TOKEN", "")
    include_dexes = os.environ.get("INCLUDE_DEXES", "raydium,meteora,pumpfun")

    kv = {
        "RPC_URL": rpc_url,
        "YELLOWSTONE_ENDPOINT": yellowstone,
        "YELLOWSTONE_TOKEN": yellowstone_token,
        "BIND_ADDR": RAPTOR_BIND,
        "INCLUDE_DEXES": include_dexes,
        "LOW_MEMORY_MODE": "true",
        "ENABLE_YELLOWSTONE_JET": "true",
        "ENABLE_WEBSOCKET": "false",
        "SKIP_POOL_INDEXER_WAIT": "true",
    }

    # Build the command-line env args (passed via `wsl env K=V K2=V2 ...`)
    env_args = []
    safe_env = os.environ.copy()
    for k, v in kv.items():
        escaped = v.replace("'", "'\\''")  # shell-safe single-quote escape
        env_args.append(f"{k}={shlex.quote(v)}")
        safe_env[k] = v

    return env_args, safe_env


def _is_healthy() -> bool:
    """Ping Raptor's health endpoint. Returns True if it responds."""
    try:
        req = urllib.request.Request(HEALTH_CHECK_URL, method="GET")
        with urllib.request.urlopen(req, timeout=2) as resp:
            return resp.status == 200
    except Exception:
        pass
    # Fallback: try the /quote endpoint with a minimal request
    try:
        req = urllib.request.Request(
            f"{RAPTOR_HTTP_URL}/quote",
            method="GET",
        )
        with urllib.request.urlopen(req, timeout=2) as resp:
            return resp.status < 500
    except urllib.error.HTTPError as e:
        # 4xx means server is alive but request was bad — that's healthy
        return 400 <= e.code < 500
    except Exception:
        return False


def _force_kill_port(port: int):
    """Kill any process holding the given TCP port. Uses `netstat` on
    the Windows host to find which PID owns the port, then kills it.
    This prevents stale Raptor processes from previous sessions
    blocking the new one from binding."""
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
                        print(f"[RaptorManager] Killed stale process PID {pid} on port {port}")
                    except Exception:
                        pass
    except Exception:
        pass


def start() -> bool:
    """Start Raptor in WSL as a background subprocess. Blocks until the
    HTTP API is responding or the timeout expires.

    Returns True if the API became responsive within the timeout,
    False otherwise.
    """
    global _proc

    with _lock:
        if _proc is not None and _proc.poll() is None:
            print("[RaptorManager] Raptor is already running.")
            return True

        # Kill any stale process on port 8080 (WSL or Windows-bridged)
        _force_kill_port(8080)

        env_args, safe_env = _build_env_kv()

        print(f"[RaptorManager] Starting Raptor in WSL...")
        print(f"[RaptorManager]   RPC_URL: {safe_env['RPC_URL'][:50]}...")
        print(f"[RaptorManager]   YELLOWSTONE_ENDPOINT: {safe_env['YELLOWSTONE_ENDPOINT']}")
        print(f"[RaptorManager]   DEXes: {safe_env['INCLUDE_DEXES']}")

        # Use `wsl env K=V K2=V2 /cmd` to pass env vars through WSL
        # This is more reliable than Popen's env= parameter which can
        # break WSL's internal PATH resolution.
        wsl_cmd = ["wsl"] + env_args + [RAPTOR_WSL_PATH,
                                          "--low-memory",
                                          "--skip-pool-indexer-wait",
                                          "--enable-yellowstone-jet"]

        try:
            _proc = subprocess.Popen(
                wsl_cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            )
        except FileNotFoundError:
            print("[RaptorManager] ERROR: 'wsl' not found. Is WSL installed?")
            return False
        except Exception as e:
            print(f"[RaptorManager] ERROR: Could not start Raptor: {e}")
            _proc = None
            return False

    # Poll for readiness
    deadline = time.time() + RAPTOR_STARTUP_TIMEOUT_SEC
    while time.time() < deadline:
        if _proc.poll() is not None:
            print(f"[RaptorManager] Raptor exited prematurely (code {_proc.returncode}).")
            # Read tail of output for diagnostics
            _print_latest_logs()
            _proc = None
            return False
        if _is_healthy():
            print(f"[RaptorManager] Raptor is ready at {RAPTOR_HTTP_URL}")
            _start_monitor()
            return True
        time.sleep(RAPTOR_HEALTH_POLL_SEC)

    print(f"[RaptorManager] Raptor did not become ready within {RAPTOR_STARTUP_TIMEOUT_SEC}s.")
    _print_latest_logs()
    stop()
    return False


def _print_latest_logs():
    """Print the last few lines of Raptor's stdout for diagnostics."""
    if _proc is None or _proc.stdout is None:
        return
    try:
        lines = _proc.stdout.readlines()
        for line in lines[-15:]:
            print(f"  [Raptor stderr] {line.rstrip()}")
    except Exception:
        pass


def _monitor_loop():
    """Background thread: periodically check if Raptor is still alive.
    If it crashed, attempt a restart (up to 3 times)."""
    global _proc
    max_restarts = 3
    restart_count = 0

    while not _stop_event.is_set():
        time.sleep(5)
        with _lock:
            if _proc is None:
                continue
            retcode = _proc.poll()
            if retcode is not None:  # crashed
                print(f"[RaptorManager] Raptor exited with code {retcode}.")
                _print_latest_logs()
                if restart_count < max_restarts:
                    restart_count += 1
                    print(f"[RaptorManager] Restart attempt {restart_count}/{max_restarts} in {RAPTOR_CRASH_RESTART_DELAY}s...")
                    _proc = None
                    # Spawn restart in a new thread to avoid blocking
                    threading.Thread(target=start, daemon=True).start()
                else:
                    print(f"[RaptorManager] Max restarts ({max_restarts}) reached. Giving up.")
                continue

        # Check HTTP health
        if not _is_healthy():
            # Could be a transient blip — just warn, don't restart
            pass


def _start_monitor():
    global _monitor_thread
    _stop_event.clear()
    _monitor_thread = threading.Thread(target=_monitor_loop, daemon=True)
    _monitor_thread.start()


def stop():
    """Gracefully stop Raptor."""
    _stop_event.set()
    with _lock:
        if _proc is not None and _proc.poll() is None:
            print("[RaptorManager] Stopping Raptor...")
            _proc.terminate()
            try:
                _proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                _proc.kill()
                _proc.wait(timeout=5)
            print("[RaptorManager] Raptor stopped.")
        _proc = None


def is_running() -> bool:
    """Check if Raptor process is alive based on PID + HTTP health."""
    with _lock:
        if _proc is None:
            return False
        if _proc.poll() is not None:
            return False
    return _is_healthy()
