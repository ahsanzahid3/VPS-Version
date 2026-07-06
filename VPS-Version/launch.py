"""
launch.py -- unified launcher for the ArbBot-New arbitrage bot.

Starts, in order:
  1. The gRPC Stream    - Trade-Execution/grpc_stream_daemon.py    ws://127.0.0.1:8790
                           (Python process: holds the eRPC gRPC connection, decodes
                           DLMM/DAMM V2 pool creation + live tx events, and streams
                           PumpSwap account pushes -- see that file's docstring.
                           Formerly a Node/ESM script, grpc_stream_daemon.mjs -
                           rewritten to Python; that file is kept in the tree for
                           reference but is no longer started here.)
  2. Raptor DEX Aggregator                              http://localhost:8080
       (via wsl_raptor_manager -- starts the Raptor binary inside WSL.
        Raptor handles route finding across 23 DEXes, swap instruction building
        with tokenLedger, and transaction submission via Yellowstone Jet TPU.
        Replaces the old bridge_daemon.mjs, dex_router.py, all unified_*.py
        modules, and the Jito block engine.)
  3. The Runner         - Unified_Architecture.py (root)          ws://localhost:8765
                           (connects to the gRPC Stream above as a client)
  4. The Executioner    - Trade-Execution/ws_trade_engine.py       ws://localhost:8899
                           (receives trade commands from the browser, dispatches them
                           to Raptor in WSL for route solving + submission. No longer
                           contains custom pool math or Jito logic.)
  5. The Compute Layer  - Interface/compute_layer.py              ws://localhost:8877
                           (pre-computes accurate DLMM/DAMM V2 quotes, proxies feed)
  6. The Interface      - Interface/serve.py (static file server)  http://localhost:5500
     then opens it automatically in Chrome once the port is confirmed live
     (not after a guessed fixed delay).

The browser connects to the Compute Layer (ws://localhost:8877) instead of the
raw Feed (ws://localhost:8765). The compute layer transparently forwards all
feed messages and enriches them with accurate profitability data computed using
the correct pool math (bin-walking for DLMM, concentrated-liquidity for DAMM V2,
constant-product fallback for PumpSwap).

Each process gets its own console window (Windows) so their logs stay
separate and readable -- this just automates the "open 6 terminals, cd into
each, run one command" sequence from Interface/README.md into one entrypoint.
Nothing about how the six processes talk to each other changes; this file
only starts/stops them.

The gRPC Stream is started FIRST and given a moment to come up before the
Runner, since the Runner's PumpSwap-verification path (process_migration in
Unified_Architecture.py) prefers a live gRPC connection over its Helius RPC
fallback -- not required (the Runner reconnects to it forever regardless of
start order), just avoids every PumpSwap lookup in the first few seconds
falling through to the slower fallback path unnecessarily.

Raptor in WSL is started AFTER the gRPC Stream but BEFORE the Runner, because
Raptor also maintains a Yellowstone gRPC connection for its internal pool
indexer -- if the eRPC endpoint has connection limits, we want the daemon to
claim its slot first. The Runner doesn't depend on Raptor; the Executioner
does, so Raptor is given a moment to start before the Executioner is spawned.

Usage:
    python launch.py
    (or double-click launch.bat)

Ctrl+C in THIS window (or closing it) stops all child processes and
anything they spawned (Raptor in WSL is a child of wsl.exe, which is
tracked by PID -- the /T flag below ensures the entire process tree
including wsl.exe is killed on exit).
"""

import os
import platform
import socket
import subprocess
import sys
import time
import webbrowser

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
TRADE_EXEC_DIR = os.path.join(BASE_DIR, "Trade-Execution")
INTERFACE_DIR = os.path.join(BASE_DIR, "Interface")

RUNNER_SCRIPT = os.path.join(BASE_DIR, "Unified_Architecture.py")
EXECUTIONER_SCRIPT = os.path.join(TRADE_EXEC_DIR, "ws_trade_engine.py")
COMPUTE_LAYER_SCRIPT = os.path.join(INTERFACE_DIR, "compute_layer.py")
SERVE_SCRIPT = os.path.join(INTERFACE_DIR, "serve.py")
GRPC_STREAM_SCRIPT = os.path.join(TRADE_EXEC_DIR, "grpc_stream_daemon.py")

INTERFACE_HOST = "localhost"
INTERFACE_PORT = 5500
INTERFACE_URL = f"http://{INTERFACE_HOST}:{INTERFACE_PORT}"

# Add Trade-Execution to sys.path so launch.py can import
# wsl_raptor_manager (used for Raptor lifecycle) and any other
# sibling modules.
_TRADE_EXEC_DIR_IN_PATH = False
if TRADE_EXEC_DIR not in sys.path:
    sys.path.insert(0, TRADE_EXEC_DIR)
    _TRADE_EXEC_DIR_IN_PATH = True

GRPC_STREAM_HOST = "127.0.0.1"
GRPC_STREAM_PORT = 8790

RAPTOR_HOST = "localhost"
RAPTOR_PORT = 8080
RAPTOR_URL = f"http://{RAPTOR_HOST}:{RAPTOR_PORT}"

IS_WINDOWS = platform.system() == "Windows"

# On Windows, give each process its own console window so their prints stay
# legible instead of interleaving into one stream. This flag doesn't exist
# on other OSes - subprocesses there just share this terminal's stdout.
_POPEN_KW = {}
if IS_WINDOWS:
    _POPEN_KW["creationflags"] = subprocess.CREATE_NEW_CONSOLE

_PROCS = []  # list of [label, subprocess.Popen] - mutable entries, see main()


def _preflight():
    """Fail fast with a clear message instead of opening multiple consoles that
    then all immediately error for the same underlying reason."""
    problems = []
    if not os.path.isfile(os.path.join(BASE_DIR, "Helius.txt")):
        problems.append("Helius.txt not found in the project root - the Runner needs this to start.")
    if not os.path.isfile(RUNNER_SCRIPT):
        problems.append(f"Missing {RUNNER_SCRIPT}")
    if not os.path.isfile(EXECUTIONER_SCRIPT):
        problems.append(f"Missing {EXECUTIONER_SCRIPT}")
    if not os.path.isfile(SERVE_SCRIPT):
        problems.append(f"Missing {SERVE_SCRIPT}")
    if not os.path.isfile(COMPUTE_LAYER_SCRIPT):
        problems.append(f"Missing {COMPUTE_LAYER_SCRIPT}")
    if not os.path.isfile(GRPC_STREAM_SCRIPT):
        problems.append(f"Missing {GRPC_STREAM_SCRIPT}")
    missing_py_pkgs = []
    for pkg in ("grpc", "grpc_tools", "websockets", "base58"):
        try:
            __import__(pkg)
        except ImportError:
            missing_py_pkgs.append("grpcio-tools" if pkg == "grpc_tools" else ("grpcio" if pkg == "grpc" else pkg))
    if missing_py_pkgs:
        problems.append(
            "Missing Python package(s) required by the gRPC Stream "
            f"(grpc_stream_daemon.py): {', '.join(sorted(set(missing_py_pkgs)))}. "
            "Install with: pip install grpcio grpcio-tools websockets base58"
        )
    # Check WSL is available for Raptor
    if IS_WINDOWS:
        try:
            result = subprocess.run(
                ["wsl", "--status"],
                capture_output=True, text=True, timeout=10
            )
            if result.returncode != 0:
                problems.append(
                    "WSL is not available or not installed. "
                    "Raptor DEX Aggregator requires WSL to run.\n"
                    "  Install WSL: wsl --install\n"
                    "  Then install Raptor in WSL: see https://github.com/solanatracker/raptor-binary"
                )
        except FileNotFoundError:
            problems.append(
                "wsl.exe not found. Raptor DEX Aggregator requires WSL.\n"
                "  Install WSL: wsl --install"
            )
        except subprocess.TimeoutExpired:
            problems.append("wsl --status timed out. WSL may be unresponsive.")
    if problems:
        print("[Launcher] Cannot start - preflight check failed:")
        for p in problems:
            print(f"    - {p}")
        sys.exit(1)


def _spawn(label, script_path, cwd):
    print(f"[Launcher] Starting {label}...")
    print(f"           {script_path}")
    proc = subprocess.Popen([sys.executable, script_path], cwd=cwd, **_POPEN_KW)
    _PROCS.append([label, proc])
    return proc


def _port_open(host, port, timeout=0.5):
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _wait_for_port(host, port, label, max_wait_sec=20):
    print(f"[Launcher] Waiting for {label} on {host}:{port} ...")
    waited = 0.0
    while waited < max_wait_sec:
        if _port_open(host, port):
            print(f"[Launcher] {label} is up.")
            return True
        time.sleep(0.3)
        waited += 0.3
    print(f"[Launcher] WARNING: {label} did not respond on {host}:{port} within {max_wait_sec}s - "
          f"check its console window for errors. Continuing anyway.")
    return False


def _wait_for_raptor(max_wait_sec=40):
    """Ping Raptor's HTTP health endpoint until it responds."""
    import urllib.request
    import urllib.error

    print(f"[Launcher] Waiting for Raptor on {RAPTOR_URL} ...")
    waited = 0.0
    while waited < max_wait_sec:
        try:
            req = urllib.request.Request(f"{RAPTOR_URL}/quote", method="GET")
            with urllib.request.urlopen(req, timeout=2) as resp:
                if resp.status < 500:
                    print(f"[Launcher] Raptor is ready.")
                    return True
        except urllib.error.HTTPError as e:
            if 400 <= e.code < 500:
                print(f"[Launcher] Raptor is ready (HTTP {e.code}).")
                return True
        except Exception:
            pass
        time.sleep(0.25)
        waited += 0.25
    print(f"[Launcher] WARNING: Raptor did not respond within {max_wait_sec}s - "
          f"check the Raptor console for errors. Continuing anyway.")
    return False


def _start_raptor():
    """Start Raptor in WSL via wsl_raptor_manager and track the subprocess."""
    import wsl_raptor_manager as raptor_mgr

    print("[Launcher] Starting Raptor DEX Aggregator in WSL...")
    try:
        ok = raptor_mgr.start()
        if not ok:
            print("[Launcher] WARNING: Raptor did not become ready. The Executioner will not work.")
        return ok
    except Exception as e:
        print(f"[Launcher] ERROR starting Raptor: {e}")
        return False


def _stop_raptor():
    """Stop Raptor in WSL."""
    try:
        import wsl_raptor_manager as raptor_mgr
        raptor_mgr.stop()
    except Exception as e:
        print(f"[Launcher] Error stopping Raptor: {e}")


def _open_chrome(url):
    print(f"[Launcher] Opening {url} in Chrome...")
    chrome_candidates = []
    if IS_WINDOWS:
        chrome_candidates = [
            os.path.expandvars(r"%ProgramFiles%\Google\Chrome\Application\chrome.exe"),
            os.path.expandvars(r"%ProgramFiles(x86)%\Google\Chrome\Application\chrome.exe"),
            os.path.expandvars(r"%LocalAppData%\Google\Chrome\Application\chrome.exe"),
        ]
    for candidate in chrome_candidates:
        if candidate and os.path.isfile(candidate):
            subprocess.Popen([candidate, url])
            return
    try:
        webbrowser.get("chrome").open(url)
        return
    except webbrowser.Error:
        pass
    print("[Launcher] Chrome not found via known install paths or the browser "
          "registry - opening in the system default browser instead.")
    webbrowser.open(url)


def stop_all():
    print("\n[Launcher] Shutting down all processes...")

    # Stop Raptor first (before killing wsl.exe via taskkill)
    _stop_raptor()

    for label, proc in _PROCS:
        if proc.poll() is not None:
            continue  # already exited on its own
        print(f"[Launcher] Stopping {label} (pid {proc.pid})...")
        try:
            if IS_WINDOWS:
                # /T kills the whole process tree. Plain proc.terminate()
                # only signals the direct child - the Executioner used to
                # spawn bridge_daemon.mjs (a grandchild it spawned once it
                # was up) would have survived as an orphaned Node process.
                # Now that bridge_daemon.mjs is replaced by Raptor in WSL
                # (stopped above via _stop_raptor), /T ensures any remaining
                # wsl.exe or helper processes are cleaned up.
                subprocess.run(
                    ["taskkill", "/PID", str(proc.pid), "/T", "/F"],
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                )
            else:
                proc.terminate()
        except Exception as e:
            print(f"[Launcher] Could not stop {label} cleanly: {e}")

    time.sleep(1)
    for label, proc in _PROCS:
        alive = proc.poll() is None
        print(f"[Launcher]   {label}: {'still running (check manually)' if alive else 'stopped'}")


def main():
    print("=" * 60)
    print("  ArbBot-New unified launcher")
    print("  gRPC -> Raptor -> Runner -> Executioner -> Compute -> Interface (auto-opens in Chrome)")
    print("=" * 60)

    _preflight()

    try:
        # 1. gRPC Stream - holds the eRPC gRPC connection and decodes DLMM/
        #    DAMM V2/PumpSwap events (see grpc_stream_daemon.py's docstring).
        #    Started first, then given a moment to bind its local WebSocket
        #    server before the Runner starts trying to connect to it - not a
        #    hard dependency (the Runner reconnects forever either way), just
        #    avoids a burst of avoidable "not connected yet" fallbacks in the
        #    Runner's console in the first few seconds.
        _spawn("gRPC Stream (grpc_stream_daemon.py)", GRPC_STREAM_SCRIPT, TRADE_EXEC_DIR)
        _wait_for_port(GRPC_STREAM_HOST, GRPC_STREAM_PORT, "gRPC Stream", max_wait_sec=15)

        # 2. Raptor DEX Aggregator in WSL - replaces all custom pool math
        #    (unified_*.py), instruction building (bridge_daemon.mjs), and
        #    Jito submission. Started after the gRPC Stream claims its eRPC
        #    connection slot, and given up to 40s for its pool indexer to
        #    initialize. The Executioner will wait for it before dispatching
        #    trades.
        _start_raptor()
        _wait_for_raptor(max_wait_sec=40)

        # 3. Runner - reads Helius.txt from its own directory (BASE_DIR).
        #    Connects to gRPC Stream (port 8790) and PumpPortal for
        #    migration detection. Broadcasts pool state to Compute Layer.
        _spawn("Runner (Unified_Architecture.py)", RUNNER_SCRIPT, BASE_DIR)

        # 4. Executioner - receives trade commands from the browser UI,
        #    dispatches them to Raptor in WSL for route solving, instruction
        #    building, and Jet TPU submission. No custom pool math remains.
        _spawn("Executioner (ws_trade_engine.py)", EXECUTIONER_SCRIPT, TRADE_EXEC_DIR)

        # 5. Compute Layer - pre-computes accurate DLMM/DAMM V2 quotes.
        #    Starts after the Runner since it connects to ws://localhost:8765.
        #    It also forwards all feed messages to the browser on port 8877
        #    and enriches them with accurate profitability data.
        _spawn("Compute Layer (compute_layer.py)", COMPUTE_LAYER_SCRIPT, INTERFACE_DIR)

        # 6. Interface static file server, then open it in Chrome once the
        #    port confirms the server is actually accepting connections.
        _spawn("Interface (serve.py)", SERVE_SCRIPT, INTERFACE_DIR)
        _wait_for_port(INTERFACE_HOST, INTERFACE_PORT, "Interface")
        _open_chrome(INTERFACE_URL)

        print("\n[Launcher] All processes started:")
        print("[Launcher]   gRPC Stream: ws://127.0.0.1:8790")
        print("[Launcher]   Raptor:      http://localhost:8080 (in WSL)")
        print("[Launcher]   Feed:        ws://localhost:8765")
        print("[Launcher]   Exec:        ws://localhost:8899")
        print("[Launcher]   Quote:       ws://localhost:8877")
        print("[Launcher]   Interface:   http://localhost:5500")
        print("[Launcher] Press Ctrl+C in THIS window to stop everything.\n")

        # Watch for any child dying unexpectedly until the user Ctrl+C's
        # this window. Entries are [label, proc] lists (not tuples) so a
        # dead process can be flagged in place without mutating the list
        # itself while iterating over it.
        reported_dead = set()
        while True:
            time.sleep(1)
            for entry in _PROCS:
                label, proc = entry
                if label in reported_dead:
                    continue
                code = proc.poll()
                if code is not None:
                    print(f"[Launcher] WARNING: {label} exited early (code {code}). "
                          f"Check its console window for the error.")
                    reported_dead.add(label)
    except KeyboardInterrupt:
        pass
    finally:
        stop_all()


if __name__ == "__main__":
    main()
