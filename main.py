#!/home/sourav/Desktop/HDD/Projects/TeleCloud/.venv/bin/python3
"""
main.py — Orchestrates the full backup pipeline.

Run order:
  1. Acquire a lockfile — abort if another instance is already running.
  2. Initialise the Database Bridge (connects to all DBs).
  3. Initialise the local SQLite manifest (CREATE TABLE IF NOT EXISTS).
  4. Scan watched folders (background thread) while uploading (main thread).
  5. Release the lock and print a final summary.

Designed to be called by cron:
    */30 * * * * /usr/bin/python3 /path/to/telegram-backup/main.py

Exit codes:
    0 — completed successfully (even if some individual files failed)
    1 — startup error (config, lockfile, DB init)
    2 — unexpected fatal exception during pipeline
"""

from logger import logger
import os
import sys
import time
import fcntl
import traceback
import threading
import asyncio

import manifest
import scanner
import uploader
from db_bridge import DatabaseBridge
from config import CFG   # imported last — exits early if config is invalid

log = logger.getLogger("main")

# ── Lock file ─────────────────────────────────────────────────────────────────
_LOCK_PATH = os.path.expanduser("~/telecloud.lock")

class _Lock:
    """
    Non-blocking exclusive file lock using fcntl (Linux / Android / macOS).
    Used as a context manager — raises RuntimeError if already locked.
    """

    def __init__(self, path: str) -> None:
        self._path = path
        self._fh   = None

    def __enter__(self) -> "_Lock":
        self._fh = open(self._path, "w")
        try:
            fcntl.flock(self._fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            self._fh.close()
            raise RuntimeError(
                f"Another instance is already running (lock: {self._path}). "
                "If you're sure no other instance is active, delete the lock file."
            )
        self._fh.write(str(os.getpid()))
        self._fh.flush()
        return self

    def __exit__(self, *_) -> None:
        if self._fh:
            fcntl.flock(self._fh, fcntl.LOCK_UN)
            self._fh.close()
            try:
                os.unlink(self._path)
            except OSError:
                pass


# ── Helpers ───────────────────────────────────────────────────────────────────

def _fmt_duration(seconds: float) -> str:
    """Human-readable duration: '2m 14s' or '38s'."""
    m, s = divmod(int(seconds), 60)
    return f"{m}m {s}s" if m else f"{s}s"


def _print_banner(title: str) -> None:
    line = "─" * 60
    log.info(f"\n{line}")
    log.info(f"  {title}")
    log.info(line)


# ── Pipeline ──────────────────────────────────────────────────────────────────

def run() -> int:
    """
    Execute the full pipeline. Returns an exit code (0 = ok, 2 = fatal).
    """
    wall_start = time.monotonic()

    _print_banner(f"telegram-backup  —  device: {CFG['device_id']}")
    log.info(f"Run started at {time.strftime('%Y-%m-%d %H:%M:%S')}")

    # ── Step 1: Initialise Database Bridge ─────────────────────────────────────
    log.info("Step 1/4 — Initialising Database Bridge…")
    try:
        bridge = DatabaseBridge("config.yaml")
        manifest.set_bridge(bridge)
        manifest.init_db()
        log.info(f"Database Bridge and Manifest ready.")
    except Exception as e:
        log.error(f"FATAL: Could not initialise database bridge: {e}")
        return 1

    scan_complete_event = threading.Event()
    queued_count_container = [0]  # Use a list to store the result from the thread

    def scanner_worker():
        log.info("Step 2/4 — Scanning watched folders (Background Thread)…")
        try:
            queued_count_container[0] = scanner.scan()
        except Exception as e:
            log.error(f"FATAL: Scanner crashed: {e}")
        finally:
            scan_complete_event.set()

    # ── Step 2 & 3: Scan and Upload concurrently ──────────────────────────────
    log.info("Step 2 & 3 — Starting concurrent Scan and Upload…")
    
    scanner_thread = threading.Thread(target=scanner_worker, daemon=True)
    scanner_thread.start()

    upload_summary = {"total": 0, "success": 0, "failed": 0, "failed_paths": []}
    try:
        # Run the continuous uploader in the main thread's asyncio loop
        upload_summary = asyncio.run(uploader.upload_continuous(scan_complete_event))
    except Exception as e:
        log.error(f"FATAL: Uploader crashed: {e}")
        return 2

    # Wait for scanner thread to definitely finish
    scanner_thread.join()
    queued_count = queued_count_container[0]

    # ── Step 4: Syncing ───────────────────────────────────────────────────────
    log.info("Step 4/4 — Pipeline complete.")

    # ── Final summary ─────────────────────────────────────────────────────────
    elapsed = time.monotonic() - wall_start
    _print_banner("Run complete")

    log.info(f"  Duration  : {_fmt_duration(elapsed)}")
    log.info(f"  Device    : {CFG['device_id']}")
    log.info("")
    log.info(f"  Newly Queued   : {queued_count}")
    log.info(f"  Files uploaded : {upload_summary['success']}")
    log.info(f"  Failed ✗       : {upload_summary['failed']}")

    if upload_summary["failed_paths"]:
        log.info("  Failed files (will retry next run):")
        for path in upload_summary["failed_paths"]:
            log.info(f"    • {path}")

    log.info("")
    return 0


# ── Entry point ───────────────────────────────────────────────────────────────

def main() -> None:
    try:
        with _Lock(_LOCK_PATH):
            exit_code = run()
    except RuntimeError as e:
        # Lock contention — another instance is running
        print(f"[main] ABORT: {e}")
        sys.exit(1)
    except KeyboardInterrupt:
        print("\n[main] Interrupted by user.")
        sys.exit(1)
    except Exception as e:
        print(f"[main] FATAL: Unexpected error: {e}")
        traceback.print_exc()
        sys.exit(2)

    sys.exit(exit_code)


if __name__ == "__main__":
    main()
