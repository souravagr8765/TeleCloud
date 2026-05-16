"""
main.py — Orchestrates the full backup pipeline.

Run order:
  1. Acquire a lockfile — abort if another instance is already running.
  2. Initialise the Database Bridge (connects to all DBs).
  3. Initialise the local SQLite manifest (CREATE TABLE IF NOT EXISTS).
  4. Scan watched folders → list of FileRecords that need uploading.
  5. Upload each FileRecord to Telegram (encrypt → send → record).
  6. Release the lock and print a final summary.

Designed to be called by cron:
    */30 * * * * /usr/bin/python3 /path/to/telegram-backup/main.py

Exit codes:
    0 — completed successfully (even if some individual files failed)
    1 — startup error (config, lockfile, DB init)
    2 — unexpected fatal exception during pipeline
"""

import os
import sys
import time
import fcntl
import traceback

import manifest
import scanner
import uploader
from db_bridge import DatabaseBridge
from config import CFG   # imported last — exits early if config is invalid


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
    print(f"\n{line}")
    print(f"  {title}")
    print(line)


# ── Pipeline ──────────────────────────────────────────────────────────────────

def run() -> int:
    """
    Execute the full pipeline. Returns an exit code (0 = ok, 2 = fatal).
    """
    wall_start = time.monotonic()

    _print_banner(f"telegram-backup  —  device: {CFG['device_id']}")
    print(f"[main] Run started at {time.strftime('%Y-%m-%d %H:%M:%S')}")

    # ── Step 1: Initialise Database Bridge ─────────────────────────────────────
    print("\n[main] Step 1/4 — Initialising Database Bridge…")
    try:
        bridge = DatabaseBridge("config.yaml")
        manifest.set_bridge(bridge)
        manifest.init_db()
        print(f"[main] Database Bridge and Manifest ready.")
    except Exception as e:
        print(f"[main] FATAL: Could not initialise database bridge: {e}")
        traceback.print_exc()
        return 1

    # ── Step 2: scan ──────────────────────────────────────────────────────────
    print("\n[main] Step 2/4 — Scanning watched folders…")
    try:
        records = scanner.scan()
    except Exception as e:
        print(f"[main] FATAL: Scanner crashed: {e}")
        traceback.print_exc()
        return 2

    if not records:
        print("[main] Nothing to upload — all files are up to date.")
    else:
        print(f"[main] {len(records)} file(s) queued for upload.")

    # ── Step 3: upload ────────────────────────────────────────────────────────
    upload_summary = {"total": 0, "success": 0, "failed": 0, "failed_paths": []}

    if records:
        print("\n[main] Step 3/4 — Uploading to Telegram…")
        try:
            upload_summary = uploader.upload_all(records)
        except Exception as e:
            print(f"[main] FATAL: Uploader crashed: {e}")
            traceback.print_exc()
            return 2
    else:
        print("\n[main] Step 3/4 — Upload skipped (nothing to do).")

    # ── Step 4: Syncing ───────────────────────────────────────────────────────
    # The bridge handles initial sync on creation. 
    # Real-time writes are handled by manifest.upsert calling bridge.execute_on_all.
    print("\n[main] Step 4/4 — Real-time sync active (writes propagate to all providers).")

    # ── Final summary ─────────────────────────────────────────────────────────
    elapsed = time.monotonic() - wall_start
    _print_banner("Run complete")

    print(f"  Duration  : {_fmt_duration(elapsed)}")
    print(f"  Device    : {CFG['device_id']}")
    print()
    print(f"  Files scanned  : {upload_summary['total']}")
    print(f"  Uploaded ✓     : {upload_summary['success']}")
    print(f"  Failed    ✗     : {upload_summary['failed']}")

    if upload_summary["failed_paths"]:
        print("\n  Failed files (will retry next run):")
        for path in upload_summary["failed_paths"]:
            print(f"    • {path}")

    print()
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
