"""
scanner.py — Walks watched folders and returns files that need uploading.

Decision pipeline for each file (cheapest checks first):
  1. Stat check  — skip if size AND mtime match the manifest row exactly.
  2. Hash check  — skip if sha256 matches ANY row in the manifest
                   (catches renames / moves across devices).
  3. Queue       — file is new or genuinely changed; hand it to the uploader.

Returns a list of FileRecord namedtuples ready for uploader.py to consume.
Nothing is written to the manifest here — that's the uploader's job after
a successful Telegram send.
"""

import os
import time
from dataclasses import dataclass
from typing import Generator

import manifest
from config import CFG


# ── Data contract ─────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class FileRecord:
    """Everything the uploader needs to know about a file to be uploaded."""
    file_path: str      # absolute path on this device
    device_id: str      # from CFG["device_id"]
    size: int           # bytes
    mtime: float        # last-modified epoch (from os.stat)
    sha256: str         # hex digest — computed by scanner before queuing


# ── Internal helpers ──────────────────────────────────────────────────────────

def _iter_files(folder: str) -> Generator[str, None, None]:
    """
    Recursively yield absolute paths of regular files under *folder*.
    Silently skips:
      - Symlinks (following them risks loops and out-of-scope files)
      - Paths that raise PermissionError / OSError during walk
    """
    try:
        for dirpath, dirnames, filenames in os.walk(folder, followlinks=False):
            # Skip hidden directories in-place (modifies list to prune walk)
            dirnames[:] = [d for d in dirnames if not d.startswith(".")]
            for fname in filenames:
                if fname.startswith("."):
                    continue                     # skip hidden files
                full = os.path.join(dirpath, fname)
                if os.path.islink(full):
                    continue                     # skip symlinks
                yield full
    except (PermissionError, OSError) as e:
        print(f"[scanner] WARNING: Cannot walk {folder}: {e}")


def _stat(file_path: str) -> os.stat_result | None:
    """Return os.stat result or None if the file is unreadable."""
    try:
        return os.stat(file_path)
    except (PermissionError, OSError) as e:
        print(f"[scanner] WARNING: Cannot stat {file_path}: {e}")
        return None


def _needs_upload(file_path: str, st: os.stat_result, device_id: str) -> tuple[bool, str | None]:
    """
    Apply the 3-stage decision pipeline.

    Returns (should_upload: bool, sha256: str | None).
    sha256 is only computed (and returned) when we reach stage 2.
    If we short-circuit at stage 1 (no change), sha256 is None.
    """
    size  = st.st_size
    mtime = st.st_mtime

    # ── Stage 1: stat check (free — no I/O on file contents) ─────────────────
    row = manifest.get_by_path(file_path, device_id)
    if row and row["size"] == size and abs(row["mtime"] - mtime) < 0.01:
        # Size and mtime both match — file hasn't changed on this device.
        return False, None

    # ── Stage 1.5: queue check (free — prevents re-hashing queued files) ─────
    q_row = manifest.get_queued_by_path(file_path, device_id)
    if q_row and q_row["size"] == size and abs(q_row["mtime"] - mtime) < 0.01:
        # Already in queue with same size and mtime, no need to hash or queue again
        return False, None

    # ── Stage 2: hash check (reads the file — only runs if stat differs) ─────
    sha256 = manifest.compute_sha256(file_path)
    if sha256 is None:
        # Couldn't read the file (permissions, deleted mid-scan, etc.)
        return False, None

    if manifest.get_by_sha256(sha256):
        # Identical content already uploaded by some device — skip.
        # This catches renames, moves, and cross-device duplicates.
        # We append the new path to the existing manifest record.
        manifest.append_duplicate_path(sha256, file_path)
        return False, sha256

    # ── Stage 3: queue it ─────────────────────────────────────────────────────
    return True, sha256


# ── Public API ────────────────────────────────────────────────────────────────

def scan() -> int:
    """
    Walk every folder in CFG["watched_folders"] and enqueue files that
    need to be uploaded into the manifest's upload_queue.

    Returns the number of files newly queued.
    """
    device_id = CFG["device_id"]

    skipped_stat    = 0   # unchanged by stat
    skipped_hash    = 0   # duplicate content
    skipped_error   = 0   # unreadable files
    queued          = 0

    t0 = time.monotonic()

    for folder in CFG["watched_folders"]:
        if not os.path.exists(folder):
            print(f"[scanner] WARNING: Skipping non-existent folder: {folder}")
            continue

        print(f"[scanner] Scanning: {folder}")

        for file_path in _iter_files(folder):
            st = _stat(file_path)
            if st is None:
                skipped_error += 1
                continue

            should_upload, sha256 = _needs_upload(file_path, st, device_id)

            if not should_upload:
                if sha256 is not None:
                    print(f"[scanner] Skipping duplicate: {file_path}")
                    skipped_hash += 1   # hash was computed → duplicate
                else:
                    skipped_stat += 1   # stat match → unchanged
                continue

            print(f"[scanner] Queuing: {file_path}")
            manifest.enqueue_file(
                file_path = file_path,
                device_id = device_id,
                size      = st.st_size,
                mtime     = st.st_mtime,
                sha256    = sha256,
            )
            queued += 1

    elapsed = time.monotonic() - t0

    print(
        f"[scanner] Done in {elapsed:.1f}s — "
        f"queued={queued}, "
        f"skipped_unchanged={skipped_stat}, "
        f"skipped_duplicate={skipped_hash}, "
        f"skipped_error={skipped_error}"
    )

    return queued