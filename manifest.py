"""
manifest.py — Local SQLite manifest wrapper.
Tracks all uploaded files. All other modules use this as the single
interface to the local DB — no raw SQL anywhere else.
"""

import os
import sqlite3
import hashlib
import time
from typing import Optional

from config import CFG


# ── Schema ───────────────────────────────────────────────────────────────────

_CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS manifest (
    file_path        TEXT    NOT NULL,
    device_id        TEXT    NOT NULL,
    size             INTEGER NOT NULL,
    mtime            REAL    NOT NULL,
    sha256           TEXT    NOT NULL,
    telegram_msg_id  INTEGER NOT NULL,
    uploaded_at      REAL    NOT NULL,
    PRIMARY KEY (file_path, device_id)
);
"""

# Index on sha256 for fast deduplication checks across devices
_CREATE_INDEX = """
CREATE INDEX IF NOT EXISTS idx_sha256 ON manifest (sha256);
"""


# ── Connection ────────────────────────────────────────────────────────────────

def _connect() -> sqlite3.Connection:
    con = sqlite3.connect(CFG["db_local_path"])
    con.row_factory = sqlite3.Row       # rows accessible as dicts
    con.execute("PRAGMA journal_mode=WAL")  # safe for concurrent reads
    return con


def init_db() -> None:
    """Create tables and indexes if they don't exist yet. Call once at startup."""
    with _connect() as con:
        con.execute(_CREATE_TABLE)
        con.execute(_CREATE_INDEX)


# ── Row helpers ───────────────────────────────────────────────────────────────

def _row_to_dict(row: sqlite3.Row) -> dict:
    return dict(row) if row else None


# ── Read operations ───────────────────────────────────────────────────────────

def get_by_path(file_path: str, device_id: str) -> Optional[dict]:
    """
    Fetch the manifest row for a specific file on a specific device.
    Returns dict or None if not found.
    Used by scanner to check mtime+size before hashing.
    """
    with _connect() as con:
        row = con.execute(
            "SELECT * FROM manifest WHERE file_path = ? AND device_id = ?",
            (file_path, device_id)
        ).fetchone()
    return _row_to_dict(row)


def get_by_sha256(sha256: str) -> Optional[dict]:
    """
    Check if a file with this hash was already uploaded by ANY device.
    Returns dict or None. Used for cross-device deduplication.
    """
    with _connect() as con:
        row = con.execute(
            "SELECT * FROM manifest WHERE sha256 = ?",
            (sha256,)
        ).fetchone()
    return _row_to_dict(row)


def get_row_count() -> int:
    """Total number of rows in the manifest. Used by db_sync for comparison."""
    with _connect() as con:
        count = con.execute("SELECT COUNT(*) FROM manifest").fetchone()[0]
    return count


def get_last_row() -> Optional[dict]:
    """
    Fetch the most recently uploaded row (by uploaded_at).
    Used by db_sync as a spot-check / integrity anchor.
    """
    with _connect() as con:
        row = con.execute(
            "SELECT * FROM manifest ORDER BY uploaded_at DESC LIMIT 1"
        ).fetchone()
    return _row_to_dict(row)


def get_all_rows() -> list[dict]:
    """
    Fetch every row ordered by uploaded_at ASC.
    Used by db_sync when a full re-download or push is needed.
    """
    with _connect() as con:
        rows = con.execute(
            "SELECT * FROM manifest ORDER BY uploaded_at ASC"
        ).fetchall()
    return [dict(r) for r in rows]


def get_rows_after(uploaded_at: float) -> list[dict]:
    """
    Fetch rows uploaded after a given timestamp.
    Used by db_sync to push local-only rows to online DBs.
    """
    with _connect() as con:
        rows = con.execute(
            "SELECT * FROM manifest WHERE uploaded_at > ? ORDER BY uploaded_at ASC",
            (uploaded_at,)
        ).fetchall()
    return [dict(r) for r in rows]


# ── Write operations ──────────────────────────────────────────────────────────

def upsert(
    file_path: str,
    device_id: str,
    size: int,
    mtime: float,
    sha256: str,
    telegram_msg_id: int,
) -> None:
    """
    Insert a new row or overwrite the existing one for this (file_path, device_id).
    Called after every successful upload.
    """
    uploaded_at = time.time()
    with _connect() as con:
        con.execute(
            """
            INSERT INTO manifest
                (file_path, device_id, size, mtime, sha256, telegram_msg_id, uploaded_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(file_path, device_id) DO UPDATE SET
                size            = excluded.size,
                mtime           = excluded.mtime,
                sha256          = excluded.sha256,
                telegram_msg_id = excluded.telegram_msg_id,
                uploaded_at     = excluded.uploaded_at
            """,
            (file_path, device_id, size, mtime, sha256, telegram_msg_id, uploaded_at)
        )


def insert_row(row: dict) -> None:
    """
    Insert a raw row dict (e.g. received from online DB during sync).
    Skips if the exact (file_path, device_id) already exists locally.
    """
    with _connect() as con:
        con.execute(
            """
            INSERT OR IGNORE INTO manifest
                (file_path, device_id, size, mtime, sha256, telegram_msg_id, uploaded_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                row["file_path"],
                row["device_id"],
                row["size"],
                row["mtime"],
                row["sha256"],
                row["telegram_msg_id"],
                row["uploaded_at"],
            )
        )


def drop_and_recreate() -> None:
    """
    Wipe the local manifest entirely and recreate empty tables.
    Called by db_sync when a full re-download from online is needed.
    """
    with _connect() as con:
        con.execute("DROP TABLE IF EXISTS manifest")
        con.execute(_CREATE_TABLE)
        con.execute(_CREATE_INDEX)


# ── Checksum utility (used by scanner) ───────────────────────────────────────

def compute_sha256(file_path: str) -> Optional[str]:
    """
    Compute SHA-256 of a file. Reads in 64KB chunks to keep memory low.
    Returns hex string or None if the file can't be read.
    """
    h = hashlib.sha256()
    try:
        with open(file_path, "rb") as f:
            while chunk := f.read(65536):
                h.update(chunk)
        return h.hexdigest()
    except (OSError, PermissionError) as e:
        print(f"[manifest] WARNING: Could not hash {file_path}: {e}")
        return None