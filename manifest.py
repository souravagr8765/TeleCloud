"""
manifest.py — Local SQLite manifest wrapper.
Tracks all uploaded files. All other modules use this as the single
interface to the local DB — no raw SQL anywhere else.
"""

import hashlib
import time
from typing import Optional, Any

from sqlalchemy import text
from db_bridge import DatabaseBridge

# Global bridge instance, set by main.py
_BRIDGE: Optional[DatabaseBridge] = None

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
_CREATE_INDEX_SHA = """
CREATE INDEX IF NOT EXISTS idx_sha256 ON manifest (sha256);
"""

# Index on file_path for fast searching
_CREATE_INDEX_PATH = """
CREATE INDEX IF NOT EXISTS idx_file_path ON manifest (file_path);
"""


# ── Initialization ────────────────────────────────────────────────────────────

def set_bridge(bridge: DatabaseBridge) -> None:
    """Set the global database bridge instance."""
    global _BRIDGE
    _BRIDGE = bridge


def init_db() -> None:
    """Create tables and indexes if they don't exist yet. Call once at startup."""
    if not _BRIDGE:
        raise RuntimeError("Database bridge not initialized in manifest.py")

    # Initializing schema on all active databases
    _BRIDGE.execute_on_all(_CREATE_TABLE)
    _BRIDGE.execute_on_all(_CREATE_INDEX_SHA)
    _BRIDGE.execute_on_all(_CREATE_INDEX_PATH)


# ── Row helpers ───────────────────────────────────────────────────────────────

def _row_to_dict(row: Any) -> Optional[dict]:
    """Convert a SQLAlchemy Row to a dictionary."""
    if not row:
        return None
    # row._mapping provides a dict-like view of the row
    return dict(row._mapping)


# ── Read operations ───────────────────────────────────────────────────────────

def get_by_path(file_path: str, device_id: str) -> Optional[dict]:
    """
    Fetch the manifest row for a specific file on a specific device.
    Returns dict or None if not found.
    Used by scanner to check mtime+size before hashing.
    """
    if not _BRIDGE:
        return None

    query = "SELECT * FROM manifest WHERE file_path = :file_path AND device_id = :device_id"
    rows = _BRIDGE.query_local(query, {"file_path": file_path, "device_id": device_id})
    return _row_to_dict(rows[0]) if rows else None


def get_by_sha256(sha256: str) -> Optional[dict]:
    """
    Check if a file with this hash was already uploaded by ANY device.
    Returns dict or None. Used for cross-device deduplication.
    """
    if not _BRIDGE:
        return None

    query = "SELECT * FROM manifest WHERE sha256 = :sha256"
    rows = _BRIDGE.query_local(query, {"sha256": sha256})
    return _row_to_dict(rows[0]) if rows else None


def get_row_count() -> int:
    """Total number of rows in the manifest. Used for comparison."""
    if not _BRIDGE:
        return 0

    query = "SELECT COUNT(*) FROM manifest"
    rows = _BRIDGE.query_local(query)
    # The first column of the first row
    return rows[0][0] if rows else 0


def get_last_row() -> Optional[dict]:
    """
    Fetch the most recently uploaded row (by uploaded_at).
    """
    if not _BRIDGE:
        return None

    query = "SELECT * FROM manifest ORDER BY uploaded_at DESC LIMIT 1"
    rows = _BRIDGE.query_local(query)
    return _row_to_dict(rows[0]) if rows else None


def get_all_rows() -> list[dict]:
    """
    Fetch every row ordered by uploaded_at ASC.
    """
    if not _BRIDGE:
        return []

    query = "SELECT * FROM manifest ORDER BY uploaded_at ASC"
    rows = _BRIDGE.query_local(query)
    return [dict(r._mapping) for r in rows]


def get_rows_after(uploaded_at: float) -> list[dict]:
    """
    Fetch rows uploaded after a given timestamp.
    """
    if not _BRIDGE:
        return []

    query = "SELECT * FROM manifest WHERE uploaded_at > :uploaded_at ORDER BY uploaded_at ASC"
    rows = _BRIDGE.query_local(query, {"uploaded_at": uploaded_at})
    return [dict(r._mapping) for r in rows]


def search_by_path(term: str) -> list[dict]:
    """
    Search for files containing the given term in their path (case-insensitive).
    """
    if not _BRIDGE:
        return []

    query = "SELECT * FROM manifest WHERE LOWER(file_path) LIKE LOWER(:term) ORDER BY uploaded_at ASC"
    rows = _BRIDGE.query_local(query, {"term": f"%{term}%"})
    return [dict(r._mapping) for r in rows]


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
    if not _BRIDGE:
        return

    uploaded_at = time.time()

    query = """
    INSERT INTO manifest
        (file_path, device_id, size, mtime, sha256, telegram_msg_id, uploaded_at)
    VALUES (:file_path, :device_id, :size, :mtime, :sha256, :telegram_msg_id, :uploaded_at)
    ON CONFLICT(file_path, device_id) DO UPDATE SET
        size            = EXCLUDED.size,
        mtime           = EXCLUDED.mtime,
        sha256          = EXCLUDED.sha256,
        telegram_msg_id = EXCLUDED.telegram_msg_id,
        uploaded_at     = EXCLUDED.uploaded_at
    """

    _BRIDGE.execute_on_all(query, {
        "file_path": file_path,
        "device_id": device_id,
        "size": size,
        "mtime": mtime,
        "sha256": sha256,
        "telegram_msg_id": telegram_msg_id,
        "uploaded_at": uploaded_at
    })


def insert_row(row: dict) -> None:
    """
    Insert a raw row dict (e.g. received from online DB during sync).
    Skips if the exact (file_path, device_id) already exists locally.
    """
    if not _BRIDGE:
        return

    query = """
    INSERT INTO manifest
        (file_path, device_id, size, mtime, sha256, telegram_msg_id, uploaded_at)
    VALUES (:file_path, :device_id, :size, :mtime, :sha256, :telegram_msg_id, :uploaded_at)
    ON CONFLICT (file_path, device_id) DO NOTHING
    """

    _BRIDGE.execute_on_all(query, row)


def drop_and_recreate() -> None:
    """
    Wipe the local manifest entirely and recreate empty tables.
    """
    if not _BRIDGE:
        return

    _BRIDGE.execute_on_all("DROP TABLE IF EXISTS manifest")
    _BRIDGE.execute_on_all(_CREATE_TABLE)
    _BRIDGE.execute_on_all(_CREATE_INDEX_SHA)
    _BRIDGE.execute_on_all(_CREATE_INDEX_PATH)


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
