"""
db_sync.py — Bidirectional sync between local SQLite and remote PostgreSQL.

Two remote databases are kept in sync (Neon + Nhost) for redundancy.
Either one being unavailable is non-fatal — we log the error and continue.

Sync strategy (run once per main.py invocation, after uploads):
  1. PUSH  — find rows in local SQLite that don't exist in the remote.
             Uses uploaded_at timestamp of the remote's latest row as a
             cursor, then pushes everything newer.
  2. PULL  — find rows in the remote that don't exist locally.
             Walks the remote's full row set and inserts missing ones via
             manifest.insert_row() (which is INSERT OR IGNORE — safe to
             call repeatedly).

Each remote is handled independently so a failure on one doesn't block
the other.

Schema note: the remote tables are identical to the local SQLite schema
so rows can be copied verbatim in both directions.
"""

import time
from typing import Optional

import psycopg2
import psycopg2.extras    # for RealDictCursor

import manifest
from config import CFG


# ── Remote schema ─────────────────────────────────────────────────────────────
# Mirror of manifest.py's _CREATE_TABLE — must stay in sync with it.

_CREATE_TABLE_PG = """
CREATE TABLE IF NOT EXISTS manifest (
    file_path        TEXT    NOT NULL,
    device_id        TEXT    NOT NULL,
    size             BIGINT  NOT NULL,
    mtime            DOUBLE PRECISION NOT NULL,
    sha256           TEXT    NOT NULL,
    telegram_msg_id  BIGINT  NOT NULL,
    uploaded_at      DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (file_path, device_id)
);
"""

_CREATE_INDEX_PG = """
CREATE INDEX IF NOT EXISTS idx_sha256 ON manifest (sha256);
"""


# ── Connection ────────────────────────────────────────────────────────────────

def _connect_pg(url: str) -> Optional[psycopg2.extensions.connection]:
    """
    Open a PostgreSQL connection to *url*.
    Returns None (with a warning) if the connection fails so callers can
    treat remote unavailability as non-fatal.
    """
    try:
        con = psycopg2.connect(url, connect_timeout=10)
        con.autocommit = False
        return con
    except psycopg2.OperationalError as e:
        print(f"[db_sync] WARNING: Could not connect to {_redact(url)}: {e}")
        return None


def _redact(url: str) -> str:
    """Hide credentials in log output: keep only the host/dbname portion."""
    try:
        # postgresql://user:password@host/db  →  …@host/db
        return "…@" + url.split("@", 1)[1]
    except IndexError:
        return "<url>"


# ── Remote helpers ────────────────────────────────────────────────────────────

def _ensure_schema(cur: psycopg2.extensions.cursor) -> None:
    """Create the manifest table + index on the remote if they don't exist."""
    cur.execute(_CREATE_TABLE_PG)
    cur.execute(_CREATE_INDEX_PG)


def _remote_latest_uploaded_at(cur: psycopg2.extensions.cursor) -> float:
    """
    Return the uploaded_at value of the most recent row in the remote DB.
    Returns 0.0 if the table is empty (push everything).
    """
    cur.execute("SELECT MAX(uploaded_at) FROM manifest")
    result = cur.fetchone()[0]
    return float(result) if result is not None else 0.0


def _remote_row_count(cur: psycopg2.extensions.cursor) -> int:
    cur.execute("SELECT COUNT(*) FROM manifest")
    return cur.fetchone()[0]


def _push_rows(
    cur: psycopg2.extensions.cursor,
    rows: list[dict],
) -> int:
    """
    Upsert *rows* into the remote manifest table.
    ON CONFLICT DO NOTHING — remote already has it, no overwrite needed.
    Returns number of rows actually inserted.
    """
    if not rows:
        return 0

    inserted = 0
    for row in rows:
        cur.execute(
            """
            INSERT INTO manifest
                (file_path, device_id, size, mtime, sha256, telegram_msg_id, uploaded_at)
            VALUES
                (%(file_path)s, %(device_id)s, %(size)s, %(mtime)s,
                 %(sha256)s, %(telegram_msg_id)s, %(uploaded_at)s)
            ON CONFLICT (file_path, device_id) DO NOTHING
            """,
            row,
        )
        inserted += cur.rowcount
    return inserted


def _fetch_all_remote(cur: psycopg2.extensions.cursor) -> list[dict]:
    """Return every row from the remote as a list of plain dicts."""
    cur.execute(
        "SELECT file_path, device_id, size, mtime, sha256, "
        "       telegram_msg_id, uploaded_at "
        "FROM manifest ORDER BY uploaded_at ASC"
    )
    cols = [desc[0] for desc in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


# ── Core sync logic ───────────────────────────────────────────────────────────

def _sync_one(label: str, db_url: str) -> dict:
    """
    Perform a full bidirectional sync with one remote database.

    Returns a summary dict:
        { "pushed": int, "pulled": int, "ok": bool }
    """
    result = {"pushed": 0, "pulled": 0, "ok": False}

    con = _connect_pg(db_url)
    if con is None:
        return result

    try:
        with con:
            with con.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:

                # Ensure remote table exists
                _ensure_schema(cur)

                # ── PUSH: local → remote ──────────────────────────────────
                remote_latest = _remote_latest_uploaded_at(cur)
                local_new_rows = manifest.get_rows_after(remote_latest)

                pushed = _push_rows(cur, local_new_rows)
                result["pushed"] = pushed
                if pushed:
                    print(f"[db_sync] {label}: pushed {pushed} row(s) to remote.")

                # ── PULL: remote → local ──────────────────────────────────
                # Fetch full remote set and let manifest.insert_row handle
                # de-duplication (INSERT OR IGNORE).
                remote_rows = _fetch_all_remote(cur)
                local_count_before = manifest.get_row_count()

                for row in remote_rows:
                    manifest.insert_row(row)

                pulled = manifest.get_row_count() - local_count_before
                result["pulled"] = pulled
                if pulled:
                    print(f"[db_sync] {label}: pulled {pulled} new row(s) from remote.")

        result["ok"] = True

    except Exception as e:
        print(f"[db_sync] ERROR syncing {label}: {type(e).__name__}: {e}")

    finally:
        con.close()

    return result


# ── Public API ────────────────────────────────────────────────────────────────

def sync() -> dict:
    """
    Sync local manifest with whichever remote databases are configured.

    Both Neon and Nhost are optional — if a URL is None (not set in
    config.yaml) that remote is skipped entirely rather than erroring.
    Each configured remote is attempted independently so a failure on
    one does not prevent the other from running.

    Returns a combined summary:
        {
            "neon":  { "pushed": int, "pulled": int, "ok": bool } | None,
            "nhost": { "pushed": int, "pulled": int, "ok": bool } | None,
        }
    None means that remote was not configured (skipped), not that it failed.
    """
    _disabled = {"pushed": 0, "pulled": 0, "ok": True, "skipped": True}

    neon_url  = CFG["db_neon_url"]
    nhost_url = CFG["db_nhost_url"]

    if not neon_url and not nhost_url:
        print("[db_sync] No remote databases configured — skipping sync.")
        return {"neon": _disabled, "nhost": _disabled}

    print("[db_sync] Starting sync with remote databases…")
    t0 = time.monotonic()

    results = {}

    if neon_url:
        results["neon"] = _sync_one("neon", neon_url)
    else:
        print("[db_sync] Neon: not configured — skipped.")
        results["neon"] = _disabled

    if nhost_url:
        results["nhost"] = _sync_one("nhost", nhost_url)
    else:
        print("[db_sync] Nhost: not configured — skipped.")
        results["nhost"] = _disabled

    elapsed = time.monotonic() - t0
    statuses = " | ".join(
        f"{name}: pushed={r['pushed']} pulled={r['pulled']} ok={r['ok']}"
        + (" (skipped)" if r.get("skipped") else "")
        for name, r in results.items()
    )
    print(f"[db_sync] Done in {elapsed:.1f}s — {statuses}")

    return results