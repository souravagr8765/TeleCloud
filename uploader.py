"""
uploader.py — Encrypts files and uploads them to Telegram.

Flow for each FileRecord:
  1. Read the file into memory in chunks and encrypt with Fernet.
  2. Write the encrypted blob to a temp file (CFG["temp_dir"]).
  3. Send the temp file to the Telegram channel via Telethon.
  4. On success → manifest.upsert() to record the upload.
  5. Always delete the temp file, success or failure.

The Telethon client is created once and reused for the whole batch.
Retries (CFG["retry_attempts"]) are applied per file with exponential
back-off so a flaky connection doesn't abort the entire run.
"""

from logger import logger
import os
import time
import asyncio
import tempfile
import threading
from pathlib import Path

from cryptography.fernet import Fernet
from telethon import TelegramClient
from telethon.errors import FloodWaitError
from tqdm import tqdm

import manifest
from config import CFG
from scanner import FileRecord

log = logger.getLogger("uploader")

# ── Encryption ────────────────────────────────────────────────────────────────

def _load_fernet() -> Fernet:
    """Load the Fernet key from CFG["keyfile"]. config.py already confirmed it exists."""
    with open(CFG["keyfile"], "rb") as f:
        key = f.read().strip()
    return Fernet(key)


def _encrypt_to_temp(fernet: Fernet, record: FileRecord) -> str:
    """
    Read *record.file_path* in 64 KB chunks, encrypt the full content,
    and write it to a uniquely-named temp file in CFG["temp_dir"].

    Returns the path of the temp file.
    Raises OSError / PermissionError if the source file can't be read.
    """
    # Read source
    chunks = []
    with open(record.file_path, "rb") as src:
        while chunk := src.read(65536):
            chunks.append(chunk)
    plaintext = b"".join(chunks)

    ciphertext = fernet.encrypt(plaintext)

    # Write to temp — use the original filename as a suffix so Telegram
    # preserves a recognisable name in the channel (it strips the path).
    original_name = Path(record.file_path).name
    fd, tmp_path = tempfile.mkstemp(
        suffix=f"__{original_name}.enc",
        dir=CFG["temp_dir"],
    )
    try:
        with os.fdopen(fd, "wb") as dst:
            dst.write(ciphertext)
    except Exception:
        os.unlink(tmp_path)
        raise

    return tmp_path


# ── Telegram upload ───────────────────────────────────────────────────────────

async def _send_file(
    client: TelegramClient,
    tmp_path: str,
    record: FileRecord,
) -> int:
    """
    Upload *tmp_path* to the configured Telegram channel.

    The caption encodes enough metadata to identify the file without
    decrypting it:
        device  | original path | sha256 (first 16 chars) | size in bytes

    Returns the Telegram message ID of the sent file.
    """
    caption = (
        f"[tg-backup]\n"
        f"device:  {record.device_id}\n"
        f"path:    {record.file_path}\n"
        f"sha256:  {record.sha256[:16]}…\n"
        f"size:    {record.size:,} bytes"
    )

    file_name = Path(record.file_path).name
    enc_size  = Path(tmp_path).stat().st_size

    with tqdm(
        total=enc_size,
        unit="B",
        unit_scale=True,
        unit_divisor=1024,
        desc=f"  ↑ {file_name}",
        leave=False,
        dynamic_ncols=True,
    ) as pbar:
        last_sent = 0

        def _progress(current: int, total: int) -> None:
            nonlocal last_sent
            pbar.update(current - last_sent)
            last_sent = current

        msg = await client.send_file(
            CFG["tg_channel_id"],
            tmp_path,
            caption=caption,
            force_document=True,   # never re-compress as photo/video
            silent=True,           # no notification ping in the channel
            progress_callback=_progress,
        )

    return msg.id


# ── Retry wrapper ─────────────────────────────────────────────────────────────

async def _upload_with_retry(
    client: TelegramClient,
    fernet: Fernet,
    record: FileRecord,
) -> bool:
    """
    Attempt to encrypt + upload one FileRecord up to CFG["retry_attempts"] times.

    Back-off schedule: 2s → 4s → 8s → … (doubles each attempt).
    FloodWaitError is handled specially: we sleep exactly as long as
    Telegram tells us to, then that attempt does NOT count as a failure.

    Returns True on success, False if all attempts are exhausted.
    """
    attempts  = CFG["retry_attempts"]
    backoff   = 2.0   # seconds before first retry

    for attempt in range(1, attempts + 1):
        tmp_path = None
        try:
            # ── Step 1: encrypt ───────────────────────────────────────────
            tmp_path = _encrypt_to_temp(fernet, record)

            # ── Step 2: upload ────────────────────────────────────────────
            msg_id = await _send_file(client, tmp_path, record)

            # ── Step 3: record in manifest ────────────────────────────────
            manifest.upsert(
                file_path      = record.file_path,
                device_id      = record.device_id,
                size           = record.size,
                mtime          = record.mtime,
                sha256         = record.sha256,
                telegram_msg_id = msg_id,
            )

            # ── Step 4: remove from queue ────────────────────────────────
            manifest.remove_from_queue(record.file_path, record.device_id)

            log.info(f"✓ {record.file_path}  (msg_id={msg_id})")
            return True

        except FloodWaitError as e:
            # Telegram rate-limit: sleep the required time then retry
            # without counting this as a failed attempt.
            log.warning(f"FloodWait {e.seconds}s — sleeping…")
            await asyncio.sleep(e.seconds + 1)

        except (OSError, PermissionError) as e:
            # Source file gone or unreadable — no point retrying.
            log.error(f"✗ Cannot read {record.file_path}: {e}")
            return False

        except Exception as e:
            log.error(
                f"✗ Attempt {attempt}/{attempts} failed for "
                f"{record.file_path}: {type(e).__name__}: {e}"
            )
            if attempt < attempts:
                await asyncio.sleep(backoff)
                backoff *= 2

        finally:
            # Always clean up the temp file
            if tmp_path and os.path.exists(tmp_path):
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass

    log.error(f"✗ Giving up on {record.file_path} after {attempts} attempts.")
    return False


# ── Public API ────────────────────────────────────────────────────────────────

async def upload_continuous(scan_complete_event: threading.Event) -> dict:
    """
    Upload files as they appear in the queue. 
    Stops when scan_complete_event is set AND the queue is empty.
    """
    fernet = _load_fernet()
    success_count = 0
    failed_paths: list[str] = []
    total_processed = 0

    async with TelegramClient(
        CFG["tg_session_name"],
        CFG["tg_api_id"],
        CFG["tg_api_hash"],
    ) as client:
        log.info("Starting continuous upload loop…")
        
        while True:
            queue = manifest.get_queue()
            
            if not queue:
                if scan_complete_event.is_set():
                    # Scanner is done and queue is empty -> we are done
                    break
                # Wait for more files to be queued
                await asyncio.sleep(2)
                continue

            # Convert dicts from DB back to FileRecord objects
            records = [
                FileRecord(**{k: v for k, v in r.items() if k in FileRecord.__dataclass_fields__}) 
                for r in queue
            ]
            
            for record in records:
                total_processed += 1
                ok = await _upload_with_retry(client, fernet, record)
                if ok:
                    success_count += 1
                else:
                    failed_paths.append(record.file_path)
            
            # Short sleep to prevent tight loop if database is busy
            await asyncio.sleep(0.5)

    log.info(
        f"Continuous upload finished — "
        f"success={success_count}, failed={len(failed_paths)}, total={total_processed}"
    )

    return {
        "total":        total_processed,
        "success":      success_count,
        "failed":       len(failed_paths),
        "failed_paths": failed_paths,
    }


async def upload_all_async() -> dict:
    """
    Upload every file in the database upload_queue sequentially 
    using a single Telethon client session.

    Returns a summary dict:
        {
            "total":   int,
            "success": int,
            "failed":  int,
            "failed_paths": [str, ...]   # paths that didn't make it
        }
    """
    queue = manifest.get_queue()
    if not queue:
        log.info("Nothing to upload.")
        return {"total": 0, "success": 0, "failed": 0, "failed_paths": []}

    # Convert dicts from DB back to FileRecord objects
    records = [
        FileRecord(**{k: v for k, v in r.items() if k in FileRecord.__dataclass_fields__}) 
        for r in queue
    ]

    fernet = _load_fernet()

    success_count = 0
    failed_paths: list[str] = []

    async with TelegramClient(
        CFG["tg_session_name"],
        CFG["tg_api_id"],
        CFG["tg_api_hash"],
    ) as client:
        total = len(records)
        log.info(f"Starting upload of {total} file(s)…")

        with tqdm(
            total=total,
            unit="file",
            desc="Uploading",
            dynamic_ncols=True,
        ) as batch_bar:
            for i, record in enumerate(records, 1):
                file_name = Path(record.file_path).name
                batch_bar.set_postfix_str(file_name, refresh=True)
                ok = await _upload_with_retry(client, fernet, record)
                if ok:
                    success_count += 1
                    batch_bar.set_postfix_str(f"{file_name} ✓", refresh=True)
                else:
                    failed_paths.append(record.file_path)
                    batch_bar.set_postfix_str(f"{file_name} ✗", refresh=True)
                batch_bar.update(1)

    failed_count = len(failed_paths)
    log.info(
        f"Finished — "
        f"success={success_count}, failed={failed_count}, total={total}"
    )

    return {
        "total":        total,
        "success":      success_count,
        "failed":       failed_count,
        "failed_paths": failed_paths,
    }


def upload_all() -> dict:
    """
    Synchronous wrapper around upload_all_async.
    main.py calls this — no need to manage an event loop there.
    """
    return asyncio.run(upload_all_async())
