"""
restore.py — Search, download, and decrypt backed-up files from Telegram.

Usage:
    python3 restore.py                        # interactive mode
    python3 restore.py --list                 # list all backed-up files
    python3 restore.py --search <term>        # search by filename or path
    python3 restore.py --restore <file_path>  # restore a specific file
    python3 restore.py --restore-all          # restore everything
    python3 restore.py --out <dir>            # set output directory (default: ./restored)

Flow for each restore:
  1. Look up the file in the local manifest → get telegram_msg_id.
  2. Download the encrypted blob from Telegram by message ID.
  3. Decrypt with Fernet using the same keyfile used during upload.
  4. Write the decrypted file to the output directory, preserving
     the original filename. Skips if the file already exists there
     unless --force is passed.
"""

import os
import sys
import asyncio
import argparse
import time
import traceback
from pathlib import Path

from cryptography.fernet import Fernet, InvalidToken
from telethon import TelegramClient
from telethon.tl.types import Message

import manifest
from db_bridge import DatabaseBridge
from config import CFG


# ── Defaults ──────────────────────────────────────────────────────────────────

DEFAULT_OUT_DIR = "./restored"


# ── Encryption ────────────────────────────────────────────────────────────────

def _load_fernet() -> Fernet:
    with open(CFG["keyfile"], "rb") as f:
        key = f.read().strip()
    return Fernet(key)


def _decrypt(fernet: Fernet, ciphertext: bytes, file_path: str) -> bytes | None:
    """
    Decrypt *ciphertext*. Returns plaintext or None on failure.
    InvalidToken means wrong key or corrupted file.
    """
    try:
        return fernet.decrypt(ciphertext)
    except InvalidToken:
        print(f"[restore] ERROR: Could not decrypt {file_path} — wrong keyfile or corrupted upload.")
        return None


# ── Manifest search ───────────────────────────────────────────────────────────

def _search_manifest(term: str) -> list[dict]:
    """
    Return manifest rows whose file_path contains *term* (case-insensitive).
    Searches across all devices.
    """
    term_lower = term.lower()
    all_rows = manifest.get_all_rows()
    return [r for r in all_rows if term_lower in r["file_path"].lower()]


def _all_rows() -> list[dict]:
    return manifest.get_all_rows()


def _find_exact(file_path: str) -> list[dict]:
    """Find rows matching an exact file_path (may exist on multiple devices)."""
    all_rows = manifest.get_all_rows()
    return [r for r in all_rows if r["file_path"] == file_path]


# ── Display helpers ───────────────────────────────────────────────────────────

def _fmt_size(size: int) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024:
            return f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} TB"


def _fmt_time(ts: float) -> str:
    return time.strftime("%Y-%m-%d %H:%M", time.localtime(ts))


def _print_rows(rows: list[dict]) -> None:
    if not rows:
        print("  (no results)")
        return
    print(f"\n  {'#':<4} {'Device':<14} {'Size':>8}  {'Uploaded':<17}  Path")
    print("  " + "─" * 80)
    for i, r in enumerate(rows, 1):
        print(
            f"  {i:<4} {r['device_id']:<14} {_fmt_size(r['size']):>8}  "
            f"{_fmt_time(r['uploaded_at']):<17}  {r['file_path']}"
        )
    print()


# ── Telegram download ─────────────────────────────────────────────────────────

async def _download_message(client: TelegramClient, msg_id: int) -> bytes | None:
    """
    Download the file attached to message *msg_id* from the backup channel.
    Returns raw bytes or None if the message/file isn't found.
    """
    try:
        message: Message = await client.get_messages(CFG["tg_channel_id"], ids=msg_id)
        if message is None or message.file is None:
            print(f"[restore] WARNING: Message {msg_id} not found or has no file.")
            return None
        data = await client.download_media(message, file=bytes)
        return data
    except Exception as e:
        print(f"[restore] ERROR downloading message {msg_id}: {type(e).__name__}: {e}")
        return None


# ── Restore one file ──────────────────────────────────────────────────────────

async def _restore_one(
    client: TelegramClient,
    fernet: Fernet,
    row: dict,
    out_dir: str,
    force: bool,
) -> bool:
    """
    Download, decrypt, and save one file described by *row*.
    Returns True on success.
    """
    original_name = Path(row["file_path"]).name
    out_path      = os.path.join(out_dir, row["device_id"], original_name)

    # Avoid overwriting unless --force
    if os.path.exists(out_path) and not force:
        print(f"[restore] SKIP (already exists): {out_path}")
        print(f"          Use --force to overwrite.")
        return False

    print(f"[restore] Downloading msg_id={row['telegram_msg_id']}  →  {original_name}")

    # Download encrypted blob
    ciphertext = await _download_message(client, row["telegram_msg_id"])
    if ciphertext is None:
        return False

    # Decrypt
    plaintext = _decrypt(fernet, ciphertext, row["file_path"])
    if plaintext is None:
        return False

    # Write output
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(out_path, "wb") as f:
        f.write(plaintext)

    print(f"[restore] ✓ Saved to: {out_path}  ({_fmt_size(len(plaintext))})")
    return True


# ── Batch restore ─────────────────────────────────────────────────────────────

async def _restore_batch_async(
    rows: list[dict],
    out_dir: str,
    force: bool,
) -> dict:
    fernet = _load_fernet()
    success, failed = 0, 0

    async with TelegramClient(
        CFG["tg_session_name"],
        CFG["tg_api_id"],
        CFG["tg_api_hash"],
    ) as client:
        total = len(rows)
        print(f"\n[restore] Restoring {total} file(s) to: {out_dir}\n")

        for i, row in enumerate(rows, 1):
            print(f"[restore] [{i}/{total}] {row['file_path']}")
            ok = await _restore_one(client, fernet, row, out_dir, force)
            if ok:
                success += 1
            else:
                failed += 1

    return {"total": total, "success": success, "failed": failed}


def _restore_batch(rows: list[dict], out_dir: str, force: bool) -> dict:
    return asyncio.run(_restore_batch_async(rows, out_dir, force))


# ── Interactive mode ──────────────────────────────────────────────────────────

def _interactive(out_dir: str, force: bool) -> None:
    """Simple menu-driven interface for users who run without CLI flags."""
    print("\n╔══════════════════════════════════════╗")
    print("║      telegram-backup  —  restore     ║")
    print("╚══════════════════════════════════════╝\n")

    while True:
        print("  1) List all backed-up files")
        print("  2) Search by filename or path")
        print("  3) Restore a specific file")
        print("  4) Restore all files")
        print("  5) Exit")
        choice = input("\n  Choice: ").strip()

        if choice == "1":
            rows = _all_rows()
            print(f"\n  {len(rows)} file(s) in manifest:")
            _print_rows(rows)

        elif choice == "2":
            term = input("  Search term: ").strip()
            if not term:
                continue
            rows = _search_manifest(term)
            print(f"\n  {len(rows)} match(es) for '{term}':")
            _print_rows(rows)

        elif choice == "3":
            term = input("  Enter filename or full path to restore: ").strip()
            if not term:
                continue
            rows = _search_manifest(term)
            if not rows:
                print(f"  No files found matching '{term}'.")
                continue
            if len(rows) == 1:
                target = rows[0]
            else:
                print(f"\n  Multiple matches:")
                _print_rows(rows)
                idx = input("  Enter # to restore: ").strip()
                try:
                    target = rows[int(idx) - 1]
                except (ValueError, IndexError):
                    print("  Invalid selection.")
                    continue
            summary = _restore_batch([target], out_dir, force)
            print(f"\n  Done — success={summary['success']} failed={summary['failed']}")

        elif choice == "4":
            rows = _all_rows()
            if not rows:
                print("  Manifest is empty — nothing to restore.")
                continue
            confirm = input(f"  Restore all {len(rows)} file(s) to {out_dir}? [y/N]: ").strip().lower()
            if confirm != "y":
                continue
            summary = _restore_batch(rows, out_dir, force)
            print(f"\n  Done — success={summary['success']} failed={summary['failed']}")

        elif choice == "5":
            print("  Bye.")
            break

        else:
            print("  Invalid choice.\n")


# ── CLI ───────────────────────────────────────────────────────────────────────

def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Restore encrypted files from your Telegram backup channel.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
examples:
  python3 restore.py                             # interactive menu
  python3 restore.py --list                      # list all files
  python3 restore.py --search holiday            # search by name
  python3 restore.py --restore /home/user/doc.pdf
  python3 restore.py --restore-all --out /storage/emulated/0/TelegramBackup
  python3 restore.py --restore-all --force       # overwrite existing files
        """,
    )
    p.add_argument("--list",         action="store_true",  help="List all backed-up files")
    p.add_argument("--search",       metavar="TERM",       help="Search manifest by filename/path")
    p.add_argument("--restore",      metavar="FILE_PATH",  help="Restore a specific file by its original path")
    p.add_argument("--restore-all",  action="store_true",  help="Restore every file in the manifest")
    p.add_argument("--out",          metavar="DIR",        default=DEFAULT_OUT_DIR, help=f"Output directory (default: {DEFAULT_OUT_DIR})")
    p.add_argument("--force",        action="store_true",  help="Overwrite files that already exist in --out")
    return p.parse_args()


def main() -> None:
    # Initialize Database Bridge
    try:
        bridge = DatabaseBridge("config.yaml")
        manifest.set_bridge(bridge)
        manifest.init_db()
    except Exception as e:
        print(f"[restore] FATAL: Could not initialise database bridge: {e}")
        traceback.print_exc()
        sys.exit(1)

    args = _parse_args()
    out_dir = os.path.abspath(args.out)

    # ── --list ────────────────────────────────────────────────────────────────
    if args.list:
        rows = _all_rows()
        print(f"\n{len(rows)} file(s) in manifest:")
        _print_rows(rows)
        return

    # ── --search ──────────────────────────────────────────────────────────────
    if args.search:
        rows = _search_manifest(args.search)
        print(f"\n{len(rows)} match(es) for '{args.search}':")
        _print_rows(rows)
        return

    # ── --restore <path> ──────────────────────────────────────────────────────
    if args.restore:
        rows = _find_exact(args.restore)
        if not rows:
            rows = _search_manifest(args.restore)
        if not rows:
            print(f"[restore] No manifest entry found for: {args.restore}")
            sys.exit(1)
        if len(rows) > 1:
            print(f"[restore] Multiple matches — picking most recent upload.")
            rows = sorted(rows, key=lambda r: r["uploaded_at"], reverse=True)[:1]
        summary = _restore_batch(rows, out_dir, args.force)
        sys.exit(0 if summary["failed"] == 0 else 1)

    # ── --restore-all ─────────────────────────────────────────────────────────
    if args.restore_all:
        rows = _all_rows()
        if not rows:
            print("[restore] Manifest is empty — nothing to restore.")
            sys.exit(0)
        summary = _restore_batch(rows, out_dir, args.force)
        sys.exit(0 if summary["failed"] == 0 else 1)

    # ── no flags → interactive ────────────────────────────────────────────────
    _interactive(out_dir, args.force)


if __name__ == "__main__":
    main()
