"""
config.py — Loads and validates configuration from config.yaml.
All other modules import from here instead of reading yaml directly.
"""

import os
import sys
import yaml


CONFIG_PATH = os.path.join(os.path.dirname(__file__), "config.yaml")

# Placeholder sentinel — fields that must be replaced by the user
_PLACEHOLDERS = {
    "YOUR_API_ID",
    "YOUR_API_HASH",
    "YOUR_CHANNEL_ID",
    "postgresql://user:password@host.neon.tech/dbname",
    "postgresql://user:password@host.nhost.run/dbname",
}


def _load_yaml(path: str) -> dict:
    if not os.path.exists(path):
        print(f"[config] ERROR: config.yaml not found at: {path}")
        sys.exit(1)
    with open(path, "r") as f:
        try:
            return yaml.safe_load(f)
        except yaml.YAMLError as e:
            print(f"[config] ERROR: Failed to parse config.yaml: {e}")
            sys.exit(1)


def _require(value: str, field_name: str) -> str:
    """Ensures a required field is present and not a placeholder."""
    if not value or str(value).strip() in _PLACEHOLDERS:
        print(f"[config] ERROR: '{field_name}' is not set in config.yaml.")
        sys.exit(1)
    return str(value).strip()


def _optional(value: str) -> str | None:
    """
    Returns the value if it is set and not a placeholder, otherwise None.
    Used for fields that are genuinely optional (remote DB URLs).
    """
    if not value:
        return None
    stripped = str(value).strip()
    if stripped in _PLACEHOLDERS:
        return None
    return stripped


def _load() -> dict:
    raw = _load_yaml(CONFIG_PATH)

    cfg = {
        # Device
        "device_id": _require(
            raw.get("device", {}).get("id"), "device.id"
        ),

        # Watched folders
        "watched_folders": raw.get("watched_folders") or [],

        # Telegram
        "tg_api_id": int(_require(
            raw.get("telegram", {}).get("api_id"), "telegram.api_id"
        )),
        "tg_api_hash": _require(
            raw.get("telegram", {}).get("api_hash"), "telegram.api_hash"
        ),
        "tg_channel_id": int(_require(
            raw.get("telegram", {}).get("channel_id"), "telegram.channel_id"
        )),
        "tg_session_name": raw.get("telegram", {}).get("session_name", "tg_backup"),

        # Encryption
        "keyfile": raw.get("encryption", {}).get("keyfile", "./keyfile"),

# _______________________________________________________
# __________________GROUNDED_____________________________
# _______________________________________________________
        # Database
        # local_path is always required — it's the source of truth.
        # neon_url and nhost_url are optional — None means that remote is disabled.
        # "db_local_path": raw.get("database", {}).get("local_path", "./data/manifest.db"),
        # "db_neon_url":  _optional(raw.get("database", {}).get("neon_url")),
        # "db_nhost_url": _optional(raw.get("database", {}).get("nhost_url")),
# _______________________________________________________

        # Options
        "retry_attempts": int(raw.get("options", {}).get("retry_attempts", 3)),
        "temp_dir": raw.get("options", {}).get("temp_dir", "/tmp"),
    }

    # Validate watched_folders
    if not cfg["watched_folders"]:
        print("[config] ERROR: No watched_folders defined in config.yaml.")
        sys.exit(1)

    # Warn about folders that don't exist on this device (non-fatal)
    for folder in cfg["watched_folders"]:
        if not os.path.exists(folder):
            print(f"[config] WARNING: Watched folder does not exist and will be skipped: {folder}")

    # Validate keyfile exists
    if not os.path.exists(cfg["keyfile"]):
        print(f"[config] ERROR: Keyfile not found at: {cfg['keyfile']}")
        print("  Generate one with:")
        print("  python3 -c \"from cryptography.fernet import Fernet; open('keyfile','wb').write(Fernet.generate_key())\"")
        sys.exit(1)

# _______________________________________________________
# __________________GROUNDED_____________________________
# _______________________________________________________

    # Warn if both remote DBs are disabled — local-only mode
    # if not cfg["db_neon_url"] and not cfg["db_nhost_url"]:
    #     print("[config] WARNING: No remote databases configured — running in local-only mode.")
    #     print("         Manifest will not be synced across devices.")
    # elif not cfg["db_neon_url"]:
    #     print("[config] INFO: Neon DB not configured — syncing with Nhost only.")
    # elif not cfg["db_nhost_url"]:
    #     print("[config] INFO: Nhost DB not configured — syncing with Neon only.")

# _______________________________________________________


    # Ensure temp_dir exists
    os.makedirs(cfg["temp_dir"], exist_ok=True)

    # Ensure data dir exists
    # os.makedirs(os.path.dirname(os.path.abspath(cfg["db_local_path"])), exist_ok=True)

    return cfg


# ── Public API ──────────────────────────────────────────────────────────────
# Load once at import time. All modules do: from config import CFG
CFG = _load()