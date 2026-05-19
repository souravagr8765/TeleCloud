"""
config.py — Loads and validates configuration from config.yaml.
All other modules import from here instead of reading yaml directly.
"""

import os
import sys
import yaml


from logger import logger

log = logger.getLogger("config")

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
        log.error(f"config.yaml not found at: {path}")
        sys.exit(1)
    with open(path, "r") as f:
        try:
            return yaml.safe_load(f)
        except yaml.YAMLError as e:
            log.error(f"Failed to parse config.yaml: {e}")
            sys.exit(1)


def _require(value: str, field_name: str) -> str:
    """Ensures a required field is present and not a placeholder."""
    if not value or str(value).strip() in _PLACEHOLDERS:
        log.error(f"'{field_name}' is not set in config.yaml.")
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

        # Options
        "retry_attempts": int(raw.get("options", {}).get("retry_attempts", 3)),
        "temp_dir": raw.get("options", {}).get("temp_dir", "/tmp"),
    }

    # Validate watched_folders
    if not cfg["watched_folders"]:
        log.error("No watched_folders defined in config.yaml.")
        sys.exit(1)

    # Warn about folders that don't exist on this device (non-fatal)
    for folder in cfg["watched_folders"]:
        if not os.path.exists(folder):
            log.warning(f"Watched folder does not exist and will be skipped: {folder}")

    # Validate keyfile exists
    if not os.path.exists(cfg["keyfile"]):
        log.error(f"Keyfile not found at: {cfg['keyfile']}")
        log.info("  Generate one with:")
        log.info("  python3 -c \"from cryptography.fernet import Fernet; open('keyfile','wb').write(Fernet.generate_key())\"")
        sys.exit(1)

    # Ensure temp_dir exists
    os.makedirs(cfg["temp_dir"], exist_ok=True)

    return cfg


# ── Public API ──────────────────────────────────────────────────────────────
# Load once at import time. All modules do: from config import CFG
CFG = _load()