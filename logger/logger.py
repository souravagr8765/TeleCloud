import os
import time
import requests
import json
import yaml
import threading
import queue
import atexit
import logging
from datetime import datetime
from collections import defaultdict

# --- Configuration Loading ---
CONFIG_PATH = os.path.join(os.getcwd(), "config.yaml")

def load_config():
    if not os.path.exists(CONFIG_PATH):
        print(f"⚠️ Warning: {CONFIG_PATH} not found. Using default values.")
        return {}
    with open(CONFIG_PATH, "r") as f:
        return yaml.safe_load(f)

config = load_config()

LOKI_CONFIG = config.get("loki", {})
LOG_CONFIG = config.get("logging", {})

LOKI_URL = LOKI_CONFIG.get("url", "")
LOKI_USER_ID = LOKI_CONFIG.get("user_id", "")
LOKI_API_TOKEN = LOKI_CONFIG.get("api_token", "")
DEVICE_NAME = LOKI_CONFIG.get("device_name", "Unknown_Device")
SERVICE_NAME = LOKI_CONFIG.get("service_name", "Unknown_Service")

LOG_FILE = LOG_CONFIG.get("file_path", "app.log")
LOG_LEVEL = LOG_CONFIG.get("level", "INFO")
BATCH_SIZE = LOG_CONFIG.get("batch_size", 50)
FLUSH_INTERVAL = LOG_CONFIG.get("flush_interval", 5)

LOKI_PUSH_URL = ""
if LOKI_URL:
    LOKI_PUSH_URL = LOKI_URL.rstrip("/") + "/loki/api/v1/push"

# --- Internal Standard Logger for File/Console ---
_internal_logger = logging.getLogger("loki_internal")
_internal_logger.setLevel(getattr(logging, LOG_LEVEL.upper(), logging.INFO))

# Clear existing handlers if any
if _internal_logger.hasHandlers():
    _internal_logger.handlers.clear()

_file_handler = logging.FileHandler(LOG_FILE, encoding="utf-8")
_file_handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] [%(name)s] %(message)s"))
_internal_logger.addHandler(_file_handler)

_stream_handler = logging.StreamHandler()
_stream_handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] [%(name)s] %(message)s"))
_internal_logger.addHandler(_stream_handler)

# --- Background Worker for Loki ---
log_queue = queue.Queue()
_exit_event = threading.Event()

def _push_batch_to_loki(batch):
    """Pushes a batch of log lines to the Loki server."""
    if not LOKI_PUSH_URL or not LOKI_USER_ID or not LOKI_API_TOKEN:
        return

    # Group by labels to minimize streams
    streams_map = defaultdict(list)
    last_ts_map = defaultdict(int)

    for item in batch:
        ts_ns, level, msg, module_name = item
        # Ensure strictly increasing timestamps per stream (label set)
        label_key = (level, module_name)
        ts = int(ts_ns)
        if ts <= last_ts_map[label_key]:
            ts = last_ts_map[label_key] + 1
        last_ts_map[label_key] = ts
        
        streams_map[label_key].append([str(ts), msg])

    streams = []
    for (level, module_name), values in streams_map.items():
        streams.append({
            "stream": {
                "service_name": SERVICE_NAME,
                "device": DEVICE_NAME,
                "level": level,
                "module": module_name
            },
            "values": values
        })

    payload = {"streams": streams}

    try:
        response = requests.post(
            LOKI_PUSH_URL,
            auth=(LOKI_USER_ID, LOKI_API_TOKEN),
            headers={"Content-type": "application/json"},
            json=payload,
            timeout=10
        )
        if response.status_code != 204:
            print(f"⚠️ Failed to push to Loki. Status: {response.status_code}, Response: {response.text}")
    except Exception as e:
        print(f"⚠️ Loki connection error: {e}")

def _loki_worker():
    while not _exit_event.is_set() or not log_queue.empty():
        batch = []
        # Wait for the first item or timeout
        try:
            item = log_queue.get(timeout=FLUSH_INTERVAL)
            if item is not None:
                batch.append(item)
        except queue.Empty:
            pass

        # Fill the batch up to BATCH_SIZE
        while len(batch) < BATCH_SIZE:
            try:
                item = log_queue.get_nowait()
                if item is None: # Exit signal
                    break
                batch.append(item)
            except queue.Empty:
                break
        
        if batch:
            # Sort batch by timestamp
            batch.sort(key=lambda x: int(x[0]))
            _push_batch_to_loki(batch)
            for _ in range(len(batch)):
                log_queue.task_done()

_worker_thread = threading.Thread(target=_loki_worker, daemon=True)
_worker_thread.start()

def _cleanup():
    _exit_event.set()
    log_queue.put(None)
    _worker_thread.join(timeout=10)

atexit.register(_cleanup)

# --- Public Interface ---

class LokiLogger:
    def __init__(self, name):
        self.name = name
        self.logger = logging.getLogger(name)
        # Avoid double logging if name is sub-module of loki_internal (unlikely here but good practice)
        self.logger.propagate = False
        # Attach handlers
        for handler in _internal_logger.handlers:
            # Only add StreamHandler (console) if the module is "uploader"
            if isinstance(handler, logging.StreamHandler) and name != "uploader":
                continue
            self.logger.addHandler(handler)
        self.logger.setLevel(_internal_logger.level)

    def _log(self, level_name, msg, *args, **kwargs):
        if args:
            try:
                formatted_msg = msg % args
            except Exception:
                formatted_msg = f"{msg} {args}"
        else:
            formatted_msg = str(msg)

        # 1. Log to file/console immediately via internal standard logger
        log_method = getattr(self.logger, level_name.lower())
        log_method(formatted_msg, **kwargs)

        # 2. Queue for Loki batching
        ts_ns = str(int(datetime.now().timestamp() * 1e9))
        log_queue.put((ts_ns, level_name.lower(), formatted_msg, self.name))
        
        # Check if we should trigger an immediate flush if queue is full
        if log_queue.qsize() >= BATCH_SIZE:
            # The worker thread will pick it up quickly because of the timeout/signal
            pass

    def debug(self, msg, *args, **kwargs): self._log("DEBUG", msg, *args, **kwargs)
    def info(self, msg, *args, **kwargs): self._log("INFO", msg, *args, **kwargs)
    def warning(self, msg, *args, **kwargs): self._log("WARNING", msg, *args, **kwargs)
    def error(self, msg, *args, **kwargs): self._log("ERROR", msg, *args, **kwargs)
    def critical(self, msg, *args, **kwargs): self._log("CRITICAL", msg, *args, **kwargs)

def getLogger(name):
    return LokiLogger(name)

# Module level convenience functions (like standard logging)
_root_loki_logger = LokiLogger("root")

def debug(msg, *args, **kwargs): _root_loki_logger.debug(msg, *args, **kwargs)
def info(msg, *args, **kwargs): _root_loki_logger.info(msg, *args, **kwargs)
def warning(msg, *args, **kwargs): _root_loki_logger.warning(msg, *args, **kwargs)
def error(msg, *args, **kwargs): _root_loki_logger.error(msg, *args, **kwargs)
def critical(msg, *args, **kwargs): _root_loki_logger.critical(msg, *args, **kwargs)
