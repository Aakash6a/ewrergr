"""
logger_setup.py — Structured Logging Configuration
====================================================
Sets up two handlers:
  1. Console (INFO level)  — human-readable progress.
  2. Rotating file handler (DEBUG level) — full diagnostic trace in LOG_FILE.

Called once at startup from reconcile.py.
"""

import logging
import logging.handlers
import sys

from config import LOG_FILE


def configure_logging() -> None:
    """Configure root logger with console + rotating file handlers."""
    root = logging.getLogger()
    root.setLevel(logging.DEBUG)

    fmt = logging.Formatter(
        fmt="%(asctime)s [%(levelname)-8s] %(name)s — %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    # ── Console handler ─────────────────────────────────────────────────
    console = logging.StreamHandler(sys.stdout)
    console.setLevel(logging.INFO)
    console.setFormatter(fmt)
    root.addHandler(console)

    # ── Rotating file handler (10 MB × 5 backups) ───────────────────────
    file_handler = logging.handlers.RotatingFileHandler(
        LOG_FILE,
        maxBytes=10 * 1024 * 1024,
        backupCount=5,
        encoding="utf-8",
    )
    file_handler.setLevel(logging.DEBUG)
    file_handler.setFormatter(fmt)
    root.addHandler(file_handler)

    logging.getLogger("duckdb").setLevel(logging.WARNING)
