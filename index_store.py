"""
index_store.py — Adaptive Baseline Index Store
================================================
Maintains the mapping  { key_hash → payload_hash }  for every row in
Baseline.csv.  A DuckDB on-disk database is used for TWO purposes:

  1. Row data store: (key_hash, row_csv) — needed to reconstruct deleted
     rows and the *before* side of modified rows without a second full scan.

  2. Overflow index: if the in-memory dict would breach MEMORY_LIMIT_BYTES,
     excess entries are spilled to DuckDB so the Python heap stays safe.

MEMORY LAYOUT (in-memory path):
  Python dict[int → int] uses ~200 bytes per entry on CPython 3.12.
  At 10 GB budget and a 4 GB CSV averaging 300 bytes/row (~13 M rows):
      13 M × 200 B ≈ 2.6 GB   → comfortably fits.
  The store automatically spills when psutil reports usage > SPILL_THRESHOLD.
"""

from __future__ import annotations
import logging
import threading

import duckdb
import psutil

from config import (
    DUCKDB_PATH,
    MEMORY_LIMIT_BYTES,
    MEMORY_SPILL_RATIO,
)

log = logging.getLogger(__name__)

_SPILL_THRESHOLD = int(MEMORY_LIMIT_BYTES * MEMORY_SPILL_RATIO)  # ~8.5 GB default


class BaselineIndexStore:
    """
    Thread-safe adaptive store for the baseline index.

    Provides:
      • put_hash(key_hash, payload_hash, row_csv_str)  — O(1) amortised
      • get_payload_hash(key_hash) → int | None        — O(1) fast path
      • get_row(key_hash) → str | None                 — disk read
      • all_key_hashes() → set[int]                    — for deletion scan
    """

    def __init__(self) -> None:
        # ── In-memory primary index ──────────────────────────────────────
        # { key_hash (int) : payload_hash (int) }
        self._mem_index: dict[int, int] = {}

        # ── Spill flag ───────────────────────────────────────────────────
        self._spilled = False

        # ── DuckDB connection (always created; used for row data store) ──
        self._db_lock = threading.Lock()
        self._db = duckdb.connect(DUCKDB_PATH)
        self._init_db()

        log.info(
            "BaselineIndexStore initialised | spill threshold=%.1f GB",
            _SPILL_THRESHOLD / 1024 ** 3,
        )

    # ------------------------------------------------------------------
    # Schema bootstrap
    # ------------------------------------------------------------------

    def _init_db(self) -> None:
        """Create DuckDB tables if they do not already exist."""
        with self._db_lock:
            self._db.execute("""
                CREATE TABLE IF NOT EXISTS baseline_rows (
                    key_hash  UBIGINT  PRIMARY KEY,
                    row_csv   TEXT     NOT NULL
                )
            """)
            # Overflow index — only populated when heap spills
            self._db.execute("""
                CREATE TABLE IF NOT EXISTS overflow_index (
                    key_hash     UBIGINT  PRIMARY KEY,
                    payload_hash UBIGINT  NOT NULL
                )
            """)

    # ------------------------------------------------------------------
    # Write path
    # ------------------------------------------------------------------

    def bulk_put(self, entries: list[tuple[int, int, str]]) -> None:
        """
        Ingest a batch of (key_hash, payload_hash, row_csv) tuples.

        Keeps hashes in memory; always writes row_csv to DuckDB
        (row data is too large to keep in heap alongside the index).
        Spills the hash index to DuckDB if memory budget is exceeded.
        """
        # 1. Persist row data to disk (unconditional — avoids storing 4 GB in RAM)
        rows_to_insert = [(kh, rc) for kh, _, rc in entries]
        with self._db_lock:
            self._db.executemany(
                "INSERT OR IGNORE INTO baseline_rows VALUES (?, ?)",
                rows_to_insert,
            )

        # 2. Decide: memory index or overflow?
        if self._should_spill():
            if not self._spilled:
                log.warning(
                    "Memory threshold reached — spilling hash index to DuckDB. "
                    "Lookups will fall back to disk."
                )
                self._spilled = True
            overflow = [(kh, ph) for kh, ph, _ in entries]
            with self._db_lock:
                self._db.executemany(
                    "INSERT OR IGNORE INTO overflow_index VALUES (?, ?)",
                    overflow,
                )
        else:
            for kh, ph, _ in entries:
                self._mem_index[kh] = ph

    # ------------------------------------------------------------------
    # Read path
    # ------------------------------------------------------------------

    def get_payload_hash(self, key_hash: int) -> int | None:
        """
        Return the payload hash for *key_hash*, or None if not present.
        Checks the fast in-memory dict first; falls back to DuckDB.
        """
        ph = self._mem_index.get(key_hash)
        if ph is not None:
            return ph
        # DuckDB fallback (spilled entries or just the overflow table)
        with self._db_lock:
            row = self._db.execute(
                "SELECT payload_hash FROM overflow_index WHERE key_hash = ?",
                [key_hash],
            ).fetchone()
        return row[0] if row else None

    def get_row(self, key_hash: int) -> str | None:
        """
        Return the original baseline CSV row string for *key_hash*.
        Always reads from DuckDB (row data is never kept in heap).
        """
        with self._db_lock:
            row = self._db.execute(
                "SELECT row_csv FROM baseline_rows WHERE key_hash = ?",
                [key_hash],
            ).fetchone()
        return row[0] if row else None

    def all_key_hashes(self) -> set[int]:
        """
        Return the complete set of key hashes seen in Baseline.
        Used in Phase 3 to identify deleted keys (baseline keys not
        visited during the Current.csv scan).
        """
        mem_keys = set(self._mem_index.keys())
        with self._db_lock:
            overflow_keys = {
                r[0]
                for r in self._db.execute(
                    "SELECT key_hash FROM overflow_index"
                ).fetchall()
            }
        return mem_keys | overflow_keys

    def fetch_deleted_rows(self, deleted_key_hashes: set[int]) -> list[str]:
        """
        Bulk-fetch the original CSV rows for a set of deleted key hashes.
        Returns a list of raw CSV row strings.
        """
        if not deleted_key_hashes:
            return []
        # DuckDB IN-clause supports large sets efficiently
        placeholders = ", ".join("?" * len(deleted_key_hashes))
        with self._db_lock:
            rows = self._db.execute(
                f"SELECT row_csv FROM baseline_rows WHERE key_hash IN ({placeholders})",
                list(deleted_key_hashes),
            ).fetchall()
        return [r[0] for r in rows]

    # ------------------------------------------------------------------
    # Teardown
    # ------------------------------------------------------------------

    def close(self) -> None:
        """Release the DuckDB connection and remove the temp file."""
        import os
        with self._db_lock:
            self._db.close()
        try:
            os.remove(DUCKDB_PATH)
        except OSError:
            pass
        log.info("BaselineIndexStore closed and temp DB removed.")

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _should_spill() -> bool:
        """Return True if the current process RSS exceeds the spill threshold."""
        try:
            rss = psutil.Process().memory_info().rss
            return rss >= _SPILL_THRESHOLD
        except Exception:
            return False
