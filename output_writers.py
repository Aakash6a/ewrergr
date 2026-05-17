"""
output_writers.py — Phase 3: Non-Blocking Async Output Writers
===============================================================
Three daemon threads each own one output file (inserted/deleted/modified).
They drain bounded queues supplied by the differ and the deletion resolver.

WHY SEPARATE THREADS (not the main thread)?
  Disk I/O can stall for tens of milliseconds per write.  If the main
  differ loop waited for disk, CPU-bound hashing workers would starve.
  By decoupling writes to background threads via a bounded queue we get:
    • Main thread: 100 % dedicated to hash lookups and queue puts.
    • Writer threads: sleep when queue is empty, flush when items arrive.
    • Backpressure: bounded queue (WRITER_QUEUE_MAXSIZE) causes the
      main thread to block when writers are slower than producers —
      preventing unbounded memory growth.

QUEUE PROTOCOL:
  • Producers put() CSV strings (for inserted/deleted) or dicts (modified).
  • Writers stop when they receive the QUEUE_SENTINEL (None) object.
  • Each writer calls flush() + close() before exiting so OS buffers are
    always committed even if the process is interrupted.

DELETED ROW RESOLUTION (Phase 3):
  After Phase 2 finishes and visited_keys is known, the orchestrator calls
  resolve_deletions(), which:
    1. Computes  deleted_hashes = all_baseline_keys − visited_keys.
    2. Bulk-fetches original CSV rows from DuckDB.
    3. Enqueues them on deleted_q.
  This is O(|deletions|) disk reads, not a full re-scan.
"""

from __future__ import annotations
import csv
import io
import logging
import queue
import threading
import time
from pathlib import Path

from config import (
    DELETED_CSV,
    FLOAT_FIELD_PATTERNS,
    INSERTED_CSV,
    MODIFIED_CSV,
    WRITER_QUEUE_MAXSIZE,
    WRITER_QUEUE_TIMEOUT,
    CSV_DELIMITER,
    CSV_QUOTECHAR,
    CSV_ENCODING,
)
from index_store import BaselineIndexStore

log = logging.getLogger(__name__)

# Sentinel — placed on queue to signal writer thread to stop.
QUEUE_SENTINEL = None


# ---------------------------------------------------------------------------
# Generic writer thread
# ---------------------------------------------------------------------------

class _CSVWriterThread(threading.Thread):
    """
    Background thread that drains a queue and writes rows to a CSV file.

    Each item is either:
      • str   — already a formatted CSV line (inserted, deleted rows).
      • dict  — field diff dict (modified rows); contains '_headers' key.
    """

    def __init__(
        self,
        name:      str,
        file_path: str,
        headers:   list[str],
        q:         queue.Queue,
    ) -> None:
        super().__init__(name=name, daemon=True)
        self._file_path = file_path
        self._headers   = headers
        self._q         = q
        self._rows_written = 0
        self._error_count  = 0

    def run(self) -> None:
        log.info("[%s] Writer started → %s", self.name, self._file_path)
        t0 = time.perf_counter()

        with open(
            self._file_path,
            "w",
            newline="",
            encoding=CSV_ENCODING,
        ) as fh:
            fh.write(self._header_line() + "\n")

            while True:
                try:
                    item = self._q.get(timeout=WRITER_QUEUE_TIMEOUT)
                except queue.Empty:
                    # No items yet — spin and wait (writer is idle).
                    continue

                if item is QUEUE_SENTINEL:
                    self._q.task_done()
                    break

                try:
                    line = self._item_to_csv(item)
                    fh.write(line + "\n")
                    self._rows_written += 1
                except Exception as exc:  # pylint: disable=broad-except
                    log.error("[%s] Failed to write row: %s", self.name, exc)
                    self._error_count += 1
                finally:
                    self._q.task_done()

            fh.flush()

        elapsed = time.perf_counter() - t0
        log.info(
            "[%s] Writer done | %d rows in %.1f s (%d errors)",
            self.name,
            self._rows_written,
            elapsed,
            self._error_count,
        )

    # ── Helpers ────────────────────────────────────────────────────────

    def _header_line(self) -> str:
        buf = io.StringIO()
        csv.writer(buf, quoting=csv.QUOTE_MINIMAL).writerow(self._headers)
        return buf.getvalue().rstrip("\r\n")

    def _item_to_csv(self, item) -> str:
        if isinstance(item, str):
            return item          # already serialised
        if isinstance(item, dict):
            # Modified-row dict: use '_headers' key for column order.
            ordered_keys = item.get("_headers", list(item.keys()))
            ordered_keys = [k for k in ordered_keys if k != "_headers"]
            buf = io.StringIO()
            writer = csv.DictWriter(
                buf,
                fieldnames=ordered_keys,
                extrasaction="ignore",
                quoting=csv.QUOTE_MINIMAL,
            )
            writer.writerow({k: item.get(k, "") for k in ordered_keys})
            return buf.getvalue().rstrip("\r\n")
        raise TypeError(f"Unsupported queue item type: {type(item)}")


# ---------------------------------------------------------------------------
# Writer manager — owns all three writer threads and their queues
# ---------------------------------------------------------------------------

class WriterManager:
    """
    Creates and manages the three output writer threads.

    Usage:
        manager = WriterManager(headers)
        manager.start()
        # ... differ loop puts to manager.inserted_q / manager.modified_q ...
        manager.stop_and_wait()
    """

    def __init__(self, base_headers: list[str]) -> None:
        self._base_headers = base_headers

        # ── Bounded queues (backpressure source) ─────────────────────────
        self.inserted_q: queue.Queue = queue.Queue(maxsize=WRITER_QUEUE_MAXSIZE)
        self.deleted_q:  queue.Queue = queue.Queue(maxsize=WRITER_QUEUE_MAXSIZE)
        self.modified_q: queue.Queue = queue.Queue(maxsize=WRITER_QUEUE_MAXSIZE)

        # ── Writer threads ────────────────────────────────────────────────
        self._inserted_writer = _CSVWriterThread(
            name="InsertedWriter",
            file_path=INSERTED_CSV,
            headers=base_headers,
            q=self.inserted_q,
        )
        self._deleted_writer = _CSVWriterThread(
            name="DeletedWriter",
            file_path=DELETED_CSV,
            headers=base_headers,
            q=self.deleted_q,
        )
        # modified.csv uses a dynamic header; we pass a placeholder and let
        # the thread discover the real header from the first dict's _headers.
        self._modified_writer = _ModifiedWriterThread(
            name="ModifiedWriter",
            file_path=MODIFIED_CSV,
            base_headers=base_headers,
            q=self.modified_q,
        )

    def start(self) -> None:
        """Start all three writer threads."""
        self._inserted_writer.start()
        self._deleted_writer.start()
        self._modified_writer.start()
        log.info("All writer threads started.")

    def stop_and_wait(self) -> None:
        """
        Signal all writers to stop (via sentinel) and block until they finish.
        Always called after the differ and deletion-resolver are done.
        """
        self.inserted_q.put(QUEUE_SENTINEL)
        self.deleted_q.put(QUEUE_SENTINEL)
        self.modified_q.put(QUEUE_SENTINEL)

        self._inserted_writer.join()
        self._deleted_writer.join()
        self._modified_writer.join()
        log.info("All writer threads stopped.")


# ---------------------------------------------------------------------------
# Specialised writer for modified.csv
# Writes its own dynamic header on the first real row.
# ---------------------------------------------------------------------------

class _ModifiedWriterThread(_CSVWriterThread):
    """
    Modified.csv writer that defers header writing until the first row
    arrives, because the set of 'baseline_<col>' columns is only known
    after the first modification is found.
    """

    def __init__(self, name, file_path, base_headers, q):
        # Pass empty headers; we'll override once we see the first diff dict.
        super().__init__(name=name, file_path=file_path, headers=[], q=q)
        self._base_headers  = base_headers
        self._header_written = False

    def run(self) -> None:
        log.info("[%s] Writer started → %s", self.name, self._file_path)
        t0 = time.perf_counter()

        with open(self._file_path, "w", newline="", encoding=CSV_ENCODING) as fh:
            while True:
                try:
                    item = self._q.get(timeout=WRITER_QUEUE_TIMEOUT)
                except queue.Empty:
                    continue

                if item is QUEUE_SENTINEL:
                    self._q.task_done()
                    break

                try:
                    if not self._header_written and isinstance(item, dict):
                        # Discover column order from first diff dict
                        ordered_keys = [
                            k for k in item.get("_headers", [])
                            if k != "_headers"
                        ]
                        self._headers = ordered_keys
                        fh.write(self._header_line() + "\n")
                        self._header_written = True

                    line = self._item_to_csv(item)
                    fh.write(line + "\n")
                    self._rows_written += 1
                except Exception as exc:
                    log.error("[%s] Failed to write row: %s", self.name, exc)
                    self._error_count += 1
                finally:
                    self._q.task_done()

            fh.flush()

        elapsed = time.perf_counter() - t0
        log.info(
            "[%s] Writer done | %d rows in %.1f s (%d errors)",
            self.name, self._rows_written, elapsed, self._error_count,
        )


# ---------------------------------------------------------------------------
# Phase 3: deletion resolution
# ---------------------------------------------------------------------------

def resolve_deletions(
    store:         BaselineIndexStore,
    visited_keys:  set[int],
    deleted_q:     queue.Queue,
) -> int:
    """
    Compute deleted rows = (all baseline keys) − (visited keys) and push
    their original CSV rows onto *deleted_q*.

    This is O(|deletions|) DuckDB point-reads — no second full file scan.

    Returns:
        Number of deleted rows enqueued.
    """
    all_keys     = store.all_key_hashes()
    deleted_hashes = all_keys - visited_keys

    log.info(
        "Phase 3 — Deletion resolution | "
        "baseline_keys=%d  visited=%d  deleted=%d",
        len(all_keys),
        len(visited_keys),
        len(deleted_hashes),
    )

    if not deleted_hashes:
        log.info("No deletions detected.")
        return 0

    # Batch-fetch deleted rows from DuckDB
    deleted_rows = store.fetch_deleted_rows(deleted_hashes)

    for row_csv in deleted_rows:
        try:
            deleted_q.put(row_csv, timeout=WRITER_QUEUE_TIMEOUT)
        except queue.Full:
            log.warning("deleted_q full — backpressure; retrying.")
            deleted_q.put(row_csv, block=True)

    log.info("Phase 3 complete | %d deletions enqueued.", len(deleted_rows))
    return len(deleted_rows)
