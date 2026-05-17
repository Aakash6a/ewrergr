"""
phase2_differ.py — REDUCE Phase: Stream Current.csv & Diff Against Baseline
=============================================================================
Reads Current.csv sequentially in chunks.  For every row it:

  ┌─────────────────────────────────────────────────────────────────────┐
  │  key_hash NOT in baseline_index  →  INSERTION   → inserted_q       │
  │  key_hash found, payload MATCH   →  UNCHANGED   → discard          │
  │  key_hash found, payload DIFFER  →  MODIFICATION → modified_q      │
  └─────────────────────────────────────────────────────────────────────┘

Tracked visited keys allow Phase 3 to compute DELETIONS as:
    deleted = all_baseline_keys − visited_keys

FIELD-LEVEL DIFF (for modified rows):
  For each modified row we build a dict that captures:
    • Every column in its *current* value.
    • For changed columns, the *baseline* value is also included so the
      modified.csv writer can emit before/after columns.
  Float fields use epsilon comparison (see hashing.field_differs).

PARALLELISM MODEL:
  CSV parsing + hashing runs in a multiprocessing Pool (same pattern as
  Phase 1).  The main thread performs dict lookups (which are O(1) and
  not CPU-bound) and enqueues results — keeping the GIL happy for lookups
  while workers saturate the CPU cores with hashing.

BACKPRESSURE:
  Output queues are bounded (WRITER_QUEUE_MAXSIZE).  The main thread blocks
  on queue.put() when queues are full, naturally throttling the differ to
  the speed of the writer threads — preventing memory blow-up from
  accumulating unwritten results.
"""

from __future__ import annotations
import csv
import io
import logging
import multiprocessing as mp
import queue
import time
from pathlib import Path
from typing import Iterator

from config import (
    CHUNK_SIZE_ROWS,
    CURRENT_CSV,
    CSV_DELIMITER,
    CSV_ENCODING,
    CSV_ERRORS,
    CSV_QUOTECHAR,
    MEMORY_CHECK_INTERVAL,
    NUM_PARSE_WORKERS,
    WRITER_QUEUE_TIMEOUT,
)
from hashing import compute_key_hash, compute_payload_hash, field_differs, FLOAT_EPSILON
from index_store import BaselineIndexStore

log = logging.getLogger(__name__)

# Sentinel value: writer threads stop when they receive this object.
QUEUE_SENTINEL = None


# ---------------------------------------------------------------------------
# Worker-process globals (set by pool initialiser)
# ---------------------------------------------------------------------------

_w_key_indices:   list[int]       = []
_w_float_indices: frozenset[int]  = frozenset()
_w_headers:       list[str]       = []


def _init_worker(
    key_col_indices: list[int],
    float_col_indices: frozenset[int],
    headers: list[str],
) -> None:
    global _w_key_indices, _w_float_indices, _w_headers
    _w_key_indices   = key_col_indices
    _w_float_indices = float_col_indices
    _w_headers       = headers


# ---------------------------------------------------------------------------
# Worker: hash a chunk of Current rows
# ---------------------------------------------------------------------------

def _hash_current_chunk(
    raw_rows: list[str],
) -> list[tuple[int, int, list[str]]]:
    """
    Parse and hash a chunk of Current.csv rows.

    Returns:
        List of (key_hash, payload_hash, stripped_fields).
        Malformed rows are skipped with a stderr warning.
    """
    results: list[tuple[int, int, list[str]]] = []
    reader = csv.reader(raw_rows, delimiter=CSV_DELIMITER, quotechar=CSV_QUOTECHAR)
    for lineno, fields in enumerate(reader, start=1):
        try:
            if len(fields) != len(_w_headers):
                print(
                    f"[WARN] Current worker: expected {len(_w_headers)} cols, "
                    f"got {len(fields)} — skipping row {lineno}",
                    flush=True,
                )
                continue
            stripped = [f.strip() for f in fields]
            kh = compute_key_hash([stripped[i] for i in _w_key_indices])
            ph = compute_payload_hash(stripped, _w_float_indices)
            results.append((kh, ph, stripped))
        except Exception as exc:  # pylint: disable=broad-except
            print(f"[ERROR] Current worker row {lineno}: {exc}", flush=True)
    return results


# ---------------------------------------------------------------------------
# Field-level diff builder
# ---------------------------------------------------------------------------

def _build_field_diff(
    baseline_fields: list[str],
    current_fields:  list[str],
    headers:         list[str],
    float_indices:   frozenset[int],
) -> dict:
    """
    Produce a dict describing a modified row for the modified.csv writer.

    Schema of the returned dict:
      {
        "changed_fields": "col_a|col_c",   # pipe-separated changed column names
        "baseline_<col>": "old_val",       # for each changed column
        "current_<col>":  "new_val",       # for each changed column
        "current_<col>":  "val",           # for unchanged columns (current value)
        ...
      }
    """
    changed: list[str] = []
    row: dict[str, str] = {}

    for idx, (bv, cv, col) in enumerate(zip(baseline_fields, current_fields, headers)):
        is_float = idx in float_indices
        if field_differs(bv, cv, is_float, FLOAT_EPSILON):
            changed.append(col)
            row[f"baseline_{col}"] = bv
            row[f"current_{col}"]  = cv
        else:
            row[col] = cv   # unchanged column — emit current value only

    row["changed_fields"] = "|".join(changed)
    return row


def _dict_to_csv_row(row_dict: dict, ordered_keys: list[str]) -> str:
    """Serialise a dict to a CSV line using the specified column order."""
    buf = io.StringIO()
    writer = csv.DictWriter(
        buf,
        fieldnames=ordered_keys,
        extrasaction="ignore",
        quoting=csv.QUOTE_MINIMAL,
    )
    writer.writerow(row_dict)
    return buf.getvalue().rstrip("\r\n")


# ---------------------------------------------------------------------------
# Chunk iterator
# ---------------------------------------------------------------------------

def _iter_csv_chunks(file_path: str) -> Iterator[list[str]]:
    chunk: list[str] = []
    with open(file_path, encoding=CSV_ENCODING, errors=CSV_ERRORS) as fh:
        next(fh)  # skip header
        for line in fh:
            chunk.append(line)
            if len(chunk) >= CHUNK_SIZE_ROWS:
                yield chunk
                chunk = []
    if chunk:
        yield chunk


# ---------------------------------------------------------------------------
# Main Phase-2 entry point
# ---------------------------------------------------------------------------

def run_phase2(
    store:             BaselineIndexStore,
    headers:           list[str],
    key_col_indices:   list[int],
    float_col_indices: frozenset[int],
    inserted_q:        queue.Queue,
    modified_q:        queue.Queue,
) -> set[int]:
    """
    Stream Current.csv and classify every row.

    Pushes raw CSV strings to *inserted_q*.
    Pushes field-diff dicts to *modified_q* (each dict also has a
    ``_headers`` key the writer uses to build the CSV line).

    Returns:
        visited_keys — set of key_hashes from Baseline that were matched
                       (used by Phase 3 to find deletions).
    """
    path = Path(CURRENT_CSV)
    if not path.exists():
        raise FileNotFoundError(f"Current file not found: {CURRENT_CSV}")

    file_size_gb = path.stat().st_size / 1024 ** 3
    log.info("Phase 2 — Diffing Current.csv  (%.2f GB)", file_size_gb)
    t0 = time.perf_counter()

    visited_keys: set[int] = set()
    stats = {"inserts": 0, "mods": 0, "unchanged": 0, "errors": 0}

    # Build the extended header for modified.csv (before + after columns)
    # We build it dynamically below on first modification; use a mutable list.
    modified_header_built = [False]
    modified_headers:      list[str] = []

    def _get_modified_headers(sample_diff: dict) -> list[str]:
        """Derive modified.csv column order from the first diff dict seen."""
        if not modified_header_built[0]:
            # Rule: changed_fields first, then all other keys in stable order
            keys = ["changed_fields"] + [k for k in sample_diff if k != "changed_fields"]
            modified_headers.extend(keys)
            modified_header_built[0] = True
        return modified_headers

    ctx = mp.get_context("spawn")
    pool = ctx.Pool(
        processes=NUM_PARSE_WORKERS,
        initializer=_init_worker,
        initargs=(key_col_indices, float_col_indices, headers),
    )

    try:
        for batch in pool.imap_unordered(
            _hash_current_chunk,
            _iter_csv_chunks(CURRENT_CSV),
            chunksize=1,
        ):
            for key_hash, payload_hash, current_fields in batch:
                baseline_ph = store.get_payload_hash(key_hash)

                # ── INSERTION ─────────────────────────────────────────────
                if baseline_ph is None:
                    buf = io.StringIO()
                    csv.writer(buf, quoting=csv.QUOTE_MINIMAL).writerow(current_fields)
                    try:
                        inserted_q.put(
                            buf.getvalue().rstrip("\r\n"),
                            timeout=WRITER_QUEUE_TIMEOUT,
                        )
                    except queue.Full:
                        log.warning("inserted_q full — applying backpressure; retrying.")
                        inserted_q.put(buf.getvalue().rstrip("\r\n"), block=True)
                    stats["inserts"] += 1

                # ── UNCHANGED ─────────────────────────────────────────────
                elif baseline_ph == payload_hash:
                    visited_keys.add(key_hash)
                    stats["unchanged"] += 1

                # ── MODIFICATION ──────────────────────────────────────────
                else:
                    visited_keys.add(key_hash)
                    baseline_row_csv = store.get_row(key_hash)
                    if baseline_row_csv is None:
                        log.error(
                            "key_hash %d: payload mismatch but baseline row "
                            "not found in store — skipping.",
                            key_hash,
                        )
                        stats["errors"] += 1
                        continue

                    # Parse stored baseline row back into fields
                    baseline_fields = next(
                        csv.reader(
                            [baseline_row_csv],
                            delimiter=CSV_DELIMITER,
                            quotechar=CSV_QUOTECHAR,
                        )
                    )

                    diff = _build_field_diff(
                        baseline_fields,
                        current_fields,
                        headers,
                        float_col_indices,
                    )
                    mod_hdrs = _get_modified_headers(diff)
                    diff["_headers"] = mod_hdrs   # writer needs this

                    try:
                        modified_q.put(diff, timeout=WRITER_QUEUE_TIMEOUT)
                    except queue.Full:
                        log.warning("modified_q full — applying backpressure; retrying.")
                        modified_q.put(diff, block=True)
                    stats["mods"] += 1

            total = stats["inserts"] + stats["mods"] + stats["unchanged"]
            if total % MEMORY_CHECK_INTERVAL == 0 and total > 0:
                import psutil
                rss = psutil.Process().memory_info().rss / 1024 ** 3
                log.debug(
                    "Phase 2 | rows=%d  ins=%d  mod=%d  unch=%d  heap=%.2f GB",
                    total,
                    stats["inserts"],
                    stats["mods"],
                    stats["unchanged"],
                    rss,
                )

    finally:
        pool.close()
        pool.join()

    elapsed = time.perf_counter() - t0
    total = stats["inserts"] + stats["mods"] + stats["unchanged"]
    log.info(
        "Phase 2 complete | %d rows in %.1f s | "
        "inserted=%d  modified=%d  unchanged=%d  errors=%d",
        total,
        elapsed,
        stats["inserts"],
        stats["mods"],
        stats["unchanged"],
        stats["errors"],
    )
    return visited_keys
