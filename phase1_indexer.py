"""
phase1_indexer.py — MAP Phase: Stream & Index Baseline.csv
===========================================================
Reads Baseline.csv in sequential chunks of CHUNK_SIZE_ROWS rows.
Each chunk is dispatched to a pool of worker processes that:
  1. Parse the CSV rows.
  2. Compute key_hash  = xxh64(composite_primary_key_bytes).
  3. Compute payload_hash = xxh64(normalised_row_bytes).
  4. Return (key_hash, payload_hash, row_as_csv_str) tuples.

The main thread collects results and feeds them to BaselineIndexStore.

PARALLELISM MODEL:
  We use multiprocessing.pool.Pool (not threads) to bypass the GIL for
  CPU-bound hashing.  Each worker receives a plain list of string rows —
  no shared memory required — so there is no lock contention.

MEMORY SAFETY:
  Chunks are submitted to the pool one at a time; the main thread calls
  pool.imap_unordered to get results incrementally, so at most
  2 × CHUNK_SIZE_ROWS rows are live in any worker at once.

SCHEMA DETECTION:
  The header row is read separately before chunking, so workers only
  see data rows.  Float column indices are detected from the header and
  passed to every worker via the initializer.
"""

from __future__ import annotations
import csv
import io
import logging
import multiprocessing as mp
import time
from pathlib import Path
from typing import Iterator

from config import (
    BASELINE_CSV,
    CHUNK_SIZE_ROWS,
    CSV_DELIMITER,
    CSV_ENCODING,
    CSV_ERRORS,
    CSV_QUOTECHAR,
    FLOAT_FIELD_PATTERNS,
    MEMORY_CHECK_INTERVAL,
    NUM_PARSE_WORKERS,
    PRIMARY_KEY_COLUMNS,
)
from hashing import compute_key_hash, compute_payload_hash
from index_store import BaselineIndexStore

log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Worker-process initialiser — stores shared state in process-global vars
# ---------------------------------------------------------------------------

_worker_key_col_indices: list[int] = []
_worker_float_col_indices: frozenset[int] = frozenset()
_worker_headers: list[str] = []


def _init_worker(
    key_col_indices: list[int],
    float_col_indices: frozenset[int],
    headers: list[str],
) -> None:
    """Pool initialiser: store schema metadata in each worker's global scope."""
    global _worker_key_col_indices, _worker_float_col_indices, _worker_headers
    _worker_key_col_indices   = key_col_indices
    _worker_float_col_indices = float_col_indices
    _worker_headers           = headers


# ---------------------------------------------------------------------------
# Worker function — hashes one chunk of raw CSV row strings
# ---------------------------------------------------------------------------

def _hash_chunk(
    raw_rows: list[str],
) -> list[tuple[int, int, str]]:
    """
    Process one chunk of raw CSV lines (data rows, no header).

    Returns:
        List of (key_hash, payload_hash, original_row_str) tuples.
        Malformed rows are skipped; errors are printed to stderr
        (collected by the main process via the log capture pipe).
    """
    results: list[tuple[int, int, str]] = []
    reader = csv.reader(raw_rows, delimiter=CSV_DELIMITER, quotechar=CSV_QUOTECHAR)

    for lineno, fields in enumerate(reader, start=1):
        try:
            # Guard: column count must match header
            if len(fields) != len(_worker_headers):
                print(
                    f"[WARN] Baseline worker: expected {len(_worker_headers)} cols, "
                    f"got {len(fields)} — skipping row {lineno}",
                    flush=True,
                )
                continue

            key_fields = [fields[i] for i in _worker_key_col_indices]
            kh = compute_key_hash(key_fields)
            ph = compute_payload_hash(fields, _worker_float_col_indices)

            # Reconstruct a canonical CSV string for the row store.
            # Using csv.writer ensures proper quoting of embedded commas/quotes.
            buf = io.StringIO()
            csv.writer(buf, quoting=csv.QUOTE_MINIMAL).writerow(
                [f.strip() for f in fields]
            )
            row_csv = buf.getvalue().rstrip("\r\n")

            results.append((kh, ph, row_csv))

        except Exception as exc:  # pylint: disable=broad-except
            print(f"[ERROR] Baseline worker row {lineno}: {exc}", flush=True)

    return results


# ---------------------------------------------------------------------------
# Schema helpers
# ---------------------------------------------------------------------------

def _resolve_schema(
    headers: list[str],
) -> tuple[list[int], frozenset[int]]:
    """
    Given the CSV header row, return:
      key_col_indices   — 0-based column positions for the primary key.
      float_col_indices — 0-based column positions for float/currency fields.
    """
    lower_headers = [h.strip().lower() for h in headers]

    # Primary key column resolution
    if PRIMARY_KEY_COLUMNS:
        key_col_indices = []
        for pk_col in PRIMARY_KEY_COLUMNS:
            try:
                key_col_indices.append(lower_headers.index(pk_col.lower()))
            except ValueError:
                raise ValueError(
                    f"Primary key column '{pk_col}' not found in header: {headers}"
                ) from None
    else:
        # Default: first column
        key_col_indices = [0]
        log.info("PRIMARY_KEY_COLUMNS not set — using column '%s' as PK.", headers[0])

    # Float column detection
    float_col_indices = frozenset(
        i
        for i, h in enumerate(lower_headers)
        if any(pattern in h for pattern in FLOAT_FIELD_PATTERNS)
    )
    log.info(
        "Schema resolved | PK cols=%s  Float cols=%s",
        [headers[i] for i in key_col_indices],
        [headers[i] for i in float_col_indices],
    )
    return key_col_indices, float_col_indices


# ---------------------------------------------------------------------------
# Chunk generator — yields lists of raw CSV lines (no header)
# ---------------------------------------------------------------------------

def _iter_csv_chunks(file_path: str) -> Iterator[list[str]]:
    """Yield successive lists of raw CSV lines, each up to CHUNK_SIZE_ROWS."""
    chunk: list[str] = []
    with open(file_path, encoding=CSV_ENCODING, errors=CSV_ERRORS) as fh:
        next(fh)  # skip header (already consumed by caller)
        for line in fh:
            chunk.append(line)
            if len(chunk) >= CHUNK_SIZE_ROWS:
                yield chunk
                chunk = []
    if chunk:
        yield chunk


# ---------------------------------------------------------------------------
# Main Phase-1 entry point
# ---------------------------------------------------------------------------

def run_phase1(store: BaselineIndexStore) -> tuple[list[str], list[int], frozenset[int]]:
    """
    Stream Baseline.csv, hash every row, and populate *store*.

    Returns:
        headers           — column names (for Phase 2 and output writers)
        key_col_indices   — PK column positions
        float_col_indices — float column positions
    """
    path = Path(BASELINE_CSV)
    if not path.exists():
        raise FileNotFoundError(f"Baseline file not found: {BASELINE_CSV}")

    file_size_gb = path.stat().st_size / 1024 ** 3
    log.info("Phase 1 — Indexing Baseline.csv  (%.2f GB)", file_size_gb)
    t0 = time.perf_counter()

    # ── 1. Read header ──────────────────────────────────────────────────
    with open(BASELINE_CSV, encoding=CSV_ENCODING, errors=CSV_ERRORS) as fh:
        header_line = fh.readline()
    headers = next(csv.reader([header_line], delimiter=CSV_DELIMITER, quotechar=CSV_QUOTECHAR))
    headers = [h.strip() for h in headers]

    key_col_indices, float_col_indices = _resolve_schema(headers)

    # ── 2. Launch worker pool ───────────────────────────────────────────
    total_rows   = 0
    total_chunks = 0

    ctx = mp.get_context("spawn")   # "spawn" is safer than "fork" on all OSes
    pool = ctx.Pool(
        processes=NUM_PARSE_WORKERS,
        initializer=_init_worker,
        initargs=(key_col_indices, float_col_indices, headers),
    )

    try:
        # imap_unordered: results stream back as workers finish; no memory spike.
        for batch in pool.imap_unordered(
            _hash_chunk,
            _iter_csv_chunks(BASELINE_CSV),
            chunksize=1,          # submit one CSV chunk to one worker at a time
        ):
            store.bulk_put(batch)
            total_rows   += len(batch)
            total_chunks += 1

            if total_rows % MEMORY_CHECK_INTERVAL == 0:
                import psutil
                rss = psutil.Process().memory_info().rss / 1024 ** 3
                log.debug(
                    "Phase 1 | rows=%d  chunks=%d  heap=%.2f GB",
                    total_rows, total_chunks, rss,
                )

    finally:
        pool.close()
        pool.join()

    elapsed = time.perf_counter() - t0
    log.info(
        "Phase 1 complete | indexed %d rows in %.1f s  (%.0f rows/s)",
        total_rows,
        elapsed,
        total_rows / elapsed if elapsed > 0 else 0,
    )
    return headers, key_col_indices, float_col_indices
