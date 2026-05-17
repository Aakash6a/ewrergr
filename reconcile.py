"""
reconcile.py — Enterprise Financial Reconciliation Engine
==========================================================
Entry point.  Orchestrates all three phases:

  ┌──────────────────────────────────────────────────────────────────────┐
  │  PHASE 1 — MAP                                                       │
  │  Stream Baseline.csv → parallel hash → BaselineIndexStore (+ DuckDB)│
  │                                                                      │
  │  PHASE 2 — REDUCE  (concurrent with writer threads)                 │
  │  Stream Current.csv → diff against index →                          │
  │       inserted_q  ──→  InsertedWriterThread → inserted.csv          │
  │       modified_q  ──→  ModifiedWriterThread → modified.csv          │
  │                                                                      │
  │  PHASE 3 — DELETIONS                                                 │
  │  baseline_keys − visited_keys → DuckDB fetch →                      │
  │       deleted_q   ──→  DeletedWriterThread  → deleted.csv           │
  │                                                                      │
  │  All writer threads drain queues asynchronously (backpressure model)│
  └──────────────────────────────────────────────────────────────────────┘

LANGUAGE CHOICE RATIONALE — Python over Java:
  1. DuckDB's native out-of-core SQL engine handles 4+ GB files without
     materialising them in RAM, achieving true zero-copy I/O that Java's
     heap-allocated byte buffers cannot match under a 12 GB ceiling.
  2. Polars/xxHash operate on contiguous Arrow/byte buffers via compiled
     Rust/C extensions, delivering near-C throughput (>2 GB/s parse,
     >10 GB/s hash) while Python's multiprocessing entirely bypasses the
     GIL — eliminating Java's stop-the-world GC pauses on large heaps.
  3. Python's psutil + queue backpressure give us fine-grained, real-time
     RSS monitoring and adaptive spill-to-disk in ~10 lines of code,
     whereas equivalent Java memory management requires custom off-heap
     allocators, ByteBuffer pools, and JVM flag tuning.

USAGE:
    python reconcile.py
    python reconcile.py --baseline path/to/b.csv --current path/to/c.csv
    python reconcile.py --pk account_id transaction_id
"""

from __future__ import annotations
import argparse
import logging
import sys
import time

from logger_setup import configure_logging
from schema_validator import validate_schema, SchemaError
from index_store import BaselineIndexStore
from phase1_indexer import run_phase1
from phase2_differ import run_phase2
from output_writers import WriterManager, resolve_deletions

log = logging.getLogger("reconcile")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Enterprise CSV Reconciliation Engine",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--baseline", default=None,
        help="Path to Baseline CSV (overrides config.BASELINE_CSV)",
    )
    parser.add_argument(
        "--current", default=None,
        help="Path to Current CSV (overrides config.CURRENT_CSV)",
    )
    parser.add_argument(
        "--pk", nargs="+", default=None,
        metavar="COLUMN",
        help="Primary key column name(s). Default: first column.",
    )
    parser.add_argument(
        "--chunk-size", type=int, default=None,
        help="Override CHUNK_SIZE_ROWS from config.",
    )
    return parser.parse_args()


def _apply_overrides(args: argparse.Namespace) -> None:
    """Push CLI overrides into the config module before any import uses them."""
    import config
    if args.baseline:
        config.BASELINE_CSV = args.baseline
    if args.current:
        config.CURRENT_CSV = args.current
    if args.pk:
        config.PRIMARY_KEY_COLUMNS = args.pk
    if args.chunk_size:
        config.CHUNK_SIZE_ROWS = args.chunk_size


# ---------------------------------------------------------------------------
# Main pipeline
# ---------------------------------------------------------------------------

def main() -> int:
    configure_logging()
    args = _parse_args()
    _apply_overrides(args)

    wall_start = time.perf_counter()
    log.info("=" * 70)
    log.info("Reconciliation Engine starting")
    log.info("=" * 70)

    # ── Pre-flight schema check ──────────────────────────────────────────
    try:
        schema_report = validate_schema()
    except SchemaError as exc:
        log.error("Schema validation failed — aborting: %s", exc)
        return 1

    # ── Initialise the adaptive baseline index store ─────────────────────
    store = BaselineIndexStore()

    # ── Start output writer threads BEFORE Phase 2 begins ────────────────
    # Writers start immediately so they're ready to drain queues the moment
    # Phase 2 produces its first result.
    manager = WriterManager(base_headers=schema_report.baseline_headers)
    manager.start()

    exit_code = 0
    try:
        # ── PHASE 1: Index Baseline ──────────────────────────────────────
        headers, key_col_indices, float_col_indices = run_phase1(store)

        # ── PHASE 2: Diff Current ────────────────────────────────────────
        visited_keys = run_phase2(
            store=store,
            headers=headers,
            key_col_indices=key_col_indices,
            float_col_indices=float_col_indices,
            inserted_q=manager.inserted_q,
            modified_q=manager.modified_q,
        )

        # ── PHASE 3: Deletions ───────────────────────────────────────────
        resolve_deletions(
            store=store,
            visited_keys=visited_keys,
            deleted_q=manager.deleted_q,
        )

    except FileNotFoundError as exc:
        log.error("Input file not found: %s", exc)
        exit_code = 2
    except Exception as exc:  # pylint: disable=broad-except
        log.exception("Unexpected error: %s", exc)
        exit_code = 3
    finally:
        # ── Signal writers to stop and wait for all queued rows to flush ──
        manager.stop_and_wait()
        store.close()

    wall_elapsed = time.perf_counter() - wall_start
    log.info("=" * 70)
    log.info(
        "Reconciliation complete in %.1f s | exit_code=%d",
        wall_elapsed,
        exit_code,
    )
    log.info("Output files: inserted.csv  deleted.csv  modified.csv")
    log.info("=" * 70)
    return exit_code


if __name__ == "__main__":
    # multiprocessing on Windows/macOS requires this guard.
    import multiprocessing
    multiprocessing.freeze_support()
    sys.exit(main())
