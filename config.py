"""
config.py — Hardware-Tuned Configuration
=========================================
All tuneable constants in one place.  Adjust PRIMARY_KEY_COLUMNS and
FLOAT_FIELD_PATTERNS before running against your actual schema.

Machine target: Intel Core i5 (4-10 physical cores), 24 GB RAM.
Hard rule   : Python process must never exceed MEMORY_LIMIT_BYTES.
"""

import os

# ---------------------------------------------------------------------------
# File paths
# ---------------------------------------------------------------------------
BASELINE_CSV  = "Baseline.csv"
CURRENT_CSV   = "Current.csv"
INSERTED_CSV  = "inserted.csv"
DELETED_CSV   = "deleted.csv"
MODIFIED_CSV  = "modified.csv"
DUCKDB_PATH   = "reconcile_store.duckdb"   # temp disk-backed KV store
LOG_FILE      = "reconciliation.log"

# ---------------------------------------------------------------------------
# Primary key
# Set to a list of column names for a composite key, e.g. ['txn_id','acct_id']
# Leave as None → the engine auto-uses the FIRST column as the primary key.
# ---------------------------------------------------------------------------
PRIMARY_KEY_COLUMNS: list[str] | None = None

# ---------------------------------------------------------------------------
# Memory budget
# We target ≤ 10 GB for the Python process, leaving 2 GB headroom before
# the 12 GB hard ceiling (the other 12 GB is reserved for the OS).
# ---------------------------------------------------------------------------
MEMORY_LIMIT_BYTES    = 10 * 1024 ** 3   # 10 GB
MEMORY_SPILL_RATIO    = 0.85             # spill to DuckDB when this % is reached
MEMORY_CHECK_INTERVAL = 10_000           # rows between psutil checks

# ---------------------------------------------------------------------------
# Parallelism
# Leave 1 logical core for the main I/O thread and 1 for the OS.
# ---------------------------------------------------------------------------
_logical_cores         = os.cpu_count() or 4
NUM_PARSE_WORKERS      = max(2, min(8, _logical_cores - 2))
CHUNK_SIZE_ROWS        = 50_000   # rows per streaming chunk fed to workers

# ---------------------------------------------------------------------------
# Backpressure — bounded output queues
# Writer threads drain these queues; producers block when full (= backpressure).
# ---------------------------------------------------------------------------
WRITER_QUEUE_MAXSIZE = 500   # max chunks enqueued per output file
WRITER_QUEUE_TIMEOUT = 10.0  # seconds; raises queue.Full → triggers back-off

# ---------------------------------------------------------------------------
# Financial precision
# Fields whose NAMES (case-insensitive) contain any of these substrings are
# treated as float/currency and compared with FLOAT_EPSILON tolerance.
# ---------------------------------------------------------------------------
FLOAT_EPSILON        = 1e-9
FLOAT_FIELD_PATTERNS = frozenset({
    "amount", "price", "rate", "balance", "fee",
    "cost",   "value", "total", "tax",    "charge",
})

# ---------------------------------------------------------------------------
# CSV parsing
# ---------------------------------------------------------------------------
CSV_ENCODING       = "utf-8"
CSV_ERRORS         = "replace"     # replace undecodable bytes instead of crash
CSV_QUOTECHAR      = '"'
CSV_DELIMITER      = ","
