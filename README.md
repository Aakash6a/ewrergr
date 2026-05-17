# Enterprise Financial CSV Reconciliation Engine

Compares two ~4 GB CSV files (`Baseline.csv` vs `Current.csv`) on a
mid-tier machine (Intel i5, 24 GB RAM) and emits three delta files:

| Output file | Contents |
|---|---|
| `inserted.csv` | Rows present in Current but absent in Baseline |
| `deleted.csv` | Rows present in Baseline but absent in Current |
| `modified.csv` | Rows in both files with at least one changed field value |

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         RECONCILIATION ENGINE                           │
│                                                                         │
│  ╔══════════════════════════════════════════════════╗                   │
│  ║  PHASE 1 — MAP  (multiprocessing.Pool)           ║                   │
│  ║                                                  ║                   │
│  ║  Baseline.csv ──► chunk[50K] ──► Worker[0..N]   ║                   │
│  ║                                    │             ║                   │
│  ║                             xxHash64(key)        ║                   │
│  ║                             xxHash64(payload)    ║                   │
│  ║                                    │             ║                   │
│  ║                      ┌─────────────▼──────────┐  ║                   │
│  ║                      │ BaselineIndexStore      │  ║                   │
│  ║                      │  mem: {kh→ph} dict      │  ║                   │
│  ║                      │  disk: DuckDB row store  │  ║                   │
│  ║                      │  (spill when RSS > 8.5G) │  ║                   │
│  ║                      └────────────────────────┘  ║                   │
│  ╚══════════════════════════════════════════════════╝                   │
│                                                                         │
│  ╔══════════════════════════════════════════════════╗                   │
│  ║  PHASE 2 — REDUCE  (multiprocessing.Pool)        ║                   │
│  ║                                                  ║                   │
│  ║  Current.csv ──► chunk[50K] ──► Worker[0..N]    ║                   │
│  ║                                    │             ║                   │
│  ║                             (kh, ph, fields)     ║                   │
│  ║                                    │             ║                   │
│  ║          ┌─────────────────────────▼──────────┐  ║                   │
│  ║          │         Index Lookup               │  ║                   │
│  ║          │  kh NOT found  ──► inserted_q ──►──╫──╫─► InsertedWriter  │
│  ║          │  kh found, ph==  ──► discard       ║  ║                   │
│  ║          │  kh found, ph!=  ──► modified_q ──►╫──╫─► ModifiedWriter  │
│  ║          └────────────────────────────────────┘  ║                   │
│  ╚══════════════════════════════════════════════════╝                   │
│                                                                         │
│  ╔══════════════════════════════════════════════════╗                   │
│  ║  PHASE 3 — DELETIONS                             ║                   │
│  ║                                                  ║                   │
│  ║  all_baseline_keys − visited_keys                ║                   │
│  ║       └──► DuckDB bulk fetch ──► deleted_q ─────╫──► DeletedWriter  │
│  ╚══════════════════════════════════════════════════╝                   │
│                                                                         │
│  ┌──────────────────────────────────────────────────────────────────┐  │
│  │  BOUNDED QUEUES  (backpressure = WRITER_QUEUE_MAXSIZE = 500)     │  │
│  │  Writer threads drain queues asynchronously.                     │  │
│  │  If queue full → producer blocks → CPU cores throttle naturally. │  │
│  └──────────────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────┘
```

---

## Memory Budget (24 GB machine)

| Component | Budget |
|---|---|
| OS + system processes | 12 GB (reserved) |
| Python process hard ceiling | 12 GB |
| Hash index dict (13M rows × 200 B) | ~2.6 GB |
| Visited-key set (13M ints) | ~500 MB |
| Active chunk buffers (2 × 50K × 300 B) | ~30 MB |
| DuckDB row store | Disk-only |
| **Total in-heap peak** | **~4 GB** (well under 10 GB spill threshold) |

If the hash index would exceed 8.5 GB, the `BaselineIndexStore` automatically
spills overflow entries to DuckDB, keeping the Python heap safe.

---

## File Structure

```
reconciliation_engine/
├── reconcile.py          ← Entry point; CLI; pipeline orchestration
├── config.py             ← All tuneable constants
├── hashing.py            ← xxHash64 key/payload hashing + float normalisation
├── index_store.py        ← Adaptive in-memory + DuckDB baseline store
├── phase1_indexer.py     ← MAP: stream + hash Baseline.csv
├── phase2_differ.py      ← REDUCE: diff Current.csv vs index
├── output_writers.py     ← Async writer threads + Phase 3 deletion resolver
├── schema_validator.py   ← Pre-flight column-header checks
├── logger_setup.py       ← Rotating log file + console handler
└── requirements.txt
```

---

## Quick Start

```bash
# Install dependencies
pip install -r requirements.txt

# Run with defaults (Baseline.csv / Current.csv in current directory)
python reconcile.py

# Specify custom paths and a composite primary key
python reconcile.py \
    --baseline /data/baseline_2024.csv \
    --current  /data/current_2024.csv \
    --pk       transaction_id account_id

# Override chunk size (e.g. for very wide rows)
python reconcile.py --chunk-size 20000
```

---

## Configuration Reference (`config.py`)

| Constant | Default | Purpose |
|---|---|---|
| `PRIMARY_KEY_COLUMNS` | `None` (→ col 0) | PK column names |
| `CHUNK_SIZE_ROWS` | `50_000` | Rows per worker chunk |
| `NUM_PARSE_WORKERS` | `cpu_count − 2` | Worker pool size |
| `MEMORY_LIMIT_BYTES` | `10 GB` | Hard RSS ceiling |
| `MEMORY_SPILL_RATIO` | `0.85` | Spill to DuckDB above this % |
| `WRITER_QUEUE_MAXSIZE` | `500` | Bounded queue depth |
| `FLOAT_EPSILON` | `1e-9` | Currency comparison tolerance |
| `FLOAT_FIELD_PATTERNS` | `amount, price, …` | Float column name patterns |

---

## Output Format

**`inserted.csv`** — Same columns as the source files.

**`deleted.csv`** — Same columns as the source files (original baseline values).

**`modified.csv`** — Expanded schema:
- `changed_fields` — pipe-separated list of column names that changed.
- For each changed column `col`:
  - `baseline_col` — value in Baseline.csv.
  - `current_col` — value in Current.csv.
- Unchanged columns appear under their original name with their current value.

Example `modified.csv` row:
```
changed_fields,transaction_id,baseline_amount,current_amount,status,...
amount|status,TXN001,100.00,105.00,PENDING,...
```

---

## Language Choice Rationale

Python was selected over Java for three reasons:

1. **DuckDB's out-of-core engine** handles 4+ GB files without materialising
   them in RAM, achieving zero-copy I/O that Java heap-allocated byte buffers
   cannot match under a 12 GB ceiling.

2. **xxHash + multiprocessing** deliver >10 GB/s hashing throughput via
   compiled C/Rust extensions while fully bypassing the GIL — eliminating
   the stop-the-world GC pauses that plague Java on large heaps.

3. **psutil + bounded queues** give fine-grained, real-time memory monitoring
   and adaptive spill-to-disk in ~10 lines, whereas equivalent Java memory
   management requires custom off-heap allocators and JVM flag tuning.
