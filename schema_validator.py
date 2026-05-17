"""
schema_validator.py — Pre-Flight Schema Validation
====================================================
Reads only the first line of each CSV file to compare headers.
Called before any heavy I/O so mismatches surface immediately,
without wasting time indexing an incompatible file.

BEHAVIOUR:
  • Identical headers                → OK, returns headers.
  • Current has extra columns        → WARNING logged; extra cols are ignored.
  • Current is missing columns       → WARNING logged; missing cols default to "".
  • Completely different column set  → ERROR logged; raises SchemaError.
  • Column order differs             → WARNING logged; reconciliation proceeds
                                       using column-name matching (not position).

The engine never hard-crashes on schema divergence — it logs and continues
so that valid rows are still reconciled.
"""

from __future__ import annotations
import csv
import logging
from dataclasses import dataclass, field

from config import (
    BASELINE_CSV,
    CURRENT_CSV,
    CSV_DELIMITER,
    CSV_ENCODING,
    CSV_ERRORS,
    CSV_QUOTECHAR,
)

log = logging.getLogger(__name__)


class SchemaError(RuntimeError):
    """Raised when the two files are so structurally incompatible that
    reconciliation cannot produce meaningful output."""


@dataclass
class SchemaReport:
    baseline_headers: list[str]
    current_headers:  list[str]
    common_columns:   list[str] = field(default_factory=list)
    extra_in_current: list[str] = field(default_factory=list)
    missing_in_current: list[str] = field(default_factory=list)
    order_mismatch: bool = False
    compatible: bool = True


def _read_header(file_path: str) -> list[str]:
    """Return stripped header column names from the first line of a CSV."""
    with open(file_path, encoding=CSV_ENCODING, errors=CSV_ERRORS) as fh:
        line = fh.readline()
    row = next(csv.reader([line], delimiter=CSV_DELIMITER, quotechar=CSV_QUOTECHAR))
    return [col.strip() for col in row]


def validate_schema() -> SchemaReport:
    """
    Compare the headers of Baseline.csv and Current.csv.

    Logs findings and returns a SchemaReport.  Raises SchemaError only
    if there is zero column overlap between the two files.
    """
    baseline_hdrs = _read_header(BASELINE_CSV)
    current_hdrs  = _read_header(CURRENT_CSV)

    report = SchemaReport(
        baseline_headers=baseline_hdrs,
        current_headers=current_hdrs,
    )

    b_set = set(baseline_hdrs)
    c_set = set(current_hdrs)

    report.common_columns    = [h for h in baseline_hdrs if h in c_set]
    report.extra_in_current  = [h for h in current_hdrs  if h not in b_set]
    report.missing_in_current = [h for h in baseline_hdrs if h not in c_set]
    report.order_mismatch    = (baseline_hdrs != current_hdrs) and (
        sorted(baseline_hdrs) == sorted(current_hdrs)
    )

    # ── Completely disjoint schemas ──────────────────────────────────────
    if not report.common_columns:
        report.compatible = False
        msg = (
            "FATAL: Baseline.csv and Current.csv share NO common columns. "
            f"Baseline={baseline_hdrs}, Current={current_hdrs}"
        )
        log.error(msg)
        raise SchemaError(msg)

    # ── Structural warnings ──────────────────────────────────────────────
    if baseline_hdrs == current_hdrs:
        log.info("Schema validation passed — headers are identical (%d cols).", len(baseline_hdrs))
    else:
        if report.extra_in_current:
            log.warning(
                "Current.csv has %d extra column(s) not in Baseline: %s — "
                "these columns will be included in inserted.csv but ignored "
                "in diff comparisons.",
                len(report.extra_in_current),
                report.extra_in_current,
            )
        if report.missing_in_current:
            log.warning(
                "Current.csv is missing %d column(s) present in Baseline: %s — "
                "affected diff comparisons will treat missing values as empty strings.",
                len(report.missing_in_current),
                report.missing_in_current,
            )
        if report.order_mismatch:
            log.warning(
                "Column order differs between files. "
                "Reconciliation will match by column NAME, not position."
            )

    return report
