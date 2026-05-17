"""
hashing.py — High-Performance 64-bit Row Hashing
==================================================
Uses xxHash64 (via the `xxhash` package) for both key and payload hashing.

WHY xxHash64?
  • ~10 GB/s throughput — 50–100× faster than MD5/SHA-256.
  • Excellent avalanche properties → collision rate ≈ 1/2^64.
  • Deterministic across Python runs (unlike the built-in hash()).

FLOAT NORMALISATION:
  Currency fields (e.g., 1.10000000001 vs 1.10000000002) must hash
  identically when they differ only by floating-point representation
  noise.  We round them to ROUND_DIGITS decimal places before hashing,
  which is safe for financial data (typically ≤ 10 significant decimals).
"""

from __future__ import annotations
import struct

try:
    import xxhash as _xxhash
    _HAS_XXHASH = True
except ImportError:
    import hashlib as _hashlib
    _HAS_XXHASH = False

from config import FLOAT_EPSILON     # noqa: F401 (re-exported for callers)

# Decimal places used when normalising float fields before hashing.
# 10 d.p. covers all common financial precision requirements.
_FLOAT_ROUND_DIGITS = 10

# Non-printable byte separators prevent key-field collision:
#   ('a', 'bc') and ('ab', 'c') must NOT produce the same key hash.
_KEY_SEP     = b"\x00"
_PAYLOAD_SEP = b"\x01"


# ---------------------------------------------------------------------------
# Internal hash primitive
# ---------------------------------------------------------------------------

def _h64(data: bytes) -> int:
    """Return an unsigned 64-bit integer hash of *data*."""
    if _HAS_XXHASH:
        return _xxhash.xxh64(data).intdigest()
    # Fallback: BLAKE2b truncated to 8 bytes — still collision-resistant.
    h = _hashlib.blake2b(data, digest_size=8)
    return struct.unpack(">Q", h.digest())[0]


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def compute_key_hash(key_fields: list[str]) -> int:
    """
    Compute a 64-bit hash of the composite primary key.

    Each field is stripped of leading/trailing whitespace before hashing
    so that '  TXN001  ' and 'TXN001' resolve to the same key.

    Args:
        key_fields: Ordered list of string values for the PK columns.

    Returns:
        Unsigned 64-bit integer hash.
    """
    raw = _KEY_SEP.join(f.strip().encode("utf-8") for f in key_fields)
    return _h64(raw)


def compute_payload_hash(
    fields: list[str],
    float_col_indices: frozenset[int],
) -> int:
    """
    Compute a 64-bit hash of the full row payload.

    Float/currency fields are normalised (stripped → parsed → rounded) so
    that values that differ only by representation noise hash identically,
    while truly different values always produce distinct hashes.

    Args:
        fields:           All column values as raw strings.
        float_col_indices: Set of 0-based column indices that are float fields.

    Returns:
        Unsigned 64-bit integer hash.
    """
    parts: list[bytes] = []
    for idx, field in enumerate(fields):
        stripped = field.strip()
        if idx in float_col_indices:
            try:
                normed = f"{round(float(stripped), _FLOAT_ROUND_DIGITS):.{_FLOAT_ROUND_DIGITS}f}"
                parts.append(normed.encode("utf-8"))
                continue
            except (ValueError, OverflowError):
                pass  # fall through to string path
        parts.append(stripped.encode("utf-8"))

    return _h64(_PAYLOAD_SEP.join(parts))


def field_differs(
    baseline_val: str,
    current_val: str,
    is_float: bool,
    epsilon: float = FLOAT_EPSILON,
) -> bool:
    """
    Determine whether two field values differ, respecting float tolerance.

    For float fields, returns True only when |a - b| > epsilon.
    For all other fields, returns True on a case-sensitive string mismatch
    after stripping whitespace.
    """
    a = baseline_val.strip()
    b = current_val.strip()
    if a == b:
        return False
    if is_float:
        try:
            return abs(float(a) - float(b)) > epsilon
        except (ValueError, OverflowError):
            pass
    return True
