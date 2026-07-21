"""
Turns raw Postgres stats into actionable output:
  - ranked slow queries
  - naive index recommendations based on scan patterns + parsed WHERE/JOIN columns
"""
import re

from config import SLOW_QUERY_MS_THRESHOLD, SEQ_SCAN_RATIO_THRESHOLD, MIN_TABLE_ROWS_FOR_INDEX_ADVICE

# Naive column extraction from WHERE / JOIN ... ON clauses. This is intentionally
# simple (regex, not a real SQL parser) — good enough to surface candidates for
# a human to confirm, not a substitute for EXPLAIN ANALYZE.
_WHERE_COL_RE = re.compile(r"\bWHERE\b\s+([a-zA-Z_][a-zA-Z0-9_]*)\s*(=|<|>|<=|>=|IN|LIKE)", re.IGNORECASE)
_JOIN_COL_RE = re.compile(r"\bON\b\s+[a-zA-Z_][a-zA-Z0-9_.]*\.([a-zA-Z_][a-zA-Z0-9_]*)\s*=", re.IGNORECASE)
_TABLE_RE = re.compile(r"\bFROM\b\s+([a-zA-Z_][a-zA-Z0-9_]*)", re.IGNORECASE)


def rank_slow_queries(query_stats: list, limit: int = 15):
    """
    Rank queries by a blended score: total time spent matters most, but a query
    called 100k times at 2ms each is a different problem than one called 10 times
    at 4000ms each, so we surface both views.
    """
    if not isinstance(query_stats, list):
        return {
            "by_total_time": [],
            "by_mean_time": [],
            "threshold_ms": SLOW_QUERY_MS_THRESHOLD,
            "error": "Query stats not available"
        }

    # Clean up empty or none rows from stats
    valid_stats = [q for q in query_stats if isinstance(q, dict)]

    slow = [q for q in valid_stats if q.get("mean_exec_time", 0) >= SLOW_QUERY_MS_THRESHOLD]
    slow_by_total = sorted(valid_stats, key=lambda q: q.get("total_exec_time", 0), reverse=True)[:limit]
    slow_by_mean = sorted(slow, key=lambda q: q.get("mean_exec_time", 0), reverse=True)[:limit]

    return {
        "by_total_time": slow_by_total,
        "by_mean_time": slow_by_mean,
        "threshold_ms": SLOW_QUERY_MS_THRESHOLD,
    }


def _extract_candidate_columns(query_text: str):
    cols = set()
    if not query_text or not isinstance(query_text, str):
        return cols
    for m in _WHERE_COL_RE.finditer(query_text):
        cols.add(m.group(1).lower())
    for m in _JOIN_COL_RE.finditer(query_text):
        cols.add(m.group(1).lower())
    return cols


def _extract_table(query_text: str):
    if not query_text or not isinstance(query_text, str):
        return None
    m = _TABLE_RE.search(query_text)
    return m.group(1).lower() if m else None


def recommend_indexes(table_scan_stats: list, index_candidates: list, query_stats: list):
    """
    Combine three signals:
      1. Tables with a high seq_scan-to-idx_scan ratio (scan-heavy tables)
      2. Table size big enough that a seq scan is actually expensive
      3. Columns that appear in WHERE/JOIN clauses of slow queries against that table,
         which are NOT already indexed
    """
    if not isinstance(table_scan_stats, list) or not isinstance(index_candidates, list) or not isinstance(query_stats, list):
        return []

    valid_candidates = [r for r in index_candidates if isinstance(r, dict)]
    valid_scans = [r for r in table_scan_stats if isinstance(r, dict)]
    valid_queries = [r for r in query_stats if isinstance(r, dict)]

    indexed_cols_by_table = {
        row["table_name"]: set(c.lower() for c in (row.get("indexed_columns") or []))
        for row in valid_candidates if "table_name" in row
    }

    # Map table -> candidate columns pulled from slow query text
    cols_from_queries = {}
    for q in valid_queries:
        query_text = q.get("query")
        if not query_text:
            continue
        table = _extract_table(query_text)
        if not table:
            continue
        cols = _extract_candidate_columns(query_text)
        if cols:
            cols_from_queries.setdefault(table, set()).update(cols)

    recommendations = []
    for row in valid_scans:
        table = row.get("table_name")
        if not table:
            continue
        seq_scan = row.get("seq_scan") or 0
        idx_scan = row.get("idx_scan") or 0
        total = seq_scan + idx_scan
        est_rows = row.get("estimated_rows") or 0

        if total == 0 or est_rows < MIN_TABLE_ROWS_FOR_INDEX_ADVICE:
            continue

        seq_ratio = seq_scan / total
        if seq_ratio < SEQ_SCAN_RATIO_THRESHOLD:
            continue

        already_indexed = indexed_cols_by_table.get(table, set())
        candidate_cols = cols_from_queries.get(table, set()) - already_indexed

        recommendations.append({
            "table": table,
            "seq_scan_ratio": round(seq_ratio, 3),
            "seq_scan_count": seq_scan,
            "estimated_rows": est_rows,
            "suggested_columns": sorted(candidate_cols) if candidate_cols else None,
            "confidence": "high" if candidate_cols else "low",
            "note": (
                f"Table is scanned sequentially {seq_ratio:.0%} of the time across "
                f"~{est_rows:,} rows."
                + (f" Columns {sorted(candidate_cols)} appear in filters but aren't indexed."
                   if candidate_cols else
                   " No un-indexed filter columns detected in tracked queries yet — "
                   "seq scans may still be legitimate for this table's access pattern.")
            ),
        })

    recommendations.sort(key=lambda r: (r["confidence"] == "low", -r["seq_scan_count"]))
    return recommendations
