"""
Collects operational metrics from the PostgreSQL primary:
  - slow / expensive queries from pg_stat_statements
  - table access patterns (sequential vs index scans) for index advice
  - replication lag as seen from the primary's point of view
"""
import psycopg2
import psycopg2.extras

from config import POSTGRES_CONFIG


def _connect():
    return psycopg2.connect(**POSTGRES_CONFIG)


def get_query_stats(limit: int = 25):
    """Return the most expensive queries by total execution time."""
    sql = """
        SELECT
            query,
            calls,
            total_exec_time,
            mean_exec_time,
            rows,
            shared_blks_hit,
            shared_blks_read
        FROM pg_stat_statements
        WHERE query NOT ILIKE '%pg_stat_statements%'
        ORDER BY total_exec_time DESC
        LIMIT %s;
    """
    try:
        with _connect() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(sql, (limit,))
                return [dict(r) for r in cur.fetchall()], None
    except Exception as e:
        return [], f"Failed to fetch query stats (is pg_stat_statements extension installed?): {str(e)}"


def get_table_scan_stats():
    """
    Return per-table scan stats: how often each table is scanned sequentially
    vs via an index. High seq_scan on a large table with low idx_scan is the
    classic "missing index" signature.
    """
    sql = """
        SELECT
            schemaname,
            relname AS table_name,
            seq_scan,
            seq_tup_read,
            idx_scan,
            COALESCE(idx_scan, 0) + COALESCE(seq_scan, 0) AS total_scans,
            n_live_tup AS estimated_rows
        FROM pg_stat_user_tables
        ORDER BY seq_scan DESC;
    """
    try:
        with _connect() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(sql)
                return [dict(r) for r in cur.fetchall()], None
    except Exception as e:
        return [], f"Failed to fetch table scan stats: {str(e)}"


def get_missing_index_candidates():
    """
    Look at WHERE/JOIN-relevant columns already tracked by Postgres itself:
    pg_stat_user_tables tells us WHICH tables are scan-heavy; we cross-reference
    with existing indexes so we don't suggest an index that already exists.
    """
    sql = """
        SELECT
            t.relname AS table_name,
            array_agg(DISTINCT a.attname) FILTER (WHERE a.attname IS NOT NULL) AS indexed_columns
        FROM pg_stat_user_tables t
        LEFT JOIN pg_index i ON i.indrelid = t.relid
        LEFT JOIN pg_attribute a ON a.attrelid = t.relid AND a.attnum = ANY(i.indkey)
        GROUP BY t.relname;
    """
    try:
        with _connect() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(sql)
                return [dict(r) for r in cur.fetchall()], None
    except Exception as e:
        return [], f"Failed to fetch index candidates: {str(e)}"


def get_replication_status():
    """Return replication lag info as seen from the primary."""
    sql = """
        SELECT
            application_name,
            client_addr,
            state,
            sent_lsn,
            replay_lsn,
            EXTRACT(EPOCH FROM replay_lag) AS replay_lag_seconds,
            EXTRACT(EPOCH FROM write_lag) AS write_lag_seconds
        FROM pg_stat_replication;
    """
    try:
        with _connect() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(sql)
                data = []
                for r in cur.fetchall():
                    row_dict = dict(r)
                    # Convert client_addr IP object to string for serializability
                    if row_dict.get("client_addr") is not None:
                        row_dict["client_addr"] = str(row_dict["client_addr"])
                    data.append(row_dict)
                return data, None
    except Exception as e:
        return [], f"Failed to fetch replication status: {str(e)}"


def collect_all():
    """Convenience wrapper the ingestion loop and dashboard both call."""
    errors = {}
    
    query_stats, err = get_query_stats()
    if err:
        errors["query_stats"] = err
        
    table_scan_stats, err = get_table_scan_stats()
    if err:
        errors["table_scan_stats"] = err
        
    index_candidates, err = get_missing_index_candidates()
    if err:
        errors["index_candidates"] = err
        
    replication_status, err = get_replication_status()
    if err:
        errors["replication_status"] = err
        
    connected = True
    # If any collector operation encounters a network error, mark connected as False
    connection_keywords = ["refused", "timeout", "connection to server", "could not connect", "connection failed"]
    for msg in errors.values():
        if any(kw in msg.lower() for kw in connection_keywords):
            connected = False
            break

    return {
        "connected": connected,
        "query_stats": query_stats,
        "table_scan_stats": table_scan_stats,
        "index_candidates": index_candidates,
        "replication_status": replication_status,
        "errors": errors
    }


if __name__ == "__main__":
    import json
    print(json.dumps(collect_all(), indent=2, default=str))
