"""
Central configuration for DataVault.
Override any of these with environment variables of the same name.
"""
import os

POSTGRES_CONFIG = {
    "host": os.environ.get("PG_HOST", "localhost"),
    "port": int(os.environ.get("PG_PORT", 5432)),
    "user": os.environ.get("PG_USER", "admin"),
    "password": os.environ.get("PG_PASSWORD", "admin"),
    "dbname": os.environ.get("PG_DB", "appdb"),
}

# Replicas are read-only lag-check targets, not written to directly.
POSTGRES_REPLICAS = [
    {"host": os.environ.get("PG_REPLICA1_HOST", "localhost"), "port": int(os.environ.get("PG_REPLICA1_PORT", 5433))},
    {"host": os.environ.get("PG_REPLICA2_HOST", "localhost"), "port": int(os.environ.get("PG_REPLICA2_PORT", 5434))},
]

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.environ.get("MONGO_DB", "datavault")
MONGO_COLLECTION = os.environ.get("MONGO_COLLECTION", "events")

SQLITE_PATH = os.environ.get("DATAVAULT_SQLITE_PATH", os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "datavault_history.db"
))

# How many historical snapshots to keep per metric type before pruning
MAX_SNAPSHOTS = int(os.environ.get("DATAVAULT_MAX_SNAPSHOTS", 500))

# Heuristic thresholds used by the analysis engine
SLOW_QUERY_MS_THRESHOLD = float(os.environ.get("SLOW_QUERY_MS_THRESHOLD", 100.0))
SEQ_SCAN_RATIO_THRESHOLD = float(os.environ.get("SEQ_SCAN_RATIO_THRESHOLD", 0.7))
MIN_TABLE_ROWS_FOR_INDEX_ADVICE = int(os.environ.get("MIN_TABLE_ROWS_FOR_INDEX_ADVICE", 1000))
SHARD_IMBALANCE_PCT_THRESHOLD = float(os.environ.get("SHARD_IMBALANCE_PCT_THRESHOLD", 15.0))
