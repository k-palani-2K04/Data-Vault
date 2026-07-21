import os
import sys
import time
import random
import threading
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse, FileResponse
from fastapi.staticfiles import StaticFiles

# Insert workspace root into path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import storage
from config import SQLITE_PATH
from ingestion import postgres_collector, mongo_collector
from analysis import query_analyzer, replication_monitor, shard_balance

# Global application state
app_state = {
    "simulation_mode": True,  # Defaults to true if DBs are unreachable
    "manual_simulation_override": False,  # User explicitly turned on/off simulation
    "background_collector_running": True,
    "last_collection_time": 0,
    "last_error": None,
    "simulated_db_data": {
        "postgres_optimized": False,
        "mongo_balanced": False,
        "replica_lag_trend": [],
        "seed_count": 0
    }
}

# Pre-populate simulated lag trend history
for i in range(50):
    t = time.time() - (50 - i) * 60
    app_state["simulated_db_data"]["replica_lag_trend"].append({
        "ts": t,
        "replica1": round(random.uniform(0.1, 0.4), 2),
        "replica2": round(random.uniform(3.0, 15.0) + (10 if i > 30 else 0), 2)
    })

def check_db_connections():
    """Check if actual databases are reachable."""
    pg_res = postgres_collector.collect_all()
    mongo_res = mongo_collector.collect_all()
    return pg_res.get("connected", False), mongo_res.get("connected", False)

def generate_simulated_metrics():
    """Generate realistic operational metrics for Simulation Mode."""
    db_data = app_state["simulated_db_data"]
    
    # 1. Postgres Query Stats
    query_stats = [
        {
            "query": "SELECT * FROM orders WHERE status = 'pending' AND user_id = $1 ORDER BY created_at DESC LIMIT 20;",
            "calls": 12450,
            "total_exec_time": 1867500.0, # 1867.5s total
            "mean_exec_time": 150.0,
            "rows": 249000,
            "shared_blks_hit": 1450000,
            "shared_blks_read": 12000
        },
        {
            "query": "SELECT SUM(amount), category FROM transactions WHERE user_id = $1 GROUP BY category;",
            "calls": 5420,
            "total_exec_time": 1626000.0, # 1626.0s total
            "mean_exec_time": 300.0,
            "rows": 5420,
            "shared_blks_hit": 980000,
            "shared_blks_read": 450000
        },
        {
            "query": "INSERT INTO events (user_id, type, payload) VALUES ($1, $2, $3) RETURNING id;",
            "calls": 145000,
            "total_exec_time": 290000.0, # 290.0s total
            "mean_exec_time": 2.0,
            "rows": 145000,
            "shared_blks_hit": 850000,
            "shared_blks_read": 500
        },
        {
            "query": "SELECT * FROM users WHERE email = $1 LIMIT 1;",
            "calls": 220000,
            "total_exec_time": 110000.0, # 110.0s total
            "mean_exec_time": 0.5,
            "rows": 220000,
            "shared_blks_hit": 1890000,
            "shared_blks_read": 0
        }
    ]
    
    # If the user optimization has not been run, add a very slow sequence scan query
    if not db_data["postgres_optimized"]:
        query_stats.insert(0, {
            "query": "SELECT * FROM transactions WHERE is_flagged = true AND created_at > NOW() - INTERVAL '30 days';",
            "calls": 850,
            "total_exec_time": 3825000.0, # 3825.0s total
            "mean_exec_time": 4500.0,
            "rows": 4200,
            "shared_blks_hit": 10000,
            "shared_blks_read": 950000
        })

    # 2. Postgres Table Scan Stats
    table_scan_stats = [
        {
            "schemaname": "public",
            "table_name": "events",
            "seq_scan": 150,
            "seq_tup_read": 7500000,
            "idx_scan": 145000,
            "total_scans": 145150,
            "estimated_rows": 850000
        },
        {
            "schemaname": "public",
            "table_name": "users",
            "seq_scan": 25,
            "seq_tup_read": 250000,
            "idx_scan": 220000,
            "total_scans": 220025,
            "estimated_rows": 10000
        }
    ]
    
    if db_data["postgres_optimized"]:
        table_scan_stats.append({
            "schemaname": "public",
            "table_name": "transactions",
            "seq_scan": 12,
            "seq_tup_read": 180000,
            "idx_scan": 12450,
            "total_scans": 12462,
            "estimated_rows": 15000
        })
    else:
        table_scan_stats.append({
            "schemaname": "public",
            "table_name": "transactions",
            "seq_scan": 1150,
            "seq_tup_read": 17250000,
            "idx_scan": 320,
            "total_scans": 1470,
            "estimated_rows": 15000
        })

    # 3. Postgres Index Candidates
    index_candidates = [
        {"table_name": "users", "indexed_columns": ["id", "email"]},
        {"table_name": "events", "indexed_columns": ["id", "user_id"]},
    ]
    if db_data["postgres_optimized"]:
        index_candidates.append({"table_name": "transactions", "indexed_columns": ["id", "is_flagged", "created_at", "user_id"]})
    else:
        index_candidates.append({"table_name": "transactions", "indexed_columns": ["id"]})

    # 4. Postgres Replication Lag (Fluctuating)
    lag1 = round(random.uniform(0.08, 0.25), 3)
    lag2 = round(random.uniform(2.5, 12.0) + (25.0 if random.random() > 0.85 else 0), 3)
    
    replication_status = [
        {
            "application_name": "pg-replica1",
            "client_addr": "192.168.1.101",
            "state": "streaming",
            "sent_lsn": "0/30000D0",
            "replay_lsn": "0/30000D0",
            "replay_lag_seconds": lag1,
            "write_lag_seconds": round(lag1 * 0.8, 3)
        },
        {
            "application_name": "pg-replica2",
            "client_addr": "192.168.1.102",
            "state": "streaming",
            "sent_lsn": "0/30000D0",
            "replay_lsn": "0/2FEE100",
            "replay_lag_seconds": lag2,
            "write_lag_seconds": round(lag2 * 0.1, 3)
        }
    ]

    # 5. MongoDB Server Status
    mongo_server_status = {
        "connections_current": 18 + int(random.uniform(-3, 6)),
        "connections_available": 10000,
        "opcounters": {
            "insert": 150000 + db_data["seed_count"],
            "query": 245000,
            "update": 12000,
            "delete": 850,
            "getmore": 3400,
            "command": 8500
        },
        "mem_resident_mb": 115 + int(random.uniform(-5, 10)),
        "mem_virtual_mb": 2450,
        "uptime_seconds": 36000 + int(time.time() % 1000)
    }

    # 6. MongoDB Shards list
    shards = [
        {"id": "shard1rs", "host": "mongo-shard1:27018"},
        {"id": "shard2rs", "host": "mongo-shard2:27018"},
        {"id": "shard3rs", "host": "mongo-shard3:27018"}
    ]

    # 7. MongoDB Shard Distribution
    if db_data["mongo_balanced"]:
        # Nicely balanced
        s1_docs = 16800 + int(random.uniform(-100, 100))
        s2_docs = 16600 + int(random.uniform(-100, 100))
        s3_docs = 16600 + int(random.uniform(-100, 100))
        chunks = {"shard1rs": 10, "shard2rs": 9, "shard3rs": 9}
    else:
        # Heavily imbalanced
        s1_docs = 31000 + int(random.uniform(-150, 150))
        s2_docs = 11000 + int(random.uniform(-150, 150))
        s3_docs = 8000 + int(random.uniform(-150, 150))
        chunks = {"shard1rs": 18, "shard2rs": 6, "shard3rs": 4}

    if db_data["seed_count"] > 0:
        # Seeding data adds counts
        s1_docs += int(db_data["seed_count"] * 0.6)
        s2_docs += int(db_data["seed_count"] * 0.25)
        s3_docs += int(db_data["seed_count"] * 0.15)

    mongo_distribution = {
        "chunk_counts_by_shard": chunks,
        "doc_counts_by_shard": {
            "shard1rs": s1_docs,
            "shard2rs": s2_docs,
            "shard3rs": s3_docs
        }
    }

    # Compile Postgres Payload
    postgres_payload = {
        "connected": True,
        "query_stats": query_stats,
        "table_scan_stats": table_scan_stats,
        "index_candidates": index_candidates,
        "replication_status": replication_status,
        "errors": {}
    }

    # Compile Mongo Payload
    mongo_payload = {
        "connected": True,
        "server_status": mongo_server_status,
        "shards": shards,
        "shard_distribution": mongo_distribution,
        "errors": {}
    }

    return postgres_payload, mongo_payload

def perform_snapshot_collection():
    """Gathers real metrics or generates simulated ones, then stores in SQLite."""
    pg_connected, mongo_connected = check_db_connections()
    
    # Auto-toggle simulation mode if DBs are unreachable and user hasn't overridden
    if not app_state["manual_simulation_override"]:
        if not pg_connected or not mongo_connected:
            app_state["simulation_mode"] = True
        else:
            app_state["simulation_mode"] = False
            
    if app_state["simulation_mode"]:
        pg_data, mongo_data = generate_simulated_metrics()
    else:
        pg_data = postgres_collector.collect_all()
        mongo_data = mongo_collector.collect_all()
        
    try:
        storage.save_snapshot("postgres", pg_data)
        storage.save_snapshot("mongo", mongo_data)
        app_state["last_collection_time"] = time.time()
        app_state["last_error"] = None
    except Exception as e:
        app_state["last_error"] = str(e)
        print(f"Error saving database snapshot: {e}")

def background_collector_loop():
    """Background polling loop executing on a daemon thread."""
    print("Background metric collector thread started.")
    storage.init_db()
    
    # Run initial collection
    perform_snapshot_collection()
    
    while app_state["background_collector_running"]:
        start = time.time()
        perform_snapshot_collection()
        elapsed = time.time() - start
        sleep_duration = max(0.5, 15.0 - elapsed)
        
        # Incremental sleeps to allow fast shutdown
        for _ in range(int(sleep_duration * 2)):
            if not app_state["background_collector_running"]:
                break
            time.sleep(0.5)

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup: launch the daemon thread
    collector_thread = threading.Thread(target=background_collector_loop, daemon=True)
    collector_thread.start()
    yield
    # Shutdown: signal and exit
    app_state["background_collector_running"] = False
    print("Background metric collector thread shutting down.")

app = FastAPI(
    title="DataVault API Server",
    description="Backend API and web UI router for Postgres + MongoDB operational analytics",
    lifespan=lifespan
)

# Serves static frontend files if folder exists
dashboard_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dashboard")
if os.path.exists(dashboard_dir):
    app.mount("/static", StaticFiles(directory=dashboard_dir), name="static")

@app.get("/", response_class=HTMLResponse)
async def serve_index():
    index_file = os.path.join(dashboard_dir, "index.html")
    if os.path.exists(index_file):
        return FileResponse(index_file)
    return HTMLResponse("<h2>Dashboard index.html not found! Run build_dashboard to create it.</h2>")

@app.get("/api/status")
async def get_system_status():
    pg_connected, mongo_connected = check_db_connections()
    return {
        "postgres_connected": pg_connected,
        "mongodb_connected": mongo_connected,
        "simulation_mode": app_state["simulation_mode"],
        "manual_simulation_override": app_state["manual_simulation_override"],
        "last_collection_time": app_state["last_collection_time"],
        "last_error": app_state["last_error"],
        "sqlite_path": SQLITE_PATH,
        "history_snapshots_count": len(storage.get_history("postgres", limit=1))
    }

@app.get("/api/metrics")
async def get_live_metrics():
    """Returns the latest operational analysis snapshot."""
    pg_connected, mongo_connected = check_db_connections()
    
    # Auto-toggle simulation mode if DBs are unreachable
    if not app_state["manual_simulation_override"]:
        if not pg_connected or not mongo_connected:
            app_state["simulation_mode"] = True
        else:
            app_state["simulation_mode"] = False
            
    if app_state["simulation_mode"]:
        pg_data, mongo_data = generate_simulated_metrics()
    else:
        pg_data = postgres_collector.collect_all()
        mongo_data = mongo_collector.collect_all()

    # Apply analyzers to raw metrics
    pg_analyzed = {
        "connected": pg_data.get("connected", False),
        "errors": pg_data.get("errors", {}),
        "slow_queries": query_analyzer.rank_slow_queries(pg_data.get("query_stats", [])),
        "index_recommendations": query_analyzer.recommend_indexes(
            pg_data.get("table_scan_stats", []),
            pg_data.get("index_candidates", []),
            pg_data.get("query_stats", [])
        ),
        "replication_health": replication_monitor.evaluate_replication_health(pg_data.get("replication_status", []))
    }

    mongo_analyzed = {
        "connected": mongo_data.get("connected", False),
        "errors": mongo_data.get("errors", {}),
        "server_status": mongo_data.get("server_status", {}),
        "shards": mongo_data.get("shards", []),
        "shard_balance": shard_balance.evaluate_shard_balance(mongo_data.get("shard_distribution", {}))
    }

    return {
        "timestamp": time.time(),
        "simulation_mode": app_state["simulation_mode"],
        "postgres": pg_analyzed,
        "mongodb": mongo_analyzed
    }

@app.get("/api/history")
async def get_metrics_history(limit: int = 100):
    """Retrieve time-series history metrics for trend charts."""
    pg_history = storage.get_history("postgres", limit=limit)
    mongo_history = storage.get_history("mongo", limit=limit)
    
    # If history is empty and simulation mode is active, return mock history
    if not pg_history and app_state["simulation_mode"]:
        mock_pg_history = []
        mock_mongo_history = []
        db_data = app_state["simulated_db_data"]
        
        for idx, lag_snap in enumerate(db_data["replica_lag_trend"]):
            ts = lag_snap["ts"]
            # Compile snapshots matching standard DB structures
            mock_pg_history.append({
                "ts": ts,
                "payload": {
                    "replication_status": [
                        {"application_name": "pg-replica1", "replay_lag_seconds": lag_snap["replica1"]},
                        {"application_name": "pg-replica2", "replay_lag_seconds": lag_snap["replica2"]}
                    ]
                }
            })
            
            # MongoDB Document Counts over time (imbalanced vs balanced)
            s1_doc = 31000 - (idx * 280) if not db_data["mongo_balanced"] else 16800 + int(random.uniform(-50, 50))
            s2_doc = 11000 + (idx * 110) if not db_data["mongo_balanced"] else 16600 + int(random.uniform(-50, 50))
            s3_doc = 8000 + (idx * 170) if not db_data["mongo_balanced"] else 16600 + int(random.uniform(-50, 50))
            
            mock_mongo_history.append({
                "ts": ts,
                "payload": {
                    "shard_distribution": {
                        "doc_counts_by_shard": {
                            "shard1rs": s1_doc,
                            "shard2rs": s2_doc,
                            "shard3rs": s3_doc
                        }
                    }
                }
            })
        return {
            "postgres": mock_pg_history,
            "mongodb": mock_mongo_history
        }

    return {
        "postgres": pg_history,
        "mongodb": mongo_history
    }

@app.post("/api/collect")
async def trigger_manual_collection():
    """Trigger an instant collector snapshot run."""
    perform_snapshot_collection()
    return {"status": "success", "last_collection_time": app_state["last_collection_time"]}

@app.post("/api/simulation")
async def toggle_simulation_mode(enable: bool):
    """Enable or disable Simulation/Demo mode."""
    app_state["simulation_mode"] = enable
    app_state["manual_simulation_override"] = True
    perform_snapshot_collection()
    return {"status": "success", "simulation_mode": app_state["simulation_mode"]}

@app.post("/api/optimize")
async def trigger_index_optimization():
    """Simulate applying index recommendations (Postgres optimization)."""
    if not app_state["simulation_mode"]:
        raise HTTPException(status_code=400, detail="Optimization trigger only available in Simulation/Demo Mode.")
    
    app_state["simulated_db_data"]["postgres_optimized"] = True
    perform_snapshot_collection()
    return {"status": "success", "message": "Index built successfully! Index recommendation updated."}

@app.post("/api/balance")
async def trigger_shard_balancing():
    """Simulate re-balancing MongoDB shards."""
    if not app_state["simulation_mode"]:
        raise HTTPException(status_code=400, detail="Shard balancing trigger only available in Simulation/Demo Mode.")
    
    app_state["simulated_db_data"]["mongo_balanced"] = True
    perform_snapshot_collection()
    return {"status": "success", "message": "MongoDB balancer activated! Chunk and document counts re-balanced."}

@app.post("/api/seed")
async def trigger_data_seeding(count: int = 50000):
    """Simulate inserting data to generate stats loads."""
    if not app_state["simulation_mode"]:
        raise HTTPException(status_code=400, detail="Seeding trigger only available in Simulation/Demo Mode.")
    
    app_state["simulated_db_data"]["seed_count"] += count
    
    # If the user seeds data, let's imbalance shards again to show dynamics
    app_state["simulated_db_data"]["mongo_balanced"] = False
    perform_snapshot_collection()
    return {"status": "success", "message": f"Successfully simulated inserting {count} events!"}

if __name__ == "__main__":
    import uvicorn
    # Load settings from command arguments if executed directly
    uvicorn.run("app:app", host="localhost", port=8000, reload=True)
