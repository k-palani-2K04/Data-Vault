# 🛡️ DataVault Operations Hub

DataVault is a modern, single-page operations dashboard that analyzes and monitors PostgreSQL (primary-standby replication) and MongoDB (sharded cluster) operational statistics. It features a query performance optimizer, replication-health monitor, and shard-distribution detector.

The application automatically runs in **Simulation Mode** if databases are unreachable, allowing you to try all dashboard features, seed simulated records, and optimize virtual schemas with zero database setup!

---

## ⚡ Quick Start (Demo Mode)

You don't need Docker or any database installed to try the dashboard. The application will automatically generate realistic simulated stats if the databases are offline.

### 1. Install Dependencies
Make sure you have Python 3.10+ installed. Open your terminal in the project directory and run:
```bash
# 1. Create a virtual environment
python -m venv venv

# 2. Activate the virtual environment
# On Windows (Command Prompt):
venv\Scripts\activate.bat
# On Windows (PowerShell):
venv\Scripts\Activate.ps1
# On macOS / Linux:
source venv/bin/activate

# 3. Install required packages
pip install -r requirements.txt
```

### 2. Start the Server
Run the unified FastAPI server:
```bash
python app.py
```

### 3. Open the Dashboard
Open your browser and navigate to:
👉 **[http://localhost:8000](http://localhost:8000)**

*You will see a banner indicating "Running in Simulation / Demo Mode". You can use the controls to seed events, trigger database shard balancing, or deploy indexes to see how the dashboard reacts!*

---

## 🐳 Full Database Setup (Docker Mode)

To wire the dashboard to real running databases, follow these steps to start and seed the PostgreSQL and MongoDB cluster:

### 1. Start the Containers
Launch the 8-container topology using Docker Compose:
```bash
docker compose up -d
```
Wait 20–30 seconds for all instances (3 PostgreSQL nodes, 1 MongoDB config server, 3 MongoDB shards, and 1 mongos router) to start up.

### 2. Initialize the MongoDB Sharded Cluster
Wire the config server and shards together:
```bash
# On Linux/macOS, make scripts executable first:
chmod +x mongo/init-cluster.sh mongo/seed-data.sh

# Initialize the replica sets and enable sharding
./mongo/init-cluster.sh

# Seed 50,000 documents to distribute data across shards
./mongo/seed-data.sh
```

### 3. Run the Dashboard
Simply launch the server (if it's not already running):
```bash
python app.py
```
The server will automatically detect the active databases, disable Simulation Mode, and start collecting real operational metrics!

---

## 📁 File Structure Guide

Here is where the codebase components are located:

* **`app.py`** — The main server entry point. Sets up the FastAPI routes, serves the frontend, and runs the background poller thread.
* **`config.py`** — Global settings, connection variables, thresholds, and SQLite history settings.
* **`storage.py`** — Handles saving and retrieving historical snapshots using a local SQLite file (`datavault_history.db`).
* **`dashboard/`**
  * `index.html` — The gorgeous frontend dashboard built with glassmorphic CSS, dynamic tab views, and interactive Chart.js graphs.
* **`ingestion/`**
  * `postgres_collector.py` — Queries Postgres query stats (`pg_stat_statements`), sequential scan counts, and replica lags.
  * `mongo_collector.py` — Queries MongoDB connections, memory statistics, and chunk/document sharding distributions.
* **`analysis/`**
  * `query_analyzer.py` — Ranks slow queries and evaluates missing index candidates.
  * `replication_monitor.py` — Assesses replication lags and assigns status health tags.
  * `shard_balance.py` — Detects chunk or document imbalances across shards.

---

## 🛠️ Troubleshooting & Resets

### Clean Resetting
If you want to wipe all database volumes and clear the dashboard's collection history:
```bash
# 1. Stop and remove Docker containers and volumes
docker compose down -v

# 2. Delete the SQLite history file
rm datavault_history.db
```

### SQL Diagnostics
If you need to manually confirm that PostgreSQL replication is streaming:
```bash
docker exec -it pg-primary psql -U admin -d appdb -c \
  "SELECT application_name, client_addr, state, replay_lag FROM pg_stat_replication;"
```
