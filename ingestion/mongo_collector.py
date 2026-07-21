"""
Collects operational metrics from the MongoDB sharded cluster via mongos:
  - overall server status (connections, memory, opcounters)
  - per-shard document/chunk distribution for the tracked collection
  - basic health of each shard as reported by the cluster
"""
from pymongo import MongoClient

from config import MONGO_URI, MONGO_DB, MONGO_COLLECTION


def _client():
    return MongoClient(MONGO_URI, serverSelectionTimeoutMS=2000)


def get_server_status():
    try:
        with _client() as client:
            status = client.admin.command("serverStatus")
            return {
                "connections_current": status.get("connections", {}).get("current"),
                "connections_available": status.get("connections", {}).get("available"),
                "opcounters": status.get("opcounters", {}),
                "mem_resident_mb": status.get("mem", {}).get("resident"),
                "mem_virtual_mb": status.get("mem", {}).get("virtual"),
                "uptime_seconds": status.get("uptime"),
            }, None
    except Exception as e:
        return {}, f"Failed to fetch MongoDB server status: {str(e)}"


def get_shard_list():
    try:
        with _client() as client:
            result = client.admin.command("listShards")
            return [{"id": s["_id"], "host": s["host"]} for s in result.get("shards", [])], None
    except Exception as e:
        return [], f"Failed to list shards (is database running in a sharded cluster?): {str(e)}"


def get_shard_distribution():
    """
    Mirrors what `db.collection.getShardDistribution()` shows in the mongo shell.
    Uses modern aggregate distributions with backward compatibility fallbacks.
    """
    try:
        with _client() as client:
            db = client[MONGO_DB]
            config_db = client["config"]
            ns = f"{MONGO_DB}.{MONGO_COLLECTION}"

            # 1. Chunk distribution from config database (if readable)
            chunk_counts_by_shard = {}
            try:
                chunks = list(config_db["chunks"].find({"ns": ns}))
                for c in chunks:
                    shard = c.get("shard")
                    if shard:
                        chunk_counts_by_shard[shard] = chunk_counts_by_shard.get(shard, 0) + 1
            except Exception as e:
                # If config server config.chunks is not accessible (or not sharded)
                chunk_counts_by_shard = {}

            # 2. Document count per shard
            doc_counts_by_shard = {}
            try:
                # Attempt modern $shardedDataDistribution aggregation
                pipeline = [{"$shardedDataDistribution": {}}, {"$match": {"ns": ns}}]
                dist_results = list(client.admin.aggregate(pipeline))
                if dist_results:
                    for shard_info in dist_results[0].get("shards", []):
                        shard_name = shard_info.get("shardName")
                        doc_counts_by_shard[shard_name] = shard_info.get("numOwnedDocuments", 0)
                else:
                    raise ValueError("No aggregate sharding distribution found")
            except Exception:
                # Fallback 1: collStats aggregation
                try:
                    pipeline = [{"$collStats": {"storageStats": {}}}]
                    for stat in db[MONGO_COLLECTION].aggregate(pipeline):
                        shard = stat.get("shard", "unknown")
                        storage_stats = stat.get("storageStats", {})
                        doc_counts_by_shard[shard] = storage_stats.get("count", 0)
                except Exception:
                    # Fallback 2: Single node count
                    try:
                        total_docs = db[MONGO_COLLECTION].count_documents({})
                        doc_counts_by_shard["standalone"] = total_docs
                    except Exception as e:
                        doc_counts_by_shard = {"error": f"Failed to count documents: {str(e)}"}

            return {
                "chunk_counts_by_shard": chunk_counts_by_shard,
                "doc_counts_by_shard": doc_counts_by_shard,
            }, None
    except Exception as e:
        return {}, f"Failed to fetch shard distribution: {str(e)}"


def collect_all():
    errors = {}

    server_status, err = get_server_status()
    if err:
        errors["server_status"] = err

    shards, err = get_shard_list()
    if err:
        errors["shards"] = err

    shard_distribution, err = get_shard_distribution()
    if err:
        errors["shard_distribution"] = err

    connected = True
    # If any collector operation encounters a network error, mark connected as False
    connection_keywords = ["refused", "timeout", "server selection", "could not connect", "connection failed"]
    for msg in errors.values():
        if any(kw in msg.lower() for kw in connection_keywords):
            connected = False
            break

    return {
        "connected": connected,
        "server_status": server_status,
        "shards": shards,
        "shard_distribution": shard_distribution,
        "errors": errors,
    }


if __name__ == "__main__":
    import json
    print(json.dumps(collect_all(), indent=2, default=str))
