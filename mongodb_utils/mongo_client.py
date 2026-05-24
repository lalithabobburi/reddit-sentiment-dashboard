"""
mongodb_utils/mongo_client.py
Helper functions to read sentiment data for the dashboard.
Falls back to reading local JSONL when MongoDB is unavailable.
"""
import os
import json
import logging
from datetime import datetime, timezone, timedelta
from typing import Optional

import pandas as pd

logger = logging.getLogger("MongoUtils")

DATA_FILE = os.path.join(os.path.dirname(__file__), "..", "data", "processed_sentiment.jsonl")


# ---------------------------------------------------------------------------
# MongoDB helpers
# ---------------------------------------------------------------------------

def get_collection(uri: str, db: str, col: str):
    try:
        from pymongo import MongoClient
        client = MongoClient(uri, serverSelectionTimeoutMS=2000)
        client.server_info()
        return client[db][col]
    except Exception:
        return None


def fetch_recent_from_mongo(collection, limit: int = 500) -> list:
    try:
        cursor = collection.find(
            {},
            {"_id": 0},
            sort=[("processed_at", -1)],
            limit=limit,
        )
        return list(cursor)
    except Exception as e:
        logger.error(f"MongoDB fetch error: {e}")
        return []


def fetch_aggregated_from_mongo(collection, hours: int = 1) -> list:
    """Aggregate sentiment by subreddit for the last N hours."""
    try:
        cutoff = datetime.now(timezone.utc) - timedelta(hours=hours)
        pipeline = [
            {"$match": {"processed_at": {"$gte": cutoff.isoformat()}}},
            {
                "$group": {
                    "_id": {
                        "subreddit": "$subreddit",
                        "label": "$sentiment.label",
                    },
                    "count": {"$sum": 1},
                    "avg_compound": {"$avg": "$sentiment.compound"},
                }
            },
            {"$sort": {"count": -1}},
        ]
        return list(collection.aggregate(pipeline))
    except Exception as e:
        logger.error(f"Aggregation error: {e}")
        return []


# ---------------------------------------------------------------------------
# File fallback helpers
# ---------------------------------------------------------------------------

def load_from_file(filepath: str = DATA_FILE, limit: int = 1000) -> list:
    """Load processed posts from the local JSONL sink."""
    records = []
    if not os.path.exists(filepath):
        return records
    with open(filepath) as f:
        for line in f:
            try:
                records.append(json.loads(line))
            except Exception:
                pass
    return records[-limit:]  # return most recent


# ---------------------------------------------------------------------------
# Unified data loader (used by dashboard)
# ---------------------------------------------------------------------------

def load_sentiment_data(
    mongo_uri: str = "mongodb://localhost:27017/",
    mongo_db: str = "sentiment_db",
    mongo_col: str = "reddit_sentiment",
    limit: int = 1000,
) -> pd.DataFrame:
    """
    Load sentiment data into a DataFrame.
    Tries MongoDB first, falls back to local file.
    """
    collection = get_collection(mongo_uri, mongo_db, mongo_col)
    if collection is not None:
        records = fetch_recent_from_mongo(collection, limit=limit)
        source = "mongodb"
    else:
        records = load_from_file(limit=limit)
        source = "file"

    if not records:
        return pd.DataFrame()

    df = pd.json_normalize(records)
    df.columns = [c.replace("sentiment.", "") for c in df.columns]

    # Ensure required columns exist
    for col_name in ["compound", "label", "positive", "negative", "neutral"]:
        if col_name not in df.columns:
            df[col_name] = 0.0 if col_name != "label" else "neutral"

    # Parse timestamps
    for ts_col in ["processed_at", "created_utc"]:
        if ts_col in df.columns:
            df[ts_col] = pd.to_datetime(df[ts_col], utc=True, errors="coerce")

    df = df.sort_values("processed_at", ascending=False) if "processed_at" in df.columns else df
    logger.debug(f"Loaded {len(df)} records from {source}")
    return df
