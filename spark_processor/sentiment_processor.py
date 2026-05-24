"""
spark_processor/sentiment_processor.py

Kafka Consumer + Sentiment Analysis Pipeline.
Uses VADER for sentiment scoring (no model download needed).
Saves results to MongoDB when available, otherwise to local JSONL.

For production: swap this with PySpark Structured Streaming (see pyspark_version.py).
"""
import json
import time
import logging
import os
from datetime import datetime, timezone
from typing import Optional

from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s"
)
logger = logging.getLogger("SentimentProcessor")

analyzer = SentimentIntensityAnalyzer()


def analyze_sentiment(text: str) -> dict:
    """
    Run VADER sentiment analysis on text.
    Returns compound score + label + all sub-scores.
    """
    scores = analyzer.polarity_scores(text)
    compound = scores["compound"]

    if compound >= 0.05:
        label = "positive"
        emoji = "😊"
    elif compound <= -0.05:
        label = "negative"
        emoji = "😠"
    else:
        label = "neutral"
        emoji = "😐"

    return {
        "compound": round(compound, 4),
        "positive": round(scores["pos"], 4),
        "negative": round(scores["neg"], 4),
        "neutral": round(scores["neu"], 4),
        "label": label,
        "emoji": emoji,
    }


def enrich_post(raw_post: dict) -> dict:
    """Add sentiment scores and metadata to a raw post."""
    text = raw_post.get("title", "") + " " + raw_post.get("text", "")
    sentiment = analyze_sentiment(text.strip())

    return {
        **raw_post,
        "sentiment": sentiment,
        "processed_at": datetime.now(timezone.utc).isoformat(),
        "word_count": len(text.split()),
        "text_length": len(text),
    }


# ---------------------------------------------------------------------------
# MongoDB sink
# ---------------------------------------------------------------------------

def get_mongo_collection(uri: str, db_name: str, collection_name: str):
    """Return a pymongo collection, or None if unavailable."""
    try:
        from pymongo import MongoClient
        from pymongo.errors import ServerSelectionTimeoutError
        client = MongoClient(uri, serverSelectionTimeoutMS=3000)
        client.server_info()  # force connection check
        logger.info(f"✅ MongoDB connected: {uri}")
        return client[db_name][collection_name]
    except Exception as e:
        logger.warning(f"⚠️  MongoDB unavailable ({e}) — using file sink.")
        return None


def save_to_mongo(collection, doc: dict) -> bool:
    try:
        result = collection.insert_one(doc)
        return bool(result.inserted_id)
    except Exception as e:
        logger.error(f"MongoDB insert error: {e}")
        return False


# ---------------------------------------------------------------------------
# Main processor — Kafka consumer loop
# ---------------------------------------------------------------------------

def run_processor(
    bootstrap_servers: str = "localhost:9092",
    input_topic: str = "reddit_raw_posts",
    output_topic: str = "reddit_sentiment",
    mongo_uri: str = "mongodb://localhost:27017/",
    mongo_db: str = "sentiment_db",
    mongo_collection: str = "reddit_sentiment",
    output_file: Optional[str] = None,
):
    """
    Consumes raw posts from Kafka, enriches with sentiment, saves to MongoDB.
    Falls back to file-based processing when Kafka is unavailable.
    """
    if output_file is None:
        output_file = os.path.join(
            os.path.dirname(__file__), "..", "data", "processed_sentiment.jsonl"
        )
    os.makedirs(os.path.dirname(output_file), exist_ok=True)

    # Try Kafka consumer
    consumer = None
    kafka_available = False
    try:
        from kafka import KafkaConsumer
        from kafka.errors import NoBrokersAvailable
        consumer = KafkaConsumer(
            input_topic,
            bootstrap_servers=bootstrap_servers,
            group_id="sentiment_processor_group",
            auto_offset_reset="earliest",
            enable_auto_commit=True,
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            consumer_timeout_ms=5000,
        )
        kafka_available = True
        logger.info(f"✅ Kafka consumer connected — topic: {input_topic}")
    except Exception as e:
        logger.warning(f"⚠️  Kafka unavailable ({e}) — reading from file buffer.")

    # Try MongoDB
    collection = get_mongo_collection(mongo_uri, mongo_db, mongo_collection)

    # Try output Kafka producer
    output_producer = None
    if kafka_available:
        try:
            from kafka import KafkaProducer
            output_producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            )
        except Exception:
            pass

    logger.info("🔄 Processor running...")
    count = 0
    buffer_file = os.path.join(
        os.path.dirname(__file__), "..", "data", "stream_buffer.jsonl"
    )

    while True:
        try:
            messages = []

            if kafka_available and consumer:
                # Read from Kafka
                raw_batch = consumer.poll(timeout_ms=2000, max_records=50)
                for _, records in raw_batch.items():
                    for record in records:
                        messages.append(record.value)
            elif os.path.exists(buffer_file):
                # Fall back: read unprocessed lines from buffer
                messages = _read_buffer(buffer_file, output_file)

            for raw_post in messages:
                enriched = enrich_post(raw_post)
                count += 1

                # Log
                s = enriched["sentiment"]
                logger.info(
                    f"[{count}] {s['emoji']} {s['label'].upper():8s} "
                    f"({s['compound']:+.3f}) | "
                    f"r/{enriched['subreddit']} | "
                    f"{enriched['title'][:60]}"
                )

                # Save to MongoDB
                if collection is not None:
                    save_to_mongo(collection, enriched)

                # Publish to output Kafka topic
                if output_producer:
                    output_producer.send(output_topic, value=enriched)

                # Always write to file (dashboard reads this as fallback)
                with open(output_file, "a") as f:
                    f.write(json.dumps(enriched) + "\n")

            if not messages:
                time.sleep(2)

        except KeyboardInterrupt:
            logger.info("Processor stopped.")
            break
        except Exception as e:
            logger.error(f"Processing error: {e}")
            time.sleep(3)

    if consumer:
        consumer.close()
    if output_producer:
        output_producer.close()


def _read_buffer(buffer_path: str, processed_path: str) -> list:
    """Read new lines from buffer that haven't been processed yet."""
    processed_ids = set()
    if os.path.exists(processed_path):
        with open(processed_path) as f:
            for line in f:
                try:
                    processed_ids.add(json.loads(line)["id"])
                except Exception:
                    pass

    new_posts = []
    if os.path.exists(buffer_path):
        with open(buffer_path) as f:
            for line in f:
                try:
                    post = json.loads(line)
                    if post.get("id") not in processed_ids:
                        new_posts.append(post)
                except Exception:
                    pass
    return new_posts


if __name__ == "__main__":
    from config.settings import (
        KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC_RAW, KAFKA_TOPIC_PROCESSED,
        MONGO_URI, MONGO_DB, MONGO_COLLECTION,
    )

    run_processor(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        input_topic=KAFKA_TOPIC_RAW,
        output_topic=KAFKA_TOPIC_PROCESSED,
        mongo_uri=MONGO_URI,
        mongo_db=MONGO_DB,
        mongo_collection=MONGO_COLLECTION,
    )
