"""
scripts/run_pipeline.py
Launches producer + processor in background threads,
then starts the Streamlit dashboard.

Usage:
    python scripts/run_pipeline.py
    python scripts/run_pipeline.py --simulate-only   # skip Kafka, local files only
"""
import argparse
import os
import subprocess
import sys
import threading
import time
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("Pipeline")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)


def run_producer(args):
    from kafka_producer.reddit_producer import run_producer as _run
    from config.settings import (
        KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC_RAW,
        SUBREDDITS, POLL_INTERVAL,
        REDDIT_CLIENT_ID, REDDIT_CLIENT_SECRET, REDDIT_USER_AGENT,
    )
    use_real = (
        not args.simulate_only
        and bool(REDDIT_CLIENT_ID)
        and REDDIT_CLIENT_ID != "your_client_id_here"
    )
    _run(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        topic=KAFKA_TOPIC_RAW,
        subreddits=SUBREDDITS,
        use_real_reddit=use_real,
        reddit_credentials={
            "client_id": REDDIT_CLIENT_ID,
            "client_secret": REDDIT_CLIENT_SECRET,
            "user_agent": REDDIT_USER_AGENT,
        } if use_real else None,
        poll_interval=POLL_INTERVAL,
    )


def run_processor(args):
    from spark_processor.sentiment_processor import run_processor as _run
    from config.settings import (
        KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC_RAW, KAFKA_TOPIC_PROCESSED,
        MONGO_URI, MONGO_DB, MONGO_COLLECTION,
    )
    _run(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        input_topic=KAFKA_TOPIC_RAW,
        output_topic=KAFKA_TOPIC_PROCESSED,
        mongo_uri=MONGO_URI,
        mongo_db=MONGO_DB,
        mongo_collection=MONGO_COLLECTION,
    )


def main():
    parser = argparse.ArgumentParser(description="Reddit Sentiment Pipeline")
    parser.add_argument(
        "--simulate-only",
        action="store_true",
        help="Use simulated data only (no Kafka/Reddit required)",
    )
    parser.add_argument(
        "--no-dashboard",
        action="store_true",
        help="Run pipeline without launching dashboard",
    )
    args = parser.parse_args()

    logger.info("🚀 Starting Reddit Sentiment Pipeline...")
    logger.info(f"   Mode: {'SIMULATE ONLY' if args.simulate_only else 'FULL PIPELINE'}")

    # Start producer thread
    producer_thread = threading.Thread(
        target=run_producer, args=(args,), daemon=True, name="Producer"
    )
    producer_thread.start()
    logger.info("✅ Producer thread started")
    time.sleep(1)

    # Start processor thread
    processor_thread = threading.Thread(
        target=run_processor, args=(args,), daemon=True, name="Processor"
    )
    processor_thread.start()
    logger.info("✅ Processor thread started")
    time.sleep(2)

    if args.no_dashboard:
        logger.info("Dashboard skipped (--no-dashboard). Press Ctrl+C to stop.")
        try:
            while True:
                time.sleep(5)
        except KeyboardInterrupt:
            logger.info("Pipeline stopped.")
        return

    # Launch Streamlit
    dashboard_path = os.path.join(ROOT, "dashboard", "app.py")
    logger.info(f"🌐 Launching Streamlit dashboard: {dashboard_path}")
    try:
        subprocess.run(
            [sys.executable, "-m", "streamlit", "run", dashboard_path,
             "--server.headless", "false",
             "--server.port", "8501"],
            cwd=ROOT,
        )
    except KeyboardInterrupt:
        logger.info("Dashboard stopped.")


if __name__ == "__main__":
    main()
