"""
config/settings.py - Centralized configuration management
"""
import os
from dotenv import load_dotenv

load_dotenv()

# Reddit API
REDDIT_CLIENT_ID = os.getenv("REDDIT_CLIENT_ID", "")
REDDIT_CLIENT_SECRET = os.getenv("REDDIT_CLIENT_SECRET", "")
REDDIT_USER_AGENT = os.getenv("REDDIT_USER_AGENT", "SentimentBot/1.0")

# Kafka
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC_RAW = os.getenv("KAFKA_TOPIC_RAW", "reddit_raw_posts")
KAFKA_TOPIC_PROCESSED = os.getenv("KAFKA_TOPIC_PROCESSED", "reddit_sentiment")
KAFKA_GROUP_ID = "sentiment_consumer_group"

# MongoDB
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017/")
MONGO_DB = os.getenv("MONGO_DB", "sentiment_db")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "reddit_sentiment")

# Subreddits
SUBREDDITS = os.getenv(
    "SUBREDDITS",
    "technology,python,datascience,artificial,worldnews"
).split(",")

# Stream settings
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL", "2"))
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "10"))

# Sentiment thresholds
POSITIVE_THRESHOLD = 0.05
NEGATIVE_THRESHOLD = -0.05
