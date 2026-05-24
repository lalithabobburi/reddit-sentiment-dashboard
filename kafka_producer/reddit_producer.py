"""
kafka_producer/reddit_producer.py
Streams Reddit posts to Kafka topic.
Falls back to simulation mode if no Reddit credentials are set.
"""
import json
import time
import random
import logging
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s"
)
logger = logging.getLogger("RedditProducer")

# ---------------------------------------------------------------------------
# Simulated post templates (used when Kafka / Reddit are unavailable)
# ---------------------------------------------------------------------------
SIMULATED_POSTS = {
    "technology": [
        "Just tried the new AI assistant and it's mind-blowing! So much potential.",
        "Big tech layoffs continue — thousands more jobs cut this quarter.",
        "Open source is thriving. Amazing contributions from the community!",
        "Privacy concerns rising as more apps collect user data silently.",
        "The new processor benchmark results are incredible, way ahead of competition.",
        "Cloud costs are getting out of hand for small startups.",
        "Quantum computing just hit a new milestone. The future is here.",
        "Another data breach exposes millions of user records.",
    ],
    "python": [
        "Python 3.13 release is fantastic! The performance improvements are real.",
        "Struggling with async/await patterns — any good tutorials?",
        "FastAPI is replacing Flask in all my new projects, so much better.",
        "Type hints have saved me so many bugs this week, love them.",
        "The GIL removal experiment is promising, Python is evolving nicely.",
        "pip dependency hell is real, please someone fix this.",
        "Just discovered dataclasses and I'm kicking myself for not using them sooner.",
        "NumPy 2.0 breaking changes are annoying but the performance gains are worth it.",
    ],
    "datascience": [
        "Finished my first end-to-end ML pipeline — feels amazing!",
        "Feature engineering is still 80% of the work, models are the easy part.",
        "Overfitting on my validation set again, any tips?",
        "New paper on transformer efficiency is a game changer for edge deployment.",
        "Pandas vs Polars: finally switched and the speed difference is night and day.",
        "Data quality issues ruined another production model this week.",
        "MLOps is underrated — spent more time on deployment than training.",
        "Kaggle competition just started, excited to try the new dataset!",
    ],
    "artificial": [
        "GPT-5 rumours are everywhere but I'm more excited about open-source models.",
        "AI is replacing entry-level jobs faster than anyone predicted.",
        "The alignment problem feels more urgent than ever after reading this paper.",
        "Stable Diffusion XL output is stunning, creative industry is transforming.",
        "LLMs still hallucinate too much for production use without guardrails.",
        "AI-assisted coding has 10x-ed my productivity this month.",
        "Regulation of AI is necessary but must be done carefully to not stifle innovation.",
        "The compute requirements for frontier models are becoming unsustainable.",
    ],
    "worldnews": [
        "International climate summit reaches historic agreement on emissions.",
        "Economic uncertainty continues as inflation remains elevated globally.",
        "Diplomatic breakthrough in long-standing regional conflict brings hope.",
        "Natural disaster response shows remarkable international cooperation.",
        "Trade tensions escalating between major economies.",
        "Humanitarian crisis worsening, aid organizations calling for more support.",
        "Elections in several countries signal shift in political landscape.",
        "Scientific discovery promises breakthrough in renewable energy storage.",
    ],
}


def get_sentiment_label(score: float) -> str:
    if score >= 0.05:
        return "positive"
    elif score <= -0.05:
        return "negative"
    return "neutral"


def simulate_post(subreddits: list) -> dict:
    """Generate a realistic fake Reddit post."""
    subreddit = random.choice(subreddits)
    available = list(SIMULATED_POSTS.keys())
    key = subreddit if subreddit in SIMULATED_POSTS else random.choice(available)
    text = random.choice(SIMULATED_POSTS[key])

    return {
        "id": f"sim_{int(time.time() * 1000)}_{random.randint(1000, 9999)}",
        "subreddit": subreddit,
        "title": text,
        "text": text,
        "score": random.randint(-10, 500),
        "num_comments": random.randint(0, 200),
        "upvote_ratio": round(random.uniform(0.5, 1.0), 2),
        "author": f"user_{random.randint(100, 9999)}",
        "created_utc": datetime.now(timezone.utc).isoformat(),
        "url": f"https://reddit.com/r/{subreddit}/comments/sim",
        "source": "simulated",
    }


# ---------------------------------------------------------------------------
# Kafka Producer
# ---------------------------------------------------------------------------

def create_producer(bootstrap_servers: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
        retries=3,
        retry_backoff_ms=500,
    )


def run_producer(
    bootstrap_servers: str = "localhost:9092",
    topic: str = "reddit_raw_posts",
    subreddits: list = None,
    use_real_reddit: bool = False,
    reddit_credentials: dict = None,
    poll_interval: float = 2.0,
):
    """
    Main producer loop.
    If use_real_reddit=True and credentials are provided, streams live posts.
    Otherwise, simulates a stream.
    """
    if subreddits is None:
        subreddits = ["technology", "python", "datascience", "artificial", "worldnews"]

    # Try to connect to Kafka
    producer = None
    kafka_available = False
    try:
        producer = create_producer(bootstrap_servers)
        kafka_available = True
        logger.info(f"✅ Kafka connected: {bootstrap_servers}")
    except NoBrokersAvailable:
        logger.warning("⚠️  Kafka not available — running in FILE SINK mode (data saved locally).")

    # Try Reddit API
    reddit = None
    if use_real_reddit and reddit_credentials:
        try:
            import praw
            reddit = praw.Reddit(
                client_id=reddit_credentials["client_id"],
                client_secret=reddit_credentials["client_secret"],
                user_agent=reddit_credentials["user_agent"],
            )
            reddit.user.me()  # verify credentials
            logger.info("✅ Reddit API connected")
        except Exception as e:
            logger.warning(f"⚠️  Reddit API unavailable ({e}), switching to simulation.")
            reddit = None

    # Local file sink for when Kafka is unavailable
    import os
    sink_path = os.path.join(os.path.dirname(__file__), "..", "data", "stream_buffer.jsonl")
    os.makedirs(os.path.dirname(sink_path), exist_ok=True)

    logger.info(f"🚀 Starting producer — topic={topic}, subreddits={subreddits}")
    count = 0

    while True:
        try:
            # ---------- Fetch post ----------
            if reddit:
                post = _fetch_real_post(reddit, subreddits)
            else:
                post = simulate_post(subreddits)

            if not post:
                time.sleep(poll_interval)
                continue

            count += 1
            logger.info(f"[{count}] [{post['subreddit']}] {post['title'][:80]}")

            # ---------- Send to Kafka or file ----------
            if kafka_available and producer:
                producer.send(topic, key=post["subreddit"], value=post)
                producer.flush()
            else:
                with open(sink_path, "a") as f:
                    f.write(json.dumps(post) + "\n")

            time.sleep(poll_interval)

        except KeyboardInterrupt:
            logger.info("Producer stopped by user.")
            break
        except Exception as e:
            logger.error(f"Producer error: {e}")
            time.sleep(poll_interval * 2)

    if producer:
        producer.close()


def _fetch_real_post(reddit, subreddits: list) -> dict:
    """Fetch a single new post from Reddit API."""
    try:
        subreddit_str = "+".join(subreddits)
        for submission in reddit.subreddit(subreddit_str).new(limit=1):
            return {
                "id": submission.id,
                "subreddit": str(submission.subreddit),
                "title": submission.title,
                "text": (submission.selftext or submission.title)[:1000],
                "score": submission.score,
                "num_comments": submission.num_comments,
                "upvote_ratio": submission.upvote_ratio,
                "author": str(submission.author),
                "created_utc": datetime.fromtimestamp(
                    submission.created_utc, tz=timezone.utc
                ).isoformat(),
                "url": submission.url,
                "source": "reddit_api",
            }
    except Exception as e:
        logger.error(f"Reddit fetch error: {e}")
        return None


if __name__ == "__main__":
    from config.settings import (
        KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC_RAW,
        SUBREDDITS, POLL_INTERVAL,
        REDDIT_CLIENT_ID, REDDIT_CLIENT_SECRET, REDDIT_USER_AGENT,
    )

    use_real = bool(REDDIT_CLIENT_ID and REDDIT_CLIENT_ID != "your_client_id_here")

    run_producer(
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
