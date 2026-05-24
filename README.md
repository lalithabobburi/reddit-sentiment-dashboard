# 📊 Real-Time Reddit Sentiment Dashboard

> **Stack:** Kafka · PySpark · MongoDB · VADER · Streamlit · Reddit API

A production-grade streaming data pipeline that collects Reddit posts, analyzes their sentiment in real time using NLP, persists results to MongoDB, and visualizes live trends in an interactive Streamlit dashboard.

---

## 🏗️ Architecture

```
Reddit API / Simulator
        │
        ▼
  [Kafka Producer]   ──▶  Topic: reddit_raw_posts
        │
        ▼
[Sentiment Processor]  (VADER NLP / PySpark Structured Streaming)
        │
        ├──▶  Topic: reddit_sentiment  (Kafka)
        │
        └──▶  MongoDB: sentiment_db.reddit_sentiment
                          │
                          ▼
               [Streamlit Dashboard]
               (live charts, KPIs, stream feed)
```

---

## 🚀 Quick Start (No Kafka/MongoDB needed)

The project works **out of the box** without any external services — Kafka and MongoDB are optional enhancements.

### 1. Install dependencies

```bash
python -m venv venv
source venv/bin/activate        # Windows: venv\Scripts\activate
pip install -r requirements.txt
```

### 2. Run the dashboard directly

```bash
streamlit run dashboard/app.py
```

Open **http://localhost:8501** — the dashboard auto-generates simulated data.

Switch to **🔴 Live Simulation** in the sidebar to stream new posts in real time.

---

## 🔧 Full Pipeline Setup

### Option A: Docker (recommended)

```bash
# Start Kafka + MongoDB
docker compose up -d

# Verify services
docker compose ps

# Run the full pipeline
python scripts/run_pipeline.py
```

### Option B: Separate terminals

```bash
# Terminal 1 — Producer
python -m kafka_producer.reddit_producer

# Terminal 2 — Processor / Consumer
python -m spark_processor.sentiment_processor

# Terminal 3 — Dashboard
streamlit run dashboard/app.py
```

---

## 🔴 Real Reddit API

1. Go to https://www.reddit.com/prefs/apps and create a **script** app
2. Copy `.env.example` → `.env` and fill in your credentials:

```env
REDDIT_CLIENT_ID=xxxxxxxxxxxx
REDDIT_CLIENT_SECRET=xxxxxxxxxxxxxxxxxxxx
REDDIT_USER_AGENT=SentimentBot/1.0 by YourUsername
```

3. Run:
```bash
python scripts/run_pipeline.py
```

The producer auto-detects valid credentials and switches from simulation to live data.

---

## ⚡ PySpark Structured Streaming (Production)

For the PySpark version (requires a Spark installation):

```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,\
             org.mongodb.spark:mongo-spark-connector_2.12:10.3.0 \
  spark_processor/pyspark_version.py
```

---

## 📁 Project Structure

```
reddit_sentiment_dashboard/
├── kafka_producer/
│   └── reddit_producer.py      # Streams posts → Kafka (or file buffer)
├── spark_processor/
│   ├── sentiment_processor.py  # Kafka consumer + VADER sentiment
│   └── pyspark_version.py      # PySpark Structured Streaming version
├── mongodb_utils/
│   └── mongo_client.py         # MongoDB / file-based data loader
├── dashboard/
│   └── app.py                  # Streamlit live dashboard
├── config/
│   └── settings.py             # Centralized config + env vars
├── scripts/
│   └── run_pipeline.py         # Orchestrator: runs all services
├── data/                       # Auto-created: stream_buffer.jsonl, processed_sentiment.jsonl
├── docker-compose.yml          # Kafka + Zookeeper + MongoDB + UIs
├── requirements.txt
└── .env.example
```

---

## 📊 Dashboard Features

| Feature | Description |
|---|---|
| KPI Metrics | Total posts, % positive/negative/neutral, avg compound score |
| Sentiment Trend | Line chart — post count by sentiment over time |
| Distribution | Pie chart of sentiment breakdown |
| Subreddit Breakdown | Stacked bar chart per subreddit |
| Compound Score Histogram | Distribution with threshold lines |
| Subreddit Heatmap | Avg sentiment per subreddit |
| Live Stream Feed | Real-time post cards with color-coded sentiment |
| Overall Mood Gauge | Compound score gauge widget |
| Filters | Subreddit, time window, sentiment type |
| Data Export | Download filtered data as CSV |
| Auto-refresh | Configurable 5-second live refresh |

---

## 🛠️ Technology Deep-Dive

### Apache Kafka
- **Producer:** `reddit_producer.py` pushes JSON messages to `reddit_raw_posts` topic
- **Consumer:** `sentiment_processor.py` reads and enriches messages
- **Why Kafka:** decouples ingestion from processing; handles backpressure; replayable

### VADER Sentiment Analysis
- Lexicon-based NLP — no model training required
- **Compound score:** -1.0 (most negative) to +1.0 (most positive)
- Thresholds: ≥0.05 = positive, ≤-0.05 = negative, in between = neutral

### PySpark Structured Streaming
- Reads Kafka as a streaming DataFrame
- Applies UDFs for sentiment scoring
- Windowed aggregations (1-minute tumbling windows)
- Writes to MongoDB via connector

### MongoDB
- Document store — ideal for semi-structured Reddit data
- Each document = one enriched post with sentiment scores
- Dashboard queries with sorting + projection

---

## 📝 Resume Talking Points

- *"Built a real-time streaming pipeline using Kafka for message brokering, processing ~X posts/minute with sub-second latency"*
- *"Applied VADER NLP for sentiment classification; integrated PySpark Structured Streaming for windowed aggregations"*
- *"Persisted processed data to MongoDB and built a Streamlit dashboard with live charts, KPI metrics, and streaming post feed"*
- *"Pipeline gracefully degrades — works without Kafka/MongoDB using file-based fallback, enabling local demo"*

---

## 🐛 Troubleshooting

| Issue | Fix |
|---|---|
| `NoBrokersAvailable` | Start Kafka via `docker compose up -d kafka` |
| `ServerSelectionTimeoutError` | Start MongoDB via `docker compose up -d mongodb` |
| Dashboard shows no data | Click **Refresh Now** or switch to **Live Simulation** |
| Reddit 401 error | Check `.env` credentials and app type = "script" |
| PySpark errors | Ensure Java 11+ is installed: `java -version` |

---

## 📜 License

MIT — free for personal and commercial use.
