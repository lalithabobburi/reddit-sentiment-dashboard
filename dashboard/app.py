"""
dashboard/app.py — Real-Time Reddit Sentiment Dashboard
"""
import os
import sys
import json
import time
import random
from datetime import datetime, timezone, timedelta

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go

st.set_page_config(
    page_title="Reddit Sentiment Dashboard",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown("""
<style>
    .positive-badge { color: #22c55e; font-weight: bold; }
    .negative-badge { color: #ef4444; font-weight: bold; }
    .neutral-badge  { color: #94a3b8; font-weight: bold; }
    .live-indicator { color: #22c55e; animation: pulse 1.5s infinite; }
    .stream-card { background: #1e293b; border-left: 4px solid #6366f1; padding: 10px 14px; border-radius: 6px; margin-bottom: 6px; font-size: 0.88rem; }
    .stream-card.positive { border-left-color: #22c55e; }
    .stream-card.negative { border-left-color: #ef4444; }
    .stream-card.neutral  { border-left-color: #94a3b8; }
    @keyframes pulse { 0%,100%{opacity:1} 50%{opacity:.4} }
</style>
""", unsafe_allow_html=True)

if "refresh_count" not in st.session_state:
    st.session_state.refresh_count = 0

DATA_FILE = os.path.join(os.path.dirname(__file__), "..", "data", "processed_sentiment.jsonl")
os.makedirs(os.path.dirname(DATA_FILE), exist_ok=True)

SUBREDDITS = ["technology", "python", "datascience", "artificial", "worldnews"]
SAMPLE_TITLES = [
    "Python 3.12 brings major performance improvements",
    "New AI model beats human benchmarks",
    "Open source project reaches 1 million stars",
    "Tech layoffs continue across major companies",
    "Breakthrough in quantum computing announced",
    "New framework makes web development easier",
    "Security vulnerability found in popular library",
    "Machine learning model predicts climate change",
    "Developer burnout reaches all-time high",
    "New programming language gains popularity",
]

def get_sentiment_color(label):
    return {"positive": "#22c55e", "negative": "#ef4444", "neutral": "#94a3b8"}.get(label, "#94a3b8")

def get_sentiment_emoji(label):
    return {"positive": "😊", "negative": "😠", "neutral": "😐"}.get(label, "😐")

def seed_demo_data(n=80):
    if os.path.exists(DATA_FILE) and os.path.getsize(DATA_FILE) > 100:
        return
    with open(DATA_FILE, "w") as f:
        for i in range(n):
            s = random.uniform(-1, 1)
            l = "positive" if s > 0.05 else "negative" if s < -0.05 else "neutral"
            off = timedelta(minutes=random.randint(0, 59), seconds=random.randint(0, 59))
            post = {
                "title": random.choice(SAMPLE_TITLES),
                "text": f"Sample content {i}",
                "subreddit": random.choice(SUBREDDITS),
                "label": l,
                "compound": round(s, 4),
                "word_count": random.randint(10, 100),
                "source": "demo",
                "created_utc": (datetime.now(timezone.utc) - off).isoformat(),
                "processed_at": (datetime.now(timezone.utc) - off).isoformat(),
            }
            f.write(json.dumps(post) + "\n")

def generate_demo_post(subreddits):
    s = random.uniform(-1, 1)
    l = "positive" if s > 0.05 else "negative" if s < -0.05 else "neutral"
    off = timedelta(minutes=random.randint(0, 2), seconds=random.randint(0, 59))
    return {
        "title": random.choice(SAMPLE_TITLES),
        "text": "Live simulated post",
        "subreddit": random.choice(subreddits),
        "label": l,
        "compound": round(s, 4),
        "word_count": random.randint(10, 100),
        "source": "simulation",
        "created_utc": (datetime.now(timezone.utc) - off).isoformat(),
        "processed_at": (datetime.now(timezone.utc) - off).isoformat(),
    }

def load_data_from_file(limit=1000):
    if not os.path.exists(DATA_FILE):
        return pd.DataFrame()
    rows = []
    with open(DATA_FILE, "r") as f:
        for line in f:
            line = line.strip()
            if line:
                try:
                    rows.append(json.loads(line))
                except:
                    pass
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows[-limit:])
    for col in ["processed_at", "created_utc"]:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], utc=True, errors="coerce")
    if "processed_at" in df.columns:
        df = df.sort_values("processed_at", ascending=False)
    return df

def append_to_file(post):
    with open(DATA_FILE, "a") as f:
        f.write(json.dumps(post) + "\n")

seed_demo_data(80)

with st.sidebar:
    st.title("⚙️ Controls")
    st.divider()
    st.subheader("📡 Data Source")
    data_source = st.radio("Mode", ["📂 File / MongoDB", "🔴 Live Simulation"], index=0)
    st.subheader("🔄 Refresh")
    auto_refresh = st.toggle("Auto-refresh (5s)", value=True)
    if st.button("🔃 Refresh Now", use_container_width=True):
        st.rerun()
    st.subheader("🎛️ Filters")
    selected_subs = st.multiselect("Subreddits", options=SUBREDDITS, default=SUBREDDITS)
    time_window = st.select_slider("Time window", options=["5 min", "15 min", "30 min", "1 hour", "6 hours", "All"], value="All")
    sentiment_filter = st.multiselect("Sentiment", ["positive", "neutral", "negative"], default=["positive", "neutral", "negative"])
    chart_theme = st.selectbox("Theme", ["plotly_dark", "plotly", "ggplot2"])
    st.divider()
    st.caption("Stack: Kafka · PySpark · MongoDB · VADER · Streamlit")

if data_source == "🔴 Live Simulation":
    new_post = generate_demo_post(selected_subs or SUBREDDITS)
    append_to_file(new_post)

df_raw = load_data_from_file(limit=2000)

if df_raw.empty:
    st.warning("No data yet. Click Refresh Now.")
    st.stop()

window_map = {"5 min": 5, "15 min": 15, "30 min": 30, "1 hour": 60, "6 hours": 360, "All": 99999}
minutes = window_map.get(time_window, 99999)
if "processed_at" in df_raw.columns:
    cutoff = pd.Timestamp.now(tz="UTC") - pd.Timedelta(minutes=minutes)
    df = df_raw[df_raw["processed_at"] >= cutoff].copy()
else:
    df = df_raw.copy()

if selected_subs and "subreddit" in df.columns:
    df = df[df["subreddit"].isin(selected_subs)]
if sentiment_filter and "label" in df.columns:
    df = df[df["label"].isin(sentiment_filter)]

if df.empty:
    st.info("No posts match the current filters.")
    st.stop()

st.markdown("# 📊 Reddit Sentiment Dashboard")
st.caption(f"🟢 LIVE | {len(df):,} posts | Updated: {datetime.now().strftime('%H:%M:%S')}")

total = len(df)
pos_pct = (df["label"] == "positive").mean() * 100 if "label" in df.columns else 0
neg_pct = (df["label"] == "negative").mean() * 100 if "label" in df.columns else 0
neu_pct = 100 - pos_pct - neg_pct
avg_score = df["compound"].mean() if "compound" in df.columns else 0

m1, m2, m3, m4, m5 = st.columns(5)
m1.metric("📥 Total Posts", f"{total:,}")
m2.metric("😊 Positive", f"{pos_pct:.1f}%")
m3.metric("😠 Negative", f"{neg_pct:.1f}%")
m4.metric("😐 Neutral", f"{neu_pct:.1f}%")
m5.metric("📈 Avg Compound", f"{avg_score:+.3f}")
st.divider()

r1c1, r1c2 = st.columns(2)
with r1c1:
    st.subheader("🥧 Sentiment Distribution")
    dist = df["label"].value_counts().reset_index()
    dist.columns = ["Sentiment", "Count"]
    fig_pie = px.pie(dist, names="Sentiment", values="Count", color="Sentiment",
        color_discrete_map={"positive": "#22c55e", "negative": "#ef4444", "neutral": "#94a3b8"},
        hole=0.45, template=chart_theme)
    fig_pie.update_layout(height=300, margin=dict(t=10, b=10))
    st.plotly_chart(fig_pie, use_container_width=True)

with r1c2:
    st.subheader("📊 Posts by Subreddit")
    sub_dist = df.groupby(["subreddit", "label"]).size().reset_index(name="count")
    fig_bar = px.bar(sub_dist, x="subreddit", y="count", color="label",
        color_discrete_map={"positive": "#22c55e", "negative": "#ef4444", "neutral": "#94a3b8"},
        barmode="stack", template=chart_theme)
    fig_bar.update_layout(height=300, margin=dict(t=10, b=10))
    st.plotly_chart(fig_bar, use_container_width=True)

st.subheader("📈 Sentiment Trend Over Time")
if "processed_at" in df.columns:
    df_time = df.copy()
    df_time["minute"] = df_time["processed_at"].dt.floor("1min")
    time_agg = df_time.groupby(["minute", "label"]).size().reset_index(name="count")
    fig_line = px.line(time_agg, x="minute", y="count", color="label",
        color_discrete_map={"positive": "#22c55e", "negative": "#ef4444", "neutral": "#94a3b8"},
        markers=True, template=chart_theme)
    fig_line.update_layout(height=320, margin=dict(t=10, b=10))
    st.plotly_chart(fig_line, use_container_width=True)

st.subheader("🔴 Live Post Feed")
for _, row in df.head(15).iterrows():
    label = row.get("label", "neutral")
    compound = row.get("compound", 0.0)
    title = str(row.get("title", ""))[:120]
    subreddit = row.get("subreddit", "unknown")
    ts = row.get("processed_at", "")
    ts_str = ts.strftime("%H:%M:%S") if hasattr(ts, "strftime") else str(ts)[:19]
    st.markdown(
        f'<div class="stream-card {label}"><b>{get_sentiment_emoji(label)} r/{subreddit}</b> '
        f'<span style="color:{get_sentiment_color(label)}">{label.upper()} ({compound:+.3f})</span>'
        f'<br><span style="color:#cbd5e1">{title}</span>'
        f'<br><small style="color:#64748b">{ts_str}</small></div>',
        unsafe_allow_html=True,
    )

with st.expander("📄 Raw Data Table"):
    available = [c for c in ["subreddit", "title", "label", "compound", "processed_at", "source"] if c in df.columns]
    st.dataframe(df[available].head(100), use_container_width=True)

if auto_refresh:
    st.session_state.refresh_count += 1
    time.sleep(5)
    st.rerun()