"""
spark_processor/pyspark_version.py

Production-grade PySpark Structured Streaming version.
Requires a running Kafka broker and Spark installation.

Run with:
    spark-submit \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,\
                   org.mongodb.spark:mongo-spark-connector_2.12:10.3.0 \
        spark_processor/pyspark_version.py
"""
import os
import sys

def run_spark_streaming():
    try:
        from pyspark.sql import SparkSession
        from pyspark.sql.functions import (
            col, from_json, udf, current_timestamp,
            window, count, avg
        )
        from pyspark.sql.types import (
            StructType, StructField, StringType,
            IntegerType, FloatType, DoubleType
        )
    except ImportError:
        print("PySpark not installed. Run: pip install pyspark")
        sys.exit(1)

    from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
    _analyzer = SentimentIntensityAnalyzer()

    # Schema for incoming Kafka messages
    POST_SCHEMA = StructType([
        StructField("id", StringType()),
        StructField("subreddit", StringType()),
        StructField("title", StringType()),
        StructField("text", StringType()),
        StructField("score", IntegerType()),
        StructField("num_comments", IntegerType()),
        StructField("upvote_ratio", FloatType()),
        StructField("author", StringType()),
        StructField("created_utc", StringType()),
        StructField("url", StringType()),
        StructField("source", StringType()),
    ])

    # UDFs for sentiment
    @udf(returnType=DoubleType())
    def get_compound(text):
        if not text:
            return 0.0
        return float(_analyzer.polarity_scores(text)["compound"])

    @udf(returnType=StringType())
    def get_label(compound):
        if compound is None:
            return "neutral"
        if compound >= 0.05:
            return "positive"
        elif compound <= -0.05:
            return "negative"
        return "neutral"

    # Spark session
    spark = (
        SparkSession.builder
        .appName("RedditSentimentStreaming")
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                "org.mongodb.spark:mongo-spark-connector_2.12:10.3.0")
        .config("spark.mongodb.write.connection.uri",
                os.getenv("MONGO_URI", "mongodb://localhost:27017/"))
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = os.getenv("KAFKA_TOPIC_RAW", "reddit_raw_posts")

    # Read from Kafka
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .load()
    )

    # Parse JSON
    parsed = (
        raw_stream
        .selectExpr("CAST(value AS STRING) as json_str", "timestamp as kafka_ts")
        .select(from_json(col("json_str"), POST_SCHEMA).alias("data"), col("kafka_ts"))
        .select("data.*", "kafka_ts")
    )

    # Add sentiment
    enriched = (
        parsed
        .withColumn("combined_text", col("title") + " " + col("text"))
        .withColumn("compound", get_compound(col("combined_text")))
        .withColumn("sentiment_label", get_label(col("compound")))
        .withColumn("processed_at", current_timestamp())
    )

    # Windowed aggregations (1-minute tumbling window)
    windowed_agg = (
        enriched
        .withWatermark("processed_at", "2 minutes")
        .groupBy(
            window(col("processed_at"), "1 minute"),
            col("subreddit"),
            col("sentiment_label")
        )
        .agg(
            count("*").alias("post_count"),
            avg("compound").alias("avg_compound"),
        )
    )

    # Write enriched stream to MongoDB
    def write_to_mongo(batch_df, batch_id):
        if batch_df.count() > 0:
            (batch_df
             .drop("combined_text")
             .write
             .format("mongodb")
             .option("database", os.getenv("MONGO_DB", "sentiment_db"))
             .option("collection", os.getenv("MONGO_COLLECTION", "reddit_sentiment"))
             .mode("append")
             .save())
            print(f"Batch {batch_id}: wrote {batch_df.count()} records to MongoDB")

    # Start streaming queries
    enriched_query = (
        enriched
        .drop("combined_text")
        .writeStream
        .foreachBatch(write_to_mongo)
        .outputMode("append")
        .option("checkpointLocation", "/tmp/spark_checkpoint/enriched")
        .trigger(processingTime="10 seconds")
        .start()
    )

    console_query = (
        windowed_agg
        .writeStream
        .outputMode("update")
        .format("console")
        .option("truncate", False)
        .trigger(processingTime="30 seconds")
        .start()
    )

    print("✅ PySpark Structured Streaming started. Press Ctrl+C to stop.")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    run_spark_streaming()
