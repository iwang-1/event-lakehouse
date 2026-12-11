"""Spark Structured Streaming: Kafka -> dedup (event_id, watermarked) -> 1-minute merchant windows -> Parquet."""
from pyspark.sql import SparkSession, functions as F, types as Tp

SCHEMA = Tp.StructType([Tp.StructField("event_id", Tp.StringType()), Tp.StructField("merchant", Tp.StringType()),
                        Tp.StructField("amount_cents", Tp.LongType()), Tp.StructField("event_ms", Tp.LongType())])
KAFKA_PKG = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"


def spark_session(kafka=True):
    b = SparkSession.builder.master("local[2]").appName("lakehouse")
    if kafka:  # the connector jar is only needed for the Kafka source
        b = b.config("spark.jars.packages", KAFKA_PKG)
    return b.config("spark.sql.shuffle.partitions", "2").config("spark.ui.enabled", "false").getOrCreate()


def with_event_time(df):
    """df has event_id, merchant, amount_cents, event_ms; adds the event_time timestamp column."""
    return df.withColumn("event_time", (F.col("event_ms") / 1000).cast("timestamp"))


def windowed_revenue(events_df, watermark="2 minutes", window="1 minute"):
    """events_df has event_id, merchant, amount_cents, event_time(timestamp). Duplicates dropped within the watermark."""
    return (events_df.withWatermark("event_time", watermark).dropDuplicates(["event_id"])
            .groupBy(F.window("event_time", window), "merchant")
            .agg(F.sum("amount_cents").alias("revenue_cents"), F.count("*").alias("n")))


def run(bootstrap, topic, out_dir, ckpt_dir, spark=None):
    spark = spark or spark_session()
    raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", bootstrap)
           .option("subscribe", topic).option("startingOffsets", "earliest").load())
    ev = with_event_time(raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("j")).select("j.*"))
    return write_windows(windowed_revenue(ev), out_dir, ckpt_dir)


def write_windows(agg, out_dir, ckpt_dir):
    flat = agg.select(F.col("window.start").alias("window_start"), "merchant", "revenue_cents", "n")
    # append mode emits a window only after the watermark passes it, so each window is written exactly once
    return (flat.writeStream.outputMode("append").format("parquet").option("path", out_dir)
            .option("checkpointLocation", ckpt_dir).trigger(availableNow=True).start())
