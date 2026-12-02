"""Glue Spark job: raw JSON in S3 -> the star schema as Parquet tables for Athena.

Every run reads ALL raw files and rebuilds the three tables from scratch. At this
size (a few MB) that takes seconds and is always correct. Events that were landed
twice (the lookback overlap) are removed with dropDuplicates.

Local:  python src/transform.py --raw data/raw --out data/processed
Glue:   --raw s3://mvsaquezdataengacademy/data_lake/inbound/wistia_api/raw --out s3://mvsaquezdataengacademy/data_lake/inbound/wistia_api/processed
        --channels s3://mvsaquezdataengacademy/data_lake/inbound/wistia_api/config/media_channels.csv
"""

import argparse

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

EMBED_URL = "https://fast.wistia.net/embed/iframe/"


# 1. A helper: keep the newest row per key.
def latest(df, key, order_col):
    """Number the rows of each key from newest to oldest, keep row 1."""
    w = Window.partitionBy(key).orderBy(F.desc(order_col))
    return df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")


# 2. The three tables from the raw events: media, media_channel, and media_event.
def build_dim_media(medias, channels):
    return (
        latest(medias, "hashed_id", "updated")
        .select(
            F.col("hashed_id").alias("media_id"),
            F.col("name").alias("title"),
            F.concat(F.lit(EMBED_URL), F.col("hashed_id")).alias("url"),
            F.to_timestamp("created").alias("created_at"),
            F.col("duration").cast("double").alias("duration_sec"),
        )
        .join(channels, "media_id", "left")
        .fillna({"channel": "Unknown"})
    )


def build_dim_visitor(events):
    return latest(events, "visitor_key", "received_at").select(
        F.col("visitor_key").alias("visitor_id"),
        F.col("ip").alias("ip_address"),
        "country",
    )


def build_fact_media_engagement(events, dim_media, media_stats):
    """Grain: one row per media x visitor x day.

    play_count        = viewing sessions (events) that day
    total_watch_time  = sum of (percent_viewed x video length), in seconds
    watched_percent   = the furthest the visitor got that day (0-100)
    play_rate         = the video's play rate from the newest stats snapshot
                        (Wistia doesn't report loads per visitor)
    """
    pct = F.col("percent_viewed").cast("double")
    rates = latest(media_stats, "media_id", "snapshot_date").select(
        "media_id", F.col("play_rate").cast("double").alias("play_rate")
    )
    return (
        events.join(dim_media.select("media_id", "duration_sec"), "media_id", "left")
        .groupBy(
            "media_id",
            F.col("visitor_key").alias("visitor_id"),
            F.to_date(F.to_timestamp("received_at")).alias("date"),
        )
        .agg(
            F.count("*").alias("play_count"),
            F.round(F.sum(pct * F.col("duration_sec")), 2).alias(
                "total_watch_time_sec"
            ),
            F.round(F.max(pct) * 100, 2).alias("watched_percent"),
        )
        .join(rates, "media_id", "left")
    )


# ---- 3) Read raw, build, write ----
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw", default="data/raw")
    parser.add_argument("--out", default="data/processed")
    parser.add_argument("--channels", default="config/media_channels.csv")
    args, _ = parser.parse_known_args()  # Glue adds arguments of its own: ignore them

    spark = (
        SparkSession.builder.appName("wistia_transform")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    # Read ALL raw files. Spark turns the ingest_date=... folder names into a column.
    events = spark.read.json(f"{args.raw}/events/").dropDuplicates(["event_key"])
    medias = spark.read.json(f"{args.raw}/medias/")
    media_stats = spark.read.json(f"{args.raw}/media_stats/")
    channels = spark.read.csv(args.channels, header=True)

    dim_media = build_dim_media(medias, channels)
    tables = {
        "dim_media": dim_media,
        "dim_visitor": build_dim_visitor(events),
        "fact_media_engagement": build_fact_media_engagement(
            events, dim_media, media_stats
        ),
    }
    for name, df in tables.items():
        df.write.mode("overwrite").parquet(
            f"{args.out}/{name}/"
        )  # replace the whole table
        print(f"{name}: {spark.read.parquet(f'{args.out}/{name}/').count()} rows")

    spark.stop()


if __name__ == "__main__":
    main()
