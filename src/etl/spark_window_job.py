from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Window summary transform with watermark filter")
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--watermark-minutes", type=int, default=5)
    parser.add_argument("--include-late", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    spark = SparkSession.builder.appName("kube-watermark-window-transform").getOrCreate()

    events = spark.read.json(args.input)
    frame = (
        events.withColumn("event_ts", F.to_timestamp("event_ts_utc"))
        .withColumn("ingest_ts", F.to_timestamp("ingest_ts_utc"))
        .withColumn(
            "lag_minutes", (F.col("ingest_ts").cast("long") - F.col("event_ts").cast("long")) / 60.0
        )
        .withColumn("window_minute", F.date_trunc("minute", F.col("event_ts")))
        .withColumn("is_late", F.col("lag_minutes") > F.lit(float(args.watermark_minutes)))
    )

    if not args.include_late:
        frame = frame.where(~F.col("is_late"))

    summary = (
        frame.groupBy("window_minute")
        .agg(
            F.countDistinct("session_id").alias("session_count"),
            F.avg("signal_mv").alias("avg_signal_mv"),
            F.max("vibration_mm").alias("max_vibration_mm"),
            F.sum(
                F.when(F.col("status_code") == F.lit("ALERT"), F.lit(1)).otherwise(F.lit(0))
            ).alias("anomaly_events"),
            F.sum(F.when(F.col("is_late"), F.lit(1)).otherwise(F.lit(0))).alias("late_events"),
        )
        .withColumn("batch_id", F.lit(args.batch_id))
        .withColumn(
            "loaded_at_utc", F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss'Z'")
        )
        .withColumn("window_minute", F.col("window_minute").cast("string"))
        .select(
            "batch_id",
            "window_minute",
            "session_count",
            "avg_signal_mv",
            "max_vibration_mm",
            "anomaly_events",
            "late_events",
            "loaded_at_utc",
        )
    )

    summary.write.mode("overwrite").parquet(args.output)
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
