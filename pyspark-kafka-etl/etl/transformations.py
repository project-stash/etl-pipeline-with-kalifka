from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from schemas.order_schema import ORDER_SCHEMA

def parse_kafka_messages(raw_df: DataFrame) -> DataFrame:
    return (
        raw_df
        .select(F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("data"))
        .select("data.*")
        .filter(F.col("order_id").isNotNull())
    )
#f.col= grab the column from the data
def enrich_orders(df: DataFrame) -> DataFrame:
    return (
        df
        .withColumn("revenue", F.round(F.col("quantity") * F.col("unit_price") * (1 - F.coalesce(F.col("discount_pct"), F.lit(0))), 2))
        .withColumn("estimated_profit", F.round(F.col("revenue") * 0.35, 2))
        .withColumn("order_tier", F.when(F.col("revenue") < 50, "small").when(F.col("revenue") < 300, "medium").otherwise("large"))
        .withColumn("region", F.upper(F.col("region")))
        .withColumn("alert_flag", (F.col("status") == "cancelled") & (F.col("revenue") > 500))
        .withColumn("processed_at", F.current_timestamp())
    )

def aggregate_by_window(df: DataFrame, window_duration="5 minutes", slide_duration="1 minute", watermark_delay="2 minutes") -> DataFrame:
    return (
        df
        .withWatermark("event_timestamp", watermark_delay)
        .groupBy(F.window("event_timestamp", window_duration, slide_duration), "category", "region", "status")
        .agg(
            F.count("order_id").alias("order_count"),
            F.sum("revenue").alias("total_revenue"),
            F.avg("revenue").alias("avg_revenue"),
            F.sum("estimated_profit").alias("total_profit"),
            F.approx_count_distinct("user_id").alias("unique_users"),
            F.sum(F.when(F.col("alert_flag"), 1).otherwise(0)).alias("cancelled_high_value"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "category", "region", "status", "order_count",
            F.round("total_revenue", 2).alias("total_revenue"),
            F.round("avg_revenue", 2).alias("avg_revenue"),
            F.round("total_profit", 2).alias("total_profit"),
            "unique_users", "cancelled_high_value",
        )
    )