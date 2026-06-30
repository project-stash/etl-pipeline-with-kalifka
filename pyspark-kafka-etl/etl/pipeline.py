import sys, os, yaml
#It tells Python where to find the other files in your project.
sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from pyspark.sql import functions as F
from etl.spark_session import build_spark_session
from etl.transformations import parse_kafka_messages, enrich_orders, aggregate_by_window
from etl.gcs_bq_loader import make_foreachbatch_handler
#READS THE FILE SO THEY CAN READ THE SETTINGS
def load_config(path="config/config.yaml"):
    with open(path) as f:
        return yaml.safe_load(f)
#Connects PySpark to Kafka and starts reading from the raw-orders topic
def _kafka_source(spark, servers, topic):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", servers)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )
#Sends alert messages back to Kafka topic enriched-orders — specifically the high value cancellations
def _kafka_sink(df, servers, topic, checkpoint, trigger_interval):
    return (
        df.select(F.col("order_id").alias("key"), F.to_json(F.struct("*")).alias("value"))
        .writeStream.format("kafka")
        .option("kafka.bootstrap.servers", servers)
        .option("topic", topic)
        .option("checkpointLocation", checkpoint)
        .outputMode("append")
        .trigger(processingTime=trigger_interval)
        .start()
    )

def run(config_path="config/config.yaml"):
    cfg = load_config(config_path)
    kafka_cfg, spark_cfg = cfg["kafka"], cfg["spark"]
    out_cfg, gcs_cfg, bq_cfg = cfg["output"], cfg["gcs"], cfg["bigquery"]
    #start spark
    spark = build_spark_session(spark_cfg["app_name"], spark_cfg["master"])
    spark.sparkContext.setLogLevel("WARN")
    #read from kafka
    raw_df = _kafka_source(spark, kafka_cfg["bootstrap_servers"], kafka_cfg["topic_orders"])
    #transform
    enriched_df = enrich_orders(parse_kafka_messages(raw_df))

    # Sink 1: enriched events → GCS → BigQuery
    enriched_query = (
        enriched_df.writeStream
        .foreachBatch(make_foreachbatch_handler(gcs_cfg["enriched_prefix"], gcs_cfg["bucket"], bq_cfg))
        .option("checkpointLocation", f"{spark_cfg['checkpoint_dir']}/enriched")
        .trigger(processingTime=spark_cfg["trigger_interval"])
        .start()
    )

    # Sink 2: windowed aggregations → GCS → BigQuery
    agg_df = aggregate_by_window(enriched_df, out_cfg["window_duration"], out_cfg["slide_duration"], out_cfg["watermark_delay"])
    agg_query = (
        agg_df.writeStream
        .foreachBatch(make_foreachbatch_handler(gcs_cfg["aggregated_prefix"], gcs_cfg["bucket"], bq_cfg))
        .option("checkpointLocation", f"{spark_cfg['checkpoint_dir']}/agg")
        .trigger(processingTime=spark_cfg["trigger_interval"])
        .start()
    )

    # Sink 3: alerts → Kafka
    alerts_query = _kafka_sink(
        enriched_df.filter(F.col("alert_flag") == True),
        kafka_cfg["bootstrap_servers"], kafka_cfg["topic_enriched"],
        f"{spark_cfg['checkpoint_dir']}/alerts", spark_cfg["trigger_interval"]
    )

    print("Streaming queries started. Awaiting termination...")
    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    run()