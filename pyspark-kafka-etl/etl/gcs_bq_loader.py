from google.cloud import bigquery
from google.cloud.bigquery import LoadJobConfig, SourceFormat, WriteDisposition
import logging

logger = logging.getLogger(__name__)
#Creates the BigQuery dataset if it doesn't already exist.
def ensure_dataset(client, project, dataset, location):
    dataset_ref = bigquery.Dataset(f"{project}.{dataset}")
    dataset_ref.location = location
    client.create_dataset(dataset_ref, exists_ok=True)
#The main function that triggers a BigQuery load job:
def load_gcs_to_bigquery(gcs_uri, project, dataset, table, location="US", write_disposition="WRITE_APPEND"):
    client = bigquery.Client(project=project)
    ensure_dataset(client, project, dataset, location)
    table_ref = f"{project}.{dataset}.{table}"
    job_config = LoadJobConfig(
        source_format=SourceFormat.PARQUET,
        write_disposition=getattr(WriteDisposition, write_disposition),
        autodetect=True,
    )
    load_job = client.load_table_from_uri(gcs_uri, table_ref, job_config=job_config)
    logger.info(f"BQ load job started: {load_job.job_id} → {table_ref}")
    load_job.result()
    logger.info(f"BQ load complete: {load_job.output_rows} rows → {table_ref}")
#Every 10 sec:
#  1. PySpark processes a batch of orders
#  2. Writes them as Parquet to GCS
#  3. Triggers a BigQuery load job for those files
def make_foreachbatch_handler(gcs_prefix, gcs_bucket, bq_cfg):
    def handler(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        gcs_path = f"gs://{gcs_bucket}/{gcs_prefix}/batch_{batch_id}"
        batch_df.write.mode("overwrite").parquet(gcs_path)
        load_gcs_to_bigquery(
            gcs_uri=f"{gcs_path}/*.parquet",
            project=bq_cfg["project"],
            dataset=bq_cfg["dataset"],
            table=bq_cfg["table_enriched"] if "enriched" in gcs_prefix else bq_cfg["table_aggregated"],
            location=bq_cfg["location"],
            write_disposition=bq_cfg["write_disposition"],
        )
    return handler