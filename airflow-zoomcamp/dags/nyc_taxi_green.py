import os
import pendulum
import requests
from airflow.sdk import dag, task
from google.cloud import bigquery, storage

BUCKET = "ny-taxi-data"
DATASET = "ny_taxi"
BQ_LOCATION = "US"

STAGING_SCHEMA = [
    bigquery.SchemaField("VendorID", "STRING"),
    bigquery.SchemaField("lpep_pickup_datetime", "TIMESTAMP"),
    bigquery.SchemaField("lpep_dropoff_datetime", "TIMESTAMP"),
    bigquery.SchemaField("store_and_fwd_flag", "STRING"),
    bigquery.SchemaField("RatecodeID", "STRING"),
    bigquery.SchemaField("PULocationID", "STRING"),
    bigquery.SchemaField("DOLocationID", "STRING"),
    bigquery.SchemaField("passenger_count", "INT64"),
    bigquery.SchemaField("trip_distance", "FLOAT64"),
    bigquery.SchemaField("fare_amount", "FLOAT64"),
    bigquery.SchemaField("extra", "FLOAT64"),
    bigquery.SchemaField("mta_tax", "FLOAT64"),
    bigquery.SchemaField("tip_amount", "FLOAT64"),
    bigquery.SchemaField("tolls_amount", "FLOAT64"),
    bigquery.SchemaField("ehail_fee", "FLOAT64"),          # new
    bigquery.SchemaField("improvement_surcharge", "FLOAT64"),
    bigquery.SchemaField("total_amount", "FLOAT64"),
    bigquery.SchemaField("payment_type", "INT64"),
    bigquery.SchemaField("trip_type", "STRING"),           # new
    bigquery.SchemaField("congestion_surcharge", "FLOAT64"),
]

@dag(
    dag_id="nyc_taxi_green",
    start_date=pendulum.datetime(2020, 1, 1, tz="Asia/Kolkata"),
    end_date=pendulum.datetime(2021, 7, 1, tz="Asia/Kolkata"),
    schedule="@monthly",
    catchup=True,
    max_active_runs=1
)
def nyc_taxi_green():
    @task
    def download_and_upload_gcs(**kwargs):
        logical_date = kwargs["logical_date"].in_timezone("Asia/Kolkata")
        year_month = logical_date.format("YYYY-MM")
        filename = f"green_tripdata_{year_month}.csv.gz"
        url= (
            "https://github.com/DataTalksClub/nyc-tlc-data/releases/download/"
            f"green/{filename}"
        )
        local_path = f"/tmp/{filename}"
        gcs_path = f"raw/{filename}"

        try:
            with requests.get(url, stream=True, timeout=120) as resp:
                resp.raise_for_status()
                with open(local_path, "wb") as f:
                    for chunk in resp.iter_content(chunk_size=1024*1024):
                        if chunk:
                            f.write(chunk)

            storage_client = storage.Client()
            storage_client.bucket(BUCKET).blob(gcs_path).upload_from_filename(local_path, timeout=300)

        finally:
            if os.path.exists(local_path):
                os.remove(local_path)

        return {"gcs_uri": f"gs://{BUCKET}/{gcs_path}", "filename": filename}

    @task
    def load_to_bq_staging(meta: dict):
        bq = bigquery.Client(location=BQ_LOCATION)
        staging_table = f"{bq.project}.{DATASET}.green_tripdata_staging"

        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.CSV,
            skip_leading_rows=1,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            schema=STAGING_SCHEMA
        )

        job = bq.load_table_from_uri(
            meta["gcs_uri"], staging_table, job_config=job_config
        )
        job.result()
        return meta

    @task
    def merge_to_bq_main(meta: dict):
        bq = bigquery.Client(location=BQ_LOCATION)
        staging_table = f"{bq.project}.{DATASET}.green_tripdata_staging"
        main_table = f"{bq.project}.{DATASET}.green_tripdata"

        create_sql = f"""
        CREATE TABLE IF NOT EXISTS `{main_table}` (
            unique_row_id STRING,
            filename STRING,
            VendorID STRING,
            lpep_pickup_datetime TIMESTAMP,
            lpep_dropoff_datetime TIMESTAMP,
            store_and_fwd_flag STRING,
            RatecodeID STRING,
            PULocationID STRING,
            DOLocationID STRING,
            passenger_count INT64,
            trip_distance FLOAT64,
            fare_amount FLOAT64,
            extra FLOAT64,
            mta_tax FLOAT64,
            tip_amount FLOAT64,
            tolls_amount FLOAT64,
            ehail_fee FLOAT64,
            improvement_surcharge FLOAT64,
            total_amount FLOAT64,
            payment_type INT64,
            trip_type STRING,
            congestion_surcharge FLOAT64
        )
        PARTITION BY DATE(lpep_pickup_datetime);
        """
        bq.query(create_sql).result()

        merge_sql = f"""
        MERGE INTO `{main_table}` T
        USING (
            WITH hashed AS (
                SELECT
                    TO_HEX(MD5(CONCAT(
                        COALESCE(VendorID, ''),
                        COALESCE(CAST(lpep_pickup_datetime AS STRING), ''),
                        COALESCE(CAST(lpep_dropoff_datetime AS STRING), ''),
                        COALESCE(PULocationID, ''),
                        COALESCE(DOLocationID, ''),
                        COALESCE(CAST(fare_amount AS STRING), ''),
                        COALESCE(CAST(trip_distance AS STRING), '')
                    ))) AS unique_row_id,
                    @filename AS filename,
                    *
                FROM `{staging_table}`
            )
            SELECT *
            FROM hashed
            QUALIFY ROW_NUMBER() OVER (PARTITION BY unique_row_id) = 1
        ) S
        ON T.unique_row_id = S.unique_row_id
        WHEN NOT MATCHED THEN
            INSERT ROW;
        """
        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("filename", "STRING", meta["filename"])
            ]
        )
        bq.query(merge_sql, job_config=job_config).result()

    meta = download_and_upload_gcs()
    loaded = load_to_bq_staging(meta)
    merge_to_bq_main(loaded)

nyc_taxi_green()