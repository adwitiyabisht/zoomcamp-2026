import gzip
import os
import shutil
import urllib.request
from datetime import datetime
import pendulum

from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.providers.postgres.hooks.postgres import PostgresHook

@dag(
    dag_id="nyc_taxi_postgres",
    start_date=pendulum.datetime(2020, 1, 1, tz="Asia/Kolkata"),
    end_date=pendulum.datetime(2020, 12, 1, tz="Asia/Kolkata"),
    schedule="@monthly",
    catchup=True,
    max_active_runs=1
)
def nyc_taxi_pipeline():

    @task
    def build_url(**kwargs):
        logical_date = kwargs["logical_date"].in_timezone("Asia/Kolkata")
        year_month = logical_date.strftime("%Y-%m")
        url = f"https://github.com/DataTalksClub/nyc-tlc-data/releases/download/yellow/yellow_tripdata_{year_month}.csv.gz"
        print(url)
        return url

    @task
    def download_data(**kwargs):

        ti = kwargs["ti"]
        url = ti.xcom_pull(task_ids="build_url")

        gz_path = "/tmp/taxi_data.csv.gz"
        csv_path = "/tmp/taxi_data.csv"

        print(f"Downloading {url}...")
        urllib.request.urlretrieve(url, gz_path)

        with gzip.open(gz_path, "rb") as f_in, open(csv_path, "wb") as f_out:
            shutil.copyfileobj(f_in, f_out)

        os.remove(gz_path)
        print(f"Saved unzipped file to {csv_path}")
        return csv_path

    @task
    def load_to_staging(**kwargs):
        ti = kwargs["ti"]
        csv_path = ti.xcom_pull(task_ids="download_data")

        hook = PostgresHook(postgres_conn_id="ny_taxi_postgres")
        conn = hook.get_conn()
        cur = conn.cursor()
        cur.execute("""
            DROP TABLE IF EXISTS yellow_tripdata_staging;
            CREATE TABLE yellow_tripdata_staging (
                VendorID TEXT, tpep_pickup_datetime TIMESTAMP, tpep_dropoff_datetime TIMESTAMP,
                passenger_count INTEGER, trip_distance DOUBLE PRECISION, RatecodeID TEXT,
                store_and_fwd_flag TEXT, PULocationID TEXT, DOLocationID TEXT,
                payment_type INTEGER, fare_amount DOUBLE PRECISION, extra DOUBLE PRECISION,
                mta_tax DOUBLE PRECISION, tip_amount DOUBLE PRECISION, tolls_amount DOUBLE PRECISION,
                improvement_surcharge DOUBLE PRECISION, total_amount DOUBLE PRECISION,
                congestion_surcharge DOUBLE PRECISION
            );
        """)

        with open(csv_path, "r") as f:
            with cur.copy("COPY yellow_tripdata_staging FROM STDIN WITH CSV HEADER") as copy:
                while data := f.read(65536):
                    copy.write(data)

        conn.commit()
        cur.close()
        conn.close()
        print("Loaded CSV into yellow_tripdata_staging!")

    @task
    def merge_to_main(**kwargs):
        logical_date = kwargs["logical_date"].in_timezone("Asia/Kolkata")
        year_month = logical_date.strftime("%Y-%m")
        file_name = f"yellow_tripdata_{year_month}.csv"

        hook = PostgresHook(postgres_conn_id="ny_taxi_postgres")
        conn = hook.get_conn()
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS yellow_tripdata (
                unique_row_id TEXT PRIMARY KEY,
                filename TEXT,
                VendorID TEXT, tpep_pickup_datetime TIMESTAMP, tpep_dropoff_datetime TIMESTAMP,
                passenger_count INTEGER, trip_distance DOUBLE PRECISION, RatecodeID TEXT,
                store_and_fwd_flag TEXT, PULocationID TEXT, DOLocationID TEXT,
                payment_type INTEGER, fare_amount DOUBLE PRECISION, extra DOUBLE PRECISION,
                mta_tax DOUBLE PRECISION, tip_amount DOUBLE PRECISION, tolls_amount DOUBLE PRECISION,
                improvement_surcharge DOUBLE PRECISION, total_amount DOUBLE PRECISION,
                congestion_surcharge DOUBLE PRECISION
            );
        """)

        # Deduplicate and merge from staging into main
        cur.execute(f"""
            INSERT INTO yellow_tripdata
            SELECT DISTINCT ON (unique_row_id)
                md5(CONCAT(
                    COALESCE(VendorID, ''),
                    COALESCE(tpep_pickup_datetime::text, ''),
                    COALESCE(tpep_dropoff_datetime::text, ''),
                    COALESCE(PULocationID, ''),
                    COALESCE(DOLocationID, ''),
                    COALESCE(fare_amount::text, ''),
                    COALESCE(trip_distance::text, '')
                )) AS unique_row_id,
                '{file_name}' AS filename,
                *
            FROM yellow_tripdata_staging
            ON CONFLICT (unique_row_id) DO NOTHING;
        """)

        conn.commit()
        cur.close()
        conn.close()
        print(f"Merged {file_name} into yellow_tripdata!")

    build_url() >> download_data() >> load_to_staging() >> merge_to_main()

nyc_taxi_pipeline()

