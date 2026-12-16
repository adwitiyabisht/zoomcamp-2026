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
    schedule="@monthly",
    catchup=False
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

    build_url() >> download_data()

nyc_taxi_pipeline()