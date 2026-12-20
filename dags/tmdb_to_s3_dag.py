import json
import time
from datetime import datetime, timedelta
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator

API_KEY = "b7f350a1a71436bf86a7f50ec6f2fb8e"
BUCKET_NAME = "sundram-tmdb-movies-2026"


def fetch_and_upload_to_s3(**context):
    session = requests.Session()
    retries = Retry(total=3, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504])
    session.mount("https://", HTTPAdapter(max_retries=retries))

    all_movies = []

    for i in range(1, 501):
        url = f"https://api.themoviedb.org/3/movie/top_rated?api_key={API_KEY}&language=en-US&page={i}"
        try:
            response = session.get(url, timeout=10)
            data = response.json()

            if "results" in data:
                all_movies.extend(data["results"])
                if i % 50 == 0:
                    print(f"Progress: Fetched {i}/500 pages ({len(all_movies)} movies)...")
            else:
                print(f"Stopped at page {i}: {data.get('status_message', 'Unknown error')}")
                break

            time.sleep(0.05)
        except requests.exceptions.RequestException as e:
            print(f"Network error on page {i}: {e}")
            raise

    if not all_movies:
        raise ValueError("No movies fetched from TMDB API. Aborting S3 upload.")

    execution_date = context["ds"]
    s3_key = f"raw/top_rated_movies_{execution_date}.json"
    json_data = json.dumps(all_movies, indent=4, ensure_ascii=False)

    s3_hook = S3Hook(aws_conn_id="aws_default")
    s3_hook.load_string(
        string_data=json_data,
        key=s3_key,
        bucket_name=BUCKET_NAME,
        replace=True,
    )

    print(f"Successfully uploaded {len(all_movies)} movies to s3://{BUCKET_NAME}/{s3_key}")


default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="tmdb_to_s3_pipeline",
    default_args=default_args,
    description="Daily TMDB top rated movies fetch karke AWS S3 mein upload aur Databricks trigger karta hai",
    start_date=datetime(2026, 12, 1),
    schedule="30 6 * * *",
    catchup=False,
    max_active_runs=1,
) as dag:

    upload_tmdb_task = PythonOperator(
        task_id="fetch_and_upload_tmdb_to_s3",
        python_callable=fetch_and_upload_to_s3,
    )

    trigger_databricks_job = DatabricksRunNowOperator(
        task_id="trigger_databricks_silver_gold",
        databricks_conn_id="databricks_default",
        job_id=656803668979039,
        notebook_params={
            "s3_key": "raw/top_rated_movies_{{ ds }}.json"
        },
    )

    # Pehle S3 upload hoga, success hote hi Databricks sirf wahi file transform karega
    upload_tmdb_task >> trigger_databricks_job