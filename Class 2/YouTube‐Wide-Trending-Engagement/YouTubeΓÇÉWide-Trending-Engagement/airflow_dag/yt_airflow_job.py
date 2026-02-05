from airflow import DAG
from airflow.utils.dates import days_ago
from airflow.utils.trigger_rule import TriggerRule
from airflow.operators.empty import EmptyOperator
from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator

PROJECT_ID    = "mythic-aloe-457912-d5"
REGION        = "us-central1"
CLUSTER_NAME  = "hadoop-dev"
PYSPARK_URI   = "gs://yt-pyspark-jars/{}"

default_args = {
    "owner":       "airflow",
    "start_date":  days_ago(1),
    "retries":     1,
}

with DAG(
    dag_id="youtube_batch_etl_pipeline",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
) as dag:

    # 1) Kick off each of the three curated ETL jobs in parallel
    etl_trend_duration = DataprocSubmitJobOperator(
        task_id="etl_trend_duration",
        project_id=PROJECT_ID,
        region=REGION,
        asynchronous=False,
        job={
            "reference": {"project_id": PROJECT_ID},
            "placement": {"cluster_name": CLUSTER_NAME},
            "pyspark_job": {
                "main_python_file_uri": PYSPARK_URI.format("etl_trend_duration.py")
            },
        },
    )

    etl_engagement_ratio = DataprocSubmitJobOperator(
        task_id="etl_engagement_ratio",
        project_id=PROJECT_ID,
        region=REGION,
        asynchronous=False,
        job={
            "reference": {"project_id": PROJECT_ID},
            "placement": {"cluster_name": CLUSTER_NAME},
            "pyspark_job": {
                "main_python_file_uri": PYSPARK_URI.format("etl_engagement_ratio.py")
            },
        },
    )

    etl_comment_surges = DataprocSubmitJobOperator(
        task_id="etl_comment_surges",
        project_id=PROJECT_ID,
        region=REGION,
        asynchronous=False,
        job={
            "reference": {"project_id": PROJECT_ID},
            "placement": {"cluster_name": CLUSTER_NAME},
            "pyspark_job": {
                "main_python_file_uri": PYSPARK_URI.format("etl_comment_surges.py")
            },
        },
    )

    # 2) Barrier: wait for all three to finish successfully
    wait_for_etls = EmptyOperator(
        task_id="wait_for_all_etls",
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    # 3) Run aggregator that writes into BigQuery
    aggregate_and_write_bq = DataprocSubmitJobOperator(
        task_id="aggregate_and_write_bq",
        project_id=PROJECT_ID,
        region=REGION,
        asynchronous=False,
        job={
            "reference": {"project_id": PROJECT_ID},
            "placement": {"cluster_name": CLUSTER_NAME},
            "pyspark_job": {
                "main_python_file_uri": PYSPARK_URI.format("aggregator.py"),
                "args": [PROJECT_ID, "yt_analytics"],  # pass your BQ dataset
            },
        },
    )

    # 4) Final no-op to mark success
    done = EmptyOperator(
        task_id="pipeline_done",
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )


    # ─── wiring ────────────────────────────────────────────────
    [etl_trend_duration, etl_engagement_ratio, etl_comment_surges] \
        >> wait_for_etls \
        >> aggregate_and_write_bq \
        >> done