"""Airflow 3 TaskFlow DAG for Open-Meteo extraction and MinIO staging."""

from datetime import datetime, timedelta, timezone
import logging
import os

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.sdk import dag, get_current_context, task

from include.extract import (
    BuildS3Key,
    DataframeToParquetBytes,
    FetchWeatherPayload,
    TransformPayloadToDataframe,
)

LOGGER = logging.getLogger(__name__)
MINIO_CONN_ID: str = "minio_s3"
MINIO_BUCKET: str = os.getenv("MINIO_BUCKET", "datalake")
DEFAULT_ARGS: dict[str, object] = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


@dag(
    dag_id="weather_etl_pipeline",
    schedule="@daily",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["etl", "minio", "parquet"],
)

# ──────────────────────────────────────────────────────────────────────────────

def WeatherEtlPipeline() -> None:
    """Orchestrate daily weather ingestion into MinIO as partitioned Parquet."""

    @task(task_id="extract_and_stage_to_minio")
    def ExtractAndStageToMinio() -> str:
        """Fetch weather data for the run date and upload Parquet to MinIO.

        Returns:
            S3 object key written to the MinIO bucket (lightweight XCom).
        """
        context = get_current_context()
        logical_dt = context.get("logical_date") or context["dag_run"].run_after
        execution_date: str = logical_dt.strftime("%Y-%m-%d")

        payload = FetchWeatherPayload(execution_date=execution_date)
        dataframe = TransformPayloadToDataframe(
            payload=payload,
            execution_date=execution_date,
        )
        parquet_bytes = DataframeToParquetBytes(dataframe=dataframe)
        s3_key = BuildS3Key(execution_date=execution_date)

        s3_hook = S3Hook(aws_conn_id=MINIO_CONN_ID)
        s3_hook.load_bytes(
            bytes_data=parquet_bytes,
            key=s3_key,
            bucket_name=MINIO_BUCKET,
            replace=True,
        )

        LOGGER.info(
            "Uploaded %d rows to s3://%s/%s",
            len(dataframe),
            MINIO_BUCKET,
            s3_key,
        )
        return s3_key

    ExtractAndStageToMinio()

WeatherEtlPipeline()