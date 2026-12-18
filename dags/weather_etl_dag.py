"""Hybrid Lakehouse weather ETL DAG (Airflow 3 TaskFlow API).

Flow:
    extract_and_stage_to_minio -> load_parquet_to_postgres -> validate_partition_quality

XComs carry lightweight metadata (S3 keys, ISO dates, row counts) only.
"""

from __future__ import annotations

from contextlib import closing
from datetime import datetime, timedelta, timezone
import logging
import os
from pathlib import Path
from typing import Any

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, get_current_context, task

from include.extract import (
    BuildS3Key,
    DEFAULT_CITY,
    DataframeToParquetBytes,
    FetchWeatherPayload,
    TransformPayloadToDataframe,
)
from include.load import (
    ApplySchemaSql,
    FetchPartitionQualityMetrics,
    ParquetBytesToDataframe,
    UpsertWeatherDataframe,
    ValidateQualityMetrics,
)

LOGGER = logging.getLogger(__name__)


def ParseBoolEnv(var_name: str, default: bool = False) -> bool:
    """Parse a boolean environment variable safely.

    Args:
        var_name: Environment variable key.
        default: Value returned when the variable is unset.

    Returns:
        Parsed boolean flag.
    """
    raw_value = os.getenv(var_name)
    if raw_value is None:
        return default
    return raw_value.strip().lower() in {"1", "true", "yes"}


MINIO_CONN_ID: str = os.getenv("MINIO_CONN_ID", "minio_s3")
MINIO_BUCKET: str = os.getenv("MINIO_BUCKET", "datalake")
POSTGRES_CONN_ID: str = os.getenv("POSTGRES_CONN_ID", "postgres_warehouse")
SQL_DIR: Path = Path(os.getenv("SQL_DIR", "/opt/airflow/sql"))
DATASET_NAME: str = os.getenv("WEATHER_DATASET_NAME", "weather")
EXPECTED_ROWS: int = int(os.getenv("WEATHER_EXPECTED_ROWS", "24"))
ALLOW_NULL_METRICS: bool = ParseBoolEnv("WEATHER_ALLOW_NULL_METRICS", False)

SCHEMA_SQL_PATH: Path = SQL_DIR / "create_tables.sql"
UPSERT_SQL_PATH: Path = SQL_DIR / "upsert_weather.sql"

DEFAULT_ARGS: dict[str, Any] = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


def ResolveExecutionDateUtc(context: dict[str, Any]) -> datetime:
    """Extract a UTC-aware execution timestamp from the Airflow task context.

    Args:
        context: Runtime dictionary returned by ``get_current_context()``.

    Returns:
        UTC-aware ``datetime`` representing the target partition day.

    Raises:
        ValueError: If neither ``logical_date`` nor ``data_interval_start`` exists.
    """
    raw_date = context.get("logical_date") or context.get("data_interval_start")
    if raw_date is None:
        raise ValueError(
            "Airflow logical_date is required for deterministic partitioning."
        )
    if raw_date.tzinfo is None:
        return raw_date.replace(tzinfo=timezone.utc)
    return raw_date.astimezone(timezone.utc)


@dag(
    dag_id="weather_etl_pipeline",
    schedule="@daily",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["etl", "weather", "minio", "postgres", "hybrid-lakehouse"],
    doc_md=__doc__,
)
def WeatherEtlPipeline() -> None:
    """Orchestrate hourly weather extraction, Parquet staging, upsert, and QA."""

    @task(task_id="extract_and_stage_to_minio")
    def ExtractAndStageToMinio() -> dict[str, Any]:
        """Fetch one UTC day from Open-Meteo and stage Snappy Parquet in MinIO.

        Returns:
            Lightweight partition metadata for downstream loading.
        """
        context = get_current_context()
        logical_dt = ResolveExecutionDateUtc(context=context)
        execution_date: str = logical_dt.strftime("%Y-%m-%d")

        payload = FetchWeatherPayload(execution_date=execution_date)
        dataframe = TransformPayloadToDataframe(
            payload=payload,
            execution_date=execution_date,
            city=DEFAULT_CITY,
        )
        parquet_bytes = DataframeToParquetBytes(dataframe=dataframe)
        s3_key = BuildS3Key(
            execution_date=execution_date,
            dataset=DATASET_NAME,
        )

        s3_hook = S3Hook(aws_conn_id=MINIO_CONN_ID)
        s3_hook.load_bytes(
            bytes_data=parquet_bytes,
            key=s3_key,
            bucket_name=MINIO_BUCKET,
            replace=True,
        )

        LOGGER.info(
            "Staged %s rows (%s bytes) to s3://%s/%s",
            len(dataframe),
            len(parquet_bytes),
            MINIO_BUCKET,
            s3_key,
        )
        return {
            "s3_key": s3_key,
            "bucket": MINIO_BUCKET,
            "partition_date": execution_date,
            "city": DEFAULT_CITY,
            "row_count": int(len(dataframe)),
            "byte_size": int(len(parquet_bytes)),
        }

    @task(task_id="load_parquet_to_postgres")
    def LoadParquetToPostgres(stage_metadata: dict[str, Any]) -> dict[str, Any]:
        """Read Parquet bytes from MinIO and upsert into raw.weather_hourly.

        Args:
            stage_metadata: XCom metadata emitted by ``extract_and_stage_to_minio``.

        Returns:
            Lightweight load summary for downstream quality validation.
        """
        s3_key = str(stage_metadata["s3_key"])
        bucket = str(stage_metadata["bucket"])
        partition_date = str(stage_metadata["partition_date"])
        city = str(stage_metadata["city"])

        s3_hook = S3Hook(aws_conn_id=MINIO_CONN_ID)
        s3_object = s3_hook.get_key(key=s3_key, bucket_name=bucket)
        if s3_object is None:
            raise FileNotFoundError(
                f"Parquet object not found at s3://{bucket}/{s3_key}"
            )

        with closing(s3_object.get()["Body"]) as body_stream:
            parquet_bytes = body_stream.read()

        dataframe = ParquetBytesToDataframe(parquet_bytes=parquet_bytes)

        postgres_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        with closing(postgres_hook.get_conn()) as connection:
            ApplySchemaSql(connection=connection, sql_path=SCHEMA_SQL_PATH)
            rows_affected = UpsertWeatherDataframe(
                connection=connection,
                dataframe=dataframe,
                upsert_sql_path=UPSERT_SQL_PATH,
            )

        LOGGER.info(
            "Upserted partition %s (%s): staged=%s affected=%s",
            partition_date,
            city,
            len(dataframe),
            rows_affected,
        )
        return {
            "s3_key": s3_key,
            "partition_date": partition_date,
            "city": city,
            "rows_staged": int(len(dataframe)),
            "rows_affected": int(rows_affected),
        }

    @task(task_id="validate_partition_quality")
    def ValidatePartitionQuality(load_metadata: dict[str, Any]) -> dict[str, Any]:
        """Verify row count, PK uniqueness, and metric non-null coverage.

        Args:
            load_metadata: XCom metadata emitted by ``load_parquet_to_postgres``.

        Returns:
            JSON-serializable quality metrics dictionary.
        """
        partition_date = str(load_metadata["partition_date"])
        city = str(load_metadata["city"])

        postgres_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        with closing(postgres_hook.get_conn()) as connection:
            metrics = FetchPartitionQualityMetrics(
                connection=connection,
                partition_date=partition_date,
                city=city,
            )

        ValidateQualityMetrics(
            metrics=metrics,
            expected_rows=EXPECTED_ROWS,
            allow_null_metrics=ALLOW_NULL_METRICS,
        )
        LOGGER.info("Quality gate passed: %s", metrics)
        return metrics

    stage_metadata = ExtractAndStageToMinio()
    load_metadata = LoadParquetToPostgres(stage_metadata=stage_metadata)
    ValidatePartitionQuality(load_metadata=load_metadata)


WeatherEtlPipeline()