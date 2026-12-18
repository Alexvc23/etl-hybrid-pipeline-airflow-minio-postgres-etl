"""Pure-Python warehouse loading and quality-validation helpers.

Designed with zero Airflow imports so pure transformation and validation
functions can be tested directly from a lightweight host virtual environment.
"""

from __future__ import annotations

import io
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

WEATHER_COLUMNS: tuple[str, ...] = (
    "record_id",
    "city",
    "observation_time",
    "partition_date",
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
)
NUMERIC_COLUMNS: tuple[str, ...] = (
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
)
REQUIRED_NON_NULL_COLUMNS: tuple[str, ...] = (
    "record_id",
    "city",
    "observation_time",
    "partition_date",
)
UPSERT_PAGE_SIZE: int = 1000

CREATE_STAGING_TABLE_SQL: str = """
CREATE TEMP TABLE staging_weather_hourly (
    LIKE raw.weather_hourly INCLUDING DEFAULTS
) ON COMMIT DROP;
"""

INSERT_STAGING_SQL: str = """
INSERT INTO staging_weather_hourly (
    record_id,
    city,
    observation_time,
    partition_date,
    temperature_2m,
    relative_humidity_2m,
    precipitation,
    wind_speed_10m
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s);
"""

QUALITY_CHECK_SQL: str = """
SELECT
    COUNT(*) AS row_count,
    COUNT(DISTINCT record_id) AS unique_record_ids,
    COUNT(temperature_2m) AS non_null_temperature,
    COUNT(relative_humidity_2m) AS non_null_humidity,
    COUNT(precipitation) AS non_null_precipitation,
    COUNT(wind_speed_10m) AS non_null_wind_speed,
    MIN(observation_time) AS min_observation_time,
    MAX(observation_time) AS max_observation_time,
    MAX(ingested_at) AS max_ingested_at
FROM raw.weather_hourly
WHERE partition_date = %s AND city = %s;
"""


def LoadSqlFile(sql_path: Path) -> str:
    """Read and validate a non-empty SQL script from disk.

    Args:
        sql_path: Filesystem path to the SQL script.

    Returns:
        UTF-8 SQL text content.

    Raises:
        FileNotFoundError: If ``sql_path`` does not exist.
        ValueError: If the SQL file is empty or whitespace-only.
    """
    if not sql_path.is_file():
        raise FileNotFoundError(f"SQL file not found: {sql_path}")

    sql_text = sql_path.read_text(encoding="utf-8").strip()
    if not sql_text:
        raise ValueError(f"SQL file is empty: {sql_path}")
    return sql_text


def NormalizeScalar(value: Any) -> Any:
    """Convert Pandas/NumPy missing markers and scalars to DB-safe Python types.

    Postgres ``DOUBLE PRECISION`` accepts literal ``'NaN'`` strings/floats instead
    of SQL ``NULL`` if Pandas missing values are not normalized to ``None``.

    Args:
        value: Arbitrary cell value from a Pandas DataFrame row.

    Returns:
        ``None`` for ``None``/``NaN``/``NaT``/``pd.NA``, native Python
        ``datetime`` for ``pd.Timestamp``, native scalar for NumPy values,
        or the original object otherwise.
    """
    if value is None:
        return None
    if isinstance(value, (list, tuple, dict, set)):
        return value
    if pd.isna(value):
        return None
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    if isinstance(value, np.generic):
        return value.item()
    return value


def ParquetBytesToDataframe(parquet_bytes: bytes) -> pd.DataFrame:
    """Deserialize Parquet bytes into a schema-checked DataFrame.

    Args:
        parquet_bytes: Raw Snappy-compressed Parquet payload read from MinIO.

    Returns:
        DataFrame ordered strictly by ``WEATHER_COLUMNS``.

    Raises:
        ValueError: If bytes are empty or required columns are missing.
        TypeError: If any column in ``NUMERIC_COLUMNS`` is non-numeric.
    """
    if not parquet_bytes:
        raise ValueError("Parquet payload is empty.")

    dataframe = pd.read_parquet(io.BytesIO(parquet_bytes), engine="pyarrow")
    missing_columns = [
        column for column in WEATHER_COLUMNS if column not in dataframe.columns
    ]
    if missing_columns:
        raise ValueError(
            f"Parquet dataset missing expected columns: {missing_columns}"
        )

    ordered_df = dataframe.loc[:, list(WEATHER_COLUMNS)].copy()
    for numeric_col in NUMERIC_COLUMNS:
        series = ordered_df[numeric_col]
        if not (pd.api.types.is_numeric_dtype(series) or series.isna().all()):
            raise TypeError(
                f"Expected numeric dtype for '{numeric_col}', got {series.dtype}"
            )
    return ordered_df


def BuildRowTuples(dataframe: pd.DataFrame) -> list[tuple[Any, ...]]:
    """Validate batch constraints and convert a DataFrame to DB-ready tuples.

    Args:
        dataframe: Weather hourly batch conforming to ``WEATHER_COLUMNS``.

    Returns:
        List of 8-element normalized tuples ordered by ``WEATHER_COLUMNS``.

    Raises:
        ValueError: If required columns are missing, required keys are null,
            or duplicate ``record_id`` values appear within the same batch.
    """
    missing_columns = [
        column for column in WEATHER_COLUMNS if column not in dataframe.columns
    ]
    if missing_columns:
        raise ValueError(
            f"DataFrame missing expected columns: {missing_columns}"
        )

    if dataframe.empty:
        return []

    for required_col in REQUIRED_NON_NULL_COLUMNS:
        if dataframe[required_col].isna().any():
            raise ValueError(
                f"Null values found in required column '{required_col}'."
            )

    duplicate_mask = dataframe["record_id"].duplicated(keep=False)
    if duplicate_mask.any():
        duplicate_ids = sorted(
            dataframe.loc[duplicate_mask, "record_id"]
            .astype(str)
            .unique()
            .tolist()
        )
        raise ValueError(
            f"Duplicate record_id values in batch ({len(duplicate_ids)}): "
            f"{duplicate_ids[:10]}"
        )

    subset = dataframe.loc[:, list(WEATHER_COLUMNS)]
    return [
        tuple(NormalizeScalar(cell) for cell in row)
        for row in subset.itertuples(index=False, name=None)
    ]


def ApplySchemaSql(connection: Any, sql_path: Path) -> None:
    """Execute idempotent schema/table DDL inside a single transaction.

    Commits or rolls back without closing the caller-managed connection
    (safe across both ``psycopg`` v3 and ``psycopg2``).

    Args:
        connection: Open DB-API connection (lifecycle managed by caller).
        sql_path: Path to ``create_tables.sql``.
    """
    schema_sql = LoadSqlFile(sql_path=sql_path)
    if connection.autocommit:
        connection.autocommit = False

    try:
        with connection.cursor() as cursor:
            cursor.execute(schema_sql)
        connection.commit()
    except Exception:
        if not getattr(connection, "closed", False) and not getattr(
            connection, "broken", False
        ):
            connection.rollback()
        raise


def UpsertWeatherDataframe(
    connection: Any,
    dataframe: pd.DataFrame,
    upsert_sql_path: Path,
) -> int:
    """Atomically stage rows in a temp table and upsert into raw.weather_hourly.

    Commits or rolls back without closing the caller-managed connection
    (compatible with both ``psycopg`` v3 and ``psycopg2``).

    Args:
        connection: Open DB-API connection (lifecycle managed by caller).
        dataframe: Validated weather DataFrame matching ``WEATHER_COLUMNS``.
        upsert_sql_path: Path to ``upsert_weather.sql``.

    Returns:
        Number of target rows inserted or updated (0 if batch is empty).
    """
    rows = BuildRowTuples(dataframe=dataframe)
    if not rows:
        return 0

    upsert_sql = LoadSqlFile(sql_path=upsert_sql_path)
    if connection.autocommit:
        connection.autocommit = False

    try:
        with connection.cursor() as cursor:
            cursor.execute(CREATE_STAGING_TABLE_SQL)
            cursor.executemany(INSERT_STAGING_SQL, rows)
            cursor.execute(upsert_sql)
            rows_affected = (
                cursor.rowcount if cursor.rowcount >= 0 else len(rows)
            )
        connection.commit()
    except Exception:
        if not getattr(connection, "closed", False) and not getattr(
            connection, "broken", False
        ):
            connection.rollback()
        raise

    return int(rows_affected)


def FetchPartitionQualityMetrics(
    connection: Any,
    partition_date: str,
    city: str,
) -> dict[str, Any]:
    """Query row counts, uniqueness, and non-null coverage for one partition.

    Args:
        connection: Open DB-API / psycopg2 connection (managed by caller).
        partition_date: ISO partition date string (``YYYY-MM-DD``).
        city: City identifier stored in ``raw.weather_hourly.city``.

    Returns:
        JSON-serializable dictionary suitable for Airflow XCom payloads.
    """
    with connection.cursor() as cursor:
        cursor.execute(QUALITY_CHECK_SQL, (partition_date, city))
        result = cursor.fetchone()

    if result is None:
        raise RuntimeError(
            f"Quality query returned no result for {city} on {partition_date}."
        )

    return {
        "partition_date": partition_date,
        "city": city,
        "row_count": int(result[0]),
        "unique_record_ids": int(result[1]),
        "non_null_temperature": int(result[2]),
        "non_null_humidity": int(result[3]),
        "non_null_precipitation": int(result[4]),
        "non_null_wind_speed": int(result[5]),
        "min_observation_time": (
            result[6].isoformat() if result[6] is not None else None
        ),
        "max_observation_time": (
            result[7].isoformat() if result[7] is not None else None
        ),
        "max_ingested_at": (
            result[8].isoformat() if result[8] is not None else None
        ),
    }


def ValidateQualityMetrics(
    metrics: dict[str, Any],
    expected_rows: int = 24,
    allow_null_metrics: bool = False,
) -> None:
    """Assert partition completeness, key uniqueness, and metric coverage.

    Args:
        metrics: Output dictionary from ``FetchPartitionQualityMetrics``.
        expected_rows: Expected hourly row count for one partition day.
        allow_null_metrics: If ``True``, skip strict non-null assertions
            (useful when ingesting delayed/incomplete historical windows).

    Raises:
        ValueError: If any data quality assertion fails.
    """
    failures: list[str] = []
    row_count = int(metrics["row_count"])
    unique_ids = int(metrics["unique_record_ids"])

    if row_count != expected_rows:
        failures.append(f"row_count={row_count} (expected {expected_rows})")
    if unique_ids != row_count:
        failures.append(
            f"unique_record_ids={unique_ids} (expected {row_count})"
        )

    if not allow_null_metrics:
        metric_count_keys = (
            "non_null_temperature",
            "non_null_humidity",
            "non_null_precipitation",
            "non_null_wind_speed",
        )
        for key in metric_count_keys:
            non_null_count = int(metrics[key])
            if non_null_count != row_count:
                failures.append(f"{key}={non_null_count} (expected {row_count})")

    if failures:
        partition_label = f"{metrics['city']} / {metrics['partition_date']}"
        raise ValueError(
            f"Partition quality gate failed for {partition_label}: "
            + "; ".join(failures)
        )