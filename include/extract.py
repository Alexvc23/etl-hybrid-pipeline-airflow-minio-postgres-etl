"""Modular extraction and Parquet serialization helpers for Open-Meteo."""

from datetime import date
import io
from typing import Any

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

OPEN_METEO_ARCHIVE_URL: str = "https://archive-api.open-meteo.com/v1/archive"
DEFAULT_CITY: str = "lyon"
DEFAULT_LATITUDE: float = 45.7640
DEFAULT_LONGITUDE: float = 4.8357
HOURLY_VARIABLES: tuple[str, ...] = (
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
)
REQUEST_TIMEOUT_SECONDS: int = 30
RETRY_TOTAL: int = 3
RETRY_BACKOFF_FACTOR: float = 1.0
RETRY_STATUS_FORCELIST: tuple[int, ...] = (429, 500, 502, 503, 504)


# ──────────────────────────────────────────────────────────────────────────────

def BuildHttpSession() -> requests.Session:
    """Create an HTTP session configured with exponential retry backoff.

    Returns:
        Configured ``requests.Session`` instance.
    """
    retry_strategy = Retry(
        total=RETRY_TOTAL,
        backoff_factor=RETRY_BACKOFF_FACTOR,
        status_forcelist=RETRY_STATUS_FORCELIST,
        allowed_methods=frozenset({"GET"}),
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session = requests.Session()
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session

# ──────────────────────────────────────────────────────────────────────────────

def FetchWeatherPayload(
    execution_date: str,
    latitude: float = DEFAULT_LATITUDE,
    longitude: float = DEFAULT_LONGITUDE,
) -> dict[str, Any]:
    """Fetch hourly historical weather JSON for a single UTC date.

    Args:
        execution_date: Target ISO date string (``YYYY-MM-DD``).
        latitude: Geographic latitude in decimal degrees.
        longitude: Geographic longitude in decimal degrees.

    Returns:
        Parsed JSON response dictionary from Open-Meteo.

    Raises:
        requests.HTTPError: If the upstream request fails after retries.
    """
    params: dict[str, Any] = {
        "latitude": latitude,
        "longitude": longitude,
        "start_date": execution_date,
        "end_date": execution_date,
        "hourly": ",".join(HOURLY_VARIABLES),
        "timezone": "UTC",
    }
    with BuildHttpSession() as session:
        response = session.get(
            OPEN_METEO_ARCHIVE_URL,
            params=params,
            timeout=REQUEST_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
        payload: dict[str, Any] = response.json()
    return payload

# ──────────────────────────────────────────────────────────────────────────────

def TransformPayloadToDataframe(
    payload: dict[str, Any],
    execution_date: str,
    city: str = DEFAULT_CITY,
) -> pd.DataFrame:
    """Convert raw Open-Meteo hourly JSON into a strictly typed DataFrame.

    Args:
        payload: Raw dictionary returned by Open-Meteo.
        execution_date: Partition ISO date string (``YYYY-MM-DD``).
        city: Lowercase city identifier used inside ``record_id``.

    Returns:
        Typed hourly weather DataFrame ready for Parquet serialization.

    Raises:
        ValueError: If the payload contains no hourly timestamps.
    """
    hourly_data: dict[str, Any] = payload.get("hourly", {})
    timestamps: list[str] = hourly_data.get("time", [])

    if not timestamps:
        raise ValueError(
            f"Empty hourly payload returned for city={city}, dt={execution_date}"
        )

    parsed_timestamps = pd.to_datetime(timestamps, utc=True)
    record_ids = [
        f"{city}_{ts.strftime('%Y%m%dT%H%MZ')}" for ts in parsed_timestamps
    ]
    partition_dt = date.fromisoformat(execution_date)

    dataframe = pd.DataFrame(
        {
            "record_id": pd.Series(record_ids, dtype="string"),
            "city": pd.Series([city] * len(timestamps), dtype="string"),
            "observation_time": parsed_timestamps,
            "partition_date": [partition_dt] * len(timestamps),
            "temperature_2m": pd.to_numeric(
                hourly_data.get("temperature_2m"), errors="coerce"
            ).astype("float64"),
            "relative_humidity_2m": pd.to_numeric(
                hourly_data.get("relative_humidity_2m"), errors="coerce"
            ).astype("float64"),
            "precipitation": pd.to_numeric(
                hourly_data.get("precipitation"), errors="coerce"
            ).astype("float64"),
            "wind_speed_10m": pd.to_numeric(
                hourly_data.get("wind_speed_10m"), errors="coerce"
            ).astype("float64"),
        }
    )
    return dataframe

# ──────────────────────────────────────────────────────────────────────────────

def DataframeToParquetBytes(dataframe: pd.DataFrame) -> bytes:
    """Serialize a DataFrame into Snappy-compressed Parquet bytes.

    Args:
        dataframe: Typed DataFrame to encode.

    Returns:
        Raw bytes representing a valid Parquet file.
    """
    parquet_buffer = io.BytesIO()
    dataframe.to_parquet(
        parquet_buffer,
        engine="pyarrow",
        compression="snappy",
        index=False,
    )
    return parquet_buffer.getvalue()

# ──────────────────────────────────────────────────────────────────────────────

def BuildS3Key(execution_date: str, dataset: str = "weather") -> str:
    """Build a Hive-partitioned S3 object key for a given execution date.

    Args:
        execution_date: Partition ISO date string (``YYYY-MM-DD``).
        dataset: Dataset prefix under ``raw/``.

    Returns:
        S3 key formatted as ``raw/<dataset>/dt=YYYY-MM-DD/data.parquet``.
    """
    return f"raw/{dataset}/dt={execution_date}/data.parquet"