ARG AIRFLOW_VERSION=3.4.1
ARG PYTHON_VERSION=3.11

FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

ARG AIRFLOW_VERSION
ARG PYTHON_VERSION

USER airflow

# Pin Airflow alongside its official constraints file so pip keeps versions compatible.
# Python 3.11 is kept for stability and prebuilt wheel support (pandas/pyarrow).
RUN pip install --no-cache-dir \
    "apache-airflow==${AIRFLOW_VERSION}" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" \
    apache-airflow-providers-amazon \
    apache-airflow-providers-postgres \
    pandas \
    pyarrow \
    requests