FROM apache/airflow:3.0.2-python3.11

USER airflow

RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.0.2/constraints-3.11.txt" \
    apache-airflow-providers-amazon \
    apache-airflow-providers-postgres \
    pandas \
    pyarrow \
    requests
