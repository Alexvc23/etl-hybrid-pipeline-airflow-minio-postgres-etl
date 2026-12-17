# ETL(hybrid) End-to-End Pipeline Airflow + MinIO + PostgreSQL  

A reproducible, containerized Data Engineering pipeline built with **Apache Airflow 3 (TaskFlow API)**, **MinIO (S3-compatible Object Storage)**, and **PostgreSQL**. The project demonstrates modern decoupled storage/compute architecture, Hive-partitioned **Parquet** staging, idempotent **`UPSERT`** warehouse loading, and historical **backfill** execution.

---
### Diagram 1: ETL vs. ELT (Where does the cleaning happen?)

The only real difference between **ETL** and **ELT** is **when you unpack and fix the messy data**: *before* it enters Postgres, or *after*.

```mermaid
flowchart TB
    subgraph ETL["ETL — Clean BEFORE storing"]
        direction LR
        E1["<b>API</b><br/>Messy JSON"] -- "1. Extract" --> E2["<b>Python</b><br/>2. Transform<br/>(unpack & fix types)"] -- "3. Load" --> E3["<b>Postgres</b><br/>Neat table only<br/>(original JSON discarded)"]
    end

    subgraph ELT["ELT — Store FIRST, clean INSIDE"]
        direction LR
        L1["<b>API</b><br/>Messy JSON"] -- "1. Extract" --> L2["<b>Postgres (Raw)</b><br/>2. Load as-is<br/>(exact JSON text)"] -- "3. Transform (SQL)" --> L3["<b>Postgres (Clean)</b><br/>Neat table<br/>(original JSON kept)"]
    end

```

* **In ETL:** Python acts like a chef who washes, chops, and cooks everything *before* putting it in the fridge (Postgres). Postgres stays clean and only stores finished meals—but if you ever realize you chopped something wrong, the original raw ingredients are gone unless you call the API again.
* **In ELT:** Python is just a delivery driver who dumps the untouched grocery bags straight into the fridge (Postgres). Later, SQL inside Postgres does all the unpacking and chopping. If you change your mind about how a column should look, you just re-run the SQL—no need to call the API again.

---

### Diagram 2: The Hybrid Way (Our current project)

This pipeline borrows the best trick from each side: Python still does the cleaning before Postgres (like **ETL**), but we also keep a permanent daily file saved in MinIO (like **ELT / a Data Lake**).

```mermaid
flowchart LR
    A["<b>API</b><br/>Messy JSON"] -- "1. Grab" --> B["<b>Airflow (Python)</b><br/>Unpack, fix types &<br/>pack as Parquet"]
    B -- "2. Save backup" --> C["<b>MinIO (Data Lake)</b><br/>Permanent daily file<br/>(dt=YYYY-MM-DD)"]
    C -- "3. Load & update" --> D["<b>Postgres (Warehouse)</b><br/>Final neat table<br/>(UPSERT)"]

```

* **The ETL part:** Python still unpacks the JSON and fixes data types *before* anything hits Postgres, so Postgres stays fast and never has to chew through messy text.
* **The ELT-like safety net:** Saving that compressed Parquet file in MinIO gives you a permanent checkpoint for every day (`dt=YYYY-MM-DD`). If Postgres ever gets wiped or needs a reload, you rebuild it straight from MinIO without hitting the API again.

Put in one line: if we removed MinIO, Diagram 2 would be classic **ETL**; if Python stopped unpacking the JSON and let Postgres SQL do all the fixing, it would be classic **ELT**.

---

## Architecture & Service Relationships

```mermaid
flowchart TB
    subgraph HOST["Host Machine (Bind Mounts)"]
        CODE["./dags, ./include, ./sql"]
        ENV[".env (Secrets & AIRFLOW_CONN_*)"]
    end

    subgraph INIT["One-Shot Initialization (Ephemeral Containers)"]
        PG_INIT["docker/init-db.sql<br/>Creates warehouse user & DB"]
        MINIO_INIT["minio-init (mc client)<br/>Creates 'datalake' bucket"]
        AF_INIT["airflow-init<br/>Runs 'airflow db migrate'"]
    end

    subgraph AF["Apache Airflow 3 Control & Execution Plane"]
        DAG_PROC["airflow-dag-processor<br/>Parses & serializes Python DAGs"]
        API["airflow-apiserver (:8080)<br/>Web UI, REST API & Execution API"]
        SCHED["airflow-scheduler (LocalExecutor)<br/>Schedules & executes task subprocesses"]
    end

    subgraph DATA["Persistence & Data Layer (Docker Volumes)"]
        PG_META[("PostgreSQL (:5432)<br/>DB: airflow (Metadata)")]
        MINIO[("MinIO Object Store (:9000 / :9001)<br/>Bucket: s3://datalake (Parquet)")]
        PG_WH[("PostgreSQL (:5432)<br/>DB: warehouse (Analytics)")]
    end

    EXT["External Data Source<br/>(Date-Parameterized REST API)"]

    CODE -.->|Mounted read/write| DAG_PROC
    CODE -.->|Mounted read/write| SCHED
    ENV -.->|Injects runtime config| AF

    PG_INIT -->|Initializes| PG_WH
    MINIO_INIT -->|Provisions bucket| MINIO
    AF_INIT -->|Migrates schema| PG_META

    DAG_PROC -->|Writes serialized DAGs| PG_META
    API <-->|Reads/writes run state| PG_META
    SCHED <-->|Coordinates task state| PG_META
    SCHED <-->|Task status & connections| API

    EXT -->|1. Extract by logical_date| SCHED
    SCHED -->|2. Stage partitioned Parquet| MINIO
    MINIO -->|3. Read partition dt=YYYY-MM-DD| SCHED
    SCHED -->|4. Atomic UPSERT load| PG_WH
```

---

## Infrastructure Breakdown: Services & Purpose

The stack runs **5 persistent containers** and **2 ephemeral initialization containers** orchestrated via Docker Compose.

### 1. Data & Persistence Services

| Service | Image & Ports | Purpose & Architectural Rationale |
| :--- | :--- | :--- |
| **`postgres`** | `postgres:16-alpine`<br>`5432:5432` | Hosts **two isolated databases** on one engine:<br>• **`airflow`**: Stores orchestrator metadata (DAG runs, task states, XComs, audit logs).<br>• **`warehouse`**: Stores clean, analytical target tables.<br>*Why separate?* Prevents analytical queries or schema changes from locking Airflow's internal state tables. |
| **`minio`** | `minio/minio:latest`<br>`9000:9000` (S3 API)<br>`9001:9001` (Console) | Self-hosted, S3-compatible object store acting as our local **Data Lake** (`s3://datalake`).<br>*Why needed?* Decouples raw/staged storage from the relational warehouse. Storing immutable, date-partitioned Parquet files allows safe pipeline replays and backfills without re-hitting external APIs. |

### 2. Apache Airflow 3 Services

| Service | Image & Ports | Purpose & Architectural Rationale |
| :--- | :--- | :--- |
| **`airflow-apiserver`** | `apache/airflow:3.0.2`<br>`8080:8080` | Serves the Airflow 3 Web UI, the public REST API (`/api/v2`), and the internal **Execution API** (`/execution/`).<br>*Airflow 3 architecture:* Replaces Airflow 2's `webserver` and decouples task workers from direct metadata database access. |
| **`airflow-scheduler`** | `apache/airflow:3.0.2`<br>*(Internal)* | The orchestration brain. Evaluates schedules and upstream dependencies, queues ready tasks, and executes them as concurrent local subprocesses via **`LocalExecutor`**.<br>*Why `LocalExecutor`?* Provides true parallel task execution on a single host without the memory overhead of Celery + Redis brokers. |
| **`airflow-dag-processor`** | `apache/airflow:3.0.2`<br>*(Internal)* | Dedicated process that continuously parses Python files in `./dags` and serializes valid DAGs into the metadata DB.<br>*Why isolated?* Prevents slow Python imports or syntax errors in DAG code from blocking the scheduler loop. |

> **Why does the Airflow UI show `Triggerer` as red/inactive?**
> The `Triggerer` service is only required when using **Deferrable Operators** (tasks that suspend execution while asynchronously polling long-running external cloud jobs). Because this pipeline executes synchronous TaskFlow tasks via `LocalExecutor`, omitting the Triggerer saves system RAM with zero impact on functionality.

### 3. Ephemeral Initialization Containers & Storage Mounts

* **`minio-init` (`minio/mc:latest`):** Waits for `minio` to pass its healthcheck, configures the local alias, creates the `datalake` bucket (`mc mb --ignore-existing`), and exits cleanly (`Exited 0`).
* **`airflow-init` (`apache/airflow:3.0.2`):** Runs `airflow db migrate` once `postgres` is healthy to create all metadata tables, then exits (`Exited 0`).
* **Named Volumes (`postgres-data`, `minio-data`, `airflow-logs`):** Persist warehouse tables, S3 Parquet objects, and execution logs across container restarts.
* **Host Bind Mounts (`./dags`, `./include`, `./sql`):** Map local source folders directly into Airflow containers so code edits take effect immediately without rebuilding Docker images.
* **Zero-Click Connections (`AIRFLOW_CONN_*`):** `AIRFLOW_CONN_MINIO_S3` and `AIRFLOW_CONN_POSTGRES_WAREHOUSE` are injected via environment variables in `docker-compose.yml`, registering credentials automatically without manual UI configuration.

---

## Data Engineering & Airflow 3 Glossary

### Orchestration & Airflow 3
* **DAG (Directed Acyclic Graph):** A collection of tasks organized with explicit execution dependencies and no circular loops.
* **TaskFlow API (`@dag`, `@task`):** Airflow's modern Pythonic authoring interface that turns standard Python functions into tasks and automatically passes metadata between them via XComs.
* **Logical Date (`ds`):** The deterministic timestamp (`YYYY-MM-DD`) representing the data interval a DAG run is responsible for processing—essential for reproducible historical runs.
* **Idempotency:** The property ensuring that running the same pipeline or task multiple times for the same `logical_date` produces the exact same result without duplicating rows.
* **Backfill:** Executing a DAG across a range of past `logical_date` intervals to populate historical data or reprocess records after a logic fix.
* **XCom (Cross-Communication):** Lightweight metadata mechanism used by Airflow tasks to pass small values (such as S3 file keys or row counts) to downstream tasks—never used for raw datasets.
* **Executor (`LocalExecutor`):** The component dictating *how* and *where* tasks run. `LocalExecutor` spawns parallel Python subprocesses on the scheduler container and coordinates state through PostgreSQL.
* **DAG Processor:** Standalone Airflow 3 service responsible for parsing DAG files safely outside the scheduler process.
* **Execution API:** Airflow 3's HTTP interface (`airflow-apiserver`) through which running tasks report heartbeats, fetch connections/variables, and push XComs without holding direct database credentials.
* **Fernet Key:** Symmetric 32-byte encryption key (`AIRFLOW__CORE__FERNET_KEY`) used by Airflow to encrypt sensitive connection passwords and variables at rest in the metadata database.

### Storage, Data Lake & Warehouse
* **Object Storage (S3 / MinIO):** Flat key-value blob storage organized into buckets and object prefixes rather than a hierarchical POSIX filesystem. Standard backbone for cloud data lakes.
* **Apache Parquet:** Open-source, **columnar** binary file format optimized for analytical workloads. Supports predicate pushdown, schema metadata, and high compression (**Snappy**).
* **Hive-Style Partitioning (`dt=YYYY-MM-DD`):** Organizing object keys into `key=value` directory prefixes (e.g., `s3://datalake/raw/weather/dt=2026-12-16/data.parquet`) so query engines and downstream loaders read only the exact slice needed.
* **Decoupled Storage & Compute:** Architectural pattern separating where data lives (cheap object storage like MinIO/S3) from the engines that process or query it (Airflow, PostgreSQL, Spark).
* **ETL vs. ELT:** **ETL** (*Extract, Transform, Load*) cleans and structures data before loading it into the warehouse; **ELT** (*Extract, Load, Transform*) lands raw data first and transforms it inside the target engine. This pipeline follows a hybrid lakehouse pattern: raw API data is standardized into typed Parquet in MinIO before upserting into PostgreSQL.
* **UPSERT (`INSERT ... ON CONFLICT`):** Atomic database operation that inserts new rows and updates existing rows when a primary key or unique constraint conflict occurs—the SQL foundation of idempotent loads.
* **Staging Table:** Temporary PostgreSQL table (`CREATE TEMP TABLE ... ON COMMIT DROP`) used to bulk-load a batch before merging it into the final production table in a single transaction.
* **DDL vs. DML:** **DDL** (*Data Definition Language*: `CREATE TABLE`, `ALTER`) defines database structure; **DML** (*Data Manipulation Language*: `INSERT`, `UPDATE`, `MERGE`) manipulates records inside tables.

### Containerization & Infrastructure
* **Docker Compose:** Tool for defining and running multi-container applications, networks, and persistent volumes from a single declarative `docker-compose.yml` file.
* **Healthcheck (`service_healthy`):** Container probe (e.g., `pg_isready`, `mc ready`) ensuring dependent services wait until upstream databases/APIs are truly ready to accept connections—not merely started.
* **Bind Mount vs. Named Volume:** A **bind mount** links a specific host folder (`./dags`) into a container for live development; a **named volume** (`postgres-data`) is managed by Docker for durable state persistence.
