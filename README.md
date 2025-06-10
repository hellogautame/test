# PySpark Kafka-Iceberg-Redis Streaming Pipeline

## Overview

This project implements a streaming data pipeline using Apache Spark Structured Streaming. It reads event data from a Kafka topic, processes it, and then writes the data to two destinations:
-   **Apache Iceberg:** For long-term storage, data warehousing, and analytical queries.
-   **Redis:** For serving fresh data to online applications or for real-time lookups (specifically, windowed event counts by type).

The application is designed to be configurable through an external INI file and structured modularly for clarity and maintainability.

## Features

-   Consumes data from a specified Kafka topic.
-   Parses JSON messages from Kafka.
-   Writes raw event data to Apache Iceberg tables (supports Hadoop/local FS or S3-compatible storage like MinIO).
-   Performs time-windowed aggregation (e.g., event counts by type) on the stream.
-   Writes aggregated results to Redis using simple key-value pairs (e.g., `metrics:event_counts_by_type:<window_end_ms>:<event_type> -> count`).
-   Externalized configuration using `config/app_config.ini`.
-   Modular code structure (`common`, `offline_layer`, `online_layer`).
-   Includes a `docker-compose.yml` for easy local setup of Kafka, Redis, and MinIO.

## Project Structure

```
.
├── config/
│   └── app_config.ini
├── src/
│   ├── common/
│   │   ├── __init__.py
│   │   ├── kafka_reader.py
│   │   └── schema.py
│   ├── offline_layer/
│   │   ├── __init__.py
│   │   └── iceberg_writer.py
│   ├── online_layer/
│   │   ├── __init__.py
│   │   ├── redis_processor.py
│   │   └── redis_writer.py
│   └── streaming_app.py      # Main application entry point
├── tests/
│   ├── README.md
│   └── test_placeholder.py
├── docker-compose.yml
└── README.md
```

-   `config/`: Holds the `app_config.ini` configuration file.
-   `src/`: Contains the PySpark application source code.
    -   `src/common/`: Contains shared components like Kafka data ingestion (`kafka_reader.py`) and schema definitions (`schema.py`).
    -   `src/offline_layer/`: Manages logic for the offline data layer, primarily writing raw event data to Apache Iceberg (`iceberg_writer.py`).
    -   `src/online_layer/`: Handles processing (`redis_processor.py`) and writing (`redis_writer.py`) for the online data layer, specifically time-windowed aggregations to Redis.
    -   `src/streaming_app.py`: The main entry point that initializes Spark, loads configurations, and orchestrates the data flow using modules from `common`, `offline_layer`, and `online_layer`.
-   `tests/`: Contains testing documentation and placeholder test scripts.
-   `docker-compose.yml`: For setting up local development services (Kafka, Redis, MinIO).

## Prerequisites

-   **Java:** Version 8 or 11.
-   **Apache Spark:** Version 3.3.x (ensure compatibility with selected Iceberg and Redis connectors).
-   **Python:** Version 3.8+ (with `pip` for package management).
-   **Docker & Docker Compose:** For running local development environment services.
-   **Kafka:** A running Kafka cluster or a single-node instance (can be run via Docker Compose).
-   **Redis:** A running Redis server (can be run via Docker Compose).
-   **Iceberg Warehouse Location:** Access to a filesystem path (local, HDFS, or S3-compatible) where Iceberg tables will be stored. MinIO (S3-compatible) can be run via Docker Compose.

## Setup

1.  **Clone the repository:**
    ```bash
    git clone <repository_url>
    cd <repository_name>
    ```

2.  **Install Python Dependencies:**
    While Spark itself is a system-level dependency, you'll need `pyspark`, `configparser` (if using older Python versions, though it's standard in 3.x), and `redis` (for the windowed aggregation sink).
    ```bash
    pip install pyspark==3.3.0 configparser redis # Adjust pyspark version if needed
    ```
    *Note: The core Spark runtime is not installed via pip. Ensure Spark is correctly installed and configured on your system or cluster. The `redis` package must be available in the Python environment on all Spark worker nodes.*

3.  **Configure `config/app_config.ini`:**
    Open `config/app_config.ini` and update the settings. Default settings are geared towards the Docker Compose setup. See specific guidance in the "Running with Docker Compose" section for Iceberg with MinIO. Key sections include:
    -   `[kafka]`: Bootstrap servers, input topic, consumer group ID.
    -   `[redis]`: Host, port, checkpoint location, window duration, watermark delay.
    -   `[iceberg]`: Catalog type, warehouse path, S3 settings (if using MinIO), table name.
    -   `[spark_app]`: Application name, versions for dependent JARs (Iceberg, Spark-Redis, Spark-Kafka, Hadoop-AWS), and Iceberg catalog name.

## Running with Docker Compose

This project includes a `docker-compose.yml` file to easily set up the necessary services (Kafka, Redis, MinIO) in a local environment.

1.  **Start Services:**
    ```bash
    docker-compose up -d
    ```
    This will start Zookeeper, Kafka, Redis, and MinIO in detached mode.
    - Kafka will be accessible at `localhost:9092`.
    - Redis will be accessible at `localhost:6379`.
    - MinIO API will be at `http://localhost:9000` and console at `http://localhost:9001` (Credentials: `minioadmin`/`minioadmin`).

2.  **Configure MinIO for Iceberg:**
    After MinIO starts, you need to create a bucket that Iceberg will use as its warehouse (e.g., `iceberg-warehouse`) via the MinIO console.

3.  **Update `config/app_config.ini` for Dockerized Services:**
    Ensure your `config/app_config.ini` points to these services (defaults are usually fine for local Docker setup). For Iceberg with MinIO, the `warehouse_path` should be an `s3a://` path, and `s3_endpoint`, `s3_access_key`, `s3_secret_key` must be set.

4.  **Run the PySpark Application:**
    Follow the instructions in the "Running the Application" section.

5.  **Stop Services:**
    ```bash
    docker-compose down
    ```

## Running the Application

Ensure Kafka, Redis, and your Iceberg warehouse location (e.g., MinIO bucket) are accessible and correctly configured before running the application.

```bash
# Adjust Spark version (3.3.0) and connector versions if different in your setup.
# Versions should align with those specified in config/app_config.ini under [spark_app]
# and used by src/streaming_app.py for SparkSession package configuration.

spark-submit \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.3_2.12:1.4.2,com.redislabs:spark-redis:3.0.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0,org.apache.hadoop:hadoop-aws:3.3.4 \
  src/streaming_app.py
```
The versions in the `--packages` argument above are examples; the application dynamically builds this list from `config/app_config.ini`. However, if your Spark environment doesn't automatically resolve these from the application's SparkSession config, you might need to provide them explicitly like this.

**Note on Code Organization:** The `src/streaming_app.py` script serves as the main entry point and orchestrates the data pipeline. It utilizes modular components from:
- `src/common/` for Kafka data ingestion and schema definitions.
- `src/offline_layer/` for writing raw/base event data to Apache Iceberg.
- `src/online_layer/` for performing time-windowed aggregations and writing results to Redis.
This modular structure helps in separating concerns for easier maintenance and development. However, the application is run as a single Spark job.

## Configuration Details

The application's behavior is controlled by `config/app_config.ini`. Refer to the comments within the file and the "Setup" section for details on each configuration parameter. Key sections include `[kafka]`, `[redis]`, `[iceberg]`, and `[spark_app]`.

## Development

If you are looking to contribute or modify parts of the pipeline:

-   **Kafka Ingestion / Common Processing:** Check modules within `src/common/`.
-   **Offline Layer (Iceberg):** Logic related to Iceberg is primarily in `src/offline_layer/`.
-   **Online Layer (Redis Aggregations):** Processing and writing logic for Redis can be found in `src/online_layer/`.
-   **Main Orchestration & SparkSession:** The `src/streaming_app.py` handles the overall flow and SparkSession setup.
-   **Configuration:** All configurations are managed via `config/app_config.ini`.

## Testing

For details on the testing strategy, how to set up test environments, and run tests, please refer to the `tests/README.md` file.
```
