# PySpark Kafka-Iceberg-Redis Streaming Pipeline

## Overview

This project implements a streaming data pipeline using Apache Spark Structured Streaming. It reads event data from a Kafka topic, processes it, and then writes the data to two destinations:
-   **Apache Iceberg:** For long-term storage, data warehousing, and analytical queries.
-   **Redis:** For serving fresh data to online applications or for real-time lookups.

The application is designed to be configurable through an external INI file.

## Features

-   Consumes data from a specified Kafka topic.
-   Parses JSON messages from Kafka.
-   Writes raw event data to Apache Iceberg tables (supports Hadoop/local FS or S3-compatible storage like MinIO).
-   Performs time-windowed aggregation (e.g., event counts by type) on the stream.
-   Writes aggregated results to Redis using simple key-value pairs (e.g., `metrics:event_counts_by_type:<window_end_ms>:<event_type> -> count`).
-   Externalized configuration using `config/app_config.ini`.
-   Includes a `docker-compose.yml` for easy local setup of Kafka, Redis, and MinIO.
-   Basic project structure for source code, configuration, and tests.

## Project Structure

```
.
├── README.md               # This file
├── config/
│   └── app_config.ini      # Configuration file for the application
├── src/
│   └── streaming_app.py    # Main PySpark streaming application script
├── tests/
│   ├── README.md           # Testing strategy and instructions
│   └── test_placeholder.py # Placeholder for test scripts
└── docker-compose.yml      # Docker Compose setup for services
└── .gitattributes          # Git attributes for line endings (if added)
```

-   `src/`: Contains the main PySpark application code.
-   `config/`: Holds configuration files.
-   `tests/`: Contains unit and integration tests, along with testing documentation.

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
    Open `config/app_config.ini` and update the settings. Default settings are geared towards the Docker Compose setup. See specific guidance in the "Running with Docker Compose" section for Iceberg with MinIO.
    -   **`[kafka]`**:
        -   `bootstrap_servers`: Your Kafka broker list (e.g., `localhost:9092`).
        -   `input_topic`: The Kafka topic to consume from.
        -   `group_id`: Consumer group ID for the Spark application.
    -   **`[redis]`**:
        -   `host`: Redis server host (e.g., `localhost`).
        -   `port`: Redis server port (e.g., `6379`).
        -   `password`: (Optional) If your Redis server requires authentication, uncomment and set the password.
        -   `checkpoint_location`: Base path for Redis stream checkpointing. A suffix `_aggregated` will be added for the windowed aggregation stream.
        -   `window_duration`: Duration for windowed aggregations (e.g., "1 minute", "10 minutes").
        -   `watermark_delay`: How long to wait for late data before finalizing windows (e.g., "30 seconds").
    -   **`[iceberg]`**:
        -   `catalog_type`: Type of Iceberg catalog (e.g., `hadoop`, `hive`, `rest`).
        -   `warehouse_path`: Path to your Iceberg warehouse. For MinIO via Docker, this would be like `s3a://your-bucket-name/your-path/`.
        -   `s3_endpoint`, `s3_access_key`, `s3_secret_key`: Required if using S3/MinIO.
        -   `table_name`: Fully qualified name of the target Iceberg table.
        -   `checkpoint_location`: Path for Iceberg stream checkpointing.
    -   **`[spark_app]`**:
        -   `name`: Name for your Spark application.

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
    After MinIO starts, you need to create a bucket that Iceberg will use as its warehouse.
    - Access the MinIO console at `http://localhost:9001`.
    - Log in with `minioadmin` / `minioadmin`.
    - Create a new bucket (e.g., `iceberg-warehouse`).

3.  **Update `config/app_config.ini` for Dockerized Services:**
    Ensure your `config/app_config.ini` points to these services. The Iceberg section should be configured for S3 access when using MinIO:
    ```ini
    [kafka]
    bootstrap_servers = localhost:9092
    input_topic = input_topic_docker
    group_id = spark_streaming_app_docker

    [redis]
    host = localhost
    port = 6379
    checkpoint_location = /tmp/spark_checkpoints/redis_events_docker # Base path
    window_duration = 1 minute
    watermark_delay = 30 seconds

    [iceberg]
    catalog_type = hadoop
    warehouse_path = s3a://iceberg-warehouse/events_db_docker ; Replace 'iceberg-warehouse' with your bucket name
    s3_endpoint = http://localhost:9000
    s3_access_key = minioadmin
    s3_secret_key = minioadmin
    table_name = spark_catalog.events_db.raw_events_docker
    checkpoint_location = /tmp/spark_checkpoints/iceberg_raw_events_docker
    ```
    **Note on Iceberg with MinIO:** Your Spark application will need S3 client JARs (e.g., `org.apache.hadoop:hadoop-aws`) and specific S3 configurations (endpoint, access/secret keys, path style access) set in the SparkSession. This is handled in `src/streaming_app.py` when S3 settings are detected in the config.

4.  **Run the PySpark Application:**
    Follow the instructions in the "Running the Application" section. Ensure your Spark application is configured to connect to `localhost` for Kafka and Redis, and to MinIO for Iceberg. The application needs the S3 JARs (see next section).

5.  **Stop Services:**
    ```bash
    docker-compose down
    ```

## Running the Application

Ensure Kafka, Redis, and your Iceberg warehouse location (e.g., MinIO bucket) are accessible and correctly configured before running the application.

The `streaming_app.py` script uses SparkSession builder to include required JARs for Iceberg, Redis, and S3 (if S3 endpoint is configured). However, for `spark-submit`, you often need to explicitly list these packages, especially `spark-sql-kafka-0-10` for Kafka connectivity and `hadoop-aws` for S3.

```bash
# Adjust Spark version (3.3.0) and connector versions if different in your setup.
# Versions used here should align with src/streaming_app.py's SparkSession configuration.
# (iceberg-spark-runtime-3.3_2.12:1.4.2, com.redislabs:spark-redis:3.0.0, org.apache.hadoop:hadoop-aws:3.3.4)
# Kafka SQL version should match Spark version (e.g., 3.3.0 for Spark 3.3.x).

spark-submit \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.3_2.12:1.4.2,com.redislabs:spark-redis:3.0.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0,org.apache.hadoop:hadoop-aws:3.3.4 \
  src/streaming_app.py
```

**Note on Packages:**
- The `spark.jars.packages` configuration within `streaming_app.py` is updated to include `hadoop-aws` if S3 configurations are present. Explicitly providing them via `--packages` in `spark-submit` is a common practice and can be more reliable.
- Ensure the Scala version (`_2.12`) in the package names matches your Spark's Scala version.

## Configuration Details

The application's behavior is controlled by `config/app_config.ini`:

-   **`[kafka]`**: Settings for the Kafka source (brokers, topic, consumer group).
-   **`[redis]`**: Connection details for the Redis sink and its checkpoint location.
-   **`[iceberg]`**: Configuration for the Iceberg sink, including catalog type, warehouse path, S3 settings (if applicable), table name, and checkpoint location.
-   **`[spark_app]`**: General Spark application settings like the application name.

## Testing

For details on the testing strategy, how to set up test environments, and run tests, please refer to the `tests/README.md` file.
