# PySpark Kafka-Iceberg-Redis Streaming Pipeline

## Overview

This project implements a streaming data pipeline using Apache Spark Structured Streaming. It reads event data from a Kafka topic, processes it, and then writes the data to two destinations:
-   **Apache Iceberg:** For long-term storage, data warehousing, and analytical queries.
-   **Redis:** For serving fresh data to online applications or for real-time lookups.

The application is designed to be configurable through an external INI file.

## Features

-   Consumes data from a specified Kafka topic.
-   Parses JSON messages from Kafka.
-   Writes data in Apache Iceberg format (currently configured for a Hadoop/local file system catalog).
-   Writes data to Redis Hashes.
-   Externalized configuration using `config/app_config.ini`.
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
└── .gitattributes          # Git attributes for line endings (if added)
```

-   `src/`: Contains the main PySpark application code.
-   `config/`: Holds configuration files.
-   `tests/`: Contains unit and integration tests, along with testing documentation.

## Prerequisites

-   **Java:** Version 8 or 11.
-   **Apache Spark:** Version 3.3.x (ensure compatibility with selected Iceberg and Redis connectors).
-   **Python:** Version 3.8+ (with `pip` for package management).
-   **Kafka:** A running Kafka cluster or a single-node instance.
-   **Redis:** A running Redis server.
-   **Iceberg Warehouse Location:** Access to a filesystem path (local, HDFS, or S3-compatible) where Iceberg tables will be stored. For `hadoop` type catalog, this is typically a local path or HDFS.

## Setup

1.  **Clone the repository:**
    ```bash
    git clone <repository_url>
    cd <repository_name>
    ```

2.  **Install Python Dependencies:**
    While Spark itself is a system-level dependency, you'll need `pyspark` and `configparser` (if using older Python versions, though it's standard in 3.x).
    ```bash
    pip install pyspark==3.3.0 configparser # Adjust pyspark version if needed
    ```
    *Note: The core Spark runtime is not installed via pip. Ensure Spark is correctly installed and configured on your system or cluster.*

3.  **Configure `config/app_config.ini`:**
    Open `config/app_config.ini` and update the settings to match your environment:
    -   **`[kafka]`**:
        -   `bootstrap_servers`: Your Kafka broker list (e.g., `localhost:9092`).
        -   `input_topic`: The Kafka topic to consume from.
        -   `group_id`: Consumer group ID for the Spark application.
    -   **`[redis]`**:
        -   `host`: Redis server host (e.g., `localhost`).
        -   `port`: Redis server port (e.g., `6379`).
        -   `password`: (Optional) If your Redis server requires authentication, uncomment and set the password.
        -   `checkpoint_location`: Path for Redis stream checkpointing.
    -   **`[iceberg]`**:
        -   `catalog_type`: Type of Iceberg catalog (e.g., `hadoop`, `hive`, `rest`). Default is `hadoop`.
        -   `warehouse_path`: Path to your Iceberg warehouse (e.g., `file:///tmp/iceberg_warehouse` for local, `hdfs:///tmp/iceberg_warehouse` for HDFS).
        -   `table_name`: Fully qualified name of the target Iceberg table (e.g., `spark_catalog.events_db.raw_events`).
        -   `checkpoint_location`: Path for Iceberg stream checkpointing.
    -   **`[spark_app]`**:
        -   `name`: Name for your Spark application.

## Running the Application

Ensure Kafka, Redis, and your Iceberg warehouse location are accessible and correctly configured before running the application.

The `streaming_app.py` script uses SparkSession builder to include required JARs for Iceberg and Redis. However, for `spark-submit`, you often need to explicitly list these packages, especially `spark-sql-kafka-0-10` for Kafka connectivity.

```bash
# Adjust Spark version (3.3.0) and connector versions if different in your setup
# The versions used here match those in src/streaming_app.py's SparkSession configuration
# (iceberg-spark-runtime-3.3_2.12:1.4.2, com.redislabs:spark-redis:3.0.0)
# The Spark version for Kafka SQL should match your Spark version (e.g., 3.3.0 for Spark 3.3.x)

spark-submit \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.3_2.12:1.4.2,com.redislabs:spark-redis:3.0.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0 \
  src/streaming_app.py
```

**Note on Packages:**
- The `spark.jars.packages` configuration within `streaming_app.py` should ensure Spark downloads these at runtime if they are not already part of your Spark installation. However, explicitly providing them via `--packages` in `spark-submit` is a common practice and can be more reliable, especially for the Kafka connector.
- Ensure the Scala version (`_2.12`) in the package names matches your Spark's Scala version.

## Configuration Details

The application's behavior is controlled by `config/app_config.ini`:

-   **`[kafka]`**: Settings for the Kafka source (brokers, topic, consumer group).
-   **`[redis]`**: Connection details for the Redis sink and its checkpoint location.
-   **`[iceberg]`**: Configuration for the Iceberg sink, including catalog type, warehouse path, table name, and checkpoint location.
-   **`[spark_app]`**: General Spark application settings like the application name.

## Testing

For details on the testing strategy, how to set up test environments, and run tests, please refer to the `tests/README.md` file.
