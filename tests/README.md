# Testing Strategy

This directory contains tests for the PySpark streaming application.

## Unit Tests
- Unit tests should cover any custom data transformation functions, utility functions (e.g., config loading if it were more complex), and specific business logic components within each module.
- Framework: `pytest`
- Location: Files named `test_*.py` within this directory.
- Organization: For better organization, unit tests can be structured into subdirectories mirroring the application's source code structure (e.g., `tests/common/`, `tests/offline_layer/`, `tests/online_layer/`). Each subdirectory would contain tests for the corresponding module in `src/`.

## Integration Tests
- Integration tests aim to verify the end-to-end pipeline flow: Kafka -> Spark (including processing in `common`, `offline_layer`, `online_layer`) -> Iceberg & Redis.
- Framework: `pytest` with potential use of Docker containers (e.g., via `testcontainers` or by leveraging the provided `docker-compose.yml`) for Kafka, Redis, and a suitable Iceberg catalog environment (MinIO).
- Location: Files named `integration_test_*.py` within this directory.
- Grouping: While end-to-end in nature, integration tests might also be conceptually grouped or named to indicate the primary layer or interaction they focus on (e.g., an integration test focusing heavily on Iceberg aspects could be related to the `offline_layer`).

### General Steps for an Integration Test:
    1. Programmatically start Kafka, Redis, and an Iceberg-compatible catalog (e.g., MinIO for S3-based warehouse, or a local Hadoop setup using the Docker Compose environment).
    2. Create the necessary Kafka input topic (e.g., `input_topic_docker`).
    3. Produce sample JSON messages to the Kafka topic. These messages should contain `id`, `event_type`, `data`, and `timestamp` fields.
    4. Run the `src/streaming_app.py` script (potentially configured to run for a limited time or number of batches for testing, using the Dockerized service configurations from `app_config.ini`).
    5. Query the Iceberg table to verify raw data presence and correctness (including the `event_timestamp` derived from the input `timestamp`).
    6. Query Redis to verify aggregated data presence and correctness (see details below).
    7. Clean up resources (stop services, delete temporary data from MinIO/Redis if necessary).

### Testing Dockerized Services

-   Verify `docker-compose up -d` successfully starts Zookeeper, Kafka, Redis, and MinIO.
-   Check service accessibility from the host or test environment:
    -   Kafka: `localhost:9092` (e.g., by trying to list topics or produce/consume messages).
    -   Redis: `localhost:6379` (e.g., using `redis-cli ping`).
    -   MinIO: API at `http://localhost:9000` and Console at `http://localhost:9001`.
-   Ensure the MinIO bucket specified in `app_config.ini` (e.g., `iceberg-warehouse`) can be created (manually or programmatically) and is accessible for Spark to write to.

### Testing Windowed Aggregations to Redis

This builds upon the general integration test steps, with specific focus on the aggregated data written to Redis:

1.  **Produce Test Data:** Send sample JSON messages to the Kafka input topic. These messages should have:
    -   `event_type` field (e.g., "login", "click", "purchase").
    -   `timestamp` field (Unix milliseconds since epoch). These timestamps should be carefully chosen to:
        -   Fall into specific, predictable time windows based on the `window_duration` in `app_config.ini`.
        -   Span across multiple windows.
        -   Include some data that might be considered "late" (i.e., arriving after its window should have theoretically closed but before the `watermark_delay` has passed) to test watermarking logic.
        -   Optionally, include data that is too late (beyond the watermark) to verify it's dropped for aggregation.
2.  **Run Spark Application:** Execute `src/streaming_app.py`. The application should run for a duration sufficient to:
    -   Process data from multiple time windows.
    -   Allow watermarking to take effect (i.e., run for at least `window_duration` + `watermark_delay` past the end of the last window you want to check).
3.  **Verify Redis Data:**
    -   Connect to the Redis instance started by Docker Compose (e.g., using `redis-cli` or a Python Redis client).
    -   Query for keys matching the expected pattern: `metrics:event_counts_by_type:<window_end_ms>:<event_type>`.
        -   `<window_end_ms>` should correspond to the end timestamp (in milliseconds) of the aggregation windows.
        -   `<event_type>` should match the event types from your test data.
    -   For each key found, verify that the stored `count` matches the expected aggregation based on your input test data, the defined `window_duration`, and watermarking behavior.
    -   Check that data for windows that are purely within the watermark delay is processed correctly.
    -   Confirm that very late data (if sent) does not contribute to aggregations for already closed windows.
4.  **Verify Iceberg Data:** (As per general integration test) Ensure raw event data (now including `event_timestamp`) is still correctly written to the Iceberg table.

## Running Tests
- (Instructions to be added once actual tests are implemented, likely involving `pytest` commands and potentially scripts to manage Docker Compose for integration tests).
