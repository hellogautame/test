# Testing Strategy

This directory contains tests for the PySpark streaming application.

## Unit Tests
- Unit tests should cover any custom data transformation functions, utility functions (e.g., config loading if it were more complex), and specific business logic components.
- Framework: `pytest`
- Location: Files named `test_*.py` within this directory.

## Integration Tests
- Integration tests aim to verify the end-to-end pipeline flow: Kafka -> Spark -> Iceberg & Redis.
- Framework: `pytest` with potential use of Docker containers (e.g., via `testcontainers`) for Kafka, Redis, and a suitable Iceberg catalog environment.
- Location: Files named `integration_test_*.py` within this directory.
- **Steps for an integration test:**
    1. Programmatically start Kafka, Redis, and an Iceberg-compatible catalog (e.g., MinIO for S3-based warehouse, or a local Hadoop setup).
    2. Create the necessary Kafka topic.
    3. Produce sample JSON messages to the Kafka topic.
    4. Run the `src/streaming_app.py` script (potentially configured to run for a limited time or number of batches for testing).
    5. Query the Iceberg table to verify data presence and correctness.
    6. Query Redis to verify data presence and correctness.
    7. Clean up resources (stop services, delete temporary data).

## Running Tests
- (Instructions to be added once actual tests are implemented)
