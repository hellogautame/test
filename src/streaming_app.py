import configparser
from pyspark.sql import SparkSession

# Import functions from the new modules
from src.common.kafka_reader import read_from_kafka
from src.offline_layer.iceberg_writer import write_to_iceberg
from src.online_layer.redis_processor import aggregate_events_for_redis
from src.online_layer.redis_writer import write_aggregated_to_redis

def main():
    # Load configuration
    config = configparser.ConfigParser()
    # Adjust path as necessary if script is moved or structure changes further
    config.read('config/app_config.ini')

    spark_app_config = config['spark_app']
    kafka_config = config['kafka']
    iceberg_config = config['iceberg']
    redis_config = config['redis']

    app_name = spark_app_config.get("name", "PySparkStreamingApp")

    # Build SparkSession
    spark_builder = SparkSession.builder.appName(app_name)

    # Base packages - construct version strings carefully
    # Defaulting to versions used previously if not found in config for some reason
    iceberg_spark_runtime_version = spark_app_config.get('iceberg_spark_version', '3.3')
    iceberg_lib_version = spark_app_config.get('iceberg_version', '1.4.2')
    spark_redis_lib_version = spark_app_config.get('spark_redis_version', '3.0.0')
    spark_kafka_lib_version = spark_app_config.get('spark_kafka_version', '3.3.0') # Should match Spark version

    packages = [
        f"org.apache.iceberg:iceberg-spark-runtime-{iceberg_spark_runtime_version}_2.12:{iceberg_lib_version}",
        f"com.redislabs:spark-redis:{spark_redis_lib_version}",
        f"org.apache.spark:spark-sql-kafka-0-10_2.12:{spark_kafka_lib_version}"
    ]

    # Add S3/AWS specific packages and configs if s3_endpoint is defined for Iceberg
    if iceberg_config.get("s3_endpoint"):
        hadoop_aws_lib_version = spark_app_config.get('hadoop_aws_version', '3.3.4')
        packages.append(f"org.apache.hadoop:hadoop-aws:{hadoop_aws_lib_version}")
        spark_builder \
            .config("spark.hadoop.fs.s3a.endpoint", iceberg_config.get("s3_endpoint")) \
            .config("spark.hadoop.fs.s3a.access.key", iceberg_config.get("s3_access_key")) \
            .config("spark.hadoop.fs.s3a.secret.key", iceberg_config.get("s3_secret_key")) \
            .config("spark.hadoop.fs.s3a.path.style.access", "true") \
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")

    spark_builder.config("spark.jars.packages", ",".join(packages))

    # Iceberg specific SQL extensions and catalog configuration
    iceberg_catalog = spark_app_config.get('iceberg_catalog_name', 'spark_catalog')
    spark_builder \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config(f"spark.sql.catalog.{iceberg_catalog}", "org.apache.iceberg.spark.SparkSessionCatalog") \
        .config(f"spark.sql.catalog.{iceberg_catalog}.type", iceberg_config.get("catalog_type", "hadoop")) \
        .config(f"spark.sql.catalog.{iceberg_catalog}.warehouse", iceberg_config.get("warehouse_path"))

    # Redis specific configurations
    spark_builder \
        .config("spark.redis.host", redis_config.get("host")) \
        .config("spark.redis.port", redis_config.get("port"))
    if redis_config.get("password"):
        spark_builder.config("spark.redis.auth", redis_config.get("password"))

    spark = spark_builder.getOrCreate()

    # 1. Read from Kafka (common module)
    # This df includes raw events with 'event_timestamp'
    base_event_df = read_from_kafka(spark, kafka_config)

    # 2. Write raw events to Iceberg (offline_layer module)
    # This sink processes the 'base_event_df'
    iceberg_query = write_to_iceberg(base_event_df, iceberg_config, app_name)

    # 3. Process events for Redis - windowed aggregation (online_layer module)
    # This also uses 'base_event_df'
    aggregated_df_for_redis = aggregate_events_for_redis(base_event_df, redis_config)

    # 4. Write aggregated data to Redis (online_layer module)
    redis_query = write_aggregated_to_redis(aggregated_df_for_redis, redis_config, app_name, spark)

    # Await termination of all streaming queries
    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()
