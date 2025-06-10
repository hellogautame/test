import configparser
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, from_unixtime
from pyspark.sql.types import StructType, StructField, StringType, LongType

if __name__ == "__main__":
    # Load configurations
    config = configparser.ConfigParser()
    config.read('config/app_config.ini')

    kafka_config = config['kafka']
    redis_config = config['redis']
    iceberg_config = config['iceberg']
    spark_app_config = config['spark_app']

    # Initialize SparkSession with Iceberg and Redis configurations
    spark_builder = SparkSession.builder \
        .appName(spark_app_config.get('name', 'PySparkStreamingToIcebergAndRedis')) \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.iceberg.spark.SparkSessionCatalog") \
        .config("spark.sql.catalog.spark_catalog.type", iceberg_config.get('catalog_type', 'hadoop')) \
        .config("spark.sql.catalog.spark_catalog.warehouse", iceberg_config.get('warehouse_path', 'file:///tmp/iceberg_warehouse')) \
        .config("spark.redis.host", redis_config.get('host', 'localhost')) \
        .config("spark.redis.port", redis_config.get('port', '6379'))

    # Base packages
    packages = [
        "org.apache.iceberg:iceberg-spark-runtime-3.3_2.12:1.4.2",
        "com.redislabs:spark-redis:3.0.0",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0" # Added Kafka client here for consistency
    ]

    # Optional: Add Redis password if present in config
    if redis_config.get('password'):
        spark_builder = spark_builder.config("spark.redis.auth", redis_config.get('password'))

    # Optional: Add S3 configurations if s3_endpoint is provided for Iceberg
    if iceberg_config.get('s3_endpoint'):
        spark_builder = spark_builder \
            .config("spark.hadoop.fs.s3a.endpoint", iceberg_config.get("s3_endpoint")) \
            .config("spark.hadoop.fs.s3a.access.key", iceberg_config.get("s3_access_key")) \
            .config("spark.hadoop.fs.s3a.secret.key", iceberg_config.get("s3_secret_key")) \
            .config("spark.hadoop.fs.s3a.path.style.access", "true") \
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        packages.append("org.apache.hadoop:hadoop-aws:3.3.4") # Ensure version compatibility

    spark_builder = spark_builder.config("spark.jars.packages", ",".join(packages))
    spark = spark_builder.getOrCreate()

    # Define schema for the JSON data in Kafka messages
    json_schema = StructType([
        StructField("id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("data", StringType(), True),
        StructField("timestamp", LongType(), True) # Assuming milliseconds since epoch
    ])

    # Configure Kafka source
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_config.get('bootstrap_servers', 'localhost:9092')) \
        .option("subscribe", kafka_config.get('input_topic', 'input_topic')) \
        .option("kafka.group.id", kafka_config.get('group_id', 'spark_streaming_app')) \
        .option("startingOffsets", "latest") \
        .load()

    # Select the 'value' field (as string) and parse JSON
    parsed_df = kafka_df.select(from_json(col("value").cast("string"), json_schema).alias("data")) \
                        .select("data.*")

    # Convert 'timestamp' (LongType milliseconds) to Spark TimestampType for windowing
    event_df_with_ts = parsed_df.withColumn("event_timestamp", (col("timestamp") / 1000).cast("timestamp"))

    # Define target Iceberg table (raw events)
    iceberg_table_name = iceberg_config.get('table_name', 'spark_catalog.events_db.raw_events')
    iceberg_checkpoint_loc = iceberg_config.get('checkpoint_location', '/tmp/spark_checkpoints/iceberg_raw_events')

    # Start streaming query to write raw events to Iceberg table
    # This stream uses event_df_with_ts to include the converted event_timestamp
    iceberg_query = event_df_with_ts.writeStream \
        .format("iceberg") \
        .outputMode("append") \
        .option("checkpointLocation", iceberg_checkpoint_loc) \
        .toTable(iceberg_table_name)

    # --- Redis Windowed Aggregation Logic ---
    redis_window_duration = redis_config.get("window_duration", "1 minute")
    redis_watermark_delay = redis_config.get("watermark_delay", "30 seconds") # Default to 0 if not specified, but using a default from problem

    # Apply watermarking
    watermarked_df = event_df_with_ts.withWatermark("event_timestamp", redis_watermark_delay)

    # Group by window and event_type, then count
    aggregated_df = watermarked_df \
        .groupBy(
            window(col("event_timestamp"), redis_window_duration),
            col("event_type")
        ) \
        .count()

    # Define function to write aggregated micro-batches to Redis
    def process_aggregated_data_to_redis(df, epoch_id):
        if df.isEmpty():
            return

        # Configurations needed by executors
        # These are fetched from SparkConf which should have been set by the driver
        redis_host = spark.conf.get("spark.redis.host")
        redis_port = spark.conf.get("spark.redis.port")
        # redis_password = spark.conf.get("spark.redis.auth", None) # Retrieve if password is set

        def send_partition_to_redis(iter):
            # This import and connection setup happens per partition, on the executor.
            import redis
            # r = redis.Redis(host=redis_host, port=int(redis_port), password=redis_password) # Add password if configured
            r = redis.Redis(host=redis_host, port=int(redis_port)) # Simpler version without password for now

            pipeline = r.pipeline(transaction=False) # Use transaction=False for batching non-transactional commands
            for row in iter:
                # Construct key: metrics:event_counts_by_type:<window_end_ms>:<event_type>
                # Window end time is already available in 'window.end'
                # Convert window.end (TimestampType) to milliseconds since epoch (LongType)
                window_end_ms = int(row.window_end_ms) # Already converted in the select statement before calling foreachPartition
                redis_key = f"metrics:event_counts_by_type:{window_end_ms}:{row.event_type}"
                pipeline.set(redis_key, row['count'])
            pipeline.execute()

        # Select and alias columns for key construction and clarity
        # The 'window' column is a struct. We need its 'end' time, converted to milliseconds.
        df_for_redis = df.select(
            (col("window.end").cast("long") * 1000).alias("window_end_ms"),
            col("event_type"),
            col("count")
        )
        df_for_redis.foreachPartition(send_partition_to_redis)

    # Define Redis checkpoint location from config (ensure it's different from Iceberg's if they were the same)
    # For aggregated data, a new checkpoint location is good practice.
    redis_agg_checkpoint_loc = redis_config.get('checkpoint_location') # Assuming this is already distinct / suffixed for "aggregated"
    if not redis_agg_checkpoint_loc.endswith("_aggregated"): # Make it unique if not already
        redis_agg_checkpoint_loc = redis_agg_checkpoint_loc + "_aggregated"


    # Start streaming query to write aggregated data to Redis using foreachBatch
    redis_aggregated_query = aggregated_df.writeStream \
        .foreachBatch(process_aggregated_data_to_redis) \
        .outputMode("update") \
        .option("checkpointLocation", redis_agg_checkpoint_loc) \
        .start()

    spark.streams.awaitAnyTermination()
