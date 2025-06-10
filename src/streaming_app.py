import configparser
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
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
        .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-3.3_2.12:1.4.2,com.redislabs:spark-redis:3.0.0") \
        .config("spark.redis.host", redis_config.get('host', 'localhost')) \
        .config("spark.redis.port", redis_config.get('port', '6379'))

    # Optional: Add Redis password if present in config
    if redis_config.get('password'):
        spark_builder = spark_builder.config("spark.redis.auth", redis_config.get('password'))

    spark = spark_builder.getOrCreate()

    # Define schema for the JSON data in Kafka messages
    json_schema = StructType([
        StructField("id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("data", StringType(), True),
        StructField("timestamp", LongType(), True)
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

    # Define target Iceberg table
    iceberg_table_name = iceberg_config.get('table_name', 'spark_catalog.events_db.raw_events')
    iceberg_checkpoint_loc = iceberg_config.get('checkpoint_location', '/tmp/spark_checkpoints/iceberg_raw_events')

    # Start streaming query to write to Iceberg table
    iceberg_query = parsed_df.writeStream \
        .format("iceberg") \
        .outputMode("append") \
        .option("checkpointLocation", iceberg_checkpoint_loc) \
        .toTable(iceberg_table_name)

    # Define function to write micro-batches to Redis
    def process_and_write_to_redis(df, epoch_id):
        # Spark-Redis connector uses spark.redis.host, port, and auth (if set) from SparkConf
        df.write \
            .format("org.apache.spark.sql.redis") \
            .option("table", "events") \ # Conceptual table name in Redis
            .option("key.column", "id") \
            .option("model", "hash") \
            .mode("overwrite") \
            .save()

    # Define Redis checkpoint location
    redis_checkpoint_loc = redis_config.get('checkpoint_location', '/tmp/spark_checkpoints/redis_events')

    # Start streaming query to write to Redis using foreachBatch
    redis_query = parsed_df.writeStream \
        .foreachBatch(process_and_write_to_redis) \
        .outputMode("update") \
        .option("checkpointLocation", redis_checkpoint_loc) \
        .start()

    spark.streams.awaitAnyTermination()
