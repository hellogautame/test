from pyspark.sql.functions import col, from_json
from src.common.schema import json_schema # Adjusted import

def read_from_kafka(spark, kafka_config):
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_config.get("bootstrap_servers")) \
        .option("subscribe", kafka_config.get("input_topic")) \
        .option("startingOffsets", kafka_config.get("starting_offsets", "latest")) \
        .option("kafka.group.id", kafka_config.get("group_id")) \
        .load()

    # Parse the JSON message from Kafka
    # Assuming 'value' is a binary column, cast to string then parse JSON
    parsed_df = kafka_df.select(
        from_json(col("value").cast("string"), json_schema).alias("data")
    ).select("data.*")

    # Convert timestamp to Spark TimestampType
    # Assuming 'timestamp' in schema is LongType representing milliseconds since epoch
    event_df_with_ts = parsed_df.withColumn(
        "event_timestamp", (col("timestamp") / 1000).cast("timestamp")
    )
    return event_df_with_ts
