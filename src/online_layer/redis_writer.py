# This function will be used with foreachBatch
# It needs access to Spark session (for config) or pass config directly.
# For simplicity, assume spark session config is accessible via df.sparkSession.conf

def send_partition_to_redis(iter, redis_host, redis_port, redis_password=None):
    import redis # Ensure redis is available on executors
    r = redis.Redis(host=redis_host, port=int(redis_port), password=redis_password, decode_responses=True)
    pipeline = r.pipeline()
    for row in iter:
        redis_key = f"metrics:event_counts_by_type:{row.window_end_ms}:{row.event_type}"
        pipeline.set(redis_key, row['count'])
    pipeline.execute()

def process_aggregated_data_to_redis_batch(df, epoch_id, redis_conn_details):
    if df.isEmpty():
        return

    from pyspark.sql.functions import col # Required if used within this function

    # Select and alias columns for key construction
    df_for_redis = df.select(
        (col("window.end").cast("long") * 1000).alias("window_end_ms"),
        col("event_type"),
        col("count")
    )

    # Use a partial function or lambda to pass redis_conn_details to send_partition_to_redis
    # This is a common pattern for passing extra args to functions used in foreachPartition.

    df_for_redis.foreachPartition(
        lambda iterator: send_partition_to_redis(
            iterator,
            redis_conn_details['host'],
            redis_conn_details['port'],
            redis_conn_details.get('password') # Handles optional password
        )
    )


def write_aggregated_to_redis(df, redis_config, app_name, spark_session):
    # Prepare connection details to be passed if needed
    redis_conn_details = {
        "host": spark_session.conf.get("spark.redis.host"),
        "port": spark_session.conf.get("spark.redis.port"),
        "password": spark_session.conf.get("spark.redis.auth", None) # Fetch password if set
    }

    redis_checkpoint_base = redis_config.get("checkpoint_location", f"/tmp/spark_checkpoints/{app_name}/redis")
    # Ensure checkpoint location for aggregated stream is unique
    redis_agg_checkpoint_loc = redis_checkpoint_base
    if not redis_agg_checkpoint_loc.endswith("_aggregated"):
        redis_agg_checkpoint_loc = f"{redis_checkpoint_base}_aggregated"


    redis_query = df.writeStream \
        .foreachBatch(lambda batch_df, batch_id: process_aggregated_data_to_redis_batch(batch_df, batch_id, redis_conn_details)) \
        .outputMode("update") \
        .option("checkpointLocation", redis_agg_checkpoint_loc) \
        .start()
    return redis_query # Return the query object
