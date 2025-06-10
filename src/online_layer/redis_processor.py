from pyspark.sql.functions import col, window

def aggregate_events_for_redis(df, redis_config):
    # Apply watermarking
    watermarked_df = df.withWatermark(
        "event_timestamp", redis_config.get("watermark_delay", "0 seconds")
    )

    # Group by window and event_type, then count
    aggregated_df = watermarked_df \
        .groupBy(
            window(col("event_timestamp"), redis_config.get("window_duration")),
            col("event_type")
        ) \
        .count()
    return aggregated_df
