def write_to_iceberg(df, iceberg_config, app_name):
    iceberg_table_name = iceberg_config.get("table_name")
    iceberg_checkpoint_location = iceberg_config.get("checkpoint_location", f"/tmp/spark_checkpoints/{app_name}/iceberg")

    iceberg_query = df.writeStream \
        .format("iceberg") \
        .outputMode("append") \
        .option("checkpointLocation", iceberg_checkpoint_location) \
        .toTable(iceberg_table_name)
    return iceberg_query # Return the query object
