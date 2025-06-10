from pyspark.sql.types import StructType, StructField, StringType, LongType

json_schema = StructType([
    StructField("id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("data", StringType(), True),
    StructField("timestamp", LongType(), True) # Assuming Unix timestamp in milliseconds
])
