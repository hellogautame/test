from pyspark.sql import SparkSession
import json

ICEBERG_JAR_PATH = "/opt/iceberg/jars/iceberg-spark-runtime-3.4_2.12-1.5.0.jar"

spark = SparkSession.builder \
    .appName("Iceberg Schema Evolution") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.iceberg.spark.SparkSessionCatalog") \
    .config("spark.sql.catalog.spark_catalog.type", "hadoop") \
    .config("spark.sql.catalog.spark_catalog.warehouse", "warehouse") \
    .config("spark.jars", "/opt/iceberg/jars/iceberg-spark-runtime-3.4_2.12-1.5.0.jar") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .getOrCreate()

# Load v1 JSON and write to Iceberg
df1 = spark.read.json("data/v1.json")
df1.writeTo("spark_catalog.default.users").using("iceberg").createOrReplace()

# Load v2 JSON and append to same table (schema evolution)
df2 = spark.read.json("data/v2.json")
df2.writeTo("spark_catalog.default.users").append()

# Read from table
df = spark.read.table("spark_catalog.default.users")
df.show()
df.printSchema()

spark.stop()
