from pyspark.sql import SparkSession
import json

ICEBERG_JAR_PATH = "/opt/iceberg/jars/iceberg-spark-runtime-3.4_2.12-1.5.0.jar"

spark = SparkSession.builder \
    .appName("Iceberg Schema Evolution") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.iceberg.spark.SparkSessionCatalog") \
    .config("spark.sql.catalog.spark_catalog.type", "hadoop") \
    .config("spark.sql.catalog.spark_catalog.warehouse", "warehouse") \
    .config("spark.jars", "/home/codespace/jars/iceberg-spark-runtime-3.4_2.12-1.5.0.jar") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .getOrCreate()

# Load v1 JSON and write to Iceberg
df1 = spark.read.json("data/v1.json")

