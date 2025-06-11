# Simulates Spark job optimization strategies.
# Note: This is pseudocode. Actual optimization involves Spark UI, logs, and configuration.

class SparkConf:
    def __init__(self):
        self.settings = {}
        print("SparkConf initialized.")

    def set(self, key, value):
        print(f"SparkConf: Setting '{key}' to '{value}'.")
        self.settings[key] = value
        return self # Allow chaining

    def setAppName(self, appName):
        return self.set("spark.app.name", appName)

    def setMaster(self, master):
        return self.set("spark.master", master)

class SparkContext:
    def __init__(self, conf=None):
        self.conf = conf if conf else SparkConf().setAppName("DefaultApp").setMaster("local[*]")
        self.defaultParallelism = 2 # Mock default parallelism
        if "spark.default.parallelism" in self.conf.settings:
            self.defaultParallelism = int(self.conf.settings["spark.default.parallelism"])

        print(f"SparkContext initialized with effective parallelism: {self.defaultParallelism}.")

    def textFile(self, path, minPartitions=None):
        print(f"Reading text file from '{path}'.")
        num_partitions = minPartitions if minPartitions else self.defaultParallelism
        print(f"Data will be read into {num_partitions} partitions (conceptual).")
        # Conceptual data
        data = [f"Line {i} from {path}" for i in range(100)] # Sample 100 lines
        return MockRDD(data, self, num_partitions)

    def parallelize(self, data, numSlices=None):
        num_partitions = numSlices if numSlices else self.defaultParallelism
        print(f"Parallelizing data into {num_partitions} partitions.")
        return MockRDD(data, self, num_partitions)

class MockRDD:
    def __init__(self, data, spark_context, num_partitions):
        self.data = data
        self.spark_context = spark_context
        self._num_partitions = num_partitions
        self._storage_level = "NONE"
        self.name = None # For identifying RDDs in logs/UI
        print(f"MockRDD created with {len(data)} elements, {self._num_partitions} partitions.")

    def setName(self, name):
        self.name = name
        print(f"RDD named '{name}'.")
        return self

    def map(self, func):
        print(f"RDD '{self.name or 'Unnamed'}': Applying map transformation.")
        transformed_data = [func(x) for x in self.data]
        return MockRDD(transformed_data, self.spark_context, self._num_partitions).setName(self.name + "_map" if self.name else "map_result")

    def reduceByKey(self, func):
        print(f"RDD '{self.name or 'Unnamed'}': Applying reduceByKey transformation (wide, involves shuffle).")
        # Simplified: assumes data is (key, value) pairs
        # Actual reduceByKey is complex. This is a placeholder.
        if not self.data or not isinstance(self.data[0], tuple):
            print("  reduceByKey expects (K,V) pairs. Skipping for this mock RDD.")
            return self

        output = {}
        for k, v in self.data:
            output[k] = func(output.get(k, 0), v) # Assumes 0 is identity for sum-like ops
        return MockRDD(list(output.items()), self.spark_context, self._num_partitions).setName(self.name + "_rbk" if self.name else "rbk_result")

    def cache(self):
        self._storage_level = "MEMORY_ONLY"
        print(f"RDD '{self.name or 'Unnamed'}': Marked for caching (MEMORY_ONLY).")
        return self

    def persist(self, storageLevel="MEMORY_ONLY"):
        self._storage_level = storageLevel
        print(f"RDD '{self.name or 'Unnamed'}': Marked for persistence with level: {storageLevel}.")
        return self

    def unpersist(self):
        print(f"RDD '{self.name or 'Unnamed'}': Unpersisted. Was: {self._storage_level}")
        self._storage_level = "NONE"
        return self

    def count(self):
        print(f"RDD '{self.name or 'Unnamed'}': Applying count action. Processing {self._num_partitions} partitions.")
        # Simulate work based on partitions
        # In real Spark, if cached, this would be faster after the first time.
        if self._storage_level != "NONE":
            print(f"  (Data would be fetched from cache if available: {self._storage_level})")
        return len(self.data)

    def repartition(self, numPartitions):
        print(f"RDD '{self.name or 'Unnamed'}': Repartitioning from {self._num_partitions} to {numPartitions} partitions (involves shuffle).")
        self._num_partitions = numPartitions
        # Data distribution changes, but total data elements remain same for this mock
        return MockRDD(self.data, self.spark_context, self._num_partitions).setName(self.name + "_repartition" if self.name else "repartition_result")

    def coalesce(self, numPartitions):
        print(f"RDD '{self.name or 'Unnamed'}': Coalescing from {self._num_partitions} to {numPartitions} partitions (can avoid full shuffle if reducing).")
        self._num_partitions = numPartitions
        return MockRDD(self.data, self.spark_context, self._num_partitions).setName(self.name + "_coalesce" if self.name else "coalesce_result")

    def collect(self):
        print(f"RDD '{self.name or 'Unnamed'}': Applying collect action. Bringing all data to driver (use with caution!).")
        return self.data


# Example Usage:
if __name__ == "__main__":
    print("Starting conceptual Spark job optimization example...")

    # --- 1. Adjusting Parallelism ---
    print("--- 1. Adjusting Parallelism ---")
    # Default parallelism can be too low for large datasets or many cores.
    # Set spark.default.parallelism or specify partitions when creating RDDs.
    conf_high_parallelism = SparkConf().setAppName("HighParallelismApp").setMaster("local[*]") \
                                     .set("spark.default.parallelism", "8") \
                                     .set("spark.sql.shuffle.partitions", "8") # For Spark SQL
    sc_high_parallelism = SparkContext(conf=conf_high_parallelism)

    # RDD created with higher default parallelism
    data_source = [i for i in range(1000)]
    rdd_hp = sc_high_parallelism.parallelize(data_source).setName("ParallelizedRDD_HP")
    print(f"RDD_HP conceptually has {rdd_hp._num_partitions} partitions.")

    # Or specify when creating an RDD
    rdd_explicit_partitions = sc_high_parallelism.parallelize(data_source, numSlices=16).setName("ParallelizedRDD_Explicit")
    print(f"RDD_Explicit conceptually has {rdd_explicit_partitions._num_partitions} partitions.")

    # Repartitioning an existing RDD
    # Useful if previous stages resulted in too few/many partitions or skewed data.
    # rdd_repartitioned = rdd_hp.repartition(32).setName("RepartitionedRDD")
    # rdd_repartitioned.count() # Action to trigger repartition

    # Coalesce to reduce partitions (more efficient than repartition if shuffle not needed)
    rdd_coalesced = rdd_explicit_partitions.coalesce(4).setName("CoalescedRDD")
    rdd_coalesced.count()


    # --- 2. Caching Intermediate Data ---
    print("--- 2. Caching Intermediate Data ---")
    # If an RDD is used multiple times, cache it.
    sc_default = SparkContext(SparkConf().setAppName("CacheExample").setMaster("local[2]"))
    raw_data_rdd = sc_default.textFile("data/my_large_log_file.txt", minPartitions=4).setName("RawLogs")

    # Complex transformation
    processed_rdd = raw_data_rdd.map(lambda line: line.lower()) \
                                .map(lambda line: line.replace("error", "ERROR")) \
                                .setName("ProcessedLogs")

    # Cache processed_rdd because it will be used multiple times
    processed_rdd.cache()
    # from pyspark import StorageLevel
    # processed_rdd.persist(StorageLevel.MEMORY_AND_DISK_SER) # Example of different storage level

    print(f"First count (triggers computation and caching): {processed_rdd.count()}")
    # Suppose we do another action
    errors = processed_rdd.filter(lambda line: "ERROR" in line).setName("ErrorLines")
    print(f"Number of error lines (uses cached 'processed_rdd'): {errors.count()}")

    processed_rdd.unpersist() # Release cache when no longer needed


    # --- 3. Tuning Spark Configurations ---
    print("--- 3. Tuning Spark Configurations (Conceptual) ---")
    # Spark has many configuration parameters. Key ones include:
    # - `spark.executor.memory`: Memory per executor.
    # - `spark.executor.cores`: Cores per executor.
    # - `spark.driver.memory`: Memory for the driver.
    # - `spark.sql.shuffle.partitions`: Default number of partitions for shuffles in Spark SQL.
    # - `spark.serializer`: e.g., `org.apache.spark.serializer.KryoSerializer` (often faster).
    # - `spark.kryoserializer.buffer.max`: Max buffer size for Kryo.

    # These are typically set when submitting the Spark job or in SparkConf.
    # Example (already shown in SparkConf for parallelism):
    # conf = SparkConf().set("spark.executor.memory", "4g") \
    #                  .set("spark.executor.cores", "2") \
    #                  .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    # sc = SparkContext(conf=conf)
    print("Configuration examples:")
    print("  sc_high_parallelism.conf.settings:", sc_high_parallelism.conf.settings)

    # Monitoring Spark UI (http://<driver-node>:4040) is crucial to identify bottlenecks
    # like long GC pauses (may need more memory or better memory management),
    # shuffle read/write issues (may need more partitions, better data distribution, or faster serializer),
    # or straggler tasks (tasks taking much longer than others, often due to data skew).


    # --- 4. Other Optimizations (Mentioned) ---
    print("--- 4. Other Optimizations (Conceptual) ---")
    print("- **Data Serialization:** Use Kryo for better performance than Java serialization.")
    print("- **Broadcast Variables:** For small lookup tables used in tasks (reduces data sent to each task).")
    #   small_lookup_table = {"key1": "value1", ...}
    #   broadcasted_table = sc.broadcast(small_lookup_table)
    #   rdd.map(lambda x: x + broadcasted_table.value.get(x.key))
    print("- **Accumulators:** For distributed counters or sums, useful for debugging or simple metrics.")
    #   count_accum = sc.accumulator(0)
    #   rdd.foreach(lambda x: count_accum.add(1) if "error" in x else None)
    #   print(f"Errors found: {count_accum.value}")
    print("- **Efficient Transformations:** Prefer `reduceByKey` over `groupByKey().map()`, use `mapPartitions` if setup cost per partition is high.")
    print("- **Avoid `collect()` on large RDDs:** It brings all data to the driver and can cause OOM.")
    print("- **Predicate Pushdown:** (More relevant to DataFrames/Spark SQL) Filters are pushed closer to data sources.")

    print("Conceptual Spark job optimization example finished.")
    print("REMEMBER: The Spark UI is your best friend for diagnosing performance issues!")
