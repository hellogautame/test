# Simulates strategies for handling skewed data in Spark.
# Note: This is pseudocode. Actual implementation details can be complex.

import random

class SparkContext:
    def __init__(self, appName, master):
        self.appName = appName
        self.master = master
        self.defaultParallelism = 4 # Mock default parallelism
        print(f"SparkContext initialized for app '{appName}' on '{master}'.")

    def parallelize(self, data, numSlices=None):
        num_partitions = numSlices if numSlices else self.defaultParallelism
        print(f"Parallelizing data into {num_partitions} partitions.")
        return MockRDD(data, self, num_partitions)

class MockRDD:
    def __init__(self, data, spark_context, num_partitions, schema=None):
        self.data = list(data) # Ensure it's a list for manipulation
        self.spark_context = spark_context
        self._num_partitions = num_partitions
        self.schema = schema # For DataFrame-like operations
        self.name = None
        print(f"MockRDD created with {len(data)} elements, {num_partitions} partitions.")

    def setName(self, name):
        self.name = name
        return self

    def map(self, func):
        print(f"RDD '{self.name or 'Unnamed'}': Applying map transformation.")
        transformed_data = [func(x) for x in self.data]
        return MockRDD(transformed_data, self.spark_context, self._num_partitions, schema=self.schema)

    def flatMap(self, func):
        print(f"RDD '{self.name or 'Unnamed'}': Applying flatMap transformation.")
        transformed_data = [item for sublist in map(func, self.data) for item in sublist]
        return MockRDD(transformed_data, self.spark_context, self._num_partitions, schema=self.schema)

    def reduceByKey(self, func, numPartitions=None):
        effective_partitions = numPartitions if numPartitions else self._num_partitions
        print(f"RDD '{self.name or 'Unnamed'}': Applying reduceByKey. Output partitions: {effective_partitions} (Conceptual shuffle).")
        if not self.data or not isinstance(self.data[0], tuple) or len(self.data[0]) != 2:
            print("  reduceByKey expects (K,V) pairs. Skipping actual reduction logic for this mock RDD.")
            return MockRDD([], self.spark_context, effective_partitions) # Return empty RDD for safety

        # Simulate the aggregation
        output = {}
        for k, v in self.data:
            output[k] = func(output.get(k, 0), v) # Assumes 0 is identity for sum-like ops

        print(f"  Reduced {len(self.data)} pairs to {len(output)} pairs.")
        # In real Spark, data would be shuffled based on key hash to 'effective_partitions'.
        # Skew would mean some partitions get many more keys than others.
        return MockRDD(list(output.items()), self.spark_context, effective_partitions)

    def repartition(self, numPartitions):
        print(f"RDD '{self.name or 'Unnamed'}': Repartitioning from {self._num_partitions} to {numPartitions} partitions (involves shuffle).")
        self._num_partitions = numPartitions
        # Data distribution changes. For simulation, we don't change the data itself, just the partition count.
        return MockRDD(self.data, self.spark_context, self._num_partitions, schema=self.schema)

    def join(self, other_rdd, numPartitions=None):
        effective_partitions = numPartitions if numPartitions else self._num_partitions
        print(f"RDD '{self.name or 'Unnamed'}': Joining with RDD '{other_rdd.name or 'Unnamed'}'. Output partitions: {effective_partitions} (Conceptual shuffle).")
        # This is a highly simplified join for illustration.
        # Assumes both RDDs are (K, V) pairs.
        # A real join is much more complex and considers join types.

        # Simulate a hash join conceptually. Keys from both RDDs would be hashed to partitions.
        # If one key is skewed, its data goes to one partition, causing imbalance.

        # Extremely naive join logic for pseudocode:
        joined_data = []
        left_map = dict(self.data)
        right_map = dict(other_rdd.data)
        for key, left_val in left_map.items():
            if key in right_map:
                joined_data.append((key, (left_val, right_map[key])))

        print(f"  Joined data resulted in {len(joined_data)} pairs.")
        return MockRDD(joined_data, self.spark_context, effective_partitions)

    def count(self):
        print(f"RDD '{self.name or 'Unnamed'}': Applying count action on {self._num_partitions} partitions.")
        # Simulate checking for skew by looking at partition data distribution (highly conceptual)
        if self.data:
            # Conceptual: if this RDD was produced by a shuffle (e.g. reduceByKey, join)
            # we could try to see if any key is disproportionately large.
            # This is hard to simulate accurately without actual shuffle logic.
            keys = [d[0] for d in self.data if isinstance(d, tuple) and d]
            if keys:
                key_counts = {}
                for k in keys: key_counts[k] = key_counts.get(k,0) + 1
                max_count = 0
                skewed_key = None
                if key_counts:
                    max_count = max(key_counts.values())
                    skewed_key = [k for k,v in key_counts.items() if v == max_count][0]
                if max_count > len(keys) * 0.5 and len(keys) > 10 : # Arbitrary threshold for "skew"
                     print(f"  WARNING: Potential data skew detected for key '{skewed_key}' (count: {max_count} out of {len(keys)} items).")
        return len(self.data)

    def collect(self):
        return self.data

# Example Usage:
if __name__ == "__main__":
    print("Starting conceptual Spark example for handling skewed data...")
    sc = SparkContext(appName="SkewHandlingDemo", master="local[*]")

    # Create skewed data: key 'A' appears many times, others few times.
    skewed_data = [("A", 1)] * 100 + [("B", 1)] * 5 + [("C", 1)] * 3 + [("D", 1)] * 2
    random.shuffle(skewed_data) # Mix them up
    rdd_skewed = sc.parallelize(skewed_data, 4).setName("SkewedRawData")
    print(f"Skewed data example: Key 'A' has 100 records, 'B' has 5, etc.")
    rdd_skewed.count() # This will trigger our mock skew warning

    # Attempting a reduceByKey on skewed data
    print("--- ReduceByKey on Skewed Data (Potential Bottleneck) ---")
    # In a real scenario, the partition processing key 'A' would take much longer.
    reduced_rdd = rdd_skewed.reduceByKey(lambda x, y: x + y).setName("ReducedSkewed")
    reduced_rdd.count()
    print(f"Reduced data (collected): {reduced_rdd.collect()}")


    # --- 1. Salting ---
    print("--- 1. Salting for Skewed Joins/Aggregations ---")
    # For a known skewed key, like 'A'. Add a random salt to distribute it.
    # Suppose 'A' is the skewed key. We'll add a salt from 0 to N-1.
    SALT_RANGE = 4 # Spread skewed key 'A' into 4 sub-keys

    def salt_key_map(item):
        key, value = item
        if key == "A": # Skewed key
            salt = random.randint(0, SALT_RANGE - 1)
            return (f"{key}_{salt}", value)
        return (key, value)

    salted_rdd = rdd_skewed.map(salt_key_map).setName("SaltedData")
    print(f"Salted RDD (first 10 of original, now possibly salted): {salted_rdd.collect()[:10]}")

    # Now, aggregate the salted keys
    # This distributes the load for key 'A' across SALT_RANGE reducers.
    salted_reduced_rdd = salted_rdd.reduceByKey(lambda x, y: x + y, numPartitions=8).setName("ReducedSalted")
    # salted_reduced_rdd.count() # Will show more keys like A_0, A_1...
    print(f"Reduced salted data (collected): {salted_reduced_rdd.collect()}")

    # To get the final count for 'A', we need to strip the salt and aggregate again.
    # This second aggregation stage handles much less data.
    def unsalt_key_map(item):
        salted_key, value = item
        original_key = salted_key.split("_")[0]
        return (original_key, value)

    final_reduced_rdd = salted_reduced_rdd.map(unsalt_key_map) \
                                       .reduceByKey(lambda x, y: x + y).setName("FinalReducedUnsalted")
    final_reduced_rdd.count()
    print(f"Final reduced data after unsalting (collected): {final_reduced_rdd.collect()}")
    # This should match the original reduced_rdd but computation for 'A' was distributed.

    # --- 2. Repartitioning ---
    print("--- 2. Repartitioning (General Strategy) ---")
    # If skew is not specific to a few keys or is dynamic, increasing partitions
    # before a shuffle operation can help, though it might not fully solve severe skew.
    # Assume rdd_skewed is input to a join or groupByKey operation.
    # Repartitioning to a larger number of partitions might spread the data more.
    repartitioned_rdd = rdd_skewed.repartition(16).setName("RepartitionedSkewedData")
    repartitioned_rdd.count()

    # Then perform the aggregation
    # The increased number of reducers might help, but one reducer will still get all 'A's.
    # AQE (Adaptive Query Execution) in Spark 3+ can help with `spark.sql.adaptive.skewJoin.enabled`.
    # For RDDs, this is less automatic.
    reduced_repartitioned_rdd = repartitioned_rdd.reduceByKey(lambda x, y: x + y, numPartitions=16).setName("ReducedAfterRepartition")
    reduced_repartitioned_rdd.count()
    print(f"Reduced data after repartitioning (collected): {reduced_repartitioned_rdd.collect()}")


    # --- 3. Custom Partitioners (Advanced RDD API) ---
    print("--- 3. Custom Partitioners (Conceptual) ---")
    # For RDDs, you can write a custom partitioner that understands the data distribution.
    # This is more involved. The partitioner's `getPartition(key)` method would decide
    # which partition a key goes to.
    # Example: If key 'A' is skewed, send it to a specific range of partitions.
    # class SkewAwarePartitioner(Partitioner):
    #     def __init__(self, num_partitions):
    #         self.num_partitions = num_partitions
    #     def numPartitions(self):
    #         return self.num_partitions
    #     def getPartition(self, key):
    #         if key == "A":
    #             # Spread 'A' across, say, first half of partitions
    #             return random.randint(0, self.num_partitions // 2 -1)
    #         else:
    #             # Other keys hashed to the second half
    #             return (hash(key) % (self.num_partitions // 2)) + (self.num_partitions // 2)
    #
    # skewed_rdd.partitionBy(SkewAwarePartitioner(10)).reduceByKey(...)
    print("Custom partitioning is an advanced RDD technique requiring implementing a Partitioner subclass.")
    print("It gives fine-grained control over data distribution before shuffles.")

    print("Conceptual Spark skew handling example finished.")
    print("Key strategies: Salting for known skewed keys, repartitioning, or custom partitioners for RDDs.")
    print("For DataFrames/SQL, also explore Adaptive Query Execution (AQE) features in Spark 3+.")
