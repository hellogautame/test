# Simulates caching (persistence) in Apache Spark.
# Note: This is pseudocode. Actual caching behavior is managed by Spark runtime.

class SparkContext:
    def __init__(self, appName, master):
        self.appName = appName
        self.master = master
        print(f"SparkContext initialized for app '{appName}' on '{master}'.")

    def textFile(self, path, minPartitions=2):
        print(f"Reading text file from '{path}' into {minPartitions} partitions.")
        data = [f"Line {i} from {path} (original data)" for i in range(20)] # Sample data
        rdd = MockRDD(data, self, num_partitions=minPartitions, source_info=f"textFile('{path}')")
        rdd.lineage_graph = [f"Source: textFile('{path}')"]
        return rdd

class MockRDD:
    def __init__(self, data, spark_context, num_partitions, source_info="parallelized"):
        self.data = data # Represents distributed data
        self.spark_context = spark_context
        self._num_partitions = num_partitions
        self.name = None
        self.lineage_graph = [f"Source: {source_info}"] # Tracks how this RDD was formed

        self._storage_level = "NONE" # Possible values: NONE, MEMORY_ONLY, MEMORY_AND_DISK, DISK_ONLY, etc.
        self._is_cached = False # Simplified flag
        self._cached_data_snapshot = None # Simulate data being held in cache

        import uuid
        self.id = str(uuid.uuid4())[:8]
        print(f"MockRDD (id={self.id}, partitions={self._num_partitions}) created. Lineage: {self.lineage_graph[0]}")

    def _add_to_lineage(self, transformation_info, parent_rdd_ids):
        self.lineage_graph.append(f"Transformation: {transformation_info} from RDD(s) {parent_rdd_ids}")

    def setName(self, name):
        self.name = name
        print(f"RDD (id={self.id}): Named '{name}'.")
        return self

    def map(self, func, transformation_name="map"):
        print(f"RDD (id={self.id}, name='{self.name or 'Unnamed'}'): Applying '{transformation_name}' transformation.")
        # Simulate computation cost
        # If this RDD is cached, this map operation would ideally run on cached data if an action was called before.
        # However, map always creates a NEW RDD. The parent might be cached.

        # If the current RDD instance IS the one that was cached and an action was called on it,
        # then self.data would conceptually be the readily available cached data.
        # But transformations always produce a new RDD.

        source_data_for_transform = self._cached_data_snapshot if self._is_cached and self._cached_data_snapshot is not None else self.data
        if self._is_cached and self._cached_data_snapshot is not None:
             print(f"  Map is using data from RDD {self.id} which is cached.")
        else:
             print(f"  Map is using data from RDD {self.id} (not cached or cache not populated yet). Lineage will be used if recomputed.")

        transformed_data = [func(x) for x in source_data_for_transform]

        new_rdd = MockRDD(transformed_data, self.spark_context, self._num_partitions, source_info=f"from RDD {self.id}")
        new_rdd.lineage_graph = list(self.lineage_graph) # Inherit lineage
        new_rdd._add_to_lineage(f"{transformation_name}({func.__name__ if hasattr(func, '__name__') else 'lambda'})", [self.id])
        new_rdd.name = (self.name + "_" if self.name else "") + transformation_name
        return new_rdd

    def cache(self):
        # Marks this RDD for persistence using MEMORY_ONLY storage level.
        # The actual caching happens when an action is first computed on this RDD.
        if not self._is_cached:
            self._storage_level = "MEMORY_ONLY"
            self._is_cached = True # Mark for caching
            print(f"RDD (id={self.id}, name='{self.name or 'Unnamed'}'): Marked for caching (StorageLevel: {self._storage_level}).")
            print("  Actual caching will occur upon first action.")
        else:
            print(f"RDD (id={self.id}, name='{self.name or 'Unnamed'}'): Already marked for caching/cached ({self._storage_level}).")
        return self # Return RDD itself for chaining

    def persist(self, storageLevel="MEMORY_ONLY"):
        # General version of cache(), allows specifying storage level.
        if not self._is_cached or self._storage_level != storageLevel:
            self._storage_level = storageLevel
            self._is_cached = True # Mark for caching/persistence
            print(f"RDD (id={self.id}, name='{self.name or 'Unnamed'}'): Marked for persistence (StorageLevel: {self._storage_level}).")
            print("  Actual persistence will occur upon first action.")
        else:
            print(f"RDD (id={self.id}, name='{self.name or 'Unnamed'}'): Already marked/persisted with ({self._storage_level}).")
        return self

    def unpersist(self):
        if self._is_cached:
            print(f"RDD (id={self.id}, name='{self.name or 'Unnamed'}'): Marked for unpersistence. Cached data will be removed from memory/disk.")
            self._is_cached = False
            self._cached_data_snapshot = None # Simulate clearing cache
            self._storage_level = "NONE"
        else:
            print(f"RDD (id={self.id}, name='{self.name or 'Unnamed'}'): Was not marked for caching/persistence.")
        return self

    def count(self, action_id=""):
        # Simulates an action. If RDD is marked for caching and this is the first action,
        # data is computed, "cached", and lineage might be truncated for this RDD.
        print(f"RDD (id={self.id}, name='{self.name or 'Unnamed'}'): Applying count action {action_id}.")

        if self._is_cached and self._cached_data_snapshot is not None:
            print(f"  Count for RDD {self.id} (name='{self.name}') using its ALREADY CACHED data ({self._storage_level}).")
            return len(self._cached_data_snapshot)

        # Simulate computation (and potential caching if marked)
        print(f"  Computing data for RDD {self.id} (name='{self.name}')...")
        # In real Spark, this would involve tasks processing partitions.
        # If any parent RDDs were cached and their cache was populated, Spark would use them.
        # For this mock, we just use self.data which was transformed from parent.

        computed_data_count = len(self.data) # This is the result of transformations from parents

        if self._is_cached and self._cached_data_snapshot is None: # Marked for caching, but not yet cached
            print(f"  Caching RDD {self.id} (name='{self.name}') now (StorageLevel: {self._storage_level})...")
            self._cached_data_snapshot = list(self.data) # Simulate storing the computed data
            # In real Spark, lineage for this RDD might be simplified or truncated if reliably cached.
            # self.lineage_graph = [f"Source: Cached data for RDD {self.id} at {self._storage_level}"]
            print(f"  RDD {self.id} (name='{self.name}') is now cached. Snapshot has {len(self._cached_data_snapshot)} items.")
        elif not self._is_cached:
            print(f"  RDD {self.id} (name='{self.name}') is NOT cached. Data computed via lineage:")
            for step in self.lineage_graph: print(f"    {step}")

        return computed_data_count

    def isCached(self): # In PySpark, it's `is_cached`
        return self._is_cached and self._cached_data_snapshot is not None # More accurate simulation

# Example Usage:
if __name__ == "__main__":
    print("Starting conceptual Spark caching example...")
    sc = SparkContext(appName="CachingDemo", master="local[*]")

    # 1. Create an RDD from a source (e.g., textFile)
    rdd1 = sc.textFile("data/my_log_data.txt").setName("BaseLogs")

    # 2. Perform some transformations
    def parse_log(line): return line.lower().split(" ")
    rdd2 = rdd1.map(parse_log).setName("ParsedLogs")

    def filter_errors(log_parts): return "error" in log_parts
    rdd3_errors = rdd2.filter(filter_errors).setName("ErrorLogs")

    # At this point, rdd3_errors is defined but not computed or cached.
    # If we call an action on rdd3_errors, it will compute rdd1 -> rdd2 -> rdd3_errors.

    # --- Scenario: Using an RDD multiple times WITHOUT caching ---
    print("--- Without Caching (Multiple Actions) ---")
    print(f"Action 1: Counting errors. RDD '{rdd3_errors.name}' isCached: {rdd3_errors.isCached()}")
    count1 = rdd3_errors.count("(Action 1)") # Computes rdd1->rdd2->rdd3_errors
    print(f"Result of Action 1 (count errors): {count1}")

    # If we perform another action on rdd3_errors, it will recompute rdd1->rdd2->rdd3_errors again.
    def extract_error_codes(log_parts): return [part for part in log_parts if "code:" in part]
    rdd4_error_codes = rdd3_errors.map(extract_error_codes).setName("ErrorCodes")
    print(f"Action 2: Counting error codes (derived from '{rdd3_errors.name}'). RDD '{rdd3_errors.name}' isCached: {rdd3_errors.isCached()}")
    count2 = rdd4_error_codes.count("(Action 2)") # Recomputes rdd1->rdd2->rdd3_errors, then rdd3_errors->rdd4_error_codes
    print(f"Result of Action 2 (count error codes): {count2}")


    # --- Scenario: Using an RDD multiple times WITH caching ---
    print("--- With Caching (Multiple Actions on Cached RDD) ---")
    # Let's redefine rdd3_errors and cache it.
    rdd1_c = sc.textFile("data/my_log_data_cached.txt").setName("BaseLogsCached") # Fresh RDD
    rdd2_c = rdd1_c.map(parse_log).setName("ParsedLogsCached")
    rdd3_errors_c = rdd2_c.filter(filter_errors).setName("ErrorLogsCached")

    # Mark rdd3_errors_c for caching
    rdd3_errors_c.cache() # or rdd3_errors_c.persist(StorageLevel.MEMORY_AND_DISK)
    print(f"RDD '{rdd3_errors_c.name}' marked for caching. isCached (after marking but before action): {rdd3_errors_c.isCached()}") # False in real Spark, true in our mock due to eager flag

    # First action on rdd3_errors_c: This will compute rdd1_c -> rdd2_c -> rdd3_errors_c AND store rdd3_errors_c in cache.
    print(f"Action 3: Counting errors on CACHED candidate. RDD '{rdd3_errors_c.name}' current isCached state: {rdd3_errors_c.isCached()}")
    count3 = rdd3_errors_c.count("(Action 3 - Cache Population)")
    print(f"Result of Action 3 (count errors, populates cache): {count3}")
    print(f"RDD '{rdd3_errors_c.name}' isCached (after action): {rdd3_errors_c.isCached()}") # Should be true

    # Second action involving rdd3_errors_c.
    # Spark should use the cached version of rdd3_errors_c instead of recomputing from rdd1_c.
    rdd4_error_codes_c = rdd3_errors_c.map(extract_error_codes).setName("ErrorCodesCached")
    print(f"Action 4: Counting error codes (derived from CACHED '{rdd3_errors_c.name}'). RDD '{rdd3_errors_c.name}' isCached: {rdd3_errors_c.isCached()}")
    count4 = rdd4_error_codes_c.count("(Action 4 - Uses Cache)")
    print(f"Result of Action 4 (count error codes, uses cache for base): {count4}")
    # Note: rdd4_error_codes_c itself is NOT automatically cached unless explicitly told. Only rdd3_errors_c is.

    # When done with the cached RDD, it's good practice to unpersist it.
    rdd3_errors_c.unpersist()
    print(f"RDD '{rdd3_errors_c.name}' after unpersist. isCached: {rdd3_errors_c.isCached()}")

    print("Conceptual Spark caching example finished.")
    print("Key takeaway: Cache RDDs/DataFrames that are expensive to compute and are used multiple times.")
