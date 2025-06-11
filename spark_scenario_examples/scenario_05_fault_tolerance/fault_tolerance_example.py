# Simulates Spark fault tolerance mechanisms like RDD lineage and checkpointing.
# Note: This is pseudocode. Actual fault tolerance is managed by Spark runtime.

class SparkContext:
    def __init__(self, appName, master):
        self.appName = appName
        self.master = master
        self._checkpoint_dir = None
        print(f"SparkContext initialized for app '{appName}' on '{master}'.")

    def setCheckpointDir(self, path):
        print(f"SparkContext: Setting checkpoint directory to '{path}'.")
        self._checkpoint_dir = path
        # In real Spark, this path should be a reliable distributed file system (e.g., HDFS).

    def textFile(self, path, minPartitions=2):
        print(f"Reading text file from '{path}' into {minPartitions} partitions.")
        # Each RDD keeps track of its parent RDDs and the transformation applied.
        # This forms the lineage graph.
        data = [f"Line {i} from {path} - original" for i in range(10)] # Sample data
        rdd = MockRDD(data, self, num_partitions=minPartitions, source_info=f"textFile('{path}')")
        rdd.lineage = [f"Source: textFile('{path}')"]
        return rdd

class MockRDD:
    def __init__(self, data, spark_context, num_partitions, source_info="parallelized"):
        self.data = data # Conceptually, data is distributed across partitions
        self.spark_context = spark_context
        self._num_partitions = num_partitions
        self.name = None
        self.lineage = [f"Source: {source_info}"] # Simplified lineage tracking
        self._is_checkpointed = False
        self._checkpoint_data_snapshot = None # To simulate data at checkpoint

        # Simulate that each RDD has a unique ID for lineage visualization
        import uuid
        self.id = str(uuid.uuid4())[:8]
        print(f"MockRDD (id={self.id}) created with {len(data)} elements, {num_partitions} partitions. Lineage starts with: {self.lineage[0]}")

    def _add_to_lineage(self, transformation_info, parent_rdd_ids):
        self.lineage.append(f"Transformation: {transformation_info} from RDD(s) {parent_rdd_ids}")

    def setName(self, name):
        self.name = name
        print(f"RDD (id={self.id}): Named '{name}'.")
        return self

    def map(self, func, transformation_name="map"):
        # When a transformation occurs, a new RDD is formed with a reference to its parent (this RDD).
        print(f"RDD (id={self.id}): Applying '{transformation_name}' transformation.")
        transformed_data = [func(x) for x in self.data]
        new_rdd = MockRDD(transformed_data, self.spark_context, self._num_partitions, source_info=f"from RDD {self.id}")
        new_rdd.lineage = list(self.lineage) # Copy parent lineage
        new_rdd._add_to_lineage(f"{transformation_name}({func.__name__ if hasattr(func, '__name__') else 'lambda'})", [self.id])
        new_rdd.name = (self.name + "_" if self.name else "") + transformation_name
        return new_rdd

    def filter(self, func):
        return self.map(func, transformation_name="filter") # Simplified, real filter is different

    def checkpoint(self):
        if not self.spark_context._checkpoint_dir:
            print(f"RDD (id={self.id}): Checkpoint directory not set. Cannot checkpoint.")
            return

        print(f"RDD (id={self.id}): Marked for checkpointing. Will be saved to '{self.spark_context._checkpoint_dir}' upon action.")
        # In real Spark, the RDD is saved to the checkpoint directory when an action is called.
        # The lineage before this RDD is then truncated.
        self._is_checkpointed = True
        # For simulation, let's imagine the data is snapshotted here.
        # In a real scenario, this happens upon an action.
        self._checkpoint_data_snapshot = list(self.data)
        print(f"  (Simulated: data snapshot taken for RDD {self.id})")
        # Crucially, after checkpointing, the lineage is truncated for this RDD.
        # It becomes as if this RDD was read from the checkpoint directory.
        self.lineage = [f"Source: Checkpointed data from '{self.spark_context._checkpoint_dir}/rdd_{self.id}'"]
        print(f"  (Simulated: Lineage for RDD {self.id} truncated and now points to checkpoint location)")


    def count(self):
        print(f"RDD (id={self.id}, name='{self.name or 'Unnamed'}'): Applying count action.")
        # If a partition of this RDD was "lost", Spark would recompute it using its lineage.
        # If the RDD or one of its ancestors was checkpointed, recomputation starts from the checkpoint.
        if self._is_checkpointed and self._checkpoint_data_snapshot is not None:
            print(f"  (Simulated: RDD {self.id} is checkpointed. Data would be read from checkpoint if a partition was lost.)")
            # Here, we'd use self._checkpoint_data_snapshot for recovery in a more complex simulation.
            return len(self._checkpoint_data_snapshot)
        else:
            print(f"  (Simulated: RDD {self.id} not checkpointed or no action yet. Lineage would be used for recovery of lost partitions.)")
            print(f"  Full lineage for RDD {self.id}:")
            for item in self.lineage:
                print(f"    - {item}")
            return len(self.data)

    def getNumPartitions(self):
        return self._num_partitions

    def isCheckpointed(self):
        return self._is_checkpointed

    def collect(self):
        print(f"RDD (id={self.id}, name='{self.name or 'Unnamed'}'): Applying collect action.")
        self.count() # Simulate pre-computation steps and lineage display for demonstration
        if self._is_checkpointed and self._checkpoint_data_snapshot is not None:
            return list(self._checkpoint_data_snapshot) # Return the "persisted" data
        return list(self.data)


# Example Usage:
if __name__ == "__main__":
    print("Starting conceptual Spark fault tolerance example...")

    # Initialize SparkContext
    sc = SparkContext(appName="FaultToleranceDemo", master="local[*]")

    # --- 1. RDD Lineage ---
    print("--- 1. RDD Lineage (DAG - Directed Acyclic Graph) ---")
    # Spark RDDs are immutable. Transformations create new RDDs, forming a lineage graph.
    # If a partition of an RDD is lost (e.g., due to executor failure), Spark can recompute
    # that partition using the lineage information from the original data source.

    rdd1 = sc.textFile("data/input.txt").setName("SourceRDD")

    def map_func_1(line): return line.upper()
    rdd2 = rdd1.map(map_func_1).setName("UppercaseRDD")

    def filter_func_1(line): return "SPARK" in line
    rdd3 = rdd2.filter(filter_func_1).setName("FilteredSparkRDD")

    # Trigger an action to see conceptual lineage usage
    print(f"Calculating count for RDD: {rdd3.name} (id={rdd3.id})")
    count_result = rdd3.count() # This action would trigger recomputation if data was lost.
    print(f"Count for '{rdd3.name}': {count_result}")

    print(f"Simulated lineage for '{rdd3.name} (id={rdd3.id})':")
    for i, step in enumerate(rdd3.lineage):
        print(f"  Step {i}: {step}")

    # --- 2. Checkpointing ---
    print("--- 2. Checkpointing ---")
    # Checkpointing saves an RDD's data to a reliable distributed file system (e.g., HDFS).
    # This truncates the RDD's lineage graph, which is useful for RDDs with long lineages
    # to prevent stack overflow errors and to speed up recovery if failures occur.

    # Set checkpoint directory (should be HDFS or similar in a real cluster)
    sc.setCheckpointDir("hdfs://namenode/spark_checkpoints") # Conceptual path
    # For local mode simulation, you might use a local path like "/tmp/spark_checkpoints"
    # sc.setCheckpointDir("/tmp/spark_checkpoints_sim")

    # Let's say rdd3 has a very long lineage or is critical and expensive to recompute.
    # We decide to checkpoint it.
    print(f"Before checkpointing '{rdd3.name}', isCheckpointed: {rdd3.isCheckpointed()}")
    rdd3.checkpoint() # Mark rdd3 for checkpointing
    print(f"'{rdd3.name}' marked for checkpointing. isCheckpointed flag: {rdd3.isCheckpointed()} (but not yet executed)")

    # Checkpointing is performed when an action is executed on the RDD.
    print(f"Performing an action (collect) on '{rdd3.name}' to trigger actual checkpointing...")
    collected_data = rdd3.collect() # This action triggers the checkpointing process.
                                  # Our mock RDD.checkpoint() does this eagerly for simulation.
    print(f"Collected data from '{rdd3.name}' (first 3): {collected_data[:3]}")
    print(f"After action, '{rdd3.name}' isCheckpointed: {rdd3.isCheckpointed()} (mock RDD updated its state)")

    print(f"Simulated lineage for '{rdd3.name}' (id={rdd3.id}) AFTER checkpointing:")
    for i, step in enumerate(rdd3.lineage): # Lineage should now be short
        print(f"  Step {i}: {step}")

    # Now, if a partition of rdd3 (or an RDD derived from it) is lost,
    # Spark can recover it from the checkpointed data instead of recomputing the entire lineage.
    rdd4 = rdd3.map(lambda x: x + " - ProcessedAfterCheckpoint").setName("PostCheckpointRDD")
    print(f"Calculating count for RDD: {rdd4.name} (id={rdd4.id})")
    count_rdd4 = rdd4.count()
    print(f"Count for '{rdd4.name}': {count_rdd4}")
    print(f"Simulated lineage for '{rdd4.name}' (id={rdd4.id}):") # Should start from rdd3's checkpoint
    for i, step in enumerate(rdd4.lineage):
        print(f"  Step {i}: {step}")

    print("Conceptual Spark fault tolerance example finished.")
    print("Key takeaways: RDDs track lineage for recomputation. Checkpointing truncates lineage for long chains.")
