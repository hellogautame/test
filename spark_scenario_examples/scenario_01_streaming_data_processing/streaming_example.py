# Simulates basic Spark Streaming components for conceptual understanding.
# Note: This is pseudocode and requires a Spark environment to run.

class StreamingContext:
    def __init__(self, appName, master, batchDuration):
        self.appName = appName
        self.master = master
        self.batchDuration = batchDuration
        print(f"StreamingContext initialized for app '{appName}' on '{master}' with batch duration {batchDuration}s.")

    def socketTextStream(self, hostname, port):
        print(f"Simulating connection to socket stream at {hostname}:{port}")
        # In a real scenario, this would return a DStream representing data from the socket.
        # For pseudocode, let's imagine it returns a list of strings per batch interval.
        return MockDStream(["log_line_1", "error_line_2", "log_line_3", "end_of_batch"])

    def awaitTermination(self):
        print("StreamingContext is awaiting termination...")
        # In real Spark, this blocks until the context is stopped.
        import time
        try:
            while True:
                time.sleep(5) # Simulate ongoing processing
                print("Simulated batch processed.")
        except KeyboardInterrupt:
            print("Termination signal received.")

    def start(self):
        print("StreamingContext started.")
        # Actual processing loop would be managed by Spark.

    def stop(self):
        print("StreamingContext stopped.")


class MockDStream:
    def __init__(self, data):
        self.data = data # Represents a micro-batch of data
        print(f"MockDStream created with data: {self.data}")

    def map(self, func):
        print("Applying map transformation...")
        # Simulate applying a map function to each element in the DStream
        transformed_data = [func(x) for x in self.data]
        return MockDStream(transformed_data)

    def filter(self, func):
        print("Applying filter transformation...")
        # Simulate applying a filter function
        filtered_data = [x for x in self.data if func(x)]
        return MockDStream(filtered_data)

    def reduceByKey(self, func):
        print("Applying reduceByKey transformation (conceptual)...")
        # This is more complex. For DStreams of (K, V) pairs.
        # Let's assume data is like [('error', 1), ('log', 1), ('error', 1)]
        # and func is lambda a, b: a + b
        # Output would be like [('error', 2), ('log', 1)]
        # This is a simplified representation.
        if not self.data:
            return MockDStream([])
        if not isinstance(self.data[0], tuple) or len(self.data[0]) != 2:
            print("reduceByKey expects a DStream of (key, value) pairs.")
            return MockDStream(self.data) # No change if data not in K,V format

        counts = {}
        for key, value in self.data:
            counts[key] = func(counts.get(key, 0), value) # Assuming 0 is identity for count
        return MockDStream(list(counts.items()))


    def foreachRDD(self, func):
        print("Applying foreachRDD action...")
        # Simulate applying a function to each RDD in the DStream
        # In this mock, we just apply it to the current batch of data
        func(self.data) # Pass the list of items as if it's an RDD
        return None # foreachRDD is an output operation, returns nothing

    def pprint(self):
        print("DStream content (first few elements):")
        for item in self.data[:5]: # Print first 5 for brevity
            print(item)
        if len(self.data) > 5:
            print("...")


# Example Usage:
if __name__ == "__main__":
    print("Starting conceptual Spark Streaming example...")

    # 1. Create a Streaming Context
    # In real Spark: from pyspark.streaming import StreamingContext
    # ssc = StreamingContext(sparkContext, 1) # 1 second batch interval
    ssc = StreamingContext(appName="RealTimeApp", master="local[2]", batchDuration=1)

    # 2. Define Input Data Stream (e.g., from a socket stream, Kafka, etc.)
    # For this example, we'll simulate a socket stream.
    # lines = ssc.socketTextStream("localhost", 9999)
    lines_dstream = ssc.socketTextStream("localhost", 9999)
    lines_dstream.pprint()

    # 3. Process the Data using DStream transformations
    # Example: Count words in each batch
    words_dstream = lines_dstream.map(lambda line: line.lower()) # To lowercase
    words_dstream = words_dstream.map(lambda line: tuple(line.split(" "))) # Split into words (conceptual)
                                                                      # For reduceByKey, we need (key, value) pairs
                                                                      # Let's make a simple word count: (word, 1)
    # A more realistic word count would use flatMap then map
    # words = lines.flatMap(lambda line: line.split(" "))
    # pairs = words.map(lambda word: (word, 1))
    # wordCounts = pairs.reduceByKey(lambda x, y: x + y)

    # Let's simulate counting occurrences of 'error' vs 'log'
    # Assume lines are "error: details" or "log: details"
    typed_lines = lines_dstream.map(lambda line: (line.split("_")[0], 1) if "_" in line else ("unknown", 1))
    typed_lines.pprint()

    line_counts = typed_lines.reduceByKey(lambda a, b: a + b)
    line_counts.pprint()

    # 4. Output Operation (e.g., print to console, save to file)
    # wordCounts.pprint() # Print first 10 elements of each RDD generated in this DStream

    # Using foreachRDD to perform an action on each RDD
    def process_rdd(rdd_data):
        if rdd_data: # rdd_data is just our list in this mock
            print(f"Processing RDD batch: {rdd_data[:3]}...") # Print first 3 elements
            # In real Spark, you might save to a database, etc.
            # For example: rdd.saveAsTextFile("output_path")

    line_counts.foreachRDD(process_rdd)


    # 5. Start the Context
    ssc.start()
    print("Stream processing initiated (simulated). Press Ctrl+C to stop.")

    # 6. Await Termination
    try:
        ssc.awaitTermination() # Wait for the computation to terminate (manually or by error)
    except KeyboardInterrupt:
        print("Stopping application...")
    finally:
        ssc.stop()
        print("Application stopped.")
