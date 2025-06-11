# Simulates window operations in Apache Spark Streaming.
# Note: This is pseudocode. Actual Spark Streaming setup is more involved.

import time
from collections import deque

class StreamingContext:
    def __init__(self, appName, master, batchDuration):
        self.appName = appName
        self.master = master
        self.batchDuration = batchDuration # in seconds
        print(f"StreamingContext initialized for '{appName}' with batch duration {batchDuration}s.")

    def socketTextStream(self, hostname, port):
        print(f"Simulating DStream from socket {hostname}:{port}.")
        # In a real scenario, this returns a DStream.
        # For pseudocode, we'll have a mock DStream that can generate data.
        return MockDStream(self, source_info=f"socketTextStream({hostname},{port})")

    def start(self):
        print("StreamingContext starting...")
        # This would typically start the receiver and processing loop.
        pass

    def awaitTermination(self, duration_seconds=10):
        print(f"StreamingContext awaiting termination (simulated for {duration_seconds}s)...")
        time.sleep(duration_seconds) # Simulate running for a while
        print("StreamingContext terminated (simulated).")

    def stop(self):
        print("StreamingContext stopped.")


class MockDStream:
    def __init__(self, ssc, source_info="mock_source", initial_data=None):
        self.ssc = ssc
        self.source_info = source_info
        self.lineage = [f"Source: {source_info}"]
        # Store data conceptually as a sequence of batches.
        # Each element in self.batches is a list representing data in one batch interval.
        self.batches = deque()
        if initial_data: # For pre-populating, mostly for testing transforms
            self.batches.append(list(initial_data))

    def _add_transform_lineage(self, transform_name, parent_stream_info):
        self.lineage.append(f"Transform: {transform_name} from {parent_stream_info}")

    def map(self, func):
        print(f"DStream: Applying 'map' using {func.__name__ if hasattr(func, '__name__') else 'lambda'}.")
        # Returns a new DStream. For simplicity, we'll just modify a conceptual "current batch"
        # In reality, it defines how future batches are processed.
        # This mock won't actually process live data, but shows the setup.

        # Create a new DStream that will apply this map to its incoming data
        new_dstream = MockDStream(self.ssc, source_info=f"mapped from {self.source_info}")
        new_dstream._add_transform_lineage(f"map({func.__name__})", self.source_info)
        # For simulation: if there's data, apply to it to show effect
        if self.batches and self.batches[-1]:
            new_dstream.batches.append([func(x) for x in self.batches[-1]])
        return new_dstream

    def reduceByKeyAndWindow(self, reduceFunc, invReduceFunc, windowDuration, slideDuration):
        print(f"DStream: Applying 'reduceByKeyAndWindow'.")
        print(f"  Reduce Func: {reduceFunc.__name__ if hasattr(reduceFunc, '__name__') else 'lambda'}")
        print(f"  Inverse Reduce Func (optional): {invReduceFunc.__name__ if hasattr(invReduceFunc, '__name__') else 'lambda' if invReduceFunc else 'None'}")
        print(f"  Window Duration: {windowDuration}s, Slide Duration: {slideDuration}s")

        if windowDuration % self.ssc.batchDuration != 0 or slideDuration % self.ssc.batchDuration != 0:
            print("ERROR: Window and slide durations must be multiples of batch duration.")
            return None # Or raise error

        # This returns a new DStream of (key, aggregated_value) pairs.
        # The actual windowing logic is complex, involving maintaining state across batches.
        windowed_dstream = MockDStream(self.ssc, source_info=f"windowed from {self.source_info}")
        windowed_dstream._add_transform_lineage(f"reduceByKeyAndWindow({windowDuration}s, {slideDuration}s)", self.source_info)

        # Simulate processing if data exists (conceptual)
        # This requires having multiple batches to form a window.
        # Our simple mock will just show the setup.
        print("  (Windowed DStream created. Actual data processing over windows is stateful and continuous.)")
        return windowed_dstream

    def pprint(self, num=10):
        # In real Spark, pprint prints the first 'num' elements of each RDD in this DStream.
        # For simulation, if we have some data in the "last" batch, print it.
        print(f"DStream.pprint (first {num} elements of last conceptual batch):")
        if self.batches and self.batches[-1]:
            for item in self.batches[-1][:num]:
                print(item)
            if len(self.batches[-1]) > num:
                print("...")
        else:
            print("(No data in last conceptual batch for pprint)")

    # Simulate receiving data for a few batches
    def _receive_data_batch(self, new_batch_data):
        print(f"DStream '{self.source_info}': Receiving new batch of data: {new_batch_data[:3]}...")
        self.batches.append(list(new_batch_data))
        if len(self.batches) > 100: # Keep only last 100 batches to avoid memory issues in mock
            self.batches.popleft()


# Example Usage:
if __name__ == "__main__":
    print("Starting conceptual Spark Streaming window operations example...")

    # 1. Create a StreamingContext (e.g., with a 2-second batch interval)
    # In real Spark: from pyspark.streaming import StreamingContext
    # ssc = StreamingContext(sparkContext, 2)
    ssc = StreamingContext(appName="WindowOpsDemo", master="local[2]", batchDuration=2)

    # 2. Define an input DStream (e.g., from a socket, Kafka)
    # Each item could be like: "user_id,action,timestamp" e.g., "userA,click,1678886400"
    # For simplicity, let's assume we get tuples of (action_type, 1)
    # lines = ssc.socketTextStream("localhost", 9999)
    # actions = lines.map(lambda line: (line.split(",")[1], 1)) # e.g., ("click", 1)

    # Let's use our MockDStream directly for this example.
    # We'll manually feed it batches.
    raw_events_dstream = MockDStream(ssc, source_info="simulated_events")

    # Simulate mapping raw text to (event_type, 1) pairs
    # e.g. "userA,login,ts" -> ("login", 1)
    #      "userB,click,ts" -> ("click", 1)
    def parse_event(event_string):
        parts = event_string.split(",")
        if len(parts) >= 2:
            return (parts[1], 1) # (event_type, 1)
        return ("unknown", 1)

    event_counts_dstream = raw_events_dstream.map(parse_event)
    event_counts_dstream.source_info = "parsed_event_counts" # Update for clarity

    # 3. Apply a Window Operation
    # Scenario: Calculate total counts of each event type over the last 10 seconds,
    # updating every 4 seconds.
    # Batch interval = 2s
    # Window duration = 10s (must be multiple of batch interval: 10s = 5 batches)
    # Slide duration = 4s (must be multiple of batch interval: 4s = 2 batches)

    window_duration_seconds = 10
    slide_duration_seconds = 4

    # Define reduce functions for reduceByKeyAndWindow
    # Add new data into the window
    add_func = lambda current_sum, new_value: current_sum + new_value
    # Subtract old data that is sliding out of the window (inverse of add_func)
    # This inverse function is crucial for efficiency in Spark; without it, Spark recomputes
    # the whole window every time.
    subtract_func = lambda current_sum, old_value: current_sum - old_value

    # Apply the window operation
    # This DStream will contain (event_type, count_in_window)
    windowed_event_counts = event_counts_dstream.reduceByKeyAndWindow(
        add_func,
        subtract_func, # Using inverse function for efficiency
        window_duration_seconds,
        slide_duration_seconds
    )

    if windowed_event_counts: # Check if creation was successful
        windowed_event_counts.pprint() # Setup pprint for the windowed stream

    # 4. Start the context and simulate data arrival
    ssc.start()

    print("--- Simulating Data Ingestion and Window Processing ---")
    # Simulate receiving data over several batch intervals.
    # Remember batch duration is 2s. Window is 10s, slides every 4s.
    # Time: 0s (Batch 1 starts)
    raw_events_dstream._receive_data_batch(["uA,click,t1", "uB,login,t1", "uA,click,t1"])
    # Conceptual: event_counts_dstream for Batch 1: [("click",1), ("login",1), ("click",1)]
    # Windowed stream (10s window, 4s slide):
    #   - At T=4s (after 2 batches), first window computation occurs. Window: B1, B2.
    #   - At T=8s (after 4 batches), next window. Window: B3, B4. (Data from B1,B2 might slide out)
    #   Our pprint on windowed_event_counts is just a setup, it doesn't show live results in this mock.
    #   A real pprint would show output every slideDuration.

    # Time: 2s (Batch 2 starts)
    raw_events_dstream._receive_data_batch(["uC,view,t2", "uA,click,t2"])
    # Conceptual: event_counts_dstream for Batch 2: [("view",1), ("click",1)]

    # Time: 4s (Batch 3 starts) -> First slide for a 4s slide duration
    # Window at this point (conceptually, for a window ending now if it started at T= -6s for a 10s window):
    # If window started at T=0, first computation is after 10s.
    # If using reduceByKeyAndWindow, it computes on slide intervals.
    # After 4s (2 batches), the window (10s) isn't full yet.
    # The first result of reduceByKeyAndWindow appears after the first window is full or partially full depending on setup.
    # Typically, the first window output is after `windowDuration`.
    # However, `slideDuration` controls how often results are computed.

    print("(Simulating a few batches of data arrival...)")
    # Batch 3 (T=4s)
    raw_events_dstream._receive_data_batch(["uD,logout,t3", "uB,click,t3", "uA,view,t3"])
    # Batch 4 (T=6s)
    raw_events_dstream._receive_data_batch(["uA,click,t4", "uC,login,t4"])
    # Batch 5 (T=8s) -> Window potentially [B1,B2,B3,B4,B5] if it started at T=0s.
    # Output would be generated by windowed_event_counts.
    raw_events_dstream._receive_data_batch(["uE,click,t5", "uD,view,t5"])

    # Batch 6 (T=10s)
    raw_events_dstream._receive_data_batch(["uA,logout,t6"])
    # Window at T=12s (slide from T=8s) would conceptually cover batches [B3,B4,B5,B6,B7] (if B7 exists)
    # Data from B1, B2 would have slid out if the inverse function is used correctly.

    print("(Conceptual: At each slide interval, 'windowed_event_counts' would emit the aggregated counts for the current window.)")
    print("(In a real app, windowed_event_counts.pprint() would show results periodically.)")

    # 5. Await termination
    ssc.awaitTermination(duration_seconds=3) # Simulate running for a short while

    # 6. Stop the context
    ssc.stop()

    print("Conceptual Spark Streaming window example finished.")
    print("Key: Window operations aggregate data over sliding time windows.")
    print("reduceByKeyAndWindow with an inverse function is efficient for this.")
