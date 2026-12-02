# 9. Streaming data

!!! abstract "What you will learn"
    - The difference between batch processing and stream processing.
    - Event time and processing time, windows and watermarks.
    - What a message broker like Apache Kafka does.
    - How to build streaming jobs with Spark Structured Streaming.
    - Clever algorithms ("sketches") that summarise endless data in a small amount of memory.

## 9.1 Why streaming?

Some data loses its value quickly. A fraudulent mobile money transfer must be stopped **before** the money leaves the account, not discovered the next morning. A sensor saying a water tank is empty matters now.

**Streaming** systems process data continuously, as it arrives, and give results within seconds or less.

| | Batch | Streaming |
|---|---|---|
| Input | A fixed amount: a file, a table | Never-ending: events keep arriving |
| How fast results come | Minutes to hours | Milliseconds to seconds |
| Typical question | "Total sales last month" | "Alert me if a PIN is entered wrongly 5 times in 2 minutes" |
| Tools | Spark, Dask, DuckDB | Kafka, Spark Structured Streaming, Apache Flink |

## 9.2 The key ideas

### Event time and processing time

Every event has two times:

- **Event time:** when it actually happened. This is the timestamp written inside the record.
- **Processing time:** when our system received it.

These can be very different. Imagine a mobile money agent in a village with poor network coverage. Their phone records payments offline and uploads them an hour later, when the signal returns. If we counted payments by processing time, we would put them in the wrong hour.

So streaming analysis must use **event time**, and must cope with events that arrive **late** or **out of order**.

### Windows

To summarise a never-ending stream, we cut time into windows.

```mermaid
gantt
    dateFormat HH:mm
    axisFormat %H:%M
    section Tumbling, 10 min
    W1 :00:00, 10m
    W2 :00:10, 10m
    W3 :00:20, 10m
    section Sliding, 10 min every 5 min
    S1 :00:00, 10m
    S2 :00:05, 10m
    S3 :00:10, 10m
```

| Window type | How it works | Example |
|---|---|---|
| Tumbling | Fixed size, no overlap. Each event belongs to exactly one window | Payments per 5 minutes |
| Sliding | Fixed size, overlapping. A new window starts every few minutes | A 10-minute count, updated every minute |
| Session | Ends after a period of inactivity | A browsing session ends after 30 minutes with no clicks |

### Watermarks

Here is a problem. We are counting payments in the window 10:00 to 10:10. It is now 10:15. Is the window finished, or could more late events still arrive? If we wait forever, we keep every window in memory forever, and memory eventually runs out.

A **watermark** solves this by setting a rule: "I accept events up to X minutes late. Anything later is ignored."

\[
\text{watermark} = \text{latest event time seen so far} - \text{allowed lateness}
\]

**Example:** we allow 30 minutes of lateness. The latest event we have seen happened at 11:00. The watermark is therefore 10:30. Any window that ended before 10:30 is now final: Spark can output its result and free its memory. An event stamped 10:20 that arrives now is too late and is dropped.

Choosing the lateness is a trade-off: a longer wait gives more complete results, but they arrive later and need more memory.

### Delivery guarantees

What happens when a machine fails in the middle of processing?

- **At most once:** some events may be lost.
- **At least once:** no events are lost, but some may be counted twice.
- **Exactly once:** each event affects the result exactly once. Spark can achieve this when the source can be replayed (like Kafka), progress is saved in a checkpoint, and the output can be written safely.

## 9.3 Message brokers: Apache Kafka

```mermaid
flowchart LR
    P1[Producers:<br/>apps, sensors, USSD gateway] --> T[(Kafka topic<br/>partition 0, partition 1, partition 2)]
    T --> C1[Consumer group A:<br/>fraud detection]
    T --> C2[Consumer group B:<br/>archive to the data lake]
```

Kafka is like a very large, very reliable logbook that many people can write to and read from at the same time.

- **Producers** write messages to a **topic** (for example "momo-transactions").
- A topic is split into **partitions** so many machines can share the load.
- Each message gets a number called an **offset**, its position in the logbook.
- **Consumers** read at their own speed. Because messages are kept for a while, a consumer can go back and re-read from any offset.

This design means producers and consumers do not need to know about each other, and data can always be replayed after a failure.

For the lab, the `labs/docker-compose.yml` file includes an optional Kafka service. From Python, you can use the `confluent-kafka` library.

```python
# A producer that sends fake mobile money transactions to Kafka
# pip install confluent-kafka
from confluent_kafka import Producer
import json
import random
import time

producer = Producer({"bootstrap.servers": "localhost:9092"})   # where Kafka is running

districts = ["Gasabo", "Huye", "Musanze", "Rubavu"]
for i in range(1000):
    event = {
        "txn_id": i,
        "district": random.choice(districts),
        "amount": round(random.lognormvariate(8, 1)),   # amounts in RWF, mostly small, a few large
        "ts": time.time(),                              # event time, in seconds
    }
    producer.produce("momo-txns", json.dumps(event).encode())   # send to topic "momo-txns"
    time.sleep(0.01)                                             # about 100 events per second

producer.flush()     # make sure every message has been sent before the program ends
```

**About `lognormvariate`:** real payment amounts are not evenly spread. Most are small and a few are very large. A log-normal distribution imitates this shape.

## 9.4 Spark Structured Streaming

Spark's idea is simple and elegant: **treat a stream as a table that keeps growing.** New events are new rows added at the bottom. You write the same DataFrame code as for batch data, and Spark runs it again and again on the new rows. By default, it processes new data in small groups called **micro-batches**.

```mermaid
flowchart LR
    S[Source: Kafka, files,<br/>socket, rate] --> Q[Streaming DataFrame<br/>same code as batch] --> K[Sink: console, files,<br/>Kafka, Delta, foreachBatch]
    Q --- ST[(State and checkpoint)]
```

### A first stream with the built-in `rate` source

The `rate` source generates fake rows for testing. Each row has a `timestamp` and an increasing `value`.

```python
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.master("local[*]").appName("stream").getOrCreate()

# 50 new rows per second, each with columns (timestamp, value)
stream = spark.readStream.format("rate").option("rowsPerSecond", 50).load()

districts = F.array(*[F.lit(d) for d in ["Gasabo", "Huye", "Musanze", "Rubavu"]])

counts = (
    stream
    # Give each row a district: value 0 -> Gasabo, 1 -> Huye, 2 -> Musanze, 3 -> Rubavu, 4 -> Gasabo ...
    .withColumn("district", F.element_at(districts, (F.col("value") % 4 + 1).cast("int")))
    .withWatermark("timestamp", "30 seconds")                 # accept events up to 30 s late
    .groupBy(F.window("timestamp", "10 seconds"), "district") # 10-second tumbling windows
    .count()
)

query = (
    counts.writeStream
    .outputMode("update")                       # print only the windows that changed
    .format("console")                          # print to the screen
    .option("truncate", False)
    .trigger(processingTime="5 seconds")        # run a micro-batch every 5 seconds
    .start()
)

query.awaitTermination(60)    # let it run for 60 seconds
query.stop()
```

**What you will see:** every 5 seconds, a small table of counts per district per 10-second window. Notice that the code between `readStream` and `writeStream` is ordinary DataFrame code. Only the start and the end are different.

### Output modes

| Mode | What is written at each trigger | Use it with |
|---|---|---|
| `append` | Only rows that will never change again (finished windows, after the watermark) | Files, Delta tables |
| `update` | Rows that changed since the last trigger | Console, dashboards, databases that support updates |
| `complete` | The whole result table, every time | Small results only |

### Reading from Kafka

```python
raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "momo-txns")          # the topic to read
    .option("startingOffsets", "latest")       # start with new messages only
    .load()
)
# Spark needs the Kafka connector package to run this:
#   --packages org.apache.spark:spark-sql-kafka-0-10_2.13:<your-spark-version>

# Kafka gives raw bytes in a column called "value". Turn them into columns:
schema = "txn_id long, district string, amount double, ts double"
txns = (
    raw.select(F.from_json(F.col("value").cast("string"), schema).alias("j"))
       .select("j.*")                                         # unpack the JSON fields
       .withColumn("event_time", F.col("ts").cast("timestamp"))
)

# Alert when a district moves more than 5 million RWF in one minute
alerts = (
    txns.withWatermark("event_time", "2 minutes")
        .groupBy(F.window("event_time", "1 minute"), "district")
        .agg(F.count("*").alias("n"), F.sum("amount").alias("volume"))
        .filter(F.col("volume") > 5_000_000)
)
```

### Writing reliably: checkpoints and `foreachBatch`

```python
query = (
    txns.writeStream
    .format("parquet")                               # or "delta"
    .option("path", "lake/txns")                     # where the data goes
    .option("checkpointLocation", "chk/txns")        # where progress is saved
    .outputMode("append")
    .start()
)
```

The **checkpoint** folder records which Kafka offsets have been processed and the current state of any windows. If the job crashes and you start it again with the same checkpoint, it continues exactly where it stopped. **Never delete the checkpoint of a running pipeline.**

`foreachBatch` lets you run any normal batch code on each micro-batch. This is useful for writing to a database or calling a model:

```python
def save_batch(batch_df, batch_id):
    """Called once per micro-batch. batch_df is an ordinary (non-streaming) DataFrame."""
    (batch_df.groupBy("district").count()
             .write.mode("append").parquet("lake/district_counts"))

q2 = (alerts.writeStream
      .foreachBatch(save_batch)
      .option("checkpointLocation", "chk/alerts")
      .start())
```

### Adding reference data to a stream

You can join a stream with a normal table, for example to add each district's province:

```python
districts_table = spark.read.csv("data/rwanda_districts.csv", header=True)
enriched = txns.join(F.broadcast(districts_table), "district", "left")
```

### Is my stream keeping up?

```python
query.status          # is it running, waiting for data, or processing?
query.lastProgress    # input rate, processing rate, batch duration, memory used for state
```

If the **processing rate** stays below the **input rate**, the job is falling behind. Data piles up faster than you handle it. Add resources, keep less state, or simplify the computation.

## 9.5 Real live data: Wikipedia edits

Wikimedia publishes every edit to every Wikipedia, as it happens, at `https://stream.wikimedia.org/v2/stream/recentchange`. It is free, real, and busy: dozens of events per second. Perfect for practice.

Spark cannot read this kind of web stream directly, so we use a small "bridge" program. It uses the `requests` library and the polite User-Agent header from Chapter 4. It listens to the stream and writes the events into small JSON files every 5 seconds. Spark then watches the folder for new files.

```python title="wiki_to_files.py"
import json
import os
import time
import requests

URL = "https://stream.wikimedia.org/v2/stream/recentchange"
os.makedirs("stream_in", exist_ok=True)

headers = {
    "User-Agent": "AIMS-BDA-course/1.0 (student lab)",   # Wikimedia asks every client to identify itself
    "Accept": "text/event-stream",
}

buffer = []
last_flush = time.time()

with requests.get(URL, stream=True, headers=headers, timeout=60) as response:
    for line in response.iter_lines(decode_unicode=True):
        # Each event arrives as a line starting with "data: " followed by JSON
        if line and line.startswith("data: "):
            buffer.append(line[6:])                       # keep the JSON part

        # Every 5 seconds, write the collected events to a new file
        if time.time() - last_flush > 5 and buffer:
            filename = f"stream_in/{int(time.time() * 1000)}.json"
            with open(filename, "w") as f:
                f.write("\n".join(buffer))
            buffer = []
            last_flush = time.time()
```

Run it in a terminal and leave it running. Then, in your notebook:

```python
schema = "wiki string, type string, bot boolean, timestamp long, title string, user string"

edits = (
    spark.readStream.schema(schema).json("stream_in/")         # watch the folder for new files
         .withColumn("event_time", F.col("timestamp").cast("timestamp"))
)

per_wiki = (
    edits.withWatermark("event_time", "1 minute")
         .groupBy(F.window("event_time", "1 minute"), "wiki", "bot")
         .count()
)
per_wiki.writeStream.outputMode("update").format("console").start()
```

**Note:** a streaming source of files needs a schema written in advance, because Spark cannot read all the files to guess it: they keep arriving.

## 9.6 Sketches: remembering a lot with very little memory

When data never ends, you cannot keep all of it. **Sketches** are small summaries that answer questions approximately, with a known level of error.

| Question | Sketch | Memory needed |
|---|---|---|
| Give me a fair random sample of the stream | Reservoir sampling | Just the sample |
| How many different users? | HyperLogLog | A few kilobytes for about 2% error |
| How often does each item appear? Which are most common? | Count-Min Sketch | A small table |
| What is the median or 99th percentile? | t-digest, KLL | A few kilobytes |
| Have I seen this item before? | Bloom filter | A few bits per item |

### Reservoir sampling

**Goal:** keep a fair random sample of \(k\) items from a stream, without knowing how long the stream will be.

**Method:**

1. Keep the first \(k\) items.
2. For the \(i\)-th item after that, pick a random number from 1 to \(i\). If it is \(k\) or less, replace that slot in the sample with the new item.

At every moment, each item seen so far has the same chance \(k/i\) of being in the sample.

```python
import random

def reservoir(stream, k, seed=0):
    rng = random.Random(seed)
    sample = []
    for i, item in enumerate(stream, start=1):
        if i <= k:
            sample.append(item)            # fill the reservoir with the first k items
        else:
            j = rng.randint(1, i)          # a random position from 1 to i
            if j <= k:
                sample[j - 1] = item       # replace a random slot (probability k / i)
    return sample
```

### Count-Min Sketch

**Goal:** estimate how often each item appears, using a fixed small table.

**Method:** keep a table with a few rows. Each row has its own hash function that maps an item to one column. To add an item, increase its counter in every row. To estimate an item's count, look at its counter in every row and take the **smallest**.

Why the smallest? Different items sometimes land in the same box (a collision), which adds extra counts. So every counter is equal to or larger than the true count. The smallest one is the closest to the truth. This is why a Count-Min Sketch can **overestimate but never underestimate**.

```python
import hashlib
import numpy as np

class CountMin:
    def __init__(self, width=2000, depth=5):
        self.width, self.depth = width, depth
        self.table = np.zeros((depth, width), dtype=np.int64)

    def _column(self, item, row):
        """Each row uses a different hash, by mixing the row number into the input."""
        h = hashlib.blake2b(f"{row}:{item}".encode(), digest_size=8).hexdigest()
        return int(h, 16) % self.width

    def add(self, item, count=1):
        for row in range(self.depth):
            self.table[row, self._column(item, row)] += count

    def estimate(self, item):
        return min(self.table[row, self._column(item, row)] for row in range(self.depth))
```

Spark has several sketches built in: `F.approx_count_distinct` (HyperLogLog), `F.percentile_approx`, `df.stat.countMinSketch` and `df.stat.bloomFilter`.

## Lab 9: Live Wikipedia edits

!!! example "Lab notebook"
    Work through this lab in the notebook **`labs/notebooks/lab09_streaming.ipynb`** from the course repository, or [open it in Google Colab](https://colab.research.google.com/github/seknewna/big-data-analytics-aims/blob/main/labs/notebooks/lab09_streaming.ipynb). In class we do the core steps together; the steps below are the full lab, to finish on your own.

1. Run `wiki_to_files.py` in a terminal, then run the streaming query in a notebook.
2. Every minute, report the number of edits per wiki, split into bots and humans. Which wikis are busiest? Look for `rw.wikipedia.org` and `sw.wikipedia.org`.
3. Add a 10-minute sliding window, moving every minute, with the approximate number of different editors per wiki (`approx_count_distinct`).
4. Save the raw events as Parquet with a checkpoint. Stop the query and start it again. Check that no events were lost or repeated.
5. Run your reservoir sampling and Count-Min Sketch over the saved events. Compare the top 10 page titles from the sketch with the exact counts.

## Check yourself

1. Why does a streaming aggregation in `append` mode need a watermark?
2. A phone uploads a transaction 3 hours late, and your watermark allows 1 hour. What happens to it? Is that acceptable for fraud detection? For a monthly report?
3. Why can a Count-Min Sketch overestimate but never underestimate?

??? success "Answer to question 2"
    The transaction is too late, so Spark drops it from the windowed result. For fraud detection that is usually acceptable: an alert three hours late is of little use anyway. For a monthly report it is not: the total would be wrong. Monthly reports are better computed later, in batch, from the complete stored data.

## Further reading

- Akidau, Chernyak and Lax. *Streaming Systems*. O'Reilly.
- Spark documentation: *Structured Streaming Programming Guide*.
- Kreps, J. (2013). *The Log: What every software engineer should know about real-time data's unifying abstraction*.
- Cormode and Muthukrishnan (2005). *An improved data stream summary: the count-min sketch and its applications*.
