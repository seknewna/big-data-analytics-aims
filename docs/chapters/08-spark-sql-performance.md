# 8. Spark SQL and making Spark fast

!!! abstract "What you will learn"
    - How to use window functions, nested data and array functions for richer analysis.
    - How Spark's optimiser and Adaptive Query Execution (AQE) improve your queries.
    - The different ways Spark joins tables, and how to choose the fast one.
    - How to find and fix slow jobs: skewed data, spills to disk and too many small files.
    - How to use Delta Lake tables from Spark.

This chapter is taught in one session. In class we focus on window functions (8.1), join strategies (8.4), skew (8.5) and the checklist (8.7). Read sections 8.2, 8.3, 8.6 and 8.8 on your own.

## 8.1 Window functions

A normal `groupBy` collapses many rows into one row per group. A **window function** also looks at a group of related rows, but it **keeps every row** and adds a new value to each.

**An everyday example:** in a class list, a `groupBy` gives you "the average mark per class". A window function gives you, for every student, "the student's rank within their class". Every student stays in the list.

Here we build daily features for each taxi zone:

```python
from pyspark.sql import Window, functions as F

# Step 1: number of trips per zone per day (clean comes from Chapter 7)
daily = (
    clean.withColumn("date", F.to_date("tpep_pickup_datetime"))
         .groupBy("PULocationID", "date")
         .agg(F.count("*").alias("trips"))
)

# Step 2: define the windows
w_zone = Window.partitionBy("PULocationID").orderBy("date")   # each zone separately, in date order
w_7d = w_zone.rowsBetween(-6, 0)                              # this row and the 6 rows before it

# Step 3: add window columns
features = (
    daily
    .withColumn("trips_yesterday", F.lag("trips", 1).over(w_zone))   # value from the previous row
    .withColumn("trips_7day_avg", F.avg("trips").over(w_7d))         # 7-day moving average
    .withColumn("growth", (F.col("trips") - F.col("trips_yesterday")) / F.col("trips_yesterday"))
    .withColumn("rank_today",                                        # rank zones within each day
                F.dense_rank().over(Window.partitionBy("date").orderBy(F.desc("trips"))))
)
features.filter("rank_today <= 3").orderBy("date", "rank_today").show()
```

**How to read a window definition:**

- `partitionBy("PULocationID")` means: treat each zone separately.
- `orderBy("date")` means: inside each zone, put the rows in date order.
- `rowsBetween(-6, 0)` means: for each row, look at the 6 rows before it and the row itself.

Common window functions:

| Function | What it gives each row |
|---|---|
| `row_number()` | 1, 2, 3, ... with no ties |
| `rank()` | rank with gaps after ties: 1, 2, 2, 4 |
| `dense_rank()` | rank without gaps: 1, 2, 2, 3 |
| `lag(col, n)` / `lead(col, n)` | the value n rows before / after |
| `sum`, `avg` over a frame | running totals and moving averages |

They are essential for time series and for splitting user activity into sessions.

!!! warning "Always use `partitionBy` when you can"
    `Window.orderBy("date")` without `partitionBy` sends **all** the data to a single task, because the whole table must be ordered in one place. Spark prints a warning when this happens.

## 8.2 Nested data

Real data is often nested: JSON logs, API responses, GitHub events. A field can contain a list, and each item of the list can contain more fields. Spark handles this with three types: `struct` (a record inside a record), `array` (a list) and `map` (a dictionary).

```python
events = spark.read.json("data/gharchive/2024-01-01-*.json.gz")   # GitHub events, one per line
events.printSchema()                                                # look at the nesting

pushes = (
    events.filter(F.col("type") == "PushEvent")
    .select(
        "actor.login",                             # a dot reaches inside a struct
        "repo.name",
        F.explode("payload.commits").alias("commit"),   # one row per commit in the list
    )
    .select("login", "name", F.col("commit.message").alias("msg"))
)
```

**What `explode` does:** if one event contains a list of 3 commits, `explode` turns that one row into 3 rows, one per commit.

Spark can also work on lists directly, without exploding them:

```python
df = spark.createDataFrame([(1, [3, 8, 1]), (2, [10, 2])], ["id", "xs"])

df.select(
    "id",
    F.transform("xs", lambda x: x * 2).alias("doubled"),          # [6, 16, 2]
    F.filter("xs", lambda x: x > 2).alias("big"),                 # [3, 8]
    F.aggregate("xs", F.lit(0), lambda acc, x: acc + x).alias("total"),   # 12
).show()
```

These are called **higher-order functions**: functions that take another function as input. The lambdas here are translated into Spark expressions, so they run fast, unlike UDFs.

## 8.3 How Spark optimises your query

```mermaid
flowchart LR
    Q[Your DataFrame code<br/>or SQL] --> UL[Raw plan]
    UL -->|Check names and types| LP[Logical plan]
    LP -->|Apply rules: push filters down,<br/>drop unused columns| OLP[Optimised plan]
    OLP -->|Estimate costs| PP[Candidate physical plans]
    PP --> SP[Chosen plan]
    SP -->|Generate Java code| RDD[Fast compiled code]
    SP -. AQE adjusts the plan while running .-> SP
```

You describe **what** you want. Spark's optimiser, **Catalyst**, decides **how**. It applies rules such as "do the filter before the join, so the join has less data", then chooses a physical plan and compiles it to fast Java code.

**Adaptive Query Execution (AQE)** goes further. It is switched on by default. While the job runs, Spark looks at real statistics from the stages that have finished, then improves the rest of the plan. AQE can:

- **merge** many tiny shuffle partitions into fewer, larger ones;
- **switch** to a faster join type when one table turns out to be small;
- **split** oversized partitions caused by skewed data (section 8.5).

```python
spark.conf.get("spark.sql.adaptive.enabled")   # 'true'
q.explain(mode="formatted")
# Before running: "AdaptiveSparkPlan isFinalPlan=false"
# After running:  "isFinalPlan=true", with the adjusted plan
```

## 8.4 How Spark joins tables

| Join strategy | When Spark uses it | Cost |
|---|---|---|
| **Broadcast hash join** | One table is small (default limit 10 MB) | The small table is copied to every executor. **The big table does not move at all.** |
| **Sort-merge join** | Both tables are large | Both tables are shuffled and sorted by the join key |
| **Shuffle hash join** | One table is medium-sized | Both are shuffled; a lookup table is built from the smaller one |

**An analogy for broadcast joins.** You need to add district names to 3 billion transactions spread across 100 machines. The district table has just 30 rows. Instead of moving 3 billion transactions around, you photocopy the tiny district table and give a copy to every machine. Each machine then joins its own transactions locally.

```python
from pyspark.sql.functions import broadcast

joined = trips.join(broadcast(zones), trips.PULocationID == zones.LocationID)
joined.explain()     # look for "BroadcastHashJoin" in the plan

# Allow tables up to 50 MB to be broadcast automatically
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 50 * 1024 * 1024)
```

Joining billions of mobile money records with a table of districts should **always** use a broadcast join.

## 8.5 Skewed data

**Skew** means a few keys have far more rows than the others. Since all rows with the same key go to the same task, a few tasks get a huge share of the work while the rest finish quickly and wait.

**How to spot it in the Spark UI:** open *Stages*, click the slow stage, and look at the task summary. If the maximum task time is much larger than the median, or one task reads far more shuffle data than the others, you have skew. A classic sign is a stage stuck at "199/200" for a long time.

**Examples:**

- one airport zone with 20% of all trips;
- many rows with a missing ("null") or "unknown" key;
- one celebrity with millions of followers in a social network.

**Fixes, from easiest to hardest:**

1. **Let AQE handle it.** The setting `spark.sql.adaptive.skewJoin.enabled` is on by default.
2. **Deal with bad keys separately.** For example, filter out the null keys and process them on their own.
3. **Broadcast** the smaller table if it is small enough.
4. **Salting.** Add a random number to the busy key so its rows spread across several tasks.

Salting needs a little more explanation. Suppose the key "JFK airport" has 50 million rows. We give each of those rows a random "salt" between 0 and 15. Now the key is ("JFK", 0), ("JFK", 1), ... ("JFK", 15): 16 smaller groups that 16 tasks can share. The other table must contain every salt value too, so we copy each of its rows 16 times:

```python
N = 16   # number of salt values

# Big table: give each row a random salt from 0 to 15
big_salted = big.withColumn("salt", (F.rand() * N).cast("int"))

# Small table: repeat each row once for every salt value 0 to 15
salts = spark.range(N).withColumnRenamed("id", "salt")
small_salted = small.crossJoin(salts)

# Join on both the key and the salt, then drop the salt
result = big_salted.join(small_salted, ["key", "salt"]).drop("salt")
```

The cost of salting: the small table becomes 16 times bigger. For skewed **aggregations**, use two steps instead: first group by `(key, salt)`, then group the partial results by `key`.

## 8.6 Spills and the small files problem

Each executor has a fixed amount of memory, shared between work (shuffles, joins, sorting) and storage (cached data). When there is not enough memory for the work, Spark writes temporary data to disk. This is called a **spill**. You can see it as "Spill (Memory)" and "Spill (Disk)" on the stage page.

Spills are slow. To reduce them:

- use more partitions, so each task handles less data;
- give executors more memory;
- avoid creating many extra rows unnecessarily (for example with `explode`).

**Small files** are also a problem when **writing**. If 200 tasks each write a file into each of 50 date folders, you get 10,000 small files. To avoid this:

```python
(df.repartition("year", "month")         # put all rows of the same month in one task
   .write.partitionBy("year", "month")   # then write one folder per month
   .mode("overwrite")
   .parquet("out/trips"))

spark.conf.set("spark.sql.files.maxRecordsPerFile", 5_000_000)   # but split very large files
```

## 8.7 A checklist for slow Spark jobs

1. **Read less.** Use Parquet, select only the columns you need, filter early, and use partitioned folders.
2. **Avoid Python UDFs.** Use built-in functions, or pandas UDFs if you must.
3. **Broadcast small tables** in joins.
4. **Check the number of partitions.** Aim for 2 to 4 per core and about 100 to 200 MB each. Trust AQE, but check.
5. **Cache only what you reuse,** and unpersist it afterwards.
6. **Never `collect()` large data.** Summarise first.
7. **Look at the Spark UI.** Find the slowest stage. Check it for skew, spills and large shuffles.
8. **Change one thing at a time and measure.** Otherwise you will not know what helped.

## 8.8 Delta Lake tables in Spark

Chapter 3 introduced lakehouse tables. Here is how to use Delta Lake from Spark:

```python
# Start Spark with Delta Lake. The Delta version must match your Spark version: see delta.io
spark = (
    SparkSession.builder.appName("delta")
    .config("spark.jars.packages", "io.delta:delta-spark_2.13:<delta-version>")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

clean.write.format("delta").mode("overwrite").save("lake/trips")   # save as a Delta table

spark.sql("CREATE TABLE IF NOT EXISTS trips USING DELTA LOCATION 'lake/trips'")
spark.sql("DELETE FROM trips WHERE fare_amount > 1000")             # a safe delete
spark.sql("DESCRIBE HISTORY trips").show(truncate=False)             # every change, with its time

# Time travel: read the table as it was at version 0, before the delete
spark.read.format("delta").option("versionAsOf", 0).load("lake/trips").count()

# Compact small files and store similar zones close together for faster filtering
spark.sql("OPTIMIZE trips ZORDER BY (PULocationID)")
```

**What each command does:**

- `DELETE` removes rows safely: readers never see a half-finished delete.
- `DESCRIBE HISTORY` lists every change made to the table, like a logbook.
- `versionAsOf` reads an older version. This is useful for checking what changed, or for undoing a mistake.
- `OPTIMIZE ... ZORDER BY` merges small files and arranges the data so filters on `PULocationID` can skip more files.

On Databricks, Delta Lake is the default and needs no setup.

## Lab 8: Wikipedia pageviews at scale

!!! example "Lab notebook"
    Work through this lab in the notebook **`labs/notebooks/lab08_spark_sql.ipynb`** from the course repository, or [open it in Google Colab](https://colab.research.google.com/github/seknewna/big-data-analytics-aims/blob/main/labs/notebooks/lab08_spark_sql.ipynb). In class we do the core steps together; the steps below are the full lab, to finish on your own.

Wikimedia publishes the number of views of every Wikipedia page, in every language, for every hour: [dumps.wikimedia.org/other/pageviews](https://dumps.wikimedia.org/other/pageviews/). Each line has four fields separated by spaces: `domain_code page_title count_views total_response_size`.

**In class:**

1. Download the 24 hourly files of one day (about 1 GB compressed). Read them with Spark using a schema you write yourself, with a space as the separator.
2. Add the hour, taken from the file name. *Hint: `F.input_file_name()` gives the file name, and `F.regexp_extract` pulls out the hour.*
3. Find the 20 most viewed pages of the day on Kinyarwanda (`rw`), Swahili (`sw`), French (`fr`) and English (`en`) Wikipedia.
4. For English Wikipedia, use window functions to find the pages with the biggest jump in views from one hour to the next. Can you find the news story behind them?
5. Create a small table that maps language codes to language names, and join it with a broadcast join. Check in `explain()` that a broadcast join was used.

**On your own:**

6. In the Spark UI, find the stage with the slowest task. Is there skew? Which key causes it?
7. Save the cleaned data as Parquet partitioned by `hour`. Compare its size with the raw files.
8. Pick your slowest query, apply two items from the checklist in section 8.7, and measure the improvement.

## Check yourself

1. What is the difference between `rank` and `dense_rank`?
2. AQE changed your sort-merge join into a broadcast join. What did it notice?
3. Explain salting with a small drawing. What does it cost?

??? success "Answer to question 2"
    After the first stages ran, AQE saw that one side of the join was much smaller than expected, small enough to copy to every executor. A broadcast join avoids shuffling the large side, so AQE switched to it.

## Further reading

- Armbrust et al. (2015). *Spark SQL: Relational Data Processing in Spark*. SIGMOD.
- Spark documentation: *Performance Tuning* and *Adaptive Query Execution*.
- Delta Lake documentation: [docs.delta.io](https://docs.delta.io/)
