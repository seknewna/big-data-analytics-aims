# 7. Apache Spark basics

!!! abstract "What you will learn"
    - How Spark is organised: the driver, the executors, and how a job is split into stages and tasks.
    - What RDDs, lineage and lazy evaluation are.
    - The difference between transformations and actions.
    - How to read, clean, summarise, join and save data with PySpark DataFrames.
    - How to use the Spark UI to see what your job really did.

## 7.1 What is Spark?

Apache Spark is an engine for processing large amounts of data on many computers. One tool covers:

- SQL and DataFrames for batch analysis;
- machine learning (MLlib);
- streaming data (Structured Streaming, Chapter 9);
- graph processing.

You can write Spark programs in Python (this is called **PySpark**), Scala, Java, R or SQL.

The current version is **Spark 4.x**. It needs Java 17 or newer and Python 3.9 or newer. It also introduces **Spark Connect**, a lightweight way to connect to a remote Spark cluster from your laptop.

## 7.2 How Spark is organised

```mermaid
flowchart TB
    subgraph Driver["Driver: your PySpark program"]
      SS[SparkSession] --> DAG[Planner:<br/>splits the job into stages]
      DAG --> TS[Task scheduler]
    end
    TS --> CM[Cluster manager<br/>local, Standalone, YARN or Kubernetes]
    CM --> E1[Executor 1<br/>cores, memory, cache]
    CM --> E2[Executor 2]
    CM --> E3[Executor 3]
    E1 -. shuffle .- E2
    E2 -. shuffle .- E3
```

Think of a construction site. The **driver** is the site manager: it reads the plan and decides who does what. The **executors** are the workers: they do the actual work. The **cluster manager** is the agency that supplies workers.

| Word | Meaning |
|---|---|
| **Driver** | The process running your program. It plans the work and hands out tasks |
| **Executor** | A process on a worker machine. It runs tasks and can keep data in memory |
| **Cluster manager** | Finds machines and starts executors. `local[*]` means "use all the cores of my laptop" |
| **Job** | All the work triggered by one **action**, such as `count()` or saving a file |
| **Stage** | A group of tasks that can run without a shuffle. A job is cut into stages at each shuffle |
| **Task** | The work on one partition, done by one core |

In `local[*]` mode, the driver and executors all run inside one program on your laptop. This is perfect for learning, and the **same code** runs unchanged on a cluster of 500 machines.

## 7.3 Starting Spark

```python
from pyspark.sql import SparkSession, functions as F, types as T

spark = (
    SparkSession.builder
    .appName("aims-bda-lab6")                         # a name shown in the Spark UI
    .master("local[*]")                               # run on all cores of this computer
    .config("spark.driver.memory", "4g")              # memory for the driver
    .config("spark.sql.shuffle.partitions", "16")     # the default of 200 is too many for a laptop
    .getOrCreate()                                    # reuse a session if one already exists
)

print(spark.version)
print(spark.sparkContext.uiWebUrl)   # open this link in your browser; usually http://localhost:4040
```

**About the imports:** by tradition, `functions` is imported as `F` and `types` as `T`. You will write `F.col(...)`, `F.avg(...)` and so on all the time.

**About shuffle partitions:** after a shuffle, Spark splits the data into this many pieces. On a laptop with a few gigabytes, 200 tiny pieces waste time. 16 is a better starting point.

!!! note "Databricks and Spark Connect"
    On Databricks, a session called `spark` already exists. Do not create your own. With Spark Connect you write `SparkSession.builder.remote("sc://host:15002").getOrCreate()`. The DataFrame code is the same, but the older RDD functions are not available.

## 7.4 RDDs: the foundation underneath

An **RDD** (Resilient Distributed Dataset) is Spark's original building block. It is:

- a collection of records split into partitions across the cluster;
- **immutable**: you never change an RDD, you create a new one from it;
- **resilient**: Spark remembers the **lineage**, the recipe of steps that produced it. If a partition is lost, Spark re-cooks it from the recipe.

```python
sc = spark.sparkContext

rdd = sc.parallelize(range(1, 1_000_001), numSlices=8)   # numbers 1 to 1 million, in 8 pieces
print(rdd.getNumPartitions())                             # 8

squares = rdd.map(lambda x: x * x)            # a transformation: nothing runs yet
evens = squares.filter(lambda x: x % 2 == 0)  # another transformation: still nothing runs

print(evens.count())                          # an action: NOW Spark runs everything
print(evens.toDebugString().decode())         # print the lineage (the recipe)
```

**The key point:** `map` and `filter` return immediately because they only add steps to the recipe. The work only happens when you call an action like `count()`.

Here is word count in Spark. Compare it with your own MapReduce engine from Chapter 5:

```python
counts = (
    sc.textFile("data/corpus.txt")                # one record per line
      .flatMap(lambda line: line.lower().split()) # one record per word
      .map(lambda word: (word, 1))                # the map step: (word, 1)
      .reduceByKey(lambda a, b: a + b)            # combine, shuffle and reduce, all in one
      .sortBy(lambda pair: -pair[1])              # most frequent first
)
print(counts.take(10))                            # the 10 most frequent words
```

`reduceByKey` does exactly what your combiner did: it adds up values on each machine **before** the shuffle. Its cousin `groupByKey` sends every single value over the network first. **Prefer `reduceByKey`.**

### Why we mostly use DataFrames instead of RDDs

In an RDD, your lambda functions are black boxes. Spark cannot look inside them, so it cannot optimise them. Also, every record must travel from Spark's Java world to Python and back, which is slow.

DataFrame operations are different: you **describe** what you want (filter, group, average), and Spark's optimiser, called **Catalyst**, decides the best way to do it. The work then runs as fast compiled Java code, without Python in the way.

## 7.5 Transformations and actions

| Transformations: lazy, return a new DataFrame | Actions: actually run the work |
|---|---|
| `select`, `filter` / `where`, `withColumn`, `drop` | `count`, `show`, `collect`, `take`, `first` |
| `groupBy().agg()`, `join`, `union`, `distinct`, `orderBy` | `write...`, `toPandas`, `foreach` |

!!! danger "Be careful with `collect()` and `toPandas()`"
    These bring the **entire** result back to the driver, which is a single machine. On a billion-row DataFrame, the driver runs out of memory and crashes. Always summarise or `limit()` the data first.

## 7.6 Working with DataFrames

### Reading data

```python
trips = spark.read.parquet("data/yellow_2024_*.parquet")   # all 2024 files at once
trips.printSchema()                                         # column names and types
print(trips.count(), "rows,", len(trips.columns), "columns")

zones = (
    spark.read
    .option("header", True)        # the first line contains column names
    .option("inferSchema", True)   # guess the column types
    .csv("data/taxi_zone_lookup.csv")
)
```

For CSV and JSON files, guessing the types (`inferSchema`) means Spark must read the whole file once just to guess, and it can guess wrong. In real projects, **write the schema yourself**:

```python
schema = T.StructType([
    T.StructField("LocationID", T.IntegerType()),
    T.StructField("Borough", T.StringType()),
    T.StructField("Zone", T.StringType()),
    T.StructField("service_zone", T.StringType()),
])
zones = spark.read.csv("data/taxi_zone_lookup.csv", header=True, schema=schema)
```

Parquet files already store their schema, so you never need this step for Parquet.

### Cleaning and adding columns

This is a typical cleaning step. Read it slowly, one line at a time:

```python
clean = (
    trips
    # 1. Keep trips with a positive fare and a sensible distance (0.1 to 100 miles)
    .filter((F.col("fare_amount") > 0) & (F.col("trip_distance").between(0.1, 100)))

    # 2. Trip duration in minutes = (drop-off time - pickup time) / 60
    .withColumn("duration_min",
                (F.unix_timestamp("tpep_dropoff_datetime")
                 - F.unix_timestamp("tpep_pickup_datetime")) / 60)

    # 3. Keep trips between 1 minute and 3 hours
    .filter(F.col("duration_min").between(1, 180))

    # 4. Speed in km/h: miles x 1.609 = km; minutes / 60 = hours
    .withColumn("speed_kmh", F.col("trip_distance") * 1.609 / (F.col("duration_min") / 60))

    # 5. Useful time features
    .withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))       # 0 to 23
    .withColumn("pickup_dow", F.dayofweek("tpep_pickup_datetime"))   # 1 = Sunday, 7 = Saturday

    # 6. Rate codes 2 and 3 are airport trips
    .withColumn("is_airport", F.col("RatecodeID").isin(2, 3))

    # 7. Keep only the columns we need later
    .select("tpep_pickup_datetime", "PULocationID", "DOLocationID",
            "pickup_hour", "pickup_dow", "trip_distance", "duration_min",
            "speed_kmh", "fare_amount", "tip_amount", "payment_type", "is_airport")
)
clean.show(5)
```

**Two details:** in Spark you combine conditions with `&` (and) and `|` (or), and each condition needs its own brackets. `F.unix_timestamp` turns a date and time into a number of seconds, which makes subtraction easy.

### Summarising with groupBy

```python
by_hour = (
    clean.groupBy("pickup_hour")
    .agg(
        F.count("*").alias("trips"),                                # number of trips
        F.round(F.avg("speed_kmh"), 1).alias("avg_speed"),          # average speed, 1 decimal
        F.percentile_approx("fare_amount", 0.5).alias("median_fare"),
        F.sum("tip_amount").alias("total_tips"),
    )
    .orderBy("pickup_hour")
)
by_hour.show(24)
```

**Why `percentile_approx`?** An exact median would require sorting all the data. `percentile_approx` uses a small summary instead, like the mergeable statistics from Chapter 2. It is far cheaper and very accurate.

### Joining tables

```python
enriched = clean.join(
    zones.withColumnRenamed("LocationID", "PULocationID"),   # make the key names match
    on="PULocationID",
    how="left",           # keep every trip, even if its zone is not in the lookup table
)
enriched.groupBy("Borough").count().orderBy(F.desc("count")).show()
```

### Missing values and if/else logic

```python
# Count the missing values in every column
trips.select([
    F.sum(F.col(c).isNull().cast("int")).alias(c) for c in trips.columns
]).show(vertical=True)

trips = (
    trips
    .fillna({"passenger_count": 1})                    # replace missing with 1
    .withColumn("payment",
                F.when(F.col("payment_type") == 1, "card")   # if ... then
                 .when(F.col("payment_type") == 2, "cash")   # else if ... then
                 .otherwise("other"))                         # else
)
```

**How the counting trick works:** `isNull()` gives True or False for each row. `cast("int")` turns True into 1 and False into 0. Summing these gives the number of missing values. The list comprehension does this for every column.

### Saving results

```python
# A small result: one CSV file
by_hour.coalesce(1).write.mode("overwrite").option("header", True).csv("out/by_hour_csv")

# A big result: Parquet, one folder per borough
enriched.write.mode("overwrite").partitionBy("Borough").parquet("out/trips_by_borough")
```

Spark writes a **folder**, not a single file. Inside, there is one file per partition, plus an empty `_SUCCESS` file that means "finished correctly". `coalesce(1)` squeezes everything into one partition so you get one file. Only do this for small results.

### Using SQL instead

Any DataFrame can be queried with SQL. Both styles produce the same plan and run equally fast. Use whichever you find clearer.

```python
clean.createOrReplaceTempView("trips")       # give the DataFrame a name SQL can use

spark.sql("""
    SELECT pickup_dow, pickup_hour,
           percentile_approx(speed_kmh, 0.5) AS median_speed
    FROM trips
    GROUP BY pickup_dow, pickup_hour
    ORDER BY pickup_dow, pickup_hour
""").show()
```

## 7.7 Seeing the plan

```python
q = clean.groupBy("PULocationID").agg(F.avg("fare_amount").alias("avg_fare"))
q.explain(mode="formatted")
```

In the printed plan, look for these lines:

- `FileScan parquet ... ReadSchema:` shows that only the needed columns are read.
- `PushedFilters:` shows the filters applied while reading the file.
- `HashAggregate (partial)`, then `Exchange hashpartitioning`, then `HashAggregate (final)`. These are your old friends from Chapter 5: the **combiner**, the **shuffle** and the **reduce**.

Now run `q.show()` and open the Spark UI (port 4040):

- **Jobs** tab: one job, because you ran one action.
- **Stages** tab: two stages, separated by the shuffle (`Exchange`). Each stage has one task per partition.
- **SQL / DataFrame** tab: the same plan as a diagram, with the number of rows at each step.

## 7.8 Partitions

```python
print(trips.rdd.getNumPartitions())          # decided by file sizes, about 128 MB per piece

fewer = trips.coalesce(4)                    # merge into 4 partitions, without a full shuffle
more = trips.repartition(64, "PULocationID") # full shuffle into 64 partitions, grouped by zone
```

Rules of thumb:

- have 2 to 4 tasks per CPU core, so no core sits idle;
- aim for partitions of roughly 100 to 200 MB;
- set `spark.sql.shuffle.partitions` to match your data size, or let Adaptive Query Execution adjust it (Chapter 8).

## 7.9 Caching

Every action re-runs the whole recipe from the source files. If you use the same DataFrame several times, ask Spark to keep it in memory:

```python
clean.cache()      # mark it for caching; nothing happens yet (caching is lazy too)
clean.count()      # the first action computes it and stores it in memory

# ... many questions on clean, now much faster ...

clean.unpersist()  # free the memory when you are done
```

Check the **Storage** tab of the Spark UI to see what is cached and how much memory it uses. Only cache what you reuse: caching everything wastes memory.

## 7.10 Python functions (UDFs) and how to avoid them

A **UDF** (user-defined function) lets you run your own Python function on each row. It is convenient but slow: every row is sent from Java to Python and back.

```python
# Slow: a Python UDF, called once per row
@F.udf(T.StringType())
def fare_band(f):
    return "low" if f < 10 else "mid" if f < 30 else "high"

# Fast: the same logic with built-in functions, which run inside Spark's engine
band = (F.when(F.col("fare_amount") < 10, "low")
         .when(F.col("fare_amount") < 30, "mid")
         .otherwise("high"))

# If you really need Python: a pandas UDF processes a whole batch of rows at once
import pandas as pd
import numpy as np

@F.pandas_udf(T.DoubleType())
def log1p_fare(s: pd.Series) -> pd.Series:
    return np.log1p(s)              # s is a pandas Series holding thousands of fares

clean.select(band.alias("band"), log1p_fare("fare_amount").alias("log_fare")).show(3)
```

**Why is the pandas UDF faster?** Instead of crossing from Java to Python once per row, it crosses once per batch of thousands of rows, using Arrow. Inside, NumPy processes the whole batch at once.

**Order of preference:**

1. built-in functions (`pyspark.sql.functions`);
2. SQL expressions;
3. pandas UDFs;
4. plain Python UDFs, only as a last resort.

## Lab 7: Your first Spark analysis

!!! example "Lab notebook"
    Work through this lab in the notebook **`labs/notebooks/lab07_spark_basics.ipynb`** from the course repository, or [open it in Google Colab](https://colab.research.google.com/github/seknewna/big-data-analytics-aims/blob/main/labs/notebooks/lab07_spark_basics.ipynb). In class we do the core steps together; the steps below are the full lab, to finish on your own.

Use three or more months of taxi data (on Databricks, you can use the sample table `samples.nyctaxi.trips`).

1. Load the data, print the schema and count the rows. How many partitions are there? Why that number?
2. Build the `clean` DataFrame above. How many rows does each filter remove?
3. Find the 10 busiest pickup zones, with their borough names and median fare.
4. For each weekday and hour, compute the number of trips and the median speed. Convert the small result to pandas and draw a chart.
5. Run `explain()` on step 3. Find the file scan, the pushed filters, the shuffles and the type of join.
6. Run step 4 twice without caching and twice with `clean.cache()`. Compare the times.
7. Write a Python UDF of your own, then rewrite it with built-in functions. How much faster is it?

## Check yourself

1. What makes Spark start a job? What splits a job into stages?
2. Why is `reduceByKey` better than `groupByKey`?
3. Your notebook crashes with "driver out of memory" at `df.toPandas()`. What happened, and how do you fix it?
4. Why is a pandas UDF faster than a plain Python UDF?

??? success "Answer to question 3"
    `toPandas()` tried to bring the whole DataFrame onto the driver, which is one machine with limited memory. Fix: summarise or filter the data in Spark first (for example with `groupBy`), or use `limit()` to take a sample. Bring only small results back to pandas.

## Further reading

- Spark documentation: [spark.apache.org/docs/latest](https://spark.apache.org/docs/latest/), especially the *SQL, DataFrames and Datasets Guide*.
- Zaharia et al. (2012). *Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory Cluster Computing*. NSDI.
- Chambers and Zaharia, *Spark: The Definitive Guide*, Parts I and II.
