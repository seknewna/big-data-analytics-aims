# 6. Polars, DuckDB and Dask

!!! abstract "What you will learn"
    - What **lazy evaluation** means and why it helps with big data.
    - How to write the same analysis in Polars, DuckDB (SQL) and Dask.
    - How to process data bigger than your memory on a single computer.
    - How to choose between these tools and Spark.

Modern tools can handle tens or even hundreds of gigabytes on an ordinary laptop. Before you pay for a cluster, try these three.

## 6.1 Eager versus lazy

**Eager** tools, like pandas, run every line immediately. Each line creates a full new table in memory before the next line starts.

**Lazy** tools (Polars in lazy mode, DuckDB, Dask, Spark) work differently. Each line only adds a step to a plan. Nothing runs until you ask for the final result. Then the tool looks at the **whole plan at once** and finds a smarter way to run it.

Think of shopping. An eager shopper goes to the market for tomatoes, comes home, goes back for onions, comes home, goes back for rice. A lazy shopper writes the full list first, then makes one trip and visits the stalls in the best order.

When the tool sees the whole plan, it can:

- **read only the columns you use** (projection pushdown);
- **apply filters while reading the file**, so unwanted rows are never loaded (predicate pushdown);
- **combine several steps into one pass** over the data;
- **stream the data in batches**, so the whole table never has to be in memory at once.

```mermaid
flowchart LR
    A[Read all 19 columns] --> B[Add tip_pct] --> C[Keep fare > 0] --> D[Group by zone] --> E[Keep 2 columns]
    A2[Read only 3 columns,<br/>filtering while reading] --> D2[Compute and group<br/>in small batches]
    E -. the optimiser rewrites the plan .-> A2
```

The top row is what you wrote. The bottom row is what a lazy engine actually runs.

## 6.2 Polars

Polars is a DataFrame library like pandas, but written in [Rust](https://rust-lang.org/), built on Arrow, and it uses all your CPU cores automatically.

### The basics

```python
import polars as pl

df = pl.read_parquet("data/yellow_2024_01.parquet")
print(df.schema)                       # column names and types

result = (
    df.filter(pl.col("fare_amount") > 0)                         # keep paid trips
      .with_columns(                                             # add a new column
          (100 * pl.col("tip_amount") / pl.col("fare_amount")).alias("tip_pct")
      )
      .group_by("PULocationID")                                  # one group per pickup zone
      .agg(
          pl.len().alias("trips"),                               # number of trips
          pl.col("tip_pct").mean().alias("mean_tip_pct"),        # average tip %
          pl.col("trip_distance").median().alias("median_miles"),
      )
      .sort("trips", descending=True)                            # busiest zones first
)
print(result.head())
```

**Reading the code line by line:** keep trips with a positive fare, add a `tip_pct` column, group by pickup zone, compute three summaries per zone, and sort. The brackets around the whole thing let us write one step per line.

### Expressions: the key idea in Polars

`pl.col("fare_amount") > 0` does not compute anything by itself. It is an **expression**: a description of a computation. Polars collects expressions and runs them in parallel, often on several columns at once.

```python
df.select(
    pl.col("tpep_pickup_datetime").dt.hour().alias("hour"),   # hour of the pickup
    pl.col("^.*_amount$").sum(),                              # every column ending in "_amount"
    pl.when(pl.col("trip_distance") > 10)                     # if ... then ... otherwise
      .then(pl.lit("long"))
      .otherwise(pl.lit("short"))
      .alias("trip_type"),
)
```

Notice the second line: a regular expression (`^.*_amount$`) selects all the money columns at once.

### Lazy mode and streaming: bigger than memory

To use lazy mode, start with `scan_parquet` instead of `read_parquet`:

```python
lazy = (
    pl.scan_parquet("data/yellow_2024_*.parquet")   # many files; nothing is read yet
      .filter(pl.col("fare_amount") > 0)
      .group_by(pl.col("tpep_pickup_datetime").dt.month().alias("month"))
      .agg(pl.len(), pl.col("total_amount").sum())
      .sort("month")
)

print(lazy.explain())                        # show the optimised plan
result = lazy.collect(engine="streaming")    # now run it, in small batches
```

**What happens:**

- `scan_parquet` with `*` in the file name points at all the matching files, but reads nothing.
- `explain()` prints the plan Polars will run. Look for `PROJECT 3/19 COLUMNS` (only 3 of the 19 columns will be read) and `SELECTION` inside the scan (the filter happens while reading).
- `collect(engine="streaming")` runs the plan in batches, so memory use stays low.

### Joins and window functions

```python
zones = pl.read_csv("https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv")

top3 = (
    df.lazy()
      .join(zones.lazy(), left_on="PULocationID", right_on="LocationID")  # add zone names
      .group_by(["Borough", "Zone"]).agg(pl.len().alias("trips"))
      .with_columns(
          pl.col("trips").rank(descending=True)
            .over("Borough")                         # rank within each borough
            .alias("rank_in_borough")
      )
      .filter(pl.col("rank_in_borough") <= 3)        # keep the top 3 per borough
      .collect()
)
```

`.over("Borough")` is a **window function**. It ranks zones separately inside each borough, without collapsing the rows. You will meet window functions again in Spark (Chapter 8).

## 6.3 DuckDB

DuckDB is a SQL database that runs **inside your Python program**. There is no server to install. People often describe it as "SQLite for analytics". It:

- reads Parquet, CSV and JSON files directly, even over the internet;
- uses all your cores;
- writes temporary data to disk when memory runs out, instead of crashing.

```python
import duckdb

con = duckdb.connect()     # an in-memory database; use duckdb.connect("lab.duckdb") to save it

con.sql("""
    SELECT PULocationID,
           count(*)                            AS trips,
           avg(tip_amount / fare_amount) * 100 AS mean_tip_pct,
           quantile_cont(trip_distance, 0.5)   AS median_miles
    FROM 'data/yellow_2024_*.parquet'          -- query the files directly
    WHERE fare_amount > 0
    GROUP BY 1                                 -- 1 means the first column, PULocationID
    ORDER BY trips DESC
    LIMIT 10
""").show()
```

Notice that the `FROM` clause is just a file name with a wildcard. There is no "load" step.

### Query files on the internet without downloading them

```python
con.sql("INSTALL httpfs; LOAD httpfs;")     # add support for http and s3 addresses
con.sql("""
    SELECT count(*), avg(trip_distance)
    FROM 'https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-03.parquet'
""").show()
```

**How can this be fast?** DuckDB first reads the small Parquet footer (Chapter 3). The footer tells it exactly where the `trip_distance` column sits inside the file. DuckDB then downloads just those bytes, not the whole file.

### Mix SQL and DataFrames

```python
import pandas as pd

zones = pd.read_csv("https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv")

by_borough = con.sql("""
    SELECT z.Borough, count(*) AS trips
    FROM 'data/yellow_2024_01.parquet' AS t
    JOIN zones AS z ON t.PULocationID = z.LocationID    -- zones is the pandas DataFrame above
    GROUP BY 1
    ORDER BY 2 DESC
""").pl()        # get the result as Polars; use .df() for pandas or .arrow() for Arrow
```

DuckDB can see the pandas DataFrame `zones` simply by its variable name.

### Handy DuckDB commands

```sql
EXPLAIN ANALYZE SELECT ...;          -- show the plan and how long each step took

-- Convert a folder of CSV files into partitioned Parquet in one command
COPY (SELECT * FROM 'raw/*.csv') TO 'clean' (FORMAT parquet, PARTITION_BY (year, month));

SUMMARIZE SELECT * FROM 'data/yellow_2024_01.parquet';   -- instant profile of every column

SET memory_limit = '4GB';            -- stay within 4 GB of memory
SET threads = 4;                     -- use 4 cores
```

## 6.4 Dask

Dask lets you keep the familiar pandas and NumPy style, but splits the data into many small pandas DataFrames called **partitions**. It builds a **task graph** (a plan of small tasks) and runs the tasks in parallel. The same code runs on a laptop or on a cluster.

```python
import dask.dataframe as dd
from dask.distributed import Client

client = Client()               # start a local "cluster": one worker per core
print(client.dashboard_link)    # open this link to watch the work live

ddf = dd.read_parquet(
    "data/yellow_2024_*.parquet",
    columns=["PULocationID", "fare_amount", "tip_amount", "trip_distance"],
)
print("Number of partitions:", ddf.npartitions)

result = (
    ddf[ddf.fare_amount > 0]
       .assign(tip_pct=lambda d: 100 * d.tip_amount / d.fare_amount)
       .groupby("PULocationID")
       .agg({"tip_pct": "mean", "trip_distance": ["mean", "max"]})
)

pdf = result.compute()          # nothing ran until now; the result is a normal pandas DataFrame
```

**What to notice:** the code looks almost exactly like pandas. The difference is the last line. Until you call `.compute()`, Dask only builds a plan. Open the dashboard link while it runs: you will see each core working on its partitions. It is a wonderful teaching tool.

### Dask is not only for DataFrames

```python
import dask.array as da

# An 8 GB array, split into 10 blocks of 800 MB. It never sits in memory all at once.
x = da.random.random((100_000, 10_000), chunks=(10_000, 10_000))
print((x - x.mean(axis=0)).std(axis=0)[:5].compute())

import dask

@dask.delayed                    # turn any Python function into a lazy task
def process(path):
    ...                          # your own code

results = dask.compute(*[process(p) for p in paths])   # run all of them in parallel
```

Dask arrays power **xarray**, which we use for climate and satellite data in Chapter 10.

## 6.5 Which tool should I choose?

| Your situation | Good choice |
|---|---|
| The data fits easily in memory and your team knows pandas | pandas (with Arrow types) |
| 1 to 200 GB on one machine, you like DataFrames | **Polars** (lazy and streaming) |
| 1 to 200 GB on one machine, you like SQL, you want to explore files quickly | **DuckDB** |
| You want pandas, NumPy or scikit-learn style on several machines, or arrays, or to parallelise your own Python functions | **Dask** |
| Many terabytes, shared clusters, streaming, a big ecosystem | **Spark** (Chapters 7 to 9) |

These tools all speak Arrow, so you can mix them freely in one notebook.

## Lab 6: Three tools, one question

!!! example "Lab notebook"
    Work through this lab in the notebook **`labs/notebooks/lab06_polars_duckdb_dask.ipynb`** from the course repository, or [open it in Google Colab](https://colab.research.google.com/github/seknewna/big-data-analytics-aims/blob/main/labs/notebooks/lab06_polars_duckdb_dask.ipynb). In class we do the core steps together; the steps below are the full lab, to finish on your own.

Use 3 to 12 months of New York taxi data. Pick a size that feels too big for pandas on your computer.

**The question:** for each hour of the day and each day of the week, what is the median trip speed (in km/h) in Manhattan? Distances are in miles, so multiply by 1.609 to get kilometres.

1. Answer the question with pandas (if it fits), Polars in lazy mode, DuckDB, and Dask.
2. Record how long each one takes and its peak memory. On Linux you can run `/usr/bin/time -v python script.py`; elsewhere use `memory_profiler`.
3. Print the Polars plan and the DuckDB `EXPLAIN` output. Point out where the pushdowns happen.
4. Draw a heatmap of median speed: hours along one axis, weekdays along the other.
5. Write half a page: which tool would you recommend to a team doing this every week, and why?

## Check yourself

1. Why can a lazy tool use less memory than an eager one for the same question?
2. In Dask, what is a partition? What happens if you have only 3 partitions and 16 cores?
3. When is DuckDB a better choice than Spark? When is it worse?

??? success "Answer to question 2"
    A partition is one small pandas DataFrame, one piece of the full table. With 3 partitions, at most 3 cores can work at the same time, and the other 13 sit idle. You would want at least 16 partitions, and usually two to four times more.

## Further reading

- Polars user guide: [docs.pola.rs](https://docs.pola.rs/)
- DuckDB documentation: [duckdb.org/docs](https://duckdb.org/docs/)
- Dask tutorial: [tutorial.dask.org](https://tutorial.dask.org/)
- Raasveldt and Mühleisen (2019). *DuckDB: an Embeddable Analytical Database*. SIGMOD.
