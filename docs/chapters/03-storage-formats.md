# 3. Storing data well

!!! abstract "What you will learn"
    - The difference between storing data by rows and by columns, and when each is better.
    - How Parquet files stay small and fast.
    - How Apache Arrow lets different tools share data without copying.
    - How to organise a large dataset into folders (partitioning), and the "small files problem".
    - What data warehouses, data lakes and lakehouses are.
    - The main families of NoSQL databases.

How you store data decides how fast you can analyse it. The same data can take 10 minutes to read as CSV and 10 seconds as Parquet.

## 3.1 Rows or columns?

Imagine a table of mobile money transactions:

| id | sender | receiver | amount | district | time |
|---|---|---|---|---|---|

There are two ways to write this table to disk.

**Row by row** (used by CSV, JSON and databases like PostgreSQL). Each transaction is kept together:

```text
1, A, B, 5000, Gasabo, ...   |   2, C, D, 1200, Huye, ...   |   3, ...
```

**Column by column** (used by Parquet, Arrow, DuckDB and data warehouses). Each column is kept together:

```text
1, 2, 3, ...   |   A, C, ...   |   B, D, ...   |   5000, 1200, ...   |   Gasabo, Huye, ...
```

Which is better depends on what you do with the data:

| What you want to do | Better choice | Why |
|---|---|---|
| Record or update one transaction | Rows | The whole record is in one place, so one write is enough |
| Total amount per district over 1 billion transactions | Columns | You only read 2 of the 6 columns. Similar values sit together and compress well |

Database people call the first kind of work **OLTP** (many small transactions) and the second **OLAP** (big analytical questions). Data analysis is almost always OLAP. That is why big data storage is almost always **columnar**.

## 3.2 Comparing file formats

| Format | Stored by | Knows its column types? | Compresses well? | Can be split for parallel reading? | Typical use |
|---|---|---|---|---|---|
| CSV | Rows, as text | No, they must be guessed | Poorly | Yes, unless gzipped | Sharing small data |
| JSON / JSON Lines | Rows, as text | Partly; allows nested data | Poorly | JSON Lines: yes | Web APIs, logs |
| Avro | Rows, binary | Yes | Well | Yes | Streaming messages (Kafka) |
| **Parquet** | **Columns, binary** | **Yes, including nested data** | **Very well** | **Yes** | **Analysis: the default choice** |
| ORC | Columns, binary | Yes | Very well | Yes | Older Hadoop/Hive systems |
| Arrow IPC / Feather | Columns, in memory layout | Yes | Optional | Yes | Fast hand-over between programs |

**Why "splittable" matters.** Say you have one 10 GB file. If it can be split, 80 workers can each read a piece at the same time. A single `.csv.gz` file cannot be split: one worker must unzip it from start to end while the others wait. Remember Amdahl's law from Chapter 1? That one worker is the part that cannot be shared.

## 3.3 Inside a Parquet file

```mermaid
flowchart TB
    F[Parquet file] --> RG1[Row group 1<br/>a block of rows, often ~128 MB]
    F --> RG2[Row group 2]
    F --> FT[Footer: column types,<br/>plus min/max values for each block]
    RG1 --> C1[Column chunk: amount<br/>encoded and compressed]
    RG1 --> C2[Column chunk: district]
```

A Parquet file is cut into **row groups** (blocks of rows). Inside each row group, every column is stored separately. At the end of the file, a **footer** describes everything.

Four tricks make Parquet fast and small:

1. **Smart encoding.**
    - *Dictionary encoding:* "Gasabo", "Gasabo", "Huye" becomes 0, 0, 1 plus a small dictionary {0: Gasabo, 1: Huye}.
    - *Run-length encoding:* instead of "Gasabo" 5,000 times, store "Gasabo × 5000".
    - *Delta encoding:* for sorted times, store only the small differences between them.
2. **Compression** on top of that: Snappy (fast), ZSTD (smaller files) or GZIP (older).
3. **Reading only some columns.** If your question uses 2 columns, Parquet reads 2 columns. This is called **projection pushdown**.
4. **Skipping blocks.** The footer stores the smallest and largest value of each column in each row group. For a question like "trips after 1 June", any row group whose latest date is in May is skipped without being read. This is called **predicate pushdown**. It works best when the data is sorted by the column you filter on.

You can look inside a Parquet file with PyArrow:

```python
import pyarrow.parquet as pq

pf = pq.ParquetFile("data/yellow_2024_01.parquet")
print(pf.schema_arrow)            # the column names and types
print(pf.metadata)                # number of rows, number of row groups, etc.

rg = pf.metadata.row_group(0)     # the first row group
col = rg.column(rg.num_columns - 1)
print(col.path_in_schema)         # which column this is
print(col.compression)            # how it is compressed
print(col.statistics)             # min, max and number of missing values
```

None of this reads the actual data. It only reads the small footer, which is why it is instant even for huge files.

### Benchmark: CSV against Parquet

Let's measure the difference ourselves:

```python
import os
import time
import pandas as pd

df = pd.read_parquet("data/yellow_2024_01.parquet")

# Save the same data in several formats
df.to_csv("data/trips.csv", index=False)
for codec in ("snappy", "zstd", "gzip"):
    df.to_parquet(f"data/trips_{codec}.parquet", compression=codec)

# Read back only two columns from each file and time it
files = ["data/trips.csv", "data/trips_snappy.parquet",
         "data/trips_zstd.parquet", "data/trips_gzip.parquet"]
for f in files:
    start = time.perf_counter()
    if f.endswith(".csv"):
        pd.read_csv(f, usecols=["PULocationID", "fare_amount"])
    else:
        pd.read_parquet(f, columns=["PULocationID", "fare_amount"])
    seconds = time.perf_counter() - start
    size_mb = os.path.getsize(f) / 1e6
    print(f"{f:30s} {size_mb:8.1f} MB  {seconds:6.2f} s")
```

**What you will usually see:** Parquet files are 5 to 10 times smaller than CSV, and reading two columns is 10 to 50 times faster. CSV must read every character of every row, even the columns you do not want.

## 3.4 Apache Arrow: a common language for tables

Before Arrow, moving a table from pandas to Spark meant converting every value, one by one. It was slow.

**Apache Arrow** defines one standard way to lay out a table in memory, column by column. When two tools both understand Arrow (pandas, Polars, DuckDB, Spark, R and Julia all do), they can share the same memory with little or no copying.

```python
import pyarrow.parquet as pq
import pyarrow.compute as pc
import polars as pl
import duckdb

# Read two columns into an Arrow table
table = pq.read_table("data/yellow_2024_01.parquet",
                      columns=["PULocationID", "fare_amount"])
print(pc.mean(table["fare_amount"]))       # compute directly on Arrow

pl_df = pl.from_arrow(table)               # hand the table to Polars, almost free

# DuckDB can query the Python variable `table` by its name
print(duckdb.sql("SELECT PULocationID, avg(fare_amount) FROM table GROUP BY 1 LIMIT 5"))
```

**Notice the last line:** DuckDB runs SQL directly on the Python variable called `table`. This is possible because both use Arrow. In Spark, the setting `spark.sql.execution.arrow.pyspark.enabled=true` uses Arrow to speed up `toPandas()`.

## 3.5 Organising data into folders: partitioning

A big dataset is usually not one file. It is a tree of folders, where the **folder names tell you the values inside**. This style is called Hive-style partitioning:

```text
trips/
├── year=2024/
│   ├── month=01/part-0.parquet
│   ├── month=02/part-0.parquet
│   └── ...
└── year=2025/
    └── ...
```

If you ask for `year=2024 AND month=02`, the tool opens just one folder and ignores the rest. This is called **partition pruning**.

```python
import pyarrow as pa
import pyarrow.dataset as ds

# Add year and month columns, then write one folder per (year, month)
df["year"] = df.tpep_pickup_datetime.dt.year
df["month"] = df.tpep_pickup_datetime.dt.month
pq.write_to_dataset(pa.Table.from_pandas(df),
                    root_path="data/trips_part",
                    partition_cols=["year", "month"])

# Open the whole folder tree as one dataset
dataset = ds.dataset("data/trips_part", format="parquet", partitioning="hive")

# Only the month=2 folders are read
feb = dataset.to_table(filter=(ds.field("month") == 2), columns=["fare_amount"])
```

### How to choose partition columns

- Pick columns you **filter on most often**, such as date, country or district.
- Pick columns with a **small or medium number of values**. Never partition by user ID or transaction ID: you would create millions of tiny folders.
- Aim for files of about **100 MB to 1 GB** each.

**The small files problem.** Ten thousand files of 1 KB each are much slower to read than one file of 10 MB. The computer spends all its time finding and opening files instead of reading data. Storage systems also struggle to keep track of so many files.

## 3.6 Where the files live

| Storage | What it is |
|---|---|
| Your own disk | Fine for one machine |
| HDFS | The Hadoop Distributed File System. It cuts files into 128 MB blocks and keeps 3 copies of each block on different machines. Work is sent to the machines holding the blocks |
| Object storage (Amazon S3, Google Cloud Storage, Azure Blob, MinIO) | Today's default. Cheap, almost unlimited, reached over the internet. Storage and computing are separate |

Most Python tools read object storage directly:

```python
pd.read_parquet("s3://bucket/path/")              # pandas
duckdb.sql("SELECT * FROM 's3://bucket/file.parquet'")   # DuckDB
spark.read.parquet("s3a://bucket/path/")           # Spark
```

Many public datasets in this course live in free Amazon S3 buckets (see [Where to find big data](../resources/data-sources.md)).

## 3.7 Warehouses, lakes and lakehouses

| | Data warehouse | Data lake | Lakehouse |
|---|---|---|---|
| Where data lives | Inside a database product | Plain files (Parquet, JSON, images) in object storage | Plain files, **plus** a log that records every change |
| Rules on structure | Strict: the table structure is fixed before loading | Loose: you decide the structure when you read | Enforced, but can evolve |
| Update or delete rows? | Yes, safely | Difficult: you must rewrite files | Yes, safely |
| Kinds of data | Tables only | Anything | Anything |
| Examples | BigQuery, Snowflake, Redshift | S3 + Parquet | Delta Lake, Apache Iceberg, Apache Hudi |

A plain data lake has real problems:

- if two programs write to the same table at once, the table can be corrupted;
- deleting one person's records (which the law can require, see Chapter 13) means rewriting many files;
- there is no history, so you cannot see what the table looked like yesterday.

**Lakehouse table formats** fix this by keeping a **transaction log** next to the Parquet files. The log gives you:

- **safe changes:** a change is either fully done or not done at all, and readers never see half-written data;
- `UPDATE`, `DELETE` and `MERGE` (insert or update);
- **time travel:** read the table as it was at an earlier version;
- controlled changes to the table's structure.

You can try Delta Lake from Python without Spark, using the `deltalake` package:

```python
# pip install deltalake
from deltalake import write_deltalake, DeltaTable

small = df[["PULocationID", "fare_amount"]]

write_deltalake("data/trips_delta", small.head(1000))                    # version 0: 1000 rows
write_deltalake("data/trips_delta", small.iloc[1000:2000], mode="append")  # version 1: +1000 rows

dt = DeltaTable("data/trips_delta")
print("Current version:", dt.version(), "rows:", len(dt.to_pandas()))   # version 1, 2000 rows

old = DeltaTable("data/trips_delta", version=0)                         # time travel
print("Rows at version 0:", len(old.to_pandas()))                       # 1000 rows
```

Look inside the `data/trips_delta` folder: you will find the Parquet files plus a `_delta_log` folder. That log is what makes time travel possible.

## 3.8 NoSQL databases in one page

Not all big data is tables in files. **NoSQL** ("not only SQL") databases give up some features of classic databases in exchange for scale or flexibility.

| Family | How data is stored | Good at | Examples |
|---|---|---|---|
| Key-value | `key → value` | Very fast lookups, caching | Redis, DynamoDB |
| Document | JSON-like documents | Flexible, nested records | MongoDB, Couchbase |
| Wide-column | Rows grouped by key, with flexible columns | Very high write rates, time series | Cassandra, HBase, ScyllaDB |
| Graph | Nodes and links | Questions about relationships | Neo4j, JanusGraph |
| Search | An index of words | Full-text search, logs | Elasticsearch, OpenSearch |

Chapter 5 explains the CAP theorem, which describes the trade-offs these databases make.

## Lab 3: File formats in practice

!!! example "Lab notebook"
    Work through this lab in the notebook **`labs/notebooks/lab03_storage_formats.ipynb`** from the course repository, or [open it in Google Colab](https://colab.research.google.com/github/seknewna/big-data-analytics-aims/blob/main/labs/notebooks/lab03_storage_formats.ipynb). In class we do the core steps together; the steps below are the full lab, to finish on your own.

1. Run the CSV against Parquet benchmark above. Add Feather (`df.to_feather(...)`). Make a table with file size, write time, full read time and two-column read time.
2. Write three months of data partitioned by `year` and `month`. Time a query for one month, then a query that scans everything. Explain the difference.
3. Sort one month by `tpep_pickup_datetime` and write it with `row_group_size=100_000`. Look at the min and max of each row group. Then query one day with `pyarrow.dataset`. How many row groups were actually needed?
4. Create the small files problem on purpose: partition one month by both `PULocationID` and `DOLocationID`. Count the files and time a full read. What happened?

## Check yourself

1. Why does dictionary encoding work well for `payment_type` but badly for `trip_id`?
2. A colleague stores five years of data as one 400 GB `.csv.gz` file. Name three problems this causes.
3. What does a lakehouse format add on top of "Parquet files in S3"?

??? success "Answer to question 1"
    `payment_type` has only a handful of different values, so the dictionary is tiny and each row is stored as a small number. `trip_id` is different in every row, so the dictionary would be as big as the column itself.

## Further reading

- Apache Parquet documentation: [parquet.apache.org/docs](https://parquet.apache.org/docs/)
- Apache Arrow: [arrow.apache.org](https://arrow.apache.org/)
- Armbrust et al. (2021). *Lakehouse: A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics*. CIDR.
