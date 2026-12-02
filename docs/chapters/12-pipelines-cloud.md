# 12. Pipelines and the cloud

!!! abstract "What you will learn"
    - How to organise data processing in layers: raw, clean and ready-to-use.
    - How to write pipeline steps that can be safely re-run and tested.
    - What an orchestrator like Apache Airflow does: scheduling, retries and re-running past dates.
    - How Docker makes your work reproducible on any computer.
    - Which cloud services exist for big data, and how to keep costs down.

## 12.1 From notebook to pipeline

A notebook answers a question once. A **pipeline** answers it every day, automatically, without you sitting at the computer.

A good pipeline has these qualities:

| Quality | What it means | How to get it |
|---|---|---|
| **Safe to re-run** (idempotent) | Running it twice gives the same result, with no duplicates | Overwrite a whole day's folder instead of appending to it |
| **Incremental** | It only processes new data | Organise data by date and process one date at a time |
| **Observable** | You know when it fails, and why | Logs, metrics, alerts |
| **Tested** | Both code and data are checked | Unit tests for functions, quality checks for data |
| **Reproducible** | Same inputs and code give the same outputs, on any computer | Git, fixed package versions, containers |

The word **idempotent** sounds complicated, but the idea is simple. Pressing a lift button once or five times has the same effect: the lift comes once. A good pipeline step behaves like that.

## 12.2 ETL, ELT and the medallion layers

- **ETL** (Extract, Transform, Load): clean the data first, then load it into a warehouse. The traditional approach.
- **ELT** (Extract, Load, Transform): load the raw data first into cheap storage, then clean it there. The modern default. Storage is cheap, and if your cleaning rules change, you can re-process the raw data.

A popular way to organise an ELT lake is the **medallion architecture**, with three layers named after medals:

```mermaid
flowchart LR
    SRC[Sources:<br/>APIs, files, databases, streams] --> B[(Bronze<br/>raw data, exactly as received,<br/>never changed)]
    B --> S[(Silver<br/>cleaned, correct types,<br/>no duplicates, joined)]
    S --> G[(Gold<br/>summaries and features<br/>for dashboards and models)]
```

- **Bronze** is your safety copy. If you find a bug in your cleaning code, you can always rebuild silver and gold from bronze.
- **Silver** is clean, trustworthy data.
- **Gold** is ready to use: daily totals, indicators, model features.

Here are two pipeline steps written as functions:

```python title="pipeline/steps.py"
from pyspark.sql import DataFrame, functions as F

def bronze_to_silver(raw: DataFrame) -> DataFrame:
    """Clean raw taxi trips."""
    return (
        raw
        .withColumn("pickup_ts", F.to_timestamp("tpep_pickup_datetime"))
        .withColumn("dropoff_ts", F.to_timestamp("tpep_dropoff_datetime"))
        .filter(F.col("fare_amount").between(0, 1000))            # remove impossible fares
        .filter(F.col("dropoff_ts") > F.col("pickup_ts"))         # drop-off must come after pickup
        .dropDuplicates(["VendorID", "pickup_ts", "dropoff_ts",   # the same trip reported twice
                         "PULocationID", "DOLocationID"])
        .withColumn("ds", F.to_date("pickup_ts"))                 # ds = "date stamp", used for folders
    )

def silver_to_gold(silver: DataFrame) -> DataFrame:
    """Daily number of trips and revenue for each pickup zone."""
    return (
        silver.groupBy("ds", "PULocationID")
              .agg(F.count("*").alias("trips"),
                   F.sum("total_amount").alias("revenue"))
    )
```

**Why write steps as functions?** Because a function can be tested on a tiny, hand-made table, and reused in a notebook, in a scheduled job, or in a test.

### Making a step safe to re-run

```python
# Only replace the folders for the dates we write, and leave the other dates alone
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

(silver_to_gold(silver.filter(F.col("ds") == run_date))   # process one day
   .write.mode("overwrite")                                # replace that day's results
   .partitionBy("ds")
   .parquet("lake/gold/zone_daily"))
```

If this runs twice for the same date, the second run simply replaces the first. With `mode("append")` instead, the second run would add a duplicate copy of the whole day.

## 12.3 Testing the code and the data

### Unit tests

A **unit test** runs a function on a tiny example where you know the right answer. The `pytest` tool finds and runs all the tests for you.

```python title="tests/test_steps.py"
import pytest
from pyspark.sql import SparkSession
from pipeline.steps import bronze_to_silver

@pytest.fixture(scope="session")
def spark():
    """One small Spark session shared by all tests."""
    return SparkSession.builder.master("local[1]").appName("tests").getOrCreate()

def test_negative_fares_removed(spark):
    # A single trip with a negative fare: it should be removed
    raw = spark.createDataFrame(
        [(1, "2024-01-01 10:00:00", "2024-01-01 10:10:00", -5.0, 1, 2)],
        ["VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
         "fare_amount", "PULocationID", "DOLocationID"],
    )
    assert bronze_to_silver(raw).count() == 0
```

Run all tests with `pytest` in the terminal. If someone later changes `bronze_to_silver` and breaks it, this test fails immediately.

### Data quality checks

Code can be correct and the data still wrong: a source sends an empty file, or a column suddenly fills with nulls. So we also check the **data** after each run:

```python
def check(df, run_date):
    problems = []
    n = df.count()

    if n == 0:
        problems.append("no rows")

    nulls = df.filter(F.col("PULocationID").isNull()).count()
    if nulls / max(n, 1) > 0.01:                    # more than 1% missing zones
        problems.append(f"{nulls} rows with no zone")

    if df.filter(F.col("trips") < 0).count():
        problems.append("negative trip counts")

    if problems:
        raise ValueError(f"Data quality failed for {run_date}: {problems}")
```

Raising an error stops the pipeline, so bad data never reaches the gold layer or a dashboard. Libraries such as **Great Expectations**, **Soda** and **pandera** make these checks easier to write and report.

## 12.4 Orchestration with Apache Airflow

An **orchestrator** runs your pipeline steps in the right order, on a schedule. It retries steps that fail, sends alerts, and can re-run the pipeline for past dates. Re-running for past dates is called a **backfill**.

In Airflow, a pipeline is a **DAG** (a graph of tasks with arrows showing their order), written in Python:

```python title="dags/taxi_daily.py"
from datetime import datetime, timedelta
from airflow.sdk import dag, task      # Airflow 3. In Airflow 2: from airflow.decorators import dag, task

@dag(
    schedule="@daily",                       # run once a day
    start_date=datetime(2024, 1, 1),
    catchup=False,                           # do not automatically run all the past days
    default_args={"retries": 2,              # if a task fails, try twice more
                  "retry_delay": timedelta(minutes=10)},
    tags=["aims-bda"],
)
def taxi_daily():

    @task
    def ingest(ds=None):         # Airflow fills in ds, the date being processed
        ...                      # download the raw files for date ds into bronze

    @task
    def to_silver(ds=None):
        ...                      # run the bronze_to_silver step for date ds

    @task
    def to_gold(ds=None):
        ...

    @task
    def quality(ds=None):
        ...                      # run the data quality checks

    ingest() >> to_silver() >> to_gold() >> quality()   # >> means "then"

taxi_daily()
```

**How to read it:** four tasks, run in order, once a day. Airflow passes each task the date it is processing (`ds`). That is what makes backfills possible: to re-process the first week of January, Airflow simply runs the same tasks with seven different dates.

Other tools you may meet: **Prefect** and **Dagster** (modern, Python-friendly orchestrators), **dbt** (for SQL transformations with built-in tests), and cloud schedulers such as Databricks Workflows, AWS Step Functions and Google Cloud Composer.

## 12.5 Reproducibility with Docker

"It works on my computer" is a common problem. Docker solves it. A **container** packages your code together with Python, Java, every library and every system tool it needs, into one **image**. The image runs the same way on any computer.

```dockerfile title="Dockerfile"
# Start from a small official Python image
FROM python:3.12-slim

# Install Java, which Spark needs
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Install the Python libraries first (Docker caches this step, so rebuilds are faster)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy our code
COPY pipeline/ pipeline/

# What runs when the container starts
CMD ["python", "-m", "pipeline.run", "--date", "today"]
```

Build the image once, then run it:

```bash
docker build -t taxi-pipeline .                              # build an image named taxi-pipeline
docker run --rm -v "$PWD/lake:/app/lake" taxi-pipeline       # run it, sharing the lake folder
```

The `-v` option connects a folder on your computer to a folder inside the container, so the results are saved on your disk.

## 12.6 Big data in the cloud

| What you need | AWS | Google Cloud | Azure | Open or multi-cloud |
|---|---|---|---|---|
| File storage | S3 | Cloud Storage | Blob / ADLS Gen2 | MinIO |
| Managed Spark | EMR, Glue | Dataproc | HDInsight, Synapse, Fabric | Databricks (on all clouds) |
| SQL warehouse, no servers to manage | Athena, Redshift Serverless | BigQuery | Synapse, Fabric | Snowflake, MotherDuck |
| Streaming | Kinesis, MSK (Kafka) | Pub/Sub, Dataflow | Event Hubs | Confluent, Redpanda |
| Orchestration | MWAA (Airflow), Step Functions | Cloud Composer | Data Factory | Airflow, Dagster, Prefect |

### Free and low-cost options for students

- **Google BigQuery sandbox:** a free monthly allowance of queries, with many public datasets already loaded (GDELT, GitHub, Wikipedia, NOAA weather).
- **Databricks Free Edition:** Spark notebooks and SQL, with no cluster to set up.
- **Google Colab:** free notebooks, good for Polars, DuckDB, Dask and Spark in local mode.
- **Kaggle Notebooks:** free CPUs and GPUs, with many datasets attached.
- **Education credits:** AWS, Google Cloud and Azure all have programmes for universities. They change often, so check each provider.

### Keeping costs down

Roughly, a cloud bill is made of:

\[
\text{cost} \approx \text{computing time} \times \text{price per machine} + \text{storage} \times \text{months} + \text{data scanned} + \text{data downloaded out of the cloud}
\]

Habits that save money:

- store data as **Parquet**, not CSV, so queries scan less;
- **partition and filter** so you read only what you need;
- set clusters to **shut down automatically** when idle;
- use cheaper **spot / preemptible** machines for Spark jobs that can tolerate interruptions;
- keep your computing **in the same region as your data**.

Cloud regions in Africa (AWS Cape Town `af-south-1`, Azure South Africa, Google Johannesburg) are faster to reach from Kigali, and may matter for laws about where personal data can be stored (Chapter 13).

## Lab 12: A small production pipeline

!!! example "Lab notebook"
    Work through this lab in the notebook **`labs/notebooks/lab12_pipelines.ipynb`** from the course repository, or [open it in Google Colab](https://colab.research.google.com/github/seknewna/big-data-analytics-aims/blob/main/labs/notebooks/lab12_pipelines.ipynb). In class we do the core steps together; the steps below are the full lab, to finish on your own.

Build a daily pipeline for the taxi data (pretend each date arrives on its own day) or for a dataset of your choice.

1. **Bronze:** copy the raw monthly files, unchanged.
2. **Silver:** clean and remove duplicates. Save partitioned by `ds`.
3. **Gold:** daily totals per zone.
4. Write three unit tests with pytest, and three data quality checks.
5. Make the gold step safe to re-run: run the same date twice and show that the number of rows does not change.
6. **Optional:** schedule it with Airflow (`pip install apache-airflow`, then `airflow standalone`) or Prefect, and run a backfill for one week.
7. Put the pipeline in a Docker image and explain in the README how to run it.

## Check yourself

1. Why is `mode("append")` dangerous in a daily job that might be retried?
2. What is a backfill, and why does it require steps that are safe to re-run?
3. Is it cheaper to keep a cluster running all day, or to start it for 2 hours a day? Make a rough estimate.

??? success "Answer to question 1"
    If the job fails halfway and is retried, or someone runs it twice by mistake, `append` adds the same day's data a second time. Every total for that day doubles, and nothing warns you. Overwriting that day's folder avoids this.

## Further reading

- Reis and Housley. *Fundamentals of Data Engineering*. O'Reilly.
- Apache Airflow documentation: [airflow.apache.org/docs](https://airflow.apache.org/docs/)
- Google's *Site Reliability Engineering* book, chapter on data processing pipelines (free online).
