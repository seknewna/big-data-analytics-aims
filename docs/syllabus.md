# Syllabus and schedule

## What this course is about

Some datasets are too big for one computer's memory. Others arrive too fast for ordinary tools. Many are not even sitting in a file waiting for you: you must collect them from websites and online services. This course teaches you how to collect, store, process and analyse such data with Python.

You will learn the main ideas behind distributed computing and modern file formats. You will use the Python big data tools: PyArrow, Polars, DuckDB, Dask and PySpark. Then you will apply them to live data streams, maps and satellite images, and text, with a focus on African and Rwandan data.

## What you will be able to do

By the end of the course, you will be able to:

1. **Explain** what makes data "big", and the trade-offs of using many computers (scaling up or out, the CAP theorem, Amdahl's law, keeping work close to the data).
2. **Collect** data from web APIs and websites reliably and responsibly: handling pages of results, API keys, rate limits and failures, and respecting the rules of each source.
3. **Measure** how fast your Python code runs and how much memory it uses, and choose the right tool for the size of your data.
4. **Organise** data well, using Parquet files, partitioned folders and lakehouse tables (Delta Lake or Apache Iceberg).
5. **Write** analyses with MapReduce and with Apache Spark, and make Spark jobs faster by reading their plans.
6. **Process** live data streams using windows and watermarks.
7. **Analyse** large map, satellite, text and network datasets.
8. **Judge** the ethical, legal and privacy questions raised by big data projects, including Rwanda's Law No. 058/2021 on the protection of personal data and privacy.

Machine learning at scale is offered as an [optional extra chapter](chapters/14-ml-at-scale-optional.md) for students who want to explore it on their own.

## What you should know before starting

- Python programming (functions, loops, list comprehensions), pandas and NumPy.
- Basic probability and statistics.
- Basic use of the command line. Git is helpful, and is reviewed in the setup guide.

## How the course runs

The course lasts **three weeks, Monday to Friday: 15 sessions of 2 hours each, 30 hours in total.** Every session has the same shape:

| Time | What happens |
|---|---|
| 0:00 to 0:10 | Recap and a 3-question quiz on the previous session |
| 0:10 to 1:00 | Ideas: the main concepts of the day's chapter |
| 1:00 to 1:50 | Guided lab in the chapter's notebook: the instructor types live, everyone types along, with short "Your turn" exercises |
| 1:50 to 2:00 | Wrap-up, questions, and what to read before next time |

Each chapter has more material than fits in 2 hours. So for each day, the schedule shows what is **taught in class** and what you **finish or read on your own**. Plan for about 3 hours of independent work per day (reading, finishing labs, assignments and the capstone). Tutors are available in the evenings.

## Daily schedule

Week 1 is days 1 to 5, week 2 is days 6 to 10, and week 3 is days 11 to 15.

### Week 1: foundations, on one computer

| Day | Chapter | In class | On your own | Deadlines |
|---|---|---|---|---|
| 1 | [1. What is big data?](chapters/01-introduction.md) | The 5 Vs, estimating sizes, speeds of memory and disk, one big computer or many, Amdahl's law. Lab: check your setup, Lab 1 steps 1 to 3 | History of the tools, the project life cycle; finish Lab 1. Set up Docker or Colab if the local install failed | |
| 2 | [2. Python at scale](chapters/02-python-at-scale.md) | Measuring, vectorised code, data types, reading in chunks, mergeable statistics. Lab 2 steps 1 to 4 | Section 2.5 on using all cores; Lab 2 step 5 | |
| 3 | [3. Storing data well](chapters/03-storage-formats.md) | Rows or columns, inside Parquet, partitioned folders, the small files problem. Lab 3 steps 1 and 2 | Sections 3.4 (Arrow), 3.7 (lakehouses) and 3.8 (NoSQL); Lab 3 steps 3 and 4 | Capstone groups formed |
| 4 | [4. Collecting data: APIs and web scraping](chapters/04-apis-scraping.md) | How the web works, calling APIs with `requests`, JSON, pagination, keys, rate limits, retries, scraping with BeautifulSoup, the rules of scraping. Lab 4 steps 1 and 4 | Sections 4.6 (parallel requests) and 4.7 (JavaScript pages, Scrapy); Lab 4 steps 2, 3, 5 and 6 | |
| 5 | [5. Distributed computing](chapters/05-distributed-computing.md) | What a cluster looks like, narrow and wide operations, shuffles, MapReduce, combiners, CAP. Lab 5 steps 1 and 2 | Section 5.5 on failures; Lab 5 steps 3 to 5 | |

### Week 2: Apache Spark and special kinds of data

| Day | Chapter | In class | On your own | Deadlines |
|---|---|---|---|---|
| 6 | [6. Polars, DuckDB and Dask](chapters/06-polars-duckdb-dask.md) | Lazy evaluation and pushdowns; Polars and DuckDB in depth; a short look at Dask. Lab 6 with two tools | The Dask section; Lab 6 with the other tools | **A1 released**; **capstone proposal due** |
| 7 | [7. Spark basics](chapters/07-spark-fundamentals.md) | Driver and executors, transformations and actions, DataFrames, `explain()`, the Spark UI. Lab 7 steps 1 to 5 | Sections 7.4 (RDDs) and 7.10 (UDFs); Lab 7 steps 6 and 7 | |
| 8 | [8. Spark SQL and making Spark fast](chapters/08-spark-sql-performance.md) | Window functions, how Spark joins tables and broadcast joins, skewed data and salting, the checklist. Lab 8, in-class steps | Sections 8.2 (nested data), 8.3 (the optimiser), 8.6 (spills) and 8.8 (Delta Lake); Lab 8, steps on your own | **A2 released** |
| 9 | [9. Streaming data](chapters/09-streaming.md) | Event time and processing time, windows, watermarks, Structured Streaming on live Wikipedia edits. Lab 9 steps 1 and 2 | Sections 9.3 (Kafka) and 9.6 (sketches); Lab 9 steps 3 to 5 | **A1 due** |
| 10 | [10. Maps and satellite data](chapters/10-geospatial.md) | Vector and raster data, coordinate systems, H3 hexagons, xarray and Dask on CHIRPS rainfall. Lab 10 steps 1 and 3 on a small area | Section 10.5 (spatial SQL and Sedona), satellite images with STAC | **Choice assignment released**; capstone data check-in |

### Week 3: networks, real projects, responsibility and the capstone

| Day | Chapter | In class | On your own | Deadlines |
|---|---|---|---|---|
| 11 | [11. Text and networks](chapters/11-text-graph.md) | TF-IDF and the hashing trick, the idea of MinHash, PageRank as repeated MapReduce. Lab 11 steps 2 and 3 | Topics with LDA, embeddings, GraphFrames; Lab 11 steps 4 to 6 | **A2 due** |
| 12 | [12. Pipelines and the cloud](chapters/12-pipelines-cloud.md) | Bronze, silver and gold layers, steps that are safe to re-run, testing data, orchestration, cloud costs. Lab 12 steps 1 to 3 | Airflow and Docker; organise your capstone as a pipeline | |
| 13 | [13. Ethics, privacy and the law](chapters/13-ethics-governance.md) | Re-identification, k-anonymity, differential privacy, fairness checks, Rwanda's Law No. 058/2021. Lab 13 steps 1 and 3 | Case studies; the data protection note for your capstone | **Choice assignment due** |
| 14 | Capstone clinic | Each group presents its progress in 5 minutes and gets feedback; the instructor and tutors help groups one by one | Finish the report and slides | |
| 15 | Capstone presentations | 8 minutes plus 2 minutes of questions per group | | **Capstone due** |

!!! note "Spark SQL now fits in one session"
    To make room for Chapter 4, Chapter 8 is taught in a single session. Class time goes to the four topics students use most (window functions, joins, skew and the checklist). The rest is reading, and A2 gives plenty of practice.

!!! info "Chapter 14 is optional"
    [Machine learning at scale](chapters/14-ml-at-scale-optional.md) is not taught in class and not assessed. It is there for students who want to explore it after the course, or use it in their capstone. An [optional practice exercise](assignments/optional-ml.md) goes with it.

!!! tip "If the class falls behind"
    Make **Chapter 11 self-study** and use day 11 to catch up. No assignment depends on Chapter 11, so nothing assessed is lost.

!!! note "Presentation time"
    With 2 hours on day 15, at 10 minutes per group, there is room for **up to 11 groups**. For a larger class, use groups of 3 rather than 2, or start some presentations during the day 14 clinic.

## Assessment

| Part | Weight |
|---|---|
| [A1](assignments/a1-formats-engines.md): File formats and fast tools (everyone) | 15% |
| [A2](assignments/a2-spark.md): MapReduce and Spark (everyone) | 15% |
| Choice assignment: **one** of [A3](assignments/a3-streaming.md) Streaming or [A4](assignments/a4-geospatial.md) Geospatial data for Rwanda | 15% |
| [Capstone project](assignments/capstone.md) (groups of 2 or 3) | 45% |
| Daily quizzes and lab participation | 10% |

The marking criteria are in [Assignments](assignments/index.md) and [Capstone](assignments/capstone.md).

## Course rules

- **Working together.** You are encouraged to discuss ideas with each other. But the code and reports you hand in must be your own (or your group's, for the capstone). Say where you got any code you adapted, including from AI assistants, and what you used them for.
- **Others must be able to re-run your work.** Every submission is a Git repository with a `README.md`, a list of packages (`requirements.txt` or `environment.yml`) and instructions that let the instructor run your code.
- **Fair computing.** Every assignment can be done on a laptop with 8 GB of memory, on Google Colab, or on the Databricks Free Edition. Bigger runs are welcome but never required.

## Recommended books

- Chambers, B. and Zaharia, M. *Spark: The Definitive Guide*. O'Reilly.
- Damji, J., Wenig, B., Das, T. and Lee, D. *Learning Spark* (2nd edition). O'Reilly.
- Kleppmann, M. *Designing Data-Intensive Applications*. O'Reilly. (A second edition is in preparation; either edition is fine.)
- Leskovec, J., Rajaraman, A. and Ullman, J. *Mining of Massive Datasets*. Free at [mmds.org](http://www.mmds.org/).

More in [Further reading](resources/reading.md).
