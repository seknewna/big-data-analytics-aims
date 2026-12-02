# Glossary

Short, plain explanations of the words used in this course, in alphabetical order.

Action
:   A Spark command that makes the work actually happen and returns a result or saves output, such as `count`, `collect` or `write`. Compare with *transformation*.

Adaptive Query Execution (AQE)
:   A Spark feature that improves a query's plan while it is running, using real statistics from the parts that have already finished.

Amdahl's law
:   A rule that says how much faster a job can get with more workers. The part of the job that cannot be shared sets the limit: \(S = 1/((1-p) + p/N)\).

Apache Arrow
:   A standard way of laying out tables in memory, column by column. Tools that understand Arrow can share data without copying it.

API
:   Application Programming Interface. A service that answers requests from programs, usually by sending back JSON. For example, the World Bank API returns indicators for any country.

Broadcast join
:   A way of joining tables in which the small table is copied to every machine, so the big table does not have to move.

CAP theorem
:   When the network between parts of a distributed database fails, the database must choose between giving correct, up-to-date answers (consistency) and always giving an answer (availability).

Checkpoint
:   Saved progress. In streaming, it records what has been processed so a job can restart after a crash. It is also used to shorten a long lineage.

Columnar storage
:   Storing each column of a table together, instead of each row. It is much faster for analysis questions that read only a few columns.

Combiner
:   A small "reduce" step run on each machine before the shuffle, so less data is sent over the network.

DAG
:   Directed acyclic graph. A plan of tasks with arrows showing which task must finish before another can start. Used by Spark, Dask and Airflow.

Data lake / Lakehouse
:   A data lake keeps raw files in cheap cloud storage. A lakehouse adds a transaction log (Delta Lake, Iceberg, Hudi) on top, so files can be updated safely, like a database table.

Differential privacy
:   A way of publishing results with carefully added noise, so the result barely changes whether or not any one person's data is included.

Driver / Executor
:   In Spark, the driver is the "manager" that plans the work and hands out tasks. Executors are the "workers" that run the tasks.

Event time / Processing time
:   Event time is when something actually happened. Processing time is when our system received it. They can differ a lot when data arrives late.

Exponential backoff
:   Waiting longer after each failed attempt before trying again (1 second, then 2, then 4, ...), so a struggling server has time to recover.

H3
:   A grid of hexagons that covers the whole Earth, in 16 sizes. Each hexagon has an ID, which makes map data easy to group and join.

HTML
:   The language web pages are written in: text organised into nested tags such as `<p>` and `<a>`, with attributes such as `class` and `href`. Web scraping reads data out of HTML.

HTTP status code
:   A number the server sends back with every response: 2xx means success, 4xx means a problem with your request (404 not found, 429 too many requests), 5xx means a problem on the server.

Idempotent
:   An operation that gives the same result whether it runs once or several times. Essential for steps that may be retried.

JSON
:   A simple text format made of lists and dictionaries, used by most APIs. It maps directly to Python lists and dictionaries.

Lazy evaluation
:   Waiting to do any work until a result is actually needed. This lets the tool look at the whole plan and run it in the smartest way.

Lineage
:   The "recipe" of steps that produced a dataset. Spark uses it to rebuild lost pieces of data after a failure.

MapReduce
:   A way of writing programs as two functions, map and reduce. The framework takes care of spreading the work, moving data and recovering from failures.

Mergeable statistic
:   A summary whose results on separate pieces of data can be combined into the exact overall result. Sum, count, mean (through sum and count) and variance are mergeable. The median is not.

Pagination
:   Splitting a large API answer into pages that must be requested one after another, using page numbers, offsets or a token.

Parquet
:   An open file format that stores data by column, with compression and small summaries (min, max) for each block. The standard format for analysis.

Partition
:   This word has four meanings in big data: (1) one piece of a distributed dataset, handled by one task; (2) a folder in a partitioned dataset, such as `year=2024/`; (3) a network split, in the CAP theorem; (4) one part of a Kafka topic.

Predicate pushdown / Projection pushdown
:   Applying filters (predicates) and column selection (projection) while reading the file, so less data is read.

Rate limit
:   The maximum number of requests a server accepts from one user in a given time, for example 10 per second. Going faster returns a 429 error.

robots.txt
:   A file at the root of a website that says which pages automated programs may visit, and sometimes how long to wait between requests.

Shuffle
:   Moving data between machines so that all rows with the same key end up in the same place. Needed for grouping, joining and sorting. It is the most expensive step in most jobs.

Sketch
:   A small summary of a large stream of data that answers questions approximately, such as HyperLogLog (distinct counts) or Count-Min Sketch (frequencies).

Skew
:   When a few keys have far more rows than the others, so a few tasks do most of the work and slow everything down.

Transformation
:   A Spark command that describes a new dataset made from an existing one, such as `select`, `filter` or `join`. Nothing runs until an *action* is called.

User-Agent
:   A request header that tells the server which program is calling. A clear User-Agent with a contact address is polite and often required.

Watermark
:   In streaming, a rule about how long to wait for late data. Windows older than the watermark are final, and their memory can be freed.

Web scraping
:   Downloading web pages made for people and extracting data from their HTML with a program. Used when there is no download or API.
