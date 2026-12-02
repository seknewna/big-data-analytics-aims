# Cheat sheets

## The same task in five tools

Each tab below does the same job: keep trips with a positive fare, add a tip percentage, then compute the average tip percentage for each pickup zone. Compare them to see how the tools differ.

=== "pandas"
    ```python
    df = pd.read_parquet("trips.parquet", columns=["PULocationID", "fare_amount", "tip_amount"])
    out = (df[df.fare_amount > 0]
           .assign(tip_pct=lambda d: 100 * d.tip_amount / d.fare_amount)
           .groupby("PULocationID", as_index=False)["tip_pct"].mean())
    ```

=== "Polars"
    ```python
    out = (pl.scan_parquet("trips.parquet")
           .filter(pl.col("fare_amount") > 0)
           .with_columns((100 * pl.col("tip_amount") / pl.col("fare_amount")).alias("tip_pct"))
           .group_by("PULocationID").agg(pl.col("tip_pct").mean())
           .collect())
    ```

=== "DuckDB"
    ```python
    out = duckdb.sql("""
        SELECT PULocationID, avg(100 * tip_amount / fare_amount) AS tip_pct
        FROM 'trips.parquet' WHERE fare_amount > 0 GROUP BY 1
    """).df()
    ```

=== "Dask"
    ```python
    ddf = dd.read_parquet("trips.parquet", columns=["PULocationID", "fare_amount", "tip_amount"])
    ddf = ddf[ddf.fare_amount > 0]
    ddf["tip_pct"] = 100 * ddf.tip_amount / ddf.fare_amount
    out = ddf.groupby("PULocationID").tip_pct.mean().compute()
    ```

=== "PySpark"
    ```python
    out = (spark.read.parquet("trips.parquet")
           .filter(F.col("fare_amount") > 0)
           .withColumn("tip_pct", 100 * F.col("tip_amount") / F.col("fare_amount"))
           .groupBy("PULocationID").agg(F.avg("tip_pct").alias("tip_pct")))
    ```

## PySpark functions you will use often

| To do this | Write this |
|---|---|
| Refer to a column | `F.col("x")`, `df.x`, `df["x"]` |
| A fixed value | `F.lit(5)` |
| If / else | `F.when(cond, a).when(cond2, b).otherwise(c)` |
| Missing values | `F.coalesce(a, b)`, `df.fillna({...})`, `df.dropna(subset=[...])` |
| Text | `F.lower`, `F.trim`, `F.regexp_extract(col, pattern, 1)`, `F.split`, `F.concat_ws` |
| Dates | `F.to_date`, `F.to_timestamp`, `F.year`, `F.hour`, `F.date_trunc("week", ts)`, `F.datediff` |
| Arrays | `F.explode`, `F.size`, `F.array_contains`, `F.transform`, `F.filter` |
| JSON | `F.from_json(col, schema)`, `F.to_json`, `F.get_json_object` |
| Fast approximate statistics | `F.approx_count_distinct`, `F.percentile_approx` |
| Windows | `Window.partitionBy(...).orderBy(...)`, `F.lag`, `F.row_number`, `.rowsBetween(-6, 0)` |
| Broadcast a small table in a join | `df.join(F.broadcast(small), "key")` |
| See the query plan | `df.explain("formatted")` |

## Spark settings you will actually change

| Setting | Typical value | Why change it |
|---|---|---|
| `spark.driver.memory` | `4g` to `8g` on a laptop | On a laptop, all the work happens inside the driver |
| `spark.sql.shuffle.partitions` | `16` to `64` on a laptop; on a cluster, roughly data size ÷ 128 MB | The default of 200 is too many for small data |
| `spark.sql.adaptive.enabled` | `true` (the default) | AQE merges small partitions and handles skew |
| `spark.sql.autoBroadcastJoinThreshold` | `10MB` to `100MB` | Lets Spark broadcast slightly bigger tables |
| `spark.sql.execution.arrow.pyspark.enabled` | `true` | Makes `toPandas()` and pandas UDFs faster |
| `spark.jars.packages` | Package names | Adds Delta Lake, Kafka, Sedona or GraphFrames |

## Which tool should I use?

```mermaid
flowchart TD
    A{Does the data fit in memory<br/>with room to spare?} -->|Yes| P[pandas / Polars]
    A -->|No| B{Does it fit on one computer's disk,<br/>and is one computer fast enough?}
    B -->|Yes| C{Do you prefer SQL or DataFrames?}
    C -->|SQL| D[DuckDB]
    C -->|DataFrame| E[Polars lazy / streaming]
    B -->|No| F{Do you need the pandas or NumPy style,<br/>arrays, or your own Python functions?}
    F -->|Yes| G[Dask cluster]
    F -->|No| H[Spark cluster / cloud warehouse]
    A2{Does data arrive all the time<br/>and need a fast response?} -->|Yes| S[Kafka + Structured Streaming / Flink]
```

## Spark UI: where to look

| Tab | The question it answers |
|---|---|
| Jobs | Which action is slow? |
| Stages | Which stage is slow? Is there skew (the slowest task takes far longer than the median)? Spills to disk? A big shuffle? |
| Storage | What is cached, and how much memory does it use? |
| Environment | Which settings are really in use? |
| Executors | Memory use, time spent cleaning memory (GC), failed tasks |
| SQL / DataFrame | The query plan, with the number of rows at each step |

## Getting data from the web

| To do this | Write this |
|---|---|
| Call an API | `r = requests.get(url, params={...}, headers={...}, timeout=30)` |
| Stop on error codes | `r.raise_for_status()` |
| Read JSON | `data = r.json()` |
| Flatten nested JSON into a table | `pd.json_normalize(records)` |
| Retry with growing pauses | a `requests.Session` with `HTTPAdapter(max_retries=Retry(...))` (Chapter 4, section 4.5) |
| Read an API key safely | `os.environ["MY_API_KEY"]` |
| Next page from a `Link` header | `r.links.get("next", {}).get("url")` |
| Check robots.txt | `RobotFileParser(url).read()`, then `.can_fetch(agent, page_url)` |
| Parse HTML | `soup = BeautifulSoup(r.content, "html.parser")` |
| Find elements with CSS selectors | `soup.select("article.product_pod")`, `soup.select_one("p.price_color")` |
| Read an attribute / the text | `tag["href"]`, `tag.get_text()` |
| Make a relative link absolute | `urljoin(page_url, tag["href"])` |
| Read every HTML table on a page | `pd.read_html(io.StringIO(r.text))` |

**Polite collection, in one line:** prefer downloads and APIs, read the terms and robots.txt, identify yourself, go slowly, save the raw answers, and never collect personal data without a legal basis.
