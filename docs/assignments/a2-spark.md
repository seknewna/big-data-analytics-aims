# A2: MapReduce and Spark

**Chapters:** 5, 7 and 8 · **Data:** Wikipedia hourly page views, 3 days in a row (72 files, about 3.5 GB compressed) · **Time needed:** 8 to 10 hours · **Released:** day 8 · **Due:** day 11

## Goal

Do the same analysis twice: first with your own MapReduce engine, then with Spark. Then make the Spark job faster, using query plans and the Spark UI as evidence.

## Tasks

1. **MapReduce by hand (20%).** Use `minimr.py` from Chapter 5 on **one** day of data to compute the total views for each language edition (the start of the `domain_code`, for example `en` or `rw`). Use a correct combiner. Report how many intermediate `(key, value)` pairs are created with and without the combiner.
2. **Loading with Spark (15%).** Read all 3 days with a schema you write yourself. Extract the date and the hour from the file names. Save the result as Parquet, partitioned by date. Compare the size of the raw files and the Parquet files.
3. **Analysis (30%).**
    1. The 25 most viewed pages per day on `rw`, `sw`, `fr` and `en` Wikipedia (leave out `Main_Page`, `Special:` pages and similar).
    2. Using window functions: the 20 English pages whose views grew the most from one day to the next, in relative terms, with at least 10,000 views on the second day. Find the news events behind three of them.
    3. For 5 languages of your choice, the share of daily views that falls in each hour of the day. What do the differences tell you about time zones?
4. **Making it faster (25%).** Take your slowest query. Show its `explain("formatted")` output and Spark UI screenshots before and after at least two improvements (for example a broadcast join, partition pruning, removing a UDF, changing the number of shuffle partitions, or caching). Measure how much faster it became.
5. **Reflection (10%).** Compare doing this analysis with MapReduce and with Spark: lines of code, running time, and how easy each was to reason about.

## Notes

- If 3 days is too much for your computer, use 1 day and say so. The marking focuses on your method.
- On Databricks Free Edition, upload a smaller set of files to a volume, or download them from the web address inside a notebook.
