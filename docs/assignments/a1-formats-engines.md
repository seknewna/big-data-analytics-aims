# A1: File formats and fast tools

**Chapters:** 1, 2, 3, 4 and 6 · **Data:** New York yellow taxi trips, 12 months (about 40 million rows) · **Time needed:** about 8 hours · **Released:** day 6 · **Due:** day 9

## Goal

Show, with real measurements, how the file format, the data types and the choice of tool change what one computer can do.

## Before you start: collect the data

Download the 12 monthly files with a script, not by clicking. It must skip files you already have, retry a failed download a few times with a growing pause, and record what it downloaded and when (Chapter 4). Put the script in `src/` and describe it in your README. This step is not marked separately, but it is required.

## Tasks

1. **Estimate before loading (10%).** Using only the file footers (PyArrow metadata, as in Chapter 3), report the number of rows, the columns and the compressed size of the 12 files. Then estimate how much memory pandas would need with its default data types. Show your calculation.
2. **Compare file formats (25%).** For one month, save the data as CSV, gzipped CSV, Parquet (with Snappy and with ZSTD compression) and Feather. For each, measure the file size, the time to write, the time to read everything, and the time to read only two columns. Present a table and explain the results using what you learned in Chapter 3.
3. **Data types (15%).** Load one month in pandas with default settings, then with better data types and `usecols`. Report how much memory each column saves.
4. **Partitioned folders (15%).** Save all 12 months as a dataset partitioned by `year` and `month`. Time a query for one month and compare it with a query that reads everything. Then show the small files problem by choosing a bad partition column on purpose.
5. **Three tools (25%).** Answer this question over all 12 months with Polars (lazy, streaming), DuckDB and Dask: *"For each pickup borough and hour of the day, what is the median fare per mile, and what share of trips are paid by card?"* Report the time and peak memory of each tool. Include the query plans, and point out where columns and filters are pushed down.
6. **Recommendation (10%).** In half a page, recommend a tool and a way of storing the files for a team that receives one new month of data every month and runs this kind of question every day.

## Checking your answers

Your three tools must give the same results (allowing for rounding). Include this check in your notebook.

## Going further (optional)

- Repeat task 5 with DuckDB reading the files directly from the internet, without downloading them.
- Sort the data by pickup time before saving, and show how many row groups DuckDB or PyArrow can then skip.
