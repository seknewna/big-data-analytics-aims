# Lab notebooks

One notebook per chapter, used in class. Each one has short explanations, code to run, and **✏️ Your turn** cells to complete.

| Lab | Notebook | Needs internet in class? |
|---|---|---|
| 1 | `notebooks/lab01_what_is_big_data.ipynb` | No (with the shared data) |
| 2 | `notebooks/lab02_python_at_scale.ipynb` | No |
| 3 | `notebooks/lab03_storage_formats.ipynb` | No |
| 4 | `notebooks/lab04_apis_scraping.ipynb` | **Yes** |
| 5 | `notebooks/lab05_mapreduce.ipynb` | No |
| 6 | `notebooks/lab06_polars_duckdb_dask.ipynb` | No |
| 7 | `notebooks/lab07_spark_basics.ipynb` | No |
| 8 | `notebooks/lab08_spark_sql.ipynb` | No |
| 9 | `notebooks/lab09_streaming.ipynb` | Only Part 5 (live Wikipedia edits) |
| 10 | `notebooks/lab10_geospatial.ipynb` | No |
| 11 | `notebooks/lab11_text_networks.ipynb` | No |
| 12 | `notebooks/lab12_pipelines.ipynb` | No |
| 13 | `notebooks/lab13_privacy.ipynb` | No |

## Before you start

1. Run `python labs/check_setup.py` and fix anything that says FAIL.
2. Get the lab data: copy the folder your instructor shares and set `BDA_DATA` to it, or run `python labs/download_data.py`.
3. **Work on a copy of each notebook** (for example `lab01_what_is_big_data_mine.ipynb`). Then `git pull` can bring you updates without conflicts.

## Files in this folder

- `bda.py`: shared helpers (where the data is, polite downloads, starting Spark). Every notebook imports it.
- `download_data.py`: downloads all lab data once.
- `check_setup.py`: checks your computer is ready.
- `minimr.py`, `wordcount.py`: the small MapReduce engine from Chapter 5.
- `docker-compose.yml`: a ready-made environment with JupyterLab and Spark.
