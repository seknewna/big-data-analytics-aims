# Setting up your computer

!!! tip "Then go through the checklist"
    When your tools are installed, finish with the [Before day 1](before-day-1.md) checklist: clone the course repository, run the setup check, and get the lab data.

There are three ways to get ready for the labs. Pick **one** to start with. You can add the others later.

| Option | Best for | Cost | Runs Spark? |
|---|---|---|---|
| A. Python on your own computer | Daily work, working offline | Free | Yes, once Java is installed |
| B. Docker | Everyone in the class having exactly the same setup | Free | Yes, already included |
| C. Notebooks in the cloud (Google Colab, Databricks Free Edition) | Older laptops, unreliable power or internet | Free | Yes |

## Option A: Python on your own computer

### Step 1. Install Java (only needed for Spark)

Spark is written in a language that runs on Java, so it needs **Java 17 or 21** installed.

=== "Ubuntu / WSL"
    ```bash
    sudo apt update && sudo apt install -y openjdk-17-jdk   # install Java 17
    java -version                                           # check: should mention 17
    ```

=== "macOS"
    ```bash
    brew install openjdk@17     # needs Homebrew (brew.sh)
    java -version
    ```

=== "Windows"
    We strongly recommend installing **WSL2** (Windows Subsystem for Linux) with Ubuntu, then following the Ubuntu instructions. Running Spark directly on Windows needs extra configuration that wastes lab time.

### Step 2. Install the course packages

=== "conda / mamba"
    ```bash
    conda env create -f environment.yml   # create an environment called "bda" with every package
    conda activate bda                    # switch to it (do this every time you open a terminal)
    ```

=== "uv (fast, works like pip)"
    ```bash
    pip install uv
    uv venv .venv                         # create a virtual environment in the .venv folder
    source .venv/bin/activate             # switch to it
    uv pip install -r requirements.txt    # install every package in the list
    ```

Both files are in the course repository. The main packages are:

```text title="requirements.txt"
numpy
pandas
pyarrow
polars
duckdb
dask[complete]
pyspark>=4.0
scikit-learn
matplotlib
seaborn
jupyterlab
memory_profiler
numba
geopandas
h3>=4
xarray
rioxarray
netCDF4
networkx
requests
beautifulsoup4
lxml
faker
deltalake
pytest
```

### Step 3. Check that everything works

Run this in a notebook or a Python file:

```python
import sys, pandas, pyarrow, polars, duckdb, dask, pyspark

print(sys.version)                                   # your Python version
for m in (pandas, pyarrow, polars, duckdb, dask, pyspark):
    print(f"{m.__name__:10s} {m.__version__}")       # each package and its version

# Start a small Spark session and add up the numbers 0 to 999,999
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("check").master("local[*]").getOrCreate()
print(spark.range(1_000_000).selectExpr("sum(id)").first())
spark.stop()
```

The last line should print `Row(sum(id)=499999500000)`. If you see this, Spark and Java are working.

**Optional, for Chapter 4:** to scrape pages built with JavaScript, also run `pip install playwright scrapy`, then `playwright install chromium`.

## Option B: Docker

Docker runs a ready-made environment inside your computer, so every student has exactly the same setup. Install [Docker Desktop](https://www.docker.com/products/docker-desktop/) (or Docker Engine on Linux). Then, from the course repository folder:

```bash
cd labs
docker compose up
```

Open the web address printed in the terminal (it contains a login code). Your `labs/` folder is shared with the container at `/home/jovyan/work`, so your notebooks are saved on your own disk. While Spark is running, its monitoring page (the Spark UI) is at <http://localhost:4040>.

## Option C: notebooks in the cloud

### Google Colab

```python
!pip install -q pyspark polars duckdb h3    # the "!" runs a terminal command from the notebook
!java -version                              # Java is already installed on Colab
```

Colab deletes your files when the session ends. Save your work to Google Drive:

```python
from google.colab import drive
drive.mount("/content/drive")     # your Drive appears as the folder /content/drive
```

### Databricks Free Edition

Databricks offers a free edition that runs Spark for you. Sign up at [databricks.com](https://www.databricks.com/learn/free-edition). In a Databricks notebook, a Spark session called `spark` already exists. Do **not** create your own with `SparkSession.builder`.

!!! warning "Free limits"
    Free plans limit how much computing and storage you can use, and these limits change over time. Keep datasets to a few tens of gigabytes or less, and stop your compute when you finish.

## A quick Git refresher

```bash
git config --global user.name "Your Name"          # do this once per computer
git config --global user.email "you@aims.ac.rw"

git clone https://github.com/<you>/<assignment-repo>.git   # copy a repository to your computer
cd <assignment-repo>
git add notebook.ipynb README.md                   # choose the files to save
git commit -m "Finish task 2: partitioned Parquet benchmark"   # save them with a message
git push                                           # send them to GitHub
```

**Never put large datasets in Git.** List data folders in a file called `.gitignore`, and Git will ignore them:

```text title=".gitignore"
data/
*.parquet
*.csv
spark-warehouse/
metastore_db/
.ipynb_checkpoints/
```

## Downloading the lab data

Most labs share the same sample data. From the course repository folder:

```bash
python labs/download_data.py --small     # about 0.5 GB, fine for an 8 GB laptop
python labs/download_data.py --medium    # about 3 GB
```

The script downloads New York taxi trips and one day of Wikipedia page views into `labs/data/`. You can run it again safely: files you already have are skipped.
