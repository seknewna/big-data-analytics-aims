# 1. What is big data?

!!! abstract "What you will learn"
    By the end of this chapter you will be able to:

    - say when data becomes "big", in a practical way;
    - describe the 5 Vs of big data, with African examples;
    - estimate how much memory a dataset needs before you load it;
    - explain the difference between buying a bigger computer and using many computers;
    - know which tool in this course fits which size of data.

## 1.1 So, what is big data?

People often ask: "How many gigabytes make data big?" There is no fixed number. Here is a more useful way to think about it:

> **Data is big when your usual way of working stops working.**

Maybe the file no longer fits in your computer's memory. Maybe your code takes all night. Maybe new data arrives faster than you can process it. When that happens, writing slightly better code is not enough. You need a different approach.

So "big" depends on who you are. For a student with an 8 GB laptop and pandas, a 5 GB file is big data. For a bank, big data might be 50 terabytes of transactions. The ideas in this course are the same for both. You will learn to notice when you have crossed the line, and to choose the right tool next.

## 1.2 The 5 Vs

A popular way to describe big data is with five words that start with V. Each one describes a different reason data can be hard to handle.

| V | What it means | An example from Africa |
|---|---|---|
| **Volume** | There is a lot of data | Satellite images of Africa from Sentinel-2: thousands of terabytes, with new images every 5 days |
| **Velocity** | Data arrives fast and needs a fast response | Mobile money (MTN MoMo, Airtel Money): millions of payments per day, and fraud must be caught in milliseconds |
| **Variety** | Data comes in many shapes | A health ministry mixing DHIS2 tables, scanned forms, SMS reports and clinic GPS points |
| **Veracity** | Data may be messy or wrong | OpenStreetMap roads drawn by volunteers; sensors with gaps during power cuts |
| **Value** | Data is only worth something if it helps a decision | Rainfall forecasts that help farmers decide when to plant beans in Rwanda's Season A |

You do not need to memorise the list. Instead, ask yourself: **which V is causing my problem?** Each V has its own solution, and each is covered in a different chapter:

- **Getting the data at all:** collect it from APIs and websites (Chapter 4).
- **Volume:** store it well and split the work across many machines (Chapters 3 and 5 to 8).
- **Velocity:** process data as it arrives, called stream processing (Chapter 9).
- **Variety:** use flexible storage such as data lakes (Chapter 3).
- **Veracity:** check data quality automatically in pipelines (Chapter 12).
- **Value:** ask good questions and use data responsibly (Chapter 13).

## 1.3 Estimate before you compute

Good data scientists do a quick calculation before running anything heavy. It saves hours of waiting for code that was never going to work.

### Sizes to remember

| Unit | Bytes | To give you a feel |
|---|---|---|
| 1 KB (kilobyte) | 1,000 | One short text message record |
| 1 MB (megabyte) | 1 million | One phone photo |
| 1 GB (gigabyte) | 1 billion | One month of New York taxi trips as a CSV file (about 500 MB) |
| 1 TB (terabyte) | 1 thousand billion | A large laptop hard drive |
| 1 PB (petabyte) | 1 million billion | A big satellite image archive |

### Speeds to remember

Computers read data from different places at very different speeds. These rough numbers explain almost every design choice in big data:

| Reading data from... | Takes about |
|---|---|
| The CPU's own cache | 1 nanosecond |
| RAM (memory) | 100 nanoseconds |
| An SSD disk, 1 MB | 0.2 to 1 millisecond |
| An old spinning hard disk, 1 MB | 5 milliseconds |
| Another computer in the same data centre | 0.5 milliseconds |
| A server in Europe, from Kigali | 100 to 150 milliseconds |

**The big lesson:** memory is much faster than disk, and disk is much faster than the internet. Moving data is slow and expensive. That is why big data tools try to **send the computation to where the data is**, instead of moving the data to the computation.

### Worked example: will my data fit in memory?

A national survey has 12 million rows and 40 columns:

- 30 columns are decimal numbers;
- 10 columns are text, about 15 characters each.

**Numbers.** pandas stores each decimal number (a `float64`) in 8 bytes:

\[
12{,}000{,}000 \text{ rows} \times 30 \text{ columns} \times 8 \text{ bytes} = 2.88 \text{ GB}
\]

**Text.** pandas stores each piece of text as a Python object. Each object costs about 50 bytes of overhead, plus the characters themselves:

\[
12{,}000{,}000 \times 10 \times (50 + 15) \text{ bytes} \approx 7.8 \text{ GB}
\]

**Total:** about 10.7 GB. And that is just to hold the data. Operations like `merge` or `groupby` make temporary copies, so you may need twice as much. On an 8 GB laptop, this will crash.

Chapter 2 shows how to shrink this to about 2 GB by choosing better data types. Chapter 6 shows how to avoid loading it all at once.

Here is the same calculation as a small Python function you can reuse:

```python
def estimate_gb(rows, n_float=0, n_int=0, n_str=0, avg_str_len=10, str_overhead=50):
    """Give a rough estimate of how much memory a pandas DataFrame needs, in GB."""
    bytes_for_numbers = rows * (n_float * 8 + n_int * 8)        # 8 bytes per number
    bytes_for_text = rows * n_str * (str_overhead + avg_str_len)  # object overhead + characters
    return (bytes_for_numbers + bytes_for_text) / 1e9            # convert bytes to GB

# Our survey: 12 million rows, 30 decimal columns, 10 text columns of ~15 characters
print(f"{estimate_gb(12_000_000, n_float=30, n_str=10, avg_str_len=15):.1f} GB")
```

**What the code does:** it multiplies rows by columns by bytes per value, exactly as we did by hand, and then divides by one billion to turn bytes into gigabytes. The `:.1f` in the print statement shows one decimal place.

## 1.4 A bigger computer, or more computers?

When your work grows too large, you have two choices.

```mermaid
flowchart LR
    A[My work is too big] --> B{What do I do?}
    B -->|Scale up| C[Buy a bigger computer:<br/>more memory, more cores]
    B -->|Scale out| D[Use many computers<br/>working together]
    C --> E[Easy: same code<br/>But there is a limit, and it gets expensive]
    D --> F[Almost no limit<br/>But harder: network, coordination, failures]
```

**Scaling up** means buying one more powerful machine. Do not underestimate it. A single modern server with 1 TB of memory and 128 cores can handle a lot. Tools like Polars and DuckDB (Chapter 6) make excellent use of one strong machine.

**Scaling out** means using a group of computers, called a **cluster**. You need it when the data is too large for one machine, when one machine is too slow, or when you cannot afford to lose work if a machine breaks.

### Amdahl's law: why more computers is not always faster

Imagine you and nine friends must prepare food for a wedding. Chopping vegetables can be shared: ten people chop ten times faster. But the single pot can only cook one dish at a time, no matter how many people help. The cooking time does not shrink.

Computer jobs are the same. Some parts can be shared between workers, and some parts cannot. Amdahl's law tells us the best possible speed-up.

Let \(p\) be the share of the job that can run in parallel (for example, \(p = 0.95\) means 95%). With \(N\) workers, the speed-up is:

\[
S(N) = \frac{1}{(1-p) + \dfrac{p}{N}}
\]

As \(N\) becomes very large, \(p/N\) becomes almost zero, so the speed-up can never be more than:

\[
\frac{1}{1-p}
\]

**Example:** if 95% of the job can be shared, the maximum speed-up is \(1 / 0.05 = 20\). Even with a million computers, the job is at most 20 times faster. The 5% that cannot be shared becomes the bottleneck.

In big data, the parts that cannot be shared are things like reading one big compressed file, sorting everything on one machine at the end, or collecting all results back to your laptop.

This code draws the speed-up for different values of \(p\):

```python
import numpy as np
import matplotlib.pyplot as plt

N = np.arange(1, 257)               # number of workers: 1, 2, 3, ..., 256
for p in (0.5, 0.9, 0.95, 0.99):    # how much of the job can be shared
    speedup = 1 / ((1 - p) + p / N) # Amdahl's formula
    plt.plot(N, speedup, label=f"p = {p}")

plt.xscale("log", base=2)           # put workers on a log scale: 1, 2, 4, 8, ...
plt.xlabel("Number of workers N")
plt.ylabel("Speed-up")
plt.title("Amdahl's law")
plt.legend()
plt.show()
```

**What to look for in the plot:** every curve flattens out. Adding workers helps a lot at first, then less and less. The flatter the curve, the more the serial part dominates.

There is also a more hopeful view, called **Gustafson's law**. In practice, when we get more machines, we usually give them *more data* rather than the same data. Then the shareable part grows, and adding machines keeps paying off.

## 1.5 Which tool for which size?

| Size of data on disk | Tools that usually work | Chapter |
|---|---|---|
| Less than 1 GB | pandas, NumPy | 2 |
| 1 GB to 100 GB | Polars, DuckDB, pandas with chunks, Dask on one machine | 2, 5 |
| 100 GB to 10 TB | Spark or Dask on a cluster; cloud warehouses like BigQuery | 6, 7 |
| More than 10 TB, or never-ending streams | Spark clusters, Kafka, lakehouse tables | 3, 8, 11 |

### A short history

Knowing where the tools came from helps you understand why they look the way they do.

- **2003 to 2004:** Google publishes two papers, one on the Google File System and one on MapReduce. They describe how Google spreads data and work over thousands of cheap computers.
- **2006:** Hadoop brings these ideas to the open-source world.
- **2010 to 2014:** Spark is created at UC Berkeley. Its big idea is to keep data in memory between steps, which makes it much faster than Hadoop.
- **2016 onwards:** Apache Arrow creates a common way to store tables in memory, so different tools can share data easily.
- **2019 onwards:** Delta Lake, Apache Iceberg and Apache Hudi bring database features (safe updates, history) to plain files in cloud storage.
- **2020s:** fast single-machine tools like DuckDB and Polars mean that many problems no longer need a cluster at all.

## 1.6 The life of a big data project

```mermaid
flowchart LR
    I[Collect] --> S[Store] --> P[Clean] --> A[Analyse] --> V[Share results] --> D[Decide]
    D -.new questions.-> I
    G[Rules: ethics, privacy, security] --- S
    G --- P
    G --- A
```

Every project moves through these stages. Each stage has its own tools, and every stage must respect ethics and the law (Chapter 13). The first stage, collecting data from APIs and websites, is the subject of Chapter 4.

## Lab 1: Estimate before you compute

!!! example "Lab notebook"
    Work through this lab in the notebook **`labs/notebooks/lab01_what_is_big_data.ipynb`** from the course repository, or [open it in Google Colab](https://colab.research.google.com/github/seknewna/big-data-analytics-aims/blob/main/labs/notebooks/lab01_what_is_big_data.ipynb). In class we do the core steps together; the steps below are the full lab, to finish on your own.

In this lab you download one month of New York taxi trips and compare its size on disk with its size in memory.

**Step 1.** Run the environment check in [Setting up your computer](../setup.md).

**Step 2.** Download the data and measure it:

```python
import os
import urllib.request
import pandas as pd

# The New York taxi commission publishes one file per month
url = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet"
os.makedirs("data", exist_ok=True)                        # create a data folder if missing
urllib.request.urlretrieve(url, "data/yellow_2024_01.parquet")

df = pd.read_parquet("data/yellow_2024_01.parquet")       # load the file into pandas
print("Rows and columns:", df.shape)

in_memory = df.memory_usage(deep=True).sum() / 1e9         # deep=True counts text properly
on_disk = os.path.getsize("data/yellow_2024_01.parquet") / 1e9
print(f"In memory: {in_memory:.2f} GB")
print(f"On disk:   {on_disk:.2f} GB")
print(f"Memory is {in_memory / on_disk:.1f} times bigger than the file")
```

**What the code does:** it downloads one Parquet file (a compressed file format, explained in Chapter 3), loads it, and prints both sizes. `memory_usage(deep=True)` asks pandas to count the real memory used by every column, including text.

**Step 3.** In your own words, explain why the data takes more space in memory than on disk. (Hint: the file is compressed.)

**Step 4.** Estimate how much memory you would need for **all 12 months** of 2024. Would that fit on your laptop? On a server with 64 GB?

**Step 5.** Suppose reading the files is 20% of your job and cannot be shared between cores. Use Amdahl's law to find the best speed-up you can get with 16 cores.

## Check yourself

1. Give an example of data that is small in size but still "big" because of how fast it arrives.
2. Why might a 30 GB dataset be easier to handle on one large computer than on ten small ones?
3. A job is 99% shareable. What is the speed-up with 100 workers? With 1,000?

??? success "Answer to question 3"
    With 100 workers: \(S = 1/(0.01 + 0.99/100) = 1/0.0199 \approx 50\).
    With 1,000 workers: \(S = 1/(0.01 + 0.99/1000) \approx 91\).
    The speed-up can never pass 100, because 1% of the job is always done by one worker.

## Further reading

- Dean, J. and Ghemawat, S. (2004). *MapReduce: Simplified Data Processing on Large Clusters*. OSDI.
- Kleppmann, M. *Designing Data-Intensive Applications*, Chapter 1.
- McSherry, F., Isard, M. and Murray, D. (2015). *Scalability! But at what COST?* HotOS. A famous warning: sometimes one laptop beats a whole cluster.
