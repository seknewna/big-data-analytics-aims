# 2. Python at scale on one machine

!!! abstract "What you will learn"
    - How to measure the time and memory your code uses, instead of guessing.
    - Why NumPy and pandas operations are much faster than Python loops.
    - How to make a DataFrame use far less memory by choosing the right data types.
    - How to process a file that is bigger than your computer's memory.
    - How to use all the cores of your CPU.

Before you reach for a cluster, get the most out of your own laptop. Many "big data problems" disappear once you pick better data types and stop writing slow loops.

## 2.1 Measure first

The computer scientist Donald Knuth famously said that optimising too early is "the root of all evil". In other words: do not guess what is slow. Measure it.

You can measure two things: **time** and **memory**.

```python
import time
import tracemalloc
import numpy as np

def timed(f, *args, repeat=3):
    """Run function f a few times and return the fastest time, in seconds."""
    best = float("inf")
    for _ in range(repeat):
        start = time.perf_counter()        # a very precise clock
        f(*args)
        best = min(best, time.perf_counter() - start)
    return best

tracemalloc.start()                         # start watching memory
x = np.random.rand(10_000_000)              # 10 million random numbers
current, peak = tracemalloc.get_traced_memory()
print(f"Peak memory: {peak / 1e6:.0f} MB")  # about 80 MB = 10 million x 8 bytes
tracemalloc.stop()
```

**What the code does:**

- `timed` runs a function three times and keeps the fastest run. We keep the fastest because the slower runs are usually disturbed by other programs on your computer.
- `tracemalloc` records how much memory Python uses. Creating 10 million numbers uses about 80 MB, because each number takes 8 bytes.

In Jupyter notebooks there are shortcuts called "magics":

- `%timeit expression` times one line;
- `%%time` at the top of a cell times the whole cell;
- after `%load_ext memory_profiler`, `%memit expression` measures memory.

## 2.2 Why loops are slow and vectorised code is fast

Consider adding two lists of numbers with a Python `for` loop. For **every single element**, Python must:

1. find the object in memory;
2. check what type it is (integer? decimal? text?);
3. look up how to do `+` for that type;
4. create a brand new Python object to hold the answer.

That is a lot of work for one addition.

NumPy works differently. It stores numbers side by side in one block of memory, all of the same type. Then it runs one tight loop written in C. Modern CPUs can even process several numbers in a single instruction. We call this style **vectorised** code: you write one operation for the whole array instead of a loop.

Let's compare:

```python
import numpy as np

n = 5_000_000
a = np.random.rand(n)
b = np.random.rand(n)
la, lb = a.tolist(), b.tolist()            # the same numbers as ordinary Python lists

def python_loop():
    return [x * y + 1 for x, y in zip(la, lb)]   # one element at a time

def vectorised():
    return a * b + 1                              # the whole array at once

print(f"Python loop: {timed(python_loop):.3f} s")
print(f"Vectorised:  {timed(vectorised):.3f} s")  # usually 50 to 100 times faster
```

**What to notice:** both functions compute exactly the same thing. The only difference is *how*. The vectorised version is typically 50 to 100 times faster.

### Why the layout of memory matters

A pandas DataFrame is really a set of columns. Each column is one NumPy (or Arrow) array. This is called **columnar** storage. When you compute the sum of one column, the computer only reads that column's block of memory. Keep this idea in mind: it comes back in Parquet files (Chapter 3) and in Spark (Chapter 7).

### Avoid `apply` with your own Python function

`df.apply(..., axis=1)` looks convenient, but it calls your Python function once **per row**. That brings back all the slowness of a loop.

```python
import pandas as pd

df = pd.DataFrame({
    "fare": np.random.exponential(15, 2_000_000),   # 2 million fake taxi fares
    "dist": np.random.exponential(3, 2_000_000),    # and trip distances
})

# Slow: Python runs the lambda 2 million times, once per row
slow = df.apply(lambda r: r.fare / r.dist if r.dist > 0 else np.nan, axis=1)

# Fast: np.where works on whole columns at once
fast = np.where(df.dist > 0, df.fare / df.dist, np.nan)
```

**How `np.where` works:** `np.where(condition, value_if_true, value_if_false)` checks the condition for every row at once. Where the distance is positive, it takes fare divided by distance. Everywhere else, it puts `NaN` (missing).

Sometimes your logic really cannot be vectorised, for example when each step depends on the previous one. Then you can use **Numba**, which compiles a Python function into fast machine code:

```python
from numba import njit

@njit                                  # "compile this function to machine code"
def max_drawdown(prices):
    """Largest fall from a previous peak, e.g. -0.25 means a 25% drop."""
    peak = prices[0]
    worst = 0.0
    for p in prices:                   # a normal loop, but now it runs at C speed
        peak = max(peak, p)            # highest price seen so far
        worst = min(worst, (p - peak) / peak)
    return worst
```

The loop depends on the running `peak`, so it cannot be written as one array operation. With `@njit`, it still runs very fast.

## 2.3 Make DataFrames smaller with the right data types

pandas often chooses data types that use more memory than needed. Choosing better ones is one of the easiest wins in this whole course.

| Kind of data | pandas default | A better choice | Memory saving |
|---|---|---|---|
| Small whole numbers, 0 to 255 (e.g. passenger count) | `int64`, 8 bytes | `uint8`, 1 byte | 8 times smaller |
| Decimals where 7 digits are enough | `float64`, 8 bytes | `float32`, 4 bytes | 2 times smaller |
| Text that repeats a lot (district, payment type) | `object`, 50+ bytes each | `category`, 1 to 4 bytes | 10 to 50 times smaller |
| Text that is mostly unique | `object` | `string[pyarrow]` | 2 to 5 times smaller |
| True/False with missing values | `object` | `boolean` | about 8 times smaller |

**Why does `category` save so much?** Imagine a column with "Gasabo" written one million times. A category column stores the word "Gasabo" once, in a small dictionary, and then stores a tiny number (like 3) in each row that points to it.

The function below looks at each column and picks a smaller type automatically:

```python
def optimise(df: pd.DataFrame, cat_threshold=0.05) -> pd.DataFrame:
    """Return a copy of df that uses less memory."""
    out = df.copy()
    for col in out.columns:
        s = out[col]
        if pd.api.types.is_integer_dtype(s):
            # use the smallest integer type that can hold all values
            out[col] = pd.to_numeric(s, downcast="integer")
        elif pd.api.types.is_float_dtype(s):
            # use float32 instead of float64 where possible
            out[col] = pd.to_numeric(s, downcast="float")
        elif s.dtype == object:
            # if fewer than 5% of values are unique, the column repeats a lot
            if s.nunique() / len(s) < cat_threshold:
                out[col] = s.astype("category")
            else:
                out[col] = s.astype("string[pyarrow]")
    return out

before = df.memory_usage(deep=True).sum()
after = optimise(df).memory_usage(deep=True).sum()
print(f"{before / 1e6:.0f} MB  ->  {after / 1e6:.0f} MB")
```

**The rule for text columns:** if a column has few distinct values compared to its length (for example 30 districts in 10 million rows), we make it a `category`. If most values are different (like names or IDs), we use the compact Arrow string type.

### Even better: choose types while reading

The function above still loads the big version first. It is better to tell pandas the types when you read the file, so the big version never exists:

```python
dtypes = {
    "VendorID": "uint8",              # only a few vendors: 1 byte is enough
    "passenger_count": "float32",     # float, because some values are missing
    "payment_type": "uint8",
    "store_and_fwd_flag": "category", # only "Y" or "N"
}

df = pd.read_csv(
    "trips.csv",
    dtype=dtypes,
    usecols=list(dtypes) + ["fare_amount"],   # load only these columns
    engine="pyarrow",                          # a faster CSV reader
)
```

`usecols` is the cheapest trick of all. **Never load columns you do not need.**

!!! info "pandas and Arrow"
    pandas can store columns using Apache Arrow (`dtype_backend="pyarrow"` when reading). pandas 3.0 uses an Arrow-based text type by default. Arrow text is compact and fast, and it lets you pass data to Polars, DuckDB or Spark almost for free (Chapter 3).

## 2.4 When the file is bigger than memory: chunking

Here is the most important idea in this chapter, and in fact in the whole course:

> **Read the data in pieces. For each piece, keep only a small summary. Combine the summaries at the end.**

pandas can read a CSV file piece by piece with `chunksize`:

```python
from collections import defaultdict

totals = defaultdict(float)   # running sum of fares for each pickup zone
counts = defaultdict(int)     # running number of trips for each pickup zone

# Read 1 million rows at a time; only one chunk is in memory at any moment
for chunk in pd.read_csv("big_trips.csv", chunksize=1_000_000,
                         usecols=["PULocationID", "fare_amount"]):
    summary = chunk.groupby("PULocationID")["fare_amount"].agg(["sum", "count"])
    for zone, row in summary.iterrows():
        totals[zone] += row["sum"]      # add this chunk's sum to the running total
        counts[zone] += row["count"]    # add this chunk's count to the running count

mean_fare = {zone: totals[zone] / counts[zone] for zone in totals}
```

**What the code does:** for each chunk, it computes the sum and the count of fares for each zone. It adds those to running totals. At the end, the average for each zone is total divided by count. Memory use stays small no matter how big the file is.

### Which summaries can be combined?

Notice that we kept the **sum and count**, not the mean. Why? Because you cannot average averages when the chunks have different sizes. But sums and counts add up perfectly.

A statistic is called **mergeable** if the results from separate pieces can be combined into the exact overall result.

| Statistic | Can we combine pieces exactly? | What to keep from each piece |
|---|---|---|
| count, sum, min, max | Yes | the value itself |
| mean | Yes | the sum and the count |
| variance | Yes | the count, mean and sum of squared deviations |
| median, percentiles | Not exactly | an approximate summary (t-digest, KLL) |
| number of distinct values | Not exactly | an approximate summary (HyperLogLog) |

### Combining variances (optional maths)

To combine the variance of two pieces A and B, keep three numbers for each: the count \(n\), the mean \(\bar{x}\), and \(M_2\), the sum of squared differences from the mean. Then:

\[
\delta = \bar x_B - \bar x_A, \quad n = n_A + n_B, \quad
\bar x = \bar x_A + \delta\,\frac{n_B}{n}, \quad
M_2 = M_{2,A} + M_{2,B} + \delta^2\,\frac{n_A n_B}{n}
\]

The variance is \(M_2 / (n - 1)\). This formula is due to Chan, Golub and LeVeque. Let's check it gives the right answer:

```python
def combine(a, b):
    """Combine two (count, mean, M2) summaries into one."""
    na, ma, m2a = a
    nb, mb, m2b = b
    n = na + nb
    d = mb - ma
    return n, ma + d * nb / n, m2a + m2b + d * d * na * nb / n

def summarise(x):
    """Summarise one piece of data as (count, mean, M2)."""
    return len(x), x.mean(), ((x - x.mean()) ** 2).sum()

data = np.random.randn(1_000_000) * 3 + 10     # one million numbers
state = None
for piece in np.array_split(data, 7):           # pretend the data comes in 7 chunks
    s = summarise(piece)
    state = s if state is None else combine(state, s)

n, mean, m2 = state
print("Combined variance:", m2 / (n - 1))
print("Direct variance:  ", data.var(ddof=1))   # the two numbers are identical
```

You will meet this pattern again and again. **Spark and Dask compute aggregations across many machines in exactly this way:** each machine summarises its own piece, and then the summaries are combined (Chapter 5).

## 2.5 Using all the cores of your CPU

Your laptop probably has 4 to 16 cores, but normal Python code uses only one. Python has a rule called the **Global Interpreter Lock (GIL)**: only one thread can run Python code at a time. (New versions of Python are starting to remove this rule, but most libraries still expect it.)

Here are the simple rules:

- **The work is mostly waiting** (downloads, web APIs, reading from the network): use **threads**, with `ThreadPoolExecutor`. While one thread waits, another can work.
- **The work is heavy computation in pure Python:** use **processes**, with `ProcessPoolExecutor`. Each process has its own Python and its own GIL.
- **NumPy, Polars, DuckDB and Arrow** already use several cores on their own. You do not need to do anything.

```python
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
import glob
import urllib.request

# 1) Downloads are mostly waiting, so threads work well.
months = [f"2024-{m:02d}" for m in range(1, 13)]     # "2024-01", ..., "2024-12"

def fetch(month):
    url = f"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
    path = f"data/yellow_{month}.parquet"
    urllib.request.urlretrieve(url, path)
    return path

with ThreadPoolExecutor(max_workers=6) as pool:      # 6 downloads at the same time
    paths = list(pool.map(fetch, months))

# 2) Summarising files is computation, so processes work well.
def summarise_file(path):
    d = pd.read_parquet(path, columns=["trip_distance", "fare_amount"])
    return path, len(d), d.fare_amount.sum()

if __name__ == "__main__":                            # required for processes on Windows/macOS
    with ProcessPoolExecutor() as pool:               # one process per core by default
        for path, n, total in pool.map(summarise_file, sorted(glob.glob("data/yellow_*.parquet"))):
            print(path, n, round(total))
```

**What `pool.map` does:** it works like Python's built-in `map`. It calls the function on every item of the list, but it spreads the calls across several threads or processes.

!!! warning "Jupyter and processes"
    On macOS and Windows, `ProcessPoolExecutor` may fail inside a notebook. The fix: put the function (here `summarise_file`) in a separate `.py` file and import it into the notebook.

## Lab 2: Make it fit, make it fast

!!! example "Lab notebook"
    Work through this lab in the notebook **`labs/notebooks/lab02_python_at_scale.ipynb`** from the course repository, or [open it in Google Colab](https://colab.research.google.com/github/seknewna/big-data-analytics-aims/blob/main/labs/notebooks/lab02_python_at_scale.ipynb). In class we do the core steps together; the steps below are the full lab, to finish on your own.

Use two or three months of the New York taxi data.

1. Load the data with default settings. Write down how much memory it uses.
2. Apply `optimise()` and use `usecols`. How much memory did you save, column by column?
3. This code is slow. Rewrite it in vectorised form and measure how much faster it becomes:
    ```python
    def tip_pct(r):
       return 100 * r.tip_amount / r.fare_amount if r.fare_amount > 0 else None
    df["tip_pct"] = df.apply(tip_pct, axis=1)
    ```
    *Hint: use `np.where`.*
4. Save the data as a CSV file. Then use `chunksize` to compute the mean and variance of `trip_distance` for each `PULocationID`, combining the pieces correctly. Check your answer against the result computed in memory.
5. Summarise each file in parallel with 1, 2, 4 and 8 processes. Plot time against the number of processes. Does the curve remind you of Amdahl's law?

## Check yourself

1. Why does the `category` type save memory? When would it *waste* memory instead?
2. Can you combine medians from separate chunks exactly? How could you approximate the median?
3. You must call a slow web API 10,000 times. Would you use threads or processes? Why?

??? success "Answer to question 3"
    Threads. The program spends most of its time waiting for the server to reply, not computing. While one thread waits, others can send their requests.

## Further reading

- VanderPlas, J. *Python Data Science Handbook* (free online), chapters on NumPy.
- pandas documentation: "Scaling to large datasets".
- Chan, Golub and LeVeque (1979). *Updating formulae and a pairwise algorithm for computing sample variances*.
