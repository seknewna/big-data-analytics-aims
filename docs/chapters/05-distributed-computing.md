# 5. Distributed computing and MapReduce

!!! abstract "What you will learn"
    - What a cluster looks like: a coordinator, workers, storage and the network between them.
    - What partitions are, and why moving data between machines (a "shuffle") is expensive.
    - How to think in MapReduce, and how to build a small MapReduce engine yourself.
    - How clusters survive machine failures.
    - What the CAP theorem says, with real examples.

## 5.1 Why is distributed computing hard?

Working with many computers sounds simple: split the work, run it in parallel, collect the results. In practice, a lot can go wrong. Engineers at Sun Microsystems listed the false assumptions that beginners make. They are known as the **fallacies of distributed computing**:

1. The network never fails.
2. Sending data takes no time.
3. The network can carry unlimited data.
4. The network is secure.
5. The layout of the network never changes.
6. There is one person in charge.
7. Moving data costs nothing.
8. All machines are the same.

**A small calculation.** Suppose one computer breaks, on average, once every three years. If you have 1,000 computers, you can expect about **one failure every day**. In a cluster, failure is normal, not exceptional.

The good news: big data frameworks like Spark handle these problems for you. Your job is to understand what they do, so you can use them well.

## 5.2 What a cluster looks like

```mermaid
flowchart TB
    U[You: notebook or script] --> D[Driver / coordinator<br/>plans the job and hands out tasks]
    D --> W1[Worker 1<br/>runs tasks on pieces of data]
    D --> W2[Worker 2]
    D --> W3[Worker 3]
    W1 <--> S[(Shared storage<br/>HDFS or S3)]
    W2 <--> S
    W3 <--> S
    W1 <-. shuffle .-> W2
    W2 <-. shuffle .-> W3
```

Three words you will use all the time:

- **Partition:** one piece of the data. A big table might be split into 1,000 partitions.
- **Task:** the work done on one partition by one CPU core. With 1,000 partitions and 100 cores, the tasks run in about 10 rounds.
- **Data locality:** the coordinator tries to run each task on the machine that already holds that partition, so the data does not need to travel over the network.

## 5.3 Two kinds of operations: narrow and wide

| Narrow: no data needs to move | Wide: data must move between machines |
|---|---|
| Change each row (`map`), keep some rows (`filter`), select columns, add a column | Group and summarise (`groupBy`), `join`, remove duplicates (`distinct`), sort (`orderBy`) |
| Each output piece comes from one input piece | Each output piece needs rows from **many** input pieces |

Think about counting trips per district. The trips for "Huye" might be spread across all 100 machines. To count them, all "Huye" rows must be brought together on one machine. This movement of data, so that all rows with the same key end up together, is called a **shuffle**.

A shuffle is expensive. Each machine must:

1. convert its rows into bytes;
2. write them to its local disk;
3. send them over the network;
4. the receiving machines read them back.

**Shuffles are the main cost of distributed jobs.** Much of making Spark fast (Chapter 8) is about avoiding shuffles or making them smaller.

## 5.4 The MapReduce model

MapReduce asks you to write just two functions. The framework does everything else.

- **map:** takes one input record and produces zero or more `(key, value)` pairs.
- **reduce:** takes one key and the list of all values for that key, and produces a result.

In mathematical notation:

\[
\text{map}: (k_1, v_1) \rightarrow \text{list}(k_2, v_2) \qquad
\text{reduce}: (k_2, \text{list}(v_2)) \rightarrow \text{list}(v_3)
\]

Between the two, the framework **shuffles and sorts** all pairs so that each reducer receives every value for its keys.

```mermaid
flowchart LR
    I1[Piece 1] --> M1[map]
    I2[Piece 2] --> M2[map]
    I3[Piece 3] --> M3[map]
    M1 --> SH{shuffle and sort<br/>by key}
    M2 --> SH
    M3 --> SH
    SH --> R1[reduce: keys A to M]
    SH --> R2[reduce: keys N to Z]
    R1 --> O1[Result 1]
    R2 --> O2[Result 2]
```

### Counting words: the "hello world" of big data

Let's count words in two short documents:

```text
map("doc1", "umuganda is community work")  →  (umuganda,1) (is,1) (community,1) (work,1)
map("doc2", "community work on saturday")   →  (community,1) (work,1) (on,1) (saturday,1)

shuffle  →  community: [1, 1]    work: [1, 1]    umuganda: [1]    ...

reduce("community", [1, 1])  →  (community, 2)
```

The map step turns each word into the pair `(word, 1)`. The shuffle groups all the 1s for the same word. The reduce step adds them up.

### The combiner: a small optimisation that matters a lot

Imagine one mapper sees the word "work" 3,000 times. It would send `(work, 1)` 3,000 times over the network. A **combiner** adds them up on the mapper's machine first and sends a single `(work, 3000)`.

You can only use a combiner when the reduce operation gives the same result no matter how you group or order the values. Sum and max are fine. A plain mean is not, because the average of averages is wrong. For a mean, send `(sum, count)` pairs instead, as you learned in Chapter 2.

### Build your own MapReduce engine

This is the heart of the chapter. The engine below runs on one computer using several processes, but its structure is exactly the same as Hadoop's. Save it as `minimr.py` (it is also in the `labs/` folder of the course repository).

```python title="minimr.py"
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor
from itertools import chain
import hashlib

def _partition(key, n_reducers):
    """Decide which reducer receives a key.

    We use md5 instead of Python's hash(), because hash() gives different
    answers in different processes. Every mapper must agree on where a key goes.
    """
    return int(hashlib.md5(str(key).encode()).hexdigest(), 16) % n_reducers

def _map_task(args):
    """Run the mapper on one chunk and sort its output into one bucket per reducer."""
    mapper, combiner, chunk, n_reducers = args
    buckets = [defaultdict(list) for _ in range(n_reducers)]
    for record in chunk:
        for key, value in mapper(record):
            buckets[_partition(key, n_reducers)][key].append(value)
    if combiner:
        # pre-aggregate on this machine before anything is "sent"
        buckets = [{k: [combiner(k, vs)] for k, vs in b.items()} for b in buckets]
    return buckets

def _reduce_task(args):
    """Run the reducer on every key this reducer is responsible for."""
    reducer, groups = args
    return [(key, reducer(key, values)) for key, values in sorted(groups.items())]

def map_reduce(records, mapper, reducer, combiner=None, n_mappers=4, n_reducers=2):
    # 1. Split the input into one chunk per mapper
    records = list(records)
    size = max(1, len(records) // n_mappers + 1)
    chunks = [records[i:i + size] for i in range(0, len(records), size)]

    with ProcessPoolExecutor(n_mappers) as pool:
        # 2. MAP: each process handles one chunk
        map_out = list(pool.map(_map_task,
                                [(mapper, combiner, c, n_reducers) for c in chunks]))

        # 3. SHUFFLE: collect bucket r from every mapper and give it to reducer r
        shuffled = []
        for r in range(n_reducers):
            merged = defaultdict(list)
            for buckets in map_out:
                for key, values in buckets[r].items():
                    merged[key].extend(values)
            shuffled.append(merged)

        # 4. REDUCE: each process handles the keys of one reducer
        red_out = list(pool.map(_reduce_task, [(reducer, g) for g in shuffled]))

    return list(chain.from_iterable(red_out))   # join all reducers' results into one list
```

**How to read this engine:** follow the four numbered comments. They match the four stages of the diagram: split, map, shuffle, reduce. The `_partition` function is what makes the shuffle work: it guarantees that every occurrence of the same key, from any mapper, lands at the same reducer.

Now we can count words in just a few lines:

```python title="wordcount.py"
import re
from minimr import map_reduce

def mapper(line):
    """For every word in the line, emit (word, 1)."""
    for word in re.findall(r"[a-zà-ÿ']+", line.lower()):   # letters, including accents
        yield word, 1

def reducer(word, counts):
    """Add up all the 1s for one word."""
    return sum(counts)

if __name__ == "__main__":
    with open("corpus.txt", encoding="utf-8") as f:
        result = map_reduce(f, mapper, reducer, combiner=reducer)
    for word, count in sorted(result, key=lambda x: -x[1])[:20]:   # 20 most frequent
        print(word, count)
```

**Why can the reducer also be the combiner?** Because adding numbers in groups gives the same total as adding them all at once: (1+1) + (1+1+1) = 5.

### Thinking in MapReduce: more examples

Once you see the pattern, many problems fit it.

| Problem | The map step emits | The reduce step computes |
|---|---|---|
| Average fare per zone | `(zone, (fare, 1))` | total fare ÷ total count |
| Search engine index | `(word, document_id)` | the sorted list of documents containing the word |
| Hottest day per weather station per year | `((station, year), temperature)` | the maximum |
| Join trips with zone names | `(zone_id, ("trip", trip))` and `(zone_id, ("zone", name))` | attach the zone name to each trip |
| Matrix times vector, \(y = Ax\) | for each entry \(a_{ij}\): `(i, a_ij * x_j)` | \(y_i\) = the sum of the values |

## 5.5 Surviving failures

Clusters use two main strategies.

1. **Keep copies of the data.** HDFS stores each block on 3 different machines. If one disk dies, nothing is lost.
2. **Re-run failed tasks.** Map and reduce functions always give the same output for the same input, and they do not change anything outside themselves. So if a task fails, the coordinator simply runs it again on another machine. Hadoop also writes every intermediate result to disk so it can restart from there. This makes Hadoop reliable but slow, especially for algorithms that loop many times.

**Spark's clever idea (Chapter 7).** Instead of writing every intermediate result to disk, Spark remembers the **recipe** that produced each partition. This recipe is called the **lineage**. If a partition is lost, Spark re-cooks it from the recipe. Spark also keeps data in memory between steps. For machine learning, which loops over the same data many times, this makes Spark 10 to 100 times faster than Hadoop.

**Slow machines.** One slow machine can hold back the whole job, because the next stage waits for every task to finish. These slow tasks are called **stragglers**. Frameworks start a backup copy of a slow task on another machine and use whichever finishes first. This is called **speculative execution**.

## 5.6 The CAP theorem

Imagine a mobile money company with two data centres, one in Kigali and one in Rubavu. One day the cable between them is cut. Both data centres still work, but they cannot talk to each other. This is called a **network partition**.

A customer in Rubavu checks their balance. The Rubavu data centre has two options:

- **Answer now**, even though the balance might be out of date. This chooses **Availability (A)**.
- **Refuse to answer** until it can confirm the latest balance with Kigali. This chooses **Consistency (C)**.

It cannot do both. That is the **CAP theorem**: during a network **P**artition, a distributed database must choose between **C**onsistency (every read sees the latest write) and **A**vailability (every request gets an answer).

Since network problems will always happen eventually, the real question is: **when they happen, do you prefer correct answers or any answer?**

| What the system does during a partition | Choice | Examples |
|---|---|---|
| Refuses requests that might give stale answers | CP (consistency) | HBase, MongoDB with default settings, ZooKeeper, bank ledgers |
| Keeps answering and fixes differences later | AP (availability) | Cassandra, DynamoDB (default), DNS |

**Back to mobile money.** The account balance must never allow the same money to be spent twice, so the ledger chooses consistency. The "recent transactions" screen can be a few seconds out of date, so it can choose availability. One company, two different choices.

There is also an extension called **PACELC**: if there is a Partition, choose between Availability and Consistency; Else, choose between Latency (speed) and Consistency.

## 5.7 What happened to Hadoop?

Few new projects use Hadoop MapReduce today. But its ideas (HDFS, partitions, shuffles, resource management with YARN) live on inside Spark, Dask, Flink and cloud services. Once you understand MapReduce, every tool in the rest of this course becomes easier to understand.

## Lab 5: Your own MapReduce

!!! example "Lab notebook"
    Work through this lab in the notebook **`labs/notebooks/lab05_mapreduce.ipynb`** from the course repository, or [open it in Google Colab](https://colab.research.google.com/github/seknewna/big-data-analytics-aims/blob/main/labs/notebooks/lab05_mapreduce.ipynb). In class we do the core steps together; the steps below are the full lab, to finish on your own.

1. Get a large text file. Good choices: the Kinyarwanda Wikipedia dump (`rwwiki`) from [dumps.wikimedia.org](https://dumps.wikimedia.org/rwwiki/), part of English Wikipedia, or books from Project Gutenberg.
2. Run `wordcount.py` with and without the combiner. Count how many `(key, value)` pairs are shuffled in each case. *Hint: add a counter inside `map_reduce` after the map step.*
3. Write a mapper and reducer that compute the **mean and standard deviation of trip distance per pickup zone** from a taxi CSV file. Use a combiner that is mathematically correct.
4. Join trips with the taxi zone names (`taxi_zone_lookup.csv`) using the "reduce-side join" pattern from the table above.
5. Change `n_mappers` from 1 to 8 and plot the run time. Where does the speed-up stop? Why?

## Check yourself

1. Why must a combiner give the same result regardless of how the values are grouped?
2. Which of these need a shuffle? (a) convert fares from dollars to francs, (b) count trips per day, (c) remove trips with zero distance, (d) sort trips by fare.
3. A Rwandan telecom must keep connecting calls even if the link between its Kigali and Rubavu data centres fails. Is that a CP or an AP choice? What risk does it create?

??? success "Answer to question 2"
    (b) and (d) need a shuffle. Counting per day must bring all trips of the same day together, and sorting must compare rows from every partition. (a) and (c) work row by row, so each partition can be handled on its own.

## Further reading

- Dean and Ghemawat (2004), *MapReduce*. Ghemawat, Gobioff and Leung (2003), *The Google File System*.
- Leskovec, Rajaraman and Ullman, *Mining of Massive Datasets*, Chapter 2 (free at mmds.org).
- Brewer, E. (2012). *CAP Twelve Years Later: How the "Rules" Have Changed*. IEEE Computer.
