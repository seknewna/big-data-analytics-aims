# 11. Text and networks

!!! abstract "What you will learn"
    - How to turn large amounts of text into numbers: words, TF-IDF and the hashing trick.
    - How to find topics in a large collection of documents.
    - How to find near-duplicate documents quickly with MinHash.
    - How to store large networks and compute degree, PageRank and connected groups.
    - How to apply these ideas to African-language text and to networks such as transactions.

## Part A: Text at scale

### 11.1 From words to numbers

Text is the largest source of unstructured data: web pages, social media, SMS, call-centre notes, parliamentary records. Computers cannot analyse words directly, so we first turn text into numbers. The classic steps are:

```mermaid
flowchart LR
    D[Raw documents] --> T[Split into words] --> S[Remove very common words] --> N[Optional: word pairs] --> V[Count words] --> W[Weight them: TF-IDF] --> M[Use them: classify,<br/>cluster, find topics, search]
```

**TF-IDF** gives each word a score in each document. A word scores high when it is **frequent in this document** but **rare in the collection**. "Coffee" in an article about coffee exports scores high. "The" scores low, because it appears everywhere.

For a word \(t\) in a document \(d\), in a collection of \(N\) documents:

\[
\text{tfidf}(t,d) = \underbrace{\text{tf}(t,d)}_{\text{how often } t \text{ appears in } d} \times \underbrace{\log\frac{N+1}{\text{df}(t)+1}}_{\text{rarer words score higher}}
\]

Here \(\text{df}(t)\) is the number of documents containing \(t\). Computing it for every word means counting over the whole collection, which is just a word count (Chapter 5).

**The hashing trick.** A big collection can contain millions of different words. Building a dictionary that gives each word a number requires an extra pass over all the data, and every machine needs a copy of that huge dictionary.

The hashing trick skips the dictionary: compute `hash(word) % 262144` and use the result as the word's column number. There is no dictionary to build or share, and memory use is fixed. Sometimes two words land on the same number (a collision), but with 2^18 = 262,144 columns or more this is rare and has little effect.

### 11.2 A text pipeline in Spark

This pipeline predicts whether a product review is positive, from its text:

```python
from pyspark.ml import Pipeline
from pyspark.ml.feature import RegexTokenizer, StopWordsRemover, HashingTF, IDF
from pyspark.ml.classification import LogisticRegression
from pyspark.sql import functions as F

reviews = spark.read.json("data/amazon_reviews/*.jsonl.gz")    # e.g. Amazon Reviews 2023

data = (
    reviews.select("text", "rating")
           .withColumn("label", (F.col("rating") >= 4).cast("double"))   # 4 or 5 stars = positive
           .filter(F.length("text") > 20)                                # drop very short reviews
)

tokenizer = RegexTokenizer(inputCol="text", outputCol="tokens",
                           pattern=r"\W+", minTokenLength=2)   # split on anything that is not a letter or digit
remover = StopWordsRemover(inputCol="tokens", outputCol="words")  # remove "the", "and", "is", ...
tf = HashingTF(inputCol="words", outputCol="tf", numFeatures=2**18)   # word counts, with the hashing trick
idf = IDF(inputCol="tf", outputCol="features", minDocFreq=5)          # turn counts into TF-IDF
classifier = LogisticRegression(maxIter=30, regParam=0.01)

model = Pipeline(stages=[tokenizer, remover, tf, idf, classifier]).fit(data)
```

**What a Pipeline is:** a list of steps applied in order. Each step reads one column and writes a new one: `text` → `tokens` → `words` → `tf` → `features` → prediction. Calling `.fit()` runs all the steps and trains the model in one go. Chapter 14 (optional) explains pipelines in more detail.

**Stop words in African languages.** `StopWordsRemover` includes lists for several languages, for example `StopWordsRemover.loadDefaultStopWords("french")`. There is no built-in list for **Kinyarwanda** or most other African languages. You can build one yourself: count the words in a large Kinyarwanda text, take the 100 most frequent, and ask a speaker to check them. This is a good exercise in itself.

### 11.3 Finding topics with LDA

**LDA** (Latent Dirichlet Allocation) discovers topics in a collection. Each topic is a group of words that tend to appear together, and each document is a mix of topics.

```python
from pyspark.ml.feature import CountVectorizer
from pyspark.ml.clustering import LDA

# LDA needs real word counts with a vocabulary, so we use CountVectorizer instead of hashing
cv = CountVectorizer(inputCol="words", outputCol="counts", vocabSize=20000, minDF=10)
cv_model = cv.fit(words_df)
counts = cv_model.transform(words_df)

lda = LDA(k=15, maxIter=20, featuresCol="counts").fit(counts)    # look for 15 topics

vocab = cv_model.vocabulary                                      # column number -> word
for row in lda.describeTopics(8).collect():                      # top 8 words per topic
    print(row.topic, [vocab[i] for i in row.termIndices])
```

**Why not hashing here?** To read the topics, we must turn column numbers back into words. The hashing trick cannot do that, but `CountVectorizer` keeps a vocabulary.

You then read each list of words and give the topic a name yourself, for example "agriculture" or "health".

### 11.4 Finding near-duplicates with MinHash

News feeds and web crawls contain many near-copies of the same text. Comparing every pair of documents is impossible at scale: with 100 million documents, there are about 5 × 10^15 pairs.

The solution has four steps:

1. **Shingles.** Represent each document as a set of short word sequences, for example every group of 3 consecutive words.
2. **Jaccard similarity.** Two documents are similar if their sets overlap a lot:

    \[
    J(A,B) = \frac{|A \cap B|}{|A \cup B|} = \frac{\text{shingles in both}}{\text{shingles in either}}
    \]

3. **MinHash.** Apply a random hash function to every shingle and keep the smallest value. A beautiful fact: the chance that two documents get the **same** smallest value is exactly their Jaccard similarity. Repeat with many hash functions to get a short "signature" for each document.
4. **LSH (Locality-Sensitive Hashing).** Cut each signature into bands. Documents that share at least one identical band become "candidate pairs". Only candidates are compared in detail, which removes almost all of the work.

```python
from pyspark.ml.feature import MinHashLSH, NGram, HashingTF

ngram = NGram(n=3, inputCol="words", outputCol="shingles")                 # groups of 3 words
htf = HashingTF(inputCol="shingles", outputCol="sh_vec",
                numFeatures=2**20, binary=True)                            # set of shingles as a vector
docs = htf.transform(ngram.transform(words_df)).filter(F.size("shingles") > 0)

mh = MinHashLSH(inputCol="sh_vec", outputCol="hashes", numHashTables=5).fit(docs)

# Find all pairs with Jaccard distance below 0.3 (that is, similarity above 0.7)
pairs = (mh.approxSimilarityJoin(docs, docs, threshold=0.3, distCol="jaccard_dist")
           .filter("datasetA.id < datasetB.id"))   # keep each pair once, and drop self-pairs
```

**About the last line:** joining `docs` with itself would match every document with itself, and list each pair twice (A with B, and B with A). Keeping only pairs where the first ID is smaller fixes both.

### 11.5 Beyond counting words

Modern language models produce **embeddings**: lists of numbers that capture the meaning of a sentence, not just its words. Multilingual models such as AfroXLMR, Serengeti and general multilingual sentence encoders support many African languages.

At scale, you use them the same way as any model: load the model once on each executor, process text in batches with a pandas UDF (Chapter 7), save the embeddings as Parquet, and search them with a fast "nearest neighbour" index such as FAISS. In practice, the limit is usually access to GPUs, not the size of the data.

## Part B: Networks (graphs) at scale

### 11.6 What is a graph?

A **graph** is a set of **nodes** joined by **edges**. Examples:

- people and phone calls;
- mobile money accounts and transfers;
- web pages and links;
- road junctions and road segments.

Large graphs can have billions of edges. They usually have a **few hubs with a huge number of connections** and many nodes with very few. This uneven pattern is called a **power law**. It causes skew (Chapter 8), because the work for a hub cannot easily be split.

Two common ways to store a graph for big data tools:

- **Edge list:** a table with columns `(src, dst, weight)`, one row per edge. This is the natural format for Spark and DuckDB.
- **Adjacency list:** `(node, [list of neighbours])`. Useful for algorithms that pass messages between neighbours.

**NetworkX** is excellent up to about a million edges. Beyond that, use GraphFrames on Spark, or fast single-machine libraries such as igraph and graph-tool.

### 11.7 Degrees with plain DataFrames

The **degree** of a node is its number of connections. You can compute it with an ordinary `groupBy`:

```python
edges = spark.read.parquet("data/edges.parquet")    # columns: src, dst

# A node's degree counts the edges where it appears as src AND as dst
degree = (
    edges.select(F.col("src").alias("node"))
         .union(edges.select(F.col("dst").alias("node")))   # stack both columns into one
         .groupBy("node").count()
         .withColumnRenamed("count", "degree")
)
degree.orderBy(F.desc("degree")).show(10)    # the biggest hubs

# How many nodes have degree 1, 2, 3, ...? Plot this on log-log axes to see a power law.
distribution = degree.groupBy("degree").count().toPandas()
```

### 11.8 PageRank as repeated MapReduce

**PageRank** measures how important a node is. It was invented by Google's founders to rank web pages.

The idea: imagine a person surfing the web at random. On each page, they usually (85% of the time) click a random link on the page. Sometimes (15% of the time) they get bored and jump to a completely random page. A page's PageRank is the share of time the surfer spends on it. Pages that receive links from many important pages get a high score.

With \(d = 0.85\) and \(N\) pages:

\[
PR(v) = \frac{1-d}{N} + d \sum_{u \to v} \frac{PR(u)}{\text{out}(u)}
\]

In words: each page \(u\) shares its score equally among the pages it links to (\(\text{out}(u)\) is its number of outgoing links). Page \(v\) collects the shares sent to it, plus a small amount from random jumps.

Each round is one **map** (every page sends its share to its neighbours) and one **reduce** (every page adds up what it received). In Spark, that is a join followed by a `groupBy`:

```python
from pyspark.sql import functions as F

nodes = edges.select("src").union(edges.select("dst")).distinct()
N = nodes.count()

out_degree = edges.groupBy("src").agg(F.count("*").alias("out"))
links = edges.join(out_degree, "src").cache()       # each edge with its source's out-degree

# Start: every page has the same score, 1/N
ranks = nodes.withColumnRenamed("src", "node").withColumn("pr", F.lit(1.0 / N))
d = 0.85

for i in range(15):
    # MAP: each edge carries PR(src) / out(src) to its destination
    contrib = (links.join(ranks.withColumnRenamed("node", "src"), "src")
                    .select(F.col("dst").alias("node"),
                            (F.col("pr") / F.col("out")).alias("c")))
    # REDUCE: each node adds up what it received, then applies the formula
    ranks = (contrib.groupBy("node").agg(F.sum("c").alias("s"))
                    .select("node", ((1 - d) / N + d * F.col("s")).alias("pr")))
    if i % 5 == 4:
        ranks = ranks.localCheckpoint()   # cut the growing recipe every 5 rounds

ranks.orderBy(F.desc("pr")).show(10)
```

**Why `localCheckpoint`?** Each round adds steps to the lineage (Chapter 7). After many rounds, the recipe becomes very long and slow to plan. A checkpoint saves the current result and starts a fresh, short recipe from there.

**A simplification:** pages with no outgoing links (dead ends) lose their score in this simple version. Real implementations share that lost score among all pages.

### 11.9 GraphFrames

GraphFrames gives you ready-made graph algorithms on top of Spark DataFrames: PageRank, connected components, communities, shortest paths, triangle counts and **pattern search**.

```python
# Start Spark with: --packages io.graphframes:graphframes-spark4_2.13:<version>
# (check graphframes.io for the current package name)
from graphframes import GraphFrame

vertices = degree.withColumnRenamed("node", "id")    # GraphFrames expects an "id" column
g = GraphFrame(vertices, edges)                      # edges must have "src" and "dst"

pr = g.pageRank(resetProbability=0.15, maxIter=10)
pr.vertices.orderBy(F.desc("pagerank")).show(10)

# Connected components: groups of nodes that can all reach each other
spark.sparkContext.setCheckpointDir("chk/graph")     # required by this algorithm
cc = g.connectedComponents()
cc.groupBy("component").count().orderBy(F.desc("count")).show()

# Pattern search: accounts that send money to each other (a → b and b → a)
g.find("(a)-[e1]->(b); (b)-[e2]->(a)").filter("a.id < b.id").show()
```

**About pattern search:** the string `"(a)-[e1]->(b); (b)-[e2]->(a)"` describes a shape: an edge from a to b, and an edge back from b to a. In a transaction network, such back-and-forth transfers can be a sign of money cycling and are worth investigating.

### 11.10 Network datasets for practice

- **Wikipedia link graph** (the pagelinks dumps): PageRank of articles in Kinyarwanda or Swahili Wikipedia.
- **SNAP collection** (Stanford Large Network Dataset Collection): social, web, road and citation networks, from thousands to billions of edges.
- **OpenStreetMap roads** for Rwanda (from Geofabrik): build a road network and compute the shortest paths to health facilities.
- **GH Archive** events: a network of developers and the projects they contribute to.
- **Simulated mobile money networks** (PaySim-style): practise detecting fraud patterns without any privacy risk.

## Lab 11: Kinyarwanda Wikipedia, its text and its links

!!! example "Lab notebook"
    Work through this lab in the notebook **`labs/notebooks/lab11_text_networks.ipynb`** from the course repository, or [open it in Google Colab](https://colab.research.google.com/github/seknewna/big-data-analytics-aims/blob/main/labs/notebooks/lab11_text_networks.ipynb). In class we do the core steps together; the steps below are the full lab, to finish on your own.

1. Download the `rwwiki` article dump and the page links from dumps.wikimedia.org/rwwiki. Turn the articles into a table `(id, title, text)`. The `mwxml` or `wikiextractor` tools can help.
2. Build a Kinyarwanda stop-word list from the 100 most frequent words. Explain any words you remove from or add to the list.
3. Compute TF-IDF and run LDA with 10 topics. Give each topic a name.
4. Find near-duplicate or template-based articles with MinHash LSH.
5. Build the network of links between articles. Compute PageRank with your own loop and with GraphFrames, and compare the top 20.
6. Repeat with Swahili (`swwiki`). How do the most central articles differ between the two languages?

## Check yourself

1. Why does the hashing trick avoid a second pass over the data? What does it cost?
2. Why does MinHash estimate Jaccard similarity?
3. What causes skew in graph processing, and which step of PageRank suffers from it?

??? success "Answer to question 1"
    A dictionary must be built before counting, which means reading all the data once to collect the words. Hashing computes each word's column number directly from the word itself, so counting can start immediately. The cost: different words can share a column, and you cannot turn a column number back into a word.

## Further reading

- Leskovec, Rajaraman and Ullman, *Mining of Massive Datasets*: Chapter 3 (similarity and LSH), Chapter 5 (link analysis), Chapter 10 (social networks).
- Page, Brin, Motwani and Winograd (1999). *The PageRank Citation Ranking*.
- Masakhane, a community doing research on African-language NLP: [masakhane.io](https://www.masakhane.io/)
- SNAP datasets: [snap.stanford.edu/data](https://snap.stanford.edu/data/)
