# 14. Optional: machine learning at scale

!!! info "An optional chapter to explore on your own"
    This chapter is **not taught in class and not assessed**. It is here for you to explore after the course, or to use in your capstone if your project needs machine learning. A bigger [practice project](#practice-project-optional) at the end of the chapter lets you try it on real data.

!!! abstract "What you will learn"
    - When machine learning really needs many computers, and when it does not.
    - Why gradient descent can be split across machines.
    - How to build a complete Spark MLlib pipeline: features, training, evaluation, tuning and saving.
    - How to avoid common evaluation mistakes on large datasets.
    - How to train with scikit-learn on a sample, then apply the model to billions of rows.

## 14.1 Do you need distributed machine learning?

Often, no. A very effective approach is:

1. Use Spark, DuckDB or Polars to **clean and summarise** terabytes of raw data into features.
2. **Take a sample** that fits in memory. A few million rows is often plenty.
3. Train with scikit-learn, XGBoost or LightGBM on one machine.
4. **Apply** the trained model to the full dataset in parallel (section 14.6).

Distributed training is worth it when the training data really does not fit on one machine **and** more data clearly improves the model. Or when you must train many separate models, for example one per district.

How do you know if more data helps? Draw a **learning curve**: train on growing samples and watch the score.

```python
for frac in [0.001, 0.01, 0.1, 0.5]:
    sample = train.sample(fraction=frac, seed=42).toPandas()   # take a sample, bring it to pandas
    ...   # train a model, score it on the same validation set, record the score
# If the score stops improving after 1%, you do not need the full dataset.
```

## 14.2 Why training can be split across machines

Most models are trained by making the **average error** (the loss) as small as possible over all \(n\) examples:

\[
L(\theta) = \frac{1}{n}\sum_{i=1}^{n} \ell(\theta; x_i, y_i)
\]

Here \(\theta\) are the model's parameters. To improve them, we compute the **gradient**, which tells us which direction reduces the error:

\[
\nabla L(\theta) = \frac{1}{n}\sum_{i=1}^{n} \nabla \ell(\theta; x_i, y_i)
\]

Look closely: the gradient is a **sum over examples**. Remember from Chapter 2 that sums are mergeable. So each machine can compute the sum for its own partition, and we add the partial sums together:

\[
\nabla L(\theta) = \frac{1}{n}\sum_{k=1}^{K} \underbrace{\sum_{i \in P_k} \nabla \ell(\theta; x_i, y_i)}_{\text{computed on machine } k}
\]

Each round of training is therefore:

1. send the current \(\theta\) to every machine (**broadcast**);
2. each machine computes the gradient sum for its partition (**map**);
3. add up the partial sums (**reduce**);
4. update \(\theta\) on the driver: \(\theta \leftarrow \theta - \eta \nabla L\), where \(\eta\) is the step size.

This is MapReduce inside a loop. It is also why Spark's in-memory caching matters so much: the same data is read in every round.

### Distributed logistic regression, written by hand

```python
import numpy as np

def sigmoid(z):
    return 1 / (1 + np.exp(-z))

# An RDD of (features as a NumPy array, label 0 or 1), kept in memory because we reuse it
data = (train_df.select("features", "label").rdd
        .map(lambda r: (r.features.toArray(), float(r.label)))
        .cache())

n = data.count()
d = len(data.first()[0])          # number of features
theta = np.zeros(d)               # start with all parameters at zero
lr = 0.5                          # step size

for it in range(50):
    b = spark.sparkContext.broadcast(theta)    # 1. send theta to every machine
    grad = (data
            .map(lambda xy: (sigmoid(xy[0] @ b.value) - xy[1]) * xy[0])  # 2. gradient for each example
            .reduce(lambda a, c: a + c)) / n                              # 3. add them up
    theta -= lr * grad                         # 4. update theta on the driver
    b.unpersist()                              # free the old broadcast copy
```

**The gradient formula:** for logistic regression, the gradient for one example is (prediction minus label) times the features. Wrong, confident predictions produce large gradients and move \(\theta\) the most.

Spark MLlib does the same thing, with better optimisers (L-BFGS) and a smarter way of adding the partial sums (`treeAggregate`), so the driver does not become a bottleneck.

### How decision trees are trained at scale

To build a tree, we must find the best split for each feature. MLlib first groups each numeric feature into at most `maxBins` buckets. Each machine then counts, for each bucket, how many examples of each label it has. These counts are summed across machines (mergeable again), and the driver picks the best split. Random forests and gradient-boosted trees repeat this for every tree.

## 14.3 Spark MLlib in five words

| Word | Meaning | Examples |
|---|---|---|
| **Transformer** | Turns one DataFrame into another: `transform(df)` | `VectorAssembler`, a trained model |
| **Estimator** | Learns from data and produces a Transformer: `fit(df)` | `StringIndexer`, `LogisticRegression` |
| **Pipeline** | A chain of steps. It is itself an Estimator | indexers → assembler → scaler → model |
| **Evaluator** | Computes a score | `BinaryClassificationEvaluator` |
| **Feature vector** | All the features packed into one column | the output of `VectorAssembler` |

## 14.4 A complete pipeline

**The task:** for taxi trips paid by card, predict whether the passenger leaves a tip of at least 20% of the fare.

```python
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler, StandardScaler
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.sql import functions as F

# 1. Prepare the label and some features (clean comes from Chapter 7)
data = (
    clean.filter(F.col("payment_type") == 1)        # card payments only (cash tips are not recorded)
    .withColumn("label", (F.col("tip_amount") >= 0.2 * F.col("fare_amount")).cast("double"))
    .withColumn("PU", F.col("PULocationID").cast("string"))   # zones are categories, not numbers
    .withColumn("DO", F.col("DOLocationID").cast("string"))
    .withColumn("is_weekend", F.col("pickup_dow").isin(1, 7).cast("double"))
    .withColumn("is_airport", F.col("is_airport").cast("double"))
)

# 2. Split by time: train on January and February, test on March
train = data.filter(F.month("tpep_pickup_datetime") <= 2)
test = data.filter(F.month("tpep_pickup_datetime") == 3)
print(train.groupBy("label").count().collect())   # check how balanced the classes are

cat_cols = ["PU", "DO"]
num_cols = ["trip_distance", "duration_min", "speed_kmh", "pickup_hour",
            "is_weekend", "is_airport", "fare_amount"]

# 3. Define the steps
indexers = [StringIndexer(inputCol=c, outputCol=c + "_idx", handleInvalid="keep")
            for c in cat_cols]                       # zone name -> number
encoder = OneHotEncoder(inputCols=[c + "_idx" for c in cat_cols],
                        outputCols=[c + "_oh" for c in cat_cols])   # number -> 0/1 columns
assembler = VectorAssembler(inputCols=num_cols + [c + "_oh" for c in cat_cols],
                            outputCol="raw_features", handleInvalid="skip")   # pack into one vector
scaler = StandardScaler(inputCol="raw_features", outputCol="features", withMean=False)
lr = LogisticRegression(featuresCol="features", labelCol="label", maxIter=50, regParam=0.01)

# 5. Train every step in one go
pipeline = Pipeline(stages=indexers + [encoder, assembler, scaler, lr])
model = pipeline.fit(train)

# 6. Evaluate on the test month
pred = model.transform(test)
auc = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC").evaluate(pred)
pr = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderPR").evaluate(pred)
print(f"AUC-ROC {auc:.3f}   AUC-PR {pr:.3f}")
```

**Why split by time and not at random?** In real use, the model predicts the future from the past. A random split lets the model peek at days that come after the test days, which makes the score look better than it really is.

**Why one-hot encode zones?** Zone 132 is not "bigger" than zone 4. `StringIndexer` turns each zone into a number, and `OneHotEncoder` turns that number into a set of 0/1 columns, so the model does not treat zones as quantities.

!!! tip "Watch out for leakage"
    Ask of every feature: **would I know this value at the moment of prediction?** `total_amount` includes the tip, so using it would leak the answer. The model would look excellent in testing and fail in real use.

### Counting right and wrong predictions

```python
(pred.withColumn("yhat", F.col("prediction").cast("int"))
     .groupBy("label", "yhat").count()
     .orderBy("label", "yhat")
     .show())
# Four rows: true negatives, false positives, false negatives, true positives
```

### Tuning hyperparameters

```python
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.tuning import ParamGridBuilder, TrainValidationSplit

rf = RandomForestClassifier(featuresCol="features", labelCol="label", seed=42)
pipe_rf = Pipeline(stages=indexers + [encoder, assembler, scaler, rf])

grid = (ParamGridBuilder()
        .addGrid(rf.numTrees, [50, 100])     # try 2 values ...
        .addGrid(rf.maxDepth, [6, 10])       # ... times 2 values = 4 models
        .build())

tvs = TrainValidationSplit(
    estimator=pipe_rf,
    estimatorParamMaps=grid,
    evaluator=BinaryClassificationEvaluator(labelCol="label"),
    trainRatio=0.8,          # 80% to train, 20% to compare the settings
    parallelism=4,           # train 4 models at the same time
    seed=42,
)
tvs_model = tvs.fit(train.sample(0.2, seed=1))   # tune on a 20% sample to save time
print(tvs_model.validationMetrics)               # the score of each combination
best = tvs_model.bestModel
```

`CrossValidator` (k-fold cross-validation) is also available, but it costs k times more. On big data, a single validation split is usually enough.

### Feature importance and saving the model

```python
rf_model = best.stages[-1]                 # the last step of the pipeline is the forest
print(rf_model.featureImportances)         # note: each one-hot zone column has its own entry

best.write().overwrite().save("models/tip_rf")       # save the whole pipeline

from pyspark.ml import PipelineModel
loaded = PipelineModel.load("models/tip_rf")         # load it back later, ready to use
```

Saving the **whole pipeline**, not just the model, is important: the indexing and scaling steps are saved too, so new data is prepared exactly the same way.

## 14.5 Other algorithms in MLlib

| Family | MLlib classes |
|---|---|
| Regression | `LinearRegression`, `GeneralizedLinearRegression`, `RandomForestRegressor`, `GBTRegressor` |
| Classification | `LogisticRegression`, `LinearSVC`, `NaiveBayes`, `RandomForestClassifier`, `GBTClassifier` |
| Clustering | `KMeans`, `BisectingKMeans`, `GaussianMixture`, `LDA` (topics, Chapter 11) |
| Recommendation | `ALS` |
| Frequent patterns | `FPGrowth`, `PrefixSpan` |
| Fewer features | `PCA`, `UnivariateFeatureSelector` |

### Recommendations with ALS (MovieLens)

**ALS** recommends items, for example films. Think of a giant table with one row per user, one column per film, and mostly empty cells (nobody has seen every film). ALS fills the empty cells by assuming that each user and each film can be described by a short list of hidden "taste" numbers.

It works by alternating: fix the films' numbers and solve for each user's numbers (every user independently, so in parallel), then fix the users' numbers and solve for the films'.

```python
from pyspark.ml.recommendation import ALS
from pyspark.ml.evaluation import RegressionEvaluator

ratings = spark.read.csv("data/ml-32m/ratings.csv", header=True, inferSchema=True)
train_r, test_r = ratings.randomSplit([0.8, 0.2], seed=42)

als = ALS(userCol="userId", itemCol="movieId", ratingCol="rating",
          rank=32,                    # 32 hidden "taste" numbers per user and per film
          regParam=0.05, maxIter=10,
          coldStartStrategy="drop")   # skip users or films never seen in training
m = als.fit(train_r)

rmse = RegressionEvaluator(labelCol="rating", metricName="rmse").evaluate(m.transform(test_r))
print("Average error in stars:", rmse)
m.recommendForAllUsers(10).show(3, truncate=False)   # top 10 films for each user
```

## 14.6 Using scikit-learn on big data

### Train on a sample, score everything

```python
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier

feats = ["trip_distance", "duration_min", "pickup_hour", "fare_amount"]

# Train on a 5% sample in pandas
sample = train.select(feats + ["label"]).sample(0.05, seed=0).toPandas()
clf = HistGradientBoostingClassifier().fit(sample[feats], sample["label"])

# Send the trained model to every executor once
bclf = spark.sparkContext.broadcast(clf)

@F.pandas_udf("double")
def score(trip_distance: pd.Series, duration_min: pd.Series,
          pickup_hour: pd.Series, fare_amount: pd.Series) -> pd.Series:
    X = pd.concat([trip_distance, duration_min, pickup_hour, fare_amount], axis=1)
    X.columns = feats
    return pd.Series(bclf.value.predict_proba(X)[:, 1])   # probability of a good tip

scored = test.withColumn("p_tip", score(*feats))           # runs in parallel on every partition
```

**How it works:** the model is trained once, on a sample, on the driver. `broadcast` sends one copy to each executor. The pandas UDF then scores the data in batches of thousands of rows, in parallel across the cluster.

### Many small models at once

```python
def fit_zone(pdf: pd.DataFrame) -> pd.DataFrame:
    """Called once per pickup zone, with that zone's trips as a pandas DataFrame."""
    from sklearn.linear_model import LinearRegression
    m = LinearRegression().fit(pdf[["trip_distance"]], pdf["fare_amount"])
    return pd.DataFrame({"PULocationID": [pdf.PULocationID.iloc[0]],
                         "per_mile": [m.coef_[0]],      # extra fare per mile
                         "base": [m.intercept_]})       # starting fare

per_zone = clean.groupBy("PULocationID").applyInPandas(
    fit_zone, schema="PULocationID int, per_mile double, base double")
```

Spark sends each zone's trips to one task and calls `fit_zone` on them. The same pattern can train a forecast for each of Rwanda's 30 districts, or for each health facility, all in parallel.

### Dask and joblib

```python
from dask.distributed import Client
import joblib
from sklearn.model_selection import RandomizedSearchCV

client = Client()
with joblib.parallel_backend("dask"):          # scikit-learn's parallel work goes to Dask workers
    search = RandomizedSearchCV(
        HistGradientBoostingClassifier(),
        param_distributions={"max_depth": [3, 6, None], "learning_rate": [0.03, 0.1, 0.3]},
        n_iter=9, cv=3,
    )
    search.fit(sample[feats], sample["label"])
```

Training deep learning models on many GPUs (PyTorch DDP, `TorchDistributor` in Spark, Ray) uses the same idea as section 14.2: each machine computes gradients on its own data, and the gradients are averaged. That is a natural next step if you want to go further.

## 14.7 Evaluation mistakes to avoid

- **Peeking at the future.** Random splits on time-ordered data let the model see the future. Split by time.
- **The same person in train and test.** If one customer appears in both, the score is too optimistic. Split by customer.
- **Rare events.** Fraud may be 0.1% of transactions. A model that always says "not fraud" is 99.9% accurate and useless. Report AUC-PR, precision among the top k, or recall at a fixed false alarm rate. Use `weightCol` in MLlib to give rare cases more weight.
- **"Significant" but tiny.** With 100 million test rows, even a tiny difference is statistically significant. Ask whether it matters in practice.
- **Changing populations.** A model trained on Kigali data may fail in rural districts. Check performance group by group (Chapter 13).

## Optional lab

1. Build the tip prediction pipeline with a time-based split. Report AUC-ROC and AUC-PR.
2. Compare logistic regression, random forest and gradient-boosted trees: training time and scores.
3. Draw a learning curve with 1%, 5%, 20% and 100% of the training data. Does more data help?
4. Use `applyInPandas` to fit a fare model for each borough. Compare the per-mile prices.
5. **Going further:** train ALS on MovieLens 32M and report the error and some example recommendations.

## Practice project (optional)

**Data (choose one):** New York taxi trips (3 months or more) **or** Amazon Reviews 2023 (one or more large categories) · **Time needed:** about 8 hours · **Not graded.** Tutors are happy to give feedback if you share your repository.

### Goal

Build, evaluate and justify a machine learning pipeline that works on big data, and find out whether more data really helps.

### Choose one problem

**Option A: how long will a taxi trip take? (regression).** Predict the trip duration in minutes at the moment of pickup. Use only what is known at pickup: zones, time, an estimate of the distance, and so on.

**Option B: is a review positive? (classification).** Predict whether a product review is positive (4 or 5 stars) from its text, using Spark's text features.

### Tasks

1. **Frame the problem.** Define what you predict and when. List any features that would leak the answer. Choose your evaluation metrics and explain why.
2. **Feature pipeline.** Build a Spark ML `Pipeline`. Split the data in a way that respects time (Option A) or keeps each product or user on one side only (Option B).
3. **Compare models.** Train at least three models (for example logistic or linear regression, random forest and gradient-boosted trees). Report their scores and training times.
4. **Learning curve.** Train your best model on 0.1%, 1%, 10% and 100% of the training data. Plot the score and the training time against the data size. Is training on many machines worth it here?
5. **Tuning.** Tune two hyperparameters with `TrainValidationSplit` on a sample, then retrain on all the data. Discuss how expensive tuning is at scale.
6. **Scoring and analysis.** Score the full test set. Look at errors by group (borough and hour, or product category). Save the model and load it back.

### Going further

- Train a scikit-learn or LightGBM model on a sample and score the full data with a pandas UDF. Compare with MLlib.
- Use `applyInPandas` to train one model per borough or category. Is it better than one model for everything?

## Check yourself

1. Why is the gradient a mergeable statistic? Is the median of the errors mergeable?
2. Why does MLlib group numeric features into buckets when building trees?
3. A colleague reports 99.9% accuracy for fraud detection. What questions do you ask?

??? success "Answer to question 3"
    What share of transactions are fraud? (If it is 0.1%, always answering "no fraud" already gives 99.9%.) What are the precision and recall on fraud cases? Was the split done by time, and by customer? Were any features only known after the fact?

## Further reading

- Meng et al. (2016). *MLlib: Machine Learning in Apache Spark*. Journal of Machine Learning Research.
- Spark documentation: *MLlib Main Guide*.
- Bottou, Curtis and Nocedal (2018). *Optimization Methods for Large-Scale Machine Learning*. SIAM Review.
