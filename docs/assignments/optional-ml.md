# Optional machine learning exercise

**Chapter:** 14 (optional) · **Data (choose one):** New York taxi trips (3 months or more) **or** Amazon Reviews 2023 (one or more large categories) · **Time needed:** about 8 hours · **Not graded**

!!! info "For students who want to explore"
    Chapter 14 is not taught in class, and this exercise is not graded. It is for students who want to practise machine learning at scale on their own, or who plan to use it in their capstone. Tutors are happy to give feedback if you share your repository.

## Goal

Build, evaluate and justify a machine learning pipeline that works on big data, and find out whether more data really helps.

## Choose one problem

**Option A: how long will a taxi trip take? (regression).** Predict the trip duration in minutes at the moment of pickup. Use only what is known at pickup: zones, time, an estimate of the distance, and so on.

**Option B: is a review positive? (classification).** Predict whether a product review is positive (4 or 5 stars) from its text, using Spark's text features.

## Tasks

1. **Frame the problem.** Define what you predict and when. List any features that would leak the answer. Choose your evaluation metrics and explain why.
2. **Feature pipeline.** Build a Spark ML `Pipeline`. Split the data in a way that respects time (Option A) or keeps each product or user on one side only (Option B).
3. **Compare models.** Train at least three models (for example logistic or linear regression, random forest and gradient-boosted trees). Report their scores and training times.
4. **Learning curve.** Train your best model on 0.1%, 1%, 10% and 100% of the training data. Plot the score and the training time against the data size. Is training on many machines worth it here?
5. **Tuning.** Tune two hyperparameters with `TrainValidationSplit` on a sample, then retrain on all the data. Discuss how expensive tuning is at scale.
6. **Scoring and analysis.** Score the full test set. Look at errors by group (borough and hour, or product category). Save the model and load it back.

## Going further

- Train a scikit-learn or LightGBM model on a sample and score the full data with a pandas UDF. Compare with MLlib.
- Use `applyInPandas` to train one model per borough or category. Is it better than one model for everything?
