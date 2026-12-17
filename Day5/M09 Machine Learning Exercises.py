# Databricks notebook source
# MAGIC %md
# MAGIC # M09 Exercises: Machine Learning for Data Engineers
# MAGIC
# MAGIC Six scikit-learn tasks on the `m09_customers` churn table: exploration, a stratified split and baseline, a preprocessing pipeline, class imbalance, model comparison, and customer segmentation with K-Means. Each task has a To Do list, a cell for your solution, the answer, and a justification.

# COMMAND ----------

# DBTITLE 1,How to use and To Do task list
# MAGIC %md
# MAGIC ## How to use this notebook
# MAGIC 1. Run the **Setup** cell. It loads `lakemeter_catalog.data_ai_labs.m09_customers` (created in the M09 lab) into pandas and defines the feature lists.
# MAGIC 2. Do the tasks in order: later answers reuse the split and the preprocessing from earlier ones.
# MAGIC 3. Write your solution first, then run the **Answer** and read the **Justification**. All random steps use `random_state=42`, so your numbers should match.
# MAGIC
# MAGIC Refresher: [M09 Machine Learning Beginner Guide](/#notebook/393711466382223), [M09 lab](/#notebook/393711466382192).
# MAGIC
# MAGIC ## To Do task list
# MAGIC - [ ] Task 1: Explore the data (size, missing values, churn rate)
# MAGIC - [ ] Task 2: Stratified train/test split and a baseline
# MAGIC - [ ] Task 3: Preprocessing pipeline and logistic regression
# MAGIC - [ ] Task 4: Handle class imbalance
# MAGIC - [ ] Task 5: Compare with a random forest using ROC AUC
# MAGIC - [ ] Task 6: Segment customers with K-Means

# COMMAND ----------

# DBTITLE 1,Setup
# Setup: load the churn table and define features
import pandas as pd
from sklearn.model_selection import train_test_split
from sklearn.compose import ColumnTransformer
from sklearn.pipeline import Pipeline
from sklearn.impute import SimpleImputer
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from sklearn.linear_model import LogisticRegression
from sklearn.ensemble import RandomForestClassifier
from sklearn.cluster import KMeans
from sklearn.metrics import accuracy_score, precision_score, recall_score, f1_score, roc_auc_score

pdf = spark.table("lakemeter_catalog.data_ai_labs.m09_customers").toPandas()

NUM = ["age", "tenure_months", "monthly_charges", "total_spend", "support_calls", "num_products"]
CAT = ["contract", "internet_service", "payment_method"]
TARGET = "churn"

def evaluate(name, model, X_test, y_test):
    """Return the main classification metrics of a fitted model as one row."""
    pred = model.predict(X_test)
    proba = model.predict_proba(X_test)[:, 1]
    return {"model": name,
            "accuracy": round(accuracy_score(y_test, pred), 3),
            "precision": round(precision_score(y_test, pred), 3),
            "recall": round(recall_score(y_test, pred), 3),
            "f1": round(f1_score(y_test, pred), 3),
            "roc_auc": round(roc_auc_score(y_test, proba), 3)}

print("loaded", pdf.shape)

# COMMAND ----------

# DBTITLE 1,Task 1
# MAGIC %md
# MAGIC ### Task 1: Explore the data
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Print the number of rows and columns
# MAGIC - [ ] Print the columns that have missing values and how many
# MAGIC - [ ] Print the churn rate (share of customers with `churn = 1`)
# MAGIC - [ ] Show the churn rate per `contract` type
# MAGIC
# MAGIC **Expected result:** 5,000 rows, 11 columns; `monthly_charges` has 50 missing values; churn rate 20.8%; Month-to-month 29.2%, One year 12.4%, Two year 7.1%

# COMMAND ----------

# DBTITLE 1,Task 1 - Your solution
# TODO Task 1: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 1 - Answer
print("shape:", pdf.shape)

missing = pdf.isna().sum()
print("missing values:", missing[missing > 0].to_dict())

print("churn rate:", round(pdf[TARGET].mean(), 3))

display(pdf.groupby("contract")[TARGET].mean().round(3).reset_index(name="churn_rate"))

# COMMAND ----------

# DBTITLE 1,Task 1 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 1
# MAGIC - **Look before you model:** size, missing values and class balance decide the next steps (imputation, stratification, metric choice).
# MAGIC - **50 missing `monthly_charges`** would crash most scikit-learn models ("Input X contains NaN"), so they must be handled inside the pipeline (Task 3).
# MAGIC - **A 20.8% churn rate means imbalanced classes:** only about 1 in 5 customers churns, so accuracy alone will be misleading (Task 2).
# MAGIC - **Churn by contract** is a quick sanity check that the target behaves as the business expects: month-to-month customers churn about 4 times as often as two-year customers, so `contract` is likely a strong feature.

# COMMAND ----------

# DBTITLE 1,Task 2
# MAGIC %md
# MAGIC ### Task 2: Stratified train/test split and a baseline
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Build `X` (all `NUM` + `CAT` columns) and `y` (`churn`)
# MAGIC - [ ] Split 80/20 with `random_state=42` and `stratify=y`
# MAGIC - [ ] Print the size and churn rate of both sets
# MAGIC - [ ] Print the accuracy of a "model" that always predicts "no churn"
# MAGIC
# MAGIC **Expected result:** 4,000 train and 1,000 test rows, both 20.8% churn; baseline accuracy 0.792

# COMMAND ----------

# DBTITLE 1,Task 2 - Your solution
# TODO Task 2: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 2 - Answer
X = pdf[NUM + CAT]
y = pdf[TARGET].astype(int)

X_train, X_test, y_train, y_test = train_test_split(
    X, y, test_size=0.2, random_state=42, stratify=y)

print("train:", len(X_train), "churn rate", round(y_train.mean(), 3))
print("test: ", len(X_test), "churn rate", round(y_test.mean(), 3))

baseline_accuracy = (y_test == 0).mean()
print("baseline accuracy (always 'no churn'):", round(baseline_accuracy, 3))

# COMMAND ----------

# DBTITLE 1,Task 2 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 2
# MAGIC - **A held-out test set** measures how the model does on customers it has never seen; scoring on training data rewards memorizing.
# MAGIC - **`stratify=y`** keeps the 20.8% churn share in both sets, so the test score is not distorted by a lucky or unlucky split.
# MAGIC - **Fixed `random_state`** makes results reproducible for everyone in the class.
# MAGIC - **The baseline is the bar to beat:** predicting "no churn" for everybody is already 79.2% accurate and finds zero churners. Any model must be judged against that, not against 0%.
# MAGIC - **Split before any preprocessing** so that statistics like medians and scaling are learned from training data only (no data leakage).

# COMMAND ----------

# DBTITLE 1,Task 3
# MAGIC %md
# MAGIC ### Task 3: Preprocessing pipeline and logistic regression
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Build a `ColumnTransformer` `prep`: numeric columns -> median imputation + `StandardScaler`; categorical columns -> most-frequent imputation + `OneHotEncoder(handle_unknown="ignore")`
# MAGIC - [ ] Put `prep` and `LogisticRegression(max_iter=1000)` in one `Pipeline` and fit it on the training set
# MAGIC - [ ] Evaluate it on the test set with `evaluate()`
# MAGIC
# MAGIC **Expected result:** accuracy 0.804, precision 0.561, recall 0.264, F1 0.359, ROC AUC 0.793

# COMMAND ----------

# DBTITLE 1,Task 3 - Your solution
# TODO Task 3: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 3 - Answer
prep = ColumnTransformer([
    ("num", Pipeline([("impute", SimpleImputer(strategy="median")),
                      ("scale", StandardScaler())]), NUM),
    ("cat", Pipeline([("impute", SimpleImputer(strategy="most_frequent")),
                      ("onehot", OneHotEncoder(handle_unknown="ignore"))]), CAT),
])

lr = Pipeline([("prep", prep), ("model", LogisticRegression(max_iter=1000))])
lr.fit(X_train, y_train)

results = [evaluate("logistic regression", lr, X_test, y_test)]
display(pd.DataFrame(results))

# COMMAND ----------

# DBTITLE 1,Task 3 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 3
# MAGIC - **One pipeline for all steps** means imputation, scaling and encoding are learned on the training data and applied identically to test data and later to production data. It prevents leakage and "works in the notebook, fails in production" bugs.
# MAGIC - **Median imputation** is robust to outliers in `monthly_charges`; **most-frequent** suits categories.
# MAGIC - **Scaling** puts features like `total_spend` (thousands) and `support_calls` (single digits) on the same scale so logistic regression treats them fairly.
# MAGIC - **One-hot encoding** turns text categories into numbers without inventing an order; `handle_unknown="ignore"` stops new categories in production from crashing the model.
# MAGIC - **Read the metrics together:** accuracy 0.804 is barely above the 0.792 baseline, and recall 0.264 means about 3 in 4 churners are missed. ROC AUC 0.793 shows the model *ranks* customers well, so the default 0.5 threshold is the problem (Task 4).

# COMMAND ----------

# DBTITLE 1,Task 4
# MAGIC %md
# MAGIC ### Task 4: Handle class imbalance
# MAGIC The retention team says: "Missing a churner is much worse than calling a happy customer."
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Train the same pipeline with `LogisticRegression(max_iter=1000, class_weight="balanced")`
# MAGIC - [ ] Evaluate it and add the row to `results`
# MAGIC - [ ] Display both models side by side and decide which one to give the retention team
# MAGIC
# MAGIC **Expected result:** balanced model recall 0.764 (up from 0.264), precision 0.415, F1 0.538, accuracy 0.727

# COMMAND ----------

# DBTITLE 1,Task 4 - Your solution
# TODO Task 4: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 4 - Answer
lr_balanced = Pipeline([("prep", prep),
                        ("model", LogisticRegression(max_iter=1000, class_weight="balanced"))])
lr_balanced.fit(X_train, y_train)

results = [evaluate("logistic regression", lr, X_test, y_test),
           evaluate("logistic regression (balanced)", lr_balanced, X_test, y_test)]
display(pd.DataFrame(results))

# COMMAND ----------

# DBTITLE 1,Task 4 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 4
# MAGIC - **`class_weight="balanced"`** makes each churner count about 4 times as much as a non-churner during training, so the model stops ignoring the minority class.
# MAGIC - **Recall rises from 0.264 to 0.764:** the team now reaches about 3 in 4 churners instead of 1 in 4. That matches the business rule "missing a churner is worse".
# MAGIC - **Lower accuracy (0.727) is acceptable:** the extra mistakes are mostly false alarms (precision 0.415), which only cost a phone call. Accuracy is the wrong metric for imbalanced problems.
# MAGIC - **F1 improves (0.359 -> 0.538)**, confirming a better balance of precision and recall.
# MAGIC - **ROC AUC stays about the same (0.793 -> 0.792):** the ranking ability did not change; only the decision point moved. Adjusting the probability threshold achieves a similar effect.
# MAGIC - **Recommendation:** give the retention team the balanced model.

# COMMAND ----------

# DBTITLE 1,Task 5
# MAGIC %md
# MAGIC ### Task 5: Compare with a random forest
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Train the same pipeline with `RandomForestClassifier(n_estimators=200, random_state=42, class_weight="balanced")`
# MAGIC - [ ] Add it to `results` and display all three models
# MAGIC - [ ] Use **ROC AUC** to decide which model ranks customers best
# MAGIC
# MAGIC **Expected result:** random forest ROC AUC 0.760, lower than logistic regression (0.793 / 0.792)

# COMMAND ----------

# DBTITLE 1,Task 5 - Your solution
# TODO Task 5: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 5 - Answer
rf = Pipeline([("prep", prep),
               ("model", RandomForestClassifier(n_estimators=200, random_state=42, class_weight="balanced"))])
rf.fit(X_train, y_train)

results = [evaluate("logistic regression", lr, X_test, y_test),
           evaluate("logistic regression (balanced)", lr_balanced, X_test, y_test),
           evaluate("random forest (balanced)", rf, X_test, y_test)]
display(pd.DataFrame(results).sort_values("roc_auc", ascending=False))

# COMMAND ----------

# DBTITLE 1,Task 5 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 5
# MAGIC - **ROC AUC compares models independently of the threshold:** it measures how well each model ranks churners above non-churners, so it is fair to compare models trained with different settings.
# MAGIC - **The random forest does worse here (0.760):** a more complex model is not automatically better. With few, mostly linear signals (contract, tenure, charges), logistic regression generalizes well, while the forest tends to fit noise in the training data.
# MAGIC - **The forest also has very low recall (0.202)** at the default threshold despite `class_weight`, because fully grown trees produce probabilities that are poorly calibrated.
# MAGIC - **Prefer the simpler model when it performs as well or better:** logistic regression is faster, easier to explain ("month-to-month contracts raise churn risk") and easier to monitor.
# MAGIC - Use the same split, preprocessing and metrics for every candidate; otherwise the comparison is not fair.

# COMMAND ----------

# DBTITLE 1,Task 6
# MAGIC %md
# MAGIC ### Task 6: Segment customers with K-Means
# MAGIC Marketing wants a handful of customer groups for different campaigns (no target column: unsupervised learning).
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Impute and scale the `NUM` columns
# MAGIC - [ ] Fit K-Means for k = 2 to 6 (`n_init=10`, `random_state=42`) and print the inertia for each k
# MAGIC - [ ] Choose k = 4, add a `segment` column and show the average features and churn rate per segment
# MAGIC
# MAGIC **Expected result:** inertia 23,296.7 (k=2), 20,773.1, 18,907.9, 17,320.2, 16,171.0 (k=6); 4 segments covering all 5,000 customers

# COMMAND ----------

# DBTITLE 1,Task 6 - Your solution
# TODO Task 6: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 6 - Answer
scale_num = Pipeline([("impute", SimpleImputer(strategy="median")), ("scale", StandardScaler())])
Z = scale_num.fit_transform(pdf[NUM])

for k in range(2, 7):
    km = KMeans(n_clusters=k, n_init=10, random_state=42).fit(Z)
    print(f"k={k}  inertia={km.inertia_:,.1f}")

km4 = KMeans(n_clusters=4, n_init=10, random_state=42).fit(Z)
segments = pdf.assign(segment=km4.labels_)

profile = (segments.groupby("segment")
           .agg(customers=("customer_id", "count"),
                avg_age=("age", "mean"),
                avg_tenure=("tenure_months", "mean"),
                avg_monthly=("monthly_charges", "mean"),
                avg_support_calls=("support_calls", "mean"),
                churn_rate=("churn", "mean"))
           .round(2).reset_index())
print("customers in segments:", profile["customers"].sum())
display(profile)

# COMMAND ----------

# DBTITLE 1,Task 6 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 6
# MAGIC - **Scaling is essential for K-Means:** it groups by distance, so without scaling `total_spend` (thousands) would dominate every other feature.
# MAGIC - **Inertia always falls as k grows** (23,296.7 -> 16,171.0); look for the "elbow" where gains get smaller. Here the curve is smooth with no sharp elbow, so k is a business choice: 4 groups is a number marketing can actually run campaigns for.
# MAGIC - **`n_init=10` and `random_state=42`** run K-Means from several starting points and make results reproducible.
# MAGIC - **Profiling turns clusters into personas:** average tenure, charges, support calls and churn rate per segment tell marketing *who* each group is (for example "new, high-paying, many support calls, high churn").
# MAGIC - **`churn` was not used to build the segments,** only to describe them afterwards, which keeps segmentation and prediction as separate questions.
# MAGIC - Segment labels (0 to 3) are arbitrary; name them after profiling.