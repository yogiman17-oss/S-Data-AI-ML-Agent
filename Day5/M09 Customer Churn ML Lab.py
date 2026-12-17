# Databricks notebook source
# MAGIC %md
# MAGIC # M09 Lab: Machine Learning Fundamentals
# MAGIC
# MAGIC Build a basic customer churn prediction model with Python and scikit-learn. You explore a telecom-style customer dataset, engineer features, train and evaluate classification models in an ML pipeline, try regression and clustering, and score all customers into a Delta table.
# MAGIC
# MAGIC **Covers:** supervised vs unsupervised learning, regression and classification, clustering, feature engineering, training and testing datasets, model evaluation, and ML pipelines (with MLflow tracking).
# MAGIC
# MAGIC **Run order:** top to bottom. Tables use the prefix `m09_` in `lakemeter_catalog.data_ai_labs`.
# MAGIC
# MAGIC **Beginner guide:** new to these topics? Read the [M09 Machine Learning Beginner Guide](/#notebook/393711466382223) first for explanations, diagrams and analogies.
# MAGIC
# MAGIC **Quiz:** finished the lab? Test yourself with the [M09 Machine Learning Quiz](/#notebook/393711466382195).

# COMMAND ----------

# DBTITLE 1,Lab configuration
dbutils.widgets.text("catalog", "lakemeter_catalog", "Catalog")
dbutils.widgets.text("schema", "data_ai_labs", "Schema")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")


def T(name):
    return f"`{CATALOG}`.`{SCHEMA}`.m09_{name}"


print("Customer table:", T("customers"))

# COMMAND ----------

# DBTITLE 1,Step 1 concepts
# MAGIC %md
# MAGIC ## Step 1: Machine learning concepts
# MAGIC
# MAGIC | Type | Learns from | Task | Example in this lab |
# MAGIC | --- | --- | --- | --- |
# MAGIC | **Supervised** | Labelled data (features plus a known target) | **Classification** (predict a category) | Will a customer churn? (yes / no) |
# MAGIC | | | **Regression** (predict a number) | What is a customer's total spend? |
# MAGIC | **Unsupervised** | Unlabelled data | **Clustering** (find groups) | Customer segments |
# MAGIC
# MAGIC **Workflow:** data, then exploration, then feature engineering, then a train / test split, then model training, then evaluation, then deployment and scoring. An **ML pipeline** bundles preprocessing and the model, so exactly the same steps are applied in training and in scoring.

# COMMAND ----------

# DBTITLE 1,Generate the customer dataset
import numpy as np
import pandas as pd

rng = np.random.default_rng(42)
n = 5000

contract = rng.choice(["Month-to-month", "One year", "Two year"], n, p=[0.55, 0.25, 0.20])
internet = rng.choice(["Fiber", "DSL", "None"], n, p=[0.45, 0.40, 0.15])
tenure = rng.integers(1, 72, n)
monthly = rng.normal(70, 25, n).clip(20, 150).round(2)
support_calls = rng.poisson(1.5, n)
num_products = rng.integers(1, 6, n)

# Churn depends on the features (with noise), as in real customer data
logit = (-1.0 + 1.2 * (contract == "Month-to-month") - 0.8 * (contract == "Two year")
         - 0.04 * tenure + 0.015 * (monthly - 70) + 0.35 * support_calls
         + 0.4 * (internet == "Fiber") - 0.2 * num_products)
churn = (rng.random(n) < 1 / (1 + np.exp(-logit))).astype(int)

df = pd.DataFrame({
    "customer_id": np.arange(1, n + 1),
    "age": rng.integers(18, 75, n),
    "tenure_months": tenure,
    "contract": contract,
    "internet_service": internet,
    "payment_method": rng.choice(["UPI", "Card", "Bank transfer", "Cash"], n),
    "monthly_charges": monthly,
    "total_spend": (monthly * tenure * rng.normal(1, 0.05, n)).round(2),
    "support_calls": support_calls,
    "num_products": num_products,
    "churn": churn,
})
df.loc[rng.choice(n, 50, replace=False), "monthly_charges"] = np.nan   # missing values to impute

spark.createDataFrame(df).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T("customers"))
print(f"Saved {len(df)} customers; churn rate {df['churn'].mean():.1%}")

# COMMAND ----------

# DBTITLE 1,Step 2 overview
# MAGIC %md
# MAGIC ## Step 2: Exploratory data analysis
# MAGIC
# MAGIC Check the class balance, missing values and how churn varies with each feature before modelling.

# COMMAND ----------

# DBTITLE 1,Explore the data
data = spark.table(T("customers")).toPandas()

print("Rows:", len(data))
print("Missing values:\n", data.isna().sum()[data.isna().sum() > 0])
print("\nChurn rate by contract:\n", data.groupby("contract")["churn"].mean().round(3))
print("\nChurn rate by internet service:\n", data.groupby("internet_service")["churn"].mean().round(3))

display(data.groupby("churn")[["tenure_months", "monthly_charges", "support_calls", "num_products"]].mean().round(2).reset_index())

# COMMAND ----------

# DBTITLE 1,Step 3 overview
# MAGIC %md
# MAGIC ## Step 3: Feature engineering and train / test split
# MAGIC
# MAGIC * **New features:** support calls per year of tenure, a short-tenure flag, and average spend per product
# MAGIC * **Numeric features:** impute missing values with the median, then standardise
# MAGIC * **Categorical features:** one-hot encode
# MAGIC * **Split:** 80% train, 20% test, **stratified** so both sets keep the same churn rate. The test set is never used for training, so it measures how the model generalises to new customers.

# COMMAND ----------

# DBTITLE 1,Features and split
from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler


def add_features(frame):
    out = frame.copy()
    out["calls_per_year"] = out["support_calls"] / (out["tenure_months"] / 12)
    out["is_new_customer"] = (out["tenure_months"] <= 6).astype(int)
    out["spend_per_product"] = out["monthly_charges"] / out["num_products"]
    return out


features = add_features(data)
NUMERIC = ["age", "tenure_months", "monthly_charges", "support_calls", "num_products",
           "calls_per_year", "is_new_customer", "spend_per_product"]
CATEGORICAL = ["contract", "internet_service", "payment_method"]

X = features[NUMERIC + CATEGORICAL]
y = features["churn"]
X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, stratify=y, random_state=42)

preprocess = ColumnTransformer([
    ("num", Pipeline([("impute", SimpleImputer(strategy="median")), ("scale", StandardScaler())]), NUMERIC),
    ("cat", OneHotEncoder(handle_unknown="ignore"), CATEGORICAL),
])
print(f"Train: {len(X_train)} rows (churn {y_train.mean():.1%}) | Test: {len(X_test)} rows (churn {y_test.mean():.1%})")

# COMMAND ----------

# DBTITLE 1,Step 4 overview
# MAGIC %md
# MAGIC ## Step 4: Train and evaluate classification models
# MAGIC
# MAGIC | Metric | Meaning for churn |
# MAGIC | --- | --- |
# MAGIC | Accuracy | Share of all predictions that are correct (misleading when classes are imbalanced) |
# MAGIC | Precision | Of customers we flag as churners, how many really churn |
# MAGIC | Recall | Of customers who really churn, how many we catch |
# MAGIC | F1 | Balance of precision and recall |
# MAGIC | ROC AUC | How well the model ranks churners above non-churners (0.5 = random, 1.0 = perfect) |
# MAGIC
# MAGIC Runs are tracked with **MLflow** so parameters and metrics can be compared in the notebook's experiment.

# COMMAND ----------

# DBTITLE 1,Train and compare models
import mlflow
from sklearn.ensemble import RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (accuracy_score, confusion_matrix, f1_score, precision_score,
                             recall_score, roc_auc_score)

candidates = {
    "logistic_regression": LogisticRegression(max_iter=1000, class_weight="balanced"),
    "random_forest": RandomForestClassifier(n_estimators=200, max_depth=8, class_weight="balanced", random_state=42),
}

results, fitted = [], {}
for name, model in candidates.items():
    pipe = Pipeline([("prep", preprocess), ("model", model)])
    with mlflow.start_run(run_name=f"m09_{name}"):
        pipe.fit(X_train, y_train)
        pred = pipe.predict(X_test)
        proba = pipe.predict_proba(X_test)[:, 1]
        metrics = {
            "accuracy": accuracy_score(y_test, pred),
            "precision": precision_score(y_test, pred),
            "recall": recall_score(y_test, pred),
            "f1": f1_score(y_test, pred),
            "roc_auc": roc_auc_score(y_test, proba),
        }
        mlflow.log_params({"model": name, **{k: v for k, v in model.get_params().items()
                                              if k in ("n_estimators", "max_depth", "max_iter")}})
        mlflow.log_metrics(metrics)
    fitted[name] = pipe
    results.append({"model": name, **{k: round(v, 3) for k, v in metrics.items()}})

results_df = pd.DataFrame(results).sort_values("roc_auc", ascending=False)
display(results_df)

best_name = results_df.iloc[0]["model"]
best_model = fitted[best_name]
cm = confusion_matrix(y_test, best_model.predict(X_test))
print(f"Best model: {best_name}")
print(pd.DataFrame(cm, index=["actual_stay", "actual_churn"], columns=["pred_stay", "pred_churn"]))

# COMMAND ----------

# DBTITLE 1,Feature importance
rf = fitted["random_forest"]
feature_names = rf.named_steps["prep"].get_feature_names_out()
importance = (pd.DataFrame({"feature": feature_names, "importance": rf.named_steps["model"].feature_importances_})
              .sort_values("importance", ascending=False).head(10))
importance["importance"] = importance["importance"].round(3)
display(importance)

# COMMAND ----------

# DBTITLE 1,Step 5 overview
# MAGIC %md
# MAGIC ## Step 5: Regression and clustering
# MAGIC
# MAGIC * **Regression:** predict a continuous value (`total_spend`) and evaluate it with MAE (average absolute error) and R² (share of variance explained).
# MAGIC * **Clustering:** group customers with K-Means, without using the churn label, and then profile each segment.

# COMMAND ----------

# DBTITLE 1,Regression: predict total spend
from sklearn.linear_model import LinearRegression
from sklearn.metrics import mean_absolute_error, r2_score

reg_features = ["tenure_months", "monthly_charges", "num_products"]
Xr = features[reg_features]
yr = features["total_spend"]
Xr_train, Xr_test, yr_train, yr_test = train_test_split(Xr, yr, test_size=0.2, random_state=42)

reg = Pipeline([("impute", SimpleImputer(strategy="median")), ("model", LinearRegression())])
reg.fit(Xr_train, yr_train)
yr_pred = reg.predict(Xr_test)
print(f"MAE: {mean_absolute_error(yr_test, yr_pred):,.0f} | R2: {r2_score(yr_test, yr_pred):.3f}")

# A linear model cannot capture tenure x monthly_charges; adding the interaction feature fixes that
Xr2 = Xr.assign(tenure_x_monthly=features["tenure_months"] * features["monthly_charges"])
Xr2_train, Xr2_test, _, _ = train_test_split(Xr2, yr, test_size=0.2, random_state=42)
reg.fit(Xr2_train, yr_train)
print(f"With interaction feature -> R2: {r2_score(yr_test, reg.predict(Xr2_test)):.3f}")

# COMMAND ----------

# DBTITLE 1,Clustering: customer segments
from sklearn.cluster import KMeans

seg_features = ["tenure_months", "monthly_charges", "support_calls", "num_products"]
seg_pipe = Pipeline([("impute", SimpleImputer(strategy="median")), ("scale", StandardScaler()),
                     ("kmeans", KMeans(n_clusters=4, n_init=10, random_state=42))])
features["segment"] = seg_pipe.fit_predict(features[seg_features])

profile = (features.groupby("segment")
           .agg(customers=("customer_id", "count"), avg_tenure=("tenure_months", "mean"),
                avg_monthly=("monthly_charges", "mean"), avg_calls=("support_calls", "mean"),
                churn_rate=("churn", "mean"))
           .round(2).reset_index())
display(profile)

# COMMAND ----------

# DBTITLE 1,Step 6 overview
# MAGIC %md
# MAGIC ## Step 6: Score all customers
# MAGIC
# MAGIC Apply the best pipeline to every customer and save churn probabilities and a risk band to a Delta table that a retention team (or a dashboard) can use.

# COMMAND ----------

# DBTITLE 1,Score and save
scores = features[["customer_id", "contract", "tenure_months", "segment", "churn"]].copy()
scores["churn_probability"] = best_model.predict_proba(features[NUMERIC + CATEGORICAL])[:, 1].round(4)
scores["risk_band"] = pd.cut(scores["churn_probability"], bins=[0, 0.3, 0.6, 1.0],
                             labels=["Low", "Medium", "High"], include_lowest=True).astype(str)
scores["model_name"] = best_name

spark.createDataFrame(scores).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T("churn_scores"))
display(spark.sql(f"""SELECT risk_band, COUNT(*) AS customers, ROUND(AVG(churn), 3) AS actual_churn_rate
                     FROM {T('churn_scores')} GROUP BY risk_band ORDER BY actual_churn_rate DESC"""))

# COMMAND ----------

# DBTITLE 1,Exercises
# MAGIC %md
# MAGIC ## Exercises
# MAGIC
# MAGIC 1. Add a `GradientBoostingClassifier` to `candidates` and compare its ROC AUC with the other models.
# MAGIC 2. Change the classification threshold from 0.5 to 0.3 for the best model. How do precision and recall change, and which threshold suits a retention campaign?
# MAGIC 3. Use `GridSearchCV` with 5-fold cross-validation to tune `max_depth` and `n_estimators` of the random forest.
# MAGIC 4. Try `k = 2..8` for K-Means and plot the inertia (elbow method). Which `k` would you choose?
# MAGIC 5. Stretch: log the best pipeline with `mlflow.sklearn.log_model`, register it in Unity Catalog and load it back to score new customers.