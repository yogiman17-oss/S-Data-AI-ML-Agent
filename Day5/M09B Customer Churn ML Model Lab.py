# Databricks notebook source
# MAGIC %md
# MAGIC # M09B Lab: Build, Track and Serve the Churn Model
# MAGIC
# MAGIC Take the customer churn dataset from the [M09 Customer Churn ML Lab](/editor/notebooks/393711466382192) and build a production-style ML workflow: engineer prediction features, train and compare models under one **MLflow experiment**, evaluate the supervised classifier and the unsupervised segmentation, trace the scoring code, register the champion in Unity Catalog, and score every customer into a Delta table.
# MAGIC
# MAGIC **Covers:** MLflow experiments, runs, evaluation and traces, model selection by metric, the Unity Catalog model registry, prediction engineering and batch scoring.
# MAGIC
# MAGIC **Run top to bottom on serverless.** Prerequisite: the M09 lab — or simply run this notebook, it reads the lab's `m09_customers` table and regenerates it deterministically if it is missing.
# MAGIC
# MAGIC Related: [M09 Beginner Guide](/editor/notebooks/393711466382223) | [M09 Quiz](/editor/notebooks/393711466382195) | [M09 Exercises](/editor/notebooks/914845132394312)

# COMMAND ----------

# DBTITLE 1,Lab configuration
import mlflow
from databricks.sdk import WorkspaceClient
from mlflow.tracking import MlflowClient

dbutils.widgets.text("catalog", "lakemeter_catalog", "Catalog")
dbutils.widgets.text("schema", "data_ai_labs", "Schema")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")


def T(name):
    return f"`{CATALOG}`.`{SCHEMA}`.{name}"


# One MLflow experiment holds every run, evaluation and trace this lab produces
USER = WorkspaceClient().current_user.me().user_name
EXPERIMENT = f"/Users/{USER}/m09b_churn_model"
mlflow.set_experiment(EXPERIMENT)

# Register and load models through Unity Catalog, not the workspace registry
mlflow.set_registry_uri("databricks-uc")
MODEL_NAME = f"{CATALOG}.{SCHEMA}.m09b_churn_classifier"
client = MlflowClient(registry_uri="databricks-uc")

print("Experiment:", EXPERIMENT)
print("Registered model:", MODEL_NAME)
print("Scores table:", T("m09b_churn_predictions"))

# COMMAND ----------

# DBTITLE 1,Step 1 overview
# MAGIC %md
# MAGIC ## Step 1: Get the churn dataset (from the M09 lab)
# MAGIC
# MAGIC **To Do**
# MAGIC * Read `m09_customers` written by the M09 Customer Churn ML Lab
# MAGIC * If the table is missing, regenerate it with the lab's exact generator (seed 42) so both labs work on identical data
# MAGIC
# MAGIC **Expected result:** 5000 customers with a churn rate near 20.8% — the control totals recorded when the M09 lab ran.

# COMMAND ----------

# DBTITLE 1,Load or regenerate data
import numpy as np
import pandas as pd

EXPECTED_ROWS, EXPECTED_CHURN = 5000, 0.208  # control totals from the M09 lab run


def generate_customers():
    """The M09 lab generator, unchanged: same seed -> the same 5000 customers."""
    rng = np.random.default_rng(42)
    n = EXPECTED_ROWS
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
    df.loc[rng.choice(n, 50, replace=False), "monthly_charges"] = np.nan  # missing values to impute
    return df


try:
    data = spark.table(T("m09_customers")).toPandas()
    source = "Loaded from m09_customers (M09 lab)"
except Exception:
    data = generate_customers()
    spark.createDataFrame(data).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T("m09_customers"))
    source = "Regenerated with the M09 generator (seed 42)"

data = data.sort_values("customer_id").reset_index(drop=True)
print(f"{source}: {len(data)} customers | churn rate {data['churn'].mean():.1%}")

# COMMAND ----------

# DBTITLE 1,Step 1 checks
checks = {
    f"row count is {EXPECTED_ROWS} (control total)": len(data) == EXPECTED_ROWS,
    f"churn rate near {EXPECTED_CHURN:.1%} (control total)": abs(data["churn"].mean() - EXPECTED_CHURN) < 0.005,
    "50 missing monthly_charges for imputation": int(data["monthly_charges"].isna().sum()) == 50,
}
for name, ok in checks.items():
    print(("PASS" if ok else "FAIL") + ":", name)
assert all(checks.values()), "Step 1 checks failed"

# COMMAND ----------

# DBTITLE 1,Step 2 overview
# MAGIC %md
# MAGIC ## Step 2: Prediction engineering — features and train / test split
# MAGIC
# MAGIC **To Do**
# MAGIC * Engineer the prediction features: calls per year of tenure, a new-customer flag, spend per product
# MAGIC * Split 80 / 20 stratified on churn; keep every transform (impute, scale, one-hot) **inside** the pipeline so the logged model accepts raw rows
# MAGIC * Keep `total_spend` out of the features — it accumulates while the customer is active, so it partly reflects churn itself (target leakage)
# MAGIC
# MAGIC **Expected result:** 4000 train rows and 1000 test rows, each holding a 20.8% churn rate.
# MAGIC
# MAGIC **Why this matters:** a leaky feature looks great offline and fails in production; a preprocessing step outside the model is one every scoring job must re-implement (and usually gets wrong).

# COMMAND ----------

# DBTITLE 1,Engineer features and split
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

# All preprocessing lives inside the pipeline: fit on train rows only, and it travels with the model
preprocess = ColumnTransformer([
    ("num", Pipeline([("impute", SimpleImputer(strategy="median")), ("scale", StandardScaler())]), NUMERIC),
    ("cat", OneHotEncoder(handle_unknown="ignore"), CATEGORICAL),
])
print(f"Train: {len(X_train)} rows (churn {y_train.mean():.1%}) | Test: {len(X_test)} rows (churn {y_test.mean():.1%})")

# COMMAND ----------

# DBTITLE 1,Step 2 checks
checks = {
    "80/20 split of 5000 rows": (len(X_train), len(X_test)) == (4000, 1000),
    "stratified split preserves the churn rate (within 0.1pp)": abs(y_train.mean() - y_test.mean()) < 0.001,
    "8 numeric + 3 categorical features": len(NUMERIC) == 8 and len(CATEGORICAL) == 3,
    "no target leakage: total_spend excluded": "total_spend" not in NUMERIC + CATEGORICAL,
}
for name, ok in checks.items():
    print(("PASS" if ok else "FAIL") + ":", name)
assert all(checks.values()), "Step 2 checks failed"

# COMMAND ----------

# DBTITLE 1,Step 3 overview
# MAGIC %md
# MAGIC ## Step 3: Train supervised models in an MLflow experiment
# MAGIC
# MAGIC **To Do**
# MAGIC * Train three churn classifiers: logistic regression, random forest, and gradient boosting (the M09 stretch exercise)
# MAGIC * Log each fit as an MLflow **run**: parameters in, supervised metrics out (accuracy, precision, recall, F1, ROC AUC)
# MAGIC * Pick the champion by ROC AUC on the untouched test set
# MAGIC
# MAGIC **Expected result:** a leaderboard of 3 runs in the shared experiment; the random forest should lead with a ROC AUC near 0.80.

# COMMAND ----------

# DBTITLE 1,Train and log candidates
from sklearn.ensemble import GradientBoostingClassifier, RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (accuracy_score, f1_score, precision_score, recall_score,
                             roc_auc_score)

candidates = {
    "logistic_regression": LogisticRegression(max_iter=1000, class_weight="balanced"),
    "random_forest": RandomForestClassifier(n_estimators=200, max_depth=8, class_weight="balanced", random_state=42),
    "gradient_boosting": GradientBoostingClassifier(random_state=42),
}

results, fitted = [], {}
for name, model in candidates.items():
    pipe = Pipeline([("prep", preprocess), ("model", model)])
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
    with mlflow.start_run(run_name=f"m09b_{name}"):
        mlflow.set_tag("module", "M09B")
        mlflow.set_tag("task", "supervised_classification")
        mlflow.log_params({"model": name, **{k: v for k, v in model.get_params().items()
                                              if k in ("n_estimators", "max_depth", "max_iter")}})
        mlflow.log_metrics(metrics)
    fitted[name] = pipe
    results.append({"model": name, **{k: round(v, 3) for k, v in metrics.items()}})

results_df = pd.DataFrame(results).sort_values("roc_auc", ascending=False).reset_index(drop=True)
display(results_df)

champion_name = results_df.iloc[0]["model"]
champion = fitted[champion_name]
print("Champion:", champion_name)

# COMMAND ----------

# DBTITLE 1,Step 3 checks
EXP_ID = mlflow.get_experiment_by_name(EXPERIMENT).experiment_id
runs = mlflow.search_runs([EXP_ID], filter_string="tags.task = 'supervised_classification'")
best_auc = runs["metrics.roc_auc"].max() if len(runs) else 0
checks = {
    "at least 3 supervised runs in the experiment": len(runs) >= 3,
    "every run logged a roc_auc metric": bool(len(runs)) and runs["metrics.roc_auc"].notna().all(),
    f"best ROC AUC beats guessing (best={best_auc:.3f})": best_auc > 0.75,
}
for name, ok in checks.items():
    print(("PASS" if ok else "FAIL") + ":", name)
assert all(checks.values()), "Step 3 checks failed"

# COMMAND ----------

# DBTITLE 1,Step 4 overview
# MAGIC %md
# MAGIC ## Step 4: Evaluate the champion and register it in Unity Catalog
# MAGIC
# MAGIC **To Do**
# MAGIC * Run `mlflow.evaluate` on the champion — MLflow recomputes the supervised metrics itself and saves evaluation artifacts (per-label metrics, precision-recall curve) into the run
# MAGIC * Log the full sklearn pipeline (preprocessing included) with a signature and input example, registered as a Unity Catalog model
# MAGIC * Point the `champion` alias at the new version, so scoring code can load `models:/...@champion` without pinning a version number
# MAGIC
# MAGIC **Expected result:** an evaluation run with artifacts, and `{catalog}.{schema}.m09b_churn_classifier` in Unity Catalog with its `champion` alias set.

# COMMAND ----------

# DBTITLE 1,Evaluate, log and register
from mlflow.models import infer_signature

with mlflow.start_run(run_name="m09b_evaluate_champion") as run:
    mlflow.set_tag("module", "M09B")
    mlflow.set_tag("task", "champion_evaluation")

    # Log the whole pipeline; the signature describes the raw input the model accepts
    signature = infer_signature(X_test.head(20), champion.predict(X_test.head(20)))
    mlflow.sklearn.log_model(
        champion, artifact_path="churn_classifier", signature=signature,
        input_example=X_test.head(5), registered_model_name=MODEL_NAME,
    )

    # Evaluate the logged artifact, exactly as any other consumer would load it
    eval_df = X_test.copy()
    eval_df["churn"] = y_test.values
    eval_result = mlflow.evaluate(
        f"runs:/{run.info.run_id}/churn_classifier", eval_df, targets="churn",
        model_type="classifier", evaluator_config={"log_model_explainability": False},
    )
    print("Metrics recomputed by mlflow.evaluate:")
    for key in ("accuracy_score", "precision_score", "recall_score", "f1_score", "roc_auc", "roc_auc_score"):
        if key in eval_result.metrics:
            print(f"  {key}: {eval_result.metrics[key]:.3f}")

latest_version = max(int(v.version) for v in client.search_model_versions(filter_string=f"name='{MODEL_NAME}'"))
client.set_registered_model_alias(MODEL_NAME, alias="champion", version=str(latest_version))
print(f"Registered {MODEL_NAME} version {latest_version}, alias 'champion'")

# COMMAND ----------

# DBTITLE 1,Step 4 checks
versions = client.search_model_versions(filter_string=f"name='{MODEL_NAME}'")
aliases = client.get_registered_model(MODEL_NAME).aliases
eval_runs = mlflow.search_runs([EXP_ID], filter_string="tags.task = 'champion_evaluation'")
auc_cols = [c for c in eval_runs.columns if "roc_auc" in c]
checks = {
    "model registered in Unity Catalog": len(versions) >= 1,
    "'champion' alias points at the latest version": aliases.get("champion") == str(max(int(v.version) for v in versions)),
    "mlflow.evaluate logged ROC AUC metrics": bool(len(eval_runs)) and bool(auc_cols) and eval_runs[auc_cols].notna().any().any(),
}
for name, ok in checks.items():
    print(("PASS" if ok else "FAIL") + ":", name)
assert all(checks.values()), "Step 4 checks failed"

# COMMAND ----------

# DBTITLE 1,Step 5 overview
# MAGIC %md
# MAGIC ## Step 5: Unsupervised evaluation — customer segments with K-Means
# MAGIC
# MAGIC **To Do**
# MAGIC * Fit K-Means for k = 2..8 on behavioural features only (never the churn label) and log **inertia** (elbow) and **silhouette** for every k as one MLflow run
# MAGIC * Choose k by silhouette, fit the final segmentation and profile the segments' size, tenure, charges and support calls — plus their *actual* churn rate as an independent check
# MAGIC
# MAGIC **Expected result:** the elbow flattens past 3-4 clusters, the silhouette picks a small k, and the segments' actual churn rates separate clearly (short-tenure, high-charge, many-support-call customers churn most).

# COMMAND ----------

# DBTITLE 1,Segmentation search and profile
from sklearn.cluster import KMeans
from sklearn.metrics import silhouette_score

SEG_FEATURES = ["tenure_months", "monthly_charges", "support_calls", "num_products"]
seg_prep = Pipeline([("impute", SimpleImputer(strategy="median")), ("scale", StandardScaler())])
X_seg = seg_prep.fit_transform(features[SEG_FEATURES])

ks, inertias, silhouettes = [], [], []
with mlflow.start_run(run_name="m09b_segmentation_search"):
    mlflow.set_tag("module", "M09B")
    mlflow.set_tag("task", "unsupervised_segmentation")
    for k in range(2, 9):
        km = KMeans(n_clusters=k, n_init=10, random_state=42).fit(X_seg)
        sil = silhouette_score(X_seg, km.labels_, sample_size=1000, random_state=42)
        ks.append(k)
        inertias.append(km.inertia_)
        silhouettes.append(sil)
        mlflow.log_metric(f"inertia_k{k}", km.inertia_)
        mlflow.log_metric(f"silhouette_k{k}", sil)
    best_k = ks[int(np.argmax(silhouettes))]
    mlflow.log_metric("chosen_k", best_k)

final_km = KMeans(n_clusters=best_k, n_init=10, random_state=42).fit(X_seg)
features["segment"] = final_km.labels_

profile = (features.groupby("segment")
           .agg(customers=("customer_id", "count"), avg_tenure=("tenure_months", "mean"),
                avg_monthly=("monthly_charges", "mean"), avg_calls=("support_calls", "mean"),
                churn_rate=("churn", "mean"))
           .round(2).reset_index())
display(profile)
print("Elbow (inertia): " + ", ".join(f"k={k}: {i:,.0f}" for k, i in zip(ks, inertias)))
print(f"Chosen k = {best_k} (best silhouette {max(silhouettes):.3f})")

# COMMAND ----------

# DBTITLE 1,Step 5 checks
checks = {
    "all k = 2..8 evaluated": ks == list(range(2, 9)),
    f"best silhouette is positive and useful ({max(silhouettes):.3f})": max(silhouettes) > 0.15,
    "segments separate actual churn (spread > 0.10)": profile["churn_rate"].max() - profile["churn_rate"].min() > 0.10,
    "every customer got a segment": features["segment"].notna().all() and len(profile) == best_k,
}
for name, ok in checks.items():
    print(("PASS" if ok else "FAIL") + ":", name)
assert all(checks.values()), "Step 5 checks failed"

# COMMAND ----------

# DBTITLE 1,Step 6 overview
# MAGIC %md
# MAGIC ## Step 6: Prediction engineering — score every customer, traced
# MAGIC
# MAGIC **To Do**
# MAGIC * Load the champion from Unity Catalog by alias (`models:/...@champion`), exactly like a downstream job would — no local variables
# MAGIC * Wrap batch scoring in an **MLflow trace**, so each scoring pass can be audited in the experiment: inputs, outputs and timing
# MAGIC * Engineer the predictions — churn probability, risk band and segment — and overwrite `m09b_churn_predictions`
# MAGIC
# MAGIC **Expected result:** at least one trace in the experiment, 5000 scored rows, and risk bands that rank reality: actual churn rate High > Medium > Low.

# COMMAND ----------

# DBTITLE 1,Trace, score and save
@mlflow.trace(name="m09b_batch_churn_scoring")
def score_customers(customers, raw_features):
    """Traceable batch scoring: raw customer rows -> churn probability, risk band and version tag."""
    model = mlflow.sklearn.load_model(f"models:/{MODEL_NAME}@champion")  # production load pattern
    proba = model.predict_proba(raw_features)[:, 1].round(4)
    out = customers.copy()
    out["churn_probability"] = proba
    out["risk_band"] = pd.cut(proba, bins=[0, 0.3, 0.6, 1.0],
                              labels=["Low", "Medium", "High"], include_lowest=True).astype(str)
    out["model_version"] = f"{MODEL_NAME}@champion"
    return out


scored = score_customers(
    features[["customer_id", "contract", "tenure_months", "segment", "churn"]],
    features[NUMERIC + CATEGORICAL],
)
spark.createDataFrame(scored).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T("m09b_churn_predictions"))

display(spark.sql(f"""SELECT risk_band, COUNT(*) AS customers, ROUND(AVG(churn), 3) AS actual_churn_rate
                      FROM {T('m09b_churn_predictions')} GROUP BY risk_band ORDER BY actual_churn_rate DESC"""))

# COMMAND ----------

# DBTITLE 1,Step 6 checks
pred_tbl = spark.table(T("m09b_churn_predictions"))
rates = {row["risk_band"]: row["actual_churn_rate"] for row in spark.sql(
    f"SELECT risk_band, ROUND(AVG(churn), 3) AS actual_churn_rate FROM {T('m09b_churn_predictions')} GROUP BY risk_band"
).collect()}
traces = mlflow.search_traces(experiment_ids=[EXP_ID])
checks = {
    f"all {EXPECTED_ROWS} customers scored": pred_tbl.count() == EXPECTED_ROWS,
    "one prediction per customer": pred_tbl.groupBy("customer_id").count().filter("count > 1").count() == 0,
    "risk bands rank actual churn (High > Medium > Low)": rates["High"] > rates["Medium"] > rates["Low"],
    f"scoring left an MLflow trace ({len(traces)} found)": len(traces) >= 1,
}
for name, ok in checks.items():
    print(("PASS" if ok else "FAIL") + ":", name)
assert all(checks.values()), "Step 6 checks failed"

# COMMAND ----------

# DBTITLE 1,Summary
# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC One MLflow experiment now holds the full model lifecycle:
# MAGIC
# MAGIC | What | Where |
# MAGIC | --- | --- |
# MAGIC | 3 supervised training runs + metrics | `m09b_churn_model` experiment (runs tagged `task = supervised_classification`) |
# MAGIC | Champion evaluation (artifacts + curves) | run `m09b_evaluate_champion` via `mlflow.evaluate` |
# MAGIC | Unsupervised k = 2..8 search (inertia + silhouette) | run `m09b_segmentation_search` |
# MAGIC | Scoring trace | trace `m09b_batch_churn_scoring` |
# MAGIC | Registered champion (alias `champion`) | `lakemeter_catalog.data_ai_labs.m09b_churn_classifier` (or your widget values) |
# MAGIC | Scored customers | `m09b_churn_predictions` table — probability, risk band, segment |
# MAGIC
# MAGIC Compared with the M09 lab, M09B added the production layer: one shared experiment, MLflow-native evaluation, a Unity Catalog-registered model loaded back by alias, and a traceable scoring pass.
# MAGIC
# MAGIC **Next steps**
# MAGIC * Tune the champion (GridSearchCV on `max_depth` / `n_estimators` — M09 exercise 3)
# MAGIC * Serve the registered model: it already has a UC name and version, ready for a Model Serving endpoint
# MAGIC * Schedule this notebook as a job to rescore customers daily