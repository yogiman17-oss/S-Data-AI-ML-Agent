# Databricks notebook source
# MAGIC %md
# MAGIC # M04 Lab: ETL and ELT Fundamentals
# MAGIC
# MAGIC Build an end-to-end ETL pipeline that integrates CSV files and a relational database. Customers come from a CRM database (SQLite), orders arrive as CSV files in a landing folder, and region reference data comes from a (simulated) REST API.
# MAGIC
# MAGIC **Covers:** ETL vs ELT, batch vs streaming, files / databases / APIs as sources, extraction, transformation and cleansing, full vs incremental loads, Change Data Capture (CDC), data validation and quality, and orchestration.
# MAGIC
# MAGIC **Run order:** top to bottom. Tables use the prefix `m04_` in `lakemeter_catalog.data_ai_labs`. The configuration cell resets the lab so it can be rerun.
# MAGIC
# MAGIC **Beginner guide:** new to these topics? Read the [M04 ETL and ELT Beginner Guide](/#notebook/393711466382229) first for explanations, diagrams and analogies.
# MAGIC
# MAGIC **Quiz:** finished the lab? Test yourself with the [M04 ETL and ELT Quiz](/#notebook/393711466382197).

# COMMAND ----------

# DBTITLE 1,Lab configuration and reset
import os

dbutils.widgets.text("catalog", "lakemeter_catalog", "Catalog")
dbutils.widgets.text("schema", "data_ai_labs", "Schema")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`.raw_files")
spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")

LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/raw_files/m04/landing/orders"
DB_PATH = "/tmp/m04_source_crm.db"   # the 'source' relational database


def T(name):
    """Fully qualified name of a lab table."""
    return f"`{CATALOG}`.`{SCHEMA}`.m04_{name}"


# Reset so the lab can be rerun from scratch
for t in ["dim_customer", "fact_orders", "orders_quarantine", "etl_watermark", "etl_run_log", "customers_cdc_target"]:
    spark.sql(f"DROP TABLE IF EXISTS {T(t)}")
os.makedirs(LANDING, exist_ok=True)
for f in os.listdir(LANDING):
    os.remove(os.path.join(LANDING, f))
print("Landing folder:", LANDING)

# COMMAND ----------

# DBTITLE 1,Step 1 concepts
# MAGIC %md
# MAGIC ## Step 1: Pipeline concepts
# MAGIC
# MAGIC | | ETL | ELT |
# MAGIC | --- | --- | --- |
# MAGIC | Order | Extract, Transform, then Load | Extract, Load raw, then Transform inside the platform |
# MAGIC | Where transforms run | A separate engine before the warehouse | The warehouse / lakehouse engine (SQL, Spark) |
# MAGIC | Raw data kept? | Often not | Yes, raw data is preserved and can be reprocessed |
# MAGIC | Typical fit | Legacy warehouses, strict schemas | Cloud lakehouse (Databricks, Snowflake, BigQuery) |
# MAGIC
# MAGIC **Batch** processing handles bounded chunks of data on a schedule (hourly, daily). **Streaming** processes unbounded data continuously as it arrives (seconds). This lab is batch; M06 shows incremental ingestion with Auto Loader.
# MAGIC
# MAGIC **Pipeline in this lab**
# MAGIC
# MAGIC ```
# MAGIC CRM database (SQLite) --\
# MAGIC Orders CSV files -------+--> Extract --> Transform / Cleanse --> Validate --+--> m04_dim_customer (full load)
# MAGIC Region REST API --------/                                                   +--> m04_fact_orders  (incremental MERGE)
# MAGIC                                                                             +--> m04_orders_quarantine (bad rows)
# MAGIC ```

# COMMAND ----------

# DBTITLE 1,Step 2 overview
# MAGIC %md
# MAGIC ## Step 2: Create the data sources
# MAGIC
# MAGIC * **Database:** a CRM `customers` table in SQLite, with messy names, upper-case emails, missing emails and inconsistent city spellings
# MAGIC * **Files:** `orders_batch_1.csv` in the landing folder, with a duplicate row, negative amounts, mixed-case status and orders for unknown customers
# MAGIC * **API:** a function that mimics a REST endpoint returning city-to-region reference data as JSON

# COMMAND ----------

# DBTITLE 1,Create database, file and API sources
import csv
import random
import sqlite3
from datetime import datetime, timedelta

random.seed(7)
city_variants = ["Mumbai", "mumbai ", "PUNE", "Pune", "Delhi", "Bengaluru", "bangalore", "Chennai"]

# --- Relational database source ---
with sqlite3.connect(DB_PATH) as conn:
    conn.execute("DROP TABLE IF EXISTS customers")
    conn.execute("CREATE TABLE customers (customer_id INTEGER PRIMARY KEY, name TEXT, email TEXT, city TEXT, updated_at TEXT)")
    rows = [
        (i, f"  customer {i:03d} ", f"CUSTOMER{i}@EXAMPLE.COM" if i % 10 else None,
         random.choice(city_variants), "2026-01-01 00:00:00")
        for i in range(1, 41)
    ]
    conn.executemany("INSERT INTO customers VALUES (?, ?, ?, ?, ?)", rows)
    print("CRM customers:", conn.execute("SELECT COUNT(*) FROM customers").fetchone()[0])


# --- File source ---
def write_orders_batch(batch_no, start_id, n, start_ts, updates=()):
    """Write one CSV batch of new orders plus optional updates to existing orders."""
    lines = []
    for k in range(n):
        ts = start_ts + timedelta(hours=3 * k)
        amount = round(random.uniform(200, 8000), 2)
        if k % 25 == 0:
            amount = -amount                                   # invalid amount
        lines.append([start_id + k, random.randint(1, 42),      # ids 41-42 are unknown
                      ts.strftime("%Y-%m-%d %H:%M:%S"), amount,
                      random.choice(["delivered", "DELIVERED", "Shipped", " cancelled"]),
                      ts.strftime("%Y-%m-%d %H:%M:%S")])
    lines.extend(updates)
    if lines:
        lines.append(list(lines[1]))                            # duplicate row
    path = f"{LANDING}/orders_batch_{batch_no}.csv"
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["order_id", "customer_id", "order_ts", "amount", "status", "updated_at"])
        w.writerows(lines)
    return path


print(write_orders_batch(1, 5001, 100, datetime(2026, 6, 1)))


# --- API source (simulated) ---
def call_region_api():
    """Stands in for requests.get('https://api.example.com/regions').json()."""
    return [
        {"city": "Mumbai", "region": "West"}, {"city": "Pune", "region": "West"},
        {"city": "Delhi", "region": "North"}, {"city": "Bengaluru", "region": "South"},
        {"city": "Chennai", "region": "South"},
    ]

# COMMAND ----------

# DBTITLE 1,Step 3 overview
# MAGIC %md
# MAGIC ## Step 3: Extract, Transform and Cleanse
# MAGIC
# MAGIC Extraction techniques used here: a SQL query against a database, a schema-enforced file read, and an API call. Each extract adds lineage columns (`_source`, `_source_file`, `_extracted_at`). Transformations trim and standardise text, fix spellings, cast types, remove duplicates and enrich customers with their region.

# COMMAND ----------

# DBTITLE 1,Extract and transform functions
import pandas as pd
from pyspark.sql import functions as F

ORDER_SCHEMA = "order_id INT, customer_id INT, order_ts STRING, amount DOUBLE, status STRING, updated_at STRING"


# ---------- Extract ----------
def extract_customers():
    with sqlite3.connect(DB_PATH) as conn:
        pdf = pd.read_sql_query("SELECT customer_id, name, email, city, updated_at FROM customers", conn)
    return (spark.createDataFrame(pdf)
            .withColumn("_source", F.lit("crm_sqlite"))
            .withColumn("_extracted_at", F.current_timestamp()))


def extract_orders():
    return (spark.read.option("header", True).schema(ORDER_SCHEMA).csv(LANDING)
            .withColumn("_source_file", F.col("_metadata.file_name"))
            .withColumn("_extracted_at", F.current_timestamp()))


def extract_regions():
    return spark.createDataFrame(call_region_api())


# ---------- Transform / cleanse ----------
def transform_customers(df, regions_df):
    city = F.lower(F.trim(F.col("city")))
    return (df
            .withColumn("name", F.initcap(F.trim("name")))
            .withColumn("email", F.lower(F.trim("email")))
            .withColumn("city", F.when(city == "bangalore", F.lit("Bengaluru")).otherwise(F.initcap(city)))
            .withColumn("updated_at", F.to_timestamp("updated_at"))
            .dropDuplicates(["customer_id"])
            .join(regions_df, "city", "left")
            .select("customer_id", "name", "email", "city", "region", "updated_at", "_source", "_extracted_at"))


def transform_orders(df):
    return (df
            .withColumn("order_ts", F.to_timestamp("order_ts"))
            .withColumn("updated_at", F.to_timestamp("updated_at"))
            .withColumn("status", F.upper(F.trim("status")))
            .withColumn("amount", F.round("amount", 2))
            .dropDuplicates(["order_id", "updated_at"]))


cust_preview = transform_customers(extract_customers(), extract_regions())
display(cust_preview.limit(10))

# COMMAND ----------

# DBTITLE 1,Step 4 overview
# MAGIC %md
# MAGIC ## Step 4: Data validation and data quality
# MAGIC
# MAGIC Each order is checked against rules. Rows that break any rule are written to a **quarantine** table with the reasons, instead of being silently dropped or loaded.
# MAGIC
# MAGIC | Rule | Check |
# MAGIC | --- | --- |
# MAGIC | Completeness | `order_id` and `order_ts` are not null |
# MAGIC | Validity | `amount > 0`; `status` in DELIVERED / SHIPPED / CANCELLED |
# MAGIC | Referential integrity | `customer_id` exists in the customer source |

# COMMAND ----------

# DBTITLE 1,Data quality rules
VALID_STATUS = ["DELIVERED", "SHIPPED", "CANCELLED"]


def apply_quality_rules(orders_df, customers_df):
    known = customers_df.select("customer_id").withColumn("_known", F.lit(True))
    checked = (orders_df.join(known, "customer_id", "left")
               .withColumn("dq_errors", F.filter(F.array(
                   F.when(F.col("order_id").isNull(), F.lit("order_id is null")),
                   F.when(F.col("order_ts").isNull(), F.lit("order_ts is invalid")),
                   F.when(F.col("amount") <= 0, F.lit("amount must be positive")),
                   F.when(~F.col("status").isin(VALID_STATUS), F.lit("unknown status")),
                   F.when(F.col("_known").isNull(), F.lit("unknown customer")),
               ), lambda x: x.isNotNull()))
               .drop("_known"))
    good = checked.filter(F.size("dq_errors") == 0).drop("dq_errors")
    bad = checked.filter(F.size("dq_errors") > 0)
    return good, bad


good_preview, bad_preview = apply_quality_rules(transform_orders(extract_orders()), cust_preview)
print("Valid rows:", good_preview.count(), "| Quarantined rows:", bad_preview.count())
display(bad_preview.select("order_id", "customer_id", "amount", "status", "dq_errors").limit(10))

# COMMAND ----------

# DBTITLE 1,Step 5 overview
# MAGIC %md
# MAGIC ## Step 5: Loading strategies and orchestration
# MAGIC
# MAGIC * **Full load** replaces the whole target each run. Simple and fine for small reference data (customers).
# MAGIC * **Incremental load** only processes rows changed since the last run. A **watermark** table stores the highest `updated_at` already loaded, and a Delta `MERGE` upserts new and changed rows, so a rerun never creates duplicates.
# MAGIC
# MAGIC `run_pipeline()` chains every step, logs each run to `m04_etl_run_log` and records failures. In production you would run this notebook as a task in a **Lakeflow Job** on a schedule or a file-arrival trigger, with retries and alerts.

# COMMAND ----------

# DBTITLE 1,Load functions and pipeline runner
import uuid
from datetime import datetime

spark.sql(f"""CREATE TABLE IF NOT EXISTS {T('fact_orders')} (
  order_id INT, customer_id INT, order_ts TIMESTAMP, amount DOUBLE, status STRING,
  updated_at TIMESTAMP, _source_file STRING, _loaded_at TIMESTAMP)""")
spark.sql(f"CREATE TABLE IF NOT EXISTS {T('etl_watermark')} (table_name STRING, last_updated_at TIMESTAMP, run_id STRING)")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {T('etl_run_log')} (
  run_id STRING, started_at TIMESTAMP, finished_at TIMESTAMP, status STRING, customers_loaded BIGINT,
  orders_read BIGINT, orders_loaded BIGINT, orders_quarantined BIGINT, watermark_before TIMESTAMP, error STRING)""")


def full_load_customers(df):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T("dim_customer"))
    return spark.table(T("dim_customer")).count()


def get_watermark():
    wm = spark.sql(f"SELECT max(last_updated_at) FROM {T('etl_watermark')} WHERE table_name = 'fact_orders'").first()[0]
    return wm or datetime(1900, 1, 1)


def incremental_load_orders(good_df, bad_df, run_id, watermark):
    new_rows = (good_df.filter(F.col("updated_at") > F.lit(watermark))
                .select("order_id", "customer_id", "order_ts", "amount", "status", "updated_at", "_source_file")
                .withColumn("_loaded_at", F.current_timestamp()))
    new_bad = bad_df.filter(F.col("updated_at").isNull() | (F.col("updated_at") > F.lit(watermark)))
    new_rows.createOrReplaceTempView("m04_new_orders")
    n_new = new_rows.count()
    if n_new:
        spark.sql(f"""
            MERGE INTO {T('fact_orders')} t
            USING m04_new_orders s ON t.order_id = s.order_id
            WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *""")
    new_bad.withColumn("run_id", F.lit(run_id)) \
        .write.mode("append").option("mergeSchema", "true").saveAsTable(T("orders_quarantine"))
    # The new watermark covers every row processed in this run, good or quarantined
    maxes = [r for r in (new_rows.agg(F.max("updated_at")).first()[0],
                         new_bad.agg(F.max("updated_at")).first()[0]) if r is not None]
    if maxes:
        spark.createDataFrame([("fact_orders", max(maxes), run_id)], spark.table(T("etl_watermark")).schema) \
            .write.mode("append").saveAsTable(T("etl_watermark"))
    return n_new


def run_pipeline():
    run_id, started = str(uuid.uuid4())[:8], datetime.now()
    stats = dict(customers_loaded=None, orders_read=None, orders_loaded=None, orders_quarantined=None)
    watermark, status, error = get_watermark(), "SUCCESS", None
    try:
        customers = transform_customers(extract_customers(), extract_regions())
        orders = transform_orders(extract_orders())
        good, bad = apply_quality_rules(orders, customers)
        stats["customers_loaded"] = full_load_customers(customers)
        stats["orders_read"] = orders.count()
        stats["orders_quarantined"] = bad.filter(F.col("updated_at").isNull() | (F.col("updated_at") > F.lit(watermark))).count()
        stats["orders_loaded"] = incremental_load_orders(good, bad, run_id, watermark)
    except Exception as e:
        status, error = "FAILED", str(e)[:500]
    log = spark.createDataFrame([(run_id, started, datetime.now(), status, stats["customers_loaded"], stats["orders_read"],
                                  stats["orders_loaded"], stats["orders_quarantined"], watermark, error)],
                                spark.table(T("etl_run_log")).schema)
    log.write.mode("append").saveAsTable(T("etl_run_log"))
    print(f"Run {run_id}: {status} | {stats}")
    if error:
        raise RuntimeError(error)
    return run_id

# COMMAND ----------

# DBTITLE 1,Run 1: initial load
run_pipeline()
display(spark.sql(f"SELECT status, COUNT(*) AS orders, ROUND(SUM(amount), 2) AS revenue FROM {T('fact_orders')} GROUP BY status"))

# COMMAND ----------

# DBTITLE 1,Run 2: incremental load with new and updated orders
# A new file lands: 30 new orders plus status updates for 3 existing orders
now_ts = "2026-06-20 09:00:00"
updates = [
    [5003, 3, "2026-06-01 06:00:00", 2500.00, "CANCELLED", now_ts],
    [5004, 4, "2026-06-01 09:00:00", 3100.00, "DELIVERED", now_ts],
    [5005, 5, "2026-06-01 12:00:00", 1800.00, "DELIVERED", now_ts],
]
write_orders_batch(2, 5101, 30, datetime(2026, 6, 21), updates=updates)

run_pipeline()   # reads both files, but only rows newer than the watermark are processed

display(spark.sql(f"SELECT * FROM {T('etl_run_log')} ORDER BY started_at"))
display(spark.sql(f"SELECT order_id, status, amount, updated_at, _source_file FROM {T('fact_orders')} WHERE order_id IN (5003, 5004, 5005)"))

# COMMAND ----------

# DBTITLE 1,Run 3: rerun is idempotent
before = spark.table(T("fact_orders")).count()
run_pipeline()   # no new files: nothing should change
after = spark.table(T("fact_orders")).count()
print(f"fact_orders rows before: {before}, after: {after}")
assert before == after, "Rerun should not create duplicates"

# COMMAND ----------

# DBTITLE 1,Step 6 CDC overview
# MAGIC %md
# MAGIC ## Step 6: Change Data Capture (CDC)
# MAGIC
# MAGIC CDC captures inserts, updates and deletes from a source system (for example from database logs with Debezium, or from tools like Fivetran or Lakeflow Connect) and applies them to the target in order. A CDC feed usually carries an **operation** (`I` / `U` / `D`) and a **sequence number** to order events for the same key.
# MAGIC
# MAGIC We apply a CDC feed with `MERGE`, keeping only the latest event per key, and then read the target's own changes with the Delta **Change Data Feed**.

# COMMAND ----------

# DBTITLE 1,Apply a CDC feed with MERGE
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE m04_customers_cdc_target
# MAGIC TBLPROPERTIES (delta.enableChangeDataFeed = true)
# MAGIC AS SELECT customer_id, name, email, city, region FROM m04_dim_customer;
# MAGIC
# MAGIC CREATE OR REPLACE TEMP VIEW m04_cdc_feed AS
# MAGIC SELECT * FROM VALUES
# MAGIC   (1,   'U', 1, 'Customer 001', 'customer1@example.com',   'Pune',    'West'),
# MAGIC   (1,   'U', 2, 'Customer 001', 'customer1@newmail.com',   'Pune',    'West'),   -- later event wins
# MAGIC   (2,   'D', 1, NULL, NULL, NULL, NULL),
# MAGIC   (101, 'I', 1, 'Customer 101', 'customer101@example.com', 'Chennai', 'South')
# MAGIC AS c(customer_id, op, seq, name, email, city, region);
# MAGIC
# MAGIC MERGE INTO m04_customers_cdc_target t
# MAGIC USING (
# MAGIC   SELECT * FROM m04_cdc_feed
# MAGIC   QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY seq DESC) = 1
# MAGIC ) s
# MAGIC ON t.customer_id = s.customer_id
# MAGIC WHEN MATCHED AND s.op = 'D' THEN DELETE
# MAGIC WHEN MATCHED THEN UPDATE SET t.name = s.name, t.email = s.email, t.city = s.city, t.region = s.region
# MAGIC WHEN NOT MATCHED AND s.op <> 'D' THEN INSERT (customer_id, name, email, city, region)
# MAGIC   VALUES (s.customer_id, s.name, s.email, s.city, s.region);
# MAGIC
# MAGIC -- Changes recorded by the Delta Change Data Feed since the initial version
# MAGIC SELECT customer_id, email, city, _change_type, _commit_version
# MAGIC FROM table_changes('m04_customers_cdc_target', 1)
# MAGIC ORDER BY _commit_version, customer_id, _change_type;

# COMMAND ----------

# DBTITLE 1,Exercises
# MAGIC %md
# MAGIC ## Exercises
# MAGIC
# MAGIC 1. Add a data quality rule that quarantines orders whose `order_ts` is in the future. Rerun the pipeline and check the quarantine table.
# MAGIC 2. Change the customer load from full to incremental using the CRM `updated_at` column and a second watermark entry.
# MAGIC 3. Rewrite the order transformation as ELT: load the raw CSV into `m04_bronze_orders` first, then transform it with a SQL `CREATE OR REPLACE TABLE ... AS SELECT`.
# MAGIC 4. Simulate a failure (for example rename the landing folder) and confirm the run log records `FAILED` with the error.
# MAGIC 5. Stretch: schedule this notebook as a Lakeflow Job with a file-arrival trigger on the landing folder.