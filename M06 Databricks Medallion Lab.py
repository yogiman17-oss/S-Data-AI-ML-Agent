# Databricks notebook source
# MAGIC %md
# MAGIC # M06 Lab: Databricks Lakehouse and Medallion Architecture
# MAGIC
# MAGIC Implement an end-to-end Medallion Architecture with Databricks and Delta Lake. JSON order files land in a Unity Catalog volume, Auto Loader ingests them incrementally into **Bronze**, a MERGE-based job cleans and deduplicates them into **Silver**, and **Gold** tables serve business reporting.
# MAGIC
# MAGIC **Covers:** Lakehouse architecture, workspace and compute, notebooks with Spark, Delta Lake features, Delta CRUD and MERGE, Bronze / Silver / Gold, Auto Loader, pipeline development, and Unity Catalog fundamentals.
# MAGIC
# MAGIC **Run order:** top to bottom. Tables use the prefix `m06_` in `lakemeter_catalog.data_ai_labs`. The configuration cell resets the lab so it can be rerun.
# MAGIC
# MAGIC **Beginner guide:** new to these topics? Read the [M06 Databricks Lakehouse Beginner Guide](/#notebook/393711466382224) first for explanations, diagrams and analogies.
# MAGIC
# MAGIC **Quiz:** finished the lab? Test yourself with the [M06 Databricks Lakehouse Quiz](/#notebook/393711466382202).

# COMMAND ----------

# DBTITLE 1,Lab configuration and reset
import os
import shutil

dbutils.widgets.text("catalog", "lakemeter_catalog", "Catalog")
dbutils.widgets.text("schema", "data_ai_labs", "Schema")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`.raw_files")
spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")

ROOT = f"/Volumes/{CATALOG}/{SCHEMA}/raw_files/m06"
LANDING = f"{ROOT}/landing/orders"
CHECKPOINT = f"{ROOT}/_checkpoints/bronze_orders"
SCHEMA_LOC = f"{ROOT}/_schemas/bronze_orders"


def T(name):
    return f"`{CATALOG}`.`{SCHEMA}`.m06_{name}"


# Reset: drop lab tables and clear files, checkpoints and inferred schemas
for t in ["bronze_orders", "silver_orders", "silver_order_items", "gold_daily_city_sales",
          "gold_customer_summary", "orders_sandbox"]:
    spark.sql(f"DROP TABLE IF EXISTS {T(t)}")
if os.path.exists(ROOT):
    shutil.rmtree(ROOT)
os.makedirs(LANDING, exist_ok=True)
print("Landing folder:", LANDING)

# COMMAND ----------

# DBTITLE 1,Step 1 concepts
# MAGIC %md
# MAGIC ## Step 1: Lakehouse, Delta Lake and the Medallion Architecture
# MAGIC
# MAGIC A **lakehouse** stores data once, in open formats on cheap cloud object storage, and adds warehouse features on top: ACID transactions, schema enforcement, governance and fast SQL. On Databricks this is **Delta Lake** plus **Unity Catalog**.
# MAGIC
# MAGIC **Workspace and compute:** notebooks, jobs and dashboards live in the workspace. Code runs on **serverless compute** (used in this lab: starts in seconds, no cluster to manage), classic **all-purpose / job clusters**, or **SQL warehouses** for BI.
# MAGIC
# MAGIC **Delta Lake features:** ACID transactions via a transaction log (`_delta_log`), `MERGE` / `UPDATE` / `DELETE`, schema enforcement and evolution, time travel, Change Data Feed, cloning, and file optimization (liquid clustering, `OPTIMIZE`).
# MAGIC
# MAGIC ```
# MAGIC Landing (JSON files in a UC volume)
# MAGIC    |  Auto Loader (incremental, exactly-once)
# MAGIC    v
# MAGIC BRONZE  m06_bronze_orders        raw, append-only, + ingestion metadata
# MAGIC    |  clean, validate, deduplicate, MERGE
# MAGIC    v
# MAGIC SILVER  m06_silver_orders        one current row per order
# MAGIC         m06_silver_order_items   one row per order line
# MAGIC    |  aggregate for the business
# MAGIC    v
# MAGIC GOLD    m06_gold_daily_city_sales, m06_gold_customer_summary
# MAGIC ```

# COMMAND ----------

# DBTITLE 1,Land batch 1 of JSON order files
import json
import random
from datetime import datetime, timedelta

random.seed(11)
CITIES = ["Mumbai", "pune", "Delhi ", "Bengaluru", "chennai"]
SKUS = {"SKU-100": 24999.0, "SKU-200": 1499.0, "SKU-300": 899.0, "SKU-400": 3999.0, "SKU-500": 699.0}


def make_order(order_id, ts, status=None):
    items = [{"sku": s, "qty": random.randint(1, 3), "price": SKUS[s]}
             for s in random.sample(list(SKUS), random.randint(1, 3))]
    cid = random.randint(1, 60)
    return {
        "order_id": order_id,
        "customer": {"id": cid, "name": f"Customer {cid:03d}", "city": random.choice(CITIES)},
        "order_ts": ts.strftime("%Y-%m-%dT%H:%M:%S"),
        "status": status or random.choice(["delivered", "shipped", "placed", "cancelled"]),
        "items": items,
        "updated_at": ts.strftime("%Y-%m-%dT%H:%M:%S"),
    }


def land_file(name, records):
    with open(f"{LANDING}/{name}", "w") as f:
        for r in records:
            f.write(json.dumps(r) + "\n")      # JSON Lines
    print(f"Landed {name}: {len(records)} records")


start = datetime(2026, 7, 1)
batch1 = [make_order(7000 + i, start + timedelta(hours=2 * i)) for i in range(200)]
batch1[10]["order_id"] = None                       # bad record: missing key
batch1[20]["items"] = []                            # bad record: no items
batch1.append(dict(batch1[5]))                      # exact duplicate
land_file("orders_2026_07_batch1.json", batch1)

# COMMAND ----------

# DBTITLE 1,Step 2 Bronze overview
# MAGIC %md
# MAGIC ## Step 2: Bronze with Auto Loader
# MAGIC
# MAGIC **Auto Loader** (`cloudFiles`) incrementally discovers new files in cloud storage or a volume and processes each file exactly once, tracking progress in a **checkpoint**. It infers and evolves the schema (stored at `cloudFiles.schemaLocation`) and puts unexpected fields in a `_rescued_data` column instead of failing.
# MAGIC
# MAGIC `trigger(availableNow=True)` processes everything new and then stops, so the same code runs as a scheduled batch job or, with a different trigger, as a continuous stream.

# COMMAND ----------

# DBTITLE 1,Ingest into Bronze
from pyspark.sql import functions as F


def ingest_bronze():
    query = (spark.readStream.format("cloudFiles")
             .option("cloudFiles.format", "json")
             .option("cloudFiles.schemaLocation", SCHEMA_LOC)
             .option("cloudFiles.inferColumnTypes", "true")
             .load(LANDING)
             .withColumn("_source_file", F.col("_metadata.file_name"))
             .withColumn("_ingested_at", F.current_timestamp())
             .writeStream
             .option("checkpointLocation", CHECKPOINT)
             .trigger(availableNow=True)
             .toTable(T("bronze_orders")))
    query.awaitTermination()
    return spark.table(T("bronze_orders")).count()


print("Bronze rows:", ingest_bronze())
display(spark.table(T("bronze_orders")).limit(5))

# COMMAND ----------

# DBTITLE 1,Step 3 Silver overview
# MAGIC %md
# MAGIC ## Step 3: Silver with cleansing and Delta MERGE
# MAGIC
# MAGIC Silver rules: drop records without an `order_id` or without items, standardise city and status, compute `order_amount` from the nested items array, keep only the latest version of each order, and **upsert** with `MERGE` so that updates replace older versions and reruns are idempotent. Order lines are exploded into `m06_silver_order_items`.

# COMMAND ----------

# DBTITLE 1,Build Silver
from pyspark.sql.window import Window

spark.sql(f"""CREATE TABLE IF NOT EXISTS {T('silver_orders')} (
  order_id INT, customer_id INT, customer_name STRING, city STRING, order_ts TIMESTAMP, status STRING,
  item_count INT, order_amount DOUBLE, updated_at TIMESTAMP, _source_file STRING, _processed_at TIMESTAMP)
  COMMENT 'Silver: one current row per order'""")


def build_silver():
    latest = Window.partitionBy("order_id").orderBy(F.desc("updated_at"), F.desc("_ingested_at"))
    cleaned = (spark.table(T("bronze_orders"))
        .filter(F.col("order_id").isNotNull() & (F.size("items") > 0))
        .select(
            F.col("order_id").cast("int").alias("order_id"),
            F.col("customer.id").cast("int").alias("customer_id"),
            F.col("customer.name").alias("customer_name"),
            F.initcap(F.trim("customer.city")).alias("city"),
            F.to_timestamp("order_ts").alias("order_ts"),
            F.upper(F.trim("status")).alias("status"),
            F.size("items").alias("item_count"),
            F.expr("aggregate(items, 0D, (acc, x) -> acc + x.qty * x.price)").alias("order_amount"),
            F.to_timestamp("updated_at").alias("updated_at"),
            "_source_file", "_ingested_at", "items")
        .withColumn("_rn", F.row_number().over(latest))
        .filter("_rn = 1").drop("_rn"))

    cleaned.drop("items", "_ingested_at").withColumn("_processed_at", F.current_timestamp()) \
        .createOrReplaceTempView("m06_silver_updates")
    spark.sql(f"""
        MERGE INTO {T('silver_orders')} t
        USING m06_silver_updates s ON t.order_id = s.order_id
        WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")

    (cleaned.select("order_id", F.posexplode("items").alias("line_no", "item"))
        .select("order_id", (F.col("line_no") + 1).alias("line_no"), F.col("item.sku").alias("sku"),
                F.col("item.qty").cast("int").alias("qty"), F.col("item.price").alias("price"),
                (F.col("item.qty") * F.col("item.price")).alias("line_amount"))
        .write.mode("overwrite").saveAsTable(T("silver_order_items")))
    return spark.table(T("silver_orders")).count()


print("Silver orders:", build_silver())
display(spark.sql(f"SELECT status, COUNT(*) AS orders FROM {T('silver_orders')} GROUP BY status ORDER BY status"))

# COMMAND ----------

# DBTITLE 1,Step 4 Gold overview
# MAGIC %md
# MAGIC ## Step 4: Gold business tables
# MAGIC
# MAGIC Gold tables are aggregated, business-friendly and ready for dashboards, Genie spaces or ML features.

# COMMAND ----------

# DBTITLE 1,Build Gold
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE m06_gold_daily_city_sales
# MAGIC COMMENT 'Gold: delivered and shipped revenue per day and city'
# MAGIC AS SELECT
# MAGIC   CAST(order_ts AS DATE)   AS order_date,
# MAGIC   city,
# MAGIC   COUNT(*)                 AS orders,
# MAGIC   ROUND(SUM(order_amount), 2) AS revenue,
# MAGIC   ROUND(AVG(order_amount), 2) AS avg_order_value
# MAGIC FROM m06_silver_orders
# MAGIC WHERE status IN ('DELIVERED', 'SHIPPED')
# MAGIC GROUP BY ALL;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE m06_gold_customer_summary
# MAGIC COMMENT 'Gold: lifetime metrics per customer'
# MAGIC AS SELECT
# MAGIC   customer_id,
# MAGIC   any_value(customer_name)                                   AS customer_name,
# MAGIC   COUNT(*)                                                   AS orders,
# MAGIC   ROUND(SUM(CASE WHEN status <> 'CANCELLED' THEN order_amount ELSE 0 END), 2) AS lifetime_value,
# MAGIC   MIN(order_ts)                                              AS first_order_ts,
# MAGIC   MAX(order_ts)                                              AS last_order_ts
# MAGIC FROM m06_silver_orders
# MAGIC GROUP BY customer_id;
# MAGIC
# MAGIC SELECT city, SUM(orders) AS orders, ROUND(SUM(revenue), 2) AS revenue
# MAGIC FROM m06_gold_daily_city_sales GROUP BY city ORDER BY revenue DESC;

# COMMAND ----------

# DBTITLE 1,Step 5 incremental overview
# MAGIC %md
# MAGIC ## Step 5: Incremental run end to end
# MAGIC
# MAGIC A second file arrives with 50 new orders and status updates for 10 existing orders. Auto Loader picks up **only the new file**, the Silver MERGE applies the updates, and Gold is rebuilt.

# COMMAND ----------

# DBTITLE 1,Land batch 2 and rerun the pipeline
update_ts = datetime(2026, 7, 20, 10, 0)
updates = []
for o in batch1[30:40]:
    u = json.loads(json.dumps(o))
    u["status"] = "delivered"
    u["updated_at"] = update_ts.strftime("%Y-%m-%dT%H:%M:%S")
    updates.append(u)
new_orders = [make_order(7200 + i, datetime(2026, 7, 18) + timedelta(hours=i)) for i in range(50)]
land_file("orders_2026_07_batch2.json", new_orders + updates)


def build_gold():
    spark.sql(f"""CREATE OR REPLACE TABLE {T('gold_daily_city_sales')}
        COMMENT 'Gold: delivered and shipped revenue per day and city' AS
        SELECT CAST(order_ts AS DATE) AS order_date, city, COUNT(*) AS orders,
               ROUND(SUM(order_amount), 2) AS revenue, ROUND(AVG(order_amount), 2) AS avg_order_value
        FROM {T('silver_orders')} WHERE status IN ('DELIVERED', 'SHIPPED') GROUP BY ALL""")
    spark.sql(f"""CREATE OR REPLACE TABLE {T('gold_customer_summary')}
        COMMENT 'Gold: lifetime metrics per customer' AS
        SELECT customer_id, any_value(customer_name) AS customer_name, COUNT(*) AS orders,
               ROUND(SUM(CASE WHEN status <> 'CANCELLED' THEN order_amount ELSE 0 END), 2) AS lifetime_value,
               MIN(order_ts) AS first_order_ts, MAX(order_ts) AS last_order_ts
        FROM {T('silver_orders')} GROUP BY customer_id""")
    return spark.table(T("gold_daily_city_sales")).count()


def run_medallion():
    """One pipeline run: Bronze -> Silver -> Gold. Schedule this as a Lakeflow Job task."""
    return ingest_bronze(), build_silver(), build_gold()


bronze_rows, silver_rows, gold_rows = run_medallion()
print(f"Bronze rows: {bronze_rows} (append-only) | Silver orders: {silver_rows} | Gold day-city rows: {gold_rows}")
display(spark.sql(f"""SELECT _source_file, COUNT(*) AS rows FROM {T('bronze_orders')} GROUP BY _source_file"""))
display(spark.sql(f"""SELECT order_id, status, updated_at, _source_file FROM {T('silver_orders')}
                     WHERE order_id BETWEEN 7030 AND 7039 ORDER BY order_id"""))

# COMMAND ----------

# DBTITLE 1,Step 6 Delta CRUD overview
# MAGIC %md
# MAGIC ## Step 6: Delta table operations: CRUD, history, time travel and clone
# MAGIC
# MAGIC We work on a **deep clone** of Silver so the pipeline tables stay intact. Every write creates a new table version in the transaction log, which enables `DESCRIBE HISTORY`, time travel (`VERSION AS OF`) and `RESTORE`.

# COMMAND ----------

# DBTITLE 1,Delta CRUD, history and time travel
SANDBOX = T("orders_sandbox")
spark.sql(f"CREATE OR REPLACE TABLE {SANDBOX} DEEP CLONE {T('silver_orders')}")

# Create
spark.sql(f"""INSERT INTO {SANDBOX}
  VALUES (9999, 1, 'Customer 001', 'Pune', timestamp'2026-07-25 10:00:00', 'PLACED', 1, 499.0,
          timestamp'2026-07-25 10:00:00', 'manual', current_timestamp())""")
# Read
display(spark.sql(f"SELECT order_id, status, order_amount FROM {SANDBOX} WHERE order_id = 9999"))
# Update
spark.sql(f"UPDATE {SANDBOX} SET status = 'RETURNED' WHERE order_id = 7000")
# Delete
spark.sql(f"DELETE FROM {SANDBOX} WHERE status = 'CANCELLED'")

history = spark.sql(f"DESCRIBE HISTORY {SANDBOX}").select("version", "timestamp", "operation", "operationMetrics")
display(history)

# Look up versions from history (serverless can add OPTIMIZE commits, so never hard-code them)
clone_version = history.filter("operation = 'CLONE'").agg(F.max("version")).first()[0]
before = spark.read.option("versionAsOf", clone_version).table(SANDBOX).count()
now = spark.table(SANDBOX).count()
print(f"Rows at version {clone_version} (after clone): {before} | rows now: {now}")

spark.sql(f"RESTORE TABLE {SANDBOX} TO VERSION AS OF {clone_version}")
print("Rows after RESTORE:", spark.table(SANDBOX).count())

# COMMAND ----------

# DBTITLE 1,Step 7 Unity Catalog overview
# MAGIC %md
# MAGIC ## Step 7: Unity Catalog fundamentals
# MAGIC
# MAGIC * **Three-level namespace:** `catalog.schema.object`, for example `lakemeter_catalog.data_ai_labs.m06_silver_orders`
# MAGIC * **Securable objects:** catalogs, schemas, tables, views, volumes (files), functions and models
# MAGIC * **Access control:** `GRANT` / `REVOKE` privileges such as `USE CATALOG`, `USE SCHEMA`, `SELECT` and `MODIFY` to users and groups
# MAGIC * **Discovery and lineage:** comments and tags make data findable in Catalog Explorer, and lineage is captured automatically for every table built in this lab
# MAGIC
# MAGIC The statements that change permissions are left commented out; uncomment them with a real group name if you are allowed to grant.

# COMMAND ----------

# DBTITLE 1,Document and govern the Gold table
# MAGIC %sql
# MAGIC COMMENT ON TABLE m06_gold_customer_summary IS 'Gold: one row per customer with lifetime value. Owner: data engineering lab.';
# MAGIC ALTER TABLE m06_gold_customer_summary ALTER COLUMN lifetime_value COMMENT 'Revenue from non-cancelled orders';
# MAGIC
# MAGIC -- GRANT SELECT ON TABLE m06_gold_customer_summary TO `analysts`;
# MAGIC -- REVOKE SELECT ON TABLE m06_gold_customer_summary FROM `analysts`;
# MAGIC
# MAGIC SHOW GRANTS ON TABLE m06_gold_customer_summary;

# COMMAND ----------

# DBTITLE 1,Inspect Unity Catalog metadata
# MAGIC %sql
# MAGIC SELECT table_name, table_type, comment
# MAGIC FROM information_schema.tables
# MAGIC WHERE table_schema = current_schema() AND table_name LIKE 'm06_%'
# MAGIC ORDER BY table_name;

# COMMAND ----------

# DBTITLE 1,Exercises
# MAGIC %md
# MAGIC ## Exercises
# MAGIC
# MAGIC 1. Land a third file that contains a new field `coupon_code`. Rerun Bronze and check how Auto Loader handles it (`_rescued_data` or schema evolution).
# MAGIC 2. Add a Silver quarantine table that keeps the records rejected by the Silver rules, with a reason column.
# MAGIC 3. Add a Gold table of daily revenue per SKU from `m06_silver_order_items`.
# MAGIC 4. Use time travel to compare the number of `DELIVERED` orders in Silver before and after batch 2.
# MAGIC 5. Rebuild the same pipeline as a Lakeflow Spark Declarative Pipeline (streaming table for Bronze, `AUTO CDC` or MERGE for Silver, materialized views for Gold).
# MAGIC 6. Stretch: grant `SELECT` on the Gold schema to a group and verify what a member of that group can see.