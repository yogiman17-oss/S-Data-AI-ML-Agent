# Databricks notebook source
# MAGIC %md
# MAGIC # M06 Exercises: Databricks Lakehouse Platform
# MAGIC
# MAGIC Six tasks on Delta Lake and the Medallion architecture: Delta CRUD, time travel and restore, Auto Loader into Bronze, MERGE into Silver, a Gold table, and Unity Catalog documentation and discovery. Each task has a To Do list, a cell for your solution, the answer, and a justification.

# COMMAND ----------

# DBTITLE 1,How to use and To Do task list
# MAGIC %md
# MAGIC ## How to use this notebook
# MAGIC 1. Run the **Setup** cell. It resets the `ex06_` tables, clears the `ex06/` folder in the `raw_files` volume and drops the first JSON batch into `ex06/landing/`.
# MAGIC 2. Do the tasks in order: Bronze feeds Silver, Silver feeds Gold.
# MAGIC 3. Write your solution first, then run the **Answer** and read the **Justification**.
# MAGIC
# MAGIC Refresher: [M06 Databricks Lakehouse Beginner Guide](/#notebook/393711466382224), [M06 lab](/#notebook/393711466382185).
# MAGIC
# MAGIC ## To Do task list
# MAGIC - [ ] Task 1: Delta table CRUD (create, insert, update, delete)
# MAGIC - [ ] Task 2: Time travel and RESTORE
# MAGIC - [ ] Task 3: Incremental ingestion into Bronze with Auto Loader
# MAGIC - [ ] Task 4: Deduplicate and MERGE into Silver
# MAGIC - [ ] Task 5: Build a Gold table for reporting
# MAGIC - [ ] Task 6: Unity Catalog: document and discover tables

# COMMAND ----------

# DBTITLE 1,Setup
# Setup: clean slate and the first batch of order files
from pyspark.sql import functions as F, Window

spark.sql("USE CATALOG lakemeter_catalog")
spark.sql("USE SCHEMA data_ai_labs")
CATALOG_SCHEMA = "lakemeter_catalog.data_ai_labs"
BASE = "/Volumes/lakemeter_catalog/data_ai_labs/raw_files/ex06"
BRONZE = f"{CATALOG_SCHEMA}.ex06_bronze_orders"
SILVER = f"{CATALOG_SCHEMA}.ex06_silver_orders"
GOLD = f"{CATALOG_SCHEMA}.ex06_gold_city_sales"

for t in ["ex06_products", "ex06_bronze_orders", "ex06_silver_orders", "ex06_gold_city_sales"]:
    spark.sql(f"DROP TABLE IF EXISTS {CATALOG_SCHEMA}.{t}")
dbutils.fs.rm(BASE, recurse=True)

batch1 = "\n".join([
    '{"order_id": 1, "customer_id": "C1", "city": "Pune",   "amount": 1200.0, "status": "DELIVERED", "order_ts": "2026-12-01T10:00:00", "updated_at": "2026-12-01T10:00:00"}',
    '{"order_id": 2, "customer_id": "C2", "city": "Delhi",  "amount": 800.0,  "status": "PLACED",    "order_ts": "2026-12-01T11:00:00", "updated_at": "2026-12-01T11:00:00"}',
    '{"order_id": 3, "customer_id": "C3", "city": "Mumbai", "amount": 2500.0, "status": "DELIVERED", "order_ts": "2026-12-01T12:00:00", "updated_at": "2026-12-01T12:00:00"}'])

# Batch 2 arrives later (Task 3): an update to order 2, a new order 4, and an exact duplicate of order 4
batch2 = "\n".join([
    '{"order_id": 2, "customer_id": "C2", "city": "Delhi",  "amount": 800.0,  "status": "DELIVERED", "order_ts": "2026-12-01T11:00:00", "updated_at": "2026-12-02T09:00:00"}',
    '{"order_id": 4, "customer_id": "C1", "city": "pune",   "amount": 500.0,  "status": "delivered", "order_ts": "2026-12-02T10:00:00", "updated_at": "2026-12-02T10:00:00"}',
    '{"order_id": 4, "customer_id": "C1", "city": "pune",   "amount": 500.0,  "status": "delivered", "order_ts": "2026-12-02T10:00:00", "updated_at": "2026-12-02T10:00:00"}'])

dbutils.fs.put(f"{BASE}/landing/orders_batch1.json", batch1, overwrite=True)
display(dbutils.fs.ls(f"{BASE}/landing"))

# COMMAND ----------

# DBTITLE 1,Task 1
# MAGIC %md
# MAGIC ### Task 1: Delta table CRUD
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Create a Delta table `ex06_products (product_id INT, name STRING, price DOUBLE)`
# MAGIC - [ ] Insert Phone 15000, Shirt 1500, Mixer 4500 (ids 1, 2, 3)
# MAGIC - [ ] Give the Phone a 10% discount with `UPDATE`
# MAGIC - [ ] Remove the Shirt with `DELETE`
# MAGIC - [ ] Show the table
# MAGIC
# MAGIC **Expected result:** 2 rows: Phone 13500.0 and Mixer 4500.0

# COMMAND ----------

# DBTITLE 1,Task 1 - Your solution
# MAGIC %sql
# MAGIC -- TODO Task 1: replace this placeholder with your statements
# MAGIC SELECT 'write your query here' AS todo

# COMMAND ----------

# DBTITLE 1,Task 1 - Answer
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ex06_products (product_id INT, name STRING, price DOUBLE);
# MAGIC
# MAGIC INSERT INTO ex06_products VALUES (1, 'Phone', 15000), (2, 'Shirt', 1500), (3, 'Mixer', 4500);
# MAGIC
# MAGIC UPDATE ex06_products SET price = price * 0.9 WHERE product_id = 1;
# MAGIC
# MAGIC DELETE FROM ex06_products WHERE product_id = 2;
# MAGIC
# MAGIC SELECT * FROM ex06_products ORDER BY product_id;

# COMMAND ----------

# DBTITLE 1,Task 1 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 1
# MAGIC - **Tables are Delta by default** on Databricks, so ordinary SQL `UPDATE` and `DELETE` work on files in object storage, something plain Parquet cannot do.
# MAGIC - **Each statement is one ACID transaction:** it creates a new table version in `_delta_log`. Readers see either the old or the new version, never a half-applied change.
# MAGIC - **Always use a `WHERE` clause** in `UPDATE` and `DELETE`; without it every row changes. Delta's history (Task 2) can undo mistakes, but it is better not to make them.
# MAGIC - **Filter on the key (`product_id`)**, not the name, so exactly the intended row changes.

# COMMAND ----------

# DBTITLE 1,Task 2
# MAGIC %md
# MAGIC ### Task 2: Time travel and RESTORE
# MAGIC The Shirt was deleted by mistake. Bring it back.
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Show the table history (`DESCRIBE HISTORY`) with `version` and `operation`
# MAGIC - [ ] Find the version of the last `DELETE` **from the history** (do not hard-code a number) and take the version before it
# MAGIC - [ ] Query the table `VERSION AS OF` that version
# MAGIC - [ ] `RESTORE` the table to it and show the result
# MAGIC
# MAGIC **Expected result:** 3 rows after restore: Phone 13500.0, Shirt 1500.0, Mixer 4500.0

# COMMAND ----------

# DBTITLE 1,Task 2 - Your solution
# TODO Task 2: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 2 - Answer
T = f"{CATALOG_SCHEMA}.ex06_products"

hist = spark.sql(f"DESCRIBE HISTORY {T}")
display(hist.select("version", "timestamp", "operation").orderBy("version"))

delete_version = hist.filter("operation = 'DELETE'").agg(F.max("version")).first()[0]
before_delete = delete_version - 1
print("last DELETE is version", delete_version, "-> restoring version", before_delete)

display(spark.sql(f"SELECT * FROM {T} VERSION AS OF {before_delete} ORDER BY product_id"))

spark.sql(f"RESTORE TABLE {T} TO VERSION AS OF {before_delete}")
display(spark.table(T).orderBy("product_id"))

# COMMAND ----------

# DBTITLE 1,Task 2 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 2
# MAGIC - **Look the version up in the history:** version numbers are not always 0, 1, 2, 3. Rerunning `CREATE OR REPLACE` continues the numbering, and serverless can add maintenance commits such as `OPTIMIZE`. Taking `max(version)` of the last `DELETE` minus one always points to the state just before the mistake.
# MAGIC - **Query first, restore second:** `VERSION AS OF` lets you check that the old version really contains what you want before changing the table.
# MAGIC - **`RESTORE` is itself a new commit:** it does not erase history, so you could undo the restore too.
# MAGIC - **The discount survives:** the version before the `DELETE` already contains the `UPDATE`, so Phone stays at 13,500.
# MAGIC - Time travel only reaches back as far as old files are kept (`VACUUM` removes them after the retention period, 7 days by default).

# COMMAND ----------

# DBTITLE 1,Task 3
# MAGIC %md
# MAGIC ### Task 3: Incremental ingestion into Bronze with Auto Loader
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Write a function `ingest_bronze()` that reads `f"{BASE}/landing"` with Auto Loader (`cloudFiles`, format `json`, a schema location) and writes to `BRONZE` with a checkpoint and `trigger(availableNow=True)`
# MAGIC - [ ] Add `_ingested_at` (current timestamp) and `_source_file` (`_metadata.file_path`)
# MAGIC - [ ] Run it and print the Bronze row count
# MAGIC - [ ] Drop `batch2` into the landing folder as `orders_batch2.json`, run `ingest_bronze()` again
# MAGIC - [ ] Show the row count per source file
# MAGIC
# MAGIC **Expected result:** 3 rows after the first run; 6 after the second (3 from each file, the first file is not read again)

# COMMAND ----------

# DBTITLE 1,Task 3 - Your solution
# TODO Task 3: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 3 - Answer
def ingest_bronze():
    """Load only new files from the landing folder into Bronze, then stop."""
    query = (spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", f"{BASE}/_schema")
        .load(f"{BASE}/landing")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
      .writeStream
        .option("checkpointLocation", f"{BASE}/_checkpoint")
        .trigger(availableNow=True)
        .toTable(BRONZE))
    query.awaitTermination()

ingest_bronze()
print("Bronze rows after batch 1:", spark.table(BRONZE).count())

dbutils.fs.put(f"{BASE}/landing/orders_batch2.json", batch2, overwrite=True)
ingest_bronze()
print("Bronze rows after batch 2:", spark.table(BRONZE).count())

display(spark.table(BRONZE).groupBy("_source_file").count().orderBy("_source_file"))

# COMMAND ----------

# DBTITLE 1,Task 3 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 3
# MAGIC - **The checkpoint remembers which files were processed:** the second run reads only `orders_batch2.json`, so batch 1 is not loaded twice. This is exactly-once file ingestion without writing any bookkeeping code.
# MAGIC - **The schema location stores the inferred schema,** so every run uses the same columns, and new fields can be handled through schema evolution and the `_rescued_data` column instead of failing.
# MAGIC - **`availableNow=True`** processes everything new and then stops, so a streaming pipeline can run as a cheap scheduled batch job.
# MAGIC - **Bronze stays raw:** the duplicate order 4 and lowercase `pune` / `delivered` are kept as received. Cleaning happens in Silver, so Bronze can always be replayed.
# MAGIC - **`_ingested_at` and `_source_file`** give lineage: every row can be traced to the exact file and load time.

# COMMAND ----------

# DBTITLE 1,Task 4
# MAGIC %md
# MAGIC ### Task 4: Deduplicate and MERGE into Silver
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Create `SILVER` if it does not exist: `order_id BIGINT, customer_id STRING, city STRING, amount DOUBLE, status STRING, order_ts TIMESTAMP, updated_at TIMESTAMP`
# MAGIC - [ ] From Bronze: cast types, title-case `city`, upper-case `status`
# MAGIC - [ ] Keep the latest row per `order_id` (by `updated_at`) with `row_number()`
# MAGIC - [ ] `MERGE` into Silver: update only if the incoming row is newer, insert new orders
# MAGIC - [ ] Show Silver
# MAGIC
# MAGIC **Expected result:** 4 orders; order 2 is `DELIVERED`; order 4 appears once, city `Pune`

# COMMAND ----------

# DBTITLE 1,Task 4 - Your solution
# TODO Task 4: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 4 - Answer
from delta.tables import DeltaTable

spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {SILVER} (
    order_id BIGINT, customer_id STRING, city STRING, amount DOUBLE,
    status STRING, order_ts TIMESTAMP, updated_at TIMESTAMP)""")

latest_first = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc())
latest = (spark.table(BRONZE)
    .select(F.col("order_id").cast("bigint").alias("order_id"),
            "customer_id",
            F.initcap(F.trim("city")).alias("city"),
            F.col("amount").cast("double").alias("amount"),
            F.upper(F.trim("status")).alias("status"),
            F.to_timestamp("order_ts").alias("order_ts"),
            F.to_timestamp("updated_at").alias("updated_at"))
    .withColumn("rn", F.row_number().over(latest_first))
    .filter("rn = 1").drop("rn"))

(DeltaTable.forName(spark, SILVER).alias("t")
    .merge(latest.alias("s"), "t.order_id = s.order_id")
    .whenMatchedUpdateAll(condition="s.updated_at > t.updated_at")
    .whenNotMatchedInsertAll()
    .execute())

display(spark.table(SILVER).orderBy("order_id"))

# COMMAND ----------

# DBTITLE 1,Task 4 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 4
# MAGIC - **Deduplicate before MERGE:** MERGE fails if several source rows match the same target row. Order 2 appears twice in Bronze and order 4 is an exact duplicate; `row_number()` keeps one row per key.
# MAGIC - **Latest wins:** ordering by `updated_at DESC` keeps the newest version, so order 2 becomes `DELIVERED`.
# MAGIC - **`condition="s.updated_at > t.updated_at"`** protects against late or replayed data overwriting newer data, and makes reruns harmless.
# MAGIC - **Silver is typed and standardized:** timestamps are real timestamps, `pune` becomes `Pune`, `delivered` becomes `DELIVERED`, so Gold aggregations group correctly.
# MAGIC - **Explicit Silver schema:** the contract for consumers does not change just because a source file changed shape.
# MAGIC - At scale you would MERGE only new Bronze rows (for example with a streaming `foreachBatch`), not the whole Bronze table each time.

# COMMAND ----------

# DBTITLE 1,Task 5
# MAGIC %md
# MAGIC ### Task 5: Build a Gold table for reporting
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Create `ex06_gold_city_sales` from Silver: delivered orders only
# MAGIC - [ ] One row per `order_date` (from `order_ts`) and `city`, with `revenue` and number of `orders`
# MAGIC - [ ] Show the table sorted by date and city
# MAGIC
# MAGIC **Expected result:** 4 rows: 2026-12-01 Delhi 800, Mumbai 2500, Pune 1200; 2026-12-02 Pune 500

# COMMAND ----------

# DBTITLE 1,Task 5 - Your solution
# MAGIC %sql
# MAGIC -- TODO Task 5: replace this placeholder with your statements
# MAGIC SELECT 'write your query here' AS todo

# COMMAND ----------

# DBTITLE 1,Task 5 - Answer
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ex06_gold_city_sales AS
# MAGIC SELECT to_date(order_ts) AS order_date,
# MAGIC        city,
# MAGIC        ROUND(SUM(amount), 2) AS revenue,
# MAGIC        COUNT(*)              AS orders
# MAGIC FROM ex06_silver_orders
# MAGIC WHERE status = 'DELIVERED'
# MAGIC GROUP BY to_date(order_ts), city;
# MAGIC
# MAGIC SELECT * FROM ex06_gold_city_sales ORDER BY order_date, city;

# COMMAND ----------

# DBTITLE 1,Task 5 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 5
# MAGIC - **Gold answers one business question** ("delivered revenue per city per day") with a clear grain, so dashboards read a small, fast table instead of recomputing from Silver.
# MAGIC - **Built from Silver, never from Bronze:** only deduplicated, typed, standardized data reaches business users. From Bronze, order 4 would be counted twice and `pune` would be a separate city.
# MAGIC - **`order_date` from `order_ts`, not `updated_at`:** revenue belongs to the day the order was placed. Order 2 was delivered on 12-02 but placed on 12-01.
# MAGIC - **`CREATE OR REPLACE`** rebuilds Gold completely, which is simple and idempotent for small tables. For large tables, a materialized view refreshes Gold incrementally.

# COMMAND ----------

# DBTITLE 1,Task 6
# MAGIC %md
# MAGIC ### Task 6: Unity Catalog: document and discover tables
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Add a table comment to `ex06_gold_city_sales` that states its grain and source
# MAGIC - [ ] Add a column comment to `revenue`
# MAGIC - [ ] Write (but do not run) the statement that would let the `analysts` group read the Gold table
# MAGIC - [ ] Use `information_schema.tables` to list all `ex06_` tables with their comments
# MAGIC
# MAGIC **Expected result:** 4 tables (`ex06_bronze_orders`, `ex06_gold_city_sales`, `ex06_products`, `ex06_silver_orders`); only Gold has a comment

# COMMAND ----------

# DBTITLE 1,Task 6 - Your solution
# MAGIC %sql
# MAGIC -- TODO Task 6: replace this placeholder with your statements
# MAGIC SELECT 'write your query here' AS todo

# COMMAND ----------

# DBTITLE 1,Task 6 - Answer
# MAGIC %sql
# MAGIC COMMENT ON TABLE ex06_gold_city_sales IS
# MAGIC   'Daily delivered revenue per city. Grain: one row per order_date and city. Source: ex06_silver_orders.';
# MAGIC
# MAGIC ALTER TABLE ex06_gold_city_sales ALTER COLUMN revenue COMMENT 'Sum of amount for DELIVERED orders';
# MAGIC
# MAGIC -- Access for analysts (not run here: it needs an existing group and MANAGE rights)
# MAGIC -- GRANT USE CATALOG ON CATALOG lakemeter_catalog TO `analysts`;
# MAGIC -- GRANT USE SCHEMA ON SCHEMA lakemeter_catalog.data_ai_labs TO `analysts`;
# MAGIC -- GRANT SELECT ON TABLE lakemeter_catalog.data_ai_labs.ex06_gold_city_sales TO `analysts`;
# MAGIC
# MAGIC SELECT table_name, table_type, comment
# MAGIC FROM lakemeter_catalog.information_schema.tables
# MAGIC WHERE table_schema = 'data_ai_labs' AND table_name LIKE 'ex06%'
# MAGIC ORDER BY table_name;

# COMMAND ----------

# DBTITLE 1,Task 6 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 6
# MAGIC - **Comments are documentation that travels with the data:** they appear in Catalog Explorer, search, and AI assistants, so people know what a table means without asking its owner.
# MAGIC - **State grain and source** in the table comment; those are the two facts users most often get wrong.
# MAGIC - **Three grants are needed** to read a table: `USE CATALOG`, `USE SCHEMA` and `SELECT`. Granting to a **group**, not individuals, keeps access manageable; granting only on Gold follows least privilege (analysts do not need raw Bronze).
# MAGIC - **`information_schema`** is the SQL way to discover objects and their metadata; always filter it by `table_schema`.
# MAGIC - **The three-level name** `lakemeter_catalog.data_ai_labs.ex06_gold_city_sales` (catalog.schema.table) identifies the table uniquely across the whole metastore.