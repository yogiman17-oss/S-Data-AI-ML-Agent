# Databricks notebook source
# MAGIC %md
# MAGIC # M04 Exercises: ETL and ELT Fundamentals
# MAGIC
# MAGIC Six tasks that build a small, rerunnable ETL pipeline: extract CSV with a schema, cleanse and quarantine bad rows, full load, incremental load with a watermark and MERGE, data quality checks, and orchestration design. Each task has a To Do list, a cell for your solution, the answer, and a justification.

# COMMAND ----------

# DBTITLE 1,How to use and To Do task list
# MAGIC %md
# MAGIC ## How to use this notebook
# MAGIC 1. Run the **Setup** cell. It writes two daily CSV files to the `raw_files` volume (`ex04/landing/day1`, `day2`) and resets the `ex04_` tables, so the notebook can be rerun from the top.
# MAGIC 2. Do the tasks in order: each answer builds on the previous one.
# MAGIC 3. Write your solution first, then run the **Answer** and read the **Justification**.
# MAGIC
# MAGIC Refresher: [M04 ETL and ELT Beginner Guide](/#notebook/393711466382229), [M04 lab](/#notebook/393711466382190).
# MAGIC
# MAGIC ## To Do task list
# MAGIC - [ ] Task 1: Extract a CSV file with an explicit schema
# MAGIC - [ ] Task 2: Cleanse, deduplicate and quarantine bad records
# MAGIC - [ ] Task 3: Full load into a Delta table
# MAGIC - [ ] Task 4: Incremental load with a watermark and MERGE
# MAGIC - [ ] Task 5: Data quality checks
# MAGIC - [ ] Task 6: Design the orchestration (job, schedule, retries)

# COMMAND ----------

# DBTITLE 1,Setup
# Setup: landing files for two days and a clean slate
from pyspark.sql import functions as F, Window

CATALOG_SCHEMA = "lakemeter_catalog.data_ai_labs"
BASE = "/Volumes/lakemeter_catalog/data_ai_labs/raw_files/ex04"

day1 = """order_id,customer,city,amount,status,updated_at
1,Asha, pune ,1200,delivered,2026-12-01 10:00:00
2,Ravi,Delhi,abc,shipped,2026-12-01 11:00:00
3,Meera,MUMBAI,2500,DELIVERED,2026-12-01 12:00:00
3,Meera,MUMBAI,2600,DELIVERED,2026-12-01 13:00:00
4,John,pune,-50,placed,2026-12-01 14:00:00
5,Sara,delhi,800,PLACED,2026-12-01 15:00:00
"""
day2 = """order_id,customer,city,amount,status,updated_at
5,Sara,Delhi,800,SHIPPED,2026-12-02 09:00:00
6,Kiran,Chennai,1500,PLACED,2026-12-02 10:00:00
1,Asha,Pune,1200,DELIVERED,2026-12-01 10:00:00
"""

dbutils.fs.rm(BASE, recurse=True)
dbutils.fs.put(f"{BASE}/landing/day1/orders_2026-12-01.csv", day1, overwrite=True)
dbutils.fs.put(f"{BASE}/landing/day2/orders_2026-12-02.csv", day2, overwrite=True)
for t in ["ex04_orders", "ex04_quarantine"]:
    spark.sql(f"DROP TABLE IF EXISTS {CATALOG_SCHEMA}.{t}")

display(dbutils.fs.ls(f"{BASE}/landing/day1"))

# COMMAND ----------

# DBTITLE 1,Task 1
# MAGIC %md
# MAGIC ### Task 1: Extract a CSV file with an explicit schema
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Define a schema: `order_id INT, customer STRING, city STRING, amount STRING, status STRING, updated_at TIMESTAMP`
# MAGIC - [ ] Read the folder `f"{BASE}/landing/day1/"` with `header=True` and that schema into `raw_day1`
# MAGIC - [ ] Print the row count and display the data
# MAGIC
# MAGIC **Expected result:** 6 raw rows, including a duplicate order 3, an amount `abc` and an amount `-50`

# COMMAND ----------

# DBTITLE 1,Task 1 - Your solution
# TODO Task 1: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 1 - Answer
schema = "order_id INT, customer STRING, city STRING, amount STRING, status STRING, updated_at TIMESTAMP"

raw_day1 = spark.read.csv(f"{BASE}/landing/day1/", header=True, schema=schema)

print("raw rows:", raw_day1.count())
display(raw_day1)

# COMMAND ----------

# DBTITLE 1,Task 1 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 1
# MAGIC - **Explicit schema instead of `inferSchema`:** inference scans the file an extra time and guesses types that can change from day to day (a column of numbers becomes text the day one bad value appears). A declared schema is faster and makes the pipeline's contract clear.
# MAGIC - **`amount` is read as `STRING` on purpose:** the source is not trustworthy (`abc`). Reading it as text first means nothing is lost; the conversion and validation happen in the cleansing step, where bad values can be quarantined with a reason.
# MAGIC - **Read the folder, not one file name:** new files for the same day are picked up without code changes.
# MAGIC - **Extract does not clean:** keeping extraction raw makes it easy to compare what arrived with what was loaded.

# COMMAND ----------

# DBTITLE 1,Task 2
# MAGIC %md
# MAGIC ### Task 2: Cleanse, deduplicate and quarantine
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Write a reusable function `clean_orders(raw)` that returns `(good, bad)` DataFrames
# MAGIC - [ ] Standardize: trim and title-case `city`, trim `customer`, upper-case `status`
# MAGIC - [ ] Convert `amount` safely with `try_cast(amount AS DOUBLE)` (bad text becomes NULL)
# MAGIC - [ ] Keep only the latest row per `order_id` (by `updated_at`)
# MAGIC - [ ] Flag rows with a NULL amount (`invalid amount`) or amount <= 0 (`non-positive amount`) in `error_reason`
# MAGIC - [ ] Save the bad rows to `ex04_quarantine` and display both sets
# MAGIC
# MAGIC **Expected result:** good = orders 1, 3 (amount 2600) and 5; quarantine = order 2 (`invalid amount`) and order 4 (`non-positive amount`)

# COMMAND ----------

# DBTITLE 1,Task 2 - Your solution
# TODO Task 2: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 2 - Answer
def clean_orders(raw):
    """Standardize, deduplicate and validate raw orders. Returns (good, bad)."""
    typed = (raw
        .withColumn("city", F.initcap(F.trim("city")))
        .withColumn("customer", F.trim("customer"))
        .withColumn("status", F.upper(F.trim("status")))
        .withColumn("amount", F.expr("try_cast(amount AS DOUBLE)")))

    latest_first = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc())
    latest = typed.withColumn("rn", F.row_number().over(latest_first)).filter("rn = 1").drop("rn")

    reason = (F.when(F.col("amount").isNull(), "invalid amount")
               .when(F.col("amount") <= 0, "non-positive amount"))
    flagged = latest.withColumn("error_reason", reason)

    good = flagged.filter(F.col("error_reason").isNull()).drop("error_reason")
    bad = flagged.filter(F.col("error_reason").isNotNull()).withColumn("quarantined_at", F.current_timestamp())
    return good, bad

clean_day1, bad_day1 = clean_orders(raw_day1)
bad_day1.write.mode("overwrite").saveAsTable(f"{CATALOG_SCHEMA}.ex04_quarantine")

display(clean_day1.orderBy("order_id"))
display(spark.table(f"{CATALOG_SCHEMA}.ex04_quarantine").orderBy("order_id"))

# COMMAND ----------

# DBTITLE 1,Task 2 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 2
# MAGIC - **A function, not loose code:** the same rules must be applied to every day's file (Task 4 reuses it), so they are written once.
# MAGIC - **`try_cast` instead of `cast`:** on Databricks (ANSI mode) `CAST('abc' AS DOUBLE)` fails the whole job; `try_cast` returns NULL so the row can be quarantined instead.
# MAGIC - **Deduplicate with `row_number()` over `updated_at DESC`:** order 3 arrived twice; the later version (2,600) is the truth. `dropDuplicates()` would keep an arbitrary row.
# MAGIC - **Quarantine instead of delete:** bad rows are kept with an `error_reason` and a timestamp, so they can be reported to the source owner, fixed and reloaded. Silently dropping them hides data loss.
# MAGIC - **Standardization before grouping or joining:** `" pune "` and `"pune"` must become the same `Pune`, and `delivered` must match `DELIVERED`, or later reports would split groups.

# COMMAND ----------

# DBTITLE 1,Task 3
# MAGIC %md
# MAGIC ### Task 3: Full load into a Delta table
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Write `clean_day1` to `ex04_orders` so that rerunning the cell gives the same result
# MAGIC - [ ] Read the table back and display it with its row count
# MAGIC
# MAGIC **Expected result:** 3 rows (orders 1, 3, 5)

# COMMAND ----------

# DBTITLE 1,Task 3 - Your solution
# TODO Task 3: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 3 - Answer
target = f"{CATALOG_SCHEMA}.ex04_orders"

clean_day1.write.mode("overwrite").saveAsTable(target)

orders_tbl = spark.table(target)
print("rows in target:", orders_tbl.count())
display(orders_tbl.orderBy("order_id"))

# COMMAND ----------

# DBTITLE 1,Task 3 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 3
# MAGIC - **`mode("overwrite")` makes the full load idempotent:** running it twice gives 3 rows, not 6. `append` would duplicate data on every rerun.
# MAGIC - **A full load is right for the first load** (and for small tables): simple and always complete.
# MAGIC - **Why not use full loads every day?** As the table grows, rewriting everything gets slow and expensive, and changes are hard to track. That is why Task 4 switches to incremental loading.
# MAGIC - **Delta table as target:** it supports the MERGE used in Task 4 and keeps a history of every load (`DESCRIBE HISTORY`).

# COMMAND ----------

# DBTITLE 1,Task 4
# MAGIC %md
# MAGIC ### Task 4: Incremental load with a watermark and MERGE
# MAGIC Day 2 brings an update (order 5 shipped), a new order (6) and an old row that was already loaded (order 1).
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Read the current **watermark**: the maximum `updated_at` in `ex04_orders`
# MAGIC - [ ] Read the day 2 folder with the same schema and keep only rows newer than the watermark
# MAGIC - [ ] Clean them with `clean_orders()`
# MAGIC - [ ] `MERGE` them into `ex04_orders` on `order_id` (update matches, insert new)
# MAGIC - [ ] Display the target table
# MAGIC
# MAGIC **Expected result:** watermark 2026-12-01 15:00:00; 2 rows pass the filter; target has 4 rows with order 5 = `SHIPPED`

# COMMAND ----------

# DBTITLE 1,Task 4 - Your solution
# TODO Task 4: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 4 - Answer
from delta.tables import DeltaTable

watermark = spark.table(target).agg(F.max("updated_at")).first()[0]

raw_day2 = spark.read.csv(f"{BASE}/landing/day2/", header=True, schema=schema)
new_rows = raw_day2.filter(F.col("updated_at") > F.lit(watermark))
print("watermark:", watermark, "| rows newer than watermark:", new_rows.count())

clean_day2, bad_day2 = clean_orders(new_rows)
if bad_day2.count() > 0:
    bad_day2.write.mode("append").saveAsTable(f"{CATALOG_SCHEMA}.ex04_quarantine")

(DeltaTable.forName(spark, target).alias("t")
    .merge(clean_day2.alias("s"), "t.order_id = s.order_id")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute())

display(spark.table(target).orderBy("order_id"))

# COMMAND ----------

# DBTITLE 1,Task 4 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 4
# MAGIC - **Watermark from the target, not a hard-coded date:** the pipeline remembers where it stopped by looking at what was actually loaded, so it works unattended every day.
# MAGIC - **The watermark filter skips old rows:** order 1 (updated 2026-12-01 10:00) was already loaded, so it is filtered out before any work is done.
# MAGIC - **`MERGE` instead of `append`:** order 5 already exists and must be *updated* to `SHIPPED`, not duplicated; order 6 is inserted. Append would create two rows for order 5.
# MAGIC - **Idempotent:** rerunning the cell finds a new watermark (2026-12-02 10:00), no rows pass the filter, and the table stays at 4 rows.
# MAGIC - **Limitation:** a timestamp watermark cannot see hard deletes in the source, and it relies on the source always updating `updated_at`. Log-based CDC (M04 guide, section 8) solves both.

# COMMAND ----------

# DBTITLE 1,Task 5
# MAGIC %md
# MAGIC ### Task 5: Data quality checks
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Build a dictionary `checks` of named rules evaluated on `ex04_orders`: table not empty, no NULL `order_id`, `order_id` unique, `amount > 0`, `status` in the allowed list (`PLACED`, `SHIPPED`, `DELIVERED`, `CANCELLED`)
# MAGIC - [ ] Print PASS or FAIL for each rule
# MAGIC - [ ] Fail the cell with `assert` if any rule fails
# MAGIC
# MAGIC **Expected result:** all 5 checks PASS

# COMMAND ----------

# DBTITLE 1,Task 5 - Your solution
# TODO Task 5: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 5 - Answer
df = spark.table(target)
allowed_status = ["PLACED", "SHIPPED", "DELIVERED", "CANCELLED"]

checks = {
    "table_not_empty":  df.count() > 0,
    "no_null_order_id": df.filter(F.col("order_id").isNull()).count() == 0,
    "order_id_unique":  df.groupBy("order_id").count().filter("count > 1").count() == 0,
    "amount_positive":  df.filter(F.col("amount") <= 0).count() == 0,
    "status_allowed":   df.filter(~F.col("status").isin(allowed_status)).count() == 0,
}

for name, ok in checks.items():
    print(f"{'PASS' if ok else 'FAIL'}  {name}")

assert all(checks.values()), "Data quality checks failed"

# COMMAND ----------

# DBTITLE 1,Task 5 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 5
# MAGIC - **Named rules in a dictionary** produce a readable report and are easy to extend; each name says exactly what failed.
# MAGIC - **Check the target after loading,** not only the input: these rules prove the MERGE did not create duplicates and that cleansing worked.
# MAGIC - **`assert` stops the pipeline:** when this cell runs as a job task, a failure marks the run as failed, so downstream tasks (dashboards, exports) do not publish bad data, and the team is alerted.
# MAGIC - **Typical rule types** are covered: completeness (not null, not empty), uniqueness (primary key), validity (range, allowed values).
# MAGIC - In Lakeflow Spark Declarative Pipelines the same rules can be declared as **expectations** (`EXPECT ... ON VIOLATION DROP ROW / FAIL UPDATE`).

# COMMAND ----------

# DBTITLE 1,Task 6
# MAGIC %md
# MAGIC ### Task 6: Design the orchestration
# MAGIC This notebook must now run every day without a person.
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] List the job tasks and their dependencies (which runs after which)
# MAGIC - [ ] Choose a schedule and explain it
# MAGIC - [ ] Define retries, timeouts and alerts
# MAGIC - [ ] Explain how a rerun after a failure avoids duplicate data
# MAGIC - [ ] Name one parameter the job should receive
# MAGIC
# MAGIC Write your design in the cell below (Markdown).

# COMMAND ----------

# DBTITLE 1,Task 6 - Your solution
# MAGIC %md
# MAGIC **TODO Task 6: your design** (double-click to edit)
# MAGIC
# MAGIC - Tasks and dependencies:
# MAGIC - Schedule:
# MAGIC - Retries, timeouts, alerts:
# MAGIC - Rerun safety:
# MAGIC - Parameter:

# COMMAND ----------

# DBTITLE 1,Task 6 - Answer
# MAGIC %md
# MAGIC #### Answer: Task 6
# MAGIC **Lakeflow Job `ex04_daily_orders_etl`**
# MAGIC
# MAGIC | # | Task | Depends on | Does |
# MAGIC | --- | --- | --- | --- |
# MAGIC | 1 | `extract` | none | Reads the day's folder `landing/<run_date>/` with the schema |
# MAGIC | 2 | `clean_and_quarantine` | extract | Runs `clean_orders()`, appends bad rows to `ex04_quarantine` |
# MAGIC | 3 | `merge_to_target` | clean_and_quarantine | Watermark filter + MERGE into `ex04_orders` |
# MAGIC | 4 | `quality_checks` | merge_to_target | Task 5 rules; fails the run on any FAIL |
# MAGIC | 5 | `refresh_reports` | quality_checks | Refreshes Gold tables / dashboard |
# MAGIC
# MAGIC - **Schedule:** daily at 02:00 (after the source drops files at about 01:00), or a **file arrival trigger** on the landing folder so the job runs as soon as the file lands.
# MAGIC - **Retries:** 2 retries with a 10-minute wait on `extract` and `merge_to_target` (temporary storage or network errors). **Timeout:** 60 minutes per task. **Alerts:** email or Slack on failure and on duration above the usual time.
# MAGIC - **Rerun safety:** the MERGE is keyed on `order_id` and the watermark comes from the target, so repairing a failed run reprocesses only what is missing and never duplicates rows.
# MAGIC - **Parameter:** `run_date` (default: yesterday), so a missed day can be backfilled by running the job with an older date.

# COMMAND ----------

# DBTITLE 1,Task 6 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 6
# MAGIC - **Separate tasks per stage** show exactly where a failure happened and let you repair (rerun) only the failed task and those after it, instead of the whole pipeline.
# MAGIC - **Quality checks gate publishing:** `refresh_reports` depends on `quality_checks`, so bad data never reaches business users.
# MAGIC - **Retries only where failures are transient:** retrying a logic error just fails three times; retrying a network glitch usually succeeds.
# MAGIC - **Idempotency is what makes retries and backfills safe.** Without the MERGE and watermark, every retry would duplicate data.
# MAGIC - **A file arrival trigger** avoids guessing when the source is done and reduces latency, while a time schedule is simpler when files always arrive on time.