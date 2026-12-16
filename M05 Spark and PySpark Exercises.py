# Databricks notebook source
# MAGIC %md
# MAGIC # M05 Exercises: Apache Spark and PySpark
# MAGIC
# MAGIC Six PySpark tasks on 200,000 generated retail transactions: reading Parquet, transformations and lazy evaluation, aggregations, broadcast joins, window functions, and partitioned output. Each task has a To Do list, a cell for your solution, the answer, and a justification.

# COMMAND ----------

# DBTITLE 1,How to use and To Do task list
# MAGIC %md
# MAGIC ## How to use this notebook
# MAGIC 1. Run the **Setup** cell. It generates 200,000 transactions (always the same values), saves them as Parquet in the `raw_files` volume under `ex05/`, and creates a small `stores` DataFrame.
# MAGIC 2. Do the tasks in order: later answers reuse DataFrames from earlier ones (`tx`, `clean`).
# MAGIC 3. Write your solution first, then run the **Answer** and read the **Justification**.
# MAGIC
# MAGIC Refresher: [M05 Spark and PySpark Beginner Guide](/#notebook/393711466382222), [M05 lab](/#notebook/393711466382193).
# MAGIC
# MAGIC ## To Do task list
# MAGIC - [ ] Task 1: Read Parquet and inspect the data
# MAGIC - [ ] Task 2: Transformations, actions and lazy evaluation
# MAGIC - [ ] Task 3: Aggregations (daily store revenue, top 5 stores)
# MAGIC - [ ] Task 4: Broadcast join with a dimension (revenue per region)
# MAGIC - [ ] Task 5: Window function (top 3 products per store)
# MAGIC - [ ] Task 6: Partitioning and partitioned output

# COMMAND ----------

# DBTITLE 1,Setup
# Setup: deterministic transaction data and a small store dimension
from pyspark.sql import functions as F, Window

BASE = "/Volumes/lakemeter_catalog/data_ai_labs/raw_files/ex05"
dbutils.fs.rm(BASE, recurse=True)

raw = (spark.range(0, 200_000).select(
        F.col("id").alias("txn_id"),
        (F.pmod(F.hash("id", F.lit("store")), F.lit(20)) + 1).cast("int").alias("store_id"),
        (F.pmod(F.hash("id", F.lit("product")), F.lit(50)) + 1).cast("int").alias("product_id"),
        F.pmod(F.hash("id", F.lit("qty")), F.lit(5)).cast("int").alias("qty"),          # 0 = invalid
        F.expr("timestamp'2026-01-01 08:00:00' + make_interval(0, 0, 0, "
               "cast(pmod(hash(id, 'day'), 31) as int), cast(pmod(hash(id, 'hour'), 12) as int), 0, 0)").alias("txn_ts"))
      .withColumn("unit_price", F.col("product_id") * 10.0))
raw.write.mode("overwrite").parquet(f"{BASE}/transactions")

stores = spark.createDataFrame(
    [(s, f"Store {s:02d}", ["North", "South", "East", "West"][(s - 1) % 4]) for s in range(1, 21)],
    "store_id INT, store_name STRING, region STRING")

print("Transactions written to", f"{BASE}/transactions", "| stores:", stores.count())

# COMMAND ----------

# DBTITLE 1,Task 1
# MAGIC %md
# MAGIC ### Task 1: Read Parquet and inspect the data
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Read `f"{BASE}/transactions"` (Parquet) into a DataFrame `tx`
# MAGIC - [ ] Print the schema with `printSchema()`
# MAGIC - [ ] Print the row count
# MAGIC - [ ] Display 5 sample rows (without collecting the whole dataset)
# MAGIC
# MAGIC **Expected result:** 6 columns (`txn_id`, `store_id`, `product_id`, `qty`, `txn_ts`, `unit_price`) and 200,000 rows

# COMMAND ----------

# DBTITLE 1,Task 1 - Your solution
# TODO Task 1: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 1 - Answer
tx = spark.read.parquet(f"{BASE}/transactions")

tx.printSchema()
print("rows:", tx.count())
display(tx.limit(5))

# COMMAND ----------

# DBTITLE 1,Task 1 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 1
# MAGIC - **No schema needed for Parquet:** unlike CSV, Parquet stores column names and types in the file, so Spark reads the correct types (`long`, `int`, `timestamp`, `double`) immediately.
# MAGIC - **`printSchema()` is free:** it reads only metadata, not data, so always check it first.
# MAGIC - **`count()` is an action:** it triggers a Spark job that reads every file in parallel across executors.
# MAGIC - **`limit(5)` before `display`:** shows a sample without pulling the whole dataset to the driver. Never use `collect()` or `toPandas()` just to look at big data.

# COMMAND ----------

# DBTITLE 1,Task 2
# MAGIC %md
# MAGIC ### Task 2: Transformations, actions and lazy evaluation
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Build `clean` from `tx`: keep `qty > 0`, add `amount = round(qty * unit_price, 2)` and `txn_date = to_date(txn_ts)`
# MAGIC - [ ] Call `clean.explain()` and find the filter in the physical plan
# MAGIC - [ ] Only then run one action: print the number of valid rows
# MAGIC
# MAGIC **Expected result:** 160,321 valid rows; the plan shows the `qty > 0` filter pushed down to the Parquet scan

# COMMAND ----------

# DBTITLE 1,Task 2 - Your solution
# TODO Task 2: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 2 - Answer
clean = (tx
    .filter(F.col("qty") > 0)                                         # transformation
    .withColumn("amount", F.round(F.col("qty") * F.col("unit_price"), 2))
    .withColumn("txn_date", F.to_date("txn_ts")))                     # still nothing has run

clean.explain()                                                        # shows the plan only
print("valid rows:", clean.count())                                    # action: runs the job

# COMMAND ----------

# DBTITLE 1,Task 2 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 2
# MAGIC - **Transformations are lazy:** `filter` and `withColumn` return instantly because they only add steps to a plan. Spark runs nothing until an action (`count`, `display`, `write`).
# MAGIC - **Laziness lets the optimizer help:** because Spark sees the whole plan first, Catalyst pushes the `qty > 0` filter into the Parquet scan (look for `PushedFilters` / the filter next to the scan in `explain()`), so fewer rows are read and processed.
# MAGIC - **Built-in functions (`F.round`, `F.to_date`)** run inside the engine; a Python UDF would be much slower.
# MAGIC - **Filter early:** about a fifth of the rows have `qty = 0`; removing them first makes every later step cheaper.

# COMMAND ----------

# DBTITLE 1,Task 3
# MAGIC %md
# MAGIC ### Task 3: Aggregations
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Build `daily`: revenue (`sum(amount)`) and transaction count per `store_id` and `txn_date`
# MAGIC - [ ] Print how many store-day rows `daily` has
# MAGIC - [ ] Build `top5`: the 5 stores with the highest total revenue, highest first
# MAGIC - [ ] Display `top5`
# MAGIC
# MAGIC **Expected result:** 620 store-day rows (20 stores x 31 days); top store is store 7 with 5,176,890.0

# COMMAND ----------

# DBTITLE 1,Task 3 - Your solution
# TODO Task 3: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 3 - Answer
daily = (clean.groupBy("store_id", "txn_date")
              .agg(F.round(F.sum("amount"), 2).alias("revenue"),
                   F.count("*").alias("txns")))
print("store-day rows:", daily.count())

top5 = (clean.groupBy("store_id")
             .agg(F.round(F.sum("amount"), 2).alias("revenue"))
             .orderBy(F.desc("revenue"))
             .limit(5))
display(top5)

# COMMAND ----------

# DBTITLE 1,Task 3 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 3
# MAGIC - **`groupBy` is a wide transformation:** rows for the same store must be brought together, so Spark shuffles data across the network. Each executor first pre-aggregates its own rows (partial aggregation), so only small partial totals are shuffled.
# MAGIC - **Several aggregates in one `agg()`** compute revenue and count in a single pass instead of two jobs.
# MAGIC - **`orderBy` + `limit(5)`** lets Spark keep only the top rows per partition (a "top-N" optimization) instead of sorting everything fully.
# MAGIC - **Sanity check:** 20 stores x 31 days = 620 rows means every store sold something every day of January.
# MAGIC - `F.round` keeps the output readable; floating-point sums can otherwise show long decimals.

# COMMAND ----------

# DBTITLE 1,Task 4
# MAGIC %md
# MAGIC ### Task 4: Broadcast join with a dimension
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Join `clean` with the small `stores` DataFrame on `store_id` using `F.broadcast(stores)`
# MAGIC - [ ] Compute revenue per `region`, highest first, and display it
# MAGIC - [ ] Check that the four regional totals add up to the overall total revenue
# MAGIC
# MAGIC **Expected result:** West 25,568,570.0 first; regional sum = total = 102,124,680.0

# COMMAND ----------

# DBTITLE 1,Task 4 - Your solution
# TODO Task 4: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 4 - Answer
by_region = (clean.join(F.broadcast(stores), "store_id", "left")
                  .groupBy("region")
                  .agg(F.round(F.sum("amount"), 2).alias("revenue"))
                  .orderBy(F.desc("revenue")))
display(by_region)

region_total = by_region.agg(F.round(F.sum("revenue"), 2)).first()[0]
overall_total = clean.agg(F.round(F.sum("amount"), 2)).first()[0]
print("sum of regions:", region_total, "| overall:", overall_total)
assert region_total == overall_total, "join lost or duplicated rows"

# COMMAND ----------

# DBTITLE 1,Task 4 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 4
# MAGIC - **Broadcast join:** `stores` has 20 rows, so Spark copies it to every executor and joins locally. The 160,000-row side never has to be shuffled, which is the biggest saving in a join.
# MAGIC - **When to broadcast:** only when one side is small (typically up to tens of MB). Broadcasting a big table can run executors out of memory. Spark broadcasts small tables automatically too; the hint makes the intent explicit.
# MAGIC - **Left join from the fact side** keeps every transaction even if a store were missing from the dimension (its region would be NULL and visible in the result).
# MAGIC - **Reconciliation `assert`:** equal totals prove the join neither dropped nor duplicated transactions. Duplicate keys in a dimension are a classic cause of inflated revenue.

# COMMAND ----------

# DBTITLE 1,Task 5
# MAGIC %md
# MAGIC ### Task 5: Window function
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Compute revenue per `store_id` and `product_id`
# MAGIC - [ ] Rank products within each store by revenue with `Window.partitionBy("store_id").orderBy(desc("revenue"))` and `row_number()`
# MAGIC - [ ] Keep the top 3 per store and display store 1
# MAGIC - [ ] Print the total number of rows kept
# MAGIC
# MAGIC **Expected result:** 60 rows (3 x 20 stores); store 1: products 50, 46, 48

# COMMAND ----------

# DBTITLE 1,Task 5 - Your solution
# TODO Task 5: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 5 - Answer
product_rev = (clean.groupBy("store_id", "product_id")
                    .agg(F.round(F.sum("amount"), 2).alias("revenue")))

by_store = Window.partitionBy("store_id").orderBy(F.desc("revenue"), "product_id")
top3 = (product_rev.withColumn("rank", F.row_number().over(by_store))
                   .filter(F.col("rank") <= 3))

print("rows kept:", top3.count())
display(top3.filter("store_id = 1").orderBy("rank"))

# COMMAND ----------

# DBTITLE 1,Task 5 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 5
# MAGIC - **Aggregate first, then rank:** ranking 1,000 store-product totals is far cheaper than applying a window to 160,000 transactions.
# MAGIC - **`partitionBy("store_id")`** restarts the ranking in every store; it is the PySpark equivalent of `PARTITION BY` in SQL (M02).
# MAGIC - **`row_number()` gives exactly 3 rows per store.** `rank()` or `dense_rank()` would return more than 3 when products tie on revenue, which may or may not be what the business wants. Ask!
# MAGIC - **Tie-breaker `product_id`** in the order makes the result deterministic: the same input always gives the same top 3.
# MAGIC - `groupBy` + `max` cannot answer "which products", because it loses the other columns; the window keeps whole rows.

# COMMAND ----------

# DBTITLE 1,Task 6
# MAGIC %md
# MAGIC ### Task 6: Partitioning and partitioned output
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Repartition `clean` into 8 partitions by `store_id` and count rows per partition with `F.spark_partition_id()`
# MAGIC - [ ] Join the regions, then write the data as Parquet partitioned by `region` to `f"{BASE}/by_region"`
# MAGIC - [ ] List the output folders
# MAGIC - [ ] Read back only `region = 'West'` and count its rows
# MAGIC
# MAGIC **Expected result:** rows spread unevenly over the 8 partitions (with only 20 store keys, one partition may even be empty); 4 folders `region=East`, `region=North`, `region=South`, `region=West`; 40,111 West rows

# COMMAND ----------

# DBTITLE 1,Task 6 - Your solution
# TODO Task 6: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 6 - Answer
# 1. In-memory partitions: how the work is split across tasks
parts = clean.repartition(8, "store_id")
display(parts.groupBy(F.spark_partition_id().alias("partition")).count().orderBy("partition"))

# 2. On-disk partitions: folders by a column that queries filter on
with_region = clean.join(F.broadcast(stores), "store_id")
(with_region.write.mode("overwrite")
    .partitionBy("region")
    .parquet(f"{BASE}/by_region"))
display(dbutils.fs.ls(f"{BASE}/by_region"))

# 3. Partition pruning: only the West folder is read
west = spark.read.parquet(f"{BASE}/by_region").filter(F.col("region") == "West")
print("West rows:", west.count())

# COMMAND ----------

# DBTITLE 1,Task 6 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 6
# MAGIC - **Two different meanings of "partition":** in-memory partitions decide how many tasks run in parallel; on-disk partitions are folders that let queries skip data.
# MAGIC - **`repartition(8, "store_id")`** hash-distributes rows so all rows of a store land in the same partition (useful before per-store work). It costs a shuffle, so use it on purpose. `coalesce(n)` reduces partitions without a full shuffle.
# MAGIC - **`spark_partition_id()`** shows whether data is balanced. With 20 stores hashed into 8 partitions some partitions hold more stores than others: that imbalance is called **skew**.
# MAGIC - **`partitionBy("region")`** creates one folder per value. A filter on `region` reads only that folder (**partition pruning**), visible as fewer files scanned.
# MAGIC - **Choose low-cardinality partition columns** that queries filter on (region, date). Partitioning by `txn_id` would create 160,000 tiny folders and make everything slower. For Delta tables, liquid clustering is the modern alternative.