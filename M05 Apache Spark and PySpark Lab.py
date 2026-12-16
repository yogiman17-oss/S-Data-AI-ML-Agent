# Databricks notebook source
# MAGIC %md
# MAGIC # M05 Lab: Apache Spark and PySpark
# MAGIC
# MAGIC Develop a distributed data processing pipeline with PySpark that processes a large retail transaction dataset (2 million rows across 50 stores and 200 products).
# MAGIC
# MAGIC **Covers:** big data and distributed computing, Spark architecture (driver, executors, cluster manager), RDDs vs DataFrames, transformations and actions, Spark SQL, joins, aggregations and window functions, partitioning and performance, and reading / writing CSV, JSON and Parquet.
# MAGIC
# MAGIC **Run order:** top to bottom. Files go to the `raw_files` volume under `m05/`; the output table is `m05_daily_store_sales` in `lakemeter_catalog.data_ai_labs`.
# MAGIC
# MAGIC **Beginner guide:** new to these topics? Read the [M05 Spark and PySpark Beginner Guide](/#notebook/393711466382222) first for explanations, diagrams and analogies.
# MAGIC
# MAGIC **Quiz:** finished the lab? Test yourself with the [M05 Spark and PySpark Quiz](/#notebook/393711466382201).

# COMMAND ----------

# DBTITLE 1,Lab configuration
dbutils.widgets.text("catalog", "lakemeter_catalog", "Catalog")
dbutils.widgets.text("schema", "data_ai_labs", "Schema")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`.raw_files")
spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")

BASE = f"/Volumes/{CATALOG}/{SCHEMA}/raw_files/m05"
print("File root:", BASE)

# COMMAND ----------

# DBTITLE 1,Step 1 concepts
# MAGIC %md
# MAGIC ## Step 1: Big data and Spark architecture
# MAGIC
# MAGIC When data no longer fits on (or is too slow for) one machine, **distributed computing** splits it into **partitions** and processes them in parallel on many machines.
# MAGIC
# MAGIC ```
# MAGIC               +-------------------+
# MAGIC               |   Driver program  |  builds the plan (DAG), schedules tasks
# MAGIC               |   (SparkSession)  |
# MAGIC               +---------+---------+
# MAGIC                         |
# MAGIC               +---------v---------+
# MAGIC               |  Cluster manager  |  allocates resources (Databricks, YARN, Kubernetes)
# MAGIC               +---------+---------+
# MAGIC           +-------------+-------------+
# MAGIC    +------v-----+ +-----v------+ +----v-------+
# MAGIC    | Executor 1 | | Executor 2 | | Executor N |  run tasks, one per partition
# MAGIC    +------------+ +------------+ +------------+
# MAGIC ```
# MAGIC
# MAGIC * A **job** is triggered by an action, split into **stages** at shuffle boundaries, and each stage runs one **task** per partition.
# MAGIC * **RDD** (Resilient Distributed Dataset) is the low-level API: untyped objects, no optimizer. **DataFrames** add a schema and the **Catalyst optimizer** plus the **Photon / Tungsten** engines, so they are almost always faster. On Databricks serverless and shared compute (Spark Connect), only the DataFrame / SQL APIs are available, which is what this lab uses.

# COMMAND ----------

# DBTITLE 1,Generate 2 million transactions
from pyspark.sql import functions as F

N = 2_000_000
START_EPOCH = 1767225600            # 2026-01-01 00:00:00 UTC


def rnd(col, salt, n):
    """Deterministic pseudo-random int in [0, n) derived from a column."""
    return F.pmod(F.hash(col, F.lit(salt)), F.lit(n))


transactions = (spark.range(N).withColumnRenamed("id", "txn_id")
    .withColumn("store_id",    (rnd("txn_id", "s", 50) + 1).cast("int"))
    .withColumn("product_id",  (rnd("txn_id", "p", 200) + 1).cast("int"))
    .withColumn("customer_id", (rnd("txn_id", "c", 20000) + 1).cast("int"))
    .withColumn("quantity",    (rnd("txn_id", "q", 5) + 1).cast("int"))
    .withColumn("txn_ts",      F.timestamp_seconds(F.lit(START_EPOCH) + rnd("txn_id", "t", 180 * 86400)))
    .withColumn("payment_type", F.element_at(F.array(*[F.lit(x) for x in ["UPI", "Card", "Cash", "Wallet"]]),
                                             (rnd("txn_id", "pay", 4) + 1).cast("int"))))

categories = ["Electronics", "Home", "Grocery", "Apparel", "Beauty"]
products = (spark.range(1, 201).withColumnRenamed("id", "product_id")
    .withColumn("product_id", F.col("product_id").cast("int"))
    .withColumn("product_name", F.concat(F.lit("Product "), F.lpad(F.col("product_id").cast("string"), 3, "0")))
    .withColumn("category", F.element_at(F.array(*[F.lit(c) for c in categories]), (rnd("product_id", "cat", 5) + 1).cast("int")))
    .withColumn("unit_price", F.round((rnd("product_id", "price", 9900) + 100).cast("double"), 2)))

cities = [("Mumbai", "West"), ("Pune", "West"), ("Delhi", "North"), ("Jaipur", "North"),
          ("Bengaluru", "South"), ("Chennai", "South"), ("Kolkata", "East")]
stores = spark.createDataFrame(
    [(i, f"Store {i:02d}", cities[i % len(cities)][0], cities[i % len(cities)][1]) for i in range(1, 51)],
    "store_id INT, store_name STRING, city STRING, region STRING")

transactions.printSchema()
print("Transactions:", transactions.count(), "| Products:", products.count(), "| Stores:", stores.count())

# COMMAND ----------

# DBTITLE 1,Step 2 overview
# MAGIC %md
# MAGIC ## Step 2: Reading and writing CSV, JSON and Parquet
# MAGIC
# MAGIC We land the raw data in three formats, as different source systems would deliver it, and compare their size. **Parquet** is columnar, compressed and stores the schema; CSV and JSON are row-based text, larger and slower to read, and need a schema to be supplied or inferred.

# COMMAND ----------

# DBTITLE 1,Write and read CSV, JSON and Parquet
products.write.mode("overwrite").option("header", True).csv(f"{BASE}/raw/products_csv")
stores.write.mode("overwrite").json(f"{BASE}/raw/stores_json")
transactions.write.mode("overwrite").parquet(f"{BASE}/raw/transactions_parquet")

# Same 200k-row sample in all three formats, to compare storage size
sample = transactions.limit(200_000)
for fmt in ["csv", "json", "parquet"]:
    sample.write.mode("overwrite").format(fmt).option("header", True).save(f"{BASE}/compare/{fmt}")


def folder_mb(path):
    return round(sum(f.size for f in dbutils.fs.ls(path)) / 1024 / 1024, 2)


for fmt in ["csv", "json", "parquet"]:
    print(f"{fmt:8s} {folder_mb(f'{BASE}/compare/{fmt}'):8.2f} MB")

# Read back: CSV with an explicit schema, JSON and Parquet carry their own types
products_df = (spark.read.option("header", True)
               .schema("product_id INT, product_name STRING, category STRING, unit_price DOUBLE")
               .csv(f"{BASE}/raw/products_csv"))
stores_df = spark.read.json(f"{BASE}/raw/stores_json")
txn_df = spark.read.parquet(f"{BASE}/raw/transactions_parquet")
print("Read back:", txn_df.count(), "transactions")

# COMMAND ----------

# DBTITLE 1,Step 3 overview
# MAGIC %md
# MAGIC ## Step 3: Transformations and actions (lazy evaluation)
# MAGIC
# MAGIC * **Transformations** (`select`, `filter`, `withColumn`, `join`, `groupBy`) only build a logical plan. They return immediately.
# MAGIC * **Actions** (`count`, `show`, `collect`, `write`, `display`) trigger a job that executes the plan.
# MAGIC * **Narrow** transformations (filter, select) work within a partition; **wide** ones (groupBy, join) need a **shuffle** across the network.

# COMMAND ----------

# DBTITLE 1,Transformations, actions and the query plan
import time

t0 = time.time()
enriched = (txn_df
    .join(products_df, "product_id")                       # wide
    .withColumn("revenue", F.round(F.col("quantity") * F.col("unit_price"), 2))
    .withColumn("txn_date", F.to_date("txn_ts"))
    .filter(F.col("payment_type") != "Cash")              # narrow
    .select("txn_id", "txn_date", "store_id", "product_id", "category", "customer_id",
            "quantity", "unit_price", "revenue", "payment_type"))
print(f"Transformations defined in {time.time() - t0:.3f}s (nothing has run yet)")

t0 = time.time()
print("Non-cash transactions:", enriched.count())            # action
print(f"Action took {time.time() - t0:.2f}s")

enriched.explain()   # physical plan chosen by the Catalyst optimizer

# COMMAND ----------

# DBTITLE 1,Step 4 overview
# MAGIC %md
# MAGIC ## Step 4: Spark SQL, joins, aggregations and window functions
# MAGIC
# MAGIC A DataFrame registered as a temporary view can be queried with SQL; both APIs compile to the same plan. Small dimension tables can be **broadcast** to every executor so that the large fact table does not have to be shuffled.

# COMMAND ----------

# DBTITLE 1,Spark SQL and aggregations
enriched.createOrReplaceTempView("m05_sales")
stores_df.createOrReplaceTempView("m05_stores")

region_sales = spark.sql("""
    SELECT s.region, m.category,
           COUNT(*)                 AS transactions,
           SUM(m.quantity)          AS units,
           ROUND(SUM(m.revenue), 2) AS revenue
    FROM m05_sales m JOIN m05_stores s ON m.store_id = s.store_id
    GROUP BY s.region, m.category
    ORDER BY s.region, revenue DESC
""")
display(region_sales)

# The same aggregation with the DataFrame API, using a broadcast join hint
region_sales_df = (enriched.join(F.broadcast(stores_df), "store_id")
    .groupBy("region", "category")
    .agg(F.count("*").alias("transactions"), F.sum("quantity").alias("units"), F.round(F.sum("revenue"), 2).alias("revenue")))
print("Rows from SQL:", region_sales.count(), "| Rows from DataFrame API:", region_sales_df.count())

# COMMAND ----------

# DBTITLE 1,Window functions
from pyspark.sql.window import Window

product_store = enriched.groupBy("store_id", "product_id", "category").agg(F.round(F.sum("revenue"), 2).alias("revenue"))

# Top 3 products per store
w_rank = Window.partitionBy("store_id").orderBy(F.desc("revenue"))
top3 = (product_store.withColumn("rank", F.dense_rank().over(w_rank))
        .filter("rank <= 3").orderBy("store_id", "rank"))
display(top3.limit(15))

# Daily revenue per store with previous day, day-over-day change and 7-day moving average
daily = enriched.groupBy("store_id", "txn_date").agg(F.round(F.sum("revenue"), 2).alias("revenue"))
w_day = Window.partitionBy("store_id").orderBy("txn_date")
daily_trend = (daily
    .withColumn("prev_day_revenue", F.lag("revenue").over(w_day))
    .withColumn("dod_change", F.round(F.col("revenue") - F.col("prev_day_revenue"), 2))
    .withColumn("ma_7d", F.round(F.avg("revenue").over(w_day.rowsBetween(-6, 0)), 2)))
display(daily_trend.filter("store_id = 1").orderBy("txn_date").limit(14))

# COMMAND ----------

# DBTITLE 1,Step 5 overview
# MAGIC %md
# MAGIC ## Step 5: Partitioning and performance optimization
# MAGIC
# MAGIC * **In-memory partitions** set the parallelism. `repartition(n, col)` does a full shuffle; `coalesce(n)` only merges partitions (no shuffle).
# MAGIC * **Storage partitioning** (`partitionBy`) writes one folder per value so that filters on that column skip files (partition pruning). Use it only for low-cardinality columns; on Delta tables, **liquid clustering** is the modern alternative.
# MAGIC * Other levers: broadcast small tables, filter and select early, avoid Python UDFs in favour of built-in functions, and let **Adaptive Query Execution (AQE)** tune shuffle partitions and skew at runtime.

# COMMAND ----------

# DBTITLE 1,Partitioning in practice
# How rows are spread over in-memory partitions
by_partition = txn_df.groupBy(F.spark_partition_id().alias("partition")).count()
print("Partitions after reading Parquet:", by_partition.count())

repart = txn_df.repartition(8, "store_id")
print("Partitions after repartition(8, 'store_id'):",
      repart.groupBy(F.spark_partition_id()).count().count())

# Storage partitioning by month enables partition pruning
(enriched.withColumn("txn_month", F.date_format("txn_date", "yyyy-MM"))
    .write.mode("overwrite").partitionBy("txn_month").parquet(f"{BASE}/curated/sales_by_month"))
print([f.name for f in dbutils.fs.ls(f"{BASE}/curated/sales_by_month") if f.name.startswith("txn_month")])

# Reading one month only touches that folder
march = spark.read.parquet(f"{BASE}/curated/sales_by_month").filter("txn_month = '2026-03'")
print("March rows:", march.count())

# COMMAND ----------

# DBTITLE 1,Step 6 overview
# MAGIC %md
# MAGIC ## Step 6: The end-to-end distributed pipeline
# MAGIC
# MAGIC Put the pieces together as one reusable function: read raw files, clean and enrich, aggregate to daily store sales, and write a Delta table.

# COMMAND ----------

# DBTITLE 1,Run the pipeline
def run_retail_pipeline(base_path, target_table):
    txns = spark.read.parquet(f"{base_path}/raw/transactions_parquet")
    prods = (spark.read.option("header", True)
             .schema("product_id INT, product_name STRING, category STRING, unit_price DOUBLE")
             .csv(f"{base_path}/raw/products_csv"))
    strs = spark.read.json(f"{base_path}/raw/stores_json")

    daily_sales = (txns
        .filter((F.col("quantity") > 0) & F.col("txn_ts").isNotNull())
        .join(F.broadcast(prods), "product_id")
        .join(F.broadcast(strs), "store_id")
        .withColumn("txn_date", F.to_date("txn_ts"))
        .withColumn("revenue", F.col("quantity") * F.col("unit_price"))
        .groupBy("txn_date", "store_id", "store_name", "city", "region", "category")
        .agg(F.count("*").alias("transactions"),
             F.countDistinct("customer_id").alias("customers"),
             F.sum("quantity").alias("units"),
             F.round(F.sum("revenue"), 2).alias("revenue")))

    daily_sales.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target_table)
    return spark.table(target_table)


result = run_retail_pipeline(BASE, "m05_daily_store_sales")
print("Rows in m05_daily_store_sales:", result.count())

# Reconciliation: total units in the output must equal total units in the source
src_units = spark.read.parquet(f"{BASE}/raw/transactions_parquet").agg(F.sum("quantity")).first()[0]
out_units = result.agg(F.sum("units")).first()[0]
print(f"Source units: {src_units:,} | Output units: {out_units:,} | Match: {src_units == out_units}")
display(result.groupBy("region").agg(F.round(F.sum("revenue"), 2).alias("revenue")).orderBy(F.desc("revenue")))

# COMMAND ----------

# DBTITLE 1,Exercises
# MAGIC %md
# MAGIC ## Exercises
# MAGIC
# MAGIC 1. Compute revenue share by `payment_type` per region with the DataFrame API, then with Spark SQL, and confirm the results match.
# MAGIC 2. Find the 10 customers with the highest total spend and the number of distinct stores they visited.
# MAGIC 3. Use `LEAD` to compute, for each customer, the number of days until their next transaction; report the average per region.
# MAGIC 4. Write `m05_daily_store_sales` as JSON and as Parquet and compare the size and read time.
# MAGIC 5. Compare `enriched.explain()` with and without `F.broadcast(...)` on the stores join. What changes in the plan?
# MAGIC 6. Stretch: add hourly sales by store and identify each store's peak hour.