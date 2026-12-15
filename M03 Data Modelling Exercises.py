# Databricks notebook source
# MAGIC %md
# MAGIC # M03 Exercises: Data Modelling and Database Design
# MAGIC
# MAGIC Six tasks that turn a flat sales extract into a star schema: grain, dimensions with surrogate keys, a date dimension, a fact table, a star query and SCD Type 2. Each task has a To Do list, a cell for your solution, the answer, and a justification.

# COMMAND ----------

# DBTITLE 1,How to use and To Do task list
# MAGIC %md
# MAGIC ## How to use this notebook
# MAGIC 1. Run the **Setup** cell once. It creates `ex03_sales_flat` (a denormalized extract from the shop system) and `ex03_customer_changes`.
# MAGIC 2. Do the tasks in order: later tasks use the tables built by earlier answers.
# MAGIC 3. Write your solution first, then run the **Answer** and read the **Justification**.
# MAGIC
# MAGIC Refresher: [M03 Data Modelling Beginner Guide](/#notebook/393711466382227), [M03 lab](/#notebook/393711466382187).
# MAGIC
# MAGIC ## To Do task list
# MAGIC - [ ] Task 1: Declare the grain and classify columns (fact vs dimension)
# MAGIC - [ ] Task 2: Build the customer dimension with a surrogate key
# MAGIC - [ ] Task 3: Build the product and date dimensions
# MAGIC - [ ] Task 4: Build the fact table and reconcile it with the source
# MAGIC - [ ] Task 5: Query the star schema (revenue by quarter and category)
# MAGIC - [ ] Task 6: Track a customer move with SCD Type 2

# COMMAND ----------

# DBTITLE 1,Setup
# MAGIC %sql
# MAGIC -- Setup: one flat extract, one row per product per order
# MAGIC USE CATALOG lakemeter_catalog;
# MAGIC USE SCHEMA data_ai_labs;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ex03_sales_flat (
# MAGIC   order_id INT, order_date DATE,
# MAGIC   customer_id STRING, customer_name STRING, customer_city STRING,
# MAGIC   product_id STRING, product_name STRING, category STRING,
# MAGIC   qty INT, unit_price DECIMAL(10,2));
# MAGIC
# MAGIC INSERT INTO ex03_sales_flat VALUES
# MAGIC   (1, DATE'2026-01-05', 'C1', 'Asha',  'Pune',   'P1', 'Phone', 'Electronics', 1, 15000),
# MAGIC   (1, DATE'2026-01-05', 'C1', 'Asha',  'Pune',   'P2', 'Shirt', 'Apparel',     2, 1500),
# MAGIC   (2, DATE'2026-02-11', 'C2', 'Ravi',  'Delhi',  'P3', 'Mixer', 'Home',        1, 4500),
# MAGIC   (3, DATE'2026-03-15', 'C3', 'Meera', 'Mumbai', 'P2', 'Shirt', 'Apparel',     3, 1500),
# MAGIC   (4, DATE'2026-04-02', 'C1', 'Asha',  'Pune',   'P3', 'Mixer', 'Home',        1, 4500),
# MAGIC   (5, DATE'2026-05-20', 'C2', 'Ravi',  'Delhi',  'P1', 'Phone', 'Electronics', 1, 15000),
# MAGIC   (6, DATE'2026-06-08', 'C3', 'Meera', 'Mumbai', 'P1', 'Phone', 'Electronics', 1, 15000),
# MAGIC   (6, DATE'2026-06-08', 'C3', 'Meera', 'Mumbai', 'P3', 'Mixer', 'Home',        2, 4500);
# MAGIC
# MAGIC -- A change arriving from the CRM: Ravi moves to Bengaluru on 1 July 2026
# MAGIC CREATE OR REPLACE TABLE ex03_customer_changes (customer_id STRING, customer_name STRING, customer_city STRING, change_date DATE);
# MAGIC INSERT INTO ex03_customer_changes VALUES ('C2', 'Ravi', 'Bengaluru', DATE'2026-07-01');
# MAGIC
# MAGIC SELECT * FROM ex03_sales_flat ORDER BY order_id, product_id;

# COMMAND ----------

# DBTITLE 1,Task 1
# MAGIC %md
# MAGIC ### Task 1: Declare the grain and classify columns
# MAGIC Before building anything, decide what one fact row means and which columns are measures or descriptions.
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Write down the grain of `ex03_sales_flat` in one sentence
# MAGIC - [ ] Classify every column as a **measure**, a **dimension attribute** (customer, product, date) or a **degenerate dimension**
# MAGIC - [ ] Prove the grain with a query: no `(order_id, product_id)` combination may appear more than once
# MAGIC
# MAGIC **Expected result:** the grain query returns 0 rows

# COMMAND ----------

# DBTITLE 1,Task 1 - Your solution
# MAGIC %sql
# MAGIC -- TODO Task 1: write your grain and column classification as comments, then the proof query
# MAGIC -- Grain: ...
# MAGIC -- Measures: ...
# MAGIC -- Dimension attributes: ...
# MAGIC SELECT 'write your query here' AS todo

# COMMAND ----------

# DBTITLE 1,Task 1 - Answer
# MAGIC %sql
# MAGIC -- Grain: one row per product per order (an order line)
# MAGIC -- Measures: qty, unit_price (sales_amount = qty * unit_price will be derived)
# MAGIC -- Customer attributes: customer_id, customer_name, customer_city
# MAGIC -- Product attributes: product_id, product_name, category
# MAGIC -- Date attribute: order_date
# MAGIC -- Degenerate dimension: order_id (an identifier kept on the fact, no table of its own)
# MAGIC SELECT order_id, product_id, COUNT(*) AS rows_per_key
# MAGIC FROM ex03_sales_flat
# MAGIC GROUP BY order_id, product_id
# MAGIC HAVING COUNT(*) > 1

# COMMAND ----------

# DBTITLE 1,Task 1 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 1
# MAGIC - **Grain first:** every later decision (which keys the fact holds, which measures can be summed) depends on what one row represents. Mixing grains, for example order totals and order lines in one table, causes double counting.
# MAGIC - **Order line, not order:** orders 1 and 6 each have two products, so "one row per order" would be wrong.
# MAGIC - **Measures are numeric and additive:** `qty` and `sales_amount` can be summed across any dimension. `unit_price` is stored but should not be summed (it is non-additive).
# MAGIC - **`order_id` is a degenerate dimension:** useful for grouping lines into an order, but it has no descriptive attributes worth a separate table.
# MAGIC - **The `HAVING COUNT(*) > 1` proof** returning 0 rows confirms `(order_id, product_id)` is unique, so the declared grain matches the data.

# COMMAND ----------

# DBTITLE 1,Task 2
# MAGIC %md
# MAGIC ### Task 2: Customer dimension with a surrogate key
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Create `ex03_dim_customer` with one row per customer
# MAGIC - [ ] Add a surrogate key `customer_sk` (an integer generated by the warehouse) using `ROW_NUMBER()`
# MAGIC - [ ] Keep the business key `customer_id` plus `customer_name` and `customer_city`
# MAGIC - [ ] Show the table
# MAGIC
# MAGIC **Expected result:** 3 rows, `customer_sk` 1 to 3 for C1, C2, C3

# COMMAND ----------

# DBTITLE 1,Task 2 - Your solution
# MAGIC %sql
# MAGIC -- TODO Task 2: replace this placeholder with your statements
# MAGIC SELECT 'write your query here' AS todo

# COMMAND ----------

# DBTITLE 1,Task 2 - Answer
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ex03_dim_customer AS
# MAGIC SELECT ROW_NUMBER() OVER (ORDER BY customer_id) AS customer_sk,
# MAGIC        customer_id, customer_name, customer_city
# MAGIC FROM (SELECT DISTINCT customer_id, customer_name, customer_city FROM ex03_sales_flat);
# MAGIC
# MAGIC SELECT * FROM ex03_dim_customer ORDER BY customer_sk;

# COMMAND ----------

# DBTITLE 1,Task 2 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 2
# MAGIC - **`DISTINCT` first:** the flat extract repeats each customer on every order line; a dimension must hold each customer once.
# MAGIC - **Surrogate key (`customer_sk`):** a meaningless integer owned by the warehouse. It protects the model if the source system reuses or changes its IDs, makes joins on small integers fast, and is required for SCD Type 2 (Task 6), where one customer gets several rows.
# MAGIC - **Keep the business key (`customer_id`)** so new source data can be matched to the right dimension row.
# MAGIC - **`ROW_NUMBER() OVER (ORDER BY customer_id)`** gives deterministic keys for this exercise. In production you would typically use an `IDENTITY` column so new rows get new keys without renumbering old ones.

# COMMAND ----------

# DBTITLE 1,Task 3
# MAGIC %md
# MAGIC ### Task 3: Product and date dimensions
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Create `ex03_dim_product` (`product_sk`, `product_id`, `product_name`, `category`) the same way as Task 2
# MAGIC - [ ] Create `ex03_dim_date` with one row per day of 2026 using `sequence()` and `explode()`
# MAGIC - [ ] Date columns: `date_key` (integer `yyyyMMdd`), `full_date`, `year`, `quarter`, `month`, `month_name`, `day_name`
# MAGIC - [ ] Show the row count of both tables
# MAGIC
# MAGIC **Expected result:** 3 products and 365 dates

# COMMAND ----------

# DBTITLE 1,Task 3 - Your solution
# MAGIC %sql
# MAGIC -- TODO Task 3: replace this placeholder with your statements
# MAGIC SELECT 'write your query here' AS todo

# COMMAND ----------

# DBTITLE 1,Task 3 - Answer
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ex03_dim_product AS
# MAGIC SELECT ROW_NUMBER() OVER (ORDER BY product_id) AS product_sk,
# MAGIC        product_id, product_name, category
# MAGIC FROM (SELECT DISTINCT product_id, product_name, category FROM ex03_sales_flat);
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ex03_dim_date AS
# MAGIC SELECT CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key,
# MAGIC        d                                      AS full_date,
# MAGIC        year(d)                                AS year,
# MAGIC        quarter(d)                             AS quarter,
# MAGIC        month(d)                               AS month,
# MAGIC        date_format(d, 'MMMM')                 AS month_name,
# MAGIC        date_format(d, 'EEEE')                 AS day_name
# MAGIC FROM (SELECT explode(sequence(DATE'2026-01-01', DATE'2026-12-31', INTERVAL 1 DAY)) AS d);
# MAGIC
# MAGIC SELECT 'ex03_dim_product' AS table_name, COUNT(*) AS rows FROM ex03_dim_product
# MAGIC UNION ALL
# MAGIC SELECT 'ex03_dim_date', COUNT(*) FROM ex03_dim_date;

# COMMAND ----------

# DBTITLE 1,Task 3 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 3
# MAGIC - **The product dimension follows the same pattern** as customers: distinct business entities plus a surrogate key.
# MAGIC - **The date dimension is generated, not extracted:** it must contain *every* day, including days with no sales, so reports can show zero-sales days and calendars are complete.
# MAGIC - **`date_key` as `yyyyMMdd` integer** (for example 20260105) is readable, sorts correctly, and joins quickly.
# MAGIC - **Pre-computed attributes** (quarter, month name, weekday) let analysts group by them without repeating date functions in every query, and keep business calendars (such as fiscal quarters) defined in one place.
# MAGIC - 2026 is not a leap year, hence 365 rows.

# COMMAND ----------

# DBTITLE 1,Task 4
# MAGIC %md
# MAGIC ### Task 4: Fact table and reconciliation
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Create `ex03_fact_sales` with `date_key`, `customer_sk`, `product_sk`, `order_id`, `qty`, `unit_price`, `sales_amount`
# MAGIC - [ ] Look up the surrogate keys by joining the flat extract to the dimensions on business keys
# MAGIC - [ ] Reconcile: compare row count and total amount of the source and the fact table
# MAGIC
# MAGIC **Expected result:** 8 rows and 70,500 on both sides

# COMMAND ----------

# DBTITLE 1,Task 4 - Your solution
# MAGIC %sql
# MAGIC -- TODO Task 4: replace this placeholder with your statements
# MAGIC SELECT 'write your query here' AS todo

# COMMAND ----------

# DBTITLE 1,Task 4 - Answer
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ex03_fact_sales AS
# MAGIC SELECT CAST(date_format(f.order_date, 'yyyyMMdd') AS INT) AS date_key,
# MAGIC        c.customer_sk,
# MAGIC        p.product_sk,
# MAGIC        f.order_id,
# MAGIC        f.qty,
# MAGIC        f.unit_price,
# MAGIC        f.qty * f.unit_price AS sales_amount
# MAGIC FROM ex03_sales_flat f
# MAGIC JOIN ex03_dim_customer c ON f.customer_id = c.customer_id
# MAGIC JOIN ex03_dim_product  p ON f.product_id  = p.product_id;
# MAGIC
# MAGIC SELECT (SELECT COUNT(*) FROM ex03_sales_flat)              AS source_rows,
# MAGIC        (SELECT COUNT(*) FROM ex03_fact_sales)              AS fact_rows,
# MAGIC        (SELECT SUM(qty * unit_price) FROM ex03_sales_flat) AS source_amount,
# MAGIC        (SELECT SUM(sales_amount) FROM ex03_fact_sales)     AS fact_amount;

# COMMAND ----------

# DBTITLE 1,Task 4 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 4
# MAGIC - **The fact table stores keys and numbers only:** descriptive text (names, cities, categories) lives once in the dimensions, which keeps the fact table narrow even with billions of rows.
# MAGIC - **Surrogate key lookup** by business key is the standard fact-loading step.
# MAGIC - **`sales_amount` is stored pre-computed** so every report uses the same definition of revenue.
# MAGIC - **Reconciliation is essential:** an `INNER JOIN` silently drops rows whose customer or product is missing from a dimension. Equal counts (8 = 8) and totals (70,500 = 70,500) prove nothing was lost or duplicated. In production, unknown members are usually mapped to a special "Unknown" dimension row instead of being dropped.

# COMMAND ----------

# DBTITLE 1,Task 5
# MAGIC %md
# MAGIC ### Task 5: Query the star schema
# MAGIC The business asks: revenue by quarter and product category.
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Join `ex03_fact_sales` to `ex03_dim_date` and `ex03_dim_product`
# MAGIC - [ ] Group by `year`, `quarter` and `category` and sum `sales_amount`
# MAGIC - [ ] Sort by year, quarter and category
# MAGIC
# MAGIC **Expected result:** Q1: Apparel 7,500, Electronics 15,000, Home 4,500. Q2: Electronics 30,000, Home 13,500

# COMMAND ----------

# DBTITLE 1,Task 5 - Your solution
# MAGIC %sql
# MAGIC -- TODO Task 5: replace this placeholder with your query
# MAGIC SELECT 'write your query here' AS todo

# COMMAND ----------

# DBTITLE 1,Task 5 - Answer
# MAGIC %sql
# MAGIC SELECT d.year, d.quarter, p.category,
# MAGIC        SUM(f.sales_amount) AS revenue
# MAGIC FROM ex03_fact_sales f
# MAGIC JOIN ex03_dim_date    d ON f.date_key   = d.date_key
# MAGIC JOIN ex03_dim_product p ON f.product_sk = p.product_sk
# MAGIC GROUP BY d.year, d.quarter, p.category
# MAGIC ORDER BY d.year, d.quarter, p.category

# COMMAND ----------

# DBTITLE 1,Task 5 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 5
# MAGIC - **Every dimension is one join away from the fact:** that is the defining property of a star schema and why BI queries stay simple and fast.
# MAGIC - **Filter and group by dimension attributes, aggregate fact measures:** quarter comes from `dim_date`, category from `dim_product`, revenue from the fact.
# MAGIC - **No date functions in the query:** `quarter` was pre-computed in the date dimension, so every report uses the same calendar logic.
# MAGIC - **Check:** the five rows add up to 70,500, matching the reconciliation in Task 4. Q1 Apparel is 3,000 (order 1) + 4,500 (order 3).

# COMMAND ----------

# DBTITLE 1,Task 6
# MAGIC %md
# MAGIC ### Task 6: SCD Type 2
# MAGIC Ravi (C2) moves from Delhi to Bengaluru on 2026-07-01 (`ex03_customer_changes`). Old sales must stay in Delhi; new sales must go to Bengaluru.
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Create `ex03_dim_customer_scd2` from `ex03_dim_customer` with `effective_from` (2026-01-01), `effective_to` (NULL) and `is_current` (true)
# MAGIC - [ ] Expire the current row of customers whose city changed: set `effective_to` to the day before the change and `is_current = false`
# MAGIC - [ ] Insert a new current row with a new surrogate key, the new city and `effective_from` = change date
# MAGIC - [ ] Show the dimension ordered by `customer_id` and `effective_from`
# MAGIC
# MAGIC **Expected result:** 4 rows; C2 has an expired Delhi row ending 2026-06-30 and a current Bengaluru row with `customer_sk` 4

# COMMAND ----------

# DBTITLE 1,Task 6 - Your solution
# MAGIC %sql
# MAGIC -- TODO Task 6: replace this placeholder with your statements
# MAGIC SELECT 'write your query here' AS todo

# COMMAND ----------

# DBTITLE 1,Task 6 - Answer
# MAGIC %sql
# MAGIC -- 1. Start the history table (rerunnable)
# MAGIC CREATE OR REPLACE TABLE ex03_dim_customer_scd2 AS
# MAGIC SELECT customer_sk, customer_id, customer_name, customer_city,
# MAGIC        DATE'2026-01-01'   AS effective_from,
# MAGIC        CAST(NULL AS DATE) AS effective_to,
# MAGIC        true               AS is_current
# MAGIC FROM ex03_dim_customer;
# MAGIC
# MAGIC -- 2. Expire the current row when the tracked attribute changed
# MAGIC MERGE INTO ex03_dim_customer_scd2 t
# MAGIC USING ex03_customer_changes s
# MAGIC   ON t.customer_id = s.customer_id AND t.is_current
# MAGIC WHEN MATCHED AND t.customer_city <> s.customer_city THEN
# MAGIC   UPDATE SET effective_to = date_sub(s.change_date, 1), is_current = false;
# MAGIC
# MAGIC -- 3. Insert the new version for customers that no longer have a current row
# MAGIC INSERT INTO ex03_dim_customer_scd2
# MAGIC SELECT (SELECT MAX(customer_sk) FROM ex03_dim_customer_scd2)
# MAGIC          + ROW_NUMBER() OVER (ORDER BY s.customer_id) AS customer_sk,
# MAGIC        s.customer_id, s.customer_name, s.customer_city,
# MAGIC        s.change_date, CAST(NULL AS DATE), true
# MAGIC FROM ex03_customer_changes s
# MAGIC LEFT JOIN ex03_dim_customer_scd2 t
# MAGIC   ON t.customer_id = s.customer_id AND t.is_current
# MAGIC WHERE t.customer_id IS NULL;
# MAGIC
# MAGIC SELECT * FROM ex03_dim_customer_scd2 ORDER BY customer_id, effective_from;

# COMMAND ----------

# DBTITLE 1,Task 6 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 6
# MAGIC - **Type 2 keeps history by adding a row** instead of overwriting (Type 1, as in the M02 MERGE exercise). Sales from February and May stay linked to `customer_sk` 2 (Delhi); new sales from July get `customer_sk` 4 (Bengaluru).
# MAGIC - **Two steps, in this order:** expire first, then insert rows for customers that no longer have a current version. The `LEFT JOIN ... WHERE t.customer_id IS NULL` makes the insert pick up exactly the changed (or brand-new) customers.
# MAGIC - **`effective_to` = change date minus one day** keeps the validity periods back-to-back without overlap, so "which city was Ravi in on date X?" has exactly one answer.
# MAGIC - **`is_current`** makes "latest version" queries and fact loading simple (`WHERE is_current`).
# MAGIC - **New surrogate key (4):** the same business key `C2` now has two surrogate keys, which is exactly why dimensions need surrogate keys.
# MAGIC - The `AND t.customer_city <> s.customer_city` condition prevents creating a new version when nothing actually changed.