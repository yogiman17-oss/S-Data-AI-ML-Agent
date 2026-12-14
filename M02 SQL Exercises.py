# Databricks notebook source
# MAGIC %md
# MAGIC # M02 Exercises: SQL for Data Engineering
# MAGIC
# MAGIC Six SQL tasks on a small retail model: filtering, aggregation, joins, CTEs, window functions and MERGE. Each task has a To Do list, a cell for your query, the answer, and a justification.

# COMMAND ----------

# DBTITLE 1,How to use and To Do task list
# MAGIC %md
# MAGIC ## How to use this notebook
# MAGIC 1. Run the **Setup** cell once. It creates small `ex02_` tables in `lakemeter_catalog.data_ai_labs`.
# MAGIC 2. For each task, read the **To Do** list and write your query in the **Your solution** cell (replace the placeholder `SELECT`).
# MAGIC 3. Then run the **Answer** cell and read the **Justification**.
# MAGIC
# MAGIC Tables: `ex02_customers`, `ex02_products`, `ex02_orders`, `ex02_order_items`, `ex02_customer_updates`. Revenue of an order line = `qty * unit_price`.
# MAGIC
# MAGIC Refresher: [M02 SQL Beginner Guide](/#notebook/393711466382225), [M02 lab](/#notebook/393711466382188).
# MAGIC
# MAGIC ## To Do task list
# MAGIC - [ ] Task 1: Filtering and sorting (delivered orders in Q1 2026)
# MAGIC - [ ] Task 2: Aggregation with GROUP BY and HAVING (revenue per category)
# MAGIC - [ ] Task 3: Joins for data reconciliation (FULL OUTER JOIN)
# MAGIC - [ ] Task 4: CTEs and ROW_NUMBER (top customer per city)
# MAGIC - [ ] Task 5: Window function LAG (month-over-month revenue)
# MAGIC - [ ] Task 6: DML with MERGE (upsert customer changes)

# COMMAND ----------

# DBTITLE 1,Setup
# MAGIC %sql
# MAGIC -- Setup: small retail model used by every task
# MAGIC USE CATALOG lakemeter_catalog;
# MAGIC USE SCHEMA data_ai_labs;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ex02_customers (customer_id INT, name STRING, city STRING, segment STRING, signup_date DATE);
# MAGIC INSERT INTO ex02_customers VALUES
# MAGIC   (1, 'Asha',  'Pune',    'Retail', DATE'2025-11-02'),
# MAGIC   (2, 'Ravi',  'Delhi',   'Online', DATE'2025-12-15'),
# MAGIC   (3, 'Meera', 'Mumbai',  'Retail', DATE'2026-01-20'),
# MAGIC   (4, 'John',  'Pune',    'Online', DATE'2026-02-05'),
# MAGIC   (5, 'Sara',  'Delhi',   'Retail', DATE'2026-03-11'),
# MAGIC   (6, 'Imran', 'Chennai', 'Online', DATE'2026-04-01');
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ex02_products (product_id INT, name STRING, category STRING, price DECIMAL(10,2));
# MAGIC INSERT INTO ex02_products VALUES
# MAGIC   (101, 'Phone', 'Electronics', 15000), (102, 'Charger', 'Electronics', 1000),
# MAGIC   (103, 'Shirt', 'Apparel', 1500), (104, 'Shoes', 'Apparel', 3000), (105, 'Mixer', 'Home', 4500);
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ex02_orders (order_id INT, customer_id INT, order_date DATE, status STRING);
# MAGIC INSERT INTO ex02_orders VALUES
# MAGIC   (1001, 1, DATE'2026-01-05', 'DELIVERED'), (1002, 2, DATE'2026-01-18', 'DELIVERED'),
# MAGIC   (1003, 1, DATE'2026-02-10', 'CANCELLED'), (1004, 3, DATE'2026-02-14', 'DELIVERED'),
# MAGIC   (1005, 4, DATE'2026-03-02', 'SHIPPED'),   (1006, 5, DATE'2026-03-20', 'DELIVERED'),
# MAGIC   (1007, 2, DATE'2026-04-08', 'DELIVERED'), (1008, 3, DATE'2026-04-22', 'DELIVERED'),
# MAGIC   (1009, 99, DATE'2026-04-25', 'DELIVERED');
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ex02_order_items (order_id INT, product_id INT, qty INT, unit_price DECIMAL(10,2));
# MAGIC INSERT INTO ex02_order_items VALUES
# MAGIC   (1001, 101, 1, 15000), (1001, 102, 2, 1000), (1002, 103, 3, 1500), (1003, 104, 1, 3000),
# MAGIC   (1004, 105, 1, 4500), (1004, 102, 1, 1000), (1005, 104, 2, 3000), (1006, 101, 1, 15000),
# MAGIC   (1007, 103, 2, 1500), (1007, 104, 1, 3000), (1008, 105, 2, 4500), (1009, 102, 1, 1000);
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ex02_customer_updates (customer_id INT, name STRING, city STRING, segment STRING, signup_date DATE);
# MAGIC INSERT INTO ex02_customer_updates VALUES
# MAGIC   (2, 'Ravi',  'Mumbai', 'Online', DATE'2025-12-15'),
# MAGIC   (7, 'Kiran', 'Pune',   'Retail', DATE'2026-05-01');
# MAGIC
# MAGIC SELECT 'ex02_customers' AS table_name, COUNT(*) AS rows FROM ex02_customers
# MAGIC UNION ALL SELECT 'ex02_orders', COUNT(*) FROM ex02_orders
# MAGIC UNION ALL SELECT 'ex02_order_items', COUNT(*) FROM ex02_order_items;

# COMMAND ----------

# DBTITLE 1,Task 1
# MAGIC %md
# MAGIC ### Task 1: Filtering and sorting
# MAGIC The finance team wants every delivered order from the first quarter of 2026.
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Select `order_id`, `customer_id`, `order_date` from `ex02_orders`
# MAGIC - [ ] Keep only `status = 'DELIVERED'`
# MAGIC - [ ] Keep only orders from 1 January to 31 March 2026
# MAGIC - [ ] Sort by `order_date`, oldest first
# MAGIC
# MAGIC **Expected result:** 4 rows: orders 1001, 1002, 1004, 1006

# COMMAND ----------

# DBTITLE 1,Task 1 - Your solution
# MAGIC %sql
# MAGIC -- TODO Task 1: replace this placeholder with your query
# MAGIC SELECT 'write your query here' AS todo

# COMMAND ----------

# DBTITLE 1,Task 1 - Answer
# MAGIC %sql
# MAGIC SELECT order_id, customer_id, order_date
# MAGIC FROM ex02_orders
# MAGIC WHERE status = 'DELIVERED'
# MAGIC   AND order_date >= DATE'2026-01-01'
# MAGIC   AND order_date <  DATE'2026-04-01'
# MAGIC ORDER BY order_date

# COMMAND ----------

# DBTITLE 1,Task 1 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 1
# MAGIC - **Half-open date range (`>= start AND < next start`)** is the safest way to filter a period. It also works if the column is a timestamp, where `BETWEEN '2026-01-01' AND '2026-03-31'` would miss everything after midnight on 31 March.
# MAGIC - **Exact status value:** statuses are uppercase in this data; `'delivered'` would return zero rows without any error.
# MAGIC - **Shipped (1005) and cancelled (1003) orders are excluded** because the requirement is delivered orders only.
# MAGIC - **`ORDER BY` is needed** for a guaranteed order; without it SQL may return rows in any order.

# COMMAND ----------

# DBTITLE 1,Task 2
# MAGIC %md
# MAGIC ### Task 2: Aggregation with GROUP BY and HAVING
# MAGIC Which product categories earned more than 12,000 from delivered orders?
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Join `ex02_order_items` to `ex02_orders` and `ex02_products`
# MAGIC - [ ] Keep only delivered orders
# MAGIC - [ ] Compute `revenue = SUM(qty * unit_price)` per `category`
# MAGIC - [ ] Keep only categories with revenue above 12,000 and sort highest first
# MAGIC
# MAGIC **Expected result:** Electronics 34,000 and Home 13,500 (Apparel, 10,500, is filtered out)

# COMMAND ----------

# DBTITLE 1,Task 2 - Your solution
# MAGIC %sql
# MAGIC -- TODO Task 2: replace this placeholder with your query
# MAGIC SELECT 'write your query here' AS todo

# COMMAND ----------

# DBTITLE 1,Task 2 - Answer
# MAGIC %sql
# MAGIC SELECT p.category,
# MAGIC        SUM(oi.qty * oi.unit_price) AS revenue
# MAGIC FROM ex02_order_items oi
# MAGIC JOIN ex02_orders   o ON oi.order_id   = o.order_id
# MAGIC JOIN ex02_products p ON oi.product_id = p.product_id
# MAGIC WHERE o.status = 'DELIVERED'                    -- row filter, before grouping
# MAGIC GROUP BY p.category
# MAGIC HAVING SUM(oi.qty * oi.unit_price) > 12000      -- group filter, after grouping
# MAGIC ORDER BY revenue DESC

# COMMAND ----------

# DBTITLE 1,Task 2 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 2
# MAGIC - **Revenue comes from `order_items`, not `products.price`:** the price paid on the order line is the fact; catalogue prices can change later.
# MAGIC - **`WHERE` vs `HAVING`:** `WHERE` removes non-delivered rows *before* grouping; `HAVING` removes categories *after* their totals are known. An aggregate such as `SUM(...)` cannot be used in `WHERE` because groups do not exist yet.
# MAGIC - **Check the numbers:** Electronics = 15,000 + 2,000 + 1,000 + 15,000 + 1,000 = 34,000; Home = 4,500 + 9,000 = 13,500; Apparel = 10,500 is below the threshold.
# MAGIC - Note: order 1009 (customer 99) is included because this question is about products, not customers.

# COMMAND ----------

# DBTITLE 1,Task 3
# MAGIC %md
# MAGIC ### Task 3: Joins for data reconciliation
# MAGIC Data quality check: find customers who never ordered **and** orders whose customer does not exist, in one query.
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] `FULL OUTER JOIN` `ex02_customers` and `ex02_orders` on `customer_id`
# MAGIC - [ ] Keep only rows where one side is missing
# MAGIC - [ ] Return `customer_id`, customer `name`, `order_id` and an `issue` column: `'customer without orders'` or `'order without customer'`
# MAGIC
# MAGIC **Expected result:** 2 rows: Imran (customer 6) without orders, and order 1009 for unknown customer 99

# COMMAND ----------

# DBTITLE 1,Task 3 - Your solution
# MAGIC %sql
# MAGIC -- TODO Task 3: replace this placeholder with your query
# MAGIC SELECT 'write your query here' AS todo

# COMMAND ----------

# DBTITLE 1,Task 3 - Answer
# MAGIC %sql
# MAGIC SELECT COALESCE(c.customer_id, o.customer_id) AS customer_id,
# MAGIC        c.name,
# MAGIC        o.order_id,
# MAGIC        CASE WHEN o.order_id IS NULL THEN 'customer without orders'
# MAGIC             ELSE 'order without customer' END   AS issue
# MAGIC FROM ex02_customers c
# MAGIC FULL OUTER JOIN ex02_orders o
# MAGIC   ON c.customer_id = o.customer_id
# MAGIC WHERE c.customer_id IS NULL OR o.order_id IS NULL
# MAGIC ORDER BY customer_id

# COMMAND ----------

# DBTITLE 1,Task 3 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 3
# MAGIC - **`FULL OUTER JOIN`** keeps unmatched rows from *both* tables, so both problems show up in one pass. A `LEFT JOIN` would only find customers without orders; a `RIGHT JOIN` only orphan orders.
# MAGIC - **`IS NULL` on the other side** is how you detect "no match". Never write `= NULL`; it is never true.
# MAGIC - **`COALESCE`** shows the key from whichever side exists, so the orphan order still shows customer 99.
# MAGIC - **Why it matters:** an `INNER JOIN` report would silently drop order 1009 and its revenue. Reconciliation queries like this one are a standard pipeline check for broken foreign keys.

# COMMAND ----------

# DBTITLE 1,Task 4
# MAGIC %md
# MAGIC ### Task 4: CTEs and ROW_NUMBER
# MAGIC For each city, who is the customer with the highest delivered revenue?
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] In a CTE `cust_rev`, compute delivered revenue per customer (with their city and name)
# MAGIC - [ ] In a second CTE, number customers within each city by revenue, highest first, using `ROW_NUMBER()`
# MAGIC - [ ] Keep only rank 1 and sort by city
# MAGIC
# MAGIC **Expected result:** Delhi Sara 15,000; Mumbai Meera 14,500; Pune Asha 17,000

# COMMAND ----------

# DBTITLE 1,Task 4 - Your solution
# MAGIC %sql
# MAGIC -- TODO Task 4: replace this placeholder with your query
# MAGIC SELECT 'write your query here' AS todo

# COMMAND ----------

# DBTITLE 1,Task 4 - Answer
# MAGIC %sql
# MAGIC WITH cust_rev AS (
# MAGIC   SELECT c.city, c.customer_id, c.name,
# MAGIC          SUM(oi.qty * oi.unit_price) AS revenue
# MAGIC   FROM ex02_customers c
# MAGIC   JOIN ex02_orders o       ON o.customer_id = c.customer_id
# MAGIC   JOIN ex02_order_items oi ON oi.order_id   = o.order_id
# MAGIC   WHERE o.status = 'DELIVERED'
# MAGIC   GROUP BY c.city, c.customer_id, c.name
# MAGIC ),
# MAGIC ranked AS (
# MAGIC   SELECT *, ROW_NUMBER() OVER (PARTITION BY city ORDER BY revenue DESC) AS rn
# MAGIC   FROM cust_rev
# MAGIC )
# MAGIC SELECT city, name, revenue
# MAGIC FROM ranked
# MAGIC WHERE rn = 1
# MAGIC ORDER BY city

# COMMAND ----------

# DBTITLE 1,Task 4 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 4
# MAGIC - **CTEs split the problem into readable steps:** first "revenue per customer", then "rank within city". Each step can be run and checked on its own.
# MAGIC - **`PARTITION BY city`** restarts the numbering in every city; `ORDER BY revenue DESC` makes 1 the top customer.
# MAGIC - **Why not `MAX(revenue)` with `GROUP BY city`?** It returns the top amount but not *who* earned it. The window function keeps the whole row.
# MAGIC - **Filter `rn = 1` in the outer query:** window functions cannot be used directly in `WHERE` of the same `SELECT` (Databricks also offers `QUALIFY` for this).
# MAGIC - In Delhi, Sara (15,000) beats Ravi (4,500 + 6,000 = 10,500). John (Pune) has no delivered orders, so he does not appear. Use `RANK()` instead if ties should all be shown.

# COMMAND ----------

# DBTITLE 1,Task 5
# MAGIC %md
# MAGIC ### Task 5: Window function LAG
# MAGIC Show delivered revenue per month and the change compared with the previous month.
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] In a CTE `monthly`, compute delivered revenue per month (`date_format(order_date, 'yyyy-MM')`)
# MAGIC - [ ] Use `LAG(revenue) OVER (ORDER BY month)` to get the previous month's revenue
# MAGIC - [ ] Return `month`, `revenue` and `change_vs_prev`, sorted by month
# MAGIC
# MAGIC **Expected result:** 2026-01 21,500 (no previous); 2026-02 5,500 (-16,000); 2026-03 15,000 (+9,500); 2026-04 16,000 (+1,000)

# COMMAND ----------

# DBTITLE 1,Task 5 - Your solution
# MAGIC %sql
# MAGIC -- TODO Task 5: replace this placeholder with your query
# MAGIC SELECT 'write your query here' AS todo

# COMMAND ----------

# DBTITLE 1,Task 5 - Answer
# MAGIC %sql
# MAGIC WITH monthly AS (
# MAGIC   SELECT date_format(o.order_date, 'yyyy-MM') AS month,
# MAGIC          SUM(oi.qty * oi.unit_price)          AS revenue
# MAGIC   FROM ex02_orders o
# MAGIC   JOIN ex02_order_items oi ON oi.order_id = o.order_id
# MAGIC   WHERE o.status = 'DELIVERED'
# MAGIC   GROUP BY date_format(o.order_date, 'yyyy-MM')
# MAGIC )
# MAGIC SELECT month,
# MAGIC        revenue,
# MAGIC        revenue - LAG(revenue) OVER (ORDER BY month) AS change_vs_prev
# MAGIC FROM monthly
# MAGIC ORDER BY month

# COMMAND ----------

# DBTITLE 1,Task 5 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 5
# MAGIC - **Aggregate first, then apply the window:** `LAG` must compare monthly totals, not individual order lines, so the CTE produces one row per month.
# MAGIC - **`LAG(revenue)`** reads the value from the previous row in the `ORDER BY month` sequence, without a self-join.
# MAGIC - **The first month has `NULL` change** because there is no previous month; that is correct, not an error.
# MAGIC - **`'yyyy-MM'` text sorts correctly** because year comes first; a format like `'MM-yyyy'` would sort months from different years together.
# MAGIC - `LEAD()` works the same way but looks at the next row (for example, "next month's revenue").

# COMMAND ----------

# DBTITLE 1,Task 6
# MAGIC %md
# MAGIC ### Task 6: DML with MERGE
# MAGIC The CRM sent `ex02_customer_updates`: Ravi moved to Mumbai and Kiran is a new customer. Apply both changes to a copy of the customer table in one statement.
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Create `ex02_customers_copy` as a copy of `ex02_customers` (use `CREATE OR REPLACE TABLE ... AS SELECT`)
# MAGIC - [ ] `MERGE` `ex02_customer_updates` into the copy on `customer_id`
# MAGIC - [ ] Update matched customers and insert new ones
# MAGIC - [ ] Show the final table sorted by `customer_id`
# MAGIC
# MAGIC **Expected result:** 7 customers; Ravi (2) is now in Mumbai; Kiran (7) is added

# COMMAND ----------

# DBTITLE 1,Task 6 - Your solution
# MAGIC %sql
# MAGIC -- TODO Task 6: replace this placeholder with your statements
# MAGIC SELECT 'write your query here' AS todo

# COMMAND ----------

# DBTITLE 1,Task 6 - Answer
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ex02_customers_copy AS SELECT * FROM ex02_customers;
# MAGIC
# MAGIC MERGE INTO ex02_customers_copy t
# MAGIC USING ex02_customer_updates s
# MAGIC   ON t.customer_id = s.customer_id
# MAGIC WHEN MATCHED THEN UPDATE SET *
# MAGIC WHEN NOT MATCHED THEN INSERT *;
# MAGIC
# MAGIC SELECT * FROM ex02_customers_copy ORDER BY customer_id;

# COMMAND ----------

# DBTITLE 1,Task 6 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 6
# MAGIC - **`MERGE` does update and insert in one atomic statement**, so readers never see a half-applied change. Separate `UPDATE` + `INSERT` statements could leave the table inconsistent if the second one fails.
# MAGIC - **Match on the business key** (`customer_id`), never on name: two customers can share a name.
# MAGIC - **Working on a copy** (`CREATE OR REPLACE TABLE ... AS SELECT`) keeps the exercise rerunnable and protects the source table.
# MAGIC - **`UPDATE SET *` / `INSERT *`** work because source and target have the same columns; list columns explicitly when they differ.
# MAGIC - This overwrites Ravi's old city (SCD Type 1). To keep the history, you would use SCD Type 2, which is practised in the M03 exercises.