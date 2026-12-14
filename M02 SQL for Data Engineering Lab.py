# Databricks notebook source
# MAGIC %md
# MAGIC # M02 Lab: SQL for Data Engineering
# MAGIC
# MAGIC Develop SQL queries for retail sales analysis, customer analytics and business reporting on a small retail model (customers, products, orders and order items).
# MAGIC
# MAGIC **Covers:** relational concepts, DDL / DML / DQL, filtering, sorting and aggregation, inner / left / right / full joins, subqueries and CTEs, and window functions (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LEAD`, `LAG`).
# MAGIC
# MAGIC **Run order:** top to bottom. Tables are created with the prefix `m02_` in `lakemeter_catalog.data_ai_labs` (change it with the widgets).
# MAGIC
# MAGIC **Beginner guide:** new to these topics? Read the [M02 SQL Beginner Guide](/#notebook/393711466382225) first for explanations, diagrams and analogies.
# MAGIC
# MAGIC **Quiz:** finished the lab? Test yourself with the [M02 SQL Quiz](/#notebook/393711466382200).

# COMMAND ----------

# DBTITLE 1,Step 1 overview
# MAGIC %md
# MAGIC ## Step 1: Relational concepts, DDL and DML
# MAGIC
# MAGIC * **DDL** (Data Definition Language) defines structures: `CREATE`, `ALTER`, `DROP`
# MAGIC * **DML** (Data Manipulation Language) changes rows: `INSERT`, `UPDATE`, `DELETE`, `MERGE`
# MAGIC * **DQL** (Data Query Language) reads rows: `SELECT`
# MAGIC
# MAGIC Each table has a **primary key** (unique row identifier). **Foreign keys** link tables: `orders.customer_id` references `customers.customer_id`, and `order_items` references both `orders` and `products`. On Databricks, PK/FK constraints are informational (not enforced), which is why data quality checks matter.

# COMMAND ----------

# DBTITLE 1,Lab configuration
dbutils.widgets.text("catalog", "lakemeter_catalog", "Catalog")
dbutils.widgets.text("schema", "data_ai_labs", "Schema")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
spark.sql(f"CREATE CATALOG IF NOT EXISTS `{CATALOG}`")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")
print("Working in", spark.sql("SELECT current_catalog() || '.' || current_schema()").first()[0])

# COMMAND ----------

# DBTITLE 1,DDL and DML: products
# MAGIC %sql
# MAGIC -- DDL: create a table with an explicit schema and constraints
# MAGIC CREATE OR REPLACE TABLE m02_products (
# MAGIC   product_id   INT NOT NULL,
# MAGIC   product_name STRING,
# MAGIC   category     STRING,
# MAGIC   list_price   DECIMAL(10,2),
# MAGIC   CONSTRAINT m02_products_pk PRIMARY KEY (product_id)
# MAGIC ) COMMENT 'Product master for the M02 SQL lab';
# MAGIC
# MAGIC -- DML: insert rows
# MAGIC INSERT INTO m02_products VALUES
# MAGIC   (1,'Smartphone X','Electronics',24999.00), (2,'Laptop Pro','Electronics',74999.00),
# MAGIC   (3,'Earbuds','Electronics',2999.00),       (4,'Smartwatch','Electronics',9999.00),
# MAGIC   (5,'Tablet','Electronics',24999.00),       (6,'Sofa','Home',35999.00),
# MAGIC   (7,'Dining Table','Home',22999.00),        (8,'Lamp','Home',1499.00),
# MAGIC   (9,'Curtains','Home',1499.00),             (10,'Mattress','Home',18999.00),
# MAGIC   (11,'Basmati Rice 5kg','Grocery',699.00),  (12,'Olive Oil 1L','Grocery',899.00),
# MAGIC   (13,'Green Tea','Grocery',349.00),         (14,'Coffee Beans','Grocery',899.00),
# MAGIC   (15,'Almonds 1kg','Grocery',1199.00),      (16,'T-Shirt','Apparel',799.00),
# MAGIC   (17,'Jeans','Apparel',1999.00),            (18,'Sneakers','Apparel',3999.00),
# MAGIC   (19,'Jacket','Apparel',4999.00),           (20,'Cap','Apparel',499.00);
# MAGIC
# MAGIC -- DDL: evolve the table
# MAGIC ALTER TABLE m02_products ADD COLUMN is_active BOOLEAN;
# MAGIC
# MAGIC -- DML: update and delete
# MAGIC UPDATE m02_products SET is_active = true;
# MAGIC UPDATE m02_products SET list_price = list_price * 0.9 WHERE category = 'Apparel';  -- 10% markdown
# MAGIC INSERT INTO m02_products VALUES (99, 'Test Product', 'Test', 1.00, false);
# MAGIC DELETE FROM m02_products WHERE product_id = 99;
# MAGIC
# MAGIC -- DQL
# MAGIC SELECT * FROM m02_products ORDER BY product_id;

# COMMAND ----------

# DBTITLE 1,Create customers, orders and order items
# MAGIC %sql
# MAGIC -- 110 customers; customers 101-110 never place an order
# MAGIC CREATE OR REPLACE TABLE m02_customers AS
# MAGIC SELECT
# MAGIC   CAST(id AS INT)                                                                   AS customer_id,
# MAGIC   concat('Customer ', lpad(CAST(id AS STRING), 3, '0'))                             AS customer_name,
# MAGIC   element_at(array('Mumbai','Pune','Delhi','Bengaluru','Chennai'), CAST(id % 5 + 1 AS INT)) AS city,
# MAGIC   element_at(array('Retail','Wholesale','Online'), CAST(id % 3 + 1 AS INT))         AS segment,
# MAGIC   date_add(DATE'2025-01-01', CAST((id * 7) % 365 AS INT))                           AS signup_date
# MAGIC FROM range(1, 111);
# MAGIC
# MAGIC -- 1,000 orders; every 50th order points to a customer id that does not exist (900-906)
# MAGIC CREATE OR REPLACE TABLE m02_orders AS
# MAGIC SELECT
# MAGIC   CAST(id AS INT) AS order_id,
# MAGIC   CAST(CASE WHEN id % 50 = 0 THEN 900 + id % 7 ELSE (id * 37) % 100 + 1 END AS INT) AS customer_id,
# MAGIC   date_add(DATE'2026-01-01', CAST((id * 13) % 181 AS INT))                          AS order_date,
# MAGIC   element_at(array('DELIVERED','DELIVERED','DELIVERED','SHIPPED','CANCELLED'), CAST(pmod(hash(id, 'status'), 5) + 1 AS INT)) AS status
# MAGIC FROM range(10001, 11001);
# MAGIC
# MAGIC -- 1 to 3 line items per order
# MAGIC CREATE OR REPLACE TABLE m02_order_items AS
# MAGIC SELECT
# MAGIC   order_id,
# MAGIC   CAST(line_no AS INT)                                  AS line_no,
# MAGIC   CAST((order_id * line_no * 7) % 20 + 1 AS INT)        AS product_id,
# MAGIC   CAST((order_id + line_no) % 5 + 1 AS INT)             AS quantity
# MAGIC FROM (
# MAGIC   SELECT order_id, explode(sequence(1, CAST(order_id % 3 + 1 AS INT))) AS line_no
# MAGIC   FROM m02_orders
# MAGIC );
# MAGIC
# MAGIC SELECT 'customers' AS table_name, COUNT(*) AS row_count FROM m02_customers
# MAGIC UNION ALL SELECT 'orders', COUNT(*) FROM m02_orders
# MAGIC UNION ALL SELECT 'order_items', COUNT(*) FROM m02_order_items;

# COMMAND ----------

# DBTITLE 1,Step 2 overview
# MAGIC %md
# MAGIC ## Step 2: Filtering, sorting and aggregations
# MAGIC
# MAGIC `WHERE` filters rows before grouping, `GROUP BY` aggregates, `HAVING` filters groups, and `ORDER BY` sorts the result.

# COMMAND ----------

# DBTITLE 1,Filtering and sorting
# MAGIC %sql
# MAGIC -- Delivered orders in March 2026 for Online customers, newest first
# MAGIC SELECT o.order_id, o.order_date, c.customer_name, c.city
# MAGIC FROM m02_orders o
# MAGIC JOIN m02_customers c ON o.customer_id = c.customer_id
# MAGIC WHERE o.status = 'DELIVERED'
# MAGIC   AND o.order_date BETWEEN DATE'2026-03-01' AND DATE'2026-03-31'
# MAGIC   AND c.segment = 'Online'
# MAGIC ORDER BY o.order_date DESC, o.order_id
# MAGIC LIMIT 20;

# COMMAND ----------

# DBTITLE 1,Aggregations with GROUP BY and HAVING
# MAGIC %sql
# MAGIC -- Order count and status mix per city, only cities with more than 150 orders
# MAGIC SELECT
# MAGIC   c.city,
# MAGIC   COUNT(*)                                          AS total_orders,
# MAGIC   COUNT_IF(o.status = 'DELIVERED')                  AS delivered,
# MAGIC   COUNT_IF(o.status = 'CANCELLED')                  AS cancelled,
# MAGIC   ROUND(100 * COUNT_IF(o.status = 'CANCELLED') / COUNT(*), 1) AS cancel_rate_pct
# MAGIC FROM m02_orders o
# MAGIC JOIN m02_customers c ON o.customer_id = c.customer_id
# MAGIC GROUP BY c.city
# MAGIC HAVING COUNT(*) > 150
# MAGIC ORDER BY total_orders DESC;

# COMMAND ----------

# DBTITLE 1,Step 3 overview
# MAGIC %md
# MAGIC ## Step 3: Joins
# MAGIC
# MAGIC | Join | Returns |
# MAGIC | --- | --- |
# MAGIC | INNER | Only matching rows from both sides |
# MAGIC | LEFT | All rows from the left table, matched rows from the right |
# MAGIC | RIGHT | All rows from the right table, matched rows from the left |
# MAGIC | FULL | All rows from both sides, matched where possible |
# MAGIC
# MAGIC Our data has customers without orders (ids 101-110) and orders without a customer (ids 900-906), so each join type returns a different result.

# COMMAND ----------

# DBTITLE 1,INNER JOIN: revenue by category
# MAGIC %sql
# MAGIC SELECT
# MAGIC   p.category,
# MAGIC   COUNT(DISTINCT o.order_id)               AS orders,
# MAGIC   SUM(oi.quantity)                         AS units,
# MAGIC   ROUND(SUM(oi.quantity * p.list_price), 2) AS revenue
# MAGIC FROM m02_orders o
# MAGIC INNER JOIN m02_order_items oi ON o.order_id = oi.order_id
# MAGIC INNER JOIN m02_products p     ON oi.product_id = p.product_id
# MAGIC WHERE o.status = 'DELIVERED'
# MAGIC GROUP BY p.category
# MAGIC ORDER BY revenue DESC;

# COMMAND ----------

# DBTITLE 1,LEFT, RIGHT and FULL joins
# MAGIC %sql
# MAGIC -- Compare the row counts each join type produces
# MAGIC SELECT 'INNER' AS join_type, COUNT(*) AS rows_returned FROM m02_customers c INNER JOIN m02_orders o ON c.customer_id = o.customer_id
# MAGIC UNION ALL
# MAGIC SELECT 'LEFT',  COUNT(*) FROM m02_customers c LEFT  JOIN m02_orders o ON c.customer_id = o.customer_id
# MAGIC UNION ALL
# MAGIC SELECT 'RIGHT', COUNT(*) FROM m02_customers c RIGHT JOIN m02_orders o ON c.customer_id = o.customer_id
# MAGIC UNION ALL
# MAGIC SELECT 'FULL',  COUNT(*) FROM m02_customers c FULL  JOIN m02_orders o ON c.customer_id = o.customer_id;
# MAGIC
# MAGIC -- Customers who never ordered (LEFT JOIN + IS NULL) and orphan orders (RIGHT JOIN + IS NULL)
# MAGIC SELECT 'customer_without_orders' AS issue, CAST(c.customer_id AS STRING) AS id
# MAGIC FROM m02_customers c LEFT JOIN m02_orders o ON c.customer_id = o.customer_id
# MAGIC WHERE o.order_id IS NULL
# MAGIC UNION ALL
# MAGIC SELECT 'order_without_customer', CAST(o.order_id AS STRING)
# MAGIC FROM m02_customers c RIGHT JOIN m02_orders o ON c.customer_id = o.customer_id
# MAGIC WHERE c.customer_id IS NULL
# MAGIC ORDER BY issue, id;

# COMMAND ----------

# DBTITLE 1,Step 4 overview
# MAGIC %md
# MAGIC ## Step 4: Subqueries and Common Table Expressions (CTEs)
# MAGIC
# MAGIC A **subquery** is a query nested inside another. A **CTE** (`WITH name AS (...)`) names an intermediate result so that complex logic reads top to bottom and can be reused within the query.

# COMMAND ----------

# DBTITLE 1,Subqueries
# MAGIC %sql
# MAGIC -- Scalar subquery: products priced above the average list price
# MAGIC SELECT product_name, category, list_price
# MAGIC FROM m02_products
# MAGIC WHERE list_price > (SELECT AVG(list_price) FROM m02_products)
# MAGIC ORDER BY list_price DESC;
# MAGIC
# MAGIC -- IN subquery: customers who bought at least one Electronics product
# MAGIC SELECT customer_id, customer_name, city
# MAGIC FROM m02_customers
# MAGIC WHERE customer_id IN (
# MAGIC   SELECT o.customer_id
# MAGIC   FROM m02_orders o
# MAGIC   JOIN m02_order_items oi ON o.order_id = oi.order_id
# MAGIC   JOIN m02_products p     ON oi.product_id = p.product_id
# MAGIC   WHERE p.category = 'Electronics'
# MAGIC )
# MAGIC ORDER BY customer_id
# MAGIC LIMIT 10;

# COMMAND ----------

# DBTITLE 1,CTE: customer value summary
# MAGIC %sql
# MAGIC WITH order_revenue AS (
# MAGIC   SELECT o.order_id, o.customer_id, o.order_date, SUM(oi.quantity * p.list_price) AS order_value
# MAGIC   FROM m02_orders o
# MAGIC   JOIN m02_order_items oi ON o.order_id = oi.order_id
# MAGIC   JOIN m02_products p     ON oi.product_id = p.product_id
# MAGIC   WHERE o.status = 'DELIVERED'
# MAGIC   GROUP BY o.order_id, o.customer_id, o.order_date
# MAGIC ),
# MAGIC customer_value AS (
# MAGIC   SELECT customer_id, COUNT(*) AS orders, SUM(order_value) AS lifetime_value, MAX(order_date) AS last_order
# MAGIC   FROM order_revenue
# MAGIC   GROUP BY customer_id
# MAGIC )
# MAGIC SELECT
# MAGIC   c.customer_name, c.city, c.segment, cv.orders,
# MAGIC   ROUND(cv.lifetime_value, 2) AS lifetime_value, cv.last_order,
# MAGIC   CASE WHEN cv.lifetime_value >= 500000 THEN 'Gold'
# MAGIC        WHEN cv.lifetime_value >= 250000 THEN 'Silver'
# MAGIC        ELSE 'Bronze' END   AS value_tier
# MAGIC FROM customer_value cv
# MAGIC JOIN m02_customers c ON cv.customer_id = c.customer_id
# MAGIC ORDER BY lifetime_value DESC
# MAGIC LIMIT 15;

# COMMAND ----------

# DBTITLE 1,Step 5 overview
# MAGIC %md
# MAGIC ## Step 5: Window functions
# MAGIC
# MAGIC Window functions compute a value for each row over a set of related rows (`OVER (PARTITION BY ... ORDER BY ...)`) without collapsing them like `GROUP BY` does.
# MAGIC
# MAGIC * `ROW_NUMBER` gives 1, 2, 3, 4 (unique, even for ties)
# MAGIC * `RANK` gives 1, 2, 2, 4 (ties share a rank and leave a gap)
# MAGIC * `DENSE_RANK` gives 1, 2, 2, 3 (ties share a rank with no gap)
# MAGIC * `LAG` / `LEAD` read the previous / next row's value

# COMMAND ----------

# DBTITLE 1,ROW_NUMBER, RANK and DENSE_RANK
# MAGIC %sql
# MAGIC -- Price ranking inside each category (note the tied prices in Electronics, Home and Grocery)
# MAGIC SELECT
# MAGIC   category, product_name, list_price,
# MAGIC   ROW_NUMBER() OVER (PARTITION BY category ORDER BY list_price DESC) AS row_num,
# MAGIC   RANK()       OVER (PARTITION BY category ORDER BY list_price DESC) AS rnk,
# MAGIC   DENSE_RANK() OVER (PARTITION BY category ORDER BY list_price DESC) AS dense_rnk
# MAGIC FROM m02_products
# MAGIC ORDER BY category, row_num;

# COMMAND ----------

# DBTITLE 1,Top 3 products per category by revenue
# MAGIC %sql
# MAGIC WITH product_revenue AS (
# MAGIC   SELECT p.category, p.product_name, SUM(oi.quantity * p.list_price) AS revenue
# MAGIC   FROM m02_orders o
# MAGIC   JOIN m02_order_items oi ON o.order_id = oi.order_id
# MAGIC   JOIN m02_products p     ON oi.product_id = p.product_id
# MAGIC   WHERE o.status = 'DELIVERED'
# MAGIC   GROUP BY p.category, p.product_name
# MAGIC )
# MAGIC SELECT category, product_name, ROUND(revenue, 2) AS revenue, rank_in_category
# MAGIC FROM (
# MAGIC   SELECT *, DENSE_RANK() OVER (PARTITION BY category ORDER BY revenue DESC) AS rank_in_category
# MAGIC   FROM product_revenue
# MAGIC )
# MAGIC WHERE rank_in_category <= 3
# MAGIC ORDER BY category, rank_in_category;

# COMMAND ----------

# DBTITLE 1,LAG and LEAD: month-over-month revenue
# MAGIC %sql
# MAGIC WITH monthly AS (
# MAGIC   SELECT date_trunc('MONTH', o.order_date) AS month, SUM(oi.quantity * p.list_price) AS revenue
# MAGIC   FROM m02_orders o
# MAGIC   JOIN m02_order_items oi ON o.order_id = oi.order_id
# MAGIC   JOIN m02_products p     ON oi.product_id = p.product_id
# MAGIC   WHERE o.status = 'DELIVERED'
# MAGIC   GROUP BY 1
# MAGIC )
# MAGIC SELECT
# MAGIC   CAST(month AS DATE)                           AS month,
# MAGIC   ROUND(revenue, 2)                             AS revenue,
# MAGIC   ROUND(LAG(revenue)  OVER (ORDER BY month), 2) AS prev_month_revenue,
# MAGIC   ROUND(LEAD(revenue) OVER (ORDER BY month), 2) AS next_month_revenue,
# MAGIC   ROUND(100 * (revenue - LAG(revenue) OVER (ORDER BY month)) / LAG(revenue) OVER (ORDER BY month), 1) AS mom_growth_pct,
# MAGIC   ROUND(SUM(revenue) OVER (ORDER BY month ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 2) AS running_total
# MAGIC FROM monthly
# MAGIC ORDER BY month;

# COMMAND ----------

# DBTITLE 1,Step 6 overview
# MAGIC %md
# MAGIC ## Step 6: Business reporting
# MAGIC
# MAGIC Combine everything into a report-ready view that a BI dashboard could read directly.

# COMMAND ----------

# DBTITLE 1,Business reporting view
# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW m02_v_sales_report AS
# MAGIC SELECT
# MAGIC   CAST(date_trunc('MONTH', o.order_date) AS DATE) AS month,
# MAGIC   c.city,
# MAGIC   c.segment,
# MAGIC   p.category,
# MAGIC   COUNT(DISTINCT o.order_id)                AS orders,
# MAGIC   COUNT(DISTINCT o.customer_id)             AS customers,
# MAGIC   SUM(oi.quantity)                          AS units,
# MAGIC   ROUND(SUM(oi.quantity * p.list_price), 2) AS revenue
# MAGIC FROM m02_orders o
# MAGIC JOIN m02_customers c    ON o.customer_id = c.customer_id
# MAGIC JOIN m02_order_items oi ON o.order_id = oi.order_id
# MAGIC JOIN m02_products p     ON oi.product_id = p.product_id
# MAGIC WHERE o.status = 'DELIVERED'
# MAGIC GROUP BY ALL;
# MAGIC
# MAGIC SELECT city, ROUND(SUM(revenue), 2) AS revenue, SUM(orders) AS orders
# MAGIC FROM m02_v_sales_report
# MAGIC GROUP BY city
# MAGIC ORDER BY revenue DESC;

# COMMAND ----------

# DBTITLE 1,Exercises
# MAGIC %md
# MAGIC ## Exercises
# MAGIC
# MAGIC 1. List the 5 customers with the highest number of cancelled orders.
# MAGIC 2. Using a CTE, compute the average order value (AOV) per segment for delivered orders.
# MAGIC 3. For each city, find the top-selling category by units using `ROW_NUMBER`.
# MAGIC 4. Using `LAG`, find each customer's days between consecutive orders, then the average gap per segment.
# MAGIC 5. Use a `FULL JOIN` to build a reconciliation report with columns `customer_id`, `has_customer_record` and `has_orders`.
# MAGIC 6. Stretch: add a `m02_v_customer_360` view with lifetime value, first and last order date, favourite category and value tier.