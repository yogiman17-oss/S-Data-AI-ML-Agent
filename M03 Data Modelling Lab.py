# Databricks notebook source
# MAGIC %md
# MAGIC # M03 Lab: Data Modelling and Database Design
# MAGIC
# MAGIC Design a dimensional data model for an e-commerce application. You start from a normalized OLTP model, design a star schema (and a snowflake variant), load it, and handle changing dimensions with SCD Type 1 and Type 2.
# MAGIC
# MAGIC **Covers:** conceptual, logical and physical models, OLTP vs OLAP, normalization and denormalization, fact and dimension tables, star and snowflake schemas, SCD Type 1 and Type 2, and data warehousing basics.
# MAGIC
# MAGIC **Run order:** top to bottom. Tables use the prefix `m03_` in `lakemeter_catalog.data_ai_labs` (change it with the widgets).
# MAGIC
# MAGIC **Beginner guide:** new to these topics? Read the [M03 Data Modelling Beginner Guide](/#notebook/393711466382227) first for explanations, diagrams and analogies.
# MAGIC
# MAGIC **Quiz:** finished the lab? Test yourself with the [M03 Data Modelling Quiz](/#notebook/393711466382199).

# COMMAND ----------

# DBTITLE 1,Lab configuration
dbutils.widgets.text("catalog", "lakemeter_catalog", "Catalog")
dbutils.widgets.text("schema", "data_ai_labs", "Schema")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")
print("Working in", spark.sql("SELECT current_catalog() || '.' || current_schema()").first()[0])

# COMMAND ----------

# DBTITLE 1,Step 1 concepts
# MAGIC %md
# MAGIC ## Step 1: Modelling concepts
# MAGIC
# MAGIC **Three levels of a data model**
# MAGIC
# MAGIC | Level | Question it answers | E-commerce example |
# MAGIC | --- | --- | --- |
# MAGIC | Conceptual | What are the business entities and how do they relate? | A Customer places Orders; an Order contains Products |
# MAGIC | Logical | Which attributes, keys and relationships exist (technology-neutral)? | Order(order_id PK, customer_id FK, order_ts, status) |
# MAGIC | Physical | How is it implemented on a specific platform? | Delta table `m03_oltp_orders`, `INT` / `TIMESTAMP` types, clustering keys |
# MAGIC
# MAGIC **OLTP vs OLAP**
# MAGIC
# MAGIC | | OLTP (operational) | OLAP (analytical) |
# MAGIC | --- | --- | --- |
# MAGIC | Purpose | Run the business: insert / update single records | Analyse the business: scan and aggregate many rows |
# MAGIC | Design | Normalized (3NF), many narrow tables | Denormalized dimensional model (star schema) |
# MAGIC | Queries | Short, key-based | Large scans, joins and aggregations |
# MAGIC | History | Current state | Full history (SCD, snapshots) |
# MAGIC
# MAGIC **Normalization** removes redundancy (1NF atomic values, 2NF no partial dependencies, 3NF no transitive dependencies). **Denormalization** deliberately reintroduces redundancy, for example copying category name onto the product dimension, to make analytical queries simpler and faster.

# COMMAND ----------

# DBTITLE 1,Step 2 overview
# MAGIC %md
# MAGIC ## Step 2: Build the normalized OLTP source (3NF)
# MAGIC
# MAGIC Categories, products, customers, customer addresses, orders and order lines. Category name lives only in `categories`, and city / state live only in `customer_addresses`: no data is duplicated.

# COMMAND ----------

# DBTITLE 1,Create OLTP tables
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE m03_oltp_categories (category_id INT, category_name STRING);
# MAGIC INSERT INTO m03_oltp_categories VALUES (1,'Electronics'),(2,'Home'),(3,'Grocery'),(4,'Apparel');
# MAGIC
# MAGIC CREATE OR REPLACE TABLE m03_oltp_products (product_id INT, product_name STRING, category_id INT, list_price DECIMAL(10,2));
# MAGIC INSERT INTO m03_oltp_products VALUES
# MAGIC   (1,'Smartphone X',1,24999),(2,'Laptop Pro',1,74999),(3,'Earbuds',1,2999),
# MAGIC   (4,'Sofa',2,35999),(5,'Lamp',2,1499),(6,'Mattress',2,18999),
# MAGIC   (7,'Basmati Rice 5kg',3,699),(8,'Olive Oil 1L',3,899),(9,'Coffee Beans',3,899),
# MAGIC   (10,'T-Shirt',4,799),(11,'Jeans',4,1999),(12,'Sneakers',4,3999);
# MAGIC
# MAGIC CREATE OR REPLACE TABLE m03_oltp_customers AS
# MAGIC SELECT CAST(id AS INT) AS customer_id,
# MAGIC        concat('Customer ', lpad(CAST(id AS STRING), 3, '0')) AS customer_name,
# MAGIC        concat('customer', id, '@example.com') AS email
# MAGIC FROM range(1, 51);
# MAGIC
# MAGIC CREATE OR REPLACE TABLE m03_oltp_customer_addresses AS
# MAGIC SELECT customer_id,
# MAGIC        element_at(array('Mumbai','Pune','Delhi','Bengaluru','Chennai'), idx) AS city,
# MAGIC        element_at(array('Maharashtra','Maharashtra','Delhi','Karnataka','Tamil Nadu'), idx) AS state
# MAGIC FROM (SELECT customer_id, CAST(pmod(hash(customer_id, 'city'), 5) + 1 AS INT) AS idx FROM m03_oltp_customers);
# MAGIC
# MAGIC CREATE OR REPLACE TABLE m03_oltp_orders AS
# MAGIC SELECT CAST(id AS INT) AS order_id,
# MAGIC        CAST(pmod(hash(id, 'cust'), 50) + 1 AS INT) AS customer_id,
# MAGIC        CAST(date_add(DATE'2026-01-01', CAST(pmod(hash(id, 'day'), 180) AS INT)) AS TIMESTAMP) AS order_ts,
# MAGIC        element_at(array('DELIVERED','DELIVERED','DELIVERED','SHIPPED','CANCELLED'), CAST(pmod(hash(id, 'st'), 5) + 1 AS INT)) AS status
# MAGIC FROM range(1, 501);
# MAGIC
# MAGIC CREATE OR REPLACE TABLE m03_oltp_order_lines AS
# MAGIC SELECT l.order_id, l.line_no, l.product_id, l.quantity, p.list_price AS unit_price
# MAGIC FROM (
# MAGIC   SELECT order_id, CAST(line_no AS INT) AS line_no,
# MAGIC          CAST(pmod(hash(order_id, line_no, 'prod'), 12) + 1 AS INT) AS product_id,
# MAGIC          CAST(pmod(hash(order_id, line_no, 'qty'), 4) + 1 AS INT) AS quantity
# MAGIC   FROM (SELECT order_id, explode(sequence(1, CAST(pmod(hash(order_id, 'n'), 3) + 1 AS INT))) AS line_no FROM m03_oltp_orders)
# MAGIC ) l
# MAGIC JOIN m03_oltp_products p ON l.product_id = p.product_id;
# MAGIC
# MAGIC SELECT 'categories' AS t, COUNT(*) AS n FROM m03_oltp_categories UNION ALL
# MAGIC SELECT 'products', COUNT(*) FROM m03_oltp_products UNION ALL
# MAGIC SELECT 'customers', COUNT(*) FROM m03_oltp_customers UNION ALL
# MAGIC SELECT 'addresses', COUNT(*) FROM m03_oltp_customer_addresses UNION ALL
# MAGIC SELECT 'orders', COUNT(*) FROM m03_oltp_orders UNION ALL
# MAGIC SELECT 'order_lines', COUNT(*) FROM m03_oltp_order_lines;

# COMMAND ----------

# DBTITLE 1,Step 3 star schema design
# MAGIC %md
# MAGIC ## Step 3: Design the star schema
# MAGIC
# MAGIC **Business process:** online sales. **Grain:** one row per order line.
# MAGIC
# MAGIC ```
# MAGIC                  m03_dim_date
# MAGIC                       |
# MAGIC m03_dim_customer -- m03_fact_sales -- m03_dim_product
# MAGIC ```
# MAGIC
# MAGIC | Table | Type | Keys | Attributes / measures |
# MAGIC | --- | --- | --- | --- |
# MAGIC | `m03_fact_sales` | Fact | `date_key`, `customer_sk`, `product_sk`, `order_id`, `line_no` | `quantity`, `unit_price`, `sales_amount`, `order_status` |
# MAGIC | `m03_dim_customer` | Dimension (SCD2) | `customer_sk` (surrogate), `customer_id` (business key) | name, email, city, state, `effective_from`, `effective_to`, `is_current` |
# MAGIC | `m03_dim_product` | Dimension (SCD1) | `product_sk`, `product_id` | name, category (denormalized), list price |
# MAGIC | `m03_dim_date` | Dimension | `date_key` (yyyyMMdd) | year, quarter, month, day name, weekend flag |
# MAGIC
# MAGIC **Surrogate keys** (`*_sk`) decouple the warehouse from source keys and let one business key have several historical versions.

# COMMAND ----------

# DBTITLE 1,Create dimension and fact tables
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE m03_dim_date AS
# MAGIC SELECT
# MAGIC   CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key,
# MAGIC   d                                       AS full_date,
# MAGIC   year(d)                                 AS year,
# MAGIC   quarter(d)                              AS quarter,
# MAGIC   month(d)                                AS month,
# MAGIC   date_format(d, 'MMMM')                  AS month_name,
# MAGIC   date_format(d, 'EEEE')                  AS day_name,
# MAGIC   dayofweek(d) IN (1, 7)                  AS is_weekend
# MAGIC FROM (SELECT explode(sequence(DATE'2026-01-01', DATE'2026-12-31', INTERVAL 1 DAY)) AS d);
# MAGIC
# MAGIC CREATE OR REPLACE TABLE m03_dim_product (
# MAGIC   product_sk    BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC   product_id    INT,
# MAGIC   product_name  STRING,
# MAGIC   category_name STRING,
# MAGIC   list_price    DECIMAL(10,2)
# MAGIC );
# MAGIC
# MAGIC CREATE OR REPLACE TABLE m03_dim_customer (
# MAGIC   customer_sk    BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC   customer_id    INT,
# MAGIC   customer_name  STRING,
# MAGIC   email          STRING,
# MAGIC   city           STRING,
# MAGIC   state          STRING,
# MAGIC   effective_from DATE,
# MAGIC   effective_to   DATE,
# MAGIC   is_current     BOOLEAN
# MAGIC );
# MAGIC
# MAGIC CREATE OR REPLACE TABLE m03_fact_sales (
# MAGIC   date_key     INT,
# MAGIC   customer_sk  BIGINT,
# MAGIC   product_sk   BIGINT,
# MAGIC   order_id     INT,
# MAGIC   line_no      INT,
# MAGIC   order_status STRING,
# MAGIC   quantity     INT,
# MAGIC   unit_price   DECIMAL(10,2),
# MAGIC   sales_amount DECIMAL(12,2)
# MAGIC );

# COMMAND ----------

# DBTITLE 1,Load dimensions and fact
# MAGIC %sql
# MAGIC -- Denormalize category onto the product dimension
# MAGIC INSERT INTO m03_dim_product (product_id, product_name, category_name, list_price)
# MAGIC SELECT p.product_id, p.product_name, c.category_name, p.list_price
# MAGIC FROM m03_oltp_products p JOIN m03_oltp_categories c ON p.category_id = c.category_id;
# MAGIC
# MAGIC -- Initial customer versions are valid from 2025-01-01 until further notice
# MAGIC INSERT INTO m03_dim_customer (customer_id, customer_name, email, city, state, effective_from, effective_to, is_current)
# MAGIC SELECT c.customer_id, c.customer_name, c.email, a.city, a.state, DATE'2025-01-01', DATE'9999-12-31', true
# MAGIC FROM m03_oltp_customers c JOIN m03_oltp_customer_addresses a ON c.customer_id = a.customer_id;
# MAGIC
# MAGIC -- Fact: look up surrogate keys; the customer version valid on the order date
# MAGIC INSERT INTO m03_fact_sales
# MAGIC SELECT
# MAGIC   CAST(date_format(o.order_ts, 'yyyyMMdd') AS INT),
# MAGIC   dc.customer_sk,
# MAGIC   dp.product_sk,
# MAGIC   o.order_id,
# MAGIC   l.line_no,
# MAGIC   o.status,
# MAGIC   l.quantity,
# MAGIC   l.unit_price,
# MAGIC   l.quantity * l.unit_price
# MAGIC FROM m03_oltp_orders o
# MAGIC JOIN m03_oltp_order_lines l ON o.order_id = l.order_id
# MAGIC JOIN m03_dim_product dp     ON l.product_id = dp.product_id
# MAGIC JOIN m03_dim_customer dc    ON o.customer_id = dc.customer_id
# MAGIC                            AND CAST(o.order_ts AS DATE) BETWEEN dc.effective_from AND dc.effective_to;
# MAGIC
# MAGIC SELECT
# MAGIC   (SELECT COUNT(*) FROM m03_oltp_order_lines) AS source_lines,
# MAGIC   (SELECT COUNT(*) FROM m03_fact_sales)       AS fact_rows,
# MAGIC   (SELECT COUNT(*) FROM m03_dim_customer)     AS customer_versions,
# MAGIC   (SELECT COUNT(*) FROM m03_dim_product)      AS products;

# COMMAND ----------

# DBTITLE 1,Query the star schema
# MAGIC %sql
# MAGIC -- Typical OLAP query: one fact joined to its dimensions, then aggregated
# MAGIC SELECT d.quarter, d.month_name, p.category_name, c.state,
# MAGIC        SUM(f.quantity) AS units, SUM(f.sales_amount) AS revenue
# MAGIC FROM m03_fact_sales f
# MAGIC JOIN m03_dim_date d     ON f.date_key = d.date_key
# MAGIC JOIN m03_dim_product p  ON f.product_sk = p.product_sk
# MAGIC JOIN m03_dim_customer c ON f.customer_sk = c.customer_sk
# MAGIC WHERE f.order_status = 'DELIVERED'
# MAGIC GROUP BY d.quarter, d.month, d.month_name, p.category_name, c.state
# MAGIC ORDER BY d.month, revenue DESC;

# COMMAND ----------

# DBTITLE 1,Step 4 snowflake schema
# MAGIC %md
# MAGIC ## Step 4: Snowflake schema variant
# MAGIC
# MAGIC In a **snowflake schema**, dimensions are normalized into sub-dimensions: the product dimension keeps only `category_sk`, and category attributes move into a separate table. This saves storage and keeps hierarchies in one place, but queries need extra joins.
# MAGIC
# MAGIC | | Star | Snowflake |
# MAGIC | --- | --- | --- |
# MAGIC | Dimension design | Denormalized | Normalized |
# MAGIC | Joins per query | Fewer | More |
# MAGIC | Query simplicity and speed | Higher | Lower |
# MAGIC | Redundancy | Some | Minimal |

# COMMAND ----------

# DBTITLE 1,Build and query the snowflake variant
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE m03_sf_dim_category AS
# MAGIC SELECT category_id AS category_sk, category_name FROM m03_oltp_categories;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE m03_sf_dim_product AS
# MAGIC SELECT dp.product_sk, dp.product_id, dp.product_name, c.category_id AS category_sk, dp.list_price
# MAGIC FROM m03_dim_product dp
# MAGIC JOIN m03_oltp_products p   ON dp.product_id = p.product_id
# MAGIC JOIN m03_oltp_categories c ON p.category_id = c.category_id;
# MAGIC
# MAGIC -- Same question as the star query, now with one extra join
# MAGIC SELECT cat.category_name, SUM(f.sales_amount) AS revenue
# MAGIC FROM m03_fact_sales f
# MAGIC JOIN m03_sf_dim_product p    ON f.product_sk = p.product_sk
# MAGIC JOIN m03_sf_dim_category cat ON p.category_sk = cat.category_sk
# MAGIC WHERE f.order_status = 'DELIVERED'
# MAGIC GROUP BY cat.category_name
# MAGIC ORDER BY revenue DESC;

# COMMAND ----------

# DBTITLE 1,Step 5 SCD overview
# MAGIC %md
# MAGIC ## Step 5: Slowly Changing Dimensions
# MAGIC
# MAGIC * **SCD Type 1** overwrites the old value. No history is kept. Use it for corrections, for example a typo in a product name or a price where history does not matter.
# MAGIC * **SCD Type 2** closes the current row (`effective_to`, `is_current = false`) and inserts a new version. Full history is kept, so facts stay linked to the attributes that were true at the time.
# MAGIC
# MAGIC Both are implemented with Delta Lake `MERGE`.

# COMMAND ----------

# DBTITLE 1,SCD Type 1 on dim_product
# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW m03_stg_products AS
# MAGIC SELECT * FROM VALUES
# MAGIC   (1,  'Smartphone X (2026)', 'Electronics', 22999.00),  -- name and price change
# MAGIC   (5,  'LED Lamp',            'Home',        1299.00),   -- name and price change
# MAGIC   (13, 'Smart Speaker',       'Electronics', 4999.00)    -- new product
# MAGIC AS s(product_id, product_name, category_name, list_price);
# MAGIC
# MAGIC MERGE INTO m03_dim_product t
# MAGIC USING m03_stg_products s
# MAGIC ON t.product_id = s.product_id
# MAGIC WHEN MATCHED THEN UPDATE SET
# MAGIC   t.product_name = s.product_name, t.category_name = s.category_name, t.list_price = s.list_price
# MAGIC WHEN NOT MATCHED THEN INSERT (product_id, product_name, category_name, list_price)
# MAGIC   VALUES (s.product_id, s.product_name, s.category_name, s.list_price);
# MAGIC
# MAGIC SELECT * FROM m03_dim_product WHERE product_id IN (1, 5, 13) ORDER BY product_id;

# COMMAND ----------

# DBTITLE 1,SCD Type 2 on dim_customer
# MAGIC %sql
# MAGIC -- Three customers relocate on 2026-04-01 and one new customer signs up
# MAGIC CREATE OR REPLACE TEMP VIEW m03_stg_customers AS
# MAGIC SELECT * FROM VALUES
# MAGIC   (1,  'Customer 001', 'customer1@example.com',  'Hyderabad', 'Telangana',   DATE'2026-04-01'),
# MAGIC   (2,  'Customer 002', 'customer2@example.com',  'Kolkata',   'West Bengal', DATE'2026-04-01'),
# MAGIC   (3,  'Customer 003', 'customer3@example.com',  'Jaipur',    'Rajasthan',   DATE'2026-04-01'),
# MAGIC   (51, 'Customer 051', 'customer51@example.com', 'Pune',      'Maharashtra', DATE'2026-04-01')
# MAGIC AS s(customer_id, customer_name, email, city, state, change_date);
# MAGIC
# MAGIC -- Rows with merge_key = customer_id close the current version;
# MAGIC -- rows with merge_key = NULL never match, so they insert the new version.
# MAGIC MERGE INTO m03_dim_customer t
# MAGIC USING (
# MAGIC   SELECT s.customer_id AS merge_key, s.* FROM m03_stg_customers s
# MAGIC   UNION ALL
# MAGIC   SELECT NULL AS merge_key, s.*
# MAGIC   FROM m03_stg_customers s
# MAGIC   JOIN m03_dim_customer t ON s.customer_id = t.customer_id AND t.is_current
# MAGIC   WHERE s.city <> t.city OR s.state <> t.state
# MAGIC ) src
# MAGIC ON t.customer_id = src.merge_key AND t.is_current
# MAGIC WHEN MATCHED AND (t.city <> src.city OR t.state <> src.state) THEN UPDATE SET
# MAGIC   t.is_current = false,
# MAGIC   t.effective_to = date_sub(src.change_date, 1)
# MAGIC WHEN NOT MATCHED THEN INSERT (customer_id, customer_name, email, city, state, effective_from, effective_to, is_current)
# MAGIC   VALUES (src.customer_id, src.customer_name, src.email, src.city, src.state, src.change_date, DATE'9999-12-31', true);
# MAGIC
# MAGIC SELECT customer_sk, customer_id, city, state, effective_from, effective_to, is_current
# MAGIC FROM m03_dim_customer
# MAGIC WHERE customer_id IN (1, 2, 3, 51)
# MAGIC ORDER BY customer_id, effective_from;

# COMMAND ----------

# DBTITLE 1,Validate the dimensional model
# MAGIC %sql
# MAGIC -- Data warehouse checks: every business key has exactly one current version,
# MAGIC -- and no fact row points to a missing dimension row
# MAGIC SELECT 'customers_with_not_exactly_one_current_row' AS check_name, COUNT(*) AS failures
# MAGIC FROM (SELECT customer_id FROM m03_dim_customer GROUP BY customer_id HAVING COUNT_IF(is_current) <> 1)
# MAGIC UNION ALL
# MAGIC SELECT 'fact_rows_missing_customer', COUNT(*)
# MAGIC FROM m03_fact_sales f LEFT JOIN m03_dim_customer c ON f.customer_sk = c.customer_sk WHERE c.customer_sk IS NULL
# MAGIC UNION ALL
# MAGIC SELECT 'fact_rows_missing_product', COUNT(*)
# MAGIC FROM m03_fact_sales f LEFT JOIN m03_dim_product p ON f.product_sk = p.product_sk WHERE p.product_sk IS NULL
# MAGIC UNION ALL
# MAGIC SELECT 'fact_rows_missing_date', COUNT(*)
# MAGIC FROM m03_fact_sales f LEFT JOIN m03_dim_date d ON f.date_key = d.date_key WHERE d.date_key IS NULL;

# COMMAND ----------

# DBTITLE 1,Exercises
# MAGIC %md
# MAGIC ## Exercises
# MAGIC
# MAGIC 1. Draw the conceptual model (entities and relationships) for adding **Returns** to the e-commerce app, then design a `m03_fact_returns` table: state its grain, keys and measures.
# MAGIC 2. Insert two new orders for customer 1 dated after 2026-04-01 into the OLTP tables, load them into `m03_fact_sales`, and confirm they use the new (Hyderabad) `customer_sk`.
# MAGIC 3. Write a query that shows revenue by the customer's city *at the time of the order* versus their *current* city.
# MAGIC 4. Apply an SCD Type 1 change to `email` and an SCD Type 2 change to `city` for customer 4 in one MERGE.
# MAGIC 5. Add a `m03_dim_payment_method` dimension (UPI, Card, Cash on Delivery, Wallet) and a `payment_method_sk` column to the fact table.
# MAGIC 6. Stretch: explain when you would choose a snowflake schema over a star schema for this business.