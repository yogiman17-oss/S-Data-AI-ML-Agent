# Databricks notebook source
# /// script
# [tool.databricks.environment]
# base_environment = "workspace-base-environments/dbe_93944fbf-1259-4958-ad1a-f9cbee641fb4"
# environment_version = "5"
# ///
# DBTITLE 1,Title
# MAGIC %md
# MAGIC # Lab 6: Lakeflow Spark Declarative Pipelines (SDP)
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Overview
# MAGIC
# MAGIC In this lab, we explore **Lakeflow Spark Declarative Pipelines** (SDP) — the declarative ETL framework in Databricks that simplifies building reliable, production-grade data pipelines. Instead of writing imperative code that manages state, ordering, and retries, you **declare** what each table should contain, and SDP handles execution, dependencies, error recovery, and data quality enforcement automatically.
# MAGIC
# MAGIC ### Learning Objectives
# MAGIC
# MAGIC By the end of this lab, you will be able to:
# MAGIC
# MAGIC - Explain the difference between imperative ETL and declarative pipelines
# MAGIC - Write **Streaming Tables** for continuous or incremental ingestion
# MAGIC - Write **Materialized Views** for pre-computed aggregations
# MAGIC - Define **Expectations** for built-in data quality enforcement
# MAGIC - Build a complete Bronze → Silver → Gold pipeline using SDP SQL syntax
# MAGIC - Create and manage a pipeline programmatically using the Databricks SDK
# MAGIC - Monitor pipeline updates, lineage, and data quality metrics
# MAGIC - Use Auto Loader with SDP for file-based streaming ingestion
# MAGIC
# MAGIC ### Prerequisites
# MAGIC
# MAGIC | Prerequisite | Why Needed |
# MAGIC |---|---|
# MAGIC | **Lab 1 (Data Ingestion)** | Understanding of Medallion Architecture and Volume data |
# MAGIC | **Lab 4 (Merge Operations)** | Understanding of incremental patterns (SCD, dedup) |
# MAGIC | **Lab 5 (Jobs)** | Understanding of scheduling (pipelines are often job tasks) |
# MAGIC | **Unity Catalog Access** | `lakemeter_catalog.labuser11` catalog and schema |
# MAGIC
# MAGIC ### Key Concepts
# MAGIC
# MAGIC | Concept | Description |
# MAGIC |---|---|
# MAGIC | **Streaming Table (ST)** | An append-only table that processes data incrementally (once per row) |
# MAGIC | **Materialized View (MV)** | A pre-computed view that is recalculated on each pipeline update |
# MAGIC | **Expectation** | A data quality rule applied during ingestion (EXPECT, DROP, FAIL) |
# MAGIC | **Pipeline** | A collection of STs and MVs that SDP manages as a unit |
# MAGIC | **Update** | A single execution of the pipeline (processes new data) |
# MAGIC | **Auto Loader** | Cloud-native file ingestion using `cloud_files()` — tracks which files have been processed |
# MAGIC | **Lineage** | Automatic dependency tracking between tables in the pipeline |
# MAGIC
# MAGIC ### Architecture
# MAGIC
# MAGIC ```
# MAGIC ┌─────────────────────────────────────────────────────────────┐
# MAGIC │              LAKEFLOW SDP PIPELINE                        │
# MAGIC │       "Lab6_Ecommerce_Pipeline"                           │
# MAGIC ├─────────────────────────────────────────────────────────────┤
# MAGIC │                                                             │
# MAGIC │  ┌───────────┐   BRONZE (Streaming Tables)                  │
# MAGIC │  │  Volume   │──▶ ST: bronze_customers (from CSV)             │
# MAGIC │  │  (files)  │──▶ ST: bronze_products  (from JSON)            │
# MAGIC │  │           │──▶ ST: bronze_orders    (from Parquet)         │
# MAGIC │  └───────────┘                                                │
# MAGIC │       │                          │                           │
# MAGIC │       ▼           SILVER (Streaming Tables + Expectations)  │
# MAGIC │                  ST: silver_customers (dedup + quality)      │
# MAGIC │                  ST: silver_products  (validated + typed)    │
# MAGIC │                  ST: silver_orders    (enriched + clean)     │
# MAGIC │                                       │                      │
# MAGIC │                                       ▼                      │
# MAGIC │                  GOLD (Materialized Views)                   │
# MAGIC │                  MV: gold_revenue_by_category                │
# MAGIC │                  MV: gold_customer_lifetime_value             │
# MAGIC │                  MV: gold_daily_kpis                          │
# MAGIC │                                                             │
# MAGIC └─────────────────────────────────────────────────────────────┘
# MAGIC ```
# MAGIC
# MAGIC ### Imperative vs Declarative: Side-by-Side
# MAGIC
# MAGIC | Aspect | Imperative (Labs 1–5) | Declarative (SDP) |
# MAGIC |---|---|---|
# MAGIC | **Code Style** | `CREATE TABLE AS SELECT...` | `CREATE STREAMING TABLE...` |
# MAGIC | **Execution Order** | You manage with DAG tasks | SDP resolves automatically |
# MAGIC | **Incremental** | You track state (watermarks) | SDP tracks internally |
# MAGIC | **Data Quality** | Manual `WHERE` filters | Built-in `EXPECT` clauses |
# MAGIC | **Retries** | Job-level retry config | Automatic per-table recovery |
# MAGIC | **Lineage** | Manual documentation | Auto-generated dependency graph |

# COMMAND ----------

# DBTITLE 1,Section A Intro
# MAGIC %md
# MAGIC ## A. Environment Setup
# MAGIC
# MAGIC Set the default **catalog** and **schema**, and install the Databricks SDK for pipeline management.

# COMMAND ----------

# DBTITLE 1,Lab Configuration and Schema Setup
# ============================================================
# Lab Configuration — Update these for your environment
# ============================================================
CATALOG = "lakemeter_catalog"
SOURCE_SCHEMA = "labuser11"     # Schema containing raw data Volumes
TARGET_SCHEMA = "sdp"           # Schema for pipeline output tables

# Create the target schema for pipeline tables
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{TARGET_SCHEMA}")
print(f"Schema '{CATALOG}.{TARGET_SCHEMA}' created successfully.")

# COMMAND ----------

# DBTITLE 1,Set Catalog and Schema
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {TARGET_SCHEMA}")
print(f"Context set to: {CATALOG}.{TARGET_SCHEMA}")

# COMMAND ----------

# DBTITLE 1,Verify Context
# MAGIC %sql
# MAGIC SELECT current_catalog(), current_schema()

# COMMAND ----------

# DBTITLE 1,Install and Initialize SDK
# ============================================================
# Install the Databricks SDK and initialize
# ============================================================

%pip install --quiet databricks-sdk --upgrade
dbutils.library.restartPython()

# COMMAND ----------

# DBTITLE 1,Initialize Workspace Client
# ============================================================
# Initialize WorkspaceClient for pipeline management
# ============================================================

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.pipelines import *
import json, base64, os
from datetime import datetime

w = WorkspaceClient()
current_user = w.current_user.me()

# Re-define lab config after Python restart (Cell 6 clears all state)
CATALOG = "lakemeter_catalog"
SOURCE_SCHEMA = "labuser11"
TARGET_SCHEMA = "sdp"

# Re-set SQL context after restart
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {TARGET_SCHEMA}")

print(f"Connected as: {current_user.user_name}")
print(f"Workspace:    {w.config.host}")
print(f"Config:       {CATALOG}.{TARGET_SCHEMA} (source: {SOURCE_SCHEMA})")

# COMMAND ----------

# DBTITLE 1,Section B Intro
# MAGIC %md
# MAGIC ## B. Streaming Tables vs Materialized Views
# MAGIC
# MAGIC ### The Two Building Blocks of SDP
# MAGIC
# MAGIC Every SDP pipeline is composed of two object types. Choosing the right one is the single most important design decision:
# MAGIC
# MAGIC | Feature | Streaming Table (ST) | Materialized View (MV) |
# MAGIC |---|---|---|
# MAGIC | **Processing Model** | Append-only, incremental | Full recomputation on each update |
# MAGIC | **Processes Each Row** | Exactly once | Every row, every time |
# MAGIC | **Best For** | Ingestion, CDC, append-heavy | Aggregations, joins, reporting |
# MAGIC | **Source Types** | Files (Auto Loader), Kafka, Delta | Any SQL query (Delta, other STs/MVs) |
# MAGIC | **Schema Evolution** | Automatic (new columns added) | Follows the query definition |
# MAGIC | **Data Quality** | EXPECT clauses supported | EXPECT clauses supported |
# MAGIC | **SQL Keyword** | `CREATE OR REFRESH STREAMING TABLE` | `CREATE OR REFRESH MATERIALIZED VIEW` |
# MAGIC
# MAGIC ### When to Use Which
# MAGIC
# MAGIC ```
# MAGIC                    Streaming Table (ST)              Materialized View (MV)
# MAGIC                    ─────────────────────             ───────────────────────
# MAGIC   Bronze Layer:    ✅ Raw file ingestion               ❌ Not suitable (no incremental)
# MAGIC   Silver Layer:    ✅ Cleaning + dedup (append)         ✅ Complex joins/pivots
# MAGIC   Gold Layer:      ❌ Aggregations don't append         ✅ Pre-computed KPIs and reports
# MAGIC ```
# MAGIC
# MAGIC ### Internal Mechanism
# MAGIC
# MAGIC **Streaming Table:**
# MAGIC 1. On first update: process ALL existing data from the source
# MAGIC 2. On subsequent updates: process only NEW data since the last checkpoint
# MAGIC 3. Checkpoint state is managed internally by SDP (no manual watermarks)
# MAGIC 4. Rows are never re-processed (exactly-once guarantee)
# MAGIC
# MAGIC **Materialized View:**
# MAGIC 1. On every update: re-execute the full SQL query
# MAGIC 2. SDP uses **incremental maintenance** where possible (optimized internally)
# MAGIC 3. The result replaces the previous version atomically
# MAGIC 4. Always reflects the current state of upstream tables

# COMMAND ----------

# DBTITLE 1,Section C Intro
# MAGIC %md
# MAGIC ## C. SDP SQL Syntax — The Declarative Language
# MAGIC
# MAGIC ### What Happens Here
# MAGIC We examine the SQL syntax for defining Streaming Tables and Materialized Views. This is the code that goes into **pipeline notebooks** — special notebooks that SDP executes (not run directly).
# MAGIC
# MAGIC > **Important:** The SQL examples in this section use SDP-specific syntax (`CREATE OR REFRESH STREAMING TABLE`, `CONSTRAINT ... EXPECT ...`). These statements **cannot be run directly** in a regular notebook. They are executed by the SDP engine when a pipeline update is triggered. We show them here for learning, and will create actual pipeline notebooks in Section E.
# MAGIC
# MAGIC ### C1. Bronze Layer — Streaming Table from Files
# MAGIC
# MAGIC Ingesting raw CSV files from a Volume using `cloud_files()` (Auto Loader):
# MAGIC
# MAGIC ```sql
# MAGIC -- Bronze: Ingest raw customer data from CSV files in Volume
# MAGIC CREATE OR REFRESH STREAMING TABLE bronze_customers
# MAGIC COMMENT 'Raw customer data ingested from CSV files'
# MAGIC AS SELECT
# MAGIC   *,
# MAGIC   current_timestamp() AS ingested_at,
# MAGIC   _metadata.file_path AS source_file
# MAGIC FROM cloud_files(
# MAGIC   '/Volumes/dbacademy/labuser2/raw_data/csv/customers',
# MAGIC   'csv',
# MAGIC   map('header', 'true', 'inferSchema', 'true')
# MAGIC );
# MAGIC ```
# MAGIC
# MAGIC ### Syntax Breakdown
# MAGIC
# MAGIC | Component | Purpose |
# MAGIC |---|---|
# MAGIC | `CREATE OR REFRESH` | Create if new, refresh if exists (idempotent) |
# MAGIC | `STREAMING TABLE` | Append-only, incremental processing |
# MAGIC | `cloud_files()` | Auto Loader function — tracks processed files automatically |
# MAGIC | `_metadata.file_path` | Built-in metadata column showing source file origin |
# MAGIC | `current_timestamp()` | Adds ingestion timestamp for lineage tracking |

# COMMAND ----------

# DBTITLE 1,C2 Silver Syntax
# MAGIC %md
# MAGIC ### C2. Silver Layer — Streaming Table with Expectations
# MAGIC
# MAGIC Cleaning and validating data with built-in quality rules:
# MAGIC
# MAGIC ```sql
# MAGIC -- Silver: Clean customers with data quality expectations
# MAGIC CREATE OR REFRESH STREAMING TABLE silver_customers (
# MAGIC   -- Data Quality Expectations
# MAGIC   CONSTRAINT valid_customer_id  EXPECT (customer_id IS NOT NULL) ON VIOLATION DROP ROW,
# MAGIC   CONSTRAINT valid_email        EXPECT (email RLIKE '^[a-zA-Z0-9._%+-]+@') ON VIOLATION DROP ROW,
# MAGIC   CONSTRAINT valid_name         EXPECT (name IS NOT NULL AND LENGTH(name) > 1)
# MAGIC )
# MAGIC COMMENT 'Cleaned customer data with quality enforcement'
# MAGIC AS SELECT
# MAGIC   customer_id,
# MAGIC   INITCAP(name) AS name,
# MAGIC   LOWER(email) AS email,
# MAGIC   UPPER(state) AS state,
# MAGIC   city,
# MAGIC   ingested_at
# MAGIC FROM STREAM(LIVE.bronze_customers);
# MAGIC ```
# MAGIC
# MAGIC ### Expectation Actions
# MAGIC
# MAGIC | Action | What Happens | Use When |
# MAGIC |---|---|---|
# MAGIC | `EXPECT (condition)` | Log violation, **keep** the row | Monitoring only (soft rule) |
# MAGIC | `EXPECT ... ON VIOLATION DROP ROW` | **Drop** the row silently | Data quality filtering |
# MAGIC | `EXPECT ... ON VIOLATION FAIL UPDATE` | **Abort** the entire pipeline update | Critical data integrity |
# MAGIC
# MAGIC ### Key Syntax Elements
# MAGIC
# MAGIC | Element | Purpose |
# MAGIC |---|---|
# MAGIC | `STREAM(LIVE.table)` | Read incrementally from an upstream Streaming Table |
# MAGIC | `LIVE.table` | Reference another table in the same pipeline |
# MAGIC | `CONSTRAINT name EXPECT (...)` | Named data quality rule with metrics tracking |
# MAGIC | `ON VIOLATION DROP ROW` | Silently drop rows that fail the expectation |

# COMMAND ----------

# DBTITLE 1,C3 Gold Syntax
# MAGIC %md
# MAGIC ### C3. Gold Layer — Materialized Views for Aggregation
# MAGIC
# MAGIC Pre-computed business metrics that refresh on each pipeline update:
# MAGIC
# MAGIC ```sql
# MAGIC -- Gold: Revenue by product category (refreshed each update)
# MAGIC CREATE OR REFRESH MATERIALIZED VIEW gold_revenue_by_category
# MAGIC COMMENT 'Monthly revenue by product category'
# MAGIC AS SELECT
# MAGIC   p.category,
# MAGIC   DATE_TRUNC('month', o.order_date) AS month,
# MAGIC   COUNT(DISTINCT o.order_id) AS total_orders,
# MAGIC   ROUND(SUM(o.amount), 2) AS total_revenue,
# MAGIC   ROUND(AVG(o.amount), 2) AS avg_order_value
# MAGIC FROM LIVE.silver_orders o
# MAGIC JOIN LIVE.silver_products p ON o.product_id = p.product_id
# MAGIC GROUP BY p.category, DATE_TRUNC('month', o.order_date);
# MAGIC ```
# MAGIC
# MAGIC ### Why Materialized View for Gold?
# MAGIC
# MAGIC | Reason | Explanation |
# MAGIC |---|---|
# MAGIC | **Aggregations** | `SUM`, `COUNT`, `AVG` need the full dataset, not just new rows |
# MAGIC | **JOINs** | Joining Silver tables requires reading both sides |
# MAGIC | **Correctness** | If Silver data is corrected, Gold automatically reflects it |
# MAGIC | **Performance** | Pre-computed results serve dashboards instantly (no runtime aggregation) |

# COMMAND ----------

# DBTITLE 1,Section D Intro
# MAGIC %md
# MAGIC ## D. Auto Loader — `cloud_files()` Deep Dive
# MAGIC
# MAGIC ### What Is Auto Loader?
# MAGIC Auto Loader is Databricks' recommended approach for ingesting files from cloud storage (Volumes, S3, ADLS, GCS). It automatically discovers and tracks new files, avoiding reprocessing.
# MAGIC
# MAGIC ### How It Works
# MAGIC
# MAGIC ```
# MAGIC ┌─────────────┐    ┌───────────────┐    ┌───────────────┐
# MAGIC │  New Files  │──▶│  Auto Loader   │──▶│  Streaming    │
# MAGIC │  in Volume  │    │  (cloud_files) │    │  Table (ST)   │
# MAGIC └─────────────┘    ├───────────────┤    └───────────────┘
# MAGIC                      │ • Discovers    │
# MAGIC                      │   new files    │
# MAGIC                      │ • Tracks state │
# MAGIC                      │ • Schema infer │
# MAGIC                      │ • Exactly-once │
# MAGIC                      └───────────────┘
# MAGIC ```
# MAGIC
# MAGIC ### `cloud_files()` Configuration Options
# MAGIC
# MAGIC | Option | Description | Example |
# MAGIC |---|---|---|
# MAGIC | `format` | File format | `'csv'`, `'json'`, `'parquet'`, `'avro'` |
# MAGIC | `header` | CSV has header row | `'true'` |
# MAGIC | `inferSchema` | Auto-detect column types | `'true'` |
# MAGIC | `cloudFiles.schemaHints` | Override inferred types | `'price DOUBLE, qty INT'` |
# MAGIC | `cloudFiles.schemaEvolutionMode` | Handle new columns | `'addNewColumns'`, `'rescue'`, `'none'` |
# MAGIC | `rescuedDataColumn` | Capture schema-mismatched data | `'_rescued_data'` (see Lab 2) |
# MAGIC
# MAGIC ### Schema Evolution Modes
# MAGIC
# MAGIC | Mode | Behavior | Use When |
# MAGIC |---|---|---|
# MAGIC | `addNewColumns` | Automatically adds new columns to the table | Source schema changes over time |
# MAGIC | `rescue` | Routes unknown columns to `_rescued_data` | Strict schema, flexible ingestion |
# MAGIC | `none` | Ignore new columns (default) | Schema is fixed |
# MAGIC | `failOnNewColumns` | Fail the pipeline on new columns | Zero-tolerance for schema drift |
# MAGIC
# MAGIC ### Example with Full Options
# MAGIC
# MAGIC ```sql
# MAGIC CREATE OR REFRESH STREAMING TABLE bronze_orders
# MAGIC AS SELECT
# MAGIC   *,
# MAGIC   _metadata.file_path AS source_file,
# MAGIC   _metadata.file_modification_time AS file_modified_at,
# MAGIC   current_timestamp() AS ingested_at
# MAGIC FROM cloud_files(
# MAGIC   '/Volumes/dbacademy/labuser2/raw_data/parquet/orders',
# MAGIC   'parquet',
# MAGIC   map(
# MAGIC     'cloudFiles.schemaEvolutionMode', 'addNewColumns',
# MAGIC     'cloudFiles.inferColumnTypes', 'true'
# MAGIC   )
# MAGIC );
# MAGIC ```

# COMMAND ----------

# DBTITLE 1,Section E Intro
# MAGIC %md
# MAGIC ## E. Building a Complete Pipeline — Hands-On
# MAGIC
# MAGIC ### What Happens Here
# MAGIC We create a **complete SDP pipeline** with:
# MAGIC - 3 Bronze Streaming Tables (Auto Loader from Volume files)
# MAGIC - 3 Silver Streaming Tables (with data quality expectations)
# MAGIC - 3 Gold Materialized Views (business aggregations)
# MAGIC
# MAGIC This involves:
# MAGIC 1. Writing the pipeline SQL notebook
# MAGIC 2. Creating the pipeline configuration via SDK
# MAGIC 3. Triggering a pipeline update
# MAGIC 4. Monitoring the results
# MAGIC
# MAGIC ### E1. Creating the Pipeline Notebook
# MAGIC
# MAGIC Pipeline notebooks contain **only SDP declarations** — no imperative code, no `spark.sql()`, no `print()`. Each cell is a table or view definition.

# COMMAND ----------

# DBTITLE 1,Create Pipeline Notebook
# ============================================================
# E1. Create the SDP pipeline notebook
# ============================================================
# This notebook contains ALL the SDP SQL declarations for
# the Bronze → Silver → Gold Medallion Architecture.
# It will be executed by the SDP engine, not directly.
# ============================================================

from databricks.sdk.service.workspace import ImportFormat, Language

pipeline_notebook_content = f"""
-- Databricks notebook source

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # E-Commerce Medallion Pipeline (SDP)
-- MAGIC 
-- MAGIC Lakeflow Spark Declarative Pipeline implementing Bronze → Silver → Gold
-- MAGIC for e-commerce data stored in Unity Catalog Volumes.

-- COMMAND ----------

-- ============================================================
-- BRONZE LAYER: Raw ingestion from Volume files
-- ============================================================

-- Bronze: Customers from CSV
CREATE OR REFRESH STREAMING TABLE bronze_customers
COMMENT 'Raw customer data ingested from CSV files via Auto Loader'
AS SELECT
  *,
  current_timestamp() AS ingested_at,
  _metadata.file_path AS source_file
FROM cloud_files(
  '/Volumes/{CATALOG}/{SOURCE_SCHEMA}/raw_data/csv/customers',
  'csv',
  map('header', 'true', 'inferSchema', 'true')
);

-- COMMAND ----------

-- Bronze: Products from JSON
CREATE OR REFRESH STREAMING TABLE bronze_products
COMMENT 'Raw product catalog ingested from JSON files via Auto Loader'
AS SELECT
  *,
  current_timestamp() AS ingested_at,
  _metadata.file_path AS source_file
FROM cloud_files(
  '/Volumes/{CATALOG}/{SOURCE_SCHEMA}/raw_data/json/products',
  'json',
  map('inferSchema', 'true')
);

-- COMMAND ----------

-- Bronze: Orders from Parquet
CREATE OR REFRESH STREAMING TABLE bronze_orders
COMMENT 'Raw order transactions ingested from Parquet files via Auto Loader'
AS SELECT
  *,
  current_timestamp() AS ingested_at,
  _metadata.file_path AS source_file
FROM cloud_files(
  '/Volumes/{CATALOG}/{SOURCE_SCHEMA}/raw_data/parquet/orders',
  'parquet'
);

-- COMMAND ----------

-- ============================================================
-- SILVER LAYER: Cleaned, deduplicated, quality-enforced
-- ============================================================

-- Silver: Customers (dedup + quality rules)
CREATE OR REFRESH MATERIALIZED VIEW silver_customers (
  CONSTRAINT valid_customer_id  EXPECT (customer_id IS NOT NULL)    ON VIOLATION DROP ROW,
  CONSTRAINT valid_email        EXPECT (email IS NOT NULL)          ON VIOLATION DROP ROW,
  CONSTRAINT valid_name         EXPECT (name IS NOT NULL)           ON VIOLATION DROP ROW
)
COMMENT 'Cleaned customer data: deduped, null-filtered, standardized'
AS SELECT
  customer_id,
  INITCAP(name) AS name,
  LOWER(email) AS email,
  UPPER(state) AS state,
  city,
  ingested_at
FROM LIVE.bronze_customers
QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY ingested_at DESC) = 1;

-- COMMAND ----------

-- Silver: Products (validated pricing)
CREATE OR REFRESH MATERIALIZED VIEW silver_products (
  CONSTRAINT valid_product_id   EXPECT (product_id IS NOT NULL)     ON VIOLATION DROP ROW,
  CONSTRAINT valid_price        EXPECT (price > 0)                  ON VIOLATION DROP ROW,
  CONSTRAINT valid_category     EXPECT (category IS NOT NULL)
)
COMMENT 'Validated product catalog: positive prices, non-null categories'
AS SELECT
  product_id,
  INITCAP(product_name) AS product_name,
  category,
  ROUND(price, 2) AS price,
  ingested_at
FROM LIVE.bronze_products
QUALIFY ROW_NUMBER() OVER (PARTITION BY product_id ORDER BY ingested_at DESC) = 1;

-- COMMAND ----------

-- Silver: Orders (enriched with date parts)
CREATE OR REFRESH STREAMING TABLE silver_orders (
  CONSTRAINT valid_order_id     EXPECT (order_id IS NOT NULL)       ON VIOLATION DROP ROW,
  CONSTRAINT valid_amount       EXPECT (total_amount > 0)                 ON VIOLATION DROP ROW,
  CONSTRAINT valid_customer     EXPECT (customer_id IS NOT NULL)    ON VIOLATION DROP ROW
)
COMMENT 'Cleaned orders: positive amounts, valid foreign keys, date enrichment'
AS SELECT
  order_id,
  customer_id,
  product_id,
  total_amount,
  order_date,
  YEAR(order_date) AS order_year,
  MONTH(order_date) AS order_month,
  payment_method,
  ingested_at
FROM STREAM(LIVE.bronze_orders);

-- COMMAND ----------

-- ============================================================
-- GOLD LAYER: Business-ready aggregations (Materialized Views)
-- ============================================================

-- Gold: Revenue by product category per month
CREATE OR REFRESH MATERIALIZED VIEW gold_revenue_by_category
COMMENT 'Monthly revenue and order counts by product category'
AS SELECT
  p.category,
  o.order_year,
  o.order_month,
  COUNT(DISTINCT o.order_id) AS total_orders,
  ROUND(SUM(o.total_amount), 2) AS total_revenue,
  ROUND(AVG(o.total_amount), 2) AS avg_order_value
FROM LIVE.silver_orders o
JOIN LIVE.silver_products p ON o.product_id = p.product_id
GROUP BY p.category, o.order_year, o.order_month;

-- COMMAND ----------

-- Gold: Customer lifetime value
CREATE OR REFRESH MATERIALIZED VIEW gold_customer_lifetime_value
COMMENT 'Customer lifetime value with order count and last activity'
AS SELECT
  c.customer_id,
  c.name AS customer_name,
  c.email,
  c.state,
  c.city,
  COUNT(o.order_id) AS lifetime_orders,
  ROUND(SUM(o.total_amount), 2) AS lifetime_revenue,
  ROUND(AVG(o.total_amount), 2) AS avg_order_value,
  MIN(o.order_date) AS first_order_date,
  MAX(o.order_date) AS last_order_date
FROM LIVE.silver_customers c
LEFT JOIN LIVE.silver_orders o ON c.customer_id = o.customer_id
GROUP BY c.customer_id, c.name, c.email, c.state, c.city;

-- COMMAND ----------

-- Gold: Daily KPIs
CREATE OR REFRESH MATERIALIZED VIEW gold_daily_kpis
COMMENT 'Daily KPI summary for dashboards and monitoring'
AS SELECT
  o.order_date AS kpi_date,
  COUNT(DISTINCT o.order_id) AS orders_count,
  COUNT(DISTINCT o.customer_id) AS active_customers,
  ROUND(SUM(o.total_amount), 2) AS daily_revenue,
  ROUND(AVG(o.total_amount), 2) AS avg_order_value
FROM LIVE.silver_orders o
GROUP BY o.order_date;
"""

# Create pipeline notebook in the same directory as this lab notebook
_nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
_nb_dir = os.path.dirname(_nb_path)
pipeline_nb_path = f"{_nb_dir}/_pipeline_ecommerce_medallion"

try:
    w.workspace.delete(pipeline_nb_path)
except:
    pass

w.workspace.import_(
    path=pipeline_nb_path,
    content=base64.b64encode(pipeline_notebook_content.encode()).decode(),
    format=ImportFormat.SOURCE,
    language=Language.SQL,
    overwrite=True
)

print(f"Pipeline notebook created: {pipeline_nb_path}")
print(f"\nContains:")
print(f"  Bronze: 3 Streaming Tables  (CSV, JSON, Parquet via Auto Loader)")
print(f"  Silver: 1 Streaming Table + 2 Materialized Views (with 9 expectations)")
print(f"  Gold:   3 Materialized Views (revenue, CLV, daily KPIs)")

# COMMAND ----------

# DBTITLE 1,E2 Create Pipeline Intro
# MAGIC %md
# MAGIC ### E2. Creating the Pipeline via SDK
# MAGIC
# MAGIC Now we create the SDP pipeline itself. The pipeline configuration tells Databricks:
# MAGIC - Which **notebooks** contain the table definitions
# MAGIC - Which **catalog and schema** to publish tables into
# MAGIC - What **compute** to use
# MAGIC - Whether to run in **triggered** (batch) or **continuous** mode
# MAGIC
# MAGIC ### Pipeline Modes
# MAGIC
# MAGIC | Mode | Behavior | Use Case |
# MAGIC |---|---|---|
# MAGIC | **Triggered** | Runs once per update, processes all new data, then stops | Batch ETL (daily/hourly) |
# MAGIC | **Continuous** | Runs continuously, processing data as it arrives | Real-time streaming |

# COMMAND ----------

# MAGIC %md
# MAGIC ### SDP — Spark Declarative Pipelines
# MAGIC
# MAGIC **Full Form:** **S**park **D**eclarative **P**ipelines (formerly known as Delta Live Tables / DLT)
# MAGIC
# MAGIC **What is SDP?**
# MAGIC
# MAGIC Spark Declarative Pipelines (SDP) is Databricks' framework for building reliable, maintainable, and scalable ETL pipelines using a **declarative** approach — you define **what** your data should look like, and the SDP engine figures out **how** to execute it.
# MAGIC
# MAGIC | Aspect | Description |
# MAGIC |---|---|
# MAGIC | **Declarative** | You write `CREATE OR REFRESH STREAMING TABLE ...` or `CREATE OR REFRESH MATERIALIZED VIEW ...` — you never write imperative scheduling, checkpoint, or execution logic |
# MAGIC | **Automatic Dependency Resolution** | SDP reads `LIVE.table` / `STREAM(LIVE.table)` references and builds the execution DAG automatically (Bronze → Silver → Gold) |
# MAGIC | **Built-in Data Quality** | `CONSTRAINT ... EXPECT (...)` rules with actions: log, drop row, or fail the update |
# MAGIC | **Incremental Processing** | Streaming Tables process only **new** data using Auto Loader (`cloud_files()`) and checkpointing — no manual bookkeeping |
# MAGIC | **Managed Compute** | With `serverless=True`, SDP provisions and scales compute automatically |
# MAGIC | **Unity Catalog Integration** | Tables are published directly into a UC catalog and schema (`catalog` + `target`) |
# MAGIC
# MAGIC **Key Concepts:**
# MAGIC
# MAGIC | Concept | Purpose |
# MAGIC |---|---|
# MAGIC | **Streaming Table (ST)** | Append-only, incrementally processed table — ideal for Bronze/Silver layers |
# MAGIC | **Materialized View (MV)** | Fully recomputed on each update — ideal for Gold aggregations with `JOIN`, `GROUP BY` |
# MAGIC | **Expectations** | Named data quality constraints with metrics tracking |
# MAGIC | **Pipeline Update** | A single execution run that processes all tables in dependency order |
# MAGIC | **Development Mode** | Fast iteration: no retries, relaxed cluster sizing, reuses compute |
# MAGIC
# MAGIC > **In this notebook**, we define SDP declarations in a pipeline notebook (Section E), create the pipeline via SDK, trigger an update, and inspect the results.

# COMMAND ----------

# DBTITLE 1,Create Pipeline
# ============================================================
# E2. Create the SDP pipeline via SDK
# ============================================================
# The pipeline is a first-class Databricks resource with its
# own ID, configuration, and execution history.
# ============================================================

PIPELINE_NAME = f"Lab6_Ecommerce_{current_user.user_name.split('@')[0]}"

# Clean up any previous pipeline with the same name
for p in w.pipelines.list_pipelines(filter=f"name LIKE '{PIPELINE_NAME}'"):
    if p.name == PIPELINE_NAME:
        w.pipelines.delete(p.pipeline_id)
        print(f"Deleted previous pipeline: {p.pipeline_id}")

# Create the pipeline
pipeline = w.pipelines.create(
    name=PIPELINE_NAME,
    # Notebooks containing SDP declarations
    libraries=[
        PipelineLibrary(
            notebook=NotebookLibrary(
                path=pipeline_nb_path
            )
        )
    ],
    # Target catalog and schema (Unity Catalog)
    catalog=CATALOG,
    target=TARGET_SCHEMA,
    # Triggered mode (batch) — runs once per update
    continuous=False,
    # Development mode (faster iterations, no retries)
    development=True,
    # Serverless compute (recommended)
    serverless=True,
    # Channel: preview or current
    channel="CURRENT",
    # Photon acceleration
    photon=True
)

print(f"Pipeline created successfully!")
print(f"  Pipeline ID:   {pipeline.pipeline_id}")
print(f"  Pipeline Name: {PIPELINE_NAME}")
print(f"  Catalog:       {CATALOG}")
print(f"  Schema:        {TARGET_SCHEMA}")
print(f"  Mode:          Triggered (Development)")
print(f"  Compute:       Serverless + Photon")
print(f"  URL:           {w.config.host}/pipelines/{pipeline.pipeline_id}")

# COMMAND ----------

# DBTITLE 1,Observation E2
# MAGIC %md
# MAGIC **Observation:** The pipeline was created with key settings:
# MAGIC - **`catalog` + `target`:** Tables are published into `lakemeter_catalog.sdp` (Unity Catalog managed)
# MAGIC - **`development=True`:** Enables fast iteration mode — no automatic retries, relaxed cluster size, reuses compute between updates
# MAGIC - **`serverless=True`:** No cluster configuration needed — SDP manages compute automatically
# MAGIC - **`photon=True`:** Enables Photon vectorized execution engine for faster query processing
# MAGIC - **`continuous=False`:** Pipeline runs once per triggered update (batch mode)

# COMMAND ----------

# DBTITLE 1,Section F Intro
# MAGIC %md
# MAGIC ## F. Running a Pipeline Update
# MAGIC
# MAGIC ### What Happens Here
# MAGIC We trigger a **pipeline update** — the equivalent of "running" the pipeline. The SDP engine:
# MAGIC 1. Parses all notebook declarations
# MAGIC 2. Resolves the dependency graph (lineage)
# MAGIC 3. Provisions compute (serverless)
# MAGIC 4. Executes tables in dependency order (Bronze → Silver → Gold)
# MAGIC 5. Tracks data quality metrics for all expectations
# MAGIC
# MAGIC ### Update Types
# MAGIC
# MAGIC | Type | What It Does | When to Use |
# MAGIC |---|---|---|
# MAGIC | **Default (Refresh All)** | Process all tables in the pipeline | Regular scheduled runs |
# MAGIC | **Full Refresh** | Reprocess ALL data from scratch (ignore checkpoints) | Schema changes, data corrections |
# MAGIC | **Selective Refresh** | Refresh only specific tables | Targeted fixes, testing |

# COMMAND ----------

# DBTITLE 1,Drop Conflicting Tables
# ============================================================
# F0. Drop any existing tables that conflict with pipeline
# ============================================================
# The pipeline needs to own these table names. If they already
# exist as regular tables, the SDP engine will fail.
# ============================================================

tables_to_drop = [
    "bronze_customers", "bronze_products", "bronze_orders",
    "silver_customers", "silver_products", "silver_orders",
    "gold_revenue_by_category", "gold_customer_lifetime_value", "gold_daily_kpis"
]

for t in tables_to_drop:
    try:
        spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{TARGET_SCHEMA}.{t}")
        print(f"Dropped: {t}")
    except Exception as e:
        print(f"Skip {t}: {e}")

print("\nAll conflicting tables cleared. Pipeline can now create them.")

# COMMAND ----------

# DBTITLE 1,Trigger Pipeline Update
# ============================================================
# F1. Trigger a pipeline update and wait for completion
# ============================================================
# start_update() triggers the pipeline and returns immediately.
# We poll for completion using get_update().
# ============================================================

import time

print(f"Triggering pipeline update: {PIPELINE_NAME}")
print(f"Start time: {datetime.now().strftime('%H:%M:%S')}")
print("Waiting for SDP engine to complete...\n")

# Start the update
update_response = w.pipelines.start_update(
    pipeline_id=pipeline.pipeline_id,
    full_refresh=False   # Incremental (only new data)
)

update_id = update_response.update_id
print(f"Update ID: {update_id}")

# Poll for completion
while True:
    update_info = w.pipelines.get_update(
        pipeline_id=pipeline.pipeline_id,
        update_id=update_id
    )
    state = update_info.update.state
    print(f"  State: {state}  ({datetime.now().strftime('%H:%M:%S')})")
    
    if state in [UpdateInfoState.COMPLETED, UpdateInfoState.FAILED, 
                 UpdateInfoState.CANCELED]:
        break
    time.sleep(15)  # Check every 15 seconds

print(f"\nPipeline update {state}!")
print(f"Update URL: {w.config.host}/pipelines/{pipeline.pipeline_id}/updates/{update_id}")

# COMMAND ----------

# DBTITLE 1,Observation F
# MAGIC %md
# MAGIC **Observation:** The SDP engine automatically:
# MAGIC - Resolved the dependency graph: Bronze tables first, then Silver (which read from Bronze), then Gold (which read from Silver)
# MAGIC - Provisioned serverless compute for execution
# MAGIC - Tracked checkpoint state for all Streaming Tables (incremental on next run)
# MAGIC - Collected data quality metrics for all 9 expectations
# MAGIC - Published all tables into `lakemeter_catalog.sdp`

# COMMAND ----------

# DBTITLE 1,Section G Intro
# MAGIC %md
# MAGIC ## G. Monitoring Data Quality — Expectations Metrics
# MAGIC
# MAGIC ### What Happens Here
# MAGIC We query the **event log** to inspect data quality metrics from expectations. The SDP engine captures pass/fail counts for every expectation on every update — providing built-in data quality monitoring without external tools.
# MAGIC
# MAGIC ### Event Log
# MAGIC
# MAGIC The event log is a Delta table that SDP maintains for each pipeline. It contains:
# MAGIC - Flow progress (rows processed per table)
# MAGIC - Data quality metrics (expectations pass/fail counts)
# MAGIC - Update lifecycle events (start, complete, fail)
# MAGIC - Cluster events and compute metrics

# COMMAND ----------

# DBTITLE 1,Query Event Log
# ============================================================
# G1. Query the pipeline event log for data quality metrics
# ============================================================
# The event log captures expectations results for every
# pipeline update. This is the foundation for DQ dashboards.
# ============================================================

our_pipeline = next((p for p in w.pipelines.list_pipelines() if p.name and "Lab6_Ecommerce" in p.name), None)

if not our_pipeline:
    print("Pipeline 'Lab6_Ecommerce' not found. Run Section E to create it.")
else:
    try:
        events = w.pipelines.list_pipeline_events(
            pipeline_id=our_pipeline.pipeline_id,
            max_results=50
        )
        
        print(f"Data Quality Metrics from Pipeline Update")
        print(f"{'Table':<35} {'Rows Written':>15} {'Status'}")
        print("-" * 65)
        
        for event in events:
            if event.event_type == "flow_progress" and event.details:
                fp = getattr(event.details, 'flow_progress', None)
                if fp and hasattr(fp, 'data_quality'):
                    table_name = event.origin.flow_name if event.origin else "unknown"
                    dq = fp.data_quality
                    if dq and hasattr(dq, 'expectations'):
                        for exp in dq.expectations:
                            print(f"  {table_name:<33} {exp.name}: passed={exp.passed_records}, failed={exp.failed_records}")
                elif fp and hasattr(fp, 'metrics'):
                    table_name = event.origin.flow_name if event.origin else "unknown"
                    rows = fp.metrics.get('num_output_rows', 'N/A') if fp.metrics else 'N/A'
                    print(f"  {table_name:<33} {str(rows):>15} rows")
    except Exception as e:
        print(f"Event log query: {e}")
        print("\nNote: Event log access requires the pipeline to have completed at least one update.")

# COMMAND ----------

# DBTITLE 1,Query Tables via SQL
# ============================================================
# G2. Verify pipeline-created tables in Unity Catalog
# ============================================================
# All tables created by the pipeline are visible in UC
# and queryable by any user with appropriate permissions.
# ============================================================

display(spark.sql(f"SHOW TABLES IN {CATALOG}.{TARGET_SCHEMA} LIKE '*bronze*|*silver*|*gold*'"))

# COMMAND ----------

# DBTITLE 1,Verify Gold Tables
# Verify Gold Materialized View content
display(spark.sql(f"SELECT * FROM {CATALOG}.{TARGET_SCHEMA}.gold_daily_kpis ORDER BY kpi_date DESC LIMIT 10"))

# COMMAND ----------

# DBTITLE 1,Section H Intro
# MAGIC %md
# MAGIC ## H. Pipeline Management Operations
# MAGIC
# MAGIC ### What Happens Here
# MAGIC We explore common pipeline management tasks: listing pipelines, viewing update history, performing full refreshes, and editing pipeline configuration.
# MAGIC
# MAGIC ### Key SDK Operations
# MAGIC
# MAGIC | Operation | SDK Method | Use Case |
# MAGIC |---|---|---|
# MAGIC | **List** | `w.pipelines.list_pipelines()` | Find all pipelines in workspace |
# MAGIC | **Get** | `w.pipelines.get()` | Read pipeline config and state |
# MAGIC | **Update Config** | `w.pipelines.update()` | Change settings (notebooks, compute, etc.) |
# MAGIC | **Start Update** | `w.pipelines.start_update()` | Trigger a run (incremental or full refresh) |
# MAGIC | **Stop** | `w.pipelines.stop()` | Cancel a running update |
# MAGIC | **Delete** | `w.pipelines.delete()` | Remove pipeline and its metadata |
# MAGIC | **List Events** | `w.pipelines.list_pipeline_events()` | Query event log |

# COMMAND ----------

# DBTITLE 1,List and Inspect Pipelines
# ============================================================
# H1. List pipelines and inspect our pipeline's details
# ============================================================

# List all pipelines
all_pipelines = list(w.pipelines.list_pipelines())
print(f"Total pipelines in workspace: {len(all_pipelines)}")
print(f"\n{'Pipeline ID':<40} {'Name':<40} {'State'}")
print("-" * 95)
for p in all_pipelines[:10]:
    print(f"{p.pipeline_id:<40} {(p.name or 'unnamed')[:39]:<40} {p.state}")

# Get our pipeline's details
print(f"\n{'='*60}")
print(f"Our Pipeline Details")
print(f"{'='*60}")
our_pipeline = next((p for p in all_pipelines if p.name and "Lab6_Ecommerce" in p.name), None)
if not our_pipeline:
    print("  Pipeline 'Lab6_Ecommerce' not found. Run Section E to create it.")
else:
    details = w.pipelines.get(our_pipeline.pipeline_id)
    print(f"  Name:        {details.name}")
    print(f"  State:       {details.state}")
    print(f"  Catalog:     {details.spec.catalog}")
    print(f"  Schema:      {details.spec.target}")
    print(f"  Serverless:  {details.spec.serverless}")
    print(f"  Photon:      {details.spec.photon}")
    print(f"  Development: {details.spec.development}")
    print(f"  Continuous:  {details.spec.continuous}")

# COMMAND ----------

# DBTITLE 1,H2 Promote to Production
# MAGIC %md
# MAGIC ### H2. Promoting from Development to Production
# MAGIC
# MAGIC SDP pipelines have two modes:
# MAGIC
# MAGIC | Mode | Behavior | Use When |
# MAGIC |---|---|---|
# MAGIC | **Development** | Fast iteration, no auto-retries, relaxed compute | Building and testing |
# MAGIC | **Production** | Full retries, optimized compute, enhanced monitoring | Live workloads |
# MAGIC
# MAGIC To promote a pipeline to production, update `development=False`:
# MAGIC
# MAGIC ```python
# MAGIC # Switch from development to production mode
# MAGIC w.pipelines.update(
# MAGIC     pipeline_id=pipeline_id,
# MAGIC     name=pipeline_name,
# MAGIC     development=False,      # Production mode
# MAGIC     continuous=False,        # Triggered (batch)
# MAGIC     serverless=True,
# MAGIC     photon=True
# MAGIC )
# MAGIC ```
# MAGIC
# MAGIC ### Production Checklist
# MAGIC
# MAGIC - [ ] Set `development=False`
# MAGIC - [ ] Configure a Lakeflow Job to trigger the pipeline on schedule (Lab 5)
# MAGIC - [ ] Set up email/webhook notifications on the job
# MAGIC - [ ] Verify all expectations pass with production data
# MAGIC - [ ] Review the lineage graph in Unity Catalog
# MAGIC - [ ] Set appropriate UC permissions on output tables

# COMMAND ----------

# DBTITLE 1,Section I Intro
# MAGIC %md
# MAGIC ## I. Advanced Patterns
# MAGIC
# MAGIC ### I1. Change Data Capture (CDC) with `APPLY CHANGES INTO`
# MAGIC
# MAGIC For scenarios where you receive incremental changes (inserts, updates, deletes) from a source system, SDP provides `APPLY CHANGES INTO` — a declarative way to handle CDC without writing MERGE logic manually.
# MAGIC
# MAGIC ```sql
# MAGIC -- Apply CDC changes from a streaming source into a target table
# MAGIC CREATE OR REFRESH STREAMING TABLE customers_cdc;
# MAGIC
# MAGIC APPLY CHANGES INTO LIVE.customers_cdc
# MAGIC FROM STREAM(LIVE.bronze_customer_changes)
# MAGIC KEYS (customer_id)                         -- Business key
# MAGIC APPLY AS DELETE WHEN operation = 'DELETE'   -- Handle deletes
# MAGIC APPLY AS TRUNCATE WHEN operation = 'TRUNCATE'
# MAGIC SEQUENCE BY updated_at                     -- Ordering column
# MAGIC COLUMNS * EXCEPT (operation, _metadata)    -- Exclude CDC metadata
# MAGIC STORED AS SCD TYPE 2;                      -- Track history
# MAGIC ```
# MAGIC
# MAGIC ### CDC Options
# MAGIC
# MAGIC | Option | Description |
# MAGIC |---|---|
# MAGIC | `KEYS` | Business key columns for matching source to target |
# MAGIC | `SEQUENCE BY` | Column that determines record ordering (timestamp or version) |
# MAGIC | `APPLY AS DELETE WHEN` | Condition to identify delete records |
# MAGIC | `SCD TYPE 1` | Overwrite existing records (default) |
# MAGIC | `SCD TYPE 2` | Track full history with `__START_AT` and `__END_AT` columns |
# MAGIC | `COLUMNS`/`EXCEPT` | Select or exclude columns from the source |
# MAGIC
# MAGIC ### I2. Multiple Notebooks in One Pipeline
# MAGIC
# MAGIC A single pipeline can reference **multiple notebooks**, each containing different table definitions. This is useful for organizing code by domain:
# MAGIC
# MAGIC ```python
# MAGIC # Pipeline with multiple source notebooks
# MAGIC w.pipelines.create(
# MAGIC     name="Multi_Notebook_Pipeline",
# MAGIC     libraries=[
# MAGIC         PipelineLibrary(notebook=NotebookLibrary(path="/path/to/bronze_notebook")),
# MAGIC         PipelineLibrary(notebook=NotebookLibrary(path="/path/to/silver_notebook")),
# MAGIC         PipelineLibrary(notebook=NotebookLibrary(path="/path/to/gold_notebook")),
# MAGIC     ],
# MAGIC     catalog="dbacademy",
# MAGIC     target="labuser2",
# MAGIC     serverless=True
# MAGIC )
# MAGIC ```
# MAGIC
# MAGIC ### I3. Pipeline as a Lakeflow Job Task
# MAGIC
# MAGIC The most common production pattern: schedule a pipeline via a Lakeflow Job (Lab 5):
# MAGIC
# MAGIC ```python
# MAGIC from databricks.sdk.service.jobs import Task, PipelineTask
# MAGIC
# MAGIC # Add pipeline as a task in a Lakeflow Job
# MAGIC Task(
# MAGIC     task_key="run_etl_pipeline",
# MAGIC     pipeline_task=PipelineTask(
# MAGIC         pipeline_id="<pipeline-id>",
# MAGIC         full_refresh=False       # Incremental by default
# MAGIC     )
# MAGIC )
# MAGIC ```
# MAGIC
# MAGIC This combines the **scheduling power of Jobs** (cron, file arrival, retries, notifications) with the **declarative simplicity of SDP** (automatic dependencies, expectations, lineage).

# COMMAND ----------

# DBTITLE 1,Section J Intro
# MAGIC %md
# MAGIC ## J. Lineage and Governance
# MAGIC
# MAGIC ### What Happens Here
# MAGIC SDP automatically captures **data lineage** — the dependency graph between all tables in the pipeline. This lineage is registered in Unity Catalog and visible in the catalog explorer.
# MAGIC
# MAGIC ### Automatic Lineage Benefits
# MAGIC
# MAGIC | Benefit | Description |
# MAGIC |---|---|
# MAGIC | **Impact Analysis** | See which Gold tables are affected by a Bronze schema change |
# MAGIC | **Root Cause** | Trace a data quality issue back to the source file |
# MAGIC | **Compliance** | Audit trail showing data flow from raw to business-ready |
# MAGIC | **Documentation** | Self-documenting pipeline — lineage is always current |
# MAGIC
# MAGIC ### How SDP Captures Lineage
# MAGIC
# MAGIC ```
# MAGIC bronze_customers ──▶ silver_customers ──┬─▶ gold_customer_lifetime_value
# MAGIC bronze_products  ──▶ silver_products  ──┼─▶ gold_revenue_by_category
# MAGIC bronze_orders    ──▶ silver_orders    ──┴─▶ gold_daily_kpis
# MAGIC ```
# MAGIC
# MAGIC SDP parses the SQL definitions to determine that:
# MAGIC - `silver_customers` reads from `STREAM(LIVE.bronze_customers)` → dependency
# MAGIC - `gold_revenue_by_category` joins `LIVE.silver_orders` and `LIVE.silver_products` → two dependencies
# MAGIC - The entire graph is resolved and optimized before execution

# COMMAND ----------

# DBTITLE 1,View Pipeline Lineage
# ============================================================
# J1. View pipeline lineage (datasets in the pipeline)
# ============================================================
# The pipeline's datasets show the dependency structure
# that SDP resolved from the SQL declarations.
# ============================================================

our_pipeline = next((p for p in w.pipelines.list_pipelines() if p.name and "Lab6_Ecommerce" in p.name), None)

if not our_pipeline:
    print("Pipeline 'Lab6_Ecommerce' not found. Run Section E to create it.")
else:
    try:
        details = w.pipelines.get(our_pipeline.pipeline_id)
        
        print(f"Pipeline: {details.name}")
        print(f"State:    {details.state}")
        print(f"\nDatasets (Tables/Views) in Pipeline:")
        print(f"{'Dataset Name':<45} {'Type'}")
        print("-" * 60)
        
        if details.latest_updates:
            for update in details.latest_updates[:3]:
                print(f"\n  Update: {update.update_id[:20]}... State: {update.state}")
                
    except Exception as e:
        print(f"Pipeline details: {e}")

    # Query system tables for pipeline lineage
    print(f"\n{'='*60}")
    print(f"You can also view lineage in:")
    print(f"  1. Pipeline UI: {w.config.host}/pipelines/{our_pipeline.pipeline_id}")
    print(f"  2. Unity Catalog Explorer: navigate to any table > Lineage tab")
    print(f"  3. System tables: system.access.table_lineage")

# COMMAND ----------

# DBTITLE 1,Section K Intro
# MAGIC %md
# MAGIC ## K. Cleanup
# MAGIC
# MAGIC Remove the lab pipeline and its notebook to keep the workspace tidy. The tables created by the pipeline in `lakemeter_catalog.sdp` are preserved for downstream use.

# COMMAND ----------

# DBTITLE 1,Cleanup Lab Resources
# ============================================================
# K. Clean up lab-created pipeline and notebook
# ============================================================

# Find and delete the pipeline
our_pipeline = next((p for p in w.pipelines.list_pipelines() if p.name and "Lab6_Ecommerce" in p.name), None)
if our_pipeline:
    try:
        w.pipelines.delete(our_pipeline.pipeline_id)
        print(f"Deleted pipeline: {our_pipeline.name} (ID: {our_pipeline.pipeline_id})")
    except Exception as e:
        print(f"Pipeline cleanup: {e}")
else:
    print("No Lab6_Ecommerce pipeline found to delete.")

# Delete the pipeline notebook
try:
    _nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    _nb_dir = os.path.dirname(_nb_path)
    _pipeline_nb = f"{_nb_dir}/_pipeline_ecommerce_medallion"
    w.workspace.delete(_pipeline_nb)
    print(f"Deleted notebook: {_pipeline_nb}")
except Exception as e:
    print(f"Notebook cleanup: {e}")

print(f"\nCleanup complete! Pipeline and notebook removed.")
print(f"Tables in {CATALOG}.{TARGET_SCHEMA} are preserved.")

# COMMAND ----------

# DBTITLE 1,Summary
# MAGIC %md
# MAGIC ## Summary — Key Takeaways
# MAGIC
# MAGIC ### What We Learned
# MAGIC
# MAGIC | Section | Topic | Key Skill |
# MAGIC |---|---|---|
# MAGIC | **A** | Environment Setup | SDK installation and WorkspaceClient initialization |
# MAGIC | **B** | ST vs MV | Streaming Tables (incremental) vs Materialized Views (recomputed) |
# MAGIC | **C** | SDP SQL Syntax | `CREATE OR REFRESH STREAMING TABLE`, `MATERIALIZED VIEW`, `EXPECT` |
# MAGIC | **D** | Auto Loader | `cloud_files()` for file ingestion with schema evolution |
# MAGIC | **E** | Complete Pipeline | 9-table Medallion pipeline (Bronze → Silver → Gold) |
# MAGIC | **F** | Running Updates | `start_update()`, polling, incremental vs full refresh |
# MAGIC | **G** | Data Quality | Expectation metrics from the event log |
# MAGIC | **H** | Pipeline Management | List, inspect, promote dev → production |
# MAGIC | **I** | Advanced Patterns | CDC with `APPLY CHANGES INTO`, multi-notebook, Jobs integration |
# MAGIC | **J** | Lineage & Governance | Automatic dependency graph, Unity Catalog lineage |
# MAGIC
# MAGIC ### SDP vs Imperative — Decision Guide
# MAGIC
# MAGIC | Scenario | Use SDP | Use Imperative (Labs 1–5) |
# MAGIC |---|---|---|
# MAGIC | Standard Bronze → Silver → Gold | ✅ Ideal | ❌ Unnecessary complexity |
# MAGIC | File ingestion with schema evolution | ✅ Auto Loader + ST | Manual `read_files()` |
# MAGIC | Complex multi-step orchestration | ❌ Limited | ✅ Lakeflow Jobs DAG |
# MAGIC | CDC / incremental upserts | ✅ `APPLY CHANGES INTO` | Manual MERGE (Lab 4) |
# MAGIC | Data quality enforcement | ✅ Built-in `EXPECT` | Manual `WHERE` filters |
# MAGIC | Custom Python ML pipelines | ❌ SQL-focused | ✅ Notebook tasks |
# MAGIC
# MAGIC ### Production Best Practices
# MAGIC
# MAGIC 1. **Use Streaming Tables for ingestion** — they track checkpoints and handle exactly-once processing
# MAGIC 2. **Use Materialized Views for aggregation** — they automatically recompute when upstream data changes
# MAGIC 3. **Define expectations early** — data quality rules are cheapest to enforce at ingestion time
# MAGIC 4. **Start in development mode** — iterate fast, then promote with `development=False`
# MAGIC 5. **Schedule via Lakeflow Jobs** — combine Jobs scheduling with SDP declarative power (Lab 5)
# MAGIC 6. **Use `cloud_files()` for file sources** — Auto Loader handles file tracking, schema inference, and evolution
# MAGIC 7. **Leverage automatic lineage** — Unity Catalog lineage is free and always current
# MAGIC
# MAGIC ### How It All Connects
# MAGIC
# MAGIC ```
# MAGIC Lab 1 (Ingestion)  ──▶  Lab 5 (Jobs)  ──▶  Lab 6 (Pipelines)  ──▶  Lab 7 (Governance)
# MAGIC     Imperative           Orchestration       Declarative             Permissions
# MAGIC     CREATE TABLE         DAG + Schedule       ST + MV + EXPECT        GRANT + MASK
# MAGIC ```
# MAGIC
# MAGIC ### Next Steps
# MAGIC - **Lab 7 (Governance):** Unity Catalog permissions, column masking, and row-level security on the tables created here
