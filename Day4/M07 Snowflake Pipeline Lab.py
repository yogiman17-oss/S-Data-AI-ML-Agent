# Databricks notebook source
# MAGIC %md
# MAGIC # M07 Lab: Snowflake Cloud Data Platform
# MAGIC
# MAGIC Build a cloud-based data ingestion and transformation pipeline in Snowflake: load retail order files from stages, automate ingestion with Snowpipe, process changes with Streams and Tasks, and use Time Travel, Zero-Copy Cloning and Snowpark.
# MAGIC
# MAGIC **Important:** the SQL in this notebook is **Snowflake SQL**. It is written in markdown code blocks so it is not run on Databricks. Copy each block into a Snowflake worksheet (Snowsight) and run it there. You need a Snowflake trial or training account with the `SYSADMIN` role (and `ACCOUNTADMIN` for the external stage integration).
# MAGIC
# MAGIC **Covers:** Snowflake architecture and the three layers, virtual warehouses, databases / schemas / tables, internal and external stages, Snowpipe, Streams and Tasks, Time Travel and Zero-Copy Cloning, Snowflake SQL transformations, and Snowpark.
# MAGIC
# MAGIC **Beginner guide:** new to these topics? Read the [M07 Snowflake Beginner Guide](/#notebook/393711466382230) first for explanations, diagrams and analogies.
# MAGIC
# MAGIC **Quiz:** finished the lab? Test yourself with the [M07 Snowflake Quiz](/#notebook/393711466382204).

# COMMAND ----------

# DBTITLE 1,Step 1 architecture
# MAGIC %md
# MAGIC ## Step 1: Snowflake architecture
# MAGIC
# MAGIC Snowflake separates storage and compute in three layers:
# MAGIC
# MAGIC | Layer | Role |
# MAGIC | --- | --- |
# MAGIC | **Cloud services** | Authentication, metadata, query parsing and optimization, transactions, access control |
# MAGIC | **Query processing (compute)** | **Virtual warehouses**: independent MPP compute clusters that run queries. Each can be sized (XS to 6XL), suspended and resumed independently |
# MAGIC | **Database storage** | Data stored in compressed, columnar **micro-partitions** on cloud object storage, managed entirely by Snowflake |
# MAGIC
# MAGIC Because compute is separate, an ETL warehouse and a BI warehouse can read the same data at the same time without competing for resources.
# MAGIC
# MAGIC **Pipeline in this lab**
# MAGIC
# MAGIC ```
# MAGIC GENERATOR data --> internal stage (CSV) --COPY INTO / Snowpipe--> RAW_ORDERS
# MAGIC                                                                      | STREAM (changes)
# MAGIC                                                                      v
# MAGIC                                                    TASK (every 5 min, MERGE) --> ORDERS_CLEAN --> DAILY_SALES (view)
# MAGIC ```

# COMMAND ----------

# DBTITLE 1,Step 2 warehouse, database and schema
# MAGIC %md
# MAGIC ## Step 2: Virtual warehouse, database, schemas and tables
# MAGIC
# MAGIC Run in a Snowflake SQL worksheet:
# MAGIC
# MAGIC ```sql
# MAGIC USE ROLE SYSADMIN;
# MAGIC
# MAGIC -- Compute: auto-suspend after 60 s idle, auto-resume on the next query
# MAGIC CREATE WAREHOUSE IF NOT EXISTS LAB_WH
# MAGIC   WAREHOUSE_SIZE = 'XSMALL' AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE;
# MAGIC
# MAGIC CREATE DATABASE IF NOT EXISTS RETAIL_DB;
# MAGIC CREATE SCHEMA IF NOT EXISTS RETAIL_DB.RAW;
# MAGIC CREATE SCHEMA IF NOT EXISTS RETAIL_DB.CURATED;
# MAGIC USE WAREHOUSE LAB_WH;
# MAGIC USE SCHEMA RETAIL_DB.RAW;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE RAW_ORDERS (
# MAGIC   ORDER_ID     NUMBER,
# MAGIC   CUSTOMER_ID  NUMBER,
# MAGIC   CITY         STRING,
# MAGIC   ORDER_TS     TIMESTAMP_NTZ,
# MAGIC   AMOUNT       NUMBER(12,2),
# MAGIC   STATUS       STRING,
# MAGIC   _FILE_NAME   STRING,
# MAGIC   _LOADED_AT   TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
# MAGIC );
# MAGIC
# MAGIC -- Scale compute up for a heavy load, then back down
# MAGIC ALTER WAREHOUSE LAB_WH SET WAREHOUSE_SIZE = 'SMALL';
# MAGIC ALTER WAREHOUSE LAB_WH SET WAREHOUSE_SIZE = 'XSMALL';
# MAGIC SHOW WAREHOUSES LIKE 'LAB_WH';
# MAGIC ```

# COMMAND ----------

# DBTITLE 1,Step 3 internal stage load
# MAGIC %md
# MAGIC ## Step 3: Load data through an internal stage
# MAGIC
# MAGIC A **stage** is a location for files. **Internal stages** are managed by Snowflake; **external stages** point to S3, ADLS or GCS. We generate 5,000 sample orders, unload them to an internal stage as CSV (as a source system would deliver them), then load them with `COPY INTO`. You could also upload files with Snowsight (**Data > Add Data**) or `PUT file://orders.csv @ORDERS_STAGE` from SnowSQL.
# MAGIC
# MAGIC ```sql
# MAGIC CREATE OR REPLACE FILE FORMAT CSV_FMT
# MAGIC   TYPE = CSV SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"' NULL_IF = ('', 'NULL');
# MAGIC
# MAGIC CREATE OR REPLACE STAGE ORDERS_STAGE FILE_FORMAT = CSV_FMT;
# MAGIC
# MAGIC -- Produce a source file in the stage (simulated source extract)
# MAGIC COPY INTO @ORDERS_STAGE/batch1/orders_
# MAGIC FROM (
# MAGIC   SELECT SEQ4() + 1                                             AS ORDER_ID,
# MAGIC          UNIFORM(1, 500, RANDOM())                              AS CUSTOMER_ID,
# MAGIC          DECODE(UNIFORM(1, 5, RANDOM()), 1,'Mumbai', 2,'Pune', 3,'Delhi', 4,'Bengaluru', 'Chennai') AS CITY,
# MAGIC          DATEADD('minute', UNIFORM(0, 260000, RANDOM()), '2026-01-01'::TIMESTAMP_NTZ) AS ORDER_TS,
# MAGIC          UNIFORM(100, 8000, RANDOM())::NUMBER(12,2)             AS AMOUNT,
# MAGIC          DECODE(UNIFORM(1, 4, RANDOM()), 1,'delivered', 2,'SHIPPED', 3,'Delivered', 'cancelled') AS STATUS
# MAGIC   FROM TABLE(GENERATOR(ROWCOUNT => 5000))
# MAGIC )
# MAGIC FILE_FORMAT = (TYPE = CSV COMPRESSION = GZIP) HEADER = TRUE OVERWRITE = TRUE;
# MAGIC
# MAGIC LIST @ORDERS_STAGE;
# MAGIC
# MAGIC -- Load: COPY INTO tracks loaded files, so rerunning it does not load them twice
# MAGIC COPY INTO RAW_ORDERS (ORDER_ID, CUSTOMER_ID, CITY, ORDER_TS, AMOUNT, STATUS, _FILE_NAME)
# MAGIC FROM (SELECT t.$1, t.$2, t.$3, t.$4, t.$5, t.$6, METADATA$FILENAME FROM @ORDERS_STAGE/batch1/ t)
# MAGIC ON_ERROR = 'CONTINUE';
# MAGIC
# MAGIC SELECT COUNT(*) AS ROWS_LOADED, COUNT(DISTINCT _FILE_NAME) AS FILES FROM RAW_ORDERS;
# MAGIC ```
# MAGIC
# MAGIC **External stage (template).** An administrator creates a storage integration once; replace the placeholders, including the angle brackets, with your values:
# MAGIC
# MAGIC ```sql
# MAGIC USE ROLE ACCOUNTADMIN;
# MAGIC CREATE STORAGE INTEGRATION S3_INT
# MAGIC   TYPE = EXTERNAL_STAGE STORAGE_PROVIDER = 'S3' ENABLED = TRUE
# MAGIC   STORAGE_AWS_ROLE_ARN = '<iam_role_arn>'
# MAGIC   STORAGE_ALLOWED_LOCATIONS = ('s3://<bucket>/retail/');
# MAGIC DESC INTEGRATION S3_INT;   -- gives the IAM user and external id for the AWS trust policy
# MAGIC
# MAGIC USE ROLE SYSADMIN;
# MAGIC CREATE STAGE RETAIL_DB.RAW.S3_ORDERS_STAGE
# MAGIC   URL = 's3://<bucket>/retail/orders/' STORAGE_INTEGRATION = S3_INT FILE_FORMAT = RETAIL_DB.RAW.CSV_FMT;
# MAGIC ```

# COMMAND ----------

# DBTITLE 1,Step 4 Snowpipe
# MAGIC %md
# MAGIC ## Step 4: Snowpipe for continuous ingestion
# MAGIC
# MAGIC **Snowpipe** runs a `COPY INTO` statement automatically when new files arrive, using serverless compute (no warehouse needed). On external stages, `AUTO_INGEST = TRUE` reacts to cloud storage event notifications (S3 events via SQS, Azure Event Grid, GCS Pub/Sub). For internal stages, Snowpipe is triggered by the Snowpipe REST API or by `ALTER PIPE ... REFRESH`.
# MAGIC
# MAGIC ```sql
# MAGIC CREATE OR REPLACE PIPE ORDERS_PIPE AS
# MAGIC COPY INTO RAW_ORDERS (ORDER_ID, CUSTOMER_ID, CITY, ORDER_TS, AMOUNT, STATUS, _FILE_NAME)
# MAGIC FROM (SELECT t.$1, t.$2, t.$3, t.$4, t.$5, t.$6, METADATA$FILENAME FROM @ORDERS_STAGE/incoming/ t);
# MAGIC
# MAGIC -- A new file arrives (1,000 orders with ids after the first batch)
# MAGIC COPY INTO @ORDERS_STAGE/incoming/orders_
# MAGIC FROM (
# MAGIC   SELECT SEQ4() + 5001, UNIFORM(1, 500, RANDOM()),
# MAGIC          DECODE(UNIFORM(1, 5, RANDOM()), 1,'Mumbai', 2,'Pune', 3,'Delhi', 4,'Bengaluru', 'Chennai'),
# MAGIC          DATEADD('minute', UNIFORM(260000, 300000, RANDOM()), '2026-01-01'::TIMESTAMP_NTZ),
# MAGIC          UNIFORM(100, 8000, RANDOM())::NUMBER(12,2), 'delivered'
# MAGIC   FROM TABLE(GENERATOR(ROWCOUNT => 1000))
# MAGIC )
# MAGIC FILE_FORMAT = (TYPE = CSV COMPRESSION = GZIP) HEADER = TRUE OVERWRITE = TRUE;
# MAGIC
# MAGIC ALTER PIPE ORDERS_PIPE REFRESH;                     -- queue the staged files
# MAGIC SELECT SYSTEM$PIPE_STATUS('ORDERS_PIPE');
# MAGIC
# MAGIC -- After about a minute
# MAGIC SELECT * FROM TABLE(INFORMATION_SCHEMA.COPY_HISTORY(
# MAGIC   TABLE_NAME => 'RAW_ORDERS', START_TIME => DATEADD('hour', -1, CURRENT_TIMESTAMP())));
# MAGIC SELECT COUNT(*) FROM RAW_ORDERS;                    -- expect 6,000
# MAGIC ```

# COMMAND ----------

# DBTITLE 1,Step 5 streams and tasks
# MAGIC %md
# MAGIC ## Step 5: Streams and Tasks for incremental transformation
# MAGIC
# MAGIC * A **stream** records the row changes (inserts, updates, deletes) made to a table since the stream was last consumed: Snowflake's change data capture.
# MAGIC * A **task** runs SQL on a schedule or after another task. With `WHEN SYSTEM$STREAM_HAS_DATA(...)`, it only uses compute when there are new changes.
# MAGIC
# MAGIC ```sql
# MAGIC USE SCHEMA RETAIL_DB.CURATED;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ORDERS_CLEAN (
# MAGIC   ORDER_ID NUMBER PRIMARY KEY, CUSTOMER_ID NUMBER, CITY STRING, ORDER_TS TIMESTAMP_NTZ,
# MAGIC   ORDER_DATE DATE, AMOUNT NUMBER(12,2), STATUS STRING, UPDATED_AT TIMESTAMP_LTZ
# MAGIC );
# MAGIC
# MAGIC -- SHOW_INITIAL_ROWS makes the first read include the rows already in RAW_ORDERS
# MAGIC CREATE OR REPLACE STREAM RETAIL_DB.RAW.RAW_ORDERS_STREAM
# MAGIC   ON TABLE RETAIL_DB.RAW.RAW_ORDERS SHOW_INITIAL_ROWS = TRUE;
# MAGIC
# MAGIC CREATE OR REPLACE TASK RETAIL_DB.CURATED.MERGE_ORDERS_TASK
# MAGIC   WAREHOUSE = LAB_WH
# MAGIC   SCHEDULE = '5 MINUTE'
# MAGIC WHEN SYSTEM$STREAM_HAS_DATA('RETAIL_DB.RAW.RAW_ORDERS_STREAM')
# MAGIC AS
# MAGIC MERGE INTO RETAIL_DB.CURATED.ORDERS_CLEAN t
# MAGIC USING (
# MAGIC   SELECT ORDER_ID, CUSTOMER_ID, INITCAP(TRIM(CITY)) AS CITY, ORDER_TS, ORDER_TS::DATE AS ORDER_DATE,
# MAGIC          AMOUNT, UPPER(TRIM(STATUS)) AS STATUS
# MAGIC   FROM RETAIL_DB.RAW.RAW_ORDERS_STREAM
# MAGIC   WHERE METADATA$ACTION = 'INSERT' AND ORDER_ID IS NOT NULL AND AMOUNT > 0
# MAGIC   QUALIFY ROW_NUMBER() OVER (PARTITION BY ORDER_ID ORDER BY _LOADED_AT DESC) = 1
# MAGIC ) s
# MAGIC ON t.ORDER_ID = s.ORDER_ID
# MAGIC WHEN MATCHED THEN UPDATE SET t.STATUS = s.STATUS, t.AMOUNT = s.AMOUNT, t.UPDATED_AT = CURRENT_TIMESTAMP()
# MAGIC WHEN NOT MATCHED THEN INSERT (ORDER_ID, CUSTOMER_ID, CITY, ORDER_TS, ORDER_DATE, AMOUNT, STATUS, UPDATED_AT)
# MAGIC   VALUES (s.ORDER_ID, s.CUSTOMER_ID, s.CITY, s.ORDER_TS, s.ORDER_DATE, s.AMOUNT, s.STATUS, CURRENT_TIMESTAMP());
# MAGIC
# MAGIC ALTER TASK RETAIL_DB.CURATED.MERGE_ORDERS_TASK RESUME;   -- tasks are created suspended
# MAGIC EXECUTE TASK RETAIL_DB.CURATED.MERGE_ORDERS_TASK;        -- run now instead of waiting
# MAGIC
# MAGIC -- Check runs and results
# MAGIC SELECT NAME, STATE, SCHEDULED_TIME, ERROR_MESSAGE
# MAGIC FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(TASK_NAME => 'MERGE_ORDERS_TASK'))
# MAGIC ORDER BY SCHEDULED_TIME DESC LIMIT 5;
# MAGIC SELECT STATUS, COUNT(*) FROM ORDERS_CLEAN GROUP BY STATUS;   -- statuses are now standardised
# MAGIC
# MAGIC -- The stream is empty again once the task has consumed it
# MAGIC SELECT COUNT(*) FROM RETAIL_DB.RAW.RAW_ORDERS_STREAM;
# MAGIC ```

# COMMAND ----------

# DBTITLE 1,Step 6 transformations
# MAGIC %md
# MAGIC ## Step 6: Snowflake SQL transformations for reporting
# MAGIC
# MAGIC ```sql
# MAGIC CREATE OR REPLACE VIEW RETAIL_DB.CURATED.DAILY_SALES AS
# MAGIC SELECT ORDER_DATE, CITY,
# MAGIC        COUNT(*)              AS ORDERS,
# MAGIC        SUM(AMOUNT)           AS REVENUE,
# MAGIC        ROUND(AVG(AMOUNT), 2) AS AVG_ORDER_VALUE
# MAGIC FROM RETAIL_DB.CURATED.ORDERS_CLEAN
# MAGIC WHERE STATUS IN ('DELIVERED', 'SHIPPED')
# MAGIC GROUP BY ORDER_DATE, CITY;
# MAGIC
# MAGIC -- Monthly revenue with month-over-month growth and city rank
# MAGIC WITH MONTHLY AS (
# MAGIC   SELECT DATE_TRUNC('MONTH', ORDER_DATE) AS MONTH, CITY, SUM(REVENUE) AS REVENUE
# MAGIC   FROM RETAIL_DB.CURATED.DAILY_SALES GROUP BY 1, 2
# MAGIC )
# MAGIC SELECT MONTH, CITY, REVENUE,
# MAGIC        ROUND(100 * (REVENUE / LAG(REVENUE) OVER (PARTITION BY CITY ORDER BY MONTH) - 1), 1) AS MOM_GROWTH_PCT,
# MAGIC        RANK() OVER (PARTITION BY MONTH ORDER BY REVENUE DESC)                               AS CITY_RANK
# MAGIC FROM MONTHLY
# MAGIC ORDER BY MONTH, CITY_RANK;
# MAGIC ```

# COMMAND ----------

# DBTITLE 1,Step 7 time travel and cloning
# MAGIC %md
# MAGIC ## Step 7: Time Travel and Zero-Copy Cloning
# MAGIC
# MAGIC **Time Travel** lets you query, clone or restore data as it was at an earlier point (1 day by default, up to 90 days on Enterprise edition). **Zero-Copy Cloning** creates a copy of a table, schema or database instantly by sharing micro-partitions; storage is only used for data that changes afterwards.
# MAGIC
# MAGIC ```sql
# MAGIC USE SCHEMA RETAIL_DB.CURATED;
# MAGIC
# MAGIC -- An accidental update
# MAGIC UPDATE ORDERS_CLEAN SET AMOUNT = 0 WHERE CITY = 'Pune';
# MAGIC SET BAD_QUERY_ID = LAST_QUERY_ID();
# MAGIC
# MAGIC -- Query the table as it was before that statement
# MAGIC SELECT SUM(AMOUNT) FROM ORDERS_CLEAN BEFORE (STATEMENT => $BAD_QUERY_ID) WHERE CITY = 'Pune';
# MAGIC SELECT SUM(AMOUNT) FROM ORDERS_CLEAN WHERE CITY = 'Pune';     -- 0 now
# MAGIC
# MAGIC -- Repair it from history
# MAGIC CREATE OR REPLACE TABLE ORDERS_CLEAN_RESTORED CLONE ORDERS_CLEAN BEFORE (STATEMENT => $BAD_QUERY_ID);
# MAGIC ALTER TABLE ORDERS_CLEAN SWAP WITH ORDERS_CLEAN_RESTORED;
# MAGIC SELECT SUM(AMOUNT) FROM ORDERS_CLEAN WHERE CITY = 'Pune';     -- restored
# MAGIC
# MAGIC -- Query a past point by offset (seconds)
# MAGIC SELECT COUNT(*) FROM ORDERS_CLEAN AT (OFFSET => -60 * 5);
# MAGIC
# MAGIC -- UNDROP
# MAGIC DROP TABLE ORDERS_CLEAN_RESTORED;
# MAGIC UNDROP TABLE ORDERS_CLEAN_RESTORED;
# MAGIC DROP TABLE ORDERS_CLEAN_RESTORED;
# MAGIC
# MAGIC -- Zero-copy clone a whole database for a dev / test environment
# MAGIC CREATE OR REPLACE DATABASE RETAIL_DB_DEV CLONE RETAIL_DB;
# MAGIC SHOW TABLES IN DATABASE RETAIL_DB_DEV;
# MAGIC ```

# COMMAND ----------

# DBTITLE 1,Step 8 Snowpark
# MAGIC %md
# MAGIC ## Step 8: Introduction to Snowpark
# MAGIC
# MAGIC **Snowpark** lets you write DataFrame code in Python, Java or Scala that is translated to SQL and runs inside Snowflake's warehouses, so data never leaves the platform. Run this in a **Snowflake Python worksheet** (Snowsight: **+ > Python Worksheet**, handler `main`):
# MAGIC
# MAGIC ```python
# MAGIC import snowflake.snowpark as snowpark
# MAGIC from snowflake.snowpark.functions import col, sum as sum_, count, avg, round as round_
# MAGIC
# MAGIC
# MAGIC def main(session: snowpark.Session):
# MAGIC     orders = session.table("RETAIL_DB.CURATED.ORDERS_CLEAN")
# MAGIC
# MAGIC     customer_value = (orders
# MAGIC         .filter(col("STATUS") != "CANCELLED")
# MAGIC         .group_by("CUSTOMER_ID")
# MAGIC         .agg(count("ORDER_ID").alias("ORDERS"),
# MAGIC              sum_("AMOUNT").alias("LIFETIME_VALUE"),
# MAGIC              round_(avg("AMOUNT"), 2).alias("AVG_ORDER_VALUE")))
# MAGIC
# MAGIC     customer_value.write.mode("overwrite").save_as_table("RETAIL_DB.CURATED.CUSTOMER_VALUE")
# MAGIC     return customer_value.sort(col("LIFETIME_VALUE").desc()).limit(10)
# MAGIC ```
# MAGIC
# MAGIC The returned DataFrame is shown in the worksheet results. Compare this with PySpark in M05: the API is very similar.
# MAGIC
# MAGIC **Clean up** when you are done:
# MAGIC
# MAGIC ```sql
# MAGIC ALTER TASK RETAIL_DB.CURATED.MERGE_ORDERS_TASK SUSPEND;
# MAGIC DROP DATABASE IF EXISTS RETAIL_DB_DEV;
# MAGIC -- DROP DATABASE RETAIL_DB;  DROP WAREHOUSE LAB_WH;
# MAGIC ```

# COMMAND ----------

# DBTITLE 1,Exercises and comparison
# MAGIC %md
# MAGIC ## Exercises
# MAGIC
# MAGIC 1. Add a second task `REFRESH_CUSTOMER_VALUE_TASK` that runs `AFTER MERGE_ORDERS_TASK` and rebuilds the `CUSTOMER_VALUE` table (a task graph / DAG).
# MAGIC 2. Load a file that contains a bad row (text in the amount column) with `ON_ERROR = 'CONTINUE'` and find the rejected row with `VALIDATE(RAW_ORDERS, JOB_ID => '_last')`.
# MAGIC 3. Create a second warehouse `BI_WH` and run the reporting query on it while the task runs on `LAB_WH`. Check both in Query History.
# MAGIC 4. Use Time Travel to count `ORDERS_CLEAN` rows before the Snowpipe load.
# MAGIC 5. Stretch: convert the task's MERGE into a **Dynamic Table** with `TARGET_LAG = '5 minutes'`.
# MAGIC
# MAGIC ## Snowflake and Databricks equivalents
# MAGIC
# MAGIC | Snowflake | Databricks |
# MAGIC | --- | --- |
# MAGIC | Virtual warehouse | SQL warehouse / serverless compute |
# MAGIC | Internal / external stage | Unity Catalog volume / external location |
# MAGIC | COPY INTO, Snowpipe | COPY INTO, Auto Loader |
# MAGIC | Streams | Delta Change Data Feed |
# MAGIC | Tasks | Lakeflow Jobs |
# MAGIC | Dynamic Tables | Materialized views / Lakeflow Spark Declarative Pipelines |
# MAGIC | Time Travel, Zero-Copy Clone | Delta time travel, shallow / deep clone |
# MAGIC | Snowpark | PySpark |