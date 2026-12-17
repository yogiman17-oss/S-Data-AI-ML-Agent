# Databricks notebook source
# MAGIC %md
# MAGIC # M08 Lab: Cloud Data Platforms and Architecture Design
# MAGIC
# MAGIC Understand and design an end-to-end cloud data engineering architecture. This is a design lab: you study the building blocks on AWS, Azure and Google Cloud, compare data lakes, warehouses and lakehouses, and then design an architecture for a retail business case using the worksheet provided. A reference solution is included at the end.
# MAGIC
# MAGIC **Covers:** cloud computing for data engineering, cloud data architecture, object storage (S3, ADLS, GCS), cloud warehouses (Redshift, Synapse, BigQuery), integration services (AWS Glue, Azure Data Factory, Google Cloud Dataflow), cloud pipeline architecture, and data lake vs data warehouse vs lakehouse.
# MAGIC
# MAGIC No code needs to run in this notebook.
# MAGIC
# MAGIC **Beginner guide:** new to these topics? Read the [M08 Cloud Data Platforms Beginner Guide](/#notebook/393711466382226) first for explanations, diagrams and analogies.
# MAGIC
# MAGIC **Quiz:** finished the lab? Test yourself with the [M08 Cloud Data Platforms Quiz](/#notebook/393711466382205).

# COMMAND ----------

# DBTITLE 1,Part 1 cloud computing
# MAGIC %md
# MAGIC ## Part 1: Cloud computing for data engineering
# MAGIC
# MAGIC | Concept | Meaning for data engineers |
# MAGIC | --- | --- |
# MAGIC | Elasticity | Scale compute up for a nightly load and back to zero afterwards; pay only for use |
# MAGIC | Separation of storage and compute | Keep data once in cheap object storage; attach different engines (Spark, SQL, ML) to it |
# MAGIC | Managed / serverless services | The provider runs infrastructure, patching and scaling (for example Glue, BigQuery, Databricks serverless) |
# MAGIC | IaaS / PaaS / SaaS | VMs you manage / managed platforms (Synapse, Redshift) / complete applications (Salesforce as a source) |
# MAGIC | Regions and availability zones | Keep data and compute in the same region for latency, cost (egress) and data residency |
# MAGIC | Shared responsibility | Provider secures the cloud; you secure your data, identities, networks and keys |
# MAGIC
# MAGIC **Typical cloud data architecture layers**
# MAGIC
# MAGIC ```
# MAGIC Sources --> Ingestion --> Storage (data lake) --> Processing --> Serving --> Consumers
# MAGIC   apps,      batch,        object storage,         ETL / ELT,     warehouse,   BI, ML,
# MAGIC   DBs,       streaming,    open formats            streaming      lakehouse,   apps, APIs
# MAGIC   SaaS,      CDC           (Parquet, Delta)                       feature store
# MAGIC   IoT
# MAGIC             Cross-cutting: governance and catalog, security (IAM, encryption, network),
# MAGIC                            orchestration, monitoring, cost management, CI/CD
# MAGIC ```

# COMMAND ----------

# DBTITLE 1,Part 2 services across clouds
# MAGIC %md
# MAGIC ## Part 2: Building blocks on AWS, Azure and Google Cloud
# MAGIC
# MAGIC | Capability | AWS | Azure | Google Cloud |
# MAGIC | --- | --- | --- | --- |
# MAGIC | Object storage | Amazon S3 | Azure Data Lake Storage Gen2 (Blob) | Google Cloud Storage |
# MAGIC | Cloud data warehouse | Amazon Redshift | Azure Synapse Analytics (dedicated SQL pools) / Microsoft Fabric Warehouse | Google BigQuery |
# MAGIC | Data integration / ETL | AWS Glue (Spark jobs, crawlers, Data Catalog) | Azure Data Factory (pipelines, copy activity, mapping data flows) | Google Cloud Dataflow (Apache Beam, batch and streaming) |
# MAGIC | Streaming ingestion | Amazon Kinesis, Amazon MSK | Azure Event Hubs | Google Pub/Sub |
# MAGIC | Orchestration | AWS Step Functions, MWAA (Airflow) | Data Factory triggers | Cloud Composer (Airflow) |
# MAGIC | Catalog / governance | Glue Data Catalog, Lake Formation | Microsoft Purview | Dataplex |
# MAGIC | Identity | IAM roles | Microsoft Entra ID, managed identities | Cloud IAM, service accounts |
# MAGIC | Lakehouse platform | Databricks on AWS | Azure Databricks | Databricks on Google Cloud |
# MAGIC
# MAGIC **Object storage** is the foundation: virtually unlimited, durable (eleven nines on S3 and GCS), cheap, with storage tiers (hot, cool, archive) and lifecycle rules.
# MAGIC
# MAGIC **Cloud warehouses** differ in how compute is provisioned: Redshift uses provisioned clusters or Redshift Serverless; Synapse dedicated SQL pools use DWUs, plus serverless SQL over the lake; BigQuery is serverless with on-demand (per TB scanned) or capacity pricing.
# MAGIC
# MAGIC **Integration services:** Glue is serverless Spark ETL plus a metadata catalog; Data Factory is a low-code orchestrator with 90+ connectors; Dataflow runs Apache Beam pipelines with one model for batch and streaming.

# COMMAND ----------

# DBTITLE 1,Part 3 lake vs warehouse vs lakehouse
# MAGIC %md
# MAGIC ## Part 3: Data lake vs data warehouse vs lakehouse
# MAGIC
# MAGIC | | Data lake | Data warehouse | Lakehouse |
# MAGIC | --- | --- | --- | --- |
# MAGIC | Data types | Any: structured, semi-structured, unstructured | Structured | Any |
# MAGIC | Storage format | Open files (CSV, JSON, Parquet) | Proprietary, managed | Open table formats (Delta Lake, Apache Iceberg) |
# MAGIC | Schema | Schema-on-read | Schema-on-write | Schema enforcement and evolution |
# MAGIC | Transactions | None (risk of corrupt or partial data) | ACID | ACID |
# MAGIC | Workloads | Data science, raw archive | BI and reporting | BI, SQL, data science, ML, streaming on one copy |
# MAGIC | Cost | Low storage cost | Higher, storage and compute often coupled | Low storage cost, elastic compute |
# MAGIC | Governance | Often weak ("data swamp") | Strong | Strong, unified (for example Unity Catalog) |
# MAGIC
# MAGIC **Two-tier legacy pattern:** land data in a lake, then copy a subset into a warehouse for BI. This duplicates data, adds ETL hops and creates staleness. **Lakehouse pattern:** a single governed copy in open formats serves every workload.

# COMMAND ----------

# DBTITLE 1,Part 4 pipeline patterns
# MAGIC %md
# MAGIC ## Part 4: Cloud-based data pipeline architecture patterns
# MAGIC
# MAGIC | Pattern | Description | When to use |
# MAGIC | --- | --- | --- |
# MAGIC | Batch ELT | Land files or extracts on a schedule, transform in the platform | Daily / hourly reporting |
# MAGIC | Streaming | Events from Kafka / Kinesis / Event Hubs processed continuously | Fraud detection, live dashboards, IoT |
# MAGIC | CDC | Database changes captured from logs and merged into the lake | Keep analytics in sync with OLTP systems without heavy extracts |
# MAGIC | Lambda | Separate batch and speed layers | Legacy; complex to maintain |
# MAGIC | Kappa / unified | One streaming engine for real-time and reprocessing | Modern streaming-first designs |
# MAGIC | Medallion | Bronze (raw) to Silver (clean) to Gold (business) layers | Lakehouse default (see M06) |
# MAGIC
# MAGIC **Design principles:** keep raw data immutable; make every step idempotent and rerunnable; separate environments (dev / test / prod); automate with CI/CD; monitor freshness and quality; encrypt at rest and in transit; use least-privilege access; tag resources for cost tracking.

# COMMAND ----------

# DBTITLE 1,Part 5 business case
# MAGIC %md
# MAGIC ## Part 5: Design exercise: ShopSmart retail
# MAGIC
# MAGIC **Business case.** ShopSmart is an Indian omnichannel retailer with 300 stores and an e-commerce app.
# MAGIC
# MAGIC | Source | Volume | Frequency |
# MAGIC | --- | --- | --- |
# MAGIC | Store POS transactions (SQL Server in each region) | 5 million rows / day | Near real time wanted |
# MAGIC | E-commerce clickstream (mobile and web events) | 50 million events / day | Streaming |
# MAGIC | Product and inventory master (SAP) | 200k products | Daily |
# MAGIC | Marketing spend (Google Ads, Meta Ads SaaS APIs) | Small | Daily |
# MAGIC | Customer support tickets with free text and images | 20k / day | Hourly |
# MAGIC
# MAGIC **Requirements**
# MAGIC 1. Store sales dashboards refreshed within 15 minutes.
# MAGIC 2. A daily demand forecasting model per store and product.
# MAGIC 3. Customer 360 for marketing, with PII protected (masking for analysts).
# MAGIC 4. Keep 7 years of history at low cost; data must stay in India (data residency).
# MAGIC 5. A natural-language assistant for store managers to ask questions about sales.
# MAGIC 6. Budget-conscious: compute should scale down outside business hours.

# COMMAND ----------

# DBTITLE 1,Part 6 design worksheet
# MAGIC %md
# MAGIC ## Part 6: Your design worksheet
# MAGIC
# MAGIC Pick **one** cloud (AWS, Azure or Google Cloud) and complete the worksheet. Edit this cell (double-click) to fill it in.
# MAGIC
# MAGIC | Layer | Your choice of services | Justification |
# MAGIC | --- | --- | --- |
# MAGIC | Cloud and region | | |
# MAGIC | Ingestion: POS (CDC) | | |
# MAGIC | Ingestion: clickstream (streaming) | | |
# MAGIC | Ingestion: SAP and SaaS APIs (batch) | | |
# MAGIC | Storage and table format | | |
# MAGIC | Processing (batch and streaming) | | |
# MAGIC | Data model and layers | | |
# MAGIC | Serving for BI | | |
# MAGIC | ML and forecasting | | |
# MAGIC | GenAI assistant | | |
# MAGIC | Governance, catalog and PII | | |
# MAGIC | Orchestration and monitoring | | |
# MAGIC | Security and networking | | |
# MAGIC | Cost controls | | |
# MAGIC
# MAGIC **Architecture diagram:** draw it (for example in draw.io or Excalidraw) or as text below.
# MAGIC
# MAGIC ```
# MAGIC <your diagram here>
# MAGIC ```
# MAGIC
# MAGIC **Discussion questions**
# MAGIC 1. Where would you use a data warehouse, and where a lakehouse? Can one platform meet all requirements?
# MAGIC 2. How do you meet the 15-minute freshness SLA without running compute 24/7 at full size?
# MAGIC 3. How do you prevent analysts from seeing raw phone numbers and emails?
# MAGIC 4. What happens if the clickstream volume triples during a festival sale?

# COMMAND ----------

# DBTITLE 1,Part 7 reference solution
# MAGIC %md
# MAGIC ## Part 7: Reference solution (Azure with Azure Databricks)
# MAGIC
# MAGIC Try the worksheet before reading this. Equivalent designs on AWS or Google Cloud are equally valid.
# MAGIC
# MAGIC ```
# MAGIC SQL Server POS ----CDC (Lakeflow Connect / ADF)-----\
# MAGIC Clickstream apps --Azure Event Hubs (Kafka API)------+--> Bronze (Delta on ADLS Gen2, Central India region)
# MAGIC SAP, Google/Meta Ads --Lakeflow Connect / ADF--------+        |  Lakeflow Spark Declarative Pipelines
# MAGIC Support tickets (text, images) --files to volume----/         v  (streaming + batch, expectations for quality)
# MAGIC                                                           Silver (clean, conformed, deduplicated)
# MAGIC                                                               |
# MAGIC                                                           Gold (star schema: fact_sales, dim_store, dim_product,
# MAGIC                                                                 dim_customer SCD2; customer 360; demand features)
# MAGIC                                                               |
# MAGIC           +-------------------+------------------+-----------+------------------+
# MAGIC           v                   v                  v                              v
# MAGIC    Databricks SQL       Power BI / AI/BI    Databricks ML: forecasting     Genie space / agent over Gold
# MAGIC    serverless warehouse  dashboards          (MLflow, scheduled job)        tables for store managers
# MAGIC
# MAGIC Cross-cutting: Unity Catalog (lineage, column masks on PII, row filters by region), Entra ID groups,
# MAGIC private endpoints, Key Vault, Lakeflow Jobs for orchestration, system tables for cost and monitoring.
# MAGIC ```
# MAGIC
# MAGIC | Requirement | How the design meets it |
# MAGIC | --- | --- |
# MAGIC | 15-minute dashboards | Streaming tables from Event Hubs and CDC; materialized views refreshed every 10 minutes; serverless SQL warehouse with auto-stop |
# MAGIC | Forecasting | Gold demand features feed a scheduled MLflow training and batch inference job |
# MAGIC | PII protection | Unity Catalog column masks on email and phone; analysts get `SELECT` on Gold only |
# MAGIC | 7-year history, low cost | Delta on ADLS with lifecycle tiering of old Bronze files to cool / archive storage |
# MAGIC | Data residency | All storage and compute in Azure Central India |
# MAGIC | NL assistant | Genie space on curated Gold tables with business definitions |
# MAGIC | Cost | Serverless compute that scales to zero, job compute for batch, budget policies and tags |
# MAGIC
# MAGIC **Alternative mapping:** on AWS use S3, DMS or Lakeflow Connect, Kinesis / MSK, Glue or Databricks, Redshift or Databricks SQL. On Google Cloud use GCS, Datastream, Pub/Sub, Dataflow or Databricks, BigQuery or Databricks SQL.