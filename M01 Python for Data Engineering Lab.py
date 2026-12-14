# Databricks notebook source
# MAGIC %md
# MAGIC # M01 Lab: Python for Data Engineering
# MAGIC
# MAGIC Build a Python-based data extraction and transformation program using CSV and JSON files. You will generate raw retail files, clean them with core Python, transform them with Pandas, and load the result into a relational database (SQLite).
# MAGIC
# MAGIC **Covers:** variables, data types and control flow, data structures, functions and lambdas, modules, file handling (CSV, JSON, text), exception handling and logging, Pandas, and connecting Python to a relational database.
# MAGIC
# MAGIC **Run order:** top to bottom. Default target: `lakemeter_catalog.data_ai_labs` (change it with the widgets).
# MAGIC
# MAGIC **Beginner guide:** new to these topics? Read the [M01 Python Beginner Guide](/#notebook/393711466382210) first for explanations, diagrams and analogies.
# MAGIC
# MAGIC **Quiz:** finished the lab? Test yourself with the [M01 Python Quiz](/#notebook/393711466382196).

# COMMAND ----------

# DBTITLE 1,Lab configuration
import os

dbutils.widgets.text("catalog", "lakemeter_catalog", "Catalog")
dbutils.widgets.text("schema", "data_ai_labs", "Schema")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`.raw_files")

BASE = f"/Volumes/{CATALOG}/{SCHEMA}/raw_files/m01/input"
OUT = f"/Volumes/{CATALOG}/{SCHEMA}/raw_files/m01/output"
os.makedirs(BASE, exist_ok=True)
os.makedirs(OUT, exist_ok=True)
print("Input folder :", BASE)
print("Output folder:", OUT)

# COMMAND ----------

# DBTITLE 1,Step 1 overview
# MAGIC %md
# MAGIC ## Step 1: Generate raw source files (CSV and JSON)
# MAGIC
# MAGIC We create two source files that mimic exports from an operational system:
# MAGIC * `customers.csv` with 50 customers, including deliberate quality issues (a missing email, an untrimmed city, a duplicate row)
# MAGIC * `orders.json` with 200 orders, including invalid amounts and orders for customers that do not exist

# COMMAND ----------

# DBTITLE 1,Generate source files
import csv
import json
import random
from datetime import date, timedelta

random.seed(42)
cities = ["Mumbai", "Pune", "Delhi", "Bengaluru", "Chennai", "Hyderabad"]
segments = ["Retail", "Wholesale", "Online"]
statuses = ["DELIVERED", "DELIVERED", "DELIVERED", "SHIPPED", "CANCELLED"]

customers = []
for i in range(1, 51):
    customers.append({
        "customer_id": i,
        "name": f"Customer {i:03d}",
        "email": f"customer{i}@example.com",
        "city": random.choice(cities),
        "segment": random.choice(segments),
        "signup_date": str(date(2025, 1, 1) + timedelta(days=random.randint(0, 364))),
    })

# Inject data quality issues
customers[5]["email"] = ""
customers[10]["city"] = "  pune "
customers.append(dict(customers[3]))  # duplicate row

with open(f"{BASE}/customers.csv", "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=list(customers[0].keys()))
    writer.writeheader()
    writer.writerows(customers)

orders = []
for oid in range(1001, 1201):
    orders.append({
        "order_id": oid,
        "customer_id": random.randint(1, 55),  # ids 51-55 do not exist
        "order_date": str(date(2026, 1, 1) + timedelta(days=random.randint(0, 180))),
        "amount": round(random.uniform(100, 5000), 2),
        "status": random.choice(statuses),
    })
orders[7]["amount"] = "N/A"
orders[15]["amount"] = None

with open(f"{BASE}/orders.json", "w") as f:
    json.dump(orders, f, indent=2)

print(os.listdir(BASE))

# COMMAND ----------

# DBTITLE 1,Step 2 overview
# MAGIC %md
# MAGIC ## Step 2: Python fundamentals and data structures
# MAGIC
# MAGIC Read the CSV with the built-in `csv` module and practise variables, data types, operators, control flow, lists, tuples, sets and dictionaries.

# COMMAND ----------

# DBTITLE 1,Fundamentals and data structures
with open(f"{BASE}/customers.csv") as f:
    rows = list(csv.DictReader(f))          # list of dicts

# Variables, data types and operators
total_rows = len(rows)                      # int
half = total_rows / 2                       # float
has_rows = total_rows > 0                   # bool
first_name = rows[0]["name"]                # str
print(type(total_rows).__name__, type(half).__name__, type(has_rows).__name__, type(first_name).__name__)

# List comprehension, set and tuple
city_list = [r["city"].strip().title() for r in rows]
unique_cities = set(city_list)
city_segment_pairs = {(r["city"].strip().title(), r["segment"]) for r in rows}  # set of tuples
print("Unique cities:", sorted(unique_cities))
print("Distinct city/segment pairs:", len(city_segment_pairs))

# Dictionary as a counter
segment_count = {}
for r in rows:
    segment_count[r["segment"]] = segment_count.get(r["segment"], 0) + 1
print("Customers per segment:", segment_count)

# Control flow: classify each record
issues = {"missing_email": 0, "untrimmed_city": 0, "ok": 0}
for r in rows:
    if not r["email"]:
        issues["missing_email"] += 1
    elif r["city"] != r["city"].strip():
        issues["untrimmed_city"] += 1
    else:
        issues["ok"] += 1
print("Quality check:", issues)

# Detect duplicates with a set
seen, duplicates = set(), []
for r in rows:
    if r["customer_id"] in seen:
        duplicates.append(r["customer_id"])
    seen.add(r["customer_id"])
print("Duplicate customer ids:", duplicates)

# COMMAND ----------

# DBTITLE 1,Step 3 overview
# MAGIC %md
# MAGIC ## Step 3: Functions, lambdas, modules, exception handling and logging
# MAGIC
# MAGIC Wrap the cleaning logic in reusable functions, handle bad values with `try/except`, and record what happened with the `logging` module.

# COMMAND ----------

# DBTITLE 1,Functions, exceptions and logging
import logging
import statistics

logger = logging.getLogger("m01_lab")
logger.setLevel(logging.INFO)
if not logger.handlers:
    handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)s | %(message)s"))
    logger.addHandler(handler)
logger.propagate = False


def parse_amount(value):
    """Convert an amount to float; invalid values become 0.0."""
    try:
        return float(value)
    except (TypeError, ValueError):
        logger.warning(f"Invalid amount {value!r}; defaulting to 0.0")
        return 0.0


def clean_customer(rec):
    """Standardise one customer record."""
    return {
        **rec,
        "customer_id": int(rec["customer_id"]),
        "city": rec["city"].strip().title(),
        "email": rec["email"] or None,
    }


def load_json(path):
    """Load a JSON file, returning an empty list if it is missing."""
    try:
        with open(path) as f:
            data = json.load(f)
        logger.info(f"Loaded {len(data)} records from {path}")
        return data
    except FileNotFoundError:
        logger.error(f"File not found: {path}")
        return []


clean_customers = [clean_customer(r) for r in rows]
raw_orders = load_json(f"{BASE}/orders.json")
load_json(f"{BASE}/does_not_exist.json")   # demonstrates the error path

clean_orders = [{**o, "amount": parse_amount(o["amount"])} for o in raw_orders]

# Lambda functions with filter / sorted / map
large_orders = list(filter(lambda o: o["amount"] > 4000, clean_orders))
top5 = sorted(clean_orders, key=lambda o: o["amount"], reverse=True)[:5]
amounts = list(map(lambda o: o["amount"], clean_orders))

logger.info(f"Large orders (> 4000): {len(large_orders)}")
logger.info(f"Mean order amount: {statistics.mean(amounts):.2f}")
for o in top5:
    print(o["order_id"], o["amount"])

# COMMAND ----------

# DBTITLE 1,Step 4 overview
# MAGIC %md
# MAGIC ## Step 4: Transform with Pandas and write CSV, JSON and text outputs
# MAGIC
# MAGIC Remove duplicates, standardise values, convert types, join orders to customers, separate orphan orders, aggregate revenue and write the results back to files.

# COMMAND ----------

# DBTITLE 1,Pandas transformation
import pandas as pd

cust_df = pd.read_csv(f"{BASE}/customers.csv")
ord_df = pd.read_json(f"{BASE}/orders.json")

# Cleansing
cust_df = cust_df.drop_duplicates().copy()
cust_df["city"] = cust_df["city"].str.strip().str.title()
cust_df["email"] = cust_df["email"].fillna("unknown@example.com")
cust_df["signup_date"] = pd.to_datetime(cust_df["signup_date"])

ord_df["amount"] = pd.to_numeric(ord_df["amount"], errors="coerce").fillna(0.0)
ord_df["order_date"] = pd.to_datetime(ord_df["order_date"])

# Join and split valid vs orphan orders
merged = ord_df.merge(cust_df, on="customer_id", how="left", indicator=True)
orphans = merged[merged["_merge"] == "left_only"][["order_id", "customer_id"]]
valid = merged[merged["_merge"] == "both"].drop(columns="_merge")

# Aggregate delivered revenue by city and segment
summary = (
    valid[valid["status"] == "DELIVERED"]
    .groupby(["city", "segment"], as_index=False)
    .agg(orders=("order_id", "count"), revenue=("amount", "sum"))
    .sort_values("revenue", ascending=False)
)
summary["revenue"] = summary["revenue"].round(2)

# Write outputs: CSV, JSON and a plain-text run report
summary.to_csv(f"{OUT}/city_segment_revenue.csv", index=False)
valid.to_json(f"{OUT}/clean_orders.json", orient="records", date_format="iso")
with open(f"{OUT}/run_report.txt", "w") as f:
    f.write(f"Customers after dedup : {len(cust_df)}\n")
    f.write(f"Orders read           : {len(ord_df)}\n")
    f.write(f"Valid orders          : {len(valid)}\n")
    f.write(f"Orphan orders         : {len(orphans)}\n")

print(open(f"{OUT}/run_report.txt").read())
display(summary)

# COMMAND ----------

# DBTITLE 1,Step 5 overview
# MAGIC %md
# MAGIC ## Step 5: Load into a relational database and query it from Python
# MAGIC
# MAGIC Python connects to relational databases through DB-API drivers (`sqlite3`, `psycopg2`, `pymysql`, `pyodbc`). We use the built-in `sqlite3` so no server is needed. Note the `?` placeholder: always pass values as parameters instead of building SQL strings, which prevents SQL injection.

# COMMAND ----------

# DBTITLE 1,Load and query SQLite
import sqlite3

DB_PATH = "/tmp/m01_retail.db"   # local disk; SQLite needs file locking
with sqlite3.connect(DB_PATH) as conn:
    cust_df.to_sql("customers", conn, if_exists="replace", index=False)
    valid[["order_id", "customer_id", "order_date", "amount", "status"]].to_sql(
        "orders", conn, if_exists="replace", index=False
    )

    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM customers")
    print("Customers in DB:", cur.fetchone()[0])

    # Parameterised query
    min_amount = 3000
    top_customers = pd.read_sql_query(
        """
        SELECT c.customer_id, c.name, c.city, COUNT(*) AS orders, ROUND(SUM(o.amount), 2) AS revenue
        FROM orders o JOIN customers c ON o.customer_id = c.customer_id
        WHERE o.amount >= ? AND o.status = 'DELIVERED'
        GROUP BY c.customer_id, c.name, c.city
        ORDER BY revenue DESC
        LIMIT 10
        """,
        conn,
        params=(min_amount,),
    )

display(top_customers)

# COMMAND ----------

# DBTITLE 1,Exercises
# MAGIC %md
# MAGIC ## Exercises
# MAGIC
# MAGIC 1. Write a function `validate_email(email)` that returns `True` only for values containing `@` and a `.` after it. Count the invalid emails in `cust_df`.
# MAGIC 2. Add a `month` column to `valid` and compute delivered revenue per month. Save it as `monthly_revenue.csv` in `OUT`.
# MAGIC 3. Write the orphan orders to `orphans.json` and log a `WARNING` with their count.
# MAGIC 4. In SQLite, write a parameterised query that returns all orders for a given city (passed as a parameter).
# MAGIC 5. Stretch: package the steps into one `run_pipeline(input_dir, output_dir)` function that returns the run report as a dictionary.