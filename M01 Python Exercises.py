# Databricks notebook source
# MAGIC %md
# MAGIC # M01 Exercises: Python for Data Engineering
# MAGIC
# MAGIC Six hands-on tasks on core Python, files, exceptions, Pandas and databases. Each task has a To Do list, a cell for your solution, the answer, and a justification of why the answer is written that way.

# COMMAND ----------

# DBTITLE 1,How to use and To Do task list
# MAGIC %md
# MAGIC ## How to use this notebook
# MAGIC 1. Run the **Setup** cell once.
# MAGIC 2. For each task, read the **To Do** list and write your code in the **Your solution** cell.
# MAGIC 3. Only then run the **Answer** cell and read the **Justification** to compare approaches.
# MAGIC
# MAGIC Need a refresher? Read the [M01 Python Beginner Guide](/#notebook/393711466382210) or the [M01 lab](/#notebook/393711466382186).
# MAGIC
# MAGIC ## To Do task list
# MAGIC - [ ] Task 1: Data types and control flow (classify orders by size)
# MAGIC - [ ] Task 2: Functions, comprehensions and lambdas (clean cities, top orders)
# MAGIC - [ ] Task 3: File handling with CSV (write and read back)
# MAGIC - [ ] Task 4: JSON parsing with exception handling and logging
# MAGIC - [ ] Task 5: Pandas transformation (revenue per city)
# MAGIC - [ ] Task 6: Load into a relational database (SQLite) and query it

# COMMAND ----------

# DBTITLE 1,Setup
# Setup: sample retail data used by every task
import csv, json, logging, os

VOLUME_DIR = "/Volumes/lakemeter_catalog/data_ai_labs/raw_files/ex01"
os.makedirs(VOLUME_DIR, exist_ok=True)

orders = [
    {"order_id": 1, "city": " pune",       "amount": "1200.50", "status": "DELIVERED"},
    {"order_id": 2, "city": "Delhi ",      "amount": "450",     "status": "DELIVERED"},
    {"order_id": 3, "city": "mumbai",      "amount": "2500",    "status": "CANCELLED"},
    {"order_id": 4, "city": "PUNE",        "amount": "300.25",  "status": "DELIVERED"},
    {"order_id": 5, "city": "delhi",       "amount": "1999.99", "status": "SHIPPED"},
    {"order_id": 6, "city": "Mumbai",      "amount": "5000",    "status": "DELIVERED"},
    {"order_id": 7, "city": "Bengaluru",   "amount": "800",     "status": "DELIVERED"},
    {"order_id": 8, "city": " bengaluru ", "amount": "2000",    "status": "SHIPPED"},
]

raw_json_lines = [
    '{"order_id": 9, "city": "Pune", "amount": 700}',
    '{"order_id": 10, "city": "Delhi", "amount": }',
    'not json at all',
    '{"order_id": 11, "city": "Mumbai", "amount": 1500}',
]
print(f"{len(orders)} orders and {len(raw_json_lines)} JSON lines ready. Files will be written to {VOLUME_DIR}")

# COMMAND ----------

# DBTITLE 1,Task 1
# MAGIC %md
# MAGIC ### Task 1: Data types and control flow
# MAGIC The `amount` values in `orders` arrived as text. Classify every order by size.
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Convert each `amount` to a `float`
# MAGIC - [ ] Label each order `small` (below 500), `medium` (500 to below 2000) or `large` (2000 and above) with `if / elif / else`
# MAGIC - [ ] Count the orders per label in a dictionary called `size_counts`
# MAGIC - [ ] Print `size_counts`
# MAGIC
# MAGIC **Expected result:** `{'medium': 3, 'small': 2, 'large': 3}`

# COMMAND ----------

# DBTITLE 1,Task 1 - Your solution
# TODO Task 1: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 1 - Answer
size_counts = {}
for o in orders:
    amount = float(o["amount"])          # text -> number
    if amount < 500:
        size = "small"
    elif amount < 2000:
        size = "medium"
    else:
        size = "large"
    size_counts[size] = size_counts.get(size, 0) + 1

print(size_counts)

# COMMAND ----------

# DBTITLE 1,Task 1 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 1
# MAGIC - **`float()` first:** data from files and APIs often arrives as strings. Comparing `"450" < 500` raises a `TypeError`, so convert before comparing.
# MAGIC - **`if / elif / else`:** conditions are checked top to bottom and only the first true branch runs, so every order gets exactly one label.
# MAGIC - **Boundaries:** `< 500` and `< 2000` make 2000 (order 8) `large`, as required. Using `<=` is the most common mistake here.
# MAGIC - **`dict.get(key, 0) + 1`:** counts safely the first time a label appears without a `KeyError`. `collections.Counter` is an equally good alternative.

# COMMAND ----------

# DBTITLE 1,Task 2
# MAGIC %md
# MAGIC ### Task 2: Functions, comprehensions and lambdas
# MAGIC City names are inconsistent (`" pune"`, `"PUNE"`). Clean them and find the biggest orders.
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Write a function `clean_city(name)` that removes surrounding spaces and returns title case
# MAGIC - [ ] Build a list `cleaned`: a copy of each order with a cleaned city and a float amount (use a list comprehension)
# MAGIC - [ ] Print the sorted list of distinct cities
# MAGIC - [ ] Use `sorted()` with a `lambda` to find the `order_id`s of the 3 largest orders
# MAGIC
# MAGIC **Expected result:** `['Bengaluru', 'Delhi', 'Mumbai', 'Pune']` and `[6, 3, 8]`

# COMMAND ----------

# DBTITLE 1,Task 2 - Your solution
# TODO Task 2: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 2 - Answer
def clean_city(name: str) -> str:
    """Trim spaces and use title case, e.g. ' pune' -> 'Pune'."""
    return name.strip().title()

cleaned = [{**o, "city": clean_city(o["city"]), "amount": float(o["amount"])} for o in orders]

print(sorted({o["city"] for o in cleaned}))

top3 = [o["order_id"] for o in sorted(cleaned, key=lambda o: o["amount"], reverse=True)[:3]]
print(top3)

# COMMAND ----------

# DBTITLE 1,Task 2 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 2
# MAGIC - **A named function** for cleaning is reusable and testable; the same rule is applied everywhere instead of being copy-pasted.
# MAGIC - **`{**o, ...}`** creates a new dictionary, so the original `orders` stay untouched (raw data should never be silently modified).
# MAGIC - **Set comprehension `{...}`** removes duplicates; `sorted()` makes the output stable and easy to check.
# MAGIC - **`lambda o: o["amount"]`** is a tiny throwaway function telling `sorted` what to sort by; `reverse=True` gives largest first. Sorting the cleaned float values matters: sorting the original strings would put `"800"` above `"5000"`.

# COMMAND ----------

# DBTITLE 1,Task 3
# MAGIC %md
# MAGIC ### Task 3: File handling with CSV
# MAGIC Save the cleaned orders to a CSV file and prove it was written correctly.
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Write `cleaned` (from Task 2) to `f"{VOLUME_DIR}/orders_clean.csv"` with `csv.DictWriter`, including a header
# MAGIC - [ ] Read the file back with `csv.DictReader`
# MAGIC - [ ] `assert` that the number of rows read equals the number written
# MAGIC - [ ] Print the row count and the first row
# MAGIC
# MAGIC **Expected result:** `8 rows written and read back`, first row for order 1 in Pune

# COMMAND ----------

# DBTITLE 1,Task 3 - Your solution
# TODO Task 3: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 3 - Answer
path = f"{VOLUME_DIR}/orders_clean.csv"

with open(path, "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=["order_id", "city", "amount", "status"])
    writer.writeheader()
    writer.writerows(cleaned)

with open(path, newline="") as f:
    rows = list(csv.DictReader(f))

assert len(rows) == len(cleaned), "row count mismatch"
print(len(rows), "rows written and read back")
print(rows[0])

# COMMAND ----------

# DBTITLE 1,Task 3 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 3
# MAGIC - **`with open(...)`** closes the file automatically, even if an error happens, so the file is never left half-written or locked.
# MAGIC - **`newline=""`** is what the `csv` module documentation requires; without it you can get blank lines between rows on some systems.
# MAGIC - **`DictWriter` / `DictReader`** map columns by name, which is safer than relying on column positions.
# MAGIC - **The `assert`** is a simple reconciliation check: a pipeline should prove that what landed equals what was sent.
# MAGIC - Note: everything read back from CSV is text (`'1200.5'`), which is why typed formats like Parquet are preferred later in the course.

# COMMAND ----------

# DBTITLE 1,Task 4
# MAGIC %md
# MAGIC ### Task 4: JSON parsing with exception handling and logging
# MAGIC `raw_json_lines` contains some broken records. The program must not crash.
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Set up a logger with `logging`
# MAGIC - [ ] Parse each line with `json.loads` inside `try / except json.JSONDecodeError`
# MAGIC - [ ] Keep valid records in a list `valid` and count failures in `errors`
# MAGIC - [ ] Log a warning for every bad line (with its line number) and an info summary at the end
# MAGIC
# MAGIC **Expected result:** 2 valid records (orders 9 and 11) and 2 errors logged

# COMMAND ----------

# DBTITLE 1,Task 4 - Your solution
# TODO Task 4: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 4 - Answer
logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s", force=True)
log = logging.getLogger("ex01")

valid, errors = [], 0
for line_no, line in enumerate(raw_json_lines, start=1):
    try:
        valid.append(json.loads(line))
    except json.JSONDecodeError as e:
        errors += 1
        log.warning("line %d skipped: %s", line_no, e.msg)

log.info("parsed %d valid records, %d errors", len(valid), errors)
print(valid)

# COMMAND ----------

# DBTITLE 1,Task 4 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 4
# MAGIC - **Catch the specific exception** (`json.JSONDecodeError`), not a bare `except:`. A bare except would also hide real bugs such as a typo in a variable name.
# MAGIC - **Skip and record** bad rows instead of failing the whole batch: one broken record should not stop 10,000 good ones, but it must be visible.
# MAGIC - **`logging` instead of `print`:** log levels (INFO, WARNING, ERROR), timestamps and handlers let production jobs send messages to files or monitoring tools.
# MAGIC - **Line numbers in the warning** make the problem easy to trace back to the source.
# MAGIC - `force=True` resets any logging configuration the notebook already has, so the format is applied.

# COMMAND ----------

# DBTITLE 1,Task 5
# MAGIC %md
# MAGIC ### Task 5: Pandas transformation
# MAGIC Produce a revenue report per city with Pandas.
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Create a DataFrame `df` from `orders`
# MAGIC - [ ] Clean `city` with `.str.strip().str.title()` and convert `amount` to float
# MAGIC - [ ] Exclude `CANCELLED` orders
# MAGIC - [ ] Group by city, sum `amount` as `revenue`, sort highest first, and display the result
# MAGIC
# MAGIC **Expected result:** Mumbai 5000.00, Bengaluru 2800.00, Delhi 2449.99, Pune 1500.75

# COMMAND ----------

# DBTITLE 1,Task 5 - Your solution
# TODO Task 5: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 5 - Answer
import pandas as pd

df = pd.DataFrame(orders)
df["city"] = df["city"].str.strip().str.title()
df["amount"] = df["amount"].astype(float)

revenue = (df[df["status"] != "CANCELLED"]
           .groupby("city", as_index=False)["amount"].sum()
           .rename(columns={"amount": "revenue"})
           .sort_values("revenue", ascending=False))
display(revenue)

# COMMAND ----------

# DBTITLE 1,Task 5 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 5
# MAGIC - **Vectorized `.str` and `.astype`** operate on the whole column at once: shorter and much faster than looping over rows.
# MAGIC - **Filter before grouping:** cancelled order 3 (2,500) must not count as revenue; filtering first is the Pandas equivalent of SQL `WHERE` before `GROUP BY`.
# MAGIC - **Clean before grouping:** without cleaning, `" pune"` and `"PUNE"` would be two separate groups and Pune's revenue would be split.
# MAGIC - **`as_index=False`** keeps `city` as a normal column, which makes the result easy to save or join.
# MAGIC - Check: Mumbai only has order 6 (5,000) because order 3 is cancelled.

# COMMAND ----------

# DBTITLE 1,Task 6
# MAGIC %md
# MAGIC ### Task 6: Load into a relational database and query it
# MAGIC Load the cleaned DataFrame into SQLite and let SQL do the aggregation.
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Connect to the SQLite database file `/tmp/ex01_shop.db`
# MAGIC - [ ] Write `df` (from Task 5) to a table `orders`, replacing it if it exists
# MAGIC - [ ] Query revenue per city for non-cancelled orders with a **parameterised** query (`?` placeholder)
# MAGIC - [ ] Close the connection and display the result
# MAGIC
# MAGIC **Expected result:** the same 4 rows as Task 5

# COMMAND ----------

# DBTITLE 1,Task 6 - Your solution
# TODO Task 6: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 6 - Answer
import sqlite3

conn = sqlite3.connect("/tmp/ex01_shop.db")
try:
    df.to_sql("orders", conn, if_exists="replace", index=False)
    result = pd.read_sql_query(
        """
        SELECT city, ROUND(SUM(amount), 2) AS revenue
        FROM orders
        WHERE status <> ?
        GROUP BY city
        ORDER BY revenue DESC
        """,
        conn,
        params=("CANCELLED",),
    )
finally:
    conn.close()

display(result)

# COMMAND ----------

# DBTITLE 1,Task 6 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 6
# MAGIC - **`if_exists="replace"`** makes the load idempotent: rerunning gives the same table instead of duplicated rows.
# MAGIC - **Parameterised query (`?`)** passes values separately from the SQL text, which prevents SQL injection. Never build SQL with f-strings from user input.
# MAGIC - **`try / finally`** guarantees the connection is closed even if the query fails, so no locks or leaked connections remain.
# MAGIC - **Same answer as Task 5:** getting identical results from Pandas and SQL is a good cross-check that the transformation is correct.
# MAGIC - SQLite stands in for any relational database; with PostgreSQL or MySQL only the connection line changes.