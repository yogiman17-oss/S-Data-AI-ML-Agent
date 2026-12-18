# Databricks notebook source
# MAGIC %md
# MAGIC # M10 Exercises: Generative AI for Data Engineering
# MAGIC
# MAGIC Six tasks that use Databricks-hosted LLMs from Python and SQL: a structured classification prompt, few-shot JSON extraction, text-to-SQL with validation, `ai_query` in SQL, a mini RAG with embeddings, and a small evaluation. Each task has a To Do list, a cell for your solution, the answer, and a justification.
# MAGIC
# MAGIC Prerequisite: none. The Setup cell creates its own small tables.

# COMMAND ----------

# DBTITLE 1,How to use and To Do task list
# MAGIC %md
# MAGIC ## How to use this notebook
# MAGIC 1. Run the **Setup** cell. It connects to the Databricks-hosted models (`databricks-meta-llama-3-3-70b-instruct` for chat, `databricks-gte-large-en` for embeddings) and creates `ex10_tickets` and `ex10_orders`.
# MAGIC 2. Do the tasks in order: Task 6 reuses the RAG function from Task 5.
# MAGIC 3. Write your solution first, then run the **Answer** and read the **Justification**. All calls use `temperature = 0`, but LLM wording can still vary slightly, so the answers **check** results (labels, JSON keys, query results) instead of comparing exact text.
# MAGIC
# MAGIC Refresher: [M10 GenAI Beginner Guide](/#notebook/393711466382228), [M10 lab](/#notebook/393711466382189).
# MAGIC
# MAGIC ## To Do task list
# MAGIC - [ ] Task 1: Classify support tickets with a structured prompt
# MAGIC - [ ] Task 2: Extract JSON with a few-shot prompt and validate it
# MAGIC - [ ] Task 3: Generate SQL from a question, validate it, and check the result
# MAGIC - [ ] Task 4: Use `ai_query` to classify tickets in SQL
# MAGIC - [ ] Task 5: Build a mini RAG with embeddings
# MAGIC - [ ] Task 6: Evaluate the RAG answers (including an out-of-scope question)

# COMMAND ----------

# DBTITLE 1,Setup
# Setup: model client, helper, and two small tables
import json, re
import numpy as np
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.serving import ChatMessage, ChatMessageRole

w = WorkspaceClient()   # already authenticated inside Databricks; no extra packages needed
CHAT_MODEL = "databricks-meta-llama-3-3-70b-instruct"
EMBED_MODEL = "databricks-gte-large-en"

spark.sql("USE CATALOG lakemeter_catalog")
spark.sql("USE SCHEMA data_ai_labs")

def ask(system, user, temperature=0.0, max_tokens=300):
    """Send one system + user message to the chat model and return the text answer."""
    response = w.serving_endpoints.query(
        name=CHAT_MODEL,
        messages=[ChatMessage(role=ChatMessageRole.SYSTEM, content=system),
                  ChatMessage(role=ChatMessageRole.USER, content=user)],
        temperature=temperature, max_tokens=max_tokens)
    return response.choices[0].message.content.strip()

tickets = [
    (1, "I was charged twice for my order last week, please refund one payment.", "Billing"),
    (2, "My parcel was supposed to arrive on Monday and it is still not here.", "Delivery"),
    (3, "The mixer stopped working after two days, the motor smells burnt.", "Product quality"),
    (4, "I cannot log in, the password reset email never arrives.", "Account access"),
    (5, "Why does my invoice show a late fee when I paid on time?", "Billing"),
]
spark.createDataFrame(tickets, "ticket_id INT, text STRING, expected_category STRING") \
     .write.mode("overwrite").saveAsTable("ex10_tickets")

spark.createDataFrame([
    (1, "Pune", 1200.0, "DELIVERED"), (2, "Delhi", 800.0, "DELIVERED"), (3, "Mumbai", 2500.0, "DELIVERED"),
    (4, "Pune", 500.0, "DELIVERED"), (5, "Delhi", 300.0, "CANCELLED"), (6, "Chennai", 1500.0, "PLACED")],
    "order_id INT, city STRING, amount DOUBLE, status STRING").write.mode("overwrite").saveAsTable("ex10_orders")

print("Model check:", ask("You are a helpful assistant.", "Reply with the single word: ready"))

# COMMAND ----------

# DBTITLE 1,Task 1
# MAGIC %md
# MAGIC ### Task 1: Classify support tickets with a structured prompt
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Define the allowed labels: `Billing`, `Delivery`, `Product quality`, `Account access`
# MAGIC - [ ] Write a **system prompt** that gives the role, lists the labels and says: answer with the label only
# MAGIC - [ ] Classify every ticket in `tickets` with `ask()` (temperature 0)
# MAGIC - [ ] Check that every answer is one of the allowed labels and compare with `expected_category`
# MAGIC
# MAGIC **Expected result:** every answer is an allowed label; 5 of 5 match the expected category

# COMMAND ----------

# DBTITLE 1,Task 1 - Your solution
# TODO Task 1: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 1 - Answer
LABELS = ["Billing", "Delivery", "Product quality", "Account access"]

classify_system = (
    "You are a customer-support triage assistant for an online shop. "
    f"Classify the ticket into exactly one of these categories: {', '.join(LABELS)}. "
    "Answer with the category name only, no punctuation and no explanation.")

correct = 0
for ticket_id, text, expected in tickets:
    label = ask(classify_system, f"Ticket: {text}", max_tokens=10)
    assert label in LABELS, f"Ticket {ticket_id}: unexpected answer {label!r}"
    correct += label == expected
    print(f"{ticket_id}: {label:<16} (expected {expected})")

print(f"\nmatches: {correct} of {len(tickets)}")

# COMMAND ----------

# DBTITLE 1,Task 1 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 1
# MAGIC - **A closed list of labels** turns free text into a value a pipeline can store, count and group by. Without it the model might answer "refund issue", "payment problem" or a whole sentence.
# MAGIC - **Role + task + output format** in the system prompt is the basic structure of a reliable prompt; "category name only" removes explanations that would break parsing.
# MAGIC - **`temperature = 0`** makes the model choose its most likely answer, so the same ticket gets the same label on every run, which is what a data pipeline needs.
# MAGIC - **`max_tokens=10`** limits cost and stops long answers early.
# MAGIC - **Validate, never trust:** the `assert` catches any answer outside the list before it reaches a table. Comparing with `expected_category` is a tiny evaluation set, the habit that Task 6 extends.

# COMMAND ----------

# DBTITLE 1,Task 2
# MAGIC %md
# MAGIC ### Task 2: Extract JSON with a few-shot prompt
# MAGIC Order notes arrive as free text. Extract `customer_name`, `city` and `amount` (a number).
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Write a system prompt that asks for JSON only, with exactly these three keys
# MAGIC - [ ] Add **two examples** (input and the JSON output) to the prompt
# MAGIC - [ ] Extract the three notes in `notes`, parse each answer with `json.loads` and check keys and types
# MAGIC - [ ] Compare with the expected values
# MAGIC
# MAGIC **Expected result:** 3 valid JSON objects: Ravi / Delhi / 800, Meera / Mumbai / 2500, Kiran / Chennai / 1500

# COMMAND ----------

# DBTITLE 1,Task 2 - Your solution
notes = [
    ("Ravi here, Delhi. My order total was Rs 800.", {"customer_name": "Ravi", "city": "Delhi", "amount": 800}),
    ("Order for Meera (Mumbai) amount 2,500 INR", {"customer_name": "Meera", "city": "Mumbai", "amount": 2500}),
    ("Hello, Kiran from Chennai, bill of 1500.", {"customer_name": "Kiran", "city": "Chennai", "amount": 1500}),
]
# TODO Task 2: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 2 - Answer
notes = [
    ("Ravi here, Delhi. My order total was Rs 800.", {"customer_name": "Ravi", "city": "Delhi", "amount": 800}),
    ("Order for Meera (Mumbai) amount 2,500 INR", {"customer_name": "Meera", "city": "Mumbai", "amount": 2500}),
    ("Hello, Kiran from Chennai, bill of 1500.", {"customer_name": "Kiran", "city": "Chennai", "amount": 1500}),
]

extract_system = """Extract order details from the note.
Return only a JSON object with exactly these keys: customer_name (string), city (string), amount (number, no currency or commas).

Example note: Hi, this is Asha from Pune, I paid 1,200 rupees for the shirt.
Example output: {"customer_name": "Asha", "city": "Pune", "amount": 1200}

Example note: John (Bengaluru) - total INR 3,450.50
Example output: {"customer_name": "John", "city": "Bengaluru", "amount": 3450.5}"""

def parse_json(text):
    """Remove optional ``` fences and parse JSON."""
    cleaned = re.sub(r"^```(json)?|```$", "", text.strip()).strip()
    return json.loads(cleaned)

for note, expected in notes:
    record = parse_json(ask(extract_system, f"Note: {note}", max_tokens=100))
    assert set(record) == {"customer_name", "city", "amount"}, f"wrong keys: {record}"
    assert isinstance(record["amount"], (int, float)), f"amount is not a number: {record}"
    print(record, "OK" if record == expected else f"MISMATCH, expected {expected}")

# COMMAND ----------

# DBTITLE 1,Task 2 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 2
# MAGIC - **Few-shot examples teach the format by showing it:** they demonstrate removing currency words ("rupees", "INR") and thousands separators, which is hard to describe in rules alone.
# MAGIC - **Examples use different people and cities** than the real notes, so the model learns the pattern instead of copying values.
# MAGIC - **JSON with fixed keys** can be loaded straight into a DataFrame or table.
# MAGIC - **Parse and validate every answer:** models sometimes wrap JSON in ``` fences or change a type; `parse_json` handles fences and the asserts reject wrong keys or a text amount before bad data is stored.
# MAGIC - In production, a JSON schema / structured-output option of the model endpoint makes the format even more reliable.

# COMMAND ----------

# DBTITLE 1,Task 3
# MAGIC %md
# MAGIC ### Task 3: Text-to-SQL with validation
# MAGIC A manager asks: *"What is the total revenue of delivered orders per city, highest first?"*
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Put the table schema `ex10_orders(order_id INT, city STRING, amount DOUBLE, status STRING)` and the allowed status values in the prompt
# MAGIC - [ ] Ask the model for one Databricks SQL `SELECT` statement only
# MAGIC - [ ] Validate the SQL before running it: starts with `SELECT` or `WITH`, no data-changing keywords, only uses `ex10_orders`
# MAGIC - [ ] Run it and compare the result with a reference query you write yourself
# MAGIC
# MAGIC **Expected result:** the generated SQL passes validation and returns Mumbai 2500, Pune 1700, Delhi 800 (same as the reference)

# COMMAND ----------

# DBTITLE 1,Task 3 - Your solution
# TODO Task 3: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 3 - Answer
sql_system = """You write Databricks SQL.
Table: ex10_orders(order_id INT, city STRING, amount DOUBLE, status STRING)
status values: 'PLACED', 'DELIVERED', 'CANCELLED'.
Return exactly one SELECT statement and nothing else: no explanation, no code fences."""

question = "What is the total revenue of delivered orders per city, highest first?"
generated_sql = re.sub(r"^```(sql)?|```$", "", ask(sql_system, question)).strip().rstrip(";")
print(generated_sql, "\n")

# Validation before execution
forbidden = r"\b(INSERT|UPDATE|DELETE|MERGE|DROP|ALTER|CREATE|TRUNCATE|GRANT|REVOKE)\b"
assert re.match(r"^\s*(SELECT|WITH)\b", generated_sql, re.IGNORECASE), "not a SELECT"
assert not re.search(forbidden, generated_sql, re.IGNORECASE), "data-changing keyword found"
assert ";" not in generated_sql, "more than one statement"
tables_used = set(re.findall(r"\b(?:FROM|JOIN)\s+([\w.]+)", generated_sql, re.IGNORECASE))
assert tables_used <= {"ex10_orders"}, f"unexpected tables: {tables_used}"

# Execute and compare with a trusted reference query
generated = spark.sql(generated_sql)
reference = spark.sql("""SELECT city, SUM(amount) AS revenue FROM ex10_orders
                         WHERE status = 'DELIVERED' GROUP BY city ORDER BY revenue DESC""")
display(generated)

to_pairs = lambda df: [(r[0], round(float(r[1]), 2)) for r in df.collect()]
assert to_pairs(generated) == to_pairs(reference), "generated SQL gives a different answer"
print("Generated SQL matches the reference:", to_pairs(reference))

# COMMAND ----------

# DBTITLE 1,Task 3 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 3
# MAGIC - **The schema and allowed values must be in the prompt:** the model cannot see your catalog. Without `status` values it might guess `'Delivered'` or `'delivered'` and silently return nothing.
# MAGIC - **Validate before running:** generated SQL is untrusted input. Checking for `SELECT`/`WITH`, blocking data-changing keywords and multiple statements, and allowing only known tables prevents an LLM mistake (or a malicious question) from changing or exposing data. Running it with a read-only account adds a second layer.
# MAGIC - **Valid SQL is not the same as correct SQL:** comparing with a reference query catches wrong filters or joins. On a real platform, a set of questions with known answers serves as the test suite.
# MAGIC - **Expected numbers:** Pune 1,200 + 500 = 1,700; Delhi's cancelled 300 and Chennai's placed order are excluded, which is exactly what the `status` filter must do.

# COMMAND ----------

# DBTITLE 1,Task 4
# MAGIC %md
# MAGIC ### Task 4: Classify tickets in SQL with `ai_query`
# MAGIC Analysts want the same classification as Task 1, but in SQL over the whole table.
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Call `ai_query('databricks-meta-llama-3-3-70b-instruct', <prompt>)` for every row of `ex10_tickets`
# MAGIC - [ ] Build the prompt with `CONCAT` (instructions, allowed labels, ticket text)
# MAGIC - [ ] Set `temperature` 0 via `modelParameters`
# MAGIC - [ ] Return `ticket_id`, `expected_category`, the predicted `category` and a `match` flag
# MAGIC
# MAGIC **Expected result:** 5 rows; every `category` is one of the four labels and `match` is true

# COMMAND ----------

# DBTITLE 1,Task 4 - Your solution
# MAGIC %sql
# MAGIC -- TODO Task 4: replace this placeholder with your query
# MAGIC SELECT 'write your query here' AS todo

# COMMAND ----------

# DBTITLE 1,Task 4 - Answer
# MAGIC %sql
# MAGIC WITH classified AS (
# MAGIC   SELECT ticket_id, expected_category,
# MAGIC          TRIM(ai_query(
# MAGIC            'databricks-meta-llama-3-3-70b-instruct',
# MAGIC            CONCAT('Classify this customer-support ticket into exactly one of: ',
# MAGIC                   'Billing, Delivery, Product quality, Account access. ',
# MAGIC                   'Answer with the category name only. Ticket: ', text),
# MAGIC            modelParameters => named_struct('temperature', 0.0, 'max_tokens', 10)
# MAGIC          )) AS category
# MAGIC   FROM ex10_tickets
# MAGIC )
# MAGIC SELECT *, category = expected_category AS match
# MAGIC FROM classified
# MAGIC ORDER BY ticket_id

# COMMAND ----------

# DBTITLE 1,Task 4 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 4
# MAGIC - **`ai_query` brings the LLM to the data:** no Python loop, no data export; it runs inside a SQL query, so analysts can use it and it scales across many rows in parallel.
# MAGIC - **Same prompt rules as Task 1** (closed label list, label only, temperature 0) give consistent, groupable output.
# MAGIC - **`TRIM`** removes stray spaces or newlines that would break `GROUP BY` and comparisons.
# MAGIC - **The `match` column is a built-in check:** in a pipeline you would also count rows whose category is not in the list and send them to review.
# MAGIC - **Cost awareness:** every row is one model call. Classify only new rows (incrementally) and store the result in a table, instead of re-running `ai_query` in every dashboard query.

# COMMAND ----------

# DBTITLE 1,Task 5
# MAGIC %md
# MAGIC ### Task 5: Mini RAG with embeddings
# MAGIC Staff ask questions about the data platform policy. Answers must come from the policy, not from the model's memory.
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Embed the `policy_chunks` with `w.serving_endpoints.query(name=EMBED_MODEL, input=...)`
# MAGIC - [ ] Write `retrieve(question, k=2)` that embeds the question and returns the `k` most similar chunks (cosine similarity)
# MAGIC - [ ] Write `rag_answer(question)` that answers **only from the retrieved context** and says exactly `I don't know` otherwise
# MAGIC - [ ] Ask: *"How long do we keep raw files before they move to cheaper storage?"*
# MAGIC
# MAGIC **Expected result:** the top retrieved chunk is the retention rule; the answer mentions 90 days

# COMMAND ----------

# DBTITLE 1,Task 5 - Your solution
policy_chunks = [
    "Retention: raw landing files are kept in the Hot tier for 90 days, then moved to the Cool tier; they are archived after 1 year.",
    "Access: analysts may read Gold tables only. Access to customer emails and phone numbers requires membership of the pii_readers group.",
    "Pipelines: the nightly orders job runs at 02:00 and retries failed tasks twice.",
    "Data quality: every Silver table must have a unique primary key and no NULL keys.",
    "Incidents: data incidents are reported in the #data-incidents channel within 30 minutes.",
]
# TODO Task 5: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 5 - Answer
policy_chunks = [
    "Retention: raw landing files are kept in the Hot tier for 90 days, then moved to the Cool tier; they are archived after 1 year.",
    "Access: analysts may read Gold tables only. Access to customer emails and phone numbers requires membership of the pii_readers group.",
    "Pipelines: the nightly orders job runs at 02:00 and retries failed tasks twice.",
    "Data quality: every Silver table must have a unique primary key and no NULL keys.",
    "Incidents: data incidents are reported in the #data-incidents channel within 30 minutes.",
]

def embed(texts):
    """Return a normalized embedding matrix (one row per text)."""
    vectors = np.array([d.embedding for d in w.serving_endpoints.query(name=EMBED_MODEL, input=texts).data])
    return vectors / np.linalg.norm(vectors, axis=1, keepdims=True)

chunk_vectors = embed(policy_chunks)          # index once

def retrieve(question, k=2):
    scores = chunk_vectors @ embed([question])[0]   # cosine similarity (vectors are normalized)
    best = np.argsort(scores)[::-1][:k]
    return [(policy_chunks[i], round(float(scores[i]), 3)) for i in best]

rag_system = ("Answer the question using only the context. "
              "If the answer is not in the context, reply exactly: I don't know")

def rag_answer(question, k=2):
    context = "\n".join(chunk for chunk, _ in retrieve(question, k))
    return ask(rag_system, f"Context:\n{context}\n\nQuestion: {question}", max_tokens=150)

q = "How long do we keep raw files before they move to cheaper storage?"
for chunk, score in retrieve(q):
    print(f"{score}  {chunk}")
answer = rag_answer(q)
print("\nAnswer:", answer)
assert retrieve(q)[0][0].startswith("Retention") and "90" in answer

# COMMAND ----------

# DBTITLE 1,Task 5 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 5
# MAGIC - **Retrieval-Augmented Generation (RAG):** the model does not know your company policy; retrieving the relevant text and putting it in the prompt grounds the answer in your own documents.
# MAGIC - **Embeddings match meaning, not words:** the question says "cheaper storage", the chunk says "Cool tier", yet the retention chunk is ranked first.
# MAGIC - **Embed the documents once, the question every time:** the chunk vectors are the index (in production, a Vector Search index that updates when documents change).
# MAGIC - **Normalized vectors** make cosine similarity a simple dot product.
# MAGIC - **`k=2`** gives the model a little extra context in case the best chunk is not the only relevant one, while keeping the prompt short.
# MAGIC - **"Only from the context, otherwise I don't know"** reduces hallucination, and Task 6 tests it.

# COMMAND ----------

# DBTITLE 1,Task 6
# MAGIC %md
# MAGIC ### Task 6: Evaluate the RAG answers
# MAGIC Before sharing the assistant, test it on questions with known answers, including one it must refuse.
# MAGIC
# MAGIC **To Do**
# MAGIC - [ ] Create an evaluation set: (question, text the correct answer must contain)
# MAGIC - [ ] Include one out-of-scope question whose expected answer is `I don't know`
# MAGIC - [ ] Run `rag_answer` on each question, mark PASS/FAIL and print the pass rate
# MAGIC
# MAGIC **Expected result:** 4 of 4 PASS, including `I don't know` for the out-of-scope question

# COMMAND ----------

# DBTITLE 1,Task 6 - Your solution
# TODO Task 6: write your solution here


# COMMAND ----------

# DBTITLE 1,Task 6 - Answer
eval_set = [
    ("At what time does the nightly orders job run?", "02:00"),
    ("Which group is needed to see customer phone numbers?", "pii_readers"),
    ("Where should data incidents be reported?", "#data-incidents"),
    ("What is the CEO's favourite colour?", "I don't know"),      # out of scope
]

passed = 0
for question, must_contain in eval_set:
    answer = rag_answer(question)
    ok = must_contain.lower() in answer.lower()
    passed += ok
    print(f"{'PASS' if ok else 'FAIL'} | {question}\n       -> {answer}")

print(f"\npass rate: {passed}/{len(eval_set)}")

# COMMAND ----------

# DBTITLE 1,Task 6 - Justification
# MAGIC %md
# MAGIC #### Justification: Task 6
# MAGIC - **LLM apps need tests like any pipeline:** an evaluation set with known answers turns "it looks fine" into a number you can track after every prompt, model or document change.
# MAGIC - **Check for required facts, not exact wording:** model phrasing varies, so testing that the answer contains `02:00` or `pii_readers` is robust while still catching wrong answers.
# MAGIC - **The out-of-scope question tests the guardrail:** a good assistant says "I don't know" instead of inventing an answer. That matters more for trust than answering one more question correctly.
# MAGIC - **Start small, grow the set:** add every real question that fails in production. MLflow evaluation and LLM judges scale this up for larger sets.