# Databricks notebook source
# MAGIC %md
# MAGIC # M10 Lab: Generative AI for Data Engineering
# MAGIC
# MAGIC Use Large Language Models (LLMs) served on Databricks to assist with data engineering work. You will build an AI-powered SQL query assistant, generate PySpark transformation code with an LLM API, use an AI assistant to explain and document a pipeline, and try simple Retrieval-Augmented Generation (RAG) and a tool-using AI agent.
# MAGIC
# MAGIC **Prerequisite:** run the **M02 SQL lab** first. This lab queries its `m02_` retail tables.
# MAGIC
# MAGIC **Covers:** GenAI and LLMs (GPT, Gemini, Claude, Llama), prompt engineering, LLM APIs in Python, SQL generation, PySpark code generation, pipeline code generation and documentation, RAG, and AI agents.
# MAGIC
# MAGIC **Beginner guide:** new to these topics? Read the [M10 GenAI Beginner Guide](/#notebook/393711466382228) first for explanations, diagrams and analogies.
# MAGIC
# MAGIC **Quiz:** finished the lab? Test yourself with the [M10 GenAI Quiz](/#notebook/393711466382203).

# COMMAND ----------

# DBTITLE 1,Install the OpenAI client library
# MAGIC %pip install -q openai
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

# DBTITLE 1,Lab configuration and LLM client
from databricks.sdk import WorkspaceClient

dbutils.widgets.text("catalog", "lakemeter_catalog", "Catalog")
dbutils.widgets.text("schema", "data_ai_labs", "Schema")
dbutils.widgets.text("llm_endpoint", "databricks-claude-sonnet-4-6", "LLM endpoint")
dbutils.widgets.text("embedding_endpoint", "databricks-gte-large-en", "Embedding endpoint")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
LLM = dbutils.widgets.get("llm_endpoint")
EMBEDDINGS = dbutils.widgets.get("embedding_endpoint")

spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")

# OpenAI-compatible client for Databricks Foundation Model endpoints (authenticates as you)
client = WorkspaceClient().serving_endpoints.get_open_ai_client()


def chat(prompt, system="You are a helpful data engineering assistant.", temperature=0.0, max_tokens=800):
    """Send one prompt to the LLM and return the text answer."""
    response = client.chat.completions.create(
        model=LLM,
        messages=[{"role": "system", "content": system}, {"role": "user", "content": prompt}],
        temperature=temperature,
        max_tokens=max_tokens,
    )
    return response.choices[0].message.content


print(chat("In one sentence, what is a data lakehouse?"))

# COMMAND ----------

# DBTITLE 1,Step 1 concepts
# MAGIC %md
# MAGIC ## Step 1: Generative AI and Large Language Models
# MAGIC
# MAGIC An **LLM** is a neural network (a transformer) trained on large amounts of text to predict the next **token**. Given a prompt, it generates text, code or structured output. Key ideas: **tokens** (pieces of words; cost and limits are counted in tokens), the **context window** (how much text the model can read at once), **temperature** (randomness; use 0 for code and SQL), and **hallucination** (fluent but wrong answers, which is why we ground and validate outputs).
# MAGIC
# MAGIC | Model family | Provider | Notes |
# MAGIC | --- | --- | --- |
# MAGIC | GPT | OpenAI | General-purpose chat and reasoning models |
# MAGIC | Gemini | Google | Multimodal (text, images, audio, video), long context |
# MAGIC | Claude | Anthropic | Strong at coding, long documents and instruction following |
# MAGIC | Llama | Meta | Open-weight models you can host and fine-tune yourself |
# MAGIC
# MAGIC On Databricks, these models are available as **Foundation Model serving endpoints** with an OpenAI-compatible API, and from SQL with the `ai_query()` function. Change the `llm_endpoint` widget to compare models.

# COMMAND ----------

# DBTITLE 1,Step 2 prompt engineering
# MAGIC %md
# MAGIC ## Step 2: Prompt engineering fundamentals
# MAGIC
# MAGIC * **Be specific:** state the role, task, inputs, constraints and output format
# MAGIC * **Give context:** schemas, business rules and examples
# MAGIC * **Few-shot:** show input / output examples of what you want
# MAGIC * **Structured output:** ask for JSON with named fields so code can parse it
# MAGIC * **Step by step:** for complex tasks, ask the model to plan before answering
# MAGIC * **Validate:** never trust output blindly; parse, test and check it

# COMMAND ----------

# DBTITLE 1,Prompt engineering in practice
import json

raw_values = ["  mumbai ", "BANGALORE", "Bengaluru", "new delhi", "Bombay", "chennai", "Madras"]

# 1. Vague prompt
print("VAGUE:\n", chat(f"Clean these: {raw_values}"), "\n")

# 2. Specific, few-shot prompt with a strict JSON output format
prompt = f"""Standardise Indian city names for a data warehouse.
Rules: use the current official English name in title case; map historic names to current ones.
Examples:
  "calcutta" -> "Kolkata"
  " PUNE"    -> "Pune"
Return ONLY a JSON object mapping each input string exactly as given to its standard name.
Inputs: {json.dumps(raw_values)}"""
answer = chat(prompt)
mapping = json.loads(answer[answer.find("{"): answer.rfind("}") + 1])   # parse and validate
print("STRUCTURED:")
for k, v in mapping.items():
    print(f"  {k!r:14} -> {v}")
assert set(mapping) == set(raw_values), "Every input must be mapped"

# COMMAND ----------

# DBTITLE 1,Lab 1 overview
# MAGIC %md
# MAGIC ## Lab 1: Build an AI-powered SQL query assistant
# MAGIC
# MAGIC The assistant turns a business question into SQL. Three things make it reliable:
# MAGIC 1. **Grounding:** the prompt contains the real table schemas (read from Unity Catalog) and the business rules
# MAGIC 2. **Guardrails:** only a single read-only `SELECT` / `WITH` statement is allowed to run
# MAGIC 3. **Verification:** we compare the assistant's answer with a hand-written query

# COMMAND ----------

# DBTITLE 1,SQL assistant
import re

TABLES = ["m02_customers", "m02_products", "m02_orders", "m02_order_items"]


def schema_context():
    lines = []
    for t in TABLES:
        cols = ", ".join(f"{f.name} {f.dataType.simpleString()}" for f in spark.table(t).schema)
        lines.append(f"{CATALOG}.{SCHEMA}.{t}({cols})")
    return "\n".join(lines)


SQL_SYSTEM = f"""You translate business questions into one Databricks SQL query.
Tables (use fully qualified names exactly as shown):
{schema_context()}
Business rules:
- revenue = order_items.quantity * products.list_price
- only orders with status = 'DELIVERED' count as sales
- join orders to customers on customer_id, order_items to orders on order_id, order_items to products on product_id
Output rules: return only the SQL, no explanation, no markdown fences, a single SELECT or WITH statement, no semicolon."""

BLOCKED = r"\b(insert|update|delete|merge|drop|create|alter|truncate|grant|revoke|copy|optimize|vacuum|call)\b"


def clean_code(text):
    """Remove markdown code fences if the model added them."""
    return re.sub(r"^```[a-zA-Z]*\s*|\s*```$", "", text.strip()).strip()


def is_safe_select(sql):
    s = sql.strip().rstrip(";").strip()
    return (";" not in s and re.match(r"(?is)^(select|with)\b", s) is not None
            and re.search(BLOCKED, s, re.IGNORECASE) is None)


def ask_sql(question, max_rows=20):
    sql = clean_code(chat(question, system=SQL_SYSTEM))
    print(f"Question: {question}\nGenerated SQL:\n{sql}\n")
    if not is_safe_select(sql):
        raise ValueError("Rejected: only a single read-only SELECT is allowed")
    return spark.sql(sql.rstrip(";")).limit(max_rows)


assistant_answer = ask_sql("Which 5 cities generated the most delivered revenue? Show city and revenue.")
display(assistant_answer)

# COMMAND ----------

# DBTITLE 1,Verify the assistant and test the guardrail
# Ground truth written by hand
expected = spark.sql("""
    SELECT c.city, ROUND(SUM(oi.quantity * p.list_price), 2) AS revenue
    FROM m02_orders o
    JOIN m02_customers c    ON o.customer_id = c.customer_id
    JOIN m02_order_items oi ON o.order_id = oi.order_id
    JOIN m02_products p     ON oi.product_id = p.product_id
    WHERE o.status = 'DELIVERED'
    GROUP BY c.city ORDER BY revenue DESC LIMIT 5""").toPandas()

got = assistant_answer.toPandas()
got_cities = got.iloc[:, 0].tolist()
print("Expected cities:", expected["city"].tolist())
print("Assistant cities:", got_cities)
print("Match:", got_cities == expected["city"].tolist())

# Guardrail check: a destructive request must never run
for bad in ["DROP TABLE m02_orders", "SELECT 1; DELETE FROM m02_orders", "UPDATE m02_products SET list_price = 0"]:
    print(f"{bad!r:45} allowed = {is_safe_select(bad)}")

# COMMAND ----------

# DBTITLE 1,LLMs from SQL with ai_query
# MAGIC %sql
# MAGIC -- ai_query calls a model endpoint for every row. Change the endpoint name to match the llm_endpoint widget.
# MAGIC SELECT product_name, category,
# MAGIC        ai_query('databricks-claude-sonnet-4-6',
# MAGIC                 concat('Write a marketing tagline of at most 8 words for this product: ', product_name, ' (', category, ')')) AS tagline
# MAGIC FROM m02_products
# MAGIC ORDER BY product_id
# MAGIC LIMIT 5;

# COMMAND ----------

# DBTITLE 1,Lab 2 overview
# MAGIC %md
# MAGIC ## Lab 2: Generate PySpark transformation code with an LLM API
# MAGIC
# MAGIC We describe a transformation in plain English and ask the model for PySpark code. Before executing anything generated by a model, we **review** it (static check for writes, deletes and system calls), run it in an isolated namespace, and **test** it against a known result.

# COMMAND ----------

# DBTITLE 1,Generate, check and test PySpark code
CODEGEN_SYSTEM = """You are a senior PySpark engineer on Databricks.
Write code that uses only the DataFrame API (Spark Connect compatible: no RDDs, no sparkContext, no pandas).
A SparkSession named `spark` already exists. Import functions as `from pyspark.sql import functions as F`.
Return only Python code, no explanation and no markdown fences."""

task = f"""Tables:
{schema_context()}
Data facts: m02_orders.status values are upper case: 'DELIVERED', 'SHIPPED', 'CANCELLED'.
Task: for delivered orders only (status = 'DELIVERED'), compute per month (first day of month, column `month`, type date) and product `category`:
`revenue` = sum(quantity * list_price) rounded to 2 decimals, `orders` = distinct order count,
`avg_order_value` = revenue / orders rounded to 2 decimals.
Store the final DataFrame in a variable named `result`, ordered by month, then revenue descending.
Do not write, save or modify any table."""

generated = clean_code(chat(task, system=CODEGEN_SYSTEM, max_tokens=1200))
print(generated)

# Review step: reject code that writes data or touches the system
FORBIDDEN = [r"\.write\b", r"saveAsTable", r"\binsertInto\b", r"\bdrop\b", r"\bdelete\b", r"\bimport\s+os\b",
             r"subprocess", r"dbutils", r"\bexec\(", r"\beval\(", r"spark\.sql\("]
violations = [p for p in FORBIDDEN if re.search(p, generated, re.IGNORECASE)]
print("\nStatic check violations:", violations or "none")

# COMMAND ----------

# DBTITLE 1,Run the reviewed code and validate the result
RUN_GENERATED = True   # set to False to only review the code

if RUN_GENERATED and not violations:
    namespace = {"spark": spark}
    exec(generated, namespace)          # isolated namespace; code passed the static check above
    result = namespace["result"]
    display(result.limit(10))

    # Test: total revenue must equal a hand-written aggregate
    expected_total = spark.sql("""
        SELECT ROUND(SUM(oi.quantity * p.list_price), 2)
        FROM m02_orders o JOIN m02_order_items oi ON o.order_id = oi.order_id
        JOIN m02_products p ON oi.product_id = p.product_id
        WHERE o.status = 'DELIVERED'""").first()[0]
    got_total = result.agg({"revenue": "sum"}).first()[0] or 0   # None if the code returned no rows
    print(f"Expected total revenue: {float(expected_total):,.2f} | Generated code total: {float(got_total):,.2f}")
    print("Test passed:", abs(float(expected_total) - float(got_total)) < 1.0)
    # If the test fails, read the generated code: a common LLM mistake is a wrong literal
    # (for example status == 'delivered' when the data holds 'DELIVERED'). Add the fact to the prompt.
else:
    print("Generated code was not executed.")

# COMMAND ----------

# DBTITLE 1,Lab 3 overview
# MAGIC %md
# MAGIC ## Lab 3: Use an AI assistant to understand and document a pipeline
# MAGIC
# MAGIC LLMs are useful for reading unfamiliar pipeline code: explaining what it does, spotting risks, and generating documentation. The code below has two deliberate problems. See whether the assistant finds them.

# COMMAND ----------

# DBTITLE 1,Explain, review and document pipeline code
PIPELINE_CODE = '''
from pyspark.sql import functions as F

def load_daily_sales(spark, run_date):
    orders = spark.table("sales.bronze_orders").filter(F.col("order_date") == run_date)
    customers = spark.table("sales.dim_customer")
    joined = orders.join(customers, "customer_id", "inner")
    daily = joined.groupBy("order_date", "city").agg(F.sum("amount").alias("revenue"))
    daily.write.mode("overwrite").saveAsTable("sales.gold_daily_sales")
'''

review = chat(f"""Review this PySpark pipeline function for a data engineering team.
Answer in markdown with these sections:
1. What it does (3 bullet points)
2. Data lineage (source tables -> target table)
3. Risks and bugs (be specific, for example data loss or silently dropped rows)
4. Improved version of the function with a docstring

Code:
{PIPELINE_CODE}""", max_tokens=1500)
displayHTML("<div style='font-family:sans-serif; white-space:pre-wrap'>" +
            review.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;") + "</div>")

# COMMAND ----------

# DBTITLE 1,Step 3 RAG overview
# MAGIC %md
# MAGIC ## Step 3: Introduction to Retrieval-Augmented Generation (RAG)
# MAGIC
# MAGIC An LLM does not know your company's definitions. **RAG** retrieves the most relevant internal documents for a question and puts them in the prompt, so the answer is grounded in your content.
# MAGIC
# MAGIC ```
# MAGIC question --embed--> vector --similarity search--> top-k documents --> prompt (question + documents) --> LLM --> answer
# MAGIC ```
# MAGIC
# MAGIC Here the "documents" are a small data dictionary embedded in memory. In production you would store embeddings in **Databricks Vector Search**.

# COMMAND ----------

# DBTITLE 1,Mini RAG over a data dictionary
import numpy as np

docs = [
    "Net revenue is gross revenue minus discounts and returns. It is reported in INR and excludes GST.",
    "An active customer is a customer with at least one delivered order in the last 90 days.",
    "Churn: a subscription customer is considered churned after 60 consecutive days without an active plan.",
    "The table m02_orders has one row per order; status values are DELIVERED, SHIPPED and CANCELLED.",
    "Gold tables are refreshed every day at 06:00 IST by the job 'gold_daily_refresh'. Owner: data platform team.",
    "PII columns (email, phone) must be masked for analysts; only the support group can see raw values.",
    "Average order value (AOV) = net revenue / number of delivered orders.",
    "Store codes starting with 'FR' are franchise stores and are excluded from company-owned store KPIs.",
]


def embed(texts):
    response = client.embeddings.create(model=EMBEDDINGS, input=texts)
    vectors = np.array([d.embedding for d in response.data])
    return vectors / np.linalg.norm(vectors, axis=1, keepdims=True)


doc_vectors = embed(docs)


def rag_answer(question, k=2):
    scores = doc_vectors @ embed([question])[0]           # cosine similarity
    top = np.argsort(scores)[::-1][:k]
    context = "\n".join(f"- {docs[i]}" for i in top)
    answer = chat(f"Answer using ONLY the context. If the context is not enough, say so.\nContext:\n{context}\n\nQuestion: {question}")
    return answer, [(round(float(scores[i]), 3), docs[i]) for i in top]


for q in ["How do we calculate AOV?", "When are gold tables refreshed and who owns them?"]:
    answer, sources = rag_answer(q)
    print(f"Q: {q}\nA: {answer}\nRetrieved: {sources}\n")

# COMMAND ----------

# DBTITLE 1,Step 4 agents overview
# MAGIC %md
# MAGIC ## Step 4: Introduction to AI agents for data engineering
# MAGIC
# MAGIC An **agent** is an LLM that can decide to call **tools** (functions you provide), look at the results and continue until it can answer. Here the agent has two tools: `list_tables` (schemas) and `run_sql` (read-only queries with the same guardrail as Lab 1). The loop is capped at a few steps to control cost.

# COMMAND ----------

# DBTITLE 1,A tool-using data agent
TOOLS = [
    {"type": "function", "function": {
        "name": "list_tables", "description": "List the available tables and their columns.",
        "parameters": {"type": "object", "properties": {}, "required": []}}},
    {"type": "function", "function": {
        "name": "run_sql", "description": "Run one read-only Databricks SQL SELECT query and return up to 50 rows as JSON.",
        "parameters": {"type": "object", "properties": {"sql": {"type": "string"}}, "required": ["sql"]}}},
]


def run_tool(name, args):
    if name == "list_tables":
        return schema_context() + "\nRevenue = quantity * list_price; only status = 'DELIVERED' counts as sales."
    if name == "run_sql":
        sql = args.get("sql", "")
        if not is_safe_select(sql):
            return "ERROR: only a single read-only SELECT is allowed"
        try:
            return spark.sql(sql.rstrip(";")).limit(50).toPandas().to_json(orient="records", date_format="iso")
        except Exception as e:
            return f"ERROR: {str(e)[:300]}"
    return f"ERROR: unknown tool {name}"


def run_agent(question, max_steps=6):
    messages = [{"role": "system", "content": "You are a data analyst agent. Use the tools to look up tables and run SQL, then answer concisely with numbers."},
                {"role": "user", "content": question}]
    for step in range(max_steps):
        msg = client.chat.completions.create(model=LLM, messages=messages, tools=TOOLS, temperature=0).choices[0].message
        if not msg.tool_calls:
            return msg.content
        messages.append({"role": "assistant", "content": msg.content or "",
                         "tool_calls": [{"id": tc.id, "type": "function",
                                         "function": {"name": tc.function.name, "arguments": tc.function.arguments}}
                                        for tc in msg.tool_calls]})
        for tc in msg.tool_calls:
            args = json.loads(tc.function.arguments or "{}")
            print(f"Step {step + 1}: {tc.function.name}({args.get('sql', '')[:150]})")
            messages.append({"role": "tool", "tool_call_id": tc.id, "content": run_tool(tc.function.name, args)})
    return "Stopped: step limit reached"


print("\nAnswer:", run_agent("Which product category had the highest delivered revenue, and what share of total delivered revenue was it?"))

# COMMAND ----------

# DBTITLE 1,Exercises
# MAGIC %md
# MAGIC ## Exercises
# MAGIC
# MAGIC 1. Ask the SQL assistant three harder questions (for example month-over-month growth by city). Verify each answer with your own SQL. When does it fail, and which business rule would fix it?
# MAGIC 2. Change the `llm_endpoint` widget to another model (for example a Llama or GPT endpoint) and compare SQL quality and speed.
# MAGIC 3. Ask the code generator for a PySpark function that deduplicates `m02_orders` keeping the latest row per `order_id`, then write a test for it.
# MAGIC 4. Use the pipeline reviewer on one of your own notebooks from M04 or M06 and generate a README for it.
# MAGIC 5. Add three new documents to the RAG data dictionary and a question that needs two of them to answer.
# MAGIC 6. Stretch: give the agent a third tool `describe_table_history` (read-only `DESCRIBE HISTORY`) and ask it when `m02_products` last changed.