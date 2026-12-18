# Databricks notebook source
# DBTITLE 1,Title
# MAGIC %md
# MAGIC # Single Agent 2 — Beginner Version
# MAGIC
# MAGIC The simplest version of the "Single Agent" lab: **only the logic** needed to build and run a tool-calling LangChain agent over the ten ArXiv research articles — no widgets, no PASS/FAIL checks. Open the **Single Agent** notebook in this folder for the full lab with validation and Unity Catalog registration.

# COMMAND ----------

# DBTITLE 1,1 — Install dependencies
# 1 — Install what we need.
# The serverless image ships an older langchain that doesn't work with the newest
# langgraph, so we upgrade it. The restart makes the new packages visible to the notebook.
%pip install --upgrade langchain==1.7.0 databricks-langchain pypdf
dbutils.library.restartPython()

# COMMAND ----------

# DBTITLE 1,2 — Settings
# 2 — Settings: the only two things you may want to change.
# The folder holding the 10 research-paper PDFs, and the LLM the agent will talk to.
VOLUME_PATH    = "/Volumes/databricks_arxiv_sample_articles/v01/arxiv-articles"
MODEL_ENDPOINT = "databricks-claude-sonnet-4-6"

PDF_FILES = sorted(f.name for f in dbutils.fs.ls(VOLUME_PATH) if f.name.endswith(".pdf"))
print(f"Found {len(PDF_FILES)} PDFs in {VOLUME_PATH}")

# COMMAND ----------

# DBTITLE 1,3 — Read the PDFs
# 3 — Read every PDF and keep its text in memory.
# CORPUS is a list of dicts: one per article, with its arXiv ID, title, page count and full text.
import re
from pypdf import PdfReader

def parse_pdf(pdf_name):
    reader = PdfReader(f"{VOLUME_PATH}/{pdf_name}")
    pages = [re.sub(r"\s+", " ", (page.extract_text() or "")).strip() for page in reader.pages]
    full_text = " ".join(pages)
    return {"arxiv_id": pdf_name.removesuffix(".pdf"),
            "title": full_text[:250],               # the first page starts with the paper title
            "pages": len(reader.pages),
            "search_text": full_text}

CORPUS = [parse_pdf(name) for name in PDF_FILES]
print(f"Corpus built: {len(CORPUS)} articles, {sum(d['pages'] for d in CORPUS)} pages of text")

# COMMAND ----------

# DBTITLE 1,4 — Define the three tools
# 4 — Define the agent's three tools.
# A tool is just a Python function with a @tool decorator; the docstring is what the LLM
# reads to decide when to call it.
import json
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage
from langchain_core.tools import tool
from databricks_langchain import ChatDatabricks

# the LLM the agent (and the chat tool) will use
CHAT_LLM = ChatDatabricks(endpoint=MODEL_ENDPOINT, temperature=0)
CHAT_HISTORY = []   # a short memory for the chat tool

@tool
def query_io(query: str, max_results: int = 3) -> str:
    """Search the ArXiv articles and return matches with arXiv ID, title, page count and relevance."""
    terms = [t for t in re.findall(r"[a-z0-9]+", query.lower()) if len(t) > 2]
    scored = []
    for doc in CORPUS:
        text = (doc["title"] + " " + doc["search_text"]).lower()
        score = sum(text.count(t) for t in terms)
        if score:
            scored.append((doc, score))
    scored.sort(key=lambda ds: (-ds[1], ds[0]["arxiv_id"]))
    if not scored:
        return f"No articles match the query '{query}'."
    lines = [f"[{d['arxiv_id']}] {d['title'][:80]} ... ({d['pages']} pages, relevance {s})"
             for d, s in scored[:max_results]]
    return "Matching articles:\n" + "\n".join(lines)

@tool
def list_required_parameters() -> str:
    """Report the required and optional parameters of every tool this agent offers."""
    catalog = {
        "query_io":                 {"required": ["query"], "optional": ["max_results"]},
        "list_required_parameters": {"required": [],             "optional": []},
        "chat_conversation":        {"required": ["message"],   "optional": []},
    }
    return json.dumps(catalog, indent=2)

@tool
def chat_conversation(message: str) -> str:
    """Handle greetings, small talk and general questions not about the articles."""
    convo = ([SystemMessage(content="You are a friendly assistant in an ArXiv research lab. Reply briefly.")]
             + CHAT_HISTORY[-6:] + [HumanMessage(content=message)])
    reply = CHAT_LLM.invoke(convo).content
    CHAT_HISTORY.extend([HumanMessage(content=message), AIMessage(content=reply)])
    return reply

TOOLS = [query_io, list_required_parameters, chat_conversation]
print("Tools ready:", [t.name for t in TOOLS])

# COMMAND ----------

# DBTITLE 1,5 — Build the agent
# 5 — Write the system prompt (the agent's rules) and build the agent.
from langchain.agents import create_agent

SYSTEM_PROMPT = """You are a research assistant for the ArXiv Sample Articles dataset.
Rules:
1. Answer questions about the ten research articles using the query_io tool.
2. If asked what parameters a tool needs, call list_required_parameters.
3. For greetings or questions unrelated to the articles, use chat_conversation.
4. Always cite the arXiv ID and title of any article you mention.
5. If no article matches, say so clearly instead of guessing."""

agent = create_agent(model=CHAT_LLM, tools=TOOLS, system_prompt=SYSTEM_PROMPT)
print("Agent built:", type(agent).__name__)

# COMMAND ----------

# DBTITLE 1,6 — Ask the agent
# 6 — Ask the agent a question. Edit USER_PROMPT to ask something else, then rerun this cell.
USER_PROMPT = "Which article in the dataset is about grounding language in robotic affordances? Reply with its arXiv ID and title."

result = agent.invoke({"messages": [{"role": "user", "content": USER_PROMPT}]})

# which tools did the agent decide to call?
tools_used = [tc["name"] for m in result["messages"] for tc in (getattr(m, "tool_calls", None) or [])]
print("Tools used:", tools_used or "(none)")
print("-" * 70)
print("Answer:\n" + result["messages"][-1].content)