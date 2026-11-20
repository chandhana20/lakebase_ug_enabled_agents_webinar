# Databricks notebook source
# MAGIC %md
# MAGIC # Module 2 · Add Genie (≈15 min) `[S4-GENIE]`
# MAGIC *`[S4-GENIE]` This notebook replaces the Module 2 placeholder (2026-11-01). Ported from Jim's
# MAGIC `02a_Create_Genie_Agent`.*
# MAGIC
# MAGIC ## Why your agent needs Genie
# MAGIC Your TechMart support agent has **point tools**. Each one answers a question about **one thing**:
# MAGIC
# MAGIC | Tool | Answers | Example |
# MAGIC |---|---|---|
# MAGIC | `get_order_status` (UC function) | one order | *"What's the status of ORD-10001?"* |
# MAGIC | `get_product_details` (UC function) | one product | *"Is the ProBook X700 in stock?"* |
# MAGIC | `get_return_policy` (UC function) | the official policy text | *"What's the warranty?"* |
# MAGIC | `search_products` (Vector Search) | marketing product docs | *"Which headphones are good for the gym?"* |
# MAGIC
# MAGIC None of them can answer *"Is this a one-off, or are lots of customers reporting it?"* That takes
# MAGIC **SQL across thousands of rows**: counting, joining, trending, comparing. You could write a new UC
# MAGIC function for every such question, but you'd never finish, and follow-ups like *"is it getting
# MAGIC worse?"* can't be written ahead of time.
# MAGIC
# MAGIC A **Genie agent** (formerly a *Genie space*) closes that gap. You give it governed tables plus
# MAGIC instructions in plain English. It turns each question into SQL, runs it on a SQL warehouse, and
# MAGIC answers with the numbers **and the SQL it ran**. It keeps a conversation, so follow-up questions
# MAGIC build on earlier ones.
# MAGIC
# MAGIC ## How it plugs into your app
# MAGIC ```
# MAGIC  Support rep ──► Your Databricks App (OpenAI Agents SDK loop)
# MAGIC                    │  the LLM reads each tool's description and picks one
# MAGIC     ┌──────────────┼──────────────────┬─────────────────────────────┐
# MAGIC     ▼              ▼                  ▼                             ▼
# MAGIC  UC functions   search_products    get_return_policy            genie_analytics  ◄── NEW
# MAGIC  (one order /   (Vector Search,    (policy text)                (Genie Conversation API)
# MAGIC   one product)   marketing docs)                                     │
# MAGIC     │              │                                                 ▼
# MAGIC     └──────────────┴────────── all run AS YOU (on-behalf-of-user) ──►  Genie agent
# MAGIC                                 → Unity Catalog masks follow you       "TechMart Support Analytics"
# MAGIC                                                                         → NL→SQL on agent-apps-shared
# MAGIC ```
# MAGIC - Your app calls Genie through a new tool, **`genie_analytics`**. The model routes **"how many / is it
# MAGIC   getting worse / compare / which customers"** questions to Genie, and single lookups to the UC
# MAGIC   functions. Nothing hard-codes this routing; the tool descriptions steer the model.
# MAGIC - The app finds your Genie agent **by name** (`TechMart Support Analytics`), the same way it finds the
# MAGIC   SQL warehouse, so you don't paste any IDs.
# MAGIC - Genie runs **on behalf of you**, like every other tool. The column mask that redacts customer PII
# MAGIC   in Module 1 also redacts it in Genie's answers.
# MAGIC
# MAGIC ## What Genie can see
# MAGIC Six tables in the shared TechMart schema:
# MAGIC ```
# MAGIC                        ┌──────────────┐
# MAGIC                        │  customers   │  loyalty_tier, region, email🔒, address🔒
# MAGIC                        └──────┬───────┘
# MAGIC                               │ customer_id
# MAGIC   ┌──────────────┐     ┌──────┴───────┐     ┌──────────────────┐
# MAGIC   │   products   ├─────┤    orders    ├─────┤ support_tickets  │  category, priority,
# MAGIC   │ (catalog —   │ pid │ order_date,  │ oid │ created_date,    │  csat, summary
# MAGIC   │  all STRING) │     │ lot_code,    │     └──────────────────┘
# MAGIC   └──────────────┘     │ quantity,    │     ┌──────────────────┐
# MAGIC                        │ total_price  ├─────┤     returns      │  reason, refund_amount
# MAGIC   ┌──────────────┐     └──────────────┘ oid └──────────────────┘
# MAGIC   │   policies   │  official return / warranty text (stands alone)
# MAGIC   └──────────────┘
# MAGIC   pid = product_id · oid = order_id · 🔒 = Unity Catalog column mask
# MAGIC ```
# MAGIC - **`orders.lot_code`** records the **production lot** a unit shipped from. `P006-L2603` means product
# MAGIC   P006, made in **March 2026**. Keep that in mind.
# MAGIC - `support_tickets` and `returns` link to an order, so every complaint traces back to a product **and**
# MAGIC   a production lot.
# MAGIC
# MAGIC ## Something is going on in this data
# MAGIC In Module 1 you found bugs in the **marketing docs**. This time the problem is in the
# MAGIC **operational data**: one product has a problem that is **getting worse**, and the marketing copy
# MAGIC says nothing about it. You won't find it by looking up one order, and Vector Search will never
# MAGIC surface it. Once your app can call Genie, you'll ask it to track down what's wrong, how bad it is,
# MAGIC and who is affected. Run the next cell for a first look.

# COMMAND ----------

# MAGIC %md
# MAGIC ### A quick look at the data
# MAGIC Row counts, a few support tickets, and ticket volume by category over the last 9 months. Notice
# MAGIC the `***REDACTED***` emails (the column mask, applied to **you**). Is any category behaving
# MAGIC differently from the others?

# COMMAND ----------

import json
import re

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
EMAIL = spark.sql("SELECT current_user() AS u").collect()[0]["u"]
LAB_DIR = f"/Workspace/Users/{EMAIL}/agent_apps_lab"
SPEC_PATH = f"{LAB_DIR}/GENIE_AGENT_SPEC.md"


def load_spec(path: str = SPEC_PATH) -> dict:
    """Parse the single ```json block in GENIE_AGENT_SPEC.md (the source of truth)."""
    with open(path) as f:
        md = f.read()
    m = re.search(r"```json\s*(\{.*?\})\s*```", md, re.S)
    if not m:
        raise ValueError(f"No ```json block found in {path}")
    return json.loads(m.group(1))


SPEC = load_spec()
FQ = f"{SPEC['catalog']}.{SPEC['schema']}"


# [S4-FIX] find_agent() moved here from the Fallback cell (2026-11-01): the check cell below needs it
# even when the agent was built with Genie Code and the Fallback cell was never run (was a NameError).
def find_agent(title: str, wait_s: int = 0):
    """Return the space_id of the Genie agent with this exact title that I can see, or None.
    A newly created agent can take a few seconds to appear in the list, so callers that just
    created one pass wait_s to keep looking."""
    import time
    deadline = time.time() + wait_s
    while True:
        token = None
        while True:
            resp = w.api_client.do("GET", "/api/2.0/genie/spaces",
                                   query={"page_token": token} if token else None)
            for s in resp.get("spaces", []) or []:
                if s.get("title") == title:
                    return s["space_id"]
            token = resp.get("next_page_token")
            if not token:
                break
        if time.time() >= deadline:
            return None
        time.sleep(5)

print("Rows per table Genie will use:")
for t in SPEC["tables"]:
    print(f"  {t:<16} {spark.table(f'{FQ}.{t}').count():>6,}")

display(spark.sql(f"""
    SELECT c.first_name, c.last_name, c.email, c.loyalty_tier, t.created_date, t.category,
           t.priority, t.summary
    FROM {FQ}.support_tickets t JOIN {FQ}.customers c USING (customer_id)
    ORDER BY t.created_date DESC LIMIT 8"""))

display(spark.sql(f"""
    WITH as_of AS (SELECT max(order_date) AS d FROM {FQ}.orders)
    SELECT date_format(t.created_date, 'yyyy-MM') AS month, t.category, count(*) AS tickets
    FROM {FQ}.support_tickets t, as_of
    WHERE t.created_date > add_months(as_of.d, -9)
    GROUP BY 1, 2 ORDER BY 1, 2"""))
# Tip: switch the second result to a bar chart (month on X, tickets on Y, group by category).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build your Genie agent
# MAGIC Everything the agent needs (tables, instructions, sample questions) is in
# MAGIC **`GENIE_AGENT_SPEC.md`** in this folder. Open it and skim it. The JSON block at the bottom is
# MAGIC exactly what gets built.
# MAGIC
# MAGIC **Two ways to build it. Pick one:**
# MAGIC 1. **Genie Code (recommended).** Run the next cell, then follow its instructions.
# MAGIC 2. **Click-through fallback.** Skip to *Fallback* below and run that cell instead.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Get your Genie Code prompt
# MAGIC Run this cell. It finds the shared SQL warehouse and prints a prompt with **your** values filled
# MAGIC in. Copy the prompt from the output box.

# COMMAND ----------

wh = next((x for x in w.warehouses.list() if x.name == SPEC["warehouse_name"]), None)
assert wh, f"SQL warehouse '{SPEC['warehouse_name']}' not found — ask your instructor (workshop setup creates it)."

GENIE_CODE_PROMPT = f"""Create a Genie agent exactly as specified in the attached file GENIE_AGENT_SPEC.md ({SPEC_PATH}). The JSON block in that file is the source of truth:
- Title and description: exactly as written.
- Tables: only the {len(SPEC['tables'])} tables listed, in {SPEC['catalog']}.{SPEC['schema']}.
- Instructions: add every line of "instructions" as the agent's text instructions.
- Sample questions: add every "sample_questions" entry.
- SQL warehouse: {SPEC['warehouse_name']} (id {wh.id}).
Do not add example SQL yet, and do not modify any tables or permissions. When you're done, reply with the agent's ID and link."""

print("STEP 1 — In Genie Code, attach GENIE_AGENT_SPEC.md (Add context → Attach files, or type @GENIE_AGENT_SPEC.md).")
print("STEP 2 — Paste this prompt and send it. Click Allow/Run when Genie Code asks.\n")
print("=" * 100)
print(GENIE_CODE_PROMPT)
print("=" * 100)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Optional · Add example SQL (second prompt)
# MAGIC Example SQL teaches Genie the exact query patterns for the hardest questions: tickets per
# MAGIC month, failure rate by production lot, and affected customers. Once the agent exists, send this
# MAGIC follow-up in the **same** Genie Code chat:
# MAGIC
# MAGIC ```
# MAGIC Add the three "example_sql" entries from GENIE_AGENT_SPEC.md to the TechMart Support Analytics Genie agent as example SQL queries. Use each question and its SQL exactly as written.
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fallback · Create the agent with the API (skip if Genie Code worked)
# MAGIC ⚠️ **Only run the next cell if Genie Code did not create your agent.** It runs the helper notebook
# MAGIC `02_Add_Genie_fallback`, which builds the same agent from the same spec through the Genie REST API, as
# MAGIC you. Safe to re-run: an existing agent with this name is updated, not duplicated. `[S4-GENIE]` *The
# MAGIC fallback code now lives in that helper so this notebook stays short.*

# COMMAND ----------

# DBTITLE 1,⚠️ Fallback — only run this if Genie Code didn't create your agent
# MAGIC %run ./02_Add_Genie_fallback

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Check your agent (run this whichever way you built it)
# MAGIC Finds your agent **by name**, the same way your app will, and asks it the first storyline
# MAGIC question. You should get a monthly count of AudioMax Sport Earbuds battery tickets that climbs
# MAGIC over the last several months.

# COMMAND ----------

import time

# [S4-FIX] clear message if the first code cell ("A quick look at the data") wasn't run in this session
assert "find_agent" in globals() and "SPEC" in globals(), (
    "Run the first code cell ('A quick look at the data') first — it defines SPEC and find_agent().")
SPACE_ID = find_agent(SPEC["title"], wait_s=90)
assert SPACE_ID, (f"No Genie agent named '{SPEC['title']}' found. Re-check the name in Genie Code, "
                  "or run the Fallback cell.")
print(f"Found '{SPEC['title']}' ({SPACE_ID})\n")

QUESTION = "How many battery tickets per month have we had for the AudioMax Sport Earbuds?"
msg = w.api_client.do("POST", f"/api/2.0/genie/spaces/{SPACE_ID}/start-conversation",
                      body={"content": QUESTION})
conv_id, msg_id = msg["conversation_id"], msg["message_id"]
path = f"/api/2.0/genie/spaces/{SPACE_ID}/conversations/{conv_id}/messages/{msg_id}"
for _ in range(60):
    msg = w.api_client.do("GET", path)
    if msg.get("status") in ("COMPLETED", "FAILED", "CANCELLED"):
        break
    time.sleep(3)
print(f"Q: {QUESTION}\nstatus: {msg.get('status')}")

# [S4-GENIE] Show the answer first, then the SQL, then the rows as a real table (was raw lists first).
import re as _re
import pandas as pd

answers, queries = [], []
for att in msg.get("attachments", []) or []:
    if att.get("text"):
        answers.append(att["text"].get("content", ""))
    if att.get("query"):
        queries.append(att)

for a in answers:
    print("\nGenie's answer:\n" + _re.sub(r"\*\*(.+?)\*\*", r"\1", a))  # drop **bold** markers

for att in queries:
    print("\nThe SQL Genie ran (you can expand the same SQL in the Genie UI):\n")
    print(att["query"].get("query", ""))
    res = w.api_client.do("GET", f"{path}/attachments/{att['attachment_id']}/query-result")
    sr = res.get("statement_response", {}) or {}
    cols = [c["name"] for c in (sr.get("manifest", {}).get("schema", {}).get("columns", []) or [])]
    rows = (sr.get("result", {}) or {}).get("data_array", []) or []
    if rows:
        df = pd.DataFrame(rows, columns=cols or None)
        # ISO timestamps like 2026-05-01T00:00:00.000Z -> 2026-05-01
        df = df.apply(lambda col: col.str.replace(r"T00:00:00(\.000)?Z$", "", regex=True)
                      if pd.api.types.is_string_dtype(col) or col.dtype == object else col)
        print("\nThe result rows:")
        display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Meet your Genie agent `[S4-GENIE]`
# MAGIC
# MAGIC You've built **TechMart Support Analytics**. Before the app uses it as a tool, try it yourself, the way a support lead would. You'll see what Genie does with a question, how it remembers a conversation, and the **two modes** Genie can work in.
# MAGIC
# MAGIC ### 🧭 Open your agent in the Genie UI
# MAGIC
# MAGIC 1. In the left sidebar, click **Genie**.
# MAGIC 2. Find **TechMart Support Analytics** in the list of agents and open it. Use the link printed by the check cell above if that's easier.
# MAGIC 3. Take a quick look around before you ask anything:
# MAGIC
# MAGIC | Where | What it shows |
# MAGIC |---|---|
# MAGIC | **Chat area** (center) | Your conversation. Each answer has the **SQL Genie ran**. Expand it, because that's how you check Genie's work |
# MAGIC | **Sample questions** | The starter questions from `GENIE_AGENT_SPEC.md` |
# MAGIC | **Mode selector** next to the message box | Switches between **Chat** and **Agent** mode (explained below) |
# MAGIC | **Configure → Data** | The 6 tables this agent can query, and nothing else |
# MAGIC | **Configure → Instructions** | The 11 instruction lines from the spec: joins, lot codes, "today", the partial month, PII |
# MAGIC | **New chat** | Starts a fresh conversation, so Genie forgets earlier context |
# MAGIC
# MAGIC > 💡 Genie runs **as you**. Everything it can see is filtered by your Unity Catalog permissions, so the PII mask from Module 1 applies here too.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 🔀 Two modes: Chat and Agent
# MAGIC
# MAGIC The same Genie agent can answer in two different ways:
# MAGIC
# MAGIC - **Chat mode** answers a question by writing **one SQL query**, running it, and replying with the result. It's quick and predictable, and good for "how many / which / compare" questions. It also remembers the conversation, so a follow-up like *"which product is that?"* works.
# MAGIC - **Agent mode** (formerly *Research Agent*) treats the question as an **investigation**. It plans several steps, runs multiple queries, checks the results, and writes a report with citations. It's slower, and suited to open-ended questions: *"why…?"*, *"look through… and summarize"*. A faster variant, **Flash**, is in beta.
# MAGIC
# MAGIC | | **Chat mode** | **Agent mode** |
# MAGIC |---|---|---|
# MAGIC | **Best for** | Specific questions one query can answer | Open-ended, multi-step investigations |
# MAGIC | **How it works** | Question → one SQL query → answer | Plans → several queries → evaluates → iterates → report |
# MAGIC | **You get back** | Answer, generated SQL, result table, optional chart | A written report with citations, supporting tables and charts |
# MAGIC | **Speed** | Seconds | Longer (up to minutes) |
# MAGIC | **Follow-ups** | Yes, same conversation | Yes, same conversation (the mode is fixed for that conversation) |
# MAGIC | **Data it can use** | The agent's tables | The agent's tables, plus files in UC volumes and MCP-connected sources |
# MAGIC | **API** | Conversation API: `POST /api/2.0/genie/spaces/{space_id}/start-conversation`, then poll the message | Agent API: `POST /api/2.0/genie/agents/{agent_id}/responses`, which streams progress (server-sent events) |
# MAGIC | **Docs** | [Conversation API guide](https://docs.databricks.com/aws/en/genie-agents/conversation-api) · [Start conversation reference](https://docs.databricks.com/api/genie/v1/genie-start-conversation) | [Agent mode API](https://docs.databricks.com/aws/en/genie-agents/api) |
# MAGIC | **Availability** | Generally available | A workspace admin must turn it on from the **Previews** page |
# MAGIC
# MAGIC More background: [Genie Agents concepts](https://docs.databricks.com/aws/en/genie-agents/concepts).
# MAGIC
# MAGIC > 🛠️ **Why your app uses Chat mode.** In Module 3 your support app calls Genie as a **tool**: one question in, one answer back, in a few seconds, while the rep is on the phone. Chat mode fits that exactly. Agent mode would need the app to handle a stream of progress events, wait minutes, and cancel runs, which is a lot more app code for a live support chat. It's a good fit for analysts, and later for an app built around longer investigations.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 🧪 Try it: three questions
# MAGIC
# MAGIC Ask these **in order**. Questions 1 and 2 go in the **same Chat-mode conversation**. Question 3 goes in a **new Agent-mode conversation**. Copy each question from the table.
# MAGIC
# MAGIC | # | Mode | Question | What it shows |
# MAGIC |---|---|---|---|
# MAGIC | 1 | Chat | How many support tickets did we get in the last 3 months, by category? | A broad count over the whole ticket table. Expand the SQL, and note how Genie decided what "last 3 months" means |
# MAGIC | 2 | Chat (follow-up) | Which product accounts for most of the battery tickets? | **Conversation memory.** You never restate "battery tickets in the last 3 months", because Genie carries the context from question 1 |
# MAGIC | 3 | **Agent (new chat)** | Look through our support tickets for any safety-related complaints and summarize what you find. | **Searching the haystack.** There's no "safety" category, so Genie has to dig through priorities and ticket summaries over several steps |
# MAGIC
# MAGIC > ⏱️ Question 3 takes longer, because Agent mode is investigating, not running a single query. If your workspace doesn't show an Agent option, just read this step. The app uses Chat mode either way.

# COMMAND ----------

# MAGIC %md
# MAGIC ### What you should have noticed
# MAGIC
# MAGIC - **One category stands out.** Battery tickets far outnumber every other category, and almost all of them are for a single product: the **AudioMax Sport Earbuds**. Now open that product's marketing doc from Module 1. It still promises an *"8-hour battery"*. The marketing copy says nothing about this problem; the operational data does.
# MAGIC - **Genie shows its work.** Every answer comes with the SQL it ran, so you can check *how* it defined "last 3 months" or "battery ticket". Different wording can mean a different definition and a different number.
# MAGIC - **Conversations have memory.** Question 2 relied on question 1. Click **New chat** and ask question 2 on its own: Genie has to guess what "the battery tickets" means.
# MAGIC - **Agent mode dug deeper.** With no "safety" category, it still found the **overheating reports** (high-priority battery tickets that mention heat) by combining several queries. That's the kind of question Agent mode is for.
# MAGIC - **Governance came along.** Any customer emails in the results show `***REDACTED***`. Genie ran as you.
# MAGIC
# MAGIC > ➡️ **Next: Module 3 (`03_Deploy_App`).** You'll deploy the support app with Genie wired in as a tool, `genie_analytics` (Chat mode), then take a real customer call and watch the app decide on its own when to ask Genie.
