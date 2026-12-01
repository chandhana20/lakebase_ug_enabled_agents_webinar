# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Module 2 · Add Genie (~15 min)
# MAGIC
# MAGIC ## Why your agent needs Genie
# MAGIC Your support agent will include several **point tools**. Each one answers a question about **one thing**:
# MAGIC
# MAGIC | Tool | Answers | Example |
# MAGIC |---|---|---|
# MAGIC | `get_order_status` (UC function) | one order | *"What's the status of ORD-10001?"* |
# MAGIC | `get_product_details` (UC function) | one product | *"Is the ProBook X700 in stock?"* |
# MAGIC | `get_return_policy` (UC function) | the official policy text | *"What's the warranty?"* |
# MAGIC | `search_products` (Vector Search) | marketing product docs | *"Which headphones are good for the gym?"* |
# MAGIC
# MAGIC None of them can answer *"Is this a one-off, or are many customers reporting it?"* That requires
# MAGIC **SQL across thousands of rows**: counting, joining, trending, comparing. You could write a new UC
# MAGIC function for every such question, but you'd never finish, and follow-ups like *"is it getting
# MAGIC worse?"* can't be written ahead of time.
# MAGIC
# MAGIC A **Genie Agent** (formerly, *Genie Space*) closes that gap. You give it governed tables plus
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
# MAGIC  UC functions   search_products    get_return_policy            genie_analytics  
# MAGIC  (one order /   (AI Search,        (policy text)                (Genie Conversation API)
# MAGIC   one product)   marketing docs)                                     │
# MAGIC     │              │                                                 ▼
# MAGIC     └──────────────┴────────── all run AS YOU (on-behalf-of-user) ──►  Genie agent
# MAGIC                                 → Unity Catalog masks follow you       "TechMart Support Analytics"
# MAGIC                                                                         → NL→SQL on agent-apps-shared
# MAGIC ```
# MAGIC - Your app calls Genie through a tool, **`genie_analytics`**. The model routes **"how many / is it
# MAGIC   getting worse / compare / which customers"** questions to Genie, and single lookups to the UC
# MAGIC   functions. Nothing hard-codes this routing; the tool descriptions steer the model.
# MAGIC - The app finds your Genie agent **by name** (`TechMart Support Analytics`), the same way it finds the
# MAGIC   SQL warehouse, so you don't have resource IDs stuck in your code to complicate your DevOps (Dev/Test/Prod) deployment process.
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
# MAGIC - `support_tickets` and `returns` link to an order, so every complaint traces back to a product **and
# MAGIC   a production lot**.
# MAGIC
# MAGIC ## Something is going on in this data
# MAGIC In Module 1 you data quality issues in the **marketing docs**. This time there is a real business problem hidden in the
# MAGIC **operational data**: one product has a problem that is **getting worse**. You won't find it by looking up orders, and AI Search will never
# MAGIC find it. But your agent is connected to Genie and it will help you track down what's wrong, how bad it is,
# MAGIC and who is affected. 

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Take a look at the data
# MAGIC > ➡️ Please **Run** the cell below.
# MAGIC This produces two outputs:
# MAGIC 1. A table showing customer comments in support tickets related to `Battery` issues. Browse these comments.
# MAGIC 2. A table showing support issues by month.
# MAGIC > ➡️ Click the "+" button on the second output table to create a visualization of the data. 
# MAGIC
# MAGIC Tip: Uncheck the "Horizontal" box to make a vertical bar chart showing support issues by month, grouped by `category`.

# COMMAND ----------

# DBTITLE 1,Load spec and preview data
import json
import re

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
EMAIL = spark.sql("SELECT current_user() AS u").collect()[0]["u"]
LAB_DIR = "/Workspace" + dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get().rsplit("/", 1)[0]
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
# Tip: click the + button to make a visualization of the second query output; uncheck the Horizontal box to make a vertical bar (month on X, tickets on Y, group by category).

# COMMAND ----------

# MAGIC %md
# MAGIC ### What did you notice?
# MAGIC > Battery issues **spiked 6 months ago** and are climbing.
# MAGIC
# MAGIC ![image_1795570699290.png](img/image_1795570699290.png "image_1795570699290.png")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Let's Build your Genie Agent
# MAGIC There is a comprehensive UI for creating Genie Agents where you can choose the data tables, specify custom instructions, define trusted SQL queries, and more. For the sake of time in this workshop you'll feed all this configuration data to Genie Code in a prompt and it will make your Genie Agent for you.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Get your Genie Code prompt 
# MAGIC
# MAGIC > ➡️ Please **Run** the cell below and then **copy its output into Genie Code and submit it**.
# MAGIC
# MAGIC
# MAGIC While you are waiting for your Genie Agent to be created, you can browse `GENIE_AGENT_SPEC.md` to see what tables and instructions are being provided.

# COMMAND ----------

wh = next((x for x in w.warehouses.list() if x.name == SPEC["warehouse_name"]), None)
assert wh, f"SQL warehouse '{SPEC['warehouse_name']}' not found — ask your instructor (workshop setup creates it)."

GENIE_CODE_PROMPT = f"""Create a Genie agent exactly as specified in the attached file GENIE_AGENT_SPEC.md ({SPEC_PATH}). The JSON block in that file is the source of truth:
- Title and description: exactly as written.
- Tables: only the {len(SPEC['tables'])} tables listed, in {SPEC['catalog']}.{SPEC['schema']}.
- Instructions: add every line of "instructions" as the agent's text instructions.
- Sample questions: add every "sample_questions" entry.
- Example SQL: add every "example_sql" entry, using each question and its SQL exactly as written.
- SQL warehouse: {SPEC['warehouse_name']} (id {wh.id}).
Do not modify any tables or permissions. 
When you're done, reply with the agent's ID and link."""

print(GENIE_CODE_PROMPT)


# COMMAND ----------

# MAGIC %md
# MAGIC ### What gets created?
# MAGIC You should see something like this in Genie Code when its finished.
# MAGIC ![image_1796055839173.png](./img/image_1796055839173.png "image_1796055839173.png")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Meet your Genie Agent
# MAGIC
# MAGIC Open your new Genie Agent and ask it a question.
# MAGIC
# MAGIC Then we'll have a tour of the UI and discuss the **two modes** Genie Agents can operate in.
# MAGIC
# MAGIC ### ➡️ Open your Genie Agent UI
# MAGIC
# MAGIC 1. In the left sidebar, **right-click Genie Agents** and choose **open in new browser tab**.
# MAGIC > Tip: its helpful to have this Notebook and the Genie Agent in two browser tabs so you can switch back and forth.
# MAGIC 2. In the Genie Agent tab find your **TechMart Support Analytics** agent and click it. 
# MAGIC 3. Ask it the following question (leave the mode toggle set to `Agent` (vs. `Chat`) for now: 
# MAGIC
# MAGIC > `How many battery tickets per month have we had for the AudioMax Sport Earbuds?`
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Two modes: Chat and Agent
# MAGIC
# MAGIC The same Genie Agent can answer in two different ways:
# MAGIC
# MAGIC - **Chat mode** answers a question by writing **one SQL query**, running it, and replying with the result. It's quick and predictable, and good for "how many / which / compare" questions. It also remembers the conversation, so a follow-up like *"which product is that?"* works.
# MAGIC - **Agent mode** treats the question as an **investigation**. It plans several steps, runs multiple queries, checks the results, and writes a report with citations. It's slower, and suited to open-ended questions: *"why…?"*, *"look through… and summarize"*. A faster variant of Agent mode called **Flash** is in beta.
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
# MAGIC
# MAGIC
# MAGIC More background: [Genie Agents concepts](https://docs.databricks.com/aws/en/genie-agents/concepts).
# MAGIC
# MAGIC > 🛠️ **Why your app uses Chat mode.** In Module 3 your support app calls Genie as a **tool**: one question in, one answer back, in a few seconds, while the rep is on the phone. Chat mode fits that exactly. Agent mode would need the app to handle a stream of progress events, handle cancel events, and more, which is more involved than we have time for in this workshop. It's a good fit for analysts, or an app built to support longer investigations.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Try it: three questions
# MAGIC
# MAGIC Ask these **in order**. For questions 1 and 2 click the Pencil icon at the top to start a new chat and choose **Chat-mode**. For question 3 use a new **new Agent-mode** conversation. 
# MAGIC
# MAGIC Copy each question from the table below.
# MAGIC
# MAGIC | # | Mode | Question | What it shows |
# MAGIC |---|---|---|---|
# MAGIC | 1 | Chat | How many support tickets did we get in the last 3 months, by category? | A broad count over the whole ticket table. Click `Show Code`, and note how Genie decided what "last 3 months" means |
# MAGIC | 2 | Chat (follow-up) | Which product accounts for most of the battery tickets? | **Conversation memory.** You never restate "battery tickets in the last 3 months", because Genie carries the context from question 1 |
# MAGIC | 3 | **Agent (new chat)** | Look through our support tickets for any safety-related complaints and summarize what you find. | **Searching the haystack.** There's no "safety" category, so Genie has to dig through priorities and ticket summaries over several steps |
# MAGIC
# MAGIC > ⏱️ Question 3 takes longer, because Agent mode is investigating, not running a single query.

# COMMAND ----------

# MAGIC %md
# MAGIC ### What you should have noticed
# MAGIC
# MAGIC - **One category stands out.** Battery tickets far outnumber every other category, and almost all of them are for a single product: the **AudioMax Sport Earbuds**. The marketing doc promises an *"8-hour battery"* but the operational data surfaces a concern.
# MAGIC - **Genie shows its work.** Every answer comes with the SQL it ran, so you can check *how* it defined "last 3 months" or "battery ticket". Different wording can mean a different definition and a different number.
# MAGIC - **Conversations have memory.** Question 2 relied on question 1. 
# MAGIC - **Agent mode dug deeper.** With no "safety" category, it still found the **overheating reports** (high-priority battery tickets that mention heat) by combining several queries. That's the kind of question Agent mode is for.
# MAGIC
# MAGIC > ➡️ Please **Continue** to the next module `03_Deploy_App`.