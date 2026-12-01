# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 🛠️ AI Application Development Patterns — *Start Here*
# MAGIC
# MAGIC You're a data engineer at **TechMart** (a fictional electronics retailer) standing up an AI
# MAGIC customer-support agent: **build** it on Databricks Apps, **govern** it, deliberately **break**
# MAGIC it, **measure** the breakage with LLM judges, **fix** it, and **prove** the fix.
# MAGIC
# MAGIC > **This is a coding-agent-driven lab.** You *direct* **Genie Code** and it writes/deploys for
# MAGIC > you.

# COMMAND ----------

# MAGIC %md
# MAGIC ## How this lab works
# MAGIC 1. **The data and AI functions you need** were created for you in `agent_apps_workshop.shared` 
# MAGIC 2. You also have access to a shared **SQL Warehouse**, shared **Vector Search** endpoint, and your own schema in a **Lakebase** project.
# MAGIC 3. You will create your own **Genie Agent** and then deploy your own **App** that pulls everything together.

# COMMAND ----------

# MAGIC %md
# MAGIC ## ⭐ Module 0 — Meet Genie Code (2 min)
# MAGIC Genie Code is your in-workspace coding agent. Its built-in **skills** give it the platform
# MAGIC mechanics — but it needs to know about *our* TechMart lab.
# MAGIC 1. **Open Genie Code** 
# MAGIC > ➡️ Click the "lamp" icon in the banner (top, right).
# MAGIC 2. **See what it knows...**
# MAGIC > ➡️ Ask: `"What skills do you have available?"` (Notice, no TechMart skill yet).
# MAGIC 3. **Pass it your lab context:** 
# MAGIC > ➡️ Type **`@lab`**, pick the **`@LAB_CONTEXT.md`** file from the list, and then press submit.
# MAGIC  
# MAGIC  Continue to the next cell.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Your lab values
# MAGIC ➡️ Please Run the cell below. 
# MAGIC
# MAGIC It prints the shared names you (and Genie Code) will use throughout the lab.

# COMMAND ----------

# DBTITLE 1,Set up lab variables
import re

email = (spark.sql("SELECT current_user() AS u").collect()[0]["u"] or "").strip()
# App names must be unique per deploy, so derive a per-user suffix from your email.
username = re.sub(r"-+", "-", re.sub(r"[^a-z0-9]", "-", email.split("@")[0].lower())).strip("-")
if username and username[0].isdigit():
    username = "u-" + username

CATALOG = "agent_apps_workshop"
SCHEMA = "shared"
# Databricks Apps names must be lowercase letters/digits/hyphens and <= 30 chars (no trailing
# hyphen). Keep the TAIL of the username when truncating: lab usernames share a long common
# PREFIX and differ in the trailing digits — the tail is what makes each name unique.
APP_NAME = ("agent-app-" + username[-19:].lstrip("-")).rstrip("-") 
# App URLs are <app-name>-<workspace-id>.<cloud-domain>; derive ours from the workspace id so the

print(f"Signed in as:         {email}")
print(f"Shared TechMart data: {CATALOG}.{SCHEMA}   (products, orders, policies, product_docs + product_docs_vs)")
print(f"Agent tools (UC fns): {CATALOG}.{SCHEMA}.{{get_product_details, get_order_status, get_return_policy}}")
print(f"SQL warehouse:        agent-apps-shared   (your agent runs the tools on-behalf-of-you)")
print(f"Your app name:        {APP_NAME}   (you deploy your own app; <=30 chars)")
print(f"Your memory schema:   memory_{APP_NAME.replace('-', '_')}   (your agent's Lakebase conversation history lives here)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## What's Next...
# MAGIC | # | Module | You'll… |
# MAGIC |---|---|---|
# MAGIC | 1 | **Explore the data** | Browse the data in `agent_apps_workshop.shared`and identify an important **data quality** issue. |
# MAGIC | 2 | **Create a Genie Agent** | Direct Genie Code to create a **Genie Agent** and ask questions about your data. |
# MAGIC | 3 | **Deploy an Agentic App** | Because your agent runs **on-behalf-of-you**, Unity Catalog governance policies auto-redact customer PII — see it live in your agent. |
# MAGIC | 4 | **Govern the App** | See four different governance controls available with **Unity Gateway**. |
# MAGIC | 5 | **Evaluate & fix** | Use **LLM as a judge** to evaluate the accuracy of your agent and then improve it. |
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC
# MAGIC > ➡️ Please **Continue** to the next module `01_Explore_Data`.