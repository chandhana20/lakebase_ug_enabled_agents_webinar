# Databricks notebook source
# MAGIC %md
# MAGIC # Module 2 · Add Genie (PLACEHOLDER)
# MAGIC
# MAGIC Add **Genie** as a tool so the agent can answer structured/aggregation questions
# MAGIC (counts, trends, revenue) over `serverless_stable_n0czyh_catalog.agent_apps_shared`
# MAGIC — alongside Vector Search (docs) and the UC function tools (point lookups).
# MAGIC
# MAGIC 🚧 Placeholder — to be built. Design: the architecture doc →
# MAGIC https://docs.google.com/document/d/1Y22ENVWn3KOf0A0UEXectjkWFYL4bm6oUJRXZBQYVCc/edit

# COMMAND ----------

# MAGIC %md
# MAGIC ## TODO
# MAGIC 1. Create a Genie space over `orders`, `products`, `policies` (warehouse `agent-apps-shared`).
# MAGIC 2. Wire it into `agent/genie_tool.py` (Conversation API, OBO) and register in `agent/app.py`.
# MAGIC 3. Redeploy; ask an aggregation question and confirm the agent routes to Genie (not Vector Search).
