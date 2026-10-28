# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Module 4 · Unity AI Gateway — Govern, Budget & Observe the Model Plane
# MAGIC
# MAGIC Your TechMart agent's LLM traffic flows through a **Unity AI Gateway model service**
# MAGIC (`...agent_apps_gateway.techmart_gw`, fronting a pay-per-token FM endpoint). This module shows the
# MAGIC three things the gateway buys you — and how to *prove* each one with live data:
# MAGIC
# MAGIC | Lever | What it does | Where you see it |
# MAGIC |---|---|---|
# MAGIC | **Budgets (by tag)** | Alert when a *tagged* endpoint's spend crosses a threshold | Account console → Usage → Budgets |
# MAGIC | **Observability** | Per-request latency, TTFB, tokens, routing/fallback, attribution | `system.ai_gateway.usage` |
# MAGIC | **Tracing / payload logging** | Full request+response capture (also the MLflow-eval feed) | inference table on the gateway |
# MAGIC
# MAGIC **You configure everything in the UI (Section A).** The two SQL cells at the end are read-only
# MAGIC *proof* — latency/attribution and the exact spend the budget will see.
# MAGIC
# MAGIC > **Roles:** creating budgets and reading `system.*` is **account-admin** only (by design).
# MAGIC
# MAGIC Architecture doc → https://docs.google.com/document/d/1Y22ENVWn3KOf0A0UEXectjkWFYL4bm6oUJRXZBQYVCc/edit

# COMMAND ----------

# MAGIC %md
# MAGIC ## A · Configure in the UI  ·  **the whole config story (click-through)**
# MAGIC Left sidebar → **AI Gateway** (`/ml/ai-gateway`).

# COMMAND ----------

# MAGIC %md
# MAGIC ### A1 · Open / create the model service → **add a model**
# MAGIC 1. **AI Gateway** → **Model services** tab → open **`techmart_gw`** *(or **Create model service**)*.
# MAGIC 2. **Edit** → **Routing** → **Add model**:
# MAGIC    - **Destination type:** Pay-per-token FM API · Provisioned throughput · External model
# MAGIC    - **Model:** e.g. `system.ai.databricks-gpt-5-4`
# MAGIC    - **Traffic %** (split across models for A/B or fallback) → **Save**
# MAGIC 3. Add a second model + set it as **fallback** if you want to demo routing/failover.

# COMMAND ----------

# MAGIC %md
# MAGIC ### A2 · Rate limits  — the enforceable cost lever (429 on breach)
# MAGIC 1. On the service → **Edit configuration** → **Rate limits** → **Add limit**.
# MAGIC 2. **Scope:** Service-wide · Per user · Per group · Per service principal.
# MAGIC 3. Set **requests/min** and/or **tokens/min** → **Save**. *(MCP services: requests only, no tokens.)*

# COMMAND ----------

# MAGIC %md
# MAGIC ### A3 · Guardrails / PII  — **Policies** tab
# MAGIC 1. Service → **Policies** → **Add policy**.
# MAGIC 2. Choose **PII detection** (and/or safety, prompt-injection/jailbreak).
# MAGIC 3. Apply to **Input / Output / Both**, pick behavior (**MASK** / **BLOCK**) → **Save**. Example for Sensitiive Data Protection - ""

# COMMAND ----------



# COMMAND ----------

# MAGIC %md
# MAGIC ### A4 · Inference tables = tracing / payload logging  — **fixes the "Failed to load traces" error**
# MAGIC 1. Service → **Inference tables** → **Set up**.
# MAGIC 2. Target **catalog** + **schema** (e.g. `serverless_stable_n0czyh_catalog` · `agent_apps_gateway`), optional prefix → **Save**.
# MAGIC 3. Table is created **after the first request**; rows lag a few minutes. You can't point at an
# MAGIC    existing table, and don't rename/alter the generated one.
# MAGIC 4. Needs **MANAGE** on the service + **USE CATALOG** / **USE SCHEMA** / **CREATE TABLE**.

# COMMAND ----------

# MAGIC %md
# MAGIC ### A5 · Tag the service for budget-by-tag  — **Catalog Explorer**
# MAGIC 1. **Catalog** → open the model service (`…agent_apps_gateway.techmart_gw`) → **Tags** → **Add**.
# MAGIC 2. `budget_demo` = `techmart_gw` → **Save**. *(Case-sensitive — must match the budget exactly.)*

# COMMAND ----------

# MAGIC %md
# MAGIC ### A6 · Create the budget  — **Account console** *(account admin)*
# MAGIC Account console → **Usage → Budgets → Add budget**:
# MAGIC - **Workspaces:** this workspace · **Resource type:** **Unity Gateway**
# MAGIC - **Resource tags:** `budget_demo` = `techmart_gw`
# MAGIC - **Threshold:** e.g. `$2`, **Block usage unchecked** · **Alert email:** yours → **Create**
# MAGIC
# MAGIC > Budgets are **alert/attribution**, evaluated off billing usage — the email is **hours-lagged**,
# MAGIC > not real-time. "Block usage" is approximate and can overshoot; leave it off for the demo.

# COMMAND ----------

# MAGIC %md
# MAGIC ### A7 · See it in the UI
# MAGIC - **Observability:** AI Gateway → service → **Usage** tab (volume, errors, latency, cost).
# MAGIC - **Traces:** AI Gateway → **Traces** tab *(if the preview is enabled)* or open the inference table from A4.
# MAGIC - **Budget status:** Account console → **Usage → Budgets**.

# COMMAND ----------

# MAGIC %md
# MAGIC ## B · Live proof (read-only SQL)
# MAGIC The Usage tab is the demo surface; these two queries are the receipts. Account-admin + `SELECT`
# MAGIC on `system` required. **`system.*` tables ingest with a ~20–30 min lag** — if empty, re-run later.
# MAGIC Set the service name / tag if your workshop differs.

# COMMAND ----------

GATEWAY = "serverless_stable_n0czyh_catalog.agent_apps_gateway.techmart_gw"
TAG_KEY, TAG_VAL = "budget_demo", "techmart_gw"

# COMMAND ----------

# MAGIC %md
# MAGIC ### B1 · Observability — latency SLOs, attribution, and the budget tag
# MAGIC `endpoint_tags` is what the **budget filter reads** — confirm your tag shows up here.

# COMMAND ----------

df = spark.sql(f"""
  SELECT requester,
         any_value(destination_name)                   AS routed_to,
         endpoint_tags,
         COUNT(*)                                       AS requests,
         SUM(CASE WHEN status_code=200 THEN 1 END)      AS ok,
         ROUND(percentile(latency_ms, 0.50))            AS p50_ms,
         ROUND(percentile(latency_ms, 0.90))            AS p90_ms,
         ROUND(percentile(time_to_first_byte_ms, 0.50)) AS p50_ttfb_ms,
         SUM(total_tokens)                              AS total_tokens
  FROM system.ai_gateway.usage
  WHERE service_name = '{GATEWAY}'
    AND event_time >= current_timestamp() - INTERVAL 24 HOURS
  GROUP BY requester, endpoint_tags
  ORDER BY requests DESC
""")
display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### B2 · Verify the tagged spend the budget will see
# MAGIC Same predicate the Unity Gateway budget applies (`endpoint_tags[tag] = value`).

# COMMAND ----------

df = spark.sql(f"""
  SELECT date_trunc('DAY', event_time) AS day,
         COUNT(*)          AS requests,
         SUM(total_tokens) AS total_tokens
  FROM system.ai_gateway.usage
  WHERE service_name = '{GATEWAY}'
    AND endpoint_tags['{TAG_KEY}'] = '{TAG_VAL}'
    AND event_time >= current_timestamp() - INTERVAL 7 DAYS
  GROUP BY 1 ORDER BY 1 DESC
""")
display(df)