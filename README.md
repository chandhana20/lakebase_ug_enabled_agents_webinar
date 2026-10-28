# Lakebase — Unity AI Gateway–Enabled Agents (Webinar)

TechMart customer-support agent on Databricks Apps, governed by **Unity AI Gateway** and backed by
**Lakebase** conversation memory. The agent (OpenAI Agents SDK) calls Unity Catalog function tools
and Vector Search on-behalf-of the signed-in user (OBO), so UC governance follows the person; its
LLM calls route through a Unity AI Gateway model service for PII masking, guardrails, rate limits,
tracing, and cost attribution.

## What it demonstrates

- **Unity AI Gateway** on a model service — guardrails (PII, safety, prompt-injection, topics),
  per-user rate limits, usage tracking, inference-table tracing, budget-by-tag.
- **Lakebase memory** — per-session conversation transcripts in autoscaling Postgres.
- **OBO governance** — data tools run as the user; a UC column mask redacts order PII for non-admins.
- **Agent orchestration** — UC function tools, Vector Search, and an optional Genie analytics agent.

## Repo layout

```
agent_apps_lab/              # the participant lab
  00_Start_Here.py
  01_Explore_Data.py
  02_Add_Genie.py            # optional Genie / multi-agent module
  03_Deploy_App.py           # validated deploy sequence (create -> role -> scopes -> deploy)
  04_AI_Gateway.py           # configure the gateway, deploy the UG-enabled app, and observe
  05_Evaluate_and_Fix.py
  LAB_CONTEXT.md
  agent/                     # the agent app source (OBO tools, SP memory)
  agent_gateway/             # gateway-routed variant of the app source (deployed by 04)
agent_apps_setup/            # instructor / provisioning
  agent_apps_setup.py        # creates catalog/schema, tables, UC functions, VS index, warehouse
  guide_app/                 # lab guide companion app
create_genie_space.py        # provisioner for the Genie space (used by 02_Add_Genie)
```

## Environment notes

- **Catalog/schema are environment-specific.** The canonical workshop (Vocareum, unique metastore)
  uses `agent_apps_workshop.shared`. An FEVM-style workspace without `CREATE CATALOG` overrides
  `WORKSHOP_CATALOG` / `WORKSHOP_SCHEMA` to an existing catalog. Set these per workspace in the
  app's `app.yaml`; don't assume one value travels.
- The gateway model-service name and `GATEWAY_BASE_URL` are likewise workspace-specific.
- Guardrails (PII, safety, etc.) are added in the gateway's **Policies** tab (UI) and apply live.
- Budgets and `system.*` reads require account-admin.

## Run order

1. `agent_apps_setup/agent_apps_setup` — provision data, functions, warehouse (per workspace).
2. `agent_apps_lab/00_Start_Here` → `03_Deploy_App` — deploy the base agent.
3. `agent_apps_lab/04_AI_Gateway` — configure the gateway, deploy the UG-enabled app, add guardrail policies (UI), and verify usage/tracing/budget.
