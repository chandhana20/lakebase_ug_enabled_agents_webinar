# Lakebase — Unity AI Gateway–Enabled Agents (Webinar)

Materials for deploying and governing a Databricks Apps agent whose LLM calls route through
**Unity AI Gateway**, with **Lakebase** conversation memory.

The example agent is **TechMart**, a customer-support agent (OpenAI Agents SDK on Databricks Apps)
that orchestrates a Genie analytics agent, Vector Search, and Unity Catalog function tools. Data
access runs on-behalf-of the signed-in user (OBO) so Unity Catalog governance follows the person;
conversation history is stored in Lakebase Postgres.

## What this demonstrates

- **Unity AI Gateway on a model service** — route agent LLM traffic through a governed endpoint.
- **Guardrails** — PII masking, unsafe-content / safety, prompt-injection, valid-topics, invalid-keywords.
- **Rate limits** — per-user request/token caps (429 on breach).
- **Observability & tracing** — `system.ai_gateway.usage` (latency, tokens, routing) and inference-table payload logging.
- **Budgets** — Unity Gateway budget scoped by endpoint tag (alert / attribution).
- **Lakebase memory** — per-session conversation transcripts in autoscaling Postgres.

## Notebooks

| Notebook | Purpose |
|---|---|
| `notebooks/setup_ai_gateway_app.py` | Deploy a TechMart agent routed through the gateway: configure the gateway, prepare the app source, validate, deploy, test. |
| `notebooks/04_AI_Gateway.py` | Configure the gateway in the UI and verify usage/attribution with read-only SQL. |

## Prerequisites

- Databricks workspace with Unity AI Gateway + usage tracking enabled.
- A Unity AI Gateway model service fronting a foundation model (the notebooks reference `techmart_gw`).
- Account-admin for budgets and for reading `system.*` tables.
- The PII / safety guardrails are added in the gateway's **Policies** tab (UI); they apply live.

## Run order

1. Import the notebooks into your Databricks workspace.
2. Add the desired guardrail policies to the gateway model service (Policies tab).
3. Run `setup_ai_gateway_app` (Run All) to deploy the governed app.
4. Use `04_AI_Gateway` to inspect usage, attribution, and budget signals.
