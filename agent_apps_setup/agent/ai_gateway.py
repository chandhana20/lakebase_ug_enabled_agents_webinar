"""PLACEHOLDER — Unity AI Gateway enablement (not yet wired).

Routing slot for the model-plane governance described in the architecture doc:
  https://docs.google.com/document/d/1Y22ENVWn3KOf0A0UEXectjkWFYL4bm6oUJRXZBQYVCc/edit

KEY CONSTRAINT (verified): AI Gateway on an *agent serving endpoint* supports inference
tables only. This app is NOT an agent endpoint — it runs on Databricks Apps and calls a
*managed LLM endpoint* (LLM_ENDPOINT in app.py). AI Gateway (rate limits, PII guardrails,
usage tracking, inference tables) is fully supported on that managed LLM endpoint, which is
therefore the correct and only enforcement point for this stack.

TO WIRE (next milestone, do NOT do in the simple initial build):
  1. Put a managed LLM serving endpoint (FM API / provisioned throughput / external model)
     in front of the model and point LLM_ENDPOINT at it.
  2. Configure AI Gateway on THAT endpoint:
       - rate limits (TPM/QPM, per user/endpoint)  <- the enforceable cost lever
       - PII + safety guardrails (input + output)
       - usage tracking -> system tables
       - payload logging -> inference tables (also the MLflow eval feed)
  3. Budgets are SEPARATE from the gateway and are alert/attribution, not a hard cap:
       - Account Budget scoped to the serving SKU/tag (alert)
       - Budget policy tag for serverless cost attribution (covers Genie's serverless SQL too)
     Genie has no gateway and no per-space hard cap -> tag + alert only.

Kept inert on purpose: nothing here executes; LLM_ENDPOINT in app.py is unchanged so the
base agent deploys as the stock pay-per-token FMAPI path.
"""

# The managed LLM endpoint to front with AI Gateway. Empty = use the stock LLM_ENDPOINT
# (pay-per-token FMAPI) with no gateway, as in the simple initial build.
GATEWAY_LLM_ENDPOINT = ""  # TODO: set to the gateway-fronted endpoint name when it exists

# Illustrative config to apply via the serving-endpoints AI Gateway API when wiring (inert):
AI_GATEWAY_CONFIG_TEMPLATE = {
    "rate_limits": [{"calls": 100, "renewal_period": "minute", "key": "user"}],
    "guardrails": {"input": {"pii": {"behavior": "MASK"}}, "output": {"pii": {"behavior": "MASK"}}},
    "usage_tracking_config": {"enabled": True},
    "inference_table_config": {"enabled": True},
}
