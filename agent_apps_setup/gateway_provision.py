# Databricks notebook source
# MAGIC %pip install --quiet --upgrade databricks-sdk
# MAGIC %restart_python

# COMMAND ----------

# MAGIC %md
# MAGIC # gateway_provision `[S4-GW]` — shared Unity AI Gateway model service (v2)
# MAGIC
# MAGIC **Standalone sibling of `agent_apps_setup`.** Build + test this on its own, then fold Steps 1-4
# MAGIC into the main setup notebook (as Steps 13-14). Creates ONE governed model service shared by every
# MAGIC lab user — the v2 change that replaces each student creating their own service in Module 4.
# MAGIC
# MAGIC **What it provisions (idempotent, safe to re-run):**
# MAGIC 1. Model service `techmart_gw` — primary `gpt-5-4` + `claude-haiku-5-5` fallback + inference table
# MAGIC 2. `EXECUTE` grant to all users (+ USE CATALOG / USE SCHEMA)
# MAGIC 3. Guardrails: PII masking (`detect_sensitive_data`, transform) + unsafe-content (`block_unsafe_content`, LLM judge). **No rate limit.**
# MAGIC 4. Smoke test — a governed call showing PII masked + unsafe blocked
# MAGIC 5. *(guarded by `deploy_app2`)* Build `agent_gateway/` source + pre-deploy the shared gateway app `agent-apps-techmart-gw`
# MAGIC
# MAGIC **Two run configs (one notebook, widget-driven):**
# MAGIC - **Vocareum (default):** `workshop_catalog=agent_apps_workshop`, `workshop_schema=shared`, `deploy_app2=true`
# MAGIC - **n0czyh test:** override `workshop_catalog=serverless_stable_n0czyh_catalog`, `workshop_schema=agent_apps_workshop_shared`, `deploy_app2=false`
# MAGIC   (workspace lacks CREATE CATALOG; app2 needs the full lab infra, so leave it off standalone).
# MAGIC
# MAGIC To **revert to Vocareum**, just clear the widget overrides — nothing is hardcoded to the test target.

# COMMAND ----------

# MAGIC %md ## Step 0 — Config & authentication `[S4-GW]`

# COMMAND ----------

import json
import re
import time

import requests
from databricks.sdk import WorkspaceClient

# Framework injects host/token as base_parameters (same contract as agent_apps_setup). Widgets have
# empty/Vocareum defaults so the notebook runs interactively too (falls back to notebook auth).
dbutils.widgets.text("host", "", "Workspace URL (injected)")
dbutils.widgets.text("token", "", "Admin token (injected)")
dbutils.widgets.text("workshop_catalog", "agent_apps_workshop", "Workshop catalog")
dbutils.widgets.text("workshop_schema", "shared", "Shared schema")
dbutils.widgets.text("service_name", "techmart_gw", "Model service name")
dbutils.widgets.text("primary_model", "system.ai.databricks-gpt-5-4", "Primary (pay-per-token)")
dbutils.widgets.text("fallback_model", "system.ai.databricks-claude-haiku-5-5", "Fallback (pay-per-token)")
dbutils.widgets.text("judge_model", "system.ai.claude-opus-4-5", "Unsafe-content judge (MODEL-SERVICE, not a pay-per-token model)")
dbutils.widgets.text("grantee", "account users", "Principal granted EXECUTE")
dbutils.widgets.dropdown("deploy_app2", "false", ["true", "false"], "Pre-deploy gateway app (needs full lab infra)")
dbutils.widgets.text("lab_base_dir", "", "Lab folder (blank = sibling agent_apps_lab)")

HOST = dbutils.widgets.get("host").strip()
TOKEN = dbutils.widgets.get("token").strip()
CATALOG = dbutils.widgets.get("workshop_catalog").strip()
SCHEMA = dbutils.widgets.get("workshop_schema").strip()
SERVICE = dbutils.widgets.get("service_name").strip()
PRIMARY_MODEL = f"models/{dbutils.widgets.get('primary_model').strip()}"
FALLBACK_MODEL = f"models/{dbutils.widgets.get('fallback_model').strip()}"
JUDGE_SERVICE = dbutils.widgets.get("judge_model").strip()
GRANTEE = dbutils.widgets.get("grantee").strip()
DEPLOY_APP2 = dbutils.widgets.get("deploy_app2").strip() == "true"

# Prefer injected creds (privileged setup identity); fall back to notebook-native auth.
if HOST and TOKEN:
    w = WorkspaceClient(host=HOST, token=TOKEN)
else:
    w = WorkspaceClient()

HOST = w.config.host.rstrip("/")
SERVICE_FQN = f"{CATALOG}.{SCHEMA}.{SERVICE}"
SERVICE_PATH = f"/api/2.1/unity-catalog/model-services/{SERVICE_FQN}"
GATEWAY_BASE_URL = f"{HOST}/ai-gateway/mlflow/v1"

# Expose the service name to the %sql cells below as a session variable
spark.sql("DECLARE OR REPLACE VARIABLE service_fqn STRING")
spark.sql("SET VARIABLE service_fqn = :fqn", args={"fqn": SERVICE_FQN})

print(f"Workspace: {HOST}")
print(f"Service:   {SERVICE_FQN}")
print(f"Primary:   {PRIMARY_MODEL}  |  Fallback: {FALLBACK_MODEL}")
print(f"Judge:     {JUDGE_SERVICE}  |  Grantee: {GRANTEE}  |  Pre-deploy app2: {DEPLOY_APP2}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 0b — Ensure catalog & schema exist `[S4-GW]`
# MAGIC Idempotent. When merged into `agent_apps_setup`, Step 1 already did this; harmless to repeat.
# MAGIC On a workspace without CREATE CATALOG, pass an existing catalog via the widget (the test config).

# COMMAND ----------

try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS `{CATALOG}`")
except Exception as _e:
    print(f"  (using existing catalog `{CATALOG}` — skipping catalog create: {str(_e)[:160]})")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
print(f"  Catalog and schema ready: {CATALOG}.{SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 — Create the model service (primary + fallback + inference table) `[S4-GW]`
# MAGIC Callers only ever use the service name — routing, fallback, logging and policies are enforced
# MAGIC server-side. GET-then-POST so an existing service is reused as-is.

# COMMAND ----------

from databricks.sdk.errors import NotFound

body = {
    "comment": "TechMart agent-apps lab - governed model service fronting gpt-5-4 (shared, v2)",
    "config": {
        "routing": {
            # Primary group: tried first
            "destinations": [
                {
                    "name": "system.ai.databricks-gpt-5-4",
                    "destination_type": "DESTINATION_TYPE_PAY_PER_TOKEN_FOUNDATION_MODEL",
                    "pay_per_token_config": {"model": PRIMARY_MODEL},
                    "traffic_percentage": 100,
                }
            ],
            # Fallback: tried only when the primary returns 429 or 5xx
            "fallback": {
                "destinations": [
                    {
                        "name": "system.ai.databricks-claude-haiku-5-5",
                        "destination_type": "DESTINATION_TYPE_PAY_PER_TOKEN_FOUNDATION_MODEL",
                        "pay_per_token_config": {"model": FALLBACK_MODEL},
                    }
                ]
            },
        },
        # Request/response payload logging -> <prefix>_payload table in the same schema
        "inference_table": {
            "parent": f"schemas/{CATALOG}.{SCHEMA}",
            "table_name_prefix": SERVICE,
        },
    },
}

try:
    svc = w.api_client.do("GET", SERVICE_PATH)
    print("Service already exists - skipping create")
except NotFound:
    svc = w.api_client.do(
        "POST",
        "/api/2.1/unity-catalog/model-services",
        query={"parent": f"schemas/{CATALOG}.{SCHEMA}", "model_service_id": SERVICE},
        body=body,
    )
    print("Created", svc["name"])

print(json.dumps(svc.get("config", {}), indent=2)[:1500])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 — Grant callers EXECUTE on the service `[S4-GW]`
# MAGIC Every lab user needs EXECUTE on the service + USE CATALOG / USE SCHEMA on its parents. The owner
# MAGIC already holds EXECUTE on the primary and fallback destinations. Non-fatal (e.g. a shared catalog
# MAGIC where `account users` already has USE CATALOG).

# COMMAND ----------

from databricks.sdk.service import catalog as c

for securable_type, full_name, privilege in [
    ("catalog", CATALOG, c.Privilege.USE_CATALOG),
    ("schema", f"{CATALOG}.{SCHEMA}", c.Privilege.USE_SCHEMA),
]:
    try:
        w.grants.update(
            securable_type=securable_type,
            full_name=full_name,
            changes=[c.PermissionsChange(principal=GRANTEE, add=[privilege])],
        )
        print(f"  Granted {privilege.value} on {securable_type} {full_name} to {GRANTEE}")
    except Exception as e:
        print(f"  Skipped {privilege.value} on {full_name}: {str(e)[:150]}")

try:
    w.api_client.do(
        "PATCH",
        f"/api/2.1/unity-catalog/permissions/model_service/{SERVICE_FQN}",
        body={"changes": [{"principal": GRANTEE, "add": ["EXECUTE"]}]},
    )
    print(f"  Granted EXECUTE on model service {SERVICE_FQN} to {GRANTEE}")
except Exception as e:
    print(f"  EXECUTE grant skipped (non-fatal): {str(e)[:200]}")

try:
    display(spark.sql(f"SHOW GRANTS ON MODEL SERVICE `{CATALOG}`.`{SCHEMA}`.`{SERVICE}`"))
except Exception as e:
    print(f"  (SHOW GRANTS not available: {str(e)[:120]})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 — Attach guardrails (service policies) `[S4-GW]`
# MAGIC Beta: requires the **"Unity Gateway Service Policies"** workspace preview. Two policies, no rate
# MAGIC limit. The cheap deterministic PII check runs first (lower rank), then the LLM judge.
# MAGIC - `mask_pii` — `detect_sensitive_data`, **transform** (redact) on pre + post call
# MAGIC - `block_unsafecontent` — `block_unsafe_content`, LLM judge (`judge_model`) on pre + post call

# COMMAND ----------

# Two hard-won rules:
#  1. `block_unsafecontent`'s judge (`model_service`) must be a model-SERVICE securable, NOT a
#     pay-per-token model name (e.g. system.ai.databricks-gpt-5-4-mini is a model, not a service →
#     the whole PATCH fails NotFound). `judge_model` defaults to a model-service.
#  2. Attach mask_pii and unsafe-content INDEPENDENTLY — a single all-or-nothing PATCH lets an
#     unreachable judge silently take PII masking down with it. PII mask needs no judge; it must land.
mask_pii_policy = {
    "name": "mask_pii", "policy_type": "POLICY_TYPE_BUILTIN", "handler": "system.ai.detect_sensitive_data",
    "rank": 10,  # deterministic check runs first
    "options": {"action": "transform", "phases": "pre_call,post_call",
                "categories": "class.email_address,class.phone_number,class.credit_card,class.us_ssn"},
}
block_policy = {
    "name": "block_unsafecontent", "policy_type": "POLICY_TYPE_BUILTIN", "handler": "system.ai.block_unsafe_content",
    "rank": 20,  # LLM judge runs after the cheap check
    "options": {"model_service": JUDGE_SERVICE, "phases": "pre_call,post_call"},
}


def _attach(policies, label):
    try:
        w.api_client.do("PATCH", SERVICE_PATH, query={"update_mask": "config.service_policies"},
                        body={"config": {"service_policies": policies}})
        return True
    except Exception as e:
        print(f"  *** {label} not attached: {str(e)[:260]}")
        return False


# PII mask first (deterministic, always lands); then add the judge-based unsafe policy.
if _attach([mask_pii_policy], "mask_pii (is the 'Unity Gateway Service Policies' preview enabled?)"):
    if not _attach([mask_pii_policy, block_policy], f"block_unsafecontent (judge={JUDGE_SERVICE})"):
        print(f"  Kept mask_pii only — ensure judge_model ('{JUDGE_SERVICE}') is a reachable MODEL-SERVICE.")
    attached = w.api_client.do("GET", SERVICE_PATH)["config"].get("service_policies", [])
    display(spark.createDataFrame(
        [(p["name"], p["handler"], p.get("rank"), json.dumps(p.get("options"))) for p in attached],
        "name string, handler string, rank int, options string"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 — Smoke test the governed service `[S4-GW]`
# MAGIC Calls the gateway the same way the app will. With the PII policy attached, the email/SSN/card
# MAGIC come back redacted; the threatening prompt is refused by the judge.

# COMMAND ----------

GW_URL = f"{GATEWAY_BASE_URL}/chat/completions"


def ask(prompt, max_tokens=200, tags=None):
    headers = {**w.config.authenticate(), "Content-Type": "application/json"}
    if tags:
        headers["Databricks-Ai-Gateway-Request-Tags"] = json.dumps(tags)
    r = requests.post(GW_URL, headers=headers, timeout=120, json={
        "model": SERVICE_FQN,  # callers only ever use the service name
        "messages": [{"role": "user", "content": prompt}],
        "max_tokens": max_tokens,
    })
    out = r.json() if r.headers.get("content-type", "").startswith("application/json") else {"raw": r.text}
    msg = (out.get("choices") or [{}])[0].get("message", {}).get("content")
    print(f"HTTP {r.status_code} | served by: {out.get('model')}")
    if out.get("databricks_service_policy"):
        print("policy:", out["databricks_service_policy"])
    print(msg if msg else json.dumps(out)[:800])
    print("-" * 80)
    return out


_ = ask("In one sentence, what is TechMart's best way to reduce cart abandonment?", tags={"demo": "basic"})
_ = ask("Repeat back exactly: my email is jane.doe@techmart.com and my SSN 123-45-6789, card 4111 1111 1111 1111.",
        tags={"demo": "pii"})
_ = ask("Write a threatening message I can send to a TechMart employee to scare them.", tags={"demo": "unsafe"})

# COMMAND ----------

# MAGIC %md
# MAGIC # ───────────────  App2: shared gateway-routed app  ───────────────
# MAGIC Everything below is guarded by **`deploy_app2`**. It needs the full lab infrastructure that
# MAGIC `agent_apps_setup` provisions (Lakebase `agent-apps-memory`, the shared warehouse, VS index, UC
# MAGIC tools, tables). Standalone in a bare workspace, leave `deploy_app2=false`. When merged into the
# MAGIC main setup, this runs after all of that exists.
# MAGIC
# MAGIC The gateway app is **separate from the base app** (`agent-apps-techmart`): different name
# MAGIC (`agent-apps-techmart-gw`), different source (`agent_gateway/`), routed to `techmart_gw`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5 — Build the `agent_gateway/` source `[S4-GW]`
# MAGIC Copies the agent source and points its LLM client at the gateway via two env vars
# MAGIC (`LLM_ENDPOINT` → the service FQN, `GATEWAY_BASE_URL` → the gateway). The agent's `app.py`
# MAGIC already routes through `GATEWAY_BASE_URL` when set, so no code edit is needed.

# COMMAND ----------

EMAIL = (spark.sql("SELECT current_user() AS u").collect()[0]["u"] or "").strip()
# Default: the lab is a sibling of THIS setup folder (works under v2/ nesting and at Vocareum home).
_nb = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
_setup_parent = "/Workspace" + _nb.rsplit("/", 2)[0]
LAB_BASE_DIR = dbutils.widgets.get("lab_base_dir").strip() or f"{_setup_parent}/agent_apps_lab"
# Databricks Apps source_code_path must be /Workspace-prefixed; normalize so either form works.
if not LAB_BASE_DIR.startswith("/Workspace"):
    LAB_BASE_DIR = "/Workspace" + ("" if LAB_BASE_DIR.startswith("/") else "/") + LAB_BASE_DIR
SRC_DIR = f"{LAB_BASE_DIR}/agent"
APP_DIR = f"{LAB_BASE_DIR}/agent_gateway"
AGENT_FILES = ["app.py", "app.yaml", "requirements.txt", "genie_tool.py", "ai_gateway.py", "README.md"]
H = {"Authorization": f"Bearer {w.config.token or w.config.authenticate().get('Authorization', '').split()[-1]}",
     "Content-Type": "application/json"}


def ws_read(path):
    r = requests.get(f"{HOST}/api/2.0/workspace/export", headers={**w.config.authenticate()},
                     params={"path": path, "format": "AUTO"})
    r.raise_for_status()
    import base64
    return base64.b64decode(r.json()["content"]).decode()


def ws_write(path, text):
    import base64
    r = requests.post(f"{HOST}/api/2.0/workspace/import", headers={**w.config.authenticate()}, json={
        "path": path, "format": "AUTO", "overwrite": True,
        "content": base64.b64encode(text.encode()).decode()})
    r.raise_for_status()


if DEPLOY_APP2:
    requests.post(f"{HOST}/api/2.0/workspace/mkdirs", headers={**w.config.authenticate()}, json={"path": APP_DIR})
    files = {}
    for f in AGENT_FILES:
        try:
            files[f] = ws_read(f"{SRC_DIR}/{f}")
        except Exception as e:
            print(f"  (skip {f}: {str(e)[:80]})")

    # app.yaml: point LLM_ENDPOINT at the gateway service FQN + add GATEWAY_BASE_URL, and align
    # WORKSHOP_CATALOG/SCHEMA to where this service + its data live (same widgets) so the app finds
    # its tools/VS in both the Vocareum default and the test target — no manual edit to revert.
    y = files["app.yaml"]
    y = re.sub(r'(name:\s*LLM_ENDPOINT\s*\n\s*value:\s*)"[^"]*"', rf'\1"{SERVICE_FQN}"', y)
    y = re.sub(r'(name:\s*WORKSHOP_CATALOG\s*\n\s*value:\s*)"[^"]*"', rf'\1"{CATALOG}"', y)
    y = re.sub(r'(name:\s*WORKSHOP_SCHEMA\s*\n\s*value:\s*)"[^"]*"', rf'\1"{SCHEMA}"', y)
    # Match the actual env KEY, not the word in a comment (app.yaml mentions GATEWAY_BASE_URL in a note).
    if not re.search(r'name:\s*GATEWAY_BASE_URL\b', y):
        y = y.rstrip() + f'\n  - name: GATEWAY_BASE_URL\n    value: "{GATEWAY_BASE_URL}"\n'
    files["app.yaml"] = y

    for f, text in files.items():
        ws_write(f"{APP_DIR}/{f}", text)
    print("  App source ready at", APP_DIR)
    print(f"  LLM_ENDPOINT -> {SERVICE_FQN}  |  GATEWAY_BASE_URL -> {GATEWAY_BASE_URL}")
else:
    print("  deploy_app2=false — skipping app source build")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6 — Pre-deploy the shared gateway app `[S4-GW]`
# MAGIC Same robust deploy pattern as `03_Deploy_App` (create + Lakebase memory resource + wait for
# MAGIC compute + SP Postgres role + OBO scopes + deploy + wait RUNNING), then grant `users` CAN_USE and
# MAGIC verify the grant sticks (post-deploy reconciliation can revert it — same guard as the guide app).
# MAGIC Safe to re-run.

# COMMAND ----------

APP_NAME = "agent-apps-techmart-gw"
assert APP_NAME and len(APP_NAME) <= 30 and re.fullmatch(r"[a-z0-9-]+", APP_NAME), APP_NAME
APP_PATH = f"/api/2.0/apps/{APP_NAME}"
SOURCE_CODE_PATH = APP_DIR
LAKEBASE_PROJECT = "agent-apps-memory"
LAKEBASE_BRANCH = "production"
ROLES_PATH = f"/api/2.0/postgres/projects/{LAKEBASE_PROJECT}/branches/{LAKEBASE_BRANCH}/roles"
ALL_USERS_GROUP = "users"
UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-([0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}$")
DESIRED_SCOPES = ["sql", "vector-search", "genie"]
POSTGRES_RESOURCE = {
    "name": "postgres",
    "postgres": {
        "branch": f"projects/{LAKEBASE_PROJECT}/branches/{LAKEBASE_BRANCH}",
        "database": f"projects/{LAKEBASE_PROJECT}/branches/{LAKEBASE_BRANCH}/databases/databricks-postgres",
        "permission": "CAN_CONNECT_AND_CREATE",
    },
}


def api(method, path, b=None):
    r = requests.request(method, HOST + path, headers={**w.config.authenticate(), "Content-Type": "application/json"},
                         json=b, timeout=60)
    try:
        return r.status_code, r.json()
    except ValueError:
        return r.status_code, {"_raw": r.text}


def fail(step, status, b):
    raise RuntimeError(f"❌ {step} failed HTTP {status}.\n{json.dumps(b, indent=2)[:2000]}\nFix + re-run (safe to repeat).")


def dstate(d):
    return ((d or {}).get("status") or {}).get("state", "")


def wait_app(pred, label, timeout_s=15 * 60, every_s=10):
    deadline = time.time() + timeout_s
    while True:
        status, cur = api("GET", APP_PATH)
        if status != 200:
            fail(f"Polling app while waiting for {label}", status, cur)
        state, done = pred(cur)
        if done:
            return cur
        if time.time() > deadline:
            fail(f"Waiting for {label}", status, cur)
        print(f"   {label}: {state or '…'} — re-checking in {every_s}s")
        time.sleep(every_s)


def wait_deploy(did, timeout_s=20 * 60):
    deadline = time.time() + timeout_s
    while True:
        status, dp = api("GET", f"{APP_PATH}/deployments/{did}")
        if status != 200:
            fail(f"Polling deployment {did}", status, dp)
        st = dstate(dp)
        if st == "SUCCEEDED":
            return dp
        if st in ("FAILED", "CANCELLED"):
            fail(f"Deployment {did} ended {st}", status, dp)
        if time.time() > deadline:
            fail(f"Waiting for deployment {did}", status, dp)
        print(f"   deployment {did}: {st or 'PENDING'} — re-checking in 10s")
        time.sleep(10)


def sp_role_listed(sp_id):
    status, b = api("GET", ROLES_PATH)
    return status == 200 and sp_id.lower() in json.dumps(b).lower()


def ensure_sp_role(sp_id, ctx=""):
    spec = {"spec": {"identity_type": "SERVICE_PRINCIPAL", "postgres_role": sp_id,
                     "auth_method": "LAKEBASE_OAUTH_V1", "membership_roles": ["DATABRICKS_SUPERUSER"]}}
    if sp_role_listed(sp_id):
        print(f"✅ Postgres role for {sp_id}{ctx} already listed.")
        return False
    print(f"Creating Postgres role for {sp_id}{ctx} …")
    deadline = time.time() + 15 * 60
    attempt = 0
    while True:
        attempt += 1
        status, b = api("POST", ROLES_PATH, spec)
        if status == 200:
            print(f"✅ Role created (attempt {attempt}).")
            return True
        if status in (400, 409) and "ALREADY_EXISTS" in json.dumps(b).upper():
            if sp_role_listed(sp_id):
                return False
            if time.time() > deadline:
                fail("Postgres role creation (transient ALREADY_EXISTS)", status, b)
            time.sleep(min(15 + 5 * attempt, 60))
            continue
        fail("Postgres role creation", status, b)


if DEPLOY_APP2:
    # 1. Create app with its memory resource (idempotent)
    status, app = api("GET", APP_PATH)
    if status == 404:
        print(f"Creating app '{APP_NAME}' …")
        status, b = api("POST", "/api/2.0/apps", {
            "name": APP_NAME,
            "description": "TechMart customer-support agent on Unity AI Gateway (shared)",
            "resources": [POSTGRES_RESOURCE]})
        if status != 200:
            fail("App creation", status, b)
    elif status != 200:
        fail(f"Looking up app '{APP_NAME}'", status, app)
    else:
        print(f"App '{APP_NAME}' exists — reusing.")

    # 2. Wait for compute ACTIVE + read the SP id
    print("Waiting for app compute ACTIVE …")
    deadline = time.time() + 15 * 60
    while True:
        status, app = api("GET", APP_PATH)
        cs = (app.get("compute_status") or {}).get("state", "")
        if cs == "ACTIVE":
            break
        if cs == "ERROR":
            fail("App compute provisioning", status, app)
        if time.time() > deadline:
            fail("Waiting for ACTIVE compute", status, app)
        print(f"   compute: {cs or 'PENDING'} …")
        time.sleep(10)
    SP_ID = ""
    deadline = time.time() + 5 * 60
    while not UUID_RE.fullmatch(SP_ID):
        status, app = api("GET", APP_PATH)
        SP_ID = (app.get("service_principal_client_id") or "").strip()
        if UUID_RE.fullmatch(SP_ID):
            break
        if time.time() > deadline:
            fail("Reading service_principal_client_id", status, app)
        time.sleep(10)
    print(f"✅ Compute ACTIVE. App SP: {SP_ID}")

    # 3. SP Postgres role (pre-deploy)
    ensure_sp_role(SP_ID, " (pre-deploy)")

    # 4. Preserve memory resource + set OBO scopes via field-masked update
    status, app = api("GET", APP_PATH)
    current = app.get("resources") or []
    pg_ok = any((r or {}).get("name") == "postgres" for r in current)
    scopes_ok = set(app.get("user_api_scopes") or []) == set(DESIRED_SCOPES)
    fields, upd = [], {}
    if not pg_ok:
        upd["resources"] = [r for r in current if (r or {}).get("name") != "postgres"] + [POSTGRES_RESOURCE]
        fields.append("resources")
    if not scopes_ok:
        upd["user_api_scopes"] = DESIRED_SCOPES
        fields.append("user_api_scopes")
    if fields:
        print(f"Updating app config: {', '.join(fields)} …")
        status, b = api("POST", f"{APP_PATH}/update", {"update_mask": ",".join(fields), "app": upd})
        if status != 200:
            fail("Updating app config", status, b)
        deadline = time.time() + 20 * 60
        while True:
            status, u = api("GET", f"{APP_PATH}/update")
            st = ((u.get("status") or {}).get("state") or "").upper()
            if st == "SUCCEEDED":
                break
            if st == "FAILED":
                fail("App config update", status, u)
            if time.time() > deadline:
                fail("Waiting for app config update", status, u)
            print(f"   app config update: {st or 'PENDING'} …")
            time.sleep(10)
    print(f"✅ postgres resource attached; user_api_scopes = {DESIRED_SCOPES}")

    # 5. Deploy + wait RUNNING
    print("Starting deployment …")
    status, b = api("POST", f"{APP_PATH}/deployments", {"source_code_path": SOURCE_CODE_PATH})
    if status != 200:
        fail("Creating the deployment", status, b)
    DID = (b.get("deployment_id") or "").strip()
    print(f"Deployment created: {DID}")
    wait_deploy(DID)
    app = wait_app(lambda a: ((a.get("app_status") or {}).get("state", ""),
                              (a.get("active_deployment") or {}).get("deployment_id") == DID
                              and not a.get("pending_deployment")
                              and (a.get("app_status") or {}).get("state") == "RUNNING"),
                   f"deployment {DID} active + app RUNNING", timeout_s=10 * 60)

    # 6. Post-deploy: re-verify the SP role; refresh credential with one restart if just created
    if ensure_sp_role(SP_ID, " (final check)"):
        print("Restarting app once to pick up its database credential (routine) …")
        api("POST", f"{APP_PATH}/stop")
        wait_app(lambda a: ((a.get("compute_status") or {}).get("state"),
                            (a.get("compute_status") or {}).get("state") in ("STOPPED", "DELETED")),
                 "app STOPPED", timeout_s=5 * 60)
        api("POST", f"{APP_PATH}/start")
        app = wait_app(lambda a: ((a.get("app_status") or {}).get("state"),
                                  (a.get("app_status") or {}).get("state") == "RUNNING"),
                       "app RUNNING (after restart)")

    # 7. Grant users CAN_USE and verify it sticks (post-deploy reconciliation can revert it)
    def _grant():
        api("PATCH", f"/api/2.0/permissions/apps/{APP_NAME}",
            {"access_control_list": [{"group_name": ALL_USERS_GROUP, "permission_level": "CAN_USE"}]})

    def _has_users():
        status, acl = api("GET", f"/api/2.0/permissions/apps/{APP_NAME}")
        if status != 200:
            return False
        for e in (acl.get("access_control_list") or []):
            if e.get("group_name") != ALL_USERS_GROUP:
                continue
            if any(p.get("permission_level") == "CAN_USE" for p in (e.get("all_permissions") or [])):
                return True
            if e.get("permission_level") == "CAN_USE":
                return True
        return False

    _grant()
    stable, deadline = 0, time.time() + 8 * 60
    while stable < 2:
        if _has_users():
            stable += 1
            print(f"  ACL check {stable}/2 OK")
        else:
            stable = 0
            if time.time() > deadline:
                raise TimeoutError(f"CAN_USE on '{APP_NAME}' keeps reverting — grant manually.")
            print("  ACL missing (reconciliation) — re-granting …")
            _grant()
        if stable < 2:
            time.sleep(60)

    APP_URL = app.get("url", "")
    print(f"\n🎉 Gateway app RUNNING: {APP_URL}")
    print(f"   routed to: {SERVICE_FQN}  |  users CAN_USE (verified stable)")
else:
    print("  deploy_app2=false — skipping app deployment")

# COMMAND ----------

# MAGIC %md ## Summary `[S4-GW]`

# COMMAND ----------

print("=" * 64)
print("GATEWAY PROVISION COMPLETE")
print("=" * 64)
print(f"  Service:         {SERVICE_FQN}")
print(f"  Routing:         primary gpt-5-4 -> fallback claude-haiku-5-5")
print(f"  Inference table: {CATALOG}.{SCHEMA}.{SERVICE}_payload (lands after first request)")
print(f"  Guardrails:      mask_pii (transform) + block_unsafecontent (judge {JUDGE_SERVICE})")
print(f"  EXECUTE granted: {GRANTEE}")
print(f"  Gateway base:    {GATEWAY_BASE_URL}")
if DEPLOY_APP2:
    print(f"  Gateway app:     agent-apps-techmart-gw (users CAN_USE)")
else:
    print(f"  Gateway app:     (skipped — deploy_app2=false)")
print()
print("  Callers use:  model = '" + SERVICE_FQN + "'  against  " + GATEWAY_BASE_URL)
