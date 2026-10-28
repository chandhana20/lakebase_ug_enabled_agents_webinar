# Databricks notebook source
import json, uuid, requests

host = spark.conf.get("spark.databricks.workspaceUrl")
token = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()
H = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
BASE = f"https://{host}/api/2.0/genie/spaces"

C = "serverless_stable_n0czyh_catalog"; S = "agent_apps_shared"
h = lambda: uuid.uuid4().hex

# reuse if present
existing = None
r = requests.get(BASE, headers=H, timeout=60)
if r.ok:
    for sp in (r.json().get("spaces") or []):
        if sp.get("title") == "TechMart Analytics":
            existing = sp.get("space_id"); break

if existing:
    space_id = existing
else:
    serialized = {
        "data_sources": {"tables": [
            {"identifier": f"{C}.{S}.orders"},
            {"identifier": f"{C}.{S}.products"},
            {"identifier": f"{C}.{S}.policies"},
        ]},
        "sample_questions": [
            {"id": h(), "question": ["How many orders were placed per product category?"]},
            {"id": h(), "question": ["What is total revenue by product category?"]},
            {"id": h(), "question": ["Which products have the most orders?"]},
        ],
        "instructions": {"text_instructions":
            "## PURPOSE\n- Answer structured analytics questions about TechMart orders, products, and policies.\n\n## CONSTRAINTS\n- Do not attempt to unmask customer PII (orders.customer_email, orders.shipping_address)."},
    }
    body = {
        "warehouse_id": "5cb862c0eba2e25a",
        "title": "TechMart Analytics",
        "description": "Structured NL->SQL analytics over TechMart orders, products, and policies (agent_apps_shared).",
        "parent_path": "/Workspace/Users/chandhana.padmanabhan@databricks.com/genie_spaces",
        "serialized_space": json.dumps(serialized),   # string whose content is an object
    }
    # Try both encodings; report which the server accepts.
    attempts = [
        ("string", {**body, "serialized_space": json.dumps(serialized)}),
        ("object", {**body, "serialized_space": serialized}),
        ("double", {**body, "serialized_space": json.dumps(json.dumps(serialized))}),
    ]
    space_id = None
    report = []
    for label, b in attempts:
        resp = requests.post(BASE, headers=H, data=json.dumps(b), timeout=120)
        report.append(f"{label}:{resp.status_code}")
        if resp.ok:
            space_id = resp.json().get("space_id") or resp.json().get("id")
            report.append(f"OK via {label}")
            break
        else:
            report.append(resp.text[:200])
    dbutils.notebook.exit((space_id + " | " if space_id else "FAIL | ") + " ;; ".join(report))
