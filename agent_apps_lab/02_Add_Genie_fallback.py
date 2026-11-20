# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Add Genie: API fallback (helper) `[S4-GENIE]`
# MAGIC **You don't open this notebook directly.** `02_Add_Genie` runs it with `%run` *only if* Genie Code
# MAGIC didn't create your Genie agent. It builds the same **TechMart Support Analytics** agent from the same
# MAGIC `GENIE_AGENT_SPEC.md`, through the Genie REST API, as you. Safe to re-run: an existing agent with this
# MAGIC name is **updated**, not duplicated. Set `INCLUDE_EXAMPLE_SQL = False` to leave the example SQL out.
# MAGIC
# MAGIC *Moved here from `02_Add_Genie` on 2026-11-01 so the main notebook stays short.*

# COMMAND ----------

# Needs SPEC, w and find_agent() from 02_Add_Genie's first code cell ("A quick look at the data").
assert all(n in globals() for n in ("SPEC", "w", "find_agent")), (
    "Run 02_Add_Genie's first code cell ('A quick look at the data') first, then the Fallback cell.")
if "wh" not in globals():  # the prompt cell normally finds the warehouse; look it up if it was skipped
    wh = next((x for x in w.warehouses.list() if x.name == SPEC["warehouse_name"]), None)
    assert wh, f"SQL warehouse '{SPEC['warehouse_name']}' not found — ask your instructor."

# COMMAND ----------

import uuid

INCLUDE_EXAMPLE_SQL = True


def _id() -> str:
    return uuid.uuid4().hex  # Genie requires 32-char lowercase hex ids


def serialized_space(spec: dict, include_sql: bool) -> str:
    fq = lambda t: f"{spec['catalog']}.{spec['schema']}.{t}"  # noqa: E731
    space = {
        "version": 2,
        "config": {"sample_questions": sorted(
            [{"id": _id(), "question": [q]} for q in spec["sample_questions"]], key=lambda x: x["id"])},
        "data_sources": {"tables": sorted(
            [{"identifier": fq(t)} for t in spec["tables"]], key=lambda x: x["identifier"])},
        # Genie allows ONE text_instructions object; each spec line becomes one entry of its content.
        "instructions": {"text_instructions": [
            {"id": _id(), "content": [line + "\n" for line in spec["instructions"]]}]},
    }
    if include_sql:
        space["instructions"]["example_question_sqls"] = sorted(
            [{"id": _id(), "question": [e["question"]], "sql": [e["sql"]]} for e in spec["example_sql"]],
            key=lambda x: x["id"])
    return json.dumps(space)


# find_agent() comes from 02_Add_Genie's first code cell.
body = {
    "title": SPEC["title"],
    "description": SPEC["description"],
    "warehouse_id": wh.id,
    "serialized_space": serialized_space(SPEC, INCLUDE_EXAMPLE_SQL),
}
existing = find_agent(SPEC["title"])
if existing:
    w.api_client.do("PATCH", f"/api/2.0/genie/spaces/{existing}", body=body)
    SPACE_ID = existing
    print(f"Updated existing Genie agent '{SPEC['title']}' ({SPACE_ID})")
else:
    SPACE_ID = w.api_client.do("POST", "/api/2.0/genie/spaces", body=body)["space_id"]
    print(f"Created Genie agent '{SPEC['title']}' ({SPACE_ID})")
print(f"Open it: {w.config.host}/genie/rooms/{SPACE_ID}")
