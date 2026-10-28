"""Genie analytics tool — structured NL->SQL over the TechMart tables.

Wired into app.py as an agent tool. The call runs **on-behalf-of the signed-in user** (the
WorkspaceClient is passed in from app.py's user_client()), so UC grants + the PII column mask
follow the user through Genie exactly like the other data tools.

Set GENIE_SPACE_ID (env in app.yaml) to the "TechMart Analytics" space.
Design: https://docs.google.com/document/d/1Y22ENVWn3KOf0A0UEXectjkWFYL4bm6oUJRXZBQYVCc/edit
"""

import json
import os

GENIE_SPACE_ID = os.getenv("GENIE_SPACE_ID", "")


def genie_query(wc, question: str) -> str:
    """Ask the TechMart Analytics Genie space a structured question (OBO via `wc`).
    Returns the natural-language answer plus the generated SQL and a sample of rows."""
    if not GENIE_SPACE_ID:
        return "Genie analytics is not configured (GENIE_SPACE_ID unset)."
    try:
        msg = wc.genie.start_conversation_and_wait(space_id=GENIE_SPACE_ID, content=question)
    except Exception as e:  # noqa: BLE001
        return f"Genie query failed to start: {e}"

    parts: list[str] = []
    for att in (msg.attachments or []):
        text = getattr(att, "text", None)
        if text and getattr(text, "content", None):
            parts.append(text.content)
        query = getattr(att, "query", None)
        if query:
            if getattr(query, "query", None):
                parts.append("SQL: " + query.query)
            try:
                res = wc.genie.get_message_query_result(GENIE_SPACE_ID, msg.conversation_id, msg.id)
                sr = getattr(res, "statement_response", None)
                data = sr.result.data_array if (sr and sr.result) else None
                if data:
                    parts.append("Rows: " + json.dumps(data[:20]))
            except Exception as e:  # noqa: BLE001
                parts.append(f"(result fetch unavailable: {e})")
    return "\n".join(parts) if parts else "Genie returned no answer."
