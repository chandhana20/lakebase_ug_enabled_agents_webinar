"""Genie analytics tool — structured NL->SQL over the TechMart tables.

Wired into app.py as an agent tool. The call runs **on-behalf-of the signed-in user** (the
WorkspaceClient is passed in from app.py's user_client()), so UC grants + the PII column mask
follow the user through Genie exactly like the other data tools.

Design: https://docs.google.com/document/d/1Y22ENVWn3KOf0A0UEXectjkWFYL4bm6oUJRXZBQYVCc/edit

[S4-GENIE] Rebuilt 2026-11-01 (was a single start_conversation_and_wait call on a pinned
GENIE_SPACE_ID). Now:
  - finds the student's Genie agent BY NAME (GENIE_AGENT_NAME, default "TechMart Support
    Analytics", built in 02_Add_Genie from GENIE_AGENT_SPEC.md) as the signed-in user — agents are
    private to their creator, so each student finds their own; GENIE_SPACE_ID still pins one;
  - keeps ONE Genie conversation per app chat session, so follow-ups ("is it getting worse?")
    keep Genie's context;
  - returns every text attachment, the SQL Genie ran, and up to 25 result rows with column names;
  - logs failures and tells the user how to re-authorize if the token lacks the `genie` scope.
Uses the Genie REST API via wc.api_client (no SDK-version dependency).
"""

import logging
import os
import time

logger = logging.getLogger("techmart-agent")

GENIE_AGENT_NAME = os.getenv("GENIE_AGENT_NAME", "TechMart Support Analytics")
GENIE_SPACE_ID = os.getenv("GENIE_SPACE_ID", "")

_SCOPE_HINT = ("If the app gained the 'genie' scope after you first authorized it, your browser is "
               "still using the old token: open the app in a private window (or clear cookies for "
               "*.databricksapps.com) and click Authorize again.")

_space_cache: dict[str, str] = {}               # cache key (per user) -> space_id
_conversations: dict[tuple[str, str], str] = {}  # (space_id, chat session id) -> conversation_id


def _space_id(wc, cache_key: str) -> str:
    """The signed-in user's Genie agent, found by exact name (GENIE_SPACE_ID env wins)."""
    if GENIE_SPACE_ID:
        return GENIE_SPACE_ID
    if cache_key in _space_cache:
        return _space_cache[cache_key]
    token = None
    while True:
        resp = wc.api_client.do("GET", "/api/2.0/genie/spaces",
                                query={"page_token": token} if token else None)
        for sp in resp.get("spaces", []) or []:
            if sp.get("title") == GENIE_AGENT_NAME:
                _space_cache[cache_key] = sp["space_id"]
                return sp["space_id"]
        token = resp.get("next_page_token")
        if not token:
            return ""


def _answer(wc, base: str, msg: dict) -> str:
    """Flatten a completed Genie message: its text, the SQL it ran, and the first result rows."""
    parts = []
    for att in msg.get("attachments", []) or []:
        if att.get("text") and att["text"].get("content"):
            parts.append(att["text"]["content"])
        q = att.get("query")
        if q:
            if q.get("description"):
                parts.append(f"Query: {q['description']}")
            parts.append(f"SQL:\n{q.get('query', '')}")
            try:
                res = wc.api_client.do("GET", f"{base}/attachments/{att['attachment_id']}/query-result")
                sr = res.get("statement_response", {}) or {}
                cols = [c["name"] for c in (sr.get("manifest", {}).get("schema", {}).get("columns", []) or [])]
                rows = (sr.get("result", {}) or {}).get("data_array", []) or []
                if cols:
                    parts.append("Columns: " + " | ".join(cols))
                parts += [" | ".join("" if v is None else str(v) for v in r) for r in rows[:25]]
                if len(rows) > 25:
                    parts.append(f"... ({len(rows) - 25} more rows)")
            except Exception as e:  # noqa: BLE001 — the text answer is still useful without rows
                parts.append(f"(could not fetch result rows: {e})")
    return "\n".join(parts) or "Genie returned no answer."


def _genie_query(wc, question: str, session_id: str, cache_key: str) -> str:
    space = _space_id(wc, cache_key)
    if not space:
        return (f"No Genie agent named '{GENIE_AGENT_NAME}' is visible to you — build it in "
                "Module 2 (02_Add_Genie).")
    conv_key = (space, session_id or "default")
    conv = _conversations.get(conv_key)
    msg = None
    if conv:  # follow-up in this chat session's Genie conversation
        try:
            msg = wc.api_client.do("POST", f"/api/2.0/genie/spaces/{space}/conversations/{conv}/messages",
                                   body={"content": question})
        except Exception:  # noqa: BLE001 — conversation gone/expired: start a fresh one
            conv = None
    if not conv:
        msg = wc.api_client.do("POST", f"/api/2.0/genie/spaces/{space}/start-conversation",
                               body={"content": question})
        conv = msg["conversation_id"]
        _conversations[conv_key] = conv
    msg_id = msg.get("message_id") or msg.get("id")
    base = f"/api/2.0/genie/spaces/{space}/conversations/{conv}/messages/{msg_id}"
    deadline = time.time() + 180
    while msg.get("status") not in ("COMPLETED", "FAILED", "CANCELLED"):
        if time.time() > deadline:
            return "Genie is still working after 3 minutes — try a narrower question."
        time.sleep(2)
        msg = wc.api_client.do("GET", base)
    if msg.get("status") != "COMPLETED":
        logger.warning("genie: message %s ended %s: %s", msg_id, msg.get("status"), msg.get("error"))
        return f"Genie could not answer ({msg.get('status')}): {(msg.get('error') or {}).get('error', '')}"
    return _answer(wc, base, msg)


def genie_query(wc, question: str, session_id: str = "", cache_key: str = "local") -> str:
    """Ask the student's Genie agent a structured question (OBO via `wc`). Returns Genie's answer,
    the SQL it ran, and result rows. Never raises — errors come back as text for the model."""
    try:
        return _genie_query(wc, question, session_id, cache_key)
    except Exception as e:  # noqa: BLE001
        logger.warning("genie: call failed: %s", e)
        return f"Genie call failed: {e}. {_SCOPE_HINT}"
