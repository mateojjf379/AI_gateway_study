"""
SQLite recorder: a second, queryable destination for every call that passes
through the gateway, alongside the stdout logs. Same interception point
(the converse() handler) just does one more thing now — insert a row.

Deliberately synchronous (blocks the request briefly to write) rather than
queued/async, since at this project's call volume the extra few ms don't
matter and it keeps the design simple. A production gateway at real scale
would publish an event and let a separate consumer write it instead, so
recording never adds latency to the hot path.
"""
import hashlib
import json
import os
import sqlite3
from datetime import datetime, timezone

DB_PATH = os.environ.get("RECORDER_DB_PATH", "/data/gateway_calls.db")


def hash_api_key(raw_key: str) -> str:
    """Shared so app.py's registration endpoint and its auth dependency hash identically."""
    return hashlib.sha256(raw_key.encode()).hexdigest()


def init_db():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS calls (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            trace_id TEXT NOT NULL,
            ts TEXT NOT NULL,
            model_id TEXT NOT NULL,
            mode TEXT NOT NULL DEFAULT 'sync',
            request_json TEXT NOT NULL,
            response_json TEXT,
            stop_reason TEXT,
            input_tokens INTEGER,
            output_tokens INTEGER,
            duration_ms INTEGER,
            ttft_ms INTEGER,
            status TEXT NOT NULL DEFAULT 'completed',
            submitted_at TEXT,
            completed_at TEXT,
            error TEXT
        )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_trace_id ON calls(trace_id)")

    # CREATE TABLE IF NOT EXISTS only creates the table on a fresh DB file —
    # it does nothing to a `calls` table that already exists from before a
    # schema change (e.g. this project's first version, sync-only, had none
    # of the mode/ttft_ms/status/submitted_at/completed_at columns added
    # since). Add anything missing explicitly so the on-disk DB catches up.
    existing_cols = {row[1] for row in conn.execute("PRAGMA table_info(calls)").fetchall()}
    migrations = {
        "mode": "ALTER TABLE calls ADD COLUMN mode TEXT NOT NULL DEFAULT 'sync'",
        "ttft_ms": "ALTER TABLE calls ADD COLUMN ttft_ms INTEGER",
        "status": "ALTER TABLE calls ADD COLUMN status TEXT NOT NULL DEFAULT 'completed'",
        "submitted_at": "ALTER TABLE calls ADD COLUMN submitted_at TEXT",
        "completed_at": "ALTER TABLE calls ADD COLUMN completed_at TEXT",
        "agent_id": "ALTER TABLE calls ADD COLUMN agent_id TEXT",
    }
    for col, ddl in migrations.items():
        if col not in existing_cols:
            conn.execute(ddl)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_calls_agent_id ON calls(agent_id)")

    # agents: who's allowed to call this gateway at all. Each registered
    # agent gets its own key — even when several agents share one
    # orchestrator process, the key presented on each call is what lets the
    # gateway tell them apart, not anything the caller merely claims to be.
    conn.execute("""
        CREATE TABLE IF NOT EXISTS agents (
            agent_id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            api_key_hash TEXT NOT NULL UNIQUE,
            created_at TEXT NOT NULL,
            revoked_at TEXT
        )
    """)

    # chunks: the raw event-by-event record for streaming calls, one row per
    # Bedrock converse_stream event. Joined back to its parent `calls` row by
    # trace_id (not a call_id FK) — chunks arrive and get written *before*
    # the consolidated calls row exists, since that row is only written once
    # the stream completes. trace_id is already the join key used across
    # every other service in this project, so this stays consistent.
    conn.execute("""
        CREATE TABLE IF NOT EXISTS chunks (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            trace_id TEXT NOT NULL,
            chunk_index INTEGER NOT NULL,
            ts TEXT NOT NULL,
            event_json TEXT NOT NULL
        )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_chunks_trace_id ON chunks(trace_id)")

    # batches / batch_items: the async-submit-and-poll pattern, modeled on
    # Anthropic's real Batch API. A batch is submitted once (all items
    # 'pending'), processed in the background at its own pace, and each
    # item's row is updated independently as it finishes — the parent
    # batch row flips to 'completed' only once every item has. Two linked
    # tables instead of one, since each item needs its own status/result,
    # not just the batch as a whole.
    conn.execute("""
        CREATE TABLE IF NOT EXISTS batches (
            batch_id TEXT PRIMARY KEY,
            created_at TEXT NOT NULL,
            completed_at TEXT,
            status TEXT NOT NULL DEFAULT 'processing',
            item_count INTEGER NOT NULL,
            agent_id TEXT
        )
    """)
    batches_cols = {row[1] for row in conn.execute("PRAGMA table_info(batches)").fetchall()}
    if "agent_id" not in batches_cols:
        conn.execute("ALTER TABLE batches ADD COLUMN agent_id TEXT")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS batch_items (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            batch_id TEXT NOT NULL,
            item_index INTEGER NOT NULL,
            prompt TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            response_text TEXT,
            completed_at TEXT
        )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_batch_items_batch_id ON batch_items(batch_id)")
    conn.commit()
    conn.close()


def create_agent(agent_id: str, name: str, api_key_hash: str, created_at: str):
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        "INSERT INTO agents (agent_id, name, api_key_hash, created_at) VALUES (?, ?, ?, ?)",
        (agent_id, name, api_key_hash, created_at),
    )
    conn.commit()
    conn.close()


def get_agent_by_key_hash(api_key_hash: str) -> dict | None:
    conn = sqlite3.connect(DB_PATH)
    row = conn.execute(
        "SELECT agent_id, name, created_at, revoked_at FROM agents WHERE api_key_hash = ?",
        (api_key_hash,),
    ).fetchone()
    conn.close()
    if not row or row[3] is not None:  # revoked
        return None
    return {"agent_id": row[0], "name": row[1], "created_at": row[2]}


def create_batch(batch_id: str, created_at: str, prompts: list[str], agent_id: str | None = None):
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        "INSERT INTO batches (batch_id, created_at, status, item_count, agent_id) VALUES (?, ?, 'processing', ?, ?)",
        (batch_id, created_at, len(prompts), agent_id),
    )
    conn.executemany(
        "INSERT INTO batch_items (batch_id, item_index, prompt, status) VALUES (?, ?, ?, 'pending')",
        [(batch_id, idx, prompt) for idx, prompt in enumerate(prompts)],
    )
    conn.commit()
    conn.close()


def update_batch_item(batch_id: str, item_index: int, status: str, response_text: str | None = None):
    now = datetime.now(timezone.utc).isoformat()
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        "UPDATE batch_items SET status = ?, response_text = ?, completed_at = ? WHERE batch_id = ? AND item_index = ?",
        (status, response_text, now, batch_id, item_index),
    )
    conn.commit()
    conn.close()


def complete_batch(batch_id: str):
    now = datetime.now(timezone.utc).isoformat()
    conn = sqlite3.connect(DB_PATH)
    conn.execute("UPDATE batches SET status = 'completed', completed_at = ? WHERE batch_id = ?", (now, batch_id))
    conn.commit()
    conn.close()


def get_batch(batch_id: str) -> dict | None:
    conn = sqlite3.connect(DB_PATH)
    batch_row = conn.execute(
        "SELECT batch_id, created_at, completed_at, status, item_count, agent_id FROM batches WHERE batch_id = ?",
        (batch_id,),
    ).fetchone()
    if not batch_row:
        conn.close()
        return None
    item_rows = conn.execute(
        "SELECT item_index, prompt, status, response_text, completed_at FROM batch_items WHERE batch_id = ? ORDER BY item_index",
        (batch_id,),
    ).fetchall()
    conn.close()
    return {
        "batch_id": batch_row[0],
        "created_at": batch_row[1],
        "completed_at": batch_row[2],
        "status": batch_row[3],
        "item_count": batch_row[4],
        "agent_id": batch_row[5],
        "items": [
            {"item_index": r[0], "prompt": r[1], "status": r[2], "response": r[3], "completed_at": r[4]}
            for r in item_rows
        ],
    }


def record_call(
    trace_id: str,
    ts: str,
    model_id: str,
    request: dict,
    response: dict | None = None,
    stop_reason: str | None = None,
    input_tokens: int | None = None,
    output_tokens: int | None = None,
    duration_ms: int | None = None,
    error: str | None = None,
    mode: str = "sync",
    ttft_ms: int | None = None,
    agent_id: str | None = None,
):
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        """INSERT INTO calls
           (trace_id, ts, model_id, mode, request_json, response_json,
            stop_reason, input_tokens, output_tokens, duration_ms, ttft_ms, error, agent_id)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (
            trace_id, ts, model_id, mode, json.dumps(request),
            json.dumps(response) if response is not None else None,
            stop_reason, input_tokens, output_tokens, duration_ms, ttft_ms, error, agent_id,
        ),
    )
    conn.commit()
    conn.close()


def create_async_call(trace_id: str, ts: str, model_id: str, request: dict, agent_id: str | None = None) -> int:
    """
    Insert a pending row for a Bedrock call being handled asynchronously —
    the first real use of calls.status/submitted_at/completed_at. The
    row's own autoincrement id becomes the request_id the caller polls
    with, the same way batch_id and task_id serve as their own handles
    elsewhere in this project.
    """
    conn = sqlite3.connect(DB_PATH)
    cur = conn.execute(
        """INSERT INTO calls (trace_id, ts, model_id, mode, request_json, status, submitted_at, agent_id)
           VALUES (?, ?, ?, 'async', ?, 'processing', ?, ?)""",
        (trace_id, ts, model_id, json.dumps(request), ts, agent_id),
    )
    call_id = cur.lastrowid
    conn.commit()
    conn.close()
    return call_id


def complete_async_call(
    call_id: int,
    response: dict | None = None,
    stop_reason: str | None = None,
    input_tokens: int | None = None,
    output_tokens: int | None = None,
    duration_ms: int | None = None,
    error: str | None = None,
):
    now = datetime.now(timezone.utc).isoformat()
    status = "failed" if error else "completed"
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        """UPDATE calls SET status = ?, completed_at = ?, response_json = ?, stop_reason = ?,
           input_tokens = ?, output_tokens = ?, duration_ms = ?, error = ? WHERE id = ?""",
        (
            status, now, json.dumps(response) if response is not None else None, stop_reason,
            input_tokens, output_tokens, duration_ms, error, call_id,
        ),
    )
    conn.commit()
    conn.close()


def get_async_call(call_id: int) -> dict | None:
    conn = sqlite3.connect(DB_PATH)
    row = conn.execute(
        """SELECT id, trace_id, model_id, status, submitted_at, completed_at,
           response_json, stop_reason, input_tokens, output_tokens, duration_ms, error, agent_id
           FROM calls WHERE id = ? AND mode = 'async'""",
        (call_id,),
    ).fetchone()
    conn.close()
    if not row:
        return None
    return {
        "request_id": row[0], "trace_id": row[1], "model_id": row[2], "status": row[3],
        "submitted_at": row[4], "completed_at": row[5],
        "response": json.loads(row[6]) if row[6] else None,
        "stop_reason": row[7], "input_tokens": row[8], "output_tokens": row[9],
        "duration_ms": row[10], "error": row[11], "agent_id": row[12],
    }


def record_chunk(trace_id: str, chunk_index: int, ts: str, event: dict):
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        "INSERT INTO chunks (trace_id, chunk_index, ts, event_json) VALUES (?, ?, ?, ?)",
        (trace_id, chunk_index, ts, json.dumps(event)),
    )
    conn.commit()
    conn.close()
