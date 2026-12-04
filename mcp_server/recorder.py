"""
SQLite recorder for async tool tasks on the MCP server.

Unlike the gateway's recorder (one insert per completed call), this one is
genuinely two-phase: create_task() inserts a 'working' row the instant a
long-running tool starts, and update_task() mutates that same row in place
once the background work finishes — independently, on its own schedule,
with no HTTP request waiting on it. This is the real test of whether the
recorder pattern generalizes beyond "insert once when you already have the
full result," which is all the gateway's recorder has needed so far.
"""
import json
import os
import sqlite3
from datetime import datetime, timezone

DB_PATH = os.environ.get("MCP_RECORDER_DB_PATH", "/data/mcp_tasks.db")


def init_db():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS mcp_tasks (
            task_id TEXT PRIMARY KEY,
            tool_name TEXT NOT NULL,
            args_json TEXT NOT NULL,
            status TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            result_json TEXT
        )
    """)
    conn.commit()
    conn.close()


def create_task(task_id: str, tool_name: str, args: dict):
    now = datetime.now(timezone.utc).isoformat()
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        """INSERT INTO mcp_tasks (task_id, tool_name, args_json, status, created_at, updated_at)
           VALUES (?, ?, ?, 'working', ?, ?)""",
        (task_id, tool_name, json.dumps(args), now, now),
    )
    conn.commit()
    conn.close()


def update_task(task_id: str, status: str, result: dict | None = None):
    now = datetime.now(timezone.utc).isoformat()
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        "UPDATE mcp_tasks SET status = ?, updated_at = ?, result_json = ? WHERE task_id = ?",
        (status, now, json.dumps(result) if result is not None else None, task_id),
    )
    conn.commit()
    conn.close()


def get_task(task_id: str) -> dict | None:
    conn = sqlite3.connect(DB_PATH)
    row = conn.execute(
        "SELECT task_id, tool_name, status, created_at, updated_at, result_json FROM mcp_tasks WHERE task_id = ?",
        (task_id,),
    ).fetchone()
    conn.close()
    if not row:
        return None
    return {
        "task_id": row[0],
        "tool_name": row[1],
        "status": row[2],
        "created_at": row[3],
        "updated_at": row[4],
        "result": json.loads(row[5]) if row[5] else None,
    }
