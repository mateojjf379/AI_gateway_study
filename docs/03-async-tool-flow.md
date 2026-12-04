# Async tool flow: a tool call Bedrock never knows is async

Real trace: `trace_id = 55b650b7-0c8c-4511-a301-3b9236eb39d0`, prompt
`"Start an integrity scan on the folder /share/client-deliverables and
tell me the result."` This is the one flow in this project where the
**gateway sees nothing unusual at all** — every interesting thing happens
at the orchestrator↔MCP checkpoint, entirely between the two `calls` rows
the gateway logs. That gap is the whole point of this doc.

## Step 1 — from the gateway's side, this looks like any other tool call

```json
{
  "output": {
    "message": {
      "role": "assistant",
      "content": [
        { "toolUse": { "toolUseId": "tooluse_...", "name": "start_integrity_scan", "input": { "folder_path": "/share/client-deliverables" } } }
      ]
    }
  },
  "stopReason": "tool_use"
}
```

Nothing here distinguishes `start_integrity_scan` from `get_time` or
`convert_currency`. Bedrock asked for a tool, by name, with arguments —
exactly like every other tool call in this project. It has no concept of
"this one will take a while."

## Step 2 — the orchestrator calls it, and gets back a handle, not an answer

```json
{ "task_id": "830c613f", "status": "working" }
```

This is where the async pattern actually begins — but it begins entirely
in the **orchestrator's** code, not the gateway's or Bedrock's. The
orchestrator's `call_mcp_tool_with_polling()` recognizes this exact shape
(`status: "working"` + a `task_id`) and knows to switch into polling mode
instead of treating this as the final result.

## Step 3 — the orchestrator polls, invisibly to everything else

```
mcp_response  tool=start_integrity_scan  result={'task_id': '830c613f', 'status': 'working'}
async_task_poll_start  tool=start_integrity_scan  task_id=830c613f
mcp_response  tool=get_scan_status  result={'task_id': '830c613f', 'status': 'working', ...}
async_task_poll  tool=start_integrity_scan  task_id=830c613f  attempt=1  status=working
mcp_response  tool=get_scan_status  result={'task_id': '830c613f', 'status': 'working', ...}
async_task_poll  tool=start_integrity_scan  task_id=830c613f  attempt=2  status=working
mcp_response  tool=get_scan_status  result={'task_id': '830c613f', 'status': 'working', ...}
async_task_poll  tool=start_integrity_scan  task_id=830c613f  attempt=3  status=working
mcp_response  tool=get_scan_status  result={'task_id': '830c613f', 'status': 'completed', 'result': {'folder_path': '/share/client-deliverables', 'files_scanned': 1240, 'mismatches': 0, 'note': 'synthetic result for this demo — no real files were read'}}
async_task_poll  tool=start_integrity_scan  task_id=830c613f  attempt=4  status=completed
```

Four polls, two seconds apart, `working` three times then `completed` —
real captured behavior, not a staged sequence. Notice `get_scan_status` is
the tool actually being called here, even though the model never asked
for it — more on that below.

## Step 4 — the real, two-phase database record (on the MCP server, not the gateway)

```
task_id   status     created_at                        updated_at
830c613f  completed  2026-12-04T02:07:07.940273+00:00  2026-12-04T02:07:15.947376+00:00
```

One row, mutated in place: created the instant the scan started, updated
exactly 8.007 seconds later when the background work actually finished —
independent of however many times the orchestrator polled in between.
This lives in `mcp_server`'s own SQLite file (`mcp_tasks.db`), a
completely separate database from the gateway's recorder — because this
is a different checkpoint's concern entirely. See
[05-what-gateway-can-capture.md](05-what-gateway-can-capture.md) for why
the gateway's reference doc doesn't cover this table.

## Step 5 — only now does a result reach Bedrock

```json
{
  "toolResult": {
    "toolUseId": "tooluse_...",
    "content": [{ "json": { "folder_path": "/share/client-deliverables", "files_scanned": 1240, "mismatches": 0, "note": "synthetic result for this demo — no real files were read" } }]
  }
}
```

From Bedrock's perspective, 8 seconds and 4 polls just happened between
one `toolUse` and one `toolResult` — completely ordinary latency, nothing
to distinguish it from a tool that simply took a while to run
synchronously. The final answer:

> "Great! The integrity scan on `/share/client-deliverables` has
> completed. Here are the results: **Files Scanned:** 1,240 — **Mismatches
> Found:** 0 — **Status:** All files passed integrity verification."

## The detail that makes this work: a tool the model is never offered

`get_scan_status` exists on the MCP server and the orchestrator calls it
directly — but it's deliberately **excluded** from the `toolConfig` sent
to Bedrock:

```json
{"event": "mcp_response", "op": "list_tools",
 "tools": ["get_time", "convert_currency", "roll_dice", "get_s3_bucket_info", "start_integrity_scan"],
 "internal_only": ["get_scan_status"]}
```

If Bedrock could see `get_scan_status` as a callable tool, the model
might try calling it itself, unpredictably, instead of letting the
orchestrator manage the poll loop on a fixed schedule. Filtering it out at
discovery time is what keeps the async mechanics entirely out of the
model's hands.

## Why this couldn't just reuse the gateway's recording pattern

The gateway's `calls` table is written **once, after the full round trip
already happened** — there's no step in its lifecycle where "started but
not finished yet" is a state worth recording, because by the time the
gateway writes anything, Bedrock has already answered. The MCP server's
`mcp_tasks` table exists specifically because *this* checkpoint has a real
gap between "started" and "finished" that something needs to hold open —
the same insert-then-update shape the batch flow needed too (see
[04-batch-flow.md](04-batch-flow.md)), just scoped to a single tool call
instead of a whole batch job.
