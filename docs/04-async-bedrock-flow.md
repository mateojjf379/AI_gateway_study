# Async Bedrock flow: when the model call itself is the slow part

Real trace: `trace_id = b7094dc4-1bc7-4179-998e-bd2d44ffe07a`, prompt
`"Roll 2 twenty-sided dice and tell me the total."` This is a deliberately
**different** async pattern from [03-async-tool-flow.md](03-async-tool-flow.md)
— there, a *tool* was slow and Bedrock answered instantly. Here, Bedrock's
own inference turn is the thing being treated as slow, and there's no tool
call hiding the wait — the wait *is* the model call.

## Why this needed a new endpoint instead of reusing batch

`/v1/batch` already does submit-now/poll-later, but it was built for
fire-and-forget Q&A with no `toolConfig` support at all. A single turn
going async still needs to request tools normally — this trace calls
`roll_dice` mid-conversation — so `/v1/converse-async` is its own endpoint,
closer to `/v1/converse` with an asynchronous front door bolted on, not a
batch of one.

## Step 1 — submit looks almost identical to a sync call

```
POST /v1/converse-async
{ "messages": [...], "toolConfig": {...}, "inferenceConfig": {...} }
```

The response comes back **immediately**, before Bedrock has been called
at all:

```json
{ "request_id": 17, "status": "processing" }
```

`request_id` here is nothing exotic — it's just the new `calls` row's own
autoincrement `id`, the same pattern `batch_id` and `task_id` already use
elsewhere in this project as self-describing handles.

## Step 2 — polled immediately, genuinely still processing

```json
{
  "request_id": 17,
  "trace_id": "b7094dc4-1bc7-4179-998e-bd2d44ffe07a",
  "status": "processing",
  "submitted_at": "2026-12-04T05:00:29.424213+00:00",
  "completed_at": null,
  "response": null
}
```

Real captured mid-flight state — `completed_at` is genuinely `null` here,
not an artifact of the demo.

(This project adds a small artificial delay before the background task
calls Bedrock, purely so this "still processing" window is observable at
all — real Bedrock turns usually answer in under a second, too fast to
reliably catch mid-flight in a demo. The delay is fake; everything else,
including the actual Bedrock call and its response, is completely real.)

## Step 3 — six polls later, the first turn completes with a tool call

```
async_bedrock_submit   request_id=17
async_bedrock_poll     request_id=17  attempt=1  status=processing
async_bedrock_poll     request_id=17  attempt=2  status=processing
async_bedrock_poll     request_id=17  attempt=3  status=processing
async_bedrock_poll     request_id=17  attempt=4  status=processing
async_bedrock_poll     request_id=17  attempt=5  status=processing
async_bedrock_poll     request_id=17  attempt=6  status=completed
```

Once `status` flips, the stored response is a completely ordinary
tool-use turn:

```json
{
  "output": {
    "message": {
      "role": "assistant",
      "content": [
        { "toolUse": { "toolUseId": "tooluse_HqqS1bVezA9eTeQNjOsmsg", "name": "roll_dice", "input": { "count": 2, "sides": 20 } } }
      ]
    }
  },
  "stopReason": "tool_use",
  "usage": { "inputTokens": 1184, "outputTokens": 71, "totalTokens": 1255 },
  "metrics": { "latencyMs": 594 }
}
```

## Step 4 — the tool call happens exactly as it would in any other mode

`roll_dice({"count": 2, "sides": 20})` is called at the orchestrator↔MCP
checkpoint — same call, same code path (`call_mcp_tool_with_polling`),
completely unaffected by which mode the *model* call used. Result:
`{"sides": 20, "count": 2, "rolls": [10, 11], "total": 21}`.

## Step 5 — a second async submission for the final answer

A fresh `request_id` (18), fresh submit/poll cycle, same shape:

```json
{
  "output": { "message": { "role": "assistant", "content": [
    { "text": "You rolled **2 twenty-sided dice** and got:\n- First die: **10**\n- Second die: **11**\n- **Total: 21**" }
  ] } },
  "stopReason": "end_turn",
  "usage": { "inputTokens": 1287, "outputTokens": 40, "totalTokens": 1327 },
  "metrics": { "latencyMs": 581 }
}
```

## The `calls` table, now actually using every column

```
id  status     submitted_at                      completed_at                      stop_reason
17  completed  2026-12-04T05:00:29.424213+00:00  2026-12-04T05:00:35.150376+00:00  tool_use
18  completed  2026-12-04T05:00:35.521529+00:00  2026-12-04T05:00:41.130622+00:00  end_turn
```

[06-what-gateway-can-capture.md](06-what-gateway-can-capture.md) originally
flagged `status`, `submitted_at`, and `completed_at` as "defined in the
schema, not populated by anything" — this flow is what finally populates
them. Same table every sync and streaming call already uses, just a third
value for `mode`, and for the first time, two real timestamps far enough
apart to prove something genuinely waited in between.

## Two async flows, side by side

| | Async tool ([doc](03-async-tool-flow.md)) | Async Bedrock (this doc) |
|---|---|---|
| What's slow | the tool's own work | Bedrock's inference turn itself |
| Checkpoint | orchestrator ↔ MCP server | orchestrator ↔ gateway |
| Who polls | the orchestrator polls the MCP server | the orchestrator polls the gateway |
| Does Bedrock know? | no — never sees `get_scan_status` as a tool | n/a — there's no tool hiding anything; Bedrock *is* the slow thing |
| Where it's recorded | `mcp_server`'s own `mcp_tasks.db` | the gateway's `calls` table, `mode='async'` |

Worth being precise about one thing from the earlier design conversation
that prompted this doc: the gateway here **does not poll Bedrock**.
`bedrock.converse()` is a single blocking call with nothing on Bedrock's
side to check back with — the background task just calls it once, from a
thread, and writes the result when that one call returns. The *orchestrator*
polls the *gateway*, not the other way down to AWS. A genuinely
AWS-side-polled mechanism exists too (`CreateModelInvocationJob` /
`GetModelInvocationJob`, the real machinery behind batch inference), but
it's built for bulk jobs running minutes to hours, not for shaving latency
off one interactive turn — using it here would be solving this problem
with the wrong tool.
