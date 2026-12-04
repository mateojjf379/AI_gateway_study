# Sync flow: one request, one complete response

Real trace from this project: `trace_id = 04a1f88a-ab49-4465-a820-e365b2976f13`,
prompt `"What time is it?"`. This trace needed two full round trips through
the gateway (`calls` table ids 1 and 2) — one where the model asked for a
tool, one where it gave its final answer. Every JSON block below is the
actual `request_json`/`response_json` recorded for those two rows.

## Step 1 — the orchestrator builds a request

The orchestrator never sends your raw prompt to the gateway by itself. It
wraps it in Bedrock's own message shape, and attaches the full tool catalog
it got from the MCP server a moment earlier (`list_tools`) — the gateway
has no idea what tools exist; the orchestrator tells it, on every single
call:

```json
{
  "messages": [
    { "role": "user", "content": [{ "text": "What time is it?" }] }
  ],
  "toolConfig": {
    "tools": [
      {
        "toolSpec": {
          "name": "get_time",
          "description": "Get the current time. tz is accepted but only UTC is actually returned in this demo.",
          "inputSchema": { "json": { "type": "object", "title": "get_timeArguments",
            "properties": { "tz": { "type": "string", "default": "UTC", "title": "Tz" } } } }
        }
      },
      {
        "toolSpec": {
          "name": "get_s3_bucket_info",
          "description": "Look up real, current size (GB) and object count for an S3 bucket using CloudWatch storage metrics.",
          "inputSchema": { "json": { "type": "object", "title": "get_s3_bucket_infoArguments",
            "properties": { "bucket_name": { "type": "string", "title": "Bucket Name" } },
            "required": ["bucket_name"] } }
        }
      }
    ]
  },
  "inferenceConfig": { "maxTokens": 1024, "temperature": 0.3 }
}
```

Notice there's **no `modelId` anywhere in this body.** The orchestrator
doesn't choose the model — only the gateway does, from its own
`BEDROCK_MODEL_ID` environment variable. This request gets POSTed to
`gateway:8080/v1/converse` with a `X-Trace-Id` header carrying
`04a1f88a-...` — the correlation ID that ties this whole multi-turn
exchange together across every log line and DB row.

## Step 2 — the gateway receives it and calls Bedrock

The gateway logs the inbound body exactly as received (this is the
`inbound_request` event you'd see in `docker compose logs gateway`), then
builds the real `boto3` call:

```python
kwargs = {
    "modelId": "us.anthropic.claude-haiku-4-5-20251001-v1:0",  # injected here, not in the request body
    "messages": body["messages"],
    "toolConfig": body["toolConfig"],
    "inferenceConfig": body["inferenceConfig"],
}
response = bedrock.converse(**kwargs)
```

This is a **blocking** call — the gateway's handler suspends until Bedrock
sends back the complete answer. No partial state, nothing to act on until
it's fully done.

## Step 3 — Bedrock responds

```json
{
  "output": {
    "message": {
      "role": "assistant",
      "content": [
        {
          "toolUse": {
            "toolUseId": "tooluse_WT2d2aDtTJ6EyPpED0SF32",
            "name": "get_time",
            "input": {},
            "type": "tool_use"
          }
        }
      ]
    }
  },
  "stopReason": "tool_use",
  "usage": { "inputTokens": 697, "outputTokens": 37, "totalTokens": 734, "cacheReadInputTokens": 0, "cacheWriteInputTokens": 0 },
  "metrics": { "latencyMs": 555 }
}
```

`stopReason: "tool_use"` is the entire control-flow signal. The gateway
doesn't interpret it — it just logs this whole response (`model_response`
event) and writes one row into the `calls` table (`id=1`, `stop_reason=
tool_use`, `input_tokens=697`, `output_tokens=37`, `duration_ms=555`),
then returns this exact JSON back to the orchestrator, unmodified.

## Step 4 — the orchestrator acts on it (outside the gateway)

The orchestrator sees `stop_reason == "tool_use"`, pulls the `toolUse`
block out, and calls `get_time` on the MCP server — **this hop never
touches the gateway at all**; it's the other checkpoint in this project
(orchestrator↔MCP), logged separately. The MCP server returns
`{"result": "2026-12-03T19:23:05.185483+00:00"}`.

## Step 5 — a second, independent request opens the next turn

Bedrock is stateless between calls — the orchestrator has to resend the
**entire** conversation so far, now with the assistant's tool call and the
tool's result appended:

```json
{
  "messages": [
    { "role": "user", "content": [{ "text": "What time is it?" }] },
    {
      "role": "assistant",
      "content": [
        { "toolUse": { "toolUseId": "tooluse_WT2d2aDtTJ6EyPpED0SF32", "name": "get_time", "input": {}, "type": "tool_use" } }
      ]
    },
    {
      "role": "user",
      "content": [
        {
          "toolResult": {
            "toolUseId": "tooluse_WT2d2aDtTJ6EyPpED0SF32",
            "content": [{ "json": { "result": "2026-12-03T19:23:05.185483+00:00" } }]
          }
        }
      ]
    }
  ],
  "toolConfig": { "...": "same tools list as turn 1" },
  "inferenceConfig": { "maxTokens": 1024, "temperature": 0.3 }
}
```

The `toolResult.toolUseId` has to match the exact ID Bedrock generated in
turn 1 — that's the only thing that tells Bedrock which of its own
(potentially several, parallel) tool calls this result answers.

## Step 6 — Bedrock gives the final answer

```json
{
  "output": {
    "message": {
      "role": "assistant",
      "content": [
        { "text": "The current time is **2026-12-03 at 19:23:05 UTC** (7:23 PM and 5 seconds)." }
      ]
    }
  },
  "stopReason": "end_turn",
  "usage": { "inputTokens": 769, "outputTokens": 37, "totalTokens": 806, "cacheReadInputTokens": 0, "cacheWriteInputTokens": 0 },
  "metrics": { "latencyMs": 515 }
}
```

The gateway records this as `calls` row `id=2` (`stop_reason=end_turn`),
and this time the orchestrator sees a non-`tool_use` stop reason, extracts
the text, and the conversation ends — two gateway round trips total for
one user-facing answer.

## What the gateway actually captured, end to end

| | Turn 1 | Turn 2 |
|---|---|---|
| `calls.id` | 1 | 2 |
| `stop_reason` | `tool_use` | `end_turn` |
| `input_tokens` / `output_tokens` | 697 / 37 | 769 / 37 |
| `duration_ms` | 555 | 515 |
| Full request/response JSON | ✅ stored | ✅ stored |

Two rows, two complete JSON bodies each, one `trace_id` linking them — and
notably, the gateway captured **zero** information about the MCP tool call
itself (what `get_time` actually did, how long it took). That happened at
a different checkpoint entirely; see the orchestrator's own logs
(`mcp_request`/`mcp_response` events) for that side of the story.
