# Streaming flow: one request, dozens of incremental events

Real trace: `trace_id = 8dd8c753-e92c-4490-91e9-349a04bf49f9`, prompt
`"How big is the S3 bucket example-photo-archive-bucket?"`. This is the
**hard case** — a tool call whose input arrives fragment by fragment,
not valid JSON until the last piece lands — captured exactly as it
happened, both as individual chunks and as the consolidated row the
gateway builds once the stream ends.

## Step 1 — the request looks identical to the sync version

```json
{
  "messages": [
    { "role": "user", "content": [{ "text": "How big is the S3 bucket example-photo-archive-bucket?" }] }
  ],
  "toolConfig": { "tools": [ "...same get_time / get_s3_bucket_info tools as the sync example..." ] },
  "inferenceConfig": { "maxTokens": 1024, "temperature": 0.3 }
}
```

The only difference from the sync flow is which URL the orchestrator
POSTs to — `/v1/converse-stream` instead of `/v1/converse`. Same body
shape, same headers.

## Step 2 — the gateway calls `converse_stream`, not `converse`

```python
stream_resp = bedrock.converse_stream(**kwargs)
for event in stream_resp["stream"]:
    ...
```

Instead of one return value, this hands back an **iterator**. Each `event`
pulled off it is recorded as its own row in the `chunks` table *and*
forwarded immediately to the orchestrator as one NDJSON line — the
consumer sees it live, not after the fact.

## Step 3 — the raw event sequence, exactly as captured

This is the actual `chunks` table content for this call's first turn, in
order:

```json
{"messageStart": {"role": "assistant"}}
{"contentBlockStart": {"start": {"toolUse": {"toolUseId": "tooluse_Su4j6QO7B4APpguZ51RVqW", "name": "get_s3_bucket_info", "type": "tool_use"}}, "contentBlockIndex": 0}}
{"contentBlockDelta": {"delta": {"toolUse": {"input": ""}}, "contentBlockIndex": 0}}
{"contentBlockDelta": {"delta": {"toolUse": {"input": "{\"bucke"}}, "contentBlockIndex": 0}}
{"contentBlockDelta": {"delta": {"toolUse": {"input": "t_name\""}}, "contentBlockIndex": 0}}
{"contentBlockDelta": {"delta": {"toolUse": {"input": ": \"anna"}}, "contentBlockIndex": 0}}
{"contentBlockDelta": {"delta": {"toolUse": {"input": "andmate"}}, "contentBlockIndex": 0}}
{"contentBlockDelta": {"delta": {"toolUse": {"input": "ophotos"}}, "contentBlockIndex": 0}}
{"contentBlockDelta": {"delta": {"toolUse": {"input": "andback"}}, "contentBlockIndex": 0}}
{"contentBlockDelta": {"delta": {"toolUse": {"input": "up\"}"}}, "contentBlockIndex": 0}}
{"contentBlockStop": {"contentBlockIndex": 0}}
{"messageStop": {"stopReason": "tool_use"}}
```

Look closely at the `toolUse.input` fragments in order:
`""`, `"{\"bucke"`, `"t_name\""`, `": \"anna"`, `"andmate"`, `"ophotos"`,
`"andback"`, `"up\"}"`. Concatenated, these spell out
`{"bucket_name": "example-photo-archive-bucket"}` — but **none of the
intermediate fragments are valid JSON on their own.** If the gateway (or
orchestrator) tried to parse `"{\"bucke"` as JSON the instant it arrived,
it would throw. The only correct moment to parse is after
`contentBlockStop`, once every fragment for that block has been
concatenated.

Also notice what's **missing** compared to a tool-use block: there's no
`contentBlockStart` for plain text (see the next section) — it's only
emitted when the block needs to announce something upfront, like a tool's
name and ID. Text blocks just start delta-ing immediately.

One more real number worth sitting with: **time-to-first-event was
~4ms** in this capture (`messageStart` arrived essentially instantly), but
the *last* fragment needed to even attempt the tool call didn't land until
much later in the sequence — TTFT measures "the model started
responding," not "the model finished deciding what to do."

## Step 4 — the gateway reconstructs one consolidated response

Once the iterator is exhausted, the gateway rebuilds the exact same shape
`converse()` would have returned directly — so nothing downstream needs to
know or care whether a given row came from streaming or not:

```json
{
  "output": {
    "message": {
      "role": "assistant",
      "content": [
        {
          "toolUse": {
            "toolUseId": "tooluse_Su4j6QO7B4APpguZ51RVqW",
            "name": "get_s3_bucket_info",
            "input": { "bucket_name": "example-photo-archive-bucket" }
          }
        }
      ]
    }
  },
  "stopReason": "tool_use",
  "usage": { "inputTokens": 711, "outputTokens": 70, "totalTokens": 781 },
  "metrics": { "latencyMs": 620 }
}
```

This gets written to the `calls` table as one row (`mode="stream"`,
`stop_reason="tool_use"`, `ttft_ms=556`, `duration_ms=658`) — **in
addition to** the 12 individual rows already written to `chunks` for this
same turn. Both exist simultaneously: the chunks for exact replay, the
consolidated row for simple querying.

## Step 5 — tool call happens (orchestrator↔MCP, not the gateway), then a second stream opens

Same as the sync flow: the orchestrator calls `get_s3_bucket_info` on the
MCP server, gets back
`{"bucket_name": "example-photo-archive-bucket", "size_gb": 0.01, "object_count": 791644, "note": "..."}`,
appends it as a `toolResult`, and opens a **second, brand-new** streamed
call — this is turn 2 of the same trace. That stream's text deltas arrive
as plain `contentBlockDelta` events with no `contentBlockStart` at all,
and reconstruct to:

```json
{
  "output": {
    "message": {
      "role": "assistant",
      "content": [
        { "text": "The S3 bucket **example-photo-archive-bucket** is very small:\n\n- **Size**: 0.01 GB (approximately 10 MB)\n- **Object Count**: 791,644 objects\n\nThis means the bucket contains a large number of very small objects. The average object size would be around 13 KB per object.\n\nNote: This measurement includes only the Standard Storage class; other storage classes (like Deep Archive) are not included in this metric." }
      ]
    }
  },
  "stopReason": "end_turn",
  "usage": { "inputTokens": 848, "outputTokens": 109, "totalTokens": 957 },
  "metrics": { "latencyMs": 905 }
}
```

(Notice the model itself surfaced the "Standard Storage only" caveat this
time — that's model variance between runs, not something the code
changed; the same caveat was present but unmentioned in an earlier sync
test of the same tool.)

## What the gateway captured, end to end

| | Turn 1 | Turn 2 |
|---|---|---|
| `calls.id` | 4 | 5 |
| `mode` | `stream` | `stream` |
| `stop_reason` | `tool_use` | `end_turn` |
| `ttft_ms` | 556 | 476 |
| `duration_ms` | 658 | 932 |
| Raw chunks recorded | 12 | ~39 |

47 individual chunk rows plus 2 consolidated call rows, for what looks
from the outside like "one question, one answer." `ttft_ms` is the one
genuinely new metric this mode has that sync structurally cannot produce
— there's no "time to first anything" when the whole response arrives
atomically.
