# Sync flow: one request, one complete response

Real trace: `trace_id = eb629343-ae70-42d1-97a8-7b090dd44d41`, prompt
`"What time is it in London right now, in 24-hour format? Also, separately,
convert 100 USD to GBP."` — deliberately asking for **two different tools
with two different argument shapes in the same turn**, so the capture
shows Bedrock requesting heterogeneous tool calls together, not just one
tool repeated. Every JSON block below is the actual `request_json`/
`response_json` recorded for this trace's two `calls` rows (ids 10, 11).

## Step 1 — the orchestrator builds a request

The orchestrator wraps the prompt in Bedrock's message shape and attaches
the **full tool catalog** from the MCP server — five tools now, each with
a genuinely different input schema shape:

```json
{
  "messages": [
    { "role": "user", "content": [{ "text": "What time is it in London right now, in 24-hour format? Also, separately, convert 100 USD to GBP." }] }
  ],
  "toolConfig": {
    "tools": [
      {
        "toolSpec": {
          "name": "get_time",
          "description": "Get the current time in a named location (e.g. \"Tokyo\", \"New York\", \"UTC\"), formatted as requested.",
          "inputSchema": { "json": { "type": "object", "title": "get_timeArguments",
            "properties": {
              "location": { "type": "string", "title": "Location" },
              "fmt": { "type": "string", "title": "Fmt", "default": "iso", "enum": ["iso", "12h", "24h"] }
            },
            "required": ["location"] } }
        }
      },
      {
        "toolSpec": {
          "name": "convert_currency",
          "description": "Convert an amount between currencies using fixed demo exchange rates (not live market rates).",
          "inputSchema": { "json": { "type": "object", "title": "convert_currencyArguments",
            "properties": {
              "amount": { "type": "number", "title": "Amount" },
              "from_currency": { "type": "string", "title": "From Currency" },
              "to_currency": { "type": "string", "title": "To Currency" }
            },
            "required": ["amount", "from_currency", "to_currency"] } }
        }
      },
      {
        "toolSpec": {
          "name": "roll_dice",
          "description": "Roll `count` dice with `sides` sides each and return every roll plus the total.",
          "inputSchema": { "json": { "type": "object", "title": "roll_diceArguments",
            "properties": {
              "sides": { "type": "integer", "title": "Sides", "default": 6, "minimum": 2, "maximum": 100 },
              "count": { "type": "integer", "title": "Count", "default": 1, "minimum": 1, "maximum": 20 }
            } } }
        }
      },
      {
        "toolSpec": {
          "name": "get_s3_bucket_info",
          "description": "Look up real, current size (GB) and object count for an S3 bucket using CloudWatch storage metrics. If include_all_storage_classes is false, only Standard storage is summed; if true, every storage class (including Deep Archive) is included.",
          "inputSchema": { "json": { "type": "object", "title": "get_s3_bucket_infoArguments",
            "properties": {
              "bucket_name": { "type": "string", "title": "Bucket Name" },
              "include_all_storage_classes": { "type": "boolean", "title": "Include All Storage Classes", "default": false }
            },
            "required": ["bucket_name"] } }
        }
      },
      { "toolSpec": { "...": "start_integrity_scan — see 03-async-tool-flow.md" } }
    ]
  },
  "inferenceConfig": { "maxTokens": 1024, "temperature": 0.3 }
}
```

Notice the schema variety just from Python type hints: `Literal["iso",
"12h", "24h"]` became a JSON Schema `enum`; `Annotated[int, Field(ge=2,
le=100)]` became `minimum`/`maximum`; plain `bool` became `boolean`; plain
`float` became `number`. The MCP SDK derived all of this automatically —
nothing here was hand-written as JSON.

As always, **no `modelId` anywhere in this body** — only the gateway
injects that, from its own config.

## Step 2 — Bedrock responds with two parallel tool calls

```json
{
  "output": {
    "message": {
      "role": "assistant",
      "content": [
        {
          "toolUse": {
            "toolUseId": "tooluse_gUyta3ZLcH4Q38yZV0zhpl",
            "name": "get_time",
            "input": { "location": "London", "fmt": "24h" },
            "type": "tool_use"
          }
        },
        {
          "toolUse": {
            "toolUseId": "tooluse_83V1aamztqGM7W8yIEZwUz",
            "name": "convert_currency",
            "input": { "amount": 100, "from_currency": "USD", "to_currency": "GBP" },
            "type": "tool_use"
          }
        }
      ]
    }
  },
  "stopReason": "tool_use",
  "usage": { "inputTokens": 1200, "outputTokens": 148, "totalTokens": 1348, "cacheReadInputTokens": 0, "cacheWriteInputTokens": 0 },
  "metrics": { "latencyMs": 993 }
}
```

One `stopReason: "tool_use"`, but **two** `toolUse` blocks, each with its
own `toolUseId` and its own argument shape — `{location, fmt}` next to
`{amount, from_currency, to_currency}`. The gateway doesn't need to treat
these any differently; it logs and records this whole response exactly as
received (`calls` row `id=10`).

## Step 3 — the orchestrator calls both tools (outside the gateway)

Both calls happen at the orchestrator↔MCP checkpoint, not through the
gateway:
- `get_time({"location": "London", "fmt": "24h"})` → `{"location": "London", "timezone": "Europe/London", "format": "24h", "time": "02:06:43"}`
- `convert_currency({"amount": 100, "from_currency": "USD", "to_currency": "GBP"})` → `{"amount": 100.0, "from_currency": "USD", "to_currency": "GBP", "converted_amount": 79.0, "rate_used": 0.79, "note": "synthetic fixed exchange rates for this demo, not live market rates"}`

## Step 4 — a second request carries both results back

```json
{
  "role": "user",
  "content": [
    {
      "toolResult": {
        "toolUseId": "tooluse_gUyta3ZLcH4Q38yZV0zhpl",
        "content": [{ "json": { "location": "London", "timezone": "Europe/London", "format": "24h", "time": "02:06:43" } }]
      }
    },
    {
      "toolResult": {
        "toolUseId": "tooluse_83V1aamztqGM7W8yIEZwUz",
        "content": [{ "json": { "amount": 100.0, "from_currency": "USD", "to_currency": "GBP", "converted_amount": 79.0, "rate_used": 0.79, "note": "synthetic fixed exchange rates for this demo, not live market rates" } }]
      }
    }
  ]
}
```

Each `toolResult.toolUseId` matches back to the exact call Bedrock made —
this is the only mechanism that keeps two simultaneous tool calls from
getting their results crossed.

## Step 5 — Bedrock gives the final answer

```json
{
  "output": {
    "message": {
      "role": "assistant",
      "content": [
        { "text": "Here are the results:\n\n**Current time in London:** 02:06:43 (24-hour format)\n\n**Currency conversion:** 100 USD = 79 GBP (using a fixed exchange rate of 0.79)\n\nNote: The currency conversion uses fixed demo exchange rates, not live market rates." }
      ]
    }
  },
  "stopReason": "end_turn",
  "usage": { "inputTokens": 1487, "outputTokens": 73, "totalTokens": 1560, "cacheReadInputTokens": 0, "cacheWriteInputTokens": 0 },
  "metrics": { "latencyMs": 718 }
}
```

Correctly answers both parts, and faithfully repeats the "fixed demo
rate" caveat the tool returned — it didn't just use the number, it
preserved the caveat attached to it.

## What the gateway captured, end to end

| | Turn 1 | Turn 2 |
|---|---|---|
| `calls.id` | 10 | 11 |
| `stop_reason` | `tool_use` (×2 parallel calls) | `end_turn` |
| `input_tokens` / `output_tokens` | 1200 / 148 | 1487 / 73 |
| `duration_ms` | 1022 | 741 |

Two gateway round trips, same as the simplest single-tool case — the
gateway's job doesn't get harder when the model asks for more tools at
once; it's still just "log the body, call Bedrock, log what comes back."
All the complexity of matching two results to two calls lives in the
orchestrator, at the other checkpoint.
