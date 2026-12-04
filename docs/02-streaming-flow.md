# Streaming flow: one request, dozens of incremental events

Real trace: `trace_id = 5c4adbca-c756-4ad9-a87d-efbfc2c242b6`, prompt
`"Convert 1250.75 USD to Japanese Yen."` This capture shows something the
earlier string-only example didn't: a **numeric literal split mid-digit**
across stream fragments — proof that "not valid JSON until the last
fragment lands" applies to numbers just as much as strings.

## Step 1 — the request looks identical to the sync version

```json
{
  "messages": [
    { "role": "user", "content": [{ "text": "Convert 1250.75 USD to Japanese Yen." }] }
  ],
  "toolConfig": { "tools": [ "...the same five tools as the sync example..." ] },
  "inferenceConfig": { "maxTokens": 1024, "temperature": 0.3 }
}
```

Only the URL differs — `/v1/converse-stream` instead of `/v1/converse`.

## Step 2 — the raw event sequence, exactly as captured

```json
{"messageStart": {"role": "assistant"}}
{"contentBlockStart": {"start": {"toolUse": {"toolUseId": "tooluse_AMXisCx0kxtCwjohzDLcwG", "name": "convert_currency", "type": "tool_use"}}, "contentBlockIndex": 0}}
{"contentBlockDelta": {"delta": {"toolUse": {"input": ""}}, "contentBlockIndex": 0}}
{"contentBlockDelta": {"delta": {"toolUse": {"input": "{\"amoun"}}, "contentBlockIndex": 0}}
{"contentBlockDelta": {"delta": {"toolUse": {"input": "t\": 125"}}, "contentBlockIndex": 0}}
{"contentBlockDelta": {"delta": {"toolUse": {"input": "0.75"}}, "contentBlockIndex": 0}}
{"contentBlockDelta": {"delta": {"toolUse": {"input": ", \"from"}}, "contentBlockIndex": 0}}
{"contentBlockDelta": {"delta": {"toolUse": {"input": "_curren"}}, "contentBlockIndex": 0}}
{"contentBlockDelta": {"delta": {"toolUse": {"input": "cy\": \"U"}}, "contentBlockIndex": 0}}
{"contentBlockDelta": {"delta": {"toolUse": {"input": "SD\""}}, "contentBlockIndex": 0}}
{"contentBlockDelta": {"delta": {"toolUse": {"input": ", \"to_c"}}, "contentBlockIndex": 0}}
{"contentBlockDelta": {"delta": {"toolUse": {"input": "urrency"}}, "contentBlockIndex": 0}}
{"contentBlockDelta": {"delta": {"toolUse": {"input": "\": \"JPY"}}, "contentBlockIndex": 0}}
{"contentBlockDelta": {"delta": {"toolUse": {"input": "\"}"}}, "contentBlockIndex": 0}}
{"contentBlockStop": {"contentBlockIndex": 0}}
{"messageStop": {"stopReason": "tool_use"}}
```

Look at the third and fourth fragments: `"t\": 125"` then `"0.75"`. Bedrock
split the number `1250.75` **between the 5 and the 0** — the fragment
boundary doesn't respect JSON token boundaries at all, it's just wherever
the model's token stream happened to land. Concatenated in order, these
spell exactly `{"amount": 1250.75, "from_currency": "USD",
"to_currency": "JPY"}` — but at no point before `contentBlockStop` is any
prefix of that string valid, parseable JSON. A naive implementation that
tried to parse-as-you-go would break on this input specifically, in a way
a shorter test case might never have caught.

## Step 3 — the gateway reconstructs one consolidated response

```json
{
  "output": {
    "message": {
      "role": "assistant",
      "content": [
        {
          "toolUse": {
            "toolUseId": "tooluse_AMXisCx0kxtCwjohzDLcwG",
            "name": "convert_currency",
            "input": { "amount": 1250.75, "from_currency": "USD", "to_currency": "JPY" }
          }
        }
      ]
    }
  },
  "stopReason": "tool_use",
  "usage": { "inputTokens": 1184, "outputTokens": 96, "totalTokens": 1280 },
  "metrics": { "latencyMs": 597 }
}
```

The reconstruction is correct — `1250.75` as a real JSON number, not a
string, not truncated — because the gateway waits for `contentBlockStop`
before parsing anything, exactly as it should.

## Step 4 — tool call, then a second stream for the final answer

The orchestrator calls `convert_currency` on the MCP server (not through
the gateway) and gets back:
```json
{"amount": 1250.75, "from_currency": "USD", "to_currency": "JPY", "converted_amount": 186987.12, "rate_used": 149.5, "note": "synthetic fixed exchange rates for this demo, not live market rates"}
```

A second streamed turn opens, this time pure text deltas (`"1"`, `"250.75
USD converts to **"`, `"186,987.12 JPY"`, ...), reconstructing to:

```json
{
  "output": {
    "message": {
      "role": "assistant",
      "content": [
        { "text": "1250.75 USD converts to **186,987.12 JPY** (Japanese Yen).\n\nThis conversion uses a fixed exchange rate of 149.5 JPY per USD for this demo. Please note that this is not a live market rate, so actual exchange rates may differ." }
      ]
    }
  },
  "stopReason": "end_turn",
  "usage": { "inputTokens": 1345, "outputTokens": 67, "totalTokens": 1412 },
  "metrics": { "latencyMs": 722 }
}
```

## What the gateway captured, end to end

| | Turn 1 | Turn 2 |
|---|---|---|
| `calls.id` (mode=`stream`) | 12 | 13 |
| `stop_reason` | `tool_use` | `end_turn` |
| Raw chunks for this turn | 17 | 23 |

Same pattern as every streaming call in this project: every fragment
lands in `chunks` individually, in real time, while `calls` gets one
consolidated, already-reconstructed row once each turn's stream closes —
regardless of whether the data inside that turn was a string, a number,
or (as in the sync example) two parallel tool calls at once.
