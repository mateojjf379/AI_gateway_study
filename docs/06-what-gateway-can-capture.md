# What the gateway can capture: full field reference

Every field below exists in `gateway/data/gateway_calls.db` right now —
this isn't a wishlist, it's what `gateway/recorder.py` actually writes.

There are two independent destinations for everything that happens at the
gateway: the **stdout logs** (`docker compose logs gateway`, structured
JSON, one line per event) and the **SQLite recorder** (queryable after the
fact, survives container restarts). They overlap but aren't identical —
the logs are the live stream; the DB is the queryable archive.

## `calls` — one row per Bedrock call, across three different modes

| Column | Populated by | Meaning |
|---|---|---|
| `id` | always | autoincrement primary key — also serves as `request_id` for async calls |
| `trace_id` | always | correlation ID shared with the orchestrator's and MCP server's own logs — the thread that ties one multi-hop conversation together |
| `ts` | always | when this call was submitted (ISO 8601, UTC) |
| `model_id` | always | which Bedrock model handled it — the gateway's own config, never something the caller chose |
| `mode` | always | `"sync"`, `"stream"`, or `"async"` — which write path produced this row |
| `request_json` | always | the **complete** request body as sent to Bedrock (messages, toolConfig, inferenceConfig) |
| `response_json` | on success | the complete Bedrock response (or, for streaming, the gateway's own reconstruction of it) |
| `stop_reason` | on success | `end_turn`, `tool_use`, `max_tokens`, etc. — the control-flow signal the orchestrator branches on |
| `input_tokens` / `output_tokens` | on success | straight from Bedrock's own `usage` block |
| `duration_ms` | always | wall-clock time for the whole call (for async rows: just the Bedrock call itself, not time spent waiting in the queue before it started) |
| `ttft_ms` | **streaming only** | time to first event — structurally impossible to produce for a sync or async call, since the whole response arrives atomically either way |
| `error` | on failure | the exception string, when Bedrock itself errored |
| `status` | **async only** | `"processing"`, `"completed"`, or `"failed"` — this is a real two-phase field for async rows, not a placeholder; sync/stream rows just leave it at its default (`"completed"`) since they're written after the fact anyway |
| `submitted_at` / `completed_at` | **async only** | set at submission and again (independently) at completion — see [04-async-bedrock-flow.md](04-async-bedrock-flow.md) for a trace where these are genuinely far enough apart to matter |
| `agent_id` | always (once auth existed) | which registered agent made this call, resolved from its API key — `NULL` on any row recorded before authentication was added; see [07-agent-identity-and-auth.md](07-agent-identity-and-auth.md) |

These three columns sat unused through this project's first few iterations
— flagged honestly in an earlier version of this doc as "defined,
anticipating a pattern, nothing writes to them yet." The async Bedrock
flow is what finally gave them a real job.

## `chunks` — one row per raw Bedrock event (streaming only)

| Column | Meaning |
|---|---|
| `id` | autoincrement primary key |
| `trace_id` | joins back to the parent `calls` row — **not** a foreign key on `calls.id`, because chunks are written *during* the stream, before the consolidated `calls` row exists yet |
| `chunk_index` | position within **this turn's** stream — resets to 0 every time a new `/v1/converse-stream` call opens, so it is *not* globally unique across a multi-turn trace; sort by `ts` if you need true cross-turn ordering |
| `ts` | when this specific event arrived |
| `event_json` | the raw Bedrock event, completely unmodified — `messageStart`, `contentBlockStart`, `contentBlockDelta`, `contentBlockStop`, `messageStop`, or the final `metadata` event |

This is the one table that lets you replay a streamed response exactly as
Bedrock produced it, fragment by fragment — including the "not valid JSON
yet" intermediate states of a streamed tool call's input (see
[02-streaming-flow.md](02-streaming-flow.md)).

## `agents` — who's allowed to call this gateway at all

| Column | Meaning |
|---|---|
| `agent_id` | primary key, generated at registration |
| `name` | human-readable label — **not** unique; only `agent_id` and the key itself actually identify an agent (see [07-agent-identity-and-auth.md](07-agent-identity-and-auth.md) for why this matters in practice) |
| `api_key_hash` | `sha256` of the real key — the raw key is returned exactly once, at registration, and never stored |
| `created_at` | registration time |
| `revoked_at` | `NULL` unless revoked; a revoked agent's key stops authenticating immediately |

This is the one table that doesn't fit the request/response shape every
other table here follows — it's not a record of a call, it's the
authorization check every other endpoint runs before doing anything else.

## `batches` — one row per submitted batch job

| Column | Meaning |
|---|---|
| `batch_id` | primary key, generated at submission time |
| `created_at` | when `POST /v1/batch` was called |
| `completed_at` | set only once every item has finished — `NULL` while still processing |
| `status` | `"processing"` or `"completed"` |
| `item_count` | how many prompts were in the batch |
| `agent_id` | which registered agent submitted this batch — see [07-agent-identity-and-auth.md](07-agent-identity-and-auth.md) |

## `batch_items` — one row per prompt within a batch

| Column | Meaning |
|---|---|
| `id` | autoincrement primary key |
| `batch_id` | which batch this item belongs to |
| `item_index` | position within the batch — how you match a result back to the prompt that produced it |
| `prompt` | the exact text submitted for this item |
| `status` | `"pending"`, `"completed"`, or `"failed"` — mutated in place as the background worker gets to each item |
| `response_text` | the model's answer, once completed |
| `completed_at` | set independently per item, not all at once |

`batches` and `batch_items` are the only tables **in the gateway's own
database** using a genuine **insert-then-update** pattern — every row
starts as a stub and gets mutated later, on its own schedule, independent
of any HTTP request still being open. Every other table here (`calls`,
`chunks`) is insert-only: written exactly once, with everything already
known at write time.

The same insert-then-update shape shows up a second time in this project,
but **not in this database**: the MCP server keeps its own small SQLite
file (`mcp_server/data/mcp_tasks.db`) for async tool calls, since that's a
different checkpoint entirely (orchestrator↔MCP, not orchestrator↔gateway)
with its own pending→completed lifecycle. See
[03-async-tool-flow.md](03-async-tool-flow.md) for that one — it's
deliberately a separate database because it's a separate service's
concern, not an oversight.

## A note on tool argument variety

Every JSON Schema shape referenced in these docs (`enum` via `Literal`,
`minimum`/`maximum` via `Annotated[int, Field(...)]`, `boolean`, `number`)
was derived automatically by the MCP SDK from plain Python type hints on
the tool functions in `mcp_server/server.py` — nothing in `request_json`
was hand-written JSON. If you're checking what the gateway captured for a
specific tool's schema, the fastest way is querying the `calls` table's
`request_json` directly, since the full `toolConfig` the orchestrator sent
is sitting right there in every row:

```sh
sqlite3 gateway/data/gateway_calls.db \
  "SELECT request_json FROM calls ORDER BY id DESC LIMIT 1;" | python3 -m json.tool
```

## The parallel source: stdout logs

Everything above also has a corresponding log line, structured as JSON,
one event per line:

| Event | Where it fires |
|---|---|
| `inbound_request` | the instant a request body is received, before Bedrock is even called |
| `model_response` | after a sync call completes, a stream fully closes, or an async call's background task finishes |
| `model_error` | Bedrock threw |
| `batch_submitted` / `batch_item_completed` / `batch_item_failed` / `batch_completed` | the batch lifecycle |
| `async_bedrock_submitted` | a `POST /v1/converse-async` call was accepted and queued — fires before Bedrock is touched |
| `agent_registered` | a new agent completed `POST /v1/agents/register` |

The logs are useful for watching things happen live (`docker compose logs
-f gateway`); the SQLite tables are useful for asking questions about the
past (`sqlite3 gateway/data/gateway_calls.db "SELECT ..."`). Neither
replaces the other — the project captures both deliberately, since "what's
happening right now" and "what happened last Tuesday" are different
questions with different right tools.
