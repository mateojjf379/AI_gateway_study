# AI Gateway Study

A small, fully instrumented agentic AI stack — MCP server, orchestrator,
AI gateway, and Claude on Amazon Bedrock — built to answer one question:
**what data actually moves between each piece, and in how many different
shapes?**

This isn't a framework or a product. Every component is deliberately thin
and inspectable — plain FastAPI services calling `boto3` and the official
MCP SDK directly — specifically so nothing about the request/response
lifecycle is hidden behind abstraction. The point was to *see* it, not just
use it.

## What's here

```
mcp_server/     Tool server (MCP, Streamable HTTP transport)
gateway/        The one chokepoint every prompt/response passes through
                on its way to/from Bedrock — thin proxy + SQLite recorder
orchestrator/   The agent loop: prompt -> gateway -> tool_use? -> MCP -> loop
docs/           Step-by-step walkthroughs using real captured data
docker-compose.yml
```

## The five communication patterns this project actually tests

A gateway that only handles "one request, one complete response" misses
most of how real LLM traffic behaves. This project builds and records
five shapes a call can take — including two genuinely different kinds of
"async," which turned out not to be the same problem at all:

| Mode | What it looks like | Recording pattern |
|---|---|---|
| **Sync** | one request, one complete response | insert once |
| **Streaming** | one request, dozens of incremental events | insert every chunk live + one consolidated row at the end |
| **Async tool calls** | a *tool* returns a task handle immediately; the real work finishes later in the background | insert pending, update in place, on the MCP server's own DB — invisible to the model itself |
| **Async Bedrock calls** | the model's *own inference turn* is the slow part this time, not a tool | insert pending, update in place, on the gateway's own `calls` table |
| **Batch** | submit many prompts at once, poll independently for results | two linked tables, each item updates on its own schedule |

**[Read the full walkthroughs in `docs/`](docs/README.md)** — every JSON
body in there is a real captured example, not an invented one.

## Why build the gateway this thin

Commercial AI gateways (and this project's actual inspiration — Helicone,
Langfuse) bundle auth, rate limiting, caching, guardrails, and multi-model
routing on top of the proxy. None of that is here on purpose: the goal was
observability first, so the gateway stays a deliberately minimal
pass-through with a recorder bolted on, not a feature-complete product.

## Running it locally

```sh
docker compose up -d
```

Needs AWS credentials with `bedrock:InvokeModel` for the inference profile
in `docker-compose.yml`'s `BEDROCK_MODEL_ID`, mounted via `~/.aws`. See
`docs/06-what-gateway-can-capture.md` for the recorder's full schema if
you want to query what gets captured yourself:

```sh
sqlite3 gateway/data/gateway_calls.db
```

(That file is gitignored — it fills up with whatever you actually test
locally, including real prompts, so it never gets committed.)
