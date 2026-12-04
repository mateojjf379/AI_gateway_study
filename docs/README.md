# How requests move through the AI gateway

These docs walk through exactly what happens, hop by hop, when a prompt
travels orchestrator → gateway → Bedrock → gateway → orchestrator — using
**real captured request/response bodies** pulled directly from this
project's own recorder database (`gateway/data/gateway_calls.db`), not
invented examples. Every JSON block in these docs is something that
actually happened in this project.

The gateway is the one place in this whole system where every prompt and
every model response physically passes through — which is exactly why it's
the thing we instrumented. Nothing here is special to Bedrock's API in
principle; the same shape of walkthrough would apply to any LLM gateway.

## The docs

1. **[Sync flow](01-sync-flow.md)** — the simplest case: one request, one
   complete response, repeated once per tool-use turn. Includes two
   parallel tool calls with genuinely different argument shapes in the
   same turn. Start here.
2. **[Streaming flow](02-streaming-flow.md)** — the same conversation
   shape, but the response arrives as dozens of incremental events instead
   of one blob — including a numeric literal split mid-digit across
   fragments, proving "not valid JSON until the last fragment lands"
   applies to numbers just as much as strings.
3. **[Async tool flow](03-async-tool-flow.md)** — a tool call that returns
   a task handle immediately while the real work finishes later in the
   background. The gateway sees nothing unusual at all; every interesting
   part happens one checkpoint over, invisibly to Bedrock.
4. **[Batch flow](04-batch-flow.md)** — a completely different shape:
   submit many prompts now, the real work happens independently in the
   background, poll or check back later. No single request/response pair
   to point at.
5. **[What the gateway can capture](05-what-gateway-can-capture.md)** — a
   reference of every field the recorder actually stores, table by table,
   with which mode populates it and when.

## The one-sentence mental model

The orchestrator never talks to Bedrock. It builds a request in Bedrock's
own shape (`messages`, `toolConfig`, `inferenceConfig`), POSTs it to the
gateway, and the gateway is the only thing in the system holding AWS
credentials — it injects the model ID, calls Bedrock, and returns
whatever Bedrock said. Three different ways to open that conversation
(`/v1/converse`, `/v1/converse-stream`, `/v1/batch`) all funnel through
this same chokepoint, which is what makes it possible to capture
everything in one place regardless of which shape the call took.
