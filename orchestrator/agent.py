"""
Orchestrator: the agent loop. Takes a user prompt, calls the gateway (never
Bedrock directly), inspects the model's response, and if it asked for a
tool, calls the MCP server over Streamable HTTP and feeds the result back —
looping until the model gives a final answer.

The orchestrator<->MCP server call is the second checkpoint this project
exists to make visible: a real network hop, logged in full on both sides.
"""
import asyncio
import json
import logging
import os
import sys
import uuid
from datetime import datetime, timezone

import httpx
from fastapi import FastAPI
from fastapi.responses import StreamingResponse
from mcp import ClientSession, types
from mcp.client.streamable_http import streamable_http_client
from pydantic import BaseModel

logging.basicConfig(level=logging.INFO, stream=sys.stdout, format="%(message)s")
log = logging.getLogger("orchestrator")

app = FastAPI(title="Orchestrator")

GATEWAY_URL = os.environ.get("GATEWAY_URL", "http://gateway:8080")
MCP_URL = os.environ.get("MCP_URL", "http://mcp_server:8000/mcp")
MAX_TURNS = int(os.environ.get("MAX_TURNS", 6))

# get_scan_status exists for the orchestrator to poll directly — Bedrock
# never sees it as a callable tool. The model only ever sees
# start_integrity_scan and eventually a toolResult; the polling dance in
# between is invisible to it, entirely an orchestrator-side concern.
#
# Two separate async flows live in this file, deliberately not sharing
# code: MCP_TASK_* polls the MCP server when a *tool* is slow (the model
# asked for a tool, Bedrock answered instantly, the tool itself takes a
# while). BEDROCK_ASYNC_* polls the gateway when Bedrock's *own inference
# turn* is slow — a different checkpoint, a different reason to wait.
INTERNAL_ONLY_TOOLS = {"get_scan_status"}
MCP_TASK_POLL_INTERVAL_SECONDS = 2
MCP_TASK_MAX_POLL_ATTEMPTS = 10
BEDROCK_ASYNC_POLL_INTERVAL_SECONDS = 1
BEDROCK_ASYNC_MAX_POLL_ATTEMPTS = 15

# Four registered agents share this one orchestrator process. Each has its
# own key (see gateway's POST /v1/agents/register) and its own allowed
# tool subset — the gateway tells them apart by which key is presented on
# each call, not by anything the orchestrator says about itself. Three
# specialized flows below are deliberately restricted to prove this: the
# dice agent genuinely cannot reach get_s3_bucket_info, etc., regardless of
# what the model might otherwise want to call.
AGENTS = {
    "general": {
        "api_key": os.environ.get("GENERAL_AGENT_API_KEY", ""),
        "allowed_tools": None,  # None = no restriction beyond INTERNAL_ONLY_TOOLS
    },
    "dice": {
        "api_key": os.environ.get("DICE_AGENT_API_KEY", ""),
        "allowed_tools": {"roll_dice"},
    },
    "time-currency": {
        "api_key": os.environ.get("TIME_CURRENCY_AGENT_API_KEY", ""),
        "allowed_tools": {"get_time", "convert_currency"},
    },
    "storage-ops": {
        "api_key": os.environ.get("STORAGE_OPS_AGENT_API_KEY", ""),
        "allowed_tools": {"get_s3_bucket_info", "start_integrity_scan"},
    },
}


def log_event(event: str, trace_id: str, **fields):
    log.info(json.dumps({
        "ts": datetime.now(timezone.utc).isoformat(),
        "component": "orchestrator",
        "trace_id": trace_id,
        "event": event,
        **fields,
    }))


async def discover_tools(trace_id: str, allowed_tools: set[str] | None = None) -> tuple[list[dict], ClientSession]:
    """
    Returns Bedrock-shaped toolConfig tools list by asking the MCP server
    what it offers. allowed_tools further restricts this per-agent — e.g.
    the dice agent's key never results in get_s3_bucket_info even being
    offered to Bedrock as a callable tool, regardless of what the prompt
    asks for.
    """
    async with streamable_http_client(MCP_URL) as (read_stream, write_stream):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()
            log_event("mcp_request", trace_id, op="list_tools")
            result = await session.list_tools()
            exposed = [t for t in result.tools if t.name not in INTERNAL_ONLY_TOOLS]
            if allowed_tools is not None:
                exposed = [t for t in exposed if t.name in allowed_tools]
            tools = [
                {
                    "toolSpec": {
                        "name": t.name,
                        "description": t.description or "",
                        "inputSchema": {"json": t.input_schema},
                    }
                }
                for t in exposed
            ]
            log_event("mcp_response", trace_id, op="list_tools", tools=[t.name for t in exposed],
                      internal_only=sorted(INTERNAL_ONLY_TOOLS & {t.name for t in result.tools}))
            return tools


async def call_mcp_tool(trace_id: str, name: str, arguments: dict) -> dict:
    log_event("mcp_request", trace_id, op="call_tool", tool=name, arguments=arguments)
    async with streamable_http_client(MCP_URL) as (read_stream, write_stream):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()
            result = await session.call_tool(name, arguments)
            if result.structured_content is not None:
                parsed = result.structured_content
            else:
                texts = [c.text for c in result.content if isinstance(c, types.TextContent)]
                raw = "\n".join(texts)
                try:
                    parsed = json.loads(raw)
                except (json.JSONDecodeError, ValueError):
                    parsed = raw
            log_event("mcp_response", trace_id, op="call_tool", tool=name, is_error=result.is_error, result=parsed)
            return parsed


async def call_mcp_tool_with_polling(trace_id: str, name: str, arguments: dict) -> dict:
    """
    Calls a tool, then — if the result looks like an async task handle
    ({"task_id": ..., "status": "working"}) — polls get_scan_status until
    it's done, and returns the *final* result instead. Bedrock only ever
    sees one toolUse and one toolResult either way; everything in between
    happens here, invisibly to the model.
    """
    result = await call_mcp_tool(trace_id, name, arguments)

    if isinstance(result, dict) and result.get("status") == "working" and "task_id" in result:
        task_id = result["task_id"]
        log_event("async_task_poll_start", trace_id, tool=name, task_id=task_id)
        for attempt in range(1, MCP_TASK_MAX_POLL_ATTEMPTS + 1):
            await asyncio.sleep(MCP_TASK_POLL_INTERVAL_SECONDS)
            poll_result = await call_mcp_tool(trace_id, "get_scan_status", {"task_id": task_id})
            log_event("async_task_poll", trace_id, tool=name, task_id=task_id,
                      attempt=attempt, status=poll_result.get("status"))
            if poll_result.get("status") in ("completed", "failed"):
                return poll_result.get("result") or poll_result
        log_event("async_task_poll_timeout", trace_id, tool=name, task_id=task_id)
        return {"error": "polling timed out waiting for task to complete", "task_id": task_id}

    return result


async def call_gateway(trace_id: str, messages: list, tool_config: list[dict], api_key: str) -> dict:
    body = {
        "messages": messages,
        "toolConfig": {"tools": tool_config} if tool_config else None,
        "inferenceConfig": {"maxTokens": 1024, "temperature": 0.3},
    }
    body = {k: v for k, v in body.items() if v is not None}
    log_event("gateway_request", trace_id, body=body)
    headers = {"X-Trace-Id": trace_id, "Authorization": f"Bearer {api_key}"}
    async with httpx.AsyncClient(timeout=60.0) as client:
        resp = await client.post(f"{GATEWAY_URL}/v1/converse", json=body, headers=headers)
        resp.raise_for_status()
        data = resp.json()
        log_event("gateway_response", trace_id, stop_reason=data.get("stopReason"))
        return data


async def call_gateway_async(trace_id: str, messages: list, tool_config: list[dict], api_key: str) -> dict:
    """
    The Bedrock-side async flow: submit one turn to /v1/converse-async,
    get a request_id back immediately, poll /v1/converse-async/{id} until
    the gateway's own background call to Bedrock finishes. Unlike
    call_mcp_tool_with_polling, there's no "model never sees this" trick
    here — this polling *is* how the orchestrator gets its answer for the
    turn; it's just polling the gateway instead of calling it once and
    blocking on the HTTP response.
    """
    body = {
        "messages": messages,
        "toolConfig": {"tools": tool_config} if tool_config else None,
        "inferenceConfig": {"maxTokens": 1024, "temperature": 0.3},
    }
    body = {k: v for k, v in body.items() if v is not None}
    log_event("gateway_request", trace_id, body=body, mode="async")
    headers = {"X-Trace-Id": trace_id, "Authorization": f"Bearer {api_key}"}

    async with httpx.AsyncClient(timeout=30.0) as client:
        resp = await client.post(f"{GATEWAY_URL}/v1/converse-async", json=body, headers=headers)
        resp.raise_for_status()
        request_id = resp.json()["request_id"]
        log_event("async_bedrock_submit", trace_id, request_id=request_id)

        for attempt in range(1, BEDROCK_ASYNC_MAX_POLL_ATTEMPTS + 1):
            await asyncio.sleep(BEDROCK_ASYNC_POLL_INTERVAL_SECONDS)
            poll_resp = await client.get(f"{GATEWAY_URL}/v1/converse-async/{request_id}", headers=headers)
            poll_resp.raise_for_status()
            status_data = poll_resp.json()
            log_event("async_bedrock_poll", trace_id, request_id=request_id,
                      attempt=attempt, status=status_data["status"])
            if status_data["status"] == "completed":
                log_event("gateway_response", trace_id, stop_reason=status_data.get("stop_reason"), mode="async")
                return status_data["response"]
            if status_data["status"] == "failed":
                raise RuntimeError(f"Bedrock call failed: {status_data.get('error')}")

        raise TimeoutError(f"polling timed out waiting for request_id {request_id}")


async def run_conversation_async(prompt: str, api_key: str, allowed_tools: set[str] | None = None) -> dict:
    trace_id = str(uuid.uuid4())
    log_event("conversation_start", trace_id, prompt=prompt, mode="async")

    tool_config = await discover_tools(trace_id, allowed_tools)
    messages = [{"role": "user", "content": [{"text": prompt}]}]

    for turn in range(MAX_TURNS):
        response = await call_gateway_async(trace_id, messages, tool_config, api_key)
        assistant_message = response["output"]["message"]
        messages.append(assistant_message)
        stop_reason = response.get("stopReason")

        if stop_reason != "tool_use":
            final_text = "".join(
                block.get("text", "") for block in assistant_message["content"] if "text" in block
            )
            log_event("conversation_end", trace_id, turns=turn + 1, final_text=final_text, mode="async")
            return {"trace_id": trace_id, "turns": turn + 1, "answer": final_text}

        tool_results_content = []
        for block in assistant_message["content"]:
            if "toolUse" not in block:
                continue
            tool_use = block["toolUse"]
            result = await call_mcp_tool_with_polling(trace_id, tool_use["name"], tool_use.get("input", {}))
            tool_results_content.append({
                "toolResult": {
                    "toolUseId": tool_use["toolUseId"],
                    "content": [{"json": result}] if isinstance(result, dict) else [{"text": str(result)}],
                }
            })
        messages.append({"role": "user", "content": tool_results_content})

    log_event("conversation_end", trace_id, turns=MAX_TURNS, final_text=None, mode="async", note="max turns reached")
    return {"trace_id": trace_id, "turns": MAX_TURNS, "answer": None, "note": "max turns reached"}


async def run_conversation(prompt: str, api_key: str, allowed_tools: set[str] | None = None) -> dict:
    trace_id = str(uuid.uuid4())
    log_event("conversation_start", trace_id, prompt=prompt)

    tool_config = await discover_tools(trace_id, allowed_tools)
    messages = [{"role": "user", "content": [{"text": prompt}]}]

    for turn in range(MAX_TURNS):
        response = await call_gateway(trace_id, messages, tool_config, api_key)
        assistant_message = response["output"]["message"]
        messages.append(assistant_message)
        stop_reason = response.get("stopReason")

        if stop_reason != "tool_use":
            final_text = "".join(
                block.get("text", "") for block in assistant_message["content"] if "text" in block
            )
            log_event("conversation_end", trace_id, turns=turn + 1, final_text=final_text)
            return {"trace_id": trace_id, "turns": turn + 1, "answer": final_text}

        tool_results_content = []
        for block in assistant_message["content"]:
            if "toolUse" not in block:
                continue
            tool_use = block["toolUse"]
            result = await call_mcp_tool_with_polling(trace_id, tool_use["name"], tool_use.get("input", {}))
            tool_results_content.append({
                "toolResult": {
                    "toolUseId": tool_use["toolUseId"],
                    "content": [{"json": result}] if isinstance(result, dict) else [{"text": str(result)}],
                }
            })
        messages.append({"role": "user", "content": tool_results_content})

    log_event("conversation_end", trace_id, turns=MAX_TURNS, final_text=None, note="max turns reached")
    return {"trace_id": trace_id, "turns": MAX_TURNS, "answer": None, "note": "max turns reached"}


async def call_gateway_stream(trace_id: str, messages: list, tool_config: list[dict], api_key: str):
    """
    Opens one streamed turn against the gateway. Forwards every raw event
    onward as it arrives (yielded as ("raw", event)) while accumulating the
    same content-block reconstruction the gateway does internally — the
    orchestrator needs its own reconstructed view to decide whether this
    turn ended in a tool call. Yields exactly one ("final", {...}) at the
    end with the assembled assistant message + stop_reason.
    """
    body = {
        "messages": messages,
        "toolConfig": {"tools": tool_config} if tool_config else None,
        "inferenceConfig": {"maxTokens": 1024, "temperature": 0.3},
    }
    body = {k: v for k, v in body.items() if v is not None}
    log_event("gateway_request", trace_id, body=body, mode="stream")

    content_blocks: dict[int, dict] = {}
    stop_reason = None
    usage: dict = {}

    async with httpx.AsyncClient(timeout=60.0) as client:
        async with client.stream(
            "POST", f"{GATEWAY_URL}/v1/converse-stream", json=body,
            headers={"X-Trace-Id": trace_id, "Authorization": f"Bearer {api_key}"},
        ) as resp:
            async for line in resp.aiter_lines():
                if not line:
                    continue
                event = json.loads(line)
                yield ("raw", event)

                if "contentBlockStart" in event:
                    idx = event["contentBlockStart"]["contentBlockIndex"]
                    start = event["contentBlockStart"]["start"]
                    if "toolUse" in start:
                        content_blocks[idx] = {
                            "type": "toolUse",
                            "toolUseId": start["toolUse"]["toolUseId"],
                            "name": start["toolUse"]["name"],
                            "input_parts": [],
                        }
                elif "contentBlockDelta" in event:
                    idx = event["contentBlockDelta"]["contentBlockIndex"]
                    delta = event["contentBlockDelta"]["delta"]
                    if "text" in delta:
                        block = content_blocks.setdefault(idx, {"type": "text", "text": ""})
                        block["text"] += delta["text"]
                    elif "toolUse" in delta:
                        content_blocks[idx]["input_parts"].append(delta["toolUse"].get("input", ""))
                elif "messageStop" in event:
                    stop_reason = event["messageStop"].get("stopReason")
                elif "metadata" in event:
                    usage = event["metadata"].get("usage", {})

    content = []
    for idx in sorted(content_blocks.keys()):
        block = content_blocks[idx]
        if block["type"] == "text":
            content.append({"text": block["text"]})
        else:
            raw_input = "".join(block["input_parts"]) or "{}"
            try:
                parsed_input = json.loads(raw_input)
            except json.JSONDecodeError:
                parsed_input = {}
            content.append({"toolUse": {
                "toolUseId": block["toolUseId"], "name": block["name"], "input": parsed_input,
            }})

    log_event("gateway_response", trace_id, stop_reason=stop_reason, mode="stream", usage=usage)
    yield ("final", {"message": {"role": "assistant", "content": content}, "stop_reason": stop_reason})


async def run_conversation_stream(prompt: str, api_key: str, allowed_tools: set[str] | None = None):
    trace_id = str(uuid.uuid4())
    log_event("conversation_start", trace_id, prompt=prompt, mode="stream")
    yield json.dumps({"event": "conversation_start", "trace_id": trace_id}).encode() + b"\n"

    tool_config = await discover_tools(trace_id, allowed_tools)
    messages = [{"role": "user", "content": [{"text": prompt}]}]

    for turn in range(MAX_TURNS):
        assistant_message = None
        stop_reason = None
        async for kind, payload in call_gateway_stream(trace_id, messages, tool_config, api_key):
            if kind == "raw":
                yield json.dumps({"event": "model_chunk", "turn": turn, "data": payload}).encode() + b"\n"
            else:
                assistant_message = payload["message"]
                stop_reason = payload["stop_reason"]

        messages.append(assistant_message)

        if stop_reason != "tool_use":
            final_text = "".join(
                block.get("text", "") for block in assistant_message["content"] if "text" in block
            )
            log_event("conversation_end", trace_id, turns=turn + 1, final_text=final_text, mode="stream")
            yield json.dumps({"event": "conversation_end", "turns": turn + 1, "answer": final_text}).encode() + b"\n"
            return

        tool_results_content = []
        for block in assistant_message["content"]:
            if "toolUse" not in block:
                continue
            tool_use = block["toolUse"]
            yield json.dumps({
                "event": "tool_call_start", "tool": tool_use["name"], "input": tool_use.get("input", {}),
            }).encode() + b"\n"
            result = await call_mcp_tool_with_polling(trace_id, tool_use["name"], tool_use.get("input", {}))
            yield json.dumps({"event": "tool_call_end", "tool": tool_use["name"], "result": result}).encode() + b"\n"
            tool_results_content.append({
                "toolResult": {
                    "toolUseId": tool_use["toolUseId"],
                    "content": [{"json": result}] if isinstance(result, dict) else [{"text": str(result)}],
                }
            })
        messages.append({"role": "user", "content": tool_results_content})

    log_event("conversation_end", trace_id, turns=MAX_TURNS, final_text=None, mode="stream", note="max turns reached")
    yield json.dumps({
        "event": "conversation_end", "turns": MAX_TURNS, "answer": None, "note": "max turns reached",
    }).encode() + b"\n"


class ChatRequest(BaseModel):
    prompt: str


@app.post("/chat")
async def chat(req: ChatRequest):
    return await run_conversation(req.prompt, AGENTS["general"]["api_key"], AGENTS["general"]["allowed_tools"])


@app.post("/chat/stream")
async def chat_stream(req: ChatRequest):
    return StreamingResponse(
        run_conversation_stream(req.prompt, AGENTS["general"]["api_key"], AGENTS["general"]["allowed_tools"]),
        media_type="application/x-ndjson",
    )


@app.post("/chat/async")
async def chat_async(req: ChatRequest):
    return await run_conversation_async(req.prompt, AGENTS["general"]["api_key"], AGENTS["general"]["allowed_tools"])


# Three specialized agents sharing this one orchestrator process — each
# uses its own registered key and its own restricted tool subset (see the
# AGENTS dict above). The gateway attributes every call correctly purely
# from which key arrives with it, not from anything these routes say.
@app.post("/agents/dice/chat")
async def chat_dice(req: ChatRequest):
    agent = AGENTS["dice"]
    return await run_conversation(req.prompt, agent["api_key"], agent["allowed_tools"])


@app.post("/agents/time-currency/chat")
async def chat_time_currency(req: ChatRequest):
    agent = AGENTS["time-currency"]
    return await run_conversation(req.prompt, agent["api_key"], agent["allowed_tools"])


@app.post("/agents/storage-ops/chat")
async def chat_storage_ops(req: ChatRequest):
    agent = AGENTS["storage-ops"]
    return await run_conversation(req.prompt, agent["api_key"], agent["allowed_tools"])


@app.get("/health")
async def health():
    return {"status": "ok"}
