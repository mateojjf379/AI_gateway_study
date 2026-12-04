"""
AI Gateway: the one place every prompt and every model response passes
through on its way to/from Bedrock. This is one of the two checkpoints this
project exists to make visible, so it's deliberately a thin pass-through
rather than a feature-rich product — every request and response gets logged
in full, with a trace_id so one conversation's hops can be followed across
services.

Owns the AWS credentials; the orchestrator never talks to Bedrock directly,
only to this gateway over plain HTTP.
"""
import asyncio
import json
import logging
import os
import secrets
import sys
import time
import uuid
from datetime import datetime, timezone

import boto3
from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse

import recorder

logging.basicConfig(level=logging.INFO, stream=sys.stdout, format="%(message)s")
log = logging.getLogger("gateway")

app = FastAPI(title="AI Gateway")
bedrock = boto3.client("bedrock-runtime", region_name=os.environ.get("AWS_REGION", "us-east-1"))
MODEL_ID = os.environ.get("BEDROCK_MODEL_ID", "anthropic.claude-3-5-sonnet-20241022-v2:0")

recorder.init_db()


def require_agent(authorization: str | None = Header(default=None)) -> dict:
    """
    FastAPI dependency: every data-plane endpoint requires a valid
    `Authorization: Bearer <key>` header. The key itself — not anything the
    caller merely claims — is what tells the gateway which agent this is,
    even when several agents share one orchestrator process and each
    presents a different key.

    Registration (/v1/agents/register) is deliberately left open in this
    project — a real deployment would gate it behind its own admin
    credential, not let anyone mint themselves a new agent identity.
    """
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing or malformed Authorization header")
    raw_key = authorization.removeprefix("Bearer ").strip()
    agent = recorder.get_agent_by_key_hash(recorder.hash_api_key(raw_key))
    if not agent:
        raise HTTPException(status_code=401, detail="Invalid or revoked API key")
    return agent


def log_event(event: str, trace_id: str, **fields):
    log.info(json.dumps({
        "ts": datetime.now(timezone.utc).isoformat(),
        "component": "gateway",
        "trace_id": trace_id,
        "event": event,
        **fields,
    }))


def build_kwargs(body: dict) -> dict:
    kwargs = {"modelId": MODEL_ID, "messages": body["messages"]}
    if "system" in body:
        kwargs["system"] = body["system"]
    if "toolConfig" in body:
        kwargs["toolConfig"] = body["toolConfig"]
    if "inferenceConfig" in body:
        kwargs["inferenceConfig"] = body["inferenceConfig"]
    return kwargs


@app.post("/v1/agents/register")
async def register_agent(request: Request):
    body = await request.json()
    name = body["name"]
    agent_id = str(uuid.uuid4())[:12]
    raw_key = secrets.token_urlsafe(32)
    ts = datetime.now(timezone.utc).isoformat()
    recorder.create_agent(agent_id, name, recorder.hash_api_key(raw_key), ts)
    log_event("agent_registered", agent_id, name=name)
    # api_key is returned exactly once, here — only its hash is ever stored.
    return JSONResponse(content={"agent_id": agent_id, "name": name, "api_key": raw_key})


@app.post("/v1/converse")
async def converse(request: Request, x_trace_id: str | None = Header(default=None),
                    agent: dict = Depends(require_agent)):
    trace_id = x_trace_id or str(uuid.uuid4())
    body = await request.json()

    log_event("inbound_request", trace_id, model=MODEL_ID, request=body,
              agent_id=agent["agent_id"], agent_name=agent["name"])

    kwargs = build_kwargs(body)

    ts = datetime.now(timezone.utc).isoformat()
    t0 = time.time()
    try:
        response = bedrock.converse(**kwargs)
        duration_ms = round((time.time() - t0) * 1000)
        # botocore returns some non-JSON-serializable metadata; strip it
        response.pop("ResponseMetadata", None)
        log_event("model_response", trace_id, stop_reason=response.get("stopReason"),
                   duration_ms=duration_ms, response=response)
        usage = response.get("usage", {})
        recorder.record_call(
            trace_id=trace_id, ts=ts, model_id=MODEL_ID, request=body, response=response,
            stop_reason=response.get("stopReason"), input_tokens=usage.get("inputTokens"),
            output_tokens=usage.get("outputTokens"), duration_ms=duration_ms,
            agent_id=agent["agent_id"],
        )
        return JSONResponse(content=response, headers={"X-Trace-Id": trace_id})
    except Exception as e:
        duration_ms = round((time.time() - t0) * 1000)
        log_event("model_error", trace_id, error=str(e), duration_ms=duration_ms)
        recorder.record_call(
            trace_id=trace_id, ts=ts, model_id=MODEL_ID, request=body,
            duration_ms=duration_ms, error=str(e), agent_id=agent["agent_id"],
        )
        return JSONResponse(status_code=502, content={"error": str(e)}, headers={"X-Trace-Id": trace_id})


@app.post("/v1/converse-stream")
async def converse_stream_endpoint(request: Request, x_trace_id: str | None = Header(default=None),
                                    agent: dict = Depends(require_agent)):
    trace_id = x_trace_id or str(uuid.uuid4())
    body = await request.json()
    agent_id = agent["agent_id"]
    log_event("inbound_request", trace_id, model=MODEL_ID, request=body, mode="stream",
              agent_id=agent_id, agent_name=agent["name"])

    kwargs = build_kwargs(body)

    def event_generator():
        """
        Plain (sync) generator — Starlette auto-detects this isn't an async
        iterable and runs it in a threadpool, so the blocking boto3 stream
        read doesn't stall the event loop. Every raw event is both recorded
        to the chunks table AND yielded immediately as an NDJSON line, so
        the caller sees it live while we're still accumulating state to
        reconstruct one consolidated row for the calls table once the
        stream ends.
        """
        ts_submit = datetime.now(timezone.utc).isoformat()
        t0 = time.time()
        ttft_ms = None
        content_blocks: dict[int, dict] = {}
        stop_reason = None
        usage: dict = {}
        metrics: dict = {}
        chunk_idx = 0

        try:
            stream_resp = bedrock.converse_stream(**kwargs)
            for event in stream_resp["stream"]:
                if ttft_ms is None:
                    ttft_ms = round((time.time() - t0) * 1000)

                recorder.record_chunk(trace_id, chunk_idx, datetime.now(timezone.utc).isoformat(), event)
                chunk_idx += 1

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
                    metrics = event["metadata"].get("metrics", {})

                yield json.dumps(event, default=str).encode() + b"\n"

            # Stream exhausted — reconstruct the same shape converse() returns,
            # so downstream code (and anyone reading the calls table) doesn't
            # need to care whether a given row came from sync or streaming.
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

            reconstructed = {
                "output": {"message": {"role": "assistant", "content": content}},
                "stopReason": stop_reason,
                "usage": usage,
                "metrics": metrics,
            }
            duration_ms = round((time.time() - t0) * 1000)
            log_event("model_response", trace_id, stop_reason=stop_reason, duration_ms=duration_ms,
                      ttft_ms=ttft_ms, response=reconstructed)
            recorder.record_call(
                trace_id=trace_id, ts=ts_submit, model_id=MODEL_ID, request=body, response=reconstructed,
                stop_reason=stop_reason, input_tokens=usage.get("inputTokens"),
                output_tokens=usage.get("outputTokens"), duration_ms=duration_ms,
                ttft_ms=ttft_ms, mode="stream", agent_id=agent_id,
            )
        except Exception as e:
            duration_ms = round((time.time() - t0) * 1000)
            log_event("model_error", trace_id, error=str(e), duration_ms=duration_ms, mode="stream")
            recorder.record_call(
                trace_id=trace_id, ts=ts_submit, model_id=MODEL_ID, request=body,
                duration_ms=duration_ms, error=str(e), mode="stream", agent_id=agent_id,
            )
            yield json.dumps({"error": str(e)}).encode() + b"\n"

    return StreamingResponse(event_generator(), media_type="application/x-ndjson",
                              headers={"X-Trace-Id": trace_id})


# Real Anthropic/Bedrock batch jobs take minutes to hours and need S3
# input/output buckets wired up — too slow and too much infrastructure to
# iterate against for a learning exercise. This simulates the same
# submit-now/poll-later shape with a synthetic per-item delay standing in
# for "batch processing takes a while", but every item still gets a real
# Bedrock response — only the *timing* is faked, not the data.
BATCH_ITEM_DELAY_SECONDS = 2
_background_batch_tasks: set[asyncio.Task] = set()


async def _process_batch(batch_id: str, prompts: list[str]):
    for idx, prompt in enumerate(prompts):
        await asyncio.sleep(BATCH_ITEM_DELAY_SECONDS)
        try:
            # bedrock.converse() is blocking (boto3 isn't async-native) —
            # offloaded to a thread so it doesn't stall the event loop
            # while someone's polling GET /v1/batch/{batch_id} mid-run.
            response = await asyncio.to_thread(
                bedrock.converse,
                modelId=MODEL_ID,
                messages=[{"role": "user", "content": [{"text": prompt}]}],
                inferenceConfig={"maxTokens": 300},
            )
            text = "".join(
                block.get("text", "") for block in response["output"]["message"]["content"] if "text" in block
            )
            recorder.update_batch_item(batch_id, idx, "completed", text)
            log_event("batch_item_completed", batch_id, item_index=idx)
        except Exception as e:
            recorder.update_batch_item(batch_id, idx, "failed", str(e))
            log_event("batch_item_failed", batch_id, item_index=idx, error=str(e))

    recorder.complete_batch(batch_id)
    log_event("batch_completed", batch_id, item_count=len(prompts))


@app.post("/v1/batch")
async def submit_batch(request: Request, agent: dict = Depends(require_agent)):
    body = await request.json()
    prompts = body["prompts"]
    batch_id = str(uuid.uuid4())
    ts = datetime.now(timezone.utc).isoformat()

    recorder.create_batch(batch_id, ts, prompts, agent_id=agent["agent_id"])
    log_event("batch_submitted", batch_id, item_count=len(prompts), agent_id=agent["agent_id"])

    task = asyncio.create_task(_process_batch(batch_id, prompts))
    _background_batch_tasks.add(task)
    task.add_done_callback(_background_batch_tasks.discard)

    return JSONResponse(content={"batch_id": batch_id, "status": "processing", "item_count": len(prompts)})


@app.get("/v1/batch/{batch_id}")
async def get_batch_status(batch_id: str, agent: dict = Depends(require_agent)):
    batch = recorder.get_batch(batch_id)
    if not batch:
        return JSONResponse(status_code=404, content={"error": f"unknown batch_id: {batch_id}"})
    return JSONResponse(content=batch)


# A single Bedrock turn that's too slow (heavy reasoning, huge context, a
# throttled/overloaded model) is a different problem from an MCP tool
# being slow: here, Bedrock itself is the thing taking a while, and
# there's no tool call hiding the delay — the delay *is* the model call.
# Same submit-now/poll-later shape as batch, just for one call instead of
# many, and — unlike batch — this path supports toolConfig, since a single
# turn going async still needs to be able to request tools normally.
# ASYNC_CALL_DELAY_SECONDS is purely so the "still processing" state is
# observable in a demo where Bedrock itself usually answers in under a
# second; the Bedrock call and its response are completely real.
ASYNC_CALL_DELAY_SECONDS = 5
_background_async_calls: set[asyncio.Task] = set()


async def _process_async_call(call_id: int, trace_id: str, kwargs: dict):
    await asyncio.sleep(ASYNC_CALL_DELAY_SECONDS)
    t0 = time.time()
    try:
        response = await asyncio.to_thread(bedrock.converse, **kwargs)
        duration_ms = round((time.time() - t0) * 1000)
        response.pop("ResponseMetadata", None)
        log_event("model_response", trace_id, stop_reason=response.get("stopReason"),
                  duration_ms=duration_ms, response=response, mode="async")
        usage = response.get("usage", {})
        recorder.complete_async_call(
            call_id, response=response, stop_reason=response.get("stopReason"),
            input_tokens=usage.get("inputTokens"), output_tokens=usage.get("outputTokens"),
            duration_ms=duration_ms,
        )
    except Exception as e:
        duration_ms = round((time.time() - t0) * 1000)
        log_event("model_error", trace_id, error=str(e), duration_ms=duration_ms, mode="async")
        recorder.complete_async_call(call_id, error=str(e), duration_ms=duration_ms)


@app.post("/v1/converse-async")
async def submit_async_call(request: Request, x_trace_id: str | None = Header(default=None),
                             agent: dict = Depends(require_agent)):
    trace_id = x_trace_id or str(uuid.uuid4())
    body = await request.json()
    ts = datetime.now(timezone.utc).isoformat()
    log_event("inbound_request", trace_id, model=MODEL_ID, request=body, mode="async",
              agent_id=agent["agent_id"], agent_name=agent["name"])

    kwargs = build_kwargs(body)
    call_id = recorder.create_async_call(trace_id, ts, MODEL_ID, body, agent_id=agent["agent_id"])
    log_event("async_bedrock_submitted", trace_id, request_id=call_id, agent_id=agent["agent_id"])

    task = asyncio.create_task(_process_async_call(call_id, trace_id, kwargs))
    _background_async_calls.add(task)
    task.add_done_callback(_background_async_calls.discard)

    return JSONResponse(content={"request_id": call_id, "status": "processing"},
                         headers={"X-Trace-Id": trace_id})


@app.get("/v1/converse-async/{request_id}")
async def get_async_call_status(request_id: int, agent: dict = Depends(require_agent)):
    call = recorder.get_async_call(request_id)
    if not call:
        return JSONResponse(status_code=404, content={"error": f"unknown request_id: {request_id}"})
    return JSONResponse(content=call)


@app.get("/health")
async def health():
    return {"status": "ok", "model_id": MODEL_ID}
