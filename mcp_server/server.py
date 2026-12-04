"""
MCP server exposing demo tools over Streamable HTTP, so the orchestrator
talks to it over a real network boundary (not an in-process function call)
— that network hop is one of the two points this whole project exists to
make visible.

Tools are deliberately varied in argument shape (plain string, enum-style
Literal, constrained integer, float, boolean) so Bedrock's tool-calling and
the gateway's capture both get exercised against more than one JSON Schema
shape, not just "a single required string."

get_time              location (string) + fmt (enum) -> a real different
                       timezone and output format depending on the args,
                       not a fixed stub.
convert_currency       amount (float) + two currency codes (string) over a
                       small synthetic rate table — no external API, fully
                       deterministic.
roll_dice              sides/count (constrained integers, min/max in the
                       schema) — pure synthetic, no dependencies.
get_s3_bucket_info     real data: looks up live size/object count for an S3
                       bucket via CloudWatch. include_all_storage_classes
                       (boolean) actually changes which CloudWatch metrics
                       get summed, not just a cosmetic flag.
start_integrity_scan / get_scan_status   a synthetic async tool pair,
                       modeled on nas_scripts' checksum_integrity.sh
                       --verify. start_integrity_scan returns immediately
                       with a task_id while the (simulated) slow work runs
                       in the background; get_scan_status is polled until
                       it's done. This is a lightweight stand-in for MCP's
                       real task extension (SEP-2663 / fastmcp-tasks),
                       which needs a whole separate job-queue-backed
                       package we deliberately didn't pull in — same
                       two-phase pending->completed shape, none of the
                       infrastructure.
"""
import asyncio
import json
import logging
import os
import random
import sys
import time
import uuid
from datetime import datetime, timezone
from typing import Annotated, Literal
from zoneinfo import ZoneInfo

import boto3
from mcp.server.mcpserver import MCPServer
from pydantic import Field

import recorder

logging.basicConfig(level=logging.INFO, stream=sys.stdout, format="%(message)s")
log = logging.getLogger("mcp_server")

mcp = MCPServer("demo-tools")

# asyncio.create_task() doesn't keep its own task alive — without a
# reference held somewhere, the task can be garbage-collected mid-flight.
# This set is that reference; each task removes itself on completion.
_background_tasks: set[asyncio.Task] = set()

# A handful of named locations mapped to real IANA timezones — enough
# variety to prove `location` actually changes the result, not an
# exhaustive gazetteer.
LOCATION_TIMEZONES = {
    "new york": "America/New_York",
    "los angeles": "America/Los_Angeles",
    "london": "Europe/London",
    "paris": "Europe/Paris",
    "tokyo": "Asia/Tokyo",
    "sydney": "Australia/Sydney",
    "utc": "UTC",
}

# Synthetic exchange rates (relative to USD) — fixed, not live, so results
# are deterministic and don't depend on an external API being up.
USD_EXCHANGE_RATES = {
    "USD": 1.0,
    "EUR": 0.92,
    "GBP": 0.79,
    "JPY": 149.50,
    "MXN": 17.05,
    "CAD": 1.36,
}


def log_event(event: str, **fields):
    log.info(json.dumps({"ts": datetime.now(timezone.utc).isoformat(), "component": "mcp_server", "event": event, **fields}))


@mcp.tool()
def get_time(location: str, fmt: Literal["iso", "12h", "24h"] = "iso") -> dict:
    """Get the current time in a named location (e.g. "Tokyo", "New York", "UTC"), formatted as requested."""
    call_id = str(uuid.uuid4())[:8]
    log_event("tool_call_start", tool="get_time", call_id=call_id, args={"location": location, "fmt": fmt})

    tz_name = LOCATION_TIMEZONES.get(location.strip().lower())
    if tz_name is None:
        result = {
            "error": f"unknown location: {location!r}",
            "known_locations": sorted(LOCATION_TIMEZONES.keys()),
        }
    else:
        now = datetime.now(ZoneInfo(tz_name))
        if fmt == "12h":
            time_str = now.strftime("%I:%M:%S %p")
        elif fmt == "24h":
            time_str = now.strftime("%H:%M:%S")
        else:
            time_str = now.isoformat()
        result = {"location": location, "timezone": tz_name, "format": fmt, "time": time_str}

    log_event("tool_call_end", tool="get_time", call_id=call_id, result=result)
    return result


@mcp.tool()
def convert_currency(amount: float, from_currency: str, to_currency: str) -> dict:
    """Convert an amount between currencies using fixed demo exchange rates (not live market rates)."""
    call_id = str(uuid.uuid4())[:8]
    log_event("tool_call_start", tool="convert_currency", call_id=call_id,
              args={"amount": amount, "from_currency": from_currency, "to_currency": to_currency})

    from_code, to_code = from_currency.strip().upper(), to_currency.strip().upper()
    if from_code not in USD_EXCHANGE_RATES or to_code not in USD_EXCHANGE_RATES:
        result = {"error": "unsupported currency code", "supported": sorted(USD_EXCHANGE_RATES.keys())}
    else:
        usd_amount = amount / USD_EXCHANGE_RATES[from_code]
        converted = round(usd_amount * USD_EXCHANGE_RATES[to_code], 2)
        result = {
            "amount": amount, "from_currency": from_code, "to_currency": to_code,
            "converted_amount": converted,
            "rate_used": round(USD_EXCHANGE_RATES[to_code] / USD_EXCHANGE_RATES[from_code], 6),
            "note": "synthetic fixed exchange rates for this demo, not live market rates",
        }

    log_event("tool_call_end", tool="convert_currency", call_id=call_id, result=result)
    return result


@mcp.tool()
def roll_dice(
    sides: Annotated[int, Field(ge=2, le=100)] = 6,
    count: Annotated[int, Field(ge=1, le=20)] = 1,
) -> dict:
    """Roll `count` dice with `sides` sides each and return every roll plus the total."""
    call_id = str(uuid.uuid4())[:8]
    log_event("tool_call_start", tool="roll_dice", call_id=call_id, args={"sides": sides, "count": count})
    rolls = [random.randint(1, sides) for _ in range(count)]
    result = {"sides": sides, "count": count, "rolls": rolls, "total": sum(rolls)}
    log_event("tool_call_end", tool="roll_dice", call_id=call_id, result=result)
    return result


@mcp.tool()
def get_s3_bucket_info(bucket_name: str, include_all_storage_classes: bool = False) -> dict:
    """Look up real, current size (GB) and object count for an S3 bucket using CloudWatch storage metrics. If include_all_storage_classes is false, only Standard storage is summed; if true, every storage class (including Deep Archive) is included."""
    call_id = str(uuid.uuid4())[:8]
    log_event("tool_call_start", tool="get_s3_bucket_info", call_id=call_id,
              args={"bucket_name": bucket_name, "include_all_storage_classes": include_all_storage_classes})
    t0 = time.time()
    try:
        cw = boto3.client("cloudwatch", region_name=os.environ.get("AWS_REGION", "us-east-1"))
        now = datetime.now(timezone.utc)
        start = now.replace(hour=0, minute=0, second=0, microsecond=0)
        start = start.replace(day=max(1, start.day - 4))

        storage_types = (
            ["StandardStorage", "StandardIAStorage", "IntelligentTieringFAStorage",
             "GlacierInstantRetrievalStorage", "GlacierStorage", "DeepArchiveStorage"]
            if include_all_storage_classes else ["StandardStorage"]
        )
        total_bytes = 0.0
        for storage_type in storage_types:
            size_resp = cw.get_metric_statistics(
                Namespace="AWS/S3", MetricName="BucketSizeBytes",
                Dimensions=[{"Name": "BucketName", "Value": bucket_name}, {"Name": "StorageType", "Value": storage_type}],
                StartTime=start, EndTime=now, Period=86400, Statistics=["Average"],
            )
            points = sorted(size_resp["Datapoints"], key=lambda d: d["Timestamp"])
            if points:
                total_bytes += points[-1]["Average"]

        count_resp = cw.get_metric_statistics(
            Namespace="AWS/S3", MetricName="NumberOfObjects",
            Dimensions=[{"Name": "BucketName", "Value": bucket_name}, {"Name": "StorageType", "Value": "AllStorageTypes"}],
            StartTime=start, EndTime=now, Period=86400, Statistics=["Average"],
        )
        count_points = sorted(count_resp["Datapoints"], key=lambda d: d["Timestamp"])
        result = {
            "bucket_name": bucket_name,
            "size_gb": round(total_bytes / 1024**3, 2),
            "object_count": int(count_points[-1]["Average"]) if count_points else None,
            "storage_classes_included": storage_types,
        }
    except Exception as e:
        result = {"error": str(e)}
    log_event("tool_call_end", tool="get_s3_bucket_info", call_id=call_id, result=result, duration_ms=round((time.time() - t0) * 1000))
    return result


async def _run_scan(task_id: str, folder_path: str):
    """The 'slow work' — synthetic, no real file I/O, just a delay to stand in for one."""
    await asyncio.sleep(8)
    result = {
        "folder_path": folder_path,
        "files_scanned": 1240,
        "mismatches": 0,
        "note": "synthetic result for this demo — no real files were read",
    }
    recorder.update_task(task_id, "completed", result)
    log_event("async_task_completed", tool="start_integrity_scan", task_id=task_id, result=result)


@mcp.tool()
async def start_integrity_scan(folder_path: str) -> dict:
    """Start a long-running integrity scan of a folder. Returns immediately with a task_id — poll get_scan_status with it to see when the scan finishes."""
    task_id = str(uuid.uuid4())[:8]
    log_event("tool_call_start", tool="start_integrity_scan", call_id=task_id, args={"folder_path": folder_path})
    recorder.create_task(task_id, "start_integrity_scan", {"folder_path": folder_path})

    task = asyncio.create_task(_run_scan(task_id, folder_path))
    _background_tasks.add(task)
    task.add_done_callback(_background_tasks.discard)

    result = {"task_id": task_id, "status": "working"}
    log_event("tool_call_end", tool="start_integrity_scan", call_id=task_id, result=result)
    return result


@mcp.tool()
def get_scan_status(task_id: str) -> dict:
    """Check the status of a previously started integrity scan. Status is 'working' or 'completed'."""
    call_id = str(uuid.uuid4())[:8]
    log_event("tool_call_start", tool="get_scan_status", call_id=call_id, args={"task_id": task_id})
    task = recorder.get_task(task_id)
    result = task if task else {"error": f"unknown task_id: {task_id}"}
    log_event("tool_call_end", tool="get_scan_status", call_id=call_id, result=result)
    return result


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    recorder.init_db()
    log_event("server_start", port=port)
    mcp.run(transport="streamable-http", host="0.0.0.0", port=port, stateless_http=True)
