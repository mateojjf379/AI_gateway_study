"""
MCP server exposing two demo tools over Streamable HTTP, so the orchestrator
talks to it over a real network boundary (not an in-process function call) —
that network hop is one of the two points this whole project exists to make
visible.

get_time        trivial, no dependencies — good for a first smoke test.
get_s3_bucket_info   real data: looks up live size/object count for an S3
                 bucket via CloudWatch, the same metric used in nas_scripts'
                 cost watcher. Needs AWS credentials mounted into the
                 container (see docker-compose.yml).
start_integrity_scan / get_scan_status   a synthetic async tool pair,
                 modeled on nas_scripts' checksum_integrity.sh --verify.
                 start_integrity_scan returns immediately with a task_id
                 while the (simulated) slow work runs in the background;
                 get_scan_status is polled until it's done. This is a
                 lightweight stand-in for MCP's real task extension
                 (SEP-2663 / fastmcp-tasks), which needs a whole separate
                 job-queue-backed package we deliberately didn't pull in —
                 same two-phase pending->completed shape, none of the
                 infrastructure.
"""
import asyncio
import json
import logging
import os
import sys
import time
import uuid
from datetime import datetime, timezone

import boto3
from mcp.server.mcpserver import MCPServer

import recorder

logging.basicConfig(level=logging.INFO, stream=sys.stdout, format="%(message)s")
log = logging.getLogger("mcp_server")

mcp = MCPServer("demo-tools")

# asyncio.create_task() doesn't keep its own task alive — without a
# reference held somewhere, the task can be garbage-collected mid-flight.
# This set is that reference; each task removes itself on completion.
_background_tasks: set[asyncio.Task] = set()


def log_event(event: str, **fields):
    log.info(json.dumps({"ts": datetime.now(timezone.utc).isoformat(), "component": "mcp_server", "event": event, **fields}))


@mcp.tool()
def get_time(tz: str = "UTC") -> str:
    """Get the current time. tz is accepted but only UTC is actually returned in this demo."""
    call_id = str(uuid.uuid4())[:8]
    log_event("tool_call_start", tool="get_time", call_id=call_id, args={"tz": tz})
    result = datetime.now(timezone.utc).isoformat()
    log_event("tool_call_end", tool="get_time", call_id=call_id, result=result)
    return result


@mcp.tool()
def get_s3_bucket_info(bucket_name: str) -> dict:
    """Look up real, current size (GB) and object count for an S3 bucket using CloudWatch storage metrics."""
    call_id = str(uuid.uuid4())[:8]
    log_event("tool_call_start", tool="get_s3_bucket_info", call_id=call_id, args={"bucket_name": bucket_name})
    t0 = time.time()
    try:
        cw = boto3.client("cloudwatch", region_name=os.environ.get("AWS_REGION", "us-east-1"))
        now = datetime.now(timezone.utc)
        start = now.replace(hour=0, minute=0, second=0, microsecond=0)
        start = start.replace(day=max(1, start.day - 4))

        size_resp = cw.get_metric_statistics(
            Namespace="AWS/S3", MetricName="BucketSizeBytes",
            Dimensions=[{"Name": "BucketName", "Value": bucket_name}, {"Name": "StorageType", "Value": "StandardStorage"}],
            StartTime=start, EndTime=now, Period=86400, Statistics=["Average"],
        )
        count_resp = cw.get_metric_statistics(
            Namespace="AWS/S3", MetricName="NumberOfObjects",
            Dimensions=[{"Name": "BucketName", "Value": bucket_name}, {"Name": "StorageType", "Value": "AllStorageTypes"}],
            StartTime=start, EndTime=now, Period=86400, Statistics=["Average"],
        )
        size_points = sorted(size_resp["Datapoints"], key=lambda d: d["Timestamp"])
        count_points = sorted(count_resp["Datapoints"], key=lambda d: d["Timestamp"])
        result = {
            "bucket_name": bucket_name,
            "size_gb": round(size_points[-1]["Average"] / 1024**3, 2) if size_points else None,
            "object_count": int(count_points[-1]["Average"]) if count_points else None,
            "note": "StandardStorage class only in this demo; other storage classes (e.g. Deep Archive) not included.",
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
