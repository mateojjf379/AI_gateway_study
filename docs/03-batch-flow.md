# Batch flow: submit now, the answer arrives independently

Real batch: `batch_id = 9997e145-550a-457f-82f0-d8d74ff0bf64`, four
folder-name-style prompts modeled on a real S3 photo archive from an
earlier project, each asked "what kind of event was this likely from?"
This is the one flow in this
project with **no single request/response pair** to point at — submission
and completion are two separate, independent events, and there's nothing
"gateway → Bedrock → gateway" about it in the way the other two flows are.

## Step 1 — submit all four prompts at once

```
POST /v1/batch
{
  "prompts": [
    "Based solely on the folder name \"Jamie & Alex\", guess in one sentence what kind of photography event this likely was.",
    "Based solely on the folder name \"Morgan & Brett Wedding\", guess in one sentence what kind of photography event this likely was.",
    "Based solely on the folder name \"Maple Inn Headshots 2023\", guess in one sentence what kind of photography event this likely was.",
    "Based solely on the folder name \"Hillside Estate Editorial Drone\", guess in one sentence what kind of photography event this likely was."
  ]
}
```

The response comes back **immediately** — before any of the four prompts
have actually been sent to Bedrock:

```json
{ "batch_id": "9997e145-550a-457f-82f0-d8d74ff0bf64", "status": "processing", "item_count": 4 }
```

Behind the scenes, this one call did two things: inserted a `batches` row
(`status="processing"`) and four `batch_items` rows (`status="pending"`,
one per prompt, each remembering its `item_index` so results can be
matched back to the right prompt later), then kicked off a background
task and returned — the HTTP request that submitted the batch is already
finished.

## Step 2 — the background worker processes items one at a time

```python
for idx, prompt in enumerate(prompts):
    await asyncio.sleep(BATCH_ITEM_DELAY_SECONDS)   # stands in for "batch processing takes a while"
    response = await asyncio.to_thread(bedrock.converse, ...)  # a real, normal sync converse() call
    recorder.update_batch_item(batch_id, idx, "completed", text)
```

Two things worth noting here. First, **only the timing is fake** — the
`asyncio.sleep` is a stand-in for how real batch jobs take minutes to
hours, but every item still gets a genuine `bedrock.converse()` call and a
real model-generated answer; nothing about the actual data is synthetic.
Second, the blocking `converse()` call is offloaded via
`asyncio.to_thread` specifically so the event loop stays free to answer
`GET` polling requests *while* this loop is still running — that's not a
cosmetic detail, it's the thing that makes Step 3 possible.

## Step 3 — polling mid-flight shows genuine partial progress

Polled a couple seconds after submission, before the batch finished:

```json
{
  "status": "processing",
  "items": [
    { "item_index": 0, "status": "completed" },
    { "item_index": 1, "status": "completed" },
    { "item_index": 2, "status": "pending" },
    { "item_index": 3, "status": "pending" }
  ]
}
```

This is real captured mid-flight state, not a staged example — two items
had genuinely finished, two genuinely hadn't, and the `GET` request itself
returned instantly rather than blocking until the whole batch was done.

## Step 4 — polled again after completion, full real results

```json
{
  "batch_id": "9997e145-550a-457f-82f0-d8d74ff0bf64",
  "created_at": "2026-12-04T01:29:54.963432+00:00",
  "completed_at": "2026-12-04T01:30:06.735755+00:00",
  "status": "completed",
  "item_count": 4,
  "items": [
    {
      "item_index": 0,
      "prompt": "Based solely on the folder name \"Jamie & Alex\", guess in one sentence what kind of photography event this likely was.",
      "status": "completed",
      "response": "Based on the folder name \"Jamie & Alex,\" this was most likely a **wedding or engagement photo shoot** featuring two people as the main subjects.",
      "completed_at": "2026-12-04T01:29:57.913523+00:00"
    },
    {
      "item_index": 1,
      "prompt": "Based solely on the folder name \"Morgan & Brett Wedding\", guess in one sentence what kind of photography event this likely was.",
      "status": "completed",
      "response": "Based on the folder name \"Morgan & Brett Wedding\", this was likely a wedding photography event documenting the marriage ceremony and celebration of Morgan and Brett.",
      "completed_at": "2026-12-04T01:30:00.503430+00:00"
    },
    {
      "item_index": 2,
      "prompt": "Based solely on the folder name \"Maple Inn Headshots 2023\", guess in one sentence what kind of photography event this likely was.",
      "status": "completed",
      "response": "This was likely a professional headshot photography session held at the Maple Inn in 2023, probably for actors, business professionals, or staff members.",
      "completed_at": "2026-12-04T01:30:04.068787+00:00"
    },
    {
      "item_index": 3,
      "prompt": "Based solely on the folder name \"Hillside Estate Editorial Drone\", guess in one sentence what kind of photography event this likely was.",
      "status": "completed",
      "response": "Based on the folder name, this was likely an aerial photography shoot of Hillside Estate (a museum or estate) for editorial or promotional purposes.",
      "completed_at": "2026-12-04T01:30:06.724768+00:00"
    }
  ]
}
```

Notice `completed_at` on each item — they finished roughly 2.5-3.5 seconds
apart, matching the per-item synthetic delay plus each real Bedrock call's
actual latency, and the parent batch's own `completed_at` is identical
(to the millisecond) to its last item's `completed_at`, since that's
literally what flips the parent to `"completed"`.

## Why this needed a different recording shape than sync or streaming

| | Sync | Streaming | Batch |
|---|---|---|---|
| Tables touched | `calls` | `calls` + `chunks` | `batches` + `batch_items` |
| Write pattern | insert once, after Bedrock responds | insert many (chunks, live) + insert once (consolidated) | insert pending, then **update the same row** later, independently |
| What "done" means | the HTTP response returned | the stream closed | something that may finish long after the submitting request already returned |

Sync and streaming both still have *a request waiting on the answer*,
even if streaming trickles it in incrementally. Batch is the only flow
where the thing that asked for the work and the thing that eventually
learns the result aren't even the same HTTP exchange — which is exactly
why it needed its own tables and an update-in-place pattern instead of a
single insert.
