# Agent identity and authentication: telling callers apart for real

Every doc up to this point answered "what happened" — one trace, one
conversation, fully captured. None of them could answer **who** made the
call. `trace_id` identifies a conversation; it says nothing about which
caller started it. Two different agents hitting the same endpoint would
have been completely indistinguishable in the data. This doc is about
closing that gap — and specifically, about proving something stronger
than "we log a name the caller sends us": the gateway should be able to
tell two callers apart **even when they can't be trusted to tell the
truth about who they are**, which means real authentication, not a
self-declared header.

## What "agent" means here, precisely

Three different things get called "agent" in this project, and it's worth
being precise about which one this doc is adding:

1. **The agent loop** (a capability) — think → act → observe → loop.
   Already existed; see [01-sync-flow.md](01-sync-flow.md).
2. **A registered agent** (an identity) — **new, this doc**: a name, a
   `agent_id`, a hashed API key, and (in the orchestrator) a specific
   allowed tool subset. This is the thing you can meaningfully ask "who is
   this" about.
3. **A session/run** — one `trace_id`, already existed.

This project now runs **four** registered agents — `general-assistant`,
`dice-agent`, `time-currency-agent`, `storage-ops-agent` — from **one**
orchestrator process. That's deliberate: the point is proving the gateway
can tell them apart by authentication alone, not by which container or
process made the call.

## How registration and auth actually work

```
POST /v1/agents/register  {"name": "dice-agent"}
-> {"agent_id": "5e9dd5b4-904", "name": "dice-agent", "api_key": "<shown once, never logged again>"}
```

The raw key is returned **exactly once** — only `sha256(key)` is ever
stored (`gateway/recorder.py`'s `agents` table). Every other endpoint now
requires `Authorization: Bearer <key>`; the gateway hashes whatever's
presented and looks up the match:

```python
def require_agent(authorization: str | None = Header(default=None)) -> dict:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing or malformed Authorization header")
    raw_key = authorization.removeprefix("Bearer ").strip()
    agent = recorder.get_agent_by_key_hash(recorder.hash_api_key(raw_key))
    if not agent:
        raise HTTPException(status_code=401, detail="Invalid or revoked API key")
    return agent
```

No key, or a key that doesn't hash to anything on file → `401`, verified
directly:

```json
{"detail":"Missing or malformed Authorization header"}
```
(`HTTP 401`, captured from an actual unauthenticated request to `/v1/converse`.)

## Proof: two calls, two keys, correctly told apart

Calling `/v1/converse` with two different agents' keys, back to back, same
body (`"Say OK."`):

```
id  agent_id
--  ------------
19  f5ca58f5-47f   (this call's key hashed to dice-agent)
20  defbd84e-e8c   (this call's key hashed to time-currency-agent)
```

Neither call said who it was anywhere in its JSON body — the `agent_id`
column is populated purely from which key arrived in the `Authorization`
header, resolved server-side.

## Proof: three specialized flows, one orchestrator process, correctly distinguished

The orchestrator holds four keys (`orchestrator/agent.py`'s `AGENTS` dict,
loaded from environment variables — real keys live in a gitignored `.env`,
never committed) and routes each flow through its own:

```python
AGENTS = {
    "general":        {"api_key": GENERAL_AGENT_API_KEY,        "allowed_tools": None},
    "dice":           {"api_key": DICE_AGENT_API_KEY,            "allowed_tools": {"roll_dice"}},
    "time-currency":  {"api_key": TIME_CURRENCY_AGENT_API_KEY,   "allowed_tools": {"get_time", "convert_currency"}},
    "storage-ops":    {"api_key": STORAGE_OPS_AGENT_API_KEY,     "allowed_tools": {"get_s3_bucket_info", "start_integrity_scan"}},
}
```

Four real calls, four different endpoints, same orchestrator container,
correctly attributed with zero ambiguity:

```
id  agent_id
--  ------------
29  5e9dd5b4-904   (POST /agents/dice/chat)
28  335d8071-6eb   (POST /agents/storage-ops/chat)
27  335d8071-6eb   (POST /agents/storage-ops/chat, turn 2)
26  7057e33a-dd8   (POST /agents/time-currency/chat)
25  7057e33a-dd8   (POST /agents/time-currency/chat, turn 2)
24  5e9dd5b4-904   (POST /agents/dice/chat, turn 2)
```

## Proof the restriction is real, not incidental

The strongest version of this test isn't "the dice agent successfully
rolled dice" — a prompt matching the allowed tool would pass even with no
real enforcement. It's asking the dice agent something **only a
different, disallowed tool could answer**:

**Prompt to `/agents/dice/chat`**: `"What time is it in Tokyo right now?"`

**Answer**:
> "I don't have access to real-time information or the current time. To
> find out what time it is in Tokyo right now, I'd recommend: 1. Google
> Search... 2. World Clock Websites..."

The model didn't refuse by policy — it genuinely had no tool available to
answer with, because `get_time` was never in the `toolConfig` this agent's
key resulted in. Confirmed directly from the actual request body Bedrock
received for that call:

```python
[t["toolSpec"]["name"] for t in request_json["toolConfig"]["tools"]]
# -> ['roll_dice']
```

One tool. Not four, not five — whatever the prompt asked for, this agent
can only ever be offered `roll_dice`, enforced in `discover_tools()`
before the tool list ever reaches Bedrock, not by hoping the model
declines politely.

## What changed in the data model

| Table | What's new |
|---|---|
| `agents` | new — `agent_id`, `name`, `api_key_hash` (never the raw key), `created_at`, `revoked_at` |
| `calls` | new `agent_id` column, populated on every row regardless of mode (sync/stream/async) |
| `batches` | new `agent_id` column, same idea |

Every doc before this one captured real traces with no caller identity
attached at all — querying those earlier rows, `agent_id` is simply
`NULL`, truthfully reflecting that no auth existed yet when they ran.

## What this doesn't cover (on purpose)

`/v1/agents/register` is itself unauthenticated in this project — anyone
who can reach the gateway can mint themselves a new agent identity. A real
deployment would gate registration behind its own admin credential,
separate from the agent keys it hands out; that's a deliberate scope cut,
not an oversight, since the point here was proving attribution and
restriction work, not building a full identity-provider. Key rotation,
expiry, and scoped permissions beyond "which tools" (rate limits, spend
caps per agent) are the natural next layer if this went further.
