# Architecture

**Status:** Guide · Applies to: `horse-ai` v1.

How the pieces fit together, the lifecycle of one streaming
generation, and the wire shape clients see on the SSE downlink.

## The three layers

```
HTTP route (Horse)              Streaming transport
  |                               |
  +-- POST /rpc  ---------------- JSON-RPC facade (optional)
  +-- POST /ai/chat ------------- THorseAIStreamManager --- SSE out to client
  +-- GET  /streams/:id --------+                |
  +-- DELETE /streams/:id ------+                |
                                                 +--- IAIProvider
                                                        |
                                                        +-- Anthropic
                                                        +-- OpenAI
                                                        +-- Gemini
```

| Layer | What it owns | File |
|---|---|---|
| Route / RPC | HTTP surface, request parsing, mounting | `Horse.AI.StreamTransport.pas`, `Horse.AI.JsonRpc.pas` |
| Stream manager | Per-stream state, cancel, lifecycle | `Horse.AI.StreamManager.pas` |
| Provider | Vendor HTTP call + SSE decode + event emit | `Horse.AI.Anthropic.pas`, `.OpenAI.pas`, `.Gemini.pas` |

Each adapter consumes its vendor's native SSE stream and emits
normalised `TAIEvent` records; the stream manager fans them out to the
SSE subscriber(s) under one wire shape.

## Stream lifecycle

The stream manager carries one `THorseAIStreamState` per active
generation. States are monotonic:

```
   CreateStream           TryAttach              MarkTerminal
       |                      |                      |
       v                      v                      v
  ssPending  ----------->  ssActive  ----------->  ssTerminal
       |                                               ^
       |          Cancel / Error                       |
       +-----------------------------------------------+
```

- **`ssPending`** — entry state, no adapter runs yet, no buffer
  allocated. Returned by `CreateStream`. Swept by `PurgeExpiredPending`
  after `PendingTTLSeconds`.
- **`ssActive`** — exactly one SSE subscriber has attached via
  `TryAttach`; the adapter runs on a worker and emits events.
- **`ssTerminal`** — adapter emitted `ekDone` or `ekError` (or raised).
  `Remove` drops the state.

`Cancel(stream_id)` flips an atomic flag (`TInterlocked`) on the state;
the sink observes it via `Manager.ShouldAbort(state)` on the next
event, raises `EHorseAIStreamAborted`, and the adapter transitions to
`ssTerminal`.

## Route surface

The transport mounts two routes under a configurable base path:

```pascal
THorseAI.RegisterSSERoutes('');          // mounts at '/streams/:id'
THorseAI.RegisterSSERoutes('/ai');       // mounts at '/ai/streams/:id'
```

| Route | Behaviour |
|---|---|
| `GET {base}/streams/:id`    | Attach as SSE subscriber. 200 streams events until terminal. 404 if unknown. |
| `DELETE {base}/streams/:id` | 202 cancel accepted · 400 missing id · 404 unknown. |

Stream creation itself goes through either `Manager.CreateStream`
directly (if you mount your own `POST /ai/chat`) or through the
optional JSON-RPC facade (see
[`json-rpc-facade.md`](json-rpc-facade.md)).

## The SSE wire shape

Each event is emitted as one SSE record. The event's JSON body carries
the normalised `TAIEvent` fields.

### Event kinds (`TAIEventKind`)

| Kind | When emitted | Primary fields |
|---|---|---|
| `ekTextDelta`         | incremental assistant text | `Text` |
| `ekThinkingDelta`     | reasoning tokens (providers that expose them) | `Text` |
| `ekToolCallStart`     | model begins a tool call | `ToolCallId`, `ToolName` |
| `ekToolCallDelta`     | arguments streaming in | `ToolCallId`, `ToolArgumentsDelta` |
| `ekToolCallComplete`  | arguments fully assembled | `ToolCallId` |
| `ekUsage`             | token accounting | `InputTokens`, `OutputTokens` |
| `ekDone`              | terminal success | `FinishReason` |
| `ekError`             | terminal failure | `ErrorCode`, `ErrorMessage` |

### Tool-call id round-trip

Per-vendor behaviour matters when a client reads a tool call off one
provider and sends the result back:

| Adapter | `ToolCallId` on `ekToolCallStart` |
|---|---|
| Anthropic | `tool_use_id` verbatim |
| OpenAI    | `tool_call_id` verbatim |
| Gemini    | function name (Gemini itself resolves responses by name) |

Two concurrent calls to the **same** Gemini function share an id;
disambiguate on `ToolArguments`.

## Graceful shutdown wiring

horse-ai participates in Horse's graceful-shutdown protocol
(`StopListenGraceful(N)`):

| Signal | Checked by | Consequence |
|---|---|---|
| `state.IsCancelled`     | `Manager.ShouldAbort` | `EHorseAIStreamAborted` on next event |
| `THorse.IsShuttingDown` | `Manager.ShouldAbort` (folded) | same |
| `Manager.CancelAll`     | host app during shutdown | flips every active state's cancel flag |

Active SSE streams count against `THorseCore.ActiveRequests`, so
`StopListenGraceful` naturally waits for them. The pattern on shutdown:

```pascal
THorseAI.Manager.CancelAll;            // flip the flag on every stream
THorse.StopListenGraceful(10_000);      // wait up to 10s for drain
```

## Thread model

- `CreateStream` is called on the Horse request thread (the one that
  handled `POST /ai/chat`).
- `TryAttach` is called on the Horse request thread that handled
  `GET /streams/:id`.
- The adapter's `Stream(ARequest, ASink)` runs on **a worker thread**
  owned by the manager; the sink marshals events back onto the SSE
  response.
- `Cancel` and `ShouldAbort` are safe to call from any thread
  (`TInterlocked` on the cancel flag).

Credential resolution (per [`providers.md`](providers.md)) happens on
the worker, so any per-request context (tenant id, user id) you want
the resolver to see needs to be propagated across threads explicitly.

## Related reading

- [`providers.md`](providers.md) — adapter inventory, defaults and
  quirks per vendor, plus how to write a new adapter.
- [`multi-user-sessions.md`](multi-user-sessions.md) — how the layers
  above add up to per-user isolation and where you fill in the gaps.
- [`json-rpc-facade.md`](json-rpc-facade.md) — the optional
  `ai.providers / models / chat / cancel` surface.
- [`limitations.md`](limitations.md) — v1 constraints and v2 backlog.
