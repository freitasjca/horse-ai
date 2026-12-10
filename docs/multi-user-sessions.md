# Multi-user sessions

**Status:** Guide · Applies to: `horse-ai` v1.

> How do multiple users sharing the same Horse server, hitting the same
> AI provider, each keep a separate conversation?

Short answer: horse-ai gives you **stream-level isolation**
(per-generation, by `stream_id`) and **vendor-level isolation** (every
vendor is stateless per call). The notion of "user session" lives one
layer above horse-ai — you own it.

## The three layers of isolation

### 1. Vendor layer — stateless by construction

All three adapters carry the entire conversation in each outgoing
request:

| Adapter | Endpoint | Where the history goes |
|---|---|---|
| `THorseAIAnthropic` | `POST /v1/messages` | `messages: [...]` |
| `THorseAIOpenAI`    | `POST /v1/chat/completions` | `messages: [...]` |
| `THorseAIGemini`    | `POST /v1beta/models/{m}:streamGenerateContent` | `contents: [...]` |

There is no server-side conversation on the vendor side. Alice's and
Bob's requests go out as independent HTTP calls and come back as
independent HTTP responses — cross-talk is impossible at this layer.

### 2. horse-ai stream layer — one id per generation

Every call to `ai.chat` invokes
`THorseAIStreamManager.CreateStream(provider, request)` and returns a
fresh unique `stream_id` (prefix `strm_`). The manager's whole state
API is keyed on that id (`horse-ai/src/Horse.AI.StreamManager.pas`):

```pascal
function CreateStream(const AProviderName: string; const ARequest: TAIRequest): string;
function TryGetState(const AStreamId: string; out AState: THorseAIStreamState): Boolean;
function TryAttach(const AStreamId: string; out AState: THorseAIStreamState): Boolean;
function Cancel(const AStreamId: string): Boolean;
function MarkTerminal(const AStreamId: string): Boolean;
function Remove(const AStreamId: string): Boolean;
```

Two users running two generations get two ids and cannot see each
other's downlink. The ids are opaque to the vendor — they never leave
your server.

### 3. Horse user layer — your job

horse-ai has **no concept of "user session"**. You bind `stream_id` to
a user via whatever auth your Horse app already runs (cookie, JWT,
header) and you persist the conversation history yourself.

## Practical pattern

```
[Horse middleware]  auth middleware attaches user_id to Req
[your route]        POST /chat { "message": "..." }
                    1. load user_id from Req
                    2. load that user's TAIMessages from your store
                    3. append the new user message
                    4. Manager.CreateStream(provider, request)  -> stream_id
                    5. record { user_id -> stream_id } for later cancel
                    6. return { stream_url } to the client
                    7. on ekDone, append the model's reply to the store
```

The conversation store is yours. The simplest shape is a
`TObjectDictionary<string, TAIMessages>` guarded by `TMonitor`, keyed
on `user_id`. Promote to Redis or Postgres if you need durability
across process restarts.

## Per-tenant API keys

`IAICredentialResolver.Resolve(AProviderName)` is keyed by **provider
name**, not by the current request
(`horse-ai/src/Horse.AI.Provider.pas:58-61`). Two shapes:

### Shape A — namespace the provider

Register one adapter under many names and have the resolver return the
right key per name:

```pascal
Registry.RegisterProvider(THorseAIAnthropic.Create(''));  // key empty; resolver fills in
Registry.RegisterProvider(THorseAIAnthropic.Create(''));  // under a different Name
```

- Clean and auditable — each tenant shows up in `ai.providers`.
- Trades off: adapter construction gets slightly more involved if you
  really need two names on the same class.

### Shape A' (typical) — resolver-only

Register one provider once; have the `IAICredentialResolver` consult a
threadvar or a `TDictionary<TThreadID, string>` that your auth
middleware populates before each `ai.chat`:

```pascal
TTenantResolver = class(TInterfacedObject, IAICredentialResolver)
  function Resolve(const AProviderName: string): string;
end;

function TTenantResolver.Resolve(const AProviderName: string): string;
begin
  // the auth middleware set CurrentTenantKey on this request's thread
  Result := CurrentTenantKey;
end;
```

- More flexible, but you own the plumbing to keep the context alive
  across the manager's worker thread. See [`architecture.md`](architecture.md)
  § *Thread model* for how the worker is dispatched.

## What horse-ai does NOT do for you

- **Conversation persistence per user.** Bring your own store.
- **Per-user concurrent-stream caps.** Write a middleware.
- **Per-user token billing.** Listen for the final `ekUsage` event
  (carries `InputTokens` / `OutputTokens`) and record it yourself.
- **`user_id` → `stream_id` mapping for selective cancel.** Your
  middleware owns this map.
- **Blast-radius-limited cancel.** `Manager.CancelAll` cancels
  *everyone's* streams; it is only meant for graceful shutdown. User-
  requested cancel goes through `Manager.Cancel(streamId)` after your
  handler has authenticated ownership of that id.

## Isolation guarantees worth testing

Three negative cases, all cheap:

1. **Two concurrent users, same provider** — assert each only ever
   sees its own `stream_id` on `GET /streams/:id`. The transport does
   not share event buffers across ids.
2. **User A calls `DELETE /streams/<B's id>`** — must not cancel B.
   The manager cancels whatever id is passed; the authorization check
   lives in *your* handler. Verify `user_id` owns `stream_id` before
   calling `Manager.Cancel`.
3. **Two tenants, two keys, same provider** — assert the outgoing
   `Authorization` header differs. "exists ≠ applied ≠ kept ≠ seen on
   the wire" — read the vendor request, not just the resolver return.

## Related reading

- [`architecture.md`](architecture.md) — the stream lifecycle states
  (`ssPending → ssActive → ssTerminal`) and the SSE route surface.
- [`providers.md`](providers.md) — credential resolver details per
  adapter.
- [`limitations.md`](limitations.md) — cancel latency, no
  `Last-Event-ID` reconnect, and other v1 constraints that affect
  multi-user scenarios.
