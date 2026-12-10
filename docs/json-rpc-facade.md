# JSON-RPC facade

**Status:** Guide · Applies to: `horse-ai` v1.

The optional `Horse.AI.JsonRpc` unit publishes four methods on the
[horse-jsonrpc](https://github.com/freitasjca/horse-jsonrpc) default
server, so any JSON-RPC-capable client can drive horse-ai without
learning the HTTP streaming shape.

The base package does **not** depend on horse-jsonrpc. Pull it in only
if you want this facade; otherwise skip the unit and horse-jsonrpc
never installs.

## Mounting the facade

```pascal
uses Horse, Horse.JsonRpc, Horse.AI.JsonRpc;

THorseAIJsonRpc.RegisterMethods;
THorse.Post('/rpc', THorseJsonRpc.New());
THorse.Listen(9000);
```

The facade registers on `THorseJsonRpcServer.Default` — the same
server any other horse-jsonrpc method goes on. Mount it wherever you
mount your other RPC methods.

## The four methods

| Method | Params | Returns |
|---|---|---|
| `ai.providers` | none | `{ providers: [ { name, supports_streaming }, ... ] }` |
| `ai.models`    | `{ provider }` | `{ models: [ ... ] }` (static per-adapter list in v1) |
| `ai.chat`      | `{ provider, messages, model?, ... }` | `{ stream_id, stream_url }` |
| `ai.cancel`    | `{ stream_id }` | `{ cancelled: Boolean }` |

### `ai.chat` is always streaming

`ai.chat` **always** creates a stream and returns
`{stream_id, stream_url}`. `"stream": false` is rejected with
Invalid params. Rationale: a blocking-sync call would pin a Horse
worker thread for the full generation — tens of seconds to minutes on
larger models.

The returned `stream_url` is `/streams/<id>` by default — relative to
the base path passed to `THorseAI.RegisterSSERoutes`.

### `ai.cancel` behaviour

- Returns `{cancelled: true}` iff the stream existed at Cancel time.
- Idempotent — a second `ai.cancel` on the same id returns
  `{cancelled: false}` (already terminal or already removed).
- Does not authenticate ownership — callers do that. See
  [`multi-user-sessions.md`](multi-user-sessions.md) § "Isolation
  guarantees worth testing".

## Mount vs. bypass

If you prefer not to pull in horse-jsonrpc, skip the facade unit and
drive the stream manager directly:

```pascal
// Your own POST /ai/chat handler
var LRequest: TAIRequest;
    LStreamId: string;
begin
  // parse LRequest from Req.Body ...
  LStreamId := THorseAI.Manager.CreateStream('anthropic', LRequest);
  Res.Send('{"stream_id":"' + LStreamId + '","stream_url":"/streams/' + LStreamId + '"}');
end;
```

Everything else — the SSE downlink, cancel, graceful shutdown — works
identically. The facade is pure convenience.

## Related reading

- [`architecture.md`](architecture.md) — what the stream manager does
  with `CreateStream`'s return value.
- [`providers.md`](providers.md) — how `ai.chat`'s `provider`
  parameter resolves to a registered adapter.
- [horse-jsonrpc](https://github.com/freitasjca/horse-jsonrpc) — the
  underlying JSON-RPC server (optional dependency).
