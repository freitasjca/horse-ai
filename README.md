# horse-ai

Transport-agnostic AI provider abstraction for the
[Horse](https://github.com/HashLoad/horse) web framework.

- One `IAIProvider` interface over Anthropic, OpenAI, and Gemini.
- Normalised streaming events (`TAIEvent`) regardless of which
  provider generated them.
- Server-Sent Events downlink; JSON-RPC facade optional.
- Integrated with Horse graceful shutdown — open streams count
  toward `ActiveRequests` and respect `IsShuttingDown`.
- Dual-compile: Delphi 10.4+ and Free Pascal 3.2.2+.

## Install

```
boss install github.com/freitasjca/horse-ai
```

Depends on Horse `>= 3.3.13` (for streaming-response support).

## Minimal example

```pascal
uses
  Horse,
  Horse.AI.Provider,
  Horse.AI.Anthropic,
  Horse.AI.StreamTransport;

begin
  // 1. Register one or more adapters on the process-wide registry.
  THorseAIProviderRegistry.Default.RegisterProvider(
    THorseAIAnthropic.Create('sk-ant-...'));

  // 2. Mount the SSE downlink: GET /streams/:id and DELETE /streams/:id.
  THorseAI.RegisterSSERoutes('');

  // 3. Create a stream from your own POST /ai/chat handler
  //    (or add the optional JSON-RPC facade — see docs/json-rpc-facade.md).
  //    Clients then subscribe to GET /streams/<id> for the SSE downlink.

  THorse.Listen(9000);
end.
```

Full wiring — registering multiple providers, mounting the JSON-RPC
facade, cancel on shutdown — is in
[`docs/architecture.md`](docs/architecture.md).

## Documentation

| Topic | Doc |
|---|---|
| How the pieces fit — layers, stream lifecycle, SSE wire shape, routes | [`docs/architecture.md`](docs/architecture.md) |
| Bundled adapters, defaults, quirks, writing a new adapter | [`docs/providers.md`](docs/providers.md) |
| Per-user isolation and per-tenant API keys for a shared server | [`docs/multi-user-sessions.md`](docs/multi-user-sessions.md) |
| The optional `ai.providers / models / chat / cancel` JSON-RPC surface | [`docs/json-rpc-facade.md`](docs/json-rpc-facade.md) |
| v1 limitations and v2 backlog | [`docs/limitations.md`](docs/limitations.md) |

The authoritative architecture-decision record
(`docs/horse-ai-decision.md` in the workspace, not in this repo)
carries the rationale behind the invariants documented here.

## Status

**0.1.0-alpha.1** — all source and tests are in place. No end-to-end
run against a live vendor in this environment: adapters are written
against documented wire shapes and need real API keys to validate.
See [`docs/limitations.md`](docs/limitations.md) for the full picture.

## License

MIT, like Horse.
