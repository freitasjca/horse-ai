# Providers

**Status:** Guide · Applies to: `horse-ai` v1.

Each adapter implements `IAIProvider`
(`horse-ai/src/Horse.AI.Provider.pas:81`) and is registered on the
process-wide `THorseAIProviderRegistry.Default`.

## The provider contract

```pascal
IAIProvider = interface
  function Name: string;                                                  // lowercase tag
  function SupportsStreaming: Boolean;
  procedure Stream(const ARequest: TAIRequest; const ASink: IAIEventSink);
end;
```

- `Name` — stable, lowercase canonical tag used for registry lookup
  and credential resolution. Must be non-empty for the lifetime of
  the instance.
- `Stream` — runs one request end to end on a worker thread; emits
  events through `ASink` until exactly one terminal event (`ekDone` or
  `ekError`). Cancellation is delivered by the sink raising
  `EHorseAIStreamAborted` on its next `Receive`.

## Bundled adapters

| Adapter | Class | Default model | Auth |
|---|---|---|---|
| Anthropic | `THorseAIAnthropic` | `claude-opus-4-7` | `x-api-key` header |
| OpenAI    | `THorseAIOpenAI`    | `gpt-4o`          | `Authorization: Bearer <key>` |
| Gemini    | `THorseAIGemini`    | `gemini-2.0-flash`| `?key=<KEY>` query param |

### Anthropic (`Horse.AI.Anthropic.pas`)

```pascal
constructor Create(const AApiKey: string;
                   const ABaseUrl: string = '';
                   const AVersion: string = '');
```

- Posts to `/v1/messages` with `stream:true`.
- **Opus 4.7 parameters.** The request body deliberately omits
  `temperature`, `top_p`, `top_k`, `budget_tokens` — Opus 4.7 returns
  HTTP 400 on any of them. Users on Sonnet 4.6 / Haiku 4.5 who need
  them set `TAIRequest.ExtraJson`.
- Internal duplication: this adapter predates `Horse.AI.Internal`
  and keeps its own JSON facade / escape helper / SSE parser. Rebase
  is a v2 item (see [`limitations.md`](limitations.md)).

### OpenAI (`Horse.AI.OpenAI.pas`)

```pascal
constructor Create(const AApiKey: string;
                   const ABaseUrl: string = '');
```

- Posts to `/v1/chat/completions` with `stream:true` and
  `stream_options.include_usage` so the final `ekUsage` event is
  populated.

### Gemini (`Horse.AI.Gemini.pas`)

```pascal
constructor Create(const AApiKey: string;
                   const ABaseUrl: string = '');
```

- Posts to `/v1beta/models/{m}:streamGenerateContent?alt=sse&key=<KEY>`.
- **Tool-call id convention.** The adapter synthesises `ToolCallId`
  from the function name — that matches how Gemini itself resolves
  function responses. Two parallel calls to the same function share an
  id; disambiguate on `ToolArguments`.

## Registering adapters

```pascal
uses Horse.AI.Provider, Horse.AI.Anthropic, Horse.AI.OpenAI, Horse.AI.Gemini;

THorseAIProviderRegistry.Default.RegisterProvider(THorseAIAnthropic.Create('sk-ant-...'));
THorseAIProviderRegistry.Default.RegisterProvider(THorseAIOpenAI.Create('sk-...'));
THorseAIProviderRegistry.Default.RegisterProvider(THorseAIGemini.Create('AIza...'));
```

- Lookup is **case-insensitive** on `Name`.
- A duplicate `Name` raises `EHorseAIProvider`.
- The registry is process-wide; no per-request registration needed.

## Credentials — `IAICredentialResolver`

Passing the API key straight to the constructor is the simplest shape,
and fine for a single-tenant server. For multi-tenant or key-rotation
scenarios, construct with an empty key and install a resolver:

```pascal
IAICredentialResolver = interface
  function Resolve(const AProviderName: string): string;
end;
```

- Keyed by **provider name**, not by the current request.
- Returned on each `Stream` call; if non-empty it overrides the
  constructor key.
- Empty return means "no credential configured" — the adapter decides
  whether to fail loudly or fall back to the constructor key.

For per-tenant keys on a single provider, see
[`multi-user-sessions.md`](multi-user-sessions.md) § "Per-tenant API
keys".

## Writing a new adapter

To add Mistral, Groq, DeepSeek, a local llama.cpp runner, etc.:

1. Create a new unit: `Horse.AI.<Vendor>.pas`.
2. Declare `TH<Vendor> = class(TInterfacedObject, IAIProvider)` with
   `Name`, `SupportsStreaming` and `Stream`.
3. In `Stream`, POST the vendor's streaming endpoint, parse its SSE
   (or newline-delimited JSON) stream, and emit `TAIEvent` records
   through `ASink.Receive` — one `ekDone` or `ekError` at the end,
   checking `ASink.ShouldAbort` between events.
4. For the SSE parser, reuse `Horse.AI.Internal`'s
   `TAISSEParserStream` — OpenAI and Gemini do; Anthropic is pending
   rebase.
5. Register it: `Registry.RegisterProvider(THorseAI<Vendor>.Create(key))`.

No package change, no new dependency. The registry is purely additive.

## Related reading

- [`architecture.md`](architecture.md) — where the `Stream` worker
  runs, how events reach the SSE client, lifecycle states.
- [`multi-user-sessions.md`](multi-user-sessions.md) — resolver
  patterns for per-tenant keys.
- [`limitations.md`](limitations.md) — the Anthropic duplication item
  and other backlog entries.
