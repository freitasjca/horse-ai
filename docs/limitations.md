# Limitations & v2 backlog

**Status:** Guide · Applies to: `horse-ai` v1.

Every item below is documented in the authoritative ADR,
`docs/horse-ai-decision.md` in the workspace. This page is a
condensed reference so README and sibling docs can point here instead
of re-stating each limit.

## Known limitations (v1)

### Adapters untested with real keys in the author's environment

`tests/HorseAITests.dpr` exercises Internal, Provider registry and
StreamManager only — no socket, no live vendor. Every adapter is
written against documented wire shapes (Anthropic / OpenAI / Gemini
public API docs plus the `claude-api` skill). You are the first
integrator; expect to find things.

### Only CrossSocket is formally validated

v1 is validated on the CrossSocket Horse provider. mORMot, ICS and
nghttp2 **should** work by the `IHorseStreamWriter` contract
(`horse/.agents/skills/horse-streaming`), but have not been run
end-to-end under horse-ai.

### No `Last-Event-ID` reconnect

The SSE transport emits no `id:` lines. If a client disconnects
mid-stream it misses the tail and the server-side state transitions
to terminal.

### Cancel latency

`DELETE /streams/:id` flips the cancel flag; the sink observes it on
the next upstream event. Sub-second typically, up to seconds when a
model is mid-reasoning and silent. A forcible upstream HTTP abort is
backlog item #2 below.

### Images pass through as raw provider JSON

`TAIContentKind.ckProviderRaw` carries the vendor's own content block
verbatim. There is no cross-provider normalisation of multimodal
content in v1. Swapping providers on an image-carrying request means
rewriting the block.

### Opus 4.7 adapter omits some parameters

The Anthropic request body omits `temperature`, `top_p`, `top_k`,
`budget_tokens` — Opus 4.7 rejects them with HTTP 400. Users on
Sonnet 4.6 / Haiku 4.5 set `TAIRequest.ExtraJson` manually.

### Gemini parallel same-function tool calls share an id

The adapter synthesises `ToolCallId` from the function name — Gemini
itself resolves function responses by name. Disambiguate on
`ToolArguments`.

### Anthropic adapter carries internal duplication

Written before `Horse.AI.Internal` existed; keeps its own JSON
facade, escape helper and SSE parser. Behavioural parity is intact;
rebase is backlog item #7.

### Model floor on Horse

Requires Horse `>= 3.3.13` for the stream-writer hybrid fix in
Horse PR #611.

## V2 backlog (short reference)

Priority order from the ADR:

1. **`Last-Event-ID` reconnect** — bounded per-stream ring buffer,
   replay-from-id in the `GET /streams/:id` handler, TTL tuning.
2. **Forcible upstream HTTP abort on DELETE** — uniform
   `TAIAbortHook` on the state; Delphi `THTTPClient` and FPC
   `TFPHTTPClient.Terminate` have different cross-thread abort
   semantics; design for graceful degradation.
3. **Multimodal normalisation** — `ckImage` with source variants
   (`base64` + `media_type` + `data` OR `url`), each adapter
   translates to its native shape.
4. **Additional provider floors** — mORMot / ICS / nghttp2 explicit
   test runs; expected to be test additions, not code changes.
5. **`IAIProvider.Discover` hook** — per-adapter runtime model
   discovery to replace `ai.models`'s static list.
6. **Rate limiting per key / per stream** — `Horse.AI.RateLimit`
   middleware wrapping `ai.chat` with per-key counters and
   `-32005 Rate limit exceeded` on overrun.
7. **Refactor Anthropic to use `Horse.AI.Internal`** — drops ~200
   lines of duplication; no behavioural change.
8. **Prompt-caching headers** — first-class `TAIRequest.CacheControl`
   or similar. Users who need it today set `ExtraJson`.
9. **Managed Agents surface** — Anthropic's `/v1/agents` +
   `/v1/sessions` is a different shape; lives in a sibling unit
   (`Horse.AI.Anthropic.Agents`) if added.

## Related reading

- `docs/horse-ai-decision.md` (workspace) — the full ADR with
  pushbacks, reversal criteria and each backlog item's rationale.
- [`architecture.md`](architecture.md) — the shape v2 items modify.
- [`multi-user-sessions.md`](multi-user-sessions.md) — items that
  affect multi-user scenarios: cancel latency (#2), rate limiting
  (#6).
