unit Horse.AI.Types;

{$IF DEFINED(FPC)}{$MODE DELPHI}{$H+}{$ENDIF}

// =============================================================================
//  horse-ai -- provider-independent data types
//  -----------------------------------------------------------------------------
//  The common vocabulary every adapter (Anthropic / OpenAI / Gemini) emits and
//  every consumer (stream manager, SSE transport, JSON-RPC facade, tests)
//  observes. No logic lives here, by design: this unit is the stable contract
//  the rest of the package compiles against.
//
//  Shape at a glance
//    TAIRequest  -- what you ask for          (model, system, messages, tools)
//    TAIEvent    -- what adapters emit        (streaming events, one kind per record)
//    TAIResponse -- the terminal summary      (full content + usage + finish reason)
//    IAIEventSink / TAIEventProc  -- how events reach the caller
//
//  Tool-call normalisation contract (all three adapters)
//    Every adapter emits tool calls as three TAIEvent kinds with a stable
//    wire shape regardless of provider:
//
//      ekToolCallStart    { ToolCallId, ToolName }
//      ekToolCallDelta    { ToolCallId, ToolArgumentsDelta }    * N
//      ekToolCallComplete { ToolCallId }
//
//    Gemini emits the full args as a single Delta then Complete in one
//    chunk (it does not fragment function arguments); Anthropic and OpenAI
//    fragment arguments across multiple Deltas. Clients should concatenate
//    ToolArgumentsDelta across all Delta events for a given ToolCallId to
//    reconstruct the full input.
//
//    ToolCallId mapping back to each provider's native identifier:
//      Anthropic  -- content_block.id (toolu_...)       round-trip verbatim
//      OpenAI     -- tool_calls[i].id (call_...)        round-trip verbatim
//      Gemini     -- function name (synthesised)        round-trip verbatim
//                    (Gemini matches functionResponse by name, not id, so
//                    the normalised id IS the name -- see Horse.AI.Gemini
//                    header for the parallel-same-function trade-off)
//
//    On the return trip (client -> server tool_result), each adapter
//    translates ckToolResult.ToolUseId to:
//      Anthropic  -- "tool_use_id": ToolUseId
//      OpenAI     -- "tool_call_id": ToolUseId   (in role:"tool" message)
//      Gemini     -- "functionResponse.name": ToolUseId
//
//    Images and other multimodal blocks are v2 scope. For v1, clients
//    carry them through unchanged using ckProviderRaw -- the adapter
//    embeds ProviderBlockJson verbatim without inspection.
//
//  Dual-compile notes (every unit in patches/ compiles on Delphi 10.4+ AND
//  Free Pascal 3.2.2+ with {$MODE DELPHI}{$H+}):
//    - Plain procedure callback type (TAIEventProc), NOT reference-to-procedure.
//      FPC 3.2.2 has no FUNCTIONREFERENCES; the whole workspace targets both
//      compilers, so we never use anonymous methods in shared units.
//    - Interface callback (IAIEventSink) is the preferred surface -- it carries
//      receiver state (e.g. a stream id) without globals, compiles cleanly on
//      both compilers, and matches how the stream manager fans events out.
//    - Collection fields use plain `array of T`. Named aliases (TAIMessages,
//      TAITools, TAIContent) keep call sites readable without pulling
//      Generics.Collections into the data layer.
//    - No globals, no class vars, no initialization logic. This unit is pure
//      declarations.
// =============================================================================

interface

uses
{$IF DEFINED(FPC)}
  SysUtils;
{$ELSE}
  System.SysUtils;
{$IFEND}

type
  // ---------------------------------------------------------------------------
  // Content parts -- the building blocks of a message or a final response.
  //
  // Each TAIContentPart carries ONE kind of content. Flat-record shape (all
  // fields present, Kind selects which are meaningful) avoids variant-record
  // ceremony and compiles identically on both compilers. The provider-raw
  // kind is the v1 escape hatch for anything we don't normalise yet -- images
  // round-trip through it as the provider's own JSON block.
  // ---------------------------------------------------------------------------
  TAIContentKind = (
    ckText,          // AText: the text payload
    ckToolUse,       // AToolUseId + AToolName + AToolArguments (raw JSON string)
    ckToolResult,    // AToolUseId + AText (+ AIsError)
    ckProviderRaw    // AProviderBlockJson: raw JSON block passed through verbatim
  );

  TAIContentPart = record
    Kind: TAIContentKind;
    Text: string;                // ckText, ckToolResult
    ToolUseId: string;           // ckToolUse, ckToolResult -- provider-native id preserved
    ToolName: string;            // ckToolUse
    ToolArguments: string;       // ckToolUse -- raw JSON string; dispatcher does not parse
    IsError: Boolean;            // ckToolResult
    ProviderBlockJson: string;   // ckProviderRaw -- verbatim JSON (images in v1)
  end;

  TAIContent = array of TAIContentPart;

  // ---------------------------------------------------------------------------
  // Messages -- an array of these is what the client sends and what the
  // model (collectively) has produced. Roles follow the common OpenAI-ish
  // lowercase vocabulary: 'user' | 'assistant' | 'system' | 'tool'. The
  // adapter maps provider-specific role names on the wire.
  // ---------------------------------------------------------------------------
  TAIMessage = record
    Role: string;
    Content: TAIContent;
  end;

  TAIMessages = array of TAIMessage;

  // ---------------------------------------------------------------------------
  // Tool definitions. InputSchemaJson is a raw JSON Schema string -- we do not
  // parse it. Each adapter forwards it to its provider in the provider's own
  // tool-definition shape.
  // ---------------------------------------------------------------------------
  TAITool = record
    Name: string;
    Description: string;
    InputSchemaJson: string;
  end;

  TAITools = array of TAITool;

  // ---------------------------------------------------------------------------
  // A single request to an adapter. No provider is named in the record itself:
  // the caller selects the provider via the registry, and the adapter applies
  // its own defaults (endpoint, auth, version header).
  //
  // ExtraJson is an opt-in, provider-specific escape hatch. When non-empty, the
  // adapter merges it into the outgoing request body verbatim. Use it only
  // when a provider feature has no normalised home yet.
  // ---------------------------------------------------------------------------
  TAIRequest = record
    Model: string;
    SystemPrompt: string;
    Messages: TAIMessages;
    Tools: TAITools;
    MaxTokens: Int64;
    ExtraJson: string;
  end;

  // ---------------------------------------------------------------------------
  // Streaming events. Every adapter emits these; the stream manager fans them
  // out to the SSE subscriber(s). Fields are a superset -- Kind selects which
  // are meaningful. StreamId is stamped by the stream manager, not the adapter.
  //
  // Kind semantics:
  //   ekTextDelta          Text        incremental assistant text
  //   ekThinkingDelta      Text        extended-thinking chunk (adaptive)
  //   ekToolCallStart      ToolCallId + ToolName   model began a tool call
  //   ekToolCallDelta      ToolCallId + ToolArgumentsDelta   argument JSON fragment
  //   ekToolCallComplete   ToolCallId                        tool call fully formed
  //   ekUsage              InputTokens + OutputTokens        usage snapshot
  //   ekDone               FinishReason                      terminal success
  //   ekError              ErrorCode + ErrorMessage          terminal failure
  //
  // FinishReason is a normalised lowercase string (e.g. 'stop' | 'length' |
  // 'tool_use' | 'refusal' | 'other'). ErrorCode is a short tag
  // (e.g. 'auth' | 'rate_limit' | 'upstream' | 'timeout' | 'cancelled').
  // ---------------------------------------------------------------------------
  TAIEventKind = (
    ekTextDelta,
    ekThinkingDelta,
    ekToolCallStart,
    ekToolCallDelta,
    ekToolCallComplete,
    ekUsage,
    ekDone,
    ekError
  );

  TAIEvent = record
    Kind: TAIEventKind;
    StreamId: string;
    Text: string;
    ToolCallId: string;
    ToolName: string;
    ToolArgumentsDelta: string;
    InputTokens: Int64;
    OutputTokens: Int64;
    FinishReason: string;
    ErrorCode: string;
    ErrorMessage: string;
  end;

  // ---------------------------------------------------------------------------
  // Terminal snapshot. The stream manager builds this from the accumulated
  // event stream and returns it on the control-plane side (JSON-RPC facade,
  // test harnesses). Streaming consumers normally do not need it.
  // ---------------------------------------------------------------------------
  TAIResponse = record
    StreamId: string;
    Content: TAIContent;
    FinishReason: string;
    InputTokens: Int64;
    OutputTokens: Int64;
  end;

  // ---------------------------------------------------------------------------
  // Event delivery.
  //
  // IAIEventSink is the primary contract: adapters call Receive() for every
  // event, and the implementing object carries its own state (stream id,
  // SSE connection, cancellation flag). Interfaces compile unchanged on both
  // compilers and have no FUNCTIONREFERENCES dependency.
  //
  // TAIEventProc is an auxiliary plain-procedure alias for simple cases
  // (tests, local tools) where no receiver state is required. It is NOT a
  // `reference to procedure` -- see Mandatory skills / delphi-fpc-compat §5.
  // Callers that want to bridge a free function into an IAIEventSink can
  // write a small wrapper class; the base package does not ship one yet.
  // ---------------------------------------------------------------------------
  IAIEventSink = interface
    ['{F8B4A1D2-6E3C-4A7F-8B2E-9D1C0F5A3B4E}']
    procedure Receive(const AEvent: TAIEvent);
  end;

  TAIEventProc = procedure(const AEvent: TAIEvent);

implementation

end.
