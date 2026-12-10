unit Horse.AI.StreamTransport;

{$IF DEFINED(FPC)}{$MODE DELPHI}{$H+}{$ENDIF}

// =============================================================================
//  horse-ai -- SSE wire transport + GET /streams/:id route
//  -----------------------------------------------------------------------------
//  Where TAIEvent records become bytes on the socket.
//
//  Layers
//    IAIStreamTransport   per-stream downstream channel. Abstract so an
//                         alternative transport (WebSocket, custom) can drop
//                         in without touching adapters or the manager.
//    THorseAISSETransport the sole v1 implementation: writes
//                         `event: <name>\ndata: <json>\n\n` frames to an
//                         IHorseStreamWriter (Horse.Response). Validated on
//                         CrossSocket; other SSE-capable Horse providers
//                         work by the same contract.
//    THorseAISSEEventSink IAIEventSink bridge. The adapter emits events into
//                         this sink; it routes to the transport, folds in
//                         manager.ShouldAbort, and swallows writer failures
//                         as cancellations.
//    THorseAIStreamSession glue object whose Run method is the SendStream
//                         callback (THorseStreamProc = procedure(const
//                         AWriter: IHorseStreamWriter) of object -- cannot
//                         be a plain unit-scope procedure, so the SendStream
//                         contract requires an object).
//    THorseAI            static facade for route registration and default-
//                        instance access.
//
//  Request flow (GET /streams/:id)
//    1. Pull :id from Req.Params.
//    2. Manager.TryAttach(:id) atomically ssPending -> ssActive, or 404/409.
//    3. Registry.GetProvider(state.ProviderName); 500 if misconfigured.
//    4. Response Content-Type = 'text/event-stream', no-cache, keep-alive.
//    5. Build session + transport + sink; call Res.SendStream(Session.Run).
//    6. Session.Run invokes Provider.Stream(request, sink). Blocking: holds
//       the handler thread (and hence Horse ActiveRequests) until the
//       adapter emits its terminal event or raises.
//    7. On return (normal or exception), MarkTerminal + Remove.
//
//  SSE wire format
//    event: <kind>\n
//    data: <compact-json>\n
//    \n
//    Every event is exactly one frame. No multi-line data, no retry hints
//    (Last-Event-ID reconnect is v2 -- see horse-ai-decision.md, task #11).
//    JSON is hand-assembled with a tiny escaper to keep this unit free of
//    RTL-JSON compiler splits; shapes are small and well-known.
//
//  Shutdown
//    THorseAISSEEventSink.Receive polls Manager.ShouldAbort(state) before
//    every write. True iff state.IsCancelled OR THorse.IsShuttingDown. On
//    abort the sink emits one `event: error` frame and raises EHorseAIStreamAborted
//    so the adapter unwinds; the Session.Run except-handler catches it,
//    emits nothing more, and returns.
// =============================================================================

interface

uses
{$IF DEFINED(FPC)}
  SysUtils,
  Classes,
{$ELSE}
  System.SysUtils,
  System.Classes,
{$IFEND}
  Horse,
  Horse.Response,
  Horse.AI.Types,
  Horse.AI.Provider,
  Horse.AI.StreamManager;

type
  EHorseAITransport      = class(Exception);
  EHorseAIStreamAborted  = class(EHorseAITransport);

  // ---------------------------------------------------------------------------
  // Per-stream transport. One instance per active stream.
  // ---------------------------------------------------------------------------
  IAIStreamTransport = interface
    ['{E5F6A7B8-9012-4CDE-F012-345678901234}']
    function StreamId: string;
    function IsConnected: Boolean;
    procedure Publish(const AEvent: TAIEvent);
    procedure Complete;
    procedure Cancel(const AReason: string);
  end;

  // ---------------------------------------------------------------------------
  // SSE implementation. Not thread-safe by itself; callers (sink, session)
  // call from one thread at a time. IHorseStreamWriter already serialises
  // bytes to the socket at Horse's own level.
  // ---------------------------------------------------------------------------
  THorseAISSETransport = class(TInterfacedObject, IAIStreamTransport)
  strict private
    FWriter: IHorseStreamWriter;
    FStreamId: string;
    FClosed: Boolean;
    procedure WriteFrame(const AEventName, ADataJson: string);
  public
    constructor Create(const AWriter: IHorseStreamWriter; const AStreamId: string);
    function StreamId: string;
    function IsConnected: Boolean;
    procedure Publish(const AEvent: TAIEvent);
    procedure Complete;
    procedure Cancel(const AReason: string);
  end;

  // ---------------------------------------------------------------------------
  // IAIEventSink implementation. The adapter sees ONLY this.
  // Holds a strong reference to the transport and to the state (for cancel
  // polling). Receive() is the hot path -- every text delta lands here.
  // ---------------------------------------------------------------------------
  THorseAISSEEventSink = class(TInterfacedObject, IAIEventSink)
  strict private
    FTransport: IAIStreamTransport;
    FManager: IHorseAIStreamManager;
    FState: THorseAIStreamState;
  public
    constructor Create(const ATransport: IAIStreamTransport;
                       const AManager: IHorseAIStreamManager;
                       AState: THorseAIStreamState);
    procedure Receive(const AEvent: TAIEvent);
  end;

  // ---------------------------------------------------------------------------
  // Session glue -- the SendStream callback holder. Lifetime is one GET
  // request. Owned by the route handler; freed in its finally.
  // ---------------------------------------------------------------------------
  THorseAIStreamSession = class
  strict private
    FManager: IHorseAIStreamManager;
    FProvider: IAIProvider;
    FState: THorseAIStreamState;
  public
    constructor Create(const AManager: IHorseAIStreamManager;
                       const AProvider: IAIProvider;
                       AState: THorseAIStreamState);
    procedure Run(const AWriter: IHorseStreamWriter);
  end;

  // ---------------------------------------------------------------------------
  // Public facade. Single entry point for host apps:
  //
  //   THorseAI.Registry.RegisterProvider(TAnthropic.Create(LKey));
  //   THorseAI.RegisterSSERoutes;      // mounts GET /streams/:id
  //   THorse.Listen(9000);
  //
  // The default stream manager + provider registry are process-wide.
  // ---------------------------------------------------------------------------
  THorseAI = class
  public
    class procedure RegisterSSERoutes(const ABasePath: string = '');
    class function Manager: IHorseAIStreamManager;
    class function Registry: IAIProviderRegistry;
  end;

implementation

// ---------------------------------------------------------------------------
// JSON escaping -- small, no RTL-JSON dependency. Mirrors the shape used by
// Horse.JsonRpc.Json but hand-rolled so this package stays independent of
// horse-jsonrpc (which the optional Horse.AI.JsonRpc facade will layer on
// top in task #9).
// ---------------------------------------------------------------------------
function JsonEscape(const S: string): string;
var
  LIndex: Integer;
  LChar: Char;
begin
  Result := '';
  for LIndex := 1 to Length(S) do
  begin
    LChar := S[LIndex];
    case LChar of
      '"': Result := Result + '\"';
      '\': Result := Result + '\\';
      #8:  Result := Result + '\b';
      #9:  Result := Result + '\t';
      #10: Result := Result + '\n';
      #12: Result := Result + '\f';
      #13: Result := Result + '\r';
    else
      if LChar < #32 then
        Result := Result + Format('\u%.4x', [Ord(LChar)])
      else
        Result := Result + LChar;
    end;
  end;
end;

function JsonForEvent(const AEvent: TAIEvent): string;
begin
  case AEvent.Kind of
    ekTextDelta, ekThinkingDelta:
      Result := '{"text":"' + JsonEscape(AEvent.Text) + '"}';
    ekToolCallStart:
      Result := '{"id":"' + JsonEscape(AEvent.ToolCallId) +
                '","name":"' + JsonEscape(AEvent.ToolName) + '"}';
    ekToolCallDelta:
      Result := '{"id":"' + JsonEscape(AEvent.ToolCallId) +
                '","arguments":"' + JsonEscape(AEvent.ToolArgumentsDelta) + '"}';
    ekToolCallComplete:
      Result := '{"id":"' + JsonEscape(AEvent.ToolCallId) + '"}';
    ekUsage:
      Result := '{"input":' + IntToStr(AEvent.InputTokens) +
                ',"output":' + IntToStr(AEvent.OutputTokens) + '}';
    ekDone:
      Result := '{"finish_reason":"' + JsonEscape(AEvent.FinishReason) + '"}';
    ekError:
      Result := '{"code":"' + JsonEscape(AEvent.ErrorCode) +
                '","message":"' + JsonEscape(AEvent.ErrorMessage) + '"}';
  else
    Result := '{}';
  end;
end;

function SSEEventName(const AKind: TAIEventKind): string;
begin
  case AKind of
    ekTextDelta:        Result := 'text_delta';
    ekThinkingDelta:    Result := 'thinking_delta';
    ekToolCallStart:    Result := 'tool_call_start';
    ekToolCallDelta:    Result := 'tool_call_delta';
    ekToolCallComplete: Result := 'tool_call_complete';
    ekUsage:            Result := 'usage';
    ekDone:             Result := 'done';
    ekError:            Result := 'error';
  else
    Result := 'unknown';
  end;
end;

{ THorseAISSETransport }

constructor THorseAISSETransport.Create(const AWriter: IHorseStreamWriter; const AStreamId: string);
begin
  inherited Create;
  FWriter := AWriter;
  FStreamId := AStreamId;
  FClosed := False;
end;

function THorseAISSETransport.StreamId: string;
begin
  Result := FStreamId;
end;

function THorseAISSETransport.IsConnected: Boolean;
begin
  Result := (not FClosed) and (FWriter <> nil) and FWriter.IsConnected;
end;

procedure THorseAISSETransport.WriteFrame(const AEventName, ADataJson: string);
begin
  if FClosed or (FWriter = nil) then
    Exit;
  if not FWriter.IsConnected then
  begin
    FClosed := True;
    Exit;
  end;
  // One SSE event = event line + data line + blank line. UTF-8 is handled by
  // THorseStreamWriterBase.Write(string) internally.
  FWriter.Write('event: ' + AEventName + #10 + 'data: ' + ADataJson + #10 + #10);
end;

procedure THorseAISSETransport.Publish(const AEvent: TAIEvent);
begin
  WriteFrame(SSEEventName(AEvent.Kind), JsonForEvent(AEvent));
end;

procedure THorseAISSETransport.Complete;
begin
  if FClosed then
    Exit;
  // A done event is only written if the adapter did not already emit one;
  // this method is the catch-all terminal flush. Guarded by FClosed to keep
  // it idempotent.
  FClosed := True;
  if (FWriter <> nil) and FWriter.IsConnected then
    FWriter.Flush;
end;

procedure THorseAISSETransport.Cancel(const AReason: string);
var
  LJson: string;
begin
  if FClosed then
    Exit;
  LJson := '{"code":"cancelled","message":"' + JsonEscape(AReason) + '"}';
  WriteFrame('error', LJson);
  FClosed := True;
end;

{ THorseAISSEEventSink }

constructor THorseAISSEEventSink.Create(const ATransport: IAIStreamTransport;
                                        const AManager: IHorseAIStreamManager;
                                        AState: THorseAIStreamState);
begin
  inherited Create;
  FTransport := ATransport;
  FManager := AManager;
  FState := AState;
end;

procedure THorseAISSEEventSink.Receive(const AEvent: TAIEvent);
begin
  // Hot path. One shouldAbort check per event folds the two signals:
  // per-stream cancel (DELETE /streams/:id) and Horse.IsShuttingDown.
  if FManager.ShouldAbort(FState) then
    raise EHorseAIStreamAborted.Create('stream aborted');
  if not FTransport.IsConnected then
    raise EHorseAIStreamAborted.Create('client disconnected');
  FTransport.Publish(AEvent);
end;

{ THorseAIStreamSession }

constructor THorseAIStreamSession.Create(const AManager: IHorseAIStreamManager;
                                         const AProvider: IAIProvider;
                                         AState: THorseAIStreamState);
begin
  inherited Create;
  FManager := AManager;
  FProvider := AProvider;
  FState := AState;
end;

procedure THorseAIStreamSession.Run(const AWriter: IHorseStreamWriter);
var
  LTransport: IAIStreamTransport;
  LSink: IAIEventSink;
begin
  LTransport := THorseAISSETransport.Create(AWriter, FState.StreamId);
  LSink := THorseAISSEEventSink.Create(LTransport, FManager, FState);
  try
    try
      FProvider.Stream(FState.Request, LSink);
    except
      on E: EHorseAIStreamAborted do
        // Sink aborted (ShouldAbort fired, or writer disconnected). Cancel
        // writes an error frame iff the writer still connects -- idempotent
        // and safe either way; the worst case is a silent drop on a dead
        // connection.
        LTransport.Cancel(E.Message);
      on E: Exception do
        LTransport.Cancel(E.ClassName + ': ' + E.Message);
    end;
  finally
    LTransport.Complete;
  end;
end;

// ---------------------------------------------------------------------------
// Route handler. Plain unit-scope procedure -- works on both compilers.
// Uses the default manager + registry; alternative route sets that bind
// to a non-default manager can be written by analogy.
// ---------------------------------------------------------------------------
procedure HandleStreamGet(Req: THorseRequest; Res: THorseResponse);
var
  LStreamId: string;
  LState: THorseAIStreamState;
  LProvider: IAIProvider;
  LSession: THorseAIStreamSession;
begin
  if THorse.IsShuttingDown then
  begin
    Res.Status(503).Send('server is shutting down');
    Exit;
  end;

  LStreamId := Req.Params['id'];
  if LStreamId = '' then
  begin
    Res.Status(400).Send('missing stream id');
    Exit;
  end;

  if not THorseAIStreamManager.Default.TryAttach(LStreamId, LState) then
  begin
    // Discriminate: unknown vs already-attached.
    if THorseAIStreamManager.Default.TryGetState(LStreamId, LState) then
      Res.Status(409).Send('stream already attached')
    else
      Res.Status(404).Send('stream not found');
    Exit;
  end;

  try
    try
      LProvider := THorseAIProviderRegistry.Default.GetProvider(LState.ProviderName);
    except
      on E: Exception do
      begin
        THorseAIStreamManager.Default.MarkTerminal(LStreamId);
        THorseAIStreamManager.Default.Remove(LStreamId);
        Res.Status(500).Send('provider lookup failed: ' + E.Message);
        Exit;
      end;
    end;

    LSession := THorseAIStreamSession.Create(THorseAIStreamManager.Default, LProvider, LState);
    try
      Res.ContentType('text/event-stream; charset=utf-8');
      // No further status/header writes after SendStream begins -- the
      // writer flushes the headers on its first Write.
      Res.SendStream(LSession.Run);
    finally
      LSession.Free;
    end;
  finally
    THorseAIStreamManager.Default.MarkTerminal(LStreamId);
    THorseAIStreamManager.Default.Remove(LStreamId);
  end;
end;

// ---------------------------------------------------------------------------
// DELETE handler. Flips the stream's cancel flag via Manager.Cancel. The
// state's sink-polling path (ShouldAbort in Receive) picks it up on the
// next event from the adapter; the adapter then unwinds through the
// session's catch, Transport.Cancel writes an "event: error" / "cancelled"
// frame, and the GET handler returns.
//
// Latency semantics: cancellation takes effect on the next upstream event.
// For active streams Anthropic/OpenAI/Gemini emit text deltas roughly
// every few tens of milliseconds, so the user-visible latency is small.
// For a stream that is mid-reasoning and emits nothing, cancellation is
// deferred until the next provider output (keep-alive or next delta).
// Forcible upstream socket abort is a v2 improvement -- the hook pattern
// would add a TAIAbortHook on the state, registered by each adapter at
// Stream-entry and invoked under Manager.Cancel. Not implemented here to
// keep v1 contained; see horse-ai-decision.md (task #11).
//
// Idempotent and safe to call from any Horse worker thread: Manager.Cancel
// grabs its own lock and flips the state's TInterlocked flag; calling it
// twice or on an already-terminal stream is a no-op.
// ---------------------------------------------------------------------------
procedure HandleStreamDelete(Req: THorseRequest; Res: THorseResponse);
var
  LStreamId: string;
begin
  LStreamId := Req.Params['id'];
  if LStreamId = '' then
  begin
    Res.Status(400).Send('missing stream id');
    Exit;
  end;
  if THorseAIStreamManager.Default.Cancel(LStreamId) then
    Res.Status(202).Send('cancel accepted')
  else
    Res.Status(404).Send('stream not found');
end;

{ THorseAI }

class procedure THorseAI.RegisterSSERoutes(const ABasePath: string);
var
  LPath: string;
begin
  LPath := ABasePath;
  if (LPath <> '') and (LPath[Length(LPath)] = '/') then
    SetLength(LPath, Length(LPath) - 1);
  THorse.Get(LPath + '/streams/:id', HandleStreamGet);
  THorse.Delete(LPath + '/streams/:id', HandleStreamDelete);
end;

class function THorseAI.Manager: IHorseAIStreamManager;
begin
  Result := THorseAIStreamManager.Default;
end;

class function THorseAI.Registry: IAIProviderRegistry;
begin
  Result := THorseAIProviderRegistry.Default;
end;

end.
