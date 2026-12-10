unit Horse.AI.StreamManager;

{$IF DEFINED(FPC)}{$MODE DELPHI}{$H+}{$ENDIF}

// =============================================================================
//  horse-ai -- stream lifecycle + cancellation + graceful-shutdown hook
//  -----------------------------------------------------------------------------
//  Load-bearing unit. Owns the lifetime of every in-flight generation. The
//  SSE transport (task #5) borrows state from here; the Anthropic/OpenAI/
//  Gemini adapters (tasks #6, #8) run under one of these states; DELETE
//  /streams/:id (task #7) flips the cancel flag here.
//
//  Lifecycle (Model A -- lazy start)
//    1. POST /rpc with ai.chat (or POST /ai/chat direct) hands the request to
//       CreateStream(). We record the request, generate a stream id, mark it
//       ssPending. No adapter runs yet. No buffer is allocated. Returns id.
//    2. GET /streams/:id lands at the SSE transport. It calls TryAttach, which
//       atomically promotes ssPending to ssActive. If the id is unknown or
//       already attached, the transport refuses the GET (404 / 409).
//    3. The transport invokes the adapter inline on the same request thread.
//       Events flow through an IAIEventSink that writes SSE frames. The
//       adapter blocks the request thread for the generation's duration --
//       that is exactly what makes the stream count against Horse's
//       ActiveRequests. No separate worker thread; no event queue.
//    4. On terminal event (ekDone or ekError) the transport MarkTerminal's
//       the state and Remove's it.
//
//  Cancellation
//    DELETE /streams/:id takes the manager lock and flips the state's
//    FCancelled flag via TInterlocked. The sink polls IsCancelled on every
//    Receive and raises an abort; the adapter catches it, emits ekError
//    ('cancelled'), and returns. Closing the upstream HTTP connection is the
//    adapter's job -- the manager neither holds it nor needs to.
//
//  Graceful shutdown
//    Open SSE streams already count toward THorseCore.ActiveRequests because
//    SendStream blocks the handler thread. What Horse cannot do on its own is
//    tell active generations to STOP: an Anthropic stream can take minutes,
//    and a 30 s StopListenGraceful window won't naturally drain it. The sink
//    checks THorse.IsShuttingDown (class property) on every Receive and
//    treats it like a cancel. The app's shutdown path should also call
//    Manager.CancelAll before invoking StopListenGraceful -- that flips every
//    state's FCancelled under one lock pass, so the sink's next IsCancelled
//    poll fires immediately regardless of whether IsShuttingDown has been
//    read yet.
//
//  Thread-safety
//    One FLock (TCriticalSection) guards the TObjectDictionary. FCancelled is
//    TInterlocked.Exchange, lock-free on the fast path. Status transitions
//    are monotonic (ssPending -> ssActive -> ssTerminal), so readers that
//    hold a state reference see a consistent snapshot without further
//    synchronisation. Manager is safe to call from any thread -- which is
//    the CrossSocket contract and the graceful-shutdown caller's expectation.
// =============================================================================

interface

uses
{$IF DEFINED(FPC)}
  SysUtils,
  Classes,
  SyncObjs,
  DateUtils,
  Generics.Collections,
{$ELSE}
  System.SysUtils,
  System.Classes,
  System.SyncObjs,
  System.DateUtils,
  System.Generics.Collections,
{$IFEND}
  Horse,
  Horse.AI.Types,
  Horse.AI.Provider;

type
  EHorseAIStream              = class(Exception);
  EHorseAIStreamNotFound      = class(EHorseAIStream);
  EHorseAIStreamAlreadyActive = class(EHorseAIStream);

  TAIStreamStatus = (ssPending, ssActive, ssTerminal);

  // ---------------------------------------------------------------------------
  // THorseAIStreamState
  //
  // One instance per stream. Owned by the manager's TObjectDictionary. The
  // state exposes the request params the adapter needs, the provider name
  // for registry lookup, the current status for lifecycle gating, and the
  // cancel flag the sink polls.
  //
  // Callers hold references only while they are actively driving the stream
  // (the SSE transport's SendStream callback, or the DELETE handler
  // transiently). Nothing else keeps a reference across Remove.
  // ---------------------------------------------------------------------------
  THorseAIStreamState = class
  strict private
    FStreamId: string;
    FProviderName: string;
    FRequest: TAIRequest;
    FStatus: TAIStreamStatus;
    FCancelled: Integer;
    FCreatedAt: TDateTime;
    FAttachedAt: TDateTime;
    FTerminalAt: TDateTime;
  public
    constructor Create(const AStreamId, AProviderName: string; const ARequest: TAIRequest);

    property StreamId: string read FStreamId;
    property ProviderName: string read FProviderName;
    property Request: TAIRequest read FRequest;
    property Status: TAIStreamStatus read FStatus;
    property CreatedAt: TDateTime read FCreatedAt;
    property AttachedAt: TDateTime read FAttachedAt;
    property TerminalAt: TDateTime read FTerminalAt;

    function IsCancelled: Boolean;
    procedure Cancel;

    // Status transitions. The manager wraps these in its lock so concurrent
    // Attach attempts see one winner; direct callers should not invoke these
    // except via the manager's TryAttach / MarkTerminal methods.
    function TryTransitionToActive: Boolean;
    procedure TransitionToTerminal;
  end;

  // ---------------------------------------------------------------------------
  // IHorseAIStreamManager -- process-wide lifecycle registry.
  //
  // CreateStream             ssPending entry, returns new stream id (strm_...).
  // TryGetState              lookup; does NOT transition.
  // TryAttach                ssPending -> ssActive, atomic. Returns false if
  //                          unknown or already attached. Transport calls this
  //                          at the top of the SSE route handler.
  // Cancel                   flips FCancelled on one state; safe if already
  //                          terminal. Returns true iff the state existed.
  // CancelAll                flips FCancelled on every state. Shutdown hook.
  // MarkTerminal             ssActive -> ssTerminal. Called by the transport
  //                          on either ekDone or ekError (or an unhandled
  //                          exception from the adapter).
  // Remove                   purge. Normally invoked by the transport once
  //                          MarkTerminal'd. Safe to call for pending ids
  //                          (used by PurgeExpiredPending).
  // PurgeExpiredPending      sweep -- ssPending older than PendingTTLSeconds
  //                          is removed. The transport can call this on a
  //                          timer, or it can run lazily on CreateStream.
  // Count                    diagnostic.
  // ---------------------------------------------------------------------------
  IHorseAIStreamManager = interface
    ['{D4E5F6A7-8901-4BCD-EF01-234567890123}']
    function CreateStream(const AProviderName: string; const ARequest: TAIRequest): string;
    function TryGetState(const AStreamId: string; out AState: THorseAIStreamState): Boolean;
    function TryAttach(const AStreamId: string; out AState: THorseAIStreamState): Boolean;
    function Cancel(const AStreamId: string): Boolean;
    procedure CancelAll;
    function MarkTerminal(const AStreamId: string): Boolean;
    function Remove(const AStreamId: string): Boolean;
    function PurgeExpiredPending: Integer;
    function Count: Integer;
    function PendingTTLSeconds: Integer;
    procedure SetPendingTTLSeconds(AValue: Integer);
  end;

  THorseAIStreamManager = class(TInterfacedObject, IHorseAIStreamManager)
  strict private
    FLock: TCriticalSection;
    FStreams: TObjectDictionary<string, THorseAIStreamState>;
    FPendingTTLSeconds: Integer;
    function NewStreamId: string;
  public
    constructor Create;
    destructor Destroy; override;

    function CreateStream(const AProviderName: string; const ARequest: TAIRequest): string;
    function TryGetState(const AStreamId: string; out AState: THorseAIStreamState): Boolean;
    function TryAttach(const AStreamId: string; out AState: THorseAIStreamState): Boolean;
    function Cancel(const AStreamId: string): Boolean;
    procedure CancelAll;
    function MarkTerminal(const AStreamId: string): Boolean;
    function Remove(const AStreamId: string): Boolean;
    function PurgeExpiredPending: Integer;
    function Count: Integer;
    function PendingTTLSeconds: Integer;
    procedure SetPendingTTLSeconds(AValue: Integer);

    // Convenience for sinks: true iff the stream is cancelled OR Horse is
    // shutting down. Centralising the two signals avoids having every sink
    // reach for THorse.IsShuttingDown directly.
    function ShouldAbort(const AState: THorseAIStreamState): Boolean;

    class function Default: IHorseAIStreamManager;
  end;

const
  DEFAULT_PENDING_TTL_SECONDS = 300;

implementation

var
  GDefaultManager: IHorseAIStreamManager;

{ THorseAIStreamState }

constructor THorseAIStreamState.Create(const AStreamId, AProviderName: string; const ARequest: TAIRequest);
begin
  inherited Create;
  FStreamId := AStreamId;
  FProviderName := AProviderName;
  FRequest := ARequest;
  FStatus := ssPending;
  FCancelled := 0;
  FCreatedAt := Now;
end;

function THorseAIStreamState.IsCancelled: Boolean;
begin
  // Atomic read: comparing against 0 is sufficient since we only ever write 1.
  // FPC 3.2.2 has no TInterlocked class in SyncObjs (added in trunk 3.3.1+);
  // we use the free System.InterlockedCompareExchange function there. Delphi
  // keeps the TInterlocked class path -- it works on all targets including
  // Linux/macOS, unlike the Winapi.Windows free function on that side.
{$IF DEFINED(FPC)}
  Result := InterlockedCompareExchange(FCancelled, 0, 0) <> 0;
{$ELSE}
  Result := TInterlocked.CompareExchange(FCancelled, 0, 0) <> 0;
{$IFEND}
end;

procedure THorseAIStreamState.Cancel;
begin
{$IF DEFINED(FPC)}
  InterlockedExchange(FCancelled, 1);
{$ELSE}
  TInterlocked.Exchange(FCancelled, 1);
{$IFEND}
end;

function THorseAIStreamState.TryTransitionToActive: Boolean;
begin
  // Caller holds the manager lock. We don't lock here to avoid lock recursion.
  if FStatus = ssPending then
  begin
    FStatus := ssActive;
    FAttachedAt := Now;
    Result := True;
  end
  else
    Result := False;
end;

procedure THorseAIStreamState.TransitionToTerminal;
begin
  // Caller holds the manager lock. Monotonic -- Terminal is the end state.
  FStatus := ssTerminal;
  FTerminalAt := Now;
end;

{ THorseAIStreamManager }

constructor THorseAIStreamManager.Create;
begin
  inherited Create;
  FLock := TCriticalSection.Create;
  FStreams := TObjectDictionary<string, THorseAIStreamState>.Create([doOwnsValues]);
  FPendingTTLSeconds := DEFAULT_PENDING_TTL_SECONDS;
end;

destructor THorseAIStreamManager.Destroy;
begin
  // At shutdown any remaining states are freed by the dict's [doOwnsValues].
  // We do NOT emit cancellation events here -- consumers that care should
  // have called CancelAll before destroying the manager.
  FStreams.Free;
  FLock.Free;
  inherited Destroy;
end;

function THorseAIStreamManager.NewStreamId: string;
var
  LGuid: TGUID;
  LRaw: string;
begin
  // 'strm_' + 32 lowercase hex chars (GUID with braces + hyphens stripped).
  CreateGUID(LGuid);
  LRaw := GUIDToString(LGuid);          // '{XXXXXXXX-XXXX-XXXX-XXXX-XXXXXXXXXXXX}'
  LRaw := StringReplace(LRaw, '{', '', [rfReplaceAll]);
  LRaw := StringReplace(LRaw, '}', '', [rfReplaceAll]);
  LRaw := StringReplace(LRaw, '-', '', [rfReplaceAll]);
  Result := 'strm_' + LowerCase(LRaw);
end;

function THorseAIStreamManager.CreateStream(const AProviderName: string; const ARequest: TAIRequest): string;
var
  LState: THorseAIStreamState;
begin
  if AProviderName = '' then
    raise EHorseAIStream.Create('CreateStream: AProviderName is empty');
  FLock.Acquire;
  try
    repeat
      Result := NewStreamId;
    until not FStreams.ContainsKey(Result);
    LState := THorseAIStreamState.Create(Result, AProviderName, ARequest);
    FStreams.Add(Result, LState);
  finally
    FLock.Release;
  end;
end;

function THorseAIStreamManager.TryGetState(const AStreamId: string; out AState: THorseAIStreamState): Boolean;
begin
  FLock.Acquire;
  try
    Result := FStreams.TryGetValue(AStreamId, AState);
    if not Result then
      AState := nil;
  finally
    FLock.Release;
  end;
end;

function THorseAIStreamManager.TryAttach(const AStreamId: string; out AState: THorseAIStreamState): Boolean;
begin
  FLock.Acquire;
  try
    Result := FStreams.TryGetValue(AStreamId, AState);
    if not Result then
    begin
      AState := nil;
      Exit;
    end;
    Result := AState.TryTransitionToActive;
    if not Result then
      AState := nil;
  finally
    FLock.Release;
  end;
end;

function THorseAIStreamManager.Cancel(const AStreamId: string): Boolean;
var
  LState: THorseAIStreamState;
begin
  FLock.Acquire;
  try
    Result := FStreams.TryGetValue(AStreamId, LState);
    if Result then
      LState.Cancel;
  finally
    FLock.Release;
  end;
end;

procedure THorseAIStreamManager.CancelAll;
var
  LPair: TPair<string, THorseAIStreamState>;
begin
  FLock.Acquire;
  try
    for LPair in FStreams do
      LPair.Value.Cancel;
  finally
    FLock.Release;
  end;
end;

function THorseAIStreamManager.MarkTerminal(const AStreamId: string): Boolean;
var
  LState: THorseAIStreamState;
begin
  FLock.Acquire;
  try
    Result := FStreams.TryGetValue(AStreamId, LState);
    if Result then
      LState.TransitionToTerminal;
  finally
    FLock.Release;
  end;
end;

function THorseAIStreamManager.Remove(const AStreamId: string): Boolean;
begin
  FLock.Acquire;
  try
    Result := FStreams.ContainsKey(AStreamId);
    if Result then
      FStreams.Remove(AStreamId);  // [doOwnsValues] frees the state
  finally
    FLock.Release;
  end;
end;

function THorseAIStreamManager.PurgeExpiredPending: Integer;
var
  LPair: TPair<string, THorseAIStreamState>;
  LDoomed: TList<string>;
  LKey: string;
  LNow: TDateTime;
begin
  Result := 0;
  LDoomed := TList<string>.Create;
  try
    FLock.Acquire;
    try
      LNow := Now;
      for LPair in FStreams do
        if (LPair.Value.Status = ssPending) and
           (SecondsBetween(LNow, LPair.Value.CreatedAt) >= FPendingTTLSeconds) then
          LDoomed.Add(LPair.Key);
      for LKey in LDoomed do
        FStreams.Remove(LKey);
      Result := LDoomed.Count;
    finally
      FLock.Release;
    end;
  finally
    LDoomed.Free;
  end;
end;

function THorseAIStreamManager.Count: Integer;
begin
  FLock.Acquire;
  try
    Result := FStreams.Count;
  finally
    FLock.Release;
  end;
end;

function THorseAIStreamManager.PendingTTLSeconds: Integer;
begin
  Result := FPendingTTLSeconds;
end;

procedure THorseAIStreamManager.SetPendingTTLSeconds(AValue: Integer);
begin
  if AValue < 1 then
    raise EHorseAIStream.CreateFmt('SetPendingTTLSeconds: value %d must be >= 1', [AValue]);
  FPendingTTLSeconds := AValue;
end;

function THorseAIStreamManager.ShouldAbort(const AState: THorseAIStreamState): Boolean;
begin
  if AState = nil then
    Exit(True);
  Result := AState.IsCancelled or THorse.IsShuttingDown;
end;

class function THorseAIStreamManager.Default: IHorseAIStreamManager;
begin
  Result := GDefaultManager;
end;

initialization
  GDefaultManager := THorseAIStreamManager.Create;

finalization
  // Release only. The host app is expected to call CancelAll before
  // THorse.StopListenGraceful; a non-empty dict at this point means the
  // graceful drain completed and any still-held state references are
  // already past the sink's IsConnected check. [doOwnsValues] frees the
  // states when the dict dies in the manager's destructor.
  GDefaultManager := nil;

end.
