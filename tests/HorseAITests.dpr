program HorseAITests;

{$APPTYPE CONSOLE}
{$IF DEFINED(FPC)}{$MODE DELPHI}{$H+}{$ENDIF}

{
  horse-ai conformance tests
  ==========================
  Destination: horse-ai/tests/HorseAITests.dpr

  Covers the surface that can be tested in-process without a live upstream:
  Horse.AI.Internal (JSON helpers + SSE parser), Horse.AI.Provider (registry
  + case-insensitive lookup + duplicate rejection), Horse.AI.StreamManager
  (lifecycle transitions, cancellation, graceful-shutdown abort). The
  adapter wire shapes (Anthropic/OpenAI/Gemini) need a real API key and
  network access to validate end-to-end -- those are manual against the
  samples, not covered here.

  No DUnitX dependency: plain Writeln + a failure counter + non-zero exit.
  Same style as horse-jsonrpc/tests/HorseJsonRpcTests.dpr. Compiles on
  both Delphi and FPC via tests/build-fpc.sh for the FPC path.
}

uses
{$IF DEFINED(FPC)}
  {$IF DEFINED(UNIX)}cthreads,{$ENDIF}
  SysUtils,
  Classes,
{$ELSE}
  System.SysUtils,
  System.Classes,
{$IFEND}
  Horse.AI.Types,
  Horse.AI.Internal,
  Horse.AI.Provider,
  Horse.AI.StreamManager;

var
  GTotal: Integer = 0;
  GFailures: Integer = 0;

procedure Ok(const AWhat: string);
begin
  Inc(GTotal);
  Writeln('ok   ', AWhat);
end;

procedure Fail(const AWhat, ADetail: string);
begin
  Inc(GTotal);
  Inc(GFailures);
  Writeln('FAIL ', AWhat, '  --  ', ADetail);
end;

procedure AssertEqualStr(const AWhat, AExpected, AActual: string);
begin
  if AExpected = AActual then
    Ok(AWhat)
  else
    Fail(AWhat, 'expected "' + AExpected + '", got "' + AActual + '"');
end;

procedure AssertEqualInt(const AWhat: string; AExpected, AActual: Int64);
begin
  if AExpected = AActual then
    Ok(AWhat)
  else
    Fail(AWhat, 'expected ' + IntToStr(AExpected) + ', got ' + IntToStr(AActual));
end;

procedure AssertTrue(const AWhat: string; ACond: Boolean);
begin
  if ACond then Ok(AWhat) else Fail(AWhat, 'condition was false');
end;

procedure AssertFalse(const AWhat: string; ACond: Boolean);
begin
  if not ACond then Ok(AWhat) else Fail(AWhat, 'condition was true');
end;

// ---------------------------------------------------------------------------
// Capture sink -- records every Receive for later inspection.
// ---------------------------------------------------------------------------
type
  TCaptureSink = class(TInterfacedObject, IAIEventSink)
  private
    FEvents: array of TAIEvent;
    FCount: Integer;
  public
    procedure Receive(const AEvent: TAIEvent);
    function Count: Integer;
    function Event(AIndex: Integer): TAIEvent;
  end;

procedure TCaptureSink.Receive(const AEvent: TAIEvent);
begin
  if Length(FEvents) <= FCount then
    SetLength(FEvents, Length(FEvents) + 16);
  FEvents[FCount] := AEvent;
  Inc(FCount);
end;

function TCaptureSink.Count: Integer;
begin
  Result := FCount;
end;

function TCaptureSink.Event(AIndex: Integer): TAIEvent;
begin
  Result := FEvents[AIndex];
end;

// ---------------------------------------------------------------------------
// Minimal IAIProvider stub for registry tests.
// ---------------------------------------------------------------------------
type
  TStubProvider = class(TInterfacedObject, IAIProvider)
  private
    FName: string;
  public
    constructor Create(const AName: string);
    function Name: string;
    function SupportsStreaming: Boolean;
    procedure Stream(const ARequest: TAIRequest; const ASink: IAIEventSink);
  end;

constructor TStubProvider.Create(const AName: string);
begin
  inherited Create;
  FName := AName;
end;

function TStubProvider.Name: string;
begin
  Result := FName;
end;

function TStubProvider.SupportsStreaming: Boolean;
begin
  Result := True;
end;

procedure TStubProvider.Stream(const ARequest: TAIRequest; const ASink: IAIEventSink);
var
  LEvt: TAIEvent;
begin
  FillChar(LEvt, SizeOf(LEvt), 0);
  LEvt.Kind := ekDone;
  LEvt.FinishReason := 'stop';
  ASink.Receive(LEvt);
end;

// ---------------------------------------------------------------------------
// SSE event handler stub -- records (event-name, data) pairs the parser
// emits.
// ---------------------------------------------------------------------------
type
  TSSECapture = class
  private
    FNames: array of string;
    FDatas: array of string;
    FCount: Integer;
  public
    procedure Handle(const AEventName, AData: string);
    function Count: Integer;
    function EventName(AIndex: Integer): string;
    function EventData(AIndex: Integer): string;
    procedure HandleThatThrows(const AEventName, AData: string);
  end;

procedure TSSECapture.Handle(const AEventName, AData: string);
begin
  if Length(FNames) <= FCount then
  begin
    SetLength(FNames, Length(FNames) + 16);
    SetLength(FDatas, Length(FDatas) + 16);
  end;
  FNames[FCount] := AEventName;
  FDatas[FCount] := AData;
  Inc(FCount);
end;

procedure TSSECapture.HandleThatThrows(const AEventName, AData: string);
begin
  raise Exception.Create('intentional abort');
end;

function TSSECapture.Count: Integer;
begin
  Result := FCount;
end;

function TSSECapture.EventName(AIndex: Integer): string;
begin
  Result := FNames[AIndex];
end;

function TSSECapture.EventData(AIndex: Integer): string;
begin
  Result := FDatas[AIndex];
end;

// ---------------------------------------------------------------------------
// Test helpers -- feed string bytes into a stream.
// ---------------------------------------------------------------------------
procedure WriteStringToStream(AStream: TStream; const AText: string);
var
  LBytes: TBytes;
begin
  LBytes := TEncoding.UTF8.GetBytes(AText);
  AStream.Write(LBytes[0], Length(LBytes));
end;

// ===========================================================================
// Test suites
// ===========================================================================

procedure TestJsonHelpers;
var
  LObj, LChild: TAIJsonObj;
begin
  Writeln('-- Horse.AI.Internal JSON helpers');

  AssertEqualStr('escape plain', 'hello', AIJsonEscape('hello'));
  AssertEqualStr('escape quote', '\"hi\"', AIJsonEscape('"hi"'));
  AssertEqualStr('escape backslash', 'a\\b', AIJsonEscape('a\b'));
  AssertEqualStr('escape newline', 'a\nb', AIJsonEscape('a' + #10 + 'b'));
  AssertEqualStr('escape unicode low', '\u0001', AIJsonEscape(#1));

  LObj := AIParseJsonObject('{"name":"foo","n":42,"nested":{"k":"v"}}');
  try
    AssertTrue('parse returns non-nil', LObj <> nil);
    AssertEqualStr('get string', 'foo', AIJsonGetString(LObj, 'name'));
    AssertEqualInt('get int', 42, AIJsonGetInt64(LObj, 'n'));
    AssertEqualStr('missing default', 'x', AIJsonGetString(LObj, 'missing', 'x'));
    LChild := AIJsonGetObject(LObj, 'nested');
    AssertTrue('nested object', LChild <> nil);
    AssertEqualStr('nested string', 'v', AIJsonGetString(LChild, 'k'));
  finally
    LObj.Free;
  end;

  AssertTrue('parse garbage returns nil', AIParseJsonObject('not json at all') = nil);
  AssertTrue('parse array returns nil', AIParseJsonObject('[1,2]') = nil);
end;

procedure TestSSEParser;
var
  LCapture: TSSECapture;
  LStream: TAISSEParserStream;
begin
  Writeln('-- Horse.AI.Internal.TAISSEParserStream');

  // Case 1: single event delivered in one write.
  LCapture := TSSECapture.Create;
  LStream := TAISSEParserStream.Create(LCapture.Handle);
  try
    WriteStringToStream(LStream, 'event: hello' + #10 + 'data: {"x":1}' + #10 + #10);
    AssertEqualInt('one event parsed', 1, LCapture.Count);
    AssertEqualStr('event name', 'hello', LCapture.EventName(0));
    AssertEqualStr('event data', '{"x":1}', LCapture.EventData(0));
  finally
    LStream.Free;
    LCapture.Free;
  end;

  // Case 2: event name omitted -> parser substitutes 'message' (OpenAI style).
  LCapture := TSSECapture.Create;
  LStream := TAISSEParserStream.Create(LCapture.Handle);
  try
    WriteStringToStream(LStream, 'data: {"y":2}' + #10 + #10);
    AssertEqualInt('event-less: one event', 1, LCapture.Count);
    AssertEqualStr('event-less: name defaults', 'message', LCapture.EventName(0));
    AssertEqualStr('event-less: data', '{"y":2}', LCapture.EventData(0));
  finally
    LStream.Free;
    LCapture.Free;
  end;

  // Case 3: multiple events in one chunk.
  LCapture := TSSECapture.Create;
  LStream := TAISSEParserStream.Create(LCapture.Handle);
  try
    WriteStringToStream(LStream,
      'event: a' + #10 + 'data: 1' + #10 + #10 +
      'event: b' + #10 + 'data: 2' + #10 + #10 +
      'event: c' + #10 + 'data: 3' + #10 + #10);
    AssertEqualInt('three events in one write', 3, LCapture.Count);
    AssertEqualStr('first', 'a', LCapture.EventName(0));
    AssertEqualStr('second', 'b', LCapture.EventName(1));
    AssertEqualStr('third', 'c', LCapture.EventName(2));
  finally
    LStream.Free;
    LCapture.Free;
  end;

  // Case 4: event split across two writes (byte-boundary robustness).
  LCapture := TSSECapture.Create;
  LStream := TAISSEParserStream.Create(LCapture.Handle);
  try
    WriteStringToStream(LStream, 'event: split' + #10 + 'data: {"a":');
    AssertEqualInt('partial: no events yet', 0, LCapture.Count);
    WriteStringToStream(LStream, '1}' + #10 + #10);
    AssertEqualInt('partial: completed after second write', 1, LCapture.Count);
    AssertEqualStr('partial: data complete', '{"a":1}', LCapture.EventData(0));
  finally
    LStream.Free;
    LCapture.Free;
  end;

  // Case 5: CRLF line endings are normalised.
  LCapture := TSSECapture.Create;
  LStream := TAISSEParserStream.Create(LCapture.Handle);
  try
    WriteStringToStream(LStream, 'event: crlf' + #13#10 + 'data: ok' + #13#10 + #13#10);
    AssertEqualInt('crlf: one event', 1, LCapture.Count);
    AssertEqualStr('crlf: name', 'crlf', LCapture.EventName(0));
    AssertEqualStr('crlf: data', 'ok', LCapture.EventData(0));
  finally
    LStream.Free;
    LCapture.Free;
  end;

  // Case 6: handler exception latches FAborted; subsequent writes are no-ops.
  LCapture := TSSECapture.Create;
  LStream := TAISSEParserStream.Create(LCapture.HandleThatThrows);
  try
    WriteStringToStream(LStream, 'event: boom' + #10 + 'data: 1' + #10 + #10);
    AssertTrue('abort latched', LStream.Aborted);
    AssertEqualStr('abort message', 'intentional abort', LStream.AbortMessage);
    WriteStringToStream(LStream, 'event: after' + #10 + 'data: 2' + #10 + #10);
    AssertEqualInt('post-abort writes ignored', 0, LCapture.Count);
  finally
    LStream.Free;
    LCapture.Free;
  end;
end;

procedure TestProviderRegistry;
var
  LReg: IAIProviderRegistry;
  LProv: IAIProvider;
  LNames: TArray<string>;
  LRaised: Boolean;
begin
  Writeln('-- Horse.AI.Provider registry');

  LReg := THorseAIProviderRegistry.Create;

  LReg.RegisterProvider(TStubProvider.Create('Anthropic'));
  LReg.RegisterProvider(TStubProvider.Create('openai'));

  AssertTrue('get by exact case', LReg.TryGetProvider('Anthropic', LProv));
  AssertEqualStr('provider name preserved', 'Anthropic', LProv.Name);

  AssertTrue('get case-insensitive lower', LReg.TryGetProvider('anthropic', LProv));
  AssertTrue('get case-insensitive upper', LReg.TryGetProvider('ANTHROPIC', LProv));
  AssertTrue('get other provider', LReg.TryGetProvider('openai', LProv));
  AssertFalse('unknown provider', LReg.TryGetProvider('gemini', LProv));

  LNames := LReg.ProviderNames;
  AssertEqualInt('two providers listed', 2, Length(LNames));

  LRaised := False;
  try
    LReg.RegisterProvider(TStubProvider.Create('anthropic'));
  except
    on E: EHorseAIProviderDuplicate do LRaised := True;
  end;
  AssertTrue('duplicate rejected', LRaised);
end;

procedure TestStreamManagerLifecycle;
var
  LMgr: IHorseAIStreamManager;
  LReq: TAIRequest;
  LId, LId2: string;
  LState: THorseAIStreamState;
begin
  Writeln('-- Horse.AI.StreamManager lifecycle');

  LMgr := THorseAIStreamManager.Create;
  FillChar(LReq, SizeOf(LReq), 0);
  LReq.Model := 'test-model';

  LId := LMgr.CreateStream('anthropic', LReq);
  AssertTrue('id non-empty', LId <> '');
  AssertTrue('id prefix strm_', (Length(LId) > 5) and (Copy(LId, 1, 5) = 'strm_'));
  AssertEqualInt('count 1', 1, LMgr.Count);

  LId2 := LMgr.CreateStream('anthropic', LReq);
  AssertTrue('two distinct ids', LId <> LId2);
  AssertEqualInt('count 2', 2, LMgr.Count);

  AssertTrue('attach first', LMgr.TryAttach(LId, LState));
  AssertTrue('state present', LState <> nil);
  AssertTrue('status is active', LState.Status = ssActive);

  AssertFalse('second attach fails', LMgr.TryAttach(LId, LState));

  AssertTrue('cancel known id', LMgr.Cancel(LId));
  AssertTrue('attached state reports cancelled', LMgr.TryGetState(LId, LState) and LState.IsCancelled);

  AssertFalse('cancel unknown id', LMgr.Cancel('strm_does_not_exist'));

  AssertTrue('remove known', LMgr.Remove(LId));
  AssertFalse('remove unknown', LMgr.Remove(LId));
  AssertEqualInt('one left', 1, LMgr.Count);

  // ShouldAbort folds state.IsCancelled with THorse.IsShuttingDown. We can
  // only test the state-cancel leg here (IsShuttingDown is a Horse class
  // property; not toggled in this test program).
  AssertTrue('attach second', LMgr.TryAttach(LId2, LState));
  AssertFalse('not cancelled', THorseAIStreamManager(LMgr).ShouldAbort(LState));
  LState.Cancel;
  AssertTrue('cancelled -> ShouldAbort true', THorseAIStreamManager(LMgr).ShouldAbort(LState));
  LMgr.Remove(LId2);
end;

procedure TestStreamIdUniqueness;
var
  LMgr: IHorseAIStreamManager;
  LReq: TAIRequest;
  LIds: array of string;
  LIndex, LInner, LN: Integer;
begin
  Writeln('-- Horse.AI.StreamManager id uniqueness');

  LN := 64;
  LMgr := THorseAIStreamManager.Create;
  FillChar(LReq, SizeOf(LReq), 0);
  SetLength(LIds, LN);
  for LIndex := 0 to LN - 1 do
    LIds[LIndex] := LMgr.CreateStream('anthropic', LReq);

  // Pairwise comparison is cheap for small N and avoids introducing a hash
  // set dependency.
  for LIndex := 0 to LN - 1 do
    for LInner := LIndex + 1 to LN - 1 do
      if LIds[LIndex] = LIds[LInner] then
      begin
        Fail('id uniqueness', 'collision at ' + IntToStr(LIndex) + '/' + IntToStr(LInner));
        Exit;
      end;
  Ok('ids unique across ' + IntToStr(LN) + ' creates');
end;

// ===========================================================================

begin
  try
    TestJsonHelpers;
    TestSSEParser;
    TestProviderRegistry;
    TestStreamManagerLifecycle;
    TestStreamIdUniqueness;

    Writeln;
    Writeln('ran: ', GTotal, '  failures: ', GFailures);
    if GFailures > 0 then
      ExitCode := 1;
  except
    on E: Exception do
    begin
      Writeln('ABORT ', E.ClassName, ': ', E.Message);
      ExitCode := 2;
    end;
  end;
end.
