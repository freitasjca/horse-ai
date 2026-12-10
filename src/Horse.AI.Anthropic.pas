unit Horse.AI.Anthropic;

{$IF DEFINED(FPC)}{$MODE DELPHI}{$H+}{$ENDIF}

// =============================================================================
//  horse-ai -- Anthropic Messages API adapter
//  -----------------------------------------------------------------------------
//  Implements IAIProvider by streaming against
//  POST https://api.anthropic.com/v1/messages with "stream": true, parsing
//  Anthropic's SSE event stream, and forwarding TAIEvent records to the sink.
//
//  Model defaults
//    claude-opus-4-7 (changeable via TAIRequest.Model). On Opus 4.7 the
//    request body must NOT send temperature, top_p, top_k, or budget_tokens --
//    sending any returns 400. This adapter never emits them.
//
//  Wire shape the adapter understands (subset documented at
//   platform.claude.com/docs/en/build-with-claude/streaming.md):
//
//    event: message_start
//    data: {"type":"message_start","message":{"id":...,"usage":{"input_tokens":N,"output_tokens":N}}}
//
//    event: content_block_start
//    data: {"type":...,"index":I,"content_block":{"type":"text"|"thinking"|"tool_use",...}}
//
//    event: content_block_delta
//    data: {"type":...,"index":I,"delta":{"type":"text_delta"|"thinking_delta"|"input_json_delta",...}}
//
//    event: content_block_stop
//    data: {"type":...,"index":I}
//
//    event: message_delta
//    data: {"type":...,"delta":{"stop_reason":"end_turn"|"max_tokens"|"tool_use"|"stop_sequence"|"refusal"},"usage":{...}}
//
//    event: message_stop
//    data: {"type":"message_stop"}
//
//    event: error
//    data: {"type":"error","error":{"type":...,"message":...}}
//
//  Mapping to TAIEvent
//    text_delta        -> ekTextDelta
//    thinking_delta    -> ekThinkingDelta
//    content_block_start(tool_use)   -> ekToolCallStart   + remember index
//    input_json_delta  -> ekToolCallDelta (id from remembered index)
//    content_block_stop(tool_use)    -> ekToolCallComplete
//    message_start.usage              -> ekUsage (initial, input tokens)
//    message_delta.usage              -> ekUsage (final, output tokens)
//    message_delta.stop_reason        -> ekDone
//    error                            -> ekError
//
//  HTTP streaming
//    The HTTP client writes the response body into a TAnthropicSSEParserStream
//    as bytes arrive. Each Write scans for \n\n terminators and dispatches
//    complete events inline -- which calls the sink inline, which writes SSE
//    frames to the client, which delivers them as they arrive. No background
//    thread, no queue; the HTTP client's read loop drives everything.
//
//    Sink exceptions (EHorseAIStreamAborted on cancel/shutdown) are caught in
//    Write() and stored as FAborted; subsequent writes short-circuit, and the
//    outer try/except converts to a transport Cancel.
//
//  Dual-compile
//    Delphi path: System.Net.HttpClient + System.JSON.
//    FPC path:    fphttpclient + opensslsockets + fpjson/jsonparser.
//  Both compilers accept a TStream as the output body target; the Anthropic
//    stream closes TCP when done, which returns Post synchronously.
// =============================================================================

interface

uses
{$IF DEFINED(FPC)}
  SysUtils,
  Classes,
  Generics.Collections,
{$ELSE}
  System.SysUtils,
  System.Classes,
  System.Generics.Collections,
{$IFEND}
  Horse.AI.Types,
  Horse.AI.Provider;

const
  ANTHROPIC_DEFAULT_BASE_URL : string = 'https://api.anthropic.com';
  ANTHROPIC_DEFAULT_VERSION  : string = '2023-06-01';
  ANTHROPIC_DEFAULT_MODEL    : string = 'claude-opus-4-7';
  ANTHROPIC_DEFAULT_MAX_TOK  : Int64  = 1024;

type
  EHorseAIAnthropic = class(Exception);

  THorseAIAnthropic = class(TInterfacedObject, IAIProvider)
  strict private
    FApiKey: string;
    FBaseUrl: string;
    FVersion: string;
  public
    // ABaseUrl / AVersion default to ANTHROPIC_DEFAULT_*. Pass overrides only
    // for proxying or version pinning.
    constructor Create(const AApiKey: string;
                       const ABaseUrl: string = '';
                       const AVersion: string = '');
    function Name: string;
    function SupportsStreaming: Boolean;
    procedure Stream(const ARequest: TAIRequest; const ASink: IAIEventSink);
  end;

implementation

uses
{$IF DEFINED(FPC)}
  fphttpclient,
  opensslsockets,
  fpjson,
  jsonparser;
{$ELSE}
  System.Net.HttpClient,
  System.Net.URLClient,
  System.JSON;
{$IFEND}

// ---------------------------------------------------------------------------
// JSON escaping -- identical to Horse.AI.StreamTransport's; duplicated here
// so the adapter remains self-contained. Refactor into Horse.AI.Util if more
// than one adapter grows a second copy (currently only the StreamTransport
// has one, and that one is for outgoing SSE JSON -- different direction).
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

// ---------------------------------------------------------------------------
// Dual-compile JSON helpers. Scope: just enough to parse the Anthropic event
// shape. Not a general-purpose JSON facade.
// ---------------------------------------------------------------------------
{$IF DEFINED(FPC)}
type
  TAIJsonObj = TJSONObject;
  TAIJsonAny = TJSONData;
{$ELSE}
type
  TAIJsonObj = TJSONObject;
  TAIJsonAny = TJSONValue;
{$IFEND}

function ParseJsonObject(const AText: string): TAIJsonObj;
var
  LValue: TAIJsonAny;
begin
{$IF DEFINED(FPC)}
  LValue := GetJSON(AText);
{$ELSE}
  LValue := TJSONObject.ParseJSONValue(AText);
{$IFEND}
  if (LValue = nil) or not (LValue is TAIJsonObj) then
  begin
    if LValue <> nil then LValue.Free;
    Exit(nil);
  end;
  Result := TAIJsonObj(LValue);
end;

function JsonGet(const AObj: TAIJsonObj; const AName: string): TAIJsonAny;
begin
  if AObj = nil then Exit(nil);
{$IF DEFINED(FPC)}
  Result := AObj.Find(AName);
{$ELSE}
  Result := AObj.GetValue(AName);
{$IFEND}
end;

function JsonGetString(const AObj: TAIJsonObj; const AName: string; const ADefault: string = ''): string;
var
  LNode: TAIJsonAny;
begin
  LNode := JsonGet(AObj, AName);
  if LNode = nil then Exit(ADefault);
{$IF DEFINED(FPC)}
  Result := LNode.AsString;
{$ELSE}
  if LNode is TJSONString then
    Result := TJSONString(LNode).Value
  else
    Result := LNode.ToString;
{$IFEND}
end;

function JsonGetInt64(const AObj: TAIJsonObj; const AName: string; const ADefault: Int64 = 0): Int64;
var
  LNode: TAIJsonAny;
begin
  LNode := JsonGet(AObj, AName);
  if LNode = nil then Exit(ADefault);
{$IF DEFINED(FPC)}
  Result := LNode.AsInt64;
{$ELSE}
  if LNode is TJSONNumber then
    Result := TJSONNumber(LNode).AsInt64
  else
    Result := ADefault;
{$IFEND}
end;

function JsonGetObject(const AObj: TAIJsonObj; const AName: string): TAIJsonObj;
var
  LNode: TAIJsonAny;
begin
  LNode := JsonGet(AObj, AName);
  if (LNode <> nil) and (LNode is TAIJsonObj) then
    Result := TAIJsonObj(LNode)
  else
    Result := nil;
end;

// ---------------------------------------------------------------------------
// Request body builder. String concat, no RTL-JSON. Covers:
//   model, max_tokens, stream, system (optional), messages (typed content
//   parts: ckText, ckToolUse, ckToolResult, ckProviderRaw), tools (optional).
// ---------------------------------------------------------------------------
function BuildMessageContent(const AContent: TAIContent): string;
var
  LIndex: Integer;
  LPart: TAIContentPart;
  LPartJson: string;
begin
  Result := '[';
  for LIndex := 0 to High(AContent) do
  begin
    LPart := AContent[LIndex];
    case LPart.Kind of
      ckText:
        LPartJson := '{"type":"text","text":"' + JsonEscape(LPart.Text) + '"}';
      ckToolUse:
        // ToolArguments is already a JSON string (schema-shaped). We emit it
        // verbatim -- the provider rejects malformed input, which surfaces
        // as a wire-level 400 the sink reports.
        LPartJson := '{"type":"tool_use","id":"' + JsonEscape(LPart.ToolUseId) +
                     '","name":"' + JsonEscape(LPart.ToolName) +
                     '","input":' + LPart.ToolArguments + '}';
      ckToolResult:
        begin
          LPartJson := '{"type":"tool_result","tool_use_id":"' + JsonEscape(LPart.ToolUseId) +
                       '","content":"' + JsonEscape(LPart.Text) + '"';
          if LPart.IsError then
            LPartJson := LPartJson + ',"is_error":true';
          LPartJson := LPartJson + '}';
        end;
      ckProviderRaw:
        LPartJson := LPart.ProviderBlockJson;
    end;
    if LIndex > 0 then
      Result := Result + ',';
    Result := Result + LPartJson;
  end;
  Result := Result + ']';
end;

function BuildMessages(const AMessages: TAIMessages): string;
var
  LIndex: Integer;
begin
  Result := '[';
  for LIndex := 0 to High(AMessages) do
  begin
    if LIndex > 0 then
      Result := Result + ',';
    Result := Result + '{"role":"' + JsonEscape(AMessages[LIndex].Role) +
              '","content":' + BuildMessageContent(AMessages[LIndex].Content) + '}';
  end;
  Result := Result + ']';
end;

function BuildTools(const ATools: TAITools): string;
var
  LIndex: Integer;
begin
  Result := '[';
  for LIndex := 0 to High(ATools) do
  begin
    if LIndex > 0 then
      Result := Result + ',';
    Result := Result + '{"name":"' + JsonEscape(ATools[LIndex].Name) +
              '","description":"' + JsonEscape(ATools[LIndex].Description) +
              '","input_schema":' + ATools[LIndex].InputSchemaJson + '}';
  end;
  Result := Result + ']';
end;

function BuildRequestBody(const ARequest: TAIRequest): string;
var
  LModel: string;
  LMaxTokens: Int64;
begin
  LModel := ARequest.Model;
  if LModel = '' then
    LModel := ANTHROPIC_DEFAULT_MODEL;
  LMaxTokens := ARequest.MaxTokens;
  if LMaxTokens <= 0 then
    LMaxTokens := ANTHROPIC_DEFAULT_MAX_TOK;

  Result := '{"model":"' + JsonEscape(LModel) + '"'
         + ',"max_tokens":' + IntToStr(LMaxTokens)
         + ',"stream":true';
  if ARequest.SystemPrompt <> '' then
    Result := Result + ',"system":"' + JsonEscape(ARequest.SystemPrompt) + '"';
  Result := Result + ',"messages":' + BuildMessages(ARequest.Messages);
  if Length(ARequest.Tools) > 0 then
    Result := Result + ',"tools":' + BuildTools(ARequest.Tools);
  // Opus 4.7: no temperature / top_p / top_k / budget_tokens. Deliberately
  // omitted from the body -- sending any returns 400.
  Result := Result + '}';
end;

// ---------------------------------------------------------------------------
// SSE event dispatch. Caller provides the method-of-object callback.
// ---------------------------------------------------------------------------
type
  TAnthropicSSEHandler = procedure(const AEventName, AData: string) of object;

  TContentBlockInfo = record
    Kind: string;    // 'text' | 'thinking' | 'tool_use'
    ToolId: string;  // tool_use only
    ToolName: string;
  end;

  TAnthropicSSEParserStream = class(TStream)
  strict private
    FBuffer: string;
    FHandler: TAnthropicSSEHandler;
    FAborted: Boolean;
    FAbortMessage: string;
    procedure DispatchEvent(const AEventText: string);
  public
    constructor Create(const AHandler: TAnthropicSSEHandler);
    function Read(var ABuffer; ACount: Longint): Longint; override;
    function Write(const ABuffer; ACount: Longint): Longint; override;
    function Seek(AOffset: Longint; AOrigin: Word): Longint; override;
    property Aborted: Boolean read FAborted;
    property AbortMessage: string read FAbortMessage;
    property RawBuffer: string read FBuffer;
  end;

{ TAnthropicSSEParserStream }

constructor TAnthropicSSEParserStream.Create(const AHandler: TAnthropicSSEHandler);
begin
  inherited Create;
  FHandler := AHandler;
  FAborted := False;
end;

function TAnthropicSSEParserStream.Read(var ABuffer; ACount: Longint): Longint;
begin
  Result := 0;
end;

function TAnthropicSSEParserStream.Seek(AOffset: Longint; AOrigin: Word): Longint;
begin
  Result := 0;
end;

procedure TAnthropicSSEParserStream.DispatchEvent(const AEventText: string);
var
  LLine, LRest, LEventName, LData: string;
  LPos: Integer;
  LLen: Integer;
begin
  LEventName := '';
  LData := '';
  LRest := AEventText;
  while LRest <> '' do
  begin
    LPos := Pos(#10, LRest);
    if LPos = 0 then
    begin
      LLine := LRest;
      LRest := '';
    end
    else
    begin
      LLine := Copy(LRest, 1, LPos - 1);
      Delete(LRest, 1, LPos);
    end;
    LLen := Length(LLine);
    if (LLen > 6) and (Copy(LLine, 1, 6) = 'event:') then
      LEventName := Trim(Copy(LLine, 7, LLen))
    else if (LLen > 5) and (Copy(LLine, 1, 5) = 'data:') then
      LData := LData + Trim(Copy(LLine, 6, LLen));
  end;
  if (LEventName <> '') and Assigned(FHandler) then
  begin
    try
      FHandler(LEventName, LData);
    except
      // Sink raised (shutdown / cancel). Latch so later Writes short-circuit
      // and the HTTP client's read loop eventually unwinds. We swallow the
      // exception here to avoid tripping the HTTP client's own error path --
      // the adapter checks FAborted after Post returns.
      on E: Exception do
      begin
        FAborted := True;
        FAbortMessage := E.Message;
      end;
    end;
  end;
end;

function TAnthropicSSEParserStream.Write(const ABuffer; ACount: Longint): Longint;
var
  LBytes: TBytes;
  LChunk: string;
  LBlankPos: Integer;
  LEventText: string;
begin
  Result := ACount;
  if FAborted or (ACount <= 0) then Exit;

  // Append new bytes as UTF-8 text.
  SetLength(LBytes, ACount);
  Move(ABuffer, LBytes[0], ACount);
  LChunk := TEncoding.UTF8.GetString(LBytes);
  // Normalise CRLF -> LF so the terminator scan stays simple.
  LChunk := StringReplace(LChunk, #13#10, #10, [rfReplaceAll]);
  FBuffer := FBuffer + LChunk;

  while True do
  begin
    LBlankPos := Pos(#10#10, FBuffer);
    if LBlankPos = 0 then Break;
    LEventText := Copy(FBuffer, 1, LBlankPos - 1);
    Delete(FBuffer, 1, LBlankPos + 1);  // +1 to skip the second \n
    DispatchEvent(LEventText);
    if FAborted then Break;
  end;
end;

// ---------------------------------------------------------------------------
// Adapter state object. Tracks the content-block map and the sink reference
// across the lifetime of one Stream() call. Method-of-object SSE handler
// lives on this class.
// ---------------------------------------------------------------------------
type
  TAnthropicDispatcher = class
  strict private
    FSink: IAIEventSink;
    FBlocks: TDictionary<Integer, TContentBlockInfo>;
    FDoneEmitted: Boolean;
    procedure HandleContentBlockStart(const AData: TAIJsonObj);
    procedure HandleContentBlockDelta(const AData: TAIJsonObj);
    procedure HandleContentBlockStop(const AData: TAIJsonObj);
    procedure HandleMessageStart(const AData: TAIJsonObj);
    procedure HandleMessageDelta(const AData: TAIJsonObj);
    procedure HandleError(const AData: TAIJsonObj);
    procedure EmitEvent(const AEvent: TAIEvent);
  public
    constructor Create(const ASink: IAIEventSink);
    destructor Destroy; override;
    procedure OnSSE(const AEventName, AData: string);
    procedure EmitFinalDoneIfMissing(const AFinishReason: string = 'stop');
    procedure EmitError(const ACode, AMessage: string);
    property DoneEmitted: Boolean read FDoneEmitted;
  end;

constructor TAnthropicDispatcher.Create(const ASink: IAIEventSink);
begin
  inherited Create;
  FSink := ASink;
  FBlocks := TDictionary<Integer, TContentBlockInfo>.Create;
  FDoneEmitted := False;
end;

destructor TAnthropicDispatcher.Destroy;
begin
  FBlocks.Free;
  inherited Destroy;
end;

procedure TAnthropicDispatcher.EmitEvent(const AEvent: TAIEvent);
begin
  if FSink <> nil then
    FSink.Receive(AEvent);
  if AEvent.Kind = ekDone then
    FDoneEmitted := True;
end;

procedure TAnthropicDispatcher.HandleMessageStart(const AData: TAIJsonObj);
var
  LMessage, LUsage: TAIJsonObj;
  LEvt: TAIEvent;
begin
  LMessage := JsonGetObject(AData, 'message');
  if LMessage = nil then Exit;
  LUsage := JsonGetObject(LMessage, 'usage');
  if LUsage = nil then Exit;
  FillChar(LEvt, SizeOf(LEvt), 0);
  LEvt.Kind := ekUsage;
  LEvt.InputTokens := JsonGetInt64(LUsage, 'input_tokens', 0);
  LEvt.OutputTokens := JsonGetInt64(LUsage, 'output_tokens', 0);
  EmitEvent(LEvt);
end;

procedure TAnthropicDispatcher.HandleContentBlockStart(const AData: TAIJsonObj);
var
  LIndex: Int64;
  LBlock: TAIJsonObj;
  LInfo: TContentBlockInfo;
  LEvt: TAIEvent;
begin
  LIndex := JsonGetInt64(AData, 'index', -1);
  LBlock := JsonGetObject(AData, 'content_block');
  if (LIndex < 0) or (LBlock = nil) then Exit;
  LInfo.Kind := JsonGetString(LBlock, 'type');
  LInfo.ToolId := '';
  LInfo.ToolName := '';
  if LInfo.Kind = 'tool_use' then
  begin
    LInfo.ToolId := JsonGetString(LBlock, 'id');
    LInfo.ToolName := JsonGetString(LBlock, 'name');
    FillChar(LEvt, SizeOf(LEvt), 0);
    LEvt.Kind := ekToolCallStart;
    LEvt.ToolCallId := LInfo.ToolId;
    LEvt.ToolName := LInfo.ToolName;
    EmitEvent(LEvt);
  end;
  FBlocks.AddOrSetValue(Integer(LIndex), LInfo);
end;

procedure TAnthropicDispatcher.HandleContentBlockDelta(const AData: TAIJsonObj);
var
  LIndex: Int64;
  LDelta: TAIJsonObj;
  LDeltaType: string;
  LInfo: TContentBlockInfo;
  LEvt: TAIEvent;
begin
  LIndex := JsonGetInt64(AData, 'index', -1);
  LDelta := JsonGetObject(AData, 'delta');
  if (LIndex < 0) or (LDelta = nil) then Exit;
  LDeltaType := JsonGetString(LDelta, 'type');

  if LDeltaType = 'text_delta' then
  begin
    FillChar(LEvt, SizeOf(LEvt), 0);
    LEvt.Kind := ekTextDelta;
    LEvt.Text := JsonGetString(LDelta, 'text');
    EmitEvent(LEvt);
  end
  else if LDeltaType = 'thinking_delta' then
  begin
    FillChar(LEvt, SizeOf(LEvt), 0);
    LEvt.Kind := ekThinkingDelta;
    LEvt.Text := JsonGetString(LDelta, 'thinking');
    EmitEvent(LEvt);
  end
  else if LDeltaType = 'input_json_delta' then
  begin
    if not FBlocks.TryGetValue(Integer(LIndex), LInfo) then Exit;
    FillChar(LEvt, SizeOf(LEvt), 0);
    LEvt.Kind := ekToolCallDelta;
    LEvt.ToolCallId := LInfo.ToolId;
    LEvt.ToolArgumentsDelta := JsonGetString(LDelta, 'partial_json');
    EmitEvent(LEvt);
  end;
end;

procedure TAnthropicDispatcher.HandleContentBlockStop(const AData: TAIJsonObj);
var
  LIndex: Int64;
  LInfo: TContentBlockInfo;
  LEvt: TAIEvent;
begin
  LIndex := JsonGetInt64(AData, 'index', -1);
  if LIndex < 0 then Exit;
  if not FBlocks.TryGetValue(Integer(LIndex), LInfo) then Exit;
  if LInfo.Kind = 'tool_use' then
  begin
    FillChar(LEvt, SizeOf(LEvt), 0);
    LEvt.Kind := ekToolCallComplete;
    LEvt.ToolCallId := LInfo.ToolId;
    EmitEvent(LEvt);
  end;
end;

procedure TAnthropicDispatcher.HandleMessageDelta(const AData: TAIJsonObj);
var
  LDelta, LUsage: TAIJsonObj;
  LFinish: string;
  LEvt: TAIEvent;
begin
  LUsage := JsonGetObject(AData, 'usage');
  if LUsage <> nil then
  begin
    FillChar(LEvt, SizeOf(LEvt), 0);
    LEvt.Kind := ekUsage;
    LEvt.InputTokens := JsonGetInt64(LUsage, 'input_tokens', 0);
    LEvt.OutputTokens := JsonGetInt64(LUsage, 'output_tokens', 0);
    EmitEvent(LEvt);
  end;
  LDelta := JsonGetObject(AData, 'delta');
  if LDelta = nil then Exit;
  LFinish := JsonGetString(LDelta, 'stop_reason');
  if LFinish <> '' then
  begin
    FillChar(LEvt, SizeOf(LEvt), 0);
    LEvt.Kind := ekDone;
    LEvt.FinishReason := LFinish;
    EmitEvent(LEvt);
  end;
end;

procedure TAnthropicDispatcher.HandleError(const AData: TAIJsonObj);
var
  LError: TAIJsonObj;
  LEvt: TAIEvent;
begin
  LError := JsonGetObject(AData, 'error');
  if LError = nil then Exit;
  FillChar(LEvt, SizeOf(LEvt), 0);
  LEvt.Kind := ekError;
  LEvt.ErrorCode := JsonGetString(LError, 'type', 'upstream');
  LEvt.ErrorMessage := JsonGetString(LError, 'message');
  EmitEvent(LEvt);
end;

procedure TAnthropicDispatcher.OnSSE(const AEventName, AData: string);
var
  LObj: TAIJsonObj;
begin
  // Each AData is a JSON object. Parse once; dispatch by name. Free on exit.
  LObj := nil;
  try
    LObj := ParseJsonObject(AData);
    if LObj = nil then Exit;
    if AEventName = 'message_start' then
      HandleMessageStart(LObj)
    else if AEventName = 'content_block_start' then
      HandleContentBlockStart(LObj)
    else if AEventName = 'content_block_delta' then
      HandleContentBlockDelta(LObj)
    else if AEventName = 'content_block_stop' then
      HandleContentBlockStop(LObj)
    else if AEventName = 'message_delta' then
      HandleMessageDelta(LObj)
    else if AEventName = 'error' then
      HandleError(LObj);
    // message_stop and ping are no-ops.
  finally
    LObj.Free;
  end;
end;

procedure TAnthropicDispatcher.EmitFinalDoneIfMissing(const AFinishReason: string);
var
  LEvt: TAIEvent;
begin
  if FDoneEmitted then Exit;
  FillChar(LEvt, SizeOf(LEvt), 0);
  LEvt.Kind := ekDone;
  LEvt.FinishReason := AFinishReason;
  EmitEvent(LEvt);
end;

procedure TAnthropicDispatcher.EmitError(const ACode, AMessage: string);
var
  LEvt: TAIEvent;
begin
  FillChar(LEvt, SizeOf(LEvt), 0);
  LEvt.Kind := ekError;
  LEvt.ErrorCode := ACode;
  LEvt.ErrorMessage := AMessage;
  EmitEvent(LEvt);
end;

// ---------------------------------------------------------------------------
// HTTP client wrappers (one per compiler path). Both POST a JSON body with
// the three Anthropic headers and stream the response body into AOutStream.
// On non-2xx, the body is a JSON error (not SSE) -- the caller reads
// AOutStream's buffer after Post returns.
// ---------------------------------------------------------------------------
{$IF DEFINED(FPC)}
function DoAnthropicPost(const AUrl, ABody, AApiKey, AVersion: string;
                        AOutStream: TStream): Integer;
var
  LClient: TFPHTTPClient;
  LReq: TStringStream;
begin
  LClient := TFPHTTPClient.Create(nil);
  LReq := TStringStream.Create(ABody);
  try
    LClient.AddHeader('Content-Type', 'application/json');
    LClient.AddHeader('x-api-key', AApiKey);
    LClient.AddHeader('anthropic-version', AVersion);
    LClient.AddHeader('Accept', 'text/event-stream');
    LClient.RequestBody := LReq;
    LClient.AllowRedirect := True;
    try
      LClient.Post(AUrl, AOutStream);
      Result := LClient.ResponseStatusCode;
    except
      on E: Exception do
      begin
        Result := LClient.ResponseStatusCode;
        if Result = 0 then
          raise;
      end;
    end;
  finally
    LReq.Free;
    LClient.Free;
  end;
end;
{$ELSE}
function DoAnthropicPost(const AUrl, ABody, AApiKey, AVersion: string;
                        AOutStream: TStream): Integer;
var
  LClient: THTTPClient;
  LReq: TStringStream;
  LResp: IHTTPResponse;
begin
  LClient := THTTPClient.Create;
  LReq := TStringStream.Create(ABody, TEncoding.UTF8);
  try
    LClient.ContentType := 'application/json';
    LClient.CustomHeaders['x-api-key'] := AApiKey;
    LClient.CustomHeaders['anthropic-version'] := AVersion;
    LClient.CustomHeaders['Accept'] := 'text/event-stream';
    LResp := LClient.Post(AUrl, LReq, AOutStream);
    Result := LResp.StatusCode;
  finally
    LReq.Free;
    LClient.Free;
  end;
end;
{$IFEND}

{ THorseAIAnthropic }

constructor THorseAIAnthropic.Create(const AApiKey, ABaseUrl, AVersion: string);
begin
  inherited Create;
  if AApiKey = '' then
    raise EHorseAIAnthropic.Create('THorseAIAnthropic: AApiKey is empty');
  FApiKey := AApiKey;
  if ABaseUrl <> '' then FBaseUrl := ABaseUrl else FBaseUrl := ANTHROPIC_DEFAULT_BASE_URL;
  if AVersion <> '' then FVersion := AVersion else FVersion := ANTHROPIC_DEFAULT_VERSION;
end;

function THorseAIAnthropic.Name: string;
begin
  Result := 'anthropic';
end;

function THorseAIAnthropic.SupportsStreaming: Boolean;
begin
  Result := True;
end;

procedure THorseAIAnthropic.Stream(const ARequest: TAIRequest; const ASink: IAIEventSink);
var
  LBody: string;
  LDispatcher: TAnthropicDispatcher;
  LParser: TAnthropicSSEParserStream;
  LStatus: Integer;
  LRawBody: string;
  LErrorObj, LInnerError: TAIJsonObj;
  LErrCode, LErrMsg: string;
begin
  if ASink = nil then
    raise EHorseAIAnthropic.Create('Stream: ASink is nil');

  LBody := BuildRequestBody(ARequest);
  LDispatcher := TAnthropicDispatcher.Create(ASink);
  LParser := TAnthropicSSEParserStream.Create(LDispatcher.OnSSE);
  try
    try
      LStatus := DoAnthropicPost(FBaseUrl + '/v1/messages', LBody, FApiKey, FVersion, LParser);
    except
      on E: Exception do
      begin
        LDispatcher.EmitError('upstream', E.ClassName + ': ' + E.Message);
        LDispatcher.EmitFinalDoneIfMissing('error');
        Exit;
      end;
    end;

    if LParser.Aborted then
    begin
      // Sink aborted mid-stream. Re-raise so the outer session sees it as
      // EHorseAIStreamAborted and emits the transport-level cancel frame.
      // We don't emit through the sink again (it's already in an aborted
      // state).
      raise Exception.Create(LParser.AbortMessage);
    end;

    if (LStatus < 200) or (LStatus >= 300) then
    begin
      // Non-2xx: response body is a JSON error, not SSE. Parse the buffered
      // body and emit ekError + ekDone.
      LRawBody := LParser.RawBuffer;
      LErrCode := 'http_' + IntToStr(LStatus);
      LErrMsg := 'HTTP ' + IntToStr(LStatus);
      if LRawBody <> '' then
      begin
        LErrorObj := ParseJsonObject(LRawBody);
        try
          if LErrorObj <> nil then
          begin
            LInnerError := JsonGetObject(LErrorObj, 'error');
            if LInnerError <> nil then
            begin
              LErrCode := JsonGetString(LInnerError, 'type', LErrCode);
              LErrMsg := JsonGetString(LInnerError, 'message', LErrMsg);
            end;
          end;
        finally
          LErrorObj.Free;
        end;
      end;
      LDispatcher.EmitError(LErrCode, LErrMsg);
      LDispatcher.EmitFinalDoneIfMissing('error');
      Exit;
    end;

    // Successful close without a message_delta stop_reason: emit a
    // best-effort ekDone so the transport writes the closing frame.
    LDispatcher.EmitFinalDoneIfMissing('stop');
  finally
    LParser.Free;
    LDispatcher.Free;
  end;
end;

end.
