unit Horse.AI.OpenAI;

{$IF DEFINED(FPC)}{$MODE DELPHI}{$H+}{$ENDIF}

// =============================================================================
//  horse-ai -- OpenAI Chat Completions adapter
//  -----------------------------------------------------------------------------
//  Implements IAIProvider by streaming against
//  POST https://api.openai.com/v1/chat/completions with "stream": true.
//
//  Wire shape the adapter understands
//    data: {"choices":[{"delta":{"content":"Hello"},"finish_reason":null}]}
//    data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_abc",
//                       "type":"function","function":{"name":"foo","arguments":""}}]}}]}
//    data: {"choices":[{"delta":{"tool_calls":[{"index":0,
//                       "function":{"arguments":"{\"q\":"}}]}}]}
//    data: {"choices":[{"delta":{},"finish_reason":"stop"}]}
//    data: {"choices":[{...}],"usage":{"prompt_tokens":N,"completion_tokens":N,"total_tokens":N}}
//    data: [DONE]
//
//    OpenAI omits the `event:` line entirely; the shared TAISSEParserStream
//    substitutes 'message' so the dispatcher's default branch fires. The
//    [DONE] sentinel is not JSON -- the dispatcher ignores it.
//
//  Mapping to TAIEvent
//    delta.content                    -> ekTextDelta
//    delta.tool_calls[i] first time   -> ekToolCallStart (id + name)
//    delta.tool_calls[i] later        -> ekToolCallDelta (id + arguments delta)
//    finish_reason != null            -> ekToolCallComplete (for every tracked
//                                        tool call) + ekDone (finish_reason as-is)
//    usage                            -> ekUsage
//    error (if any)                   -> ekError
//
//  Message mapping (TAIMessage -> OpenAI chat format)
//    role 'user' / 'system'           -> {role, content: concat of ckText}
//    role 'assistant' without tools   -> {role: 'assistant', content: text}
//    role 'assistant' with ckToolUse  -> {role: 'assistant', content: text|null,
//                                         tool_calls: [{id, type:'function',
//                                         function:{name, arguments}}]}
//    role 'tool' with ckToolResult    -> one message per part:
//                                         {role: 'tool', tool_call_id, content}
//
//  Dual-compile: same split as the Anthropic adapter (System.Net.HttpClient
//  on Delphi, fphttpclient + opensslsockets on FPC). JSON helpers come from
//  Horse.AI.Internal so this adapter stays small.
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
  OPENAI_DEFAULT_BASE_URL : string = 'https://api.openai.com';
  OPENAI_DEFAULT_MODEL    : string = 'gpt-4o';
  OPENAI_DEFAULT_MAX_TOK  : Int64  = 1024;

type
  EHorseAIOpenAI = class(Exception);

  THorseAIOpenAI = class(TInterfacedObject, IAIProvider)
  strict private
    FApiKey: string;
    FBaseUrl: string;
  public
    // ABaseUrl defaults to OPENAI_DEFAULT_BASE_URL. Pass an override for a
    // proxy, a sovereign deployment, or an OpenAI-compatible server (the
    // adapter speaks standard Chat Completions wire format).
    constructor Create(const AApiKey: string; const ABaseUrl: string = '');
    function Name: string;
    function SupportsStreaming: Boolean;
    procedure Stream(const ARequest: TAIRequest; const ASink: IAIEventSink);
  end;

implementation

uses
{$IF DEFINED(FPC)}
  fphttpclient,
  opensslsockets,
{$ELSE}
  System.Net.HttpClient,
  System.Net.URLClient,
{$IFEND}
  Horse.AI.Internal;

// ---------------------------------------------------------------------------
// Request body builders -- string concat, no RTL-JSON.
// ---------------------------------------------------------------------------
function BuildAssistantToolCalls(const AContent: TAIContent): string;
var
  LIndex, LFirst: Integer;
  LPart: TAIContentPart;
begin
  Result := '';
  LFirst := -1;
  for LIndex := 0 to High(AContent) do
    if AContent[LIndex].Kind = ckToolUse then
    begin
      LFirst := LIndex;
      Break;
    end;
  if LFirst < 0 then Exit;
  Result := ',"tool_calls":[';
  for LIndex := 0 to High(AContent) do
  begin
    LPart := AContent[LIndex];
    if LPart.Kind <> ckToolUse then Continue;
    if LIndex > LFirst then Result := Result + ',';
    // `arguments` on the wire is a JSON *string* holding the serialised
    // input -- not a nested object. ToolArguments is already a JSON string
    // (schema-shaped). Wrap it with AIJsonEscape so quoted embedding works.
    Result := Result
      + '{"id":"' + AIJsonEscape(LPart.ToolUseId) + '"'
      + ',"type":"function"'
      + ',"function":{"name":"' + AIJsonEscape(LPart.ToolName) + '"'
      + ',"arguments":"' + AIJsonEscape(LPart.ToolArguments) + '"}}';
  end;
  Result := Result + ']';
end;

function ConcatTextParts(const AContent: TAIContent): string;
var
  LIndex: Integer;
begin
  Result := '';
  for LIndex := 0 to High(AContent) do
    if AContent[LIndex].Kind = ckText then
      Result := Result + AContent[LIndex].Text;
end;

function HasToolUse(const AContent: TAIContent): Boolean;
var
  LIndex: Integer;
begin
  for LIndex := 0 to High(AContent) do
    if AContent[LIndex].Kind = ckToolUse then Exit(True);
  Result := False;
end;

function BuildOneMessage(const AMessage: TAIMessage): string;
var
  LText: string;
begin
  LText := ConcatTextParts(AMessage.Content);
  if AMessage.Role = 'assistant' then
  begin
    if HasToolUse(AMessage.Content) then
    begin
      // content may be empty if the assistant only requested tools.
      if LText = '' then
        Result := '{"role":"assistant","content":null'
      else
        Result := '{"role":"assistant","content":"' + AIJsonEscape(LText) + '"';
      Result := Result + BuildAssistantToolCalls(AMessage.Content) + '}';
    end
    else
      Result := '{"role":"assistant","content":"' + AIJsonEscape(LText) + '"}';
  end
  else
    Result := '{"role":"' + AIJsonEscape(AMessage.Role) + '","content":"' +
              AIJsonEscape(LText) + '"}';
end;

function BuildToolMessages(const AMessage: TAIMessage; out AOut: string): Integer;
var
  LIndex: Integer;
  LPart: TAIContentPart;
  LFirst: Boolean;
begin
  AOut := '';
  Result := 0;
  LFirst := True;
  for LIndex := 0 to High(AMessage.Content) do
  begin
    LPart := AMessage.Content[LIndex];
    if LPart.Kind <> ckToolResult then Continue;
    if not LFirst then AOut := AOut + ',';
    LFirst := False;
    AOut := AOut
      + '{"role":"tool","tool_call_id":"' + AIJsonEscape(LPart.ToolUseId) + '"'
      + ',"content":"' + AIJsonEscape(LPart.Text) + '"}';
    Inc(Result);
  end;
end;

function BuildMessages(const AMessages: TAIMessages): string;
var
  LIndex: Integer;
  LMessage: string;
  LToolMsgs: string;
  LCount: Integer;
  LAnyEmitted: Boolean;
begin
  Result := '[';
  LAnyEmitted := False;
  for LIndex := 0 to High(AMessages) do
  begin
    if AMessages[LIndex].Role = 'tool' then
    begin
      LCount := BuildToolMessages(AMessages[LIndex], LToolMsgs);
      if LCount > 0 then
      begin
        if LAnyEmitted then Result := Result + ',';
        Result := Result + LToolMsgs;
        LAnyEmitted := True;
      end;
    end
    else
    begin
      LMessage := BuildOneMessage(AMessages[LIndex]);
      if LAnyEmitted then Result := Result + ',';
      Result := Result + LMessage;
      LAnyEmitted := True;
    end;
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
    if LIndex > 0 then Result := Result + ',';
    Result := Result
      + '{"type":"function","function":{'
      + '"name":"' + AIJsonEscape(ATools[LIndex].Name) + '"'
      + ',"description":"' + AIJsonEscape(ATools[LIndex].Description) + '"'
      + ',"parameters":' + ATools[LIndex].InputSchemaJson + '}}';
  end;
  Result := Result + ']';
end;

function BuildRequestBody(const ARequest: TAIRequest): string;
var
  LModel: string;
  LMaxTokens: Int64;
  LMessagesJson: string;
  LHasSystem: Boolean;
  LSysPrefix: string;
begin
  LModel := ARequest.Model;
  if LModel = '' then LModel := OPENAI_DEFAULT_MODEL;
  LMaxTokens := ARequest.MaxTokens;
  if LMaxTokens <= 0 then LMaxTokens := OPENAI_DEFAULT_MAX_TOK;

  // SystemPrompt is a convenience field; we prepend a system-role message
  // if set. Users who pre-populate a system message in Messages are left
  // alone (we don't try to merge). Simple rule: TAIRequest.SystemPrompt
  // takes priority iff non-empty.
  LMessagesJson := BuildMessages(ARequest.Messages);
  LHasSystem := ARequest.SystemPrompt <> '';
  if LHasSystem then
  begin
    LSysPrefix := '{"role":"system","content":"' + AIJsonEscape(ARequest.SystemPrompt) + '"}';
    if LMessagesJson = '[]' then
      LMessagesJson := '[' + LSysPrefix + ']'
    else
      LMessagesJson := '[' + LSysPrefix + ',' + Copy(LMessagesJson, 2, MaxInt);
  end;

  Result := '{"model":"' + AIJsonEscape(LModel) + '"'
         + ',"max_tokens":' + IntToStr(LMaxTokens)
         + ',"stream":true'
         + ',"stream_options":{"include_usage":true}'
         + ',"messages":' + LMessagesJson;
  if Length(ARequest.Tools) > 0 then
    Result := Result + ',"tools":' + BuildTools(ARequest.Tools);
  Result := Result + '}';
end;

// ---------------------------------------------------------------------------
// Dispatcher. Tracks streaming tool_calls by numeric index so that later
// chunks (which carry only index + delta) can be matched to the first chunk
// (which carried id + name). Emits ekToolCallComplete for every tracked
// call when finish_reason arrives.
// ---------------------------------------------------------------------------
type
  TOpenAIToolCall = record
    Id: string;
    Name: string;
  end;

  TOpenAIDispatcher = class
  strict private
    FSink: IAIEventSink;
    FToolCalls: TDictionary<Integer, TOpenAIToolCall>;
    FDoneEmitted: Boolean;
    procedure EmitEvent(const AEvent: TAIEvent);
    procedure HandleDelta(const ADelta: TAIJsonObj);
    procedure HandleToolCallsDelta(const AToolCalls: TAIJsonArr);
    procedure HandleFinish(const AFinish: string);
    procedure HandleUsage(const AUsage: TAIJsonObj);
    procedure HandleError(const AError: TAIJsonObj);
  public
    constructor Create(const ASink: IAIEventSink);
    destructor Destroy; override;
    procedure OnSSE(const AEventName, AData: string);
    procedure EmitFinalDoneIfMissing(const AFinishReason: string = 'stop');
    procedure EmitError(const ACode, AMessage: string);
    property DoneEmitted: Boolean read FDoneEmitted;
  end;

constructor TOpenAIDispatcher.Create(const ASink: IAIEventSink);
begin
  inherited Create;
  FSink := ASink;
  FToolCalls := TDictionary<Integer, TOpenAIToolCall>.Create;
  FDoneEmitted := False;
end;

destructor TOpenAIDispatcher.Destroy;
begin
  FToolCalls.Free;
  inherited Destroy;
end;

procedure TOpenAIDispatcher.EmitEvent(const AEvent: TAIEvent);
begin
  if FSink <> nil then
    FSink.Receive(AEvent);
  if AEvent.Kind = ekDone then
    FDoneEmitted := True;
end;

procedure TOpenAIDispatcher.HandleToolCallsDelta(const AToolCalls: TAIJsonArr);
var
  LArrIndex: Integer;
  LItem, LFunc: TAIJsonObj;
  LKey: Int64;
  LFirstSeen: Boolean;
  LInfo: TOpenAIToolCall;
  LArgsDelta: string;
  LEvt: TAIEvent;
begin
  for LArrIndex := 0 to AIJsonArrLen(AToolCalls) - 1 do
  begin
    LItem := AIJsonAsObject(AIJsonArrItem(AToolCalls, LArrIndex));
    if LItem = nil then Continue;
    LKey := AIJsonGetInt64(LItem, 'index', -1);
    if LKey < 0 then Continue;
    LFirstSeen := not FToolCalls.TryGetValue(Integer(LKey), LInfo);

    LFunc := AIJsonGetObject(LItem, 'function');

    if LFirstSeen then
    begin
      LInfo.Id := AIJsonGetString(LItem, 'id');
      if LFunc <> nil then
        LInfo.Name := AIJsonGetString(LFunc, 'name')
      else
        LInfo.Name := '';
      FToolCalls.AddOrSetValue(Integer(LKey), LInfo);
      FillChar(LEvt, SizeOf(LEvt), 0);
      LEvt.Kind := ekToolCallStart;
      LEvt.ToolCallId := LInfo.Id;
      LEvt.ToolName := LInfo.Name;
      EmitEvent(LEvt);
    end;

    if LFunc <> nil then
    begin
      LArgsDelta := AIJsonGetString(LFunc, 'arguments');
      if LArgsDelta <> '' then
      begin
        FillChar(LEvt, SizeOf(LEvt), 0);
        LEvt.Kind := ekToolCallDelta;
        LEvt.ToolCallId := LInfo.Id;
        LEvt.ToolArgumentsDelta := LArgsDelta;
        EmitEvent(LEvt);
      end;
    end;
  end;
end;

procedure TOpenAIDispatcher.HandleDelta(const ADelta: TAIJsonObj);
var
  LContent: string;
  LToolCalls: TAIJsonArr;
  LEvt: TAIEvent;
begin
  if ADelta = nil then Exit;
  LContent := AIJsonGetString(ADelta, 'content');
  if LContent <> '' then
  begin
    FillChar(LEvt, SizeOf(LEvt), 0);
    LEvt.Kind := ekTextDelta;
    LEvt.Text := LContent;
    EmitEvent(LEvt);
  end;
  LToolCalls := AIJsonGetArray(ADelta, 'tool_calls');
  if LToolCalls <> nil then
    HandleToolCallsDelta(LToolCalls);
end;

procedure TOpenAIDispatcher.HandleFinish(const AFinish: string);
var
  LPair: TPair<Integer, TOpenAIToolCall>;
  LEvt: TAIEvent;
begin
  // Flush ekToolCallComplete for every tool call we saw -- OpenAI doesn't
  // emit per-call completion, only finish_reason='tool_calls' at the end.
  for LPair in FToolCalls do
  begin
    FillChar(LEvt, SizeOf(LEvt), 0);
    LEvt.Kind := ekToolCallComplete;
    LEvt.ToolCallId := LPair.Value.Id;
    EmitEvent(LEvt);
  end;
  FToolCalls.Clear;

  FillChar(LEvt, SizeOf(LEvt), 0);
  LEvt.Kind := ekDone;
  LEvt.FinishReason := AFinish;
  EmitEvent(LEvt);
end;

procedure TOpenAIDispatcher.HandleUsage(const AUsage: TAIJsonObj);
var
  LEvt: TAIEvent;
begin
  if AUsage = nil then Exit;
  FillChar(LEvt, SizeOf(LEvt), 0);
  LEvt.Kind := ekUsage;
  LEvt.InputTokens := AIJsonGetInt64(AUsage, 'prompt_tokens', 0);
  LEvt.OutputTokens := AIJsonGetInt64(AUsage, 'completion_tokens', 0);
  EmitEvent(LEvt);
end;

procedure TOpenAIDispatcher.HandleError(const AError: TAIJsonObj);
var
  LEvt: TAIEvent;
begin
  if AError = nil then Exit;
  FillChar(LEvt, SizeOf(LEvt), 0);
  LEvt.Kind := ekError;
  LEvt.ErrorCode := AIJsonGetString(AError, 'type', 'upstream');
  LEvt.ErrorMessage := AIJsonGetString(AError, 'message');
  EmitEvent(LEvt);
end;

procedure TOpenAIDispatcher.OnSSE(const AEventName, AData: string);
var
  LObj, LChoice, LDelta, LUsage, LError: TAIJsonObj;
  LChoices: TAIJsonArr;
  LFinish: string;
begin
  // [DONE] sentinel is not JSON -- the stream ends with it right after a
  // chunk that carried finish_reason. Nothing to do.
  if Trim(AData) = '[DONE]' then Exit;

  LObj := AIParseJsonObject(AData);
  if LObj = nil then Exit;
  try
    LError := AIJsonGetObject(LObj, 'error');
    if LError <> nil then
    begin
      HandleError(LError);
      Exit;
    end;

    LChoices := AIJsonGetArray(LObj, 'choices');
    if (LChoices <> nil) and (AIJsonArrLen(LChoices) > 0) then
    begin
      LChoice := AIJsonAsObject(AIJsonArrItem(LChoices, 0));
      if LChoice <> nil then
      begin
        LDelta := AIJsonGetObject(LChoice, 'delta');
        HandleDelta(LDelta);
        LFinish := AIJsonGetString(LChoice, 'finish_reason');
        if LFinish <> '' then
          HandleFinish(LFinish);
      end;
    end;

    LUsage := AIJsonGetObject(LObj, 'usage');
    if LUsage <> nil then
      HandleUsage(LUsage);
  finally
    LObj.Free;
  end;
end;

procedure TOpenAIDispatcher.EmitFinalDoneIfMissing(const AFinishReason: string);
var
  LEvt: TAIEvent;
begin
  if FDoneEmitted then Exit;
  FillChar(LEvt, SizeOf(LEvt), 0);
  LEvt.Kind := ekDone;
  LEvt.FinishReason := AFinishReason;
  EmitEvent(LEvt);
end;

procedure TOpenAIDispatcher.EmitError(const ACode, AMessage: string);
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
// HTTP client wrapper.
// ---------------------------------------------------------------------------
{$IF DEFINED(FPC)}
function DoOpenAIPost(const AUrl, ABody, AApiKey: string; AOutStream: TStream): Integer;
var
  LClient: TFPHTTPClient;
  LReq: TStringStream;
begin
  LClient := TFPHTTPClient.Create(nil);
  LReq := TStringStream.Create(ABody);
  try
    LClient.AddHeader('Content-Type', 'application/json');
    LClient.AddHeader('Authorization', 'Bearer ' + AApiKey);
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
        if Result = 0 then raise;
      end;
    end;
  finally
    LReq.Free;
    LClient.Free;
  end;
end;
{$ELSE}
function DoOpenAIPost(const AUrl, ABody, AApiKey: string; AOutStream: TStream): Integer;
var
  LClient: THTTPClient;
  LReq: TStringStream;
  LResp: IHTTPResponse;
begin
  LClient := THTTPClient.Create;
  LReq := TStringStream.Create(ABody, TEncoding.UTF8);
  try
    LClient.ContentType := 'application/json';
    LClient.CustomHeaders['Authorization'] := 'Bearer ' + AApiKey;
    LClient.CustomHeaders['Accept'] := 'text/event-stream';
    LResp := LClient.Post(AUrl, LReq, AOutStream);
    Result := LResp.StatusCode;
  finally
    LReq.Free;
    LClient.Free;
  end;
end;
{$IFEND}

{ THorseAIOpenAI }

constructor THorseAIOpenAI.Create(const AApiKey, ABaseUrl: string);
begin
  inherited Create;
  if AApiKey = '' then
    raise EHorseAIOpenAI.Create('THorseAIOpenAI: AApiKey is empty');
  FApiKey := AApiKey;
  if ABaseUrl <> '' then FBaseUrl := ABaseUrl else FBaseUrl := OPENAI_DEFAULT_BASE_URL;
end;

function THorseAIOpenAI.Name: string;
begin
  Result := 'openai';
end;

function THorseAIOpenAI.SupportsStreaming: Boolean;
begin
  Result := True;
end;

procedure THorseAIOpenAI.Stream(const ARequest: TAIRequest; const ASink: IAIEventSink);
var
  LBody: string;
  LDispatcher: TOpenAIDispatcher;
  LParser: TAISSEParserStream;
  LStatus: Integer;
  LRawBody: string;
  LErrorObj, LInnerError: TAIJsonObj;
  LErrCode, LErrMsg: string;
begin
  if ASink = nil then
    raise EHorseAIOpenAI.Create('Stream: ASink is nil');

  LBody := BuildRequestBody(ARequest);
  LDispatcher := TOpenAIDispatcher.Create(ASink);
  LParser := TAISSEParserStream.Create(LDispatcher.OnSSE);
  try
    try
      LStatus := DoOpenAIPost(FBaseUrl + '/v1/chat/completions', LBody, FApiKey, LParser);
    except
      on E: Exception do
      begin
        LDispatcher.EmitError('upstream', E.ClassName + ': ' + E.Message);
        LDispatcher.EmitFinalDoneIfMissing('error');
        Exit;
      end;
    end;

    if LParser.Aborted then
      raise Exception.Create(LParser.AbortMessage);

    if (LStatus < 200) or (LStatus >= 300) then
    begin
      LRawBody := LParser.RawBuffer;
      LErrCode := 'http_' + IntToStr(LStatus);
      LErrMsg := 'HTTP ' + IntToStr(LStatus);
      if LRawBody <> '' then
      begin
        LErrorObj := AIParseJsonObject(LRawBody);
        try
          if LErrorObj <> nil then
          begin
            LInnerError := AIJsonGetObject(LErrorObj, 'error');
            if LInnerError <> nil then
            begin
              LErrCode := AIJsonGetString(LInnerError, 'type', LErrCode);
              LErrMsg := AIJsonGetString(LInnerError, 'message', LErrMsg);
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

    LDispatcher.EmitFinalDoneIfMissing('stop');
  finally
    LParser.Free;
    LDispatcher.Free;
  end;
end;

end.
