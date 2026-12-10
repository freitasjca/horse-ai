unit Horse.AI.Gemini;

{$IF DEFINED(FPC)}{$MODE DELPHI}{$H+}{$ENDIF}

// =============================================================================
//  horse-ai -- Google Gemini generateContent adapter
//  -----------------------------------------------------------------------------
//  Implements IAIProvider by streaming against
//     POST https://generativelanguage.googleapis.com/v1beta/models/{model}
//          :streamGenerateContent?alt=sse&key=<API_KEY>
//
//  Auth: API key in the URL query string. Service-account / OAuth bearer is
//  available on Gemini but out of scope for v1 (common user path is the
//  API key).
//
//  Wire shape the adapter understands (with ?alt=sse)
//    data: {"candidates":[{"content":{"parts":[{"text":"Hello"}],"role":"model"},
//                          "finishReason":"STOP","index":0}],
//           "usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":5}}
//
//    data: {"candidates":[{"content":{"parts":[
//                          {"functionCall":{"name":"foo","args":{"q":"bar"}}}
//                         ]}}]}
//
//    data: {"error":{"code":401,"message":"...","status":"UNAUTHENTICATED"}}
//
//    data: {"promptFeedback":{"blockReason":"SAFETY"}}
//
//  Each `data:` line is a complete GenerateContentResponse. Gemini omits
//  `event:` lines; the shared TAISSEParserStream substitutes 'message'.
//
//  Mapping to TAIEvent
//    parts[i].text                   -> ekTextDelta
//    parts[i].functionCall           -> ekToolCallStart + ekToolCallComplete
//                                       (atomic -- Gemini doesn't stream
//                                       function_call arguments as fragments)
//    finishReason                    -> ekDone (lowercased)
//    usageMetadata                   -> ekUsage
//    error                           -> ekError
//    promptFeedback.blockReason      -> ekError ('blocked')
//
//  Function-call ids
//    Gemini does not provide a per-call id. Its functionResponse is matched
//    back to the outstanding call by NAME, not by id, so the adapter
//    surfaces the function name itself as the normalised ToolCallId. The
//    client builds ckToolResult with ToolUseId = <function name>, and the
//    Gemini request builder embeds it as functionResponse.name. Trade-off:
//    multiple parallel calls to the SAME function in one turn collapse to
//    one id -- which also matches how Gemini itself resolves them. A client
//    that needs to disambiguate can inspect ToolArguments.
//
//  Message mapping (TAIMessage -> Gemini contents format)
//    role 'user' / 'assistant'       -> contents[]: role='user' / 'model',
//                                       parts=[{text} or {functionCall} or
//                                       {functionResponse}]
//    role 'system'                   -> systemInstruction.parts (merged)
//    role 'tool' + ckToolResult      -> contents[]: role='user',
//                                       parts=[{functionResponse}]
//
//  Dual-compile: same split as the other adapters (System.Net.HttpClient
//  on Delphi, fphttpclient + opensslsockets on FPC). JSON helpers come
//  from Horse.AI.Internal.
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
  Horse.AI.Types,
  Horse.AI.Provider;

const
  GEMINI_DEFAULT_BASE_URL : string = 'https://generativelanguage.googleapis.com';
  GEMINI_DEFAULT_MODEL    : string = 'gemini-2.0-flash';
  GEMINI_DEFAULT_MAX_TOK  : Int64  = 1024;

type
  EHorseAIGemini = class(Exception);

  THorseAIGemini = class(TInterfacedObject, IAIProvider)
  strict private
    FApiKey: string;
    FBaseUrl: string;
  public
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
// Request body builders.
// ---------------------------------------------------------------------------
function GeminiRole(const ARole: string): string;
begin
  // Gemini roles: 'user' | 'model'. Assistant maps to model. System is
  // special (handled via systemInstruction, not contents).
  if ARole = 'assistant' then Result := 'model'
  else Result := 'user';
end;

function BuildPart(const APart: TAIContentPart): string;
begin
  case APart.Kind of
    ckText:
      Result := '{"text":"' + AIJsonEscape(APart.Text) + '"}';
    ckToolUse:
      // Gemini's args are a JSON object, not a string. ToolArguments is
      // already a JSON object literal (e.g. '{"q":"bar"}') -- inline raw.
      // Fall back to empty object if the client sent nothing.
      if APart.ToolArguments = '' then
        Result := '{"functionCall":{"name":"' + AIJsonEscape(APart.ToolName) + '","args":{}}}'
      else
        Result := '{"functionCall":{"name":"' + AIJsonEscape(APart.ToolName) +
                  '","args":' + APart.ToolArguments + '}}';
    ckToolResult:
      // Gemini wants functionResponse.response as an object. We wrap the
      // caller's content string under a 'content' key; adapters that need
      // a richer object shape should use ckProviderRaw instead.
      Result := '{"functionResponse":{"name":"' + AIJsonEscape(APart.ToolUseId) +
                '","response":{"content":"' + AIJsonEscape(APart.Text) + '"}}}';
    ckProviderRaw:
      Result := APart.ProviderBlockJson;
  end;
end;

function BuildParts(const AContent: TAIContent): string;
var
  LIndex: Integer;
begin
  Result := '[';
  for LIndex := 0 to High(AContent) do
  begin
    if LIndex > 0 then Result := Result + ',';
    Result := Result + BuildPart(AContent[LIndex]);
  end;
  Result := Result + ']';
end;

function BuildContents(const AMessages: TAIMessages; out ASystemText: string): string;
var
  LIndex, LInnerIndex: Integer;
  LMessage: TAIMessage;
  LFirst: Boolean;
begin
  Result := '[';
  ASystemText := '';
  LFirst := True;
  for LIndex := 0 to High(AMessages) do
  begin
    LMessage := AMessages[LIndex];
    if LMessage.Role = 'system' then
    begin
      // Merge system messages into systemInstruction text.
      for LInnerIndex := 0 to High(LMessage.Content) do
        if LMessage.Content[LInnerIndex].Kind = ckText then
        begin
          if ASystemText <> '' then ASystemText := ASystemText + #10;
          ASystemText := ASystemText + LMessage.Content[LInnerIndex].Text;
        end;
      Continue;
    end;
    if not LFirst then Result := Result + ',';
    LFirst := False;
    Result := Result + '{"role":"' + GeminiRole(LMessage.Role) +
              '","parts":' + BuildParts(LMessage.Content) + '}';
  end;
  Result := Result + ']';
end;

function BuildTools(const ATools: TAITools): string;
var
  LIndex: Integer;
begin
  // Gemini's tool shape: {"tools":[{"functionDeclarations":[{...},{...}]}]}.
  // One tools entry per adapter call, containing all declarations.
  Result := '[{"functionDeclarations":[';
  for LIndex := 0 to High(ATools) do
  begin
    if LIndex > 0 then Result := Result + ',';
    Result := Result + '{"name":"' + AIJsonEscape(ATools[LIndex].Name) +
              '","description":"' + AIJsonEscape(ATools[LIndex].Description) +
              '","parameters":' + ATools[LIndex].InputSchemaJson + '}';
  end;
  Result := Result + ']}]';
end;

function BuildRequestBody(const ARequest: TAIRequest; out AModel: string): string;
var
  LMaxTokens: Int64;
  LContents, LSystemText, LCombinedSystem: string;
begin
  AModel := ARequest.Model;
  if AModel = '' then AModel := GEMINI_DEFAULT_MODEL;
  LMaxTokens := ARequest.MaxTokens;
  if LMaxTokens <= 0 then LMaxTokens := GEMINI_DEFAULT_MAX_TOK;

  LContents := BuildContents(ARequest.Messages, LSystemText);
  // Give TAIRequest.SystemPrompt priority -- prepend before anything
  // extracted from 'system' role messages.
  LCombinedSystem := ARequest.SystemPrompt;
  if (LCombinedSystem <> '') and (LSystemText <> '') then
    LCombinedSystem := LCombinedSystem + #10 + LSystemText
  else if LCombinedSystem = '' then
    LCombinedSystem := LSystemText;

  Result := '{"contents":' + LContents;
  if LCombinedSystem <> '' then
    Result := Result + ',"systemInstruction":{"parts":[{"text":"' +
              AIJsonEscape(LCombinedSystem) + '"}]}';
  if Length(ARequest.Tools) > 0 then
    Result := Result + ',"tools":' + BuildTools(ARequest.Tools);
  Result := Result + ',"generationConfig":{"maxOutputTokens":' + IntToStr(LMaxTokens) + '}}';
end;

function NormalizeFinishReason(const AReason: string): string;
var
  LUpper: string;
begin
  LUpper := UpperCase(AReason);
  if LUpper = 'STOP' then Result := 'stop'
  else if LUpper = 'MAX_TOKENS' then Result := 'length'
  else if LUpper = 'SAFETY' then Result := 'refusal'
  else if LUpper = 'RECITATION' then Result := 'refusal'
  else if LUpper = '' then Result := ''
  else Result := LowerCase(AReason);
end;

// ---------------------------------------------------------------------------
// Dispatcher.
// ---------------------------------------------------------------------------
type
  TGeminiDispatcher = class
  strict private
    FSink: IAIEventSink;
    FDoneEmitted: Boolean;
    procedure EmitEvent(const AEvent: TAIEvent);
    procedure HandleCandidate(const ACandidate: TAIJsonObj);
    procedure HandlePart(const APart: TAIJsonObj);
    procedure HandleFunctionCall(const AFunctionCall: TAIJsonObj);
    procedure HandleUsage(const AUsage: TAIJsonObj);
    procedure HandleError(const AError: TAIJsonObj);
    procedure HandlePromptFeedback(const AFeedback: TAIJsonObj);
  public
    constructor Create(const ASink: IAIEventSink);
    procedure OnSSE(const AEventName, AData: string);
    procedure EmitFinalDoneIfMissing(const AFinishReason: string = 'stop');
    procedure EmitError(const ACode, AMessage: string);
    property DoneEmitted: Boolean read FDoneEmitted;
  end;

constructor TGeminiDispatcher.Create(const ASink: IAIEventSink);
begin
  inherited Create;
  FSink := ASink;
  FDoneEmitted := False;
end;

procedure TGeminiDispatcher.EmitEvent(const AEvent: TAIEvent);
begin
  if FSink <> nil then
    FSink.Receive(AEvent);
  if AEvent.Kind = ekDone then
    FDoneEmitted := True;
end;

procedure TGeminiDispatcher.HandleFunctionCall(const AFunctionCall: TAIJsonObj);
var
  LName, LArgs: string;
  LArgsNode: TAIJsonAny;
  LEvt: TAIEvent;
begin
  LName := AIJsonGetString(AFunctionCall, 'name');
  if LName = '' then Exit;
  // Serialise args sub-object back to a JSON string (clients get the raw
  // object text in ToolArgumentsDelta; atomic -- single Delta, then Complete).
  LArgs := '{}';
  LArgsNode := AIJsonGet(AFunctionCall, 'args');
  if LArgsNode <> nil then
    LArgs := AIJsonSerialize(LArgsNode);

  // Tool-call id == function name. Gemini does not provide a per-call id
  // (its functionResponse is matched back by name, not id), so the cleanest
  // normalisation is to surface the name as the id too. Edge case: multiple
  // parallel calls to the SAME function in one turn collapse to one id --
  // which also matches how Gemini itself resolves them. A client that needs
  // to disambiguate can inspect ToolArguments.
  FillChar(LEvt, SizeOf(LEvt), 0);
  LEvt.Kind := ekToolCallStart;
  LEvt.ToolCallId := LName;
  LEvt.ToolName := LName;
  EmitEvent(LEvt);

  FillChar(LEvt, SizeOf(LEvt), 0);
  LEvt.Kind := ekToolCallDelta;
  LEvt.ToolCallId := LName;
  LEvt.ToolArgumentsDelta := LArgs;
  EmitEvent(LEvt);

  FillChar(LEvt, SizeOf(LEvt), 0);
  LEvt.Kind := ekToolCallComplete;
  LEvt.ToolCallId := LName;
  EmitEvent(LEvt);
end;

procedure TGeminiDispatcher.HandlePart(const APart: TAIJsonObj);
var
  LText: string;
  LFc: TAIJsonObj;
  LEvt: TAIEvent;
begin
  if APart = nil then Exit;
  LText := AIJsonGetString(APart, 'text');
  if LText <> '' then
  begin
    FillChar(LEvt, SizeOf(LEvt), 0);
    LEvt.Kind := ekTextDelta;
    LEvt.Text := LText;
    EmitEvent(LEvt);
    Exit;
  end;
  LFc := AIJsonGetObject(APart, 'functionCall');
  if LFc <> nil then
    HandleFunctionCall(LFc);
end;

procedure TGeminiDispatcher.HandleCandidate(const ACandidate: TAIJsonObj);
var
  LContent: TAIJsonObj;
  LParts: TAIJsonArr;
  LIndex: Integer;
  LFinish: string;
  LEvt: TAIEvent;
begin
  if ACandidate = nil then Exit;
  LContent := AIJsonGetObject(ACandidate, 'content');
  if LContent <> nil then
  begin
    LParts := AIJsonGetArray(LContent, 'parts');
    if LParts <> nil then
      for LIndex := 0 to AIJsonArrLen(LParts) - 1 do
        HandlePart(AIJsonAsObject(AIJsonArrItem(LParts, LIndex)));
  end;
  LFinish := AIJsonGetString(ACandidate, 'finishReason');
  if LFinish <> '' then
  begin
    FillChar(LEvt, SizeOf(LEvt), 0);
    LEvt.Kind := ekDone;
    LEvt.FinishReason := NormalizeFinishReason(LFinish);
    EmitEvent(LEvt);
  end;
end;

procedure TGeminiDispatcher.HandleUsage(const AUsage: TAIJsonObj);
var
  LEvt: TAIEvent;
begin
  if AUsage = nil then Exit;
  FillChar(LEvt, SizeOf(LEvt), 0);
  LEvt.Kind := ekUsage;
  LEvt.InputTokens := AIJsonGetInt64(AUsage, 'promptTokenCount', 0);
  LEvt.OutputTokens := AIJsonGetInt64(AUsage, 'candidatesTokenCount', 0);
  EmitEvent(LEvt);
end;

procedure TGeminiDispatcher.HandleError(const AError: TAIJsonObj);
var
  LEvt: TAIEvent;
begin
  if AError = nil then Exit;
  FillChar(LEvt, SizeOf(LEvt), 0);
  LEvt.Kind := ekError;
  LEvt.ErrorCode := AIJsonGetString(AError, 'status', 'upstream');
  LEvt.ErrorMessage := AIJsonGetString(AError, 'message');
  EmitEvent(LEvt);
end;

procedure TGeminiDispatcher.HandlePromptFeedback(const AFeedback: TAIJsonObj);
var
  LReason: string;
  LEvt: TAIEvent;
begin
  if AFeedback = nil then Exit;
  LReason := AIJsonGetString(AFeedback, 'blockReason');
  if LReason = '' then Exit;
  FillChar(LEvt, SizeOf(LEvt), 0);
  LEvt.Kind := ekError;
  LEvt.ErrorCode := 'blocked';
  LEvt.ErrorMessage := 'prompt blocked: ' + LReason;
  EmitEvent(LEvt);
end;

procedure TGeminiDispatcher.OnSSE(const AEventName, AData: string);
var
  LObj, LError, LFeedback, LUsage: TAIJsonObj;
  LCandidates: TAIJsonArr;
  LIndex: Integer;
begin
  LObj := AIParseJsonObject(AData);
  if LObj = nil then Exit;
  try
    LError := AIJsonGetObject(LObj, 'error');
    if LError <> nil then
    begin
      HandleError(LError);
      Exit;
    end;
    LFeedback := AIJsonGetObject(LObj, 'promptFeedback');
    if LFeedback <> nil then
      HandlePromptFeedback(LFeedback);
    LCandidates := AIJsonGetArray(LObj, 'candidates');
    if LCandidates <> nil then
      for LIndex := 0 to AIJsonArrLen(LCandidates) - 1 do
        HandleCandidate(AIJsonAsObject(AIJsonArrItem(LCandidates, LIndex)));
    LUsage := AIJsonGetObject(LObj, 'usageMetadata');
    if LUsage <> nil then
      HandleUsage(LUsage);
  finally
    LObj.Free;
  end;
end;

procedure TGeminiDispatcher.EmitFinalDoneIfMissing(const AFinishReason: string);
var
  LEvt: TAIEvent;
begin
  if FDoneEmitted then Exit;
  FillChar(LEvt, SizeOf(LEvt), 0);
  LEvt.Kind := ekDone;
  LEvt.FinishReason := AFinishReason;
  EmitEvent(LEvt);
end;

procedure TGeminiDispatcher.EmitError(const ACode, AMessage: string);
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
function DoGeminiPost(const AUrl, ABody: string; AOutStream: TStream): Integer;
var
  LClient: TFPHTTPClient;
  LReq: TStringStream;
begin
  LClient := TFPHTTPClient.Create(nil);
  LReq := TStringStream.Create(ABody);
  try
    LClient.AddHeader('Content-Type', 'application/json');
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
function DoGeminiPost(const AUrl, ABody: string; AOutStream: TStream): Integer;
var
  LClient: THTTPClient;
  LReq: TStringStream;
  LResp: IHTTPResponse;
begin
  LClient := THTTPClient.Create;
  LReq := TStringStream.Create(ABody, TEncoding.UTF8);
  try
    LClient.ContentType := 'application/json';
    LClient.CustomHeaders['Accept'] := 'text/event-stream';
    LResp := LClient.Post(AUrl, LReq, AOutStream);
    Result := LResp.StatusCode;
  finally
    LReq.Free;
    LClient.Free;
  end;
end;
{$IFEND}

{ THorseAIGemini }

constructor THorseAIGemini.Create(const AApiKey, ABaseUrl: string);
begin
  inherited Create;
  if AApiKey = '' then
    raise EHorseAIGemini.Create('THorseAIGemini: AApiKey is empty');
  FApiKey := AApiKey;
  if ABaseUrl <> '' then FBaseUrl := ABaseUrl else FBaseUrl := GEMINI_DEFAULT_BASE_URL;
end;

function THorseAIGemini.Name: string;
begin
  Result := 'gemini';
end;

function THorseAIGemini.SupportsStreaming: Boolean;
begin
  Result := True;
end;

procedure THorseAIGemini.Stream(const ARequest: TAIRequest; const ASink: IAIEventSink);
var
  LBody, LModel, LUrl: string;
  LDispatcher: TGeminiDispatcher;
  LParser: TAISSEParserStream;
  LStatus: Integer;
  LRawBody: string;
  LErrorObj, LInnerError: TAIJsonObj;
  LErrCode, LErrMsg: string;
begin
  if ASink = nil then
    raise EHorseAIGemini.Create('Stream: ASink is nil');

  LBody := BuildRequestBody(ARequest, LModel);
  LUrl := FBaseUrl + '/v1beta/models/' + LModel +
          ':streamGenerateContent?alt=sse&key=' + FApiKey;

  LDispatcher := TGeminiDispatcher.Create(ASink);
  LParser := TAISSEParserStream.Create(LDispatcher.OnSSE);
  try
    try
      LStatus := DoGeminiPost(LUrl, LBody, LParser);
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
              LErrCode := AIJsonGetString(LInnerError, 'status', LErrCode);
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
