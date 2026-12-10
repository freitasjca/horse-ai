unit Horse.AI.JsonRpc;

{$IF DEFINED(FPC)}{$MODE DELPHI}{$H+}{$ENDIF}

// =============================================================================
//  horse-ai -- optional JSON-RPC facade
//  -----------------------------------------------------------------------------
//  Exposes four methods on the horse-jsonrpc default server:
//
//    ai.providers()
//      -> ["anthropic", "openai", "gemini"]   (whichever are registered)
//
//    ai.models(provider)
//      -> ["model-a", "model-b", ...]         (static list per known provider
//                                              in v1; a runtime discover() hook
//                                              is a v2 addition to IAIProvider)
//
//    ai.chat(provider, model?, system?, messages, max_tokens?, tools?)
//      -> {"stream_id": "strm_...", "stream_url": "/streams/strm_..."}
//         Always creates a stream (streaming-only; sync mode rejected per
//         the task #9 design decision). The client then GETs stream_url to
//         consume SSE events, and DELETEs it to cancel.
//
//    ai.cancel(stream_id)
//      -> {"cancelled": true}   (true iff the stream existed at Cancel time;
//                                false if unknown. Idempotent -- a repeat
//                                cancel on the same id returns false once
//                                the stream has been removed.)
//
//  Error codes
//    -32602  Invalid params        (missing/malformed field)
//    -32010  Provider not registered (Horse.AI.* server-error range)
//    -32011  Stream not found
//
//  This unit is OPTIONAL. The base horse-ai package does not depend on
//  horse-jsonrpc; only this facade does. Host apps that don't want JSON-RPC
//  can call Horse.AI.StreamManager.Default.CreateStream directly and mount
//  their own HTTP creation route.
//
//  Dual-compile: horse-jsonrpc's existing Horse.JsonRpc.Json shim provides
//  the compile-split; this unit stays agnostic.
// =============================================================================

interface

uses
{$IF DEFINED(FPC)}
  SysUtils,
  Classes;
{$ELSE}
  System.SysUtils,
  System.Classes;
{$IFEND}

type
  THorseAIJsonRpc = class
  public
    // Registers ai.providers / ai.models / ai.chat / ai.cancel on the
    // horse-jsonrpc default server. The host app is responsible for
    // mounting the JSON-RPC route itself:
    //
    //   Horse.AI.JsonRpc.RegisterMethods;
    //   THorse.Post('/rpc', THorseJsonRpc.New());
    //
    // The SSE routes (GET/DELETE /streams/:id) are mounted separately via
    // THorseAI.RegisterSSERoutes; this method does NOT mount them.
    class procedure RegisterMethods;
  end;

implementation

uses
  Horse.JsonRpc,
  Horse.JsonRpc.Json,
  Horse.AI.Types,
  Horse.AI.Provider,
  Horse.AI.StreamManager;

const
  // Horse.AI-local server-error codes within the JSON-RPC server-error
  // range (-32099..-32000). Documented at the top of the unit.
  AIRPC_PROVIDER_NOT_REGISTERED = -32010;
  AIRPC_STREAM_NOT_FOUND        = -32011;

// ---------------------------------------------------------------------------
// Request-param helpers.
// ---------------------------------------------------------------------------
function ReqString(const AParams: TJsonObjectNode; const AName: string;
                   const ARequired: Boolean): string;
var
  LNode: TJsonNode;
begin
  LNode := JsonObjectFind(AParams, AName);
  if LNode = nil then
  begin
    if ARequired then
      raise EHorseJsonRpcError.Create(JSONRPC_INVALID_PARAMS, 'Invalid params',
        JsonNewString('missing "' + AName + '"'));
    Exit('');
  end;
  if JsonKind(LNode) <> jnkString then
    raise EHorseJsonRpcError.Create(JSONRPC_INVALID_PARAMS, 'Invalid params',
      JsonNewString('"' + AName + '" must be a string'));
  Result := JsonAsString(LNode);
end;

function OptionalInt64(const AParams: TJsonObjectNode; const AName: string;
                       const ADefault: Int64): Int64;
var
  LNode: TJsonNode;
begin
  LNode := JsonObjectFind(AParams, AName);
  if LNode = nil then Exit(ADefault);
  if not JsonIsIntegral(LNode) then
    raise EHorseJsonRpcError.Create(JSONRPC_INVALID_PARAMS, 'Invalid params',
      JsonNewString('"' + AName + '" must be an integer'));
  Result := JsonAsInt64(LNode);
end;

// ---------------------------------------------------------------------------
// TAIContent / TAIMessages / TAITools parsers. Accepts both shorthand
// forms (content as string) and typed forms (content as array of parts).
// ---------------------------------------------------------------------------
function ParseContent(const ANode: TJsonNode; const AContext: string): TAIContent;
var
  LArr: TJsonArrayNode;
  LItem, LTypeNode, LTextNode, LIdNode, LNameNode, LArgsNode,
    LContentNode, LIsErrorNode: TJsonNode;
  LItemObj: TJsonObjectNode;
  LKind: string;
  LIndex, LCount: Integer;
  LPart: TAIContentPart;
begin
  SetLength(Result, 0);
  if ANode = nil then Exit;

  // Shorthand: "content": "Hello" -> one ckText part.
  if JsonKind(ANode) = jnkString then
  begin
    SetLength(Result, 1);
    Result[0].Kind := ckText;
    Result[0].Text := JsonAsString(ANode);
    Exit;
  end;

  if JsonKind(ANode) <> jnkArray then
    raise EHorseJsonRpcError.Create(JSONRPC_INVALID_PARAMS, 'Invalid params',
      JsonNewString(AContext + ' "content" must be a string or an array'));

  LArr := TJsonArrayNode(ANode);
  LCount := JsonArrayCount(LArr);
  SetLength(Result, LCount);
  for LIndex := 0 to LCount - 1 do
  begin
    LItem := JsonArrayItem(LArr, LIndex);
    if (LItem = nil) or (JsonKind(LItem) <> jnkObject) then
      raise EHorseJsonRpcError.Create(JSONRPC_INVALID_PARAMS, 'Invalid params',
        JsonNewString(AContext + ' content[i] must be an object'));
    LItemObj := TJsonObjectNode(LItem);

    LTypeNode := JsonObjectFind(LItemObj, 'type');
    if (LTypeNode = nil) or (JsonKind(LTypeNode) <> jnkString) then
      raise EHorseJsonRpcError.Create(JSONRPC_INVALID_PARAMS, 'Invalid params',
        JsonNewString(AContext + ' content[i].type is required'));
    LKind := JsonAsString(LTypeNode);

    if LKind = 'text' then
    begin
      LTextNode := JsonObjectFind(LItemObj, 'text');
      LPart.Kind := ckText;
      LPart.Text := JsonAsString(LTextNode);
    end
    else if LKind = 'tool_use' then
    begin
      LIdNode := JsonObjectFind(LItemObj, 'id');
      LNameNode := JsonObjectFind(LItemObj, 'name');
      LArgsNode := JsonObjectFind(LItemObj, 'input');
      LPart.Kind := ckToolUse;
      LPart.ToolUseId := JsonAsString(LIdNode);
      LPart.ToolName := JsonAsString(LNameNode);
      // Re-serialise input back to a JSON string -- adapters embed it
      // verbatim into provider-specific bodies.
      if LArgsNode <> nil then
        LPart.ToolArguments := JsonToText(LArgsNode)
      else
        LPart.ToolArguments := '{}';
    end
    else if LKind = 'tool_result' then
    begin
      LIdNode := JsonObjectFind(LItemObj, 'tool_use_id');
      LContentNode := JsonObjectFind(LItemObj, 'content');
      LIsErrorNode := JsonObjectFind(LItemObj, 'is_error');
      LPart.Kind := ckToolResult;
      LPart.ToolUseId := JsonAsString(LIdNode);
      if LContentNode <> nil then
        LPart.Text := JsonAsString(LContentNode);
      if (LIsErrorNode <> nil) and (JsonKind(LIsErrorNode) = jnkBoolean) then
        LPart.IsError := JsonAsBoolean(LIsErrorNode);
    end
    else if LKind = 'provider_raw' then
    begin
      LPart.Kind := ckProviderRaw;
      LPart.ProviderBlockJson := JsonToText(LItemObj);
    end
    else
      raise EHorseJsonRpcError.Create(JSONRPC_INVALID_PARAMS, 'Invalid params',
        JsonNewString(AContext + ' unknown content type "' + LKind + '"'));

    Result[LIndex] := LPart;
  end;
end;

function ParseMessages(const ANode: TJsonNode): TAIMessages;
var
  LArr: TJsonArrayNode;
  LItem, LRoleNode, LContentNode: TJsonNode;
  LItemObj: TJsonObjectNode;
  LIndex, LCount: Integer;
  LMessage: TAIMessage;
  LContext: string;
begin
  SetLength(Result, 0);
  if ANode = nil then
    raise EHorseJsonRpcError.Create(JSONRPC_INVALID_PARAMS, 'Invalid params',
      JsonNewString('"messages" is required'));
  if JsonKind(ANode) <> jnkArray then
    raise EHorseJsonRpcError.Create(JSONRPC_INVALID_PARAMS, 'Invalid params',
      JsonNewString('"messages" must be an array'));

  LArr := TJsonArrayNode(ANode);
  LCount := JsonArrayCount(LArr);
  SetLength(Result, LCount);
  for LIndex := 0 to LCount - 1 do
  begin
    LContext := 'messages[' + IntToStr(LIndex) + ']';
    LItem := JsonArrayItem(LArr, LIndex);
    if (LItem = nil) or (JsonKind(LItem) <> jnkObject) then
      raise EHorseJsonRpcError.Create(JSONRPC_INVALID_PARAMS, 'Invalid params',
        JsonNewString(LContext + ' must be an object'));
    LItemObj := TJsonObjectNode(LItem);

    LRoleNode := JsonObjectFind(LItemObj, 'role');
    if (LRoleNode = nil) or (JsonKind(LRoleNode) <> jnkString) then
      raise EHorseJsonRpcError.Create(JSONRPC_INVALID_PARAMS, 'Invalid params',
        JsonNewString(LContext + '.role is required'));
    LMessage.Role := JsonAsString(LRoleNode);

    LContentNode := JsonObjectFind(LItemObj, 'content');
    LMessage.Content := ParseContent(LContentNode, LContext);

    Result[LIndex] := LMessage;
  end;
end;

function ParseTools(const ANode: TJsonNode): TAITools;
var
  LArr: TJsonArrayNode;
  LItem, LSchemaNode: TJsonNode;
  LItemObj: TJsonObjectNode;
  LIndex, LCount: Integer;
  LTool: TAITool;
  LContext: string;
begin
  SetLength(Result, 0);
  if ANode = nil then Exit;
  if JsonKind(ANode) <> jnkArray then
    raise EHorseJsonRpcError.Create(JSONRPC_INVALID_PARAMS, 'Invalid params',
      JsonNewString('"tools" must be an array'));

  LArr := TJsonArrayNode(ANode);
  LCount := JsonArrayCount(LArr);
  SetLength(Result, LCount);
  for LIndex := 0 to LCount - 1 do
  begin
    LContext := 'tools[' + IntToStr(LIndex) + ']';
    LItem := JsonArrayItem(LArr, LIndex);
    if (LItem = nil) or (JsonKind(LItem) <> jnkObject) then
      raise EHorseJsonRpcError.Create(JSONRPC_INVALID_PARAMS, 'Invalid params',
        JsonNewString(LContext + ' must be an object'));
    LItemObj := TJsonObjectNode(LItem);

    LTool.Name := JsonAsString(JsonObjectFind(LItemObj, 'name'));
    LTool.Description := JsonAsString(JsonObjectFind(LItemObj, 'description'));
    LSchemaNode := JsonObjectFind(LItemObj, 'input_schema');
    if LSchemaNode <> nil then
      LTool.InputSchemaJson := JsonToText(LSchemaNode)
    else
      LTool.InputSchemaJson := '{}';

    if LTool.Name = '' then
      raise EHorseJsonRpcError.Create(JSONRPC_INVALID_PARAMS, 'Invalid params',
        JsonNewString(LContext + '.name is required'));

    Result[LIndex] := LTool;
  end;
end;

function BuildAIRequest(const AParams: TJsonObjectNode): TAIRequest;
begin
  Result.Model := ReqString(AParams, 'model', False);
  Result.SystemPrompt := ReqString(AParams, 'system', False);
  Result.MaxTokens := OptionalInt64(AParams, 'max_tokens', 0);
  Result.Messages := ParseMessages(JsonObjectFind(AParams, 'messages'));
  Result.Tools := ParseTools(JsonObjectFind(AParams, 'tools'));
  Result.ExtraJson := ReqString(AParams, 'extra_json', False);
end;

// ---------------------------------------------------------------------------
// Static per-provider default model lists. v1 convenience: the real set
// of available models is defined on the provider's side (and the user's
// account). A v2 improvement is a discover() hook on IAIProvider.
// ---------------------------------------------------------------------------
function DefaultModelsFor(const AProviderName: string): TArray<string>;
begin
  if AProviderName = 'anthropic' then
  begin
    SetLength(Result, 3);
    Result[0] := 'claude-opus-4-7';
    Result[1] := 'claude-sonnet-4-6';
    Result[2] := 'claude-haiku-4-5';
  end
  else if AProviderName = 'openai' then
  begin
    SetLength(Result, 2);
    Result[0] := 'gpt-4o';
    Result[1] := 'gpt-4o-mini';
  end
  else if AProviderName = 'gemini' then
  begin
    SetLength(Result, 2);
    Result[0] := 'gemini-2.0-flash';
    Result[1] := 'gemini-1.5-pro';
  end
  else
    SetLength(Result, 0);
end;

// ---------------------------------------------------------------------------
// Handlers. Plain procedures so they compile on FPC without closures.
// ---------------------------------------------------------------------------
function HandleAIProviders(const ACall: THorseJsonRpcCall): TJsonNode;
var
  LNames: TArray<string>;
  LArr: TJsonArrayNode;
  LIndex: Integer;
begin
  LNames := THorseAIProviderRegistry.Default.ProviderNames;
  LArr := JsonNewArray;
  for LIndex := 0 to High(LNames) do
    JsonArrayAdd(LArr, JsonNewString(LNames[LIndex]));
  Result := LArr;
end;

function HandleAIModels(const ACall: THorseJsonRpcCall): TJsonNode;
var
  LParams: TJsonObjectNode;
  LArr: TJsonArrayNode;
  LArgs: TJsonArrayNode;
  LProvider: string;
  LModels: TArray<string>;
  LIndex: Integer;
begin
  // Accept positional ["anthropic"] or named {"provider":"anthropic"}.
  LProvider := '';
  LParams := ACall.ParamsAsObject;
  if LParams <> nil then
    LProvider := ReqString(LParams, 'provider', True)
  else
  begin
    LArgs := ACall.ParamsAsArray;
    if (LArgs <> nil) and (JsonArrayCount(LArgs) >= 1) then
      LProvider := JsonAsString(JsonArrayItem(LArgs, 0));
  end;
  if LProvider = '' then
    raise EHorseJsonRpcError.Create(JSONRPC_INVALID_PARAMS, 'Invalid params',
      JsonNewString('ai.models requires a provider name'));

  LModels := DefaultModelsFor(LProvider);
  LArr := JsonNewArray;
  for LIndex := 0 to High(LModels) do
    JsonArrayAdd(LArr, JsonNewString(LModels[LIndex]));
  Result := LArr;
end;

function HandleAIChat(const ACall: THorseJsonRpcCall): TJsonNode;
var
  LParams: TJsonObjectNode;
  LStreamNode: TJsonNode;
  LProvider: string;
  LDummy: IAIProvider;
  LRequest: TAIRequest;
  LStreamId: string;
  LResult: TJsonObjectNode;
begin
  LParams := ACall.ParamsAsObject;
  if LParams = nil then
    raise EHorseJsonRpcError.Create(JSONRPC_INVALID_PARAMS, 'Invalid params',
      JsonNewString('ai.chat expects a named-params object'));

  // Reject sync mode explicitly: this facade is streaming-only.
  LStreamNode := JsonObjectFind(LParams, 'stream');
  if (LStreamNode <> nil) and (JsonKind(LStreamNode) = jnkBoolean)
     and (not JsonAsBoolean(LStreamNode)) then
    raise EHorseJsonRpcError.Create(JSONRPC_INVALID_PARAMS, 'Invalid params',
      JsonNewString('ai.chat is streaming-only; "stream": false is not supported'));

  LProvider := ReqString(LParams, 'provider', True);

  // Pre-flight the provider lookup so the client gets a clean -32010 instead
  // of a stream_id that will fail at GET time with 500.
  if not THorseAIProviderRegistry.Default.TryGetProvider(LProvider, LDummy) then
    raise EHorseJsonRpcError.Create(AIRPC_PROVIDER_NOT_REGISTERED,
      'Provider not registered', JsonNewString(LProvider));

  LRequest := BuildAIRequest(LParams);
  LStreamId := THorseAIStreamManager.Default.CreateStream(LProvider, LRequest);

  LResult := JsonNewObject;
  JsonObjectAdd(LResult, 'stream_id', JsonNewString(LStreamId));
  // Relative URL: the server-side route handler at GET /streams/:id picks
  // up the stream. Host apps that mount under a prefix should prepend
  // their own path client-side. A base-path hook on THorseAI is a future
  // addition if needed.
  JsonObjectAdd(LResult, 'stream_url', JsonNewString('/streams/' + LStreamId));
  Result := LResult;
end;

function HandleAICancel(const ACall: THorseJsonRpcCall): TJsonNode;
var
  LParams: TJsonObjectNode;
  LArgs: TJsonArrayNode;
  LStreamId: string;
  LCancelled: Boolean;
  LResult: TJsonObjectNode;
begin
  LStreamId := '';
  LParams := ACall.ParamsAsObject;
  if LParams <> nil then
    LStreamId := ReqString(LParams, 'stream_id', True)
  else
  begin
    LArgs := ACall.ParamsAsArray;
    if (LArgs <> nil) and (JsonArrayCount(LArgs) >= 1) then
      LStreamId := JsonAsString(JsonArrayItem(LArgs, 0));
  end;
  if LStreamId = '' then
    raise EHorseJsonRpcError.Create(JSONRPC_INVALID_PARAMS, 'Invalid params',
      JsonNewString('ai.cancel requires a stream_id'));

  LCancelled := THorseAIStreamManager.Default.Cancel(LStreamId);

  LResult := JsonNewObject;
  JsonObjectAdd(LResult, 'cancelled', JsonNewBoolean(LCancelled));
  Result := LResult;
end;

{ THorseAIJsonRpc }

class procedure THorseAIJsonRpc.RegisterMethods;
begin
  THorseJsonRpcServer.Default.RegisterMethod('ai.providers', HandleAIProviders);
  THorseJsonRpcServer.Default.RegisterMethod('ai.models',    HandleAIModels);
  THorseJsonRpcServer.Default.RegisterMethod('ai.chat',      HandleAIChat);
  THorseJsonRpcServer.Default.RegisterMethod('ai.cancel',    HandleAICancel);
end;

end.
