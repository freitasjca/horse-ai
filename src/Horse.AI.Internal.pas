unit Horse.AI.Internal;

{$IF DEFINED(FPC)}{$MODE DELPHI}{$H+}{$ENDIF}

// =============================================================================
//  horse-ai -- shared adapter utilities
//  -----------------------------------------------------------------------------
//  Code every adapter needs: JSON escaping (for building request bodies via
//  string concat), a small JSON-reading facade compile-guarded across
//  System.JSON (Delphi) and fpjson/jsonparser (FPC), and a generic SSE
//  parser stream that dispatches each complete `event: ... \n data: ... \n\n`
//  block to a method-of-object handler.
//
//  Scope: the minimum surface the v1 adapters (OpenAI, Gemini) need. Not a
//  general-purpose JSON library -- extend only when a concrete adapter
//  requires a missing accessor.
//
//  The Anthropic adapter (Horse.AI.Anthropic) was written before this unit
//  existed and keeps its own local copies of these helpers. Refactoring it
//  to use Horse.AI.Internal is a follow-up; the duplication is deliberate
//  not-yet-cleaned-up, not a design choice. Noted in inventory.
// =============================================================================

interface

uses
{$IF DEFINED(FPC)}
  SysUtils,
  Classes,
  fpjson,
  jsonparser;
{$ELSE}
  System.SysUtils,
  System.Classes,
  System.JSON;
{$IFEND}

type
  TAIJsonObj = TJSONObject;
  TAIJsonArr = TJSONArray;
  TAIJsonAny = {$IF DEFINED(FPC)}TJSONData{$ELSE}TJSONValue{$IFEND};

  // SSE event handler signature. `AEventName` may be empty when the
  // upstream omits `event:` lines (OpenAI style); the parser substitutes
  // 'message' in that case.
  TAISSEEventHandler = procedure(const AEventName, AData: string) of object;

  // Generic SSE parser as a write-only TStream. HTTP clients write the
  // response body here; each Write accumulates bytes, scans for \n\n
  // terminators, and dispatches complete events inline. On handler
  // exceptions the parser latches FAborted and short-circuits subsequent
  // writes so the HTTP client's read loop doesn't fight it.
  TAISSEParserStream = class(TStream)
  strict private
    FBuffer: string;
    FHandler: TAISSEEventHandler;
    FAborted: Boolean;
    FAbortMessage: string;
    procedure DispatchEvent(const AEventText: string);
  public
    constructor Create(const AHandler: TAISSEEventHandler);
    function Read(var ABuffer; ACount: Longint): Longint; override;
    function Write(const ABuffer; ACount: Longint): Longint; override;
    function Seek(AOffset: Longint; AOrigin: Word): Longint; override;
    property Aborted: Boolean read FAborted;
    property AbortMessage: string read FAbortMessage;
    property RawBuffer: string read FBuffer;
  end;

function AIJsonEscape(const S: string): string;

function AIParseJsonObject(const AText: string): TAIJsonObj;
function AIJsonGet(const AObj: TAIJsonObj; const AName: string): TAIJsonAny;
function AIJsonGetString(const AObj: TAIJsonObj; const AName: string; const ADefault: string = ''): string;
function AIJsonGetInt64(const AObj: TAIJsonObj; const AName: string; const ADefault: Int64 = 0): Int64;
function AIJsonGetObject(const AObj: TAIJsonObj; const AName: string): TAIJsonObj;
function AIJsonGetArray(const AObj: TAIJsonObj; const AName: string): TAIJsonArr;
function AIJsonArrLen(const AArr: TAIJsonArr): Integer;
function AIJsonArrItem(const AArr: TAIJsonArr; AIndex: Integer): TAIJsonAny;
function AIJsonAsObject(const ANode: TAIJsonAny): TAIJsonObj;
function AIJsonAsString(const ANode: TAIJsonAny): string;
function AIJsonAsInt64(const ANode: TAIJsonAny): Int64;
function AIJsonSerialize(const AObj: TAIJsonAny): string;

implementation

function AIJsonEscape(const S: string): string;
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

function AIParseJsonObject(const AText: string): TAIJsonObj;
var
  LValue: TAIJsonAny;
begin
  // Normalise behaviour across compilers: Delphi's TJSONObject.ParseJSONValue
  // returns nil on invalid input; FPC's GetJSON raises EJSONParser. Catch on
  // both so adapter code can treat "parse returned nil" uniformly without
  // provider-specific try/except blocks.
  LValue := nil;
  try
{$IF DEFINED(FPC)}
    LValue := GetJSON(AText);
{$ELSE}
    LValue := TJSONObject.ParseJSONValue(AText);
{$IFEND}
  except
    Exit(nil);
  end;
  if (LValue = nil) or not (LValue is TAIJsonObj) then
  begin
    if LValue <> nil then LValue.Free;
    Exit(nil);
  end;
  Result := TAIJsonObj(LValue);
end;

function AIJsonGet(const AObj: TAIJsonObj; const AName: string): TAIJsonAny;
begin
  if AObj = nil then Exit(nil);
{$IF DEFINED(FPC)}
  Result := AObj.Find(AName);
{$ELSE}
  Result := AObj.GetValue(AName);
{$IFEND}
end;

function AIJsonGetString(const AObj: TAIJsonObj; const AName: string; const ADefault: string): string;
var
  LNode: TAIJsonAny;
begin
  LNode := AIJsonGet(AObj, AName);
  if LNode = nil then Exit(ADefault);
  Result := AIJsonAsString(LNode);
end;

function AIJsonGetInt64(const AObj: TAIJsonObj; const AName: string; const ADefault: Int64): Int64;
var
  LNode: TAIJsonAny;
begin
  LNode := AIJsonGet(AObj, AName);
  if LNode = nil then Exit(ADefault);
  Result := AIJsonAsInt64(LNode);
end;

function AIJsonGetObject(const AObj: TAIJsonObj; const AName: string): TAIJsonObj;
begin
  Result := AIJsonAsObject(AIJsonGet(AObj, AName));
end;

function AIJsonGetArray(const AObj: TAIJsonObj; const AName: string): TAIJsonArr;
var
  LNode: TAIJsonAny;
begin
  LNode := AIJsonGet(AObj, AName);
  if (LNode <> nil) and (LNode is TAIJsonArr) then
    Result := TAIJsonArr(LNode)
  else
    Result := nil;
end;

function AIJsonArrLen(const AArr: TAIJsonArr): Integer;
begin
  if AArr = nil then Exit(0);
  Result := AArr.Count;
end;

function AIJsonArrItem(const AArr: TAIJsonArr; AIndex: Integer): TAIJsonAny;
begin
  if (AArr = nil) or (AIndex < 0) or (AIndex >= AArr.Count) then
    Exit(nil);
{$IF DEFINED(FPC)}
  Result := AArr.Items[AIndex];
{$ELSE}
  Result := AArr.Items[AIndex];
{$IFEND}
end;

function AIJsonAsObject(const ANode: TAIJsonAny): TAIJsonObj;
begin
  if (ANode <> nil) and (ANode is TAIJsonObj) then
    Result := TAIJsonObj(ANode)
  else
    Result := nil;
end;

function AIJsonAsString(const ANode: TAIJsonAny): string;
begin
  if ANode = nil then Exit('');
{$IF DEFINED(FPC)}
  Result := ANode.AsString;
{$ELSE}
  if ANode is TJSONString then
    Result := TJSONString(ANode).Value
  else
    Result := ANode.ToString;
{$IFEND}
end;

function AIJsonAsInt64(const ANode: TAIJsonAny): Int64;
begin
  if ANode = nil then Exit(0);
{$IF DEFINED(FPC)}
  Result := ANode.AsInt64;
{$ELSE}
  if ANode is TJSONNumber then
    Result := TJSONNumber(ANode).AsInt64
  else
    Result := 0;
{$IFEND}
end;

function AIJsonSerialize(const AObj: TAIJsonAny): string;
begin
  if AObj = nil then Exit('null');
{$IF DEFINED(FPC)}
  Result := AObj.AsJSON;
{$ELSE}
  Result := AObj.ToJSON;
{$IFEND}
end;

{ TAISSEParserStream }

constructor TAISSEParserStream.Create(const AHandler: TAISSEEventHandler);
begin
  inherited Create;
  FHandler := AHandler;
  FAborted := False;
end;

function TAISSEParserStream.Read(var ABuffer; ACount: Longint): Longint;
begin
  Result := 0;
end;

function TAISSEParserStream.Seek(AOffset: Longint; AOrigin: Word): Longint;
begin
  Result := 0;
end;

procedure TAISSEParserStream.DispatchEvent(const AEventText: string);
var
  LLine, LRest, LEventName, LData: string;
  LPos, LLen: Integer;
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
  // OpenAI and Gemini omit `event:` lines entirely; call the handler with
  // 'message' so it can match a default branch instead of silently dropping.
  if (LEventName = '') and (LData <> '') then
    LEventName := 'message';
  if (LEventName <> '') and Assigned(FHandler) then
  begin
    try
      FHandler(LEventName, LData);
    except
      on E: Exception do
      begin
        FAborted := True;
        FAbortMessage := E.Message;
      end;
    end;
  end;
end;

function TAISSEParserStream.Write(const ABuffer; ACount: Longint): Longint;
var
  LBytes: TBytes;
  LChunk: string;
  LBlankPos: Integer;
  LEventText: string;
begin
  Result := ACount;
  if FAborted or (ACount <= 0) then Exit;

  SetLength(LBytes, ACount);
  Move(ABuffer, LBytes[0], ACount);
  LChunk := TEncoding.UTF8.GetString(LBytes);
  LChunk := StringReplace(LChunk, #13#10, #10, [rfReplaceAll]);
  FBuffer := FBuffer + LChunk;

  while True do
  begin
    LBlankPos := Pos(#10#10, FBuffer);
    if LBlankPos = 0 then Break;
    LEventText := Copy(FBuffer, 1, LBlankPos - 1);
    Delete(FBuffer, 1, LBlankPos + 1);
    DispatchEvent(LEventText);
    if FAborted then Break;
  end;
end;

end.
