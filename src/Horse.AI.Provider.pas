unit Horse.AI.Provider;

{$IF DEFINED(FPC)}{$MODE DELPHI}{$H+}{$ENDIF}

// =============================================================================
//  horse-ai -- provider interface + registry
//  -----------------------------------------------------------------------------
//  The abstract surface. Concrete adapters (Anthropic / OpenAI / Gemini) live
//  in their own units (task #6, task #8) and implement IAIProvider; the
//  registry is a thread-safe lookup by case-insensitive name, plus an optional
//  credential resolver.
//
//  Design notes
//    - Credentials are NOT fields on IAIProvider. Two viable patterns coexist:
//        (a) construct an adapter with its own credential          (simplest)
//            TAnthropic.Create(GetEnvironmentVariable('ANTHROPIC_API_KEY'));
//        (b) register a resolver on the registry; adapters that want a
//            centralised keystore call Registry.TryResolveCredential(Name).
//      This unit mandates neither. Whichever an adapter picks is private to it.
//
//    - Registration is expected at startup, lookup under load. Both are
//      locked (TCriticalSection); registration is rare, lookups hold the lock
//      for one Dictionary.TryGetValue call.
//
//    - A process-wide Default registry is exposed for the common case of a
//      single singleton. Module-local, no mutable globals in the public API.
// =============================================================================

interface

uses
{$IF DEFINED(FPC)}
  SysUtils,
  Classes,
  SyncObjs,
  Generics.Collections,
{$ELSE}
  System.SysUtils,
  System.Classes,
  System.SyncObjs,
  System.Generics.Collections,
{$IFEND}
  Horse.AI.Types;

type
  EHorseAIProvider          = class(Exception);
  EHorseAIProviderNotFound  = class(EHorseAIProvider);
  EHorseAIProviderDuplicate = class(EHorseAIProvider);

  // ---------------------------------------------------------------------------
  // Optional credential resolver.
  //
  // An adapter that uses the registry's resolver asks for its own provider
  // name, e.g. the Anthropic adapter calls Resolve('anthropic') and expects a
  // non-empty API key back. Empty return means "no credential configured" --
  // the adapter decides whether to fail loudly or fall back.
  // ---------------------------------------------------------------------------
  IAICredentialResolver = interface
    ['{B2C5D3E1-4F6A-4D5B-8C7E-9A0B1C2D3E4F}']
    function Resolve(const AProviderName: string): string;
  end;

  // ---------------------------------------------------------------------------
  // Provider interface -- the contract every adapter implements.
  //
  //   Name                -- lowercase canonical tag ('anthropic', 'openai',
  //                          'gemini'). Used for registry lookup and credential
  //                          resolution. Must be non-empty, stable for the
  //                          lifetime of the instance.
  //   SupportsStreaming   -- true if Stream() emits incremental events; false
  //                          if it only emits a single ekDone (not useful in
  //                          v1, but keeps the contract open for v2 adapters).
  //   Stream              -- run one request end to end. Emits events through
  //                          ASink until it emits exactly one terminal event
  //                          (ekDone or ekError). Blocking call; the stream
  //                          manager invokes it from a worker.
  //
  // Cancellation (task #7) is delivered by closing the upstream HTTP
  // connection the adapter holds -- no cancellation parameter on this method.
  // ---------------------------------------------------------------------------
  IAIProvider = interface
    ['{A1B2C3D4-5E6F-4789-ABCD-012345678901}']
    function Name: string;
    function SupportsStreaming: Boolean;
    procedure Stream(const ARequest: TAIRequest; const ASink: IAIEventSink);
  end;

  // ---------------------------------------------------------------------------
  // Registry interface.
  //
  // Lookups are case-insensitive: 'Anthropic', 'anthropic', 'ANTHROPIC' all
  // resolve the same provider. Registered names are normalised to lowercase
  // internally; ProviderNames returns the original casing each provider
  // declared.
  // ---------------------------------------------------------------------------
  IAIProviderRegistry = interface
    ['{C3D4E5F6-7890-4ABC-DEF0-123456789012}']
    procedure RegisterProvider(const AProvider: IAIProvider);
    function GetProvider(const AName: string): IAIProvider;
    function TryGetProvider(const AName: string; out AProvider: IAIProvider): Boolean;
    function ProviderNames: TArray<string>;

    procedure SetCredentialResolver(const AResolver: IAICredentialResolver);
    function TryResolveCredential(const AProviderName: string; out ACredential: string): Boolean;
  end;

  // ---------------------------------------------------------------------------
  // Default registry implementation.
  //
  // Thread-safe via one critical section. Dictionary keyed by lowercased name;
  // values are IAIProvider references (auto-ref-counted). The implementation
  // keeps the provider's original-cased Name separately via the provider's
  // own Name method -- ProviderNames queries each stored provider rather than
  // echoing the lowered keys.
  // ---------------------------------------------------------------------------
  THorseAIProviderRegistry = class(TInterfacedObject, IAIProviderRegistry)
  strict private
    FLock: TCriticalSection;
    FProviders: TDictionary<string, IAIProvider>;
    FCredentialResolver: IAICredentialResolver;
  public
    constructor Create;
    destructor Destroy; override;

    procedure RegisterProvider(const AProvider: IAIProvider);
    function GetProvider(const AName: string): IAIProvider;
    function TryGetProvider(const AName: string; out AProvider: IAIProvider): Boolean;
    function ProviderNames: TArray<string>;

    procedure SetCredentialResolver(const AResolver: IAICredentialResolver);
    function TryResolveCredential(const AProviderName: string; out ACredential: string): Boolean;

    // Process-wide default. Lazily resolved via unit initialization; released
    // in finalization. Call sites that want independent registries should
    // construct their own instance instead.
    class function Default: IAIProviderRegistry;
  end;

implementation

var
  GDefaultRegistry: IAIProviderRegistry;

{ THorseAIProviderRegistry }

constructor THorseAIProviderRegistry.Create;
begin
  inherited Create;
  FLock := TCriticalSection.Create;
  FProviders := TDictionary<string, IAIProvider>.Create;
end;

destructor THorseAIProviderRegistry.Destroy;
begin
  FProviders.Free;
  FLock.Free;
  inherited Destroy;
end;

procedure THorseAIProviderRegistry.RegisterProvider(const AProvider: IAIProvider);
var
  LKey: string;
begin
  if AProvider = nil then
    raise EHorseAIProvider.Create('RegisterProvider: AProvider is nil');
  LKey := LowerCase(AProvider.Name);
  if LKey = '' then
    raise EHorseAIProvider.Create('RegisterProvider: provider Name is empty');

  FLock.Acquire;
  try
    if FProviders.ContainsKey(LKey) then
      raise EHorseAIProviderDuplicate.CreateFmt(
        'RegisterProvider: a provider named "%s" is already registered', [AProvider.Name]);
    FProviders.Add(LKey, AProvider);
  finally
    FLock.Release;
  end;
end;

function THorseAIProviderRegistry.GetProvider(const AName: string): IAIProvider;
begin
  if not TryGetProvider(AName, Result) then
    raise EHorseAIProviderNotFound.CreateFmt(
      'GetProvider: no provider named "%s" is registered', [AName]);
end;

function THorseAIProviderRegistry.TryGetProvider(const AName: string;
  out AProvider: IAIProvider): Boolean;
begin
  AProvider := nil;
  FLock.Acquire;
  try
    Result := FProviders.TryGetValue(LowerCase(AName), AProvider);
  finally
    FLock.Release;
  end;
end;

function THorseAIProviderRegistry.ProviderNames: TArray<string>;
var
  LKey: string;
  LIndex: Integer;
begin
  FLock.Acquire;
  try
    SetLength(Result, FProviders.Count);
    LIndex := 0;
    for LKey in FProviders.Keys do
    begin
      Result[LIndex] := FProviders[LKey].Name;
      Inc(LIndex);
    end;
  finally
    FLock.Release;
  end;
end;

procedure THorseAIProviderRegistry.SetCredentialResolver(const AResolver: IAICredentialResolver);
begin
  FLock.Acquire;
  try
    FCredentialResolver := AResolver;
  finally
    FLock.Release;
  end;
end;

function THorseAIProviderRegistry.TryResolveCredential(const AProviderName: string;
  out ACredential: string): Boolean;
var
  LResolver: IAICredentialResolver;
begin
  ACredential := '';
  FLock.Acquire;
  try
    LResolver := FCredentialResolver;
  finally
    FLock.Release;
  end;
  if LResolver = nil then
    Exit(False);
  ACredential := LResolver.Resolve(AProviderName);
  Result := ACredential <> '';
end;

class function THorseAIProviderRegistry.Default: IAIProviderRegistry;
begin
  Result := GDefaultRegistry;
end;

initialization
  GDefaultRegistry := THorseAIProviderRegistry.Create;

finalization
  GDefaultRegistry := nil;

end.
