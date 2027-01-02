<#
.SYNOPSIS
    Recette de sécurité HTTPS (Post-Déploiement v31) — Tour de Contrôle IA.
    Vérifie HSTS, CSP sans 'unsafe-inline', X-Frame-Options, nosniff, le rejet 401/1008
    des appels anonymes, le caviardage public de /api/settings/domain et l'accès authentifié Entra ID.
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $false)]
    [string]$AppUrl = "https://app-tourcontrole.victoriousground-e9325be0.swedencentral.azurecontainerapps.io",

    [Parameter(Mandatory = $false)]
    [string]$ClientId = "61bf56e0-4e4b-46f9-9527-5e22d72d901b",

    [Parameter(Mandatory = $false)]
    [string]$GuestBearerToken = "",

    [Parameter(Mandatory = $false)]
    [switch]$MaskConsoleOutput
)

$ErrorActionPreference = "Stop"
$BaseUrl = $AppUrl.TrimEnd('/')
$script:PassCount = 0
$script:FailCount = 0
if (-not $MaskConsoleOutput -and $env:TC_MASK_CONSOLE -eq "1") {
    $MaskConsoleOutput = [switch]::Present
}
if ($MaskConsoleOutput) {
    try { Clear-Host } catch { }
}

function Protect-TutorialConsoleText([string]$RawText) {
    if (-not $MaskConsoleOutput -or [string]::IsNullOrEmpty($RawText)) {
        return $RawText
    }
    $masked = $RawText
    $masked = $masked -replace '(?i)(Bearer|-GuestBearerToken)\s*([=:\s])\s*[^\s;"'']+', '$1$2***'
    $masked = $masked -replace '\b[0-9a-fA-F]{8}-(?:[0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}\b', '********-****-****-****-************'
    $masked = $masked -replace 'https://([a-zA-Z0-9-]+)\.(openai\.azure\.com|cognitiveservices\.azure\.com|vault\.azure\.net|documents\.azure\.com|azurecr\.io|servicebus\.windows\.net|kusto\.fabric\.microsoft\.com)', 'https://***.$2'
    $masked = $masked -replace '\b(oai-tourcontrole-|kv-tourcont-|TourDeControle-SPA-|cosmos-tourcontrole-|evhns-tourcontrole-|maps-tourcontrole-|appi-tourcontrole-|log-tourcontrole-|cae-tourcontrole-|conn-evh-|conn-evhns-|conn-cosmos-mirror-|tc-workers-rbac-|tc-stack-)[a-zA-Z0-9-]+\b', '$1***'
    $masked = $masked -replace '\b(acrtourcontrole|fctourcontrole)[a-zA-Z0-9]+\b', '$1***'
    $masked = $masked -replace '\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b', '***@***'
    $masked = $masked -replace '(/home/)[^/\s"'']+', '$1***'
    $masked = $masked -replace '([A-Za-z]:\\Users\\)[^\\\s"'']+', '$1***'
    return $masked
}

function Write-Host {
    param(
        [Parameter(Position = 0, ValueFromRemainingArguments = $true)]
        [object]$Object = "",
        [System.ConsoleColor]$ForegroundColor,
        [System.ConsoleColor]$BackgroundColor,
        [switch]$NoNewline,
        [object]$Separator = " "
    )
    $txt = if ($Object -is [array]) { ($Object -join "$Separator") } else { "$Object" }
    $splat = @{ Object = (Protect-TutorialConsoleText $txt) }
    if ($PSBoundParameters.ContainsKey("ForegroundColor")) { $splat["ForegroundColor"] = $ForegroundColor }
    if ($PSBoundParameters.ContainsKey("BackgroundColor")) { $splat["BackgroundColor"] = $BackgroundColor }
    if ($NoNewline) { $splat["NoNewline"] = $true }
    Microsoft.PowerShell.Utility\Write-Host @splat
}

function Write-CheckResult([string]$Label, [bool]$Passed, [string]$Detail = "") {
    if ($Passed) {
        $script:PassCount++
        Write-Host "  [PASS] $Label" -ForegroundColor Green -NoNewline
        if ($Detail) { Write-Host " -> $Detail" -ForegroundColor DarkGray } else { Write-Host "" }
    } else {
        $script:FailCount++
        Write-Host "  [FAIL] $Label" -ForegroundColor Red -NoNewline
        if ($Detail) { Write-Host " -> $Detail" -ForegroundColor Yellow } else { Write-Host "" }
    }
}

function Invoke-HttpProbe {
    param(
        [string]$Method = "GET",
        [string]$Path,
        [hashtable]$Headers = @{},
        [string]$JsonBody = ""
    )
    $uri = "${BaseUrl}${Path}"
    try {
        $params = @{
            Method          = $Method
            Uri             = $uri
            Headers         = $Headers
            UseBasicParsing = $true
            TimeoutSec      = 30
            ErrorAction     = "Stop"
        }
        if ($JsonBody) {
            $params["Body"] = [System.Text.Encoding]::UTF8.GetBytes($JsonBody)
            $params["ContentType"] = "application/json; charset=utf-8"
        }
        $resp = Invoke-WebRequest @params
        return @{ Status = [int]$resp.StatusCode; Headers = $resp.Headers; Body = $resp.Content }
    } catch {
        $code = 0
        $errHeaders = @{}
        $errBody = ""
        if ($_.Exception.Response) {
            try { $code = [int]$_.Exception.Response.StatusCode } catch { }
            try { $errHeaders = $_.Exception.Response.Headers } catch { }
        }
        if ($_.ErrorDetails -and $_.ErrorDetails.Message) {
            $errBody = $_.ErrorDetails.Message
        }
        return @{ Status = $code; Headers = $errHeaders; Body = $errBody }
    }
}

function Get-HeaderValue([object]$HeadersObj, [string]$Name) {
    if (-not $HeadersObj) { return "" }
    if ($HeadersObj -is [hashtable] -or $HeadersObj -is [System.Collections.IDictionary]) {
        foreach ($k in $HeadersObj.Keys) {
            if ("$k" -ieq $Name) { return ($HeadersObj[$k] -join "; ") }
        }
    }
    try {
        $vals = $HeadersObj.GetValues($Name)
        if ($vals) { return ($vals -join "; ") }
    } catch { }
    return ""
}

Write-Host "`n==========================================================================" -ForegroundColor Cyan
Write-Host " RECETTE SÉCURITÉ HTTPS (OWASP / ZERO-TRUST) : $BaseUrl" -ForegroundColor Cyan
Write-Host "==========================================================================" -ForegroundColor Cyan

# -------------------------------------------------------------------------
# 1. En-têtes OWASP, HSTS & CSP stricte sur /health (gère le réveil Scale-to-Zero)
# -------------------------------------------------------------------------
Write-Host "`n[1/4] Contrôle des en-têtes HTTP de durcissement (CSP, HSTS, Frame, Nosniff)..." -ForegroundColor Cyan
$health = Invoke-HttpProbe -Method "GET" -Path "/health"
Write-CheckResult "Endpoint /health joignable en HTTPS (HTTP 200)" ($health.Status -eq 200) "HTTP $($health.Status)"

$hsts = Get-HeaderValue $health.Headers "Strict-Transport-Security"
Write-CheckResult "En-tête HSTS actif (max-age=31536000; includeSubDomains)" ($hsts -match "max-age=31536000") "$hsts"

$xfo = Get-HeaderValue $health.Headers "X-Frame-Options"
Write-CheckResult "Anti-Clickjacking X-Frame-Options = DENY" ($xfo -ieq "DENY") "$xfo"

$cto = Get-HeaderValue $health.Headers "X-Content-Type-Options"
Write-CheckResult "Protection MIME X-Content-Type-Options = nosniff" ($cto -ieq "nosniff") "$cto"

$csp = Get-HeaderValue $health.Headers "Content-Security-Policy"
$scriptSrc = (($csp -split ";") | Where-Object { $_.Trim() -like "script-src*" } | Select-Object -First 1)
$cspStrictOk = (-not [string]::IsNullOrWhiteSpace($scriptSrc)) -and ($scriptSrc -notmatch "unsafe-inline")
Write-CheckResult "CSP script-src interdit strictement 'unsafe-inline'" $cspStrictOk "$($scriptSrc.Trim())"

$noPublicCdnInScript = (-not [string]::IsNullOrWhiteSpace($scriptSrc)) -and ($scriptSrc -notmatch "(?i)unpkg\.com|jsdelivr\.net|cdnjs\.cloudflare\.com|tailwindcss\.com")
Write-CheckResult "CSP Zéro-CDN : aucun CDN JavaScript public dans script-src ('self')" $noPublicCdnInScript "$($scriptSrc.Trim())"

$zcdnProbe = Invoke-HttpProbe -Method "GET" -Path "/api/security/zero-cdn-status"
$zcdnJson = if ($zcdnProbe.Status -eq 200 -and $zcdnProbe.Body) { $zcdnProbe.Body | ConvertFrom-Json } else { $null }
$missingCnt = if ($null -ne $zcdnJson -and $null -ne $zcdnJson.missing_local_files) { @($zcdnJson.missing_local_files).Count } else { -1 }
$zcdnOk = ($null -ne $zcdnJson) -and ($zcdnJson.zero_cdn_bundle_ready -eq $true) -and ($zcdnJson.csp_strict_self_hosted_active -eq $true) -and ($missingCnt -eq 0)
Write-CheckResult "Sonde RSSI GET /api/security/zero-cdn-status confirme le bundle local figé" $zcdnOk "bundle_ready=$($zcdnJson.zero_cdn_bundle_ready), csp_strict=$($zcdnJson.csp_strict_self_hosted_active), missing=$missingCnt"

# -------------------------------------------------------------------------
# 2. Fermeture des routes critiques aux appels anonymes (401 attendu)
# -------------------------------------------------------------------------
Write-Host "`n[2/4] Vérification du rejet 401 sur les endpoints protégés (sans jeton Bearer)..." -ForegroundColor Cyan
$anonTargets = @(
    @{ Method = "GET";  Path = "/api/fleet";                Body = "" },
    @{ Method = "POST"; Path = "/api/finops/heartbeat";     Body = "" },
    @{ Method = "GET";  Path = "/api/system/fabric/status"; Body = "" },
    @{ Method = "POST"; Path = "/api/telemetry/ingest";     Body = '{"truck_id":"TRUCK-01","latitude":48.85,"longitude":2.35}' },
    @{ Method = "POST"; Path = "/api/usage/log";            Body = '{"truck_id":"TRUCK-01","prompt_tokens":50}' },
    @{ Method = "POST"; Path = "/api/ai-toggle";            Body = '{"enabled":true}' }
)
foreach ($t in $anonTargets) {
    $res = Invoke-HttpProbe -Method $t.Method -Path $t.Path -JsonBody $t.Body
    Write-CheckResult "Rejet anonyme $($t.Method) $($t.Path) == 401" ($res.Status -eq 401) "HTTP $($res.Status)"
}

# -------------------------------------------------------------------------
# 3. Caviardage public de /api/settings/domain & /api/state hors connexion
# -------------------------------------------------------------------------
Write-Host "`n[3/4] Vérification anti-fuite sur les routes publiques d'initialisation UI..." -ForegroundColor Cyan
$domAnon = Invoke-HttpProbe -Method "GET" -Path "/api/settings/domain"
$domJson = if ($domAnon.Body) { $domAnon.Body | ConvertFrom-Json } else { @{} }
$sensitiveLeaked = @("llm_system_prompt", "supervisor_prompt", "sla_matrix", "depots", "finops_rules") |
    Where-Object { $null -ne $domJson.$_ }
Write-CheckResult "GET /api/settings/domain masque prompts IA, SLA & dépôts hors session" ($domAnon.Status -eq 200 -and $sensitiveLeaked.Count -eq 0) "Clés sensibles exposées : $($sensitiveLeaked.Count)"

$stateAnon = Invoke-HttpProbe -Method "GET" -Path "/api/state"
$stateJson = if ($stateAnon.Body) { $stateAnon.Body | ConvertFrom-Json } else { @{} }
$pendingExposed = @($stateJson.pending_arbitrations).Count
Write-CheckResult "GET /api/state masque les arbitrages HITL hors session (liste vide)" ($stateAnon.Status -eq 200 -and $pendingExposed -eq 0) "Dossiers exposés : $pendingExposed"

# Test WebSocket anonyme (/api/ws -> fermeture code 1008 ou refus HTTP)
$wsRejected = $false
$wsDetail = ""
try {
    $ws = New-Object System.Net.WebSockets.ClientWebSocket
    $wsUri = [Uri]($BaseUrl -replace "^https://", "wss://" -replace "^http://", "ws://")
    $wsTarget = [Uri]("$($wsUri.AbsoluteUri.TrimEnd('/'))/api/ws")
    $cts = New-Object System.Threading.CancellationTokenSource(8000)
    $ws.ConnectAsync($wsTarget, $cts.Token).GetAwaiter().GetResult()
    $buf = New-Object byte[] 256
    $recv = $ws.ReceiveAsync((New-Object System.ArraySegment[byte](,$buf)), $cts.Token).GetAwaiter().GetResult()
    if ($recv.MessageType -eq [System.Net.WebSockets.WebSocketMessageType]::Close -and [int]$ws.CloseStatus -eq 1008) {
        $wsRejected = $true
        $wsDetail = "CloseStatus 1008 ($($ws.CloseStatusDescription))"
    }
    $ws.Dispose()
} catch {
    $wsRejected = $true
    $wsDetail = "Connexion refusée : $($_.Exception.Message)"
}
Write-CheckResult "WebSocket /api/ws rejette les connexions anonymes (Code 1008)" $wsRejected $wsDetail

# -------------------------------------------------------------------------
# 4. Contrôle authentifié Entra ID (Admin 200 + blocage EU AI Act 403 + Invité 403 optionnel)
# -------------------------------------------------------------------------
Write-Host "`n[4/4] Contrôle authentifié Microsoft Entra ID (Azure CLI -> api://$ClientId)..." -ForegroundColor Cyan
if (-not $ClientId) {
    $cfgResp = Invoke-HttpProbe -Method "GET" -Path "/api/auth-config"
    if ($cfgResp.Status -eq 200 -and $cfgResp.Body) {
        $ClientId = (($cfgResp.Body | ConvertFrom-Json).clientId)
    }
}

$adminTok = ""
if ($ClientId) {
    $rawTok = az account get-access-token --resource "api://$ClientId" --query "accessToken" -o tsv 2>$null
    if ($rawTok -and $LASTEXITCODE -eq 0) { $adminTok = "$rawTok".Trim() }
}

if ($adminTok) {
    $authHdr = @{ "Authorization" = "Bearer $adminTok" }

    $sessResp = Invoke-HttpProbe -Method "GET" -Path "/api/admin/session" -Headers $authHdr
    $sessObj = if ($sessResp.Body) { $sessResp.Body | ConvertFrom-Json } else { @{} }
    $rolesList = @($sessObj.roles) -join ", "
    Write-CheckResult "Session Entra ID Admin validée (/api/admin/session == 200)" ($sessResp.Status -eq 200 -and ($sessObj.roles -contains "Admin.All")) "Rôles : $rolesList"

    $fleetAuth = Invoke-HttpProbe -Method "GET" -Path "/api/fleet" -Headers $authHdr
    Write-CheckResult "Accès authentifié GET /api/fleet == 200" ($fleetAuth.Status -eq 200) "HTTP $($fleetAuth.Status)"

    $usageLock = Invoke-HttpProbe -Method "POST" -Path "/api/usage/log" -Headers $authHdr -JsonBody '{"truck_id":"TRUCK-01","prompt_tokens":999}'
    Write-CheckResult "Intégrité EU AI Act : POST /api/usage/log bloqué côté client == 403" ($usageLock.Status -eq 403) "HTTP $($usageLock.Status)"
} else {
    Write-Host "  [INFO] Jeton Azure CLI non acquis (exécutez 'az login' pour tester le volet Admin authentifié)." -ForegroundColor Yellow
}

if ($GuestBearerToken) {
    $guestHdr = @{ "Authorization" = "Bearer $($GuestBearerToken.Trim())" }
    foreach ($p in @("/api/fleet", "/api/system/fabric/status")) {
        $gRes = Invoke-HttpProbe -Method "GET" -Path $p -Headers $guestHdr
        Write-CheckResult "Compte Invité sans rôle rejeté en Fail-Closed sur GET $p == 403" ($gRes.Status -eq 403) "HTTP $($gRes.Status)"
    }
}

Write-Host "`n==========================================================================" -ForegroundColor Cyan
if ($script:FailCount -eq 0) {
    Write-Host " BILAN RECETTE HTTPS : $($script:PassCount) PASS / 0 FAIL — HOMOLOGATION OK" -ForegroundColor Green
    Write-Host "==========================================================================`n" -ForegroundColor Cyan
    exit 0
} else {
    Write-Host " BILAN RECETTE HTTPS : $($script:PassCount) PASS / $($script:FailCount) FAIL — À VÉRIFIER" -ForegroundColor Red
    Write-Host "==========================================================================`n" -ForegroundColor Cyan
    exit 1
}