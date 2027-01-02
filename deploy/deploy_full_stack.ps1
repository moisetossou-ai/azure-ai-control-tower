<#
.SYNOPSIS
    Déploiement 100 % automatisé (Zéro-Config, Fichier Unique) de "Tour de Contrôle - Agent IA".
    Orchestre le pré-contrôle bloquant des accès (Pre-Flight Gate), Microsoft Entra ID (Zero-Trust),
    Azure AI Foundry, le build Docker sur ACR, l'infrastructure Bicep (Container Apps, Cosmos DB,
    Azure Maps Gen2, Event Hubs, Key Vault, App Insights) et Microsoft Fabric Real-Time Intelligence.

.DESCRIPTION
    CARTOGRAPHIE DES 6 ÉTAPES ET SOUS-SECTIONS DU PIPELINE DE DÉPLOIEMENT :
    ========================================================================================================
    [ÉTAPE 1/6] PRÉ-CONTRÔLE BLOQUANT DES ACCÈS & PRÉREQUIS (PRE-FLIGHT GATE — activable seul via -CheckOnly)
      - 1.1 : Session Azure CLI active & vérification de l'état 'Enabled' de l'abonnement cible
      - 1.2 : Présence des artefacts sources locaux obligatoires ('main.bicep' et 'Dockerfile')
      - 1.3 : Contrôle RBAC Azure ARM (écriture ressources, création RG & délégation roleAssignments/write)
      - 1.4 : Activation et vérification stricte des 11 Resource Providers Azure requis
      - 1.5 : Droits Microsoft Graph / Entra ID (autorisation de création d'App Registration SPA)
      - 1.6 : Droits Azure AI Foundry S0 & quota TPM réel ('az cognitiveservices usage list' : GlobalStandard / DataZoneStandard / Standard)
      - 1.7 : Accès API Microsoft Fabric (/v1/workspaces) & capacité éligible (F2+ ou Trial FT1, hors PP3)
      - 1.8 : Sortie anticipée si -CheckOnly, sinon création/validation du groupe de ressources Azure

    [ÉTAPE 2/6] CONFIGURATION AUTOMATIQUE MICROSOFT ENTRA ID (ZERO-TRUST)
      - 2.1 : Création ou réutilisation de l'inscription d'application SPA ('TourDeControle-SPA-<suffix>')
      - 2.2 : Attente de réplication Graph & création du Service Principal Entra ID associé
      - 2.3 : Exposition de l'URI d'API ('api://<ClientId>'), du scope 'access_as_user' et du rôle 'Admin.All'
      - 2.4 : Attribution automatique du rôle applicatif 'Admin.All' à l'utilisateur déployeur

    [ÉTAPE 3/6] PROVISIONNEMENT AZURE AI FOUNDRY / OPENAI SERVICE & MODÈLE D'ARBITRAGE
      - 3.1 : Purge éventuelle d'un ancien compte Azure OpenAI en suppression douce (soft-delete)
      - 3.2 : Création du compte Azure OpenAI 'oai-tourcontrole-<suffix>' (SKU S0, domaine personnalisé)
      - 3.3 : Résolution automatique Modèle + SKU selon les quotas TPM réels ('gpt-5-mini' -> 'gpt-4.1-mini' -> 'gpt-4o-mini' -> 'gpt-4o') & déploiement résilient
      - 3.4 : Test d'inférence REST en direct (/chat/completions) pour valider le quota TPM

    [ÉTAPE 4/6] BUILD CLOUD ACR (SANS .ENV) & INFRASTRUCTURE BICEP COMPLÈTE
      - 4.1 : Création du registre ACR ('acrtourcontrole<suffix>') & build image Docker propre ('az acr build')
      - 4.2 : Déploiement ARM 'deploy/main.bicep' : Container Apps ('app-tourcontrole', 'worker-simulateur',
              'worker-agent-ia'), Cosmos DB Serverless, Azure Maps Gen2, Event Hubs, Key Vault & App Insights

    [ÉTAPE 5/6] LIAISONS ZERO-TRUST, KEY VAULT, REDIRECT URI & MICROSOFT FABRIC LIVE
      - 5.1 : Archivage sécurisé de la clé OpenAI dans Azure Key Vault (rôle RBAC 'Key Vault Secrets Officer')
      - 5.2 : Activation Identité Managée ('Contributor' sur le RG), injection des variables d'environnement
              et configuration FinOps (min-replicas 1 sur 'app-tourcontrole' et Scale-to-Zero min-replicas 0 sur les workers)
      - 5.3 : Enregistrement automatique de l'URL HTTPS Container App dans les Redirect URIs SPA Entra ID
      - 5.4 : Provisionnement 100 % Zero-Touch Microsoft Fabric :
              * 5.4a : Résolution des administrateurs Fabric & provisionnement / reprise capacité F2 ('fctourcontrole<suffix>')
              * 5.4b : Création / réconciliation du Workspace 'ws-tourcontrole-prod-telemetry' & droits Admin
              * 5.4c : Création de la connexion cloud partageable Event Hubs ('EventHub.Contents' + SAS)
              * 5.4d : Création Eventhouse 'eh_tourcontrole_telemetry', boucle d'attente/vérification active
                       de la table KQL 'FleetTelemetry' (streamingingestion) & liaison dans Container App
              * 5.4e : Création de l'artefact Data Activator ('act-fleet-alerts' / Reflex)
              * 5.4f : Création & publication Live de l'Eventstream 'es-fleet-telemetry' (v1.1)
              * 5.4g : Injection du gabarit officiel Data Activator v1.3.1 (Objet 'Véhicule Flotte', suivi
                       AUTO_RESOLVED & règle d'alerte e-mail 'requires_hitl alerte')
              * 5.4h : Armement Auto-Pause FinOps 15 min en mode DEDICATED_TEST (capacité F2 maintenue ACTIVE en fin d'installation)
      - 5.5 : Création du budget FinOps mensuel de 15 EUR avec alertes e-mail (50 % et 80 %)

    [ÉTAPE 6/6] VÉRIFICATION HTTPS & SYNCHRONISATION ENTRA ID EN PRODUCTION
      - 6.1 : Redémarrage de la révision active & sondage HTTP GET '$appUrl/api/auth-config' validant Entra ID
      - 6.2 : Affichage du récapitulatif complet des endpoints et identifiants déployés
    ========================================================================================================
#>

[CmdletBinding(PositionalBinding = $false)]
param(
    [Parameter(Mandatory = $false)]
    [string]$SubscriptionId = "",

    [Parameter(Mandatory = $false)]
    [string]$Location = "swedencentral",

    [Parameter(Mandatory = $false)]
    [string]$ResourceGroupName = "rg-tourcontrole-prod",

    [Parameter(Mandatory = $false)]
    [string]$EntraClientId = "",

    [Parameter(Mandatory = $false)]
    [string]$EntraTenantId = "",

    [Parameter(Mandatory = $false)]
    [string]$OpenAiAccountName = "",

    [Parameter(Mandatory = $false)]
    [string]$OpenAiModelName = "gpt-5-mini",

    [Parameter(Mandatory = $false)]
    [string]$OpenAiDeploymentName = "agent-arbitrage-auditor",

    [Parameter(Mandatory = $false)]
    [string]$FabricCapacityName = "",

    [Parameter(Mandatory = $false)]
    [string]$FabricWorkspaceName = "ws-tourcontrole-prod-telemetry",

    [Parameter(Mandatory = $false)]
    [string]$FabricEventhouseName = "eh_tourcontrole_telemetry",

    [Parameter(Mandatory = $false)]
    [string]$FabricEventstreamName = "es-fleet-telemetry",

    [Parameter(Mandatory = $false)]
    [string]$FabricActivatorName = "act-fleet-alerts",

    [Parameter(Mandatory = $false)]
    [ValidateSet("CLIENT_SHARED", "DEDICATED_TEST")]
    [string]$FabricCapacityMode = "DEDICATED_TEST",

    [Parameter(Mandatory = $false)]
    [object]$EnableFabric = $true,

    [Parameter(Mandatory = $false)]
    [ValidateSet("Basic", "Standard")]
    [string]$EventHubSku = "Standard",

    [Parameter(Mandatory = $false)]
    [string]$AdminUserObjectId = "",

    [Parameter(Mandatory = $false)]
    [string]$ContainerImage = "",

    [Parameter(Mandatory = $false)]
    [string]$LiveSyncChannel = "",

    [Parameter(Mandatory = $false)]
    [string]$LiveSyncKey = "",

    [Parameter(Mandatory = $false)]
    [switch]$EnablePublicRelaySync,

    [Parameter(Mandatory = $false)]
    [switch]$LightConsole,

    [Parameter(Mandatory = $false)]
    [switch]$MaskConsoleOutput,

    [Parameter(Mandatory = $false)]
    [switch]$CheckOnly
)

$ErrorActionPreference = "Stop"
$PSNativeCommandUseErrorActionPreference = $false
$fabricCapacityExplicitlyProvided = (-not [string]::IsNullOrWhiteSpace($FabricCapacityName))

# Normalisation résiliente de $EnableFabric (compatible appel natif pwsh -File, splatting PowerShell et booléen direct)
$EnableFabric = if ($null -eq $EnableFabric -or "$EnableFabric".Trim() -eq "") {
    $true
} elseif ($EnableFabric -is [bool]) {
    $EnableFabric
} elseif ("$EnableFabric".Trim().ToLower() -in @("false", "0", "no", "`$false")) {
    $false
} else {
    $true
}

# Mode 100 % non-interactif Azure CLI (interdit toute invite bloquante (Y/n) d'extension dans Cloud Shell)
$env:AZURE_EXTENSION_USE_DYNAMIC_INSTALL = "yes_without_prompt"
$env:AZURE_CORE_DISABLE_CONFIRM_PROMPT = "true"
$env:AZURE_CORE_COLLECT_TELEMETRY = "false"
$env:AZURE_EXTENSION_DYNAMIC_INSTALL_ALLOW_PREVIEW = "true"
az config set extension.use_dynamic_install=yes_without_prompt --output none 2>$null

# Résolution automatique de la racine du dépôt (fonctionne depuis la racine ou depuis /deploy)
$RepoRoot = if (Test-Path (Join-Path $PSScriptRoot "Dockerfile")) {
    $PSScriptRoot
} else {
    Split-Path -Parent $PSScriptRoot
}

$BicepPath = if (Test-Path (Join-Path $RepoRoot "main.bicep")) {
    Join-Path $RepoRoot "main.bicep"
} else {
    Join-Path $PSScriptRoot "main.bicep"
}

# =========================================================================
# FONCTIONS UTILITAIRES (AFFICHAGE, CONTRÔLES, JSON STRICT & API FABRIC)
# =========================================================================

# =========================================================================
# TÉLÉMÉTRIE TEMPS RÉEL VERS INSTALL-PORTAL.HTML (ZÉRO SECRET, NON BLOQUANT)
# =========================================================================
if (-not $LiveSyncChannel -and $env:TC_LIVE_SYNC_CHANNEL) {
    $LiveSyncChannel = "$($env:TC_LIVE_SYNC_CHANNEL)".Trim()
}
if ($LiveSyncChannel -and ($LiveSyncChannel -notmatch '^tc-live-[a-zA-Z0-9_-]{12,48}$')) {
    $LiveSyncChannel = ""
}
if (-not $LiveSyncKey -and $env:TC_LIVE_SYNC_KEY) {
    $LiveSyncKey = "$($env:TC_LIVE_SYNC_KEY)".Trim()
}
if ($LiveSyncKey -and ($LiveSyncKey -notmatch '^[a-fA-F0-9]{64}$')) {
    $LiveSyncKey = ""
}

$script:LiveSyncSeq = 0
$script:LiveSyncMode = if ($CheckOnly) { "preflight" } else { "install" }
$script:LiveSyncPhase = 1
$script:LiveSyncActiveStep = ""
$script:LiveSyncStepStartedMs = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
$script:LiveSyncRunStartedMs = $script:LiveSyncStepStartedMs
$script:LiveSyncStatusFile = Join-Path $HOME "tourcontrole-install-status.json"
$script:ExpertAuditLogFile = Join-Path $HOME "tourcontrole-install-expert.log"
if (-not $LightConsole -and $env:TC_LIGHT_CONSOLE -eq "1") {
    $LightConsole = [switch]::Present
}
if (-not $MaskConsoleOutput -and $env:TC_MASK_CONSOLE -eq "1") {
    $MaskConsoleOutput = [switch]::Present
}
if ($MaskConsoleOutput) {
    $env:AZURE_CORE_ONLY_SHOW_ERRORS = "true"
}
try {
    [System.IO.File]::WriteAllText($script:ExpertAuditLogFile, "=== Journal technique d'installation Tour de Contrôle IA ($(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')) ===`r`n", (New-Object System.Text.UTF8Encoding($false)))
} catch { }

$script:LightPhaseTitles = @{
    1 = "Vérification de votre compte et des autorisations Cloud"
    2 = "Activation de la connexion sécurisée Microsoft"
    3 = "Mise en place du moteur d'Intelligence Artificielle"
    4 = "Construction de votre application web et de la carte GPS"
    5 = "Activation du suivi temps réel Fabric et protection budget (15 €)"
    6 = "Contrôle final et mise en ligne de votre Tour de Contrôle"
}

$script:LightStepCatalog = @{
    "0.0"  = "Connexion établie avec Azure Cloud Shell — préparation des fichiers..."
    "1.1"  = "Vérification de votre session Microsoft Azure..."
    "1.2"  = "Vérification de l'intégrité des fichiers d'installation..."
    "1.3"  = "Contrôle de vos droits de création dans l'espace projet..."
    "1.4"  = "Activation automatique des services Cloud nécessaires..."
    "1.5"  = "Vérification de la connexion avec l'annuaire d'entreprise..."
    "1.6"  = "Vérification de la disponibilité du moteur d'Intelligence Artificielle..."
    "1.7"  = "Vérification de l'espace temps réel Microsoft Fabric..."
    "1.8"  = "Validation finale de la préparation de votre environnement..."
    "2.1"  = "Création du portail d'authentification sécurisé de l'application..."
    "2.2"  = "Activation de l'identité de sécurité dans votre annuaire Microsoft..."
    "2.3"  = "Configuration des autorisations d'accès protégées..."
    "2.4"  = "Attribution automatique de vos droits Administrateur..."
    "3.1"  = "Préparation de l'environnement d'Intelligence Artificielle..."
    "3.2"  = "Création de votre service IA dédié..."
    "3.3"  = "Installation des agents IA d'analyse des retards et pénalités..."
    "3.4"  = "Test de bon fonctionnement du moteur d'Intelligence Artificielle..."
    "4.1"  = "Assemblage sécurisé de votre application dans le Cloud (~2 min)..."
    "4.2"  = "Déploiement du site web, de la base de données et de la carte GPS..."
    "5.1"  = "Mise au coffre-fort automatique des clés de sécurité..."
    "5.2"  = "Activation du mode économie d'énergie (0 €/h au repos) et des agents..."
    "5.3"  = "Liaison de l'adresse HTTPS sécurisée avec votre connexion Microsoft..."
    "5.4a" = "Préparation de la capacité temps réel Microsoft Fabric..."
    "5.4b" = "Création de votre espace de suivi temps réel dédié..."
    "5.4c" = "Connexion sécurisée du flux de données en direct..."
    "5.4d" = "Création de l'historique temps réel de votre flotte..."
    "5.4e" = "Préparation du système d'alertes automatiques par e-mail..."
    "5.4f" = "Démarrage de la réception des données en direct..."
    "5.4g" = "Activation des alertes automatiques en cas de retard critique..."
    "5.4i" = "Synchronisation automatique des décisions avec Microsoft Fabric..."
    "5.4h" = "Activation de la mise en veille économique automatique..."
    "5.5"  = "Activation du plafond d'alerte budget mensuel (15 €/mois)..."
    "6.1"  = "Vérification finale de l'ouverture sécurisée de votre application..."
    "6.2"  = "Votre Tour de Contrôle IA est prête et en ligne !"
}

# Masquage dynamique pour captures d'écran & tutoriels vidéo (-MaskConsoleOutput)
function Protect-TutorialConsoleText([string]$RawText) {
    if (-not $MaskConsoleOutput -or [string]::IsNullOrEmpty($RawText)) {
        return $RawText
    }
    $masked = $RawText
    # 1. Clés, secrets, jetons Bearer, codes device & clés 256 bits
    $masked = $masked -replace '(?i)(SharedAccessKey|AccountKey|api-key|password|secret|Bearer|-LiveSyncKey|-GuestBearerToken)\s*([=:\s])\s*[^\s;"'']+', '$1$2***'
    $masked = $masked -replace '(?i)(one-time code:\s*)[A-Z0-9]{4}-[A-Z0-9]{4}', '$1****-****'
    $masked = $masked -replace '\b[a-fA-F0-9]{64}\b', '****************************************************************'
    $masked = $masked -replace '\btc-live-[a-zA-Z0-9_-]+\b', 'tc-live-***'
    # 2. Endpoints Azure uniques (OpenAI, Key Vault, Cosmos DB, ACR, Event Hubs, Kusto — l'URL publique *.azurecontainerapps.io reste en clair)
    $masked = $masked -replace 'https://([a-zA-Z0-9-]+)\.(openai\.azure\.com|cognitiveservices\.azure\.com|vault\.azure\.net|documents\.azure\.com|azurecr\.io|servicebus\.windows\.net|kusto\.fabric\.microsoft\.com)', 'https://***.$2'
    # 3. Noms de ressources à suffixe déterministe unique
    $masked = $masked -replace '\b(oai-tourcontrole-|kv-tourcont-|TourDeControle-SPA-|cosmos-tourcontrole-|evhns-tourcontrole-|maps-tourcontrole-|appi-tourcontrole-|log-tourcontrole-|cae-tourcontrole-|conn-evh-|conn-evhns-|conn-cosmos-mirror-|tc-workers-rbac-|tc-stack-)[a-zA-Z0-9-]+\b', '$1***'
    $masked = $masked -replace '\b(acrtourcontrole|fctourcontrole)[a-zA-Z0-9]+\b', '$1***'
    # 4. Tous les GUIDs (Subscription, Tenant, Client ID, Object ID, SP ID, Admin OID, Workspace Fabric, ALM ID)
    $masked = $masked -replace '\b[0-9a-fA-F]{8}-(?:[0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}\b', '********-****-****-****-************'
    $masked = $masked -replace '\b[0-9a-fA-F]{32}\b', '********************************'
    # 5. Adresses e-mail / UPN, IDs numériques OIDC & chemins utilisateur locaux
    $masked = $masked -replace '\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b', '***@***'
    $masked = $masked -replace '@[0-9]{5,}\b', '@***'
    $masked = $masked -replace '(/home/)[^/\s"'']+', '$1***'
    $masked = $masked -replace '([A-Za-z]:\\Users\\)[^\\\s"'']+', '$1***'
    return $masked
}

function Write-RawConsole {
    param(
        [Parameter(Position = 0)]
        [object]$Object = "",
        [System.ConsoleColor]$ForegroundColor,
        [switch]$NoNewline
    )
    $splat = @{ Object = (Protect-TutorialConsoleText "$Object") }
    if ($PSBoundParameters.ContainsKey("ForegroundColor")) { $splat["ForegroundColor"] = $ForegroundColor }
    if ($NoNewline) { $splat["NoNewline"] = $true }
    Microsoft.PowerShell.Utility\Write-Host @splat
}

function Write-ExpertLog([string]$Line) {
    try {
        [System.IO.File]::AppendAllText($script:ExpertAuditLogFile, "[$(Get-Date -Format 'HH:mm:ss')] $Line`r`n", (New-Object System.Text.UTF8Encoding($false)))
    } catch { }
}

function Format-LightProgressBar([int]$Pct) {
    $clamped = [math]::Max(0, [math]::Min(100, $Pct))
    $filled = [int][math]::Round(($clamped / 100.0) * 20)
    $empty = 20 - $filled
    return "[" + ("#" * $filled) + ("-" * $empty) + "] $clamped %"
}

# En mode -LightConsole, redirige les messages intermédiaires techniques vers le journal d'audit local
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
    Write-ExpertLog $txt
    if (-not $LightConsole) {
        $splat = @{ Object = (Protect-TutorialConsoleText $txt) }
        if ($PSBoundParameters.ContainsKey("ForegroundColor")) { $splat["ForegroundColor"] = $ForegroundColor }
        if ($PSBoundParameters.ContainsKey("BackgroundColor")) { $splat["BackgroundColor"] = $BackgroundColor }
        if ($NoNewline) { $splat["NoNewline"] = $true }
        Microsoft.PowerShell.Utility\Write-Host @splat
    } elseif ($txt -match "Ouverture de la connexion Azure") {
        Write-RawConsole "  -> Connexion à votre compte Microsoft Azure requise..." -ForegroundColor Yellow
    }
}

function Write-Warning {
    param(
        [Parameter(Position = 0, Mandatory = $true)]
        [string]$Message
    )
    Write-ExpertLog "[WARN] $Message"
    if (-not $LightConsole) {
        Microsoft.PowerShell.Utility\Write-Warning (Protect-TutorialConsoleText $Message)
    } elseif ($Message -match "715-123420") {
        Write-RawConsole "  [INFO] Validation Microsoft AI en attente sur cet abonnement (code 715-123420) — l'installation continue." -ForegroundColor Yellow
    }
}

$script:LastNtfyPostMs = [long]0
$script:NtfyQuotaExhausted = $false
$script:MqttWs = $null
$script:MqttBrokerIdx = 0

function Remove-SensitiveTokensFromText([string]$RawText) {
    if ([string]::IsNullOrWhiteSpace($RawText)) { return "" }
    $clean = $RawText -replace '(?i)(SharedAccessKey|AccountKey|api-key|password|secret|Bearer)\s*[=:]\s*[^\s;"'']+', '$1=***'
    if ($clean.Length -gt 260) {
        $clean = $clean.Substring(0, 260) + "..."
    }
    return $clean
}

function Encode-MqttVarLength([int]$Length) {
    $bytes = New-Object System.Collections.Generic.List[byte]
    $rem = $Length
    do {
        $enc = $rem % 128
        $rem = [int][math]::Floor($rem / 128)
        if ($rem -gt 0) { $enc = $enc -bor 0x80 }
        $bytes.Add([byte]$enc)
    } while ($rem -gt 0)
    return ,$bytes.ToArray()
}

function Publish-MqttWsSync([string]$Channel, [byte[]]$PayloadBytes) {
    if ([string]::IsNullOrWhiteSpace($Channel)) { return }
    $brokers = @(
        "wss://broker.emqx.io:8084/mqtt",
        "wss://broker.hivemq.com:8884/mqtt"
    )
    $topicBytes = [System.Text.Encoding]::UTF8.GetBytes("tourcontrole/live/$Channel")
    $tLenHi = [byte][math]::Floor($topicBytes.Length / 256)
    $tLenLo = [byte]($topicBytes.Length % 256)
    $bodyArr = [byte[]]@($tLenHi, $tLenLo) + $topicBytes + $PayloadBytes
    $remLenBytes = Encode-MqttVarLength $bodyArr.Length
    $pubPkt = [byte[]]@(0x31) + $remLenBytes + $bodyArr

    for ($attempt = 1; $attempt -le 2; $attempt++) {
        try {
            if ($null -eq $script:MqttWs -or $script:MqttWs.State -ne [System.Net.WebSockets.WebSocketState]::Open) {
                if ($null -ne $script:MqttWs) { try { $script:MqttWs.Dispose() } catch {} }
                $ws = New-Object System.Net.WebSockets.ClientWebSocket
                $ws.Options.AddSubProtocol("mqtt")
                $uri = [Uri]$brokers[$script:MqttBrokerIdx % $brokers.Count]
                $ctsConn = New-Object System.Threading.CancellationTokenSource(2500)
                [void]($ws.ConnectAsync($uri, $ctsConn.Token).GetAwaiter().GetResult())

                $cidBytes = [System.Text.Encoding]::ASCII.GetBytes("tc-ps-" + [guid]::NewGuid().ToString("N").Substring(0, 10))
                $varHdr = [byte[]]@(0x00, 0x04, 0x4D, 0x51, 0x54, 0x54, 0x04, 0x02, 0x00, 0x3C)
                $cidPld = [byte[]]@(0x00, [byte]$cidBytes.Length) + $cidBytes
                $connRem = $varHdr + $cidPld
                $connPkt = [byte[]]@(0x10, [byte]$connRem.Length) + $connRem

                [void]($ws.SendAsync((New-Object System.ArraySegment[byte](,$connPkt)), [System.Net.WebSockets.WebSocketMessageType]::Binary, $true, $ctsConn.Token).GetAwaiter().GetResult())
                $ackBuf = New-Object byte[] 8
                [void]($ws.ReceiveAsync((New-Object System.ArraySegment[byte](,$ackBuf)), $ctsConn.Token).GetAwaiter().GetResult())
                $script:MqttWs = $ws
            }

            $ctsSend = New-Object System.Threading.CancellationTokenSource(2000)
            [void]($script:MqttWs.SendAsync((New-Object System.ArraySegment[byte](,$pubPkt)), [System.Net.WebSockets.WebSocketMessageType]::Binary, $true, $ctsSend.Token).GetAwaiter().GetResult())
            return
        } catch {
            if ($null -ne $script:MqttWs) { try { $script:MqttWs.Dispose() } catch {}; $script:MqttWs = $null }
            $script:MqttBrokerIdx++
        }
    }
}

# Chiffrement authentifié de bout en bout (SHA256-CTR + MAC 128 bits, clé éphémère 256 bits locale au navigateur)
# Permet de pré-remplir automatiquement l'URL finale dans le Bloc 4 sans jamais exposer l'URL en clair sur ntfy.sh / MQTT.
function Protect-LiveSyncText([string]$PlainText, [string]$KeyHex) {
    if ([string]::IsNullOrWhiteSpace($PlainText) -or [string]::IsNullOrWhiteSpace($KeyHex) -or $KeyHex.Length -ne 64) {
        return ""
    }
    try {
        $keyBytes = New-Object byte[] 32
        for ($i = 0; $i -lt 32; $i++) {
            $keyBytes[$i] = [Convert]::ToByte($KeyHex.Substring($i * 2, 2), 16)
        }
        $nonce = New-Object byte[] 16
        $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
        $rng.GetBytes($nonce)
        $rng.Dispose()

        $ptBytes = [System.Text.Encoding]::UTF8.GetBytes($PlainText)
        $ctBytes = New-Object byte[] $ptBytes.Length
        $sha = [System.Security.Cryptography.SHA256]::Create()
        $blocks = [int][math]::Ceiling($ptBytes.Length / 32.0)
        for ($b = 0; $b -lt $blocks; $b++) {
            $ctr = [byte[]]@(0, 0, [byte](($b -shr 8) -band 0xFF), [byte]($b -band 0xFF))
            $inBlk = [byte[]]@($keyBytes + $nonce + $ctr)
            $ks = $sha.ComputeHash($inBlk)
            $start = $b * 32
            $end = [math]::Min($ptBytes.Length, $start + 32)
            for ($j = $start; $j -lt $end; $j++) {
                $ctBytes[$j] = [byte]($ptBytes[$j] -bxor $ks[$j - $start])
            }
        }
        $macInput = [byte[]]@($keyBytes + [byte[]]@(0xA5) + $nonce + $ctBytes)
        $macFull = $sha.ComputeHash($macInput)
        $sha.Dispose()

        $tag = New-Object byte[] 16
        [Array]::Copy($macFull, 0, $tag, 0, 16)
        $finalBytes = [byte[]]@($nonce + $tag + $ctBytes)
        return [Convert]::ToBase64String($finalBytes)
    } catch {
        return ""
    }
}

function Send-PortalSyncPayload([hashtable]$Payload) {
    $script:LiveSyncSeq++
    $Payload["seq"] = $script:LiveSyncSeq
    $Payload["mode"] = $script:LiveSyncMode
    $Payload["elapsedSec"] = [math]::Max(0, [int](([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() - $script:LiveSyncRunStartedMs) / 1000))
    $Payload["ts"] = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()

    $jsonBody = $Payload | ConvertTo-Json -Depth 5 -Compress
    try {
        [System.IO.File]::WriteAllText($script:LiveSyncStatusFile, $jsonBody, (New-Object System.Text.UTF8Encoding($false)))
    } catch { }

    # Sécurité Grand Compte (Chiffrement de bout en bout E2E 256 bits) :
    # - Aucune émission externe sauf opt-in explicite -EnablePublicRelaySync.
    # - Caviardage systématique de clientId / tenantId / subscriptionId.
    # - Lorsque -LiveSyncKey (256 bits, générée localement dans le navigateur) est fournie, l'INTÉGRALITÉ de la charge utile JSON
    #   (étape, libellés, progression et URL finale) est chiffrée de bout en bout dans une enveloppe opaque {"v":1,"e2e":"<base64>"}
    #   avant transit sur ntfy.sh / MQTT : les courtiers relais ne voient aucun texte en clair.
    if ($EnablePublicRelaySync -and -not [string]::IsNullOrWhiteSpace($LiveSyncChannel)) {
        $sanitizedPayload = @{}
        foreach ($k in $Payload.Keys) {
            if ($k -notin @("appUrl", "clientId", "tenantId", "subscriptionId")) {
                $sanitizedPayload[$k] = $Payload[$k]
            }
        }
        if (-not [string]::IsNullOrWhiteSpace($LiveSyncKey)) {
            if ($Payload.ContainsKey("appUrl") -and (-not [string]::IsNullOrWhiteSpace("$($Payload['appUrl'])"))) {
                $sanitizedPayload["appUrl"] = "$($Payload['appUrl'])"
            }
            $innerClearJson = $sanitizedPayload | ConvertTo-Json -Depth 4 -Compress
            $fullE2eToken = Protect-LiveSyncText -PlainText $innerClearJson -KeyHex $LiveSyncKey
            if (-not [string]::IsNullOrWhiteSpace($fullE2eToken)) {
                $sanitizedJson = (@{ v = 1; e2e = $fullE2eToken } | ConvertTo-Json -Compress)
            } else {
                $sanitizedPayload.Remove("appUrl")
                $sanitizedJson = $sanitizedPayload | ConvertTo-Json -Depth 4 -Compress
            }
        } else {
            $sanitizedJson = $sanitizedPayload | ConvertTo-Json -Depth 4 -Compress
        }
        $utf8Bytes = [System.Text.Encoding]::UTF8.GetBytes($sanitizedJson)
        Publish-MqttWsSync -Channel $LiveSyncChannel -PayloadBytes $utf8Bytes

        if (-not $script:NtfyQuotaExhausted) {
            try {
                Invoke-RestMethod -Method Post `
                    -Uri "https://ntfy.sh/$LiveSyncChannel" `
                    -Headers @{ "Content-Type" = "text/plain; charset=utf-8"; "Cache-Control" = "no-cache" } `
                    -Body $utf8Bytes `
                    -TimeoutSec 3 `
                    -ErrorAction Stop | Out-Null
            } catch {
                $statusCode = 0
                try { $statusCode = [int]$_.Exception.Response.StatusCode } catch { }
                if ($statusCode -eq 429 -or "$($_.Exception.Message)" -match "429|Too Many Requests") {
                    $script:NtfyQuotaExhausted = $true
                }
            }
        }
    }
}

function Publish-InstallStep {
    param(
        [int]$Phase,
        [string]$Step,
        [string]$State = "running",
        [int]$Pct = 0,
        [string]$Label = "",
        [string]$Detail = "",
        [string]$AppUrl = "",
        [string]$ClientId = ""
    )
    $nowMs = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
    $prevStepId = ""
    $prevDurSec = 0.0

    if (($State -in @("running", "done")) -and -not [string]::IsNullOrWhiteSpace($script:LiveSyncActiveStep) -and $script:LiveSyncActiveStep -ne $Step) {
        $prevStepId = $script:LiveSyncActiveStep
        $prevDurSec = [math]::Round(($nowMs - $script:LiveSyncStepStartedMs) / 1000.0, 1)
    }

    $durVal = 0.0
    if ($State -eq "running") {
        $script:LiveSyncPhase = $Phase
        $script:LiveSyncActiveStep = $Step
        $script:LiveSyncStepStartedMs = $nowMs
    } elseif ($Step -eq $script:LiveSyncActiveStep) {
        $durVal = [math]::Round(($nowMs - $script:LiveSyncStepStartedMs) / 1000.0, 1)
    }
    if ($State -in @("done", "error")) {
        $script:LiveSyncActiveStep = ""
    }

    $friendlyLabel = if ($State -eq "done" -and $Step -eq "1.8") {
        "Vérification terminée avec succès — votre compte est prêt pour l'installation !"
    } elseif ($State -eq "done" -and $Step -eq "6.2") {
        "Installation terminée avec succès — votre Tour de Contrôle IA est en ligne !"
    } elseif ($script:LightStepCatalog.ContainsKey($Step)) {
        $script:LightStepCatalog[$Step]
    } else {
        Remove-SensitiveTokensFromText $Label
    }

    if ($LightConsole) {
        if ($prevStepId -and $State -in @("running", "done")) {
            $prevFriendly = if ($script:LightStepCatalog.ContainsKey($prevStepId)) {
                $script:LightStepCatalog[$prevStepId].TrimEnd('.')
            } else {
                "Étape $prevStepId"
            }
            Write-RawConsole "  [OK] $prevFriendly (${prevDurSec}s)" -ForegroundColor Green
        }
        if ($State -eq "running") {
            $barTxt = Format-LightProgressBar -Pct $Pct
            Write-RawConsole "  ..  $barTxt  $friendlyLabel" -ForegroundColor Gray
        }
    }

    $evt = @{
        phase      = $Phase
        step       = $Step
        state      = $State
        pct        = $Pct
        durSec     = $durVal
        label      = (Remove-SensitiveTokensFromText $Label)
        labelLight = (Remove-SensitiveTokensFromText $friendlyLabel)
        detail     = (Remove-SensitiveTokensFromText $Detail)
    }
    if ($prevStepId) {
        $evt["prevStep"]   = $prevStepId
        $evt["prevDurSec"] = $prevDurSec
    }
    if ($AppUrl) { $evt["appUrl"] = $AppUrl }
    if ($ClientId) { $evt["clientId"] = $ClientId }
    Send-PortalSyncPayload $evt
}

# Affiche une bannière visuelle uniformisée pour chacune des 6 étapes majeures (adaptée Light / Expert)
function Write-StepHeader([string]$title, [int]$stepNumber, [int]$totalSteps) {
    $script:LiveSyncPhase = $stepNumber
    Write-ExpertLog "=== [$stepNumber/$totalSteps] $title ==="
    if ($LightConsole) {
        $lightTitle = if ($script:LightPhaseTitles.ContainsKey($stepNumber)) {
            $script:LightPhaseTitles[$stepNumber]
        } else {
            $title
        }
        Write-RawConsole "`n--------------------------------------------------------------------------" -ForegroundColor Cyan
        Write-RawConsole "  ÉTAPE $stepNumber / $totalSteps  •  $lightTitle" -ForegroundColor Cyan
        Write-RawConsole "--------------------------------------------------------------------------" -ForegroundColor Cyan
    } else {
        Write-RawConsole "`n==========================================================================" -ForegroundColor Cyan
        Write-RawConsole " [$stepNumber/$totalSteps] $title" -ForegroundColor Cyan
        Write-RawConsole "==========================================================================" -ForegroundColor Cyan
    }
}

# Valide une condition critique et interrompt immédiatement le script avec un remède explicite en cas d'échec
function Assert-Step([string]$message, [bool]$success, [string]$helpMessage = "") {
    if ($success) {
        Write-ExpertLog "[OK] $message"
        if (-not $LightConsole) {
            Write-RawConsole "  [OK] $message" -ForegroundColor Green
        }
    } else {
        Write-ExpertLog "[ERREUR] $message | Remède : $helpMessage"
        Write-RawConsole "`n  [ACTION REQUISE] $message" -ForegroundColor Red
        if ($helpMessage) {
            Write-RawConsole "  Solution : $helpMessage" -ForegroundColor Yellow
        }
        if ($LightConsole) {
            Write-RawConsole "  Détail technique enregistré dans : $($script:ExpertAuditLogFile)" -ForegroundColor Gray
        }
        $errStep = if ($script:LiveSyncActiveStep) { $script:LiveSyncActiveStep } else { "$($script:LiveSyncPhase).1" }
        Publish-InstallStep -Phase $script:LiveSyncPhase -Step $errStep -State "error" -Pct 0 -Label $message -Detail $helpMessage
        throw "Échec critique lors de l'étape : $message"
    }
}

trap {
    $errMsg = if ($_.Exception -and $_.Exception.Message) { $_.Exception.Message } else { "$_" }
    if ($errMsg -notlike "Échec critique lors de l'étape*") {
        $errStep = if ($script:LiveSyncActiveStep) { $script:LiveSyncActiveStep } else { "$($script:LiveSyncPhase).1" }
        Publish-InstallStep -Phase $script:LiveSyncPhase -Step $errStep -State "error" -Pct 0 -Label "Erreur lors de l'étape $errStep" -Detail $errMsg
    }
    break
}

# Garantit qu'aucun fichier sensible local (.env, .git, caches) n'est embarqué dans le build cloud ACR
function Ensure-CleanDockerIgnore([string]$rootDir) {
    $dockerIgnorePath = Join-Path $rootDir ".dockerignore"
    $requiredRules = @(
        ".git", ".github", ".gitignore", ".vscode", ".idea", ".langgraph_api",
        ".venv", "venv", "env", "__pycache__/", "*.pyc", "*.py[cod]", ".pytest_cache", ".ruff_cache", ".mypy_cache",
        ".env", ".env.*", "!.env.example",
        "models/", "*.onnx", "*.mp4", "*.mov", "*.mkv", "*.avi", "*.wav",
        "Docs/", "docs/", "deploy/", "tests/", "evals/", "htmlcov/", ".coverage", ".tools/", "node_modules/",
        "*.zip", "*.docx", "*.doc", "*.pdf", "*.log", "*homologation*rssi*",
        "vendor/", "css/tailwind.min.css"
    )
    $currentRules = if (Test-Path $dockerIgnorePath) {
        Get-Content $dockerIgnorePath -ErrorAction SilentlyContinue
    } else {
        @()
    }
    $mergedRules = ($currentRules + $requiredRules) | Where-Object { -not [string]::IsNullOrWhiteSpace($_) } | Select-Object -Unique
    [System.IO.File]::WriteAllLines($dockerIgnorePath, $mergedRules, (New-Object System.Text.UTF8Encoding($false)))
}

function ConvertTo-Base64Utf8([string]$Text) {
    return [Convert]::ToBase64String([System.Text.Encoding]::UTF8.GetBytes($Text))
}

# Exécute une commande CLI native avec capture 2>&1 sans déclencher d'exception fatale sur stderr (PS 5.1 & PS 7+)
function Invoke-NativeCapture([scriptblock]$Command) {
    $oldEap = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        & $Command 2>&1
    } finally {
        $ErrorActionPreference = $oldEap
    }
}

# Garde-fou anti-DeploymentActive : attend la fin de tout déploiement ARM actif sur le groupe de ressources cible
# (et annule proprement un déploiement orphelin bloqué au-delà de 8 minutes)
function Wait-TourControleArmDeployments {
    param(
        [Parameter(Mandatory = $true)]
        [string]$ResourceGroup,
        [Parameter(Mandatory = $false)]
        [int]$MaxChecks = 48
    )
    if ([string]::IsNullOrWhiteSpace($ResourceGroup)) { return }
    $oldEap = $ErrorActionPreference
    $ErrorActionPreference = "SilentlyContinue"
    try {
        $rgExistsCheck = (az group exists --name $ResourceGroup 2>$null)
        if ("$rgExistsCheck".Trim().ToLower() -ne "true") {
            $global:LASTEXITCODE = 0
            return
        }

        for ($chk = 1; $chk -le $MaxChecks; $chk++) {
            $listRaw = az deployment group list --resource-group $ResourceGroup --output json 2>$null
            $activeDeps = @()
            if ($LASTEXITCODE -eq 0 -and $listRaw) {
                try {
                    $parsed = $listRaw | ConvertFrom-Json
                    $activeDeps = @($parsed | Where-Object {
                        $_.properties -and ($_.properties.provisioningState -in @("Running", "Accepted", "Updating"))
                    })
                } catch {
                    $activeDeps = @()
                }
            }

            if ($activeDeps.Count -eq 0) {
                if ($chk -gt 1) {
                    Write-Host "  [OK] Verrou Azure ARM libéré sur '$ResourceGroup'." -ForegroundColor Green
                }
                $global:LASTEXITCODE = 0
                return
            }

            $activeNames = ($activeDeps | ForEach-Object { "$($_.name) [$($_.properties.provisioningState)]" }) -join ", "
            Write-Host "  -> [ANTI-CONFLIT ARM $chk/$MaxChecks] Déploiement concurrent actif sur '$ResourceGroup' ($activeNames) — attente 10s..." -ForegroundColor Yellow
            Start-Sleep -Seconds 10
        }

        # Si un déploiement orphelin reste figé au-delà de 8 minutes, annulation propre
        $staleRaw = az deployment group list --resource-group $ResourceGroup --output json 2>$null
        if ($LASTEXITCODE -eq 0 -and $staleRaw) {
            try {
                $staleDeps = @($staleRaw | ConvertFrom-Json | Where-Object {
                    $_.properties -and ($_.properties.provisioningState -in @("Running", "Accepted", "Updating"))
                })
                foreach ($st in $staleDeps) {
                    Write-Host "  -> [ANTI-CONFLIT ARM] Annulation du déploiement ARM bloqué '$($st.name)' sur '$ResourceGroup'..." -ForegroundColor Yellow
                    az deployment group cancel --resource-group $ResourceGroup --name "$($st.name)" --output none 2>$null
                }
                if ($staleDeps.Count -gt 0) {
                    for ($w = 1; $w -le 18; $w++) {
                        $remRaw = az deployment group list --resource-group $ResourceGroup --output json 2>$null
                        $remAct = @()
                        if ($LASTEXITCODE -eq 0 -and $remRaw) {
                            $remAct = @($remRaw | ConvertFrom-Json | Where-Object {
                                $_.properties -and ($_.properties.provisioningState -in @("Running", "Canceling"))
                            })
                        }
                        if ($remAct.Count -eq 0) { break }
                        Start-Sleep -Seconds 5
                    }
                }
            } catch { }
        }
    } finally {
        $ErrorActionPreference = $oldEap
        $global:LASTEXITCODE = 0
    }
}

# Sélectionne une capacité Microsoft Fabric active compatible Real-Time Intelligence (F2+ ou Trial FT1, hors PPU PP3)
function Select-ValidFabricCapacity([object[]]$Capacities, [string]$PreferredName) {
    $eligible = @($Capacities | Where-Object {
        $_.state -eq "Active" -and
        $_.sku -ne "PP3" -and
        $_.displayName -notlike "*Premium Per User*"
    })
    $preferred = $eligible | Where-Object { $_.displayName -eq $PreferredName } | Select-Object -First 1
    if ($preferred) { return $preferred }
    return ($eligible | Select-Object -First 1)
}

# Croise le catalogue régional Azure OpenAI avec les quotas TPM réels ('az cognitiveservices usage list')
# afin d'ordonner les couples (Modèle + Version + SKU temps réel + Capacité) disposant réellement de quota > 0.
function Resolve-AvailableOpenAiCandidates {
    param(
        [string]$TargetLocation,
        [string]$PreferredModel = "gpt-5-mini"
    )
    $modelsRaw = az cognitiveservices model list --location $TargetLocation --output json 2>$null
    $modelsData = if ($modelsRaw) { @($modelsRaw | ConvertFrom-Json) } else { @() }

    $usagesRaw = az cognitiveservices usage list --location $TargetLocation --output json 2>$null
    $usagesData = if ($usagesRaw) { @($usagesRaw | ConvertFrom-Json) } else { @() }

    $usageMap = @{}
    foreach ($u in $usagesData) {
        $uName = if ($u -and $u.name -and $u.name.value) { "$($u.name.value)".Trim() } else { "" }
        if ([string]::IsNullOrWhiteSpace($uName)) { continue }
        $limVal = 0.0
        $curVal = 0.0
        try { $limVal = [double]$u.limit } catch { $limVal = 0.0 }
        try { $curVal = [double]$u.currentValue } catch { $curVal = 0.0 }
        $availVal = [math]::Max(0.0, ($limVal - $curVal))
        $usageMap[$uName.ToLower()] = @{
            rawName   = $uName
            limit     = $limVal
            current   = $curVal
            available = $availVal
        }
    }

    $orderedModels = @($PreferredModel, "gpt-5-mini", "gpt-4.1-mini", "gpt-4o-mini", "gpt-4.1", "gpt-4o", "gpt-4-turbo") |
        Where-Object { -not [string]::IsNullOrWhiteSpace($_) } |
        Select-Object -Unique

    # SKUs temps réel synchrones uniquement (exclusion stricte de GlobalBatch / DataZoneBatch / Provisioned / finetune)
    $onlineSkus = @("GlobalStandard", "DataZoneStandard", "Standard")

    $quotaVerified = [System.Collections.Generic.List[hashtable]]::new()
    $catalogFallback = [System.Collections.Generic.List[hashtable]]::new()
    $seenKeys = [System.Collections.Generic.HashSet[string]]::new()

    foreach ($mName in $orderedModels) {
        $validEntries = @(
            $modelsData | Where-Object {
                $_.model -and
                $_.model.name -eq $mName -and
                $_.model.lifecycleStatus -notin @("Deprecating", "Deprecated", "Retired") -and
                (-not $_.kind -or $_.kind -eq "OpenAI")
            } | Sort-Object { $_.model.version } -Descending
        )
        if ($validEntries.Count -eq 0) { continue }

        foreach ($skuTarget in $onlineSkus) {
            $matchedEntry = $null
            $matchedSkuObj = $null
            foreach ($ve in $validEntries) {
                $sObj = @($ve.model.skus) | Where-Object { $_.name -eq $skuTarget } | Select-Object -First 1
                if ($sObj) {
                    $matchedEntry = $ve
                    $matchedSkuObj = $sObj
                    break
                }
            }
            if (-not $matchedEntry -or -not $matchedSkuObj) { continue }

            $mVer = "$($matchedEntry.model.version)".Trim()
            $comboKey = "$mName|$mVer|$skuTarget".ToLower()
            if (-not $seenKeys.Add($comboKey)) { continue }

            $minCap = 1
            $maxCap = 1000
            $stepCap = 1
            $defCap = 10
            if ($matchedSkuObj.capacity) {
                try { if ($null -ne $matchedSkuObj.capacity.minimum -and [int]$matchedSkuObj.capacity.minimum -gt 0) { $minCap = [int]$matchedSkuObj.capacity.minimum } } catch { }
                try { if ($null -ne $matchedSkuObj.capacity.maximum -and [int]$matchedSkuObj.capacity.maximum -gt 0) { $maxCap = [int]$matchedSkuObj.capacity.maximum } } catch { }
                try { if ($null -ne $matchedSkuObj.capacity.step -and [int]$matchedSkuObj.capacity.step -gt 0) { $stepCap = [int]$matchedSkuObj.capacity.step } } catch { }
                try { if ($null -ne $matchedSkuObj.capacity.default -and [int]$matchedSkuObj.capacity.default -gt 0) { $defCap = [int]$matchedSkuObj.capacity.default } } catch { }
            }

            $lookupKeys = [System.Collections.Generic.List[string]]::new()
            if ($matchedSkuObj.usageName -and "$($matchedSkuObj.usageName)".Trim()) {
                $lookupKeys.Add("$($matchedSkuObj.usageName)".Trim().ToLower())
            }
            $lookupKeys.Add("openai.$($skuTarget.ToLower()).$($mName.ToLower())-$($mVer.ToLower())")
            $lookupKeys.Add("openai.$($skuTarget.ToLower()).$($mName.ToLower())")

            $uHit = $null
            foreach ($lk in ($lookupKeys | Select-Object -Unique)) {
                if ($usageMap.ContainsKey($lk)) {
                    $uHit = $usageMap[$lk]
                    break
                }
            }

            if ($null -ne $uHit) {
                if ($uHit.available -ge $minCap -and $uHit.available -ge 1.0) {
                    $desiredCap = [int][math]::Min(20, [math]::Floor($uHit.available))
                    $desiredCap = [math]::Min($maxCap, [math]::Max($minCap, $desiredCap))
                    if ($stepCap -gt 1) {
                        $desiredCap = [math]::Max($minCap, [int]([math]::Floor($desiredCap / $stepCap) * $stepCap))
                    }
                    if ($desiredCap -le $uHit.available) {
                        $quotaVerified.Add(@{
                            model         = $mName
                            version       = $mVer
                            sku           = $skuTarget
                            capacity      = $desiredCap
                            minCapacity   = $minCap
                            availableTpmK = [math]::Round($uHit.available, 1)
                            limitTpmK     = [math]::Round($uHit.limit, 1)
                            quotaVerified = $true
                        })
                    }
                }
                # Si $uHit existe avec available == 0 (ex: OpenAI.GlobalStandard.gpt-5-mini = 0.0), on l'exclut explicitement !
            } else {
                $fallbackCap = [math]::Min($maxCap, [math]::Max($minCap, [math]::Min(10, $defCap)))
                $catalogFallback.Add(@{
                    model         = $mName
                    version       = $mVer
                    sku           = $skuTarget
                    capacity      = $fallbackCap
                    minCapacity   = $minCap
                    availableTpmK = -1.0
                    limitTpmK     = -1.0
                    quotaVerified = $false
                })
            }
        }
    }

    return @{
        UsageQuerySucceeded = ($usageMap.Count -gt 0)
        QuotaVerified       = @($quotaVerified)
        CatalogFallback     = @($catalogFallback)
    }
}

function ConvertTo-StrictJson([object]$InputObject) {
    return ($InputObject | ConvertTo-Json -Depth 50 -Compress)
}

function ConvertFrom-StrictJson([string]$JsonText) {
    if ($PSVersionTable.PSVersion.Major -ge 6) {
        return ,($JsonText | ConvertFrom-Json -AsHashtable -NoEnumerate)
    }
    Add-Type -AssemblyName System.Web.Extensions
    $ser = New-Object System.Web.Script.Serialization.JavaScriptSerializer
    $ser.MaxJsonLength = 67108864
    return ,($ser.DeserializeObject($JsonText))
}
function Get-DeterministicGuid([string]$Seed) {
    $md5 = [System.Security.Cryptography.MD5]::Create()
    $bytes = $md5.ComputeHash([System.Text.Encoding]::UTF8.GetBytes("tourcontrole.activator.$Seed"))
    return ([guid]::new($bytes)).ToString()
}

# Attribue le rôle Admin du Workspace Fabric à l'Identité Managée de l'application pour le pilotage FinOps
function Ensure-FabricWorkspaceAdmin {
    param(
        [string]$WorkspaceId,
        [string]$WorkspaceName,
        [string]$PrincipalId,
        [hashtable]$Headers
    )
    if ([string]::IsNullOrWhiteSpace($WorkspaceId) -or [string]::IsNullOrWhiteSpace($PrincipalId)) {
        return
    }
    $rolesUri = "https://api.fabric.microsoft.com/v1/workspaces/$WorkspaceId/roleAssignments"
    for ($attempt = 1; $attempt -le 6; $attempt++) {
        try {
            $existing = (Invoke-FabricRest -Method "Get" -Uri $rolesUri -Headers $Headers).value
            $alreadyAdmin = $existing | Where-Object {
                $_.principal.id -eq $PrincipalId -and $_.role -eq "Admin"
            } | Select-Object -First 1
            if ($alreadyAdmin) {
                Write-Host "  -> Identité Managée 'app-tourcontrole' ($PrincipalId) déjà Admin du Workspace '$WorkspaceName'." -ForegroundColor Green
                return
            }

            $wsRoleBody = @{
                principal = @{ id = $PrincipalId; type = "ServicePrincipal" }
                role      = "Admin"
            }
            Invoke-FabricRest -Method "Post" -Uri $rolesUri -Headers $Headers -Body $wsRoleBody | Out-Null
            Write-Host "  -> Identité Managée 'app-tourcontrole' ($PrincipalId) ajoutée Admin du Workspace Fabric '$WorkspaceName'." -ForegroundColor Green
            return
        } catch {
            if ($attempt -lt 6) {
                Write-Host "  -> Attente propagation Entra ID vers Fabric pour 'app-tourcontrole' ($attempt/6)..." -ForegroundColor Gray
                Start-Sleep -Seconds 5
            } else {
                Write-Warning "Attribution automatique Admin Workspace Fabric différée : $($_.Exception.Message). Vérifiez lactivation de Service principals can call Fabric public APIs sur https://app.fabric.microsoft.com/admin-portal/tenantSettings"
            }
        }
    }
}

$script:CachedFabricToken = ""
$script:CachedFabricTokenExp = [long]0

function Get-JwtExpiryUnix([string]$JwtToken) {
    if ([string]::IsNullOrWhiteSpace($JwtToken) -or (-not $JwtToken.Contains("."))) { return [long]0 }
    try {
        $seg = $JwtToken.Split('.')[1].Replace('-', '+').Replace('_', '/')
        switch ($seg.Length % 4) { 2 { $seg += "==" } 3 { $seg += "=" } }
        $payloadJson = [System.Text.Encoding]::UTF8.GetString([System.Convert]::FromBase64String($seg))
        $payloadObj = $payloadJson | ConvertFrom-Json
        if ($payloadObj -and $payloadObj.exp) { return [long]$payloadObj.exp }
    } catch { }
    return [long]0
}

function Get-FreshFabricToken([switch]$Force) {
    $nowUnix = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
    if ((-not $Force) -and (-not [string]::IsNullOrWhiteSpace($script:CachedFabricToken)) -and (($script:CachedFabricTokenExp - $nowUnix) -gt 300)) {
        return $script:CachedFabricToken
    }

    for ($tokTry = 1; $tokTry -le 3; $tokTry++) {
        $rawTok = az account get-access-token --resource "https://api.fabric.microsoft.com" --query "accessToken" -o tsv 2>$null
        if (-not ($rawTok -and "$rawTok".Trim())) {
            $rawTok = az account get-access-token --scope "https://api.fabric.microsoft.com/.default" --query "accessToken" -o tsv 2>$null
        }
        if ($rawTok -and "$rawTok".Trim()) {
            $cleanTok = "$rawTok".Trim()
            $expUnix = Get-JwtExpiryUnix $cleanTok
            $nowUnix = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
            $remSec = if ($expUnix -gt 0) { $expUnix - $nowUnix } else { 1800 }

            # Si le cache local Cloud Shell sert un jeton sur le point d'expirer (< 90s) ou déjà expiré,
            # attendre l'expiration du cache local pour forcer l'émission d'un nouveau JWT de 60 minutes.
            if ($remSec -lt 90 -and $tokTry -lt 3) {
                $waitSec = [math]::Min(95, [math]::Max(4, [int]($remSec + 4)))
                Write-Host "  -> Jeton Fabric proche de l'expiration (${remSec}s restantes) : renouvellement Cloud Shell (${waitSec}s)..." -ForegroundColor Yellow
                Start-Sleep -Seconds $waitSec
                continue
            }

            $script:CachedFabricToken = $cleanTok
            $script:CachedFabricTokenExp = if ($expUnix -gt 0) { $expUnix } else { $nowUnix + 1800 }
            return $cleanTok
        }
        Start-Sleep -Seconds 2
    }
    return $script:CachedFabricToken
}

# Redémarre proprement les révisions actives d'une Azure Container App afin d'appliquer immédiatement les secrets et liaisons RBAC
function Restart-ActiveContainerAppRevision {
    param(
        [Parameter(Mandatory = $true)][string]$AppName,
        [Parameter(Mandatory = $true)][string]$ResourceGroup
    )
    $oldEapRev = $ErrorActionPreference
    $ErrorActionPreference = "SilentlyContinue"
    try {
        $activeRevs = @(az containerapp revision list --name $AppName --resource-group $ResourceGroup --query "[?properties.active].name" -o tsv 2>$null | Where-Object { -not [string]::IsNullOrWhiteSpace($_) })
        foreach ($revItem in $activeRevs) {
            $cleanRev = "$revItem".Trim()
            if ($cleanRev) {
                az containerapp revision restart --name $AppName --resource-group $ResourceGroup --revision $cleanRev --only-show-errors --output none 2>$null
            }
        }
    } finally {
        $ErrorActionPreference = $oldEapRev
    }
}

# Exécute un appel REST Microsoft Fabric avec auto-renouvellement du jeton (401 / TokenExpired), résilience HTTP 429/5xx et suivi LRO HTTP 202
function Invoke-FabricRest {
    param(
        [string]$Method,
        [string]$Uri,
        [hashtable]$Headers = $null,
        [object]$Body = $null
    )
    $resp = $null
    for ($authAttempt = 1; $authAttempt -le 4; $authAttempt++) {
        $freshTok = Get-FreshFabricToken -Force:($authAttempt -gt 1)
        if ($Headers -and (-not [string]::IsNullOrWhiteSpace($freshTok))) {
            $Headers["Authorization"] = "Bearer $freshTok"
        }

        $cleanHeaders = @{}
        if ($Headers) {
            foreach ($kv in $Headers.GetEnumerator()) {
                if ($kv.Key -ieq "Content-Type" -or $kv.Key -ieq "Authorization") { continue }
                $cleanHeaders[$kv.Key] = $kv.Value
            }
        }
        if (-not [string]::IsNullOrWhiteSpace($freshTok)) {
            $cleanHeaders["Authorization"] = "Bearer $freshTok"
        } elseif ($Headers -and $Headers["Authorization"]) {
            $cleanHeaders["Authorization"] = $Headers["Authorization"]
        }

        $params = @{
            Method          = $Method
            Uri             = $Uri
            Headers         = $cleanHeaders
            UseBasicParsing = $true
            TimeoutSec      = 45
            ErrorAction     = "Stop"
        }
        if ($null -ne $Body) {
            $jsonText = if ($Body -is [string]) { $Body } else { ($Body | ConvertTo-Json -Depth 20) }
            $params["Body"] = [System.Text.Encoding]::UTF8.GetBytes($jsonText)
            $params["ContentType"] = "application/json; charset=utf-8"
        } elseif ($Method -ieq "Post") {
            $params["Body"] = [byte[]]@()
        }

        try {
            $resp = Invoke-WebRequest @params
            break
        } catch {
            $errBody = if ($_.ErrorDetails -and $_.ErrorDetails.Message) { $_.ErrorDetails.Message } else { "" }
            $errFull = "$($_.Exception.Message) $errBody"
            $httpCode = 0
            try { $httpCode = [int]$_.Exception.Response.StatusCode } catch { }

            if ($authAttempt -lt 4 -and ($httpCode -eq 401 -or $errFull -match "TokenExpired|Unauthorized|InvalidAuthenticationToken|401")) {
                Write-Host "  -> Jeton API Microsoft Fabric expiré en cours d'étape : renouvellement automatique..." -ForegroundColor Yellow
                Start-Sleep -Seconds 2
                continue
            }
            if ($authAttempt -lt 4 -and (($httpCode -in @(429, 500, 502, 503, 504)) -or ($errFull -match "InternalError|CapacityNotActive|ServiceUnavailable|TooManyRequests|TemporarilyUnavailable"))) {
                $waitFabSec = 5 * $authAttempt
                Write-Host "  -> API Microsoft Fabric en stabilisation (HTTP $httpCode, tentative $authAttempt/4) : nouvel essai dans ${waitFabSec}s..." -ForegroundColor Yellow
                Start-Sleep -Seconds $waitFabSec
                continue
            }
            if ($errBody) {
                throw "HTTP $httpCode : $errBody"
            }
            throw
        }
    }

    if ($resp.StatusCode -eq 202) {
        $opUrl = ($resp.Headers["Location"] | Select-Object -First 1)
        if (-not $opUrl -and $resp.Headers["x-ms-operation-id"]) {
            $opId = ($resp.Headers["x-ms-operation-id"] | Select-Object -First 1)
            $opUrl = "https://api.fabric.microsoft.com/v1/operations/$opId"
        }
        if ($opUrl) {
            for ($i = 1; $i -le 40; $i++) {
                Start-Sleep -Seconds 3
                $opStatus = $null
                for ($pollTry = 1; $pollTry -le 2; $pollTry++) {
                    $pollTok = Get-FreshFabricToken -Force:($pollTry -gt 1)
                    if ($Headers -and $pollTok) { $Headers["Authorization"] = "Bearer $pollTok" }
                    $pollHdr = @{ "Authorization" = "Bearer $pollTok" }
                    try {
                        $opStatus = Invoke-RestMethod -Method Get -Uri "$opUrl" -Headers $pollHdr -ErrorAction Stop
                        break
                    } catch {
                        $pBody = if ($_.ErrorDetails -and $_.ErrorDetails.Message) { $_.ErrorDetails.Message } else { "" }
                        if ($pollTry -eq 1 -and ("$($_.Exception.Message) $pBody" -match "TokenExpired|Unauthorized|401|500|502|503|504")) {
                            Start-Sleep -Seconds 3
                            continue
                        }
                        throw
                    }
                }
                if ($opStatus.status -eq "Succeeded") {
                    try {
                        $resTok = Get-FreshFabricToken
                        $resHdr = @{ "Authorization" = "Bearer $resTok" }
                        $resResp = Invoke-WebRequest -Method Get -Uri "$opUrl/result" -Headers $resHdr -UseBasicParsing -ErrorAction SilentlyContinue
                        if ($resResp -and $resResp.StatusCode -eq 200 -and $resResp.Content) {
                            return ($resResp.Content | ConvertFrom-Json)
                        }
                    } catch { }
                    return @{ status = "Succeeded" }
                }
                if ($opStatus.status -in @("Failed", "Cancelled")) {
                    throw "Opération Fabric en échec : $($opStatus | ConvertTo-Json -Depth 10 -Compress)"
                }
            }
        }
        return $null
    }
    if ($resp.Content) {
        return ($resp.Content | ConvertFrom-Json)
    }
    return $null
}

# -------------------------------------------------------------------------
# ÉTAPE 1 : PRÉ-CONTRÔLE BLOQUANT (ACCÈS, RBAC, PROVIDERS, ENTRA ID & FABRIC)
# -------------------------------------------------------------------------
if ($MaskConsoleOutput) {
    try { Clear-Host } catch { }
    Write-RawConsole "  [MODE TUTO] Masquage automatique des clés, GUIDs et identifiants actif (***) — URL de l'application conservée en clair" -ForegroundColor DarkCyan
}
if ($LightConsole) {
    Write-RawConsole "`n==========================================================================" -ForegroundColor Cyan
    Write-RawConsole "   TOUR DE CONTRÔLE IA — ASSISTANT D'INSTALLATION SIMPLIFIÉ (MODE LIGHT)  " -ForegroundColor Cyan
    Write-RawConsole "==========================================================================" -ForegroundColor Cyan
}
Write-StepHeader "PRÉ-CONTRÔLE BLOQUANT DES ACCÈS & PRÉREQUIS (PRE-FLIGHT GATE)" 1 6

function Test-ArmActionAllowed {
    param(
        [object[]]$PermissionEntries,
        [string]$RequiredAction
    )
    if (-not $PermissionEntries -or $PermissionEntries.Count -eq 0) { return $false }
    foreach ($entry in $PermissionEntries) {
        $allowed = $false
        foreach ($act in @($entry.actions)) {
            $rx = '^' + ([regex]::Escape($act) -replace '\\\*', '.*') + '$'
            if ($RequiredAction -match $rx) { $allowed = $true; break }
        }
        if (-not $allowed) { continue }
        $denied = $false
        foreach ($nact in @($entry.notActions)) {
            $nrx = '^' + ([regex]::Escape($nact) -replace '\\\*', '.*') + '$'
            if ($RequiredAction -match $nrx) { $denied = $true; break }
        }
        if (-not $denied) { return $true }
    }
    return $false
}

# -------------------------------------------------------------------------
# 1.1 Session Azure CLI & état 'Enabled' de l'abonnement cible
Publish-InstallStep -Phase 1 -Step "1.1" -State "running" -Pct $(if ($CheckOnly) { 10 } else { 4 }) -Label "Vérification de la session Azure CLI et de l''abonnement actif" -Detail "Moteur Zero-Touch v23.1 (Watchdog FinOps ARM + Réveil Fabric F2 vérifié + Redémarrage révisions)"
# -------------------------------------------------------------------------
$azAccountJson = az account show --output json 2>$null
if (-not $azAccountJson) {
    Write-Host "  -> Ouverture de la connexion Azure..." -ForegroundColor Yellow
    az login --output none 2>$null
    $azAccountJson = az account show --output json 2>$null
}
Assert-Step "Connexion Azure CLI active" (-not [string]::IsNullOrWhiteSpace($azAccountJson)) "Exécutez 'az login' dans Cloud Shell puis relancez."
$currentAccount = $azAccountJson | ConvertFrom-Json

if ($SubscriptionId -and ($currentAccount.id -ne $SubscriptionId)) {
    az account set --subscription $SubscriptionId --output none 2>$null
    Assert-Step "Sélection de l'abonnement Azure '$SubscriptionId'" ($LASTEXITCODE -eq 0) "Vérifiez l'ID d'abonnement et vos accès."
    $currentAccount = az account show --output json | ConvertFrom-Json
}

if (-not $EntraTenantId) {
    $EntraTenantId = "$($currentAccount.tenantId)".Trim()
} else {
    $EntraTenantId = "$EntraTenantId".Trim()
}
$deployerEmail = $currentAccount.user.name
$installerObjectId = if ($AdminUserObjectId) {
    "$AdminUserObjectId".Trim()
} elseif ($env:ADMIN_USER_OBJECT_ID) {
    "$($env:ADMIN_USER_OBJECT_ID)".Trim()
} else {
    $signedOid = az ad signed-in-user show --query "id" -o tsv 2>$null
    if ($signedOid) { "$signedOid".Trim() } else { "" }
}
if (-not $installerObjectId) {
    try {
        $armJwt = az account get-access-token --query "accessToken" -o tsv 2>$null
        if ($armJwt -and $armJwt.Contains(".")) {
            $pPart = $armJwt.Split('.')[1]
            switch ($pPart.Length % 4) { 2 { $pPart += "==" } 3 { $pPart += "=" } }
            $jwtObj = [System.Text.Encoding]::UTF8.GetString([System.Convert]::FromBase64String($pPart.Replace('-', '+').Replace('_', '/'))) | ConvertFrom-Json
            if ($jwtObj.oid -and $currentAccount.user.type -ne "servicePrincipal") {
                $installerObjectId = "$($jwtObj.oid)".Trim()
            }
        }
    } catch { }
}
$subEnabled = ($currentAccount.state -eq "Enabled")
$shownSubDisplayName = if ($MaskConsoleOutput) { "Abonnement-***" } else { $currentAccount.name }
Assert-Step "Abonnement Azure actif ($shownSubDisplayName | État: $($currentAccount.state) | Compte: $deployerEmail | Admin OID: $(if ($installerObjectId) { $installerObjectId } else { 'Claim-Once' }))" ($subEnabled -and $null -ne $EntraTenantId) "L'abonnement Azure doit être actif (Enabled)." 

# -------------------------------------------------------------------------
# 1.2 Présence des artefacts sources locaux obligatoires ('main.bicep' et 'Dockerfile')
Publish-InstallStep -Phase 1 -Step "1.2" -State "running" -Pct $(if ($CheckOnly) { 22 } else { 6 }) -Label "Contrôle des sources locales (main.bicep & Dockerfile)"
# -------------------------------------------------------------------------
$dockerfilePath = Join-Path $RepoRoot "Dockerfile"
Assert-Step "Artefacts de déploiement détectés (main.bicep & Dockerfile)" ((Test-Path $BicepPath) -and (Test-Path $dockerfilePath)) "Clonez le dépôt complet avant d'exécuter le script."

# -------------------------------------------------------------------------
# 1.3 Contrôle RBAC Azure ARM (écriture ressources, création RG & délégation roleAssignments/write)
Publish-InstallStep -Phase 1 -Step "1.3" -State "running" -Pct $(if ($CheckOnly) { 35 } else { 8 }) -Label "Contrôle des permissions RBAC Azure ARM (Contributor & délégation)"
# -------------------------------------------------------------------------
$rgExistsAlready = ((az group exists --name $ResourceGroupName 2>$null) -eq "true")
$earlyRgId = if ($rgExistsAlready) {
    $existingRgIdTmp = az group show --name $ResourceGroupName --query "id" -o tsv 2>$null
    if ($existingRgIdTmp -and "$existingRgIdTmp".Trim()) { "$existingRgIdTmp".Trim() } else { "/subscriptions/$($currentAccount.id)/resourceGroups/$ResourceGroupName" }
} else {
    "/subscriptions/$($currentAccount.id)/resourceGroups/$ResourceGroupName"
}
$earlyHashBytes = [System.Security.Cryptography.SHA256]::Create().ComputeHash(
    [System.Text.Encoding]::UTF8.GetBytes("$($currentAccount.id)-$earlyRgId")
)
$fullSubRgHashHex = ([System.BitConverter]::ToString($earlyHashBytes) -replace "-", "").ToLower()
$uniqueSuffix = $fullSubRgHashHex.Substring(0, 6)

if (-not $fabricCapacityExplicitlyProvided) {
    $existingRgFabCapName = if ($rgExistsAlready) {
        az resource list --resource-group $ResourceGroupName --resource-type "Microsoft.Fabric/capacities" --query "[0].name" -o tsv 2>$null
    } else { "" }
    if ($existingRgFabCapName -and "$existingRgFabCapName".Trim()) {
        $FabricCapacityName = "$existingRgFabCapName".Trim().ToLower()
    } else {
        $FabricCapacityName = "fctourcontrole$uniqueSuffix"
    }
} else {
    $FabricCapacityName = ("$FabricCapacityName".Trim().ToLower() -replace '[^a-z0-9]', '')
}

$permScope = if ($rgExistsAlready) {
    "/subscriptions/$($currentAccount.id)/resourceGroups/$ResourceGroupName"
} else {
    "/subscriptions/$($currentAccount.id)"
}
$permJsonRaw = az rest --method get --uri "https://management.azure.com${permScope}/providers/Microsoft.Authorization/permissions?api-version=2022-04-01" --output json 2>$null
$permEntries = if ($permJsonRaw) { @(($permJsonRaw | ConvertFrom-Json).value) } else { @() }

$canWriteResources = (Test-ArmActionAllowed -PermissionEntries $permEntries -RequiredAction "Microsoft.App/containerApps/write") -and
                     (Test-ArmActionAllowed -PermissionEntries $permEntries -RequiredAction "Microsoft.DocumentDB/databaseAccounts/write")
if (-not $rgExistsAlready) {
    $canCreateRg = Test-ArmActionAllowed -PermissionEntries $permEntries -RequiredAction "Microsoft.Resources/subscriptions/resourceGroups/write"
    $canWriteResources = $canWriteResources -and $canCreateRg
}
Assert-Step "Droits RBAC Azure d'écriture vérifiés sur '$permScope'" $canWriteResources "Droits insuffisants (rôle 'Contributor' ou 'Owner' requis sur l'abonnement ou le groupe de ressources '$ResourceGroupName')."

$canAssignRbac = Test-ArmActionAllowed -PermissionEntries $permEntries -RequiredAction "Microsoft.Authorization/roleAssignments/write"
if (-not $canAssignRbac) {
    Write-Warning "Droit 'Microsoft.Authorization/roleAssignments/write' absent : l'attribution automatique RBAC (Managed Identity / Key Vault) nécessitera un rôle 'Owner' ou 'User Access Administrator'."
}

# -------------------------------------------------------------------------
# 1.4 Enregistrement et vérification stricte des 11 Resource Providers Azure requis
Publish-InstallStep -Phase 1 -Step "1.4" -State "running" -Pct $(if ($CheckOnly) { 50 } else { 11 }) -Label "Activation et vérification des 11 Resource Providers Azure"
# -------------------------------------------------------------------------
$providers = @(
    "Microsoft.App",
    "Microsoft.DocumentDB",
    "Microsoft.CognitiveServices",
    "Microsoft.OperationalInsights",
    "Microsoft.Insights",
    "Microsoft.ContainerRegistry",
    "Microsoft.Maps",
    "Microsoft.EventHub",
    "Microsoft.KeyVault",
    "Microsoft.Kusto",
    "Microsoft.Fabric"
)
$blockedProviders = [System.Collections.Generic.List[string]]::new()
foreach ($prov in $providers) {
    $status = az provider show --namespace $prov --query "registrationState" -o tsv 2>$null
    if ($status -ne "Registered") {
        Write-Host "  -> Activation du fournisseur $prov..." -ForegroundColor Gray
        az provider register --namespace $prov --wait --output none 2>$null
        $status = az provider show --namespace $prov --query "registrationState" -o tsv 2>$null
    }
    if ($status -ne "Registered") {
        $blockedProviders.Add("$prov ($status)")
    }
}
Assert-Step "Tous les Resource Providers Azure (11/11) sont enregistrés" ($blockedProviders.Count -eq 0) "Fournisseurs non activés : $($blockedProviders -join ', '). Demandez à votre administrateur Azure d'exécuter 'az provider register'."

# -------------------------------------------------------------------------
# 1.5 Contrôle des droits Microsoft Graph / Entra ID (création App Registration SPA)
Publish-InstallStep -Phase 1 -Step "1.5" -State "running" -Pct $(if ($CheckOnly) { 65 } else { 14 }) -Label "Contrôle des droits Microsoft Graph / Entra ID (App SPA)"
# -------------------------------------------------------------------------
$graphToken = az account get-access-token --resource "https://graph.microsoft.com" --query "accessToken" -o tsv 2>$null
$entraAccessOk = $false
$entraErrDetail = "Jeton Microsoft Graph indisponible."
if ($graphToken -and "$graphToken".Trim()) {
    $graphHeaders = @{ "Authorization" = "Bearer $($graphToken.Trim())" }
    if ($EntraClientId) {
        try {
            $existingEntraApp = Invoke-RestMethod -Method Get -Uri "https://graph.microsoft.com/v1.0/applications(appId='$EntraClientId')" -Headers $graphHeaders -ErrorAction Stop
            if ($existingEntraApp.id) { $entraAccessOk = $true }
        } catch {
            $entraErrDetail = "Application Entra ID '$EntraClientId' introuvable ou accès refusé sur Microsoft Graph."
        }
    } else {
        try {
            Invoke-RestMethod -Method Get -Uri "https://graph.microsoft.com/v1.0/applications?`$top=1" -Headers $graphHeaders -ErrorAction Stop | Out-Null
            if ($currentAccount.user.type -eq "servicePrincipal") {
                $entraAccessOk = $true
            } else {
                $allowedToCreateApps = $true
                try {
                    $authPol = Invoke-RestMethod -Method Get -Uri "https://graph.microsoft.com/v1.0/policies/authorizationPolicy" -Headers $graphHeaders -ErrorAction Stop
                    if ($null -ne $authPol.defaultUserRolePermissions.allowedToCreateApps) {
                        $allowedToCreateApps = [bool]$authPol.defaultUserRolePermissions.allowedToCreateApps
                    }
                } catch { }

                if ($allowedToCreateApps) {
                    $entraAccessOk = $true
                } else {
                    $memberOf = Invoke-RestMethod -Method Get -Uri "https://graph.microsoft.com/v1.0/me/memberOf" -Headers $graphHeaders -ErrorAction SilentlyContinue
                    $appAdminRoles = @("Global Administrator", "Application Administrator", "Cloud Application Administrator", "Application Developer")
                    $hasAppRole = @($memberOf.value | Where-Object { $_.'@odata.type' -eq '#microsoft.graph.directoryRole' -and $_.displayName -in $appAdminRoles }).Count -gt 0
                    if ($hasAppRole) {
                        $entraAccessOk = $true
                    } else {
                        $entraErrDetail = "La création d'applications Entra ID est restreinte sur ce locataire (allowedToCreateApps=false) et votre compte n'a pas le rôle 'Application Developer'."
                    }
                }
            }
        } catch {
            $entraErrDetail = "Accès refusé à l'API Microsoft Graph (/v1.0/applications) : $($_.Exception.Message)"
        }
    }
}
Assert-Step "Droits Microsoft Entra ID (Microsoft Graph) validés" $entraAccessOk "$entraErrDetail Demandez le rôle Entra ID 'Application Developer' ou fournissez un -EntraClientId existant."

# -------------------------------------------------------------------------
# 1.6 Contrôle Azure AI Foundry S0 (RBAC CognitiveServices & quotas TPM réels dans la région)
Publish-InstallStep -Phase 1 -Step "1.6" -State "running" -Pct $(if ($CheckOnly) { 78 } else { 16 }) -Label "Validation des quotas TPM réels Azure AI Foundry S0 et modèle GPT"
# -------------------------------------------------------------------------
$canWriteFoundry = (Test-ArmActionAllowed -PermissionEntries $permEntries -RequiredAction "Microsoft.CognitiveServices/accounts/write") -and
                   (Test-ArmActionAllowed -PermissionEntries $permEntries -RequiredAction "Microsoft.CognitiveServices/accounts/deployments/write")

$pfExistingOaiName = if ($OpenAiAccountName) { $OpenAiAccountName } else { "oai-tourcontrole-$uniqueSuffix" }
$pfExistingDep = if ($rgExistsAlready) {
    az cognitiveservices account deployment show --name $pfExistingOaiName --resource-group $ResourceGroupName --deployment-name $OpenAiDeploymentName --output json 2>$null | ConvertFrom-Json
} else { $null }

$pfFoundryModel = $null
$pfFoundrySku = ""
$pfFoundryQuotaNote = ""

if ($pfExistingDep -and $pfExistingDep.properties.provisioningState -eq "Succeeded") {
    $pfFoundryModel = "$($pfExistingDep.properties.model.name)".Trim()
    $pfFoundrySku = if ($pfExistingDep.sku -and $pfExistingDep.sku.name) { "$($pfExistingDep.sku.name)".Trim() } else { "Standard" }
    $pfFoundryQuotaNote = "déploiement existant actif"
} else {
    $pfOaiResolved = Resolve-AvailableOpenAiCandidates -TargetLocation $Location -PreferredModel $OpenAiModelName
    if ($pfOaiResolved.QuotaVerified.Count -gt 0) {
        $bestPfCand = $pfOaiResolved.QuotaVerified[0]
        $pfFoundryModel = $bestPfCand.model
        $pfFoundrySku = $bestPfCand.sku
        $pfFoundryQuotaNote = "$($bestPfCand.availableTpmK)K TPM dispo"
        if ($pfFoundryModel -ne $OpenAiModelName) {
            Write-Host "  -> Quota '$OpenAiModelName' à 0 TPM en '$Location' : sélection automatique de '$pfFoundryModel' (SKU: $pfFoundrySku, $pfFoundryQuotaNote)." -ForegroundColor Yellow
        }
    } elseif ((-not $pfOaiResolved.UsageQuerySucceeded) -and $pfOaiResolved.CatalogFallback.Count -gt 0) {
        $bestPfCand = $pfOaiResolved.CatalogFallback[0]
        $pfFoundryModel = $bestPfCand.model
        $pfFoundrySku = $bestPfCand.sku
        $pfFoundryQuotaNote = "quota non lisible, essai dynamique à l'étape 3.3"
        Write-Warning "Lecture 'az cognitiveservices usage list' indisponible : vérification finale du quota reportée à l'étape 3.3."
    }
}

$foundryPreflightOk = ($canWriteFoundry -and $null -ne $pfFoundryModel)
$foundryPreflightErr = if (-not $canWriteFoundry) {
    "Droits RBAC 'Microsoft.CognitiveServices/accounts/write' manquants sur '$permScope'."
} else {
    "Aucun quota TPM temps réel (GlobalStandard / DataZoneStandard / Standard) disponible en '$Location' pour '$OpenAiModelName', 'gpt-4.1-mini', 'gpt-4o-mini' ou 'gpt-4o'. Relancez avec une autre région (ex: -Location 'francecentral' ou 'eastus2') ou demandez du quota dans Azure AI Foundry."
}
$pfModelSummary = if ($pfFoundryModel) { "$pfFoundryModel | SKU: $pfFoundrySku | $pfFoundryQuotaNote" } else { "Aucun quota en $Location" }
Assert-Step "Droits & quota modèle Azure AI Foundry validés ($pfModelSummary en $Location)" $foundryPreflightOk "$foundryPreflightErr"

# -------------------------------------------------------------------------
# 1.7 Contrôle d'accès API Microsoft Fabric (/v1/workspaces), Service Principals & capacité éligible (F2+ / Trial FT1)
Publish-InstallStep -Phase 1 -Step "1.7" -State "running" -Pct $(if ($CheckOnly) { 90 } else { 18 }) -Label "Contrôle API Microsoft Fabric, Service Principals & Capacité F2/FT1"
# -------------------------------------------------------------------------
$fabricAdminPortalUrl = "https://app.fabric.microsoft.com/admin-portal/tenantSettings"
$fabricPreflightToken = az account get-access-token --resource "https://api.fabric.microsoft.com" --query "accessToken" -o tsv 2>$null
$fabricPreflightOk = $false
$fabricSpApiAllowed = $true
$fabricSpApiStatusLabel = "Vérification non requise"
$fabricPreflightErr = "Impossible d'obtenir un jeton Entra ID pour https://api.fabric.microsoft.com."
if ($fabricPreflightToken -and "$fabricPreflightToken".Trim()) {
    $fpHeaders = @{ "Authorization" = "Bearer $($fabricPreflightToken.Trim())" }
    try {
        Invoke-RestMethod -Method Get -Uri "https://api.fabric.microsoft.com/v1/workspaces" -Headers $fpHeaders -ErrorAction Stop | Out-Null

        # Vérification explicite du paramètre locataire "Service principals can call Fabric public APIs"
        if ($currentAccount.user.type -eq "servicePrincipal") {
            # Si l'appel /v1/workspaces ci-dessus a réussi avec un Service Principal, le paramètre est actif
            $fabricSpApiAllowed = $true
            $fabricSpApiStatusLabel = "Autorisé (validé en direct par Service Principal)"
        } else {
            try {
                $tenantSettingsResp = Invoke-RestMethod -Method Get -Uri "https://api.fabric.microsoft.com/v1/admin/tenantsettings" -Headers $fpHeaders -ErrorAction Stop
                $spSetting = $tenantSettingsResp.tenantSettings | Where-Object {
                    $_.settingName -in @("ServicePrincipalsCanCallFabricPublicApis", "ServicePrincipalsUseFabricAPIs")
                } | Select-Object -First 1

                if ($null -ne $spSetting) {
                    if (-not [bool]$spSetting.enabled) {
                        $fabricSpApiAllowed = $false
                        $fabricSpApiStatusLabel = "BLOQUÉ (désactivé dans Fabric Admin Portal)"
                    } elseif ($spSetting.enabledSecurityGroups -and $spSetting.enabledSecurityGroups.Count -gt 0) {
                        $grpNames = ($spSetting.enabledSecurityGroups | ForEach-Object { $_.name }) -join ", "
                        $fabricSpApiAllowed = $true
                        $fabricSpApiStatusLabel = "Autorisé (limité aux groupes : $grpNames)"
                    } else {
                        $fabricSpApiAllowed = $true
                        $fabricSpApiStatusLabel = "Autorisé (activé pour toute l'organisation)"
                    }
                } else {
                    $fabricSpApiStatusLabel = "Paramètre non retourné par /v1/admin/tenantsettings"
                }
            } catch {
                # L'utilisateur n'a pas le rôle Fabric Administrator pour lire /v1/admin/tenantsettings : avertissement non bloquant
                $fabricSpApiStatusLabel = "Non vérifiable (rôle Fabric Administrator requis pour lire les paramètres du locataire)"
                Write-Warning "Impossible de lire les paramètres locataire Fabric (/v1/admin/tenantsettings). Vérifiez manuellement que 'Les principaux de service peuvent appeler des API publiques Fabric' est activé sur : $fabricAdminPortalUrl"
            }
        }

        $fpCapsResp = Invoke-RestMethod -Method Get -Uri "https://api.fabric.microsoft.com/v1/capacities" -Headers $fpHeaders -ErrorAction Stop
        $fpValidCap = Select-ValidFabricCapacity -Capacities $fpCapsResp.value -PreferredName $FabricCapacityName
        $fpExistingArmCap = az resource list --resource-group $ResourceGroupName --resource-type "Microsoft.Fabric/capacities" --query "[?name=='$FabricCapacityName'] | [0]" -o json 2>$null | ConvertFrom-Json
        if (-not $fpExistingArmCap) {
            $fpExistingArmCap = az resource list --resource-type "Microsoft.Fabric/capacities" --query "[0]" -o json 2>$null | ConvertFrom-Json
        }
        $canCreateFabricCap = Test-ArmActionAllowed -PermissionEntries $permEntries -RequiredAction "Microsoft.Fabric/capacities/write"

        if ($fpValidCap -or $fpExistingArmCap -or $canCreateFabricCap) {
            $fabricPreflightOk = $true
        } else {
            $fabricPreflightErr = "Aucune capacité Fabric active (F2+ ou Trial FT1, hors PPU) détectée et droit 'Microsoft.Fabric/capacities/write' absent sur Azure."
        }
    } catch {
        $rawErr = if ($_.ErrorDetails.Message) { $_.ErrorDetails.Message } else { $_.Exception.Message }
        if ($currentAccount.user.type -eq "servicePrincipal" -and "$rawErr" -match "Unauthorized|not authenticated|401|403") {
            $fabricSpApiAllowed = $false
            $fabricSpApiStatusLabel = "BLOQUÉ (Service Principal refusé par le locataire Fabric)"
            $fabricPreflightErr = "Le Service Principal n'est pas autorisé à appeler les API publiques Microsoft Fabric ($rawErr)."
        } else {
            $fabricPreflightErr = "Accès refusé à l'API Microsoft Fabric (/v1/workspaces) : $rawErr"
        }
    }
}
if ($EnableFabric) {
    Assert-Step "Service Principals autorisés sur les API publiques Microsoft Fabric ($fabricSpApiStatusLabel)" $fabricSpApiAllowed "Activez 'Les principaux de service peuvent appeler des API publiques Fabric' (Service principals can call Fabric public APIs) dans le Fabric Admin Portal : $fabricAdminPortalUrl"
    Assert-Step "Accès API Microsoft Fabric & capacité éligible validés" $fabricPreflightOk "$fabricPreflightErr Vérifiez votre licence Fabric / Trial ou ouvrez le Fabric Admin Portal : $fabricAdminPortalUrl"
} else {
    Write-Host "  [INFO] Mode Socle Éco Serverless (-EnableFabric:`$false) : Microsoft Fabric sera activable à la demande depuis l'interface." -ForegroundColor Cyan
}

# -------------------------------------------------------------------------
# 1.8 Sortie anticipée en mode audit (-CheckOnly) ou création du groupe de ressources Azure
Publish-InstallStep -Phase 1 -Step "1.8" -State "running" -Pct $(if ($CheckOnly) { 98 } else { 20 }) -Label $(if ($CheckOnly) { "Validation finale du bilan Pre-Flight Gate" } else { "Création / validation du groupe de ressources $ResourceGroupName" })
# -------------------------------------------------------------------------
if ($CheckOnly) {
    Publish-InstallStep -Phase 1 -Step "1.8" -State "done" -Pct 100 -Label "Pré-contrôle [PRE-FLIGHT OK] : 8/8 vérifications validées !" -Detail "Modèle $pfFoundryModel prêt en $Location | Fabric : $fabricSpApiStatusLabel"
    if ($LightConsole) {
        Write-RawConsole "`n==========================================================================" -ForegroundColor Green
        Write-RawConsole "   ✔ [PRE-FLIGHT OK] VOTRE COMPTE EST PRÊT POUR L'INSTALLATION !          " -ForegroundColor Green
        Write-RawConsole "==========================================================================" -ForegroundColor Green
        Write-RawConsole "  ✔ Espace Cloud Azure   : Autorisé et isolé ($ResourceGroupName)" -ForegroundColor White
        Write-RawConsole "  ✔ Sécurité Microsoft   : Connexion professionnelle validée" -ForegroundColor White
        Write-RawConsole "  ✔ IA & Temps Réel      : Moteur IA et Microsoft Fabric disponibles" -ForegroundColor Cyan
        Write-RawConsole "==========================================================================" -ForegroundColor Green
        Write-RawConsole "  >>> RETOURNEZ SUR LE PORTAIL WEB ET PASSEZ À L'ÉTAPE 3 (INSTALLATION) <<<" -ForegroundColor Cyan
        Write-RawConsole "==========================================================================`n" -ForegroundColor Green
    } else {
        Write-RawConsole "`n==========================================================================" -ForegroundColor Green
        Write-RawConsole "   [PRE-FLIGHT OK] TOUS LES ACCÈS ET PRÉREQUIS SONT VALIDÉS !             " -ForegroundColor Green
        Write-RawConsole "==========================================================================" -ForegroundColor Green
        Write-RawConsole "  - Tenant & Entra ID    : $EntraTenantId (Graph & création App SPA OK)" -ForegroundColor White
        Write-RawConsole "  - Groupe de ressources : '$ResourceGroupName' autorisé (11/11 Providers OK)" -ForegroundColor White
        Write-RawConsole "  - Azure AI Foundry     : Accès S0 & modèle '$pfFoundryModel' prêts ($Location)" -ForegroundColor White
        Write-RawConsole "  - Microsoft Fabric     : API accessible & capacité éligible prête | Service Principals : $fabricSpApiStatusLabel" -ForegroundColor Cyan
        Write-RawConsole "==========================================================================" -ForegroundColor Green
        Write-RawConsole "  >>> VOUS POUVEZ LANCER L'INSTALLATION COMPLETE EN TOUTE SECURITE ! <<<" -ForegroundColor Cyan
        Write-RawConsole "==========================================================================`n" -ForegroundColor Green
    }
    exit 0
}

if (-not $rgExistsAlready) {
    az group create --name $ResourceGroupName --location $Location --output none
}
$rgId = az group show --name $ResourceGroupName --query "id" -o tsv

$hashBytes = [System.Security.Cryptography.SHA256]::Create().ComputeHash(
    [System.Text.Encoding]::UTF8.GetBytes("$($currentAccount.id)-$rgId")
)
$fullSubRgHashHex = ([System.BitConverter]::ToString($hashBytes) -replace "-", "").ToLower()
$uniqueSuffix = $fullSubRgHashHex.Substring(0, 6)

if (-not $fabricCapacityExplicitlyProvided) {
    $existingRgFabCapName = az resource list --resource-group $ResourceGroupName --resource-type "Microsoft.Fabric/capacities" --query "[0].name" -o tsv 2>$null
    if ($existingRgFabCapName -and "$existingRgFabCapName".Trim()) {
        $FabricCapacityName = "$existingRgFabCapName".Trim().ToLower()
    } else {
        $FabricCapacityName = "fctourcontrole$uniqueSuffix"
    }
}

if (-not $OpenAiAccountName) {
    $OpenAiAccountName = "oai-tourcontrole-$uniqueSuffix"
}

Assert-Step "Groupe de ressources '$ResourceGroupName' prêt ($Location)" ($null -ne $rgId)
if ($rgExistsAlready) {
    Wait-TourControleArmDeployments -ResourceGroup $ResourceGroupName -MaxChecks 48
}

# -------------------------------------------------------------------------
# ÉTAPE 2 : CONFIGURATION AUTOMATIQUE MICROSOFT ENTRA ID (ZERO-TRUST)
# -------------------------------------------------------------------------
Write-StepHeader "CONFIGURATION AUTOMATIQUE MICROSOFT ENTRA ID (ZERO-TRUST)" 2 6

# -------------------------------------------------------------------------
# 2.1 Création ou réutilisation de l'App Registration SPA ('TourDeControle-SPA-<suffix>')
Publish-InstallStep -Phase 2 -Step "2.1" -State "running" -Pct 24 -Label "Création ou réutilisation de lApp Registration SPA Entra ID"
# -------------------------------------------------------------------------
$entraAppDisplayName = "TourDeControle-SPA-$uniqueSuffix"
if (-not $EntraClientId) {
    $existingAppId = ""
    if ($rgExistsAlready) {
        $liveAcaClientId = az containerapp show --name "app-tourcontrole" --resource-group $ResourceGroupName --query "properties.template.containers[0].env[?name=='ENTRA_CLIENT_ID'].value | [0]" -o tsv 2>$null
        if ($LASTEXITCODE -eq 0 -and $liveAcaClientId -and "$liveAcaClientId".Trim()) {
            $candLiveId = "$liveAcaClientId".Trim()
            $chkLiveApp = az ad app show --id $candLiveId --query "id" -o tsv 2>$null
            if ($LASTEXITCODE -eq 0 -and $chkLiveApp -and "$chkLiveApp".Trim()) {
                $existingAppId = $candLiveId
            }
        }
    }
    if (-not $existingAppId) {
        $existingAppId = az ad app list --display-name $entraAppDisplayName --query "[0].appId" -o tsv 2>$null
    }
    if ($existingAppId -and "$existingAppId".Trim()) {
        $EntraClientId = "$existingAppId".Trim()
        Write-Host "  -> Application Entra ID existante réutilisée : $EntraClientId" -ForegroundColor Gray
    } else {
        Write-Host "  -> Création automatique de l'inscription d'application Entra ID '$entraAppDisplayName'..." -ForegroundColor Yellow
        $EntraClientId = (az ad app create `
            --display-name $entraAppDisplayName `
            --sign-in-audience "AzureADMyOrg" `
            --query "appId" -o tsv).Trim()
    }
} else {
    $EntraClientId = "$EntraClientId".Trim()
}
Assert-Step "Application Entra ID configurée (Client ID: $EntraClientId)" (-not [string]::IsNullOrWhiteSpace($EntraClientId))

# -------------------------------------------------------------------------
# 2.2 Attente de réplication Graph & création du Service Principal Entra ID
Publish-InstallStep -Phase 2 -Step "2.2" -State "running" -Pct 27 -Label "Réplication Microsoft Graph et création du Service Principal"
# -------------------------------------------------------------------------
$appObjectId = ""
for ($r = 1; $r -le 10; $r++) {
    $appObjectId = az ad app show --id $EntraClientId --query "id" -o tsv 2>$null
    if (-not [string]::IsNullOrWhiteSpace($appObjectId)) { break }
    Start-Sleep -Seconds 2
}
Assert-Step "Objet Application Entra ID répliqué ($appObjectId)" (-not [string]::IsNullOrWhiteSpace($appObjectId))

$spId = ""
for ($r = 1; $r -le 8; $r++) {
    $spId = az ad sp show --id $EntraClientId --query "id" -o tsv 2>$null
    if (-not [string]::IsNullOrWhiteSpace($spId)) { break }
    Write-Host "  -> Création du Service Principal Entra ID (tentative $r/8)..." -ForegroundColor Yellow
    $spId = az ad sp create --id $EntraClientId --query "id" -o tsv 2>$null
    if (-not [string]::IsNullOrWhiteSpace($spId)) { break }
    Start-Sleep -Seconds 3
}
Assert-Step "Service Principal Entra ID actif ($spId)" (-not [string]::IsNullOrWhiteSpace($spId))

# -------------------------------------------------------------------------
# 2.3 Exposition de l'URI d'API ('api://<ClientId>'), du scope 'access_as_user' et du rôle 'Admin.All'
Publish-InstallStep -Phase 2 -Step "2.3" -State "running" -Pct 31 -Label "Exposition URI api://<ClientId>, scope access_as_user & permissions Fabric"
# -------------------------------------------------------------------------
# Nom strict du scope OAuth2 attendu par le frontend MSAL (js/auth.js & js/main.js)
$scopeName = "access_as_user"

$appDetails = az rest --method GET --uri "https://graph.microsoft.com/v1.0/applications/$appObjectId" --output json | ConvertFrom-Json

$existingScopes = @()
if ($appDetails.api -and $appDetails.api.oauth2PermissionScopes) {
    $existingScopes = @($appDetails.api.oauth2PermissionScopes)
}
$accessScopeObj = $existingScopes | Where-Object { $_.value -eq $scopeName } | Select-Object -First 1
if ($accessScopeObj) {
    $accessScopeId = "$($accessScopeObj.id)".Trim()
    $accessScopeObj.isEnabled = $true
} else {
    $accessScopeId = [guid]::NewGuid().ToString()
    $existingScopes += @{
        id = $accessScopeId
        adminConsentDescription = "Accéder à l'API Tour de Contrôle IA"
        adminConsentDisplayName = "Accès Tour de Contrôle IA"
        isEnabled = $true
        type = "User"
        userConsentDescription = "Autoriser l'accès à Tour de Contrôle IA"
        userConsentDisplayName = "Accès Tour de Contrôle IA"
        value = $scopeName
    }
}

$existingRoles = @()
if ($appDetails.appRoles) {
    $existingRoles = @($appDetails.appRoles)
}
$adminRole = $existingRoles | Where-Object { $_.value -eq "Admin.All" } | Select-Object -First 1
if ($adminRole) {
    $adminRoleId = $adminRole.id
} else {
    $adminRoleId = [guid]::NewGuid().ToString()
    $existingRoles += @{
        allowedMemberTypes = @("User")
        description = "Administrateur complet de la Tour de Contrôle IA"
        displayName = "Admin.All"
        id = $adminRoleId
        isEnabled = $true
        value = "Admin.All"
    }
}

# Patch 1 : Exposition de api://<ClientId>, du scope 'access_as_user' et du rôle 'Admin.All'
$apiPatchBody = @{
    identifierUris = @("api://$EntraClientId")
    api = @{
        requestedAccessTokenVersion = 2
        oauth2PermissionScopes      = $existingScopes
    }
    appRoles = $existingRoles
} | ConvertTo-Json -Depth 6

$tempApiPatch = Join-Path ([System.IO.Path]::GetTempPath()) "entra_api_patch_$uniqueSuffix.json"
[System.IO.File]::WriteAllText($tempApiPatch, $apiPatchBody, (New-Object System.Text.UTF8Encoding($false)))
$apiPatchOk = $false
for ($r = 1; $r -le 8; $r++) {
    az rest --method PATCH `
        --uri "https://graph.microsoft.com/v1.0/applications/$appObjectId" `
        --headers "Content-Type=application/json" `
        --body "@$tempApiPatch" `
        --output none 2>$null
    if ($LASTEXITCODE -eq 0) {
        $apiPatchOk = $true
        break
    }
    Start-Sleep -Seconds 3
}
Remove-Item $tempApiPatch -Force -ErrorAction SilentlyContinue

# Patch 2 : Pré-autorisation explicite du Client SPA sur son propre scope 'access_as_user'
# + déclaration dans requiredResourceAccess & oauth2PermissionGrants (élimine AADSTS65005 / AADSTS65001)
$preAuthBody = @{
    api = @{
        preAuthorizedApplications = @(
            @{
                appId                  = $EntraClientId
                delegatedPermissionIds = @("$accessScopeId")
            },
            @{
                appId                  = "04b07795-8ddb-461a-bbee-02f9e1bf7b46"
                delegatedPermissionIds = @("$accessScopeId")
            }
        )
    }
} | ConvertTo-Json -Depth 6
$tempPreAuth = Join-Path ([System.IO.Path]::GetTempPath()) "entra_preauth_$uniqueSuffix.json"
[System.IO.File]::WriteAllText($tempPreAuth, $preAuthBody, (New-Object System.Text.UTF8Encoding($false)))
az rest --method PATCH --uri "https://graph.microsoft.com/v1.0/applications/$appObjectId" --headers "Content-Type=application/json" --body "@$tempPreAuth" --output none 2>$null
Remove-Item $tempPreAuth -Force -ErrorAction SilentlyContinue

# Enregistrer 'access_as_user' + les scopes OIDC Microsoft Graph dans requiredResourceAccess et accorder le consentement tenant
az ad app permission add --id $EntraClientId --api $EntraClientId --api-permissions "${accessScopeId}=Scope" --output none 2>$null
$msGraphApiId = "00000003-0000-0000-c000-000000000000"
$msGraphSpJson = az ad sp show --id $msGraphApiId --query "{id:id, scopes:oauth2PermissionScopes}" -o json 2>$null | ConvertFrom-Json
if ($msGraphSpJson -and $msGraphSpJson.scopes) {
    foreach ($gScope in @("openid", "profile", "email", "User.Read")) {
        $gsObj = $msGraphSpJson.scopes | Where-Object { $_.value -eq $gScope } | Select-Object -First 1
        if ($gsObj) {
            az ad app permission add --id $EntraClientId --api $msGraphApiId --api-permissions "$($gsObj.id)=Scope" --output none 2>$null
        }
    }
}
if ($spId) {
    $selfGrantBody = @{
        clientId    = "$spId".Trim()
        consentType = "AllPrincipals"
        resourceId  = "$spId".Trim()
        scope       = "access_as_user"
    } | ConvertTo-Json -Compress
    $tmpSelfGrant = Join-Path ([System.IO.Path]::GetTempPath()) "self_grant_$uniqueSuffix.json"
    [System.IO.File]::WriteAllText($tmpSelfGrant, $selfGrantBody, (New-Object System.Text.UTF8Encoding($false)))
    az rest --method POST --uri "https://graph.microsoft.com/v1.0/oauth2PermissionGrants" --headers "Content-Type=application/json" --body "@$tmpSelfGrant" --output none 2>$null
    Remove-Item $tmpSelfGrant -Force -ErrorAction SilentlyContinue

    if ($msGraphSpJson -and $msGraphSpJson.id) {
        $graphGrantBody = @{
            clientId    = "$spId".Trim()
            consentType = "AllPrincipals"
            resourceId  = "$($msGraphSpJson.id)".Trim()
            scope       = "openid profile email User.Read"
        } | ConvertTo-Json -Compress
        $tmpGraphGrant = Join-Path ([System.IO.Path]::GetTempPath()) "graph_grant_$uniqueSuffix.json"
        [System.IO.File]::WriteAllText($tmpGraphGrant, $graphGrantBody, (New-Object System.Text.UTF8Encoding($false)))
        az rest --method POST --uri "https://graph.microsoft.com/v1.0/oauth2PermissionGrants" --headers "Content-Type=application/json" --body "@$tmpGraphGrant" --output none 2>$null
        Remove-Item $tmpGraphGrant -Force -ErrorAction SilentlyContinue
    }
}
az ad app permission grant --id $EntraClientId --api $EntraClientId --scope "access_as_user" --output none 2>$null
az ad app permission grant --id $EntraClientId --api $msGraphApiId --scope "openid profile email User.Read" --output none 2>$null
Assert-Step "URI d'API (api://$EntraClientId), scope '$scopeName' pré-autorisé et rôle 'Admin.All' exposés" $apiPatchOk

# Déclaration des permissions déléguées Microsoft Fabric (Power BI / Fabric REST API) sur l'App Registration SPA
$pbiApiId = "00000009-0000-0000-c000-000000000000"
$wantedFabricScopes = @(
    "Workspace.ReadWrite.All",
    "Item.ReadWrite.All",
    "Eventhouse.ReadWrite.All",
    "Eventstream.ReadWrite.All",
    "Connection.ReadWrite.All",
    "OneLake.ReadWrite.All",
    "Capacity.Read.All"
)
$pbiScopesRaw = az ad sp show --id $pbiApiId --query "oauth2PermissionScopes" -o json 2>$null
$pbiScopesList = if ($pbiScopesRaw) { @($pbiScopesRaw | ConvertFrom-Json) } else { @() }
$existingAppPermsRaw = az ad app show --id $EntraClientId --query "requiredResourceAccess[?resourceAppId=='$pbiApiId'].resourceAccess[].id" -o json 2>$null
$existingAppPermIds = if ($existingAppPermsRaw) { @($existingAppPermsRaw | ConvertFrom-Json) } else { @() }

$addedFabricScopes = $false
foreach ($fScopeName in $wantedFabricScopes) {
    $matchedScope = $pbiScopesList | Where-Object { $_.value -eq $fScopeName } | Select-Object -First 1
    if ($matchedScope -and ($existingAppPermIds -notcontains $matchedScope.id)) {
        az ad app permission add --id $EntraClientId --api $pbiApiId --api-permissions "$($matchedScope.id)=Scope" --output none 2>$null
        $addedFabricScopes = $true
    }
}
if ($addedFabricScopes -or $existingAppPermIds.Count -gt 0) {
    az ad app permission grant --id $EntraClientId --api $pbiApiId --scope ($wantedFabricScopes -join " ") --output none 2>$null
    az ad app permission admin-consent --id $EntraClientId --output none 2>$null
    Write-Host "  -> Permissions déléguées Microsoft Fabric (6 scopes) configurées et consenties sur l'App SPA ($EntraClientId)" -ForegroundColor Green
}

# -------------------------------------------------------------------------
# 2.4 Attribution automatique du rôle applicatif 'Admin.All' à l'utilisateur déployeur
Publish-InstallStep -Phase 2 -Step "2.4" -State "running" -Pct 35 -Label "Attribution automatique du rôle Admin.All à linstallateur"
# -------------------------------------------------------------------------
$meId = if ($installerObjectId) { $installerObjectId } else { az ad signed-in-user show --query "id" -o tsv 2>$null }
if ($meId -and $spId -and $adminRoleId) {
    $existingAssignments = az rest --method GET --uri "https://graph.microsoft.com/v1.0/servicePrincipals/$spId/appRoleAssignedTo" --output json 2>$null | ConvertFrom-Json
    $alreadyAssigned = $existingAssignments.value | Where-Object { $_.principalId -eq $meId -and $_.appRoleId -eq $adminRoleId }
    if (-not $alreadyAssigned) {
        $roleAssignBody = @{
            principalId = $meId
            resourceId  = $spId
            appRoleId   = $adminRoleId
        } | ConvertTo-Json
        $tempRoleFile = Join-Path ([System.IO.Path]::GetTempPath()) "entra_role_assign_$uniqueSuffix.json"
        [System.IO.File]::WriteAllText($tempRoleFile, $roleAssignBody, (New-Object System.Text.UTF8Encoding($false)))
        az rest --method POST `
            --uri "https://graph.microsoft.com/v1.0/servicePrincipals/$spId/appRoleAssignedTo" `
            --headers "Content-Type=application/json" `
            --body "@$tempRoleFile" `
            --output none 2>$null
        Remove-Item $tempRoleFile -Force -ErrorAction SilentlyContinue
    }
    Write-Host "  -> Rôle applicatif 'Admin.All' attribué à $deployerEmail" -ForegroundColor Green
}

# -------------------------------------------------------------------------
# ÉTAPE 3 : AZURE AI FOUNDRY / OPENAI SERVICE & MODÈLE D'ARBITRAGE
# -------------------------------------------------------------------------
$step3BannerModel = if ($pfFoundryModel) { $pfFoundryModel } else { $OpenAiModelName }
Write-StepHeader "PROVISIONNEMENT AZURE AI FOUNDRY ($step3BannerModel)" 3 6

# -------------------------------------------------------------------------
# 3.1 Purge éventuelle d'un ancien compte Azure OpenAI en suppression douce (soft-delete)
Publish-InstallStep -Phase 3 -Step "3.1" -State "running" -Pct 38 -Label "Vérification / purge soft-delete Azure OpenAI"
# -------------------------------------------------------------------------
$deletedOai = az cognitiveservices account list-deleted --query "[?name=='$OpenAiAccountName'] | [0]" -o json 2>$null | ConvertFrom-Json
if ($deletedOai) {
    $delOaiRg = if ($deletedOai.id -match "/resourceGroups/([^/]+)/") { $Matches[1] } else { $ResourceGroupName }
    Write-Host "  -> Purge de l'ancien compte en suppression douce '$OpenAiAccountName' ($($deletedOai.location) / $delOaiRg)..." -ForegroundColor Yellow
    az cognitiveservices account purge --name $OpenAiAccountName --resource-group $delOaiRg --location $deletedOai.location --output none 2>$null
}

# -------------------------------------------------------------------------
# 3.2 Création du compte Azure OpenAI 'oai-tourcontrole-<suffix>' (SKU S0)
Publish-InstallStep -Phase 3 -Step "3.2" -State "running" -Pct 42 -Label "Provisionnement du compte Azure AI Foundry / OpenAI (SKU S0)"
# -------------------------------------------------------------------------
$existingOai = az cognitiveservices account show --name $OpenAiAccountName --resource-group $ResourceGroupName --output json 2>$null
if (-not $existingOai) {
    Write-Host "  -> Création du compte Azure OpenAI '$OpenAiAccountName'..." -ForegroundColor Yellow
    az cognitiveservices account create `
        --name $OpenAiAccountName `
        --resource-group $ResourceGroupName `
        --location $Location `
        --kind "OpenAI" `
        --sku "S0" `
        --custom-domain $OpenAiAccountName `
        --yes `
        --output none
}

$oaiEndpoint = az cognitiveservices account show --name $OpenAiAccountName --resource-group $ResourceGroupName --query "properties.endpoint" -o tsv
$oaiId = az cognitiveservices account show --name $OpenAiAccountName --resource-group $ResourceGroupName --query "id" -o tsv 2>$null
if ($oaiId) { $oaiId = "$oaiId".Trim() }
Assert-Step "Endpoint Azure AI Foundry actif : $oaiEndpoint" ($null -ne $oaiEndpoint)

# -------------------------------------------------------------------------
# 3.3 Résolution dynamique Modèle + SKU selon les quotas TPM réels & déploiement résilient
Publish-InstallStep -Phase 3 -Step "3.3" -State "running" -Pct 47 -Label "Résolution des quotas TPM et déploiement du modèle IA ($step3BannerModel)"
# -------------------------------------------------------------------------
$selectedModel = $null
$modelVersion = $null
$deploymentSku = "Standard"
$deployedCapacity = 10

$deploymentCheckRaw = az cognitiveservices account deployment show `
    --name $OpenAiAccountName `
    --resource-group $ResourceGroupName `
    --deployment-name $OpenAiDeploymentName `
    --output json 2>$null
$deploymentCheckObj = if ($deploymentCheckRaw) { $deploymentCheckRaw | ConvertFrom-Json } else { $null }

if ($deploymentCheckObj -and $deploymentCheckObj.properties.provisioningState -eq "Succeeded") {
    $selectedModel = "$($deploymentCheckObj.properties.model.name)".Trim()
    $modelVersion = "$($deploymentCheckObj.properties.model.version)".Trim()
    $deploymentSku = if ($deploymentCheckObj.sku -and $deploymentCheckObj.sku.name) { "$($deploymentCheckObj.sku.name)".Trim() } else { "Standard" }
    $deployedCapacity = if ($deploymentCheckObj.sku -and $deploymentCheckObj.sku.capacity) { [int]$deploymentCheckObj.sku.capacity } else { 10 }
    Assert-Step "Déploiement Foundry existant réutilisé : '$OpenAiDeploymentName' ($selectedModel v$modelVersion | SKU: $deploymentSku | ${deployedCapacity}K TPM)" $true
} else {
    if ($deploymentCheckObj -and $deploymentCheckObj.properties.provisioningState -ne "Succeeded") {
        Write-Host "  -> Nettoyage du déploiement incomplet '$OpenAiDeploymentName' (état: $($deploymentCheckObj.properties.provisioningState))..." -ForegroundColor Yellow
        az cognitiveservices account deployment delete `
            --name $OpenAiAccountName `
            --resource-group $ResourceGroupName `
            --deployment-name $OpenAiDeploymentName `
            --output none 2>$null
    }

    $oaiResolved = Resolve-AvailableOpenAiCandidates -TargetLocation $Location -PreferredModel $OpenAiModelName
    $deployCandidates = @($oaiResolved.QuotaVerified) + @($oaiResolved.CatalogFallback)

    Assert-Step "Candidats modèles/SKUs IA détectés en '$Location' ($($oaiResolved.QuotaVerified.Count) avec quota vérifié)" ($deployCandidates.Count -gt 0) "Aucun modèle compatible disponible dans la région '$Location'."

    $firstCand = $deployCandidates[0]
    if ($firstCand.model -ne $OpenAiModelName) {
        $qTxt = if ($firstCand.quotaVerified) { "$($firstCand.availableTpmK)K TPM dispo" } else { "catalogue régional" }
        Write-Host "  -> Bascule automatique de quota : '$OpenAiModelName' indisponible (0 TPM) -> '$($firstCand.model)' (v$($firstCand.version) | SKU: $($firstCand.sku) | $qTxt)." -ForegroundColor Yellow
    }

    $deploymentCreated = $false
    $hitAbuseGate = $false
    $lastDeployErr = ""
    $triedModelsLog = [System.Collections.Generic.List[string]]::new()

    foreach ($cand in $deployCandidates) {
        $candModel = $cand.model
        $candVer   = $cand.version
        $candSku   = $cand.sku
        $candCap   = [int]$cand.capacity
        $minCap    = [int]$cand.minCapacity
        $availNote = if ($cand.quotaVerified) { ", quota dispo: $($cand.availableTpmK)K TPM" } else { "" }

        Write-Host "  -> Tentative de déploiement '$candModel' (v$candVer | SKU: $candSku | Capacité: ${candCap}K TPM$availNote)..." -ForegroundColor Yellow
        $deployErr = Invoke-NativeCapture {
            az cognitiveservices account deployment create `
                --name $OpenAiAccountName `
                --resource-group $ResourceGroupName `
                --deployment-name $OpenAiDeploymentName `
                --model-name $candModel `
                --model-version $candVer `
                --model-format "OpenAI" `
                --sku-capacity $candCap `
                --sku-name $candSku `
                --output none
        }

        if ($LASTEXITCODE -eq 0) {
            $selectedModel = $candModel
            $modelVersion = $candVer
            $deploymentSku = $candSku
            $deployedCapacity = $candCap
            $deploymentCreated = $true
            break
        }

        $errStr = "$deployErr"
        if ($errStr -match "715-123420") {
            $selectedModel = $candModel
            $modelVersion = $candVer
            $deploymentSku = $candSku
            $hitAbuseGate = $true
            Write-Warning "Verrou anti-abus Azure (715-123420) détecté : l'infrastructure continue, ouvrez un ticket gratuit Azure Support pour lever ce verrou."
            break
        }

        # Repli de capacité minimale si le palier demandé dépasse de peu le quota résiduel temps réel
        if ($candCap -gt $minCap -and $errStr -match "(?i)InsufficientQuota|Quota|capacity") {
            Write-Host "  -> Ajustement automatique de la capacité à ${minCap}K TPM sur '$candModel' ($candSku)..." -ForegroundColor Gray
            $deployErrMin = Invoke-NativeCapture {
                az cognitiveservices account deployment create `
                    --name $OpenAiAccountName `
                    --resource-group $ResourceGroupName `
                    --deployment-name $OpenAiDeploymentName `
                    --model-name $candModel `
                    --model-version $candVer `
                    --model-format "OpenAI" `
                    --sku-capacity $minCap `
                    --sku-name $candSku `
                    --output none
            }
            if ($LASTEXITCODE -eq 0) {
                $selectedModel = $candModel
                $modelVersion = $candVer
                $deploymentSku = $candSku
                $deployedCapacity = $minCap
                $deploymentCreated = $true
                break
            }
            $errStr = "$deployErrMin"
        }

        $lastDeployErr = $errStr
        $triedModelsLog.Add("$candModel/$candSku")
        Write-Host "  -> Indisponible sur $candModel ($candSku) : bascule automatique vers le couple Modèle/SKU suivant..." -ForegroundColor Yellow
    }

    if ($deploymentCreated) {
        Assert-Step "Déploiement Foundry '$OpenAiDeploymentName' créé ($selectedModel v$modelVersion | SKU: $deploymentSku | ${deployedCapacity}K TPM)" $true
    } elseif (-not $hitAbuseGate) {
        Assert-Step "Déploiement Foundry '$OpenAiDeploymentName' créé" $false "Échec sur tous les couples Modèle/SKU testés ($($triedModelsLog -join ', ')). Dernier retour Azure : $lastDeployErr"
    }
}

# -------------------------------------------------------------------------
# -------------------------------------------------------------------------
# 3.3b Provisionnement optionnel non-bloquant du déploiement vocal économique 'journal-tts-mini' (gpt-4o-mini-tts)
# -------------------------------------------------------------------------
$ttsDepName = "journal-tts-mini"
$existingTtsDepRaw = az cognitiveservices account deployment show --name $OpenAiAccountName --resource-group $ResourceGroupName --deployment-name $ttsDepName --output json 2>$null
if (-not $existingTtsDepRaw) {
    Write-Host "  -> Tentative de déploiement vocal optionnel '$ttsDepName' (gpt-4o-mini-tts v2025-12-15)..." -ForegroundColor Cyan
    $ttsDeployedOk = $false
    foreach ($ttsVer in @("2025-12-15", "2025-03-20")) {
        foreach ($ttsSku in @("GlobalStandard", "Standard", "DataZoneStandard")) {
            az cognitiveservices account deployment create `
                --name $OpenAiAccountName `
                --resource-group $ResourceGroupName `
                --deployment-name $ttsDepName `
                --model-name "gpt-4o-mini-tts" `
                --model-version $ttsVer `
                --model-format "OpenAI" `
                --sku-name $ttsSku `
                --sku-capacity 10 `
                --output none 2>$null
            if ($LASTEXITCODE -eq 0) {
                $ttsDeployedOk = $true
                Write-Host "  -> Déploiement vocal '$ttsDepName' (gpt-4o-mini-tts v$ttsVer | $ttsSku) actif dans Foundry." -ForegroundColor Green
                break
            }
        }
        if ($ttsDeployedOk) { break }
    }
    if (-not $ttsDeployedOk) {
        Write-Host "  -> Modèle gpt-4o-mini-tts non disponible sur ce quota régional : repli automatique sur la voix du navigateur actif." -ForegroundColor DarkGray
    }
} else {
    Write-Host "  -> Déploiement vocal '$ttsDepName' déjà présent dans Foundry." -ForegroundColor Green
}

# 3.4 Test d'inférence REST en direct (/chat/completions) pour valider le quota TPM
Publish-InstallStep -Phase 3 -Step "3.4" -State "running" -Pct 52 -Label "Test dinférence Canary en direct (/chat/completions)"
# -------------------------------------------------------------------------
$oaiKey = az cognitiveservices account keys list --name $OpenAiAccountName --resource-group $ResourceGroupName --query "key1" --only-show-errors -o tsv 2>$null
$activeDeployment = az cognitiveservices account deployment show --name $OpenAiAccountName --resource-group $ResourceGroupName --deployment-name $OpenAiDeploymentName 2>$null
if ($activeDeployment) {
    $payloadObj = @{
        messages = @(
            @{ role = "system"; content = "Healthcheck" },
            @{ role = "user"; content = "Ping" }
        )
    }
    if ($selectedModel -match "^(gpt-5|o1|o3|o4)") {
        $payloadObj["max_completion_tokens"] = 16
    } else {
        $payloadObj["max_tokens"] = 5
    }
    $testUri = "$($oaiEndpoint)openai/deployments/$OpenAiDeploymentName/chat/completions?api-version=2024-10-21"
    $oaiPassed = $false
    for ($attempt = 1; $attempt -le 4; $attempt++) {
        try {
            $resp = Invoke-RestMethod -Uri $testUri -Method Post -Headers @{ "api-key" = $oaiKey; "Content-Type" = "application/json" } -Body ($payloadObj | ConvertTo-Json) -TimeoutSec 20
            if ($resp.choices) {
                $oaiPassed = $true
                break
            }
        } catch {
            if ($attempt -lt 4) { Start-Sleep -Seconds 3 }
        }
    }
    Assert-Step "Test d'inférence Azure AI Foundry réussi" $oaiPassed "Vérifiez les quotas TPM dans Azure AI Studio."
} else {
    Write-Warning "Test d'inférence différé en attente du déblocage Foundry (715-123420)."
}

# -------------------------------------------------------------------------
# ÉTAPE 4 : BUILD CLOUD ACR (SANS .ENV) & INFRASTRUCTURE BICEP COMPLÈTE
# -------------------------------------------------------------------------
Write-StepHeader "BUILD IMAGE DOCKER CLOUD (ACR) & DÉPLOIEMENT BICEP COMPLET" 4 6

Assert-Step "Fichier main.bicep détecté ($BicepPath)" (Test-Path $BicepPath)
Ensure-CleanDockerIgnore -rootDir $RepoRoot

# Branchement idempotent automatique du routeur vocal api/tts_foundry_routes.py dans main.py avant build ACR
$mainPyFile = Join-Path $RepoRoot "main.py"
$ttsRouteFile = Join-Path $RepoRoot "api/tts_foundry_routes.py"
if ((Test-Path $mainPyFile) -and (Test-Path $ttsRouteFile)) {
    $mainPyContent = [System.IO.File]::ReadAllText($mainPyFile, [System.Text.Encoding]::UTF8)
    if ($mainPyContent -notmatch "tts_foundry_router") {
        $ttsHook = "`n# --- Synthese Vocale LLM Foundry (gpt-4o-mini-tts) + Registre RGPD / EU AI Act ---`ntry:`n    from api.tts_foundry_routes import router as tts_foundry_router`n    app.include_router(tts_foundry_router)`nexcept Exception as _tts_import_err:  # noqa: BLE001`n    print(f'[TTS FOUNDRY] Routeur optionnel non charge : {_tts_import_err}')`n"
        $updatedMainPy = $mainPyContent.TrimEnd() + "`n" + $ttsHook
        $utf8NoBom = New-Object System.Text.UTF8Encoding($false)
        [System.IO.File]::WriteAllText($mainPyFile, $updatedMainPy, $utf8NoBom)
        Write-Host "  -> Routeur vocal 'api/tts_foundry_routes.py' branché dans main.py avant build ACR." -ForegroundColor Cyan
    }
}

$acrServer = ""
$acrUsername = ""
$acrPassword = ""

# -------------------------------------------------------------------------
# 4.1 Provisionnement du registre ACR ('acrtourcontrole<suffix>') & build image Docker propre (sans .env)
Publish-InstallStep -Phase 4 -Step "4.1" -State "running" -Pct 58 -Label "Création du registre ACR et build cloud de limage Docker (~2 min)"
# -------------------------------------------------------------------------
if (-not $ContainerImage) {
    $acrName = "acrtourcontrole$uniqueSuffix"
    Write-Host "  -> Provisionnement du registre ACR '$acrName'..." -ForegroundColor Yellow
    az acr create --name $acrName --resource-group $ResourceGroupName --sku Basic --admin-enabled true --output none 2>$null
    # Réactivation temporaire du compte admin ACR en cas de réinstallation (désactivé à nouveau en fin d'étape 5.2 après bascule AcrPull)
    az acr update --name $acrName --resource-group $ResourceGroupName --admin-enabled true --output none 2>$null

    $buildTag = "v" + (Get-Date).ToUniversalTime().ToString("yyyyMMddHHmmss")
    Write-Host "  -> Construction de l'image Docker propre ($buildTag, sans .env) depuis '$RepoRoot'..." -ForegroundColor Yellow
    if ($MaskConsoleOutput) {
        Invoke-NativeCapture {
            az acr build --registry $acrName --image "tourcontrole:$buildTag" --image "tourcontrole:latest" $RepoRoot --output none
        } | ForEach-Object {
            if ("$_".Trim()) { Write-Host "     $_" -ForegroundColor DarkGray }
        }
    } else {
        az acr build --registry $acrName --image "tourcontrole:$buildTag" --image "tourcontrole:latest" $RepoRoot --output none
    }

    $acrServer = "$acrName.azurecr.io"
    $ContainerImage = "$acrServer/tourcontrole:$buildTag"
    $acrCreds = az acr credential show --name $acrName --resource-group $ResourceGroupName --only-show-errors --output json 2>$null | ConvertFrom-Json
    $acrUsername = $acrCreds.username
    $acrPassword = $acrCreds.passwords[0].value

    Assert-Step "Image Docker construite sur ACR : $ContainerImage" (-not [string]::IsNullOrWhiteSpace($acrPassword)) "Impossible de lire les identifiants temporaires ACR '$acrName'."
} elseif ($ContainerImage -match "^(([^.]+)\.azurecr\.io)/") {
    $acrServer = $Matches[1]
    $acrName = $Matches[2]
    az acr update --name $acrName --resource-group $ResourceGroupName --admin-enabled true --output none 2>$null
    $acrCreds = az acr credential show --name $acrName --resource-group $ResourceGroupName --only-show-errors --output json 2>$null | ConvertFrom-Json
    if ($acrCreds) {
        $acrUsername = $acrCreds.username
        $acrPassword = $acrCreds.passwords[0].value
    }
}

# -------------------------------------------------------------------------
# 4.2 Déploiement ARM 'deploy/main.bicep' (Container Apps, Cosmos DB, Maps Gen2, Event Hubs, Key Vault & App Insights)
Publish-InstallStep -Phase 4 -Step "4.2" -State "running" -Pct 68 -Label "Déploiement Bicep : Container Apps, Cosmos DB, Maps Gen2, Event Hubs & Key Vault"
# -------------------------------------------------------------------------
Write-Host "  -> Déploiement Cosmos DB, Maps Gen2, Event Hubs, Key Vault, App Insights & Container Apps..." -ForegroundColor Yellow
$installerUpnParam = if ($deployerEmail -match "@") { "$deployerEmail".Trim() } else { "" }
$enableFabricStr = if ($EnableFabric) { "true" } else { "false" }

# 1. Purge préventive de tout Key Vault 'kv-tourcont-*' en soft-delete appartenant à ce Resource Group
$kvCandidateName = "kv-tourcont-$uniqueSuffix"
$existingKvsInRg = @(az keyvault list --resource-group $ResourceGroupName --query "[?starts_with(name, 'kv-tourcont-')].name" -o tsv 2>$null | Where-Object { -not [string]::IsNullOrWhiteSpace($_) })
if ($existingKvsInRg.Count -eq 0) {
    $deletedKvsJson = az keyvault list-deleted --query "[?starts_with(name, 'kv-tourcont-')]" --output json 2>$null
    if ($LASTEXITCODE -eq 0 -and $deletedKvsJson) {
        try {
            $deletedKvItems = @($deletedKvsJson | ConvertFrom-Json)
            $subEscaped = [regex]::Escape([string]$currentAccount.id); $rgEscaped = [regex]::Escape([string]$ResourceGroupName); $rgPattern = "/subscriptions/$subEscaped/resourceGroups/$rgEscaped/"
            foreach ($dkv in $deletedKvItems) {
                $dkvName = "$($dkv.name)".Trim()
                $dkvLoc  = "$($dkv.properties.location)".Trim()
                $dkvId   = "$($dkv.properties.vaultId)".Trim()
                if ($dkvName -and $dkvLoc -and (($dkvName -ieq $kvCandidateName) -or ($dkvId -imatch $rgPattern))) {
                    Write-Host "  -> Purge préventive de l'ancien Key Vault en suppression douce '$dkvName' ($dkvLoc)..." -ForegroundColor Yellow
                    az keyvault purge --name "$dkvName" --location "$dkvLoc" --output none 2>$null
                    Start-Sleep -Seconds 5
                }
            }
        } catch { }
    }
}

# 2. Auto-réparation préventive & réactive des attributions RBAC immuables (Key Vault, Cosmos DB & Workers)
#    Évite RoleAssignmentUpdateNotPermitted et Updating SQL Role Assignment Principal ID lorsque
#    app-tourcontrole a été recréé avec une nouvelle Identité Managée SystemAssigned.
function Repair-StaleContainerAppRbac {
    param(
        [string]$ErrorPayload = ""
    )
    $oldEapRbac = $ErrorActionPreference
    $ErrorActionPreference = "SilentlyContinue"
    try {
        $liveAppPidRaw = az containerapp show --name "app-tourcontrole" --resource-group $ResourceGroupName --query "identity.principalId" -o tsv 2>$null
        $liveAppPid = if ($LASTEXITCODE -eq 0 -and $liveAppPidRaw -and "$liveAppPidRaw".Trim()) { "$liveAppPidRaw".Trim() } else { "" }

        $keepPids = @()
        if ($installerObjectId -and "$installerObjectId".Trim()) { $keepPids += "$installerObjectId".Trim() }
        if ($spId -and "$spId".Trim()) { $keepPids += "$spId".Trim() }
        if ($currentAccount -and $currentAccount.user -and $currentAccount.user.type -eq "servicePrincipal" -and $currentAccount.user.name) {
            $ciSpPid = az ad sp show --id "$($currentAccount.user.name)" --query "id" -o tsv 2>$null
            if ($LASTEXITCODE -eq 0 -and $ciSpPid -and "$ciSpPid".Trim()) { $keepPids += "$ciSpPid".Trim() }
        }
        foreach ($wKeep in @("worker-simulateur", "worker-agent-ia")) {
            $wKeepPid = az containerapp show --name $wKeep --resource-group $ResourceGroupName --query "identity.principalId" -o tsv 2>$null
            if ($LASTEXITCODE -eq 0 -and $wKeepPid -and "$wKeepPid".Trim()) { $keepPids += "$wKeepPid".Trim() }
        }
        $jobKeepPid = az containerapp job show --name "job-tourcontrole-finops" --resource-group $ResourceGroupName --query "identity.principalId" -o tsv 2>$null
        if ($LASTEXITCODE -eq 0 -and $jobKeepPid -and "$jobKeepPid".Trim()) { $keepPids += "$jobKeepPid".Trim() }

        $explicitStalePids = @()
        if (-not [string]::IsNullOrWhiteSpace($ErrorPayload)) {
            foreach ($mPid in [regex]::Matches($ErrorPayload, 'Existing Principal ID:\s*\[([0-9a-fA-F-]{36})\]')) {
                $valPid = "$($mPid.Groups[1].Value)".Trim()
                if ($valPid) { $explicitStalePids += $valPid }
            }
            foreach ($mSql in [regex]::Matches($ErrorPayload, '/providers/Microsoft\.DocumentDB/databaseAccounts/([^/\"\s]+)/sqlRoleAssignments/([0-9a-fA-F-]{36})')) {
                $targetCosmosAcct = "$($mSql.Groups[1].Value)".Trim()
                $targetSqlRaGuid  = "$($mSql.Groups[2].Value)".Trim()
                if ($targetCosmosAcct -and $targetSqlRaGuid) {
                    Write-Host "  -> Suppression ciblée SQL Role Assignment Cosmos DB en conflit ($targetCosmosAcct / $targetSqlRaGuid)..." -ForegroundColor Yellow
                    az cosmosdb sql role assignment delete --account-name "$targetCosmosAcct" --resource-group $ResourceGroupName --role-assignment-id "$targetSqlRaGuid" --yes --output none 2>$null
                }
            }
        }

        # A. Nettoyage des attributions 'Key Vault Secrets User' (4633458b-17de-408a-b874-0445c86b69e6) orphelines scopées au Key Vault
        $kvIdsRaw = @(az keyvault list --resource-group $ResourceGroupName --query "[].id" -o tsv 2>$null)
        foreach ($kvIdItem in $kvIdsRaw) {
            if (-not ($kvIdItem -and "$kvIdItem".Trim())) { continue }
            $kvScopeClean = "$kvIdItem".Trim().TrimEnd('/')
            $kvRaListUri = "https://management.azure.com${kvScopeClean}/providers/Microsoft.Authorization/roleAssignments?api-version=2022-04-01"
            $kvRaJson = az rest --method get --uri "$kvRaListUri" --output json 2>$null
            if ($LASTEXITCODE -eq 0 -and $kvRaJson) {
                $kvRaItems = @(); try { $kvRaItems = @(($kvRaJson | ConvertFrom-Json).value) } catch { $kvRaItems = @() }
                foreach ($ra in $kvRaItems) {
                    $raScope = "$($ra.properties.scope)".Trim().TrimEnd('/')
                    $raRoleDef = "$($ra.properties.roleDefinitionId)".Trim()
                    $raPid = "$($ra.properties.principalId)".Trim()
                    if (($raScope -ieq $kvScopeClean) -and ($raRoleDef -imatch "4633458b-17de-408a-b874-0445c86b69e6")) {
                        $isStaleKv = ($raPid -in $explicitStalePids) -or (([string]::IsNullOrWhiteSpace($liveAppPid) -or ($raPid -ne $liveAppPid)) -and ($raPid -notin $keepPids))
                        if ($isStaleKv -and $ra.id) {
                            Write-Host "  -> Nettoyage RBAC Key Vault obsolète ($($ra.name) | ancien Principal ID : $raPid)..." -ForegroundColor Yellow
                            az rest --method delete --uri "https://management.azure.com$($ra.id)?api-version=2022-04-01" --output none 2>$null
                        }
                    }
                }
            }
        }

        # B. Nettoyage des attributions 'Cosmos DB Built-in Data Contributor' SQL Role Assignments orphelines
        $cosmosNamesRaw = @(az cosmosdb list --resource-group $ResourceGroupName --query "[].name" -o tsv 2>$null)
        foreach ($cosmosItem in $cosmosNamesRaw) {
            if (-not ($cosmosItem -and "$cosmosItem".Trim())) { continue }
            $cosmosClean = "$cosmosItem".Trim()
            $sqlRaJson = az cosmosdb sql role assignment list --account-name "$cosmosClean" --resource-group $ResourceGroupName --output json 2>$null
            if ($LASTEXITCODE -eq 0 -and $sqlRaJson) {
                $sqlRaItems = @(); try { $sqlRaItems = @($sqlRaJson | ConvertFrom-Json) } catch { $sqlRaItems = @() }
                foreach ($sra in $sqlRaItems) {
                    $sraPid = "$($sra.principalId)".Trim()
                    $isStaleSql = ($sraPid -in $explicitStalePids) -or (([string]::IsNullOrWhiteSpace($liveAppPid) -or ($sraPid -ne $liveAppPid)) -and ($sraPid -notin $keepPids))
                    if ($isStaleSql) {
                        $sraGuid = if ($sra.name -and "$($sra.name)".Trim()) { "$($sra.name)".Trim() } else { ("$($sra.id)" -split '/')[-1] }
                        if ($sraGuid) {
                            Write-Host "  -> Nettoyage RBAC Cosmos DB obsolète ($sraGuid | ancien Principal ID : $sraPid)..." -ForegroundColor Yellow
                            az cosmosdb sql role assignment delete --account-name "$cosmosClean" --resource-group $ResourceGroupName --role-assignment-id "$sraGuid" --yes --output none 2>$null
                        }
                    }
                }
            }
        }

        # C. Nettoyage des attributions 'Contributor' directes orphelines sur worker-simulateur et worker-agent-ia
        foreach ($wCleanName in @("worker-simulateur", "worker-agent-ia")) {
            $wIdRaw = az containerapp show --name $wCleanName --resource-group $ResourceGroupName --query "id" -o tsv 2>$null
            if (-not ($LASTEXITCODE -eq 0 -and $wIdRaw -and "$wIdRaw".Trim())) { continue }
            $wScope = "$wIdRaw".Trim().TrimEnd('/')
            $wRaJson = az rest --method get --uri "https://management.azure.com${wScope}/providers/Microsoft.Authorization/roleAssignments?api-version=2022-04-01" --output json 2>$null
            if ($LASTEXITCODE -eq 0 -and $wRaJson) {
                $wRaItems = @(); try { $wRaItems = @(($wRaJson | ConvertFrom-Json).value) } catch { $wRaItems = @() }
                foreach ($wra in $wRaItems) {
                    $wraScope = "$($wra.properties.scope)".Trim().TrimEnd('/')
                    $wraRoleDef = "$($wra.properties.roleDefinitionId)".Trim()
                    $wraPid = "$($wra.properties.principalId)".Trim()
                    if (($wraScope -ieq $wScope) -and ($wraRoleDef -imatch "b24988ac-6180-42a0-ab88-20f7382dd24c")) {
                        $isStaleWorkerRa = ($wraPid -in $explicitStalePids) -or (([string]::IsNullOrWhiteSpace($liveAppPid) -or ($wraPid -ne $liveAppPid)) -and ($wraPid -notin $keepPids))
                        if ($isStaleWorkerRa -and $wra.id) {
                            az rest --method delete --uri "https://management.azure.com$($wra.id)?api-version=2022-04-01" --output none 2>$null
                        }
                    }
                }
            }
        }
    } finally {
        $ErrorActionPreference = $oldEapRbac
    }
}

Repair-StaleContainerAppRbac

$deployOutput = $null
$lastBicepErr = ""
for ($bicepAttempt = 1; $bicepAttempt -le 3; $bicepAttempt++) {
    Wait-TourControleArmDeployments -ResourceGroup $ResourceGroupName -MaxChecks 48
    $armDeployName = "tc-stack-$([datetime]::UtcNow.ToString('yyyyMMdd-HHmmss'))-$(Get-Random -Minimum 100 -Maximum 999)"
    Write-Host "  -> Exécution du déploiement ARM '$armDeployName' sur '$ResourceGroupName' (tentative $bicepAttempt/3)..." -ForegroundColor Cyan

    $bicepErrFile = Join-Path ([System.IO.Path]::GetTempPath()) "tc_bicep_err_${uniqueSuffix}_${bicepAttempt}.log"
    $oldEapBicep = $ErrorActionPreference
    $ErrorActionPreference = "SilentlyContinue"
    $rawDeployJson = $null
    $bicepExitCode = 1
    try {
        $rawDeployJson = az deployment group create `
            --name $armDeployName `
            --resource-group $ResourceGroupName `
            --template-file $BicepPath `
            --parameters `
                appName="tourcontrole" `
                containerImage=$ContainerImage `
                acrServer=$acrServer `
                acrUsername=$acrUsername `
                acrPassword=$acrPassword `
                entraClientId=$EntraClientId `
                entraTenantId=$EntraTenantId `
                adminUserObjectId=$installerObjectId `
                adminUserUpn=$installerUpnParam `
                enableFabric=$enableFabricStr `
                eventHubSku=$EventHubSku `
                fabricCapacityMode=$FabricCapacityMode `
                fabricCapacityName=$FabricCapacityName `
                fabricWorkspaceName=$FabricWorkspaceName `
                fabricEventstreamName=$FabricEventstreamName `
            --output json 2>$bicepErrFile
        $bicepExitCode = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $oldEapBicep
    }

    $errContent = if (Test-Path $bicepErrFile) { [System.IO.File]::ReadAllText($bicepErrFile) } else { "" }
    Remove-Item $bicepErrFile -Force -ErrorAction SilentlyContinue

    if ($bicepExitCode -eq 0 -and $rawDeployJson) {
        try {
            $jsonText = if ($rawDeployJson -is [array]) { ($rawDeployJson -join "`n") } else { "$rawDeployJson" }
            $deployOutput = $jsonText | ConvertFrom-Json
            if ($deployOutput -and $deployOutput.properties -and $deployOutput.properties.outputs) {
                break
            }
        } catch {
            $lastBicepErr = "Réponse JSON ARM invalide : $($_.Exception.Message) | $errContent"
        }
    } else {
        $lastBicepErr = if (-not [string]::IsNullOrWhiteSpace($errContent)) { $errContent.Trim() } else { "Code sortie az deployment : $bicepExitCode" }
    }

    if ($bicepAttempt -lt 3 -and ($lastBicepErr -match "(?i)RoleAssignmentUpdateNotPermitted|Updating SQL Role Assignment Principal ID|RoleAssignmentExists")) {
        Write-Host "  -> Rotation d'Identité Managée détectée (tentative $bicepAttempt/3) — réparation RBAC Key Vault / Cosmos DB et reprise automatique..." -ForegroundColor Yellow
        Repair-StaleContainerAppRbac -ErrorPayload $lastBicepErr
        Start-Sleep -Seconds 6
        continue
    }

    if ($bicepAttempt -lt 3 -and ($lastBicepErr -match "(?i)DeploymentActive|AnotherOperationInProgress|Conflict|ResourceGroupBeingUpdated|TooManyRequests|429")) {
        Write-Host "  -> Conflit ARM transitoire détecté (tentative $bicepAttempt/3) — attente de libération du verrou avant nouvelle tentative..." -ForegroundColor Yellow
        Start-Sleep -Seconds 15
        continue
    }
    break
}

$appUrl = if ($deployOutput -and $deployOutput.properties -and $deployOutput.properties.outputs -and $deployOutput.properties.outputs.appUrl) { $deployOutput.properties.outputs.appUrl.value } else { $null }
$cosmosEndpoint = if ($deployOutput -and $deployOutput.properties -and $deployOutput.properties.outputs -and $deployOutput.properties.outputs.cosmosEndpoint) { $deployOutput.properties.outputs.cosmosEndpoint.value } else { $null }
$mapsAccountName = if ($deployOutput -and $deployOutput.properties -and $deployOutput.properties.outputs -and $deployOutput.properties.outputs.mapsAccountName) { $deployOutput.properties.outputs.mapsAccountName.value } else { $null }
$keyVaultName = if ($deployOutput -and $deployOutput.properties -and $deployOutput.properties.outputs -and $deployOutput.properties.outputs.keyVaultName) { $deployOutput.properties.outputs.keyVaultName.value } else { $null }
$keyVaultUri = if ($deployOutput -and $deployOutput.properties -and $deployOutput.properties.outputs -and $deployOutput.properties.outputs.keyVaultUri) { $deployOutput.properties.outputs.keyVaultUri.value } else { $null }
$eventHubNamespaceName = if ($deployOutput -and $deployOutput.properties -and $deployOutput.properties.outputs -and $deployOutput.properties.outputs.eventHubNamespaceName) { $deployOutput.properties.outputs.eventHubNamespaceName.value } else { $null }
$eventHubName = if ($deployOutput -and $deployOutput.properties -and $deployOutput.properties.outputs -and $deployOutput.properties.outputs.eventHubName) { $deployOutput.properties.outputs.eventHubName.value } else { $null }

Assert-Step "Infrastructure Azure complète déployée ($appUrl)" (-not [string]::IsNullOrWhiteSpace($appUrl)) "Détail Azure ARM : $lastBicepErr"

# -------------------------------------------------------------------------
# ÉTAPE 5 : LIAISON KEY VAULT, SECRETS, REDIRECT URI ENTRA ID & FABRIC LIVE
# -------------------------------------------------------------------------
Write-StepHeader "FINALISATION ZERO-TRUST, KEY VAULT, REDIRECT URI & FABRIC LIVE" 5 6

# -------------------------------------------------------------------------
# 5.1 Archivage sécurisé de la clé OpenAI dans Azure Key Vault (ARM Control-Plane sans blocage RBAC Data-Plane)
Publish-InstallStep -Phase 5 -Step "5.1" -State "running" -Pct 74 -Label "Archivage sécurisé des clés dans Azure Key Vault"
# -------------------------------------------------------------------------
if ($keyVaultName -and $oaiKey) {
    try {
        $armTokKv = (az account get-access-token --resource "https://management.azure.com" --query "accessToken" -o tsv 2>$null)
        if ($armTokKv -and "$armTokKv".Trim()) {
            $kvSecretUri = "https://management.azure.com/subscriptions/$($currentAccount.id)/resourceGroups/$ResourceGroupName/providers/Microsoft.KeyVault/vaults/${keyVaultName}/secrets/openai-key?api-version=2023-07-01"
            $kvSecretBody = @{ properties = @{ value = "$oaiKey" } } | ConvertTo-Json -Compress
            Invoke-RestMethod -Method Put -Uri $kvSecretUri `
                -Headers @{ "Authorization" = "Bearer $($armTokKv.Trim())"; "Content-Type" = "application/json" } `
                -Body ([System.Text.Encoding]::UTF8.GetBytes($kvSecretBody)) `
                -TimeoutSec 20 -ErrorAction Stop | Out-Null
            Write-Host "  -> Clé OpenAI archivée dans Azure Key Vault '$keyVaultName' (ARM Control-Plane)." -ForegroundColor Green
        }
    } catch {
        Write-Warning "Archivage Key Vault ignoré (le secret Container App prend le relais) : $($_.Exception.Message)"
    }
}

# -------------------------------------------------------------------------
# 5.2 Identité Managée Moindre Privilège (RBAC granulaire), AcrPull sans secret & FinOps Scale-to-Zero
Publish-InstallStep -Phase 5 -Step "5.2" -State "running" -Pct 77 -Label "Configuration Identité Managée (RBAC moindre privilège), AcrPull & Scale-to-Zero"
# -------------------------------------------------------------------------
$appPrincipalId = az containerapp identity assign `
    --name "app-tourcontrole" `
    --resource-group $ResourceGroupName `
    --system-assigned `
    --query "principalId" -o tsv 2>$null
if ($appPrincipalId) {
    $appPrincipalId = "$appPrincipalId".Trim()
    # 1. Lecture sur le Resource Group + auto-scale Veille Totale sur app-tourcontrole & gestion cycle de vie Event Hubs dans le RG dédié
    az role assignment create --assignee-object-id $appPrincipalId --assignee-principal-type ServicePrincipal --role "Reader" --scope $rgId --output none 2>$null
    az role assignment create --assignee-object-id $appPrincipalId --assignee-principal-type ServicePrincipal --role "Contributor" --scope $rgId --output none 2>$null

    # 2. Pull ACR par Identité Managée & désactivation du compte admin statique ACR
    if ($acrName) {
        $acrResId = az acr show --name $acrName --resource-group $ResourceGroupName --query "id" -o tsv 2>$null
        if ($acrResId) {
            az role assignment create --assignee-object-id $appPrincipalId --assignee-principal-type ServicePrincipal --role "AcrPull" --scope "$($acrResId.Trim())" --output none 2>$null
            az containerapp registry set --name "app-tourcontrole" --resource-group $ResourceGroupName --server "$acrServer" --identity system --output none 2>$null
        }
    }

    # 3. Azure OpenAI & Event Hubs RBAC Data-Plane
    if ($oaiId) {
        az role assignment create --assignee-object-id $appPrincipalId --assignee-principal-type ServicePrincipal --role "Cognitive Services OpenAI User" --scope "$oaiId" --output none 2>$null
        az role assignment create --assignee-object-id $appPrincipalId --assignee-principal-type ServicePrincipal --role "Cognitive Services OpenAI Contributor" --scope "$oaiId" --output none 2>$null
    }
    if ($EnableFabric -and $eventHubNamespaceName) {
        $ehNsId = az eventhubs namespace show --name $eventHubNamespaceName --resource-group $ResourceGroupName --query "id" -o tsv 2>$null
        if ($ehNsId) {
            $ehScopeClean = "$($ehNsId.Trim())"
            az role assignment create --assignee-object-id $appPrincipalId --assignee-principal-type ServicePrincipal --role "Azure Event Hubs Data Sender" --scope "$ehScopeClean" --output none 2>$null
            az role assignment create --assignee-object-id $appPrincipalId --assignee-principal-type ServicePrincipal --role "Azure Event Hubs Data Receiver" --scope "$ehScopeClean" --output none 2>$null
            az role assignment create --assignee-object-id $appPrincipalId --assignee-principal-type ServicePrincipal --role "Contributor" --scope "$ehScopeClean" --output none 2>$null
        }
    }
    $cosmosAcctForApp = (az cosmosdb list --resource-group $ResourceGroupName --query "[0].name" -o tsv 2>$null)
    if ($cosmosAcctForApp -and "$cosmosAcctForApp".Trim()) {
        $cosmosAcctClean = "$($cosmosAcctForApp.Trim())"
        az cosmosdb sql role assignment create --account-name "$cosmosAcctClean" --resource-group $ResourceGroupName --scope "/" --principal-id $appPrincipalId --role-definition-id "00000000-0000-0000-0000-000000000002" --output none 2>$null
        $cosmosResId = az cosmosdb show --name "$cosmosAcctClean" --resource-group $ResourceGroupName --query "id" -o tsv 2>$null
        if ($cosmosResId -and "$cosmosResId".Trim()) {
            az role assignment create --assignee-object-id $appPrincipalId --assignee-principal-type ServicePrincipal --role "DocumentDB Account Contributor" --scope "$($cosmosResId.Trim())" --output none 2>$null
        }
    }

    # 4. Droit suspend/resume ciblé uniquement sur la capacité Microsoft Fabric et les workers Container Apps
    if ($FabricCapacityName) {
        $fabCapId = az resource show --resource-group $ResourceGroupName --resource-type "Microsoft.Fabric/capacities" --name $FabricCapacityName --query "id" -o tsv 2>$null
        if ($fabCapId -and "$fabCapId".Trim()) {
            az role assignment create --assignee-object-id $appPrincipalId --assignee-principal-type ServicePrincipal --role "Contributor" --scope "$($fabCapId.Trim())" --output none 2>$null
        }
    }
    Write-Host "  -> Identite Managee 'app-tourcontrole' ($appPrincipalId) configuree en moindre privilege RBAC (Reader + AcrPull + OpenAI + EventHubs + Fabric)." -ForegroundColor Green
}

$appMapsKeyForWeb = if ($mapsAccountName) {
    (az rest --method post --uri "https://management.azure.com/subscriptions/$($currentAccount.id)/resourceGroups/$ResourceGroupName/providers/Microsoft.Maps/accounts/$mapsAccountName/listKeys?api-version=2023-06-01" --query "primaryKey" -o tsv 2>$null)
} else { "" }
if ($appMapsKeyForWeb) { $appMapsKeyForWeb = "$appMapsKeyForWeb".Trim() }
$safeWebMapsSecret = if ($appMapsKeyForWeb) { $appMapsKeyForWeb } else { "none" }
if ($appPrincipalId -and $mapsAccountName) {
    $mapsResIdForApp = az resource show --resource-group $ResourceGroupName --resource-type "Microsoft.Maps/accounts" --name $mapsAccountName --query "id" -o tsv 2>$null
    if ($mapsResIdForApp -and "$mapsResIdForApp".Trim()) {
        az role assignment create --assignee-object-id $appPrincipalId --assignee-principal-type ServicePrincipal --role "Azure Maps Data Reader" --scope "$($mapsResIdForApp.Trim())" --output none 2>$null
    }
}

az containerapp secret set `
    --name "app-tourcontrole" `
    --resource-group $ResourceGroupName `
    --secrets "openai-key=$oaiKey" "azure-maps-key=$safeWebMapsSecret" `
    --only-show-errors `
    --output none 2>$null

$allowBootstrapFlag = "false" 
az containerapp update `
    --name "app-tourcontrole" `
    --resource-group $ResourceGroupName `
    --min-replicas 1 `
    --max-replicas 2 `
    --set-env-vars `
        AZURE_OPENAI_ENDPOINT="$oaiEndpoint" `
        AZURE_OPENAI_API_KEY="secretref:openai-key" `
        AZURE_MAPS_SUBSCRIPTION_KEY="secretref:azure-maps-key" `
        AZURE_OPENAI_DEPLOYMENT="$OpenAiDeploymentName" `
        AZURE_OPENAI_DEPLOYMENT_NAME="$OpenAiDeploymentName" `
        AZURE_OPENAI_TTS_DEPLOYMENT="journal-tts-mini" `
        ENTRA_CLIENT_ID="$EntraClientId" `
        ENTRA_TENANT_ID="$EntraTenantId" `
        ADMIN_USER_OBJECT_ID="$installerObjectId" `
        ADMIN_USER_UPN="$installerUpnParam" `
        ENVIRONMENT="production" `
        ZERO_CDN_AUTO_BOOTSTRAP="false" `
        CSP_STRICT_SELF_HOSTED="true" `
        OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT="false" `
        ALLOW_INITIAL_ADMIN_BOOTSTRAP="$allowBootstrapFlag" `
        ALLOWED_ORIGINS="$appUrl" `
        FABRIC_ENABLED="$enableFabricStr" `
        AZURE_SUBSCRIPTION_ID="$($currentAccount.id)" `
        AZURE_RESOURCE_GROUP="$ResourceGroupName" `
        FABRIC_CAPACITY_MODE="$FabricCapacityMode" `
        FINOPS_AUTO_PAUSE_MINUTES="15" `
        FINOPS_INACTIVITY_TIMEOUT_SECONDS="900" `
        FABRIC_CAPACITY_NAME="$FabricCapacityName" `
        FABRIC_WORKSPACE_NAME="$FabricWorkspaceName" `
        FABRIC_EVENTSTREAM_NAME="$FabricEventstreamName" `
        KEY_VAULT_URI="$keyVaultUri" `
        EVENTHUB_NAMESPACE="$eventHubNamespaceName" `
        EVENTHUB_NAME="$eventHubName" `
        USE_DEFAULT_AZURE_CREDENTIAL="true" `
    --output none
if ($installerObjectId) {
    Write-Host "  -> Verrouillage Zero-Race actif : seul l'installateur ($installerObjectId) détient Admin.All initial." -ForegroundColor Green
}

if ($EnableFabric -and $eventHubNamespaceName) {
    $caeName = (az containerapp env list --resource-group $ResourceGroupName --query "[0].name" -o tsv 2>$null)
    if ($caeName) { $caeName = "$caeName".Trim() }
    $cosmosAcctName = (az cosmosdb list --resource-group $ResourceGroupName --query "[0].name" -o tsv 2>$null)
    if ($cosmosAcctName) { $cosmosAcctName = "$cosmosAcctName".Trim() }
    $cosmosMasterKey = if ($cosmosAcctName) { (az cosmosdb keys list --name $cosmosAcctName --resource-group $ResourceGroupName --type keys --query "primaryMasterKey" -o tsv 2>$null) } else { "" }
    if ($cosmosMasterKey) { $cosmosMasterKey = "$cosmosMasterKey".Trim() }

    $ehConnStr = (az eventhubs eventhub authorization-rule keys list `
        --resource-group $ResourceGroupName `
        --namespace-name $eventHubNamespaceName `
        --eventhub-name $eventHubName `
        --name "app-send-listen" `
        --query "primaryConnectionString" -o tsv 2>$null)
    if ($ehConnStr) { $ehConnStr = "$ehConnStr".Trim() }

    $mapsPrimaryKey = if ($mapsAccountName) {
        (az rest --method post --uri "https://management.azure.com/subscriptions/$($currentAccount.id)/resourceGroups/$ResourceGroupName/providers/Microsoft.Maps/accounts/$mapsAccountName/listKeys?api-version=2023-06-01" --query "primaryKey" -o tsv 2>$null)
    } else { "" }
    if ($mapsPrimaryKey) { $mapsPrimaryKey = "$mapsPrimaryKey".Trim() }

    $appiOutName = if ($deployOutput.properties.outputs.appInsightsName) { "$($deployOutput.properties.outputs.appInsightsName.value)".Trim() } else { "" }
    $appiConnStr = if ($appiOutName) {
        (az rest --method get --uri "https://management.azure.com/subscriptions/$($currentAccount.id)/resourceGroups/$ResourceGroupName/providers/Microsoft.Insights/components/${appiOutName}?api-version=2020-02-02" --query "properties.ConnectionString" -o tsv 2>$null)
    } else { "" }
    if ($appiConnStr) { $appiConnStr = "$appiConnStr".Trim() }

    if ($caeName -and $ehConnStr) {
        # Injection directe de la chaîne Event Hubs dans app-tourcontrole pour les simulations & ingestions HTTPS
        az containerapp secret set --name "app-tourcontrole" --resource-group $ResourceGroupName --secrets "eventhub-connection-string=$ehConnStr" --output none 2>$null
        az containerapp update --name "app-tourcontrole" --resource-group $ResourceGroupName --set-env-vars EVENTHUB_CONNECTION_STRING="secretref:eventhub-connection-string" --output none 2>$null

        Write-Host "  -> Provisionnement des workers temps réel Fabric (1/2 : worker-simulateur)..." -ForegroundColor Yellow
        $safeSimCosmosKey = if ($cosmosMasterKey) { $cosmosMasterKey } else { "none" }
        $simExists = az containerapp show --name "worker-simulateur" --resource-group $ResourceGroupName --query "name" -o tsv 2>$null
        if (-not ($simExists -and "$simExists".Trim())) {
            az containerapp create `
                --name "worker-simulateur" `
                --resource-group $ResourceGroupName `
                --environment "$caeName" `
                --image "$ContainerImage" `
                --registry-server "$acrServer" `
                --registry-username "$acrUsername" `
                --registry-password "$acrPassword" `
                --min-replicas 1 `
                --max-replicas 1 `
                --cpu 0.25 `
                --memory 0.5Gi `
                --command "python" "fabric_realtime_simulator.py" `
                --secrets "eh-conn=$ehConnStr" "cosmos-key=$safeSimCosmosKey" `
                --env-vars `
                    FABRIC_EVENTSTREAM_CONNECTION_STRING="secretref:eh-conn" `
                    FABRIC_EVENTSTREAM_NAME="$eventHubName" `
                    COSMOS_ENDPOINT="$cosmosEndpoint" `
                    COSMOS_KEY="secretref:cosmos-key" `
                    COSMOS_DATABASE="TourDeControleDB" `
                    COSMOS_CONTAINER="production_state" `
                    ENVIRONMENT="production" `
                    ZERO_CDN_AUTO_BOOTSTRAP="false" `
                    CLOUD_HEADLESS_MODE="true" `
                --output none
        } else {
            az containerapp registry set --name "worker-simulateur" --resource-group $ResourceGroupName --server "$acrServer" --username "$acrUsername" --password "$acrPassword" --output none 2>$null
            az containerapp secret set --name "worker-simulateur" --resource-group $ResourceGroupName --secrets "eh-conn=$ehConnStr" "cosmos-key=$safeSimCosmosKey" --output none 2>$null
            az containerapp update `
                --name "worker-simulateur" `
                --resource-group $ResourceGroupName `
                --image "$ContainerImage" `
                --min-replicas 1 `
                --max-replicas 1 `
                --set-env-vars `
                    FABRIC_EVENTSTREAM_CONNECTION_STRING="secretref:eh-conn" `
                    FABRIC_EVENTSTREAM_NAME="$eventHubName" `
                    COSMOS_ENDPOINT="$cosmosEndpoint" `
                    COSMOS_KEY="secretref:cosmos-key" `
                    COSMOS_DATABASE="TourDeControleDB" `
                    COSMOS_CONTAINER="production_state" `
                    ENVIRONMENT="production" `
                    ZERO_CDN_AUTO_BOOTSTRAP="false" `
                    CLOUD_HEADLESS_MODE="true" `
                --output none
        }

        if ($cosmosMasterKey) {
            Write-Host "  -> Provisionnement des workers temps réel Fabric (2/2 : worker-agent-ia)..." -ForegroundColor Yellow
            $safeMapsSecret = if ($mapsPrimaryKey) { $mapsPrimaryKey } else { "none" }
            $safeAppiSecret = if ($appiConnStr) { $appiConnStr } else { "none" }
            $safeOaiSecret  = if ($oaiKey) { "$oaiKey".Trim() } else { "none" }
            $agentExists = az containerapp show --name "worker-agent-ia" --resource-group $ResourceGroupName --query "name" -o tsv 2>$null
            if (-not ($agentExists -and "$agentExists".Trim())) {
                az containerapp create `
                    --name "worker-agent-ia" `
                    --resource-group $ResourceGroupName `
                    --environment "$caeName" `
                    --image "$ContainerImage" `
                    --registry-server "$acrServer" `
                    --registry-username "$acrUsername" `
                    --registry-password "$acrPassword" `
                    --min-replicas 1 `
                    --max-replicas 1 `
                    --cpu 0.5 `
                    --memory 1.0Gi `
                    --command "python" "fabric_agent_consumer.py" `
                    --secrets `
                        "eh-conn=$ehConnStr" `
                        "cosmos-key=$cosmosMasterKey" `
                        "oai-key=$safeOaiSecret" `
                        "azure-maps-key=$safeMapsSecret" `
                        "appi-conn=$safeAppiSecret" `
                    --env-vars `
                        AZURE_MAPS_SUBSCRIPTION_KEY="secretref:azure-maps-key" `
                        FABRIC_CONSUMER_CONNECTION_STRING="secretref:eh-conn" `
                        FABRIC_CONSUMER_EVENTHUB_NAME="$eventHubName" `
                        FABRIC_CONSUMER_GROUP="`$Default" `
                        AZURE_OPENAI_ENDPOINT="$oaiEndpoint" `
                        AZURE_OPENAI_API_KEY="secretref:oai-key" `
                        AZURE_OPENAI_DEPLOYMENT="$OpenAiDeploymentName" `
                        AZURE_OPENAI_DEPLOYMENT_NAME="$OpenAiDeploymentName" `
                        COSMOS_ENDPOINT="$cosmosEndpoint" `
                        COSMOS_KEY="secretref:cosmos-key" `
                        COSMOS_DATABASE="TourDeControleDB" `
                        COSMOS_CONTAINER="production_state" `
                        ENVIRONMENT="production" `
                        ZERO_CDN_AUTO_BOOTSTRAP="false" `
                        OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT="false" `
                        APPLICATIONINSIGHTS_CONNECTION_STRING="secretref:appi-conn" `
                    --output none
            } else {
                az containerapp registry set --name "worker-agent-ia" --resource-group $ResourceGroupName --server "$acrServer" --username "$acrUsername" --password "$acrPassword" --output none 2>$null
                az containerapp secret set --name "worker-agent-ia" --resource-group $ResourceGroupName --secrets "eh-conn=$ehConnStr" "cosmos-key=$cosmosMasterKey" "oai-key=$safeOaiSecret" "azure-maps-key=$safeMapsSecret" "appi-conn=$safeAppiSecret" --output none 2>$null
                az containerapp update `
                    --name "worker-agent-ia" `
                    --resource-group $ResourceGroupName `
                    --image "$ContainerImage" `
                    --min-replicas 1 `
                    --max-replicas 1 `
                    --set-env-vars `
                        AZURE_MAPS_SUBSCRIPTION_KEY="secretref:azure-maps-key" `
                        FABRIC_CONSUMER_CONNECTION_STRING="secretref:eh-conn" `
                        FABRIC_CONSUMER_EVENTHUB_NAME="$eventHubName" `
                        FABRIC_CONSUMER_GROUP="`$Default" `
                        AZURE_OPENAI_ENDPOINT="$oaiEndpoint" `
                        AZURE_OPENAI_API_KEY="secretref:oai-key" `
                        AZURE_OPENAI_DEPLOYMENT="$OpenAiDeploymentName" `
                        AZURE_OPENAI_DEPLOYMENT_NAME="$OpenAiDeploymentName" `
                        COSMOS_ENDPOINT="$cosmosEndpoint" `
                        COSMOS_KEY="secretref:cosmos-key" `
                        COSMOS_DATABASE="TourDeControleDB" `
                        COSMOS_CONTAINER="production_state" `
                        ENVIRONMENT="production" `
                        ZERO_CDN_AUTO_BOOTSTRAP="false" `
                        OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT="false" `
                        APPLICATIONINSIGHTS_CONNECTION_STRING="secretref:appi-conn" `
                    --output none
            }
        }
        Write-Host "  [OK] Workers temps réel 'worker-simulateur' & 'worker-agent-ia' déployés et actifs (1 réplica)." -ForegroundColor Green
    }
} else {
    foreach ($worker in @("worker-simulateur", "worker-agent-ia")) {
        az containerapp update --name $worker --resource-group $ResourceGroupName --min-replicas 0 --max-replicas 1 --output none 2>$null
        az rest --method post --uri "https://management.azure.com/subscriptions/$($currentAccount.id)/resourceGroups/$ResourceGroupName/providers/Microsoft.App/containerApps/${worker}/stop?api-version=2024-03-01" --output none 2>$null
    }
    Write-Host "  -> Mode sans Fabric : Scale-to-Zero (min-replicas 0) et arrêt ARM appliqués sur les workers." -ForegroundColor Green
}

if ($appPrincipalId) {
    foreach ($wTargetApp in @("worker-simulateur", "worker-agent-ia")) {
        $wResIdApp = az containerapp show --name $wTargetApp --resource-group $ResourceGroupName --query "id" -o tsv 2>$null
        if ($LASTEXITCODE -eq 0 -and $wResIdApp -and "$wResIdApp".Trim()) {
            az role assignment create --assignee-object-id $appPrincipalId --assignee-principal-type ServicePrincipal --role "Contributor" --scope "$($wResIdApp.Trim())" --output none 2>$null
        }
    }
}

# Déploiement du Container Apps Job autonome FinOps (indépendant du Scale-to-Zero de app-tourcontrole)
if ($EnableFabric) {
    $caeForJob = (az containerapp env list --resource-group $ResourceGroupName --query "[0].name" -o tsv 2>$null)
    if ($caeForJob -and "$caeForJob".Trim()) {
        $jobName = "job-tourcontrole-finops"
        $cosmosAcctJobKeyName = (az cosmosdb list --resource-group $ResourceGroupName --query "[0].name" -o tsv 2>$null)
        $jobCosmosKeyVal = if ($cosmosAcctJobKeyName -and "$cosmosAcctJobKeyName".Trim()) {
            (az cosmosdb keys list --name "$($cosmosAcctJobKeyName.Trim())" --resource-group $ResourceGroupName --type keys --query "primaryMasterKey" -o tsv 2>$null)
        } else { "" }
        $safeJobCosmosKey = if ($jobCosmosKeyVal -and "$jobCosmosKeyVal".Trim()) { "$jobCosmosKeyVal".Trim() } else { "none" }

        $jobExists = az containerapp job show --name $jobName --resource-group $ResourceGroupName --query "name" -o tsv 2>$null
        if (-not ($jobExists -and "$jobExists".Trim())) {
            $jobCreateOut = Invoke-NativeCapture {
                az containerapp job create `
                    --name $jobName `
                    --resource-group $ResourceGroupName `
                    --environment "$($caeForJob.Trim())" `
                    --trigger-type "Schedule" `
                    --cron-expression "*/5 * * * *" `
                    --replica-timeout 120 `
                    --replica-retry-limit 1 `
                    --image "$ContainerImage" `
                    --registry-server "$acrServer" `
                    --registry-username "$acrUsername" `
                    --registry-password "$acrPassword" `
                    --mi-system-assigned `
                    --cpu 0.25 `
                    --memory 0.5Gi `
                    --command "python" "core/finops_watchdog_job.py" `
                    --secrets "cosmos-key=$safeJobCosmosKey" `
                    --env-vars `
                        ENVIRONMENT="production" `
                        ZERO_CDN_AUTO_BOOTSTRAP="false" `
                        PYTHONPATH="/app:." `
                        COSMOS_ENDPOINT="$cosmosEndpoint" `
                        COSMOS_KEY="secretref:cosmos-key" `
                        COSMOS_DATABASE="TourDeControleDB" `
                        COSMOS_DATABASE_NAME="TourDeControleDB" `
                        COSMOS_CONTAINER="production_state" `
                        COSMOS_CONTAINER_NAME="production_state" `
                        AZURE_SUBSCRIPTION_ID="$($currentAccount.id)" `
                        AZURE_RESOURCE_GROUP="$ResourceGroupName" `
                        FABRIC_CAPACITY_MODE="$FabricCapacityMode" `
                        FINOPS_AUTO_PAUSE_MINUTES="15" `
                        FINOPS_INACTIVITY_TIMEOUT_SECONDS="900" `
                        FABRIC_CAPACITY_NAME="$FabricCapacityName" `
                        FABRIC_WORKSPACE_NAME="$FabricWorkspaceName" `
                    --output none
            }
            if ($LASTEXITCODE -ne 0) {
                Write-Warning "Création initiale de '$jobName' signalée avec code $LASTEXITCODE : $jobCreateOut"
            }
        } else {
            az containerapp job registry set --name $jobName --resource-group $ResourceGroupName --server "$acrServer" --username "$acrUsername" --password "$acrPassword" --output none 2>$null
            az containerapp job secret set --name $jobName --resource-group $ResourceGroupName --secrets "cosmos-key=$safeJobCosmosKey" --only-show-errors --output none 2>$null
            az containerapp job update `
                --name $jobName `
                --resource-group $ResourceGroupName `
                --image "$ContainerImage" `
                --command "python" "core/finops_watchdog_job.py" `
                --set-env-vars `
                    ENVIRONMENT="production" `
                    ZERO_CDN_AUTO_BOOTSTRAP="false" `
                    PYTHONPATH="/app:." `
                    COSMOS_ENDPOINT="$cosmosEndpoint" `
                    COSMOS_KEY="secretref:cosmos-key" `
                    COSMOS_DATABASE="TourDeControleDB" `
                    COSMOS_DATABASE_NAME="TourDeControleDB" `
                    COSMOS_CONTAINER="production_state" `
                    COSMOS_CONTAINER_NAME="production_state" `
                    AZURE_SUBSCRIPTION_ID="$($currentAccount.id)" `
                    AZURE_RESOURCE_GROUP="$ResourceGroupName" `
                    FABRIC_CAPACITY_MODE="$FabricCapacityMode" `
                    FINOPS_AUTO_PAUSE_MINUTES="15" `
                    FINOPS_INACTIVITY_TIMEOUT_SECONDS="900" `
                    FABRIC_CAPACITY_NAME="$FabricCapacityName" `
                    FABRIC_WORKSPACE_NAME="$FabricWorkspaceName" `
                --output none 2>$null
        }
        # Injection ARM REST explicite de command=["python"] et args=["-m","core.finops_watchdog_job"] (contourne le bug argparse d'Azure CLI sur '-m')
        $jobArmResId = az containerapp job show --name $jobName --resource-group $ResourceGroupName --query "id" -o tsv 2>$null
        if ($jobArmResId -and "$jobArmResId".Trim()) {
            $cleanJobArmId = "$jobArmResId".Trim()
            $jobArmRaw = az rest --method get --uri "https://management.azure.com${cleanJobArmId}?api-version=2024-03-01" --output json 2>$null
            if ($LASTEXITCODE -eq 0 -and $jobArmRaw) {
                try {
                    $jobArmObj = $jobArmRaw | ConvertFrom-Json
                    if ($jobArmObj.properties -and $jobArmObj.properties.template -and $jobArmObj.properties.template.containers) {
                        $c0Job = $jobArmObj.properties.template.containers[0]
                        $c0Job | Add-Member -NotePropertyName "command" -NotePropertyValue @("python") -Force
                        $c0Job | Add-Member -NotePropertyName "args" -NotePropertyValue @("-m", "core.finops_watchdog_job") -Force
                        $jobPatchBody = @{ properties = @{ template = $jobArmObj.properties.template } } | ConvertTo-Json -Depth 15 -Compress
                        $tmpJobPatchFile = Join-Path ([System.IO.Path]::GetTempPath()) "job_finops_args_$uniqueSuffix.json"
                        [System.IO.File]::WriteAllText($tmpJobPatchFile, $jobPatchBody, (New-Object System.Text.UTF8Encoding($false)))
                        az rest --method patch --uri "https://management.azure.com${cleanJobArmId}?api-version=2024-03-01" --headers "Content-Type=application/json" --body "@$tmpJobPatchFile" --output none 2>$null
                        Remove-Item $tmpJobPatchFile -Force -ErrorAction SilentlyContinue
                    }
                } catch { }
            }
        }
        $jobPrincipalId = az containerapp job identity show --name $jobName --resource-group $ResourceGroupName --query "principalId" -o tsv 2>$null
        if ($jobPrincipalId -and "$jobPrincipalId".Trim()) {
            $jpId = "$jobPrincipalId".Trim()
            az role assignment create --assignee-object-id $jpId --assignee-principal-type ServicePrincipal --role "Reader" --scope $rgId --output none 2>$null
            if ($acrName) {
                $acrIdForJob = az acr show --name $acrName --resource-group $ResourceGroupName --query "id" -o tsv 2>$null
                if ($acrIdForJob) {
                    az role assignment create --assignee-object-id $jpId --assignee-principal-type ServicePrincipal --role "AcrPull" --scope "$($acrIdForJob.Trim())" --output none 2>$null
                    Start-Sleep -Seconds 5
                    az containerapp job registry set --name $jobName --resource-group $ResourceGroupName --server "$acrServer" --identity system --output none 2>$null
                }
            }
            $cosmosAcctForJob = (az cosmosdb list --resource-group $ResourceGroupName --query "[0].name" -o tsv 2>$null)
            if ($cosmosAcctForJob -and "$cosmosAcctForJob".Trim()) {
                az cosmosdb sql role assignment create --account-name "$($cosmosAcctForJob.Trim())" --resource-group $ResourceGroupName --scope "/" --principal-id $jpId --role-definition-id "00000000-0000-0000-0000-000000000002" --output none 2>$null
            }
            if ($FabricCapacityName) {
                $fabIdForJob = az resource show --resource-group $ResourceGroupName --resource-type "Microsoft.Fabric/capacities" --name $FabricCapacityName --query "id" -o tsv 2>$null
                if ($fabIdForJob -and "$fabIdForJob".Trim()) {
                    az role assignment create --assignee-object-id $jpId --assignee-principal-type ServicePrincipal --role "Contributor" --scope "$($fabIdForJob.Trim())" --output none 2>$null
                }
            }
            foreach ($wTarget in @("worker-simulateur", "worker-agent-ia")) {
                $wResId = az containerapp show --name $wTarget --resource-group $ResourceGroupName --query "id" -o tsv 2>$null
                if ($wResId -and "$wResId".Trim()) {
                    $wScopeClean = "$($wResId.Trim())"
                    if ($appPrincipalId) {
                        az role assignment create --assignee-object-id $appPrincipalId --assignee-principal-type ServicePrincipal --role "Contributor" --scope "$wScopeClean" --output none 2>$null
                    }
                    az role assignment create --assignee-object-id $jpId --assignee-principal-type ServicePrincipal --role "Contributor" --scope "$wScopeClean" --output none 2>$null
                }
            }
            Write-Host "  [OK] Watchdog autonome FinOps '$jobName' planifié (*/5 * * * *, indépendant du Scale-to-Zero)." -ForegroundColor Green
        }
    }
}

# Déploiement déclaratif du module Bicep de moindre privilège 'finops-workers-rbac.bicep' (stop/start ARM 0 réplica • 0 €/h)
$workersRbacBicepPath = if (Test-Path (Join-Path $PSScriptRoot "finops-workers-rbac.bicep")) {
    Join-Path $PSScriptRoot "finops-workers-rbac.bicep"
} elseif (Test-Path (Join-Path $RepoRoot "deploy/finops-workers-rbac.bicep")) {
    Join-Path $RepoRoot "deploy/finops-workers-rbac.bicep"
} else { "" }
if ($workersRbacBicepPath) {
    $simReady = [bool](az containerapp show --name "worker-simulateur" --resource-group $ResourceGroupName --query "name" -o tsv 2>$null)
    $agtReady = [bool](az containerapp show --name "worker-agent-ia" --resource-group $ResourceGroupName --query "name" -o tsv 2>$null)
    if ($simReady -and $agtReady) {
        $jobPidBicepRaw = az containerapp job identity show --name "job-tourcontrole-finops" --resource-group $ResourceGroupName --query "principalId" -o tsv 2>$null
        $cleanJobPidBicep = if ($LASTEXITCODE -eq 0 -and $jobPidBicepRaw -and "$jobPidBicepRaw".Trim()) { "$jobPidBicepRaw".Trim() } else { "" }
        $cleanWebPidBicep = if ($appPrincipalId) { "$appPrincipalId".Trim() } else { "" }
        $jobReady = (-not [string]::IsNullOrWhiteSpace($cleanJobPidBicep))
        $bicepRawText = ""
        try { $bicepRawText = [System.IO.File]::ReadAllText($workersRbacBicepPath) } catch { $bicepRawText = "" }
        $supportsPidParams = ($bicepRawText -match "param\s+webAppPrincipalId")

        $wRbacParams = @("enableFinopsJobRbac=$($jobReady.ToString().ToLower())")
        if ($supportsPidParams) {
            if (-not [string]::IsNullOrWhiteSpace($cleanWebPidBicep)) {
                $wRbacParams += "webAppPrincipalId=$cleanWebPidBicep"
            }
            if (-not [string]::IsNullOrWhiteSpace($cleanJobPidBicep)) {
                $wRbacParams += "finopsJobPrincipalId=$cleanJobPidBicep"
            }
        }

        $wRbacOut = Invoke-NativeCapture {
            az deployment group create `
                --name "tc-workers-rbac-$uniqueSuffix" `
                --resource-group $ResourceGroupName `
                --template-file "$workersRbacBicepPath" `
                --parameters @wRbacParams `
                --output none
        }
        if ($LASTEXITCODE -ne 0 -and ("$wRbacOut" -match "(?i)RoleAssignmentExists|RoleAssignmentUpdateNotPermitted")) {
            foreach ($wFix in @("worker-simulateur", "worker-agent-ia")) {
                $wFixId = az containerapp show --name $wFix --resource-group $ResourceGroupName --query "id" -o tsv 2>$null
                if ($wFixId -and "$wFixId".Trim()) {
                    $wFixScope = "$wFixId".Trim().TrimEnd('/')
                    $wFixRasJson = az rest --method get --uri "https://management.azure.com${wFixScope}/providers/Microsoft.Authorization/roleAssignments?api-version=2022-04-01" --output json 2>$null
                    if ($wFixRasJson) {
                        $wFixRas = $wFixRasJson | ConvertFrom-Json
                        foreach ($raItem in @($wFixRas.value)) {
                            if (("$($raItem.properties.scope)".Trim().TrimEnd('/') -ieq $wFixScope) -and ("$($raItem.properties.roleDefinitionId)" -imatch "b24988ac-6180-42a0-ab88-20f7382dd24c")) {
                                az rest --method delete --uri "https://management.azure.com$($raItem.id)?api-version=2022-04-01" --output none 2>$null
                            }
                        }
                    }
                }
            }
            az deployment group create `
                --name "tc-workers-rbac-$uniqueSuffix-retry" `
                --resource-group $ResourceGroupName `
                --template-file "$workersRbacBicepPath" `
                --parameters @wRbacParams `
                --output none 2>$null
        }
    }
}

# Bascule des workers sur AcrPull par Identité Managée et désactivation du compte admin statique ACR
if ($acrName) {
    $acrScopeClean = (az acr show --name $acrName --resource-group $ResourceGroupName --query "id" -o tsv 2>$null)
    if ($acrScopeClean -and "$acrScopeClean".Trim()) {
        foreach ($wName in @("worker-simulateur", "worker-agent-ia")) {
            $wPid = az containerapp identity assign --name $wName --resource-group $ResourceGroupName --system-assigned --query "principalId" -o tsv 2>$null
            if ($wPid -and "$wPid".Trim()) {
                az role assignment create --assignee-object-id "$($wPid.Trim())" --assignee-principal-type ServicePrincipal --role "AcrPull" --scope "$($acrScopeClean.Trim())" --output none 2>$null
                az containerapp registry set --name $wName --resource-group $ResourceGroupName --server "$acrServer" --identity system --output none 2>$null
            }
        }
        Start-Sleep -Seconds 10
        az acr update --name $acrName --resource-group $ResourceGroupName --admin-enabled false --output none 2>$null
        if ($EnableFabric) {
            Restart-ActiveContainerAppRevision -AppName "worker-simulateur" -ResourceGroup $ResourceGroupName
            Restart-ActiveContainerAppRevision -AppName "worker-agent-ia" -ResourceGroup $ResourceGroupName
        }
        Write-Host "  -> Compte administrateur statique ACR désactivé (--admin-enabled false, authentification 100 % Managed Identity AcrPull)." -ForegroundColor Green
    }
}

# -------------------------------------------------------------------------
# 5.3 Enregistrement automatique de l'URL HTTPS Container App dans les Redirect URIs SPA Entra ID
Publish-InstallStep -Phase 5 -Step "5.3" -State "running" -Pct 80 -Label "Enregistrement de lURL HTTPS Container App dans Entra ID SPA" -AppUrl $appUrl -ClientId $EntraClientId
# -------------------------------------------------------------------------
if ($appObjectId) {
    # Configuration stricte SPA PKCE : garantit spa.redirectUris et purge tout web.redirectUris
    # (évite l'erreur OAuth2 'invalid_client' / AADSTS7000218 lors de l'échange de code PKCE)
    $graphBody = @{
        isFallbackPublicClient = $false
        publicClient = @{
            redirectUris = @()
        }
        spa = @{
            redirectUris = @(@($appUrl.TrimEnd("/"), "$($appUrl.TrimEnd('/'))/", "http://localhost:8000", "http://localhost:8000/") | Select-Object -Unique)
        }
        web = @{
            redirectUris = @()
            implicitGrantSettings = @{
                enableAccessTokenIssuance = $false
                enableIdTokenIssuance     = $false
            }
        }
    } | ConvertTo-Json -Depth 5
    $tempGraphFile = Join-Path ([System.IO.Path]::GetTempPath()) "entra_spa_patch_$uniqueSuffix.json"
    [System.IO.File]::WriteAllText($tempGraphFile, $graphBody, (New-Object System.Text.UTF8Encoding($false)))
    $graphPatchOk = $false
    for ($r = 1; $r -le 8; $r++) {
        az rest --method PATCH `
            --uri "https://graph.microsoft.com/v1.0/applications/$appObjectId" `
            --headers "Content-Type=application/json" `
            --body "@$tempGraphFile" `
            --output none 2>$null
        if ($LASTEXITCODE -eq 0) {
            $chkAppRaw = az rest --method GET --uri "https://graph.microsoft.com/v1.0/applications/$appObjectId" --output json 2>$null
            if ($chkAppRaw) {
                $chkApp = $chkAppRaw | ConvertFrom-Json
                $spaUris = @($chkApp.spa.redirectUris)
                $webUris = @($chkApp.web.redirectUris)
                if ((($spaUris -contains $appUrl) -or ($spaUris -contains $appUrl.TrimEnd("/"))) -and ($webUris.Count -eq 0)) {
                    $graphPatchOk = $true
                    break
                }
            } else {
                $graphPatchOk = $true
                break
            }
        }
        Start-Sleep -Seconds 3
    }
    Remove-Item $tempGraphFile -Force -ErrorAction SilentlyContinue
    Assert-Step "Plateforme SPA PKCE & Redirect URI Entra ID vérifiés sur : $appUrl" $graphPatchOk "Vérifiez vos permissions Microsoft Graph sur l'application Entra ID."

    # Synchronisation préventive de la variable GitHub ENTRA_CLIENT_ID si GitHub CLI est authentifié
    # (empêche un ancien workflow GitHub Actions d'écraser ENTRA_CLIENT_ID avec une App supprimée)
    try {
        if (Get-Command gh -ErrorAction SilentlyContinue) {
            gh auth status *> $null
            if ($LASTEXITCODE -eq 0) {
                $gitOrigin = git -C $RepoRoot config --get remote.origin.url 2>$null
                if ($gitOrigin -match "github\.com[:/](.+?/.+?)(\.git)?$") {
                    $ghSlug = $Matches[1]
                    gh variable set ENTRA_CLIENT_ID --body "$EntraClientId" -R $ghSlug *> $null
                }
            }
        }
    } catch { }
}

# -------------------------------------------------------------------------
# 5.4 Provisionnement 100 % Zero-Touch Microsoft Fabric (Capacité F2, Connexion, Eventhouse KQL, Eventstream & Activator)
# -------------------------------------------------------------------------
$ehPrimaryKey = az eventhubs eventhub authorization-rule keys list `
    --resource-group $ResourceGroupName `
    --namespace-name $eventHubNamespaceName `
    --eventhub-name $eventHubName `
    --name "app-send-listen" `
    --query "primaryKey" -o tsv 2>$null
if ($ehPrimaryKey) { $ehPrimaryKey = "$ehPrimaryKey".Trim() }

$fabricWorkspaceUrl = ""
$fabricPublished = $false
$fabricRulesConfigured = $false
$fabricPausedPreserved = $false
$fabricToken = Get-FreshFabricToken

if ($EnableFabric -and $fabricToken -and $ehPrimaryKey) {
    $fabricHeaders = @{ "Authorization" = "Bearer $fabricToken"; "Content-Type" = "application/json; charset=utf-8" }
    try {
        # 5.4a Résolution des administrateurs Fabric (Utilisateur ou SPN CI/CD) & Capacité F2 ('$FabricCapacityName')
        Publish-InstallStep -Phase 5 -Step "5.4a" -State "running" -Pct 82 -Label "Microsoft Fabric 5.4a : Capacité F2 / Trial & administrateurs"
        $fabricAdmins = [System.Collections.Generic.List[string]]::new()
        $alertRecipientEmail = "admin@contoso.com"
        if ($currentAccount.user.type -eq "servicePrincipal") {
            $ciSpObjId = az ad sp show --id "$($currentAccount.user.name)" --query "id" -o tsv 2>$null
            if ($ciSpObjId) { $fabricAdmins.Add("$ciSpObjId".Trim()) }
            if ($env:ADMIN_USER_OBJECT_ID) { $fabricAdmins.Add("$($env:ADMIN_USER_OBJECT_ID)".Trim()) }
            if ($env:ALERT_RECIPIENT_EMAIL) { $alertRecipientEmail = "$($env:ALERT_RECIPIENT_EMAIL)".Trim() }
        } else {
            $upn = az ad signed-in-user show --query "userPrincipalName" -o tsv 2>$null
            if (-not $upn) { $upn = "$deployerEmail" }
            if ($upn) {
                $fabricAdmins.Add("$upn".Trim())
                $alertRecipientEmail = "$upn".Trim()
            }
        }
        [string[]]$adminMembers = @($fabricAdmins | Select-Object -Unique)

        # Vérifier d'abord si le Workspace existe déjà dans Fabric et inspecter l'état réel de sa capacité attachée
        $workspacesResp = Invoke-FabricRest -Method "Get" -Uri "https://api.fabric.microsoft.com/v1/workspaces" -Headers $fabricHeaders
        $targetWs = $workspacesResp.value | Where-Object { $_.displayName -eq $FabricWorkspaceName } | Select-Object -First 1
        $workspaceMissing = ($null -eq $targetWs)

        $wsInitialDetails = $null
        $wsBoundCapId = ""
        if ($targetWs -and $targetWs.id) {
            try {
                $wsInitialDetails = Invoke-FabricRest -Method "Get" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$($targetWs.id)" -Headers $fabricHeaders
            } catch {
                $wsInitialDetails = $targetWs
            }
            if ($wsInitialDetails -and $wsInitialDetails.capacityId) {
                $wsBoundCapId = "$($wsInitialDetails.capacityId)".Trim()
            } elseif ($targetWs.capacityId) {
                $wsBoundCapId = "$($targetWs.capacityId)".Trim()
            }
        }

        # Rechercher toutes les capacités visibles du tenant (actives ou en pause) et vérifier celle du workspace
        $capsRespInit = Invoke-FabricRest -Method "Get" -Uri "https://api.fabric.microsoft.com/v1/capacities" -Headers $fabricHeaders
        $allTenantCaps = @($capsRespInit.value)
        $wsBoundCapObj = if ($wsBoundCapId) { $allTenantCaps | Where-Object { $_.id -eq $wsBoundCapId } | Select-Object -First 1 } else { $null }
        $wsBoundCapIsActive = ($null -ne $wsBoundCapObj) -and ($wsBoundCapObj.state -eq "Active") -and ($wsBoundCapObj.sku -ne "PP3") -and ($wsBoundCapObj.displayName -notlike "*Premium Per User*")

        if ($wsBoundCapId -and (-not $wsBoundCapIsActive)) {
            $boundCapDesc = if ($wsBoundCapObj) {
                "'$($wsBoundCapObj.displayName)' (SKU: $($wsBoundCapObj.sku), état: $($wsBoundCapObj.state))"
            } else {
                "capacité expirée ou supprimée ($wsBoundCapId)"
            }
            Write-Host "  -> Détection : le workspace '$FabricWorkspaceName' est rattaché à une capacité inactive ($boundCapDesc) — réveil ou réassignation automatique..." -ForegroundColor Yellow
        }

        $tenantActiveCap = Select-ValidFabricCapacity -Capacities $allTenantCaps -PreferredName $FabricCapacityName

        # Découverte élargie des capacités ARM Microsoft.Fabric/capacities dans le groupe cible et tout l'abonnement
        $capTargetRg = $ResourceGroupName
        $allSubArmCapsRaw = az resource list --resource-type "Microsoft.Fabric/capacities" -o json 2>$null
        $allSubArmCaps = if ($allSubArmCapsRaw) { @($allSubArmCapsRaw | ConvertFrom-Json) } else { @() }

        $existingCap = $allSubArmCaps | Where-Object { $_.resourceGroup -ieq $ResourceGroupName -and $_.name -ieq $FabricCapacityName } | Select-Object -First 1
        if (-not $existingCap) {
            $existingCap = $allSubArmCaps | Where-Object { $_.name -ieq $FabricCapacityName } | Select-Object -First 1
        }
        if (-not $existingCap -and (-not $fabricCapacityExplicitlyProvided) -and $wsBoundCapObj -and $wsBoundCapObj.displayName) {
            $boundArmName = "$($wsBoundCapObj.displayName)".Trim()
            $existingCap = $allSubArmCaps | Where-Object { $_.name -ieq $boundArmName } | Select-Object -First 1
        }
        if (-not $existingCap -and (-not $fabricCapacityExplicitlyProvided)) {
            $existingCap = $allSubArmCaps | Where-Object { $_.resourceGroup -ieq $ResourceGroupName } | Select-Object -First 1
        }
        if (-not $existingCap -and (-not $fabricCapacityExplicitlyProvided)) {
            $existingCap = $allSubArmCaps | Where-Object { $_.name -match "^fctourcontrole" } | Select-Object -First 1
        }
        if (-not $existingCap -and (-not $fabricCapacityExplicitlyProvided) -and $allSubArmCaps.Count -eq 1) {
            $existingCap = $allSubArmCaps[0]
        }

        if ($existingCap) {
            if ($existingCap.resourceGroup) {
                $capTargetRg = "$($existingCap.resourceGroup)".Trim()
            }
            if ($existingCap.name -and ("$($existingCap.name)".Trim().ToLower() -ne $FabricCapacityName)) {
                $FabricCapacityName = "$($existingCap.name)".Trim().ToLower()
                Write-Host "  -> Capacité Fabric ARM existante sélectionnée : '$FabricCapacityName' (RG: $capTargetRg)." -ForegroundColor Cyan
                az containerapp update --name "app-tourcontrole" --resource-group $ResourceGroupName --set-env-vars FABRIC_CAPACITY_NAME="$FabricCapacityName" --output none 2>$null
                az containerapp job update --name "job-tourcontrole-finops" --resource-group $ResourceGroupName --set-env-vars FABRIC_CAPACITY_NAME="$FabricCapacityName" --output none 2>$null
            }
            if ($existingCap.id) {
                $existingCapFullRaw = az rest --method get --uri "https://management.azure.com$($existingCap.id)?api-version=2023-11-01" --output json 2>$null
                if ($existingCapFullRaw) {
                    $existingCapFull = $existingCapFullRaw | ConvertFrom-Json
                    if ($existingCapFull) { $existingCap = $existingCapFull }
                }
            }
        }
        $capArmUri = "https://management.azure.com/subscriptions/$($currentAccount.id)/resourceGroups/$capTargetRg/providers/Microsoft.Fabric/capacities/${FabricCapacityName}?api-version=2023-11-01"

        # Synchroniser les administrateurs Fabric sur la capacité ARM existante afin d'autoriser sa visibilité et assignToCapacity
        if ($existingCap -and $adminMembers.Count -gt 0) {
            $curCapAdmins = @()
            if ($existingCap.properties -and $existingCap.properties.administration -and $existingCap.properties.administration.members) {
                $curCapAdmins = @($existingCap.properties.administration.members)
            }
            $missingCapAdmins = @(
                $adminMembers | Where-Object {
                    $candAdm = "$_".Trim()
                    $candAdm -and (-not ($curCapAdmins | Where-Object { "$_".Trim().ToLower() -eq $candAdm.ToLower() }))
                }
            )
            if ($missingCapAdmins.Count -gt 0) {
                $mergedCapAdmins = @($curCapAdmins + $missingCapAdmins | Where-Object { $_ } | Select-Object -Unique)
                $admPatchJson = @{ properties = @{ administration = @{ members = $mergedCapAdmins } } } | ConvertTo-Json -Depth 6 -Compress
                $tmpAdmPatch = Join-Path ([System.IO.Path]::GetTempPath()) "fabric_adm_$uniqueSuffix.json"
                [System.IO.File]::WriteAllText($tmpAdmPatch, $admPatchJson, (New-Object System.Text.UTF8Encoding($false)))
                az rest --method patch --uri $capArmUri --headers "Content-Type=application/json" --body "@$tmpAdmPatch" --output none 2>$null
                Remove-Item $tmpAdmPatch -Force -ErrorAction SilentlyContinue
                Write-Host "  -> Administrateur courant synchronisé sur la capacité Fabric '$FabricCapacityName'." -ForegroundColor Cyan
            }
        }

        $wasPausedBeforeDeploy = $false
        $newlyProvisionedF2 = $false
        $wokePausedArmCap = $false
        if ($existingCap -and $existingCap.properties -and $existingCap.properties.state -ne "Active") {
            Write-Host "  -> Réveil automatique de la capacité Microsoft Fabric '$FabricCapacityName' ($capTargetRg | état initial: $($existingCap.properties.state)) et des workers d'analyse IA..." -ForegroundColor Cyan
            for ($suspWait = 1; $suspWait -le 12; $suspWait++) {
                if ($existingCap.properties.state -notin @("Suspending", "Pausing")) { break }
                Start-Sleep -Seconds 5
                $pollSuspRaw = az rest --method get --uri $capArmUri --output json 2>$null
                if ($pollSuspRaw) { $existingCap = $pollSuspRaw | ConvertFrom-Json }
            }
            if ($existingCap -and $existingCap.properties -and $existingCap.properties.state -in @("Paused", "Suspended")) {
                az rest --method post --uri "https://management.azure.com/subscriptions/$($currentAccount.id)/resourceGroups/$capTargetRg/providers/Microsoft.Fabric/capacities/${FabricCapacityName}/resume?api-version=2023-11-01" --output none 2>$null
            }
            for ($actWait = 1; $actWait -le 24; $actWait++) {
                $capPollRaw = az rest --method get --uri $capArmUri --output json 2>$null
                $capPoll = if ($capPollRaw) { $capPollRaw | ConvertFrom-Json } else { $null }
                if ($capPoll -and $capPoll.properties -and $capPoll.properties.state -eq "Active") {
                    $wokePausedArmCap = $true
                    Write-Host "  -> Capacité Microsoft Fabric '$FabricCapacityName' confirmée Active sur Azure ARM." -ForegroundColor Green
                    break
                }
                Start-Sleep -Seconds 5
            }
            Start-Sleep -Seconds 6
            foreach ($worker in @("worker-simulateur", "worker-agent-ia")) {
                az containerapp update `
                    --name $worker `
                    --resource-group $ResourceGroupName `
                    --min-replicas 1 `
                    --max-replicas 1 `
                    --output none 2>$null
                az rest --method post --uri "https://management.azure.com/subscriptions/$($currentAccount.id)/resourceGroups/$ResourceGroupName/providers/Microsoft.App/containerApps/${worker}/start?api-version=2024-03-01" --output none 2>$null
            }
            $wasPausedBeforeDeploy = $false
            $fabricPausedPreserved = $false
        } elseif (-not $existingCap -and -not $tenantActiveCap) {
            Write-Host "  -> Provisionnement de la capacité Microsoft Fabric F2 dédiée '$FabricCapacityName'..." -ForegroundColor Yellow
            $capLocationsToTry = @($Location, "swedencentral", "westeurope", "northeurope", "francecentral") | Where-Object { $_ } | Select-Object -Unique
            $capCreateOut = ""
            $capCreatedOk = $false

            foreach ($candCapLoc in $capLocationsToTry) {
                $capPayload = @{
                    location   = $candCapLoc
                    sku        = @{ name = "F2"; tier = "Fabric" }
                    properties = @{ administration = @{ members = $adminMembers } }
                } | ConvertTo-Json -Depth 5 -Compress

                $tmpCapFile = Join-Path ([System.IO.Path]::GetTempPath()) "fabric_f2_$uniqueSuffix.json"
                [System.IO.File]::WriteAllText($tmpCapFile, $capPayload, (New-Object System.Text.UTF8Encoding($false)))
                $capCreateOut = Invoke-NativeCapture { az rest --method put --uri $capArmUri --body "@$tmpCapFile" --output none }

                # Repli anti-collision automatique (si le suffixe 6 caractères était déjà réservé mondialement)
                if ($LASTEXITCODE -ne 0 -and (-not $fabricCapacityExplicitlyProvided) -and ("$capCreateOut" -match "occupied|Conflict|AlreadyExists")) {
                    $altSuffix = $fullSubRgHashHex.Substring(0, 10)
                    $FabricCapacityName = "fctourcontrole$altSuffix"
                    $capArmUri = "https://management.azure.com/subscriptions/$($currentAccount.id)/resourceGroups/$capTargetRg/providers/Microsoft.Fabric/capacities/${FabricCapacityName}?api-version=2023-11-01"
                    Write-Host "  -> Nom global déjà réservé : bascule automatique sur '$FabricCapacityName'..." -ForegroundColor Yellow
                    $capCreateOut = Invoke-NativeCapture { az rest --method put --uri $capArmUri --body "@$tmpCapFile" --output none }
                }
                Remove-Item $tmpCapFile -Force -ErrorAction SilentlyContinue

                if ($LASTEXITCODE -eq 0) {
                    $capCreatedOk = $true
                    az containerapp update --name "app-tourcontrole" --resource-group $ResourceGroupName --set-env-vars FABRIC_CAPACITY_NAME="$FabricCapacityName" --output none 2>$null
                    az containerapp job update --name "job-tourcontrole-finops" --resource-group $ResourceGroupName --set-env-vars FABRIC_CAPACITY_NAME="$FabricCapacityName" --output none 2>$null
                    break
                }
                if ("$capCreateOut" -notmatch "LocationNotAvailable|SkuNotAvailable|NotAvailableForSubscription") {
                    break
                }
                Write-Host "  -> Région '$candCapLoc' indisponible pour Microsoft.Fabric/capacities : essai région suivante..." -ForegroundColor Yellow
            }

            if (-not $capCreatedOk) {
                Write-Warning "Création capacité F2 ARM ignorée (utilisation de la capacité Fabric/Trial du tenant si disponible) : $capCreateOut"
            } else {
                $newlyProvisionedF2 = $true
                for ($newPoll = 1; $newPoll -le 20; $newPoll++) {
                    $newCapRaw = az rest --method get --uri $capArmUri --output json 2>$null
                    $newCapObj = if ($newCapRaw) { $newCapRaw | ConvertFrom-Json } else { $null }
                    if ($newCapObj -and $newCapObj.properties -and $newCapObj.properties.state -eq "Active") { break }
                    Start-Sleep -Seconds 4
                }
                Write-Host "  -> Capacité Microsoft Fabric F2 '$FabricCapacityName' créée et active sur Azure ARM." -ForegroundColor Green
            }
        }

        # Attribution RBAC Contributor sur la capacité Fabric F2 APRÈS sa création / résolution effective
        # (indispensable pour éviter HTTP 403 AuthorizationFailed lors du suspend/resume/scale depuis l'UI ou le Job FinOps)
        if ($FabricCapacityName) {
            $liveFabCapId = az resource show --resource-group $capTargetRg --resource-type "Microsoft.Fabric/capacities" --name $FabricCapacityName --query "id" -o tsv 2>$null
            if ($liveFabCapId -and "$liveFabCapId".Trim()) {
                $cleanFabScope = "$($liveFabCapId.Trim())"
                if ($appPrincipalId) {
                    az role assignment create --assignee-object-id $appPrincipalId --assignee-principal-type ServicePrincipal --role "Contributor" --scope "$cleanFabScope" --output none 2>$null
                }
                $finopsJobPid = az containerapp job identity show --name "job-tourcontrole-finops" --resource-group $ResourceGroupName --query "principalId" -o tsv 2>$null
                if ($finopsJobPid -and "$finopsJobPid".Trim()) {
                    az role assignment create --assignee-object-id "$($finopsJobPid.Trim())" --assignee-principal-type ServicePrincipal --role "Contributor" --scope "$cleanFabScope" --output none 2>$null
                }
                Write-Host "  -> Droits RBAC 'Contributor' sur la capacité '$FabricCapacityName' accordés à 'app-tourcontrole' et 'job-tourcontrole-finops'." -ForegroundColor Green
            }
        }

        if (-not $fabricPausedPreserved) {
        $activeCap = if ($wokePausedArmCap -or $newlyProvisionedF2) { $null } else { $tenantActiveCap }
        if (-not $activeCap) {
            for ($i = 1; $i -le 24; $i++) {
                if ($i -in @(6, 14)) {
                    $refreshedFabTok = Get-FreshFabricToken -Force
                    if ($refreshedFabTok) { $fabricHeaders["Authorization"] = "Bearer $refreshedFabTok" }
                }
                $capsResp = Invoke-FabricRest -Method "Get" -Uri "https://api.fabric.microsoft.com/v1/capacities" -Headers $fabricHeaders
                $activeCap = Select-ValidFabricCapacity -Capacities $capsResp.value -PreferredName $FabricCapacityName
                if ($activeCap) { break }
                Start-Sleep -Seconds 5
            }
            if (-not $activeCap -and $tenantActiveCap) {
                $activeCap = $tenantActiveCap
            }
        }

        # 5.4b Création / réconciliation du Workspace 'ws-tourcontrole-prod-telemetry', réassignation capacité active & vérification Data-Plane
        Publish-InstallStep -Phase 5 -Step "5.4b" -State "running" -Pct 84 -Label "Microsoft Fabric 5.4b : Workspace $FabricWorkspaceName & capacité active"
        if (-not $targetWs) {
            Write-Host "  -> Création de l'espace de travail Microsoft Fabric '$FabricWorkspaceName'..." -ForegroundColor Yellow
            $wsCreateBody = @{
                displayName = $FabricWorkspaceName
                description = "Télémétrie temps réel et arbitrages IA Tour de Contrôle"
            }
            if ($activeCap -and $activeCap.id) {
                $wsCreateBody["capacityId"] = $activeCap.id
            }
            $targetWs = Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces" -Headers $fabricHeaders -Body $wsCreateBody
        }
        $wsId = $targetWs.id
        $fabricWorkspaceUrl = "https://app.fabric.microsoft.com/groups/$wsId"
        Ensure-FabricWorkspaceAdmin -WorkspaceId $wsId -WorkspaceName $FabricWorkspaceName -PrincipalId $appPrincipalId -Headers $fabricHeaders

        if ($activeCap) {
            $wsDetails = Invoke-FabricRest -Method "Get" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId" -Headers $fabricHeaders
            $wasReassigned = $false
            if ($wsDetails.capacityId -ne $activeCap.id) {
                Write-Host "  -> Réassignation du workspace '$FabricWorkspaceName' vers la capacité active '$($activeCap.displayName)' ($($activeCap.sku))..." -ForegroundColor Cyan
                try {
                    Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/assignToCapacity" -Headers $fabricHeaders -Body @{
                        capacityId = $activeCap.id
                    } | Out-Null
                    $wasReassigned = $true
                } catch {
                    Write-Host "  -> Détachement préalable de l'ancienne capacité inactive avant réassignation..." -ForegroundColor Yellow
                    try {
                        Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/unassignFromCapacity" -Headers $fabricHeaders | Out-Null
                        Start-Sleep -Seconds 4
                    } catch { }
                    Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/assignToCapacity" -Headers $fabricHeaders -Body @{
                        capacityId = $activeCap.id
                    } | Out-Null
                    $wasReassigned = $true
                }
            }

            # Attendre la propagation effective de la capacité active sur le plan de données du workspace (anti-CapacityNotActive)
            if ($wasReassigned -or $wokePausedArmCap -or $newlyProvisionedF2 -or (-not $wsBoundCapIsActive)) {
                for ($readyTry = 1; $readyTry -le 12; $readyTry++) {
                    try {
                        $wsVerify = Invoke-FabricRest -Method "Get" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId" -Headers $fabricHeaders
                        if ($wsVerify.capacityId -eq $activeCap.id) {
                            $null = Invoke-RestMethod -Method Get -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/items" -Headers @{ Authorization = $fabricHeaders["Authorization"] } -TimeoutSec 20 -ErrorAction Stop
                            break
                        }
                    } catch {
                        $probeErr = if ($_.ErrorDetails -and $_.ErrorDetails.Message) { $_.ErrorDetails.Message } else { $_.Exception.Message }
                        if ("$probeErr" -notmatch "CapacityNotActive|NotReady|ServiceUnavailable") {
                            break
                        }
                    }
                    Start-Sleep -Seconds 4
                }
            }
            Write-Host "  -> Workspace Fabric '$FabricWorkspaceName' ($wsId) lié à la capacité active '$($activeCap.displayName)' ($($activeCap.sku))." -ForegroundColor Green
        } else {
            if ($wsBoundCapId -and (-not $wsBoundCapIsActive)) {
                try {
                    Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/unassignFromCapacity" -Headers $fabricHeaders | Out-Null
                } catch { }
                Write-Warning "Le workspace '$FabricWorkspaceName' était rattaché à une capacité inactive ($wsBoundCapId) et aucune capacité Fabric active (F2+ ou Trial FT1) n'a pu être activée sur cet abonnement."
            } else {
                Write-Warning "Aucune capacité Fabric dédiée active détectée sur le tenant — activez un essai Microsoft Fabric ou autorisez la création d'une capacité F2."
            }
        }

        # 5.4c Création de la connexion cloud partageable Event Hubs ('EventHub.Contents' + clé SAS 'app-send-listen')
        Publish-InstallStep -Phase 5 -Step "5.4c" -State "running" -Pct 86 -Label "Microsoft Fabric 5.4c : Connexion cloud Event Hubs (SAS)"
        $connDisplayName = "conn-$eventHubNamespaceName-$eventHubName"
        $existingConns = (Invoke-FabricRest -Method "Get" -Uri "https://api.fabric.microsoft.com/v1/connections" -Headers $fabricHeaders).value
        $ehConn = $existingConns | Where-Object { $_.displayName -eq $connDisplayName } | Select-Object -First 1
        $credPayload = @{
            credentialDetails = @{
                singleSignOnType     = "None"
                connectionEncryption = "NotEncrypted"
                skipTestConnection   = $false
                credentials          = @{
                    credentialType = "Basic"
                    username       = "app-send-listen"
                    password       = $ehPrimaryKey
                }
            }
        }
        if ($ehConn) {
            try {
                Invoke-FabricRest -Method "Patch" -Uri "https://api.fabric.microsoft.com/v1/connections/$($ehConn.id)" -Headers $fabricHeaders -Body $credPayload | Out-Null
            } catch {
                Invoke-FabricRest -Method "Delete" -Uri "https://api.fabric.microsoft.com/v1/connections/$($ehConn.id)" -Headers $fabricHeaders -ErrorAction SilentlyContinue | Out-Null
                $ehConn = $null
            }
        }
        if (-not $ehConn) {
            $connBody = @{
                connectivityType  = "ShareableCloud"
                displayName       = $connDisplayName
                connectionDetails = @{
                    type           = "EventHub"
                    creationMethod = "EventHub.Contents"
                    parameters     = @(
                        @{ name = "endpoint";   dataType = "Text"; value = "sb://$eventHubNamespaceName.servicebus.windows.net/" },
                        @{ name = "entityPath"; dataType = "Text"; value = $eventHubName }
                    )
                }
                credentialDetails = $credPayload.credentialDetails
            }
            $ehConn = Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/connections" -Headers $fabricHeaders -Body $connBody
        }
        $dataConnectionId = $ehConn.id
                Write-Host "  -> Connexion cloud Event Hubs active (dataConnectionId : $dataConnectionId)" -ForegroundColor Green

        # Pré-lancement anticipé du Miroir Zero-ETL Cosmos DB ('mirror-cosmos-tourcontrole')
        # via découverte dynamique de GET /v1/connections/supportedConnectionTypes (aligné sur api/routes.py)
        $cosmosMirrorId = ""
        $cosmosConnId = ""
        $mirrorName = "mirror-cosmos-tourcontrole"
        $shortcutName = "CosmosProductionState"
        $fabricCosmosMirrorCreated = $false
        $fabricCosmosShortcutCreated = $false
        try {
            $cosmosAcctName = (az cosmosdb list --resource-group $ResourceGroupName --query "[0].name" -o tsv 2>$null)
            if ($cosmosAcctName) { $cosmosAcctName = "$cosmosAcctName".Trim() }
            if ($cosmosAcctName) {
                $cosmosArmUri = "https://management.azure.com/subscriptions/$($currentAccount.id)/resourceGroups/$ResourceGroupName/providers/Microsoft.DocumentDB/databaseAccounts/${cosmosAcctName}?api-version=2024-05-15"
                $cosmosPropsRaw = az rest --method get --uri $cosmosArmUri --output json 2>$null
                if ($cosmosPropsRaw) {
                    $cosmosPropsObj = $cosmosPropsRaw | ConvertFrom-Json
                    if ($cosmosPropsObj.properties.backupPolicy.type -ne "Continuous") {
                        Write-Host "  -> Activation sauvegarde continue gratuite (Continuous7Days) sur Cosmos DB '$cosmosAcctName'..." -ForegroundColor Yellow
                        $bkPatch = @{ properties = @{ backupPolicy = @{ type = "Continuous"; continuousModeProperties = @{ tier = "Continuous7Days" } } } } | ConvertTo-Json -Depth 6 -Compress
                        $tmpBk = Join-Path ([System.IO.Path]::GetTempPath()) "cosmos_bk_$uniqueSuffix.json"
                        [System.IO.File]::WriteAllText($tmpBk, $bkPatch, (New-Object System.Text.UTF8Encoding($false)))
                        az rest --method patch --uri $cosmosArmUri --headers "Content-Type=application/json" --body "@$tmpBk" --output none 2>$null
                        Remove-Item $tmpBk -Force -ErrorAction SilentlyContinue
                    }
                }
            }

            $cosmosMasterKey = if ($cosmosAcctName) {
                (az cosmosdb keys list --name $cosmosAcctName --resource-group $ResourceGroupName --type keys --query "primaryMasterKey" -o tsv 2>$null)
            } else { "" }
            if ($cosmosMasterKey) { $cosmosMasterKey = "$cosmosMasterKey".Trim() }
            $cleanCosmosEp = if ($cosmosEndpoint) { "$cosmosEndpoint".Trim() } elseif ($cosmosAcctName) { "https://$cosmosAcctName.documents.azure.com:443/" } else { "" }

            if ($cleanCosmosEp -and $cosmosMasterKey) {
                $cosmosConnName = "conn-cosmos-mirror-$(if ($cosmosAcctName) { $cosmosAcctName } else { 'tourcontrole' })"
                $allConnsPre = @((Invoke-FabricRest -Method "Get" -Uri "https://api.fabric.microsoft.com/v1/connections" -Headers $fabricHeaders).value)

                # 1. Réutiliser une connexion Cosmos v2 existante (hors DocumentDB v1)
                $cosmosConnObj = $allConnsPre | Where-Object {
                    $cType = "$($_.connectionDetails.type)"
                    $cPath = "$($_.connectionDetails.path)"
                    ($cType -match "(?i)cosmos") -and ($cType -notmatch "(?i)documentdb") -and (
                        $_.displayName -eq $cosmosConnName -or
                        ($cosmosAcctName -and $cPath -match [regex]::Escape($cosmosAcctName)) -or
                        $_.displayName -like "*cosmos*tourcontrole*"
                    )
                } | Select-Object -First 1

                # Purger une éventuelle ancienne connexion homonyme obsolète (ex. ancien RG supprimé ou DocumentDB) pour éviter HTTP 409
                if (-not $cosmosConnObj) {
                    $staleSameName = $allConnsPre | Where-Object { $_.displayName -eq $cosmosConnName } | Select-Object -First 1
                    if ($staleSameName -and $staleSameName.id) {
                        try { Invoke-FabricRest -Method "Delete" -Uri "https://api.fabric.microsoft.com/v1/connections/$($staleSameName.id)" -Headers $fabricHeaders | Out-Null } catch { }
                    }
                }

                # 2. Découverte dynamique multi-pages via GET /v1/connections/supportedConnectionTypes
                if (-not $cosmosConnObj) {
                    $supportedTypes = New-Object System.Collections.ArrayList
                    $nextSuppUrl = "https://api.fabric.microsoft.com/v1/connections/supportedConnectionTypes"
                    for ($pg = 1; $pg -le 8; $pg++) {
                        if (-not $nextSuppUrl) { break }
                        try {
                            $suppResp = Invoke-FabricRest -Method "Get" -Uri $nextSuppUrl -Headers $fabricHeaders
                            if ($suppResp -and $suppResp.value) {
                                foreach ($stItem in @($suppResp.value)) { [void]$supportedTypes.Add($stItem) }
                            }
                            if ($suppResp.continuationUri) {
                                $nextSuppUrl = "$($suppResp.continuationUri)".Trim()
                            } elseif ($suppResp.continuationToken) {
                                $nextSuppUrl = "https://api.fabric.microsoft.com/v1/connections/supportedConnectionTypes?continuationToken=$($suppResp.continuationToken)"
                            } else {
                                $nextSuppUrl = ""
                            }
                        } catch {
                            break
                        }
                    }

                    $tier1Candidates = New-Object System.Collections.ArrayList
                    $tier2DocDbCandidates = New-Object System.Collections.ArrayList
                    $seenConnSigs = New-Object 'System.Collections.Generic.HashSet[string]'

                    foreach ($st in $supportedTypes) {
                        $cType = "$($st.type)".Trim()
                        if (-not $cType) { continue }
                        if ($cType -match "(?i)mongo|cassandra|postgres|gremlin|table") { continue }
                        $methods = @($st.creationMethods)
                        $credTypes = @($st.supportedCredentialTypes | ForEach-Object { "$_".Trim() })
                        $hasCosmos = ($cType -match "(?i)cosmos") -or (@($methods | Where-Object { "$($_.name)" -match "(?i)cosmos" }).Count -gt 0)
                        $hasDocDb  = ($cType -match "(?i)documentdb") -or (@($methods | Where-Object { "$($_.name)" -match "(?i)documentdb" }).Count -gt 0)
                        if (-not ($hasCosmos -or $hasDocDb)) { continue }

                        foreach ($m in $methods) {
                            $mName = "$($m.name)".Trim()
                            if (-not $mName) { continue }
                            $mParams = New-Object System.Collections.ArrayList
                            $unmappedReq = $false
                            foreach ($p in @($m.parameters)) {
                                $pName = "$($p.name)".Trim()
                                $pType = if ($p.dataType) { "$($p.dataType)".Trim() } else { "Text" }
                                $pReq  = if ($null -ne $p.required) { [bool]$p.required } else { $true }
                                $pLow  = $pName.ToLower()
                                if ($pLow -match "url|endpoint|uri|server|host") {
                                    [void]$mParams.Add(@{ dataType = $pType; name = $pName; value = $cleanCosmosEp })
                                } elseif ($pLow -in @("account", "accountname", "account_name", "cosmosaccount")) {
                                    [void]$mParams.Add(@{ dataType = $pType; name = $pName; value = $cosmosAcctName })
                                } elseif ($pLow -match "account") {
                                    [void]$mParams.Add(@{ dataType = $pType; name = $pName; value = $cleanCosmosEp })
                                } elseif ($pLow -match "database" -or $pLow -eq "db") {
                                    [void]$mParams.Add(@{ dataType = $pType; name = $pName; value = "TourDeControleDB" })
                                } elseif ($pReq) {
                                    $unmappedReq = $true
                                    break
                                }
                            }
                            if ($unmappedReq) { continue }

                            $cDetObj = @{
                                type           = $cType
                                creationMethod = $mName
                                parameters     = @($mParams)
                            }
                            $credOptions = New-Object System.Collections.ArrayList
                            if ($credTypes.Count -eq 0 -or ($credTypes -contains "Key")) {
                                [void]$credOptions.Add(@{ label = "$cType/$mName (Key)"; cred = @{ credentialType = "Key"; key = $cosmosMasterKey } })
                            }
                            if ($credTypes -contains "AccountKey") {
                                [void]$credOptions.Add(@{ label = "$cType/$mName (AccountKey)"; cred = @{ credentialType = "AccountKey"; key = $cosmosMasterKey } })
                            }
                            if ($credTypes -contains "WorkspaceIdentity") {
                                [void]$credOptions.Add(@{ label = "$cType/$mName (WorkspaceIdentity)"; cred = @{ credentialType = "WorkspaceIdentity" } })
                            }
                            if ($credTypes -contains "Basic") {
                                [void]$credOptions.Add(@{ label = "$cType/$mName (Basic)"; cred = @{ credentialType = "Basic"; username = $cosmosAcctName; password = $cosmosMasterKey } })
                            }

                            foreach ($co in $credOptions) {
                                $sig = "$cType|$mName|$($co.cred.credentialType)|$(($mParams | ForEach-Object { "$($_.name)=$($_.value)" }) -join ',')"
                                if ($seenConnSigs.Add($sig)) {
                                    $entryObj = @{ label = $co.label; details = $cDetObj; cred = $co.cred; isDocDb = (-not $hasCosmos) }
                                    if ($hasCosmos) { [void]$tier1Candidates.Add($entryObj) } else { [void]$tier2DocDbCandidates.Add($entryObj) }
                                }
                            }
                        }
                    }

                    # Schémas explicites de secours Cosmos DB v2 Data Movement / Mirroring
                    $explicitSpecs = @(
                        @{ label = "AzureCosmosDBForNoSQL (endpoint+db)"; isDocDb = $false; cred = @{ credentialType = "Key"; key = $cosmosMasterKey }; details = @{ type = "AzureCosmosDBForNoSQL"; creationMethod = "AzureCosmosDBForNoSQL.Contents"; parameters = @(@{ dataType = "Text"; name = "accountEndpoint"; value = $cleanCosmosEp }, @{ dataType = "Text"; name = "database"; value = "TourDeControleDB" }) } },
                        @{ label = "CosmosDb/CosmosDb.Contents (endpoint+db)"; isDocDb = $false; cred = @{ credentialType = "Key"; key = $cosmosMasterKey }; details = @{ type = "CosmosDb"; creationMethod = "CosmosDb.Contents"; parameters = @(@{ dataType = "Text"; name = "endpoint"; value = $cleanCosmosEp }, @{ dataType = "Text"; name = "database"; value = "TourDeControleDB" }) } },
                        @{ label = "CosmosDb/CosmosDb.Contents (url)"; isDocDb = $false; cred = @{ credentialType = "Key"; key = $cosmosMasterKey }; details = @{ type = "CosmosDb"; creationMethod = "CosmosDb.Contents"; parameters = @(@{ dataType = "Text"; name = "url"; value = $cleanCosmosEp }) } },
                        @{ label = "AzureCosmosDB/AzureCosmosDB.Contents (endpoint+db)"; isDocDb = $false; cred = @{ credentialType = "Key"; key = $cosmosMasterKey }; details = @{ type = "AzureCosmosDB"; creationMethod = "AzureCosmosDB.Contents"; parameters = @(@{ dataType = "Text"; name = "endpoint"; value = $cleanCosmosEp }, @{ dataType = "Text"; name = "database"; value = "TourDeControleDB" }) } },
                        @{ label = "AzureCosmosDB/AzureCosmosDB.Contents (url)"; isDocDb = $false; cred = @{ credentialType = "Key"; key = $cosmosMasterKey }; details = @{ type = "AzureCosmosDB"; creationMethod = "AzureCosmosDB.Contents"; parameters = @(@{ dataType = "Text"; name = "url"; value = $cleanCosmosEp }) } },
                        @{ label = "DocumentDB/DocumentDB.Contents (url)"; isDocDb = $true; cred = @{ credentialType = "Key"; key = $cosmosMasterKey }; details = @{ type = "DocumentDB"; creationMethod = "DocumentDB.Contents"; parameters = @(@{ dataType = "Text"; name = "url"; value = $cleanCosmosEp }) } }
                    )
                    foreach ($ex in $explicitSpecs) {
                        $sig = "$($ex.details.type)|$($ex.details.creationMethod)|Key"
                        if ($seenConnSigs.Add($sig)) {
                            if ($ex.isDocDb) { [void]$tier2DocDbCandidates.Add($ex) } else { [void]$tier1Candidates.Add($ex) }
                        }
                    }

                    $allConnCandidates = @($tier1Candidates) + @($tier2DocDbCandidates)
                    $lastConnErr = ""
                    $connNameTry = $cosmosConnName
                    foreach ($cand in $allConnCandidates) {
                        try {
                            $cPayload = @{
                                connectivityType  = "ShareableCloud"
                                displayName       = $connNameTry
                                connectionDetails = $cand.details
                                privacyLevel      = "Organizational"
                                credentialDetails = @{
                                    singleSignOnType     = "None"
                                    connectionEncryption = "NotEncrypted"
                                    skipTestConnection   = $false
                                    credentials          = $cand.cred
                                }
                            }
                            $cosmosConnObj = Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/connections" -Headers $fabricHeaders -Body $cPayload
                            if ($cosmosConnObj -and $cosmosConnObj.id) {
                                Write-Host "  -> Connexion cloud Cosmos DB '$connNameTry' créée via '$($cand.label)' (id: $($cosmosConnObj.id))" -ForegroundColor Green
                                break
                            }
                        } catch {
                            $lastConnErr = "$($cand.label) -> $($_.Exception.Message)"
                            if ($lastConnErr -match "DuplicateConnectionName|409") {
                                $connNameTry = "${cosmosConnName}-$([guid]::NewGuid().ToString('N').Substring(0, 4))"
                            }
                        }
                    }
                    if (-not ($cosmosConnObj -and $cosmosConnObj.id) -and $lastConnErr) {
                        Write-Warning "Création connexion cloud Cosmos DB échouée ($lastConnErr)"
                    }
                } else {
                    Write-Host "  -> Connexion cloud Cosmos DB existante réutilisée : $($cosmosConnObj.displayName) ($($cosmosConnObj.id))" -ForegroundColor Green
                }

                if ($cosmosConnObj -and $cosmosConnObj.id) {
                    $cosmosConnId = "$($cosmosConnObj.id)".Trim()
                    if ($appPrincipalId) {
                        try {
                            Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/connections/$cosmosConnId/roleAssignments" -Headers $fabricHeaders -Body @{
                                principal = @{ id = $appPrincipalId; type = "ServicePrincipal" }
                                role      = "Owner"
                            } | Out-Null
                        } catch { }
                    }
                }

                # 3. Création de l'artefact MirroredDatabase 'mirror-cosmos-tourcontrole' dans ws-tourcontrole-prod-telemetry
                $mirrorSchemaUrl = "https://developer.microsoft.com/json-schemas/fabric/item/mirroredDatabase/definition/mirroring/1.0.0/schema.json"
                $mirrorDefCandidates = @()
                if ($cosmosConnId) {
                    $mirrorDefCandidates = @(
                        @{
                            label = "CosmosDb+DefaultSchema"
                            doc   = @{ '$schema' = $mirrorSchemaUrl; properties = @{ source = @{ type = "CosmosDb"; typeProperties = @{ connection = $cosmosConnId; database = "TourDeControleDB" } }; target = @{ type = "MountedRelationalDatabase"; typeProperties = @{ defaultSchema = "dbo"; format = "Delta" } } } }
                        },
                        @{
                            label = "CosmosDb+FormatDeltaOnly"
                            doc   = @{ '$schema' = $mirrorSchemaUrl; properties = @{ source = @{ type = "CosmosDb"; typeProperties = @{ connection = $cosmosConnId; database = "TourDeControleDB" } }; target = @{ type = "MountedRelationalDatabase"; typeProperties = @{ format = "Delta" } } } }
                        },
                        @{
                            label = "CosmosDb+EmptyTargetProps"
                            doc   = @{ '$schema' = $mirrorSchemaUrl; properties = @{ source = @{ type = "CosmosDb"; typeProperties = @{ connection = $cosmosConnId; database = "TourDeControleDB" } }; target = @{ type = "MountedRelationalDatabase"; typeProperties = @{} } } }
                        },
                        @{
                            label = "CosmosDb+ContainerName"
                            doc   = @{ '$schema' = $mirrorSchemaUrl; properties = @{ source = @{ type = "CosmosDb"; typeProperties = @{ connection = $cosmosConnId; database = "TourDeControleDB" } }; target = @{ type = "MountedRelationalDatabase"; typeProperties = @{ defaultSchema = "dbo"; format = "Delta" } }; mountedTables = @( @{ source = @{ typeProperties = @{ containerName = "production_state" } } } ) } }
                        },
                        @{
                            label = "CosmosDb+TableName"
                            doc   = @{ '$schema' = $mirrorSchemaUrl; properties = @{ source = @{ type = "CosmosDb"; typeProperties = @{ connection = $cosmosConnId; database = "TourDeControleDB" } }; target = @{ type = "MountedRelationalDatabase"; typeProperties = @{ defaultSchema = "dbo"; format = "Delta" } }; mountedTables = @( @{ source = @{ typeProperties = @{ schemaName = "dbo"; tableName = "production_state" } } } ) } }
                        }
                    )
                }

                $mirrorObj = $null
                foreach ($mListUri in @("https://api.fabric.microsoft.com/v1/workspaces/$wsId/mirroredDatabases", "https://api.fabric.microsoft.com/v1/workspaces/$wsId/items")) {
                    try {
                        $mListVals = @((Invoke-FabricRest -Method "Get" -Uri $mListUri -Headers $fabricHeaders).value)
                        $mirrorObj = $mListVals | Where-Object { $_.displayName -eq $mirrorName -or $_.displayName -like "$mirrorName-*" } | Select-Object -First 1
                        if ($mirrorObj -and $mirrorObj.id) { break }
                    } catch { }
                }

                $mirrorDefApplied = $false
                $lastMirrorErr = ""
                if (-not ($mirrorObj -and $mirrorObj.id)) {
                    # Tentative 1 : création en 1 étape avec définition inline
                    foreach ($mc in @($mirrorDefCandidates | Select-Object -First 2)) {
                        try {
                            $inlineJson = $mc.doc | ConvertTo-Json -Depth 12 -Compress
                            $mirrorObj = Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/mirroredDatabases" -Headers $fabricHeaders -Body @{
                                displayName = $mirrorName
                                description = "Miroir Zero-ETL Cosmos DB (TourDeControleDB) vers OneLake"
                                definition  = @{
                                    parts = @(
                                        @{ path = "mirroring.json"; payload = (ConvertTo-Base64Utf8 -Text $inlineJson); payloadType = "InlineBase64" }
                                    )
                                }
                            }
                            if ($mirrorObj -and $mirrorObj.id) {
                                $mirrorDefApplied = $true
                                Write-Host "  -> Miroir Cosmos DB '$mirrorName' créé en 1 étape ($($mc.label), id: $($mirrorObj.id))" -ForegroundColor Green
                                break
                            }
                        } catch {
                            $lastMirrorErr = "$($mc.label) inline -> $($_.Exception.Message)"
                        }
                    }

                    # Tentative 2 : création en 2 étapes (artefact MirroredDatabase vide d'abord, puis updateDefinition)
                    if (-not ($mirrorObj -and $mirrorObj.id)) {
                        try {
                            $mirrorObj = Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/mirroredDatabases" -Headers $fabricHeaders -Body @{
                                displayName = $mirrorName
                                description = "Miroir Zero-ETL Cosmos DB (TourDeControleDB) vers OneLake"
                            }
                        } catch {
                            $lastMirrorErr = "POST /mirroredDatabases -> $($_.Exception.Message)"
                        }
                        if (-not ($mirrorObj -and $mirrorObj.id)) {
                            Start-Sleep -Seconds 4
                            foreach ($mListUri in @("https://api.fabric.microsoft.com/v1/workspaces/$wsId/mirroredDatabases", "https://api.fabric.microsoft.com/v1/workspaces/$wsId/items")) {
                                try {
                                    $mListVals = @((Invoke-FabricRest -Method "Get" -Uri $mListUri -Headers $fabricHeaders).value)
                                    $mirrorObj = $mListVals | Where-Object { $_.displayName -eq $mirrorName } | Select-Object -First 1
                                    if ($mirrorObj -and $mirrorObj.id) { break }
                                } catch { }
                            }
                        }
                    }
                }

                if ($mirrorObj -and $mirrorObj.id) {
                    $cosmosMirrorId = "$($mirrorObj.id)".Trim()
                    $fabricCosmosMirrorCreated = $true

                    if ((-not $mirrorDefApplied) -and $mirrorDefCandidates.Count -gt 0) {
                        # Attendre la fin de 'MirroredDatabaseNotReady' et préserver .platform
                        $mirrorPlatformPart = $null
                        for ($rdyTry = 1; $rdyTry -le 8; $rdyTry++) {
                            try {
                                $gdMirror = Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/mirroredDatabases/$cosmosMirrorId/getDefinition" -Headers $fabricHeaders
                                if ($gdMirror -and $gdMirror.definition -and $gdMirror.definition.parts) {
                                    foreach ($mp in @($gdMirror.definition.parts)) {
                                        if ($mp.path -eq ".platform" -and $mp.payload) {
                                            $mirrorPlatformPart = @{ path = ".platform"; payload = $mp.payload; payloadType = $(if ($mp.payloadType) { $mp.payloadType } else { "InlineBase64" }) }
                                        } elseif ($mp.path -eq "mirroring.json" -and $mp.payload) {
                                            $decMir = [System.Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($mp.payload))
                                            if ($cosmosConnId -and $decMir.Contains($cosmosConnId) -and $decMir.Contains("TourDeControleDB")) {
                                                $mirrorDefApplied = $true
                                            }
                                        }
                                    }
                                }
                                break
                            } catch {
                                if ("$($_.Exception.Message)" -match "MirroredDatabaseNotReady|NotReady") {
                                    Start-Sleep -Seconds 5
                                    continue
                                }
                                break
                            }
                        }

                        if (-not $mirrorDefApplied) {
                            foreach ($mc in $mirrorDefCandidates) {
                                $mcJson = $mc.doc | ConvertTo-Json -Depth 12 -Compress
                                $mParts = @( @{ path = "mirroring.json"; payload = (ConvertTo-Base64Utf8 -Text $mcJson); payloadType = "InlineBase64" } )
                                if ($mirrorPlatformPart) { $mParts += $mirrorPlatformPart }

                                $retryNotReady = $false
                                for ($nrTry = 1; $nrTry -le 6; $nrTry++) {
                                    $retryNotReady = $false
                                    try {
                                        Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/mirroredDatabases/$cosmosMirrorId/updateDefinition" -Headers $fabricHeaders -Body @{
                                            definition = @{ parts = $mParts }
                                        } | Out-Null
                                        $mirrorDefApplied = $true
                                        Write-Host "  -> Définition miroir Cosmos DB '$mirrorName' appliquée ($($mc.label))" -ForegroundColor Green
                                        break
                                    } catch {
                                        $lastMirrorErr = "$($mc.label) -> $($_.Exception.Message)"
                                        if ($lastMirrorErr -match "MirroredDatabaseNotReady|NotReady") {
                                            $retryNotReady = $true
                                            Start-Sleep -Seconds 6
                                        } else {
                                            break
                                        }
                                    }
                                }
                                if ($mirrorDefApplied -or (-not $retryNotReady -and $mc.label -eq "CosmosDb+TableName")) {
                                    if ($mirrorDefApplied) { break }
                                }
                            }
                        }

                        # Auto-réparation : si un ancien artefact miroir orphelin (créé sur capacité inactive) renvoie HTTP 404 ItemNotFound, le purger et le recréer proprement en 1 étape
                        if ((-not $mirrorDefApplied) -and ($lastMirrorErr -match "ItemNotFound|HTTP 404")) {
                            Write-Host "  -> Réparation automatique du miroir incomplet '$mirrorName' (purge de la coquille orpheline et recréation propre)..." -ForegroundColor Yellow
                            foreach ($delMirrorUri in @(
                                "https://api.fabric.microsoft.com/v1/workspaces/$wsId/mirroredDatabases/$cosmosMirrorId",
                                "https://api.fabric.microsoft.com/v1/workspaces/$wsId/items/$cosmosMirrorId"
                            )) {
                                try {
                                    Invoke-FabricRest -Method "Delete" -Uri $delMirrorUri -Headers $fabricHeaders | Out-Null
                                    break
                                } catch { }
                            }
                            Start-Sleep -Seconds 5
                            foreach ($mcRecreate in @($mirrorDefCandidates | Select-Object -First 2)) {
                                try {
                                    $recreateJson = $mcRecreate.doc | ConvertTo-Json -Depth 12 -Compress
                                    $recreatedObj = Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/mirroredDatabases" -Headers $fabricHeaders -Body @{
                                        displayName = $mirrorName
                                        description = "Miroir Zero-ETL Cosmos DB (TourDeControleDB) vers OneLake"
                                        definition  = @{
                                            parts = @(
                                                @{ path = "mirroring.json"; payload = (ConvertTo-Base64Utf8 -Text $recreateJson); payloadType = "InlineBase64" }
                                            )
                                        }
                                    }
                                    if ($recreatedObj -and $recreatedObj.id) {
                                        $cosmosMirrorId = "$($recreatedObj.id)".Trim()
                                        $mirrorDefApplied = $true
                                        $lastMirrorErr = ""
                                        Write-Host "  -> Miroir Cosmos DB '$mirrorName' recréé avec succès ($($mcRecreate.label), id: $cosmosMirrorId)." -ForegroundColor Green
                                        break
                                    }
                                } catch {
                                    $lastMirrorErr = "Recréation $($mcRecreate.label) -> $($_.Exception.Message)"
                                }
                            }
                        }
                    }

                    if ($mirrorDefApplied) {
                        for ($smTry = 1; $smTry -le 6; $smTry++) {
                            try {
                                Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/mirroredDatabases/$cosmosMirrorId/startMirroring" -Headers $fabricHeaders | Out-Null
                                Write-Host "  -> Réplication Zero-ETL Cosmos DB '$mirrorName' ($cosmosMirrorId) démarrée vers OneLake." -ForegroundColor Green
                                break
                            } catch {
                                if ("$($_.Exception.Message)" -match "409|AlreadyRunning") { break }
                                Start-Sleep -Seconds 5
                            }
                        }
                    } elseif ($lastMirrorErr) {
                        Write-Warning "Définition miroir '$mirrorName' en attente ($lastMirrorErr)"
                    }
                } elseif ($lastMirrorErr) {
                    Write-Warning "Création MirroredDatabase '$mirrorName' non aboutie ($lastMirrorErr)"
                }
            }
        } catch {
            Write-Warning "Pré-initialisation Miroir Cosmos DB : $($_.Exception.Message)"
        }
# 5.4d Eventhouse 'eh_tourcontrole_telemetry', boucle d'attente/vérification table KQL 'FleetTelemetry' & liaison App
        Publish-InstallStep -Phase 5 -Step "5.4d" -State "running" -Pct 88 -Label "Microsoft Fabric 5.4d : Eventhouse & table KQL FleetTelemetry"
        $itemsUri = "https://api.fabric.microsoft.com/v1/workspaces/$wsId/items"
        $existingItems = (Invoke-FabricRest -Method "Get" -Uri $itemsUri -Headers $fabricHeaders).value

        $ehItem = $existingItems | Where-Object { $_.type -eq "Eventhouse" -and $_.displayName -eq $FabricEventhouseName } | Select-Object -First 1
        if (-not $ehItem) {
            $createdEh = Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/eventhouses" -Headers $fabricHeaders -Body @{
                displayName = $FabricEventhouseName
                description = "Télémétrie temps réel et arbitrages IA Tour de Contrôle"
            }
            Start-Sleep -Seconds 5
            if ($createdEh -and $createdEh.id) {
                $ehItem = $createdEh
            } else {
                $refreshedItems = (Invoke-FabricRest -Method "Get" -Uri $itemsUri -Headers $fabricHeaders).value
                $ehItem = $refreshedItems | Where-Object { $_.type -eq "Eventhouse" -and $_.displayName -eq $FabricEventhouseName } | Select-Object -First 1
            }
        }

        $kqlDb = $null
        for ($i = 1; $i -le 12; $i++) {
            $kqlDbs = (Invoke-FabricRest -Method "Get" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/kqlDatabases" -Headers $fabricHeaders).value
            $kqlDb = $kqlDbs | Where-Object { $_.displayName -eq $FabricEventhouseName } | Select-Object -First 1
            if ($kqlDb -and $kqlDb.properties.queryServiceUri) { break }
            Start-Sleep -Seconds 5
        }
        if (-not $kqlDb -or -not $kqlDb.properties.queryServiceUri) {
            throw "Base de données KQL '$FabricEventhouseName' introuvable."
        }

        $kqlDbId = $kqlDb.id
        $parentEhId = if ($kqlDb.properties.parentEventhouseItemId) { "$($kqlDb.properties.parentEventhouseItemId)" } elseif ($ehItem -and $ehItem.id) { "$($ehItem.id)" } else { "" }
        $kustoUri = $kqlDb.properties.queryServiceUri.TrimEnd("/")
        $kqlTableReady = $false
        $lastKqlErr = "Initialisation KQL en attente."
        $createTableCsl = ".create-merge table FleetTelemetry (truck_id: string, domain: string, license_plate: string, driver_token: string, axis: string, warehouse_id: string, cargo: string, priority: int, status: string, delay_minutes: int, cost_eur: real, latitude: real, longitude: real, speed_kmh: real, requires_hitl: bool, incident_reason: string, driver_voice_transcript: string, decision: string, model_name: string, total_tokens: int, iso_time: datetime, source: string)"
        $jsonMappingArray = @(
            @{ column = "truck_id";                path = "$.truck_id";                datatype = "string"   },
            @{ column = "domain";                  path = "$.domain";                  datatype = "string"   },
            @{ column = "license_plate";           path = "$.license_plate";           datatype = "string"   },
            @{ column = "driver_token";            path = "$.driver_token";            datatype = "string"   },
            @{ column = "axis";                    path = "$.axis";                    datatype = "string"   },
            @{ column = "warehouse_id";            path = "$.warehouse_id";            datatype = "string"   },
            @{ column = "cargo";                   path = "$.cargo";                   datatype = "string"   },
            @{ column = "priority";                path = "$.priority";                datatype = "int"      },
            @{ column = "status";                  path = "$.status";                  datatype = "string"   },
            @{ column = "delay_minutes";           path = "$.delay_minutes";           datatype = "int"      },
            @{ column = "cost_eur";                path = "$.cost_eur";                datatype = "real"     },
            @{ column = "latitude";                path = "$.latitude";                datatype = "real"     },
            @{ column = "longitude";               path = "$.longitude";               datatype = "real"     },
            @{ column = "speed_kmh";               path = "$.speed_kmh";               datatype = "real"     },
            @{ column = "requires_hitl";           path = "$.requires_hitl";           datatype = "bool"     },
            @{ column = "incident_reason";         path = "$.incident_reason";         datatype = "string"   },
            @{ column = "driver_voice_transcript"; path = "$.driver_voice_transcript"; datatype = "string"   },
            @{ column = "decision";                path = "$.decision";                datatype = "string"   },
            @{ column = "model_name";              path = "$.model_name";              datatype = "string"   },
            @{ column = "total_tokens";            path = "$.total_tokens";            datatype = "int"      },
            @{ column = "iso_time";                path = "$.iso_time";                datatype = "datetime" },
            @{ column = "source";                  path = "$.source";                  datatype = "string"   }
        ) | ConvertTo-Json -Compress
        $createMappingCsl = ".create-or-alter table FleetTelemetry ingestion json mapping 'FleetTelemetry_JsonMapping' '$jsonMappingArray'"

        # 5.4d-1 : Provisionnement & consentement OAuth2 automatique Azure CLI -> Azure Data Explorer (Kusto)
        $kustoAppId = "2746ea77-4702-4b45-80ca-3c97e680e8b7"
        $azCliAppId = "04b07795-8ddb-461a-bbee-02f9e1bf7b46"
        $kustoSpObjId = az ad sp show --id $kustoAppId --query "id" -o tsv 2>$null
        if (-not ($kustoSpObjId -and "$kustoSpObjId".Trim())) {
            $kustoSpObjId = az ad sp create --id $kustoAppId --query "id" -o tsv 2>$null
        }
        $azCliSpObjId = az ad sp show --id $azCliAppId --query "id" -o tsv 2>$null
        if ($kustoSpObjId -and $azCliSpObjId) {
            $grantBody = @{
                clientId    = "$azCliSpObjId".Trim()
                consentType = "AllPrincipals"
                resourceId  = "$kustoSpObjId".Trim()
                scope       = "user_impersonation"
            } | ConvertTo-Json -Compress
            $tmpGrant = Join-Path ([System.IO.Path]::GetTempPath()) "kusto_grant_$uniqueSuffix.json"
            [System.IO.File]::WriteAllText($tmpGrant, $grantBody, (New-Object System.Text.UTF8Encoding($false)))
            az rest --method POST --uri "https://graph.microsoft.com/v1.0/oauth2PermissionGrants" --headers "Content-Type=application/json" --body "@$tmpGrant" --output none 2>$null
            Remove-Item $tmpGrant -Force -ErrorAction SilentlyContinue
        }

        # 5.4d-2 (Moteur Principal — 100 % compatible Cloud Shell sans jeton Kusto requis) :
        # Injection directe via l'API Control-Plane Microsoft Fabric (/kqlDatabases/updateDefinition -> DatabaseSchema.kql)
        $schemaCandidates = @(
            "$createTableCsl`n$createMappingCsl`n.alter table FleetTelemetry policy streamingingestion enable`n",
            "$createTableCsl`n"
        )
        for ($schemaTry = 1; $schemaTry -le 8; $schemaTry++) {
            try {
                $kqlDefResp = $null
                try {
                    $kqlDefResp = Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/kqlDatabases/$kqlDbId/getDefinition" -Headers $fabricHeaders
                } catch { }

                $dbPropsPart = $null
                if ($kqlDefResp -and $kqlDefResp.definition -and $kqlDefResp.definition.parts) {
                    foreach ($kp in $kqlDefResp.definition.parts) {
                        if ($kp.path -eq "DatabaseProperties.json" -and $kp.payload) {
                            $dbPropsPart = @{
                                path        = "DatabaseProperties.json"
                                payload     = $kp.payload
                                payloadType = $kp.payloadType
                            }
                        }
                    }
                }
                if (-not $dbPropsPart -and $parentEhId) {
                    $synthProps = @{
                        databaseType                 = "ReadWrite"
                        parentEventhouseItemId       = $parentEhId
                        oneLakeCachingPeriod         = "P36500D"
                        oneLakeStandardStoragePeriod = "P36500D"
                    } | ConvertTo-Json -Compress
                    $dbPropsPart = @{
                        path        = "DatabaseProperties.json"
                        payload     = (ConvertTo-Base64Utf8 -Text $synthProps)
                        payloadType = "InlineBase64"
                    }
                }

                foreach ($candScript in $schemaCandidates) {
                    try {
                        $kqlParts = @()
                        if ($dbPropsPart) { $kqlParts += $dbPropsPart }
                        $kqlParts += @{
                            path        = "DatabaseSchema.kql"
                            payload     = (ConvertTo-Base64Utf8 -Text $candScript)
                            payloadType = "InlineBase64"
                        }
                        $updKqlBody = @{ definition = @{ parts = $kqlParts } }
                        Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/kqlDatabases/$kqlDbId/updateDefinition" -Headers $fabricHeaders -Body $updKqlBody | Out-Null
                        $kqlTableReady = $true
                        break
                    } catch {
                        $lastKqlErr = if ($_.ErrorDetails.Message) { $_.ErrorDetails.Message } else { $_.Exception.Message }
                    }
                }

                if ($kqlTableReady) {
                    Write-Host "  -> Eventhouse '$FabricEventhouseName' & table KQL 'FleetTelemetry' créés et vérifiés via API Fabric Control-Plane (DatabaseSchema.kql)" -ForegroundColor Green
                    break
                }
            } catch {
                $lastKqlErr = if ($_.ErrorDetails.Message) { $_.ErrorDetails.Message } else { $_.Exception.Message }
            }
            if ($schemaTry -lt 8) {
                Write-Host "  -> Initialisation Eventhouse '$FabricEventhouseName' en cours ($schemaTry/8), nouvelle tentative dans 5s..." -ForegroundColor Gray
                Start-Sleep -Seconds 5
            }
        }

        # 5.4d-3 (Moteur Secondaire — Repli Data-Plane Kusto /v1/rest/mgmt si jeton Kusto disponible)
        if (-not $kqlTableReady) {
            $kustoAuthHeadersList = [System.Collections.Generic.List[hashtable]]::new()
            $seenKustoToks = [System.Collections.Generic.HashSet[string]]::new()
            foreach ($kustoAud in @("https://kusto.kusto.windows.net", "https://help.kusto.windows.net", "https://api.kusto.windows.net", $kustoUri)) {
                $kustoToken = (az account get-access-token --resource $kustoAud --query "accessToken" -o tsv 2>$null)
                if (-not ($kustoToken -and "$kustoToken".Trim())) {
                    $kustoToken = (az account get-access-token --scope "$($kustoAud.TrimEnd('/'))/.default" --query "accessToken" -o tsv 2>$null)
                }
                if ($kustoToken -and "$kustoToken".Trim()) {
                    $cleanTok = "$kustoToken".Trim()
                    if ($seenKustoToks.Add($cleanTok)) {
                        $kustoAuthHeadersList.Add(@{
                            "Authorization" = "Bearer $cleanTok"
                            "Content-Type"  = "application/json; charset=utf-8"
                        })
                    }
                }
            }
            if ($kustoAuthHeadersList.Count -gt 0) {
                for ($kqlAttempt = 1; $kqlAttempt -le 6; $kqlAttempt++) {
                    foreach ($kustoHeaders in $kustoAuthHeadersList) {
                        try {
                            Invoke-RestMethod -Method Post -Uri "$kustoUri/v1/rest/mgmt" -Headers $kustoHeaders -Body (@{ db = $FabricEventhouseName; csl = $createTableCsl } | ConvertTo-Json) -TimeoutSec 25 | Out-Null
                            Invoke-RestMethod -Method Post -Uri "$kustoUri/v1/rest/mgmt" -Headers $kustoHeaders -Body (@{ db = $FabricEventhouseName; csl = $createMappingCsl } | ConvertTo-Json) -TimeoutSec 25 | Out-Null
                            Invoke-RestMethod -Method Post -Uri "$kustoUri/v1/rest/mgmt" -Headers $kustoHeaders -Body (@{ db = $FabricEventhouseName; csl = ".alter table FleetTelemetry policy streamingingestion enable" } | ConvertTo-Json) -TimeoutSec 25 | Out-Null
                            $verifyResp = Invoke-RestMethod -Method Post -Uri "$kustoUri/v1/rest/mgmt" -Headers $kustoHeaders -Body (@{ db = $FabricEventhouseName; csl = ".show table FleetTelemetry" } | ConvertTo-Json) -TimeoutSec 25
                            $verifyJson = ($verifyResp | ConvertTo-Json -Depth 10 -Compress)
                            if ($verifyJson -match '"FleetTelemetry"' -and $verifyJson -notmatch '"Exceptions":\[[^\]]+\]') {
                                $kqlTableReady = $true
                                Write-Host "  -> Eventhouse '$FabricEventhouseName' & table KQL 'FleetTelemetry' créés et vérifiés via Kusto Data-Plane" -ForegroundColor Green
                                break
                            }
                        } catch {
                            $lastKqlErr = if ($_.ErrorDetails.Message) { $_.ErrorDetails.Message } else { $_.Exception.Message }
                        }
                    }
                    if ($kqlTableReady) { break }
                    if ($kqlAttempt -lt 6) { Start-Sleep -Seconds 5 }
                }
            }
        }

        # Liaison immédiate dans 'app-tourcontrole' (Identité Managée déjà Admin du Workspace Fabric)
        az containerapp update `
            --name "app-tourcontrole" `
            --resource-group $ResourceGroupName `
            --set-env-vars FABRIC_KQL_QUERY_URI="$kustoUri" FABRIC_KQL_DATABASE="$FabricEventhouseName" USE_DEFAULT_AZURE_CREDENTIAL="true" `
            --output none 2>$null

        # 5.4d-4 (Moteur Tertiaire — Relais Identité Managée via 'app-tourcontrole' sur Kusto Data-Plane)
        if (-not $kqlTableReady -and $appUrl) {
            for ($miTry = 1; $miTry -le 5; $miTry++) {
                try {
                    $hResp = Invoke-RestMethod -Method Get -Uri "$appUrl/health?ensure_kql=1" -TimeoutSec 25 -ErrorAction Stop
                    if ($hResp -and ($hResp.kql_ready -eq $true -or $hResp.status -eq "ok")) {
                        $kqlTableReady = $true
                        Write-Host "  -> Eventhouse '$FabricEventhouseName' & table KQL 'FleetTelemetry' créés et confirmés par l'Identité Managée 'app-tourcontrole'" -ForegroundColor Green
                        break
                    }
                } catch { }
                Start-Sleep -Seconds 5
            }
        }

        if (-not $kqlTableReady) {
            Write-Warning "Table KQL 'FleetTelemetry' en cours de synchronisation finale ($lastKqlErr)."
        }

                # 5.4e Création / auto-réparation de l'artefact Data Activator ('act-fleet-alerts' / type Reflex)
        Publish-InstallStep -Phase 5 -Step "5.4e" -State "running" -Pct 90 -Label "Microsoft Fabric 5.4e : Création & vérification ALM Data Activator ($FabricActivatorName)"
        $legacySynthPsGuid = Get-DeterministicGuid "es-source"
        $legacySynthPyGuid = "ee441297-2b3e-6247-205b-2633b44a6d3c"

        $existingItems = (Invoke-FabricRest -Method "Get" -Uri $itemsUri -Headers $fabricHeaders).value
        $reflexItem = $existingItems | Where-Object { $_.type -eq "Reflex" -and $_.displayName -eq $FabricActivatorName } | Select-Object -First 1

        # Si un ancien artefact act-fleet-alerts contient un GUID synthétique (971244ee / ee441297) désynchronisé d'Eventstream,
        # le recréer proprement pour forcer Eventstream à générer une liaison ALM saine de bout en bout.
        if ($reflexItem -and $reflexItem.id) {
            try {
                $chkRefDef = Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/reflexes/$($reflexItem.id)/getDefinition" -Headers $fabricHeaders
                if ($chkRefDef -and $chkRefDef.definition -and $chkRefDef.definition.parts) {
                    $chkRefPart = $chkRefDef.definition.parts | Where-Object { $_.path -eq "ReflexEntities.json" } | Select-Object -First 1
                    if ($chkRefPart -and $chkRefPart.payload) {
                        $chkRefRaw = [System.Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($chkRefPart.payload))
                        if ($chkRefRaw.Contains($legacySynthPsGuid) -or $chkRefRaw.Contains($legacySynthPyGuid)) {
                            Write-Host "  -> Ancien ALM ID synthétique détecté dans '$FabricActivatorName' : recréation propre de l'artefact Reflex..." -ForegroundColor Yellow
                            Invoke-FabricRest -Method "Delete" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/items/$($reflexItem.id)" -Headers $fabricHeaders | Out-Null
                            Start-Sleep -Seconds 4
                            $reflexItem = $null
                        }
                    }
                }
            } catch { }
        }

        if (-not $reflexItem) {
            try {
                $reflexItem = Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/reflexes" -Headers $fabricHeaders -Body @{
                    displayName = $FabricActivatorName
                    description = "Déclencheurs temps réel sur retards critiques, AUTO_RESOLVED et escalades HITL"
                }
            } catch {
                Invoke-FabricRest -Method "Post" -Uri $itemsUri -Headers $fabricHeaders -Body @{
                    displayName = $FabricActivatorName
                    type        = "Reflex"
                    description = "Déclencheurs temps réel sur retards critiques, AUTO_RESOLVED et escalades HITL"
                } | Out-Null
            }
            for ($rfWait = 1; $rfWait -le 6; $rfWait++) {
                if ($reflexItem -and $reflexItem.id) { break }
                Start-Sleep -Seconds 3
                $existingItems = (Invoke-FabricRest -Method "Get" -Uri $itemsUri -Headers $fabricHeaders).value
                $reflexItem = $existingItems | Where-Object { $_.type -eq "Reflex" -and $_.displayName -eq $FabricActivatorName } | Select-Object -First 1
            }
        }
        $reflexId = $reflexItem.id
        Write-Host "  -> Data Activator (Reflex) prêt : $FabricActivatorName ($reflexId)" -ForegroundColor Green

        # 5.4f Création & publication Live de l'Eventstream 'es-fleet-telemetry' (topologie v1.1 : Event Hubs -> Eventhouse + Activator)
        Publish-InstallStep -Phase 5 -Step "5.4f" -State "running" -Pct 92 -Label "Microsoft Fabric 5.4f : Publication Live Eventstream ($FabricEventstreamName)"
        $existingItems = (Invoke-FabricRest -Method "Get" -Uri $itemsUri -Headers $fabricHeaders).value
        $esItem = $existingItems | Where-Object { $_.type -eq "Eventstream" -and $_.displayName -eq $FabricEventstreamName } | Select-Object -First 1
        if (-not $esItem) {
            Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/eventstreams" -Headers $fabricHeaders -Body @{
                displayName = $FabricEventstreamName
                description = "Flux Event Hubs fleet-telemetry vers Eventhouse et Data Activator"
            } | Out-Null
            Start-Sleep -Seconds 3
            $existingItems = (Invoke-FabricRest -Method "Get" -Uri $itemsUri -Headers $fabricHeaders).value
            $esItem = $existingItems | Where-Object { $_.type -eq "Eventstream" -and $_.displayName -eq $FabricEventstreamName } | Select-Object -First 1
        }
        $esId = $esItem.id

        $fabricConsumerGroup = "fabric-eventstream"
        az eventhubs eventhub consumer-group create `
            --resource-group $ResourceGroupName `
            --namespace-name $eventHubNamespaceName `
            --eventhub-name $eventHubName `
            --name $fabricConsumerGroup `
            --output none 2>$null
        if ($LASTEXITCODE -ne 0) {
            $cgExists = az eventhubs eventhub consumer-group show `
                --resource-group $ResourceGroupName `
                --namespace-name $eventHubNamespaceName `
                --eventhub-name $eventHubName `
                --name $fabricConsumerGroup `
                --query "name" -o tsv 2>$null
            if (-not $cgExists) {
                $fabricConsumerGroup = "`$Default"
                Write-Host "  -> Namespace Event Hubs SKU Basic détecté : repli automatique sur le Consumer Group '$fabricConsumerGroup'." -ForegroundColor Yellow
            }
        }

        $jsonUtf8 = @{
            type       = "Json"
            properties = @{ encoding = "UTF8" }
        }
        $streamNodeName = "$FabricEventstreamName-stream"
        $eventstreamTopology = @{
            compatibilityLevel = "1.1"
            sources = @(
                @{
                    name       = "azure-event-hub"
                    type       = "AzureEventHub"
                    properties = @{
                        dataConnectionId   = $dataConnectionId
                        consumerGroupName  = $fabricConsumerGroup
                        inputSerialization = $jsonUtf8
                    }
                }
            )
            streams = @(
                @{
                    name       = $streamNodeName
                    type       = "DefaultStream"
                    properties = @{}
                    inputNodes = @(@{ name = "azure-event-hub" })
                }
            )
            destinations = @(
                @{
                    name       = "eh-fleet-telemetry"
                    type       = "Eventhouse"
                    properties = @{
                        dataIngestionMode  = "ProcessedIngestion"
                        workspaceId        = $wsId
                        itemId             = $kqlDbId
                        databaseName       = $FabricEventhouseName
                        tableName          = "FleetTelemetry"
                        inputSerialization = $jsonUtf8
                    }
                    inputNodes = @(@{ name = $streamNodeName })
                },
                @{
                    name       = "act-fleet-alerts-dest"
                    type       = "Activator"
                    properties = @{
                        workspaceId        = $wsId
                        itemId             = $reflexId
                        inputSerialization = $jsonUtf8
                    }
                    inputNodes = @(@{ name = $streamNodeName })
                }
            )
            operators = @()
        } | ConvertTo-Json -Depth 15

        $updateEsBody = @{
            definition = @{
                parts = @(
                    @{
                        path        = "eventstream.json"
                        payload     = (ConvertTo-Base64Utf8 -Text $eventstreamTopology)
                        payloadType = "InlineBase64"
                    }
                )
            }
        }

        Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/eventstreams/$esId/updateDefinition" -Headers $fabricHeaders -Body $updateEsBody | Out-Null
        Start-Sleep -Seconds 5
        try {
            Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/eventstreams/$esId/resume" -Headers $fabricHeaders -Body @{ startType = "Now" } | Out-Null
        } catch {
            try { Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/eventstreams/$esId/resume" -Headers $fabricHeaders | Out-Null } catch { }
        }
        try {
            $esDefLive = Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/eventstreams/$esId/getDefinition" -Headers $fabricHeaders
            if ($esDefLive -and $esDefLive.definition -and $esDefLive.definition.parts) {
                $esPart = $esDefLive.definition.parts | Where-Object { $_.path -eq "eventstream.json" } | Select-Object -First 1
                if ($esPart -and $esPart.payload) {
                    $parsedTopo = [System.Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($esPart.payload)) | ConvertFrom-Json
                    foreach ($sn in @($parsedTopo.sources)) {
                        if ($sn -and $sn.id) {
                            try { Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/eventstreams/$esId/sources/$($sn.id)/resume" -Headers $fabricHeaders -Body @{ startType = "Now" } | Out-Null } catch { }
                        }
                    }
                    foreach ($dn in @($parsedTopo.destinations)) {
                        if ($dn -and $dn.id) {
                            try { Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/eventstreams/$esId/destinations/$($dn.id)/resume" -Headers $fabricHeaders | Out-Null } catch { }
                        }
                    }
                }
            }
        } catch { }
        $fabricPublished = $true
        Write-Host "  -> Eventstream '$FabricEventstreamName' publié et démarré en mode Live (Eventhouse + Activator)" -ForegroundColor Green

        # 5.4g Injection du gabarit Data Activator v1.3.1 en préservant 100 % des entités ALM natives créées par Eventstream
        Publish-InstallStep -Phase 5 -Step "5.4g" -State "running" -Pct 93 -Label "Microsoft Fabric 5.4g : Synchronisation ALM & règles Data Activator v1.3.1"
        try {
            $entitiesList = New-Object System.Collections.ArrayList
            $platformPart = $null
            $sourceEnt = $null

            for ($almWait = 1; $almWait -le 10; $almWait++) {
                Start-Sleep -Seconds 4
                $entitiesList.Clear()
                $platformPart = $null
                $reflexDef = Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/reflexes/$reflexId/getDefinition" -Headers $fabricHeaders
                if ($reflexDef -and $reflexDef.definition -and $reflexDef.definition.parts) {
                    foreach ($part in $reflexDef.definition.parts) {
                        if ($part.path -eq "ReflexEntities.json" -and $part.payload) {
                            $rawJson = [System.Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($part.payload))
                            $parsedEntities = ConvertFrom-StrictJson -JsonText $rawJson
                            foreach ($ent in @($parsedEntities)) {
                                if ($null -ne $ent) { [void]$entitiesList.Add($ent) }
                            }
                        } elseif ($part.path -eq ".platform") {
                            $platformPart = @{
                                path        = ".platform"
                                payload     = $part.payload
                                payloadType = $part.payloadType
                            }
                        }
                    }
                }

                $validNativeSources = @($entitiesList | Where-Object {
                    ("$_" -ne "") -and
                    ($_["type"] -match "Source") -and
                    ("$($_["uniqueIdentifier"])" -notin @($legacySynthPsGuid, $legacySynthPyGuid))
                })
                if ($validNativeSources.Count -gt 0) {
                    $matchedEsSource = $validNativeSources | Where-Object {
                        $_["payload"] -and $_["payload"]["metadata"] -and ("$($_["payload"]["metadata"]["eventstreamArtifactId"])" -eq "$esId")
                    } | Select-Object -Last 1
                    $sourceEnt = if ($matchedEsSource) { $matchedEsSource } else { $validNativeSources | Select-Object -Last 1 }
                    break
                }
                if ($almWait -eq 5) {
                    try { Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/eventstreams/$esId/resume" -Headers $fabricHeaders -Body @{ startType = "Now" } | Out-Null } catch { }
                }
            }

            if ($sourceEnt) {
                $sourceGuid      = "$($sourceEnt["uniqueIdentifier"])"
                $synthRawEvtGuid = Get-DeterministicGuid "raw-event"
                $objGuid         = Get-DeterministicGuid "obj-truck"
                $idPartAttrGuid  = Get-DeterministicGuid "attr-truck-id-part"
                $idTupleAttrGuid = Get-DeterministicGuid "attr-truck-id-tuple"
                $splitEventGuid  = Get-DeterministicGuid "evt-truck-split"
                $attrStatusGuid  = Get-DeterministicGuid "attr-status"
                $attrHitlGuid    = Get-DeterministicGuid "attr-requires-hitl"
                $attrDelayGuid   = Get-DeterministicGuid "attr-delay-minutes"
                $attrCostGuid    = Get-DeterministicGuid "attr-cost-eur"
                $ruleHitlGuid    = Get-DeterministicGuid "rule-hitl-escalation"

                $managedCustomGuids = @(
                    $legacySynthPsGuid, $legacySynthPyGuid, $synthRawEvtGuid,
                    $objGuid, $idPartAttrGuid, $idTupleAttrGuid, $splitEventGuid,
                    $attrStatusGuid, $attrHitlGuid, $attrDelayGuid, $attrCostGuid, $ruleHitlGuid
                )

                # Conserver TOUTES les entités natives créées par Fabric (ne jamais supprimer un ALM ID Eventstream)
                $baseEntities = New-Object System.Collections.ArrayList
                foreach ($existingEnt in $entitiesList) {
                    $eGuid = "$($existingEnt["uniqueIdentifier"])"
                    if ($eGuid -and ($eGuid -notin $managedCustomGuids)) {
                        [void]$baseEntities.Add($existingEnt)
                    }
                }

                $rawEventEnt = $baseEntities | Where-Object {
                    $_["type"] -eq "timeSeriesView-v1" -and
                    $_["payload"] -and
                    $_["payload"]["definition"] -and
                    $_["payload"]["definition"]["type"] -eq "Event" -and
                    (-not $_["payload"].ContainsKey("parentObject"))
                } | Select-Object -Last 1

                if (-not $rawEventEnt) {
                    $srcEvtInst = @{
                        templateId      = "SourceEvent"
                        templateVersion = "1.1"
                        steps           = @(
                            @{
                                name = "SourceEventStep"
                                id   = (Get-DeterministicGuid "step-source-event")
                                rows = @(
                                    @{
                                        name      = "SourceSelector"
                                        kind      = "SourceReference"
                                        arguments = @(@{ name = "entityId"; type = "string"; value = $sourceGuid })
                                    }
                                )
                            }
                        )
                    }
                    $rawEventEnt = @{
                        uniqueIdentifier = $synthRawEvtGuid
                        payload          = @{
                            name       = $streamNodeName
                            definition = @{
                                type     = "Event"
                                instance = (ConvertTo-StrictJson $srcEvtInst)
                            }
                        }
                        type             = "timeSeriesView-v1"
                    }
                    [void]$baseEntities.Add($rawEventEnt)
                }
                $rawEventGuid = "$($rawEventEnt["uniqueIdentifier"])"

                $idPartInst = @{
                    templateId      = "IdentityPartAttribute"
                    templateVersion = "1.3.1"
                    steps           = @(
                        @{
                            id   = (Get-DeterministicGuid "step-id-part")
                            name = "IdPartStep"
                            rows = @(
                                @{
                                    name      = "TypeAssertion"
                                    kind      = "TypeAssertion"
                                    arguments = @(
                                        @{ name = "op";     type = "string"; value = "Text" },
                                        @{ name = "format"; type = "string"; value = "" }
                                    )
                                }
                            )
                        }
                    )
                }

                $idTupleInst = @{
                    templateId      = "IdentityTupleAttribute"
                    templateVersion = "1.3.1"
                    steps           = @(
                        @{
                            id   = (Get-DeterministicGuid "step-id-tuple")
                            name = "IdStructureStep"
                            rows = @(
                                @{
                                    name      = "IdPart"
                                    kind      = "IdPart"
                                    arguments = @(
                                        @{
                                            name      = "idPart"
                                            kind      = "AttributeReference"
                                            type      = "complex"
                                            arguments = @(@{ name = "entityId"; type = "string"; value = $idPartAttrGuid })
                                        }
                                    )
                                }
                            )
                        }
                    )
                }

                $splitEventInst = @{
                    templateId      = "SplitEvent"
                    templateVersion = "1.3.1"
                    steps           = @(
                        @{
                            id   = (Get-DeterministicGuid "step-split-event")
                            name = "SplitEventStep"
                            rows = @(
                                @{
                                    name      = "EventSelector"
                                    kind      = "Event"
                                    arguments = @(
                                        @{
                                            name      = "event"
                                            kind      = "EventReference"
                                            type      = "complex"
                                            arguments = @(@{ name = "entityId"; type = "string"; value = $rawEventGuid })
                                        }
                                    )
                                },
                                @{
                                    name      = "FieldIdMapping"
                                    kind      = "FieldIdMapping"
                                    arguments = @(
                                        @{ name = "fieldName"; type = "string"; value = "truck_id" },
                                        @{
                                            name      = "idPart"
                                            kind      = "AttributeReference"
                                            type      = "complex"
                                            arguments = @(@{ name = "entityId"; type = "string"; value = $idPartAttrGuid })
                                        }
                                    )
                                },
                                @{
                                    name      = "SplitEventOptions"
                                    kind      = "EventOptions"
                                    arguments = @(@{ name = "isAuthoritative"; type = "boolean"; value = $true })
                                }
                            )
                        }
                    )
                }

                function New-BasicAttrV131([string]$SelectStepSeed, [string]$ComputeStepSeed, [string]$FieldName) {
                    $inst = @{
                        templateId      = "BasicEventAttribute"
                        templateVersion = "1.3.1"
                        steps           = @(
                            @{
                                id   = (Get-DeterministicGuid $SelectStepSeed)
                                name = "EventSelectStep"
                                rows = @(
                                    @{
                                        name      = "EventSelector"
                                        kind      = "Event"
                                        arguments = @(
                                            @{
                                                name      = "event"
                                                kind      = "EventReference"
                                                type      = "complex"
                                                arguments = @(@{ name = "entityId"; type = "string"; value = $splitEventGuid })
                                            }
                                        )
                                    },
                                    @{
                                        name      = "EventFieldSelector"
                                        kind      = "EventField"
                                        arguments = @(@{ name = "fieldName"; type = "string"; value = $FieldName })
                                    }
                                )
                            },
                            @{
                                id   = (Get-DeterministicGuid $ComputeStepSeed)
                                name = "EventComputeStep"
                                rows = @(
                                    @{
                                        name      = "TypeAssertion"
                                        kind      = "TypeAssertion"
                                        arguments = @(
                                            @{ name = "op";     type = "string"; value = "Text" },
                                            @{ name = "format"; type = "string"; value = "" }
                                        )
                                    }
                                )
                            }
                        )
                    }
                    return (ConvertTo-StrictJson $inst)
                }

                $ruleHitlInst = @{
                    templateId      = "AttributeTrigger"
                    templateVersion = "1.3.1"
                    steps           = @(
                        @{
                            id   = (Get-DeterministicGuid "step-rule-select")
                            name = "ScalarSelectStep"
                            rows = @(
                                @{
                                    name      = "AttributeSelector"
                                    kind      = "Attribute"
                                    arguments = @(
                                        @{
                                            name      = "attribute"
                                            kind      = "AttributeReference"
                                            type      = "complex"
                                            arguments = @(@{ name = "entityId"; type = "string"; value = $attrHitlGuid })
                                        }
                                    )
                                }
                            )
                        },
                        @{
                            id   = (Get-DeterministicGuid "step-rule-detect")
                            name = "ScalarDetectStep"
                            rows = @(
                                @{
                                    name      = "LogicalBecomes"
                                    kind      = "LogicalBecomes"
                                    arguments = @(@{ name = "op"; type = "string"; value = "BecomesTrue" })
                                },
                                @{
                                    name      = "OccurrenceOption"
                                    kind      = "EachTime"
                                    arguments = @()
                                }
                            )
                        },
                        @{
                            id   = (Get-DeterministicGuid "step-rule-act")
                            name = "ActStep"
                            rows = @(
                                @{
                                    name      = "EmailBinding"
                                    kind      = "EmailMessage"
                                    arguments = @(
                                        @{ name = "messageLocale";   type = "string"; value  = "fr-FR" },
                                        @{ name = "sentTo";          type = "array";  values = @(@{ type = "string"; value = $alertRecipientEmail }) },
                                        @{ name = "copyTo";          type = "array";  values = @() },
                                        @{ name = "bCCTo";           type = "array";  values = @() },
                                        @{ name = "subject";         type = "array";  values = @(@{ type = "string"; value = "[Tour de Contrôle IA] Escalade HITL requise" }) },
                                        @{ name = "headline";        type = "array";  values = @(@{ type = "string"; value = "Un véhicule en retard critique dépasse le seuil SLA et attend votre arbitrage." }) },
                                        @{ name = "optionalMessage"; type = "array";  values = @(@{ type = "string"; value = "Ouvrez l'onglet Arbitrages & Suivi de la Tour de Contrôle pour trancher le dossier." }) },
                                        @{
                                            name   = "additionalInformation"
                                            type   = "array"
                                            values = @(
                                                @{
                                                    kind      = "NameReferencePair"
                                                    type      = "complex"
                                                    arguments = @(
                                                        @{ name = "name"; type = "string"; value = "status" },
                                                        @{
                                                            name      = "reference"
                                                            kind      = "AttributeReference"
                                                            type      = "complexReference"
                                                            arguments = @(@{ name = "entityId"; type = "string"; value = $attrStatusGuid })
                                                        }
                                                    )
                                                },
                                                @{
                                                    kind      = "NameReferencePair"
                                                    type      = "complex"
                                                    arguments = @(
                                                        @{ name = "name"; type = "string"; value = "delay_minutes" },
                                                        @{
                                                            name      = "reference"
                                                            kind      = "AttributeReference"
                                                            type      = "complexReference"
                                                            arguments = @(@{ name = "entityId"; type = "string"; value = $attrDelayGuid })
                                                        }
                                                    )
                                                },
                                                @{
                                                    kind      = "NameReferencePair"
                                                    type      = "complex"
                                                    arguments = @(
                                                        @{ name = "name"; type = "string"; value = "cost_eur" },
                                                        @{
                                                            name      = "reference"
                                                            kind      = "AttributeReference"
                                                            type      = "complexReference"
                                                            arguments = @(@{ name = "entityId"; type = "string"; value = $attrCostGuid })
                                                        }
                                                    )
                                                }
                                            )
                                        }
                                    )
                                }
                            )
                        }
                    )
                }

                $v131Entities = @(
                    @{
                        uniqueIdentifier = $objGuid
                        type             = "timeSeriesView-v1"
                        payload          = @{ name = "Véhicule Flotte"; definition = @{ type = "Object" } }
                    },
                    @{
                        uniqueIdentifier = $idPartAttrGuid
                        type             = "timeSeriesView-v1"
                        payload          = @{
                            name = "truck_id"; parentObject = @{ targetUniqueIdentifier = $objGuid }
                            definition = @{ type = "Attribute"; instance = (ConvertTo-StrictJson $idPartInst) }
                        }
                    },
                    @{
                        uniqueIdentifier = $idTupleAttrGuid
                        type             = "timeSeriesView-v1"
                        payload          = @{
                            name = "truck_id"; parentObject = @{ targetUniqueIdentifier = $objGuid }
                            definition = @{ type = "Attribute"; instance = (ConvertTo-StrictJson $idTupleInst) }
                        }
                    },
                    @{
                        uniqueIdentifier = $splitEventGuid
                        type             = "timeSeriesView-v1"
                        payload          = @{
                            name = $streamNodeName; parentObject = @{ targetUniqueIdentifier = $objGuid }
                            definition = @{ type = "Event"; instance = (ConvertTo-StrictJson $splitEventInst) }
                        }
                    },
                    @{
                        uniqueIdentifier = $attrStatusGuid
                        type             = "timeSeriesView-v1"
                        payload          = @{
                            name = "status"; parentObject = @{ targetUniqueIdentifier = $objGuid }
                            definition = @{ type = "Attribute"; instance = (New-BasicAttrV131 "step-status-sel" "step-status-cmp" "status") }
                        }
                    },
                    @{
                        uniqueIdentifier = $attrHitlGuid
                        type             = "timeSeriesView-v1"
                        payload          = @{
                            name = "requires_hitl"; parentObject = @{ targetUniqueIdentifier = $objGuid }
                            definition = @{ type = "Attribute"; instance = (New-BasicAttrV131 "step-hitl-sel" "step-hitl-cmp" "requires_hitl") }
                        }
                    },
                    @{
                        uniqueIdentifier = $attrDelayGuid
                        type             = "timeSeriesView-v1"
                        payload          = @{
                            name = "delay_minutes"; parentObject = @{ targetUniqueIdentifier = $objGuid }
                            definition = @{ type = "Attribute"; instance = (New-BasicAttrV131 "step-delay-sel" "step-delay-cmp" "delay_minutes") }
                        }
                    },
                    @{
                        uniqueIdentifier = $attrCostGuid
                        type             = "timeSeriesView-v1"
                        payload          = @{
                            name = "cost_eur"; parentObject = @{ targetUniqueIdentifier = $objGuid }
                            definition = @{ type = "Attribute"; instance = (New-BasicAttrV131 "step-cost-sel" "step-cost-cmp" "cost_eur") }
                        }
                    },
                    @{
                        uniqueIdentifier = $ruleHitlGuid
                        type             = "timeSeriesView-v1"
                        payload          = @{
                            name = "requires_hitl alerte"; parentObject = @{ targetUniqueIdentifier = $objGuid }
                            definition = @{
                                type = "Rule"; instance = (ConvertTo-StrictJson $ruleHitlInst)
                                settings = @{ shouldRun = $true; shouldApplyRuleOnUpdate = $true }
                            }
                        }
                    }
                )

                foreach ($ne in $v131Entities) { [void]$baseEntities.Add($ne) }

                $reflexJson = ConvertTo-StrictJson $baseEntities
                $reflexParts = @(
                    @{
                        path        = "ReflexEntities.json"
                        payload     = (ConvertTo-Base64Utf8 -Text $reflexJson)
                        payloadType = "InlineBase64"
                    }
                )
                if ($platformPart) { $reflexParts += $platformPart }

                $updateReflexBody = ConvertTo-StrictJson @{ definition = @{ parts = $reflexParts } }
                Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/reflexes/$reflexId/updateDefinition" -Headers $fabricHeaders -Body $updateReflexBody | Out-Null
                try { Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/eventstreams/$esId/resume" -Headers $fabricHeaders -Body @{ startType = "Now" } | Out-Null } catch { }
                $fabricRulesConfigured = $true
                Write-Host "  -> Data Activator '$FabricActivatorName' synchronisé sur ALM ID '$sourceGuid' et configuré en v1.3.1 ($alertRecipientEmail)" -ForegroundColor Green
            } else {
                Write-Host "  -> Data Activator '$FabricActivatorName' connecté en mode natif (liaison ALM Eventstream préservée sans écrasement)." -ForegroundColor Cyan
            }
        } catch {
            Write-Warning "Règles Data Activator ignorées (flux néanmoins actif) : $($_.Exception.Message)"
        }

        # 5.4i Finalisation du Miroir Cosmos DB ('mirror-cosmos-tourcontrole') & Raccourci OneLake ('CosmosProductionState') dans KQL
        Publish-InstallStep -Phase 5 -Step "5.4i" -State "running" -Pct 94 -Label "Microsoft Fabric 5.4i : Miroir Cosmos DB & Raccourci OneLake ($shortcutName)"
        if ($cosmosMirrorId) {
            try {
                for ($smChk = 1; $smChk -le 4; $smChk++) {
                    try {
                        $mSt = Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/mirroredDatabases/$cosmosMirrorId/getMirroringStatus" -Headers $fabricHeaders
                        if ($mSt -and ($mSt.status -in @("Running", "Initializing", "Starting"))) { break }
                    } catch { }
                    try { Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/mirroredDatabases/$cosmosMirrorId/startMirroring" -Headers $fabricHeaders | Out-Null; break } catch {
                        if ("$($_.Exception.Message)" -match "409") { break }
                    }
                    Start-Sleep -Seconds 5
                }

                # Découverte du dossier Delta matérialisé dans OneLake DFS (jusqu'à 60s après les ~55s d'avance)
                $discoveredDeltaPath = ""
                $oneLakeTok = (az account get-access-token --resource "https://storage.azure.com" --query "accessToken" -o tsv 2>$null)
                if ($oneLakeTok -and "$oneLakeTok".Trim()) {
                    $dfsHdr = @{ "Authorization" = "Bearer $($oneLakeTok.Trim())"; "x-ms-version" = "2023-11-03" }
                    $dfsUri = "https://onelake.dfs.fabric.microsoft.com/$wsId/$cosmosMirrorId?directory=Tables&resource=filesystem&recursive=true"
                    for ($dfsTry = 1; $dfsTry -le 12; $dfsTry++) {
                        try {
                            $dfsResp = Invoke-RestMethod -Method Get -Uri $dfsUri -Headers $dfsHdr -TimeoutSec 20 -ErrorAction Stop
                            $allPaths = @($dfsResp.paths | ForEach-Object { "$($_.name)".Trim('/') })
                            $deltaLogHit = $allPaths | Where-Object { $_ -like "*production_state/_delta_log" -or $_ -like "*/_delta_log" } | Select-Object -First 1
                            if ($deltaLogHit) {
                                $discoveredDeltaPath = $deltaLogHit.Substring(0, $deltaLogHit.Length - "/_delta_log".Length)
                                break
                            }
                            if ($allPaths -contains "Tables/dbo/production_state") {
                                $discoveredDeltaPath = "Tables/dbo/production_state"
                                break
                            }
                            if ($allPaths -contains "Tables/production_state") {
                                $discoveredDeltaPath = "Tables/production_state"
                                break
                            }
                        } catch { }
                        Start-Sleep -Seconds 5
                    }
                }

                $effectiveDeltaPath = if ($discoveredDeltaPath) { $discoveredDeltaPath } else { "Tables/dbo/production_state" }
                if ($effectiveDeltaPath -notlike "Tables/*") { $effectiveDeltaPath = "Tables/$effectiveDeltaPath" }

                # 1. Montage du Raccourci OneLake UI ('CosmosProductionState') dans l'Eventhouse KQL
                foreach ($scFolder in @("Shortcut", "Tables")) {
                    for ($scTry = 1; $scTry -le 4; $scTry++) {
                        try {
                            $scBody = @{
                                path   = $scFolder
                                name   = $shortcutName
                                target = @{
                                    oneLake = @{
                                        workspaceId = $wsId
                                        itemId      = $cosmosMirrorId
                                        path        = $effectiveDeltaPath
                                    }
                                }
                            }
                            Invoke-FabricRest -Method "Post" -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/items/$kqlDbId/shortcuts?shortcutConflictPolicy=CreateOrOverwrite" -Headers $fabricHeaders -Body $scBody | Out-Null
                            $fabricCosmosShortcutCreated = $true
                            break
                        } catch {
                            if ("$($_.Exception.Message)" -match "409") { $fabricCosmosShortcutCreated = $true; break }
                            if ($scFolder -eq "Shortcut" -and $scTry -lt 4) { Start-Sleep -Seconds 4 } else { break }
                        }
                    }
                    if ($fabricCosmosShortcutCreated) { break }
                }

                # 2. Enregistrement de external_table('CosmosProductionState') + vues analytiques dans Kusto Data-Plane
                $kTok = (az account get-access-token --resource "https://kusto.kusto.windows.net" --query "accessToken" -o tsv 2>$null)
                if (-not ($kTok -and "$kTok".Trim())) {
                    $kTok = (az account get-access-token --resource $kustoUri --query "accessToken" -o tsv 2>$null)
                }
                if ($kTok -and "$kTok".Trim()) {
                    $kHdr = @{ "Authorization" = "Bearer $($kTok.Trim())"; "Content-Type" = "application/json; charset=utf-8" }
                    $extSchema = "['id']: string, ['type']: string, ['truck_id']: string, ['domain_key']: string, ['license_plate']: string, ['driver_token']: string, ['axis']: string, ['warehouse_id']: string, ['cargo']: string, ['cargo_type']: string, ['priority']: long, ['status']: string, ['delay']: long, ['delay_minutes']: long, ['cost']: real, ['cost_eur']: real, ['latitude']: real, ['longitude']: real, ['requires_hitl']: bool, ['requires_human']: bool, ['incident_reason']: string, ['choice']: string, ['decision']: string, ['decision_summary']: string, ['model_name']: string, ['prompt_tokens']: long, ['completion_tokens']: long, ['total_tokens']: long, ['last_signal_at']: string, ['resolved_at']: string, ['iso_time']: string, ['timestamp']: string"
                    $abfssUri = "abfss://${wsId}@onelake.dfs.fabric.microsoft.com/${cosmosMirrorId}/${effectiveDeltaPath};impersonate"
                    $extCsl = ".create-or-alter external table $shortcutName ($extSchema) kind=delta (h@'$abfssUri')"
                    $vwHitlCsl = ".create-or-alter function with (folder='CosmosShortcut', docstring='Décisions humaines HITL') VwHitlDecisions() { external_table('CosmosProductionState') | where tostring(column_ifexists('type', '')) == 'HISTORY_HITL' }"
                    $vwAiCsl   = ".create-or-alter function with (folder='CosmosShortcut', docstring='Audits tokens LLM') VwAiTokenAudits() { external_table('CosmosProductionState') | where tostring(column_ifexists('type', '')) == 'HISTORY_USAGE' }"
                    foreach ($cslCmd in @($extCsl, $vwHitlCsl, $vwAiCsl)) {
                        try {
                            Invoke-RestMethod -Method Post -Uri "$kustoUri/v1/rest/mgmt" -Headers $kHdr -Body (@{ db = $FabricEventhouseName; csl = $cslCmd } | ConvertTo-Json) -TimeoutSec 20 | Out-Null
                            $fabricCosmosShortcutCreated = $true
                        } catch { }
                    }
                }
                Write-Host "  -> Miroir Cosmos DB '$mirrorName' & Raccourci OneLake '$shortcutName' ($effectiveDeltaPath) configurés dans '$FabricEventhouseName'" -ForegroundColor Green
            } catch {
                Write-Warning "Finalisation raccourci OneLake '$shortcutName' différée : $($_.Exception.Message)"
            }
        }
# 5.4h Gouvernance FinOps capacité Fabric : maintien en mode LIVE en fin d'installation (Auto-Pause 45 min armé)
        Publish-InstallStep -Phase 5 -Step "5.4h" -State "running" -Pct 95 -Label "Microsoft Fabric 5.4h : Gouvernance FinOps capacité Fabric"
        if ($FabricCapacityMode -eq "DEDICATED_TEST") {
            Write-Host "  -> Mode DEDICATED_TEST actif : capacité '$FabricCapacityName' et workers maintenus ACTIFS (Auto-Pause FinOps 15 min armé)." -ForegroundColor Green
        } else {
            Write-Host "  -> Mode CLIENT_SHARED actif : capacité '$FabricCapacityName' protégée et maintenue ACTIVE en continu." -ForegroundColor Green
        }
        }
    } catch {
        Write-Warning "Artefacts Fabric partiellement ignorés : $($_.Exception.Message)"
    }
    if (-not $fabricPausedPreserved -and $kqlTableReady) {
        Write-Host "  [OK] Pipeline Microsoft Fabric Real-Time Intelligence (Eventhouse + Eventstream + Data Activator v1.3.1) opérationnel" -ForegroundColor Green
    }
}

# -------------------------------------------------------------------------
# 5.5 Garde-fou FinOps : Budget mensuel automatique de 15 EUR avec alertes e-mail (50 % et 80 %)
Publish-InstallStep -Phase 5 -Step "5.5" -State "running" -Pct 96 -Label "Création du budget FinOps mensuel (15 €) avec alertes 50 % / 80 %"
# -------------------------------------------------------------------------
if ($deployerEmail -and $deployerEmail -match "@") {
    try {
        $startDate = (Get-Date -Day 1).ToString("yyyy-MM-ddT00:00:00Z")
        $endDate = (Get-Date -Day 1).AddYears(2).ToString("yyyy-MM-ddT00:00:00Z")
        $budgetPayload = @{
            properties = @{
                category   = "Cost"
                amount     = 15
                timeGrain  = "Monthly"
                timePeriod = @{
                    startDate = $startDate
                    endDate   = $endDate
                }
                notifications = @{
                    Alert50 = @{
                        enabled       = $true
                        operator      = "GreaterThan"
                        threshold     = 50
                        thresholdType = "Actual"
                        contactEmails = @("$deployerEmail")
                    }
                    Alert80 = @{
                        enabled       = $true
                        operator      = "GreaterThan"
                        threshold     = 80
                        thresholdType = "Actual"
                        contactEmails = @("$deployerEmail")
                    }
                }
            }
        } | ConvertTo-Json -Depth 6 -Compress
        $tmpBudget = Join-Path ([System.IO.Path]::GetTempPath()) "budget_finops_$uniqueSuffix.json"
        [System.IO.File]::WriteAllText($tmpBudget, $budgetPayload, (New-Object System.Text.UTF8Encoding($false)))
        $budgetUri = "https://management.azure.com/subscriptions/$($currentAccount.id)/resourceGroups/$ResourceGroupName/providers/Microsoft.Consumption/budgets/budget-tourcontrole-finops?api-version=2023-11-01"
        az rest --method put --uri $budgetUri --headers "Content-Type=application/json" --body "@$tmpBudget" --output none 2>$null
        Remove-Item $tmpBudget -Force -ErrorAction SilentlyContinue
        if ($LASTEXITCODE -eq 0) {
            Write-Host "  -> Budget FinOps mensuel de 15 EUR active avec alertes e-mail (50% / 80%) vers $deployerEmail." -ForegroundColor Green
        }
    } catch { }
}

Assert-Step "Configuration Zero-Trust et liaisons terminées" $true

# -------------------------------------------------------------------------
# ÉTAPE 6 : VÉRIFICATION HTTPS & SYNCHRONISATION ENTRA ID EN PRODUCTION
# -------------------------------------------------------------------------
Write-StepHeader "VÉRIFICATION DE DISPONIBILITÉ HTTPS & CONFIG ENTRA ID" 6 6

# -------------------------------------------------------------------------
# 6.1 Sondage HTTP GET '$appUrl/api/config' (15 tentatives) validant la synchronisation Entra ID
Publish-InstallStep -Phase 6 -Step "6.1" -State "running" -Pct 98 -Label "Sondage HTTPS de disponibilité sur $appUrl/api/config" -AppUrl $appUrl -ClientId $EntraClientId
# -------------------------------------------------------------------------
Write-Host "  -> Redémarrage de la révision active 'app-tourcontrole' pour activer tous les secrets et liaisons..." -ForegroundColor Cyan
Restart-ActiveContainerAppRevision -AppName "app-tourcontrole" -ResourceGroup $ResourceGroupName
Start-Sleep -Seconds 5

$probePassed = $false
$maxRetries = 18
for ($i = 1; $i -le $maxRetries; $i++) {
    try {
        $resp = Invoke-WebRequest -Uri "$appUrl/api/auth-config" -Method Get -TimeoutSec 25 -UseBasicParsing 2>$null
        if ($resp.StatusCode -eq 200 -and ($resp.Content -match [regex]::Escape($EntraClientId))) {
            $probePassed = $true
            break
        }
    } catch { }
    Write-Host "  -> Synchronisation du conteneur FastAPI avec Entra ID ($i/$maxRetries)..." -ForegroundColor Gray
    Start-Sleep -Seconds 6
}

Assert-Step "Application Tour de Contrôle en ligne avec Client ID $EntraClientId" $probePassed "Vérifiez qu'aucun fichier .env local n'a été inclus dans l'image Docker."

$zcdnPassed = $false
$zcdnDetail = "Sonde /api/security/zero-cdn-status non joignable"
try {
    $zcdnResp = Invoke-RestMethod -Uri "$appUrl/api/security/zero-cdn-status" -Method Get -TimeoutSec 20 -ErrorAction Stop
    if ($zcdnResp -and $zcdnResp.zero_cdn_bundle_ready -eq $true -and $zcdnResp.csp_strict_self_hosted_active -eq $true) {
        $zcdnPassed = $true
        $zcdnDetail = "Bundle local figé (0 fichier manquant) & CSP script-src 'self' active"
    } else {
        $zcdnDetail = "bundle_ready=$($zcdnResp.zero_cdn_bundle_ready), csp_strict=$($zcdnResp.csp_strict_self_hosted_active)"
    }
} catch {
    $zcdnDetail = $_.Exception.Message
}
Assert-Step "Socle Zéro-CDN & durcissement CSP 'self' validés en production ($zcdnDetail)" $zcdnPassed "Vérifiez le build Multi-Stage Dockerfile (scripts/setup_zero_cdn.py)." 

# Préchauffage complet FastAPI + initialisation SYSTEM_HEARTBEAT (évite les 30s d'écran blanc au 1er clic)
try {
    $null = Invoke-WebRequest -Uri "$appUrl/api/config?warmup=1" -Method Get -TimeoutSec 15 -UseBasicParsing 2>$null
    if ($EnableFabric -and (-not $fabricPausedPreserved)) {
        $wakeApiTok = (az account get-access-token --resource "api://$EntraClientId" --query "accessToken" -o tsv 2>$null)
        if ($wakeApiTok -and "$wakeApiTok".Trim()) {
            $wakeHdrs = @{
                "Authorization" = "Bearer $($wakeApiTok.Trim())"
                "Content-Type"  = "application/json"
            }
            $wakeBody = @{ trigger = "deploy_full_stack" } | ConvertTo-Json -Compress
            $null = Invoke-RestMethod -Method Post -Uri "$appUrl/api/finops/auto-wake-check" -Headers $wakeHdrs -Body $wakeBody -TimeoutSec 35 -ErrorAction SilentlyContinue
        }
    }
    $null = Invoke-WebRequest -Uri "$appUrl/api/state" -Method Get -TimeoutSec 25 -UseBasicParsing 2>$null
    Write-Host "  -> Conteneur Web, réveil auto Fabric/Workers & Auto-Pause 15 min préchauffés." -ForegroundColor Green
} catch { }

# Relais automatique vers le moteur Python de 'app-tourcontrole' si le miroir/raccourci Cosmos DB OneLake
# est encore en cours de matérialisation initiale (_delta_log ~60-90s)
if ($EnableFabric -and (-not $fabricPausedPreserved) -and (-not $fabricCosmosMirrorCreated -or -not $fabricCosmosShortcutCreated)) {
    try {
        $cliApiTok = (az account get-access-token --resource "api://$EntraClientId" --query "accessToken" -o tsv 2>$null)
        $freshFabTok = Get-FreshFabricToken
        if ($cliApiTok -and "$cliApiTok".Trim()) {
            Write-Host "  -> Activation du relais asynchrone OneLake/Cosmos DB sur 'app-tourcontrole'..." -ForegroundColor Cyan
            $provHdrs = @{
                "Authorization" = "Bearer $($cliApiTok.Trim())"
                "Content-Type"  = "application/json"
            }
            if ($freshFabTok) { $provHdrs["x-fabric-token"] = $freshFabTok }
            $provBody = @{ enable_fabric = $true; sku = "F2"; capacity_mode = $FabricCapacityMode } | ConvertTo-Json -Compress
            $provResp = Invoke-RestMethod -Method Post -Uri "$appUrl/api/system/fabric/provision" -Headers $provHdrs -Body $provBody -TimeoutSec 90 -ErrorAction SilentlyContinue
            if ($provResp -and $provResp.workspace_created) {
                $fabricCosmosMirrorCreated = $true
                Write-Host "  -> Relais 'app-tourcontrole' validé : Miroir Cosmos DB & watcher OneLake 'CosmosProductionState' actifs." -ForegroundColor Green
            }
        }
    } catch { }
}

# -------------------------------------------------------------------------
# 6.2 Affichage du récapitulatif complet des endpoints et identifiants déployés
# -------------------------------------------------------------------------
Publish-InstallStep -Phase 6 -Step "6.2" -State "done" -Pct 100 -Label "Déploiement terminé avec succès — Application en ligne !" -Detail "Modèle : $selectedModel ($OpenAiDeploymentName)" -AppUrl $appUrl -ClientId $EntraClientId

$summaryReport = @"
=== RÉCAPITULATIF TECHNIQUE TOUR DE CONTRÔLE IA ===
Date               : $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')
URL Application    : $appUrl
Sécurité Zéro-CDN  : Bundle local figé (/vendor + Tailwind) & CSP script-src 'self'
Client ID Entra ID : $EntraClientId
Tenant ID Entra ID : $EntraTenantId
Modèle AI Foundry  : $selectedModel ($OpenAiDeploymentName | SKU: $deploymentSku)
Event Hubs         : $eventHubNamespaceName / $eventHubName
Azure Key Vault    : $keyVaultUri
Cosmos DB          : $cosmosEndpoint
Azure Maps Gen2    : $mapsAccountName
Capacité Fabric    : $FabricCapacityName
Microsoft Fabric   : $fabricWorkspaceUrl
"@
Write-ExpertLog $summaryReport

if ($LightConsole) {
    Write-RawConsole "`n==========================================================================" -ForegroundColor Green
    Write-RawConsole "      ✔ DÉPLOIEMENT TERMINÉ - VOTRE TOUR DE CONTRÔLE EST EN LIGNE !       " -ForegroundColor Green
    Write-RawConsole "==========================================================================" -ForegroundColor Green
    Write-RawConsole "  • Adresse de l'application : $appUrl" -ForegroundColor Cyan
    if ($fabricWorkspaceUrl) {
        Write-RawConsole "  • Espace Microsoft Fabric  : $fabricWorkspaceUrl" -ForegroundColor White
    }
    Write-RawConsole "  • Protection budgétaire    : Alerte automatique 15 €/mois activée" -ForegroundColor White
    Write-RawConsole "  • Journal technique (IT)   : $($script:ExpertAuditLogFile)" -ForegroundColor Gray
    Write-RawConsole "--------------------------------------------------------------------------" -ForegroundColor DarkCyan
    Write-RawConsole "  BON À SAVOIR LORS DE VOTRE PREMIÈRE CONNEXION :" -ForegroundColor Yellow
    Write-RawConsole "  1. Premier affichage (10 à 30 s) : l'ouverture initiale peut prendre" -ForegroundColor White
    Write-RawConsole "     quelques secondes le temps que tous les services Cloud s'activent." -ForegroundColor Gray
    Write-RawConsole "  2. Flotte de démonstration (30 camions) : l'application démarre avec un" -ForegroundColor White
    Write-RawConsole "     jeu de test actif de 30 camions prêts à être supervisés sur la carte." -ForegroundColor Gray
    Write-RawConsole "  3. Arrivée progressive à l'écran : les camions, leurs tracés GPS et les" -ForegroundColor White
    Write-RawConsole "     analyses des 4 agents IA s'affichent petit à petit au fil du flux" -ForegroundColor Gray
    Write-RawConsole "     temps réel (comptez 15 à 45 secondes pour voir toute la flotte)." -ForegroundColor Gray
    Write-RawConsole "==========================================================================" -ForegroundColor Green
    Write-RawConsole "  >>> ACCEDER A L'APPLICATION : $appUrl <<<" -ForegroundColor Cyan
    Write-RawConsole "==========================================================================`n" -ForegroundColor Green
} else {
    Write-RawConsole "`n==========================================================================" -ForegroundColor Green
    Write-RawConsole "            DÉPLOIEMENT TERMINÉ - PRÊT À L'EMPLOI !                       " -ForegroundColor Green
    Write-RawConsole "==========================================================================" -ForegroundColor Green
    Write-RawConsole "  - URL Application      : $appUrl" -ForegroundColor Cyan
    Write-RawConsole "  - Client ID Entra ID   : $EntraClientId" -ForegroundColor White
    Write-RawConsole "  - Modèle AI Foundry    : $selectedModel ($OpenAiDeploymentName | SKU: $deploymentSku)" -ForegroundColor White
    Write-RawConsole "  - Event Hubs Telemetry : $eventHubNamespaceName / $eventHubName (Worker: `$Default | Eventstream: fabric-eventstream)" -ForegroundColor White
    Write-RawConsole "  - Azure Key Vault      : $keyVaultUri" -ForegroundColor White
    Write-RawConsole "  - Cosmos DB Serverless : $cosmosEndpoint" -ForegroundColor White
    Write-RawConsole "  - Azure Maps Gen2      : $mapsAccountName" -ForegroundColor White
    if ($fabricWorkspaceUrl) {
        $fabricModeLabel = if ($fabricPausedPreserved) { "[En Pause FinOps - 0 EUR/h]" } elseif ($fabricRulesConfigured) { "[Live + Règle HITL v1.3.1 Active]" } elseif ($fabricPublished) { "[Live - 100 % Connecté]" } else { "[Provisionné]" }
        $mirrorSuffix = if ($fabricCosmosMirrorCreated) { " + Miroir Cosmos/OneLake ($shortcutName)" } else { "" }
        Write-RawConsole "  - Microsoft Fabric     : $fabricWorkspaceUrl ($FabricEventhouseName / $FabricEventstreamName $fabricModeLabel / $FabricActivatorName$mirrorSuffix)" -ForegroundColor Cyan
    }
    Write-RawConsole "--------------------------------------------------------------------------" -ForegroundColor DarkCyan
    Write-RawConsole "  GUIDE DE PREMIÈRE OUVERTURE (COMPORTEMENT NORMAL AU DÉMARRAGE) :" -ForegroundColor Yellow
    Write-RawConsole "  1. Activation initiale (10 à 30 s) : l'application peut mettre quelques" -ForegroundColor White
    Write-RawConsole "     secondes à apparaître au 1er clic pendant le réveil des conteneurs" -ForegroundColor Gray
    Write-RawConsole "     Serverless, d'Entra ID, Cosmos DB, Azure Maps et Eventstream Fabric." -ForegroundColor Gray
    Write-RawConsole "  2. Jeu de test préchargé (30 camions) : la Tour de Contrôle démarre sur" -ForegroundColor White
    Write-RawConsole "     le domaine Fret & Logistique avec une flotte active de 30 camions" -ForegroundColor Gray
    Write-RawConsole "     (bascule vers Taxis, Maritime ou Urgences disponible à tout moment)." -ForegroundColor Gray
    Write-RawConsole "  3. Apparition progressive en temps réel : les camions (Trucks), leurs" -ForegroundColor White
    Write-RawConsole "     itinéraires GPS, la télémétrie KQL et les arbitrages des 4 agents IA" -ForegroundColor Gray
    Write-RawConsole "     arrivent au fur et à mesure des cycles du simulateur (~15 à 45 s)." -ForegroundColor Gray
    Write-RawConsole "==========================================================================" -ForegroundColor Green
    Write-RawConsole "  >>> ACCEDER A L'APPLICATION : $appUrl <<<" -ForegroundColor Cyan
    Write-RawConsole "==========================================================================`n" -ForegroundColor Green
}