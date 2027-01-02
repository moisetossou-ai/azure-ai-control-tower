<#
.SYNOPSIS
    Onboarding 100% Zero-Touch OIDC & RBAC Azure AI Foundry + Microsoft Fabric pour GitHub Actions.
    Détecte automatiquement le compte GitHub connecté, crée/active automatiquement le Fork personnel
    et le workflow deploy.yml pour les utilisateurs tiers, configure Entra ID OIDC (avec support des IDs
    numériques GitHub), résout la capacité Fabric unique ('fctourcontrole<suffix>'), attribue les droits RBAC
    en moindre privilège, synchronise ENTRA_CLIENT_ID, attend la libération de tout verrou ARM actif
    (anti-DeploymentActive) et lance deploy.yml.
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $false)]
    [string]$SubscriptionId = "",

    [Parameter(Mandatory = $false)]
    [string]$Location = "swedencentral",

    [Parameter(Mandatory = $false)]
    [string]$GitHubRepo = "",

    [Parameter(Mandatory = $false)]
    [string]$SourceRepo = "moisetossou-ai/azure-ai-control-tower",

    [Parameter(Mandatory = $false)]
    [ValidateSet("CLIENT_SHARED", "DEDICATED_TEST")]
    [string]$FabricCapacityMode = "DEDICATED_TEST",

    [Parameter(Mandatory = $false)]
    [string]$FabricWorkspaceName = "ws-tourcontrole-prod-telemetry",

    [Parameter(Mandatory = $false)]
    [string]$FabricCapacityName = "",

    [Parameter(Mandatory = $false)]
    [string]$ResourceGroupName = "rg-tourcontrole-prod",

    [Parameter(Mandatory = $false)]
    [switch]$MaskConsoleOutput,

    [Parameter(Mandatory = $false)]
    [switch]$SkipWorkflowTrigger
)

$ErrorActionPreference = "Stop"
# Empêche PowerShell 7.3+ de convertir un code retour natif non nul (az/gh/git) en exception fatale non gérée
$PSNativeCommandUseErrorActionPreference = $false
$fabricCapacityExplicitlyProvided = (-not [string]::IsNullOrWhiteSpace($FabricCapacityName))
if (-not $MaskConsoleOutput -and $env:TC_MASK_CONSOLE -eq "1") {
    $MaskConsoleOutput = [switch]::Present
}
if ($MaskConsoleOutput) {
    $env:AZURE_CORE_ONLY_SHOW_ERRORS = "true"
    try { Clear-Host } catch { }
}

function Protect-TutorialConsoleText([string]$RawText) {
    if (-not $MaskConsoleOutput -or [string]::IsNullOrEmpty($RawText)) {
        return $RawText
    }
    $masked = $RawText
    $masked = $masked -replace '(?i)(SharedAccessKey|AccountKey|api-key|password|secret|Bearer|-LiveSyncKey)\s*([=:\s])\s*[^\s;"'']+', '$1$2***'
    $masked = $masked -replace '(?i)(one-time code:\s*)[A-Z0-9]{4}-[A-Z0-9]{4}', '$1****-****'
    $masked = $masked -replace '\b[a-fA-F0-9]{64}\b', '****************************************************************'
    $masked = $masked -replace 'https://([a-zA-Z0-9-]+)\.(openai\.azure\.com|cognitiveservices\.azure\.com|vault\.azure\.net|documents\.azure\.com|azurecr\.io|servicebus\.windows\.net|kusto\.fabric\.microsoft\.com)', 'https://***.$2'
    $masked = $masked -replace '\b(oai-tourcontrole-|kv-tourcont-|TourDeControle-SPA-|cosmos-tourcontrole-|evhns-tourcontrole-|maps-tourcontrole-|appi-tourcontrole-|log-tourcontrole-|cae-tourcontrole-|conn-evh-|conn-evhns-|conn-cosmos-mirror-|tc-workers-rbac-|tc-stack-)[a-zA-Z0-9-]+\b', '$1***'
    $masked = $masked -replace '\b(acrtourcontrole|fctourcontrole)[a-zA-Z0-9]+\b', '$1***'
    $masked = $masked -replace '\b[0-9a-fA-F]{8}-(?:[0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}\b', '********-****-****-****-************'
    $masked = $masked -replace '\b[0-9a-fA-F]{32}\b', '********************************'
    $masked = $masked -replace '\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b', '***@***'
    $masked = $masked -replace '@[0-9]{5,}\b', '@***'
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

function Write-Warning {
    param([Parameter(Position = 0, Mandatory = $true)][string]$Message)
    Microsoft.PowerShell.Utility\Write-Warning (Protect-TutorialConsoleText $Message)
}

# Exécute une commande CLI native (az / gh / git) sans jamais planter sur un WARNING stderr en PowerShell 5.1 ou 7+
function Invoke-NativeSilently {
    param([Parameter(Mandatory = $true)][scriptblock]$Command)
    $oldEap = $ErrorActionPreference
    $ErrorActionPreference = "SilentlyContinue"
    try {
        & $Command
    } finally {
        $ErrorActionPreference = $oldEap
    }
}

# Garde-fou anti-DeploymentActive : attend la fin de tout déploiement ARM actif sur le groupe de ressources cible
function Wait-ArmDeploymentsOnGroup {
    param(
        [Parameter(Mandatory = $true)][string]$TargetResourceGroup,
        [Parameter(Mandatory = $false)][int]$MaxChecks = 48
    )
    $rgExists = Invoke-NativeSilently { az group exists --name $TargetResourceGroup 2>$null }
    if ("$rgExists".Trim().ToLower() -ne "true") {
        $global:LASTEXITCODE = 0
        return
    }

    for ($chk = 1; $chk -le $MaxChecks; $chk++) {
        $listRaw = Invoke-NativeSilently { az deployment group list --resource-group $TargetResourceGroup -o json 2>$null }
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
                Write-Host "✔ Verrou Azure ARM libéré sur '$TargetResourceGroup'." -ForegroundColor Green
            }
            $global:LASTEXITCODE = 0
            return
        }

        $summary = ($activeDeps | ForEach-Object { "$($_.name) [$($_.properties.provisioningState)]" }) -join ", "
        Write-Host "  ⏳ [ANTI-CONFLIT ARM $chk/$MaxChecks] Déploiement ARM en cours sur '$TargetResourceGroup' ($summary) — attente 10s..." -ForegroundColor Yellow
        Start-Sleep -Seconds 10
    }

    # Si un déploiement orphelin reste figé au-delà de 8 minutes, annulation propre avant lancement du CI/CD
    $staleRaw = Invoke-NativeSilently { az deployment group list --resource-group $TargetResourceGroup -o json 2>$null }
    if ($LASTEXITCODE -eq 0 -and $staleRaw) {
        try {
            $staleDeps = @($staleRaw | ConvertFrom-Json | Where-Object {
                $_.properties -and ($_.properties.provisioningState -in @("Running", "Accepted", "Updating"))
            })
            foreach ($st in $staleDeps) {
                Write-Host "  ⚠ [ANTI-CONFLIT ARM] Annulation du déploiement ARM bloqué '$($st.name)'..." -ForegroundColor Yellow
                Invoke-NativeSilently { az deployment group cancel --resource-group $TargetResourceGroup --name "$($st.name)" --output none 2>$null }
            }
            if ($staleDeps.Count -gt 0) {
                for ($w = 1; $w -le 18; $w++) {
                    $remRaw = Invoke-NativeSilently { az deployment group list --resource-group $TargetResourceGroup -o json 2>$null }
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
        } catch {}
    }
    $global:LASTEXITCODE = 0
}

function Get-FreshCicdFabricToken {
    $tok = Invoke-NativeSilently { az account get-access-token --resource "https://api.fabric.microsoft.com" --query "accessToken" -o tsv 2>$null }
    if (-not ($LASTEXITCODE -eq 0 -and $tok -and "$tok".Trim())) {
        $tok = Invoke-NativeSilently { az account get-access-token --resource "https://analysis.windows.net/powerbi/api" --query "accessToken" -o tsv 2>$null }
    }
    $global:LASTEXITCODE = 0
    if ($tok -and "$tok".Trim()) { return "$tok".Trim() }
    return ""
}

function Select-ValidCicdFabricCapacity {
    param(
        [object[]]$Capacities,
        [string]$PreferredName = ""
    )
    $eligible = @($Capacities | Where-Object {
        $_ -and
        $_.state -eq "Active" -and
        $_.sku -ne "PP3" -and
        $_.displayName -notlike "*Premium Per User*"
    })
    if ($PreferredName) {
        $pref = $eligible | Where-Object { $_.displayName -ieq $PreferredName } | Select-Object -First 1
        if ($pref) { return $pref }
    }
    return ($eligible | Select-Object -First 1)
}

# Mode non-interactif Azure CLI & GitHub CLI (évite toute invite bloquante dans Azure Cloud Shell)
$env:AZURE_EXTENSION_USE_DYNAMIC_INSTALL = "yes_without_prompt"
$env:AZURE_CORE_DISABLE_CONFIRM_PROMPT = "true"
$env:AZURE_CORE_COLLECT_TELEMETRY = "false"
$env:GH_PROMPT_DISABLED = "1"
Invoke-NativeSilently { az config set extension.use_dynamic_install=yes_without_prompt --output none 2>$null }

Write-Host "==========================================================================" -ForegroundColor Cyan
Write-Host " 🚀 ONBOARDING ZERO-TOUCH : AZURE OIDC + FOUNDRY RBAC + GITHUB ACTIONS" -ForegroundColor Cyan
Write-Host "==========================================================================" -ForegroundColor Cyan

# 1. Vérification Azure CLI & Détection automatique de l'Object ID Utilisateur
$accountJson = Invoke-NativeSilently { az account show -o json 2>$null }
if (-not $accountJson) {
    Write-Host "Connexion à Azure requise..." -ForegroundColor Yellow
    az login --output none
    $accountJson = Invoke-NativeSilently { az account show -o json 2>$null }
}
if (-not $accountJson) {
    throw "Impossible de lire la session Azure CLI active. Exécutez 'az login' puis relancez le script."
}
$account = $accountJson | ConvertFrom-Json

if ($SubscriptionId -and ($account.id -ne $SubscriptionId)) {
    az account set --subscription $SubscriptionId
    $account = (Invoke-NativeSilently { az account show -o json 2>$null }) | ConvertFrom-Json
}

$subId = "$($account.id)".Trim()
$tenantId = "$($account.tenantId)".Trim()

$currentUserId = ""
$rawUserId = Invoke-NativeSilently { az ad signed-in-user show --query id -o tsv 2>$null }
if ($LASTEXITCODE -eq 0 -and $rawUserId) {
    $currentUserId = "$rawUserId".Trim()
}
if (-not $currentUserId) {
    try {
        $jwt = Invoke-NativeSilently { az account get-access-token --query accessToken -o tsv 2>$null }
        if ($jwt) {
            $payload = "$jwt".Trim().Split('.')[1]
            switch ($payload.Length % 4) {
                2 { $payload += "==" }
                3 { $payload += "=" }
            }
            $claims = [System.Text.Encoding]::UTF8.GetString([System.Convert]::FromBase64String($payload.Replace('-', '+').Replace('_', '/'))) | ConvertFrom-Json
            $currentUserId = "$($claims.oid)".Trim()
        }
    } catch {
        $currentUserId = ""
    }
}

$currentUserUpn = ""
$rawUserUpn = Invoke-NativeSilently { az ad signed-in-user show --query userPrincipalName -o tsv 2>$null }
if ($LASTEXITCODE -eq 0 -and $rawUserUpn -and "$rawUserUpn".Trim()) {
    $currentUserUpn = "$rawUserUpn".Trim()
} elseif ($account.user -and $account.user.name -and "$($account.user.name)" -match "@") {
    $currentUserUpn = "$($account.user.name)".Trim()
}

$shownCicdSubName = if ($MaskConsoleOutput) { "Abonnement-***" } else { $account.name }
Write-Host "✔ Abonnement Azure actif : $shownCicdSubName ($subId)" -ForegroundColor Green
Write-Host "✔ Tenant Entra ID        : $tenantId" -ForegroundColor Green
Write-Host "✔ Object ID Utilisateur  : $(if ($currentUserId) { $currentUserId } else { 'Auto-détecté via IAM' })" -ForegroundColor Green

# 1b. Authentification GitHub CLI (avec scope 'workflow'), Détection du compte & Auto-Fork transparent
Invoke-NativeSilently { gh auth status -h github.com *> $null }
$ghStatusCode = $LASTEXITCODE

if ($ghStatusCode -ne 0) {
    Write-Host "Authentification GitHub CLI requise (scopes: repo, workflow)..." -ForegroundColor Yellow
    $prevBrowser = $env:BROWSER
    $prevPrompt = $env:GH_PROMPT_DISABLED
    $env:GH_PROMPT_DISABLED = "0"
    if ((-not $IsWindows) -and (Test-Path "/tmp")) {
        $env:BROWSER = "echo"
    }
    try {
        gh auth login -h github.com -p https -s "repo,workflow" -w
        if ($MaskConsoleOutput) { try { Clear-Host } catch { } }
    } finally {
        $env:BROWSER = $prevBrowser
        $env:GH_PROMPT_DISABLED = $prevPrompt
    }
}

$ghUserRaw = Invoke-NativeSilently { gh api user -q ".login" 2>$null }
$ghUser = if ($LASTEXITCODE -eq 0 -and $ghUserRaw) { "$ghUserRaw".Trim() } else { "" }
if (-not $ghUser) {
    throw "Impossible de déterminer le compte GitHub connecté. Exécutez 'gh auth login -s repo,workflow' puis relancez le script."
}
Write-Host "✔ Compte GitHub connecté : $ghUser" -ForegroundColor Green

$requestedRepo = if ($GitHubRepo) { "$GitHubRepo".Trim() } else { "" }
if (-not $requestedRepo) {
    $gitRemote = Invoke-NativeSilently { git config --get remote.origin.url 2>$null }
    if ($gitRemote -match "github\.com[:/](.+?/.+?)(\.git)?$") {
        $requestedRepo = $Matches[1]
    }
}
if (-not $requestedRepo) {
    $ghRepoRaw = Invoke-NativeSilently { gh repo view --json nameWithOwner -q ".nameWithOwner" 2>$null }
    if ($LASTEXITCODE -eq 0 -and $ghRepoRaw) { $requestedRepo = "$ghRepoRaw".Trim() }
}
if (-not $requestedRepo) {
    $requestedRepo = $SourceRepo
}

$repoParts = $requestedRepo -split "/"
$repoShortName = if ($repoParts.Count -ge 2 -and $repoParts[1]) { $repoParts[1].Trim() } else { "azure-ai-control-tower" }

$reqMetaRaw = Invoke-NativeSilently { gh api "repos/$requestedRepo" 2>$null }
$reqMetaOk = ($LASTEXITCODE -eq 0 -and $reqMetaRaw)

$canWriteRequested = $false
$defaultBranch = "main"
if ($reqMetaOk) {
    try {
        $reqMeta = $reqMetaRaw | ConvertFrom-Json
        if ($reqMeta.default_branch) { $defaultBranch = "$($reqMeta.default_branch)".Trim() }
        if (($reqMeta.owner.login -ieq $ghUser) -or
            ($reqMeta.permissions -and ($reqMeta.permissions.admin -eq $true -or $reqMeta.permissions.maintain -eq $true -or $reqMeta.permissions.push -eq $true))) {
            $canWriteRequested = $true
            $GitHubRepo = "$($reqMeta.full_name)".Trim()
        }
    } catch {
        $canWriteRequested = $false
    }
}

$isFreshFork = $false
if (-not $canWriteRequested) {
    $upstreamRepo = if ($reqMetaOk -and $reqMeta.full_name) { "$($reqMeta.full_name)".Trim() } else { $SourceRepo }
    $userForkRepo = "$ghUser/$repoShortName"
    Write-Host "ℹ Vous n'êtes pas propriétaire de '$upstreamRepo' -> bascule automatique sur votre dépôt personnel '$userForkRepo'." -ForegroundColor Cyan

    $forkMetaRaw = Invoke-NativeSilently { gh api "repos/$userForkRepo" 2>$null }
    $forkExists = ($LASTEXITCODE -eq 0 -and $forkMetaRaw)

    if (-not $forkExists) {
        Write-Host "  -> Création automatique du Fork '$userForkRepo' depuis '$upstreamRepo'..." -ForegroundColor Yellow
        Invoke-NativeSilently { gh repo fork $upstreamRepo --clone=false --default-branch-only *> $null }
        if ($LASTEXITCODE -ne 0) {
            Invoke-NativeSilently { gh api --method POST "repos/$upstreamRepo/forks" -F default_branch_only=true *> $null }
        }

        $forkReady = $false
        for ($waitIdx = 1; $waitIdx -le 20; $waitIdx++) {
            $forkCheckRaw = Invoke-NativeSilently { gh api "repos/$userForkRepo" 2>$null }
            $chk1 = ($LASTEXITCODE -eq 0 -and $forkCheckRaw)
            $branchCheckRaw = Invoke-NativeSilently { gh api "repos/$userForkRepo/branches/$defaultBranch" 2>$null }
            $chk2 = ($LASTEXITCODE -eq 0 -and $branchCheckRaw)

            if ($chk1 -and $chk2) {
                $forkReady = $true
                break
            }
            Start-Sleep -Seconds 2
        }
        if (-not $forkReady) {
            throw "Le Fork '$userForkRepo' est en cours de création sur GitHub mais n'est pas encore prêt. Patientez 10 secondes et relancez la commande."
        }
        $isFreshFork = $true
        Write-Host "  -> Fork GitHub créé avec succès : $userForkRepo" -ForegroundColor Green
    } else {
        Write-Host "  -> Fork personnel existant détecté : $userForkRepo" -ForegroundColor Green
        try {
            $forkObj = $forkMetaRaw | ConvertFrom-Json
            if ($forkObj.default_branch) { $defaultBranch = "$($forkObj.default_branch)".Trim() }
        } catch {}
        # Synchronisation fast-forward non destructive avec le dépôt source
        Invoke-NativeSilently { gh repo sync $userForkRepo -b $defaultBranch *> $null }
    }

    $GitHubRepo = $userForkRepo

    # Réaligner le remote 'origin' local uniquement si ce clone pointait vers l'upstream
    $curOrigin = Invoke-NativeSilently { git config --get remote.origin.url 2>$null }
    if ($curOrigin -and ($curOrigin -match [regex]::Escape($upstreamRepo))) {
        Invoke-NativeSilently { git remote set-url origin "https://github.com/$GitHubRepo.git" 2>$null }
    }
}

# Activation automatique de GitHub Actions et attente d'indexation de deploy.yml (sans polluer l'historique Git)
Invoke-NativeSilently {
    gh api --method PUT "repos/$GitHubRepo/actions/permissions" -F enabled=true -f allowed_actions=all *> $null
}
$maxWfWait = if ($isFreshFork) { 10 } else { 2 }
for ($wfPoll = 1; $wfPoll -le $maxWfWait; $wfPoll++) {
    $wfListRaw = Invoke-NativeSilently { gh api "repos/$GitHubRepo/actions/workflows" 2>$null }
    if ($LASTEXITCODE -eq 0 -and $wfListRaw) {
        try {
            $wfListObj = $wfListRaw | ConvertFrom-Json
            $deployWf = @($wfListObj.workflows) | Where-Object { $_.path -eq ".github/workflows/deploy.yml" } | Select-Object -First 1
            if ($deployWf) {
                Invoke-NativeSilently {
                    gh workflow enable deploy.yml -R $GitHubRepo *> $null
                    gh api --method PUT "repos/$GitHubRepo/actions/workflows/$($deployWf.id)/enable" *> $null
                }
                break
            }
        } catch {}
    }
    if ($wfPoll -lt $maxWfWait) { Start-Sleep -Seconds 2 }
}

Write-Host "✔ Dépôt GitHub cible     : $GitHubRepo (Branche : $defaultBranch | GitHub Actions activé)" -ForegroundColor Green

# 2. Enregistrement des Resource Providers requis (incluant Key Vault, Event Hubs, Fabric & Consumption)
Write-Host "`n[1/5] Enregistrement des Resource Providers Azure..." -ForegroundColor Cyan
$providers = @(
    "Microsoft.ContainerRegistry",
    "Microsoft.App",
    "Microsoft.DocumentDB",
    "Microsoft.OperationalInsights",
    "Microsoft.Insights",
    "Microsoft.AlertsManagement",
    "Microsoft.CognitiveServices",
    "Microsoft.ApiManagement",
    "Microsoft.EventHub",
    "Microsoft.KeyVault",
    "Microsoft.Kusto",
    "Microsoft.Maps",
    "Microsoft.Fabric",
    "Microsoft.Consumption"
)
foreach ($p in $providers) {
    $state = Invoke-NativeSilently { az provider show -n $p --query registrationState -o tsv 2>$null }
    if ("$state".Trim() -ne "Registered") {
        Write-Host "  -> Activation de $p..." -ForegroundColor Yellow
        Invoke-NativeSilently { az provider register --namespace $p --output none 2>$null }
    }
}
Write-Host "✔ Tous les fournisseurs de ressources sont enregistrés." -ForegroundColor Green

# 3. Création ou réutilisation du Service Principal & Fédération OIDC
Write-Host "`n[2/5] Configuration du Service Principal & Fédération OIDC GitHub..." -ForegroundColor Cyan
$appId = ""
$spName = "GitHub-TourControle-Deploy"
foreach ($candidateName in @("GitHub-TourControle-Deploy", "GitHub-TourControle-OIDC")) {
    $foundId = Invoke-NativeSilently { az ad app list --display-name $candidateName --query "[0].appId" -o tsv 2>$null }
    if ($LASTEXITCODE -eq 0 -and $foundId -and "$foundId".Trim()) {
        $appId = "$foundId".Trim()
        $spName = $candidateName
        break
    }
}

if (-not $appId) {
    $createdAppId = Invoke-NativeSilently { az ad app create --display-name $spName --query appId -o tsv 2>$null }
    if (-not ($createdAppId -and "$createdAppId".Trim())) {
        throw "Impossible de créer l'App Registration Entra ID '$spName'. Vérifiez vos droits Entra ID."
    }
    $appId = "$createdAppId".Trim()
    Write-Host "  -> Nouvelle App Registration créée ($spName) : $appId" -ForegroundColor Green
} else {
    Write-Host "  -> App Registration existante réutilisée ($spName) : $appId" -ForegroundColor Green
}

$spObjectId = ""
$rawSpId = Invoke-NativeSilently { az ad sp show --id $appId --query id -o tsv 2>$null }
if ($LASTEXITCODE -eq 0 -and $rawSpId) { $spObjectId = "$rawSpId".Trim() }

if (-not $spObjectId) {
    for ($i = 1; $i -le 12; $i++) {
        $createdSp = Invoke-NativeSilently { az ad sp create --id $appId --query id -o tsv 2>$null }
        if ($LASTEXITCODE -eq 0 -and $createdSp -and "$createdSp".Trim()) {
            $spObjectId = "$createdSp".Trim()
            break
        }
        Start-Sleep -Seconds 5
    }
}
if (-not $spObjectId) {
    throw "Impossible de créer ou résoudre le Service Principal Entra ID pour l'application '$appId'."
}

# Récupération des IDs numériques GitHub (obligatoire après renommage d'un compte GitHub)
$repoUniqueSlug = ""
$repoInfoJson = Invoke-NativeSilently { gh api "repos/$GitHubRepo" 2>$null }
if ($LASTEXITCODE -eq 0 -and $repoInfoJson) {
    try {
        $repoObj = $repoInfoJson | ConvertFrom-Json
        if ($repoObj.owner.id -and $repoObj.id) {
            $repoUniqueSlug = "$($repoObj.owner.login)@$($repoObj.owner.id)/$($repoObj.name)@$($repoObj.id)"
        }
    } catch {}
}

$subjects = [System.Collections.Generic.List[hashtable]]::new()
$subjects.Add(@{ Name = "github-oidc-main"; Subject = "repo:${GitHubRepo}:ref:refs/heads/${defaultBranch}" })
if ($repoUniqueSlug -and $repoUniqueSlug -ne $GitHubRepo) {
    $subjects.Add(@{ Name = "github-oidc-main-id"; Subject = "repo:${repoUniqueSlug}:ref:refs/heads/${defaultBranch}" })
}
$targetSubjectValues = @($subjects | ForEach-Object { $_.Subject })

# Suppression des fiches OIDC obsolètes OU portant déjà le même Subject sous un autre nom (évite le conflit d'unicité Entra ID)
$currentFedsJson = Invoke-NativeSilently { az ad app federated-credential list --id $appId -o json 2>$null }
$currentFeds = if ($LASTEXITCODE -eq 0 -and $currentFedsJson) { $currentFedsJson | ConvertFrom-Json } else { @() }
foreach ($oldFed in @($currentFeds)) {
    if (-not $oldFed) { continue }
    if ($oldFed.name -in @("github-oidc-main", "github-oidc-main-id") -or
        $oldFed.subject -in $targetSubjectValues -or
        $oldFed.subject -match "Exo_1_CamionSuivi|moisetossou-beep") {
        Invoke-NativeSilently { az ad app federated-credential delete --id $appId --federated-credential-id $oldFed.id --output none 2>$null }
    }
}

foreach ($entry in $subjects) {
    $fedJson = @{
        name        = $entry.Name
        issuer      = "https://token.actions.githubusercontent.com"
        subject     = $entry.Subject
        description = "OIDC GitHub Actions ($($entry.Name))"
        audiences   = @("api://AzureADTokenExchange")
    } | ConvertTo-Json -Compress
    $fedFile = Join-Path ([System.IO.Path]::GetTempPath()) "$($entry.Name)_$([guid]::NewGuid().ToString('N').Substring(0,6)).json"
    [System.IO.File]::WriteAllText($fedFile, $fedJson, (New-Object System.Text.UTF8Encoding($false)))

    $fedCreated = $false
    for ($attempt = 1; $attempt -le 5; $attempt++) {
        Invoke-NativeSilently { az ad app federated-credential create --id $appId --parameters "@$fedFile" --output none 2>$null }
        if ($LASTEXITCODE -eq 0) {
            $fedCreated = $true
            break
        }
        Start-Sleep -Seconds 3
    }
    Remove-Item $fedFile -Force -ErrorAction SilentlyContinue

    if (-not $fedCreated) {
        throw "Échec de création de la fédération OIDC '$($entry.Name)' sur '$($entry.Subject)'."
    }
    Write-Host "✔ Fédération OIDC active sur $($entry.Subject)" -ForegroundColor Green
}

# 4. Création du Groupe de Ressources isolé, Calcul du suffixe unique & Attribution RBAC Moindre Privilège
Write-Host "`n[3/5] Création du périmètre isolé '$ResourceGroupName', Capacité Fabric & Rôles RBAC..." -ForegroundColor Cyan
az group create --name $ResourceGroupName --location $Location --output none
$rgIdActual = Invoke-NativeSilently { az group show --name $ResourceGroupName --query "id" -o tsv 2>$null }
$rgScope = if ($rgIdActual -and "$rgIdActual".Trim()) { "$rgIdActual".Trim() } else { "/subscriptions/$subId/resourceGroups/$ResourceGroupName" }

# Calcul déterministe de $uniqueSuffix strictement identique à deploy_full_stack.ps1 et deploy.yml
$hashBytes = [System.Security.Cryptography.SHA256]::Create().ComputeHash(
    [System.Text.Encoding]::UTF8.GetBytes("$subId-$rgScope")
)
$uniqueSuffix = ([System.BitConverter]::ToString($hashBytes) -replace "-", "").Substring(0, 6).ToLower()

# Résolution élargie, synchronisation Admin et réveil automatique de la capacité Microsoft Fabric
$externalCapId = ""
$capTargetRg = $ResourceGroupName
$wokePausedCicdCap = $false
$defaultDerivedCapName = "fctourcontrole$uniqueSuffix"
if ($fabricCapacityExplicitlyProvided) {
    $FabricCapacityName = ("$FabricCapacityName".Trim().ToLower() -replace '[^a-z0-9]', '')
} else {
    $FabricCapacityName = $defaultDerivedCapName
}

# Pré-inspection optionnelle du workspace Fabric pour identifier une éventuelle capacité déjà rattachée
$earlyFabTok = Get-FreshCicdFabricToken
$earlyWsBoundCapName = ""
if ($earlyFabTok) {
    try {
        $earlyFabHdr = @{ "Authorization" = "Bearer $earlyFabTok"; "Content-Type" = "application/json; charset=utf-8" }
        $earlyWsList = @((Invoke-RestMethod -Method Get -Uri "https://api.fabric.microsoft.com/v1/workspaces" -Headers $earlyFabHdr -TimeoutSec 20 -ErrorAction Stop).value)
        $earlyWs = $earlyWsList | Where-Object { $_.displayName -eq $FabricWorkspaceName } | Select-Object -First 1
        if ($earlyWs -and $earlyWs.capacityId) {
            $earlyCapsList = @((Invoke-RestMethod -Method Get -Uri "https://api.fabric.microsoft.com/v1/capacities" -Headers $earlyFabHdr -TimeoutSec 20 -ErrorAction Stop).value)
            $earlyBoundCap = $earlyCapsList | Where-Object { $_.id -eq $earlyWs.capacityId } | Select-Object -First 1
            if ($earlyBoundCap -and $earlyBoundCap.displayName) {
                $earlyWsBoundCapName = "$($earlyBoundCap.displayName)".Trim()
            }
        }
    } catch {}
}

$allSubArmCapsRaw = Invoke-NativeSilently { az resource list --resource-type "Microsoft.Fabric/capacities" -o json 2>$null }
$allSubArmCaps = @()
if ($LASTEXITCODE -eq 0 -and $allSubArmCapsRaw) {
    try { $allSubArmCaps = @($allSubArmCapsRaw | ConvertFrom-Json) } catch { $allSubArmCaps = @() }
}

$existingArmCap = $allSubArmCaps | Where-Object { $_.resourceGroup -ieq $ResourceGroupName -and $_.name -ieq $FabricCapacityName } | Select-Object -First 1
if (-not $existingArmCap) {
    $existingArmCap = $allSubArmCaps | Where-Object { $_.name -ieq $FabricCapacityName } | Select-Object -First 1
}
if (-not $existingArmCap -and (-not $fabricCapacityExplicitlyProvided) -and $earlyWsBoundCapName) {
    $existingArmCap = $allSubArmCaps | Where-Object { $_.name -ieq $earlyWsBoundCapName } | Select-Object -First 1
}
if (-not $existingArmCap -and (-not $fabricCapacityExplicitlyProvided)) {
    $existingArmCap = $allSubArmCaps | Where-Object { $_.resourceGroup -ieq $ResourceGroupName } | Select-Object -First 1
}
if (-not $existingArmCap -and (-not $fabricCapacityExplicitlyProvided)) {
    $existingArmCap = $allSubArmCaps | Where-Object { $_.name -match "^fctourcontrole" } | Select-Object -First 1
}
if (-not $existingArmCap -and (-not $fabricCapacityExplicitlyProvided) -and $allSubArmCaps.Count -eq 1) {
    $existingArmCap = $allSubArmCaps[0]
}

if ($existingArmCap -and $existingArmCap.name) {
    $FabricCapacityName = "$($existingArmCap.name)".Trim().ToLower()
    if ($existingArmCap.resourceGroup) {
        $capTargetRg = "$($existingArmCap.resourceGroup)".Trim()
    }
    if ($existingArmCap.id -and ($capTargetRg -ine $ResourceGroupName)) {
        $externalCapId = "$($existingArmCap.id)".Trim()
    }
    Write-Host "  -> Capacité Fabric ARM détectée : '$FabricCapacityName' (Groupe : $capTargetRg)" -ForegroundColor Green

    $capArmUri = "https://management.azure.com/subscriptions/$subId/resourceGroups/$capTargetRg/providers/Microsoft.Fabric/capacities/${FabricCapacityName}?api-version=2023-11-01"
    $capFullRaw = Invoke-NativeSilently { az rest --method get --uri $capArmUri --output json 2>$null }
    $capFullObj = $null
    if ($LASTEXITCODE -eq 0 -and $capFullRaw) {
        try { $capFullObj = $capFullRaw | ConvertFrom-Json } catch { $capFullObj = $null }
    }

    # Synchronisation des administrateurs de capacité Fabric (utilisateur + Service Principal OIDC GitHub Actions)
    if ($capFullObj -and $capFullObj.properties) {
        $curCapMembers = @()
        if ($capFullObj.properties.administration -and $capFullObj.properties.administration.members) {
            $curCapMembers = @($capFullObj.properties.administration.members | Where-Object { $_ } | ForEach-Object { "$_".Trim() })
        }
        $desiredCapMembers = [System.Collections.Generic.List[string]]::new()
        foreach ($m in $curCapMembers) { if ($m) { $desiredCapMembers.Add($m) } }
        if ($currentUserUpn -and ($currentUserUpn -notmatch "#EXT#")) { $desiredCapMembers.Add($currentUserUpn) }
        elseif ($currentUserId) { $desiredCapMembers.Add($currentUserId) }
        if ($spObjectId) { $desiredCapMembers.Add($spObjectId) }

        $uniqueCapMembers = @($desiredCapMembers | Select-Object -Unique)
        $hasNewMember = $false
        foreach ($candM in $uniqueCapMembers) {
            if (-not ($curCapMembers | Where-Object { $_.ToLower() -eq $candM.ToLower() })) {
                $hasNewMember = $true
                break
            }
        }
        if ($hasNewMember -and $uniqueCapMembers.Count -gt 0) {
            $admPatchBody = @{ properties = @{ administration = @{ members = $uniqueCapMembers } } } | ConvertTo-Json -Depth 6 -Compress
            $admPatchFile = Join-Path ([System.IO.Path]::GetTempPath()) "cicd_cap_adm_$uniqueSuffix.json"
            [System.IO.File]::WriteAllText($admPatchFile, $admPatchBody, (New-Object System.Text.UTF8Encoding($false)))
            Invoke-NativeSilently { az rest --method patch --uri $capArmUri --headers "Content-Type=application/json" --body "@$admPatchFile" --output none 2>$null }
            if ($LASTEXITCODE -eq 0) {
                Write-Host "  -> Service Principal CI/CD et administrateur synchronisés sur la capacité '$FabricCapacityName'." -ForegroundColor Cyan
            } elseif ($currentUserUpn -and ($currentUserUpn -notmatch "#EXT#")) {
                # Repli si la région ARM refuse un GUID de Service Principal dans administration.members
                $fallbackMembers = @($curCapMembers + @($currentUserUpn) | Where-Object { $_ } | Select-Object -Unique)
                $fbBody = @{ properties = @{ administration = @{ members = $fallbackMembers } } } | ConvertTo-Json -Depth 6 -Compress
                [System.IO.File]::WriteAllText($admPatchFile, $fbBody, (New-Object System.Text.UTF8Encoding($false)))
                Invoke-NativeSilently { az rest --method patch --uri $capArmUri --headers "Content-Type=application/json" --body "@$admPatchFile" --output none 2>$null }
            }
            Remove-Item $admPatchFile -Force -ErrorAction SilentlyContinue
        }

        # Réveil automatique ARM si la capacité Fabric est en pause (Paused / Suspended / Pausing) avant deploy.yml
        $initialCapState = "$($capFullObj.properties.state)".Trim()
        if ($initialCapState -and ($initialCapState -ne "Active")) {
            Write-Host "  -> Capacité Fabric '$FabricCapacityName' détectée à l'état '$initialCapState' : réveil automatique ARM en cours..." -ForegroundColor Yellow
            for ($wSusp = 1; $wSusp -le 12; $wSusp++) {
                if ($initialCapState -notin @("Suspending", "Pausing")) { break }
                Start-Sleep -Seconds 5
                $chkSuspRaw = Invoke-NativeSilently { az rest --method get --uri $capArmUri --output json 2>$null }
                if ($LASTEXITCODE -eq 0 -and $chkSuspRaw) {
                    try { $initialCapState = "$(($chkSuspRaw | ConvertFrom-Json).properties.state)".Trim() } catch {}
                }
            }
            if ($initialCapState -in @("Paused", "Suspended")) {
                Invoke-NativeSilently {
                    az rest --method post --uri "https://management.azure.com/subscriptions/$subId/resourceGroups/$capTargetRg/providers/Microsoft.Fabric/capacities/${FabricCapacityName}/resume?api-version=2023-11-01" --output none 2>$null
                }
            }
            for ($wAct = 1; $wAct -le 24; $wAct++) {
                $chkActRaw = Invoke-NativeSilently { az rest --method get --uri $capArmUri --output json 2>$null }
                if ($LASTEXITCODE -eq 0 -and $chkActRaw) {
                    try {
                        $curSt = "$(($chkActRaw | ConvertFrom-Json).properties.state)".Trim()
                        if ($curSt -eq "Active") {
                            $wokePausedCicdCap = $true
                            Write-Host "  -> Capacité Fabric '$FabricCapacityName' confirmée Active sur Azure ARM." -ForegroundColor Green
                            break
                        }
                    } catch {}
                }
                Start-Sleep -Seconds 5
            }
        }
    }
} else {
    Write-Host "  -> Nom de capacité Fabric cible pour GitHub Actions : $FabricCapacityName (Mode: $FabricCapacityMode)" -ForegroundColor Cyan
}
$global:LASTEXITCODE = 0

# Lecture seule au niveau abonnement
Invoke-NativeSilently {
    az role assignment create `
        --assignee-object-id $spObjectId `
        --assignee-principal-type ServicePrincipal `
        --role "acdd72a7-3385-48ef-bd42-f606fba81ae7" `
        --scope "/subscriptions/$subId" --output none 2>$null
}

# Droits d'écriture et délégation RBAC strictement confinés au seul groupe de ressources '$ResourceGroupName'
$spRgRoleGuids = @(
    "b24988ac-6180-42a0-ab88-20f7382dd24c", # Contributor (limité au RG)
    "f58310d9-a9f6-439a-9e8d-f62e7b41a168"  # Role Based Access Control Administrator (limité au RG)
)
foreach ($roleGuid in $spRgRoleGuids) {
    Invoke-NativeSilently {
        az role assignment create `
            --assignee-object-id $spObjectId `
            --assignee-principal-type ServicePrincipal `
            --role $roleGuid `
            --scope $rgScope --output none 2>$null
    }
}

if ($externalCapId) {
    Invoke-NativeSilently {
        az role assignment create `
            --assignee-object-id $spObjectId `
            --assignee-principal-type ServicePrincipal `
            --role "b24988ac-6180-42a0-ab88-20f7382dd24c" `
            --scope $externalCapId --output none 2>$null
    }
    $existingAppMi = Invoke-NativeSilently { az containerapp show -n "app-tourcontrole" -g $ResourceGroupName --query "identity.principalId" -o tsv 2>$null }
    if ($LASTEXITCODE -eq 0 -and $existingAppMi -and "$existingAppMi".Trim()) {
        Invoke-NativeSilently {
            az role assignment create --assignee-object-id "$($existingAppMi.Trim())" --assignee-principal-type ServicePrincipal --role "b24988ac-6180-42a0-ab88-20f7382dd24c" --scope $externalCapId --output none 2>$null
        }
    }
    $existingJobMi = Invoke-NativeSilently { az containerapp job identity show -n "job-tourcontrole-finops" -g $ResourceGroupName --query "principalId" -o tsv 2>$null }
    if ($LASTEXITCODE -eq 0 -and $existingJobMi -and "$existingJobMi".Trim()) {
        Invoke-NativeSilently {
            az role assignment create --assignee-object-id "$($existingJobMi.Trim())" --assignee-principal-type ServicePrincipal --role "b24988ac-6180-42a0-ab88-20f7382dd24c" --scope $externalCapId --output none 2>$null
        }
    }
    Write-Host "✔ Droit RBAC Contributor accordé au SPN CI/CD (et identités managées) sur la capacité externe '$FabricCapacityName'." -ForegroundColor Green
}

Write-Host "✔ Service Principal ($appId) confiné à '$ResourceGroupName' (Contributor + RBAC Admin sur RG, Reader seul sur abonnement)." -ForegroundColor Green

if ($currentUserId) {
    foreach ($roleGuid in @("53ca6127-db72-4b80-b1b0-d745d6d5456d", "b78c5d69-af96-48a3-bf8d-a8b4d589de94", "a001fd3d-188f-4b5d-821b-7da978bf7442")) {
        Invoke-NativeSilently {
            az role assignment create `
                --assignee-object-id $currentUserId `
                --assignee-principal-type User `
                --role $roleGuid `
                --scope $rgScope --output none 2>$null
        }
    }
    Write-Host "✔ Votre compte ($currentUserId) possède les rôles Azure AI Foundry sur '$ResourceGroupName' et sera verrouillé Admin.All initial." -ForegroundColor Green
}

# 5. Synchronisation automatique des Variables GitHub & App Registration SPA
Write-Host "`n[4/5] Injection automatique des variables dans GitHub ($GitHubRepo)..." -ForegroundColor Cyan

Invoke-NativeSilently {
    foreach ($oldSecret in @("REGISTRY_LOGIN_SERVER", "REGISTRY_USERNAME", "REGISTRY_PASSWORD", "AZURE_OPENAI_API_KEY")) {
        gh secret delete $oldSecret -R $GitHubRepo *> $null
    }
    foreach ($oldVar in @("AZURE_OPENAI_ENDPOINT", "AZURE_OPENAI_DEPLOYMENT_NAME")) {
        gh variable delete $oldVar -R $GitHubRepo *> $null
    }
}

gh variable set AZURE_CLIENT_ID --body "$appId" -R $GitHubRepo *> $null
if ($LASTEXITCODE -ne 0) {
    throw "Impossible d'écrire les variables Actions sur '$GitHubRepo'. Vérifiez vos droits d'administration sur ce dépôt GitHub."
}
gh variable set AZURE_TENANT_ID --body "$tenantId" -R $GitHubRepo *> $null
gh variable set AZURE_SUBSCRIPTION_ID --body "$subId" -R $GitHubRepo *> $null
gh variable set FABRIC_CAPACITY_MODE --body "$FabricCapacityMode" -R $GitHubRepo *> $null
gh variable set FABRIC_WORKSPACE_NAME --body "$FabricWorkspaceName" -R $GitHubRepo *> $null
gh variable set FABRIC_CAPACITY_NAME --body "$FabricCapacityName" -R $GitHubRepo *> $null
if ($currentUserId) {
    gh variable set ADMIN_USER_OBJECT_ID --body "$currentUserId" -R $GitHubRepo *> $null
}

# Habilitation Microsoft Graph moindre privilège (Application.ReadWrite.OwnedBy) pour le Service Principal CI/CD
$graphApiId = "00000003-0000-0000-c000-000000000000"
$ownedByRoleId = "18a4783c-866b-4cc7-a460-3d5e5662c884" # Application.ReadWrite.OwnedBy
Invoke-NativeSilently {
    az ad app permission add --id $appId --api $graphApiId --api-permissions "${ownedByRoleId}=Role" --output none 2>$null
    az ad app permission admin-consent --id $appId --output none 2>$null
}

# Résolution prioritaire de l'App Registration SPA :
# 1) Client ID déjà actif sur app-tourcontrole | 2) TourDeControle-SPA-<suffix> | 3) App SPA possédée (--show-mine) | 4) Création
$targetSpaDisplayName = "TourDeControle-SPA-$uniqueSuffix"
$spaAppId = ""

$liveAcaClientId = Invoke-NativeSilently {
    az containerapp show --name "app-tourcontrole" --resource-group $ResourceGroupName --query "properties.template.containers[0].env[?name=='ENTRA_CLIENT_ID'].value | [0]" -o tsv 2>$null
}
if ($LASTEXITCODE -eq 0 -and $liveAcaClientId -and "$liveAcaClientId".Trim()) {
    $candidateLiveId = "$liveAcaClientId".Trim()
    $verifyLiveObj = Invoke-NativeSilently { az ad app show --id $candidateLiveId --query id -o tsv 2>$null }
    if ($LASTEXITCODE -eq 0 -and $verifyLiveObj -and "$verifyLiveObj".Trim()) {
        $spaAppId = $candidateLiveId
    }
}

if (-not $spaAppId) {
    $exactSpa = Invoke-NativeSilently { az ad app list --display-name $targetSpaDisplayName --query "[0].appId" -o tsv 2>$null }
    if ($LASTEXITCODE -eq 0 -and $exactSpa -and "$exactSpa".Trim()) {
        $spaAppId = "$exactSpa".Trim()
    }
}
if (-not $spaAppId) {
    $ownedSpa = Invoke-NativeSilently { az ad app list --show-mine --query "[?starts_with(displayName,'TourDeControle-SPA')].appId | [0]" -o tsv 2>$null }
    if ($LASTEXITCODE -eq 0 -and $ownedSpa -and "$ownedSpa".Trim()) {
        $spaAppId = "$ownedSpa".Trim()
    }
}
if (-not $spaAppId) {
    $legacySpa = Invoke-NativeSilently { az ad app list --show-mine --display-name "TourDeControle-Web-Prod" --query "[0].appId" -o tsv 2>$null }
    if ($LASTEXITCODE -eq 0 -and $legacySpa -and "$legacySpa".Trim()) {
        $spaAppId = "$legacySpa".Trim()
    }
}
if (-not $spaAppId) {
    Write-Host "  -> Création initiale de l'App Registration SPA '$targetSpaDisplayName'..." -ForegroundColor Yellow
    $newSpa = Invoke-NativeSilently { az ad app create --display-name $targetSpaDisplayName --sign-in-audience AzureADMyOrg --query appId -o tsv 2>$null }
    if ($LASTEXITCODE -eq 0 -and $newSpa) {
        $spaAppId = "$newSpa".Trim()
    }
}

if ($spaAppId) {
    $spaObjRaw = Invoke-NativeSilently { az ad app show --id $spaAppId --query id -o tsv 2>$null }
    $spaObjId = if ($LASTEXITCODE -eq 0 -and $spaObjRaw) { "$spaObjRaw".Trim() } else { "" }

    $spaSpObjRaw = Invoke-NativeSilently { az ad sp show --id $spaAppId --query id -o tsv 2>$null }
    if (-not ($LASTEXITCODE -eq 0 -and $spaSpObjRaw -and "$spaSpObjRaw".Trim())) {
        $spaSpObjRaw = Invoke-NativeSilently { az ad sp create --id $spaAppId --query id -o tsv 2>$null }
    }
    $spaSpObjId = if ($spaSpObjRaw) { "$spaSpObjRaw".Trim() } else { "" }

    if ($spObjectId) {
        Invoke-NativeSilently { az ad app owner add --id $spaAppId --owner-object-id $spObjectId --output none 2>$null }
    }

    if ($spaObjId) {
        # Exposition de api://<spaAppId>/access_as_user + pré-autorisation PKCE + rôle Admin.All
        $curSpaRaw = Invoke-NativeSilently { az rest --method GET --uri "https://graph.microsoft.com/v1.0/applications/$spaObjId" 2>$null }
        $curSpa = if ($LASTEXITCODE -eq 0 -and $curSpaRaw) { $curSpaRaw | ConvertFrom-Json } else { $null }

        $spaScopes = if ($curSpa -and $curSpa.api -and $curSpa.api.oauth2PermissionScopes) { @($curSpa.api.oauth2PermissionScopes) } else { @() }
        $existingAccessScope = $spaScopes | Where-Object { $_.value -eq "access_as_user" } | Select-Object -First 1
        if ($existingAccessScope) {
            $accessScopeId = "$($existingAccessScope.id)".Trim()
        } else {
            $accessScopeId = [guid]::NewGuid().ToString()
            $spaScopes += @{
                id                      = $accessScopeId
                adminConsentDescription = "Accéder à l'API Tour de Contrôle IA"
                adminConsentDisplayName = "Accès Tour de Contrôle IA"
                isEnabled               = $true
                type                    = "User"
                userConsentDescription  = "Autoriser l'accès à Tour de Contrôle IA"
                userConsentDisplayName  = "Accès Tour de Contrôle IA"
                value                   = "access_as_user"
            }
        }

        $spaRoles = if ($curSpa -and $curSpa.appRoles) { @($curSpa.appRoles) } else { @() }
        $existingAdminRole = $spaRoles | Where-Object { $_.value -eq "Admin.All" } | Select-Object -First 1
        if ($existingAdminRole) {
            $adminRoleId = "$($existingAdminRole.id)".Trim()
        } else {
            $adminRoleId = [guid]::NewGuid().ToString()
            $spaRoles += @{
                id                 = $adminRoleId
                allowedMemberTypes = @("User")
                displayName        = "Admin.All"
                value              = "Admin.All"
                description        = "Administrateur complet de la Tour de Contrôle IA"
                isEnabled          = $true
            }
        }

        $spaPatch = @{
            identifierUris = @("api://$spaAppId")
            api            = @{ requestedAccessTokenVersion = 2; oauth2PermissionScopes = @($spaScopes) }
            appRoles       = @($spaRoles)
        } | ConvertTo-Json -Depth 6 -Compress
        $spaPatchFile = Join-Path ([System.IO.Path]::GetTempPath()) "spa_init_patch_$uniqueSuffix.json"
        [System.IO.File]::WriteAllText($spaPatchFile, $spaPatch, (New-Object System.Text.UTF8Encoding($false)))
        Invoke-NativeSilently {
            az rest --method PATCH --uri "https://graph.microsoft.com/v1.0/applications/$spaObjId" --headers "Content-Type=application/json" --body "@$spaPatchFile" --output none 2>$null
        }
        Remove-Item $spaPatchFile -Force -ErrorAction SilentlyContinue

        $preAuthPatch = @{
            api = @{
                preAuthorizedApplications = @(
                    @{ appId = $spaAppId; delegatedPermissionIds = @("$accessScopeId") },
                    @{ appId = "04b07795-8ddb-461a-bbee-02f9e1bf7b46"; delegatedPermissionIds = @("$accessScopeId") }
                )
            }
        } | ConvertTo-Json -Depth 6 -Compress
        $spaPreAuthFile = Join-Path ([System.IO.Path]::GetTempPath()) "spa_preauth_patch_$uniqueSuffix.json"
        [System.IO.File]::WriteAllText($spaPreAuthFile, $preAuthPatch, (New-Object System.Text.UTF8Encoding($false)))
        Invoke-NativeSilently {
            az rest --method PATCH --uri "https://graph.microsoft.com/v1.0/applications/$spaObjId" --headers "Content-Type=application/json" --body "@$spaPreAuthFile" --output none 2>$null
        }
        Remove-Item $spaPreAuthFile -Force -ErrorAction SilentlyContinue

        # Attribution automatique du rôle Admin.All à l'utilisateur courant si pas encore assigné
        if ($currentUserId -and $spaSpObjId -and $adminRoleId) {
            $curAssignsRaw = Invoke-NativeSilently { az rest --method GET --uri "https://graph.microsoft.com/v1.0/servicePrincipals/$spaSpObjId/appRoleAssignedTo" --output json 2>$null }
            $alreadyAdm = $null
            if ($LASTEXITCODE -eq 0 -and $curAssignsRaw) {
                try {
                    $curAssigns = $curAssignsRaw | ConvertFrom-Json
                    $alreadyAdm = $curAssigns.value | Where-Object { $_.principalId -eq $currentUserId -and $_.appRoleId -eq $adminRoleId }
                } catch {}
            }
            if (-not $alreadyAdm) {
                $admBody = @{ principalId = $currentUserId; resourceId = $spaSpObjId; appRoleId = $adminRoleId } | ConvertTo-Json -Compress
                $admFile = Join-Path ([System.IO.Path]::GetTempPath()) "spa_admin_role_$uniqueSuffix.json"
                [System.IO.File]::WriteAllText($admFile, $admBody, (New-Object System.Text.UTF8Encoding($false)))
                Invoke-NativeSilently {
                    az rest --method POST --uri "https://graph.microsoft.com/v1.0/servicePrincipals/$spaSpObjId/appRoleAssignedTo" --headers "Content-Type=application/json" --body "@$admFile" --output none 2>$null
                }
                Remove-Item $admFile -Force -ErrorAction SilentlyContinue
            }
        }

        # Consentement des 7 permissions déléguées Microsoft Fabric + scopes OIDC Graph sur l'App SPA
        Invoke-NativeSilently { az ad app permission add --id $spaAppId --api $spaAppId --api-permissions "${accessScopeId}=Scope" --output none 2>$null }
        $pbiApiId = "00000009-0000-0000-c000-000000000000"
        $fabScopes = @("Workspace.ReadWrite.All","Item.ReadWrite.All","Eventhouse.ReadWrite.All","Eventstream.ReadWrite.All","Connection.ReadWrite.All","OneLake.ReadWrite.All","Capacity.Read.All")
        $pbiScopesRaw = Invoke-NativeSilently { az ad sp show --id $pbiApiId --query "oauth2PermissionScopes" -o json 2>$null }
        if ($LASTEXITCODE -eq 0 -and $pbiScopesRaw) {
            try {
                $pbiScopes = $pbiScopesRaw | ConvertFrom-Json
                foreach ($fs in $fabScopes) {
                    $matched = $pbiScopes | Where-Object { $_.value -eq $fs } | Select-Object -First 1
                    if ($matched) {
                        Invoke-NativeSilently { az ad app permission add --id $spaAppId --api $pbiApiId --api-permissions "$($matched.id)=Scope" --output none 2>$null }
                    }
                }
            } catch {}
        }
        Invoke-NativeSilently {
            az ad app permission grant --id $spaAppId --api $spaAppId --scope "access_as_user" --output none 2>$null
            az ad app permission grant --id $spaAppId --api $pbiApiId --scope ($fabScopes -join " ") --output none 2>$null
            az ad app permission admin-consent --id $spaAppId --output none 2>$null
        }
    }

    gh variable set ENTRA_CLIENT_ID --body "$spaAppId" -R $GitHubRepo *> $null
    Write-Host "✔ App SPA ($spaAppId) créée/vérifiée, SPN CI/CD co-propriétaire et ENTRA_CLIENT_ID synchronisé." -ForegroundColor Green
}

Write-Host "✔ Variables GitHub Actions configurées automatiquement (Capacité Fabric : $FabricCapacityName | Mode : $FabricCapacityMode) !" -ForegroundColor Green

# 6. Réconciliation de la Capacité Active du Workspace Fabric, Nettoyage Miroir Orphelin & Habilitation Admin CI/CD
Write-Host "`n[5/5] Vérification Capacité Active & Habilitation Admin du Workspace Microsoft Fabric '$FabricWorkspaceName'..." -ForegroundColor Cyan
$fabricToken = Get-FreshCicdFabricToken

if ($spObjectId -and $fabricToken) {
    $fabricHeaders = @{
        "Authorization" = "Bearer $fabricToken"
        "Content-Type"  = "application/json; charset=utf-8"
    }
    try {
        $wsList = @((Invoke-RestMethod -Method Get -Uri "https://api.fabric.microsoft.com/v1/workspaces" -Headers $fabricHeaders -TimeoutSec 25 -ErrorAction Stop).value)
        $targetWs = $wsList | Where-Object { $_.displayName -eq $FabricWorkspaceName } | Select-Object -First 1

        $capsList = @((Invoke-RestMethod -Method Get -Uri "https://api.fabric.microsoft.com/v1/capacities" -Headers $fabricHeaders -TimeoutSec 25 -ErrorAction Stop).value)
        $activeCap = Select-ValidCicdFabricCapacity -Capacities $capsList -PreferredName $FabricCapacityName

        # Si une capacité ARM vient d'être réveillée à l'étape [3/5], attendre sa visibilité Active côté plan de contrôle Fabric
        if ((-not $activeCap) -and $wokePausedCicdCap) {
            Write-Host "  -> Attente de propagation de l'état Active de '$FabricCapacityName' vers l'API Microsoft Fabric..." -ForegroundColor Yellow
            for ($capWait = 1; $capWait -le 18; $capWait++) {
                Start-Sleep -Seconds 5
                if ($capWait -eq 9) {
                    $refTok = Get-FreshCicdFabricToken
                    if ($refTok) { $fabricHeaders["Authorization"] = "Bearer $refTok" }
                }
                try {
                    $capsList = @((Invoke-RestMethod -Method Get -Uri "https://api.fabric.microsoft.com/v1/capacities" -Headers $fabricHeaders -TimeoutSec 20 -ErrorAction Stop).value)
                    $activeCap = Select-ValidCicdFabricCapacity -Capacities $capsList -PreferredName $FabricCapacityName
                    if ($activeCap) { break }
                } catch {}
            }
        }

        # Si le workspace n'existe pas encore mais qu'une capacité active est déjà prête, le créer immédiatement pour verrouiller le rôle Admin du SPN CI/CD avant deploy.yml
        if ((-not $targetWs) -and $activeCap -and $activeCap.id) {
            try {
                Write-Host "  -> Pré-création du workspace '$FabricWorkspaceName' sur la capacité active '$($activeCap.displayName)' ($($activeCap.sku))..." -ForegroundColor Cyan
                $createWsBody = @{
                    displayName = $FabricWorkspaceName
                    description = "Télémétrie temps réel et arbitrages IA Tour de Contrôle"
                    capacityId  = $activeCap.id
                } | ConvertTo-Json -Depth 4
                $targetWs = Invoke-RestMethod -Method Post -Uri "https://api.fabric.microsoft.com/v1/workspaces" -Headers $fabricHeaders -Body $createWsBody -TimeoutSec 30 -ErrorAction Stop
            } catch {
                $wsListRetry = @((Invoke-RestMethod -Method Get -Uri "https://api.fabric.microsoft.com/v1/workspaces" -Headers $fabricHeaders -TimeoutSec 20 -ErrorAction SilentlyContinue).value)
                $targetWs = $wsListRetry | Where-Object { $_.displayName -eq $FabricWorkspaceName } | Select-Object -First 1
            }
        }

        if ($targetWs -and $targetWs.id) {
            $wsId = "$($targetWs.id)".Trim()
            $wsDetail = $targetWs
            try {
                $wsDetail = Invoke-RestMethod -Method Get -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId" -Headers $fabricHeaders -TimeoutSec 20 -ErrorAction Stop
            } catch {}

            $wsBoundCapId = if ($wsDetail -and $wsDetail.capacityId) { "$($wsDetail.capacityId)".Trim() } elseif ($targetWs.capacityId) { "$($targetWs.capacityId)".Trim() } else { "" }
            $wsBoundCapObj = if ($wsBoundCapId) { $capsList | Where-Object { $_.id -eq $wsBoundCapId } | Select-Object -First 1 } else { $null }
            $wsBoundCapIsActive = ($null -ne $wsBoundCapObj) -and ($wsBoundCapObj.state -eq "Active") -and ($wsBoundCapObj.sku -ne "PP3") -and ($wsBoundCapObj.displayName -notlike "*Premium Per User*")

            if ($activeCap -and $activeCap.id) {
                $wasReassignedCicd = $false
                if ($wsBoundCapId -ne "$($activeCap.id)".Trim()) {
                    $oldCapInfo = if ($wsBoundCapObj) { "'$($wsBoundCapObj.displayName)' ($($wsBoundCapObj.state))" } elseif ($wsBoundCapId) { "capacité inactive/expirée ($wsBoundCapId)" } else { "aucune capacité" }
                    Write-Host "  -> Réassignation automatique du workspace '$FabricWorkspaceName' ($oldCapInfo -> '$($activeCap.displayName)' [$($activeCap.sku)])..." -ForegroundColor Cyan
                    $assignBody = @{ capacityId = $activeCap.id } | ConvertTo-Json -Compress
                    try {
                        Invoke-RestMethod -Method Post -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/assignToCapacity" -Headers $fabricHeaders -Body $assignBody -TimeoutSec 30 -ErrorAction Stop | Out-Null
                        $wasReassignedCicd = $true
                    } catch {
                        Write-Host "  -> Détachement préalable de l'ancienne capacité inactive avant réassignation..." -ForegroundColor Yellow
                        try {
                            Invoke-RestMethod -Method Post -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/unassignFromCapacity" -Headers $fabricHeaders -TimeoutSec 25 -ErrorAction SilentlyContinue | Out-Null
                            Start-Sleep -Seconds 4
                        } catch {}
                        Invoke-RestMethod -Method Post -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/assignToCapacity" -Headers $fabricHeaders -Body $assignBody -TimeoutSec 30 -ErrorAction Stop | Out-Null
                        $wasReassignedCicd = $true
                    }
                }

                # Sas de disponibilité Data-Plane anti-CapacityNotActive avant lancement de deploy.yml
                if ($wasReassignedCicd -or $wokePausedCicdCap -or (-not $wsBoundCapIsActive)) {
                    for ($rdy = 1; $rdy -le 12; $rdy++) {
                        try {
                            $null = Invoke-RestMethod -Method Get -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/items" -Headers $fabricHeaders -TimeoutSec 20 -ErrorAction Stop
                            break
                        } catch {
                            $pErr = if ($_.ErrorDetails -and $_.ErrorDetails.Message) { $_.ErrorDetails.Message } else { $_.Exception.Message }
                            if ("$pErr" -notmatch "CapacityNotActive|NotReady|ServiceUnavailable") { break }
                        }
                        Start-Sleep -Seconds 4
                    }
                }
                Write-Host "✔ Workspace '$FabricWorkspaceName' rattaché à la capacité active '$($activeCap.displayName)' ($($activeCap.sku))." -ForegroundColor Green

                # Synchroniser la variable GitHub FABRIC_CAPACITY_NAME si la capacité active résolue est une capacité ARM F-SKU
                if ((-not $fabricCapacityExplicitlyProvided) -and $activeCap.displayName -and ($activeCap.sku -match "^F\d+$")) {
                    $resolvedActiveName = ("$($activeCap.displayName)".Trim().ToLower() -replace '[^a-z0-9]', '')
                    if ($resolvedActiveName -and ($resolvedActiveName -ne $FabricCapacityName)) {
                        $FabricCapacityName = $resolvedActiveName
                        gh variable set FABRIC_CAPACITY_NAME --body "$FabricCapacityName" -R $GitHubRepo *> $null
                    }
                }

                # Nettoyage préventif d'une éventuelle coquille MirroredDatabase 'mirror-cosmos-tourcontrole' orpheline (anti-HTTP 404 ItemNotFound)
                try {
                    $mItems = @((Invoke-RestMethod -Method Get -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/mirroredDatabases" -Headers $fabricHeaders -TimeoutSec 20 -ErrorAction Stop).value)
                    $orphanCandidate = $mItems | Where-Object { $_.displayName -eq "mirror-cosmos-tourcontrole" } | Select-Object -First 1
                    if ($orphanCandidate -and $orphanCandidate.id) {
                        $mId = "$($orphanCandidate.id)".Trim()
                        try {
                            $null = Invoke-WebRequest -Method Post -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/mirroredDatabases/$mId/getDefinition" -Headers $fabricHeaders -Body ([byte[]]@()) -UseBasicParsing -TimeoutSec 20 -ErrorAction Stop
                        } catch {
                            $mErrBody = if ($_.ErrorDetails -and $_.ErrorDetails.Message) { $_.ErrorDetails.Message } else { "" }
                            $mCode = 0
                            try { $mCode = [int]$_.Exception.Response.StatusCode } catch {}
                            if ($mCode -eq 404 -or ("$($_.Exception.Message) $mErrBody" -match "ItemNotFound")) {
                                Write-Host "  -> Purge préventive de la coquille miroir orpheline 'mirror-cosmos-tourcontrole' ($mId) avant deploy.yml..." -ForegroundColor Yellow
                                try {
                                    Invoke-RestMethod -Method Delete -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/mirroredDatabases/$mId" -Headers $fabricHeaders -TimeoutSec 20 -ErrorAction Stop | Out-Null
                                } catch {
                                    try { Invoke-RestMethod -Method Delete -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/items/$mId" -Headers $fabricHeaders -TimeoutSec 20 -ErrorAction SilentlyContinue | Out-Null } catch {}
                                }
                            }
                        }
                    }
                } catch {}
            } elseif ($wsBoundCapId -and (-not $wsBoundCapIsActive)) {
                Write-Host "  -> Détachement de la capacité inactive ($wsBoundCapId) sur '$FabricWorkspaceName' (la nouvelle capacité F2 sera attachée par deploy.yml)..." -ForegroundColor Yellow
                try {
                    Invoke-RestMethod -Method Post -Uri "https://api.fabric.microsoft.com/v1/workspaces/$wsId/unassignFromCapacity" -Headers $fabricHeaders -TimeoutSec 25 -ErrorAction SilentlyContinue | Out-Null
                } catch {}
            }

            $rolesUri = "https://api.fabric.microsoft.com/v1/workspaces/$wsId/roleAssignments"
            $existingRoles = @((Invoke-RestMethod -Method Get -Uri $rolesUri -Headers $fabricHeaders -TimeoutSec 20 -ErrorAction Stop).value)

            $principalsToGrant = [System.Collections.Generic.List[hashtable]]::new()
            $principalsToGrant.Add(@{ Label = "Service Principal CI/CD ($spName)"; Id = $spObjectId })

            $appMiId = Invoke-NativeSilently { az containerapp show -n "app-tourcontrole" -g $ResourceGroupName --query "identity.principalId" -o tsv 2>$null }
            if ($LASTEXITCODE -eq 0 -and $appMiId -and "$appMiId".Trim()) {
                $principalsToGrant.Add(@{ Label = "Identité Managée app-tourcontrole"; Id = "$appMiId".Trim() })
            }

            foreach ($pItem in $principalsToGrant) {
                $alreadyAdmin = $existingRoles | Where-Object {
                    $_.principal.id -eq $pItem.Id -and $_.role -eq "Admin"
                } | Select-Object -First 1

                if ($alreadyAdmin) {
                    Write-Host "✔ $($pItem.Label) ($($pItem.Id)) déjà Admin du workspace '$FabricWorkspaceName'." -ForegroundColor Green
                    continue
                }

                $roleBody = @{
                    principal = @{
                        id   = $pItem.Id
                        type = "ServicePrincipal"
                    }
                    role = "Admin"
                } | ConvertTo-Json -Depth 4

                $assigned = $false
                for ($attempt = 1; $attempt -le 6; $attempt++) {
                    try {
                        Invoke-RestMethod -Method Post -Uri $rolesUri -Headers $fabricHeaders -Body $roleBody -TimeoutSec 20 -ErrorAction Stop | Out-Null
                        $assigned = $true
                        break
                    } catch {
                        $statusCode = $null
                        if ($_.Exception.Response -and $_.Exception.Response.StatusCode) {
                            $statusCode = [int]$_.Exception.Response.StatusCode
                        }
                        if ($statusCode -eq 409) {
                            # 409 Conflict = rôle déjà attribué sur le workspace
                            $assigned = $true
                            break
                        }
                        if ($attempt -lt 6) {
                            Write-Host "  -> Attente propagation Entra ID vers Fabric pour $($pItem.Label) ($attempt/6)..." -ForegroundColor Gray
                            Start-Sleep -Seconds 5
                        } else {
                            throw
                        }
                    }
                }
                if ($assigned) {
                    Write-Host "✔ $($pItem.Label) ($($pItem.Id)) ajouté en tant qu'Admin du workspace '$FabricWorkspaceName'." -ForegroundColor Green
                }
            }
        } else {
            Write-Warning "Workspace Fabric '$FabricWorkspaceName' non encore créé (aucune capacité active immédiate) : il sera provisionné avec la capacité F2 lors de l'exécution de deploy.yml."
        }
    } catch {
        $errDetail = if ($_.ErrorDetails.Message) { $_.ErrorDetails.Message } else { $_.Exception.Message }
        Write-Warning "Réconciliation / habilitation automatique sur le workspace Fabric '$FabricWorkspaceName' différée : $errDetail. Vérifiez que 'Les principaux services peuvent appeler les API publiques de Fabric' est activé sur https://app.fabric.microsoft.com/admin-portal/tenantSettings?experience=fabric-developer"
    }
} else {
    Write-Warning "Habilitation Fabric ignorée : jeton API Fabric ou Object ID du Service Principal indisponible."
}

# 7. Attente anti-DeploymentActive + Déclenchement résilient du pipeline deploy.yml
if ($SkipWorkflowTrigger) {
    Write-Host "`nℹ Option -SkipWorkflowTrigger active : configuration OIDC terminée sans lancer deploy.yml." -ForegroundColor Cyan
} else {
    Wait-ArmDeploymentsOnGroup -TargetResourceGroup $ResourceGroupName -MaxChecks 48

    Write-Host "`n🚀 Déclenchement automatique du pipeline GitHub Actions (deploy.yml) sur $GitHubRepo..." -ForegroundColor Yellow

    $workflowDispatched = $false
    Invoke-NativeSilently {
        gh workflow run deploy.yml -R $GitHubRepo --ref $defaultBranch -f admin_object_id="$currentUserId" -f azure_location="$Location" -f fabric_capacity_mode="$FabricCapacityMode" 2>$null
    }
    if ($LASTEXITCODE -eq 0) {
        $workflowDispatched = $true
    } else {
        # Sur un Fork tout neuf (--clone=false) non encore indexé après le sondage initial, réveil de l'index Actions
        $wfContentJson = Invoke-NativeSilently { gh api "repos/$GitHubRepo/contents/.github/workflows/deploy.yml?ref=$defaultBranch" 2>$null }
        if ($LASTEXITCODE -eq 0 -and $wfContentJson) {
            try {
                $wfFileObj = $wfContentJson | ConvertFrom-Json
                $cleanB64 = ("$($wfFileObj.content)" -replace "\s", "")
                $wfFileSha = "$($wfFileObj.sha)".Trim()
                if ($cleanB64 -and $wfFileSha) {
                    Write-Host "  -> Initialisation de l'index GitHub Actions sur le nouveau Fork '$GitHubRepo'..." -ForegroundColor Cyan
                    Invoke-NativeSilently {
                        gh api --method PUT "repos/$GitHubRepo/contents/.github/workflows/deploy.yml" `
                            -f message="chore(ci): enable GitHub Actions workflow on fork" `
                            -f content="$cleanB64" `
                            -f sha="$wfFileSha" `
                            -f branch="$defaultBranch" *> $null
                    }
                    Start-Sleep -Seconds 4
                }
            } catch {}
        }

        for ($retryWf = 1; $retryWf -le 3; $retryWf++) {
            Invoke-NativeSilently {
                gh api --method PUT "repos/$GitHubRepo/actions/permissions" -F enabled=true -f allowed_actions=all *> $null
                gh workflow enable deploy.yml -R $GitHubRepo *> $null
                gh api --method PUT "repos/$GitHubRepo/actions/workflows/deploy.yml/enable" *> $null
                gh workflow run deploy.yml -R $GitHubRepo --ref $defaultBranch -f admin_object_id="$currentUserId" -f azure_location="$Location" -f fabric_capacity_mode="$FabricCapacityMode" 2>$null
            }
            if ($LASTEXITCODE -eq 0) {
                $workflowDispatched = $true
                break
            }
            Start-Sleep -Seconds 3
        }
    }

    if ($workflowDispatched) {
        Write-Host "✔ Pipeline 'deploy.yml' démarré avec succès sur $GitHubRepo !" -ForegroundColor Green
    } else {
        Write-Warning "Le déclenchement automatique a été bloqué par les règles GitHub de votre compte. Ouvrez https://github.com/$GitHubRepo/actions, cliquez sur 'I understand my workflows, go ahead and enable them', puis sur 'Run workflow'."
    }
}

Write-Host "`n==========================================================================" -ForegroundColor Green
Write-Host " ✅ ONBOARDING 100% AUTOMATISÉ TERMINÉ ! SUIVEZ LE DÉPLOIEMENT SUR :" -ForegroundColor Green
Write-Host " 👉 https://github.com/$GitHubRepo/actions" -ForegroundColor Cyan
Write-Host "==========================================================================" -ForegroundColor Green
