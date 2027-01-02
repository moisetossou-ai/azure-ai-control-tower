# 🚀 Infrastructure-as-Code & Zero-Trust Deployment Guide (`deploy/` — `v1.0.1`)

> 🌐 **Language:** [🇫🇷 Version Française](./README.md) | **🇬🇧 English Version** | [⬅️ Back to Main README](../README.en.md)

> **Designed, Architected, and Engineered by Moïse Tossou**  
> *AI Solutions Architect & Senior IT Project Director | End-to-End Enterprise AI (Multi-Agent Systems, Multi-LLM, RAG & Cloud-to-Edge), Microsoft Foundry, Fabric & Zero-Trust Governance*  
> 🔗 **Official Portal:** [www.moisetossou-ai.com](https://www.moisetossou-ai.com)

This directory contains all automation artifacts, **Bicep / ARM** templates, the interactive Zero-Touch installation portal, and the automated HTTPS security test suite required to provision the entire Azure stack within an isolated perimeter (`rg-tourcontrole-prod`) and connect **Microsoft Fabric Real-Time Intelligence**, **Azure Maps Gen2**, and **Microsoft Foundry (`AIServices` / Azure OpenAI)** via **Managed Identity RBAC & Azure Key Vault** (with optional **Zero-Trust Azure API Management — APIM Proxy** support).

👉 **[Open the Interactive Online Installation Wizard](https://moisetossou-ai.github.io/azure-ai-control-tower/deploy/install-portal.html)**

---

## 📂 Contents of the `deploy/` Directory

| File | Technical Role (`v1.0.1`) |
| :--- | :--- |
| **`install-portal.html`** | Dual-mode interactive Zero-Touch Web Wizard (**Light Mode** for Managers / **Expert Mode** for Engineers) across 4 unlockable steps: RBAC pre-flight gate (`-CheckOnly` in ~30s), full provisioning (~30 min) with optional **256-bit E2EE** live progress sync and anti-drop polling, CISO firewall request kit, *Services & Costs* FinOps estimator, Auto-Fork OIDC CI/CD wizard, and Clean-Slate purge script. |
| **`deploy_full_stack.ps1`** | 6-phase PowerShell orchestrator (33 sub-steps): blocking permission pre-flight (`-CheckOnly`), executive simplified console mode (`-LightConsole` with full technical audit archived in `$HOME/tourcontrole-install-expert.log`), strict PKCE Entra ID SPA Registration, Microsoft Foundry (`AIServices` / Azure OpenAI — `gpt-5-mini` default) model deployment secured via Managed Identity RBAC & Key Vault (plus optional Zero-Trust APIM Proxy), clean ACR cloud build without `.env` (`--admin-enabled false` + `AcrPull`), Bicep infrastructure, autonomous FinOps Cron Job, live Microsoft Fabric topology, and anti-Cold-Start warm-up. |
| **`setup_cicd.ps1`** | Zero-Touch CI/CD onboarding with smart **Auto-Fork**: creates a secretless **OIDC** federated identity between GitHub Actions and Microsoft Entra ID, locks federation onto the immutable numeric repository ID, enforces `Application.ReadWrite.OwnedBy` on Microsoft Graph, and scopes ARM roles strictly to `rg-tourcontrole-prod`. |
| **`finops-workers-rbac.bicep`** | Declarative Zero-Trust least-privilege Bicep module granting `Contributor` strictly scoped to `worker-simulateur` and `worker-agent-ia` to the managed identities of `app-tourcontrole` and `job-tourcontrole-finops` (native `0`-replica • `€0.00/hr` ARM stop/start). |
| **`main.bicep`** | Infrastructure-as-Code template declaring Serverless Cosmos DB (`minimalTlsVersion: 'Tls12'`, native 90-day TTL, free `Continuous7Days` backup), Azure Maps Gen2, Event Hubs (`fleet-telemetry`), RBAC Key Vault, Log Analytics / App Insights, and Container Apps (`allowInsecure: false`, `ALLOW_INITIAL_ADMIN_BOOTSTRAP: 'false'`, Key Vault `secretRef` bindings). |
| **`run_recette_https.ps1`** | Automated post-deployment security acceptance suite (19 OWASP, Zero-CDN & Zero-Trust checks): live verification of `HSTS`, strict `CSP` without `'unsafe-inline'`, `X-Frame-Options: DENY`, `nosniff`, anonymous `401`/`403` rejection on REST & WebSockets, session isolation, and EU AI Act audit integrity. |
| **`Deploy_Information.jpg`** | Visual architecture diagram summarizing the 6-phase installation pipeline executed by `deploy_full_stack.ps1`. |
| **`README.md` & `README.en.md`** | Bilingual (FR / EN) Infrastructure-as-Code architecture, Zero-Trust governance, and post-deployment security acceptance guides. |

---

## 🧭 Quick-Start Guide for the Interactive Portal (`install-portal.html`)

Open **`deploy/install-portal.html`** in your browser and follow the generated commands in [Azure Cloud Shell](https://shell.azure.com).

### Purpose of the 4 Tabs

| Tab | Purpose | When to use it? |
| :--- | :--- | :--- |
| **1. Guided Installation** | 4-step progressive wizard: Cloud Shell → Permission Pre-Flight (~30s) → Full Deployment (~30 min) → HTTPS Verification. | **By default** for initial provisioning (`DEDICATED_TEST` is pre-selected to protect cloud budgets via 15-min Auto-Pause). |
| **2. GitHub CI/CD (Optional)** | Automates repository forking if needed and configures secretless Entra ID OIDC redeployment on `git push`. | When maintaining and customizing your own GitHub fork. |
| **3. Uninstall** | Generates a full Clean-Slate teardown script (Fabric Workspace, Azure RG, Entra ID App, and *soft-delete* purge). | After testing to bring cloud billing back to **€0.00**. |
| **4. Services & Costs** | Lists all provisioned PaaS/Serverless resources and monthly FinOps estimates by profile (Eco Baseline, FT1 Trial, Shared, Dedicated F2–F64, Hybrid Fabric-Paused `€0/hr`). | Before deployment to validate budget sizing. |

### Purpose of the Main Controls

* **Mode Light / Mode Expert** *(top-right switch)*: **Light Mode** (default) displays a streamlined 4-milestone executive view and enables `-LightConsole` in Cloud Shell; **Expert Mode** reveals all 33 timed sub-steps, target parameters, and raw execution logs.
* **Live Auto-Sync (256-bit E2EE)** *(cockpit checkbox)*: Streams real-time progress from Cloud Shell to your browser using client-side 256-bit AES-GCM end-to-end encryption (disabled by default in Sovereign Enterprise mode; zero plaintext secrets, tokens, or Azure IDs are transmitted).
* **Flux RSSI / CISO Firewall Kit** *(header & cockpit button)*: Displays the outbound egress port matrix (`ntfy.sh` over `TCP 443` Egress only when live sync is opted in, 0 inbound ports) and a ready-to-send CISO approval email template.
* **Missing Permissions? IT Email** *(Step 2)*: Generates a ready-to-copy RBAC request (`Contributor` scoped to `rg-tourcontrole-prod` and Fabric Developer API security group) for your Cloud Admin team.
* **Demo Preview** *(cockpit)*: Runs a 15-second visual simulation of all 33 steps before launching the actual deployment.

---

## 🔐 Security Governance, Least Privilege & CISO / DPO Compliance (`v1.0.1`)

[![Zero-Trust Security Sequence Diagram](../assets/screenshots/16-Sequence-Securite-ZeroTrust.jpg)](../assets/screenshots/16-Sequence-Securite-ZeroTrust.jpg)

The deployment pipeline enforces enterprise Zero-Trust standards out of the box (full compliance matrix in [`../HOMOLOGATION_RSSI_DPO_v1.md`](../HOMOLOGATION_RSSI_DPO_v1.md)):

1. **Locked Initial `Admin.All` Bootstrap (`ADMIN_USER_OBJECT_ID`) & Strict App RBAC:**
   * `deploy_full_stack.ps1` and `setup_cicd.ps1` automatically resolve the installer's **immutable Microsoft Entra ID Object ID** (`oid`) and bind it on `app-tourcontrole` with `ALLOW_INITIAL_ADMIN_BOOTSTRAP="false"`.
   * Any other tenant user signing in without an explicit role assignment is rejected in **Fail-Closed mode (`403` / WebSocket `1008`, `ct-zt-locked` gate)**, while `GET /api/settings/domain` exposes only non-sensitive generic UI display labels.
   * Server-side RS256 JWT validation (`core/security.py`) via a singleton `PyJWKClient` cache, strict `iss` / `aud` / `tid` cross-checking, immutable-claim authorization, and strict RBAC isolation of all **6 Administration modules** (*Simulator*, *AI Usage & Tokens*, *Rules & Parameters*, *Entra ID RBAC & Admin*, *Customization Studio*, and *PRO Data Connection*) exclusively to **`Admin.All`**.

2. **Secretless Foundry Access (`Managed Identity` Default / Optional APIM Proxy), ARM Least Privilege & Private Registry (`AcrPull`):**
   * By default, inference requests to **Microsoft Foundry (`AIServices` / Azure OpenAI)** authenticate via **Managed Identity RBAC (`Cognitive Services OpenAI User`)** and **Azure Key Vault** references. An **Azure API Management (APIM)** gateway with proxy-side XML `set-header api-key` injection is supported as an optional layer for centralized API governance: zero LLM API keys exist in application code or browser traffic, and strategic technical identifiers are masked by default (`***`) in the UI.
   * Static admin credentials on Azure Container Registry are disabled (`--admin-enabled false`). All workloads (`app-tourcontrole`, `worker-simulateur`, `worker-agent-ia`, `job-tourcontrole-finops`) pull images exclusively via System-Assigned Managed Identity (`AcrPull`).
   * Granular resource-scoped RBAC assignments (`Reader` on RG, `Key Vault Secrets User`, `Cosmos DB Built-in Data Contributor`, `Cognitive Services OpenAI User`, `Azure Event Hubs Data Sender/Receiver`, and state management scoped strictly to the Container App workers and dedicated Fabric capacity).

3. **Sovereign Installation Mode by Default:**
   * No progress telemetry is sent to external relays unless `-EnablePublicRelaySync` is explicitly opted in; opted-in payloads use **256-bit E2EE** and strip all sensitive Azure identifiers beforehand.

4. **Distributed FinOps Watchdog (15-Min Auto-Pause & Manual-Stop Lock), Hybrid Mode & `CLIENT_SHARED` Protection:**
   * Multi-replica operator activity tracking in Cosmos DB (`SYSTEM_HEARTBEAT` / `SYSTEM_GOVERNANCE`) paired with `core/finops_workers_lifecycle.py` and `job-tourcontrole-finops` (`*/10 * * * *`) enforces **`€0.00/hr`** Auto-Pause after **15 minutes of inactivity** on `DEDICATED_TEST` capacities (ignoring passive `?passive=1` background polls, cleanly auto-waking on active authenticated operator return within a 95-second ARM anti-race grace window, while **explicit manual stop (`manual_stop`) enforces a strict `€0.00/hr` lock** unlockable only by **`Admin.All`** operators with `oid` audit logging until an explicit *Resume / Wake* click), supports **"Pause Fabric Only (`€0/hr`) / AI-Only"** hybrid operation, and strictly protects shared enterprise capacities (`CLIENT_SHARED`).

5. **OWASP HTTP Headers & Strict CSP (8 Modular ES6 Bundles `ui68`–`ui69` / `wiz50`):**
   * Secrets mounted exclusively from **Azure Key Vault** (`secretRef`), `ALLOWED_ORIGINS` restricted to the exact HTTPS Container App FQDN, `Strict-Transport-Security`, `X-Frame-Options: DENY`, `X-Content-Type-Options: nosniff`, and a strict `Content-Security-Policy` without `'unsafe-inline'` in `script-src`.

---

## 🏗️ Provisioned Cloud Resources (`main.bicep` & `deploy_full_stack.ps1`)

[![Automatically provisioned Azure services](../assets/screenshots/Azure_services.jpg)](../assets/screenshots/Azure_services.jpg)

1. **Web App, Multi-Agent Workers & FinOps Job (`Azure Container Apps` — Scale-to-Zero):**
   * **`app-tourcontrole` (`main.py`):** FastAPI API Gateway & `100dvh` real-time SPA portal (12 business and admin tabs, **13 hot-swappable industry presets**, 2-row Full-Screen Map toolbar with *Center France / Zoom All Vehicles* framing, 17 embedded MP3 audio guides, 55-term Executive Glossary, HTTPS enforced, `SystemAssigned` Managed Identity).
   * **`worker-agent-ia` (`fabric_agent_consumer.py` & `agent_graph.py`):** Continuous Event Hubs consumer running the parallel **4-agent LangGraph** state machine (Agent 1: GDPR `DriverToken` & **0-Token FinOps Edge Gating** + 15-min cooldown; Agent 2: Fabric KQL `CheckDriverRSE` +45m break compliance via `fabric_kql_service.py`; Agent 3: Heavy-Truck Azure Maps GPS Router & WMS docks; Agent 4: Financial SLA Arbiter & HITL escalation on € threshold or `P3` emergency) with OpenTelemetry tracing.
   * **`worker-simulateur` (`fabric_realtime_simulator.py`):** Multi-domain 30-vehicle demonstration telemetry generator across all 13 industry presets, active in Demo Mode and **automatically deallocated to `0` replicas in Production (PRO) Mode** so synthetic telemetry never pollutes live customer acceptance runs or forensic audit trails.
   * **`job-tourcontrole-finops` (`core/finops_watchdog_job.py`):** Autonomous Cron Job (`*/10 * * * *`) coordinating multi-replica Auto-Pause.

2. **Generative AI, Live TPM Resilience & Zero-Trust Access (`Microsoft Foundry AIServices` & Key Vault / Optional APIM):**
   * **`gpt-5-mini`** serves as the default reference deployment in telemetry and audit views (`view-usage`), while `gpt-5.4-mini`, `gpt-4.1-mini`, `gpt-4o-mini`, and `gpt-4o` (plus custom deployment names) remain selectable or deployable based on regional quota availability. Managed Identity RBAC authentication by default (or optional Zero-Trust APIM gateway injection), live Canary REST `/chat/completions` probe, real-time TPM quota monitoring (`IA Active • TPM OK`), and automatic 0-token deterministic fallback on `HTTP 429` saturation.

3. **GDPR Persistence, Auto-Saved App State & Zero-ETL Mirroring (`Azure Cosmos DB Serverless`):**
   * `TourDeControleDB` / `production_state` container with `minimalTlsVersion: 'Tls12'`, automatic hot-reload persistence of SLA matrices, domain profiles, Entra ID user preferences, and FinOps power choices, automated **90-day GDPR retention** (`ttl = 7776000` on `HISTORY_HITL` and `HISTORY_USAGE`), source pseudonymization (`DRV-RGPD-<HEX6>`), and free **`Continuous7Days`** backup for OneLake Mirroring.

4. **Streaming & Real-Time Intelligence (`Azure Event Hubs` & `Microsoft Fabric`):**
   * **Azure Event Hubs** (`fleet-telemetry`, `Standard` SKU with dedicated `fabric-eventstream` Consumer Group, or automatic fallback to `$Default` on `Basic` SKU).
   * Isolated workspace `ws-tourcontrole-prod-telemetry`, KQL Eventhouse `eh_tourcontrole_telemetry` (`FleetTelemetry` table), live Eventstream `es-fleet-telemetry`, Data Activator `act-fleet-alerts`, Cosmos DB Mirroring `mirror-cosmos-tourcontrole`, and OneLake shortcut `CosmosProductionState`.
   * **Hot-Reload SKU Sizing (`F2` to `F64`), Hybrid Pause & Serverless Eco Core:** Deployable without Fabric (`-EnableFabric $false`, `< €0.50/day`) and ready for 1-click provisioning, Fabric-only suspension (`€0/hr` on Fabric with AI kept live), live SKU resizing in ~60s, or full teardown from *Rules & Parameters*.

---

## 🏗️ The 6 Installation Phases (`deploy_full_stack.ps1` — `~30 minutes`)

![Deployment Architecture and 6-Phase Pipeline](./Deploy_Information.jpg)

> 💡 For the complete end-to-end view combining the secretless OIDC CI/CD pipeline and the Zero-Trust Production Runtime, also see [`../assets/screenshots/15-Architecture-CICD-Runtime-ZeroTrust.jpg`](../assets/screenshots/15-Architecture-CICD-Runtime-ZeroTrust.jpg) and the 4-agent LangGraph diagram [`../assets/screenshots/14-Workflow-LangGraph-4-Agents.jpg`](../assets/screenshots/14-Workflow-LangGraph-4-Agents.jpg).

* **[1/6] Blocking Pre-Flight Gate & Initialization (`1.1` → `1.8`):** Validates Azure CLI session, local `main.bicep` and `Dockerfile`, ARM RBAC write permissions, registration of all 11 Azure Resource Providers, Microsoft Graph rights, Microsoft Foundry model quota, and Microsoft Fabric API access before creating `rg-tourcontrole-prod`.
* **[2/6] Zero-Trust Microsoft Entra ID Setup (`2.1` → `2.4`):** Configures the SPA App Registration (strict PKCE), instantiates the Service Principal, exposes `api://<ClientId>` with the `access_as_user` scope and all 4 business App Roles (`Admin.All`, `Operations.Manager`, `Dispatcher.Approver`, `FinOps.Auditor`), and assigns `Admin.All` to the deployer.
* **[3/6] Microsoft Foundry / OpenAI & Secure Access Provisioning (`3.1` → `3.4`):** Provisions the AI resource (`AIServices` / `S0`), deploys the available reference GPT model (`gpt-5-mini` default or regional equivalent), configures secure access (Managed Identity RBAC by default and/or APIM gateway if enabled), and validates a live `/chat/completions` inference probe.
* **[4/6] Clean ACR Cloud Build & Bicep Infrastructure (`4.1` → `4.2`):** Builds a clean Docker image on Azure Container Registry via `az acr build` (strict `.env` exclusion, static admin disabled) and deploys the serverless stack via `deploy/main.bicep` and `deploy/finops-workers-rbac.bicep`.
* **[5/6] Zero-Trust Bindings, 4-Agent Workers, FinOps Job & Live Microsoft Fabric (`5.1` → `5.5`):** Stores secrets in Key Vault (`cosmos-key`, `maps-key`, and `apim-key` when applicable), applies least-privilege RBAC (`AcrPull`, Foundry/OpenAI, Event Hubs, Cosmos DB, ARM worker lifecycle), deploys `worker-agent-ia`, `worker-simulateur`, and `job-tourcontrole-finops`, syncs SPA Redirect URIs, provisions the end-to-end Fabric Real-Time Intelligence pipeline, and activates the €15/month FinOps budget alert.
* **[6/6] Anti-Cold-Start Warm-Up, HTTPS Readiness & Handover (`6.1` → `6.2`):** Warms up the production Container App, runs live HTTPS health (`/docs`) and Entra ID config (`/api/auth-config`) probes, and prints the executive handover summary.

---

## 🔌 Post-Deployment Onboarding of Real Client Data ("PRO Data Connection")

Once deployment finishes, transitioning from **Demonstration Mode** (`worker-simulateur`) to live client telemetry requires zero Azure redeployment and is managed directly from the 6th **Administration** tab: **PRO Data Connection** (restricted exclusively to **`Admin.All`**).

[![13 - 3 PRO Client Inputs Connection Architecture](../assets/screenshots/13-Schema-connexion-Pro.jpg)](../assets/screenshots/13-Schema-connexion-Pro.jpg)

1. **5 Automated Production Guardrails with Live Progress & Instant Cancel (`Esc`):** Deallocates the demo simulator (`€0.00/hr`) and purges the 30 fictional vehicles, wakes up Microsoft Fabric and locks **`CLIENT_SHARED` (Protected Client Capacity)** against auto-pause, aligns vehicle IDs to the active industry prefix (across all 13 presets or custom profiles), hashes driver names locally (`DRV-RGPD-<HEX6>`), and auto-geocodes French cities (diagrams `13-Schema-connexion-Pro.jpg` and `19-Schema-connexion-Pro.jpg`).
2. **3 Ready-to-Use Client Ingestion Channels:**
   * **PRO Input #1 — Embedded IoT & GPS Telematics:** High-throughput AMQP over TLS (`port 5671`) / Apache Kafka streaming directly into the **`fleet-telemetry`** Event Hub (downloadable secretless Entra ID Python producer included in the UI).
   * **PRO Input #2 — Client TMS / ERP Systems:** HTTPS REST / JSON Webhooks via `POST /api/telemetry/ingest` authenticated with an Entra ID Bearer JWT (includes a built-in 10-vehicle live test generator with 3 HITL cases).
   * **PRO Input #3 — Driver Mobile App, Dock Terminals & CSV/Excel Imports:** Real-time HTTPS / WebSocket field updates and drag-and-drop CSV/Excel fleet imports with in-browser local anonymization.

---

## ⚡ CLI Deployment & Security Acceptance Procedures

### Option A — Pre-Flight Audit, Sovereign Deployment & HTTPS Security Suite (Cloud Shell or Local)

```powershell
# 0. (Optional, local workstation) Ruff static check & unit test suite (test_health.py, test_security_hardening.py, test_sla_engine.py)
ruff check .
$env:PYTHONPATH = "."
python -m pytest tests/unit/ -v --tb=short

# 1. Blocking permission pre-flight check in ~30s (creates zero resources, zero external traffic)
pwsh -File ./deploy/deploy_full_stack.ps1 -Location "swedencentral" -FabricCapacityMode "DEDICATED_TEST" -CheckOnly

# 2a. Recommended Demo / UAT installation with 15-min €0.00/hr Auto-Pause F2 (~30 min)
pwsh -File ./deploy/deploy_full_stack.ps1 -Location "swedencentral" -FabricCapacityMode "DEDICATED_TEST"

# 2b. Full installation in Light / Manager Mode (clean progress bar + archived IT log)
pwsh -File ./deploy/deploy_full_stack.ps1 -Location "swedencentral" -FabricCapacityMode "DEDICATED_TEST" -LightConsole

# 2c. Enterprise Production deployment on shared Fabric capacity (protected against Auto-Pause)
pwsh -File ./deploy/deploy_full_stack.ps1 -Location "swedencentral" -FabricCapacityMode "CLIENT_SHARED"

# 2d. Serverless Eco Baseline (< €0.50/day, Fabric activatable later in 1 click from UI)
pwsh -File ./deploy/deploy_full_stack.ps1 -Location "swedencentral" -EnableFabric $false

# 3. Post-deployment security acceptance suite (19 OWASP, Zero-CDN, strict CSP, 401/403 & EU AI Act checks)
pwsh -File ./deploy/run_recette_https.ps1 -AppUrl "https://<fqdn-app-tourcontrole>"
```

### Option B — Secretless GitHub Actions CI/CD Onboarding (Auto-Fork & OIDC)

```powershell
pwsh -File ./deploy/setup_cicd.ps1 -GitHubRepo "<your-org-or-user>/azure-ai-control-tower" -Location "swedencentral" -FabricCapacityMode "DEDICATED_TEST"
```

---

© 2026 **Moïse Tossou** — *AI Solutions Architect & Senior IT Project Director* • [www.moisetossou-ai.com](https://www.moisetossou-ai.com).