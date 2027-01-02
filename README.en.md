# 🚀 Multi-Domain AI Control Tower — Enterprise Edition (`v1.0.1`)

> 🌐 **Language / Langue :** [🇫🇷 Version Française](./README.md) | **🇬🇧 English Version** | [📋 Release Notes `v1.0.1`](./RELEASE_NOTES_v1.0.1.md) | [🚀 IaC Deployment Guide (`deploy/`)](./deploy/README.en.md) | [🛡️ CISO / DPO Compliance Dossier](./HOMOLOGATION_RSSI_DPO_v1.md)

> **Designed, Architected, and Engineered by Moïse Tossou**  
> *AI Solutions Architect & Senior IT Project Director | End-to-End Enterprise AI (Multi-Agent Systems, Multi-LLM, RAG & Cloud-to-Edge), Microsoft Foundry, Fabric & Zero-Trust Governance*  
> 🔗 **Official Portal:** [www.moisetossou-ai.com](https://www.moisetossou-ai.com) • **License:** Apache 2.0

[![00 - Multi-Domain Platform](./assets/screenshots/00-Plateforme-Multi-Métiers.jpg)](./assets/screenshots/00-Plateforme-Multi-Métiers.jpg)

The **Multi-Domain AI Control Tower (`azure-ai-control-tower` — `v1.0.1`)** is an open-source **real-time mobile fleet supervision platform** built to anticipate schedule disruptions, price contractual **SLA** delay impacts down to the minute, and reduce financial penalty costs under **Human-in-the-Loop (HITL)** governance.

It combines a parallel **4-agent LangGraph** orchestrator, **Microsoft Fabric Real-Time Intelligence** (Eventstream, KQL Eventhouse, Data Activator & OneLake Mirroring), **Microsoft Foundry (`AIServices` / Azure OpenAI)** secured via **Managed Identity RBAC & Azure Key Vault** (with optional **Zero-Trust Azure API Management — APIM** gateway support), **Azure Maps Gen2**, **Serverless Azure Cosmos DB**, and **Microsoft Entra ID (OAuth2 PKCE)**—while driving idle infrastructure costs down to **`€0.00/hr`** via native ARM FinOps lifecycle automation.

👉 **[Launch the Interactive Zero-Touch Installation Wizard (`install-portal.html`)](https://moisetossou-ai.github.io/azure-ai-control-tower/deploy/install-portal.html)**

---

## ✨ What's New & Core Capabilities in `v1.0.1`

* **Parallel 4-Agent Orchestration (`LangGraph` Fan-Out / Fan-In):** Deterministic **0-token** local *Edge Gating* (+ 15-min per-vehicle cooldown) filtering nominal frames, real-time KQL driving-time compliance (**RSE +45 min** mandatory break), commercial **Azure Maps Gen2** routing (with *Eco GPS* optimization), and financial SLA arbitration with **HITL** escalation above your euro threshold or on `P3` critical emergencies.
* **`€0.00/hr` ARM FinOps Lifecycle & Hybrid "Fabric-Only Paused" Mode (`v1.0.1`):** Native ARM deallocation (`/stop` $\rightarrow$ `0` replicas) of `worker-simulateur` and `worker-agent-ia` (`core/finops_workers_lifecycle.py`) after **15 minutes of operator inactivity** (`15:00`), passive-poll immunity (`GET /api/state?passive=1`), smart auto-wake on active authenticated operator return (`/api/finops/auto-wake-check`, 95-second ARM anti-race grace window) while **explicit manual stop (`Stop FinOps Transfer`) enforces a strict `€0.00/hr` lock** (unlockable only by `Admin.All` with an audit trail) until an explicit *Resume / Wake* click, plus a new **"Pause Fabric Only (`€0/hr`) / AI-Only"** mode keeping simulation and all 4 AI agents live without paying for the Fabric F2 capacity.
* **Live TPM Quota Telemetry & `HTTP 429` Deterministic Resilience (`v1.0.1`):** Real-time **`IA Active • TPM OK`** status pill, automatic switchover to **Deterministic Local Mode (No AI • 0 tokens)** during rate-limit bursts with live recovery countdown, support for **`gpt-5.4-mini`**, `gpt-5-mini`, `gpt-4.1-mini`, `gpt-4o-mini` (+ custom deployment names), and 1-click 10K TPM Foundry deployment.
* **Reference Deployment & Optional APIM Gateway:** `gpt-5-mini` is the default reference deployment in telemetry and audit views (`view-usage`), while `gpt-5.4-mini`, `gpt-4.1-mini`, `gpt-4o-mini`, and `gpt-4o` (plus custom deployment names) remain selectable or deployable depending on regional quotas. LLM access defaults to **Managed Identity RBAC** and **Azure Key Vault**; an **Azure API Management (APIM)** gateway is supported as an optional layer for centralized API governance.
* **12-Tab Real-Time Cockpit, Multi-Theme Maps & HD PDF Export (`v1.0.1`):** Zero-scroll **Full-Screen mode (`100dvh`)**, 3 synchronized Leaflet maps with **4 persisted themes** (*Dark Night Gray* default), UI preferences bound to each Microsoft Entra ID profile, animated HITL map markers, **HD GPS Map + Vehicle Dossier PDF** preview/export, and 1-click **30-truck demo fleet restoration**.
* **No-Code Cross-Industry Studio & "PRO Data Connection" Gateway:** **5-step Customization Studio** (**13 hot-swappable industry presets**, `P1`–`P3` SLA matrices, natural-language custom specialist agents, *Dry-Run* sandbox, `.json` Client Packs) and **3 production ingestion connectors** (*CSV/Excel Import*, *Entra ID HTTPS REST Webhook*, *Event Hubs / Fabric IoT Streaming*) with zero code changes.
* **Built-In MP3 Audio Guides (17 Tracks) & 55-Term Executive Glossary:** Non-blocking floating voice player covering all 12 tabs and 5 Studio steps, interactive 3-channel PRO Data architecture diagram, and an executive 55-term glossary tailored for business leaders, CISOs, and FinOps teams.
* **Zero-Trust Security, Strict CSP & GDPR / EU AI Act Compliance:** Microsoft Entra ID SSO (PKCE, server-side RS256 JWKS validation, `ADMIN_USER_OBJECT_ID` bootstrap lock, `ct-zt-locked` Fail-Closed Cold-Start screen), **6 Administration tabs** strictly locked to `Admin.All`, default UI masking (`***`) of sensitive IDs, source pseudonymization (`DRV-RGPD-<HEX6>`), and hardware **90-day TTL** Cosmos DB purge.

---

## 🏛️ Multi-Agent Architecture, Zero-Trust Security & Real-Time Pipeline

### 1. Parallel 4-Agent LangGraph Workflow

[![14 - 4-Agent LangGraph Workflow](./assets/screenshots/14-Workflow-LangGraph-4-Agents.jpg)](./assets/screenshots/14-Workflow-LangGraph-4-Agents.jpg)

| Agent | Operational Role | FinOps & Compliance Mechanism |
| :--- | :--- | :--- |
| **Agent 1 — FinOps Gatekeeper & GDPR Guard** | Screens incoming telemetry frames and pseudonymizes driver identities (`DRV-RGPD-<HEX6>`). | **0-token Edge Gating** + 15-min per-vehicle anti-burst cooldown on nominal telemetry. |
| **Agent 2 — Regulatory Driving-Time Expert (KQL)** | Queries **Microsoft Fabric Eventhouse** (`CheckDriverRSE`) for cumulative driving time. | Automatically injects mandatory **+45 min** legal rest breaks into adjusted ETAs. |
| **Agent 3 — Live GPS & Dock Capacity Router** | Computes heavy-vehicle routes and live traffic via **Azure Maps Gen2** + WMS dock slots. | **Eco GPS** mode bypasses redundant routing API calls when delay variance is nominal. |
| **Agent 4 — Cognitive Supervisor & SLA Arbiter** | Prices contractual penalties (`P1`/`P2`/`P3`) via Microsoft Foundry (or deterministic fallback). | Autonomous closure (`AUTO_RESOLVED`) below threshold; **`PENDING_HITL`** escalation above threshold or on `P3` critical loads. |

[![17 - Autonomous Agent Decision Cycle](./assets/screenshots/17-Cycle-Decision-Agent-Autonome.jpg)](./assets/screenshots/17-Cycle-Decision-Agent-Autonome.jpg)

[![18 - 4-Step Agent Execution](./assets/screenshots/18-Fonctionnement-Agent-4-Etapes.jpg)](./assets/screenshots/18-Fonctionnement-Agent-4-Etapes.jpg)

### 2. Secretless OIDC CI/CD Pipeline & Zero-Trust Production Runtime

[![15 - Zero-Trust CI/CD & Runtime Architecture](./assets/screenshots/15-Architecture-CICD-Runtime-ZeroTrust.jpg)](./assets/screenshots/15-Architecture-CICD-Runtime-ZeroTrust.jpg)

[![16 - Zero-Trust Security Sequence](./assets/screenshots/16-Sequence-Securite-ZeroTrust.jpg)](./assets/screenshots/16-Sequence-Securite-ZeroTrust.jpg)

---

## 🖥️ Visual Tour of All 12 Tabs & Modules (`v1.0.1`)

### Operations Zone (6 Operational Tabs)

| Tab | Visual Preview | Key Capabilities (`v1.0.1`) |
| :--- | :---: | :--- |
| **01. Control Tower** | [![01 - Control Tower](./assets/screenshots/01-tour-de-controle.jpg)](./assets/screenshots/01-tour-de-controle.jpg) | Real-time WebSocket cockpit, multi-theme Leaflet map (*Dark Night Gray* default), **`100dvh` Full-Screen mode**, **`IA Active • TPM OK`** live indicator, FinOps power controls (15-min Auto-Pause / Fabric-Only at `€0/hr`), and **HD GPS Map + Vehicle Dossier PDF** export. |
| **02. Executive Dashboard** | [![02 - Dashboard](./assets/screenshots/02-dashboard.jpg)](./assets/screenshots/02-dashboard.jpg)<br>[![02-1 - Executive Dashboard View](./assets/screenshots/02-1-dashboard.jpg)](./assets/screenshots/02-1-dashboard.jpg) | Multi-period C-suite analytics (Chart.js): avoided SLA penalties (€), autonomous vs. HITL resolution ratios, `P1`/`P2`/`P3` risk breakdown, and Eventstream throughput (restricted to `Admin.All`, `Operations.Manager`, `FinOps.Auditor`). |
| **03. Full-Screen Map** | [![03 - Full-Screen Map](./assets/screenshots/03-carte-plein-ecran.jpg)](./assets/screenshots/03-carte-plein-ecran.jpg) | Dedicated `100dvh` geospatial wall featuring a **2-row anti-overlap supervision toolbar**: **Top 5 / 10 / 15 halos** selector, live `Arbitrations` inline vumeter, **`Center France` / `Zoom All Vehicles`** framing toggle (`zoomSnap: 0.25`), priority/cargo/search filters (`View All`), and **marker-anchored floating inspection popovers**. |
| **04. HITL Arbitrations** | [![04 - HITL Arbitrations](./assets/screenshots/04-arbitrages-suivi.jpg)](./assets/screenshots/04-arbitrages-suivi.jpg) | **Human-in-the-Loop** 4-eyes decision queue with dedicated map, animated active vehicle focus, itemized ETA + RSE break + SLA exposure breakdown, and audited approval/override actions. |
| **05. History & Costs** | [![05 - History & Costs](./assets/screenshots/05-historique-couts.jpg)](./assets/screenshots/05-historique-couts.jpg) | Immutable forensic ledger (90-day GDPR TTL) of resolved arbitrations with 1-click **PDF, CSV, and JSON** regulatory audit exports. |
| **06. Fleet & Asset Manager** | [![06 - Fleet Manager](./assets/screenshots/06-gestion-flotte-parc.jpg)](./assets/screenshots/06-gestion-flotte-parc.jpg) | Complete live mobile asset inventory, unit inspection, selective purge, and 1-click **Restore 30 Demo Trucks** button. |

### Administration Zone (6 Tabs Strictly Locked to `Admin.All`)

| Tab | Visual Preview | Key Capabilities (`v1.0.1`) |
| :--- | :---: | :--- |
| **07. AI Usage & Tokens** | [![07 - AI Usage & Tokens](./assets/screenshots/07-usage-ia-tokens.jpg)](./assets/screenshots/07-usage-ia-tokens.jpg) | Server-enforced **EU AI Act Art. 12** token accounting (`prompt_tokens`, `completion_tokens`, latency, active model — `gpt-5-mini` default), live TPM quota monitoring, and 0-token Edge Gating savings. |
| **08. Vehicle Simulator** | [![08 - Simulator](./assets/screenshots/08-simuler-camion.jpg)](./assets/screenshots/08-simuler-camion.jpg) | Single or burst scenario injection (severe traffic delay, RSE driving limit breach, dock congestion, `P3` emergency) to validate end-to-end multi-agent reaction. |
| **09. Rules & Parameters** | [![09 - Rules & Parameters](./assets/screenshots/09-regles-parametres.jpg)](./assets/screenshots/09-regles-parametres.jpg) | `P1`/`P2`/`P3` SLA penalty matrices, € HITL threshold, Foundry model selector/deployer (`gpt-5-mini` default, `gpt-5.4-mini`, `gpt-4.1-mini`, `gpt-4o-mini`), live Fabric SKU scaling (`F2`–`F64`), and **Pause Fabric Only (`€0/hr`)** toggle. |
| **10. RBAC & Administration** | [![10 - RBAC & Admin](./assets/screenshots/10-droits-administration.jpg)](./assets/screenshots/10-droits-administration.jpg) | Microsoft Entra ID RBAC governance bound to immutable `oid` claims, 4 business role assignments, and **Simulate 0-Privilege** Fail-Closed test mode. |
| **11. Customization Studio** | [![11 - Customization Studio](./assets/screenshots/11-studio-personnalisation.jpg)](./assets/screenshots/11-studio-personnalisation.jpg) | Voice-guided **5-step no-code wizard**: **13 industry presets** (Freight, TaxiTour, Sightseeing Coach, VIP Helicopter, Medical Cold-Chain, Elevator Field Service, Maritime Shuttle, Construction/Concrete, Energy & Utilities, Cash-in-Transit 4-Eyes, Last-Mile ZFE, Roadside Assistance, Inter-Site Light Rail), domain vocabulary & prefixes, custom natural-language agents, system prompts, *Dry-Run* sandbox, and `.json` Client Packs. |
| **12. PRO Data Connection & Multimodal Help** | [![12 - Help & Tab Guide](./assets/screenshots/12-aide-guide-onglets.jpg)](./assets/screenshots/12-aide-guide-onglets.jpg)<br>[![12-1 - 55-Term Executive Glossary](./assets/screenshots/12-1-aide-guide-onglets.jpg)](./assets/screenshots/12-1-aide-guide-onglets.jpg) | Demo $\rightarrow$ Production switch with 5 automated guardrails, 3 live connectors (*CSV/Excel*, *Entra ID HTTPS REST*, *Event Hubs / Fabric*), **17 MP3 audio guides**, and the **55-Term Executive Glossary**. |

### Interactive 3-Channel "PRO Data Connection" Architecture

[![13 - PRO Data Connection Diagram](./assets/screenshots/13-Schema-connexion-Pro.jpg)](./assets/screenshots/13-Schema-connexion-Pro.jpg)

---

## 💰 Native FinOps Governance (`€0.00/hr` Idle & Hybrid Operating Modes)

| Operating Mode | Technical Behavior (`core/finops_workers_lifecycle.py`) | Hourly Cloud Cost Impact |
| :--- | :--- | :--- |
| **Inactivity Auto-Pause (`15 min`) & Manual Stop** | After 15 minutes with no active operator (`SYSTEM_HEARTBEAT`), suspends dedicated `DEDICATED_TEST` Fabric capacity and stops `worker-simulateur` + `worker-agent-ia` via Azure ARM (`/stop` $\rightarrow$ `0` replicas), ignoring passive polls (`?passive=1`). Wakes cleanly on active operator return, whereas **explicit manual stop (`Stop FinOps Transfer`) enforces a strict lock** (unlockable only by `Admin.All` with an audit log) until an explicit *Resume / Wake* click. | **`€0.00/hr`** while idle |
| **Hybrid "Fabric-Only Paused" Mode (`v1.0.1`)** | Suspends only the Microsoft Fabric F2 capacity while keeping the simulator, Serverless Cosmos DB, and all **4 Foundry AI agents active**. | **`€0.00/hr` on Fabric** (pennies for Serverless/tokens only) |
| **Serverless Eco Baseline (`-EnableFabric $false`)** | Deploys the full Control Tower without Fabric. Fabric can be provisioned, resized (`F2`–`F64`), or deleted later in 1 click from the UI. | **`< €0.50/day`** |
| **Protected Enterprise Capacity (`CLIENT_SHARED`)** | Hardware guardrail preventing any automatic suspension of a shared corporate Fabric capacity hosting other BI/Data workloads. | Shared enterprise capacity preserved |

> ℹ️ **Demo vs. production:** `fabric_realtime_simulator.py` is automatically stopped in PRO mode so synthetic telemetry never pollutes live customer acceptance runs or production supervision.

---

## 📂 Complete Repository Structure (`v1.0.1`)

```text
azure-ai-control-tower/
├── main.py                              # FastAPI API Gateway, authenticated WebSockets, strict CSP & OWASP middlewares
├── agent_graph.py                       # Parallel 4-agent LangGraph orchestrator (Fan-Out / Fan-In) & OpenTelemetry
├── run_multi_agent_arbitration.py       # Multi-agent arbitration runner & supervised LangGraph invocation helper
├── domain_fleets.py                     # Server-side multi-domain fleet catalog, GPS corridors & SLA profiles
├── state_store.py                       # Operational state persistence, governance & Cosmos DB synchronization layer
├── fabric_realtime_simulator.py         # Multi-domain 30-vehicle demo telemetry generator (auto-stopped in PRO mode)
├── fabric_agent_consumer.py             # Continuous Azure Event Hubs consumer & 0-token FinOps Edge Gating
├── fabric_kql_service.py                # Real-time Microsoft Fabric Eventhouse connector (CheckDriverRSE KQL queries)
├── langgraph.json                       # Declarative LangGraph multi-agent workflow manifest
├── index.html                           # 12-tab SPA cockpit (0 inline scripts, Fail-Closed ct-zt-locked boot screen)
├── Dockerfile                           # Hardened non-root Python container image for Azure Container Apps
├── requirements.txt                     # Pinned Python dependencies (FastAPI, LangGraph, MSAL/JWKS, Azure SDK, Ruff, Pytest)
├── repair_app_tourcontrole.ps1          # Quick PowerShell container self-healing and resynchronization utility
├── docs-architecture-control-tower.jpg  # High-resolution global architecture overview diagram
├── Docs/                                # Supplementary technical documentation and architecture references
├── api/
│   └── routes.py                        # Business REST endpoints, HITL, Entra ID RBAC, PRO ingestion, Studio & audit exports
├── core/
│   ├── __init__.py
│   ├── security.py                      # Entra ID RS256 JWT validation (cached JWKS singleton), Fail-Closed RBAC & GDPR guards
│   ├── finops_workers_lifecycle.py      # 0-replica ARM lifecycle (€0.00/hr), 15-min Auto-Pause, Fabric-Only & LLM TPM Quota
│   └── finops_watchdog_job.py           # Autonomous Cron Container Apps Job (*/10 * * * *) multi-replica coordinator
├── services/
│   ├── __init__.py
│   └── amqp_listener.py                 # Asynchronous Event Hubs AMQP listener for live telemetry streaming
├── evals/
│   └── run_evaluations.py               # Automated LLMOps evaluation suite for multi-agent arbitration quality
├── js/
│   ├── main.js                          # SPA orchestrator (ui68/ui69), 2-row Fullscreen toolbar, animated HITL, TPM & HD PDF
│   ├── portal-inline.js                 # Chart.js Dashboard, 5-step Studio, PRO Connection, 55-term Glossary & Entra ID prefs
│   ├── map.js                           # Leaflet cartography engine (3 maps, 4 persisted themes, GPS halos & Azure Maps routes)
│   ├── auth.js                          # Microsoft Entra ID SSO (MSAL OAuth2 PKCE), Fail-Closed & 3-step Cold-Start retry
│   ├── domain.js                        # Hot-Reload multi-domain controller & 13 preconfigured industry templates
│   ├── rules.js                         # SLA financial penalty matrix engine (P1/P2/P3) & governance accordions
│   ├── state.js                         # Centralized reactive store & live Eventstream throughput metrics
│   └── utils.js                         # DOM anti-XSS sanitizers, date/role formatters, notifications & TTS helpers
├── css/
│   └── style.css                        # High-contrast stylesheet & zero-scroll 100dvh Full-Screen layout
├── assets/
│   ├── screenshots/                     # 26 HD UI screenshots and architecture diagrams:
│   │   ├── 00-Plateforme-Multi-Métiers.jpg
│   │   ├── 01-tour-de-controle.jpg
│   │   ├── 02-dashboard.jpg & 02-1-dashboard.jpg
│   │   ├── 03-carte-plein-ecran.jpg
│   │   ├── 04-arbitrages-suivi.jpg
│   │   ├── 05-historique-couts.jpg
│   │   ├── 06-gestion-flotte-parc.jpg
│   │   ├── 07-usage-ia-tokens.jpg
│   │   ├── 08-simuler-camion.jpg
│   │   ├── 09-regles-parametres.jpg
│   │   ├── 10-droits-administration.jpg
│   │   ├── 11-studio-personnalisation.jpg
│   │   ├── 12-aide-guide-onglets.jpg & 12-1-aide-guide-onglets.jpg
│   │   ├── 13-Schema-connexion-Pro.jpg & 19-Schema-connexion-Pro.jpg
│   │   ├── 14-Workflow-LangGraph-4-Agents.jpg
│   │   ├── 15-Architecture-CICD-Runtime-ZeroTrust.jpg
│   │   ├── 16-Sequence-Securite-ZeroTrust.jpg
│   │   ├── 17-Cycle-Decision-Agent-Autonome.jpg
│   │   ├── 18-Fonctionnement-Agent-4-Etapes.jpg
│   │   ├── Azure_services.jpg
│   │   └── Logo-Tour-control.jpg, Logo-Tour-control-blanc.jpg & Tour_de_control.jpg
│   └── voice/                           # 17 embedded MP3 audio guides + indexing manifest:
│       ├── voice-manifest.json
│       ├── aide_01_tour_de_controle.mp3 ... aide_12_connexion_donnees_pro.mp3 (12 tab guides)
│       └── studio_etape_01_modele_depart.mp3 ... studio_etape_05_tester_publier.mp3 (5 Studio step guides)
├── deploy/
│   ├── install-portal.html              # Dual-mode Zero-Touch Web Wizard (Manager Light / Engineer Expert) + 256-bit E2EE sync
│   ├── deploy_full_stack.ps1            # 6-phase / 33-sub-step PowerShell orchestrator (~30 min, 30s -CheckOnly pre-flight)
│   ├── setup_cicd.ps1                   # Auto-Fork + secretless Entra ID OIDC GitHub Actions onboarding
│   ├── main.bicep                       # Serverless Azure IaC template, RBAC Key Vault, Maps Gen2, Cosmos DB & Container Apps
│   ├── finops-workers-rbac.bicep        # Least-privilege Bicep module for €0.00/hr ARM worker stop/start
│   ├── run_recette_https.ps1            # Automated post-deployment HTTPS security acceptance suite (17 OWASP checks)
│   ├── Deploy_Information.jpg           # Visual overview of the 6-phase installation pipeline
│   ├── README.md                        # Detailed IaC Deployment Guide (French)
│   └── README.en.md                     # Detailed IaC Deployment Guide (English)
├── tests/
│   └── unit/
│       ├── test_health.py               # API health & critical endpoint availability unit tests
│       ├── test_security_hardening.py   # Zero-Trust, Fail-Closed RBAC, strict CSP, FinOps & EU AI Act pytest suite
│       └── test_sla_engine.py           # Deterministic SLA financial penalty calculation engine unit tests (P1/P2/P3)
├── .github/workflows/
│   └── deploy.yml                       # GitHub Actions CI/CD pipeline (Ruff/Pytest Quality Gate + OIDC deployment)
├── HOMOLOGATION_RSSI_DPO_v1.md          # Complete CISO Security Architecture & DPO GDPR / EU AI Act Compliance Dossier
├── RELEASE_NOTES_v1.0.1.md              # Official Bilingual Release Notes (FR / EN — v1.0.1)
├── SECURITY.md                          # Responsible Vulnerability Disclosure Policy
├── NOTICE                               # Apache 2.0 Legal Notices and Attributions
└── LICENSE                              # Apache 2.0 Open-Source License
```

---

## ⚡ Quick Start: Zero-Touch Cloud Provisioning (`~30 minutes`)

[![Automatically provisioned Azure services](./assets/screenshots/Azure_services.jpg)](./assets/screenshots/Azure_services.jpg)

### Option 1 — Interactive Guided Web Wizard *(Recommended)*

Open **[`deploy/install-portal.html`](https://moisetossou-ai.github.io/azure-ai-control-tower/deploy/install-portal.html)** in your browser:
1. Switch anytime between **Light Mode (Manager)** (4 executive milestones) and **Expert Mode (Engineer)** (33 timed sub-steps, CISO firewall kit, *Services & Costs* FinOps simulator, and Clean-Slate `€0.00` teardown generator).
2. Run the non-destructive **`-CheckOnly`** RBAC & quota audit (~30 seconds) in **Azure Cloud Shell**.
3. Launch full provisioning (~30 minutes, with anti-Cold-Start warm-up and optional **256-bit E2EE** live progress streaming).

### Option 2 — PowerShell CLI (`Azure Cloud Shell` or Local Workstation)

```powershell
# 1. Blocking pre-flight audit of RBAC permissions, Foundry quotas & Fabric API (~30s, creates 0 resources)
pwsh -File ./deploy/deploy_full_stack.ps1 -Location "swedencentral" -FabricCapacityMode "DEDICATED_TEST" -CheckOnly

# 2a. Full deployment with 15-min €0.00/hr FinOps Auto-Pause (~30 min)
pwsh -File ./deploy/deploy_full_stack.ps1 -Location "swedencentral" -FabricCapacityMode "DEDICATED_TEST"

# 2b. Enterprise Shared Fabric Capacity deployment (hardware-protected against auto-pause)
pwsh -File ./deploy/deploy_full_stack.ps1 -Location "swedencentral" -FabricCapacityMode "CLIENT_SHARED"

# 2c. Serverless Eco Baseline (< €0.50/day, Fabric activatable later in 1 click from the UI)
pwsh -File ./deploy/deploy_full_stack.ps1 -Location "swedencentral" -EnableFabric $false

# 3. Automated post-deployment HTTPS security acceptance suite (17 OWASP, CSP & EU AI Act checks)
pwsh -File ./deploy/run_recette_https.ps1 -AppUrl "https://<fqdn-app-tourcontrole>"
```

👉 For full details on all 6 Bicep/ARM provisioning phases and secretless OIDC CI/CD onboarding, see **[`deploy/README.en.md`](./deploy/README.en.md)**.

---

## 🛡️ Quality Gate, Automated Security Testing & Compliance

```powershell
# Zero-warning Ruff static audit & Zero-Trust security hardening unit tests
ruff check .
$env:PYTHONPATH = "."
python -m pytest tests/unit/ -v --tb=short
```

* **CISO & DPO Compliance Dossier:** [`HOMOLOGATION_RSSI_DPO_v1.md`](./HOMOLOGATION_RSSI_DPO_v1.md) (`SEC-01` through `SEC-07` controls, GDPR Art. 5, 22, 25, 30, 32 & EU AI Act Art. 12, 13, 14, 50).
* **Security Policy:** [`SECURITY.md`](./SECURITY.md).

---

© 2026 **Moïse Tossou** — *AI Solutions Architect & Senior IT Project Director* • [www.moisetossou-ai.com](https://www.moisetossou-ai.com) • Licensed under **Apache 2.0**.