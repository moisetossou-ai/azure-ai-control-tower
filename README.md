# 🚀 Tour de Contrôle IA Multi-Métiers — Enterprise Edition (`v1.0.1`)

> 🌐 **Langue / Language :** **🇫🇷 Version Française** | [🇬🇧 English Version](./README.en.md) | [📋 Release Notes `v1.0.1`](./RELEASE_NOTES_v1.0.1.md) | [🚀 Guide Déploiement IaC (`deploy/`)](./deploy/README.md) | [🛡️ Dossier Homologation RSSI / DPO](./HOMOLOGATION_RSSI_DPO_v1.md)

> **Conçu, architecturé et développé par Moïse Tossou**  
> *AI Solutions Architect & Senior IT Project Director | End-to-End Enterprise AI (Multi-Agent Systems, Multi-LLM, RAG & Cloud-to-Edge), Microsoft Foundry, Fabric & Zero-Trust Governance*  
> 🔗 **Portail Officiel :** [www.moisetossou-ai.com](https://www.moisetossou-ai.com) • **Licence :** Apache 2.0

[![00 - Plateforme Multi-Métiers](./assets/screenshots/00-Plateforme-Multi-Métiers.jpg)](./assets/screenshots/00-Plateforme-Multi-Métiers.jpg)

La **Tour de Contrôle IA (`azure-ai-control-tower` — `v1.0.1`)** est une plateforme open-source de **supervision temps réel de flottes mobiles** conçue pour anticiper les retards d'exploitation, chiffrer à la minute près l'impact contractuel des engagements horaires (**SLA**) et réduire les coûts de pénalités sous gouvernance humaine (**Human-in-the-Loop — HITL**).

Elle associe un graphe multi-agents parallèle **LangGraph (4 agents spécialisés)**, **Microsoft Fabric Real-Time Intelligence** (Eventstream, Eventhouse KQL, Data Activator & Mirroring OneLake), **Microsoft Foundry (`AIServices` / Azure OpenAI)** sécurisé par **Managed Identity RBAC & Azure Key Vault** (avec support optionnel d'une passerelle **Azure API Management — APIM Zero-Trust**), **Azure Maps Gen2**, **Azure Cosmos DB Serverless** et **Microsoft Entra ID (OAuth2 PKCE)** — tout en abaissant la facturation cloud à **`0,00 €/h` au repos** grâce à un moteur FinOps ARM natif.

👉 **[Lancer l'Assistant d'Installation Interactif Zero-Touch (`install-portal.html`)](https://moisetossou-ai.github.io/azure-ai-control-tower/deploy/install-portal.html)**

---

## ✨ Nouveautés & Points Clés de l'Édition `v1.0.1`

* **Orchestration Parallèle à 4 Agents (`LangGraph` Fan-Out / Fan-In) :** Filtrage local déterministe à **0 token** (*Edge Gating* + *cooldown* 15 min) absorbant la télémétrie nominale, vérification réglementaire KQL des temps de conduite (**RSE +45 min**), routage GPS poids lourds **Azure Maps Gen2** (avec mode *Éco GPS*) et arbitrage financier SLA avec escalade **HITL** au-delà du seuil configuré ou sur urgence `P3`.
* **Gouvernance FinOps ARM `0,00 €/h` & Mode Hybride « Fabric Seul Arrêté » (`v1.0.1`) :** Extinction réelle à `0` réplica de `worker-simulateur` et `worker-agent-ia` via Azure ARM (`core/finops_workers_lifecycle.py`) après **15 minutes d'inactivité** (`15:00`), protection contre tout réveil passif (`GET /api/state?passive=1`), réveil intelligent au retour actif d'un opérateur authentifié (`/api/finops/auto-wake-check`, fenêtre de grâce ARM de 95 s) tandis qu'un **arrêt manuel (`Stopper Transfert FinOps`) maintient un verrouillage strict à `0,00 €/h`** (révocable uniquement par un administrateur `Admin.All` avec trace d'audit) jusqu'au clic explicite sur *Reprendre / Réveiller*, et nouveau mode **« Arrêter uniquement Fabric (`0 €/h`) / IA seule »** gardant la simulation et les 4 agents IA actifs sans payer la capacité Fabric F2.
* **Pilotage Live du Quota TPM & Continuité Déterministe `HTTP 429` (`v1.0.1`) :** Pastille temps réel **`IA Active • TPM OK`**, bascule automatique en **Mode Local Déterministe (Sans IA • 0 token)** en cas de saturation de quota avec compte à rebours de reprise, support de **`gpt-5.4-mini`**, `gpt-5-mini`, `gpt-4.1-mini`, `gpt-4o-mini` (+ saisie libre) et déploiement Foundry 10K TPM en 1 clic.
* **Déploiement de référence & Passerelle APIM optionnelle :** `gpt-5-mini` est le déploiement de référence par défaut dans la télémétrie et l'audit (`view-usage`), tandis que `gpt-5.4-mini`, `gpt-4.1-mini`, `gpt-4o-mini` et `gpt-4o` (ainsi que la saisie libre) restent sélectionnables ou déployables selon les quotas régionaux. L'accès LLM repose par défaut sur **Managed Identity RBAC** et **Azure Key Vault** ; l'intégration d'une passerelle **Azure API Management (APIM)** reste optionnelle pour les environnements exigeant un point d'entrée API centralisé.
* **Cockpit Temps Réel 12 Onglets, Cartes Multi-Thèmes & Export PDF HD (`v1.0.1`) :** Mode **Full écran (`100dvh` zéro-scroll)**, 3 cartes Leaflet synchronisées avec **4 thèmes mémorisés** (*Gris Sombre Nuit* par défaut), préférences UI liées au compte Microsoft Entra ID, animations HITL sur carte, aperçu/export **PDF HD Carte GPS + Fiche Véhicule**, et restauration de la flotte démo de **30 camions** en 1 clic.
* **Agilité Multi-Métiers Sans Code & Passerelle « Connexion Données PRO » :** **Studio Personnalisation en 5 étapes** (**13 modèles sectoriels** prêts à chaud, règles SLA `P1`–`P3`, agents additionnels en langage naturel, *Dry-Run*, Packs `.json`) et **3 connecteurs clients de production** (*Import CSV/Excel*, *Webhook REST HTTPS Entra ID*, *Streaming IoT Event Hubs / Fabric*) sans coder.
* **Aide Vocale Embarquée (17 MP3) & Glossaire Exécutif Direction (55 Termes) :** Mini-lecteur audio flottant non-bloquant couvrant les 12 onglets et les 5 étapes du Studio, schéma interactif des 3 Inputs PRO et lexique exécutif de 55 termes destiné aux décideurs métiers, RSSI et FinOps.
* **Sécurité Zero-Trust, CSP Stricte & Conformité RGPD / EU AI Act :** SSO Microsoft Entra ID (PKCE, validation JWT RS256 JWKS, verrouillage initial `ADMIN_USER_OBJECT_ID`, écran Cold-Start Fail-Closed `ct-zt-locked`), **6 onglets d'Administration** réservés au rôle `Admin.All`, masquage par défaut (`***`) des identifiants techniques, pseudonymisation `DRV-RGPD-<HEX6>` à la source et purge Cosmos DB TTL à **90 jours**.

---

## 🏛️ Architecture Multi-Agents, Sécurité Zero-Trust & Flux Temps Réel

### 1. Graphe d'Orchestration LangGraph (4 Agents Spécialisés)

[![14 - Workflow LangGraph 4 Agents](./assets/screenshots/14-Workflow-LangGraph-4-Agents.jpg)](./assets/screenshots/14-Workflow-LangGraph-4-Agents.jpg)

| Agent | Rôle opérationnel | Mécanisme FinOps & Conformité |
| :--- | :--- | :--- |
| **Agent 1 — Vigie FinOps & Garde-Fou RGPD** | Filtre chaque trame entrante et pseudonymise l'identité conducteur (`DRV-RGPD-<HEX6>`). | **Edge Gating à 0 token** + *cooldown* anti-rafale de 15 min par véhicule sur les flux nominaux. |
| **Agent 2 — Expert Conformité RSE (KQL)** | Interroge **Microsoft Fabric Eventhouse** (`CheckDriverRSE`) sur le cumul de conduite. | Ajoute automatiquement la pause réglementaire obligatoire (**+45 min**) dans l'ETA corrigée. |
| **Agent 3 — Routage GPS & Capacité Quais** | Calcule le trajet poids lourd et le trafic réel via **Azure Maps Gen2** + disponibilités WMS. | Mode **Éco GPS** évitant les appels cartographiques superflus hors écart significatif. |
| **Agent 4 — Superviseur Cognitif & Arbitre SLA** | Chiffre la pénalité contractuelle (`P1`/`P2`/`P3`) via Microsoft Foundry (ou moteur déterministe de secours). | Clôture autonome (`AUTO_RESOLVED`) sous le seuil € ; escalade **`PENDING_HITL`** au-delà du seuil ou sur urgence `P3`. |

[![17 - Cycle de Décision Agent Autonome](./assets/screenshots/17-Cycle-Decision-Agent-Autonome.jpg)](./assets/screenshots/17-Cycle-Decision-Agent-Autonome.jpg)

[![18 - Fonctionnement Agent en 4 Étapes](./assets/screenshots/18-Fonctionnement-Agent-4-Etapes.jpg)](./assets/screenshots/18-Fonctionnement-Agent-4-Etapes.jpg)

### 2. Pipeline CI/CD OIDC Sans Secret & Runtime Zero-Trust

[![15 - Architecture CI/CD & Runtime Zero-Trust](./assets/screenshots/15-Architecture-CICD-Runtime-ZeroTrust.jpg)](./assets/screenshots/15-Architecture-CICD-Runtime-ZeroTrust.jpg)

[![16 - Séquence Sécurité Zero-Trust](./assets/screenshots/16-Sequence-Securite-ZeroTrust.jpg)](./assets/screenshots/16-Sequence-Securite-ZeroTrust.jpg)

---

## 🖥️ Galerie Visuelle des 12 Onglets & Modules (`v1.0.1`)

### Zone Exploitation (6 Onglets Opérationnels)

| Onglet | Aperçu Visuel | Fonctionnalités clés (`v1.0.1`) |
| :--- | :---: | :--- |
| **01. Tour de Contrôle** | [![01 - Tour de Contrôle](./assets/screenshots/01-tour-de-controle.jpg)](./assets/screenshots/01-tour-de-controle.jpg) | Cockpit temps réel WebSocket, carte Leaflet multi-thèmes (*Gris Sombre Nuit* par défaut), mode **Full écran `100dvh`**, pastille **`IA Active • TPM OK`**, pilotage FinOps (Auto-Pause 15 min / Fabric seul à `0 €/h`) et export **PDF HD Carte + Fiche Véhicule**. |
| **02. Dashboard Direction** | [![02 - Dashboard](./assets/screenshots/02-dashboard.jpg)](./assets/screenshots/02-dashboard.jpg)<br>[![02-1 - Dashboard Vue Exécutive](./assets/screenshots/02-1-dashboard.jpg)](./assets/screenshots/02-1-dashboard.jpg) | Synthèse COMEX multi-périodes (Chart.js) : pénalités évitées (€), taux de résolution autonome vs HITL, répartition par priorité SLA (`P1`/`P2`/`P3`) et vélocité Eventstream (accès restreint à `Admin.All`, `Operations.Manager`, `FinOps.Auditor`). |
| **03. Carte Plein Écran** | [![03 - Carte Plein Écran](./assets/screenshots/03-carte-plein-ecran.jpg)](./assets/screenshots/03-carte-plein-ecran.jpg) | Mur géospatial `100dvh` avec **barre de supervision sur 2 lignes** sans chevauchement : sélecteur **Top 5 / 10 / 15 halos**, vumètre live `Arbitrages`, double cadrage **`Centrer France` / `Zoom tous véhicules`** (`zoomSnap: 0.25`), filtres priorité/fret/recherche (`Tout voir`) et **fenêtre flottante ancrée au marqueur**. |
| **04. Arbitrages & Suivi (HITL)** | [![04 - Arbitrages & Suivi](./assets/screenshots/04-arbitrages-suivi.jpg)](./assets/screenshots/04-arbitrages-suivi.jpg) | File de décision humaine (**Human-in-the-Loop**) avec carte dédiée, animation du convoi sélectionné, décomposition ETA + pause RSE + coût SLA et approbation/rejet journalisés. |
| **05. Historique & Coûts** | [![05 - Historique & Coûts](./assets/screenshots/05-historique-couts.jpg)](./assets/screenshots/05-historique-couts.jpg) | Registre forensique immuable (TTL RGPD 90 jours) des arbitrages clôturés avec export de certificats réglementaires **PDF, CSV et JSON**. |
| **06. Gestion Flotte & Parc** | [![06 - Gestion Flotte & Parc](./assets/screenshots/06-gestion-flotte-parc.jpg)](./assets/screenshots/06-gestion-flotte-parc.jpg) | Inventaire complet des actifs mobiles en circulation, inspection unitaire, purge sélective et bouton **Restaurer 30 camions** en 1 clic. |

### Zone Administration (6 Onglets Verrouillés sur `Admin.All`)

| Onglet | Aperçu Visuel | Fonctionnalités clés (`v1.0.1`) |
| :--- | :---: | :--- |
| **07. Usage IA & Tokens** | [![07 - Usage IA & Tokens](./assets/screenshots/07-usage-ia-tokens.jpg)](./assets/screenshots/07-usage-ia-tokens.jpg) | Comptabilité serveur conforme **EU AI Act Art. 12** (`prompt_tokens`, `completion_tokens`, latence, modèle actif — `gpt-5-mini` par défaut), suivi du quota TPM et économies générées par l'Edge Gating à 0 token. |
| **08. Simuler un Camion** | [![08 - Simuler un Camion](./assets/screenshots/08-simuler-camion.jpg)](./assets/screenshots/08-simuler-camion.jpg) | Injection unitaire ou en rafale d'aléas métiers (retard sévère, dépassement RSE, saturation de quai, urgence `P3`) pour tester la chaîne multi-agents de bout en bout. |
| **09. Règles & Paramètres** | [![09 - Règles & Paramètres](./assets/screenshots/09-regles-parametres.jpg)](./assets/screenshots/09-regles-parametres.jpg) | Matrices financières SLA (`P1`/`P2`/`P3`), seuil € HITL, choix/déploiement du modèle Foundry (`gpt-5-mini` par défaut, `gpt-5.4-mini`, `gpt-4.1-mini`, `gpt-4o-mini`), redimensionnement Fabric SKU à chaud (`F2` à `F64`) et interrupteur hybride **Fabric seul coupé (`0 €/h`)**. |
| **10. Droits & Administration** | [![10 - Droits & Administration](./assets/screenshots/10-droits-administration.jpg)](./assets/screenshots/10-droits-administration.jpg) | Gouvernance RBAC Microsoft Entra ID sur identifiants immuables (`oid`), attribution des 4 rôles métiers et bouton de recette **Simuler 0 droit** (test Fail-Closed immédiat). |
| **11. Studio Personnalisation** | [![11 - Studio Personnalisation](./assets/screenshots/11-studio-personnalisation.jpg)](./assets/screenshots/11-studio-personnalisation.jpg) | Assistant sans code en **5 étapes guidées vocalement** : **13 présets sectoriels** (Fret, TaxiTour, CarVisite, HéliCôte, Médical, Ascenseur SAV, Maritime, BTP, Énergie, Sécurité 4-Yeux, Dernier Km ZFE, Assistance BAU, Inter-sites Rail), vocabulaire & préfixes, création d'agents additionnels, prompts système, banc d'essai *Dry-Run* et Packs Clients `.json`. |
| **12. Connexion Données PRO & Aide Multimodale** | [![12 - Aide & Guide Onglets](./assets/screenshots/12-aide-guide-onglets.jpg)](./assets/screenshots/12-aide-guide-onglets.jpg)<br>[![12-1 - Glossaire Exécutif 55 Termes](./assets/screenshots/12-1-aide-guide-onglets.jpg)](./assets/screenshots/12-1-aide-guide-onglets.jpg) | Bascule Démo $\rightarrow$ Production en 5 garde-fous automatisés, 3 canaux d'ingestion (*CSV/Excel*, *API HTTPS Entra ID*, *Event Hubs / Fabric*), **17 guides vocaux MP3** et **Glossaire Exécutif Direction (55 termes)**. |

### Schéma Interactif des 3 Canaux d'Ingestion « Connexion Données PRO »

[![13 - Schéma Connexion Données PRO](./assets/screenshots/13-Schema-connexion-Pro.jpg)](./assets/screenshots/13-Schema-connexion-Pro.jpg)

---

## 💰 Gouvernance FinOps Native (`0,00 €/h` au Repos & Mode Hybride)

| Mode d'exploitation | Comportement technique (`core/finops_workers_lifecycle.py`) | Impact coût horaire |
| :--- | :--- | :--- |
| **Auto-Pause Inactivité (`15 min`) & Arrêt Manuel** | Dès 15 minutes sans activité opérateur (`SYSTEM_HEARTBEAT`), le watchdog suspend la capacité dédiée `DEDICATED_TEST` et désalloue `worker-simulateur` + `worker-agent-ia` via Azure ARM (`/stop` $\rightarrow$ `0` réplica), sans réveil sur polling passif (`?passive=1`). Réveil intelligent au retour actif de l'opérateur, tandis qu'un **arrêt manuel (`Stopper Transfert FinOps`) verrouille strictement la veille** (levée réservée à `Admin.All` et tracée) jusqu'au clic explicite sur *Reprendre*. | **`0,00 €/h`** au repos |
| **Mode Hybride « Fabric Seul Arrêté » (`v1.0.1`)** | Suspend uniquement la capacité Microsoft Fabric F2 tout en maintenant le simulateur, Cosmos DB Serverless et les **4 agents IA Foundry actifs**. | **`0,00 €/h` sur Fabric** (seuls quelques centimes Serverless/jetons) |
| **Socle Éco Serverless (`-EnableFabric $false`)** | Déploie toute la Tour de Contrôle sans capacité Fabric. Extension Fabric provisionnable, redimensionnable (`F2`–`F64`) ou supprimable plus tard en 1 clic depuis l'UI. | **`< 0,50 €/jour`** |
| **Capacité Entreprise Protégée (`CLIENT_SHARED`)** | Verrouillage matériel interdisant toute suspension automatique d'une capacité Fabric partagée avec d'autres projets BI/Data de l'entreprise. | Capacité mutualisée cliente préservée |

> ℹ️ **Mode démo vs production :** Le générateur `fabric_realtime_simulator.py` est automatiquement désactivé en mode PRO afin d'éviter toute injection de télémétrie fictive lors d'une recette client ou d'une exploitation réelle.

---

## 📂 Structure Complète du Projet (`v1.0.1`)

```text
azure-ai-control-tower/
├── main.py                              # Passerelle API FastAPI, WebSockets sécurisés, CSP stricte & middlewares OWASP
├── agent_graph.py                       # Orchestrateur parallèle LangGraph à 4 agents (Fan-Out / Fan-In) & OpenTelemetry
├── run_multi_agent_arbitration.py       # Point d'exécution d'arbitrage multi-agents & invocation supervisée LangGraph
├── domain_fleets.py                     # Catalogue serveur des flottes multi-métiers, corridors GPS & profils SLA
├── state_store.py                       # Couche de persistance d'état opérationnel, gouvernance & synchronisation Cosmos DB
├── fabric_realtime_simulator.py         # Générateur télémétrique multi-métiers (30 véhicules démo, arrêté en mode PRO)
├── fabric_agent_consumer.py             # Consommateur continu Azure Event Hubs & Edge Gating FinOps à 0 token
├── fabric_kql_service.py                # Connecteur temps réel Microsoft Fabric Eventhouse (requêtes KQL CheckDriverRSE)
├── langgraph.json                       # Manifeste déclaratif du graphe d'agents LangGraph
├── index.html                           # Cockpit Web SPA 12 onglets (0 script inline, verrouillage initial ct-zt-locked)
├── Dockerfile                           # Image conteneur Python durcie (exécution non-root, prête pour Azure Container Apps)
├── requirements.txt                     # Dépendances Python épinglées (FastAPI, LangGraph, MSAL/JWKS, Azure SDK, Ruff, Pytest)
├── repair_app_tourcontrole.ps1          # Script PowerShell d'auto-réparation et de resynchronisation rapide du conteneur
├── docs-architecture-control-tower.jpg  # Vue synthétique haute définition de l'architecture globale
├── Docs/                                # Documentation complémentaire et ressources techniques d'architecture
├── api/
│   └── routes.py                        # Routes REST métiers, HITL, RBAC Entra ID, ingestion PRO, Studio & exports audit
├── core/
│   ├── __init__.py
│   ├── security.py                      # Validation JWT Entra ID RS256 (JWKS singleton), RBAC Fail-Closed & garde-fous RGPD
│   ├── finops_workers_lifecycle.py      # Cycle de vie ARM 0 réplica (0,00 €/h), Auto-Pause 15 min, Fabric seul & Quota TPM LLM
│   └── finops_watchdog_job.py           # Point d'entrée du Container Apps Job Cron (*/10 * * * *) multi-réplicas
├── services/
│   ├── __init__.py
│   └── amqp_listener.py                 # Écouteur asynchrone AMQP Event Hubs pour la diffusion temps réel
├── evals/
│   └── run_evaluations.py               # Suite d'évaluation LLMOps automatisée des décisions multi-agents
├── js/
│   ├── main.js                          # Orchestrateur SPA (ui68/ui69), barre Plein Écran 2 lignes, HITL animé, TPM & PDF HD
│   ├── portal-inline.js                 # Dashboard Chart.js, Studio 5 étapes, Connexion PRO, Glossaire 55 termes & prefs Entra ID
│   ├── map.js                           # Moteur cartographique Leaflet (3 cartes, 4 thèmes mémorisés, halos GPS & routes Azure Maps)
│   ├── auth.js                          # SSO Microsoft Entra ID (MSAL OAuth2 PKCE), Fail-Closed & retry Cold-Start 3 étapes
│   ├── domain.js                        # Contrôleur multi-métiers Hot-Reload & 13 modèles sectoriels préconfigurés
│   ├── rules.js                         # Moteur de matrices financières SLA (P1/P2/P3) & accordéons de gouvernance
│   ├── state.js                         # État réactif centralisé & métriques temps réel de débit Eventstream
│   └── utils.js                         # Protection anti-XSS DOM, formatage dates/rôles, notifications & synthèse vocale
├── css/
│   └── style.css                        # Feuille de style principale haute lisibilité & mode Full écran 100dvh
├── assets/
│   ├── screenshots/                     # 26 visuels d'interface et schémas d'architecture HD :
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
│   └── voice/                           # 17 guides audio MP3 embarqués + manifeste d'indexation :
│       ├── voice-manifest.json
│       ├── aide_01_tour_de_controle.mp3 ... aide_12_connexion_donnees_pro.mp3 (12 guides d'onglets)
│       └── studio_etape_01_modele_depart.mp3 ... studio_etape_05_tester_publier.mp3 (5 guides Studio)
├── deploy/
│   ├── install-portal.html              # Assistant Web Zero-Touch bi-mode (Light Manager / Expert Ingénieur) + suivi E2EE 256 bits
│   ├── deploy_full_stack.ps1            # Orchestrateur PowerShell 6 phases / 33 sous-étapes (~30 min, -CheckOnly en 30 s)
│   ├── setup_cicd.ps1                   # Onboarding CI/CD Auto-Fork + fédération OIDC Entra ID sans secret statique
│   ├── main.bicep                       # Template IaC Azure Serverless, Key Vault RBAC, Maps Gen2, Cosmos DB & Container Apps
│   ├── finops-workers-rbac.bicep        # Module Bicep moindre privilège pour l'extinction/réveil ARM des workers à 0,00 €/h
│   ├── run_recette_https.ps1            # Suite automatisée de recette sécurité HTTPS post-déploiement (17 contrôles OWASP)
│   ├── Deploy_Information.jpg           # Schéma visuel du pipeline d'installation en 6 phases
│   ├── README.md                        # Guide détaillé de déploiement IaC (Français)
│   └── README.en.md                     # Detailed IaC Deployment Guide (English)
├── tests/
│   └── unit/
│       ├── test_health.py               # Tests unitaires de santé API & disponibilité des endpoints critiques
│       ├── test_security_hardening.py   # Suite pytest de durcissement Zero-Trust, RBAC Fail-Closed, CSP, FinOps & EU AI Act
│       └── test_sla_engine.py           # Tests unitaires déterministes du moteur de calcul de pénalités SLA (P1/P2/P3)
├── .github/workflows/
│   └── deploy.yml                       # Pipeline CI/CD GitHub Actions (Quality Gate Ruff/Pytest + déploiement OIDC)
├── HOMOLOGATION_RSSI_DPO_v1.md          # Dossier complet d'homologation Sécurité (RSSI) & Conformité RGPD / EU AI Act (DPO)
├── RELEASE_NOTES_v1.0.1.md              # Notes de version officielles bilingues FR / EN (v1.0.1)
├── SECURITY.md                          # Politique de signalement responsable des vulnérabilités
├── NOTICE                               # Mentions légales et attributions Apache 2.0
└── LICENSE                              # Licence Open-Source Apache 2.0
```

---

## ⚡ Démarrage Rapide : Déploiement Cloud Zero-Touch (`~30 minutes`)

[![Services Azure provisionnés automatiquement](./assets/screenshots/Azure_services.jpg)](./assets/screenshots/Azure_services.jpg)

### Option 1 — Assistant Web Interactif Guidé *(Recommandé)*

Ouvrez **[`deploy/install-portal.html`](https://moisetossou-ai.github.io/azure-ai-control-tower/deploy/install-portal.html)** dans votre navigateur :
1. Basculez entre **Mode Light (Manager)** (4 jalons épurés) et **Mode Expert (Ingénieur)** (33 sous-étapes minutées, dossier RSSI, onglet *Services & Coûts* et script de désinstallation complète à `0,00 €`).
2. Exécutez l'audit préalable non destructif **`-CheckOnly`** (~30 secondes) dans **Azure Cloud Shell**.
3. Lancez l'installation complète (~30 minutes, avec préchauffage anti-Cold-Start et suivi temps réel optionnel chiffré **E2EE 256 bits**).

### Option 2 — Ligne de Commande PowerShell (`Azure Cloud Shell` ou Poste Local)

```powershell
# 1. Pré-contrôle bloquant des droits RBAC, quotas Foundry & API Fabric (~30 s, 0 ressource créée)
pwsh -File ./deploy/deploy_full_stack.ps1 -Location "swedencentral" -FabricCapacityMode "DEDICATED_TEST" -CheckOnly

# 2a. Déploiement complet avec Auto-Pause FinOps 15 min à 0,00 €/h (~30 min)
pwsh -File ./deploy/deploy_full_stack.ps1 -Location "swedencentral" -FabricCapacityMode "DEDICATED_TEST"

# 2b. Variante Entreprise sur capacité Fabric partagée (protégée contre toute suspension automatique)
pwsh -File ./deploy/deploy_full_stack.ps1 -Location "swedencentral" -FabricCapacityMode "CLIENT_SHARED"

# 2c. Variante Socle Éco Serverless (< 0,50 €/jour, Fabric activable plus tard en 1 clic dans l'UI)
pwsh -File ./deploy/deploy_full_stack.ps1 -Location "swedencentral" -EnableFabric $false

# 3. Recette sécurité HTTPS automatisée post-déploiement (17 contrôles OWASP, CSP & EU AI Act)
pwsh -File ./deploy/run_recette_https.ps1 -AppUrl "https://<fqdn-app-tourcontrole>"
```

👉 Pour le détail complet des 6 phases Bicep/ARM et du pipeline CI/CD OIDC sans secret, consultez **[`deploy/README.md`](./deploy/README.md)**.

---

## 🛡️ Qualité Industrielle, Recette Sécurité & Conformité

```powershell
# Audit statique strict Ruff (0 erreur) & tests unitaires de durcissement sécurité
ruff check .
$env:PYTHONPATH = "."
python -m pytest tests/unit/ -v --tb=short
```

* **Dossier RSSI & DPO complet :** [`HOMOLOGATION_RSSI_DPO_v1.md`](./HOMOLOGATION_RSSI_DPO_v1.md) (Matrice `SEC-01` à `SEC-07`, RGPD Art. 5, 22, 25, 30, 32 et EU AI Act Art. 12, 13, 14, 50).
* **Politique de sécurité :** [`SECURITY.md`](./SECURITY.md).

---

© 2026 **Moïse Tossou** — *AI Solutions Architect & Senior IT Project Director* • [www.moisetossou-ai.com](https://www.moisetossou-ai.com) • Distribué sous licence **Apache 2.0**.