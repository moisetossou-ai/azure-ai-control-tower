# 🚀 Guide de Déploiement Infrastructure-as-Code & Zero-Trust (`deploy/` — `v1.0.1`)

> 🌐 **Langue :** **🇫🇷 Version Française** | [🇬🇧 English Version](./README.en.md) | [⬅️ Retour au README principal](../README.md)

> **Conçu, architecturé et développé par Moïse Tossou**  
> *AI Solutions Architect & Senior IT Project Director | End-to-End Enterprise AI (Multi-Agent Systems, Multi-LLM, RAG & Cloud-to-Edge), Microsoft Foundry, Fabric & Zero-Trust Governance*  
> 🔗 **Portail Officiel :** [www.moisetossou-ai.com](https://www.moisetossou-ai.com)

Ce répertoire regroupe les artefacts d'automatisation, les modèles **Bicep / ARM**, le portail interactif Zero-Touch et la suite de recette HTTPS permettant de provisionner l'intégralité du socle Azure en périmètre isolé (`rg-tourcontrole-prod`) et de connecter **Microsoft Fabric Real-Time Intelligence**, **Azure Maps Gen2** et **Microsoft Foundry (`AIServices` / Azure OpenAI)** via **Managed Identity RBAC & Azure Key Vault** (avec support optionnel d'une passerelle **Proxy Azure API Management — APIM Zero-Trust**).

👉 **[Ouvrir l'Assistant d'Installation Interactif en ligne](https://moisetossou-ai.github.io/azure-ai-control-tower/deploy/install-portal.html)**

---

## 📂 Contenu du Dossier `deploy/`

| Fichier | Rôle technique (`v1.0.1`) |
| :--- | :--- |
| **`install-portal.html`** | Assistant Web interactif Zero-Touch bi-mode (**Mode Light** Manager / **Mode Expert** Ingénieur) en 4 étapes déverrouillables : pré-contrôle RBAC (`-CheckOnly` en ~30 s), déploiement complet (~30 min) avec suivi temps réel optionnel chiffré **E2EE 256 bits** et polling anti-coupure, dossier d'ouverture de flux RSSI, onglet *Services & Coûts* FinOps, Auto-Fork CI/CD OIDC et script de purge complète. |
| **`deploy_full_stack.ps1`** | Orchestrateur PowerShell en 6 phases (33 sous-étapes) : pré-contrôle bloquant des droits (`-CheckOnly`), mode console simplifié (`-LightConsole` avec journal technique archivé dans `$HOME/tourcontrole-install-expert.log`), App Registration SPA Entra ID (PKCE strict), déploiement modèle Microsoft Foundry (`AIServices` / Azure OpenAI — `gpt-5-mini` par défaut) sécurisé par Managed Identity RBAC & Key Vault (et Proxy APIM Zero-Trust optionnel), build cloud ACR sans `.env` (`--admin-enabled false` + `AcrPull`), infrastructure Bicep, Job Cron FinOps autonome, topologie Microsoft Fabric Live et préchauffage anti-Cold-Start. |
| **`setup_cicd.ps1`** | Onboarding CI/CD Zero-Touch avec **Auto-Fork** intelligent : crée l'identité fédérée **OIDC** (sans secret statique expirant) entre GitHub Actions et Microsoft Entra ID, verrouille la fédération sur l'identifiant numérique immuable du dépôt, applique `Application.ReadWrite.OwnedBy` sur Microsoft Graph et confine les rôles ARM au seul groupe `rg-tourcontrole-prod`. |
| **`finops-workers-rbac.bicep`** | Module Bicep déclaratif de moindre privilège Zero-Trust attribuant le rôle `Contributor` strictement scopé à `worker-simulateur` et `worker-agent-ia` aux identités managées de `app-tourcontrole` et `job-tourcontrole-finops` (extinction/réveil ARM natif à `0` réplica • `0,00 €/h`). |
| **`main.bicep`** | Template Infrastructure-as-Code déclarant Cosmos DB Serverless (`minimalTlsVersion: 'Tls12'`, TTL natif 90 jours, `Continuous7Days` gratuit), Azure Maps Gen2, Event Hubs (`fleet-telemetry`), Key Vault RBAC, Log Analytics / App Insights et Container Apps (`allowInsecure: false`, `ALLOW_INITIAL_ADMIN_BOOTSTRAP: 'false'`, secrets montés par `secretRef`). |
| **`run_recette_https.ps1`** | Suite automatisée de recette sécurité post-déploiement (19 contrôles OWASP, Zéro-CDN & Zero-Trust) : validation en direct de `HSTS`, `CSP` stricte sans `'unsafe-inline'`, `X-Frame-Options: DENY`, `nosniff`, rejet `401`/`403` anonyme sur API & WebSockets, cloisonnement hors session et contrôle d'intégrité EU AI Act. |
| **`Deploy_Information.jpg`** | Schéma visuel synthétisant le pipeline d'installation en 6 phases exécuté par `deploy_full_stack.ps1`. |
| **`README.md` & `README.en.md`** | Guides bilingues (FR / EN) d'architecture Infrastructure-as-Code, de gouvernance Zero-Trust et de recette post-déploiement. |

---

## 🧭 Mode d'Emploi Rapide du Portail Interactif (`install-portal.html`)

Ouvrez **`deploy/install-portal.html`** dans votre navigateur, puis suivez les commandes générées pour [Azure Cloud Shell](https://shell.azure.com).

### Rôle des 4 onglets

| Onglet | Usage | Quand l'utiliser ? |
| :--- | :--- | :--- |
| **1. Installation guidée** | Parcours pas-à-pas en 4 étapes : Cloud Shell → Audit des droits (~30 s) → Déploiement (~30 min) → Vérification HTTPS. | **Par défaut** lors de la mise en service initiale (profil `DEDICATED_TEST` sélectionné par défaut pour protéger votre budget). |
| **2. CI/CD GitHub (Optionnel)** | Automatise le fork éventuel et configure le déploiement continu sur `git push` via fédération OIDC Entra ID sans secret. | Pour maintenir et faire évoluer votre propre fork GitHub. |
| **3. Désinstallation** | Génère le script de suppression complète (Workspace Fabric, RG Azure, App Entra ID et purge *soft-delete*). | Après vos tests pour ramener la facturation à **0,00 €**. |
| **4. Services & Coûts** | Détaille les ressources PaaS/Serverless déployées et les coûts moyens par profil (Socle Éco, Test FT1, Partagé, Dédié F2–F64, Mode Hybride Fabric coupé à `0 €/h`). | Avant déploiement pour valider l'enveloppe FinOps. |

### Rôle des commandes principales de l'interface

* **Mode Light / Mode Expert** *(en haut à droite)* : **Mode Light** (par défaut) présente une vue épurée en 4 jalons métier et active `-LightConsole` dans Cloud Shell ; **Mode Expert** affiche les 33 sous-étapes minutées, les paramètres cibles et le journal technique brut.
* **Suivi automatique en direct (E2EE 256 bits)** *(case dans le cockpit)* : Synchronise en temps réel la barre de progression du navigateur avec Cloud Shell via chiffrement de bout en bout AES-GCM 256 bits (opt-in désactivé par défaut en mode souverain ; zéro secret, token ou ID Azure en clair).
* **Flux RSSI** *(en-tête et cockpit)* : Affiche la matrice des flux sortants (`ntfy.sh` sur `TCP 443` Egress uniquement si le suivi live est coché, 0 port entrant) et un modèle d'e-mail prêt à copier pour la sécurité réseau.
* **Droits manquants ? E-mail DSI** *(Étape 2)* : Génère le courrier type de demande de droits RBAC (`Contributor` sur `rg-tourcontrole-prod`) et d'habilitation API Microsoft Fabric.
* **Aperçu démo** *(cockpit)* : Simule visuellement l'animation complète des 33 sous-étapes en 15 secondes avant de lancer l'installation réelle.

---

## 🔐 Gouvernance Sécurité, Moindre Privilège & Homologation RSSI / DPO (`v1.0.1`)

[![Séquence Sécurité Zero-Trust](../assets/screenshots/16-Sequence-Securite-ZeroTrust.jpg)](../assets/screenshots/16-Sequence-Securite-ZeroTrust.jpg)

L'orchestration de déploiement applique nativement les standards de sécurité Grands Comptes (matrice complète dans [`../HOMOLOGATION_RSSI_DPO_v1.md`](../HOMOLOGATION_RSSI_DPO_v1.md)) :

1. **Attribution initiale `Admin.All` verrouillée (`ADMIN_USER_OBJECT_ID`) & RBAC Applicatif Strict :**
   - `deploy_full_stack.ps1` et `setup_cicd.ps1` récupèrent automatiquement l'**Object ID Microsoft Entra ID immuable** (`oid`) de l'installateur et l'injectent sur `app-tourcontrole` avec `ALLOW_INITIAL_ADMIN_BOOTSTRAP="false"`.
   - Tout autre utilisateur du tenant se connectant sans rôle explicite demeure bloqué en mode **Fail-Closed (`403` / WebSocket `1008`, écran `ct-zt-locked`)** ; `GET /api/settings/domain` n'expose que les libellés d'affichage génériques non sensibles.
   - Validation JWT RS256 côté serveur (`core/security.py`) avec cache singleton `PyJWKClient`, contrôle croisé `iss` / `aud` / `tid`, identification sur claims immuables et verrouillage strict des **6 modules de la section Administration** (*Simulateur*, *Usage IA & Tokens*, *Règles & Paramètres*, *Droits & Administration*, *Studio Personnalisation* et *Connexion Données PRO*) sur le seul rôle **`Admin.All`**.
2. **Accès Foundry Sans Secret (`Managed Identity` par défaut / Proxy APIM Optionnel), Moindre Privilège ARM & Registre Privé (`AcrPull`) :**
   - Par défaut, les appels d'inférence vers **Microsoft Foundry (`AIServices` / Azure OpenAI)** s'authentifient via **Managed Identity RBAC (`Cognitive Services OpenAI User`)** et références **Azure Key Vault**. L'intégration d'une passerelle **Azure API Management (APIM)** injectant `set-header api-key` côté proxy est supportée en option pour les environnements exigeant une gouvernance API centralisée : aucune clé LLM n'est exposée dans le code applicatif ni dans le navigateur, et les identifiants techniques stratégiques sont masqués par défaut (`***`) dans l'interface.
   - Le compte administrateur statique d'Azure Container Registry est désactivé (`--admin-enabled false`). Les conteneurs (`app-tourcontrole`, `worker-simulateur`, `worker-agent-ia`, `job-tourcontrole-finops`) tirent leurs images exclusivement via Managed Identity (`AcrPull`).
   - Attributions RBAC strictement granulaires par ressource (`Reader` RG, `Key Vault Secrets User`, `Cosmos DB Built-in Data Contributor`, `Cognitive Services OpenAI User`, `Azure Event Hubs Data Sender/Receiver`, et gestion d'état scopée aux seuls workers et à la capacité Fabric dédiée).
3. **Mode d'Installation Souverain par Défaut :**
   - Aucun événement de progression n'est transmis vers un relai externe sans activation explicite de `-EnablePublicRelaySync`, les charges utiles de suivi sont chiffrées en **E2EE 256 bits** côté client/Cloud Shell et expurgées de tout identifiant Azure sensible.
4. **Watchdog FinOps Distribué (Auto-Pause 15 min & Verrouillage d'Arrêt Manuel), Mode Hybride & Protection `CLIENT_SHARED` :**
   - Synchronisation multi-réplicas de l'activité opérateur dans Cosmos DB (`SYSTEM_HEARTBEAT` / `SYSTEM_GOVERNANCE`) couplée à `core/finops_workers_lifecycle.py` et au Job `job-tourcontrole-finops` (`*/10 * * * *`) : mise en pause automatique à **`0,00 €/h`** après **15 minutes d'inactivité** en mode `DEDICATED_TEST` (ignorant tout polling passif `?passive=1`, avec réveil intelligent au retour actif d'un opérateur authentifié sous fenêtre de grâce ARM de 95 s, et **verrouillage strict à `0,00 €/h` sur arrêt manuel (`manual_stop`)** révocable uniquement par un administrateur **`Admin.All`** avec journalisation de l'identité `oid` jusqu'au clic explicite sur *Reprendre / Réveiller*), option hybride **« Fabric seul coupé (`0 €/h`) / IA active »**, et sanctuarisation matérielle des capacités partagées clientes (`CLIENT_SHARED`).
5. **En-têtes HTTP OWASP & CSP Stricte (8 Modules ES6 `ui68`–`ui69` / `wiz50`) :**
   - Secrets montés exclusivement depuis **Azure Key Vault** (`secretRef`), `ALLOWED_ORIGINS` restreint au FQDN HTTPS exact de la Container App, `Strict-Transport-Security`, `X-Frame-Options: DENY`, `X-Content-Type-Options: nosniff` et politique `Content-Security-Policy` sans `'unsafe-inline'` dans `script-src`.

---

## 🏗️ Ressources Provisionnées (`main.bicep` & `deploy_full_stack.ps1`)

[![Services Azure provisionnés automatiquement](../assets/screenshots/Azure_services.jpg)](../assets/screenshots/Azure_services.jpg)

1. **Application, Workers Multi-Agents & Job FinOps (`Azure Container Apps` — Scale-to-Zero) :**
   - **`app-tourcontrole` (`main.py`) :** Passerelle API FastAPI & portail SPA temps réel `100dvh` (12 onglets métiers et administration, **13 modèles sectoriels prêts à chaud**, Carte Plein Écran sur 2 lignes avec double cadrage *Centrer France / Zoom tous véhicules*, 17 guides vocaux MP3 embarqués, Glossaire Exécutif 55 termes, HTTPS obligatoire, identité managée `SystemAssigned`).
   - **`worker-agent-ia` (`fabric_agent_consumer.py` & `agent_graph.py`) :** Consommateur continu Event Hubs exécutant le graphe parallèle **LangGraph à 4 agents** (Agent 1 : Garde-Fou RGPD `DriverToken` & **Edge Gating FinOps à 0 token** + *cooldown* 15 min ; Agent 2 : Expert RSE KQL `CheckDriverRSE` +45 min via `fabric_kql_service.py` ; Agent 3 : Routage GPS Poids Lourd Azure Maps & quais WMS ; Agent 4 : Arbitre Financier SLA & escalade HITL sur seuil € ou urgence `P3`) avec traçabilité OpenTelemetry.
   - **`worker-simulateur` (`fabric_realtime_simulator.py`) :** Générateur télémétrique multi-métiers de démonstration (30 véhicules sur les 13 secteurs), actif en mode Démo et **automatiquement désalloué à `0` réplica en mode Production (PRO)** afin qu'aucune trame synthétique ne pollue les recettes clients ou les journaux d'audit.
   - **`job-tourcontrole-finops` (`core/finops_watchdog_job.py`) :** Tâche planifiée Cron (`*/10 * * * *`) coordonnant l'Auto-Pause multi-réplicas.
2. **IA Générative, Résilience TPM & Accès Zero-Trust (`Microsoft Foundry AIServices` & Key Vault / APIM optionnel) :**
   - **`gpt-5-mini`** constitue le déploiement de référence par défaut dans la télémétrie et l'audit (`view-usage`), tandis que `gpt-5.4-mini`, `gpt-4.1-mini`, `gpt-4o-mini` et `gpt-4o` (+ saisie libre) restent sélectionnables ou déployables selon les quotas régionaux. Authentification Managed Identity RBAC par défaut (ou passerelle APIM optionnelle), validation Canary REST `/chat/completions`, supervision live du quota TPM (`IA Active • TPM OK`) et repli déterministe local à 0 token sur saturation `HTTP 429`.
3. **Persistance RGPD, Mémoire Applicative & Mirroring Zero-ETL (`Azure Cosmos DB Serverless`) :**
   - Base `TourDeControleDB` / conteneur `production_state` avec `minimalTlsVersion: 'Tls12'`, persistance automatique à chaud des règles SLA, profils métiers, préférences Entra ID et choix FinOps, purge matérielle automatique RGPD à **90 jours** (`ttl = 7776000` sur `HISTORY_HITL` et `HISTORY_USAGE`), pseudonymisation à la source (`DRV-RGPD-<HEX6>`) et sauvegarde continue gratuite **`Continuous7Days`** pour le Mirroring OneLake.
4. **Streaming & Temps Réel (`Azure Event Hubs` & `Microsoft Fabric Real-Time Intelligence`) :**
   - Bus **Azure Event Hubs** (`fleet-telemetry`, SKU `Standard` avec Consumer Group dédié `fabric-eventstream`, ou repli automatique sur `$Default` en SKU `Basic`).
   - Espace de travail isolé `ws-tourcontrole-prod-telemetry`, Eventhouse KQL `eh_tourcontrole_telemetry` (table `FleetTelemetry`), Eventstream `es-fleet-telemetry`, Data Activator `act-fleet-alerts`, Mirroring Cosmos DB `mirror-cosmos-tourcontrole` et raccourci OneLake `CosmosProductionState`.
   - **Dimensionnement SKU à chaud (`F2` à `F64`), Mode Hybride & Socle Éco Serverless :** Déployable sans Fabric (`-EnableFabric $false`, `< 0,50 €/jour`) puis activable, suspendable individuellement (`0 €/h` sur Fabric tout en gardant l'IA active), redimensionnable à chaud en ~60 s ou supprimable en 1 clic depuis *Règles & Paramètres*.

---

## 🏗️ Les 6 Phases d’Installation (`deploy_full_stack.ps1` — `~30 minutes`)

![Architecture de déploiement et pipeline d'installation deploy_full_stack.ps1](./Deploy_Information.jpg)

> 💡 Pour la vue d'ensemble unifiant le pipeline CI/CD OIDC et le Runtime de production Zero-Trust, consultez également [`../assets/screenshots/15-Architecture-CICD-Runtime-ZeroTrust.jpg`](../assets/screenshots/15-Architecture-CICD-Runtime-ZeroTrust.jpg) et le workflow multi-agents [`../assets/screenshots/14-Workflow-LangGraph-4-Agents.jpg`](../assets/screenshots/14-Workflow-LangGraph-4-Agents.jpg).

- **[1/6] Pré-contrôles bloquants & Initialisation (`1.1` → `1.8`) :** Vérifie la session Azure CLI, la présence de `main.bicep` et `Dockerfile`, les permissions RBAC ARM, l'enregistrement des 11 Resource Providers Azure, les droits Microsoft Graph, le quota modèle Microsoft Foundry et l'accès API Microsoft Fabric avant de créer `rg-tourcontrole-prod`.
- **[2/6] Sécurité & Microsoft Entra ID Zero-Trust (`2.1` → `2.4`) :** Configure l'App Registration SPA (PKCE strict), instancie le Service Principal, expose l'URI `api://<ClientId>` avec le scope `access_as_user` et les 4 App Roles métiers (`Admin.All`, `Operations.Manager`, `Dispatcher.Approver`, `FinOps.Auditor`), puis attribue `Admin.All` au compte installateur.
- **[3/6] Provisionnement Microsoft Foundry / OpenAI & Accès Sécurisé (`3.1` → `3.4`) :** Provisionne la ressource IA (`AIServices` / `S0`), déploie le modèle de référence disponible (`gpt-5-mini` par défaut ou alternative régionale compatible), configure l'accès sécurisé (Managed Identity RBAC par défaut et/ou passerelle APIM si activée) et valide un appel `/chat/completions` réel.
- **[4/6] Build Cloud ACR & Infrastructure Bicep (`4.1` → `4.2`) :** Construit l'image Docker propre sur Azure Container Registry via `az acr build` (exclusion stricte de `.env`, compte admin désactivé), puis déploie le socle serverless via `deploy/main.bicep` et `deploy/finops-workers-rbac.bicep`.
- **[5/6] Liaisons Zero-Trust, Workers 4-Agents, Job FinOps & Microsoft Fabric Live (`5.1` → `5.5`) :** Archive les secrets dans Key Vault (`cosmos-key`, `maps-key` et `apim-key` le cas échéant), applique les rôles RBAC moindre privilège (`AcrPull`, Foundry/OpenAI, Event Hubs, Cosmos DB, cycle de vie ARM des workers), déploie `worker-agent-ia`, `worker-simulateur` et `job-tourcontrole-finops`, synchronise les Redirect URIs SPA, provisionne la chaîne Fabric Real-Time Intelligence et active le budget FinOps mensuel de 15 €.
- **[6/6] Préchauffage Anti-Cold-Start, Vérification HTTPS & Livraison (`6.1` → `6.2`) :** Exécute le préchauffage applicatif, valide les sondages HTTPS (`/docs` et `/api/auth-config`) en production et affiche le récapitulatif complet des accès.

---

## 🔌 Passage Post-Installation aux Données Clients Réelles (« Connexion Données PRO »)

Une fois l'infrastructure déployée, le basculement du **Mode Démonstration** (`worker-simulateur`) vers l'exploitation réelle d'un client s'effectue sans redéployer Azure, directement depuis le 6ᵉ onglet de la zone **Administration** : **Connexion Données PRO** (réservé au rôle **`Admin.All`**).

[![13 - Schéma de Connexion des 3 Types d'Inputs PRO](../assets/screenshots/13-Schema-connexion-Pro.jpg)](../assets/screenshots/13-Schema-connexion-Pro.jpg)

1. **5 automatismes de mise en production suivis en direct (barre de progression + annulation instantanée `Échap`) :** Arrêt ARM du simulateur (`0,00 €/h`) et purge des 30 véhicules fictifs, réveil FinOps de Microsoft Fabric avec verrouillage **`CLIENT_SHARED` (Capacité Client Protégée)** contre toute coupure automatique, alignement des ID sur le préfixe du métier actif (parmi les 13 présets ou un profil personnalisé), hachage RGPD local des conducteurs (`DRV-RGPD-<HEX6>`) et géocodage automatique des villes françaises (schémas `13-Schema-connexion-Pro.jpg` et `19-Schema-connexion-Pro.jpg`).
2. **3 canaux d'ingestion clients prêts à brancher :**
   - **Input PRO #1 — Télématique IoT & GPS embarquée :** Streaming haute cadence AMQP over TLS (`port 5671`) / Apache Kafka directement vers l'Event Hub **`fleet-telemetry`** (producteur Python Zero-Trust Entra ID sans clé SAS téléchargeable dans l'onglet).
   - **Input PRO #2 — Systèmes métiers TMS / ERP clients :** Appels REST HTTPS / Webhooks JSON sur `POST /api/telemetry/ingest` authentifiés par jeton Bearer Entra ID (avec générateur intégré d'un jeu d'essai live de 10 véhicules dont 3 cas HITL).
   - **Input PRO #3 — Application chauffeur, terminaux terrain & imports CSV/Excel :** Remontées mobiles HTTPS / WebSockets et import glisser-déposer de fichiers CSV/Excel avec anonymisation locale dans le navigateur.

---

## ⚡ Procédures de Déploiement & Recette Sécurité

### Option A — Pré-contrôle, Déploiement Souverain & Recette HTTPS (Cloud Shell ou Poste Local)

```powershell
# 0. (Optionnel, poste local) Contrôle statique Ruff & suite unitaire pytest (test_health.py, test_security_hardening.py, test_sla_engine.py)
ruff check .
$env:PYTHONPATH = "."
python -m pytest tests/unit/ -v --tb=short

# 1. Audit bloquant des accès en ~30 s (sans créer aucune ressource ni flux tiers)
pwsh -File ./deploy/deploy_full_stack.ps1 -Location "swedencentral" -FabricCapacityMode "DEDICATED_TEST" -CheckOnly

# 2a. Installation complète recommandée pour Démo / Recette avec Auto-Pause F2 15 min à 0,00 €/h (~30 min)
pwsh -File ./deploy/deploy_full_stack.ps1 -Location "swedencentral" -FabricCapacityMode "DEDICATED_TEST"

# 2b. Installation complète en mode Light / Manager (jauge épurée + log technique archivé)
pwsh -File ./deploy/deploy_full_stack.ps1 -Location "swedencentral" -FabricCapacityMode "DEDICATED_TEST" -LightConsole

# 2c. Variante Production Entreprise sur capacité Fabric partagée (protégée contre l'Auto-Pause)
pwsh -File ./deploy/deploy_full_stack.ps1 -Location "swedencentral" -FabricCapacityMode "CLIENT_SHARED"

# 2d. Variante Socle Éco Serverless (< 0,50 €/j, Fabric activable plus tard en 1 clic dans l'UI)
pwsh -File ./deploy/deploy_full_stack.ps1 -Location "swedencentral" -EnableFabric $false

# 3. Recette sécurité post-déploiement (19 contrôles OWASP, Zéro-CDN, CSP stricte, 401/403 & EU AI Act)
pwsh -File ./deploy/run_recette_https.ps1 -AppUrl "https://<fqdn-app-tourcontrole>"
```

### Option B — Onboarding CI/CD GitHub Actions (Auto-Fork & OIDC Sans Secret)

```powershell
pwsh -File ./deploy/setup_cicd.ps1 -GitHubRepo "<votre-compte>/azure-ai-control-tower" -Location "swedencentral" -FabricCapacityMode "DEDICATED_TEST"
```

---

© 2026 **Moïse Tossou** — *AI Solutions Architect & Senior IT Project Director* • [www.moisetossou-ai.com](https://www.moisetossou-ai.com).