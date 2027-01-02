# DOSSIER D'ARCHITECTURE SÉCURITÉ (RSSI) & CONFORMITÉ IA (DPO)
**Application :** Tour de Contrôle Logistique & Flottes Mobiles Multi-Agents — *Enterprise Edition (`v1.0.1`)*  
**Statut :** Architecture de référence prête pour déploiement en production (*Zero-Trust & Privacy by Design*)  
**Périmètre couvert :** Portail Web SPA (`index.html`, `css/style.css`, 8 modules ES6 `js/*.js`), Backend API FastAPI, Sécurité & Cycle de Vie ARM (`main.py`, `api/routes.py`, `core/security.py`, `core/finops_workers_lifecycle.py`, `core/finops_watchdog_job.py`), Pipeline Multi-Agents & Télémétrie (`agent_graph.py`, `fabric_agent_consumer.py`, `fabric_kql_service.py`, `fabric_realtime_simulator.py`), Infrastructure-as-Code Azure (`deploy/main.bicep`, `deploy/finops-workers-rbac.bicep`, `deploy/deploy_full_stack.ps1`, `deploy/setup_cicd.ps1`) et Contrôles Automatisés (`tests/unit/test_security_hardening.py`, `tests/unit/test_health.py`, `tests/unit/test_sla_engine.py`, `deploy/run_recette_https.ps1`).

---

## 1. Synthèse Exécutive & Principes Zero-Trust (`v1.0.1`)

La plateforme **Tour de Contrôle IA (`v1.0.1`)** s'exécute intégralement dans le tenant Microsoft Entra ID et l'abonnement Azure dédiés de l'organisation cliente selon quatre principes structurants :

- **Zéro secret statique CI/CD, Cloud & Inférence LLM :** Fédération d'identité OIDC (*Workload Identity Federation*) entre GitHub Actions et Microsoft Entra ID verrouillée sur l'identifiant numérique immuable du dépôt, montage des secrets applicatifs par référence **Azure Key Vault** (`secretRef`), routage LLM prioritaire via **Azure API Management (APIM)** lorsqu'elle est configurée avec bascule résiliente vers **Microsoft Foundry / Azure OpenAI** via **Managed Identity RBAC (`Cognitive Services OpenAI User` / `DefaultAzureCredential`)** (`AZURE_OPENAI_DEPLOYMENT_NAME`, repli `gpt-4o-mini` par défaut et support natif `gpt-5-mini` / `gpt-5.4-mini` / `gpt-4.1-mini`, température adaptative `0.1` / `1.0`), accès **Managed Identity** sur Cosmos DB (état flotte et cache routier Azure Maps), Event Hubs et Eventhouse KQL, et tirage d'images conteneurs sans mot de passe via **Managed Identity (`AcrPull`)**.
- **Authentification forte OAuth 2.0 PKCE & Validation JWT RS256 :** Flux Authorization Code + PKCE (`msal-browser`, stockage exclusif en `sessionStorage`, *Implicit Flow* désactivé), validation cryptographique serveur via singleton JWKS mis en cache (`TTL 3600s`) et contrôle strict de l'émetteur (`iss`), de l'audience (`aud`) et du tenant (`tid`).
- **Contrôle d'accès RBAC en mode Fail-Closed :** Écran initial verrouillé dès le chargement (`ct-zt-locked`), attribution initiale du rôle `Admin.All` réservée à l'identifiant d'objet immuable (`oid`) de l'installateur (`ADMIN_USER_OBJECT_ID`), rejet systématique (`401` / `403` / WebSocket `1008`) de tout appel non authentifié ou dépourvu de rôle métier explicite, et cloisonnement des **6 onglets d'Administration** (*Simulateur*, *Usage IA & Tokens*, *Règles & Paramètres*, *Droits & Administration*, *Studio Personnalisation*, *Connexion Données PRO*) sur le seul rôle `Admin.All`.
- **Cloisonnement réseau, Masquage UI (`***`), Durcissement Navigateur & Conteneur Non-Root :** Mode de déploiement souverain par défaut (aucun flux vers des services tiers externes ; chiffrement **E2EE AES-GCM 256 bits** si le suivi visuel d'installation est explicitement activé), masquage par défaut (`***`) des identifiants techniques sensibles dans le portail, chiffrement TLS 1.2+ minimum imposé sur Cosmos DB et Event Hubs, `Strict-Transport-Security` (HSTS), `X-Frame-Options: DENY`, `X-Content-Type-Options: nosniff`, politique `Content-Security-Policy` interdisant `'unsafe-inline'` dans `script-src` et retirant les schémas non chiffrés (`http:`, `ws:`) en production (option `CSP_STRICT_SELF_HOSTED=true`), requêtes KQL paramétrées via `ClientRequestProperties` sans `.ingest inline`, et image Docker multi-stage exécutée sous compte non-root (`appuser`, UID `10001`).

---

## 2. Matrice des Contrôles de Sécurité Natifs (`v1.0.1`)

| Réf. | Domaine de sécurité | Exigence couverte | Dispositif technique implémenté | Vérification automatisée (`pytest` & Recette) |
| :--- | :--- | :--- | :--- | :--- |
| **SEC-01** | Identité & Intégrité RBAC | Empêcher toute usurpation inter-tenant ou élévation de privilèges | Validation RS256 JWKS en cache singleton, contrôle strict du `tid`, identification sur claims immuables (`oid`/`sub`) et verrouillage initial sur `ADMIN_USER_OBJECT_ID` (`ALLOW_INITIAL_ADMIN_BOOTSTRAP=false`) | `test_jwks_client_singleton_cached`, `test_verify_azure_token_rejects_missing_or_cross_tenant_and_ignores_mutable_name`, `test_rbac_fail_closed_no_first_user_promotion_and_admin_oid_lock` |
| **SEC-02** | Cloisonnement API & Temps Réel | Protéger les données de flotte, l'ingestion, le routage et les canaux WebSockets | Authentification Entra ID et rôle métier requis sur `GET /api/fleet`, `WS /api/ws` (code `1008`), `POST /api/finops/*`, `GET /api/system/fabric/status`, `POST /api/maps/route-directions` et `POST /api/telemetry/ingest` ; exposition publique minimale strictement restreinte aux libellés d'affichage non sensibles sur `GET /api/settings/domain` | `test_protected_endpoints_reject_anonymous_and_roleless_users`, `test_domain_settings_redacts_sensitive_fields_for_anonymous_caller`, `test_websocket_rejects_unauthenticated_and_roleless_connections` |
| **SEC-03** | Protection Navigateur & Anti-XSS | Prévenir l'exécution de scripts injectés, la fuite visuelle d'ID et le détournement d'interface | Architecture JS 100 % modulaire externe en 8 modules ES6 (`0` script inline, `0` attribut `on*=`), masquage par défaut (`***`), échappement systématique du DOM, `CSP` stricte sans `'unsafe-inline'`, `HSTS`, `X-Frame-Options: DENY` et `nosniff` | `test_csp_header_forbids_unsafe_inline_scripts_and_sets_owasp_headers`, `test_zero_inline_scripts_or_event_handlers_in_frontend` |
| **SEC-04** | Souveraineté du Déploiement | Prévenir toute exfiltration de métadonnées d'infrastructure | Exécution locale/Cloud Shell autonome par défaut dans `deploy_full_stack.ps1` et `install-portal.html` ; option de suivi live protégée par chiffrement de bout en bout **E2EE 256 bits** sans ID Azure sensible | `test_iac_sovereign_defaults_and_least_privilege_rbac` |
| **SEC-05** | Moindre Privilège Cloud (ARM) | Limiter strictement le rayon d'action des identités managées | Compte admin ACR désactivé (`--admin-enabled false`), `AcrPull` par Managed Identity et module déclaratif `finops-workers-rbac.bicep` limitant l'action `/stop` et `/start` aux seuls workers Container Apps | `test_iac_sovereign_defaults_and_least_privilege_rbac` |
| **SEC-06** | Continuité & Sécurité FinOps (`15 min`) | Coordonner l'extinction à `0,00 €/h` sans impacter les capacités partagées ni réveiller les ressources sur polling passif | Synchronisation Cosmos DB (`SYSTEM_HEARTBEAT` / `SYSTEM_GOVERNANCE`), Auto-Pause **15 min** ignorant les sondes passives (`?passive=1`), réveil contrôlé au retour actif d'un opérateur authentifié (grâce ARM 95 s), verrouillage strict sur arrêt manuel (`manual_stop`) révocable uniquement par `Admin.All` avec journalisation `oid`, mode hybride *Fabric seul arrêté (`0 €/h`)* et interdiction matérielle de suspension en mode `CLIENT_SHARED` | `test_finops_watchdog_multi_replica_shared_epoch_and_client_shared_guard` |
| **SEC-07** | Intégrité Forensique IA & Résilience TPM | Fiabiliser les journaux de jetons LLM et assurer la continuité sur quota `HTTP 429` | Comptabilisation exclusivement côté serveur des jetons Azure OpenAI (`ALLOW_CLIENT_USAGE_LOG=false`), agrégation complète sans doublon `HISTORY_USAGE` (AUTO + HITL), supervision TPM live et bascule locale déterministe à 0 token en cas de saturation `HTTP 429` | `test_eu_ai_act_usage_log_blocked_by_default_and_no_fake_tokens`, `test_qw5_token_usage_history_aggregates_auto_and_hitl_without_duplicates` |
| **SEC-08** | Durcissement Data, Sonde Passive & Mode Production (`QW-01` à `QW-05`) | Prévenir l'injection KQL, l'exposition DDL publique, la fuite PII OpenTelemetry et l'altération SLA en production | Repli `DefaultAzureCredential` sur le cache Cosmos DB du graphe, capture brute OTel désactivée par défaut (`CAPTURE_MESSAGE_CONTENT=false`), KQL paramétré (`ClientRequestProperties`) sans `.ingest inline`, sonde `GET /health` passive (`POST /api/admin/kql/ensure` sous `Admin.All`) et neutralisation de `SimTargetOutcome` en mode `PRODUCTION` | `test_qw1_*`, `test_qw2_*`, `test_qw3_*`, `test_qw4_*`, `test_qw5_*` (`11/11` dans `test_health.py`) |

### Précisions Complémentaires d'Audit (`SEC-02` & `SEC-06`)

- **Levée du verrou manuel FinOps :** Seul un opérateur disposant du rôle **`Admin.All`** peut lever explicitement le verrou `manual_stop` (`0,00 €/h`) ; l'action et l'identité immuable (`oid`) sont enregistrées dans les journaux d'audit.
- **Périmètre `GET /api/settings/domain` :** N'expose que les métadonnées non sensibles d'affichage (profil métier actif, libellés génériques, thèmes visuels) ; aucune donnée de flotte, coordonnée stratégique masquée, télémétrie, historique HITL ou clé secrète n'est retournée sans authentification Entra ID valide.
- **Séparation Démo / Production :** En mode `PRODUCTION`, le simulateur `fabric_realtime_simulator.py` est suspendu et le consommateur `fabric_agent_consumer.py` neutralise tout attribut `SimTargetOutcome` entrant afin qu'aucune trame synthétique ou forgée n'altère les coûts SLA ni les journaux d'audit forensique.

---

## 3. Modèle d'Autorisation IAM & Moindre Privilège Cloud

### 3.1 Matrice RBAC Métier (Utilisateurs Microsoft Entra ID)

| Profil / Rôle Applicatif | Périmètre fonctionnel autorisé | Endpoints principaux |
| :--- | :--- | :--- |
| **Utilisateur authentifié sans rôle** | Authentification SSO reconnue, accès aux données opérationnelles **refusé par défaut (`403` / WS `1008`, verrouillage `ct-zt-locked`)** | `/api/admin/session` (consultation de son statut uniquement) |
| **`FinOps.Auditor`** | Lecture de la flotte, accès au Dashboard Direction, indicateurs de coûts et export des registres forensiques HITL (CSV/JSON/PDF) | `GET /api/fleet`, `GET /api/hitl/history`, `WS /api/ws` |
| **`Dispatcher.Approver`** | Traitement humain des dossiers d'arbitrage critiques (**HITL**) et ingestion supervisée d'événements | `POST /api/hitl/resolve`, `POST /api/fleet/resolve-cosmos`, `POST /api/telemetry/ingest` |
| **`Operations.Manager`** | Supervision opérationnelle complète cumulant Dashboard Direction, approbation HITL et audit d'exploitation | Ensemble des routes Opérateur, Approbateur et Auditeur |
| **`Admin.All`** | Administration globale et accès exclusif aux **6 onglets Administration** : *Simulateur*, *Usage IA & Tokens*, *Règles & Paramètres*, *Droits & Administration*, *Studio Personnalisation* et *Connexion Données PRO* | `POST /api/admin/roles`, `POST /api/admin/kql/ensure`, `POST /api/settings/*`, `POST /api/finops/*`, `POST /api/system/*`, `GET /api/usage/history` |

### 3.2 Identités Managées Azure (Plan de Contrôle & Plan de Données)

| Composant | Type d'identité | Périmètre exact des permissions RBAC |
| :--- | :--- | :--- |
| **`app-tourcontrole`** | `SystemAssigned` Managed Identity | `Reader` (RG), `AcrPull` (ACR), `Key Vault Secrets User` (Key Vault), `Cosmos DB Built-in Data Contributor` (Cosmos DB), `Cognitive Services OpenAI User` (Foundry), `Azure Event Hubs Data Sender & Receiver` (Event Hubs), `Contributor` scopé uniquement à `worker-simulateur` & `worker-agent-ia` (`finops-workers-rbac.bicep`) et à la capacité Fabric dédiée le cas échéant |
| **`worker-simulateur` & `worker-agent-ia`** | `SystemAssigned` Managed Identity | `AcrPull` (ACR) + accès restreint au bus Event Hubs et au conteneur d'état Cosmos DB |
| **`job-tourcontrole-finops`** | `SystemAssigned` Managed Identity | `Reader` (RG), `AcrPull` (ACR), `Cosmos DB Built-in Data Contributor` (`SYSTEM_HEARTBEAT`), extinction ARM scopée aux deux workers et gestion d'état sur capacité dédiée de test (`DEDICATED_TEST`) uniquement |
| **Identité CI/CD GitHub Actions** | Fédération OIDC sans secret | Droits d'écriture confinés au seul groupe `rg-tourcontrole-prod`, `Reader` abonnement et `Application.ReadWrite.OwnedBy` sur Microsoft Graph |

---

## 4. Conformité Réglementaire RGPD (UE 2016/679) & EU AI Act (UE 2024/1689)

### 4.1 Protection des Données Personnelles — RGPD

| Exigence RGPD | Implémentation native dans la plateforme (`v1.0.1`) |
| :--- | :--- |
| **Art. 5.1.c — Minimisation & Pseudonymisation à la source** | Toute donnée identifiante entrante (nom complet, e-mail, téléphone conducteur — y compris lors d'un import CSV/Excel dans *Connexion Données PRO*) est hachée ou interceptée par `_sanitize_driver_token_rgpd()` avant écriture en base, diffusion Event Hubs ou requête LLM, et convertie en jeton déterministe pseudonymisé `DRV-RGPD-<HEX6>`. |
| **Art. 22 — Supervision des décisions automatisées** | Tout événement franchissant le seuil financier SLA configuré (`hitl_threshold_eur`) ou impliquant un convoi critique (`P3`) est placé en statut `requires_hitl = true` pour validation explicite d'un opérateur habilité. |
| **Art. 25 & 32 — Sécurité par défaut & Chiffrement** | TLS 1.2 minimum sur tous les services de données, sauvegarde continue `Continuous7Days`, masquage UI par défaut (`***`), cloisonnement Key Vault RBAC et assainissement systématique des métadonnées internes Cosmos DB. |
| **Art. 5.1.e & Art. 30 — Limitation de durée de conservation** | Purge automatique matérielle à **90 jours (`ttl = 7776000` secondes)** appliquée nativement par Azure Cosmos DB sur les journaux `HISTORY_HITL` et `HISTORY_USAGE`. |

### 4.2 Gouvernance des Systèmes d'IA — EU AI Act (Règlement UE 2024/1689)

| Disposition EU AI Act | Garanties d'auditabilité et de maîtrise opérationnelle (`v1.0.1`) |
| :--- | :--- |
| **Article 12 — Enregistrement & Traçabilité** | Journalisation automatique côté serveur des jetons réellement consommés (`prompt_tokens`, `completion_tokens`, `total_tokens`), de l'état du quota TPM, du modèle sollicité (`AZURE_OPENAI_DEPLOYMENT_NAME`, repli `gpt-4o-mini` / support `gpt-5-mini`), de la passerelle utilisée (`APIM` / `Foundry Direct`), de la latence et de l'horodatage UTC pour chaque arbitrage, avec capture brute des messages OpenTelemetry désactivée par défaut (`CAPTURE_MESSAGE_CONTENT=false`). |
| **Article 13 — Transparence envers les déployeurs** | Visibilité permanente dans l'interface du modèle actif (ou du mode déterministe local Sans IA en cas de `HTTP 429`), des prompts système, de la décomposition d'ETA, du Glossaire Exécutif de 55 termes et exportabilité intégrale des pistes d'audit en CSV, JSON et PDF. |
| **Article 14 — Contrôle humain (HITL & Kill-Switch)** | Triple mécanisme de maîtrise accessible en 1 clic aux administrateurs : suspension immédiate de l'inférence IA (`POST /api/ai-toggle`), suspension isolée de la capacité Fabric (`POST /api/finops/fabric-only-power`) et arrêt global des flux et workers ARM à `0,00 €/h` (`POST /api/finops/fabric-transfer`). |
| **Article 50 — Identification des contenus générés par l'IA** | Distinction visuelle explicite entre les recommandations synthétisées par les agents LangGraph / Microsoft Foundry, les arbitrages déterministes locaux à 0 token et les notes saisies par les opérateurs humains. |

---

## 5. Protocole d'Homologation & Recette Automatisée

```powershell
# 1. Contrôle statique (0 erreur) & 26/26 tests unitaires et sécurité (test_health.py, test_security_hardening.py, test_sla_engine.py)
ruff check .
$env:PYTHONPATH = "."
python -m pytest tests/unit/ -v --tb=short

# 2. Audit préalable non destructif de l'environnement cloud cible (~30 s, -CheckOnly)
pwsh ./deploy/deploy_full_stack.ps1 -Location "swedencentral" -FabricCapacityMode "DEDICATED_TEST" -CheckOnly

# 3. Recette sécurité HTTPS sur l'instance déployée (17 contrôles OWASP, 401/403, CSP & EU AI Act)
pwsh ./deploy/run_recette_https.ps1 -AppUrl "https://<fqdn-app-tourcontrole>"
```

---

© 2026 **Moïse Tossou** — *AI Solutions Architect & Senior IT Project Director* • [www.moisetossou-ai.com](https://www.moisetossou-ai.com).