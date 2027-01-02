# Politique de Sécurité (`v1.0.1`)

## Versions prises en charge

| Version | Prise en charge |
| :--- | :---: |
| `1.0.x` (`v1.0.1` recommandée) | :white_check_mark: |
| `< 1.0` | :x: |

## Périmètre Sécurité & Conformité Couvert

La sécurité de la chaîne d'orchestration multi-agents, l'isolation Zero-Trust Microsoft Entra ID / Azure RBAC et la protection des données personnelles (RGPD / EU AI Act) constituent des exigences prioritaires :

* **Authentification OIDC & RBAC *Fail-Closed* :** Authentification **Microsoft Entra ID (MSAL OAuth 2.0 PKCE)** et validation serveur **JWT RS256** (cache JWKS par tenant, rejet inter-tenant, vérification sur identifiant immuable `oid`/`sub`) en mode *Fail-Closed* (`401`/`403`, WebSocket `1008`). Les **6 onglets d'Administration**, la levée du verrou FinOps manuel (`0,00 €/h`) et l'initialisation de schéma Eventhouse (`POST /api/admin/kql/ensure`) sont réservés au rôle `Admin.All`, tandis que la sonde `/health` demeure passive et en lecture seule.
* **Durcissement HTTP, CSP & Conteneur Non-Root :** Politique **`Content-Security-Policy` stricte** sans `'unsafe-inline'` dans `script-src`, suppression des schémas non chiffrés (`http:`, `ws:`) en production avec `upgrade-insecure-requests` (et mode auto-hébergé sans CDN externe activable via `CSP_STRICT_SELF_HOSTED=true`), en-têtes OWASP (`HSTS`, `X-Frame-Options: DENY`, `X-Content-Type-Options: nosniff`, `Permissions-Policy`), masquage UI par défaut (`***`) et image Docker multi-stage exécutée sous compte système non-privilégié (`appuser`, UID `10001`, sans compilateur embarqué).
* **Gouvernance IA, Passerelle APIM & Moindre Privilège Data :** Zéro secret statique CI/CD (fédération **OIDC**), routage LLM prioritaire via **Azure API Management (APIM)** lorsqu'elle est configurée avec bascule résiliente vers **Azure AI Foundry / Azure OpenAI** (`AZURE_OPENAI_DEPLOYMENT_NAME`, repli `gpt-4o-mini` par défaut et support natif `gpt-5-mini` / `gpt-5.4-mini` / `gpt-4.1-mini`, température adaptative `0.1` / `1.0`), authentification **Managed Identity (`DefaultAzureCredential`)** sur Cosmos DB (état flotte et cache routier), Event Hubs et Eventhouse KQL, secrets protégés dans **Azure Key Vault**, requêtes KQL paramétrées via `ClientRequestProperties` et ingestion d'audit par SDK managé (`Streaming` / `Queued`, sans `.ingest inline`).
* **Intégrité Métier, RGPD & EU AI Act :** Neutralisation stricte des surcharges de simulation (`SimTargetOutcome`) lorsque `operation_mode == "PRODUCTION"`, pseudonymisation RGPD à la source (`DRV-RGPD-<HEX6>` / `driver_token`), masquage PII avant inférence, désactivation par défaut de la capture brute des messages dans OpenTelemetry (`OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT=false`), supervision humaine 4-yeux (HITL) et purge matérielle Cosmos DB par TTL à 90 jours.

Pour l'architecture détaillée des contrôles `SEC-01` à `SEC-07` et `QW-01` à `QW-05`, consultez [`Docs/HOMOLOGATION_RSSI_DPO_v1.md`](./Docs/HOMOLOGATION_RSSI_DPO_v1.md) ainsi que le rapport d'audit [`Docs/HOMOLOGATION_ARCHITECTURE_CAC40_v1.0.1.pdf`](./Docs/HOMOLOGATION_ARCHITECTURE_CAC40_v1.0.1.pdf).

## Signalement Responsable d'une Vulnérabilité

Si vous identifiez une faille de sécurité ou une vulnérabilité :

1. **Ne créez pas d'Issue GitHub publique.**
2. Ouvrez un signalement confidentiel via l'onglet **Security** > **Advisories** (`Report a vulnerability`) de ce dépôt GitHub, ou contactez directement le mainteneur via le portail officiel [www.moisetossou-ai.com](https://www.moisetossou-ai.com).
3. Joignez une description précise du comportement observé, le composant concerné et les étapes permettant de reproduire le scénario.

Nous accusons réception sous **48 heures ouvrées** et publions un correctif vérifié par la suite de tests `pytest` (`26/26` tests dans `tests/unit/test_health.py`, `tests/unit/test_security_hardening.py`, `tests/unit/test_sla_engine.py`) et `deploy/run_recette_https.ps1` dans les meilleurs délais.
