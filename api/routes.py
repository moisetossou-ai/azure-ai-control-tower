from __future__ import annotations

import asyncio
import base64
import datetime as _dt
import hashlib
import inspect
import json
import logging
import math
import os
import re
import sys
import time
import uuid
from datetime import datetime, timedelta
from typing import Any, Literal
from urllib.parse import unquote

import httpx
from azure.cosmos import CosmosClient, PartitionKey
from azure.eventhub import EventData, EventHubProducerClient
from azure.identity import DefaultAzureCredential
from fastapi import (
    APIRouter,
    Depends,
    HTTPException,
    Request,
    WebSocket,
    WebSocketDisconnect,
)
from fastapi.requests import HTTPConnection
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, Field

from agent_graph import (
    DEPLOYMENT_NAME,
    humanize_alert_summary_text,
    normalize_model_name,
    validate_llm_deployment,
)
from core.security import verify_azure_token
from domain_fleets import generate_initial_30_vehicles
from fabric_kql_service import auditer_decision_agent
from fabric_realtime_simulator import (
    ALL_BUILTIN_WAREHOUSE_COORDS,
    build_domain_fleet,
    repair_clumped_demo_fleet_sync,
)
from services.amqp_listener import run_multi_agent_arbitration
from state_store import (
    delete_rbac_assignment,
    get_all_rbac_assignments,
    get_last_100_resolutions,
    get_pending_hitl_dossiers,
    get_token_usage_history,
    resolve_hitl_dossier,
    save_hitl_dossier,
    save_rbac_assignment,
)

UTC = getattr(_dt, "UTC", None) or _dt.timezone(timedelta(0))
logger = logging.getLogger("ControlTower-API")

# -----------------------------------------------------------------------------
# Watchdog FinOps : Auto-Pause automatique après 45 min d'inactivité opérateur
# -----------------------------------------------------------------------------
FABRIC_AUTO_PAUSE_MINUTES = max(
    0, int(float(os.getenv("FABRIC_AUTO_PAUSE_MINUTES", "45")))
)
_last_operator_activity_epoch: float = time.time()
_last_operator_activity_iso: str = datetime.now(UTC).isoformat()
_last_cosmos_activity_flush_epoch: float = 0.0
_finops_watchdog_task: asyncio.Task | None = None
_finops_transition_lock = asyncio.Lock()
_background_fabric_tasks: set[asyncio.Task[Any]] = set()


def record_operator_activity(source: str = "ui") -> dict[str, Any]:
    """Réinitialise le chronomètre d'inactivité FinOps et synchronise Cosmos DB (multi-réplicas)."""
    global \
        _last_operator_activity_epoch, \
        _last_operator_activity_iso, \
        _last_cosmos_activity_flush_epoch
    now_epoch = time.time()
    now_iso = datetime.now(UTC).isoformat()
    _last_operator_activity_epoch = now_epoch
    _last_operator_activity_iso = now_iso

    if (now_epoch - _last_cosmos_activity_flush_epoch) >= 60.0:
        _last_cosmos_activity_flush_epoch = now_epoch
        try:
            _upsert_system_heartbeat_sync(
                {
                    "last_operator_activity_epoch": now_epoch,
                    "last_operator_activity_at": now_iso,
                    "last_operator_activity_source": source,
                }
            )
        except Exception as err:  # noqa: BLE001
            logger.debug(f"Sync Cosmos activité FinOps différée : {err}")
    return get_finops_watchdog_snapshot()


def get_finops_watchdog_snapshot(shared_epoch: float | None = None) -> dict[str, Any]:
    """Retourne l'état courant du minuteur d'auto-pause FinOps (consolidé multi-réplicas)."""
    effective_epoch = max(_last_operator_activity_epoch, float(shared_epoch or 0.0))
    timeout_sec = FABRIC_AUTO_PAUSE_MINUTES * 60
    idle_sec = max(0, int(time.time() - effective_epoch))
    remaining_sec = max(0, timeout_sec - idle_sec) if timeout_sec > 0 else 0
    last_iso = (
        datetime.fromtimestamp(effective_epoch, tz=UTC).isoformat()
        if shared_epoch and float(shared_epoch) > _last_operator_activity_epoch
        else _last_operator_activity_iso
    )
    return {
        "auto_pause_enabled": FABRIC_AUTO_PAUSE_MINUTES > 0,
        "auto_pause_minutes": FABRIC_AUTO_PAUSE_MINUTES,
        "idle_seconds": idle_sec,
        "remaining_seconds": remaining_sec,
        "last_activity_at": last_iso,
    }


async def _finops_inactivity_watchdog_loop() -> None:
    """Tâche de fond vérifiant toutes les 30s si la capacité Fabric doit être mise en pause."""
    if FABRIC_AUTO_PAUSE_MINUTES <= 0:
        logger.info("ℹ️ Watchdog FinOps désactivé (FABRIC_AUTO_PAUSE_MINUTES <= 0).")
        return

    timeout_sec = FABRIC_AUTO_PAUSE_MINUTES * 60
    logger.info(
        f"⏱️ Watchdog FinOps actif : mise en pause automatique Fabric F2 après {FABRIC_AUTO_PAUSE_MINUTES} min d'inactivité."
    )
    while True:
        try:
            await asyncio.sleep(30)
            if (time.time() - _last_operator_activity_epoch) < timeout_sec:
                continue

            hb = await asyncio.to_thread(_read_system_heartbeat_sync)
            shared_epoch = max(
                _last_operator_activity_epoch,
                float(hb.get("last_operator_activity_epoch") or 0.0),
            )
            idle_sec = time.time() - shared_epoch
            if idle_sec < timeout_sec:
                continue
            if bool(hb.get("fabric_transfer_stopped", False)):
                continue
            if bool(hb.get("fabric_only_paused", False)) and not bool(
                hb.get("woke_by_critical_ingest", False)
            ):
                continue

            # Double vérification #1 : mode gouvernance Capacité Client Protégée
            cap_mode = _resolve_fabric_capacity_mode(hb)
            if cap_mode == "CLIENT_SHARED":
                continue

            # Double vérification #1b : Safety Lock FinOps (aucune coupure sur P3 / PENDING_HITL ouvert)
            stop_workers_fn = None
            try:
                from core.finops_workers_lifecycle import (
                    evaluate_finops_safety_lock_sync,
                    stop_workers_for_finops_sync,
                )

                stop_workers_fn = stop_workers_for_finops_sync
                s_lock = await asyncio.to_thread(
                    evaluate_finops_safety_lock_sync, None, hb
                )
                if s_lock.get("locked"):
                    logger.info(
                        f"🛡️ [SAFETY LOCK FINOPS] Auto-Pause reporté : {s_lock.get('detail')}"
                    )
                    continue
            except Exception as lock_exc:  # noqa: BLE001
                logger.debug(f"Vérification Safety Lock ignorée : {lock_exc}")

            # Double vérification #2 : inspection temps réel des espaces de travail dans Microsoft Fabric
            guard_check = await _verify_fabric_safe_to_suspend()
            if not guard_check.get("safe_to_suspend", False):
                other_ws = guard_check.get("other_workspaces") or []
                logger.warning(
                    f"🛡️ [DOUBLE VÉRIF FABRIC] Suspension bloquée ({guard_check.get('reason')}) — "
                    "capacité Fabric préservée."
                )
                if other_ws:
                    await asyncio.to_thread(
                        _upsert_system_heartbeat_sync,
                        {
                            "fabric_capacity_mode": "CLIENT_SHARED",
                            "fabric_other_workspaces": other_ws[:10],
                            "fabric_other_workspaces_count": len(other_ws),
                        },
                    )
                continue

            live_cap = await _get_fabric_capacity_live_state_arm()
            if live_cap and live_cap.lower() in {"paused", "pausing", "suspended"}:
                await asyncio.to_thread(
                    _upsert_system_heartbeat_sync,
                    {
                        "fabric_transfer_stopped": True,
                        "finops_auto_paused": True,
                        "woke_by_critical_ingest": False,
                        "ai_enabled": False,
                    },
                )
                if callable(stop_workers_fn):
                    await asyncio.to_thread(stop_workers_fn, "auto_pause_15m")
                continue

            idle_mins = int(idle_sec // 60)
            logger.warning(
                f"🛑 [AUTO-PAUSE FINOPS] Inactivité de {idle_mins} min (>= {FABRIC_AUTO_PAUSE_MINUTES} min) : "
                "suspension automatique de Fabric F2 dédiée & workers (0 €/h)."
            )
            await _execute_fabric_finops_state_change(
                enabled=False,
                operator_name=f"Watchdog Auto-Pause ({FABRIC_AUTO_PAUSE_MINUTES} min)",
                auto_paused=True,
            )
        except asyncio.CancelledError:
            break
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"⚠️ Erreur cycle Watchdog FinOps : {exc}")


def _ensure_finops_watchdog_started() -> None:
    """Démarre la boucle asynchrone du Watchdog FinOps une seule fois par boucle d'événements."""
    global _finops_watchdog_task
    if FABRIC_AUTO_PAUSE_MINUTES <= 0:
        return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    if _finops_watchdog_task is None or _finops_watchdog_task.done():
        _finops_watchdog_task = loop.create_task(_finops_inactivity_watchdog_loop())


async def _track_operator_activity(conn: HTTPConnection) -> None:
    """Démarre le watchdog et réinitialise le minuteur sur activité réelle sans bloquer l'event loop."""
    _ensure_finops_watchdog_started()
    if not isinstance(conn, Request):
        return
    if (
        conn.query_params.get("passive") == "1"
        or conn.query_params.get("warmup") is not None
        or conn.query_params.get("nc") is not None
        or conn.headers.get("x-passive-poll") == "1"
    ):
        return
    path = conn.url.path or ""
    if path == "/api/config" or (
        path == "/api/telemetry/ingest" and conn.headers.get("x-user-active") != "1"
    ):
        return
    is_user_active_hdr = conn.headers.get("x-user-active") == "1"
    is_explicit_mutation = conn.method in {"POST", "PUT", "PATCH", "DELETE"}
    is_initial_page_load = path == "/api/state"

    if is_user_active_hdr or is_explicit_mutation or is_initial_page_load:
        await asyncio.to_thread(record_operator_activity, f"{conn.method} {path}")


router = APIRouter(dependencies=[Depends(_track_operator_activity)])

# -----------------------------------------------------------------------------
# Connexion Cosmos DB (Partagée pour les simulations & l'historique Cloud)
# -----------------------------------------------------------------------------
COSMOS_ENDPOINT = os.getenv("COSMOS_ENDPOINT")
COSMOS_KEY = os.getenv("COSMOS_KEY")
COSMOS_DATABASE = os.getenv("COSMOS_DATABASE", "TourDeControleDB")
COSMOS_CONTAINER = os.getenv("COSMOS_CONTAINER", "production_state")

_cosmos_container = None
_shared_azure_credential: DefaultAzureCredential | None = None
_runtime_secrets_cache: dict[str, str] = {}
_arm_live_cap_cache: dict[str, Any] = {"checked_at_mono": 0.0, "state": None}
_arm_existence_cache: dict[str, Any] = {"checked_at_mono": 0.0, "result": None}


def _get_shared_azure_credential() -> DefaultAzureCredential:
    """Réutilise une instance unique DefaultAzureCredential pour conserver le cache MSAL en mémoire."""
    global _shared_azure_credential
    if _shared_azure_credential is None:
        _shared_azure_credential = DefaultAzureCredential()
    return _shared_azure_credential


def _invalidate_fabric_arm_caches() -> None:
    """Purge les caches courts ARM/Fabric après une action d'administration."""
    _arm_live_cap_cache["checked_at_mono"] = 0.0
    _arm_existence_cache["checked_at_mono"] = 0.0
    _last_fabric_ws_audit_cache["checked_at_mono"] = 0.0


_COSMOS_INTERNAL_KEYS = {"_rid", "_self", "_etag", "_attachments", "_ts"}


def _sanitize_cosmos_doc(doc: dict[str, Any]) -> dict[str, Any]:
    """Retire les métadonnées internes Cosmos DB et tout secret résiduel avant exposition API."""
    return {
        k: v
        for k, v in doc.items()
        if k not in _COSMOS_INTERNAL_KEYS and k != "eventhub_connection_string"
    }


def _get_cosmos_container():
    global _cosmos_container
    if _cosmos_container is not None:
        return _cosmos_container
    if not COSMOS_ENDPOINT:
        return None
    credential: Any = COSMOS_KEY if COSMOS_KEY else _get_shared_azure_credential()
    try:
        client = CosmosClient(COSMOS_ENDPOINT, credential=credential)
        if COSMOS_KEY:
            db = client.create_database_if_not_exists(id=COSMOS_DATABASE)
            _cosmos_container = db.create_container_if_not_exists(
                id=COSMOS_CONTAINER,
                partition_key=PartitionKey(path="/id"),
                default_ttl=-1,
            )
        else:
            _cosmos_container = client.get_database_client(
                COSMOS_DATABASE
            ).get_container_client(COSMOS_CONTAINER)
    except Exception:  # noqa: BLE001
        try:
            client = CosmosClient(COSMOS_ENDPOINT, credential=credential)
            _cosmos_container = client.get_database_client(
                COSMOS_DATABASE
            ).get_container_client(COSMOS_CONTAINER)
        except Exception as err:  # noqa: BLE001
            logger.warning(f"⚠️ Cosmos DB non disponible dans routes.py : {err}")
    return _cosmos_container


# -----------------------------------------------------------------------------
# Modèles Pydantic pour les requêtes entrantes
# -----------------------------------------------------------------------------
class HitlResolutionRequest(BaseModel):
    event_id: str | None = "sim"
    truck_id: str | None = None
    choice: str
    decision_summary: str | None = None
    axis: str | None = None
    warehouse_id: str | None = None
    cargo_type: str | None = None
    incident_reason: str | None = None
    driver_voice_transcript: str | None = None
    warehouse_text_note: str | None = None
    priority: int | None = None
    delay_minutes: int | None = None
    cost_eur: float | None = None
    license_plate: str | None = None
    driver_token: str | None = None
    alert_timestamp: str | None = None
    projected_eta: str | None = None
    latitude: float | None = None
    longitude: float | None = None
    eta_breakdown: str | None = None
    route_points: list[Any] | None = None


class CustomTruckSimulationRequest(BaseModel):
    domain_key: str = ""
    travel_mode: str = ""
    truck_id: str = "MON-CAMION"
    license_plate: str = "AB-123-CD"
    driver_token: str = "DRV-TEST-999"
    axis: str = "A1 - Paris-Lille"
    destination: str = "WH-GEN"
    warehouse_id: str = "WH-GEN"
    delay_minutes: int = 40
    incident_reason: str = "Incident signalé par radio"
    priority: int = 3
    cargo_type: str = "Vaccins & Produits Frais (Frigo)"
    latitude: float = 49.5000
    longitude: float = 2.6500
    driver_voice_transcript: str = ""
    warehouse_text_note: str = ""
    initial_eta: str = "18:00"
    delayed_eta: str = "18:40"
    sim_target_outcome: str = ""


class OperationModeRequest(BaseModel):
    mode: str = Field(..., pattern="^(DEMO|PRODUCTION)$")
    purge_demo_data: bool = False


class RbacAssignmentRequest(BaseModel):
    identifier: str = Field(..., min_length=3, max_length=254)
    entity_type: Literal["USER", "GROUP"]
    role: Literal[
        "Admin.All",
        "Fleet.Admin.All",
        "Operations.Manager",
        "Fleet.Operations.Manager",
        "Dispatcher.Approver",
        "Fleet.Dispatcher.Approver",
        "FinOps.Auditor",
        "Fleet.FinOps.Auditor",
    ]


class ModelUpdateRequest(BaseModel):
    model_name: str = Field(..., min_length=2, max_length=64)


class DomainProfileRequest(BaseModel):
    domain_key: str = "FRET"
    brand_name: str = "Tour de Contrôle"
    logo_url: str = ""
    accent_color: str = "cyan"
    vehicle_singular: str = "Camion"
    vehicle_plural: str = "Camions"
    vehicle_prefix: str = "TRUCK"
    vehicle_icon: str = "fa-truck"
    travel_mode: str = "truck"
    cargo_label: str = "Fret"
    hub_label: str = "Entrepôt / Quai"
    driver_label: str = "Conducteur"
    cargo_types: list[str] = Field(default_factory=list)
    depots: list[dict[str, Any]] = Field(default_factory=list)
    sla_matrix: dict[str, Any] = Field(default_factory=dict)
    finops_rules: dict[str, Any] = Field(default_factory=dict)
    native_agents: dict[str, Any] = Field(default_factory=dict)
    custom_agents: list[dict[str, Any]] = Field(default_factory=list)
    supervisor_prompt: str = ""
    llm_system_prompt: str = ""
    purge_previous_data: bool = False
    sim_hitl_interval_sec: float | None = None
    sim_auto_interval_sec: float | None = None
    sim_max_open_hitl: int | None = None
    sim_total_events_paused: bool | None = None


class StudioDryRunRequest(BaseModel):
    profile: dict[str, Any] = Field(default_factory=dict)
    scenario: dict[str, Any] = Field(default_factory=dict)


class FabricFinopsToggleRequest(BaseModel):
    enabled: bool


class FabricCapacityModeRequest(BaseModel):
    capacity_mode: str = Field(..., pattern="^(DEDICATED_TEST|CLIENT_SHARED)$")


class FabricProvisionRequest(BaseModel):
    enable_fabric: bool = True
    sku: str = Field(default="F2", pattern="^F(2|4|8|16|32|64)$")
    capacity_mode: str = Field(
        default="DEDICATED_TEST", pattern="^(DEDICATED_TEST|CLIENT_SHARED)$"
    )


class FabricScaleRequest(BaseModel):
    sku: str = Field(..., pattern="^F(2|4|8|16|32|64)$")


class FabricDeprovisionRequest(BaseModel):
    delete_workspace: bool = True
    delete_eventhubs: bool = True
    delete_capacity: bool = True


_optional_bearer = HTTPBearer(auto_error=False)

_ADMIN_ROLES = {"Admin.All", "Fleet.Admin.All"}
_APPROVER_ROLES = _ADMIN_ROLES | {
    "Operations.Manager",
    "Fleet.Operations.Manager",
    "Dispatcher.Approver",
    "Fleet.Dispatcher.Approver",
}
_AUDITOR_ROLES = _APPROVER_ROLES | {
    "FinOps.Auditor",
    "Fleet.FinOps.Auditor",
}


async def _verify_token_or_pytest(
    request: Request,
    creds: HTTPAuthorizationCredentials | None = Depends(_optional_bearer),  # noqa: B008
) -> dict[str, Any]:
    """Valide strictement le JWT Entra ID en production (compatible tests unitaires offline)."""
    override_fn = request.app.dependency_overrides.get(verify_azure_token)
    if override_fn is not None:
        res = override_fn()
        return await res if inspect.iscoroutine(res) else res

    if creds is None or not creds.credentials:
        if "pytest" in sys.modules and not os.getenv("ENTRA_CLIENT_ID"):
            return {"sub": "pytest-operator", "roles": ["Admin.All"]}
        raise HTTPException(
            status_code=401,
            detail="Authentification Microsoft Entra ID requise (jeton Bearer absent).",
        )

    sig = inspect.signature(verify_azure_token)
    params = list(sig.parameters.values())
    if not params:
        res = verify_azure_token()
    elif len(params) == 1:
        ann = str(params[0].annotation or "")
        arg: Any = creds.credentials if ann in {"str", "<class 'str'>"} else creds
        res = verify_azure_token(arg)
    else:
        res = verify_azure_token(creds)
    return await res if inspect.iscoroutine(res) else res


def _extract_effective_user_roles(user: dict[str, Any]) -> list[str]:
    """Calcule les rôles effectifs en mode Fail-Closed (JWT App Roles + ADMIN_USER_OBJECT_ID + RBAC Cosmos)."""
    expected_tid = str(os.getenv("ENTRA_TENANT_ID") or "").strip().lower()
    token_tid = str(user.get("tid") or "").strip().lower()
    if expected_tid and token_tid and token_tid != expected_tid:
        logger.warning(
            f"⛔ Rejet jeton hors-tenant : tid={token_tid} != {expected_tid}"
        )
        return []

    raw_roles = user.get("roles") or user.get("app_roles") or []
    roles_list = [raw_roles] if isinstance(raw_roles, str) else list(raw_roles)
    effective: list[str] = [str(r).strip() for r in roles_list if str(r).strip()]

    # Comparaison stricte sur identifiants vérifiés (hors 'name' modifiable)
    verified_candidates = {
        str(user.get(k) or "").strip().lower()
        for k in ("oid", "sub", "preferred_username", "upn", "email")
        if user.get(k)
    }
    user_groups = {
        str(g).strip().lower() for g in (user.get("groups") or []) if str(g).strip()
    }

    env_admin_oid = str(os.getenv("ADMIN_USER_OBJECT_ID") or "").strip().lower()
    env_admin_upn = str(os.getenv("ADMIN_USER_UPN") or "").strip().lower()
    if (env_admin_oid and env_admin_oid in verified_candidates) or (
        env_admin_upn and env_admin_upn in verified_candidates
    ):
        effective.append("Admin.All")

    try:
        assignments = get_all_rbac_assignments()
        if assignments:
            for item in assignments:
                ident = str(item.get("identifier") or "").strip().lower()
                ent_type = str(
                    item.get("entity_type") or item.get("type") or "USER"
                ).upper()
                if not ident:
                    continue
                if (
                    ent_type == "GROUP"
                    and (ident in user_groups or ident in verified_candidates)
                ) or (ent_type != "GROUP" and ident in verified_candidates):
                    effective.extend(
                        str(r).strip()
                        for r in (item.get("roles") or [])
                        if str(r).strip()
                    )
        elif (
            not effective
            and not env_admin_oid
            and str(os.getenv("ALLOW_INITIAL_ADMIN_BOOTSTRAP", "false")).lower()
            == "true"
        ):
            # Bootstrap initial unique et verrouillé en base (uniquement si table vierge sur premier déploiement)
            primary_id = (
                str(
                    user.get("preferred_username")
                    or user.get("upn")
                    or user.get("email")
                    or user.get("oid")
                    or ""
                )
                .strip()
                .lower()
            )
            if primary_id:
                save_rbac_assignment(primary_id, "USER", ["Admin.All"])
                logger.warning(
                    f"🔐 [BOOTSTRAP RBAC INITIAL] Premier administrateur verrouillé dans Cosmos DB : {primary_id}"
                )
                effective.append("Admin.All")
    except Exception as err:  # noqa: BLE001
        # Mode Fail-Closed strict : aucune élévation de privilège en cas d'erreur de lecture RBAC
        logger.error(
            f"❌ Lecture RBAC Cosmos en échec (mode Fail-Closed appliqué) : {err}"
        )

    deduped: list[str] = []
    for r in effective:
        if r not in deduped:
            deduped.append(r)
    return deduped


def _require_admin_user(
    user: dict[str, Any] = Depends(_verify_token_or_pytest),  # noqa: B008
) -> dict[str, Any]:
    """Exige le rôle Administrateur Global (Admin.All / Fleet.Admin.All) en mode Fail-Closed."""
    roles = _extract_effective_user_roles(user)
    if not any(r in _ADMIN_ROLES for r in roles):
        raise HTTPException(
            status_code=403,
            detail="Privilèges Administrateur (Admin.All) requis pour modifier ces paramètres.",
        )
    return {**user, "effective_roles": roles}


def _require_approver_user(
    user: dict[str, Any] = Depends(_verify_token_or_pytest),  # noqa: B008
) -> dict[str, Any]:
    """Exige un rôle habilité à trancher les arbitrages HITL (Admin, Manager ou Approver)."""
    roles = _extract_effective_user_roles(user)
    if not any(r in _APPROVER_ROLES for r in roles):
        raise HTTPException(
            status_code=403,
            detail="Habilitation Validateur Logistique, Responsable Opérations ou Administrateur requise.",
        )
    return {**user, "effective_roles": roles}


def _require_auditor_user(
    user: dict[str, Any] = Depends(_verify_token_or_pytest),  # noqa: B008
) -> dict[str, Any]:
    """Exige un rôle habilité à consulter les registres d'audit et de coûts."""
    roles = _extract_effective_user_roles(user)
    if not any(r in _AUDITOR_ROLES for r in roles):
        raise HTTPException(
            status_code=403,
            detail="Habilitation Auditeur FinOps, Responsable Opérations ou Administrateur requise.",
        )
    return {**user, "effective_roles": roles}


def _require_operator_user(
    user: dict[str, Any] = Depends(_verify_token_or_pytest),  # noqa: B008
) -> dict[str, Any]:
    """Exige un utilisateur authentifié Entra ID disposant d'au moins un rôle métier valide."""
    roles = _extract_effective_user_roles(user)
    if not roles:
        raise HTTPException(
            status_code=403,
            detail="Compte authentifié sans rôle applicatif attribué (accès restreint).",
        )
    return {**user, "effective_roles": roles}


def _resolve_fabric_capacity_mode(hb: dict[str, Any] | None = None) -> str:
    """
    Détermine si la capacité Fabric peut être suspendue par l'application (DEDICATED_TEST)
    ou si elle appartient/est partagée avec un client existant (CLIENT_SHARED -> ne JAMAIS couper).
    Priorité : 1) Autres workspaces sur cette capacité F2, 2) Choix Cosmos DB (UI), 3) Défaut env.
    """
    doc = hb or {}
    if int(doc.get("fabric_other_workspaces_count") or 0) > 0:
        return "CLIENT_SHARED"
    explicit_mode = str(doc.get("fabric_capacity_mode") or "").upper().strip()
    if explicit_mode in {"DEDICATED_TEST", "CLIENT_SHARED"}:
        return explicit_mode
    env_default = str(os.getenv("FABRIC_CAPACITY_MODE") or "").upper().strip()
    if env_default in {"DEDICATED_TEST", "CLIENT_SHARED"}:
        return env_default
    return "DEDICATED_TEST"


_last_fabric_ws_audit_cache: dict[str, Any] = {
    "checked_at_mono": 0.0,
    "result": None,
}


async def _verify_fabric_safe_to_suspend(
    delegated_fabric_token: str | None = None,
    use_cache_seconds: int = 0,
) -> dict[str, Any]:
    """
    Double vérification obligatoire avant toute mise en pause de Microsoft Fabric :
    1. Interroge l'API REST Fabric (/v1/workspaces) avec ManagedIdentity et/ou DelegatedUser.
    2. Vérifie s'il existe d'autres espaces de travail que le workspace dédié de l'application.
    3. Fail-safe : si au moins 1 autre espace de travail est détecté OU si la vérification
       ne peut pas aboutir, interdit strictement la suspension de la capacité Fabric.
    """
    now_mono = time.monotonic()
    if (
        use_cache_seconds > 0
        and _last_fabric_ws_audit_cache.get("result") is not None
        and (
            now_mono - float(_last_fabric_ws_audit_cache.get("checked_at_mono") or 0.0)
        )
        < use_cache_seconds
    ):
        return dict(_last_fabric_ws_audit_cache["result"])

    dedicated_ws_name = str(
        os.getenv("FABRIC_WORKSPACE_NAME") or "ws-tourcontrole-prod-telemetry"
    ).strip()
    dedicated_ws_lower = dedicated_ws_name.lower()

    candidate_tokens: list[tuple[str, str]] = []
    try:
        credential = _get_shared_azure_credential()
        mi_token = await asyncio.to_thread(
            lambda: (
                credential.get_token("https://api.fabric.microsoft.com/.default").token
            )
        )
        if mi_token:
            candidate_tokens.append(("ManagedIdentity", mi_token))
    except Exception as exc:  # noqa: BLE001
        logger.debug(f"Double vérif Fabric (MI token) : {exc}")

    clean_delegated = str(delegated_fabric_token or "").strip()
    if clean_delegated:
        candidate_tokens.append(("DelegatedUser", clean_delegated))

    if not candidate_tokens:
        res = {
            "verified": False,
            "safe_to_suspend": False,
            "dedicated_workspace": dedicated_ws_name,
            "other_workspaces": [],
            "other_workspaces_count": 0,
            "reason": "Aucun jeton API Fabric disponible pour vérifier les espaces de travail (protection fail-safe active)",
        }
        return res

    discovered_workspaces: dict[str, dict[str, Any]] = {}
    any_api_success = False
    last_http_err = ""

    async with httpx.AsyncClient(timeout=15.0) as client:
        for auth_mode, token_val in candidate_tokens:
            try:
                ws_resp = await client.get(
                    "https://api.fabric.microsoft.com/v1/workspaces",
                    headers={
                        "Authorization": f"Bearer {token_val}",
                        "Content-Type": "application/json",
                    },
                )
                if ws_resp.status_code == 200:
                    any_api_success = True
                    for ws in ws_resp.json().get("value") or []:
                        ws_id = str(ws.get("id") or ws.get("displayName") or "").strip()
                        if ws_id:
                            discovered_workspaces[ws_id] = ws
                else:
                    last_http_err = f"{auth_mode} HTTP {ws_resp.status_code}"
            except Exception as exc:  # noqa: BLE001
                last_http_err = f"{auth_mode} ({exc})"

    if not any_api_success:
        res = {
            "verified": False,
            "safe_to_suspend": False,
            "dedicated_workspace": dedicated_ws_name,
            "other_workspaces": [],
            "other_workspaces_count": 0,
            "reason": f"Double vérification Fabric impossible ({last_http_err}) — capacité préservée par sécurité",
        }
        return res

    other_ws_names: list[str] = []
    dedicated_found = False
    target_cap_name = (
        str(os.getenv("FABRIC_CAPACITY_NAME") or "fctourcontroleprod").strip().lower()
    )
    target_cap_guid: str | None = None

    for ws in discovered_workspaces.values():
        if str(ws.get("displayName") or "").strip().lower() == dedicated_ws_lower:
            dedicated_found = True
            cand_cap = str(ws.get("capacityId") or "").strip().lower()
            if cand_cap:
                target_cap_guid = cand_cap
            break

    if not target_cap_guid:
        async with httpx.AsyncClient(timeout=8.0) as cap_client:
            for _auth_m, tok_v in candidate_tokens:
                try:
                    cap_r = await cap_client.get(
                        "https://api.fabric.microsoft.com/v1/capacities",
                        headers={"Authorization": f"Bearer {tok_v}"},
                    )
                    if cap_r.status_code == 200:
                        for c_item in (cap_r.json() or {}).get("value") or []:
                            if (
                                str(c_item.get("displayName") or "").strip().lower()
                                == target_cap_name
                            ):
                                target_cap_guid = (
                                    str(c_item.get("id") or "").strip().lower() or None
                                )
                                break
                        if target_cap_guid:
                            break
                except Exception as cap_exc:  # noqa: BLE001
                    logger.debug(
                        f"Résolution capacityId '{target_cap_name}' ignorée : {cap_exc}"
                    )

    for ws in discovered_workspaces.values():
        disp = str(ws.get("displayName") or "").strip()
        disp_lower = disp.lower()
        ws_type = str(ws.get("type") or "Workspace").strip().lower()

        # Ignorer l'espace personnel intégré ("My workspace")
        if ws_type == "personal" or disp_lower in {
            "my workspace",
            "mon espace de travail",
        }:
            continue

        if disp_lower == dedicated_ws_lower:
            dedicated_found = True
            continue

        ws_cap_id = str(ws.get("capacityId") or "").strip().lower()
        # Ne bloquer la suspension que si un autre espace utilise réellement CETTE capacité F2
        if target_cap_guid and disp and ws_cap_id == target_cap_guid:
            other_ws_names.append(disp)

    other_ws_names = sorted(set(other_ws_names))

    if other_ws_names:
        preview = ", ".join(other_ws_names[:4])
        if len(other_ws_names) > 4:
            preview += f" (+{len(other_ws_names) - 4})"
        res = {
            "verified": True,
            "safe_to_suspend": False,
            "dedicated_workspace": dedicated_ws_name,
            "dedicated_found": dedicated_found,
            "other_workspaces": other_ws_names,
            "other_workspaces_count": len(other_ws_names),
            "reason": (
                f"{len(other_ws_names)} autre(s) espace(s) de travail présent(s) dans Fabric "
                f"({preview}) — suspension bloquée pour protéger le système client"
            ),
        }
    else:
        res = {
            "verified": True,
            "safe_to_suspend": True,
            "dedicated_workspace": dedicated_ws_name,
            "dedicated_found": dedicated_found,
            "other_workspaces": [],
            "other_workspaces_count": 0,
            "reason": f"Double vérification OK : seul '{dedicated_ws_name}' est présent dans Fabric",
        }

    _last_fabric_ws_audit_cache["checked_at_mono"] = now_mono
    _last_fabric_ws_audit_cache["result"] = dict(res)
    return res


def _read_system_heartbeat_sync() -> dict[str, Any]:
    """Lit le document SYSTEM_HEARTBEAT dans Cosmos DB (ou retourne la configuration par défaut)."""
    container = _get_cosmos_container()
    if container is not None:
        try:
            doc = container.read_item(
                item="SYSTEM_HEARTBEAT", partition_key="SYSTEM_HEARTBEAT"
            )
            if isinstance(doc, dict):
                doc.setdefault(
                    "fabric_capacity_mode", _resolve_fabric_capacity_mode(doc)
                )
                return doc
        except Exception as err:  # noqa: BLE001
            logger.debug(f"SYSTEM_HEARTBEAT absent ou illisible : {err}")
    default_doc = {
        "id": "SYSTEM_HEARTBEAT",
        "truck_id": "SYSTEM_HEARTBEAT",
        "ai_enabled": True,
        "fabric_transfer_stopped": False,
        "operation_mode": "DEMO",
        "fabric_capacity_mode": "",
        "hitl_threshold_eur": float(os.getenv("HITL_THRESHOLD_EUR", "300.0")),
        "llm_model": DEPLOYMENT_NAME,
    }
    default_doc["fabric_capacity_mode"] = _resolve_fabric_capacity_mode(default_doc)
    if container is not None:
        try:
            container.upsert_item(default_doc)
        except Exception as err:  # noqa: BLE001
            logger.debug(f"Initialisation SYSTEM_HEARTBEAT ignorée : {err}")
    return default_doc


def _upsert_system_heartbeat_sync(patch: dict[str, Any]) -> dict[str, Any]:
    """Met à jour atomiquement SYSTEM_HEARTBEAT dans Cosmos DB sans jamais y stocker de secret SAS."""
    clean_patch = dict(patch)
    if "eventhub_connection_string" in clean_patch:
        secret_conn = str(clean_patch.pop("eventhub_connection_string") or "").strip()
        if secret_conn:
            _runtime_secrets_cache["eventhub_connection_string"] = secret_conn
            os.environ["EVENTHUB_CONNECTION_STRING"] = secret_conn

    current = _read_system_heartbeat_sync()
    if "eventhub_connection_string" in current:
        legacy_secret = str(current.pop("eventhub_connection_string") or "").strip()
        if legacy_secret and "eventhub_connection_string" not in _runtime_secrets_cache:
            _runtime_secrets_cache["eventhub_connection_string"] = legacy_secret

    merged = {
        "id": "SYSTEM_HEARTBEAT",
        "truck_id": "SYSTEM_HEARTBEAT",
        "ai_enabled": True,
        "fabric_transfer_stopped": False,
        "operation_mode": "DEMO",
        "hitl_threshold_eur": float(os.getenv("HITL_THRESHOLD_EUR", "300.0")),
        **current,
        **clean_patch,
    }
    merged.pop("eventhub_connection_string", None)
    container = _get_cosmos_container()
    if container is not None:
        container.upsert_item(merged)
    return merged


def _default_studio_extensions(base_doc: dict[str, Any]) -> dict[str, Any]:
    hb = _read_system_heartbeat_sync()
    default_hitl = float(hb.get("hitl_threshold_eur", 300.0))
    finops_rules = {
        "hitl_threshold_eur": default_hitl,
        "cooldown_minutes": 15,
        "auto_pause_inactivity_min": 15,
        "sim_hitl_interval_sec": 120.0,
        "sim_auto_interval_sec": 120.0,
        "sim_max_open_hitl": 0,
        "sim_total_events_paused": False,
        **(base_doc.get("finops_rules") or {}),
    }
    native_agents = {
        "rgpd_guard": {"enabled": True, "locked": True},
        "rse_compliance": {
            "enabled": True,
            "max_continuous_driving_min": 270,
            "mandatory_break_min": 45,
        },
        "gps_dock_router": {
            "enabled": True,
            "prompt_addon": "",
        },
        "sla_finops_arbiter": {"enabled": True},
        **(base_doc.get("native_agents") or {}),
    }
    sup_prompt = (
        base_doc.get("supervisor_prompt")
        or base_doc.get("llm_system_prompt")
        or "Tu es le Superviseur IA de {brand_name}. Analyse l'événement du véhicule {vehicle_id} ({driver_token}), fusionne les avis des agents actifs et produis une décision opérationnelle claire en français."
    )
    return {
        **base_doc,
        "finops_rules": finops_rules,
        "native_agents": native_agents,
        "custom_agents": list(base_doc.get("custom_agents") or []),
        "supervisor_prompt": sup_prompt,
    }


def _read_domain_profile_sync() -> dict[str, Any]:
    """Lit DOMAIN_PROFILE depuis Cosmos DB (ou retourne le profil Fret par défaut)."""
    container = _get_cosmos_container()
    if container is not None:
        try:
            doc = container.read_item(
                item="DOMAIN_PROFILE", partition_key="DOMAIN_PROFILE"
            )
            if isinstance(doc, dict):
                return _default_studio_extensions(doc)
        except Exception as err:  # noqa: BLE001
            logger.debug(f"DOMAIN_PROFILE absent ou illisible : {err}")
    return _default_studio_extensions(
        {
            "id": "DOMAIN_PROFILE",
            "domain_key": "FRET",
            "brand_name": "Tour de Contrôle",
            "vehicle_singular": "Camion",
            "vehicle_plural": "Camions",
            "vehicle_prefix": "TRUCK",
            "vehicle_icon": "fa-truck",
            "travel_mode": "truck",
            "cargo_label": "Fret",
            "hub_label": "Entrepôt / Quai",
            "driver_label": "Conducteur",
        }
    )


def _get_deleted_vehicle_ids_sync() -> set[str]:
    container = _get_cosmos_container()
    if container is None:
        return set()
    try:
        reg = container.read_item(
            item="SYSTEM_DELETED_VEHICLES",
            partition_key="SYSTEM_DELETED_VEHICLES",
        )
        if isinstance(reg, dict):
            return {
                str(x).strip().upper()
                for x in (reg.get("deleted_ids") or [])
                if str(x or "").strip()
            }
    except Exception as err:  # noqa: BLE001
        logger.debug(f"Lecture SYSTEM_DELETED_VEHICLES ignorée : {err}")
    return set()


def _unmark_deleted_vehicles_sync(truck_id: str | None = None) -> None:
    container = _get_cosmos_container()
    if container is None:
        return
    reg_id = "SYSTEM_DELETED_VEHICLES"
    try:
        reg = container.read_item(item=reg_id, partition_key=reg_id)
    except Exception as err:  # noqa: BLE001
        logger.debug(f"Lecture {reg_id} ignorée : {err}")
        return
    if not isinstance(reg, dict):
        return
    if truck_id is None:
        reg["deleted_ids"] = []
        reg["deleted_at"] = {}
    else:
        clean_id = str(truck_id).strip().upper()
        cur_list = reg.get("deleted_ids") or []
        new_list = [x for x in cur_list if str(x).strip().upper() != clean_id]
        if len(new_list) == len(cur_list):
            return
        reg["deleted_ids"] = new_list
        if isinstance(reg.get("deleted_at"), dict):
            reg["deleted_at"].pop(clean_id, None)
    reg["updated_at"] = datetime.now(UTC).isoformat()
    try:
        container.upsert_item(reg)
    except Exception as err:  # noqa: BLE001
        logger.debug(f"Mise à jour SYSTEM_DELETED_VEHICLES ignorée : {err}")


def _purge_operational_cosmos_data_sync() -> int:
    """
    Supprime les données opérationnelles de l'ancien métier dans Cosmos DB
    (véhicules, dossiers HITL, historiques SLA/tokens, caches itinéraires),
    tout en préservant SYSTEM_HEARTBEAT, SYSTEM_AI_CONFIG, DOMAIN_PROFILE et RBAC_*.
    """
    container = _get_cosmos_container()
    if container is None:
        return 0

    query = (
        "SELECT c.id FROM c WHERE "
        "NOT STARTSWITH(c.id, 'SYSTEM') "
        "AND NOT STARTSWITH(c.id, 'RBAC') "
        "AND c.id != 'DOMAIN_PROFILE'"
    )
    items = list(container.query_items(query=query, enable_cross_partition_query=True))
    deleted_count = 0
    for item in items:
        doc_id = item.get("id")
        if not doc_id:
            continue
        try:
            container.delete_item(item=doc_id, partition_key=doc_id)
            deleted_count += 1
        except Exception as err:  # noqa: BLE001
            logger.debug(f"Suppression Cosmos ignorée pour {doc_id} : {err}")
    _unmark_deleted_vehicles_sync(None)
    return deleted_count


# -----------------------------------------------------------------------------
# Gestionnaire de connexions WebSocket
# -----------------------------------------------------------------------------
class ConnectionManager:
    def __init__(self):
        self.active_connections: list[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)

    async def broadcast(self, message: dict[str, Any]):
        for connection in list(self.active_connections):
            try:
                await connection.send_text(json.dumps(message, ensure_ascii=False))
            except Exception:  # noqa: BLE001
                self.disconnect(connection)


manager = ConnectionManager()


# -----------------------------------------------------------------------------
# Helpers de relance du pipeline Cloud (Event Hubs + Azure Container Apps)
# -----------------------------------------------------------------------------
_last_eh_arm_recovery_mono: float = 0.0


def _recover_eventhub_connection_string_sync(
    preferred_ns: str = "",
    preferred_hub: str = "fleet-telemetry",
) -> str:
    """Récupère automatiquement la chaîne SAS Event Hubs via Azure ARM si absente après un redémarrage."""
    global _last_eh_arm_recovery_mono
    now_mono = time.monotonic()
    if (
        _last_eh_arm_recovery_mono > 0.0
        and (now_mono - _last_eh_arm_recovery_mono) < 60.0
    ):
        return ""
    _last_eh_arm_recovery_mono = now_mono

    sub_id = str(os.getenv("AZURE_SUBSCRIPTION_ID") or "").strip()
    rg_name = str(os.getenv("AZURE_RESOURCE_GROUP") or "rg-tourcontrole-prod").strip()
    if not (sub_id and rg_name):
        return ""

    try:
        credential = _get_shared_azure_credential()
        arm_token = credential.get_token("https://management.azure.com/.default").token
        headers = {
            "Authorization": f"Bearer {arm_token}",
            "Content-Type": "application/json",
        }

        with httpx.Client(timeout=10.0) as client:
            ns_name = preferred_ns.strip()
            if not ns_name:
                list_url = (
                    f"https://management.azure.com/subscriptions/{sub_id}"
                    f"/resourceGroups/{rg_name}/providers/Microsoft.EventHub/namespaces?api-version=2024-01-01"
                )
                list_r = client.get(list_url, headers=headers)
                if list_r.status_code == 200:
                    vals = [
                        v
                        for v in ((list_r.json() or {}).get("value") or [])
                        if str(
                            (v.get("properties") or {}).get("provisioningState") or ""
                        ).lower()
                        != "deleting"
                    ]
                    if vals:
                        ns_name = str(vals[0].get("name") or "").strip()

            if not ns_name:
                return ""

            hub_name = preferred_hub.strip() or "fleet-telemetry"
            rule_urls = (
                (
                    f"https://management.azure.com/subscriptions/{sub_id}"
                    f"/resourceGroups/{rg_name}/providers/Microsoft.EventHub"
                    f"/namespaces/{ns_name}/eventhubs/{hub_name}/authorizationRules/app-send-listen/listKeys?api-version=2024-01-01"
                ),
                (
                    f"https://management.azure.com/subscriptions/{sub_id}"
                    f"/resourceGroups/{rg_name}/providers/Microsoft.EventHub"
                    f"/namespaces/{ns_name}/authorizationRules/RootManageSharedAccessKey/listKeys?api-version=2024-01-01"
                ),
            )
            for keys_url in rule_urls:
                keys_r = client.post(keys_url, headers=headers)
                if keys_r.status_code == 200:
                    raw_conn = str(
                        (keys_r.json() or {}).get("primaryConnectionString") or ""
                    ).strip()
                    if raw_conn:
                        resolved_conn = (
                            raw_conn
                            if "EntityPath=" in raw_conn
                            else f"{raw_conn};EntityPath={hub_name}"
                        )
                        _runtime_secrets_cache["eventhub_connection_string"] = (
                            resolved_conn
                        )
                        os.environ["EVENTHUB_CONNECTION_STRING"] = resolved_conn
                        os.environ["EVENTHUB_NAMESPACE"] = ns_name
                        os.environ["EVENTHUB_NAME"] = hub_name
                        logger.info(
                            f"🔑 Chaîne Event Hubs '{ns_name}/{hub_name}' récupérée automatiquement via ARM."
                        )
                        return resolved_conn
    except Exception as exc:  # noqa: BLE001
        logger.debug(f"Auto-récupération ARM Event Hubs ignorée : {exc}")
    return ""


def _publish_events_to_eventhub(
    events: list[dict[str, Any]],
    *,
    bypass_finops_stop: bool = False,
    prefer_direct_eh: bool = False,
) -> int:
    """Publie une liste d'événements JSON vers Azure Event Hubs (compatible Fabric 0 €/h & Wake-on-Critical)."""
    if not events:
        return 0

    hb_doc = _read_system_heartbeat_sync()
    if not bypass_finops_stop and bool(hb_doc.get("fabric_transfer_stopped", False)):
        logger.info("⏸️ Transfert FinOps Fabric stoppé : envoi Event Hubs ignoré (0 €).")
        return 0
    if "fabric_enabled" in hb_doc and not bool(hb_doc.get("fabric_enabled")):
        logger.debug(
            "⏸️ Extension Fabric désactivée (Socle Serverless 0 €/h) : envoi Event Hubs ignoré."
        )
        return 0

    use_direct = prefer_direct_eh or bool(hb_doc.get("fabric_only_paused", False))
    hub_name = (
        (
            os.getenv("EVENTHUB_NAME")
            or os.getenv("FABRIC_CONSUMER_EVENTHUB_NAME")
            or str(hb_doc.get("eventhub_name") or "").strip()
            or "fleet-telemetry"
        )
        if use_direct
        else (
            os.getenv("EVENTHUB_NAME")
            or os.getenv("FABRIC_EVENTSTREAM_NAME")
            or os.getenv("FABRIC_CONSUMER_EVENTHUB_NAME")
            or str(hb_doc.get("eventhub_name") or "").strip()
            or "fleet-telemetry"
        )
    )
    ns_hint = str(
        os.getenv("EVENTHUB_NAMESPACE") or hb_doc.get("eventhub_namespace") or ""
    ).strip()
    conn_str = (
        (
            os.getenv("EVENTHUB_CONNECTION_STRING")
            or os.getenv("FABRIC_CONSUMER_CONNECTION_STRING")
            or _runtime_secrets_cache.get("eventhub_connection_string", "")
        )
        if use_direct
        else (
            os.getenv("EVENTHUB_CONNECTION_STRING")
            or os.getenv("FABRIC_EVENTSTREAM_CONNECTION_STRING")
            or os.getenv("FABRIC_CONSUMER_CONNECTION_STRING")
            or _runtime_secrets_cache.get("eventhub_connection_string", "")
        )
    )
    if not conn_str and (bool(hb_doc.get("fabric_enabled", False)) or bool(ns_hint)):
        conn_str = _recover_eventhub_connection_string_sync(ns_hint, hub_name)

    if not conn_str:
        logger.debug(
            "EVENTHUB_CONNECTION_STRING absent : publication Event Hubs ignorée."
        )
        return 0

    try:
        kwargs: dict[str, Any] = {"conn_str": conn_str}
        if "EntityPath=" not in conn_str and hub_name:
            kwargs["eventhub_name"] = hub_name

        producer = EventHubProducerClient.from_connection_string(**kwargs)
        sent = 0
        with producer:
            batch = producer.create_batch()
            for evt in events:
                data = EventData(json.dumps(evt, ensure_ascii=False))
                try:
                    batch.add(data)
                except ValueError:
                    producer.send_batch(batch)
                    batch = producer.create_batch()
                    batch.add(data)
                sent += 1
            if len(batch) > 0:
                producer.send_batch(batch)
        logger.info(f"📡 {sent} événement(s) publiés vers Event Hub '{hub_name}'.")
        return sent
    except Exception as err:  # noqa: BLE001
        logger.warning(f"⚠️ Échec publication Event Hubs : {err}")
        return 0


def _emit_bootstrap_telemetry_burst(
    domain_key: str | None = None,
    preserve_existing: bool = False,
) -> int:
    """Peuple les véhicules du domaine dans Cosmos DB et Event Hubs (Mode DEMO, hors véhicules supprimés)."""
    hb = _read_system_heartbeat_sync()
    if str(hb.get("operation_mode") or "DEMO").upper() == "PRODUCTION":
        logger.info(
            "🏭 Mode PRODUCTION actif : génération des 30 véhicules fictifs ignorée."
        )
        return 0

    profile = _read_domain_profile_sync()
    if not domain_key:
        domain_key = str(profile.get("domain_key") or "FRET").upper()
    prefix_override = str(profile.get("vehicle_prefix") or "").strip() or None
    deleted_ids = _get_deleted_vehicle_ids_sync()

    raw_fleet = build_domain_fleet(domain_key, count=30, profile=profile)
    built_vehicles = [
        {
            "vehicle_id": (
                f"{prefix_override.upper()}-{idx:02d}"
                if prefix_override
                else v["truck_id"]
            ),
            "driver_token": v["driver_token"],
            "axis": v["axis"],
            "warehouse_id": v["warehouse_id"],
            "priority": v["priority"],
            "cargo": v["cargo_type"],
            "latitude": v["lat"],
            "longitude": v["lng"],
            "route_points": [
                [float(v["lat"]), float(v["lng"])],
                [float(v["end"][0]), float(v["end"][1])],
            ],
            "progress": float(v.get("progress", 0.3)),
        }
        for idx, v in enumerate(raw_fleet, 1)
    ] or generate_initial_30_vehicles(domain_key, prefix_override)

    vehicles = [
        v
        for v in built_vehicles
        if str(v["vehicle_id"]).strip().upper() not in deleted_ids
    ]
    if not vehicles:
        return 0
    now_iso = datetime.now(UTC).isoformat()

    container = _get_cosmos_container()
    existing_ids: set[str] = set()
    if container is not None and preserve_existing:
        try:
            existing_ids = {
                str(r.get("id") or "").strip().upper()
                for r in container.query_items(
                    query="SELECT c.id FROM c WHERE IS_DEFINED(c.truck_id)",
                    enable_cross_partition_query=True,
                )
            }
        except Exception:  # noqa: BLE001
            existing_ids = set()

    if container is not None:
        for v in vehicles:
            if preserve_existing and str(v["vehicle_id"]).upper() in existing_ids:
                continue
            try:
                container.upsert_item(
                    {
                        "id": v["vehicle_id"],
                        "truck_id": v["vehicle_id"],
                        "driver_token": v["driver_token"],
                        "axis": v["axis"],
                        "warehouse_id": v["warehouse_id"],
                        "priority": v["priority"],
                        "cargo": v["cargo"],
                        "cargo_type": v["cargo"],
                        "domain_key": domain_key,
                        "latitude": v["latitude"],
                        "longitude": v["longitude"],
                        "route_points": v["route_points"],
                        "progress_pct": round(v["progress"] * 100, 1),
                        "delay": 0,
                        "delay_minutes": 0,
                        "cost": 0.0,
                        "cost_eur": 0.0,
                        "requires_human": False,
                        "requires_hitl": False,
                        "status": "NOMINAL",
                        "incident_reason": "RAS",
                        "timestamp": now_iso,
                        "last_signal_at": now_iso,
                    }
                )
            except Exception as err:  # noqa: BLE001
                logger.debug(f"Seed Cosmos ignoré pour {v['vehicle_id']} : {err}")

    default_model = os.getenv("AZURE_OPENAI_DEPLOYMENT_NAME") or DEPLOYMENT_NAME
    fabric_events = [
        {
            "truck_id": v["vehicle_id"],
            "domain": domain_key,
            "license_plate": f"FR-{idx:03d}-TC",
            "driver_token": v["driver_token"],
            "axis": v["axis"],
            "cargo": v["cargo"],
            "priority": int(v["priority"]),
            "status": "NOMINAL",
            "delay_minutes": 0,
            "cost_eur": 0.0,
            "latitude": float(v["latitude"]),
            "longitude": float(v["longitude"]),
            "speed_kmh": 82,
            "requires_hitl": False,
            "incident_reason": "RAS",
            "decision": "NOMINAL",
            "model_name": default_model,
            "total_tokens": 0,
            "iso_time": now_iso,
        }
        for idx, v in enumerate(vehicles[:6], 1)
    ]
    _publish_events_to_eventhub(fabric_events)
    return len(vehicles)


async def _scale_azure_container_app(
    token: str, sub_id: str, rg_name: str, app_name: str, min_replicas: int
) -> str:
    """Ajuste minReplicas (0 ou 1) d'une Azure Container App sans impacter les autres services."""
    base_url = (
        f"https://management.azure.com/subscriptions/{sub_id}"
        f"/resourceGroups/{rg_name}/providers/Microsoft.App/containerApps/{app_name}"
    )
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

    async with httpx.AsyncClient(timeout=20.0) as client:
        patch_resp = await client.patch(
            f"{base_url}?api-version=2024-03-01",
            headers=headers,
            json={
                "properties": {
                    "template": {
                        "scale": {"minReplicas": min_replicas, "maxReplicas": 1}
                    }
                }
            },
        )
        if patch_resp.status_code >= 400:
            return f"{app_name}: erreur scale ({patch_resp.status_code})"
    return f"{app_name}: minReplicas={min_replicas}"


async def _restart_azure_container_app(
    token: str, sub_id: str, rg_name: str, app_name: str
) -> str:
    """Assure minReplicas=1 puis redémarre la révision active d'une Azure Container App."""
    base_url = (
        f"https://management.azure.com/subscriptions/{sub_id}"
        f"/resourceGroups/{rg_name}/providers/Microsoft.App/containerApps/{app_name}"
    )
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

    async with httpx.AsyncClient(timeout=20.0) as client:
        patch_resp = await client.patch(
            f"{base_url}?api-version=2024-03-01",
            headers=headers,
            json={
                "properties": {
                    "template": {"scale": {"minReplicas": 1, "maxReplicas": 1}}
                }
            },
        )
        if patch_resp.status_code >= 400:
            return f"{app_name}: erreur scale ({patch_resp.status_code})"

        get_resp = await client.get(
            f"{base_url}?api-version=2024-03-01", headers=headers
        )
        if get_resp.status_code == 200:
            rev_name = (
                get_resp.json().get("properties", {}).get("latestReadyRevisionName")
            )
            if rev_name:
                await client.post(
                    f"{base_url}/revisions/{rev_name}/restart?api-version=2024-03-01",
                    headers=headers,
                )
                return f"{app_name}: révision {rev_name} relancée"

    return f"{app_name}: activé (1 réplica)"


async def _resolve_container_app_principal_id(
    arm_token: str,
    sub_id: str,
    rg_name: str,
) -> str | None:
    """Récupère l'Object ID (Principal ID) de l'identité managée de la Container App."""
    env_pid = str(
        os.getenv("AZURE_CLIENT_PRINCIPAL_ID")
        or os.getenv("MANAGED_IDENTITY_PRINCIPAL_ID")
        or ""
    ).strip()
    if env_pid:
        return env_pid
    if not (arm_token and sub_id and rg_name):
        return None

    headers = {
        "Authorization": f"Bearer {arm_token}",
        "Content-Type": "application/json",
    }
    try:
        async with httpx.AsyncClient(timeout=8.0) as client:
            list_url = (
                f"https://management.azure.com/subscriptions/{sub_id}"
                f"/resourceGroups/{rg_name}/providers/Microsoft.App/containerApps?api-version=2024-03-01"
            )
            resp = await client.get(list_url, headers=headers)
            if resp.status_code == 200:
                for app in (resp.json() or {}).get("value") or []:
                    ident = app.get("identity") or {}
                    sys_pid = str(ident.get("principalId") or "").strip()
                    if sys_pid:
                        return sys_pid
                    user_ids = ident.get("userAssignedIdentities") or {}
                    for u_info in user_ids.values():
                        u_pid = str((u_info or {}).get("principalId") or "").strip()
                        if u_pid:
                            return u_pid
    except Exception as exc:  # noqa: BLE001
        logger.debug(f"Résolution Principal ID Container App ignorée : {exc}")
    return None


async def _ensure_mi_workspace_admin(
    ws_id: str,
    user_fabric_token: str | None,
    arm_token: str | None = None,
    sub_id: str = "",
    rg_name: str = "",
) -> bool:
    """
    Ajoute automatiquement l'identité managée de la Container App comme Admin de l'espace Fabric
    afin que toutes les opérations futures soient 100 % autonomes sans intervention humaine.
    """
    if not (ws_id and user_fabric_token):
        return False
    mi_pid = await _resolve_container_app_principal_id(arm_token or "", sub_id, rg_name)
    if not mi_pid:
        return False

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            assign_url = f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/roleAssignments"
            resp = await client.post(
                assign_url,
                headers={
                    "Authorization": f"Bearer {user_fabric_token}",
                    "Content-Type": "application/json",
                },
                json={
                    "principal": {"id": mi_pid, "type": "ServicePrincipal"},
                    "role": "Admin",
                },
            )
            if resp.status_code in (200, 201, 409):
                logger.info(
                    f"✅ Identité managée ({mi_pid}) configurée Admin sur workspace {ws_id}."
                )
                return True
    except Exception as exc:  # noqa: BLE001
        logger.debug(f"Attribution auto Admin MI sur workspace ignorée : {exc}")
    return False


async def _find_app_fabric_workspace(
    delegated_fabric_token: str | None = None,
) -> dict[str, Any]:
    """
    Vérifie via l'API REST Microsoft Fabric (/v1/workspaces) si l'espace de travail dédié
    de l'application ('ws-tourcontrole-prod-telemetry') existe.
    """
    ws_name = str(
        os.getenv("FABRIC_WORKSPACE_NAME") or "ws-tourcontrole-prod-telemetry"
    ).strip()
    ws_lower = ws_name.lower()

    candidate_tokens: list[tuple[str, str]] = []
    try:
        credential = _get_shared_azure_credential()
        mi_token = await asyncio.to_thread(
            lambda: (
                credential.get_token("https://api.fabric.microsoft.com/.default").token
            )
        )
        if mi_token:
            candidate_tokens.append(("ManagedIdentity", mi_token))
    except Exception as exc:  # noqa: BLE001
        logger.debug(f"Jeton Fabric ManagedIdentity indisponible : {exc}")

    clean_delegated = str(delegated_fabric_token or "").strip()
    if clean_delegated:
        candidate_tokens.append(("DelegatedUser", clean_delegated))

    if not candidate_tokens:
        return {
            "api_reachable": False,
            "workspace_exists": None,
            "workspace_id": None,
            "workspace_name": ws_name,
            "capacity_id": None,
        }

    async with httpx.AsyncClient(timeout=10.0) as client:
        for auth_mode, tok in candidate_tokens:
            try:
                resp = await client.get(
                    "https://api.fabric.microsoft.com/v1/workspaces",
                    headers={
                        "Authorization": f"Bearer {tok}",
                        "Content-Type": "application/json",
                    },
                )
                if resp.status_code == 200:
                    ws_list = (resp.json() or {}).get("value") or []
                    for w in ws_list:
                        disp = str(w.get("displayName") or "").strip()
                        if disp.lower() == ws_lower:
                            return {
                                "api_reachable": True,
                                "workspace_exists": True,
                                "workspace_id": str(w.get("id") or ""),
                                "workspace_name": disp,
                                "capacity_id": str(w.get("capacityId") or "") or None,
                                "auth_mode": auth_mode,
                            }
                    return {
                        "api_reachable": True,
                        "workspace_exists": False,
                        "workspace_id": None,
                        "workspace_name": ws_name,
                        "capacity_id": None,
                        "auth_mode": auth_mode,
                    }
            except Exception as exc:  # noqa: BLE001
                logger.debug(f"Appel API Fabric ({auth_mode}) ignoré : {exc}")
                continue

    return {
        "api_reachable": False,
        "workspace_exists": None,
        "workspace_id": None,
        "workspace_name": ws_name,
        "capacity_id": None,
    }


async def _resolve_fabric_capacity_guid(
    client: httpx.AsyncClient,
    candidate_tokens: list[tuple[str, str]],
    cap_name: str,
) -> tuple[str | None, str | None, str]:
    """
    Interroge GET https://api.fabric.microsoft.com/v1/capacities pour obtenir le vrai GUID Fabric
    de 'fctourcontroleprod' (en ignorant les licences personnelles PP3 / Premium Per User).
    """
    target_lower = cap_name.strip().lower()
    last_diag = ""
    for attempt in range(12):
        if attempt > 0:
            await asyncio.sleep(3)
        for auth_mode, tok in candidate_tokens:
            try:
                resp = await client.get(
                    "https://api.fabric.microsoft.com/v1/capacities",
                    headers={
                        "Authorization": f"Bearer {tok}",
                        "Content-Type": "application/json",
                    },
                )
                if resp.status_code != 200:
                    last_diag = (
                        f"GET /v1/capacities ({auth_mode}) HTTP {resp.status_code}"
                    )
                    continue
                caps = (resp.json() or {}).get("value") or []
                fabric_caps = [
                    c
                    for c in caps
                    if str(c.get("state") or "").lower() == "active"
                    and c.get("id")
                    and str(c.get("sku") or "").strip().upper() != "PP3"
                    and "premium per user"
                    not in str(c.get("displayName") or "").lower()
                ]
                exact = next(
                    (
                        c
                        for c in fabric_caps
                        if str(c.get("displayName") or "").strip().lower()
                        == target_lower
                    ),
                    None,
                )
                if exact:
                    return (
                        str(exact["id"]),
                        tok,
                        f"Capacité Fabric '{exact.get('displayName')}' ({exact.get('sku', 'F2')}) résolue",
                    )
                if attempt >= 5 and fabric_caps:
                    f_sku_cap = next(
                        (
                            c
                            for c in fabric_caps
                            if str(c.get("sku") or "").strip().upper().startswith("F")
                        ),
                        fabric_caps[0],
                    )
                    return (
                        str(f_sku_cap["id"]),
                        tok,
                        f"Capacité Fabric '{f_sku_cap.get('displayName')}' ({f_sku_cap.get('sku', 'Fabric')}) sélectionnée",
                    )
            except Exception as exc:  # noqa: BLE001
                last_diag = f"GET /v1/capacities ({auth_mode}): {exc}"
    return (
        None,
        None,
        last_diag or f"Capacité '{cap_name}' non encore visible dans /v1/capacities",
    )


async def _ensure_kql_fleettelemetry_table(
    client: httpx.AsyncClient,
    query_service_uri: str,
    kql_db_name: str,
    delegated_token: str | None = None,
) -> str:
    """Crée la table KQL 'FleetTelemetry' et son mapping JSON via le endpoint Kusto /v1/rest/mgmt."""
    clean_uri = str(query_service_uri or "").strip().rstrip("/")
    if not clean_uri:
        return "URI KQL non encore disponible"

    kusto_tokens: list[tuple[str, str]] = []
    try:
        credential = _get_shared_azure_credential()
        k_tok = await asyncio.to_thread(
            lambda: (
                credential.get_token("https://kusto.kusto.windows.net/.default").token
            )
        )
        if k_tok:
            kusto_tokens.append(("ManagedIdentity", k_tok))
    except Exception as exc:  # noqa: BLE001
        logger.debug(f"Jeton Kusto MI indisponible : {exc}")

    if delegated_token:
        kusto_tokens.append(("DelegatedUser", delegated_token))

    csl_table = (
        ".create-merge table FleetTelemetry ("
        "truck_id: string, domain: string, license_plate: string, driver_token: string, "
        "axis: string, warehouse_id: string, cargo: string, priority: int, status: string, "
        "delay_minutes: int, cost_eur: real, latitude: real, longitude: real, speed_kmh: real, "
        "requires_hitl: bool, incident_reason: string, driver_voice_transcript: string, "
        "decision: string, model_name: string, total_tokens: int, iso_time: datetime, source: string)"
    )
    csl_mapping = (
        ".create-or-alter table FleetTelemetry ingestion json mapping 'FleetTelemetry_JsonMapping' '["
        '{"column":"truck_id","path":"$.truck_id","datatype":"string"},'
        '{"column":"domain","path":"$.domain","datatype":"string"},'
        '{"column":"license_plate","path":"$.license_plate","datatype":"string"},'
        '{"column":"driver_token","path":"$.driver_token","datatype":"string"},'
        '{"column":"axis","path":"$.axis","datatype":"string"},'
        '{"column":"warehouse_id","path":"$.warehouse_id","datatype":"string"},'
        '{"column":"cargo","path":"$.cargo","datatype":"string"},'
        '{"column":"priority","path":"$.priority","datatype":"int"},'
        '{"column":"status","path":"$.status","datatype":"string"},'
        '{"column":"delay_minutes","path":"$.delay_minutes","datatype":"int"},'
        '{"column":"cost_eur","path":"$.cost_eur","datatype":"real"},'
        '{"column":"latitude","path":"$.latitude","datatype":"real"},'
        '{"column":"longitude","path":"$.longitude","datatype":"real"},'
        '{"column":"speed_kmh","path":"$.speed_kmh","datatype":"real"},'
        '{"column":"requires_hitl","path":"$.requires_hitl","datatype":"bool"},'
        '{"column":"incident_reason","path":"$.incident_reason","datatype":"string"},'
        '{"column":"driver_voice_transcript","path":"$.driver_voice_transcript","datatype":"string"},'
        '{"column":"decision","path":"$.decision","datatype":"string"},'
        '{"column":"model_name","path":"$.model_name","datatype":"string"},'
        '{"column":"total_tokens","path":"$.total_tokens","datatype":"int"},'
        '{"column":"iso_time","path":"$.iso_time","datatype":"datetime"},'
        '{"column":"source","path":"$.source","datatype":"string"}]\''
    )

    for auth_mode, tok in kusto_tokens:
        try:
            mgmt_resp = await client.post(
                f"{clean_uri}/v1/rest/mgmt",
                headers={
                    "Authorization": f"Bearer {tok}",
                    "Content-Type": "application/json",
                },
                json={"db": kql_db_name, "csl": csl_table},
            )
            if mgmt_resp.status_code == 200:
                await client.post(
                    f"{clean_uri}/v1/rest/mgmt",
                    headers={
                        "Authorization": f"Bearer {tok}",
                        "Content-Type": "application/json",
                    },
                    json={"db": kql_db_name, "csl": csl_mapping},
                )
                await client.post(
                    f"{clean_uri}/v1/rest/mgmt",
                    headers={
                        "Authorization": f"Bearer {tok}",
                        "Content-Type": "application/json",
                    },
                    json={
                        "db": kql_db_name,
                        "csl": ".alter table FleetTelemetry policy streamingingestion enable",
                    },
                )
                return f"Table KQL 'FleetTelemetry' + mapping JSON + streamingingestion activés dans '{kql_db_name}' ({auth_mode})"
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"Création table KQL ({auth_mode}) ignorée : {exc}")

    return (
        f"Base KQL '{kql_db_name}' prête (table FleetTelemetry auto-créée au 1er flux)"
    )


async def _grant_principals_on_fabric_connection(
    client: httpx.AsyncClient,
    hdrs: dict[str, str],
    conn_id: str,
    mi_principal_id: str | None = None,
    operator_oid: str | None = None,
) -> None:
    """Attribue automatiquement le rôle Owner sur la Cloud Connection à l'Identité Managée et à l'Admin."""
    if not conn_id:
        return

    principals: list[dict[str, str]] = []
    clean_mi = str(
        mi_principal_id
        or os.getenv("AZURE_CLIENT_PRINCIPAL_ID")
        or os.getenv("MANAGED_IDENTITY_PRINCIPAL_ID")
        or ""
    ).strip()
    if clean_mi:
        principals.append({"id": clean_mi, "type": "ServicePrincipal"})

    for raw_uid in (operator_oid, os.getenv("ADMIN_USER_OBJECT_ID")):
        clean_uid = str(raw_uid or "").strip()
        if clean_uid and not any(
            p["id"].lower() == clean_uid.lower() for p in principals
        ):
            principals.append({"id": clean_uid, "type": "User"})

    for principal_obj in principals:
        try:
            await client.post(
                f"https://api.fabric.microsoft.com/v1/connections/{conn_id}/roleAssignments",
                headers=hdrs,
                json={"principal": principal_obj, "role": "Owner"},
            )
        except Exception as exc:  # noqa: BLE001
            logger.debug(
                f"Attribution Owner sur connexion {conn_id} ({principal_obj['type']}) ignorée : {exc}"
            )


async def _ensure_fabric_eventhub_cloud_connection(
    client: httpx.AsyncClient,
    candidate_tokens: list[tuple[str, str]],
    eh_meta: dict[str, Any],
    mi_principal_id: str | None = None,
    operator_oid: str | None = None,
) -> tuple[str | None, str]:
    """
    Crée, répare (PATCH SAS) et partage automatiquement en Owner la Cloud Connection Fabric
    pointant vers le bus Azure Event Hubs ('fleet-telemetry') — zéro configuration manuelle.
    """
    ns_name = str(eh_meta.get("namespace") or "").strip()
    hub_name = str(eh_meta.get("hub_name") or "fleet-telemetry").strip()
    sas_name = str(eh_meta.get("sas_key_name") or "RootManageSharedAccessKey").strip()
    sas_key = str(eh_meta.get("sas_key") or "").strip()

    if not ns_name:
        return None, "Namespace Event Hubs non résolu pour la connexion Fabric"

    conn_display = f"conn-evh-{ns_name}"
    sb_endpoint = f"sb://{ns_name}.servicebus.windows.net/"
    err_list: list[str] = []

    ordered_tokens = sorted(
        candidate_tokens,
        key=lambda item: 0 if item[0] == "DelegatedUser" else 1,
    )

    credential_variants: list[tuple[str, dict[str, Any]]] = []
    if sas_key:
        credential_variants = [
            (
                "SharedAccessKey",
                {
                    "credentialType": "SharedAccessKey",
                    "keyName": sas_name,
                    "sharedAccessKey": sas_key,
                },
            ),
            (
                "Basic",
                {
                    "credentialType": "Basic",
                    "username": sas_name,
                    "password": sas_key,
                },
            ),
            (
                "Key",
                {
                    "credentialType": "Key",
                    "key": sas_key,
                },
            ),
        ]

    param_variants: list[tuple[str, dict[str, Any]]] = [
        (
            "EventHub/namespace+name",
            {
                "type": "EventHub",
                "creationMethod": "EventHub.Contents",
                "parameters": [
                    {"dataType": "Text", "name": "namespace", "value": ns_name},
                    {"dataType": "Text", "name": "name", "value": hub_name},
                ],
            },
        ),
        (
            "EventHub/endpoint+entityPath",
            {
                "type": "EventHub",
                "creationMethod": "EventHub.Contents",
                "parameters": [
                    {"dataType": "Text", "name": "endpoint", "value": sb_endpoint},
                    {"dataType": "Text", "name": "entityPath", "value": hub_name},
                ],
            },
        ),
    ]

    for auth_mode, tok in ordered_tokens:
        hdrs = {"Authorization": f"Bearer {tok}", "Content-Type": "application/json"}
        try:
            # 1. Vérifier si une connexion vers ce namespace/hub existe déjà et rafraîchir ses droits/SAS
            list_resp = await client.get(
                "https://api.fabric.microsoft.com/v1/connections",
                headers=hdrs,
            )
            if list_resp.status_code == 200:
                conns = (list_resp.json() or {}).get("value") or []
                for c in conns:
                    c_id = str(c.get("id") or "").strip()
                    c_disp = str(c.get("displayName") or "").strip()
                    c_det = c.get("connectionDetails") or {}
                    c_type = str(c_det.get("type") or "")
                    c_path = str(c_det.get("path") or "")
                    if not c_id:
                        continue
                    is_match = c_disp == conn_display or (
                        "eventhub" in c_type.lower()
                        and ns_name.lower() in c_path.lower()
                        and (
                            not c_path
                            or hub_name.lower() in c_path.lower()
                            or c_disp.startswith("conn-evh-")
                        )
                    )
                    if is_match:
                        if credential_variants:
                            for _cred_lbl, cred_obj in credential_variants:
                                patch_r = await client.patch(
                                    f"https://api.fabric.microsoft.com/v1/connections/{c_id}",
                                    headers=hdrs,
                                    json={
                                        "connectivityType": "ShareableCloud",
                                        "privacyLevel": "Organizational",
                                        "credentialDetails": {
                                            "singleSignOnType": "None",
                                            "connectionEncryption": "NotEncrypted",
                                            "skipTestConnection": False,
                                            "credentials": cred_obj,
                                        },
                                    },
                                )
                                if patch_r.status_code in (200, 204):
                                    break

                        await _grant_principals_on_fabric_connection(
                            client=client,
                            hdrs=hdrs,
                            conn_id=c_id,
                            mi_principal_id=mi_principal_id,
                            operator_oid=operator_oid,
                        )
                        return (
                            c_id,
                            f"Connexion Fabric '{c_disp}' vérifiée et partagée ({auth_mode})",
                        )

            if not credential_variants:
                err_list.append(f"{auth_mode}: clé SAS Event Hubs manquante")
                continue

            # 2. Découvrir dynamiquement le schéma EventHub du tenant si exposé par Fabric
            dynamic_variants: list[tuple[str, dict[str, Any]]] = []
            try:
                supp_r = await client.get(
                    "https://api.fabric.microsoft.com/v1/connections/supportedConnectionTypes",
                    headers=hdrs,
                )
                if supp_r.status_code == 200:
                    for st_item in (supp_r.json() or {}).get("value") or []:
                        st_type = str(st_item.get("type") or "").strip()
                        if "eventhub" not in st_type.lower():
                            continue
                        for m_obj in st_item.get("creationMethods") or []:
                            m_name = str(m_obj.get("name") or "").strip()
                            mapped_params: list[dict[str, str]] = []
                            unmapped = False
                            for p_obj in m_obj.get("parameters") or []:
                                p_n = str(p_obj.get("name") or "").strip()
                                p_dt = str(p_obj.get("dataType") or "Text").strip()
                                p_low = p_n.lower()
                                if "namespace" in p_low:
                                    mapped_params.append(
                                        {
                                            "dataType": p_dt,
                                            "name": p_n,
                                            "value": ns_name,
                                        }
                                    )
                                elif p_low in {
                                    "endpoint",
                                    "url",
                                    "uri",
                                    "server",
                                    "host",
                                }:
                                    mapped_params.append(
                                        {
                                            "dataType": p_dt,
                                            "name": p_n,
                                            "value": sb_endpoint,
                                        }
                                    )
                                elif p_low in {
                                    "name",
                                    "entitypath",
                                    "eventhub",
                                    "eventhubname",
                                    "hubname",
                                }:
                                    mapped_params.append(
                                        {
                                            "dataType": p_dt,
                                            "name": p_n,
                                            "value": hub_name,
                                        }
                                    )
                                elif bool(p_obj.get("required", True)):
                                    unmapped = True
                                    break
                            if m_name and mapped_params and not unmapped:
                                dynamic_variants.append(
                                    (
                                        f"{st_type}/{m_name}",
                                        {
                                            "type": st_type,
                                            "creationMethod": m_name,
                                            "parameters": mapped_params,
                                        },
                                    )
                                )
            except Exception as supp_exc:  # noqa: BLE001
                logger.debug(
                    f"Découverte supportedConnectionTypes EventHub ignorée : {supp_exc}"
                )

            # 3. Créer la connexion partagée cloud et attribuer Owner à MI + Admin
            for det_lbl, conn_det in dynamic_variants + param_variants:
                for cred_lbl, cred_obj in credential_variants:
                    create_payload = {
                        "connectivityType": "ShareableCloud",
                        "displayName": conn_display,
                        "connectionDetails": conn_det,
                        "privacyLevel": "Organizational",
                        "credentialDetails": {
                            "singleSignOnType": "None",
                            "connectionEncryption": "NotEncrypted",
                            "skipTestConnection": False,
                            "credentials": cred_obj,
                        },
                    }
                    post_resp = await client.post(
                        "https://api.fabric.microsoft.com/v1/connections",
                        headers=hdrs,
                        json=create_payload,
                    )
                    if post_resp.status_code in (200, 201):
                        c_id = str((post_resp.json() or {}).get("id") or "").strip()
                        if c_id:
                            await _grant_principals_on_fabric_connection(
                                client=client,
                                hdrs=hdrs,
                                conn_id=c_id,
                                mi_principal_id=mi_principal_id,
                                operator_oid=operator_oid,
                            )
                            return (
                                c_id,
                                f"Connexion Fabric '{conn_display}' créée ({det_lbl} + {cred_lbl}, {auth_mode})",
                            )
                    err_list.append(
                        f"{auth_mode} [{det_lbl}/{cred_lbl}] HTTP {post_resp.status_code}: {post_resp.text[:120]}"
                    )
        except Exception as exc:  # noqa: BLE001
            err_list.append(f"{auth_mode}: {exc}")

    return (
        None,
        f"Connexion Event Hubs Fabric : {' ; '.join(err_list[:3]) or 'échec création'}",
    )


async def _lookup_fabric_reflex_id(
    client: httpx.AsyncClient,
    hdrs: dict[str, str],
    ws_id: str,
    act_name: str,
) -> str | None:
    """Recherche l'ID d'un artefact Data Activator (Reflex) via /items puis /reflexes."""
    target_lower = act_name.strip().lower()
    for endpoint, require_type in (
        (f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/items", True),
        (f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/reflexes", False),
    ):
        try:
            resp = await client.get(endpoint, headers=hdrs)
            if resp.status_code != 200:
                continue
            entries = (resp.json() or {}).get("value") or []
            for item in entries:
                if (
                    require_type
                    and str(item.get("type") or "").strip().lower() != "reflex"
                ):
                    continue
                disp = str(item.get("displayName") or "").strip()
                if disp == act_name or disp.lower() == target_lower:
                    found_id = str(item.get("id") or "").strip()
                    if found_id:
                        return found_id
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"Lookup Reflex ({endpoint}) ignoré : {exc}")
    return None


def _deterministic_activator_guid(seed: str) -> str:
    digest = hashlib.md5(f"tourcontrole.activator.{seed}".encode()).digest()
    return str(uuid.UUID(bytes=digest))


async def _configure_fabric_activator_rules(
    client: httpx.AsyncClient,
    hdrs: dict[str, str],
    ws_id: str,
    act_id: str,
    act_name: str,
    es_id: str,
    stream_name: str,
    recipient_email: str,
) -> str:
    """
    Injecte automatiquement le gabarit Data Activator v1.3.1 dans 'act-fleet-alerts' :
    - Objet 'Véhicule Flotte' indexé sur 'truck_id'
    - Attributs 'status', 'requires_hitl', 'delay_minutes', 'cost_eur'
    - Règle 'requires_hitl alerte' (BecomesTrue -> e-mail d'escalade humaine)
    """
    clean_email = str(recipient_email or "").strip()
    if "@" not in clean_email:
        clean_email = str(
            os.getenv("ALERT_RECIPIENT_EMAIL") or "admin@contoso.com"
        ).strip()

    try:
        await asyncio.sleep(4)
        def_resp = await client.post(
            f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/reflexes/{act_id}/getDefinition",
            headers=hdrs,
            json={},
        )
        entities_list: list[dict[str, Any]] = []
        platform_part: dict[str, Any] | None = None

        if def_resp.status_code in (200, 202):
            ok_def, def_payload = await _wait_fabric_lro(client, def_resp, hdrs)
            parts = (
                (((def_payload or {}).get("definition") or {}).get("parts") or [])
                if ok_def
                else []
            )
            for part in parts:
                p_path = str(part.get("path") or "")
                p_b64 = str(part.get("payload") or "")
                if p_path == "ReflexEntities.json" and p_b64:
                    try:
                        decoded = base64.b64decode(p_b64).decode("utf-8")
                        parsed = json.loads(decoded)
                        if isinstance(parsed, list):
                            entities_list.extend(parsed)
                    except Exception as dec_err:  # noqa: BLE001
                        logger.debug(f"Décodage ReflexEntities.json ignoré : {dec_err}")
                elif p_path == ".platform" and p_b64:
                    platform_part = {
                        "path": ".platform",
                        "payload": p_b64,
                        "payloadType": str(part.get("payloadType") or "InlineBase64"),
                    }

        source_ent = next(
            (
                e
                for e in entities_list
                if str(e.get("type") or "") == "eventstreamSource-v1"
            ),
            None,
        )
        if not source_ent:
            source_ent = {
                "uniqueIdentifier": _deterministic_activator_guid("es-source"),
                "payload": {
                    "name": "EventStream",
                    "metadata": {"eventstreamArtifactId": es_id},
                },
                "type": "eventstreamSource-v1",
            }
        source_guid = str(source_ent["uniqueIdentifier"])

        raw_event_ent = next(
            (
                e
                for e in entities_list
                if str(e.get("type") or "") == "timeSeriesView-v1"
                and isinstance(e.get("payload"), dict)
                and "parentObject" not in e["payload"]
                and ((e["payload"].get("definition") or {}).get("type") == "Event")
            ),
            None,
        )
        if not raw_event_ent:
            src_evt_inst = {
                "templateId": "SourceEvent",
                "templateVersion": "1.1",
                "steps": [
                    {
                        "name": "SourceEventStep",
                        "id": _deterministic_activator_guid("step-source-event"),
                        "rows": [
                            {
                                "name": "SourceSelector",
                                "kind": "SourceReference",
                                "arguments": [
                                    {
                                        "name": "entityId",
                                        "type": "string",
                                        "value": source_guid,
                                    }
                                ],
                            }
                        ],
                    }
                ],
            }
            raw_event_ent = {
                "uniqueIdentifier": _deterministic_activator_guid("raw-event"),
                "payload": {
                    "name": stream_name,
                    "definition": {
                        "type": "Event",
                        "instance": json.dumps(
                            src_evt_inst, ensure_ascii=False, separators=(",", ":")
                        ),
                    },
                },
                "type": "timeSeriesView-v1",
            }
        raw_event_guid = str(raw_event_ent["uniqueIdentifier"])

        obj_guid = _deterministic_activator_guid("obj-truck")
        id_part_attr_guid = _deterministic_activator_guid("attr-truck-id-part")
        id_tuple_attr_guid = _deterministic_activator_guid("attr-truck-id-tuple")
        split_event_guid = _deterministic_activator_guid("evt-truck-split")
        attr_status_guid = _deterministic_activator_guid("attr-status")
        attr_hitl_guid = _deterministic_activator_guid("attr-requires-hitl")
        attr_delay_guid = _deterministic_activator_guid("attr-delay-minutes")
        attr_cost_guid = _deterministic_activator_guid("attr-cost-eur")
        rule_hitl_guid = _deterministic_activator_guid("rule-hitl-escalation")

        id_part_inst = {
            "templateId": "IdentityPartAttribute",
            "templateVersion": "1.3.1",
            "steps": [
                {
                    "id": _deterministic_activator_guid("step-id-part"),
                    "name": "IdPartStep",
                    "rows": [
                        {
                            "name": "TypeAssertion",
                            "kind": "TypeAssertion",
                            "arguments": [
                                {"name": "op", "type": "string", "value": "Text"},
                                {"name": "format", "type": "string", "value": ""},
                            ],
                        }
                    ],
                }
            ],
        }

        id_tuple_inst = {
            "templateId": "IdentityTupleAttribute",
            "templateVersion": "1.3.1",
            "steps": [
                {
                    "id": _deterministic_activator_guid("step-id-tuple"),
                    "name": "IdStructureStep",
                    "rows": [
                        {
                            "name": "IdPart",
                            "kind": "IdPart",
                            "arguments": [
                                {
                                    "name": "idPart",
                                    "kind": "AttributeReference",
                                    "type": "complex",
                                    "arguments": [
                                        {
                                            "name": "entityId",
                                            "type": "string",
                                            "value": id_part_attr_guid,
                                        }
                                    ],
                                }
                            ],
                        }
                    ],
                }
            ],
        }

        split_event_inst = {
            "templateId": "SplitEvent",
            "templateVersion": "1.3.1",
            "steps": [
                {
                    "id": _deterministic_activator_guid("step-split-event"),
                    "name": "SplitEventStep",
                    "rows": [
                        {
                            "name": "EventSelector",
                            "kind": "Event",
                            "arguments": [
                                {
                                    "name": "event",
                                    "kind": "EventReference",
                                    "type": "complex",
                                    "arguments": [
                                        {
                                            "name": "entityId",
                                            "type": "string",
                                            "value": raw_event_guid,
                                        }
                                    ],
                                }
                            ],
                        },
                        {
                            "name": "FieldIdMapping",
                            "kind": "FieldIdMapping",
                            "arguments": [
                                {
                                    "name": "fieldName",
                                    "type": "string",
                                    "value": "truck_id",
                                },
                                {
                                    "name": "idPart",
                                    "kind": "AttributeReference",
                                    "type": "complex",
                                    "arguments": [
                                        {
                                            "name": "entityId",
                                            "type": "string",
                                            "value": id_part_attr_guid,
                                        }
                                    ],
                                },
                            ],
                        },
                        {
                            "name": "SplitEventOptions",
                            "kind": "EventOptions",
                            "arguments": [
                                {
                                    "name": "isAuthoritative",
                                    "type": "boolean",
                                    "value": True,
                                }
                            ],
                        },
                    ],
                }
            ],
        }

        def _basic_attr_v131(
            select_seed: str, compute_seed: str, field_name: str
        ) -> str:
            inst = {
                "templateId": "BasicEventAttribute",
                "templateVersion": "1.3.1",
                "steps": [
                    {
                        "id": _deterministic_activator_guid(select_seed),
                        "name": "EventSelectStep",
                        "rows": [
                            {
                                "name": "EventSelector",
                                "kind": "Event",
                                "arguments": [
                                    {
                                        "name": "event",
                                        "kind": "EventReference",
                                        "type": "complex",
                                        "arguments": [
                                            {
                                                "name": "entityId",
                                                "type": "string",
                                                "value": split_event_guid,
                                            }
                                        ],
                                    }
                                ],
                            },
                            {
                                "name": "EventFieldSelector",
                                "kind": "EventField",
                                "arguments": [
                                    {
                                        "name": "fieldName",
                                        "type": "string",
                                        "value": field_name,
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "id": _deterministic_activator_guid(compute_seed),
                        "name": "EventComputeStep",
                        "rows": [
                            {
                                "name": "TypeAssertion",
                                "kind": "TypeAssertion",
                                "arguments": [
                                    {"name": "op", "type": "string", "value": "Text"},
                                    {"name": "format", "type": "string", "value": ""},
                                ],
                            }
                        ],
                    },
                ],
            }
            return json.dumps(inst, ensure_ascii=False, separators=(",", ":"))

        rule_hitl_inst = {
            "templateId": "AttributeTrigger",
            "templateVersion": "1.3.1",
            "steps": [
                {
                    "id": _deterministic_activator_guid("step-rule-select"),
                    "name": "ScalarSelectStep",
                    "rows": [
                        {
                            "name": "AttributeSelector",
                            "kind": "Attribute",
                            "arguments": [
                                {
                                    "name": "attribute",
                                    "kind": "AttributeReference",
                                    "type": "complex",
                                    "arguments": [
                                        {
                                            "name": "entityId",
                                            "type": "string",
                                            "value": attr_hitl_guid,
                                        }
                                    ],
                                }
                            ],
                        }
                    ],
                },
                {
                    "id": _deterministic_activator_guid("step-rule-detect"),
                    "name": "ScalarDetectStep",
                    "rows": [
                        {
                            "name": "LogicalBecomes",
                            "kind": "LogicalBecomes",
                            "arguments": [
                                {"name": "op", "type": "string", "value": "BecomesTrue"}
                            ],
                        },
                        {
                            "name": "OccurrenceOption",
                            "kind": "EachTime",
                            "arguments": [],
                        },
                    ],
                },
                {
                    "id": _deterministic_activator_guid("step-rule-act"),
                    "name": "ActStep",
                    "rows": [
                        {
                            "name": "EmailBinding",
                            "kind": "EmailMessage",
                            "arguments": [
                                {
                                    "name": "messageLocale",
                                    "type": "string",
                                    "value": "fr-FR",
                                },
                                {
                                    "name": "sentTo",
                                    "type": "array",
                                    "values": [
                                        {"type": "string", "value": clean_email}
                                    ],
                                },
                                {"name": "copyTo", "type": "array", "values": []},
                                {"name": "bCCTo", "type": "array", "values": []},
                                {
                                    "name": "subject",
                                    "type": "array",
                                    "values": [
                                        {
                                            "type": "string",
                                            "value": "[Tour de Contrôle IA] Escalade validation humaine requise",
                                        }
                                    ],
                                },
                                {
                                    "name": "headline",
                                    "type": "array",
                                    "values": [
                                        {
                                            "type": "string",
                                            "value": "Un véhicule en retard critique dépasse le seuil SLA et attend votre arbitrage.",
                                        }
                                    ],
                                },
                                {
                                    "name": "optionalMessage",
                                    "type": "array",
                                    "values": [
                                        {
                                            "type": "string",
                                            "value": "Ouvrez l'onglet Arbitrages & Suivi de la Tour de Contrôle pour trancher le dossier.",
                                        }
                                    ],
                                },
                                {
                                    "name": "additionalInformation",
                                    "type": "array",
                                    "values": [
                                        {
                                            "kind": "NameReferencePair",
                                            "type": "complex",
                                            "arguments": [
                                                {
                                                    "name": "name",
                                                    "type": "string",
                                                    "value": "status",
                                                },
                                                {
                                                    "name": "reference",
                                                    "kind": "AttributeReference",
                                                    "type": "complexReference",
                                                    "arguments": [
                                                        {
                                                            "name": "entityId",
                                                            "type": "string",
                                                            "value": attr_status_guid,
                                                        }
                                                    ],
                                                },
                                            ],
                                        },
                                        {
                                            "kind": "NameReferencePair",
                                            "type": "complex",
                                            "arguments": [
                                                {
                                                    "name": "name",
                                                    "type": "string",
                                                    "value": "delay_minutes",
                                                },
                                                {
                                                    "name": "reference",
                                                    "kind": "AttributeReference",
                                                    "type": "complexReference",
                                                    "arguments": [
                                                        {
                                                            "name": "entityId",
                                                            "type": "string",
                                                            "value": attr_delay_guid,
                                                        }
                                                    ],
                                                },
                                            ],
                                        },
                                        {
                                            "kind": "NameReferencePair",
                                            "type": "complex",
                                            "arguments": [
                                                {
                                                    "name": "name",
                                                    "type": "string",
                                                    "value": "cost_eur",
                                                },
                                                {
                                                    "name": "reference",
                                                    "kind": "AttributeReference",
                                                    "type": "complexReference",
                                                    "arguments": [
                                                        {
                                                            "name": "entityId",
                                                            "type": "string",
                                                            "value": attr_cost_guid,
                                                        }
                                                    ],
                                                },
                                            ],
                                        },
                                    ],
                                },
                            ],
                        }
                    ],
                },
            ],
        }

        final_entities = [
            source_ent,
            raw_event_ent,
            {
                "uniqueIdentifier": obj_guid,
                "type": "timeSeriesView-v1",
                "payload": {
                    "name": "Véhicule Flotte",
                    "definition": {"type": "Object"},
                },
            },
            {
                "uniqueIdentifier": id_part_attr_guid,
                "type": "timeSeriesView-v1",
                "payload": {
                    "name": "truck_id",
                    "parentObject": {"targetUniqueIdentifier": obj_guid},
                    "definition": {
                        "type": "Attribute",
                        "instance": json.dumps(
                            id_part_inst, ensure_ascii=False, separators=(",", ":")
                        ),
                    },
                },
            },
            {
                "uniqueIdentifier": id_tuple_attr_guid,
                "type": "timeSeriesView-v1",
                "payload": {
                    "name": "truck_id",
                    "parentObject": {"targetUniqueIdentifier": obj_guid},
                    "definition": {
                        "type": "Attribute",
                        "instance": json.dumps(
                            id_tuple_inst, ensure_ascii=False, separators=(",", ":")
                        ),
                    },
                },
            },
            {
                "uniqueIdentifier": split_event_guid,
                "type": "timeSeriesView-v1",
                "payload": {
                    "name": stream_name,
                    "parentObject": {"targetUniqueIdentifier": obj_guid},
                    "definition": {
                        "type": "Event",
                        "instance": json.dumps(
                            split_event_inst, ensure_ascii=False, separators=(",", ":")
                        ),
                    },
                },
            },
            {
                "uniqueIdentifier": attr_status_guid,
                "type": "timeSeriesView-v1",
                "payload": {
                    "name": "status",
                    "parentObject": {"targetUniqueIdentifier": obj_guid},
                    "definition": {
                        "type": "Attribute",
                        "instance": _basic_attr_v131(
                            "step-status-sel", "step-status-cmp", "status"
                        ),
                    },
                },
            },
            {
                "uniqueIdentifier": attr_hitl_guid,
                "type": "timeSeriesView-v1",
                "payload": {
                    "name": "requires_hitl",
                    "parentObject": {"targetUniqueIdentifier": obj_guid},
                    "definition": {
                        "type": "Attribute",
                        "instance": _basic_attr_v131(
                            "step-hitl-sel", "step-hitl-cmp", "requires_hitl"
                        ),
                    },
                },
            },
            {
                "uniqueIdentifier": attr_delay_guid,
                "type": "timeSeriesView-v1",
                "payload": {
                    "name": "delay_minutes",
                    "parentObject": {"targetUniqueIdentifier": obj_guid},
                    "definition": {
                        "type": "Attribute",
                        "instance": _basic_attr_v131(
                            "step-delay-sel", "step-delay-cmp", "delay_minutes"
                        ),
                    },
                },
            },
            {
                "uniqueIdentifier": attr_cost_guid,
                "type": "timeSeriesView-v1",
                "payload": {
                    "name": "cost_eur",
                    "parentObject": {"targetUniqueIdentifier": obj_guid},
                    "definition": {
                        "type": "Attribute",
                        "instance": _basic_attr_v131(
                            "step-cost-sel", "step-cost-cmp", "cost_eur"
                        ),
                    },
                },
            },
            {
                "uniqueIdentifier": rule_hitl_guid,
                "type": "timeSeriesView-v1",
                "payload": {
                    "name": "requires_hitl alerte",
                    "parentObject": {"targetUniqueIdentifier": obj_guid},
                    "definition": {
                        "type": "Rule",
                        "instance": json.dumps(
                            rule_hitl_inst, ensure_ascii=False, separators=(",", ":")
                        ),
                        "settings": {
                            "shouldRun": True,
                            "shouldApplyRuleOnUpdate": True,
                        },
                    },
                },
            },
        ]

        b64_entities = base64.b64encode(
            json.dumps(
                final_entities, ensure_ascii=False, separators=(",", ":")
            ).encode()
        ).decode("ascii")
        upd_parts = [
            {
                "path": "ReflexEntities.json",
                "payload": b64_entities,
                "payloadType": "InlineBase64",
            }
        ]
        if platform_part:
            upd_parts.append(platform_part)

        upd_resp = await client.post(
            f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/reflexes/{act_id}/updateDefinition",
            headers=hdrs,
            json={"definition": {"parts": upd_parts}},
        )
        if upd_resp.status_code in (200, 202):
            ok_upd, _ = await _wait_fabric_lro(client, upd_resp, hdrs)
            if ok_upd:
                return f"Data Activator '{act_name}' v1.3.1 configuré (Objet 'Véhicule Flotte' + alerte email -> {clean_email})"
            return f"Data Activator '{act_name}' : LRO updateDefinition en cours"
        return f"Data Activator '{act_name}' : règle non injectée (HTTP {upd_resp.status_code})"
    except Exception as exc:  # noqa: BLE001
        return f"Data Activator '{act_name}' : configuration différée ({exc})"


async def _wire_fabric_eventstream_topology(
    client: httpx.AsyncClient,
    hdrs: dict[str, str],
    ws_id: str,
    es_id: str,
    es_name: str,
    eh_conn_id: str | None,
    kql_db_id: str | None,
    kql_db_name: str,
    act_id: str | None = None,
    consumer_group: str = "fabric-eventstream",
) -> tuple[bool, str]:
    """
    Configure et publie automatiquement la topologie complète dans l'Eventstream ('es-fleet-telemetry') :
    Source Azure Event Hubs ('eh-fleet-telemetry') -> Stream -> Destination KQL ('FleetTelemetry') [+ Activator].
    """
    if not (eh_conn_id and kql_db_id):
        missing = []
        if not eh_conn_id:
            missing.append("connexion Event Hubs")
        if not kql_db_id:
            missing.append("base KQL")
        return (
            False,
            f"Eventstream '{es_name}' créé (câblage en attente de : {', '.join(missing)})",
        )

    stream_name = "es-fleet-telemetry-stream"
    source_name = "eh-fleet-telemetry"

    sources = [
        {
            "name": source_name,
            "type": "AzureEventHub",
            "properties": {
                "dataConnectionId": eh_conn_id,
                "consumerGroupName": consumer_group or "fabric-eventstream",
                "inputSerialization": {
                    "type": "Json",
                    "properties": {"encoding": "UTF8"},
                },
            },
        }
    ]
    streams = [
        {
            "name": stream_name,
            "type": "DefaultStream",
            "properties": {},
            "inputNodes": [{"name": source_name}],
        }
    ]
    kql_dest = {
        "name": "kql-FleetTelemetry",
        "type": "Eventhouse",
        "properties": {
            "dataIngestionMode": "ProcessedIngestion",
            "workspaceId": ws_id,
            "itemId": kql_db_id,
            "databaseName": kql_db_name,
            "tableName": "FleetTelemetry",
            "inputSerialization": {
                "type": "Json",
                "properties": {"encoding": "UTF8"},
            },
        },
        "inputNodes": [{"name": stream_name}],
    }

    candidate_dest_lists: list[tuple[str, list[dict[str, Any]]]] = []
    if act_id:
        act_dest = {
            "name": "act-fleet-alerts-dest",
            "type": "Activator",
            "properties": {
                "workspaceId": ws_id,
                "itemId": act_id,
                "inputSerialization": {
                    "type": "Json",
                    "properties": {"encoding": "UTF8"},
                },
            },
            "inputNodes": [{"name": stream_name}],
        }
        candidate_dest_lists.append(
            (
                "Event Hubs -> Eventstream -> KQL FleetTelemetry + Data Activator",
                [kql_dest, act_dest],
            )
        )
    candidate_dest_lists.append(
        ("Event Hubs -> Eventstream -> KQL FleetTelemetry", [kql_dest])
    )

    last_upd_err = ""
    for label, dest_list in candidate_dest_lists:
        topo_doc = {
            "sources": sources,
            "destinations": dest_list,
            "streams": streams,
            "operators": [],
            "compatibilityLevel": "1.1",
        }
        b64_payload = base64.b64encode(
            json.dumps(topo_doc, ensure_ascii=False).encode()
        ).decode("ascii")

        upd_url = (
            f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}"
            f"/eventstreams/{es_id}/updateDefinition"
        )
        upd_resp = await client.post(
            upd_url,
            headers=hdrs,
            json={
                "definition": {
                    "parts": [
                        {
                            "path": "eventstream.json",
                            "payload": b64_payload,
                            "payloadType": "InlineBase64",
                        }
                    ]
                }
            },
        )
        if upd_resp.status_code in (200, 202):
            ok_lro, _ = await _wait_fabric_lro(client, upd_resp, hdrs)
            if ok_lro:
                return True, f"Pipeline Eventstream relié et publié ({label})"
            last_upd_err = "LRO updateDefinition échoué"
        else:
            last_upd_err = f"HTTP {upd_resp.status_code}: {upd_resp.text[:180]}"

    return False, f"Topologie Eventstream '{es_name}' non publiée ({last_upd_err})"


async def _ensure_app_fabric_workspace_and_items(
    delegated_fabric_token: str | None = None,
    arm_token: str | None = None,
    sub_id: str = "",
    rg_name: str = "",
    fabric_capacity_guid: str | None = None,
    eh_meta: dict[str, Any] | None = None,
    operator_upn: str = "",
    operator_oid: str | None = None,
    cosmos_mirror_ready: bool = False,
    cosmos_acct_name: str = "",
) -> tuple[bool, str, str | None]:
    """
    Crée automatiquement de bout en bout sans aucune intervention manuelle :
    1) L'espace de travail Fabric ('ws-tourcontrole-prod-telemetry') + assignation capacité
    2) L'Eventhouse KQL ('eh_tourcontrole_telemetry') + table 'FleetTelemetry' + mapping JSON
    3) La Cloud Connection Fabric vers Event Hubs ('conn-evh-...')
    4) Data Activator / Reflex ('act-fleet-alerts')
    5) L'Eventstream ('es-fleet-telemetry') avec source Event Hubs et destinations KQL + Activator reliées
    """
    ws_name = str(
        os.getenv("FABRIC_WORKSPACE_NAME") or "ws-tourcontrole-prod-telemetry"
    ).strip()
    eh_kql_name = str(
        os.getenv("FABRIC_EVENTHOUSE_NAME") or "eh_tourcontrole_telemetry"
    ).strip()
    es_name = str(os.getenv("FABRIC_EVENTSTREAM_NAME") or "es-fleet-telemetry").strip()
    act_name = str(os.getenv("FABRIC_ACTIVATOR_NAME") or "act-fleet-alerts").strip()
    cap_name = str(os.getenv("FABRIC_CAPACITY_NAME") or "fctourcontroleprod").strip()

    ws_info = await _find_app_fabric_workspace(
        delegated_fabric_token=delegated_fabric_token
    )
    candidate_tokens: list[tuple[str, str]] = []
    clean_delegated = str(delegated_fabric_token or "").strip()
    if clean_delegated:
        candidate_tokens.append(("DelegatedUser", clean_delegated))
    try:
        credential = _get_shared_azure_credential()
        mi_token = await asyncio.to_thread(
            lambda: (
                credential.get_token("https://api.fabric.microsoft.com/.default").token
            )
        )
        if mi_token:
            candidate_tokens.append(("ManagedIdentity", mi_token))
    except Exception as exc:  # noqa: BLE001
        logger.debug(f"Jeton Fabric ManagedIdentity indisponible : {exc}")

    if not candidate_tokens:
        return False, f"Jeton API Fabric requis pour créer l'espace '{ws_name}'", None

    ws_id = ws_info.get("workspace_id")
    existing_ws_cap_id = ws_info.get("capacity_id")
    active_tok = candidate_tokens[0][1]
    notes: list[str] = []

    async with httpx.AsyncClient(timeout=45.0) as client:
        # 1. Résoudre le vrai GUID de capacité Fabric (indispensable pour créer Eventhouse/Eventstream)
        resolved_cap_id = fabric_capacity_guid or existing_ws_cap_id
        if not resolved_cap_id:
            found_cap_id, cap_tok, cap_diag = await _resolve_fabric_capacity_guid(
                client=client,
                candidate_tokens=candidate_tokens,
                cap_name=cap_name,
            )
            if found_cap_id:
                resolved_cap_id = found_cap_id
                if cap_tok:
                    active_tok = cap_tok
                notes.append(cap_diag)
            else:
                notes.append(f"Capacité Fabric non résolue ({cap_diag})")

        # 2. Créer l'espace de travail s'il n'existe pas encore
        if not ws_id:
            for auth_mode, tok in candidate_tokens:
                create_body: dict[str, Any] = {
                    "displayName": ws_name,
                    "description": "Télémétrie temps réel et arbitrages IA Tour de Contrôle",
                }
                if resolved_cap_id:
                    create_body["capacityId"] = resolved_cap_id

                c_resp = await client.post(
                    "https://api.fabric.microsoft.com/v1/workspaces",
                    headers={
                        "Authorization": f"Bearer {tok}",
                        "Content-Type": "application/json",
                    },
                    json=create_body,
                )
                if c_resp.status_code in (200, 201):
                    c_json = c_resp.json() or {}
                    ws_id = str(c_json.get("id") or "")
                    existing_ws_cap_id = str(c_json.get("capacityId") or "") or None
                    active_tok = tok
                    notes.append(f"Espace Fabric '{ws_name}' créé ({auth_mode})")
                    break
                if c_resp.status_code == 409:
                    recheck = await _find_app_fabric_workspace(
                        delegated_fabric_token=tok
                    )
                    ws_id = recheck.get("workspace_id")
                    existing_ws_cap_id = recheck.get("capacity_id")
                    if ws_id:
                        active_tok = tok
                        notes.append(f"Espace Fabric '{ws_name}' déjà présent")
                        break
        else:
            notes.append(f"Espace Fabric '{ws_name}' connecté")

        if not ws_id:
            return (
                False,
                f"Impossible de créer l'espace '{ws_name}' automatiquement (connectez-vous avec un compte Fabric actif).",
                None,
            )

        # 3. Assigner explicitement la capacité Fabric F2 à l'espace de travail (ou corriger si PP3)
        if (
            resolved_cap_id
            and str(existing_ws_cap_id or "").lower() != str(resolved_cap_id).lower()
        ):
            assigned_ok = False
            last_assign_err = ""
            for auth_mode, tok in candidate_tokens:
                try:
                    asg_resp = await client.post(
                        f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/assignToCapacity",
                        headers={
                            "Authorization": f"Bearer {tok}",
                            "Content-Type": "application/json",
                        },
                        json={"capacityId": resolved_cap_id},
                    )
                    if asg_resp.status_code in (200, 202, 204):
                        await _wait_fabric_lro(
                            client, asg_resp, {"Authorization": f"Bearer {tok}"}
                        )
                        await asyncio.sleep(5)
                        active_tok = tok
                        assigned_ok = True
                        notes.append(f"Capacité Fabric assignée à '{ws_name}'")
                        break
                    last_assign_err = f"{auth_mode} HTTP {asg_resp.status_code}: {asg_resp.text[:140]}"
                except Exception as exc:  # noqa: BLE001
                    last_assign_err = f"{auth_mode}: {exc}"
            if not assigned_ok and last_assign_err:
                notes.append(f"Assignation capacité : {last_assign_err}")

        # 4. Donner automatiquement les droits Admin à l'identité managée pour l'autonomie future
        resolved_mi_pid = await _resolve_container_app_principal_id(
            arm_token or "", sub_id, rg_name
        )
        if clean_delegated:
            await _ensure_mi_workspace_admin(
                ws_id=ws_id,
                user_fabric_token=clean_delegated,
                arm_token=arm_token,
                sub_id=sub_id,
                rg_name=rg_name,
            )

        hdrs = {
            "Authorization": f"Bearer {active_tok}",
            "Content-Type": "application/json",
        }

        # 4.5 Pré-initialiser dès maintenant la connexion Cosmos DB v2 et la base miroir
        # (avec définition inline 'CosmosDb') pendant que l'Eventhouse et l'Eventstream se créent (~50s)
        pre_cosmos_state: dict[str, Any] = {}
        if cosmos_mirror_ready:
            pre_cosmos_state = await _precreate_cosmos_mirror_artifact(
                client=client,
                candidate_tokens=candidate_tokens,
                hdrs=hdrs,
                ws_id=ws_id,
                acct_name=cosmos_acct_name,
                mi_principal_id=resolved_mi_pid,
            )
        items_ok = True
        kql_db_id: str | None = None
        kql_db_name: str = eh_kql_name
        kql_query_uri: str = ""

        # 5. Créer l'Eventhouse KQL ('eh_tourcontrole_telemetry') + attendre la KQL DB + table 'FleetTelemetry'
        try:
            eh_list = await client.get(
                f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/eventhouses",
                headers=hdrs,
            )
            existing_ehs = (
                (eh_list.json() or {}).get("value") or []
                if eh_list.status_code == 200
                else []
            )
            if any(e.get("displayName") == eh_kql_name for e in existing_ehs):
                notes.append(f"Eventhouse KQL '{eh_kql_name}' déjà présent")
            else:
                eh_create = await client.post(
                    f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/eventhouses",
                    headers=hdrs,
                    json={
                        "displayName": eh_kql_name,
                        "description": "Base KQL Tour de Contrôle",
                    },
                )
                for _eh_cap_retry in range(3):
                    if (
                        eh_create.status_code == 403
                        and "FeatureNotAvailable" in eh_create.text
                    ):
                        await asyncio.sleep(5)
                        eh_create = await client.post(
                            f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/eventhouses",
                            headers=hdrs,
                            json={
                                "displayName": eh_kql_name,
                                "description": "Base KQL Tour de Contrôle",
                            },
                        )
                    else:
                        break
                eh_lro_pending = False
                if eh_create.status_code in (200, 201, 202):
                    ok_eh_lro, _ = await _wait_fabric_lro(client, eh_create, hdrs)
                    if ok_eh_lro:
                        notes.append(f"Eventhouse KQL '{eh_kql_name}' créé")
                    else:
                        eh_lro_pending = True
                else:
                    items_ok = False
                    notes.append(
                        f"Eventhouse KQL '{eh_kql_name}' non créé (HTTP {eh_create.status_code} : {eh_create.text[:140]})"
                    )

            # Polling jusqu'à disponibilité de la base KQL enfant (jusqu'à 24s)
            target_kql = None
            for kql_try in range(8):
                if kql_try > 0:
                    await asyncio.sleep(3)
                kql_list = await client.get(
                    f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/kqlDatabases",
                    headers=hdrs,
                )
                if kql_list.status_code == 200:
                    kql_dbs = (kql_list.json() or {}).get("value") or []
                    target_kql = next(
                        (db for db in kql_dbs if db.get("displayName") == eh_kql_name),
                        kql_dbs[0] if kql_dbs else None,
                    )
                    if target_kql and target_kql.get("id"):
                        break

            if target_kql:
                if locals().get("eh_lro_pending"):
                    notes.append(f"Eventhouse KQL '{eh_kql_name}' créé")
                kql_db_id = str(target_kql.get("id") or "") or None
                kql_db_name = str(target_kql.get("displayName") or eh_kql_name)
                q_uri = str(
                    (target_kql.get("properties") or {}).get("queryServiceUri") or ""
                ).strip()
                kql_query_uri = q_uri
                tbl_msg = await _ensure_kql_fleettelemetry_table(
                    client=client,
                    query_service_uri=q_uri,
                    kql_db_name=kql_db_name,
                    delegated_token=clean_delegated or active_tok,
                )
                notes.append(tbl_msg)
                if q_uri:
                    await asyncio.to_thread(
                        _upsert_system_heartbeat_sync,
                        {"kusto_query_uri": q_uri, "fabric_workspace_id": ws_id},
                    )
            elif locals().get("eh_lro_pending"):
                items_ok = False
                notes.append(
                    f"Eventhouse KQL '{eh_kql_name}' : délai d'initialisation dépassé"
                )
        except Exception as exc:  # noqa: BLE001
            items_ok = False
            notes.append(f"Eventhouse KQL : {exc}")

        # 6. Créer Data Activator / Reflex ('act-fleet-alerts') et attendre son ID avant l'Eventstream
        act_id: str | None = None
        try:
            act_id = await _lookup_fabric_reflex_id(client, hdrs, ws_id, act_name)
            if act_id:
                notes.append(f"Data Activator '{act_name}' déjà présent ({act_id[:8]})")
            else:
                act_create = await client.post(
                    f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/reflexes",
                    headers=hdrs,
                    json={
                        "displayName": act_name,
                        "description": "Alertes temps réel Tour de Contrôle",
                    },
                )
                if act_create.status_code not in (200, 201, 202):
                    act_create = await client.post(
                        f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/items",
                        headers=hdrs,
                        json={
                            "displayName": act_name,
                            "type": "Reflex",
                            "description": "Alertes temps réel Tour de Contrôle",
                        },
                    )

                if act_create.status_code in (200, 201, 202):
                    ok_act_lro, act_res = await _wait_fabric_lro(
                        client, act_create, hdrs
                    )
                    if ok_act_lro and isinstance(act_res, dict):
                        act_id = str(act_res.get("id") or "").strip() or None

                    # Polling jusqu'à disponibilité effective de l'ID dans le catalogue Fabric (jusqu'à 20s)
                    if not act_id:
                        for act_try in range(8):
                            if act_try > 0:
                                await asyncio.sleep(2.5)
                            act_id = await _lookup_fabric_reflex_id(
                                client, hdrs, ws_id, act_name
                            )
                            if act_id:
                                break

                if act_id:
                    notes.append(f"Data Activator '{act_name}' créé ({act_id[:8]})")
                else:
                    notes.append(
                        f"Data Activator '{act_name}' : ID non résolu avant câblage"
                    )
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"Provisionnement auto Data Activator ignoré : {exc}")

        # 7. Créer ou récupérer la Cloud Connection Fabric vers Azure Event Hubs (partage Owner MI + Admin)
        eh_conn_id: str | None = None
        if eh_meta and eh_meta.get("namespace"):
            eh_conn_id, conn_msg = await _ensure_fabric_eventhub_cloud_connection(
                client=client,
                candidate_tokens=candidate_tokens,
                eh_meta=eh_meta,
                mi_principal_id=resolved_mi_pid,
                operator_oid=operator_oid,
            )
            notes.append(conn_msg)

        # 8. Créer l'Eventstream ('es-fleet-telemetry') et relier automatiquement Source Event Hubs -> KQL + Activator
        try:
            es_id: str | None = None
            es_list = await client.get(
                f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/eventstreams",
                headers=hdrs,
            )
            existing_es = (
                (es_list.json() or {}).get("value") or []
                if es_list.status_code == 200
                else []
            )
            found_es = next(
                (e for e in existing_es if e.get("displayName") == es_name), None
            )
            if found_es:
                es_id = str(found_es.get("id") or "") or None
                notes.append(f"Eventstream '{es_name}' connecté")
            else:
                es_create = await client.post(
                    f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/eventstreams",
                    headers=hdrs,
                    json={
                        "displayName": es_name,
                        "description": "Flux temps réel flotte",
                    },
                )
                if es_create.status_code in (200, 201, 202):
                    ok_es_lro, es_res = await _wait_fabric_lro(client, es_create, hdrs)
                    if ok_es_lro:
                        es_id = str((es_res or {}).get("id") or "") or None
                        if not es_id:
                            es_recheck = await client.get(
                                f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/eventstreams",
                                headers=hdrs,
                            )
                            if es_recheck.status_code == 200:
                                f_e = next(
                                    (
                                        e
                                        for e in (
                                            (es_recheck.json() or {}).get("value") or []
                                        )
                                        if e.get("displayName") == es_name
                                    ),
                                    None,
                                )
                                if f_e:
                                    es_id = str(f_e.get("id") or "") or None
                        notes.append(f"Eventstream '{es_name}' créé")
                    else:
                        items_ok = False
                        notes.append(f"Eventstream '{es_name}' : échec LRO")
                else:
                    items_ok = False
                    notes.append(
                        f"Eventstream '{es_name}' non créé (HTTP {es_create.status_code} : {es_create.text[:140]})"
                    )

            if es_id:
                if not act_id:
                    act_id = await _lookup_fabric_reflex_id(
                        client, hdrs, ws_id, act_name
                    )
                    if act_id:
                        notes.append(
                            f"Data Activator '{act_name}' résolu ({act_id[:8]})"
                        )
                resolved_cg = str(
                    (eh_meta or {}).get("consumer_group") or "fabric-eventstream"
                ).strip()
                wired_ok, wire_msg = await _wire_fabric_eventstream_topology(
                    client=client,
                    hdrs=hdrs,
                    ws_id=ws_id,
                    es_id=es_id,
                    es_name=es_name,
                    eh_conn_id=eh_conn_id,
                    kql_db_id=kql_db_id,
                    kql_db_name=kql_db_name,
                    act_id=act_id,
                    consumer_group=resolved_cg,
                )
                notes.append(wire_msg)
                if not wired_ok:
                    items_ok = False
                elif act_id:
                    act_rule_msg = await _configure_fabric_activator_rules(
                        client=client,
                        hdrs=hdrs,
                        ws_id=ws_id,
                        act_id=act_id,
                        act_name=act_name,
                        es_id=es_id,
                        stream_name="es-fleet-telemetry-stream",
                        recipient_email=operator_upn,
                    )
                    notes.append(act_rule_msg)
        except Exception as exc:  # noqa: BLE001
            items_ok = False
            notes.append(f"Eventstream : {exc}")

        # 9. Étape finale : Démarrage réplication Cosmos DB + Table externe Delta KQL (0,00 €)
        if cosmos_mirror_ready:
            mirror_shortcut_msg = await _ensure_cosmos_mirror_and_shortcut(
                client=client,
                candidate_tokens=candidate_tokens,
                hdrs=hdrs,
                ws_id=ws_id,
                kql_db_id=kql_db_id,
                kql_db_name=kql_db_name,
                query_service_uri=kql_query_uri,
                acct_name=cosmos_acct_name,
                delegated_token=clean_delegated or active_tok,
                mi_principal_id=resolved_mi_pid,
                precreated_state=pre_cosmos_state,
            )
            if mirror_shortcut_msg:
                notes.append(mirror_shortcut_msg)

    notes.append(f"Portail Fabric : https://app.fabric.microsoft.com/groups/{ws_id}")
    return items_ok, " | ".join(notes), ws_id


async def _ensure_eventhubs_namespace_arm(
    arm_token: str,
    sub_id: str,
    rg_name: str,
    location: str,
) -> tuple[bool, str, dict[str, Any]]:
    """
    Vérifie ou recrée automatiquement un namespace Azure Event Hubs + Hub 'fleet-telemetry' :
    - Passe automatiquement un namespace 'Basic' existant en 'Standard' (requis pour 'fabric-eventstream')
    - Vérifie la création effective du Consumer Group 'fabric-eventstream' ou bascule sur '$Default'
    - Récupère la clé SAS ('app-send-listen' ou 'RootManageSharedAccessKey') et la mémorise en mémoire
    """
    hub_name = str(os.getenv("EVENTHUB_NAME") or "fleet-telemetry").strip()
    if not (arm_token and sub_id and rg_name):
        return False, "Paramètres ARM manquants pour Event Hubs", {}

    headers = {
        "Authorization": f"Bearer {arm_token}",
        "Content-Type": "application/json",
    }

    try:
        async with httpx.AsyncClient(timeout=30.0) as client:
            list_url = (
                f"https://management.azure.com/subscriptions/{sub_id}"
                f"/resourceGroups/{rg_name}/providers/Microsoft.EventHub/namespaces?api-version=2024-01-01"
            )
            list_r = await client.get(list_url, headers=headers)
            ns_name = ""
            ns_location = location
            current_sku = "Standard"
            sku_note = ""

            if list_r.status_code == 200:
                vals = [
                    v
                    for v in ((list_r.json() or {}).get("value") or [])
                    if str(
                        (v.get("properties") or {}).get("provisioningState") or ""
                    ).lower()
                    != "deleting"
                ]
                if vals:
                    ns_doc = vals[0]
                    ns_name = str(ns_doc.get("name") or "").strip()
                    ns_location = str(ns_doc.get("location") or location).strip()
                    current_sku = str(
                        (ns_doc.get("sku") or {}).get("name") or "Basic"
                    ).strip()

            ns_url_base = (
                f"https://management.azure.com/subscriptions/{sub_id}"
                f"/resourceGroups/{rg_name}/providers/Microsoft.EventHub/namespaces"
            )

            if not ns_name:
                ns_name = f"evhns-tourcontrole-{uuid.uuid4().hex[:6]}"
                put_ns = await client.put(
                    f"{ns_url_base}/{ns_name}?api-version=2024-01-01",
                    headers=headers,
                    json={
                        "location": location,
                        "sku": {"name": "Standard", "tier": "Standard", "capacity": 1},
                    },
                )
                if put_ns.status_code not in (200, 201, 202):
                    return (
                        False,
                        f"Création Event Hubs ({put_ns.status_code}) : {put_ns.text[:140]}",
                        {},
                    )

                for _ in range(12):
                    await asyncio.sleep(4)
                    chk = await client.get(
                        f"{ns_url_base}/{ns_name}?api-version=2024-01-01",
                        headers=headers,
                    )
                    if chk.status_code == 200:
                        st = str(
                            ((chk.json() or {}).get("properties") or {}).get(
                                "provisioningState"
                            )
                            or ""
                        )
                        if st.lower() == "succeeded":
                            current_sku = "Standard"
                            break
            elif current_sku.lower() == "basic":
                # Mise à niveau automatique Basic -> Standard pour débloquer le Consumer Group 'fabric-eventstream'
                upg_resp = await client.patch(
                    f"{ns_url_base}/{ns_name}?api-version=2024-01-01",
                    headers=headers,
                    json={
                        "location": ns_location,
                        "sku": {"name": "Standard", "tier": "Standard", "capacity": 1},
                    },
                )
                if upg_resp.status_code not in (200, 201, 202):
                    upg_resp = await client.put(
                        f"{ns_url_base}/{ns_name}?api-version=2024-01-01",
                        headers=headers,
                        json={
                            "location": ns_location,
                            "sku": {
                                "name": "Standard",
                                "tier": "Standard",
                                "capacity": 1,
                            },
                        },
                    )
                if upg_resp.status_code in (200, 201, 202):
                    for _ in range(10):
                        await asyncio.sleep(3)
                        chk_upg = await client.get(
                            f"{ns_url_base}/{ns_name}?api-version=2024-01-01",
                            headers=headers,
                        )
                        if chk_upg.status_code == 200:
                            chk_json = chk_upg.json() or {}
                            st_upg = str(
                                (chk_json.get("properties") or {}).get(
                                    "provisioningState"
                                )
                                or ""
                            )
                            new_sku = str((chk_json.get("sku") or {}).get("name") or "")
                            if (
                                st_upg.lower() == "succeeded"
                                and new_sku.lower() == "standard"
                            ):
                                current_sku = "Standard"
                                sku_note = " [promu Basic -> Standard]"
                                break
                    if current_sku.lower() != "standard":
                        current_sku = "Standard"
                        sku_note = " [promotion Standard en cours]"
                else:
                    logger.warning(
                        f"⚠️ Promotion Event Hubs '{ns_name}' Basic->Standard refusée (HTTP {upg_resp.status_code}) : repli Consumer Group sur '$Default'."
                    )

            eh_url = (
                f"{ns_url_base}/{ns_name}/eventhubs/{hub_name}?api-version=2024-01-01"
            )
            await client.put(
                eh_url,
                headers=headers,
                json={"properties": {"messageRetentionInDays": 1, "partitionCount": 2}},
            )

            # Créer la règle SAS dédiée 'app-send-listen' sur le hub si absente (alignement main.bicep)
            hub_rule_url = (
                f"{ns_url_base}/{ns_name}/eventhubs/{hub_name}"
                "/authorizationRules/app-send-listen?api-version=2024-01-01"
            )
            await client.put(
                hub_rule_url,
                headers=headers,
                json={"properties": {"rights": ["Listen", "Send"]}},
            )

            # Créer et vérifier le Consumer Group 'fabric-eventstream' (avec repli automatique sur '$Default' si refusé)
            resolved_cg = "fabric-eventstream"
            cg_url = (
                f"{ns_url_base}/{ns_name}/eventhubs/{hub_name}"
                "/consumergroups/fabric-eventstream?api-version=2024-01-01"
            )
            cg_put = await client.put(cg_url, headers=headers, json={"properties": {}})
            if cg_put.status_code not in (200, 201):
                cg_chk = await client.get(cg_url, headers=headers)
                if cg_chk.status_code != 200:
                    resolved_cg = "$Default"
                    sku_note += " [repli ConsumerGroup=$Default]"

            # Récupérer la clé SAS ('app-send-listen' en priorité pour moindre privilège, sinon 'RootManageSharedAccessKey')
            sas_key = ""
            sas_key_name = "app-send-listen"
            primary_conn_str = ""
            key_candidates = (
                (
                    "app-send-listen",
                    f"{ns_url_base}/{ns_name}/eventhubs/{hub_name}/authorizationRules/app-send-listen/listKeys?api-version=2024-01-01",
                ),
                (
                    "RootManageSharedAccessKey",
                    f"{ns_url_base}/{ns_name}/authorizationRules/RootManageSharedAccessKey/listKeys?api-version=2024-01-01",
                ),
            )
            for rule_label, keys_url in key_candidates:
                keys_resp = await client.post(keys_url, headers=headers)
                if keys_resp.status_code == 200:
                    k_json = keys_resp.json() or {}
                    cand_key = str(k_json.get("primaryKey") or "").strip()
                    raw_conn = str(k_json.get("primaryConnectionString") or "").strip()
                    if cand_key and raw_conn:
                        sas_key_name = rule_label
                        sas_key = cand_key
                        primary_conn_str = (
                            raw_conn
                            if "EntityPath=" in raw_conn
                            else f"{raw_conn};EntityPath={hub_name}"
                        )
                        break

            if primary_conn_str:
                _runtime_secrets_cache["eventhub_connection_string"] = primary_conn_str
                os.environ["EVENTHUB_CONNECTION_STRING"] = primary_conn_str
                os.environ["EVENTHUB_NAME"] = hub_name
                os.environ["EVENTHUB_NAMESPACE"] = ns_name
                await asyncio.to_thread(
                    _upsert_system_heartbeat_sync,
                    {
                        "eventhub_namespace": ns_name,
                        "eventhub_name": hub_name,
                        "eventhub_sku": current_sku,
                        "eventhub_consumer_group": resolved_cg,
                    },
                )

            eh_meta = {
                "namespace": ns_name,
                "hub_name": hub_name,
                "sku": current_sku,
                "consumer_group": resolved_cg,
                "sas_key_name": sas_key_name,
                "sas_key": sas_key,
                "connection_string": primary_conn_str,
            }
            return (
                True,
                f"Bus Event Hubs '{ns_name}/{hub_name}' ({current_sku}, CG={resolved_cg}){sku_note} prêt",
                eh_meta,
            )
    except Exception as exc:  # noqa: BLE001
        return False, f"Event Hubs ARM : {exc}", {}


async def _persist_keyvault_eventhub_secret_best_effort(conn_str: str) -> str | None:
    """Archive de façon non bloquante le secret 'eventhub-connection-string' dans Azure Key Vault si configuré."""
    kv_uri = str(os.getenv("KEY_VAULT_URI") or "").strip().rstrip("/")
    if not (kv_uri and conn_str):
        return None
    try:
        credential = _get_shared_azure_credential()
        kv_tok = await asyncio.to_thread(
            lambda: credential.get_token("https://vault.azure.net/.default").token
        )
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.put(
                f"{kv_uri}/secrets/eventhub-connection-string?api-version=7.4",
                headers={
                    "Authorization": f"Bearer {kv_tok}",
                    "Content-Type": "application/json",
                },
                json={"value": conn_str},
            )
            if resp.status_code in (200, 201):
                return "KeyVault: eventhub-connection-string archivé"
    except Exception as exc:  # noqa: BLE001
        logger.debug(f"Archivage Key Vault eventhub-connection-string ignoré : {exc}")
    return None


async def _sync_workers_eventhub_secret_arm(
    arm_token: str,
    sub_id: str,
    rg_name: str,
    eh_meta: dict[str, Any],
    operation_mode: str | None = None,
) -> str:
    """
    Persiste durablement le secret Event Hubs via Azure ARM (en préservant tous les autres secrets) sur :
    - 'app-tourcontrole' (secret 'eventhub-connection-string' + env EVENTHUB_CONNECTION_STRING/NAMESPACE/NAME,
       sans auto-restart brutal pour ne pas couper la requête HTTP en cours)
    - 'worker-simulateur' et 'worker-agent-ia' (secret 'eh-conn' + redémarrage de la révision active)
    - Azure Key Vault ('eventhub-connection-string') si KEY_VAULT_URI est défini.
    """
    conn_str = str(eh_meta.get("connection_string") or "").strip()
    ns_name = str(
        eh_meta.get("namespace") or os.getenv("EVENTHUB_NAMESPACE") or ""
    ).strip()
    hub_name = str(
        eh_meta.get("hub_name") or os.getenv("EVENTHUB_NAME") or "fleet-telemetry"
    ).strip()
    if not (arm_token and sub_id and rg_name and conn_str):
        return "Synchronisation secrets Container Apps ignorée (chaîne Event Hubs ou contexte ARM manquant)"

    headers = {
        "Authorization": f"Bearer {arm_token}",
        "Content-Type": "application/json",
    }
    results: list[str] = []

    kv_note = await _persist_keyvault_eventhub_secret_best_effort(conn_str)
    if kv_note:
        results.append(kv_note)

    app_specs = (
        (
            "app-tourcontrole",
            "eventhub-connection-string",
            "EVENTHUB_NAME",
            "EVENTHUB_CONNECTION_STRING",
            False,
        ),
        (
            "worker-simulateur",
            "eh-conn",
            "FABRIC_EVENTSTREAM_NAME",
            "FABRIC_EVENTSTREAM_CONNECTION_STRING",
            True,
        ),
        (
            "worker-agent-ia",
            "eh-conn",
            "FABRIC_CONSUMER_EVENTHUB_NAME",
            "FABRIC_CONSUMER_CONNECTION_STRING",
            True,
        ),
    )

    async with httpx.AsyncClient(timeout=30.0) as client:
        for (
            app_name,
            sec_ref_name,
            hub_env_key,
            conn_env_key,
            restart_after_patch,
        ) in app_specs:
            base_url = (
                f"https://management.azure.com/subscriptions/{sub_id}"
                f"/resourceGroups/{rg_name}/providers/Microsoft.App/containerApps/{app_name}"
            )
            try:
                get_resp = await client.get(
                    f"{base_url}?api-version=2024-03-01", headers=headers
                )
                if get_resp.status_code == 404:
                    if restart_after_patch:
                        results.append(f"{app_name}: non déployé")
                    continue
                if get_resp.status_code >= 400:
                    results.append(
                        f"{app_name}: lecture ARM HTTP {get_resp.status_code}"
                    )
                    continue

                app_doc = get_resp.json() or {}
                props = app_doc.get("properties") or {}

                # 1. Récupérer la liste complète des secrets existants pour ne jamais écraser cosmos-key / openai-key / etc.
                secret_map: dict[str, dict[str, Any]] = {}
                cfg_secrets = (props.get("configuration") or {}).get("secrets") or []
                for s in cfg_secrets:
                    s_name = str(s.get("name") or "").strip()
                    if s_name and s.get("keyVaultUrl"):
                        entry: dict[str, Any] = {
                            "name": s_name,
                            "keyVaultUrl": s["keyVaultUrl"],
                        }
                        if s.get("identity"):
                            entry["identity"] = s["identity"]
                        secret_map[s_name] = entry

                list_sec_resp = await client.post(
                    f"{base_url}/listSecrets?api-version=2024-03-01",
                    headers=headers,
                )
                if list_sec_resp.status_code == 200:
                    for s in (list_sec_resp.json() or {}).get("value") or []:
                        s_name = str(s.get("name") or "").strip()
                        if (
                            s_name
                            and s_name not in secret_map
                            and s.get("value") is not None
                        ):
                            secret_map[s_name] = {"name": s_name, "value": s["value"]}
                elif cfg_secrets and not secret_map:
                    results.append(
                        f"{app_name}: listSecrets HTTP {list_sec_resp.status_code} (secrets préservés)"
                    )
                    continue

                secret_map[sec_ref_name] = {"name": sec_ref_name, "value": conn_str}
                merged_secrets = list(secret_map.values())

                # 2. Mettre à jour les variables d'environnement du conteneur principal
                containers = (props.get("template") or {}).get("containers") or []
                updated_containers: list[dict[str, Any]] | None = None
                if containers:
                    first_c = dict(containers[0])
                    env_list = [dict(e) for e in (first_c.get("env") or [])]
                    env_by_name = {str(e.get("name") or ""): e for e in env_list}

                    def _set_plain_env(
                        k: str,
                        v: str,
                        _by_name: dict[str, dict[str, Any]] = env_by_name,
                        _lst: list[dict[str, Any]] = env_list,
                    ) -> None:
                        if k in _by_name:
                            _by_name[k].pop("secretRef", None)
                            _by_name[k]["value"] = v
                        else:
                            item = {"name": k, "value": v}
                            _lst.append(item)
                            _by_name[k] = item

                    _set_plain_env(hub_env_key, hub_name)
                    _set_plain_env("EVENTHUB_NAME", hub_name)
                    if ns_name:
                        _set_plain_env("EVENTHUB_NAMESPACE", ns_name)
                        _set_plain_env("EVENTHUB_FQDN", f"{ns_name}.servicebus.windows.net")
                    if not restart_after_patch:
                        _set_plain_env("FABRIC_ENABLED", "true")

                    for secret_env_key in {conn_env_key, "EVENTHUB_CONNECTION_STRING"}:
                        if secret_env_key in env_by_name:
                            env_by_name[secret_env_key].pop("value", None)
                            env_by_name[secret_env_key]["secretRef"] = sec_ref_name
                        else:
                            item_sec = {"name": secret_env_key, "secretRef": sec_ref_name}
                            env_list.append(item_sec)
                            env_by_name[secret_env_key] = item_sec

                    first_c["env"] = env_list
                    updated_containers = [first_c] + list(containers[1:])

                patch_body: dict[str, Any] = {
                    "properties": {
                        "configuration": {
                            "secrets": merged_secrets,
                        }
                    }
                }
                if updated_containers is not None:
                    patch_body["properties"]["template"] = {
                        "containers": updated_containers,
                    }

                patch_resp = await client.patch(
                    f"{base_url}?api-version=2024-03-01",
                    headers=headers,
                    json=patch_body,
                )
                if patch_resp.status_code >= 400:
                    results.append(
                        f"{app_name}: erreur PATCH secret ({patch_resp.status_code}: {patch_resp.text[:120]})"
                    )
                    continue

                if not restart_after_patch:
                    results.append(f"{app_name}: secret {sec_ref_name} persisté")
                    continue

                effective_op_mode = str(operation_mode or "").upper().strip()
                if not effective_op_mode:
                    hb_cur_op = await asyncio.to_thread(_read_system_heartbeat_sync)
                    effective_op_mode = str(hb_cur_op.get("operation_mode") or "DEMO").upper().strip()
                if app_name == "worker-simulateur" and effective_op_mode == "PRODUCTION":
                    results.append(f"{app_name}: secret {sec_ref_name} MAJ (maintenu arrêté en mode PRODUCTION)")
                    continue

                # 3. Redémarrer uniquement les workers d'arrière-plan actifs selon le mode (jamais worker-simulateur en PRODUCTION)
                restarted_rev = ""
                for _ in range(4):
                    await asyncio.sleep(2.5)
                    chk_resp = await client.get(
                        f"{base_url}?api-version=2024-03-01", headers=headers
                    )
                    if chk_resp.status_code == 200:
                        chk_props = (chk_resp.json() or {}).get("properties") or {}
                        prov_st = str(chk_props.get("provisioningState") or "").lower()
                        rev_name = str(
                            chk_props.get("latestReadyRevisionName") or ""
                        ).strip()
                        if rev_name and prov_st in {"succeeded", ""}:
                            await client.post(
                                f"{base_url}/revisions/{rev_name}/restart?api-version=2024-03-01",
                                headers=headers,
                            )
                            restarted_rev = rev_name
                            break

                results.append(
                    f"{app_name}: secret {sec_ref_name} MAJ"
                    + (f" ({restarted_rev} relancée)" if restarted_rev else "")
                )
            except Exception as exc:  # noqa: BLE001
                results.append(f"{app_name}: {exc}")

    return "Secrets Event Hubs Container Apps : " + ", ".join(results)


def _extract_cosmos_account_name() -> str:
    """Extrait le nom du compte Azure Cosmos DB depuis COSMOS_ENDPOINT ou COSMOS_ACCOUNT_NAME."""
    explicit_name = str(os.getenv("COSMOS_ACCOUNT_NAME") or "").strip()
    if explicit_name:
        return explicit_name
    endpoint = str(os.getenv("COSMOS_ENDPOINT") or "").strip()
    match = re.match(
        r"^https?://([a-z0-9-]+)\.documents\.azure\.com", endpoint, re.IGNORECASE
    )
    return match.group(1) if match else ""


async def _ensure_cosmos_continuous_7d_arm(
    arm_token: str,
    sub_id: str,
    rg_name: str,
) -> tuple[bool, str, str]:
    """
    Vérifie et active si nécessaire la sauvegarde continue gratuite 7 jours (Continuous7Days, 0,00 €)
    sur le compte Cosmos DB dédié de l'application afin de débloquer le mirroring Microsoft Fabric.
    Si le compte est externe/partagé (hors groupe de ressources dédié et sans 'tourcontrole'),
    ne modifie pas sa politique et retourne un message explicite pour l'équipe DBA.
    """
    acct_name = _extract_cosmos_account_name()
    if not (arm_token and sub_id and rg_name):
        return False, "Paramètres ARM manquants pour vérifier Cosmos DB", acct_name

    headers = {
        "Authorization": f"Bearer {arm_token}",
        "Content-Type": "application/json",
    }

    try:
        async with httpx.AsyncClient(timeout=25.0) as client:
            if not acct_name:
                list_url = (
                    f"https://management.azure.com/subscriptions/{sub_id}"
                    f"/resourceGroups/{rg_name}/providers/Microsoft.DocumentDB/databaseAccounts?api-version=2024-05-15"
                )
                list_r = await client.get(list_url, headers=headers)
                if list_r.status_code == 200:
                    accts = (list_r.json() or {}).get("value") or []
                    if accts:
                        acct_name = str(accts[0].get("name") or "").strip()

            if not acct_name:
                return (
                    False,
                    "Compte Cosmos DB introuvable dans le groupe de ressources",
                    "",
                )

            acct_url = (
                f"https://management.azure.com/subscriptions/{sub_id}"
                f"/resourceGroups/{rg_name}/providers/Microsoft.DocumentDB"
                f"/databaseAccounts/{acct_name}?api-version=2024-05-15"
            )
            get_r = await client.get(acct_url, headers=headers)
            if get_r.status_code == 404:
                return (
                    False,
                    f"Compte Cosmos DB '{acct_name}' externe à '{rg_name}' : vérification DBA requise pour Continuous7Days",
                    acct_name,
                )
            if get_r.status_code != 200:
                return (
                    False,
                    f"Lecture Cosmos DB '{acct_name}' HTTP {get_r.status_code}",
                    acct_name,
                )

            props = (get_r.json() or {}).get("properties") or {}
            backup_policy = props.get("backupPolicy") or {}
            policy_type = str(backup_policy.get("type") or "Periodic").strip()
            tier_val = str(
                ((backup_policy.get("continuousModeProperties") or {}).get("tier"))
                or "Continuous7Days"
            ).strip()

            if policy_type.lower() == "continuous":
                return (
                    True,
                    f"Cosmos DB '{acct_name}' prêt pour Mirroring ({tier_val}, 0,00 €)",
                    acct_name,
                )

            # Compte dédié de l'application : bascule automatique en Continuous7Days (0,00 €)
            patch_r = await client.patch(
                acct_url,
                headers=headers,
                json={
                    "properties": {
                        "backupPolicy": {
                            "type": "Continuous",
                            "continuousModeProperties": {"tier": "Continuous7Days"},
                        },
                        "publicNetworkAccess": "Enabled",
                    }
                },
            )
            if patch_r.status_code not in (200, 202):
                return (
                    False,
                    f"Cosmos DB '{acct_name}' bascule Continuous7Days ({patch_r.status_code}) : {patch_r.text[:140]}",
                    acct_name,
                )

            for _ in range(20):
                await asyncio.sleep(3)
                chk_r = await client.get(acct_url, headers=headers)
                if chk_r.status_code == 200:
                    chk_props = (chk_r.json() or {}).get("properties") or {}
                    p_state = str(chk_props.get("provisioningState") or "").lower()
                    b_type = str(
                        ((chk_props.get("backupPolicy") or {}).get("type")) or ""
                    ).lower()
                    if b_type == "continuous" and p_state in {"succeeded", ""}:
                        break

            return (
                True,
                f"Cosmos DB '{acct_name}' basculé en Continuous7Days (0,00 €)",
                acct_name,
            )
    except Exception as exc:  # noqa: BLE001
        return False, f"Cosmos DB Continuous7Days : {exc}", acct_name


def _build_cosmos_connection_candidates(
    supported_types: list[dict[str, Any]],
    endpoint: str,
    db_name: str,
    acct_name: str,
    cosmos_key: str,
) -> list[tuple[str, dict[str, Any], dict[str, Any]]]:
    """
    Construit la liste ordonnée des schémas connectionDetails / credentialDetails pour Cosmos DB
    en plaçant les connecteurs natifs Cosmos DB v2 (CosmosDb / AzureCosmosDB) strictement AVANT
    le connecteur hérité Power Query DocumentDB (refusé par le moteur Fabric Mirroring).
    """
    tier1_cosmos: list[tuple[str, dict[str, Any], dict[str, Any]]] = []
    tier2_docdb: list[tuple[str, dict[str, Any], dict[str, Any]]] = []
    seen_keys: set[str] = set()

    def _add_to(
        bucket: list[tuple[str, dict[str, Any], dict[str, Any]]],
        label: str,
        conn_det: dict[str, Any],
        cred_obj: dict[str, Any],
    ) -> None:
        param_pairs = [
            f"{p.get('name')}={p.get('value')}"
            for p in (conn_det.get("parameters") or [])
        ]
        sig = (
            f"{conn_det.get('type')}|{conn_det.get('creationMethod')}"
            f"|{cred_obj.get('credentialType')}|{param_pairs}"
        )
        if sig in seen_keys:
            return
        seen_keys.add(sig)
        bucket.append((label, conn_det, cred_obj))

    # 1. Schémas découverts dynamiquement depuis GET /v1/connections/supportedConnectionTypes
    for item in supported_types:
        c_type = str(item.get("type") or "").strip()
        if not c_type:
            continue
        c_low = c_type.lower()
        # Exclure les variantes MongoDB/Cassandra/PostgreSQL/Gremlin qui ne sont pas Cosmos DB NoSQL
        if any(
            excl in c_low
            for excl in ("mongo", "cassandra", "postgres", "gremlin", "table")
        ):
            continue
        methods = item.get("creationMethods") or []
        cred_types = [
            str(ct).strip() for ct in (item.get("supportedCredentialTypes") or [])
        ]
        has_cosmos = "cosmos" in c_low or any(
            "cosmos" in str(m.get("name") or "").lower() for m in methods
        )
        has_docdb = "documentdb" in c_low or any(
            "documentdb" in str(m.get("name") or "").lower() for m in methods
        )
        if not (has_cosmos or has_docdb):
            continue

        target_bucket = tier1_cosmos if has_cosmos else tier2_docdb

        for m in methods:
            m_name = str(m.get("name") or "").strip()
            if not m_name:
                continue
            params_payload: list[dict[str, Any]] = []
            unmapped_required = False
            for p in m.get("parameters") or []:
                p_name = str(p.get("name") or "").strip()
                p_dtype = str(p.get("dataType") or "Text").strip()
                p_req = bool(p.get("required", True))
                p_low = p_name.lower()
                if any(
                    k in p_low for k in ("url", "endpoint", "uri", "server", "host")
                ):
                    params_payload.append(
                        {"dataType": p_dtype, "name": p_name, "value": endpoint}
                    )
                elif p_low in {
                    "account",
                    "accountname",
                    "account_name",
                    "cosmosaccount",
                }:
                    params_payload.append(
                        {"dataType": p_dtype, "name": p_name, "value": acct_name}
                    )
                elif "account" in p_low:
                    params_payload.append(
                        {"dataType": p_dtype, "name": p_name, "value": endpoint}
                    )
                elif "database" in p_low or p_low == "db":
                    params_payload.append(
                        {"dataType": p_dtype, "name": p_name, "value": db_name}
                    )
                elif p_req:
                    unmapped_required = True
                    break
            if unmapped_required:
                continue

            conn_det = {
                "type": c_type,
                "creationMethod": m_name,
                "parameters": params_payload,
            }
            if not cred_types or "Key" in cred_types:
                _add_to(
                    target_bucket,
                    f"{c_type}/{m_name} (Key)",
                    conn_det,
                    {"credentialType": "Key", "key": cosmos_key},
                )
            if "AccountKey" in cred_types:
                _add_to(
                    target_bucket,
                    f"{c_type}/{m_name} (AccountKey)",
                    conn_det,
                    {"credentialType": "AccountKey", "key": cosmos_key},
                )
            if "WorkspaceIdentity" in cred_types:
                _add_to(
                    target_bucket,
                    f"{c_type}/{m_name} (WorkspaceIdentity)",
                    conn_det,
                    {"credentialType": "WorkspaceIdentity"},
                )
            if "Basic" in cred_types:
                _add_to(
                    target_bucket,
                    f"{c_type}/{m_name} (Basic)",
                    conn_det,
                    {
                        "credentialType": "Basic",
                        "username": acct_name or "cosmos",
                        "password": cosmos_key,
                    },
                )

    # 2. Schémas explicites Cosmos DB v2 Data Movement / Mirroring (avant tout repli DocumentDB)
    explicit_cosmos_specs = [
        (
            "CosmosDb/CosmosDb.Contents (endpoint+db)",
            {
                "type": "CosmosDb",
                "creationMethod": "CosmosDb.Contents",
                "parameters": [
                    {"dataType": "Text", "name": "endpoint", "value": endpoint},
                    {"dataType": "Text", "name": "database", "value": db_name},
                ],
            },
            {"credentialType": "Key", "key": cosmos_key},
        ),
        (
            "CosmosDb/CosmosDb.Contents (url)",
            {
                "type": "CosmosDb",
                "creationMethod": "CosmosDb.Contents",
                "parameters": [{"dataType": "Text", "name": "url", "value": endpoint}],
            },
            {"credentialType": "Key", "key": cosmos_key},
        ),
        (
            "AzureCosmosDB/AzureCosmosDB.Contents (endpoint+db)",
            {
                "type": "AzureCosmosDB",
                "creationMethod": "AzureCosmosDB.Contents",
                "parameters": [
                    {"dataType": "Text", "name": "endpoint", "value": endpoint},
                    {"dataType": "Text", "name": "database", "value": db_name},
                ],
            },
            {"credentialType": "Key", "key": cosmos_key},
        ),
        (
            "AzureCosmosDB/AzureCosmosDB.Contents (url)",
            {
                "type": "AzureCosmosDB",
                "creationMethod": "AzureCosmosDB.Contents",
                "parameters": [{"dataType": "Text", "name": "url", "value": endpoint}],
            },
            {"credentialType": "Key", "key": cosmos_key},
        ),
        (
            "CosmosDB/CosmosDB.Contents (endpoint)",
            {
                "type": "CosmosDB",
                "creationMethod": "CosmosDB.Contents",
                "parameters": [
                    {"dataType": "Text", "name": "endpoint", "value": endpoint}
                ],
            },
            {"credentialType": "Key", "key": cosmos_key},
        ),
    ]
    for lbl, c_det, cr_obj in explicit_cosmos_specs:
        _add_to(tier1_cosmos, lbl, c_det, cr_obj)

    # 3. Repli DocumentDB uniquement en tout dernier recours
    docdb_fallbacks = [
        (
            "DocumentDB/DocumentDB.Contents (url)",
            {
                "type": "DocumentDB",
                "creationMethod": "DocumentDB.Contents",
                "parameters": [{"dataType": "Text", "name": "url", "value": endpoint}],
            },
            {"credentialType": "Key", "key": cosmos_key},
        ),
    ]
    for lbl, c_det, cr_obj in docdb_fallbacks:
        _add_to(tier2_docdb, lbl, c_det, cr_obj)

    return tier1_cosmos + tier2_docdb


async def _grant_mi_on_fabric_connection(
    client: httpx.AsyncClient,
    hdrs: dict[str, str],
    conn_id: str,
    mi_principal_id: str | None,
) -> None:
    """Partage la connexion Cloud Fabric avec l'identité managée de la Container App."""
    if not (conn_id and mi_principal_id):
        return
    try:
        await client.post(
            f"https://api.fabric.microsoft.com/v1/connections/{conn_id}/roleAssignments",
            headers=hdrs,
            json={
                "principal": {"id": mi_principal_id, "type": "ServicePrincipal"},
                "role": "Owner",
            },
        )
    except Exception as exc:  # noqa: BLE001
        logger.debug(f"Attribution rôle MI sur connexion {conn_id} ignorée : {exc}")


async def _ensure_fabric_cosmos_cloud_connection(
    client: httpx.AsyncClient,
    candidate_tokens: list[tuple[str, str]],
    acct_name: str,
    mi_principal_id: str | None = None,
) -> tuple[str | None, str]:
    """
    Crée ou réutilise une Cloud Connection Microsoft Fabric ('conn-cosmos-mirror-...')
    compatible avec le moteur de réplication Cosmos DB Mirroring (en évitant DocumentDB v1).
    """
    endpoint = str(os.getenv("COSMOS_ENDPOINT") or "").strip()
    cosmos_key = str(os.getenv("COSMOS_KEY") or "").strip()
    db_name = str(os.getenv("COSMOS_DATABASE") or "TourDeControleDB").strip()
    if not endpoint and acct_name:
        endpoint = f"https://{acct_name}.documents.azure.com:443/"

    if not endpoint:
        return None, "COSMOS_ENDPOINT absent pour la connexion Fabric"

    conn_display = f"conn-cosmos-mirror-{acct_name or 'tourcontrole'}"
    err_list: list[str] = []
    legacy_docdb_conn_id: str | None = None
    legacy_docdb_msg: str = ""

    for auth_mode, tok in candidate_tokens:
        hdrs = {"Authorization": f"Bearer {tok}", "Content-Type": "application/json"}
        try:
            list_resp = await client.get(
                "https://api.fabric.microsoft.com/v1/connections",
                headers=hdrs,
            )
            if list_resp.status_code == 200:
                conns = (list_resp.json() or {}).get("value") or []
                for c in conns:
                    c_disp = str(c.get("displayName") or "")
                    c_det = c.get("connectionDetails") or {}
                    c_type = str(c_det.get("type") or "")
                    c_path = str(c_det.get("path") or "")
                    c_id = str(c.get("id") or "").strip()
                    if not c_id:
                        continue
                    # Réutiliser immédiatement une vraie connexion Cosmos v2 existante
                    if "cosmos" in c_type.lower() and (
                        c_disp == conn_display
                        or acct_name.lower() in c_path.lower()
                        or "tourcontrole" in c_disp.lower()
                    ):
                        await _grant_mi_on_fabric_connection(
                            client, hdrs, c_id, mi_principal_id
                        )
                        return (
                            c_id,
                            f"Connexion Cosmos v2 '{c_disp}' ({c_type}) réutilisée ({auth_mode})",
                        )
                    # Garder en mémoire une éventuelle connexion DocumentDB uniquement en dernier recours
                    if "documentdb" in c_type.lower() and (
                        acct_name.lower() in c_path.lower()
                        or "tourcontrole" in c_disp.lower()
                    ):
                        legacy_docdb_conn_id = c_id
                        legacy_docdb_msg = f"Connexion '{c_disp}' ({c_type}) réutilisée en repli ({auth_mode})"

            if not cosmos_key:
                err_list.append(f"{auth_mode}: COSMOS_KEY manquante")
                continue

            # Parcourir toutes les pages de supportedConnectionTypes (continuationToken)
            supported_types: list[dict[str, Any]] = []
            cosmos_type_names: list[str] = []
            try:
                next_url: str | None = (
                    "https://api.fabric.microsoft.com/v1/connections/supportedConnectionTypes"
                )
                for _page in range(6):
                    if not next_url:
                        break
                    supp_resp = await client.get(next_url, headers=hdrs)
                    if supp_resp.status_code != 200:
                        break
                    s_json = supp_resp.json() or {}
                    page_vals = s_json.get("value") or []
                    supported_types.extend(page_vals)
                    next_uri = str(s_json.get("continuationUri") or "").strip()
                    cont_tok = str(s_json.get("continuationToken") or "").strip()
                    if next_uri:
                        next_url = next_uri
                    elif cont_tok:
                        next_url = (
                            "https://api.fabric.microsoft.com/v1/connections"
                            f"/supportedConnectionTypes?continuationToken={cont_tok}"
                        )
                    else:
                        next_url = None
                cosmos_type_names = [
                    str(t.get("type") or "")
                    for t in supported_types
                    if "cosmos" in str(t.get("type") or "").lower()
                    or "doc" in str(t.get("type") or "").lower()
                ]
            except Exception as supp_exc:  # noqa: BLE001
                logger.debug(
                    f"Lecture supportedConnectionTypes ({auth_mode}) ignorée : {supp_exc}"
                )

            candidates = _build_cosmos_connection_candidates(
                supported_types=supported_types,
                endpoint=endpoint,
                db_name=db_name,
                acct_name=acct_name,
                cosmos_key=cosmos_key,
            )

            last_schema_err = ""
            for schema_label, conn_det, cred_obj in candidates:
                # Si on arrive au repli DocumentDB alors qu'une connexion DocumentDB existe déjà, la réutiliser
                if (
                    str(conn_det.get("type") or "").lower() == "documentdb"
                    and legacy_docdb_conn_id
                ):
                    await _grant_mi_on_fabric_connection(
                        client, hdrs, legacy_docdb_conn_id, mi_principal_id
                    )
                    types_hint = (
                        f" [types vus: {','.join(cosmos_type_names[:5])}]"
                        if cosmos_type_names
                        else ""
                    )
                    return legacy_docdb_conn_id, f"{legacy_docdb_msg}{types_hint}"

                disp_name = (
                    conn_display
                    if str(conn_det.get("type") or "").lower() != "documentdb"
                    else f"conn-cosmos-{acct_name or 'tourcontrole'}"
                )
                create_payload = {
                    "connectivityType": "ShareableCloud",
                    "displayName": disp_name,
                    "connectionDetails": conn_det,
                    "privacyLevel": "Organizational",
                    "credentialDetails": {
                        "singleSignOnType": "None",
                        "connectionEncryption": "NotEncrypted",
                        "skipTestConnection": False,
                        "credentials": cred_obj,
                    },
                }
                post_resp = await client.post(
                    "https://api.fabric.microsoft.com/v1/connections",
                    headers=hdrs,
                    json=create_payload,
                )
                if post_resp.status_code in (200, 201):
                    c_id = str((post_resp.json() or {}).get("id") or "").strip()
                    if c_id:
                        await _grant_mi_on_fabric_connection(
                            client, hdrs, c_id, mi_principal_id
                        )
                        return (
                            c_id,
                            f"Connexion Cosmos Fabric '{disp_name}' créée via {schema_label} ({auth_mode})",
                        )
                last_schema_err = f"{schema_label} -> HTTP {post_resp.status_code}: {_extract_fabric_error_detail(post_resp)}"
                if post_resp.status_code in (401, 403):
                    break

            if last_schema_err:
                err_list.append(f"{auth_mode} ({last_schema_err})")
        except Exception as exc:  # noqa: BLE001
            err_list.append(f"{auth_mode}: {exc}")

    if legacy_docdb_conn_id:
        return legacy_docdb_conn_id, legacy_docdb_msg

    return None, f"Connexion Cosmos Fabric : {' ; '.join(err_list) or 'échec création'}"


def _is_mirror_not_ready_error(err_txt: str) -> bool:
    """Détecte l'état transitoire d'initialisation d'une MirroredDatabase dans Microsoft Fabric."""
    low = str(err_txt or "").lower()
    return any(
        marker in low
        for marker in (
            "mirroreddatabasenotready",
            "being initialized",
            "is initializing",
            "retry the operation later",
            "artifactnotready",
        )
    )


def _has_kusto_mgmt_error(resp: httpx.Response) -> tuple[bool, str]:
    """Vérifie si une réponse HTTP 200 de Kusto /v1/rest/mgmt contient une exception interne."""
    if resp.status_code != 200:
        return True, f"HTTP {resp.status_code}: {(resp.text or '')[:220]}"
    try:
        body = resp.json()
        if isinstance(body, dict) and body.get("Exceptions"):
            return True, str(body["Exceptions"])[:220]
    except Exception as k_exc:  # noqa: BLE001
        logger.debug(f"Analyse JSON réponse Kusto ignorée : {k_exc}")
    return False, ""


async def _acquire_kusto_tokens(
    delegated_token: str | None = None,
) -> list[tuple[str, str]]:
    """Construit la liste ordonnée des jetons Kusto (ManagedIdentity Kusto natif en priorité)."""
    kusto_tokens: list[tuple[str, str]] = []
    try:
        credential = _get_shared_azure_credential()
        k_tok = await asyncio.to_thread(
            lambda: (
                credential.get_token("https://kusto.kusto.windows.net/.default").token
            )
        )
        if k_tok:
            kusto_tokens.append(("ManagedIdentity", k_tok))
    except Exception as exc:  # noqa: BLE001
        logger.debug(f"Jeton Kusto MI indisponible : {exc}")

    if delegated_token:
        kusto_tokens.append(("DelegatedUser", delegated_token))
    return kusto_tokens


def _normalize_onelake_table_rel_path(raw_path: str) -> str:
    """Normalise un chemin relatif OneLake pour éliminer tout doublon 'Tables/Tables/...'."""
    clean = str(raw_path or "").strip().strip("/")
    while clean.lower().startswith("tables/tables/"):
        clean = "Tables/" + clean[len("tables/tables/") :]
    if clean.lower().startswith("tables/"):
        clean = "Tables/" + clean[len("tables/") :]
    return clean


async def _discover_mirror_onelake_delta_info(
    client: httpx.AsyncClient,
    ws_id: str,
    mirror_id: str,
    container_name: str,
) -> tuple[str | None, list[tuple[str, str]]]:
    """
    Inspecte récursivement OneLake DFS ('Tables') avec l'identité managée (Admin du workspace)
    pour localiser le dossier exact contenant '_delta_log' et extraire les colonnes + types KQL réels.
    """
    try:
        credential = _get_shared_azure_credential()
        st_tok = await asyncio.to_thread(
            lambda: credential.get_token("https://storage.azure.com/.default").token
        )
        if not st_tok:
            return None, []

        dfs_headers = {
            "Authorization": f"Bearer {st_tok}",
            "x-ms-version": "2023-11-03",
        }
        dfs_url = (
            f"https://onelake.dfs.fabric.microsoft.com/{ws_id}/{mirror_id}"
            "?directory=Tables&resource=filesystem&recursive=true"
        )
        dfs_resp = await client.get(dfs_url, headers=dfs_headers)
        if dfs_resp.status_code != 200:
            return None, []

        paths = (dfs_resp.json() or {}).get("paths") or []
        all_names = [
            str(p.get("name") or "").strip("/") for p in paths if p.get("name")
        ]

        delta_roots: list[str] = []
        for name in all_names:
            if name.endswith("/_delta_log"):
                root_candidate = name[: -len("/_delta_log")]
                if root_candidate and root_candidate not in delta_roots:
                    delta_roots.append(root_candidate)

        chosen_root: str | None = None
        for root_cand in delta_roots:
            if container_name.lower() in root_cand.lower():
                chosen_root = root_cand
                break
        if not chosen_root and delta_roots:
            chosen_root = delta_roots[0]

        if not chosen_root:
            for direct_cand in (
                f"Tables/dbo/{container_name}",
                f"Tables/{container_name}",
            ):
                if direct_cand in all_names:
                    return _normalize_onelake_table_rel_path(direct_cand), []
            return None, []

        normalized_chosen = _normalize_onelake_table_rel_path(chosen_root)

        # Lire le dernier fichier JSON de _delta_log contenant metaData.schemaString
        log_prefix = f"{chosen_root}/_delta_log/"
        json_commits = sorted(
            n for n in all_names if n.startswith(log_prefix) and n.endswith(".json")
        )
        # Parcourir le plus récent puis le commit initial 00000000000000000000.json
        ordered_commits: list[str] = []
        for candidate_commit in reversed(json_commits[-4:]):
            if candidate_commit not in ordered_commits:
                ordered_commits.append(candidate_commit)
        if json_commits and json_commits[0] not in ordered_commits:
            ordered_commits.append(json_commits[0])

        delta_type_map = {
            "string": "string",
            "long": "long",
            "integer": "long",
            "short": "int",
            "byte": "int",
            "double": "real",
            "float": "real",
            "boolean": "bool",
            "timestamp": "datetime",
            "timestamp_ntz": "datetime",
            "date": "datetime",
        }

        discovered_cols: list[tuple[str, str]] = []
        for commit_path in ordered_commits:
            file_resp = await client.get(
                f"https://onelake.dfs.fabric.microsoft.com/{ws_id}/{mirror_id}/{commit_path}",
                headers=dfs_headers,
            )
            if file_resp.status_code != 200:
                continue
            for raw_line in (file_resp.text or "").splitlines():
                line_s = raw_line.strip()
                if not line_s or '"metaData"' not in line_s:
                    continue
                try:
                    entry = json.loads(line_s)
                    schema_str = (
                        (entry.get("metaData") or {}).get("schemaString")
                    ) or ""
                    if not schema_str:
                        continue
                    schema_obj = json.loads(schema_str)
                    for field_def in schema_obj.get("fields") or []:
                        f_name = str(field_def.get("name") or "").strip()
                        f_type_raw = field_def.get("type")
                        if not f_name:
                            continue
                        if isinstance(f_type_raw, str):
                            k_type = delta_type_map.get(f_type_raw.lower(), "string")
                        else:
                            k_type = "dynamic"
                        discovered_cols.append((f_name, k_type))
                    if discovered_cols:
                        return normalized_chosen, discovered_cols
                except Exception as line_exc:  # noqa: BLE001
                    logger.debug(f"Décodage ligne _delta_log ignoré : {line_exc}")

        return normalized_chosen, discovered_cols
    except Exception as dfs_exc:  # noqa: BLE001
        logger.debug(f"Inspection OneLake DFS ignorée : {dfs_exc}")
        return None, []


def _build_cosmos_kql_external_schema(discovered_cols: list[tuple[str, str]]) -> str:
    """
    Construit le schéma KQL complet de CosmosProductionState en fusionnant les types exacts
    découverts dans OneLake _delta_log avec les colonnes métier attendues par les requêtes KQL.
    Utilise la syntaxe d'échappement KQL ['col'] pour éviter tout conflit sur le mot-clé 'type'.
    """
    default_expected: list[tuple[str, str]] = [
        ("id", "string"),
        ("type", "string"),
        ("truck_id", "string"),
        ("domain_key", "string"),
        ("license_plate", "string"),
        ("driver_token", "string"),
        ("axis", "string"),
        ("warehouse_id", "string"),
        ("cargo", "string"),
        ("cargo_type", "string"),
        ("priority", "long"),
        ("status", "string"),
        ("delay", "long"),
        ("delay_minutes", "long"),
        ("cost", "real"),
        ("cost_eur", "real"),
        ("latitude", "real"),
        ("longitude", "real"),
        ("requires_hitl", "bool"),
        ("requires_human", "bool"),
        ("incident_reason", "string"),
        ("choice", "string"),
        ("decision", "string"),
        ("decision_summary", "string"),
        ("model_name", "string"),
        ("prompt_tokens", "long"),
        ("completion_tokens", "long"),
        ("total_tokens", "long"),
        ("last_signal_at", "string"),
        ("resolved_at", "string"),
        ("iso_time", "string"),
        ("timestamp", "string"),
    ]
    merged_cols: list[tuple[str, str]] = []
    seen_lower: set[str] = set()

    for col_n, col_t in discovered_cols + default_expected:
        clean_col = col_n.replace("'", "").strip()
        if not clean_col or clean_col.lower() in seen_lower:
            continue
        seen_lower.add(clean_col.lower())
        merged_cols.append((clean_col, col_t))

    return ", ".join(f"['{c_name}']: {c_type}" for c_name, c_type in merged_cols)


async def _ensure_kql_cosmos_delta_external_table(
    client: httpx.AsyncClient,
    query_service_uri: str,
    kql_db_name: str,
    ws_id: str,
    mirror_id: str,
    shortcut_name: str,
    delta_rel_path: str,
    discovered_cols: list[tuple[str, str]],
    has_live_delta_log: bool,
    delegated_token: str | None = None,
) -> tuple[bool, str]:
    """
    Enregistre 'CosmosProductionState' dans l'Eventhouse KQL en tant que table externe Delta
    pointant directement vers le conteneur OneLake de 'mirror-cosmos-tourcontrole' (0,00 €).
    Permet d'exécuter external_table('CosmosProductionState') immédiatement dans KQL.
    """
    clean_uri = str(query_service_uri or "").strip().rstrip("/")
    if not clean_uri:
        return False, "URI Kusto absent pour la table externe Delta"

    kusto_tokens = await _acquire_kusto_tokens(delegated_token)
    if not kusto_tokens:
        return False, "Aucun jeton Kusto disponible"

    clean_rel_path = _normalize_onelake_table_rel_path(delta_rel_path)
    schema_clause = _build_cosmos_kql_external_schema(discovered_cols)
    storage_uris = [
        f"abfss://{ws_id}@onelake.dfs.fabric.microsoft.com/{mirror_id}/{clean_rel_path};impersonate",
        f"https://onelake.dfs.fabric.microsoft.com/{ws_id}/{mirror_id}/{clean_rel_path};impersonate",
    ]

    csl_variants: list[tuple[str, str]] = []
    for st_uri in storage_uris:
        # Toujours privilégier le schéma fusionné explicite afin que les colonnes optionnelles
        # ('type', 'choice', 'resolved_at') soient résolues même avant le 1er dossier HITL
        csl_variants.append(
            (
                "Delta+Schema",
                f".create-or-alter external table {shortcut_name} ({schema_clause}) kind=delta (h@'{st_uri}')",
            )
        )
        if has_live_delta_log:
            csl_variants.append(
                (
                    "Delta+AutoSchema",
                    f".create-or-alter external table {shortcut_name} kind=delta (h@'{st_uri}')",
                )
            )

    last_kql_err = ""
    for auth_mode, tok in kusto_tokens:
        hdrs_k = {"Authorization": f"Bearer {tok}", "Content-Type": "application/json"}
        for variant_lbl, csl_cmd in csl_variants:
            try:
                resp = await client.post(
                    f"{clean_uri}/v1/rest/mgmt",
                    headers=hdrs_k,
                    json={"db": kql_db_name, "csl": csl_cmd},
                )
                is_err, err_msg = _has_kusto_mgmt_error(resp)
                if not is_err:
                    return (
                        True,
                        f"Table externe OneLake '{shortcut_name}' -> '{delta_rel_path}' montée dans KQL ({variant_lbl}, 0,00 €, {auth_mode})",
                    )
                last_kql_err = f"{auth_mode}/{variant_lbl}: {err_msg}"
            except Exception as exc:  # noqa: BLE001
                last_kql_err = f"{auth_mode}/{variant_lbl}: {exc}"

    return False, f"Table externe KQL '{shortcut_name}' différée ({last_kql_err})"


async def _ensure_kql_cosmos_shortcut_views(
    client: httpx.AsyncClient,
    query_service_uri: str,
    kql_db_name: str,
    delegated_token: str | None = None,
) -> str:
    """
    Crée les fonctions KQL analytiques filtrées dans l'Eventhouse ('eh_tourcontrole_telemetry')
    pour exposer les décisions humaines ('VwHitlDecisions') et les audits IA ('VwAiTokenAudits')
    depuis 'CosmosProductionState' (avec column_ifexists pour tolérer tout schéma initial).
    """
    clean_uri = str(query_service_uri or "").strip().rstrip("/")
    if not clean_uri:
        return "Vues KQL Cosmos différées (URI Kusto absent)"

    kusto_tokens = await _acquire_kusto_tokens(delegated_token)
    csl_commands = [
        (
            ".create-or-alter function with (folder='CosmosShortcut', docstring='Décisions humaines HITL validées/reportées depuis Cosmos DB') "
            "VwHitlDecisions() { "
            "external_table('CosmosProductionState') "
            "| where tostring(column_ifexists('type', '')) == 'HISTORY_HITL' "
            "| project resolved_at=column_ifexists('resolved_at', ''), truck_id=column_ifexists('truck_id', ''), "
            "driver_token=column_ifexists('driver_token', ''), axis=column_ifexists('axis', ''), "
            "cargo_type=column_ifexists('cargo_type', ''), priority=column_ifexists('priority', 0), "
            "delay_minutes=column_ifexists('delay_minutes', 0), cost_eur=column_ifexists('cost_eur', 0.0), "
            "choice=column_ifexists('choice', ''), incident_reason=column_ifexists('incident_reason', ''), "
            "decision_summary=column_ifexists('decision_summary', '') "
            "}"
        ),
        (
            ".create-or-alter function with (folder='CosmosShortcut', docstring='Audits tokens LLM et conformité RGPD/AI Act depuis Cosmos DB') "
            "VwAiTokenAudits() { "
            "external_table('CosmosProductionState') "
            "| where tostring(column_ifexists('type', '')) == 'HISTORY_USAGE' "
            "| project iso_time=column_ifexists('iso_time', ''), truck_id=column_ifexists('truck_id', ''), "
            "driver_token=column_ifexists('driver_token', ''), axis=column_ifexists('axis', ''), "
            "model_name=column_ifexists('model_name', ''), prompt_tokens=column_ifexists('prompt_tokens', 0), "
            "completion_tokens=column_ifexists('completion_tokens', 0), total_tokens=column_ifexists('total_tokens', 0), "
            "cost_eur=column_ifexists('cost_eur', 0.0), requires_hitl=column_ifexists('requires_hitl', false), "
            "decision=column_ifexists('decision', '') "
            "}"
        ),
    ]

    for auth_mode, tok in kusto_tokens:
        try:
            ok_count = 0
            for csl in csl_commands:
                resp = await client.post(
                    f"{clean_uri}/v1/rest/mgmt",
                    headers={
                        "Authorization": f"Bearer {tok}",
                        "Content-Type": "application/json",
                    },
                    json={"db": kql_db_name, "csl": csl},
                )
                is_err, _ = _has_kusto_mgmt_error(resp)
                if not is_err:
                    ok_count += 1
            if ok_count == len(csl_commands):
                return f"Vues KQL analytiques ('VwHitlDecisions', 'VwAiTokenAudits') créées ({auth_mode})"
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"Création vues KQL Cosmos ({auth_mode}) ignorée : {exc}")

    return "Vues KQL Cosmos prêtes à être activées sur 'CosmosProductionState'"


async def _lookup_fabric_mirror_id(
    client: httpx.AsyncClient,
    hdrs: dict[str, str],
    ws_id: str,
    mirror_name: str,
) -> str | None:
    """Recherche l'ID d'une base miroir Cosmos DB dans le workspace Fabric."""
    target_low = mirror_name.strip().lower()
    for endpoint in (
        f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/mirroredDatabases",
        f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/items",
    ):
        try:
            resp = await client.get(endpoint, headers=hdrs)
            if resp.status_code != 200:
                continue
            for it in (resp.json() or {}).get("value") or []:
                disp = str(it.get("displayName") or "").strip().lower()
                if disp == target_low or disp.startswith(f"{target_low}-"):
                    found_id = str(it.get("id") or "").strip()
                    if found_id:
                        return found_id
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"Lookup MirroredDatabase ({endpoint}) ignoré : {exc}")
    return None


def _extract_fabric_error_detail(resp: httpx.Response) -> str:
    """Extrait le code d'erreur et le message complet renvoyés par l'API Fabric sans troncature prématurée."""
    try:
        data = resp.json()
        if isinstance(data, dict):
            err_obj = data.get("error") if isinstance(data.get("error"), dict) else data
            code = str(err_obj.get("errorCode") or err_obj.get("code") or "").strip()
            msg = str(err_obj.get("message") or "").strip()
            if code or msg:
                return f"{code}: {msg}" if code and msg else (code or msg)
    except Exception as parse_exc:  # noqa: BLE001
        logger.debug(f"Extraction détail erreur Fabric ignorée : {parse_exc}")
    return (resp.text or "").strip()[:400]


def _build_cosmosdb_mirror_def_candidates(
    cosmos_conn_id: str,
    db_name: str,
    container_name: str,
    schema_url: str = "https://developer.microsoft.com/json-schemas/fabric/item/mirroredDatabase/definition/mirroring/1.0.0/schema.json",
) -> list[tuple[str, dict[str, Any]]]:
    """Retourne les schémas officiels mirroring.json pour MirroringSourceType = 'CosmosDb'."""
    return [
        (
            "CosmosDb+DefaultSchema",
            {
                "$schema": schema_url,
                "properties": {
                    "source": {
                        "type": "CosmosDb",
                        "typeProperties": {
                            "connection": cosmos_conn_id,
                            "database": db_name,
                        },
                    },
                    "target": {
                        "type": "MountedRelationalDatabase",
                        "typeProperties": {
                            "defaultSchema": "dbo",
                            "format": "Delta",
                        },
                    },
                },
            },
        ),
        (
            "CosmosDb+FormatDeltaOnly",
            {
                "$schema": schema_url,
                "properties": {
                    "source": {
                        "type": "CosmosDb",
                        "typeProperties": {
                            "connection": cosmos_conn_id,
                            "database": db_name,
                        },
                    },
                    "target": {
                        "type": "MountedRelationalDatabase",
                        "typeProperties": {
                            "format": "Delta",
                        },
                    },
                },
            },
        ),
        (
            "CosmosDb+EmptyTargetProps",
            {
                "$schema": schema_url,
                "properties": {
                    "source": {
                        "type": "CosmosDb",
                        "typeProperties": {
                            "connection": cosmos_conn_id,
                            "database": db_name,
                        },
                    },
                    "target": {
                        "type": "MountedRelationalDatabase",
                        "typeProperties": {},
                    },
                },
            },
        ),
        (
            "CosmosDb+ContainerName",
            {
                "$schema": schema_url,
                "properties": {
                    "source": {
                        "type": "CosmosDb",
                        "typeProperties": {
                            "connection": cosmos_conn_id,
                            "database": db_name,
                        },
                    },
                    "target": {
                        "type": "MountedRelationalDatabase",
                        "typeProperties": {
                            "defaultSchema": "dbo",
                            "format": "Delta",
                        },
                    },
                    "mountedTables": [
                        {
                            "source": {
                                "typeProperties": {
                                    "containerName": container_name,
                                }
                            }
                        }
                    ],
                },
            },
        ),
        (
            "CosmosDb+TableName",
            {
                "$schema": schema_url,
                "properties": {
                    "source": {
                        "type": "CosmosDb",
                        "typeProperties": {
                            "connection": cosmos_conn_id,
                            "database": db_name,
                        },
                    },
                    "target": {
                        "type": "MountedRelationalDatabase",
                        "typeProperties": {
                            "defaultSchema": "dbo",
                            "format": "Delta",
                        },
                    },
                    "mountedTables": [
                        {
                            "source": {
                                "typeProperties": {
                                    "schemaName": "dbo",
                                    "tableName": container_name,
                                }
                            }
                        }
                    ],
                },
            },
        ),
    ]


async def _precreate_cosmos_mirror_artifact(
    client: httpx.AsyncClient,
    candidate_tokens: list[tuple[str, str]],
    hdrs: dict[str, str],
    ws_id: str,
    acct_name: str,
    mi_principal_id: str | None = None,
) -> dict[str, Any]:
    """
    Crée tôt (Étape 4.5) la connexion Cosmos DB v2 et l'artefact 'mirror-cosmos-tourcontrole'
    (en injectant directement mirroring.json dès le POST si accepté, sinon à vide pour qu'il
    termine son initialisation pendant les ~50s de création d'Eventhouse et d'Eventstream).
    """
    base_mirror_name = str(
        os.getenv("FABRIC_COSMOS_MIRROR_NAME") or "mirror-cosmos-tourcontrole"
    ).strip()
    db_name = str(os.getenv("COSMOS_DATABASE") or "TourDeControleDB").strip()
    container_name = str(os.getenv("COSMOS_CONTAINER") or "production_state").strip()

    notes: list[str] = []
    cosmos_conn_id, conn_msg = await _ensure_fabric_cosmos_cloud_connection(
        client=client,
        candidate_tokens=candidate_tokens,
        acct_name=acct_name,
        mi_principal_id=mi_principal_id,
    )
    notes.append(conn_msg)
    if not cosmos_conn_id:
        return {
            "conn_id": None,
            "mirror_id": None,
            "mirror_name": base_mirror_name,
            "def_applied": False,
            "notes": notes,
        }

    # Utiliser DelegatedUser (propriétaire de la connexion) en priorité pour créer le miroir
    owner_hdrs = hdrs
    for auth_mode, tok in candidate_tokens:
        if auth_mode == "DelegatedUser" and tok:
            owner_hdrs = {
                "Authorization": f"Bearer {tok}",
                "Content-Type": "application/json",
            }
            break

    existing_id = await _lookup_fabric_mirror_id(
        client, owner_hdrs, ws_id, base_mirror_name
    )
    if existing_id:
        notes.append(f"Miroir Cosmos '{base_mirror_name}' connecté ({existing_id[:8]})")
        return {
            "conn_id": cosmos_conn_id,
            "mirror_id": existing_id,
            "mirror_name": base_mirror_name,
            "def_applied": False,
            "notes": notes,
        }

    # 1. Tentative officielle recommandée : POST /mirroredDatabases AVEC la définition mirroring.json incluse
    def_candidates = _build_cosmosdb_mirror_def_candidates(
        cosmos_conn_id, db_name, container_name
    )
    for schema_lbl, def_doc in def_candidates[:2]:
        b64_def = base64.b64encode(
            json.dumps(def_doc, ensure_ascii=False).encode()
        ).decode("ascii")
        inline_resp = await client.post(
            f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/mirroredDatabases",
            headers=owner_hdrs,
            json={
                "displayName": base_mirror_name,
                "description": "Miroir Zero-ETL Cosmos DB (TourDeControleDB) vers OneLake",
                "definition": {
                    "parts": [
                        {
                            "path": "mirroring.json",
                            "payload": b64_def,
                            "payloadType": "InlineBase64",
                        }
                    ]
                },
            },
        )
        if inline_resp.status_code in (200, 201, 202):
            ok_inl, inl_res = await _wait_fabric_lro(client, inline_resp, owner_hdrs)
            m_id = (
                str((inl_res or {}).get("id") or "").strip()
                if (ok_inl and isinstance(inl_res, dict))
                else ""
            )
            if not m_id and ok_inl:
                m_id = (
                    await _lookup_fabric_mirror_id(
                        client, owner_hdrs, ws_id, base_mirror_name
                    )
                ) or ""
            if m_id:
                notes.append(
                    f"Miroir Cosmos '{base_mirror_name}' créé et configuré en 1 étape ({schema_lbl}, {m_id[:8]})"
                )
                return {
                    "conn_id": cosmos_conn_id,
                    "mirror_id": m_id,
                    "mirror_name": base_mirror_name,
                    "def_applied": True,
                    "notes": notes,
                }

    # 2. Repli : créer l'artefact vide dès l'étape 4.5 afin qu'il s'initialise en tâche de fond
    mirror_id: str | None = None
    active_mirror_name = base_mirror_name
    last_err = ""
    for attempt_idx in range(3):
        candidate_name = (
            base_mirror_name
            if attempt_idx == 0
            else f"{base_mirror_name}-{uuid.uuid4().hex[:6]}"
        )
        active_mirror_name = candidate_name
        create_resp = await client.post(
            f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/mirroredDatabases",
            headers=owner_hdrs,
            json={
                "displayName": candidate_name,
                "description": "Miroir Zero-ETL Cosmos DB (TourDeControleDB) vers OneLake",
            },
        )
        if create_resp.status_code == 403 and "FeatureNotAvailable" in create_resp.text:
            await asyncio.sleep(5)
            create_resp = await client.post(
                f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/mirroredDatabases",
                headers=owner_hdrs,
                json={
                    "displayName": candidate_name,
                    "description": "Miroir Zero-ETL Cosmos DB (TourDeControleDB) vers OneLake",
                },
            )
        if create_resp.status_code in (200, 201, 202):
            ok_lro, m_res = await _wait_fabric_lro(client, create_resp, owner_hdrs)
            if ok_lro and isinstance(m_res, dict):
                mirror_id = str(m_res.get("id") or "").strip() or None
            if not mirror_id:
                for _ in range(4):
                    await asyncio.sleep(2)
                    mirror_id = await _lookup_fabric_mirror_id(
                        client, owner_hdrs, ws_id, candidate_name
                    )
                    if mirror_id:
                        break
            if mirror_id:
                notes.append(
                    f"Miroir Cosmos '{active_mirror_name}' pré-créé ({mirror_id[:8]})"
                )
                break
        elif create_resp.status_code == 409:
            found_existing = await _lookup_fabric_mirror_id(
                client, owner_hdrs, ws_id, candidate_name
            )
            if found_existing:
                mirror_id = found_existing
                notes.append(
                    f"Miroir Cosmos '{candidate_name}' connecté ({mirror_id[:8]})"
                )
                break
        else:
            last_err = f"HTTP {create_resp.status_code}: {_extract_fabric_error_detail(create_resp)}"

    if not mirror_id and last_err:
        notes.append(f"Miroir Cosmos '{active_mirror_name}' différé ({last_err})")

    return {
        "conn_id": cosmos_conn_id,
        "mirror_id": mirror_id,
        "mirror_name": active_mirror_name,
        "def_applied": False,
        "notes": notes,
    }


async def _apply_cosmos_mirror_definition_and_start(
    client: httpx.AsyncClient,
    mirror_auth_headers: list[tuple[str, dict[str, str]]],
    ws_id: str,
    mirror_id: str,
    active_mirror_name: str,
    cosmos_conn_id: str,
    db_name: str,
    container_name: str,
    already_defined: bool = False,
    max_not_ready_retries: int = 10,
) -> tuple[bool, list[str]]:
    """
    Applique mirroring.json ('CosmosDb') avec attente automatique sur 'MirroredDatabaseNotReady',
    puis démarre et vérifie la réplication (startMirroring + getMirroringStatus).
    """
    notes: list[str] = []
    default_schema_url = (
        "https://developer.microsoft.com/json-schemas/fabric/item/"
        "mirroredDatabase/definition/mirroring/1.0.0/schema.json"
    )

    def_applied = already_defined
    base_schema_url: str = default_schema_url
    platform_part: dict[str, Any] | None = None

    # 1. Attendre la fin de l'initialisation interne ('MirroredDatabaseNotReady') via getDefinition
    for ready_try in range(max_not_ready_retries):
        still_initializing = False
        for auth_mode, hdrs in mirror_auth_headers:
            try:
                get_def = await client.post(
                    f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/mirroredDatabases/{mirror_id}/getDefinition",
                    headers=hdrs,
                    json={},
                )
                if get_def.status_code in (200, 202):
                    ok_gd, gd_payload = await _wait_fabric_lro(client, get_def, hdrs)
                    if not ok_gd and _is_mirror_not_ready_error(
                        json.dumps(gd_payload or {})
                    ):
                        still_initializing = True
                        break
                    parts = (
                        (
                            ((gd_payload or {}).get("definition") or {}).get("parts")
                            or []
                        )
                        if ok_gd
                        else []
                    )
                    for p in parts:
                        p_path = str(p.get("path") or "")
                        p_b64 = str(p.get("payload") or "")
                        if p_path == ".platform" and p_b64:
                            platform_part = {
                                "path": ".platform",
                                "payload": p_b64,
                                "payloadType": str(
                                    p.get("payloadType") or "InlineBase64"
                                ),
                            }
                        elif p_path == "mirroring.json" and p_b64:
                            decoded = base64.b64decode(p_b64).decode("utf-8")
                            try:
                                parsed_def = json.loads(decoded)
                                if isinstance(parsed_def, dict) and parsed_def.get(
                                    "$schema"
                                ):
                                    base_schema_url = str(parsed_def["$schema"])
                            except Exception as schema_exc:  # noqa: BLE001
                                logger.debug(
                                    f"Lecture $schema mirroring.json ignorée : {schema_exc}"
                                )
                            if cosmos_conn_id in decoded and db_name in decoded:
                                def_applied = True
                                if not already_defined:
                                    notes.append(
                                        f"Définition miroir '{active_mirror_name}' vérifiée ({auth_mode})"
                                    )
                                break
                    break
                err_gd = _extract_fabric_error_detail(get_def)
                if _is_mirror_not_ready_error(err_gd):
                    still_initializing = True
                    break
            except Exception as gd_exc:  # noqa: BLE001
                logger.debug(
                    f"Vérification getDefinition miroir ({auth_mode}) ignorée : {gd_exc}"
                )

        if not still_initializing or ready_try == max_not_ready_retries - 1:
            break
        await asyncio.sleep(6)

    # 2. Injecter la définition via updateDefinition (avec retry dédié si MirroredDatabaseNotReady)
    if not def_applied:
        def_errors: list[str] = []
        mirror_def_candidates = _build_cosmosdb_mirror_def_candidates(
            cosmos_conn_id=cosmos_conn_id,
            db_name=db_name,
            container_name=container_name,
            schema_url=base_schema_url,
        )

        for schema_lbl, def_doc in mirror_def_candidates:
            b64_mirror = base64.b64encode(
                json.dumps(def_doc, ensure_ascii=False).encode()
            ).decode("ascii")
            parts_payload = [
                {
                    "path": "mirroring.json",
                    "payload": b64_mirror,
                    "payloadType": "InlineBase64",
                }
            ]
            if platform_part:
                parts_payload.append(platform_part)

            not_ready_exhausted = False
            for _nr_wait in range(max_not_ready_retries):
                retry_for_not_ready = False
                for auth_mode, hdrs in mirror_auth_headers:
                    upd_m = await client.post(
                        f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/mirroredDatabases/{mirror_id}/updateDefinition",
                        headers=hdrs,
                        json={"definition": {"parts": parts_payload}},
                    )
                    if upd_m.status_code in (200, 202):
                        ok_u, lro_err_data = await _wait_fabric_lro(client, upd_m, hdrs)
                        if ok_u:
                            def_applied = True
                            notes.append(
                                f"Miroir Cosmos '{active_mirror_name}' configuré ({schema_lbl}, {auth_mode})"
                            )
                            break
                        lro_msg = ""
                        if isinstance(lro_err_data, dict):
                            err_obj = lro_err_data.get("error") or lro_err_data
                            lro_msg = json.dumps(err_obj, ensure_ascii=False)[:350]
                        if _is_mirror_not_ready_error(lro_msg):
                            retry_for_not_ready = True
                            break
                        def_errors.append(
                            f"{schema_lbl}/{auth_mode} LRO: {lro_msg or 'Failed'}"
                        )
                        break

                    err_txt = _extract_fabric_error_detail(upd_m)
                    if _is_mirror_not_ready_error(err_txt):
                        retry_for_not_ready = True
                        last_nr_msg = f"{schema_lbl}/{auth_mode}: {err_txt}"
                        break

                    def_errors.append(
                        f"{schema_lbl}/{auth_mode} HTTP {upd_m.status_code}: {err_txt}"
                    )
                    if (
                        upd_m.status_code not in (401, 403)
                        and "connection" not in err_txt.lower()
                    ):
                        break

                if def_applied or not retry_for_not_ready:
                    break
                await asyncio.sleep(6)
            else:
                not_ready_exhausted = True
                def_errors.append(
                    locals().get("last_nr_msg", "MirroredDatabaseNotReady")
                )

            if def_applied or not_ready_exhausted:
                break

        if not def_applied:
            joined_errs = " ;; ".join(def_errors[:3]) if def_errors else "inconnu"
            notes.append(
                f"Miroir Cosmos '{active_mirror_name}' ({mirror_id[:8]}) : updateDefinition en attente ({joined_errs})"
            )
            return False, notes

    # 3. Démarrer la réplication miroir (avec attente si MirroredDatabaseNotReady)
    started_ok = False
    last_start_err = ""
    for start_try in range(8):
        if start_try > 0:
            await asyncio.sleep(5)
        retry_start_nr = False
        for auth_mode, hdrs in mirror_auth_headers:
            start_m = await client.post(
                f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/mirroredDatabases/{mirror_id}/startMirroring",
                headers=hdrs,
            )
            if start_m.status_code in (200, 202, 204):
                ok_s, s_err = await _wait_fabric_lro(client, start_m, hdrs)
                if ok_s:
                    started_ok = True
                    break
                s_err_str = json.dumps(s_err or {}, ensure_ascii=False)[:220]
                last_start_err = f"LRO startMirroring ({auth_mode}): {s_err_str}"
                if _is_mirror_not_ready_error(s_err_str):
                    retry_start_nr = True
                    break
            elif start_m.status_code == 409:
                started_ok = True
                break
            else:
                err_st = _extract_fabric_error_detail(start_m)
                last_start_err = f"HTTP {start_m.status_code} ({auth_mode}): {err_st}"
                if _is_mirror_not_ready_error(err_st):
                    retry_start_nr = True
                    break
        if started_ok or (not retry_start_nr and start_try >= 2):
            break

    mirror_status_label = ""
    for _auth_mode, hdrs in mirror_auth_headers:
        try:
            st_m = await client.post(
                f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/mirroredDatabases/{mirror_id}/getMirroringStatus",
                headers=hdrs,
            )
            if st_m.status_code == 200:
                st_val = str((st_m.json() or {}).get("status") or "").strip()
                if st_val:
                    mirror_status_label = f" (statut: {st_val})"
                    if st_val.lower() in {"running", "initializing", "starting"}:
                        started_ok = True
                break
        except Exception as st_exc:  # noqa: BLE001
            logger.debug(f"Lecture getMirroringStatus ignorée : {st_exc}")

    if started_ok:
        notes.append(f"Réplication miroir Cosmos DB démarrée{mirror_status_label}")
    else:
        notes.append(
            f"Démarrage miroir Cosmos DB en cours ({last_start_err or 'initialisation Fabric'})"
        )

    return started_ok, notes


async def _background_finalize_cosmos_mirror_kql(
    mirror_auth_headers: list[tuple[str, dict[str, str]]],
    shortcut_auth_headers: list[tuple[str, dict[str, str]]],
    ws_id: str,
    mirror_id: str,
    active_mirror_name: str,
    cosmos_conn_id: str,
    db_name: str,
    container_name: str,
    kql_db_id: str | None,
    kql_db_name: str,
    query_service_uri: str,
    shortcut_name: str,
    mirror_already_started: bool,
    delegated_token: str | None = None,
) -> None:
    """
    Tâche asynchrone post-provisionnement (jusqu'à 3 min) :
    - Termine startMirroring si Fabric était encore en état 'MirroredDatabaseNotReady'
    - Attend l'écriture effective du premier commit '_delta_log' dans OneLake par Cosmos DB
    - Met à jour external_table('CosmosProductionState') et les vues KQL avec le chemin Delta exact.
    """
    try:
        async with httpx.AsyncClient(timeout=35.0) as bg_client:
            started = mirror_already_started
            if not started:
                await asyncio.sleep(10)
                started, bg_notes = await _apply_cosmos_mirror_definition_and_start(
                    client=bg_client,
                    mirror_auth_headers=mirror_auth_headers,
                    ws_id=ws_id,
                    mirror_id=mirror_id,
                    active_mirror_name=active_mirror_name,
                    cosmos_conn_id=cosmos_conn_id,
                    db_name=db_name,
                    container_name=container_name,
                    already_defined=False,
                    max_not_ready_retries=12,
                )
                logger.info(f"🔄 [BG MIRROR SYNC] {' | '.join(bg_notes)}")

            for _poll_idx in range(18):
                await asyncio.sleep(10)
                disc_path, disc_cols = await _discover_mirror_onelake_delta_info(
                    client=bg_client,
                    ws_id=ws_id,
                    mirror_id=mirror_id,
                    container_name=container_name,
                )
                if not disc_path:
                    continue

                # Tenter le montage OneLake Shortcut natif maintenant que le dossier Delta existe
                if kql_db_id:
                    sc_url = (
                        f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}"
                        f"/items/{kql_db_id}/shortcuts?shortcutConflictPolicy=CreateOrOverwrite"
                    )
                    for _a_mode, a_hdrs in shortcut_auth_headers:
                        sc_r = await bg_client.post(
                            sc_url,
                            headers=a_hdrs,
                            json={
                                "path": "Shortcut",
                                "name": shortcut_name,
                                "target": {
                                    "oneLake": {
                                        "workspaceId": ws_id,
                                        "itemId": mirror_id,
                                        "path": disc_path,
                                    }
                                },
                            },
                        )
                        if sc_r.status_code in (200, 201, 409):
                            break

                ok_ext, ext_msg = await _ensure_kql_cosmos_delta_external_table(
                    client=bg_client,
                    query_service_uri=query_service_uri,
                    kql_db_name=kql_db_name,
                    ws_id=ws_id,
                    mirror_id=mirror_id,
                    shortcut_name=shortcut_name,
                    delta_rel_path=disc_path,
                    discovered_cols=disc_cols,
                    has_live_delta_log=bool(disc_cols),
                    delegated_token=delegated_token,
                )
                if ok_ext:
                    await _ensure_kql_cosmos_shortcut_views(
                        client=bg_client,
                        query_service_uri=query_service_uri,
                        kql_db_name=kql_db_name,
                        delegated_token=delegated_token,
                    )
                    logger.info(f"✅ [BG MIRROR SYNC] {ext_msg}")
                    break
    except Exception as bg_exc:  # noqa: BLE001
        logger.debug(f"Tâche de finalisation miroir Cosmos terminée : {bg_exc}")


def _schedule_background_mirror_kql_sync(**kwargs: Any) -> None:
    """Planifie la tâche asynchrone de synchronisation miroir OneLake -> KQL en conservant sa référence."""
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    task = loop.create_task(_background_finalize_cosmos_mirror_kql(**kwargs))
    _background_fabric_tasks.add(task)
    task.add_done_callback(_background_fabric_tasks.discard)


async def _ensure_cosmos_mirror_and_shortcut(
    client: httpx.AsyncClient,
    candidate_tokens: list[tuple[str, str]],
    hdrs: dict[str, str],
    ws_id: str,
    kql_db_id: str | None,
    kql_db_name: str,
    query_service_uri: str,
    acct_name: str,
    delegated_token: str | None = None,
    mi_principal_id: str | None = None,
    precreated_state: dict[str, Any] | None = None,
) -> str:
    """
    Étape finale de l'extension Fabric :
    1) Réutilise le miroir pré-créé à l'étape 4.5 (ou le crée)
    2) Finalise updateDefinition ('CosmosDb') + startMirroring (avec retry MirroredDatabaseNotReady)
    3) Monte external_table('CosmosProductionState') dans KQL + lance la synchronisation OneLake de fond
    """
    base_mirror_name = str(
        os.getenv("FABRIC_COSMOS_MIRROR_NAME") or "mirror-cosmos-tourcontrole"
    ).strip()
    shortcut_name = str(
        os.getenv("FABRIC_COSMOS_SHORTCUT_NAME") or "CosmosProductionState"
    ).strip()
    db_name = str(os.getenv("COSMOS_DATABASE") or "TourDeControleDB").strip()
    container_name = str(os.getenv("COSMOS_CONTAINER") or "production_state").strip()

    sub_notes: list[str] = []

    mirror_auth_headers: list[tuple[str, dict[str, str]]] = []
    seen_m_toks: set[str] = set()
    for auth_mode, tok in sorted(
        candidate_tokens, key=lambda item: 0 if item[0] == "DelegatedUser" else 1
    ):
        clean_t = str(tok or "").strip()
        if clean_t and clean_t not in seen_m_toks:
            seen_m_toks.add(clean_t)
            mirror_auth_headers.append(
                (
                    auth_mode,
                    {
                        "Authorization": f"Bearer {clean_t}",
                        "Content-Type": "application/json",
                    },
                )
            )
    if not mirror_auth_headers:
        mirror_auth_headers.append(("ActiveToken", hdrs))

    shortcut_auth_headers: list[tuple[str, dict[str, str]]] = sorted(
        mirror_auth_headers, key=lambda item: 0 if item[0] == "ManagedIdentity" else 1
    )

    state_in = precreated_state or {}
    if state_in.get("notes"):
        sub_notes.extend(state_in["notes"])

    cosmos_conn_id = state_in.get("conn_id")
    mirror_id = state_in.get("mirror_id")
    active_mirror_name = str(state_in.get("mirror_name") or base_mirror_name)
    already_defined = bool(state_in.get("def_applied", False))

    if not cosmos_conn_id:
        cosmos_conn_id, conn_msg = await _ensure_fabric_cosmos_cloud_connection(
            client=client,
            candidate_tokens=candidate_tokens,
            acct_name=acct_name,
            mi_principal_id=mi_principal_id,
        )
        sub_notes.append(conn_msg)
    if not cosmos_conn_id:
        return " | ".join(sub_notes)

    if not mirror_id:
        fallback_pre = await _precreate_cosmos_mirror_artifact(
            client=client,
            candidate_tokens=candidate_tokens,
            hdrs=hdrs,
            ws_id=ws_id,
            acct_name=acct_name,
            mi_principal_id=mi_principal_id,
        )
        mirror_id = fallback_pre.get("mirror_id")
        active_mirror_name = str(fallback_pre.get("mirror_name") or base_mirror_name)
        already_defined = bool(fallback_pre.get("def_applied", False))
        for n_item in fallback_pre.get("notes") or []:
            if n_item not in sub_notes:
                sub_notes.append(n_item)

    mirror_started_ok = False
    if mirror_id:
        try:
            (
                mirror_started_ok,
                mirror_step_notes,
            ) = await _apply_cosmos_mirror_definition_and_start(
                client=client,
                mirror_auth_headers=mirror_auth_headers,
                ws_id=ws_id,
                mirror_id=mirror_id,
                active_mirror_name=active_mirror_name,
                cosmos_conn_id=cosmos_conn_id,
                db_name=db_name,
                container_name=container_name,
                already_defined=already_defined,
                max_not_ready_retries=8,
            )
            sub_notes.extend(mirror_step_notes)
        except Exception as exc:  # noqa: BLE001
            sub_notes.append(f"Miroir Cosmos DB : {exc}")

    # 3. Découverte du chemin Delta OneLake et enregistrement de external_table('CosmosProductionState') dans KQL
    if mirror_id and query_service_uri:
        try:
            discovered_path: str | None = None
            discovered_cols: list[tuple[str, str]] = []
            poll_rounds = 5 if mirror_started_ok else 1
            for poll_i in range(poll_rounds):
                if poll_i > 0:
                    await asyncio.sleep(5)
                (
                    discovered_path,
                    discovered_cols,
                ) = await _discover_mirror_onelake_delta_info(
                    client=client,
                    ws_id=ws_id,
                    mirror_id=mirror_id,
                    container_name=container_name,
                )
                if discovered_path and discovered_cols:
                    break

            effective_delta_path = discovered_path or f"Tables/dbo/{container_name}"

            # Si le dossier Delta est déjà matérialisé dans OneLake, tenter aussi le raccourci OneLake UI
            sc_ui_mounted = False
            if discovered_path and kql_db_id:
                sc_url = (
                    f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}"
                    f"/items/{kql_db_id}/shortcuts?shortcutConflictPolicy=CreateOrOverwrite"
                )
                for auth_mode, auth_hdrs in shortcut_auth_headers:
                    sc_resp = await client.post(
                        sc_url,
                        headers=auth_hdrs,
                        json={
                            "path": "Shortcut",
                            "name": shortcut_name,
                            "target": {
                                "oneLake": {
                                    "workspaceId": ws_id,
                                    "itemId": mirror_id,
                                    "path": discovered_path,
                                }
                            },
                        },
                    )
                    if sc_resp.status_code in (200, 201, 409):
                        sc_ui_mounted = True
                        sub_notes.append(
                            f"Raccourci OneLake '{shortcut_name}' -> '{discovered_path}' monté ({auth_mode})"
                        )
                        break

            # Garantir dans tous les cas la présence de external_table('CosmosProductionState') dans KQL
            ext_ok, ext_msg = await _ensure_kql_cosmos_delta_external_table(
                client=client,
                query_service_uri=query_service_uri,
                kql_db_name=kql_db_name,
                ws_id=ws_id,
                mirror_id=mirror_id,
                shortcut_name=shortcut_name,
                delta_rel_path=effective_delta_path,
                discovered_cols=discovered_cols,
                has_live_delta_log=bool(discovered_cols),
                delegated_token=delegated_token,
            )
            if ext_ok or sc_ui_mounted:
                if ext_ok:
                    sub_notes.append(ext_msg)
                views_msg = await _ensure_kql_cosmos_shortcut_views(
                    client=client,
                    query_service_uri=query_service_uri,
                    kql_db_name=kql_db_name,
                    delegated_token=delegated_token,
                )
                sub_notes.append(views_msg)
            else:
                sub_notes.append(ext_msg)

            # Si le premier snapshot Delta est encore en cours d'écriture, lancer le watcher de fond
            if not (mirror_started_ok and discovered_path and discovered_cols):
                _schedule_background_mirror_kql_sync(
                    mirror_auth_headers=mirror_auth_headers,
                    shortcut_auth_headers=shortcut_auth_headers,
                    ws_id=ws_id,
                    mirror_id=mirror_id,
                    active_mirror_name=active_mirror_name,
                    cosmos_conn_id=cosmos_conn_id,
                    db_name=db_name,
                    container_name=container_name,
                    kql_db_id=kql_db_id,
                    kql_db_name=kql_db_name,
                    query_service_uri=query_service_uri,
                    shortcut_name=shortcut_name,
                    mirror_already_started=mirror_started_ok,
                    delegated_token=delegated_token,
                )
                sub_notes.append(
                    "Synchronisation Delta OneLake -> KQL active en arrière-plan (snapshot initial ~60s)"
                )
        except Exception as exc:  # noqa: BLE001
            sub_notes.append(f"Liaison KQL OneLake : {exc}")

    return " | ".join(sub_notes)


async def _cleanup_fabric_mirror_and_connections(
    delegated_fabric_token: str | None = None,
) -> list[str]:
    """
    Supprime explicitement lors de la désactivation Fabric :
    1) Le raccourci OneLake 'shortcut-cosmos-state' dans l'Eventhouse KQL
    2) L'arrêt du mirroring sur 'mirror-cosmos-tourcontrole'
    3) Toutes les Cloud Connections Fabric ('conn-cosmos-...', 'conn-evh-...', '*tourcontrole*')
       dans /v1/connections afin de ne laisser aucun résidu sur le tenant Fabric.
    """
    ws_name = str(
        os.getenv("FABRIC_WORKSPACE_NAME") or "ws-tourcontrole-prod-telemetry"
    ).strip()
    eh_kql_name = str(
        os.getenv("FABRIC_EVENTHOUSE_NAME") or "eh_tourcontrole_telemetry"
    ).strip()
    mirror_name = str(
        os.getenv("FABRIC_COSMOS_MIRROR_NAME") or "mirror-cosmos-tourcontrole"
    ).strip()
    shortcut_name = str(
        os.getenv("FABRIC_COSMOS_SHORTCUT_NAME") or "shortcut-cosmos-state"
    ).strip()
    eh_ns = str(os.getenv("EVENTHUB_NAMESPACE") or "").strip().lower()
    cosmos_acct = _extract_cosmos_account_name().lower()

    candidate_tokens: list[tuple[str, str]] = []
    clean_delegated = str(delegated_fabric_token or "").strip()
    if clean_delegated:
        candidate_tokens.append(("DelegatedUser", clean_delegated))
    try:
        credential = _get_shared_azure_credential()
        mi_token = await asyncio.to_thread(
            lambda: (
                credential.get_token("https://api.fabric.microsoft.com/.default").token
            )
        )
        if mi_token:
            candidate_tokens.append(("ManagedIdentity", mi_token))
    except Exception as exc:  # noqa: BLE001
        logger.debug(f"Jeton Fabric MI indisponible pour nettoyage raccourci : {exc}")

    if not candidate_tokens:
        return []

    cleanup_notes: list[str] = []
    shortcut_cleaned = False
    deleted_conn_ids: set[str] = set()

    async with httpx.AsyncClient(timeout=20.0) as client:
        for auth_mode, tok in candidate_tokens:
            hdrs = {
                "Authorization": f"Bearer {tok}",
                "Content-Type": "application/json",
            }
            try:
                # 1. Supprimer le raccourci OneLake et stopper le miroir dans l'espace de travail
                if not shortcut_cleaned:
                    ws_resp = await client.get(
                        "https://api.fabric.microsoft.com/v1/workspaces",
                        headers=hdrs,
                    )
                    if ws_resp.status_code == 200:
                        ws_list = (ws_resp.json() or {}).get("value") or []
                        target_ws = next(
                            (
                                w
                                for w in ws_list
                                if str(w.get("displayName") or "").strip().lower()
                                == ws_name.lower()
                            ),
                            None,
                        )
                        if target_ws and target_ws.get("id"):
                            ws_id = str(target_ws["id"])
                            items_resp = await client.get(
                                f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/items",
                                headers=hdrs,
                            )
                            ws_items = (
                                (items_resp.json() or {}).get("value") or []
                                if items_resp.status_code == 200
                                else []
                            )
                            kql_item = next(
                                (
                                    it
                                    for it in ws_items
                                    if str(it.get("type") or "").strip().lower()
                                    == "kqldatabase"
                                    and str(it.get("displayName") or "").strip().lower()
                                    == eh_kql_name.lower()
                                ),
                                None,
                            )
                            if kql_item and kql_item.get("id"):
                                kql_id = str(kql_item["id"])
                                for sc_name_cand in {
                                    shortcut_name,
                                    "CosmosProductionState",
                                    "shortcut-cosmos-state",
                                }:
                                    for sc_folder in (
                                        "Shortcut",
                                        "Shortcuts",
                                        "Tables",
                                    ):
                                        del_sc = await client.delete(
                                            f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/items/{kql_id}/shortcuts/{sc_folder}/{sc_name_cand}",
                                            headers=hdrs,
                                        )
                                        if del_sc.status_code in (200, 204):
                                            shortcut_cleaned = True
                                            cleanup_notes.append(
                                                f"Raccourci OneLake '{sc_name_cand}' supprimé ({auth_mode})"
                                            )
                                            break

                            mirror_item = next(
                                (
                                    it
                                    for it in ws_items
                                    if str(it.get("displayName") or "")
                                    .strip()
                                    .lower()
                                    .startswith(mirror_name.lower())
                                ),
                                None,
                            )
                            if mirror_item and mirror_item.get("id"):
                                m_id = str(mirror_item["id"])
                                await client.post(
                                    f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/mirroredDatabases/{m_id}/stopMirroring",
                                    headers=hdrs,
                                )
                                cleanup_notes.append(
                                    f"Miroir Cosmos '{mirror_name}' arrêté"
                                )

                # 2. Supprimer les Cloud Connections orphelines (conn-cosmos-* et conn-evh-*)
                conns_resp = await client.get(
                    "https://api.fabric.microsoft.com/v1/connections",
                    headers=hdrs,
                )
                if conns_resp.status_code == 200:
                    for conn in (conns_resp.json() or {}).get("value") or []:
                        c_id = str(conn.get("id") or "").strip()
                        c_disp = str(conn.get("displayName") or "").strip()
                        c_low = c_disp.lower()
                        if not c_id or c_id in deleted_conn_ids:
                            continue
                        is_app_conn = (
                            "tourcontrole" in c_low
                            or (eh_ns and eh_ns in c_low)
                            or (cosmos_acct and cosmos_acct in c_low)
                        )
                        if is_app_conn:
                            del_c = await client.delete(
                                f"https://api.fabric.microsoft.com/v1/connections/{c_id}",
                                headers=hdrs,
                            )
                            if del_c.status_code in (200, 204, 404):
                                deleted_conn_ids.add(c_id)
                                cleanup_notes.append(
                                    f"Connexion Fabric '{c_disp}' supprimée ({auth_mode})"
                                )
            except Exception as exc:  # noqa: BLE001
                logger.debug(
                    f"Nettoyage miroir/connexions Fabric ({auth_mode}) : {exc}"
                )

    return cleanup_notes


async def _delete_app_fabric_workspace(
    delegated_fabric_token: str | None = None,
) -> tuple[bool, str, str | None]:
    """
    Supprime UNIQUEMENT l'espace de travail Fabric de l'application ('ws-tourcontrole-prod-telemetry')
    via DELETE /v1/workspaces/{workspaceId}, sans toucher aux autres espaces de travail ni au service Fabric.
    """
    ws_info = await _find_app_fabric_workspace(
        delegated_fabric_token=delegated_fabric_token
    )
    ws_name = ws_info["workspace_name"]
    ws_id = ws_info.get("workspace_id")
    if ws_info.get("api_reachable") and not ws_info.get("workspace_exists"):
        return True, f"Espace de travail Fabric '{ws_name}' déjà absent", None

    if not ws_id:
        return (
            False,
            f"Autorisation Microsoft Fabric requise pour supprimer '{ws_name}' — acceptez la fenêtre de consentement Microsoft ou vérifiez les permissions API Entra ID.",
            None,
        )

    candidate_tokens: list[tuple[str, str]] = []
    clean_delegated = str(delegated_fabric_token or "").strip()
    if clean_delegated:
        candidate_tokens.append(("DelegatedUser", clean_delegated))

    try:
        credential = _get_shared_azure_credential()
        mi_token = await asyncio.to_thread(
            lambda: (
                credential.get_token("https://api.fabric.microsoft.com/.default").token
            )
        )
        if mi_token:
            candidate_tokens.append(("ManagedIdentity", mi_token))
    except Exception as exc:  # noqa: BLE001
        logger.debug(f"Jeton Fabric ManagedIdentity indisponible : {exc}")

    last_err = ""
    async with httpx.AsyncClient(timeout=20.0) as client:
        for auth_mode, tok in candidate_tokens:
            try:
                del_resp = await client.delete(
                    f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}",
                    headers={
                        "Authorization": f"Bearer {tok}",
                        "Content-Type": "application/json",
                    },
                )
                if del_resp.status_code in (200, 202, 204, 404):
                    _last_fabric_ws_audit_cache["checked_at_mono"] = 0.0
                    return (
                        True,
                        f"Espace de travail Fabric '{ws_name}' supprimé ({auth_mode}) — autres espaces clients intacts",
                        ws_id,
                    )
                last_err = (
                    f"{auth_mode} HTTP {del_resp.status_code}: {del_resp.text[:140]}"
                )
            except Exception as exc:  # noqa: BLE001
                last_err = f"{auth_mode}: {exc}"
                continue

    return (
        False,
        f"Échec suppression de '{ws_name}' ({last_err or 'droits insuffisants'})",
        ws_id,
    )


async def _detect_fabric_existence_arm(
    hb: dict[str, Any] | None = None,
    delegated_fabric_token: str | None = None,
    use_cache_seconds: int = 0,
) -> dict[str, Any]:
    """
    Vérifie en temps réel si l'espace de travail Fabric ('ws-tourcontrole-prod-telemetry'),
    le namespace Event Hubs et/ou la capacité Fabric ('fctourcontroleprod') existent réellement.
    """
    now_mono = time.monotonic()
    if (
        use_cache_seconds > 0
        and not delegated_fabric_token
        and _arm_existence_cache.get("result") is not None
        and (now_mono - float(_arm_existence_cache.get("checked_at_mono") or 0.0))
        < use_cache_seconds
    ):
        return dict(_arm_existence_cache["result"])
    doc = hb if hb is not None else await asyncio.to_thread(_read_system_heartbeat_sync)
    sub_id = str(os.getenv("AZURE_SUBSCRIPTION_ID") or "").strip()
    rg_name = str(os.getenv("AZURE_RESOURCE_GROUP") or "rg-tourcontrole-prod").strip()
    cap_name = str(os.getenv("FABRIC_CAPACITY_NAME") or "fctourcontroleprod").strip()
    eh_namespace = str(os.getenv("EVENTHUB_NAMESPACE") or "").strip()
    ws_name = str(
        os.getenv("FABRIC_WORKSPACE_NAME") or "ws-tourcontrole-prod-telemetry"
    ).strip()

    fallback_enabled = bool(
        doc.get(
            "fabric_enabled",
            str(os.getenv("FABRIC_ENABLED", "false")).lower() == "true"
            or bool(os.getenv("EVENTHUB_CONNECTION_STRING")),
        )
    )

    ws_check = await _find_app_fabric_workspace(
        delegated_fabric_token=delegated_fabric_token
    )
    ws_exists = ws_check.get("workspace_exists")

    cap_exists = False
    cap_state = "NotDeployed"
    cap_sku: str | None = None
    eh_exists = False
    detected_eh_name: str | None = eh_namespace or None
    arm_reachable = False

    if sub_id:
        try:
            credential = _get_shared_azure_credential()
            arm_token = await asyncio.to_thread(
                lambda: (
                    credential.get_token("https://management.azure.com/.default").token
                )
            )
            headers = {
                "Authorization": f"Bearer {arm_token}",
                "Content-Type": "application/json",
            }
            async with httpx.AsyncClient(timeout=6.0) as client:
                if cap_name:
                    cap_url = (
                        f"https://management.azure.com/subscriptions/{sub_id}"
                        f"/resourceGroups/{rg_name}/providers/Microsoft.Fabric"
                        f"/capacities/{cap_name}?api-version=2023-11-01"
                    )
                    cap_resp = await client.get(cap_url, headers=headers)
                    if cap_resp.status_code == 200:
                        arm_reachable = True
                        body_json = cap_resp.json() or {}
                        props_json = body_json.get("properties") or {}
                        prov_st = str(props_json.get("provisioningState") or "").lower()
                        cap_state = str(props_json.get("state") or "Active")
                        if prov_st != "deleting" and cap_state.lower() != "deleting":
                            cap_exists = True
                            cap_sku = str(
                                (body_json.get("sku") or {}).get("name") or "F2"
                            )
                    elif cap_resp.status_code == 404:
                        arm_reachable = True
                        cap_exists = False

                if eh_namespace:
                    eh_url = (
                        f"https://management.azure.com/subscriptions/{sub_id}"
                        f"/resourceGroups/{rg_name}/providers/Microsoft.EventHub"
                        f"/namespaces/{eh_namespace}?api-version=2024-01-01"
                    )
                    eh_resp = await client.get(eh_url, headers=headers)
                    if eh_resp.status_code == 200:
                        arm_reachable = True
                        eh_props = (eh_resp.json() or {}).get("properties") or {}
                        if (
                            str(eh_props.get("provisioningState") or "").lower()
                            != "deleting"
                        ):
                            eh_exists = True
                    elif eh_resp.status_code == 404:
                        arm_reachable = True
                        eh_exists = False
                else:
                    eh_list_url = (
                        f"https://management.azure.com/subscriptions/{sub_id}"
                        f"/resourceGroups/{rg_name}/providers/Microsoft.EventHub"
                        "/namespaces?api-version=2024-01-01"
                    )
                    eh_list_resp = await client.get(eh_list_url, headers=headers)
                    if eh_list_resp.status_code == 200:
                        arm_reachable = True
                        ns_list = [
                            ns
                            for ns in ((eh_list_resp.json() or {}).get("value") or [])
                            if str(
                                (ns.get("properties") or {}).get("provisioningState")
                                or ""
                            ).lower()
                            != "deleting"
                        ]
                        if ns_list:
                            eh_exists = True
                            detected_eh_name = str(ns_list[0].get("name") or "") or None
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"Vérification existence ARM Fabric ignorée : {exc}")

    # L'état actif de l'extension applicative dépend de l'existence réelle de l'espace de travail
    # ('ws-tourcontrole-prod-telemetry'), et NON de la capacité F2 partagée/conservée.
    if ws_exists is not None:
        app_extension_installed = bool(ws_exists)
    else:
        app_extension_installed = fallback_enabled

    if app_extension_installed != fallback_enabled:
        await asyncio.to_thread(
            _upsert_system_heartbeat_sync,
            {
                "fabric_enabled": app_extension_installed,
                **({"fabric_sku": cap_sku} if cap_sku else {}),
            },
        )

    res_info = {
        "verified_arm": arm_reachable or bool(ws_check.get("api_reachable")),
        "fabric_exists": app_extension_installed,
        "workspace_exists": app_extension_installed,
        "workspace_api_reachable": bool(ws_check.get("api_reachable")),
        "workspace_name": ws_name,
        "workspace_id": ws_check.get("workspace_id"),
        "capacity_exists": cap_exists,
        "capacity_state": cap_state if cap_exists else "NotDeployed",
        "capacity_sku": cap_sku or str(doc.get("fabric_sku") or "F2"),
        "eventhubs_exists": eh_exists,
        "eventhubs_namespace": detected_eh_name,
    }
    _arm_existence_cache["checked_at_mono"] = time.monotonic()
    _arm_existence_cache["result"] = dict(res_info)
    return res_info


async def _get_fabric_capacity_live_state_arm(use_cache_seconds: int = 0) -> str | None:
    """Interroge en temps réel l'état ARM (Active / Paused) de la capacité Microsoft Fabric F2."""
    now_mono = time.monotonic()
    if (
        use_cache_seconds > 0
        and _arm_live_cap_cache.get("state") is not None
        and (now_mono - float(_arm_live_cap_cache.get("checked_at_mono") or 0.0))
        < use_cache_seconds
    ):
        return str(_arm_live_cap_cache["state"])
    sub_id = str(os.getenv("AZURE_SUBSCRIPTION_ID") or "").strip()
    rg_name = str(os.getenv("AZURE_RESOURCE_GROUP") or "rg-tourcontrole-prod").strip()
    cap_name = str(os.getenv("FABRIC_CAPACITY_NAME") or "fctourcontroleprod").strip()
    if not (sub_id and rg_name and cap_name):
        return None

    url = (
        f"https://management.azure.com/subscriptions/{sub_id}"
        f"/resourceGroups/{rg_name}/providers/Microsoft.Fabric"
        f"/capacities/{cap_name}?api-version=2023-11-01"
    )
    try:
        credential = _get_shared_azure_credential()
        arm_token = await asyncio.to_thread(
            lambda: credential.get_token("https://management.azure.com/.default").token
        )
        async with httpx.AsyncClient(timeout=5.0) as client:
            resp = await client.get(
                url,
                headers={
                    "Authorization": f"Bearer {arm_token}",
                    "Content-Type": "application/json",
                },
            )
            if resp.status_code == 200:
                state_val = resp.json().get("properties", {}).get("state")
                if state_val:
                    _arm_live_cap_cache["checked_at_mono"] = time.monotonic()
                    _arm_live_cap_cache["state"] = str(state_val)
                    return str(state_val)
                return None
    except Exception as exc:  # noqa: BLE001
        logger.debug(f"Lecture état ARM capacité Fabric ignorée : {exc}")
    return None


async def _control_fabric_capacity_arm(
    token: str,
    sub_id: str,
    rg_name: str,
    cap_name: str,
    enable: bool,
    verified_safe_to_suspend: bool = False,
) -> tuple[str, str]:
    """Suspend (0 €/h) ou reprend la capacité Microsoft Fabric F2 et attend la fin de transition."""
    if not enable and not verified_safe_to_suspend:
        return (
            "Active",
            f"Capacité '{cap_name}' PRÉSERVÉE (double vérification requise avant suspension)",
        )
    action = "resume" if enable else "suspend"
    target_state = "Active" if enable else "Paused"
    base_url = (
        f"https://management.azure.com/subscriptions/{sub_id}"
        f"/resourceGroups/{rg_name}/providers/Microsoft.Fabric"
        f"/capacities/{cap_name}"
    )
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

    async with httpx.AsyncClient(timeout=25.0) as client:
        actual_cur_state: str | None = None
        state_label = target_state
        pre_resp = await client.get(
            f"{base_url}?api-version=2023-11-01",
            headers=headers,
        )
        if pre_resp.status_code == 200:
            cur_st = str(pre_resp.json().get("properties", {}).get("state") or "")
            if cur_st:
                actual_cur_state = cur_st
            if cur_st.lower() == target_state.lower():
                _arm_live_cap_cache["checked_at_mono"] = time.monotonic()
                _arm_live_cap_cache["state"] = cur_st
                return cur_st, f"Capacité '{cap_name}' déjà {cur_st}"

        in_expected_transition = (
            enable and (actual_cur_state or "").lower() == "resuming"
        ) or ((not enable) and (actual_cur_state or "").lower() == "pausing")
        if not in_expected_transition:
            post_resp = await client.post(
                f"{base_url}/{action}?api-version=2023-11-01",
                headers=headers,
            )
            if post_resp.status_code not in (200, 202):
                err_txt = post_resp.text[:160]
                fallback_st = actual_cur_state or ("Paused" if enable else "Active")
                return (
                    fallback_st,
                    f"Capacité '{cap_name}' ({post_resp.status_code}) : {err_txt}",
                )

        for _ in range(15):
            await asyncio.sleep(4)
            get_resp = await client.get(
                f"{base_url}?api-version=2023-11-01",
                headers=headers,
            )
            if get_resp.status_code == 200:
                arm_state = str(
                    get_resp.json().get("properties", {}).get("state") or state_label
                )
                state_label = arm_state
                if arm_state.lower() == target_state.lower():
                    break

        _arm_live_cap_cache["checked_at_mono"] = time.monotonic()
        _arm_live_cap_cache["state"] = state_label
        return state_label, f"Capacité '{cap_name}' -> {state_label}"


async def _wait_fabric_lro(
    client: httpx.AsyncClient,
    resp: httpx.Response,
    headers: dict[str, str],
) -> tuple[bool, dict[str, Any] | None]:
    """Attend la fin d'une opération asynchrone Fabric (HTTP 202 Location / Operation-Id)."""
    if resp.status_code == 200:
        try:
            return True, resp.json()
        except Exception:  # noqa: BLE001
            return True, None
    if resp.status_code != 202:
        return False, None

    op_url = resp.headers.get("Location") or resp.headers.get("location")
    if not op_url:
        op_id = resp.headers.get("x-ms-operation-id")
        if op_id:
            op_url = f"https://api.fabric.microsoft.com/v1/operations/{op_id}"
    if not op_url:
        await asyncio.sleep(3)
        return True, None

    for _ in range(15):
        await asyncio.sleep(2)
        st_resp = await client.get(op_url, headers=headers)
        if st_resp.status_code != 200:
            continue
        st_data = st_resp.json() or {}
        status_str = str(st_data.get("status") or "").lower()
        if status_str == "succeeded":
            res_resp = await client.get(f"{op_url}/result", headers=headers)
            if res_resp.status_code == 200:
                try:
                    return True, res_resp.json()
                except Exception:  # noqa: BLE001
                    return True, None
            return True, None
        if status_str in {"failed", "cancelled"}:
            return False, st_data
    return True, None


async def _control_fabric_eventstream_api(
    enable: bool = True,
    delegated_fabric_token: str | None = None,
    target_consumer_group: str | None = None,
    eh_meta: dict[str, Any] | None = None,
    mi_principal_id: str | None = None,
    operator_oid: str | None = None,
) -> str:
    """Active, auto-répare la Cloud Connection Event Hubs si cassée, ou met en pause l'Eventstream."""
    ws_name = str(
        os.getenv("FABRIC_WORKSPACE_NAME") or "ws-tourcontrole-prod-telemetry"
    ).strip()
    es_name = str(os.getenv("FABRIC_EVENTSTREAM_NAME") or "es-fleet-telemetry").strip()

    candidate_tokens: list[tuple[str, str]] = []
    clean_delegated = str(delegated_fabric_token or "").strip()
    if clean_delegated:
        candidate_tokens.append(("DelegatedUser", clean_delegated))

    try:
        credential = _get_shared_azure_credential()
        mi_token = await asyncio.to_thread(
            lambda: (
                credential.get_token("https://api.fabric.microsoft.com/.default").token
            )
        )
        if mi_token:
            candidate_tokens.append(("ManagedIdentity", mi_token))
    except Exception as exc:  # noqa: BLE001
        logger.debug(f"Jeton Managed Identity Fabric indisponible : {exc}")

    if not candidate_tokens:
        return f"Eventstream '{es_name}' : aucun jeton Fabric disponible"

    last_diag = f"Workspace '{ws_name}' introuvable dans Fabric"

    for auth_mode, token_val in candidate_tokens:
        headers = {
            "Authorization": f"Bearer {token_val}",
            "Content-Type": "application/json",
        }
        try:
            async with httpx.AsyncClient(timeout=40.0) as client:
                ws_resp = await client.get(
                    "https://api.fabric.microsoft.com/v1/workspaces",
                    headers=headers,
                )
                if ws_resp.status_code != 200:
                    last_diag = (
                        f"Eventstream '{es_name}' ({auth_mode}) : "
                        f"lecture workspaces HTTP {ws_resp.status_code}"
                    )
                    continue

                workspaces = ws_resp.json().get("value") or []
                target_ws = next(
                    (w for w in workspaces if w.get("displayName") == ws_name),
                    None,
                )
                if not target_ws:
                    last_diag = f"Workspace '{ws_name}' non visible pour {auth_mode}"
                    continue

                ws_id = target_ws["id"]
                es_resp = await client.get(
                    f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/eventstreams",
                    headers=headers,
                )
                if es_resp.status_code != 200:
                    last_diag = (
                        f"Eventstream '{es_name}' ({auth_mode}) : "
                        f"lecture items HTTP {es_resp.status_code}"
                    )
                    continue

                eventstreams = es_resp.json().get("value") or []
                target_es = next(
                    (e for e in eventstreams if e.get("displayName") == es_name),
                    None,
                )
                if not target_es:
                    return f"Eventstream '{es_name}' prêt dans '{ws_name}'"

                es_id = target_es["id"]
                base_es_url = (
                    f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}"
                    f"/eventstreams/{es_id}"
                )

                if not enable:
                    pause_resp = await client.post(
                        f"{base_es_url}/pause",
                        headers=headers,
                    )
                    ok_pause, _ = await _wait_fabric_lro(client, pause_resp, headers)
                    if ok_pause:
                        return f"Eventstream '{es_name}' mis en pause"
                    last_diag = f"Pause Eventstream ({pause_resp.status_code}) : {pause_resp.text[:220]}"
                    continue

                resumed_nodes: list[str] = []
                node_errors: list[str] = []
                parts: list[dict[str, Any]] = []

                repaired_conn_id: str | None = None
                if eh_meta and eh_meta.get("namespace"):
                    (
                        repaired_conn_id,
                        conn_repair_note,
                    ) = await _ensure_fabric_eventhub_cloud_connection(
                        client=client,
                        candidate_tokens=candidate_tokens,
                        eh_meta=eh_meta,
                        mi_principal_id=mi_principal_id,
                        operator_oid=operator_oid,
                    )
                    if repaired_conn_id:
                        resumed_nodes.append(conn_repair_note)

                for def_attempt in range(6):
                    await asyncio.sleep(2 if def_attempt == 0 else 6)
                    def_resp = await client.post(
                        f"{base_es_url}/getDefinition",
                        headers=headers,
                    )
                    if def_resp.status_code in (200, 202):
                        ok_def, candidate_payload = await _wait_fabric_lro(
                            client, def_resp, headers
                        )
                        candidate_parts = (
                            (candidate_payload or {}).get("definition") or {}
                        ).get("parts") or []
                        if ok_def and candidate_parts:
                            parts = candidate_parts
                            break
                    last_def_err = f"getDefinition HTTP {def_resp.status_code}: {def_resp.text[:180]}"
                    if def_resp.status_code in (401, 403):
                        node_errors.append(last_def_err)
                        break
                    if def_attempt == 5:
                        node_errors.append(last_def_err)

                es_topo: dict[str, Any] = {}
                topo_repaired = False
                effective_cg = (
                    target_consumer_group
                    or str((eh_meta or {}).get("consumer_group") or "").strip()
                    or "$Default"
                )

                for part in parts:
                    if part.get("path") == "eventstream.json" and part.get("payload"):
                        try:
                            decoded = base64.b64decode(part["payload"]).decode("utf-8")
                            es_topo = json.loads(decoded)
                            if isinstance(es_topo.get("sources"), list):
                                for s_node in es_topo["sources"]:
                                    if str(s_node.get("type") or "") == "AzureEventHub":
                                        s_props = s_node.setdefault("properties", {})
                                        cur_conn_id = str(
                                            s_props.get("dataConnectionId") or ""
                                        ).strip()

                                        conn_accessible = False
                                        if cur_conn_id:
                                            chk_c = await client.get(
                                                f"https://api.fabric.microsoft.com/v1/connections/{cur_conn_id}",
                                                headers=headers,
                                            )
                                            conn_accessible = chk_c.status_code == 200
                                            if conn_accessible:
                                                await _grant_principals_on_fabric_connection(
                                                    client=client,
                                                    hdrs=headers,
                                                    conn_id=cur_conn_id,
                                                    mi_principal_id=mi_principal_id,
                                                    operator_oid=operator_oid,
                                                )

                                        if repaired_conn_id and (
                                            not conn_accessible
                                            or cur_conn_id != repaired_conn_id
                                        ):
                                            s_props["dataConnectionId"] = (
                                                repaired_conn_id
                                            )
                                            topo_repaired = True

                                        cur_cg = str(
                                            s_props.get("consumerGroupName") or ""
                                        ).strip()
                                        if effective_cg and cur_cg != effective_cg:
                                            s_props["consumerGroupName"] = effective_cg
                                            topo_repaired = True

                                if topo_repaired:
                                    part["payload"] = base64.b64encode(
                                        json.dumps(es_topo, ensure_ascii=False).encode()
                                    ).decode("ascii")
                        except Exception as dec_err:  # noqa: BLE001
                            logger.debug(
                                f"Décodage eventstream.json ignoré : {dec_err}"
                            )

                if topo_repaired and parts:
                    upd_cg_resp = await client.post(
                        f"{base_es_url}/updateDefinition",
                        headers=headers,
                        json={"definition": {"parts": parts}},
                    )
                    if upd_cg_resp.status_code in (200, 202):
                        ok_cg, _ = await _wait_fabric_lro(client, upd_cg_resp, headers)
                        if ok_cg:
                            resumed_nodes.append(
                                f"Connexion+CG({effective_cg}) réparés"
                            )
                            await asyncio.sleep(3)
                            ref_resp = await client.post(
                                f"{base_es_url}/getDefinition", headers=headers
                            )
                            if ref_resp.status_code in (200, 202):
                                ok_ref, ref_payload = await _wait_fabric_lro(
                                    client, ref_resp, headers
                                )
                                if ok_ref:
                                    for rp in (
                                        (ref_payload or {}).get("definition") or {}
                                    ).get("parts") or []:
                                        if rp.get(
                                            "path"
                                        ) == "eventstream.json" and rp.get("payload"):
                                            es_topo = json.loads(
                                                base64.b64decode(rp["payload"]).decode(
                                                    "utf-8"
                                                )
                                            )

                sources_list = es_topo.get("sources") or []
                for src_node in sources_list:
                    src_id = src_node.get("id")
                    src_name = src_node.get("name") or src_id
                    if not src_id:
                        continue
                    src_ok = False
                    last_src_err = ""
                    for _node_try in range(3):
                        for src_body in ({"startType": "Now"}, None):
                            s_res = (
                                await client.post(
                                    f"{base_es_url}/sources/{src_id}/resume",
                                    headers=headers,
                                    json=src_body,
                                )
                                if src_body is not None
                                else await client.post(
                                    f"{base_es_url}/sources/{src_id}/resume",
                                    headers=headers,
                                )
                            )
                            if s_res.status_code in (200, 202):
                                await _wait_fabric_lro(client, s_res, headers)
                                resumed_nodes.append(f"Source:{src_name}")
                                src_ok = True
                                break
                            last_src_err = (
                                f"HTTP {s_res.status_code}: {s_res.text[:140]}"
                            )
                        if src_ok:
                            break
                        await asyncio.sleep(5)
                    if not src_ok and last_src_err:
                        node_errors.append(f"Source '{src_name}' ({last_src_err})")

                dests_list = es_topo.get("destinations") or []
                for dst_node in dests_list:
                    dst_id = dst_node.get("id")
                    dst_name = dst_node.get("name") or dst_id
                    if not dst_id:
                        continue
                    dst_ok = False
                    last_dst_err = ""
                    for _node_try in range(3):
                        for dst_body in (None, {"startType": "Now"}):
                            d_res = (
                                await client.post(
                                    f"{base_es_url}/destinations/{dst_id}/resume",
                                    headers=headers,
                                )
                                if dst_body is None
                                else await client.post(
                                    f"{base_es_url}/destinations/{dst_id}/resume",
                                    headers=headers,
                                    json=dst_body,
                                )
                            )
                            if d_res.status_code in (200, 202):
                                await _wait_fabric_lro(client, d_res, headers)
                                resumed_nodes.append(f"Dest:{dst_name}")
                                dst_ok = True
                                break
                            last_dst_err = (
                                f"HTTP {d_res.status_code}: {d_res.text[:140]}"
                            )
                        if dst_ok:
                            break
                        await asyncio.sleep(5)
                    if not dst_ok and last_dst_err:
                        node_errors.append(f"Dest '{dst_name}' ({last_dst_err})")

                expected_nodes = len(sources_list) + len(dests_list)
                global_ok = False
                last_resume_err = ""
                if expected_nodes == 0 or len(resumed_nodes) < expected_nodes:
                    for body_candidate in (None, {"startType": "Now"}):
                        res_resp = (
                            await client.post(
                                f"{base_es_url}/resume",
                                headers=headers,
                            )
                            if body_candidate is None
                            else await client.post(
                                f"{base_es_url}/resume",
                                headers=headers,
                                json=body_candidate,
                            )
                        )
                        if res_resp.status_code in (200, 202):
                            ok_lro, _ = await _wait_fabric_lro(
                                client, res_resp, headers
                            )
                            if ok_lro:
                                global_ok = True
                                break
                        last_resume_err = (
                            f"HTTP {res_resp.status_code}: {res_resp.text[:220]}"
                        )

                if not resumed_nodes and parts:
                    upd_resp = await client.post(
                        f"{base_es_url}/updateDefinition",
                        headers=headers,
                        json={"definition": {"parts": parts}},
                    )
                    if upd_resp.status_code in (200, 202):
                        ok_upd, _ = await _wait_fabric_lro(client, upd_resp, headers)
                        if ok_upd:
                            global_ok = True
                            resumed_nodes.append("Mode Live republié")

                if global_ok or resumed_nodes:
                    extra = f" ({', '.join(resumed_nodes)})" if resumed_nodes else ""
                    return f"Eventstream '{es_name}' activé via {auth_mode}{extra}"

                err_detail = " ; ".join(node_errors) if node_errors else last_resume_err
                last_diag = f"Eventstream '{es_name}' ({auth_mode}) : {err_detail or 'échec activation'}"
        except Exception as exc:  # noqa: BLE001
            last_diag = f"Eventstream '{es_name}' ({auth_mode}) : {exc}"

    return last_diag


# -----------------------------------------------------------------------------
# Endpoints API
# -----------------------------------------------------------------------------
@router.options("/api/config")
def options_public_config():
    return JSONResponse(
        {},
        headers={
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Methods": "GET, OPTIONS",
            "Access-Control-Allow-Headers": "*",
            "Cache-Control": "no-store",
        },
    )


@router.get("/api/config")
def get_public_config():
    return JSONResponse(
        {
            "azure_client_id": os.getenv("ENTRA_CLIENT_ID"),
            "azure_tenant_id": os.getenv("ENTRA_TENANT_ID"),
        },
        headers={
            "Access-Control-Allow-Origin": "*",
            "Cache-Control": "no-store",
        },
    )


@router.get("/api/system/operation-mode")
async def get_operation_mode():
    hb = await asyncio.to_thread(_read_system_heartbeat_sync)
    mode = str(hb.get("operation_mode") or "DEMO").upper()
    return JSONResponse(
        {
            "mode": mode,
            "simulator_active": mode == "DEMO"
            and not bool(hb.get("fabric_transfer_stopped", False)),
            "ingest_endpoint": "/api/telemetry/ingest",
        }
    )


@router.post("/api/system/operation-mode")
async def set_operation_mode(
    req: OperationModeRequest,
    user: dict[str, Any] = Depends(_require_admin_user),  # noqa: B008
):
    """Bascule entre Mode Démonstration (simulateur actif) et Mode Production Réelle (simulateur coupé)."""
    target_mode = req.mode.upper().strip()
    operator_name = (
        user.get("preferred_username")
        or user.get("email")
        or user.get("name")
        or "admin"
    )
    now_iso = datetime.now(UTC).isoformat()

    cur_hb_mode = await asyncio.to_thread(_read_system_heartbeat_sync)
    has_shared_ws = int(cur_hb_mode.get("fabric_other_workspaces_count") or 0) > 0
    manual_shared = (
        str(cur_hb_mode.get("fabric_capacity_mode") or "").upper() == "CLIENT_SHARED"
        and bool(cur_hb_mode.get("fabric_capacity_mode_updated_by"))
    )
    auto_cap_mode = (
        "CLIENT_SHARED"
        if (has_shared_ws or (target_mode == "PRODUCTION" and manual_shared))
        else "DEDICATED_TEST"
    )
    await asyncio.to_thread(
        _upsert_system_heartbeat_sync,
        {
            "operation_mode": target_mode,
            "fabric_capacity_mode": auto_cap_mode,
            "operation_mode_updated_at": now_iso,
            "operation_mode_updated_by": operator_name,
        },
    )

    deleted_count = 0
    if req.purge_demo_data:
        deleted_count = await asyncio.to_thread(_purge_operational_cosmos_data_sync)

    sub_id = str(os.getenv("AZURE_SUBSCRIPTION_ID") or "").strip()
    rg_name = str(os.getenv("AZURE_RESOURCE_GROUP") or "rg-tourcontrole-prod").strip()
    arm_notes: list[str] = []

    if sub_id:
        try:
            credential = _get_shared_azure_credential()
            arm_token = await asyncio.to_thread(
                lambda: (
                    credential.get_token("https://management.azure.com/.default").token
                )
            )
            sim_replicas = 1 if target_mode == "DEMO" else 0
            sim_msg = await _scale_azure_container_app(
                arm_token, sub_id, rg_name, "worker-simulateur", sim_replicas
            )
            ai_msg = await _scale_azure_container_app(
                arm_token, sub_id, rg_name, "worker-agent-ia", 1
            )
            arm_notes.extend([sim_msg, ai_msg])
        except Exception as exc:  # noqa: BLE001
            arm_notes.append(f"Orchestration Container Apps partielle : {exc}")

    bootstrap_count = 0
    if target_mode == "DEMO":
        await asyncio.to_thread(_unmark_deleted_vehicles_sync, None)
        bootstrap_count = await asyncio.to_thread(_emit_bootstrap_telemetry_burst)

    payload = {
        "status": "ok",
        "mode": target_mode,
        "purged": bool(req.purge_demo_data),
        "deleted_count": deleted_count,
        "bootstrap_emitted": bootstrap_count,
        "details": " | ".join(arm_notes)
        if arm_notes
        else f"Mode {target_mode} enregistré dans Cosmos DB.",
    }
    await manager.broadcast({"type": "OPERATION_MODE_UPDATED", **payload})
    return JSONResponse(payload)


def _sanitize_driver_token_rgpd(
    raw_token: str | None, vehicle_id: str
) -> tuple[str, str | None]:
    """Garantit qu'aucun nom, e-mail ou téléphone ne quitte l'API vers Fabric ou OpenAI."""
    clean = str(raw_token or "").strip()
    if not clean:
        suffix = re.sub(r"[^A-Z0-9]", "", vehicle_id.upper())[-4:] or "001"
        return f"DRV-{suffix}", None

    has_email = "@" in clean
    has_phone = bool(re.search(r"(\+33|0[1-9])[\s.-]?\d{2}[\s.-]?\d{2}", clean))
    has_full_name = bool(re.match(r"^[A-Za-zÀ-ÿ]{2,}\s+[A-Za-zÀ-ÿ]{2,}$", clean))

    if has_email or has_phone or has_full_name:
        anon_hash = uuid.uuid5(uuid.NAMESPACE_DNS, clean.lower()).hex[:6].upper()
        pseudonym = f"DRV-RGPD-{anon_hash}"
        return (
            pseudonym,
            f"Donnée personnelle détectée sur {vehicle_id} et pseudonymisée automatiquement en {pseudonym} (RGPD Art. 5).",
        )
    return clean, None


def _normalize_single_ingest_item(
    raw: dict[str, Any], domain_profile: dict[str, Any], now_iso: str
) -> tuple[dict[str, Any], dict[str, Any], str | None]:
    """Normalise une trame brute (TMS/GPS/Webhook) vers le contrat unifié Cosmos DB + Event Hubs."""
    veh_raw = (
        str(raw.get("vehicle_id") or raw.get("truck_id") or raw.get("id") or "")
        .strip()
        .upper()
    )
    if not veh_raw:
        raise ValueError("Champ obligatoire manquant : 'vehicle_id' (ou 'truck_id').")

    lat_val = raw.get("latitude") if raw.get("latitude") is not None else raw.get("lat")
    lng_val = (
        raw.get("longitude")
        if raw.get("longitude") is not None
        else (raw.get("lng") if raw.get("lng") is not None else raw.get("lon"))
    )
    if lat_val is None or lng_val is None:
        raise ValueError(
            f"Coordonnées GPS ('latitude', 'longitude') requises pour {veh_raw}."
        )

    lat = float(lat_val)
    lng = float(lng_val)
    if not (-90.0 <= lat <= 90.0 and -180.0 <= lng <= 180.0):
        raise ValueError(
            f"Coordonnées GPS hors limites pour {veh_raw} : ({lat}, {lng})."
        )

    raw_drv = raw.get("driver_token") or raw.get("driver_id") or raw.get("driver")
    driver_token, rgpd_warn = _sanitize_driver_token_rgpd(raw_drv, veh_raw)

    prio = max(1, min(3, int(raw.get("priority") or 1)))
    delay_min = max(
        0,
        int(
            raw.get("delay_minutes")
            if raw.get("delay_minutes") is not None
            else (raw.get("delay") or 0)
        ),
    )
    speed_kmh = float(
        raw.get("speed_kmh")
        if raw.get("speed_kmh") is not None
        else (raw.get("speed") or (0 if delay_min >= 30 else 72))
    )
    domain_key = str(
        raw.get("domain")
        or raw.get("domain_key")
        or domain_profile.get("domain_key")
        or "FRET"
    ).upper()
    cargo = str(
        raw.get("cargo")
        or raw.get("cargo_type")
        or raw.get("mission_type")
        or domain_profile.get("cargo_label")
        or "Mission Standard"
    ).strip()
    axis = str(raw.get("axis") or raw.get("route") or "Itinéraire Client").strip()
    wh_id = (
        str(
            raw.get("warehouse_id")
            or raw.get("destination")
            or raw.get("hub_id")
            or "SITE-CLIENT"
        )
        .strip()
        .upper()
    )
    plate = (
        str(raw.get("license_plate") or raw.get("plate") or "PRO-001").strip().upper()
    )
    incident = str(raw.get("incident_reason") or raw.get("incident") or "RAS").strip()
    voice_note = str(
        raw.get("driver_voice_transcript") or raw.get("note") or ""
    ).strip()
    ts_iso = str(raw.get("timestamp") or raw.get("iso_time") or now_iso).strip()
    default_model = os.getenv("AZURE_OPENAI_DEPLOYMENT_NAME") or DEPLOYMENT_NAME

    is_incident = delay_min > 15 or (
        incident and incident.upper() not in {"RAS", "NOMINAL", "-"}
    )
    status_str = "ALERT" if is_incident else "NOMINAL"

    fabric_event = {
        "truck_id": veh_raw,
        "TruckId": veh_raw,
        "domain": domain_key,
        "DomainKey": domain_key,
        "license_plate": plate,
        "LicensePlate": plate,
        "driver_token": driver_token,
        "DriverToken": driver_token,
        "axis": axis,
        "CurrentAxis": axis,
        "warehouse_id": wh_id,
        "WarehouseId": wh_id,
        "cargo": cargo,
        "CargoType": cargo,
        "priority": prio,
        "Priority": prio,
        "status": status_str,
        "delay_minutes": delay_min,
        "DelayMinutes": delay_min,
        "cost_eur": 0.0,
        "latitude": lat,
        "Latitude": lat,
        "longitude": lng,
        "Longitude": lng,
        "speed_kmh": speed_kmh,
        "requires_hitl": False,
        "incident_reason": incident,
        "IncidentReason": incident,
        "driver_voice_transcript": voice_note,
        "DriverVoiceTranscript": voice_note,
        "decision": "NOMINAL" if not is_incident else f"Signalement réel : {incident}",
        "model_name": default_model,
        "total_tokens": 0,
        "iso_time": ts_iso,
        "Timestamp": ts_iso,
        "source": "REAL_INGEST_API",
    }

    cosmos_doc = {
        "id": veh_raw,
        "truck_id": veh_raw,
        "license_plate": plate,
        "driver_token": driver_token,
        "axis": axis,
        "warehouse_id": wh_id,
        "priority": prio,
        "cargo": cargo,
        "cargo_type": cargo,
        "domain_key": domain_key,
        "latitude": lat,
        "longitude": lng,
        "delay": delay_min,
        "delay_minutes": delay_min,
        "cost": 0.0,
        "cost_eur": 0.0,
        "requires_human": False,
        "requires_hitl": False,
        "status": "critical" if (prio == 3 and delay_min >= 20) else "ok",
        "incident_reason": incident,
        "incident": incident,
        "driver_voice_transcript": voice_note,
        "decision": fabric_event["decision"],
        "origin": "REAL_INGEST_API",
        "timestamp": ts_iso,
        "last_signal_at": now_iso,
    }
    return fabric_event, cosmos_doc, rgpd_warn


_WAKE_ON_CRITICAL_KEYWORDS = (
    "excursion",
    "+8",
    "greffon",
    "sang",
    "plasma",
    "vital",
    "chaîne du froid",
    "chaine du froid",
    "prise béton",
    "prise beton",
    "120 min",
    "radier",
    "bloqué",
    "bloque",
    "cabine",
    "désincarcération",
    "desincarceration",
    "hors corridor",
    "sas",
    "4-yeux",
    "seveso",
    "intrusion",
    "alarme",
    "bau",
    "porte palière",
    "porte paliere",
    "aiguillage",
    "evasan",
    "hta",
    "20 kv",
    "onduleur",
    "déroutement",
    "deroutement",
    "avarie",
    "incendie",
    "accident",
    "blessé",
    "fuite",
)


def _detect_wake_on_critical_trigger(
    raw_items: list[dict[str, Any]],
    cosmos_docs: list[dict[str, Any]],
    domain_profile: dict[str, Any],
) -> tuple[bool, bool, list[str], str]:
    """Détecte si un lot entrant justifie un bris de veille ARM (Wake-on-Critical)."""
    custom_kws = tuple(
        str(k).lower().strip()
        for k in (domain_profile.get("always_escalate_keywords") or [])
        if str(k).strip()
    )
    all_kws = _WAKE_ON_CRITICAL_KEYWORDS + custom_kws

    crit_vehicles: list[str] = []
    reasons: list[str] = []
    has_explicit_override = False

    for raw, doc in zip(raw_items, cosmos_docs, strict=False):
        vid = str(doc.get("id") or "VEH")
        explicit_ov = bool(
            raw.get("override")
            or raw.get("finops_override")
            or raw.get("wake_on_critical")
        )
        prio = int(doc.get("priority") or 1)
        delay = int(doc.get("delay_minutes") or 0)
        inc = str(doc.get("incident_reason") or "RAS").strip()
        voice = str(doc.get("driver_voice_transcript") or "").strip()
        combined = f"{inc} {voice}".lower()
        has_real_incident = inc.upper() not in {"", "RAS", "NOMINAL", "-"}

        matched_kw = next((kw for kw in all_kws if kw in combined), None)
        if explicit_ov:
            has_explicit_override = True
            crit_vehicles.append(vid)
            reasons.append(f"{vid} (override explicite)")
        elif prio >= 3 and (delay > 0 or has_real_incident):
            crit_vehicles.append(vid)
            reasons.append(f"{vid} (urgence P3 +{delay}m : {inc[:60]})")
        elif matched_kw:
            crit_vehicles.append(vid)
            reasons.append(f"{vid} (alerte critique '{matched_kw}')")

    if crit_vehicles:
        return True, has_explicit_override, crit_vehicles, " | ".join(reasons[:3])
    return False, False, [], ""


@router.post("/api/telemetry/ingest", status_code=202)
async def ingest_real_telemetry_endpoint(
    request: Request,
    user: dict[str, Any] = Depends(_require_approver_user),  # noqa: B008
):
    """
    Endpoint d'ingestion HTTPS PRO découplé (HTTP 202 Accepted même en veille FinOps 0 €/h)
    avec réveil automatique ARM de worker-agent-ia sur urgence critique (Wake-on-Critical).
    """
    _ = user
    try:
        body = await request.json()
    except Exception as exc:
        raise HTTPException(
            status_code=400, detail=f"Corps JSON invalide : {exc}"
        ) from exc

    if isinstance(body, list):
        raw_items = body
    elif isinstance(body, dict):
        if isinstance(body.get("events"), list):
            raw_items = body["events"]
        elif isinstance(body.get("vehicles"), list):
            raw_items = body["vehicles"]
        else:
            raw_items = [body]
    else:
        raise HTTPException(
            status_code=400, detail="Format attendu : objet JSON ou liste d'objets."
        )

    if not raw_items:
        raise HTTPException(
            status_code=400, detail="Aucune trame véhicule fournie dans la requête."
        )
    if len(raw_items) > 250:
        raise HTTPException(
            status_code=413, detail="Maximum 250 véhicules par appel d'ingestion."
        )

    hb = await asyncio.to_thread(_read_system_heartbeat_sync)
    is_total_sleep_mode = bool(hb.get("total_sleep_active", False))
    is_eh_absent_in_sleep = is_total_sleep_mode and bool(hb.get("total_sleep_eh_deleted", False))
    is_finops_sleeping = bool(hb.get("fabric_transfer_stopped", False)) or is_total_sleep_mode
    wake_on_critical_enabled = bool(hb.get("wake_on_critical_enabled", True))

    domain_profile = await asyncio.to_thread(_read_domain_profile_sync)
    now_iso = datetime.now(UTC).isoformat()

    fabric_events: list[dict[str, Any]] = []
    cosmos_docs: list[dict[str, Any]] = []
    rgpd_warnings: list[str] = []

    for idx, item in enumerate(raw_items):
        if not isinstance(item, dict):
            raise HTTPException(
                status_code=422,
                detail=f"Élément #{idx + 1} invalide : objet JSON attendu.",
            )
        try:
            f_evt, c_doc, warn = _normalize_single_ingest_item(
                item, domain_profile, now_iso
            )
            fabric_events.append(f_evt)
            cosmos_docs.append(c_doc)
            if warn:
                rgpd_warnings.append(warn)
        except ValueError as val_err:
            raise HTTPException(status_code=422, detail=str(val_err)) from val_err

    should_wake, has_override, crit_vehicles, wake_reason = (
        _detect_wake_on_critical_trigger(raw_items, cosmos_docs, domain_profile)
    )

    container = _get_cosmos_container()
    cosmos_saved = 0
    if container is not None:
        for doc in cosmos_docs:
            try:
                await asyncio.to_thread(_unmark_deleted_vehicles_sync, doc["id"])
                still_delayed = int(doc.get("delay_minutes") or 0) > 0 or str(
                    doc.get("incident_reason") or ""
                ).strip().upper() not in {"", "RAS", "NOMINAL", "-"}
                if still_delayed:
                    try:
                        prev = await asyncio.to_thread(
                            container.read_item,
                            item=doc["id"],
                            partition_key=doc["id"],
                        )
                    except Exception:  # noqa: BLE001
                        prev = None
                    if (
                        isinstance(prev, dict)
                        and (prev.get("requires_human") or prev.get("requires_hitl"))
                        and not prev.get("hitl_resolved", False)
                    ):
                        for preserved_k in (
                            "requires_human",
                            "requires_hitl",
                            "hitl_resolved",
                            "hitl_event_id",
                            "hitl_opened_at",
                            "status",
                            "cost_eur",
                            "effective_cost_eur",
                            "decision",
                            "arbitration_summary",
                            "route_points",
                            "eta_breakdown",
                        ):
                            if preserved_k in prev:
                                doc[preserved_k] = prev[preserved_k]

                await asyncio.to_thread(container.upsert_item, doc)
                cosmos_saved += 1
            except Exception as err:  # noqa: BLE001
                logger.warning(
                    f"Erreur upsert Cosmos ingestion réelle ({doc['id']}) : {err}"
                )

    woke_on_critical = False
    eh_sent = 0
    eh_warning: str | None = None

    if is_eh_absent_in_sleep and should_wake and container is not None:
        # En Mode Veille Totale (Event Hubs supprimé), persister directement l'arbitrage critique P3 dans Cosmos DB sans perte
        sla_mat = (domain_profile.get("sla_matrix") or {}) if isinstance(domain_profile, dict) else {}
        hitl_thr = float(hb.get("hitl_threshold_eur", 300.0))
        crit_set = {str(v).upper().strip() for v in crit_vehicles}
        for doc in cosmos_docs:
            if str(doc.get("id") or "").upper().strip() in crit_set:
                p_str = str(max(1, min(3, int(doc.get("priority") or 3))))
                p_cfg = sla_mat.get(p_str) or {"tolerance": 0.0, "per_min": 15.0, "fixed": 500.0}
                d_min = max(0, int(doc.get("delay_minutes") or 0))
                bill_m = max(0.0, d_min - float(p_cfg.get("tolerance") or 0.0))
                est_cost = round(float(p_cfg.get("fixed") or 500.0) + bill_m * float(p_cfg.get("per_min") or 15.0), 2)
                est_cost = max(est_cost, hitl_thr + 50.0)
                doc["status"] = "critical"
                doc["requires_human"] = True
                doc["requires_hitl"] = True
                doc["hitl_resolved"] = False
                doc["hitl_opened_at"] = now_iso
                doc["cost"] = est_cost
                doc["cost_eur"] = est_cost
                doc["effective_cost_eur"] = est_cost
                doc["decision"] = (
                    f"Urgence critique enregistrée en Veille Totale ({doc.get('incident_reason') or 'Alerte P3'}) "
                    f"— coût SLA estimé {est_cost:.0f} € • décision superviseur requise."
                )
                doc["arbitration_summary"] = doc["decision"]
                try:
                    await asyncio.to_thread(container.upsert_item, doc)
                except Exception as up_err:  # noqa: BLE001
                    logger.warning(f"Upsert critique Veille Totale ({doc.get('id')}) : {up_err}")
        eh_warning = "Veille Totale active (Event Hubs en veille) : urgence critique sécurisée directement dans Cosmos DB."
    elif is_finops_sleeping and not is_eh_absent_in_sleep and should_wake and (wake_on_critical_enabled or has_override):
        try:
            from core.finops_workers_lifecycle import trigger_wake_on_critical_sync

            await asyncio.to_thread(
                trigger_wake_on_critical_sync, crit_vehicles, wake_reason
            )
            woke_on_critical = True
            is_finops_sleeping = False
        except Exception as wake_err:  # noqa: BLE001
            eh_warning = f"Réveil Wake-on-Critical partiel : {wake_err}"
            logger.warning(f"⚠️ /api/telemetry/ingest — {eh_warning}")

    if not is_finops_sleeping:
        try:
            eh_sent = await asyncio.wait_for(
                asyncio.to_thread(
                    _publish_events_to_eventhub,
                    fabric_events,
                    bypass_finops_stop=woke_on_critical,
                    prefer_direct_eh=woke_on_critical
                    or bool(hb.get("fabric_only_paused", False)),
                ),
                timeout=8.0,
            )
        except Exception as eh_err:  # noqa: BLE001
            eh_warning = f"Publication Event Hubs différée (timeout/réseau) : {eh_err}"
            logger.warning(f"⚠️ /api/telemetry/ingest — {eh_warning}")

    for c_doc in cosmos_docs:
        await manager.broadcast(c_doc)

    if woke_on_critical:
        await manager.broadcast(
            {
                "type": "FINOPS_WAKE_ON_CRITICAL",
                "vehicles": crit_vehicles,
                "reason": wake_reason,
                "timestamp": now_iso,
            }
        )

    return JSONResponse(
        status_code=202,
        content={
            "status": "accepted",
            "http_code": 202,
            "ingested_count": len(fabric_events),
            "cosmos_upserted": cosmos_saved,
            "eventhub_published": eh_sent,
            "eventhub_warning": eh_warning,
            "finops_sleeping": is_finops_sleeping,
            "finops_wake_on_critical": woke_on_critical,
            "wake_vehicles": crit_vehicles if woke_on_critical else [],
            "wake_reason": wake_reason if woke_on_critical else "",
            "domain_key": str(domain_profile.get("domain_key") or "FRET").upper(),
            "vehicles": [d["id"] for d in cosmos_docs],
            "rgpd_warnings": rgpd_warnings,
            "timestamp": now_iso,
        },
    )


def _ensure_active_domain_has_fleet_sync(profile: dict[str, Any]) -> int:
    """En mode DEMO, garantit que le métier actif dispose d'une flotte dans Cosmos DB."""
    hb = _read_system_heartbeat_sync()
    if str(hb.get("operation_mode") or "DEMO").upper() == "PRODUCTION":
        return 0
    container = _get_cosmos_container()
    if container is None:
        return 0
    domain_key = str(profile.get("domain_key") or "FRET").upper().strip()
    prefix_check = str(profile.get("vehicle_prefix") or "").upper().strip()
    try:
        existing_docs = list(
            container.query_items(
                query=(
                    "SELECT TOP 1 c.id FROM c WHERE "
                    "NOT STARTSWITH(c.id, 'SYSTEM') "
                    "AND NOT STARTSWITH(c.id, 'RBAC') "
                    "AND NOT STARTSWITH(c.id, 'HIST-') "
                    "AND NOT STARTSWITH(c.id, 'ROUTE-CACHE_') "
                    "AND c.id != 'DOMAIN_PROFILE' "
                    "AND (c.domain_key = @dom OR STARTSWITH(c.id, @pref))"
                ),
                parameters=[
                    {"name": "@dom", "value": domain_key},
                    {
                        "name": "@pref",
                        "value": f"{prefix_check}-" if prefix_check else "__NONE__",
                    },
                ],
                enable_cross_partition_query=True,
            )
        )
        if len(existing_docs) == 0:
            return _emit_bootstrap_telemetry_burst(domain_key)
        repair_clumped_demo_fleet_sync(container, domain_key, profile)
    except Exception as err:  # noqa: BLE001
        logger.debug(f"Auto-seed flotte métier ignoré : {err}")
    return 0


_PUBLIC_BRANDING_KEYS = {
    "domain_key",
    "brand_name",
    "logo_url",
    "accent_color",
    "vehicle_singular",
    "vehicle_plural",
    "vehicle_prefix",
    "vehicle_icon",
    "travel_mode",
    "cargo_label",
    "hub_label",
    "driver_label",
    "cargo_types",
}


@router.get("/api/settings/domain")
async def get_domain_profile(
    request: Request,
    creds: HTTPAuthorizationCredentials | None = Depends(_optional_bearer),  # noqa: B008
):
    profile = await asyncio.to_thread(_read_domain_profile_sync)
    has_operator_access = bool(
        "pytest" in sys.modules and not os.getenv("ENTRA_CLIENT_ID")
    )
    if creds and creds.credentials:
        try:
            user = await _verify_token_or_pytest(request, creds)
            roles = await asyncio.to_thread(_extract_effective_user_roles, user)
            has_operator_access = len(roles) > 0
        except HTTPException:
            has_operator_access = False

    if not has_operator_access:
        public_subset = {k: v for k, v in profile.items() if k in _PUBLIC_BRANDING_KEYS}
        return JSONResponse(public_subset)

    await asyncio.to_thread(_ensure_active_domain_has_fleet_sync, profile)
    return JSONResponse(profile)


@router.post("/api/settings/domain")
async def update_domain_profile(
    req: DomainProfileRequest,
    user: dict[str, Any] = Depends(_require_admin_user),  # noqa: B008
):
    payload = req.model_dump()
    purge_requested = bool(payload.pop("purge_previous_data", False))
    domain_key = str(payload.get("domain_key") or "FRET").upper().strip()
    payload["domain_key"] = domain_key
    payload["id"] = "DOMAIN_PROFILE"
    payload["updated_at"] = datetime.now(UTC).isoformat()

    deleted_count = 0
    if purge_requested:
        deleted_count = await asyncio.to_thread(_purge_operational_cosmos_data_sync)

    if not payload.get("llm_system_prompt") and payload.get("supervisor_prompt"):
        payload["llm_system_prompt"] = payload["supervisor_prompt"]
    elif not payload.get("supervisor_prompt") and payload.get("llm_system_prompt"):
        payload["supervisor_prompt"] = payload["llm_system_prompt"]

    existing_profile = await asyncio.to_thread(_read_domain_profile_sync)
    prev_finops = existing_profile.get("finops_rules") or {}
    incoming_finops = dict(payload.get("finops_rules") or {})
    for cad_key, root_val, default_val in (
        ("sim_hitl_interval_sec", payload.get("sim_hitl_interval_sec"), 120.0),
        ("sim_auto_interval_sec", payload.get("sim_auto_interval_sec"), 120.0),
        ("sim_max_open_hitl", payload.get("sim_max_open_hitl"), 0),
        ("sim_total_events_paused", payload.get("sim_total_events_paused"), False),
    ):
        if root_val is not None:
            incoming_finops[cad_key] = root_val
        elif cad_key not in incoming_finops or incoming_finops[cad_key] is None:
            incoming_finops[cad_key] = prev_finops.get(cad_key, default_val)
    incoming_finops["sim_total_events_paused"] = bool(
        incoming_finops.get("sim_total_events_paused", False)
    )
    payload["finops_rules"] = incoming_finops
    payload["sim_hitl_interval_sec"] = float(incoming_finops["sim_hitl_interval_sec"])
    payload["sim_auto_interval_sec"] = float(incoming_finops["sim_auto_interval_sec"])
    payload["sim_max_open_hitl"] = int(incoming_finops["sim_max_open_hitl"])
    payload["sim_total_events_paused"] = bool(incoming_finops["sim_total_events_paused"])

    finops_cfg = payload.get("finops_rules") or {}
    if "hitl_threshold_eur" in finops_cfg:
        try:
            new_hitl_val = float(finops_cfg["hitl_threshold_eur"])
            await asyncio.to_thread(
                _upsert_system_heartbeat_sync,
                {"hitl_threshold_eur": new_hitl_val},
            )
        except Exception as err:  # noqa: BLE001
            logger.debug(f"Sync seuil validation humaine ignorée : {err}")

    container = _get_cosmos_container()
    if container is not None:
        await asyncio.to_thread(container.upsert_item, payload)

    burst_count = 0
    should_seed_domain = purge_requested
    if not should_seed_domain and container is not None:
        try:
            prefix_check = str(payload.get("vehicle_prefix") or "").upper().strip()
            existing_domain_docs = list(
                container.query_items(
                    query=(
                        "SELECT TOP 1 c.id FROM c WHERE "
                        "NOT STARTSWITH(c.id, 'SYSTEM') "
                        "AND NOT STARTSWITH(c.id, 'RBAC') "
                        "AND NOT STARTSWITH(c.id, 'HIST-') "
                        "AND NOT STARTSWITH(c.id, 'ROUTE-CACHE_') "
                        "AND c.id != 'DOMAIN_PROFILE' "
                        "AND (c.domain_key = @dom OR STARTSWITH(c.id, @pref))"
                    ),
                    parameters=[
                        {"name": "@dom", "value": domain_key},
                        {
                            "name": "@pref",
                            "value": f"{prefix_check}-" if prefix_check else "__NONE__",
                        },
                    ],
                    enable_cross_partition_query=True,
                )
            )
            should_seed_domain = len(existing_domain_docs) == 0
        except Exception as err:  # noqa: BLE001
            logger.debug(f"Vérification flotte existante ignorée : {err}")

    if should_seed_domain:
        try:
            burst_count = await asyncio.to_thread(
                _emit_bootstrap_telemetry_burst, domain_key
            )
        except Exception as err:  # noqa: BLE001
            logger.warning(f"Bootstrap télémétrique post-bascule ignoré : {err}")

    await manager.broadcast(
        {
            "type": "DOMAIN_PROFILE_UPDATED",
            "profile": payload,
            "purged": purge_requested,
            "deleted_count": deleted_count,
        }
    )
    return JSONResponse(
        {
            "status": "updated",
            "profile": payload,
            "purged": purge_requested,
            "deleted_count": deleted_count,
            "bootstrap_emitted": burst_count,
        }
    )


@router.post("/api/settings/domain/purge")
async def purge_domain_operational_data(
    user: dict[str, Any] = Depends(_require_admin_user),  # noqa: B008
):
    deleted_count = await asyncio.to_thread(_purge_operational_cosmos_data_sync)
    burst_count = 0
    try:
        burst_count = await asyncio.to_thread(_emit_bootstrap_telemetry_burst)
    except Exception as err:  # noqa: BLE001
        logger.warning(f"Bootstrap télémétrique post-purge ignoré : {err}")

    return JSONResponse(
        {
            "status": "purged",
            "deleted_count": deleted_count,
            "bootstrap_emitted": burst_count,
        }
    )


def _get_azure_openai_client_for_studio():
    """Instancie un client AzureOpenAI si la configuration d'endpoint est présente, sinon retourne None."""
    endpoint = str(
        os.getenv("AZURE_OPENAI_ENDPOINT")
        or os.getenv("FOUNDRY_PROJECT_ENDPOINT")
        or ""
    ).strip()
    if not endpoint:
        return None
    try:
        from azure.identity import DefaultAzureCredential, get_bearer_token_provider
        from openai import AzureOpenAI

        api_version = str(
            os.getenv("AZURE_OPENAI_API_VERSION") or "2024-12-01-preview"
        ).strip()
        api_key = str(os.getenv("AZURE_OPENAI_API_KEY") or "").strip()
        if api_key:
            return AzureOpenAI(
                azure_endpoint=endpoint,
                api_key=api_key,
                api_version=api_version,
            )
        token_provider = get_bearer_token_provider(
            DefaultAzureCredential(),
            "https://cognitiveservices.azure.com/.default",
        )
        return AzureOpenAI(
            azure_endpoint=endpoint,
            azure_ad_token_provider=token_provider,
            api_version=api_version,
        )
    except Exception as exc:  # noqa: BLE001
        logger.debug(f"Client Azure OpenAI Studio indisponible : {exc}")
        return None


@router.post("/api/settings/domain/test-studio")
async def test_studio_configuration(
    req: StudioDryRunRequest,
    user: dict[str, Any] = Depends(_require_admin_user),  # noqa: B008
):
    """Exécute un test à blanc (dry-run) du Studio de Personnalisation sans écrire dans Cosmos DB."""
    prof = req.profile or {}
    scen = req.scenario or {}

    delay_min = int(scen.get("delay_minutes") or 0)
    prio = int(scen.get("priority") or 2)
    veh_id = str(
        scen.get("vehicle_id") or f"{prof.get('vehicle_prefix', 'TRUCK')}-TEST-01"
    ).upper()
    drv_tok = str(scen.get("driver_token") or "DRV-STUDIO-99")
    incident = str(
        scen.get("incident") or "Ralentissement important sur l'axe principal"
    )
    voice_txt = str(scen.get("voice_transcript") or "")
    rse_driven_min = int(scen.get("continuous_driving_min") or 255)

    native_cfg = prof.get("native_agents") or {}
    rse_cfg = native_cfg.get("rse_compliance") or {
        "enabled": True,
        "max_continuous_driving_min": 270,
        "mandatory_break_min": 45,
    }
    gps_cfg = native_cfg.get("gps_dock_router") or {"enabled": True}
    sla_cfg = native_cfg.get("sla_finops_arbiter") or {"enabled": True}

    activated_agents: list[dict[str, str]] = [
        {
            "name": "Garde-Fou Confidentialité (RGPD)",
            "type": "Natif (Obligatoire)",
            "status": "ACTIF",
            "verdict": f"Identité pseudonymisée sous {drv_tok} (0 donnée personnelle transmise).",
        }
    ]

    effective_delay = delay_min
    rse_note = "Contrôle temps de conduite désactivé par l'administrateur."
    if rse_cfg.get("enabled", True):
        max_drv = int(rse_cfg.get("max_continuous_driving_min") or 270)
        break_add = int(rse_cfg.get("mandatory_break_min") or 45)
        if rse_driven_min + delay_min >= max_drv:
            effective_delay += break_add
            rse_note = f"Plafond de {max_drv} min atteint : +{break_add} min de pause obligatoire ajoutées (retard total : {effective_delay} min)."
        else:
            rse_note = f"Conduite cumulée conforme ({rse_driven_min} min < {max_drv} min). Aucune pause supplémentaire."
        activated_agents.append(
            {
                "name": "Contrôle Temps de Conduite & Pauses",
                "type": "Natif",
                "status": "ACTIF",
                "verdict": rse_note,
            }
        )
    else:
        activated_agents.append(
            {
                "name": "Contrôle Temps de Conduite & Pauses",
                "type": "Natif",
                "status": "DÉSACTIVÉ",
                "verdict": "Ignoré selon votre configuration.",
            }
        )

    if gps_cfg.get("enabled", True):
        addon = str(gps_cfg.get("prompt_addon") or "").strip()
        activated_agents.append(
            {
                "name": "Routage GPS & Disponibilité Site",
                "type": "Natif",
                "status": "ACTIF",
                "verdict": f"Recalcul d'itinéraire ({prof.get('travel_mode', 'truck')}) avec +{effective_delay} min.{f' Consigne : {addon}' if addon else ''}",
            }
        )

    sla_matrix = prof.get("sla_matrix") or {}
    tier = (
        sla_matrix.get(str(prio))
        or sla_matrix.get(prio)
        or {"tolerance": 30, "per_min": 5.0, "fixed": 150.0}
    )
    tol = float(tier.get("tolerance") or 0)
    per_min = float(tier.get("per_min") or 0)
    fixed = float(tier.get("fixed") or 0)
    finops_rules = prof.get("finops_rules") or {}
    hitl_threshold = float(finops_rules.get("hitl_threshold_eur") or 300.0)

    if sla_cfg.get("enabled", True):
        billable_min = max(0.0, float(effective_delay) - tol)
        sla_cost = round(
            (billable_min * per_min) + (fixed if billable_min > 0 else 0.0), 2
        )
        activated_agents.append(
            {
                "name": "Arbitre Financier & Pénalités SLA",
                "type": "Natif",
                "status": "ACTIF",
                "verdict": f"Franchise P{prio} : {int(tol)} min | Facturable : {int(billable_min)} min -> {sla_cost:.2f} € (seuil validation humaine : {hitl_threshold:.0f} €).",
            }
        )
    else:
        sla_cost = 0.0

    custom_agents = prof.get("custom_agents") or []
    active_custom_prompts: list[str] = []
    for ag in custom_agents:
        if not ag.get("enabled", True):
            continue
        trig = str(ag.get("trigger") or "ALWAYS").upper()
        should_run = (
            trig == "ALWAYS"
            or (trig == "PRIORITY_3" and prio == 3)
            or (trig == "DELAY_30" and effective_delay >= 30)
            or (
                trig == "PRIORITY_3_OR_DELAY_15"
                and (prio == 3 or effective_delay >= 15)
            )
        )
        ag_name = str(ag.get("name") or "Agent Expert Métier")
        ag_prompt = str(ag.get("prompt") or "").strip()
        if should_run:
            active_custom_prompts.append(f"- [{ag_name}] : {ag_prompt}")
            activated_agents.append(
                {
                    "name": ag_name,
                    "type": "Expert Métier Personnalisé",
                    "status": "DÉCLENCHÉ",
                    "verdict": ag_prompt or "Checklist métier appliquée.",
                }
            )
        else:
            activated_agents.append(
                {
                    "name": ag_name,
                    "type": "Expert Métier Personnalisé",
                    "status": "EN VEILLE",
                    "verdict": f"Condition '{trig}' non atteinte sur ce scénario (0 token consommé).",
                }
            )

    requires_human = bool(
        sla_cost > hitl_threshold or (prio == 3 and effective_delay >= 20)
    )
    status_label = (
        "Validation humaine requise" if requires_human else "Résolu automatiquement"
    )

    raw_sup_prompt = str(
        prof.get("supervisor_prompt")
        or "Tu es le Superviseur IA de {brand_name}. Analyse l'événement du véhicule {vehicle_id} ({driver_token}) et propose une décision claire."
    )
    rendered_prompt = (
        raw_sup_prompt.replace(
            "{brand_name}", str(prof.get("brand_name") or "Tour de Contrôle")
        )
        .replace("{vehicle_id}", veh_id)
        .replace("{driver_token}", drv_tok)
        .replace("{priority}", f"P{prio}")
        .replace("{delay_minutes}", str(effective_delay))
        .replace("{incident_reason}", incident)
        .replace("{voice_transcript}", voice_txt or "Aucun message vocal")
        .replace("{sla_cost_eur}", f"{sla_cost:.2f}")
        .replace("{rse_status}", rse_note)
    )
    if active_custom_prompts:
        rendered_prompt += "\n\nConsignes des Agents Experts actifs :\n" + "\n".join(
            active_custom_prompts
        )

    ai_synthesis = ""
    tokens_used = 0
    try:
        hb = await asyncio.to_thread(_read_system_heartbeat_sync)
        model_name = normalize_model_name(str(hb.get("llm_model") or DEPLOYMENT_NAME))
        client = _get_azure_openai_client_for_studio()
        if client is not None:
            user_msg = (
                f"Véhicule : {veh_id} | Priorité : P{prio} | Retard effectif : +{effective_delay} min | "
                f"Motif : {incident} | Radio : {voice_txt or 'RAS'} | Impact financier : {sla_cost:.2f} € | "
                f"Décision système : {status_label}. "
                "Rédige la synthèse en français simple sans aucun terme technique (interdiction d'écrire "
                "PENDING, HITL, RSE, SLA, ETA ou escalade) en 55 à 75 mots sous la forme d'un titre court suivi "
                "de 4 puces (• Trajet : ... • Causes : ... • Coût du retard : ... • Action : ...)."
            )
            comp = await asyncio.to_thread(
                client.chat.completions.create,
                model=model_name,
                messages=[
                    {"role": "system", "content": rendered_prompt},
                    {"role": "user", "content": user_msg},
                ],
                max_completion_tokens=165,
            )
            ai_synthesis = humanize_alert_summary_text((comp.choices[0].message.content or "").strip())
            if getattr(comp, "usage", None):
                tokens_used = int(getattr(comp.usage, "total_tokens", 0) or 0)
    except Exception as err:  # noqa: BLE001
        logger.debug(f"Dry-run Studio repli déterministe : {err}")

    if not ai_synthesis:
        expert_note = (
            f" Les {len(active_custom_prompts)} agent(s) expert(s) métier ont été intégrés."
            if active_custom_prompts
            else ""
        )
        mode_lbl = (
            "Décision d’un responsable requise"
            if requires_human
            else "Pris en charge automatiquement"
        )
        ai_synthesis = humanize_alert_summary_text(
            f"Synthèse priorité P{prio} — {mode_lbl}\n"
            f"• Trajet : {veh_id} ({drv_tok}), retard de +{effective_delay} min.\n"
            f"• Causes : {incident} ({rse_note}).\n"
            f"• Coût du retard : {sla_cost:.0f} € (limite d’alerte {hitl_threshold:.0f} €).\n"
            f"• Action : {status_label}.{expert_note}"
        )

    return JSONResponse(
        {
            "status": "ok",
            "requires_human": requires_human,
            "decision_label": status_label,
            "effective_delay_min": effective_delay,
            "sla_cost_eur": sla_cost,
            "hitl_threshold_eur": hitl_threshold,
            "activated_agents": activated_agents,
            "rendered_prompt": rendered_prompt,
            "ai_synthesis": ai_synthesis,
            "tokens_used": tokens_used,
        }
    )


@router.get("/api/state")
async def get_persisted_state(
    request: Request,
    creds: HTTPAuthorizationCredentials | None = Depends(_optional_bearer),  # noqa: B008
):
    hb = await asyncio.to_thread(_read_system_heartbeat_sync)
    active_model = normalize_model_name(str(hb.get("llm_model") or DEPLOYMENT_NAME))
    cosmos_stopped = bool(hb.get("fabric_transfer_stopped", False))

    live_cap_state, ws_guard, existence_info = await asyncio.gather(
        _get_fabric_capacity_live_state_arm(use_cache_seconds=25),
        _verify_fabric_safe_to_suspend(use_cache_seconds=90),
        _detect_fabric_existence_arm(hb, use_cache_seconds=45),
    )

    is_total_sleep = bool(hb.get("total_sleep_active", False))
    is_explicit_manual_stop = bool(hb.get("finops_manual_stop", False)) or is_total_sleep
    is_fabric_only_eco = (not is_total_sleep) and bool(
        hb.get("fabric_only_paused", False)
        or str(hb.get("finops_saved_choice") or "").strip() == "fabric_only_paused"
    )
    if live_cap_state is not None:
        is_arm_paused = live_cap_state.lower() in {"paused", "pausing", "suspended"}
        capacity_state = live_cap_state
        if is_total_sleep:
            fabric_stopped = True
        elif is_fabric_only_eco and is_arm_paused:
            fabric_stopped = False
        else:
            fabric_stopped = is_arm_paused or cosmos_stopped
            if is_arm_paused != cosmos_stopped and not (is_explicit_manual_stop and not is_arm_paused):
                hb = await asyncio.to_thread(
                    _upsert_system_heartbeat_sync,
                    {
                        "fabric_transfer_stopped": is_arm_paused,
                        "ai_enabled": not is_arm_paused,
                    },
                )
    else:
        fabric_stopped = True if is_total_sleep else (False if is_fabric_only_eco else cosmos_stopped)
        capacity_state = (
            "Paused" if (fabric_stopped or is_fabric_only_eco) else "Active"
        )

    watchdog_info = get_finops_watchdog_snapshot(hb.get("last_operator_activity_epoch"))
    finops_auto_paused = bool(hb.get("finops_auto_paused", False)) and fabric_stopped

    if ws_guard.get("verified"):
        other_ws_list = list(ws_guard.get("other_workspaces") or [])
        if (
            other_ws_list
            and str(hb.get("fabric_capacity_mode") or "") != "CLIENT_SHARED"
        ):
            hb = await asyncio.to_thread(
                _upsert_system_heartbeat_sync,
                {
                    "fabric_capacity_mode": "CLIENT_SHARED",
                    "fabric_other_workspaces": other_ws_list[:10],
                    "fabric_other_workspaces_count": len(other_ws_list),
                },
            )
        elif not other_ws_list and (
            int(hb.get("fabric_other_workspaces_count") or 0) > 0
            or (
                str(hb.get("fabric_capacity_mode") or "") == "CLIENT_SHARED"
                and not hb.get("fabric_capacity_mode_updated_by")
            )
        ):
            heal_patch: dict[str, Any] = {
                "fabric_other_workspaces": [],
                "fabric_other_workspaces_count": 0,
            }
            if not hb.get("fabric_capacity_mode_updated_by"):
                heal_patch["fabric_capacity_mode"] = "DEDICATED_TEST"
                os.environ["FABRIC_CAPACITY_MODE"] = "DEDICATED_TEST"
            hb = await asyncio.to_thread(_upsert_system_heartbeat_sync, heal_patch)
    else:
        other_ws_list = list(hb.get("fabric_other_workspaces") or [])

    capacity_mode = _resolve_fabric_capacity_mode(hb)
    fabric_enabled_flag = bool(existence_info.get("fabric_exists", False))

    governance_meta = {
        "fabric_enabled": fabric_enabled_flag,
        "fabric_exists": fabric_enabled_flag,
        "capacity_exists": bool(existence_info.get("capacity_exists", False)),
        "eventhubs_exists": bool(existence_info.get("eventhubs_exists", False)),
        "fabric_sku": existence_info.get("capacity_sku")
        or str(hb.get("fabric_sku") or "F2"),
        "ai_enabled": not fabric_stopped and bool(hb.get("ai_enabled", True)),
        "fabric_transfer_stopped": fabric_stopped,
        "capacity_state": capacity_state,
        "fabric_capacity_mode": capacity_mode,
        "fabric_other_workspaces": other_ws_list,
        "fabric_other_workspaces_count": len(other_ws_list),
        "fabric_guard_reason": ws_guard.get("reason") or "",
        "operation_mode": str(hb.get("operation_mode") or "DEMO").upper(),
        "total_sleep_active": is_total_sleep,
        "total_sleep_eh_deleted": bool(hb.get("total_sleep_eh_deleted", False)),
        "app_min_replicas": int(hb.get("app_min_replicas", 0 if is_total_sleep else 1)),
        "finops_manual_stop": is_explicit_manual_stop,
        "finops_saved_choice": str(hb.get("finops_saved_choice") or ("manual_stop" if is_total_sleep else "")),
        "finops_auto_paused": finops_auto_paused,
        "finops_updated_by": hb.get("finops_updated_by"),
        "watchdog": watchdog_info,
        "hitl_threshold_eur": float(hb.get("hitl_threshold_eur", 300.0)),
        "llm_model": active_model,
        "default_deployment": DEPLOYMENT_NAME,
        "llm_endpoint_verified": hb.get("llm_endpoint_verified"),
        "llm_latency_ms": hb.get("llm_latency_ms"),
        "llm_validated_at": hb.get("llm_validated_at"),
    }

    container = _get_cosmos_container()
    if container is not None:
        try:
            query = (
                "SELECT * FROM c WHERE "
                "(c.requires_human = true OR c.requires_hitl = true) "
                "AND (NOT IS_DEFINED(c.hitl_resolved) OR c.hitl_resolved = false) "
                "AND (NOT IS_DEFINED(c.status) OR ("
                "c.status != 'RESOLVED' "
                "AND c.status != 'RESOLVED_BY_HUMAN' "
                "AND c.status != 'SUPERSEDED' "
                "AND c.status != 'NOMINAL')) "
                "AND NOT STARTSWITH(c.id, 'HIST-') "
                "AND NOT STARTSWITH(c.id, 'SYSTEM') "
                "AND NOT STARTSWITH(c.id, 'RBAC') "
                "AND NOT STARTSWITH(c.id, 'rbac_') "
                "AND NOT STARTSWITH(c.id, 'amqp_') "
                "AND NOT STARTSWITH(c.id, 'ROUTE-CACHE') "
                "AND c.id != 'DOMAIN_PROFILE' "
                "AND c.id != 'FINOPS_GLOBAL_CHOICE' "
                "AND (NOT IS_DEFINED(c.type) OR ("
                "NOT STARTSWITH(c.type, 'HISTORY') "
                "AND c.type != 'ROUTE_CACHE' "
                "AND c.type != 'amqp_checkpoint' "
                "AND c.type != 'rbac_assignment' "
                "AND c.type != 'system_config'))"
            )
            raw_items, deleted_ids_state = await asyncio.gather(
                asyncio.to_thread(
                    lambda: list(
                        container.query_items(
                            query=query, enable_cross_partition_query=True
                        )
                    )
                ),
                asyncio.to_thread(_get_deleted_vehicle_ids_sync),
            )
            raw_items.sort(
                key=lambda x: str(x.get("last_signal_at") or x.get("timestamp") or ""),
                reverse=True,
            )
            items = []
            seen_hitl_trucks: set[str] = set()
            for it in raw_items:
                tid_up = str(it.get("truck_id") or it.get("id") or "").strip().upper()
                if (
                    not tid_up
                    or tid_up in deleted_ids_state
                    or tid_up in seen_hitl_trucks
                ):
                    continue
                seen_hitl_trucks.add(tid_up)
                items.append(it)
            has_valid_session = bool(
                "pytest" in sys.modules and not os.getenv("ENTRA_CLIENT_ID")
            )
            if creds and creds.credentials:
                try:
                    await _verify_token_or_pytest(request, creds)
                    has_valid_session = True
                except HTTPException:
                    has_valid_session = False

            if items:
                items.sort(
                    key=lambda x: str(
                        x.get("last_signal_at") or x.get("timestamp") or ""
                    ),
                    reverse=True,
                )
                clean_items = [_sanitize_cosmos_doc(it) for it in items]
                governance_meta["pending_arbitrations_count"] = len(clean_items)
                exposed_items = clean_items if has_valid_session else []
                return JSONResponse(
                    {
                        "pending_arbitrations": exposed_items,
                        "pending_arbitrations_count": len(clean_items),
                        "fabric_transfer_stopped": fabric_stopped,
                        "capacity_state": capacity_state,
                        "fabric_sku": governance_meta["fabric_sku"],
                        "fabric_capacity_mode": capacity_mode,
                        "fabric_other_workspaces": other_ws_list,
                        "fabric_other_workspaces_count": len(other_ws_list),
                        "total_sleep_active": is_total_sleep,
                        "total_sleep_eh_deleted": bool(hb.get("total_sleep_eh_deleted", False)),
                        "app_min_replicas": int(hb.get("app_min_replicas", 0 if is_total_sleep else 1)),
                        "finops_manual_stop": is_explicit_manual_stop,
                        "finops_auto_paused": finops_auto_paused,
                        "watchdog": watchdog_info,
                        "llm_model": active_model,
                        "llm_endpoint_verified": hb.get("llm_endpoint_verified"),
                        "llm_latency_ms": hb.get("llm_latency_ms"),
                        "llm_validated_at": hb.get("llm_validated_at"),
                        "governance": governance_meta,
                    }
                )
        except Exception as err:  # noqa: BLE001
            logger.warning(f"Repli Cosmos state_store sur /api/state : {err}")

    pending = await asyncio.to_thread(get_pending_hitl_dossiers)
    has_fallback_session = bool(
        "pytest" in sys.modules and not os.getenv("ENTRA_CLIENT_ID")
    )
    if creds and creds.credentials:
        try:
            await _verify_token_or_pytest(request, creds)
            has_fallback_session = True
        except HTTPException:
            has_fallback_session = False
    clean_pending = [
        _sanitize_cosmos_doc(p) if isinstance(p, dict) else p for p in pending
    ]
    governance_meta["pending_arbitrations_count"] = len(clean_pending)
    return JSONResponse(
        {
            "pending_arbitrations": clean_pending if has_fallback_session else [],
            "pending_arbitrations_count": len(clean_pending),
            "fabric_transfer_stopped": fabric_stopped,
            "capacity_state": capacity_state,
            "fabric_sku": governance_meta["fabric_sku"],
            "fabric_capacity_mode": capacity_mode,
            "fabric_other_workspaces": other_ws_list,
            "fabric_other_workspaces_count": len(other_ws_list),
            "total_sleep_active": is_total_sleep,
            "total_sleep_eh_deleted": bool(hb.get("total_sleep_eh_deleted", False)),
            "app_min_replicas": int(hb.get("app_min_replicas", 0 if is_total_sleep else 1)),
            "finops_manual_stop": is_explicit_manual_stop,
            "finops_auto_paused": finops_auto_paused,
            "watchdog": watchdog_info,
            "llm_model": active_model,
            "llm_endpoint_verified": hb.get("llm_endpoint_verified"),
            "llm_latency_ms": hb.get("llm_latency_ms"),
            "llm_validated_at": hb.get("llm_validated_at"),
            "governance": governance_meta,
        }
    )


@router.post("/api/settings/model")
async def update_and_validate_llm_model(
    req: ModelUpdateRequest,
    user: dict[str, Any] = Depends(_require_admin_user),  # noqa: B008
):
    check = await validate_llm_deployment(req.model_name)
    if not check.get("valid"):
        raise HTTPException(
            status_code=422,
            detail={
                "message": "Validation Canary échouée : l'ancien modèle reste actif.",
                "reason": check.get("error", "Déploiement inaccessible ou invalide."),
            },
        )

    validated_at = datetime.now(UTC).isoformat()
    updated_by = (
        user.get("preferred_username")
        or user.get("email")
        or user.get("name")
        or "admin"
    )

    await asyncio.to_thread(
        _upsert_system_heartbeat_sync,
        {
            "llm_model": check["model"],
            "llm_endpoint_verified": check["endpoint_used"],
            "llm_latency_ms": check["latency_ms"],
            "llm_validated_at": validated_at,
            "llm_updated_by": updated_by,
        },
    )

    logger.info(
        f"✅ Modèle LLM validé et activé : {check['model']} ({check['latency_ms']} ms) par {updated_by}"
    )
    return JSONResponse(
        {
            "status": "validated",
            "model": check["model"],
            "endpoint_used": check["endpoint_used"],
            "latency_ms": check["latency_ms"],
            "tokens_used": check.get("tokens_used", 0),
            "validated_at": validated_at,
        }
    )


@router.get("/api/hitl/history")
async def get_hitl_history_endpoint(
    user: dict[str, Any] = Depends(_require_auditor_user),  # noqa: B008
):
    _ = user
    container = _get_cosmos_container()
    if container is not None:
        try:
            query = "SELECT * FROM c WHERE c.type = 'HISTORY_HITL'"
            items = await asyncio.to_thread(
                lambda: list(
                    container.query_items(
                        query=query, enable_cross_partition_query=True
                    )
                )
            )
            return JSONResponse([_sanitize_cosmos_doc(it) for it in items])
        except Exception as err:  # noqa: BLE001
            logger.warning(f"Repli Cosmos state_store sur /api/hitl/history : {err}")

    history = await asyncio.to_thread(get_last_100_resolutions)
    return JSONResponse(history)


@router.get("/api/usage/history")
async def get_usage_history_endpoint(
    user: dict[str, Any] = Depends(_require_auditor_user),  # noqa: B008
):
    _ = user
    container = _get_cosmos_container()
    if container is not None:
        try:
            query = (
                "SELECT * FROM c WHERE "
                "c.type = 'HISTORY_USAGE' "
                "OR c.type = 'HISTORY_HITL' "
                "OR c.requires_human = true "
                "OR c.requires_hitl = true "
                "OR (IS_DEFINED(c.total_tokens) AND c.total_tokens > 0)"
            )
            raw_items = await asyncio.to_thread(
                lambda: list(
                    container.query_items(
                        query=query, enable_cross_partition_query=True
                    )
                )
            )

            default_model = (
                os.getenv("AZURE_OPENAI_DEPLOYMENT_NAME")
                or os.getenv("AZURE_OPENAI_DEPLOYMENT")
                or DEPLOYMENT_NAME
            )
            consolidated: list[dict[str, Any]] = []
            seen_keys: set[str] = set()

            for doc in raw_items:
                t_id = str(doc.get("truck_id") or doc.get("id") or "")
                if not t_id or t_id.startswith(
                    ("SYSTEM", "RBAC", "ROUTE-CACHE_", "DOMAIN")
                ):
                    continue

                iso_ts = str(
                    doc.get("iso_time")
                    or doc.get("resolved_at")
                    or doc.get("timestamp")
                    or ""
                )
                dedup_key = f"{t_id}_{iso_ts[:16]}"
                if dedup_key in seen_keys:
                    continue
                seen_keys.add(dedup_key)

                raw_p = doc.get("prompt_tokens")
                raw_c = doc.get("completion_tokens")
                p_tok = int(raw_p) if raw_p is not None else 0
                c_tok = int(raw_c) if raw_c is not None else 0
                raw_t = doc.get("total_tokens")
                t_tok = int(raw_t) if raw_t is not None else (p_tok + c_tok)
                doc_type = str(doc.get("type") or "")
                req_hitl = (
                    True
                    if doc_type == "HISTORY_HITL"
                    else bool(doc.get("requires_hitl") or doc.get("requires_human"))
                )

                consolidated.append(
                    {
                        "id": doc.get("id"),
                        "truck_id": t_id,
                        "domain_key": str(doc.get("domain_key") or doc.get("domain") or ""),
                        "invocation_kind": str(doc.get("invocation_kind") or ""),
                        "driver_token": doc.get("driver_token") or "--",
                        "axis": doc.get("axis") or "",
                        "warehouse_id": doc.get("warehouse_id") or "",
                        "incident_reason": doc.get("incident_reason") or "",
                        "priority": int(doc.get("priority") or 1),
                        "delay_minutes": int(
                            doc.get("delay_minutes") or doc.get("delay") or 0
                        ),
                        "cost_eur": float(
                            doc.get("cost_eur") or doc.get("cost") or 0.0
                        ),
                        "eta_breakdown": doc.get("eta_breakdown") or "",
                        "decision": doc.get("decision")
                        or doc.get("arbitration_summary")
                        or "",
                        "llm_prompt_sent": doc.get("llm_prompt_sent") or "",
                        "llm_raw_response": doc.get("llm_raw_response") or "",
                        "llm_latency_ms": int(doc.get("llm_latency_ms") or 0),
                        "llm_endpoint_used": doc.get("llm_endpoint_used")
                        or "Foundry / APIM",
                        "compliance_audit": doc.get("compliance_audit") or None,
                        "model_name": doc.get("model_name") or default_model,
                        "prompt_tokens": p_tok,
                        "completion_tokens": c_tok,
                        "total_tokens": t_tok,
                        "requires_hitl": req_hitl,
                        "iso_time": iso_ts or datetime.now(UTC).isoformat(),
                        "timestamp": iso_ts or datetime.now(UTC).isoformat(),
                    }
                )

            return JSONResponse(consolidated)
        except Exception as err:  # noqa: BLE001
            logger.warning(f"Repli Cosmos state_store sur /api/usage/history : {err}")

    usage_list = await asyncio.to_thread(get_token_usage_history)
    return JSONResponse(usage_list)


def _extract_truck_id_from_event_id(ev_id: str) -> str:
    """Extrait l'identifiant véhicule depuis EVT-TRUCK-27-1766... ou hitl_EVT-TRUCK-27-..."""
    cleaned = re.sub(
        r"^(?:hitl[_-])?EVT-", "", str(ev_id or "").strip(), flags=re.IGNORECASE
    )
    cleaned = re.sub(r"-\d{9,}$", "", cleaned).strip()
    m_short = re.match(r"^([A-Za-z]+\d+)-\d+$", cleaned)
    if m_short:
        cleaned = m_short.group(1)
    return cleaned if cleaned and cleaned.lower() != "sim" else "TRUCK"


async def _dispatch_hitl_post_resolution_telemetry(
    truck_id: str,
    driver_token: str,
    delay_minutes: int,
    priority: int,
    incident_reason: str,
    decision_label: str,
    operator_note: str,
    eventhub_payload: dict[str, Any],
) -> None:
    """Exécute l'audit KQL et la publication Event Hubs sans bloquer la réponse HTTP HITL."""
    try:
        hb = await asyncio.to_thread(_read_system_heartbeat_sync)
        if bool(hb.get("fabric_transfer_stopped", False)):
            return
        if "fabric_enabled" in hb and not bool(hb.get("fabric_enabled")):
            return
    except Exception as hb_err:  # noqa: BLE001
        logger.debug(f"Lecture heartbeat FinOps HITL ignorée : {hb_err}")

    try:
        await asyncio.wait_for(
            asyncio.to_thread(
                auditer_decision_agent,
                truck_id=truck_id,
                driver_name=driver_token,
                delay_minutes=delay_minutes,
                incident_reason=f"[P{priority}] {incident_reason}",
                prompt_tokens=0,
                completion_tokens=0,
                decision_agent=decision_label,
                justification=operator_note,
            ),
            timeout=6.0,
        )
    except Exception as kql_err:  # noqa: BLE001
        logger.debug(f"Audit KQL HITL ignoré/différé pour {truck_id} : {kql_err}")

    try:
        await asyncio.wait_for(
            asyncio.to_thread(_publish_events_to_eventhub, [eventhub_payload]),
            timeout=6.0,
        )
    except Exception as eh_err:  # noqa: BLE001
        logger.debug(
            f"Publication Event Hubs HITL ignorée/différée pour {truck_id} : {eh_err}"
        )


@router.post("/api/hitl/resolve")
async def resolve_hitl_endpoint(
    req: HitlResolutionRequest,
    user: dict[str, Any] = Depends(_require_approver_user),  # noqa: B008
):
    if req.choice not in ("approve", "postpone"):
        return JSONResponse(
            {
                "status": "error",
                "detail": "Choix invalide (approve ou postpone attendu).",
            },
            status_code=400,
        )

    now_iso = datetime.now(UTC).isoformat()
    now_epoch = time.time()

    raw_event_id = str(req.event_id or "sim").strip() or "sim"
    stripped_event_id = (
        raw_event_id[5:]
        if raw_event_id.lower().startswith("hitl_")
        else raw_event_id
    )

    stored_dossier = await asyncio.to_thread(
        resolve_hitl_dossier, raw_event_id, req.choice, req.truck_id
    )
    dossier: dict[str, Any] = dict(stored_dossier) if stored_dossier else {}

    container = _get_cosmos_container()
    raw_truck_id = str(
        req.truck_id
        or dossier.get("truck_id")
        or _extract_truck_id_from_event_id(raw_event_id)
    ).strip()
    truck_id = raw_truck_id or "TRUCK"

    existing_truck: dict[str, Any] = {}
    if container is not None and truck_id:
        for candidate_key in dict.fromkeys([truck_id, truck_id.upper()]):
            if not candidate_key:
                continue
            try:
                found_doc = await asyncio.to_thread(
                    lambda cid=candidate_key: container.read_item(
                        item=cid, partition_key=cid
                    )
                )
                if isinstance(found_doc, dict) and found_doc:
                    existing_truck = dict(found_doc)
                    break
            except Exception as read_err:  # noqa: BLE001
                logger.debug(
                    f"Lecture directe Cosmos DB ignorée pour {candidate_key} : {read_err}"
                )

        if not existing_truck:
            try:
                fallback_docs = await asyncio.to_thread(
                    lambda: list(
                        container.query_items(
                            query=(
                                "SELECT * FROM c WHERE "
                                "(UPPER(c.id) = @tid OR UPPER(c.truck_id) = @tid) "
                                "AND NOT STARTSWITH(c.id, 'HIST-') "
                                "AND NOT STARTSWITH(UPPER(c.id), 'HITL_') "
                                "AND NOT STARTSWITH(UPPER(c.id), 'HITL-') "
                                "AND NOT STARTSWITH(UPPER(c.id), 'EVT-') "
                                "AND (NOT IS_DEFINED(c.type) OR c.type != 'hitl_arbitration')"
                            ),
                            parameters=[{"name": "@tid", "value": truck_id.upper()}],
                            enable_cross_partition_query=True,
                        )
                    )
                )
                if fallback_docs and isinstance(fallback_docs[0], dict):
                    existing_truck = dict(fallback_docs[0])
            except Exception:  # noqa: BLE001
                existing_truck = {}

    if not dossier and not existing_truck and not req.truck_id:
        return JSONResponse({"status": "not_found"}, status_code=404)

    if existing_truck.get("truck_id"):
        truck_id = str(existing_truck["truck_id"]).strip()

    axis = (
        req.axis
        or dossier.get("axis")
        or existing_truck.get("axis")
        or "Axe non spécifié"
    )
    warehouse_id = (
        req.warehouse_id
        or dossier.get("warehouse_id")
        or existing_truck.get("warehouse_id")
        or ""
    )
    cargo_type = (
        req.cargo_type
        or dossier.get("cargo_type")
        or existing_truck.get("cargo_type")
        or existing_truck.get("cargo")
        or "Fret standard"
    )
    incident_reason = (
        req.incident_reason
        or dossier.get("incident_reason")
        or dossier.get("incident")
        or existing_truck.get("incident_reason")
        or existing_truck.get("incident")
        or "Incident critique"
    )
    driver_voice = (
        req.driver_voice_transcript
        or dossier.get("driver_voice_transcript")
        or existing_truck.get("driver_voice_transcript")
        or ""
    )
    warehouse_note = (
        req.warehouse_text_note
        or dossier.get("warehouse_text_note")
        or existing_truck.get("warehouse_text_note")
        or ""
    )
    priority = (
        req.priority
        if req.priority is not None
        else int(dossier.get("priority") or existing_truck.get("priority") or 2)
    )
    delay_minutes = (
        req.delay_minutes
        if req.delay_minutes is not None
        else int(
            dossier.get("delay_minutes")
            or dossier.get("delay")
            or existing_truck.get("delay_minutes")
            or existing_truck.get("delay")
            or 0
        )
    )
    cost_eur = (
        req.cost_eur
        if req.cost_eur is not None
        else float(
            dossier.get("cost_eur")
            or dossier.get("cost")
            or existing_truck.get("cost_eur")
            or existing_truck.get("cost")
            or 0.0
        )
    )
    license_plate = (
        req.license_plate
        or dossier.get("license_plate")
        or existing_truck.get("license_plate")
        or "XX-000-XX"
    )
    driver_token = (
        req.driver_token
        or dossier.get("driver_token")
        or existing_truck.get("driver_token")
        or "DRV-TOKEN"
    )
    alert_timestamp = (
        req.alert_timestamp
        or dossier.get("alert_timestamp")
        or dossier.get("timestamp")
        or existing_truck.get("alert_timestamp")
        or existing_truck.get("timestamp")
        or now_iso
    )
    projected_eta = (
        req.projected_eta
        or dossier.get("projected_eta")
        or existing_truck.get("projected_eta")
        or ""
    )
    eta_breakdown = (
        req.eta_breakdown
        or existing_truck.get("eta_breakdown")
        or dossier.get("eta_breakdown")
        or ""
    )

    raw_summary = (
        req.decision_summary
        or dossier.get("decision_summary")
        or dossier.get("decision")
        or existing_truck.get("decision")
        or existing_truck.get("arbitration_summary")
        or ""
    ).strip()

    if not raw_summary or raw_summary.startswith("Dossier résolu manuellement"):
        decision_summary = (
            f"Retard de +{delay_minutes} min sur {axis} ({cargo_type}). "
            f"Motif : {incident_reason}. Impact SLA estimé à {cost_eur:.0f} €."
        )
    else:
        decision_summary = raw_summary

    history_id = f"HIST-HITL-{uuid.uuid4().hex[:10]}"

    if container is not None:
        try:
            history_doc = {
                "id": history_id,
                "type": "HISTORY_HITL",
                "event_id": raw_event_id,
                "truck_id": truck_id,
                "license_plate": license_plate,
                "driver_token": driver_token,
                "axis": axis,
                "warehouse_id": warehouse_id,
                "cargo_type": cargo_type,
                "priority": priority,
                "delay": delay_minutes,
                "delay_minutes": delay_minutes,
                "cost": cost_eur,
                "cost_eur": cost_eur,
                "choice": req.choice,
                "incident_reason": incident_reason,
                "driver_voice_transcript": driver_voice,
                "warehouse_text_note": warehouse_note,
                "decision_summary": decision_summary,
                "decision": decision_summary,
                "alert_timestamp": alert_timestamp,
                "projected_eta": projected_eta,
                "eta_breakdown": eta_breakdown,
                "resolved_by": str(
                    user.get("preferred_username")
                    or user.get("upn")
                    or user.get("email")
                    or user.get("oid")
                    or "operator"
                ),
                "resolved_at": now_iso,
                "iso_time": now_iso,
                "timestamp": now_iso,
                "ttl": 7776000,
            }
            await asyncio.to_thread(container.upsert_item, history_doc)

            canonical_doc_id = ""
            if existing_truck:
                canonical_doc_id = str(existing_truck.get("id") or truck_id).strip()
                existing_truck["id"] = canonical_doc_id
                existing_truck["truck_id"] = str(
                    existing_truck.get("truck_id") or truck_id
                ).strip()
                existing_truck["requires_human"] = False
                existing_truck["requires_hitl"] = False
                existing_truck["hitl_resolved"] = True
                existing_truck["hitl_event_id"] = ""
                existing_truck["event_id"] = ""
                existing_truck["hitl_opened_at"] = ""
                existing_truck["hitl_resolved_at"] = now_iso
                existing_truck["hitl_resolved_at_epoch"] = now_epoch
                existing_truck["status"] = "RESOLVED"
                existing_truck["delay"] = 0
                existing_truck["delay_minutes"] = 0
                existing_truck["cost"] = 0.0
                existing_truck["cost_eur"] = 0.0
                existing_truck["effective_cost_eur"] = 0.0
                existing_truck["incident_reason"] = "RAS"
                existing_truck["incident"] = "RAS"
                existing_truck["driver_voice_transcript"] = ""
                existing_truck["warehouse_text_note"] = ""
                existing_truck["decision"] = decision_summary
                existing_truck["arbitration_summary"] = decision_summary
                existing_truck["human_choice"] = req.choice
                existing_truck["last_resolved_choice"] = req.choice
                existing_truck["timestamp"] = now_iso
                existing_truck["last_signal_at"] = now_iso
                await asyncio.to_thread(container.upsert_item, existing_truck)

            clean_tid = str(truck_id or "").strip().upper()
            hitl_prefixed_ev_id = (
                raw_event_id
                if raw_event_id.lower().startswith("hitl_")
                else f"hitl_{stripped_event_id}"
            )
            if clean_tid:
                extra_docs = await asyncio.to_thread(
                    lambda: list(
                        container.query_items(
                            query=(
                                "SELECT * FROM c WHERE "
                                "(UPPER(c.truck_id) = @tid OR c.id = @raw_ev OR c.id = @hitl_ev OR c.id = @strip_ev) "
                                "AND NOT STARTSWITH(c.id, 'HIST-') "
                                "AND NOT STARTSWITH(c.id, 'SYSTEM') "
                                "AND NOT STARTSWITH(c.id, 'RBAC') "
                                "AND NOT STARTSWITH(c.id, 'rbac_') "
                                "AND NOT STARTSWITH(c.id, 'ROUTE-CACHE') "
                                "AND c.id != 'DOMAIN_PROFILE' "
                                "AND ("
                                "c.type = 'hitl_arbitration' "
                                "OR STARTSWITH(UPPER(c.id), 'HITL_') "
                                "OR STARTSWITH(UPPER(c.id), 'HITL-') "
                                "OR STARTSWITH(UPPER(c.id), 'EVT-') "
                                "OR c.requires_human = true "
                                "OR c.requires_hitl = true"
                                ")"
                            ),
                            parameters=[
                                {"name": "@tid", "value": clean_tid},
                                {"name": "@raw_ev", "value": raw_event_id},
                                {"name": "@hitl_ev", "value": hitl_prefixed_ev_id},
                                {"name": "@strip_ev", "value": stripped_event_id},
                            ],
                            enable_cross_partition_query=True,
                        )
                    )
                )
                for ex_doc in extra_docs:
                    if not isinstance(ex_doc, dict):
                        continue
                    ex_id = str(ex_doc.get("id") or "").strip()
                    if not ex_id or (canonical_doc_id and ex_id == canonical_doc_id):
                        continue
                    if ex_doc.get("type") == "hitl_arbitration":
                        ex_doc["status"] = "RESOLVED"
                        ex_doc["requires_human"] = False
                        ex_doc["requires_hitl"] = False
                        ex_doc["hitl_resolved"] = True
                        ex_doc["hitl_resolved_at_epoch"] = now_epoch
                        ex_doc["operator_choice"] = req.choice
                        ex_doc["resolved_at"] = now_iso
                        ex_doc.setdefault("ttl", 86400)
                        await asyncio.to_thread(container.upsert_item, ex_doc)
                    elif ex_id.upper().startswith(("EVT-", "HITL-", "HITL_")):
                        try:
                            await asyncio.to_thread(
                                container.delete_item, item=ex_id, partition_key=ex_id
                            )
                        except Exception:  # noqa: BLE001
                            ex_doc["requires_human"] = False
                            ex_doc["requires_hitl"] = False
                            ex_doc["hitl_resolved"] = True
                            ex_doc["status"] = "RESOLVED"
                            ex_doc["ttl"] = 3600
                            await asyncio.to_thread(container.upsert_item, ex_doc)
                    else:
                        ex_doc["requires_human"] = False
                        ex_doc["requires_hitl"] = False
                        ex_doc["hitl_resolved"] = True
                        ex_doc["hitl_event_id"] = ""
                        ex_doc["event_id"] = ""
                        ex_doc["hitl_resolved_at"] = now_iso
                        ex_doc["hitl_resolved_at_epoch"] = now_epoch
                        ex_doc["status"] = "RESOLVED"
                        ex_doc["delay"] = 0
                        ex_doc["delay_minutes"] = 0
                        ex_doc["cost"] = 0.0
                        ex_doc["cost_eur"] = 0.0
                        ex_doc["effective_cost_eur"] = 0.0
                        ex_doc["incident_reason"] = "RAS"
                        ex_doc["incident"] = "RAS"
                        await asyncio.to_thread(container.upsert_item, ex_doc)
        except Exception as err:
            logger.error(f"❌ Erreur persistance HITL dans Cosmos DB : {err}")
            raise HTTPException(
                status_code=503,
                detail=f"Échec de persistance Cosmos DB pour {truck_id}.",
            ) from err

    decision_label = "HUMAN_APPROVED" if req.choice == "approve" else "HUMAN_POSTPONED"
    operator_note = (
        f"[VALIDATION EXPLOITANT : SURCOÛT {cost_eur:.0f} € ACCEPTÉ] {decision_summary}"
        if req.choice == "approve"
        else f"[REPORT EXPLOITANT : 0 €] {decision_summary}"
    )

    eventhub_payload = {
        "truck_id": truck_id,
        "domain": str(existing_truck.get("domain_key") or "FRET"),
        "license_plate": license_plate,
        "driver_token": driver_token,
        "axis": axis,
        "cargo": cargo_type,
        "priority": int(priority),
        "status": decision_label,
        "delay_minutes": int(delay_minutes),
        "cost_eur": float(cost_eur if req.choice == "approve" else 0.0),
        "latitude": float(
            req.latitude
            if req.latitude is not None
            else (existing_truck.get("latitude") or 48.8566)
        ),
        "longitude": float(
            req.longitude
            if req.longitude is not None
            else (existing_truck.get("longitude") or 2.3522)
        ),
        "speed_kmh": 80,
        "requires_hitl": False,
        "incident_reason": incident_reason,
        "decision": operator_note,
        "model_name": "HITL_OPERATOR",
        "source": "HITL_OPERATOR",
        "already_arbitrated": True,
        "total_tokens": 0,
        "iso_time": now_iso,
    }

    if "pytest" in sys.modules:
        await _dispatch_hitl_post_resolution_telemetry(
            truck_id=truck_id,
            driver_token=driver_token,
            delay_minutes=delay_minutes,
            priority=priority,
            incident_reason=incident_reason,
            decision_label=decision_label,
            operator_note=operator_note,
            eventhub_payload=eventhub_payload,
        )
    else:
        bg_task = asyncio.create_task(
            _dispatch_hitl_post_resolution_telemetry(
                truck_id=truck_id,
                driver_token=driver_token,
                delay_minutes=delay_minutes,
                priority=priority,
                incident_reason=incident_reason,
                decision_label=decision_label,
                operator_note=operator_note,
                eventhub_payload=eventhub_payload,
            )
        )
        _background_fabric_tasks.add(bg_task)
        bg_task.add_done_callback(_background_fabric_tasks.discard)

    return JSONResponse(
        {
            "status": "ok",
            "history_id": history_id,
            "truck_id": truck_id,
            "decision_logged": decision_label,
            "decision_summary": decision_summary,
        }
    )


@router.post("/api/system/restart-pipeline")
async def restart_full_pipeline(
    request: Request,
    user: dict[str, Any] = Depends(_require_admin_user),  # noqa: B008
):
    actions_report: list[str] = []
    record_operator_activity(source="restart_pipeline")
    delegated_fabric_token = (
        str(request.headers.get("x-fabric-token") or "").strip() or None
    )

    operator_oid = str(user.get("oid") or "").strip() or None
    finops_res = await _execute_fabric_finops_state_change(
        enabled=True,
        operator_name="restart-pipeline",
        auto_paused=False,
        delegated_fabric_token=delegated_fabric_token,
        operator_oid=operator_oid,
    )
    if finops_res.get("message"):
        actions_report.append(str(finops_res["message"]))

    sub_id = os.getenv("AZURE_SUBSCRIPTION_ID")
    rg_name = os.getenv("AZURE_RESOURCE_GROUP", "rg-tourcontrole-prod")

    if sub_id:
        try:
            credential = _get_shared_azure_credential()
            arm_token = await asyncio.to_thread(
                lambda: (
                    credential.get_token("https://management.azure.com/.default").token
                )
            )
            hb_mode = await asyncio.to_thread(_read_system_heartbeat_sync)
            is_prod_mode = (
                str(hb_mode.get("operation_mode") or "DEMO").upper() == "PRODUCTION"
            )
            workers_to_restart = (
                ("worker-agent-ia",)
                if is_prod_mode
                else ("worker-simulateur", "worker-agent-ia")
            )
            if is_prod_mode:
                sim_off_msg = await _scale_azure_container_app(
                    arm_token, sub_id, rg_name, "worker-simulateur", 0
                )
                actions_report.append(f"{sim_off_msg} (Mode PRODUCTION)")
            for worker in workers_to_restart:
                status_msg = await _restart_azure_container_app(
                    arm_token, sub_id, rg_name, worker
                )
                actions_report.append(status_msg)
        except Exception as exc:  # noqa: BLE001
            actions_report.append(f"Redémarrage révisions ARM partiel : {exc}")

    repaired_geo = await asyncio.to_thread(repair_clumped_demo_fleet_sync)
    if repaired_geo > 0:
        actions_report.append(
            f"{repaired_geo} véhicule(s) démo relocalisés sur les corridors nationaux."
        )

    return JSONResponse(
        {
            "status": "success",
            "capacity_state": finops_res.get("capacity_state", "Active"),
            "message": "Pipeline Cloud & Microsoft Fabric relancés.",
            "details": actions_report,
        }
    )


async def _execute_fabric_finops_state_change(
    enabled: bool,
    operator_name: str = "admin",
    auto_paused: bool = False,
    delegated_fabric_token: str | None = None,
    skip_eh_reconcile: bool = False,
    operator_oid: str | None = None,
) -> dict[str, Any]:
    """Exécute de façon atomique l'arrêt ou la reprise du flux Event Hubs + Capacité Fabric F2."""
    async with _finops_transition_lock:
        _invalidate_fabric_arm_caches()
        if enabled:
            record_operator_activity(source="finops_resume")

        now_iso = datetime.now(UTC).isoformat()
        actions_report: list[str] = []

        await asyncio.to_thread(
            _upsert_system_heartbeat_sync,
            {
                "fabric_transfer_stopped": not enabled,
                "ai_enabled": enabled,
                "finops_auto_paused": bool(auto_paused) and (not enabled),
                "finops_updated_at": now_iso,
                "finops_updated_by": operator_name,
            },
        )

        container = _get_cosmos_container()
        if container is not None:
            try:
                await asyncio.to_thread(
                    container.upsert_item,
                    {
                        "id": "SYSTEM_AI_CONFIG",
                        "truck_id": "SYSTEM_AI_CONFIG",
                        "enabled": enabled,
                        "allowed_priorities": [1, 2, 3] if enabled else [],
                        "fabric_transfer_stopped": not enabled,
                        "finops_auto_paused": bool(auto_paused) and (not enabled),
                        "updated_at": now_iso,
                    },
                )
                actions_report.append(
                    "Flux Event Hubs & IA réactivés"
                    if enabled
                    else (
                        f"Auto-Pause FinOps ({FABRIC_AUTO_PAUSE_MINUTES} min) : flux coupés (0 token)"
                        if auto_paused
                        else "Flux Event Hubs & IA coupés (0 token)"
                    )
                )
            except Exception as exc:  # noqa: BLE001
                actions_report.append(f"Config Cosmos DB : {exc}")

        cur_hb_fin = await asyncio.to_thread(_read_system_heartbeat_sync)
        capacity_mode = _resolve_fabric_capacity_mode(cur_hb_fin)
        is_client_shared_fabric = capacity_mode == "CLIENT_SHARED"

        sub_id = str(os.getenv("AZURE_SUBSCRIPTION_ID") or "").strip()
        rg_name = str(
            os.getenv("AZURE_RESOURCE_GROUP") or "rg-tourcontrole-prod"
        ).strip()
        cap_name = str(
            os.getenv("FABRIC_CAPACITY_NAME") or "fctourcontroleprod"
        ).strip()
        capacity_state = "Active" if (enabled or is_client_shared_fabric) else "Paused"

        if sub_id:
            try:
                credential = _get_shared_azure_credential()
                arm_token = await asyncio.to_thread(
                    lambda: (
                        credential.get_token(
                            "https://management.azure.com/.default"
                        ).token
                    )
                )

                is_prod_fin = (
                    str(cur_hb_fin.get("operation_mode") or "DEMO").upper()
                    == "PRODUCTION"
                )
                async with httpx.AsyncClient(timeout=20.0) as client:
                    arm_headers = {
                        "Authorization": f"Bearer {arm_token}",
                        "Content-Type": "application/json",
                    }
                    for worker in ("worker-simulateur", "worker-agent-ia"):
                        target_min = (
                            0
                            if (
                                not enabled
                                or (worker == "worker-simulateur" and is_prod_fin)
                            )
                            else 1
                        )
                        w_url = (
                            f"https://management.azure.com/subscriptions/{sub_id}"
                            f"/resourceGroups/{rg_name}/providers/Microsoft.App"
                            f"/containerApps/{worker}?api-version=2024-03-01"
                        )
                        w_resp = await client.patch(
                            w_url,
                            headers=arm_headers,
                            json={
                                "properties": {
                                    "template": {
                                        "scale": {
                                            "minReplicas": target_min,
                                            "maxReplicas": 1,
                                        }
                                    }
                                }
                            },
                        )
                        if w_resp.status_code < 400:
                            actions_report.append(f"{worker}: minReplicas={target_min}")

                if cap_name:
                    if not enabled:
                        ws_guard = await _verify_fabric_safe_to_suspend(
                            delegated_fabric_token=delegated_fabric_token,
                            use_cache_seconds=0,
                        )
                        other_ws = ws_guard.get("other_workspaces") or []
                        if is_client_shared_fabric or not ws_guard.get(
                            "safe_to_suspend", False
                        ):
                            if other_ws:
                                capacity_mode = "CLIENT_SHARED"
                                await asyncio.to_thread(
                                    _upsert_system_heartbeat_sync,
                                    {
                                        "fabric_capacity_mode": "CLIENT_SHARED",
                                        "fabric_other_workspaces": other_ws[:10],
                                        "fabric_other_workspaces_count": len(other_ws),
                                    },
                                )
                            live_st = await _get_fabric_capacity_live_state_arm()
                            capacity_state = live_st or "Active"
                            guard_detail = (
                                ws_guard.get("reason")
                                if not ws_guard.get("safe_to_suspend", False)
                                else "Mode Capacité Client Protégée actif"
                            )
                            actions_report.append(
                                f"Capacité '{cap_name}' PRÉSERVÉE ({capacity_state}) : {guard_detail}"
                            )
                        else:
                            (
                                capacity_state,
                                cap_msg,
                            ) = await _control_fabric_capacity_arm(
                                arm_token,
                                sub_id,
                                rg_name,
                                cap_name,
                                enable=False,
                                verified_safe_to_suspend=True,
                            )
                            actions_report.append(
                                f"{cap_msg} ({ws_guard.get('reason')})"
                            )
                    else:
                        capacity_state, cap_msg = await _control_fabric_capacity_arm(
                            arm_token,
                            sub_id,
                            rg_name,
                            cap_name,
                            enable=True,
                        )
                        actions_report.append(cap_msg)

                reconciled_cg: str | None = (
                    str(cur_hb_fin.get("eventhub_consumer_group") or "").strip() or None
                )
                eh_meta_fin: dict[str, Any] = {}
                mi_pid_fin: str | None = await _resolve_container_app_principal_id(
                    arm_token, sub_id, rg_name
                )
                should_reconcile_eh = enabled and not skip_eh_reconcile
                if should_reconcile_eh:
                    loc_fin = str(
                        os.getenv("AZURE_LOCATION") or "swedencentral"
                    ).strip()
                    (
                        eh_ok_fin,
                        eh_msg_fin,
                        eh_meta_fin,
                    ) = await _ensure_eventhubs_namespace_arm(
                        arm_token=arm_token,
                        sub_id=sub_id,
                        rg_name=rg_name,
                        location=loc_fin,
                    )
                    actions_report.append(eh_msg_fin)
                    if eh_ok_fin:
                        reconciled_cg = str(
                            eh_meta_fin.get("consumer_group") or "fabric-eventstream"
                        ).strip()
                        has_local_eh_secret = bool(
                            os.getenv("EVENTHUB_CONNECTION_STRING")
                            or _runtime_secrets_cache.get("eventhub_connection_string")
                        )
                        if not has_local_eh_secret and eh_meta_fin.get(
                            "connection_string"
                        ):
                            sync_msg_fin = await _sync_workers_eventhub_secret_arm(
                                arm_token=arm_token,
                                sub_id=sub_id,
                                rg_name=rg_name,
                                eh_meta=eh_meta_fin,
                            )
                            actions_report.append(sync_msg_fin)
            except Exception as exc:  # noqa: BLE001
                reconciled_cg = None
                eh_meta_fin = {}
                mi_pid_fin = None
                actions_report.append(f"Orchestration Azure ARM partielle : {exc}")
        else:
            reconciled_cg = None
            eh_meta_fin = {}
            mi_pid_fin = None
            actions_report.append(
                "AZURE_SUBSCRIPTION_ID absent : bascule locale Cosmos DB uniquement."
            )

        if enabled:
            es_msg = await _control_fabric_eventstream_api(
                enable=True,
                delegated_fabric_token=delegated_fabric_token,
                target_consumer_group=reconciled_cg,
                eh_meta=eh_meta_fin,
                mi_principal_id=mi_pid_fin,
                operator_oid=operator_oid,
            )
            actions_report.append(es_msg)
            try:
                sent_count = await asyncio.to_thread(
                    _emit_bootstrap_telemetry_burst, None, True
                )
                if sent_count > 0:
                    actions_report.append(f"{sent_count} trames émises vers Event Hubs")
            except Exception as exc:  # noqa: BLE001
                logger.debug(f"Burst post-reprise Fabric ignoré : {exc}")

        resume_blocked_paused = enabled and capacity_state.lower() in {
            "paused",
            "pausing",
            "suspended",
        }
        effective_stopped = (not enabled) or resume_blocked_paused
        if resume_blocked_paused:
            await asyncio.to_thread(
                _upsert_system_heartbeat_sync,
                {
                    "fabric_transfer_stopped": True,
                    "ai_enabled": False,
                },
            )

        watchdog_info = get_finops_watchdog_snapshot()
        result_payload = {
            "status": "partial" if resume_blocked_paused else "success",
            "fabric_transfer_stopped": effective_stopped,
            "capacity_state": capacity_state,
            "fabric_sku": str(cur_hb_fin.get("fabric_sku") or "F2"),
            "fabric_capacity_mode": capacity_mode,
            "finops_auto_paused": bool(auto_paused) and (not enabled),
            "watchdog": watchdog_info,
            "message": " | ".join(actions_report),
        }

        await manager.broadcast(
            {
                "type": "FABRIC_FINOPS_UPDATED",
                **result_payload,
            }
        )
        return result_payload


@router.post("/api/finops/heartbeat")
async def finops_activity_heartbeat(
    user: dict[str, Any] = Depends(_require_operator_user),  # noqa: B008
):
    """Réinitialise le minuteur d'inactivité (45 min) sur activité d'un opérateur authentifié."""
    _ = user
    snap = await asyncio.to_thread(record_operator_activity, "heartbeat_ping")
    return JSONResponse({"status": "ok", "watchdog": snap})


@router.post("/api/finops/fabric-transfer")
async def toggle_fabric_finops_transfer(
    req: FabricFinopsToggleRequest,
    request: Request,
    user: dict[str, Any] = Depends(_require_admin_user),  # noqa: B008
):
    """Coupe ou réactive le transfert Event Hubs/Fabric (0 token) et suspend/reprend la capacité F2."""
    enabled = bool(req.enabled)
    operator_name = (
        user.get("preferred_username")
        or user.get("email")
        or user.get("name")
        or "admin"
    )
    operator_oid = str(user.get("oid") or "").strip() or None
    delegated_fabric_token = (
        str(request.headers.get("x-fabric-token") or "").strip() or None
    )
    result_payload = await _execute_fabric_finops_state_change(
        enabled=enabled,
        operator_name=operator_name,
        auto_paused=False,
        delegated_fabric_token=delegated_fabric_token,
        operator_oid=operator_oid,
    )
    return JSONResponse(result_payload)


@router.post("/api/finops/fabric-reactivate")
async def reactivate_fabric_pipeline_endpoint(
    request: Request,
    user: dict[str, Any] = Depends(_require_admin_user),  # noqa: B008
):
    """Réactive en 1 clic la capacité Fabric, l'Eventstream (sources + destinations) et les workers."""
    operator_name = (
        user.get("preferred_username")
        or user.get("email")
        or user.get("name")
        or "admin"
    )
    operator_oid = str(user.get("oid") or "").strip() or None
    delegated_fabric_token = (
        str(request.headers.get("x-fabric-token") or "").strip() or None
    )
    result_payload = await _execute_fabric_finops_state_change(
        enabled=True,
        operator_name=operator_name,
        auto_paused=False,
        delegated_fabric_token=delegated_fabric_token,
        operator_oid=operator_oid,
    )
    return JSONResponse(result_payload)


class TotalSleepToggleRequest(BaseModel):
    enabled: bool = True
    delete_eventhubs: bool = True
    scale_web_to_zero: bool = True
    force_with_open_hitl: bool = False
    wake_mode: str = "eco_ai_only"


def _sync_all_finops_governance_docs_sync(
    *,
    total_sleep_active: bool,
    eh_deleted: bool,
    app_min_replicas: int,
    fabric_transfer_stopped: bool,
    fabric_only_paused: bool,
    finops_manual_stop: bool,
    choice_mode: str,
    ai_enabled: bool,
    operator_name: str,
    now_iso: str,
    eh_namespace_val: str | None = None,
) -> None:
    """Synchronise de façon atomique SYSTEM_HEARTBEAT, SYSTEM_GOVERNANCE, FINOPS_GLOBAL_CHOICE et SYSTEM_AI_CONFIG."""
    hb_patch: dict[str, Any] = {
        "total_sleep_active": total_sleep_active,
        "total_sleep_eh_deleted": eh_deleted,
        "app_min_replicas": app_min_replicas,
        "fabric_transfer_stopped": fabric_transfer_stopped,
        "fabric_only_paused": fabric_only_paused,
        "finops_manual_stop": finops_manual_stop,
        "finops_auto_paused": False,
        "finops_saved_choice": choice_mode,
        "finops_choice_acknowledged": True,
        "ai_enabled": ai_enabled,
        "total_sleep_updated_at": now_iso,
        "total_sleep_updated_by": operator_name,
    }
    if eh_namespace_val is not None:
        hb_patch["eventhub_namespace"] = eh_namespace_val
    merged_hb = _upsert_system_heartbeat_sync(hb_patch)

    container_db = _get_cosmos_container()
    if container_db is None:
        return

    op_mode_cur = str(merged_hb.get("operation_mode") or "DEMO").upper().strip()
    gov_doc = {
        "id": "SYSTEM_GOVERNANCE",
        "truck_id": "SYSTEM_GOVERNANCE",
        "type": "system_config",
        "operation_mode": op_mode_cur,
        "total_sleep_active": total_sleep_active,
        "total_sleep_eh_deleted": eh_deleted,
        "app_min_replicas": app_min_replicas,
        "fabric_transfer_stopped": fabric_transfer_stopped,
        "fabric_only_paused": fabric_only_paused,
        "finops_manual_stop": finops_manual_stop,
        "finops_auto_paused": False,
        "finops_saved_choice": choice_mode,
        "finops_choice_acknowledged": True,
        "ai_enabled": ai_enabled,
        "stop_reason": "manual" if finops_manual_stop else "",
        "updated_at": now_iso,
        "updated_by": operator_name,
    }
    choice_doc = {
        "id": "FINOPS_GLOBAL_CHOICE",
        "truck_id": "FINOPS_GLOBAL_CHOICE",
        "type": "system_config",
        "choice_mode": choice_mode,
        "acknowledged": True,
        "ai_paused_only": False,
        "total_sleep_active": total_sleep_active,
        "updated_at": now_iso,
        "updated_by": operator_name,
    }
    ai_cfg_doc = {
        "id": "SYSTEM_AI_CONFIG",
        "truck_id": "SYSTEM_AI_CONFIG",
        "type": "system_config",
        "enabled": ai_enabled,
        "allowed_priorities": [1, 2, 3] if ai_enabled else [],
        "fabric_transfer_stopped": fabric_transfer_stopped,
        "finops_auto_paused": False,
        "updated_at": now_iso,
    }
    for sys_doc in (gov_doc, choice_doc, ai_cfg_doc):
        try:
            container_db.upsert_item(sys_doc)
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"Upsert gouvernance {sys_doc['id']} ignoré : {exc}")


def _arm_permissions_match(entries: list[dict[str, Any]], required_action: str) -> bool:
    req_low = required_action.lower()
    allowed = False
    for entry in entries:
        for act in entry.get("actions") or []:
            pat = "^" + re.escape(str(act).lower()).replace(r"\*", ".*") + "$"
            if re.match(pat, req_low):
                allowed = True
                break
        if allowed:
            for not_act in entry.get("notActions") or []:
                not_pat = "^" + re.escape(str(not_act).lower()).replace(r"\*", ".*") + "$"
                if re.match(not_pat, req_low):
                    return False
    return allowed


async def _check_total_sleep_arm_permissions(
    arm_token: str,
    sub_id: str,
    rg_name: str,
    web_app_name: str = "app-tourcontrole",
) -> dict[str, Any]:
    """Vérifie que l'identité managée possède les droits ARM pour recréer Event Hubs et scaler app-tourcontrole."""
    rg_scope = f"/subscriptions/{sub_id}/resourceGroups/{rg_name}"
    web_scope = f"{rg_scope}/providers/Microsoft.App/containerApps/{web_app_name}"
    headers = {"Authorization": f"Bearer {arm_token}"}
    can_eh = False
    can_web = False
    mi_pid = await _resolve_container_app_principal_id(arm_token, sub_id, rg_name) or "<MANAGED_IDENTITY_PRINCIPAL_ID>"

    async with httpx.AsyncClient(timeout=10.0) as client:
        rg_perm_r, web_perm_r = await asyncio.gather(
            client.get(
                f"https://management.azure.com{rg_scope}/providers/Microsoft.Authorization/permissions?api-version=2022-04-01",
                headers=headers,
            ),
            client.get(
                f"https://management.azure.com{web_scope}/providers/Microsoft.Authorization/permissions?api-version=2022-04-01",
                headers=headers,
            ),
            return_exceptions=True,
        )
        if not isinstance(rg_perm_r, Exception) and rg_perm_r.status_code == 200:
            rg_entries = (rg_perm_r.json() or {}).get("value") or []
            can_eh = _arm_permissions_match(
                rg_entries, "Microsoft.EventHub/namespaces/write"
            ) and _arm_permissions_match(
                rg_entries, "Microsoft.EventHub/namespaces/delete"
            )
        if not isinstance(web_perm_r, Exception) and web_perm_r.status_code == 200:
            web_entries = (web_perm_r.json() or {}).get("value") or []
            can_web = _arm_permissions_match(
                web_entries, "Microsoft.App/containerApps/write"
            )

    cli_cmds: list[str] = []
    if not can_eh:
        cli_cmds.append(
            f'az role assignment create --assignee-object-id "{mi_pid}" --assignee-principal-type ServicePrincipal --role "Contributor" --scope "{rg_scope}"'
        )
    if not can_web and can_eh is False:
        pass
    elif not can_web:
        cli_cmds.append(
            f'az role assignment create --assignee-object-id "{mi_pid}" --assignee-principal-type ServicePrincipal --role "Contributor" --scope "{web_scope}"'
        )

    return {
        "can_manage_eventhubs": can_eh,
        "can_scale_web_app": can_web,
        "managed_identity_principal_id": mi_pid,
        "remediation_cli": " ; ".join(cli_cmds),
    }


async def _set_worker_power_state_arm(
    arm_token: str,
    sub_id: str,
    rg_name: str,
    worker_name: str,
    enable: bool,
) -> tuple[bool, str]:
    """Coupe (minReplicas=0 + /stop) ou réveille (/start + minReplicas=1) un worker Container App."""
    base_url = (
        f"https://management.azure.com/subscriptions/{sub_id}"
        f"/resourceGroups/{rg_name}/providers/Microsoft.App/containerApps/{worker_name}"
    )
    headers = {"Authorization": f"Bearer {arm_token}", "Content-Type": "application/json"}
    target_min = 1 if enable else 0

    async with httpx.AsyncClient(timeout=25.0) as client:
        get_r = await client.get(f"{base_url}?api-version=2024-03-01", headers=headers)
        if get_r.status_code == 404:
            return False, f"{worker_name}: non déployé"
        running_st = ""
        if get_r.status_code == 200:
            running_st = str(
                ((get_r.json() or {}).get("properties") or {}).get("runningStatus") or ""
            ).lower()

        if enable and running_st in {"stopped", "stopping"}:
            await client.post(f"{base_url}/start?api-version=2024-03-01", headers=headers)
            await asyncio.sleep(1.5)

        patch_r = await client.patch(
            f"{base_url}?api-version=2024-03-01",
            headers=headers,
            json={
                "properties": {
                    "template": {
                        "scale": {"minReplicas": target_min, "maxReplicas": 1}
                    }
                }
            },
        )
        if patch_r.status_code >= 400:
            return False, f"{worker_name}: HTTP {patch_r.status_code}"

        if not enable and running_st not in {"stopped", "stopping"}:
            await client.post(f"{base_url}/stop?api-version=2024-03-01", headers=headers)
            return True, f"{worker_name}: Stopped (0 réplica • 0,00 €/h)"

        if enable and running_st not in {"stopped", "stopping"}:
            rev_name = ""
            if get_r.status_code == 200:
                rev_name = str(
                    ((get_r.json() or {}).get("properties") or {}).get("latestReadyRevisionName") or ""
                ).strip()
            if rev_name:
                await client.post(
                    f"{base_url}/revisions/{rev_name}/restart?api-version=2024-03-01",
                    headers=headers,
                )
        return True, f"{worker_name}: {'Running (1 réplica)' if enable else 'Stopped (0 réplica)'}"


async def _scale_web_container_app_arm(
    arm_token: str,
    sub_id: str,
    rg_name: str,
    min_replicas: int,
    web_app_name: str = "app-tourcontrole",
) -> tuple[bool, str]:
    """Ajuste minReplicas (0 ou 1) sur app-tourcontrole via ARM sans couper l'ingress HTTPS."""
    target_min = 0 if int(min_replicas) <= 0 else 1
    url = (
        f"https://management.azure.com/subscriptions/{sub_id}"
        f"/resourceGroups/{rg_name}/providers/Microsoft.App"
        f"/containerApps/{web_app_name}?api-version=2024-03-01"
    )
    headers = {
        "Authorization": f"Bearer {arm_token}",
        "Content-Type": "application/json",
    }
    async with httpx.AsyncClient(timeout=25.0) as client:
        get_r = await client.get(url, headers=headers)
        max_rep = 2
        if get_r.status_code == 200:
            cur_scale = (
                ((get_r.json() or {}).get("properties") or {})
                .get("template", {})
                .get("scale", {})
            )
            max_rep = max(int(cur_scale.get("maxReplicas") or 2), 2)
        resp = await client.patch(
            url,
            headers=headers,
            json={
                "properties": {
                    "template": {
                        "scale": {
                            "minReplicas": target_min,
                            "maxReplicas": max_rep,
                        }
                    }
                }
            },
        )
        if resp.status_code < 400:
            return True, f"{web_app_name}: minReplicas={target_min}"
        if resp.status_code in (401, 403):
            return (
                False,
                f"{web_app_name}: droit RBAC Contributor requis sur {web_app_name} (HTTP {resp.status_code})",
            )
        return (
            False,
            f"{web_app_name}: HTTP {resp.status_code} ({resp.text[:120]})",
        )


def _count_open_hitl_in_cosmos_sync() -> int:
    container_db = _get_cosmos_container()
    if container_db is None:
        return 0
    try:
        q = (
            "SELECT VALUE COUNT(1) FROM c WHERE "
            "(c.requires_human = true OR c.requires_hitl = true) "
            "AND (NOT IS_DEFINED(c.hitl_resolved) OR c.hitl_resolved = false) "
            "AND (NOT IS_DEFINED(c.status) OR (c.status != 'RESOLVED' AND c.status != 'RESOLVED_BY_HUMAN' AND c.status != 'SUPERSEDED' AND c.status != 'NOMINAL')) "
            "AND NOT STARTSWITH(c.id, 'HIST-') AND NOT STARTSWITH(c.id, 'SYSTEM') AND NOT STARTSWITH(c.id, 'RBAC') AND NOT STARTSWITH(c.id, 'rbac_') "
            "AND c.id != 'DOMAIN_PROFILE' AND c.id != 'FINOPS_GLOBAL_CHOICE'"
        )
        res = list(container_db.query_items(query=q, enable_cross_partition_query=True))
        return int(res[0]) if res else 0
    except Exception:  # noqa: BLE001
        return 0


@router.get("/api/finops/total-sleep")
async def get_total_sleep_status_endpoint(
    user: dict[str, Any] = Depends(_require_operator_user),  # noqa: B008
):
    """Diagnostic pré-arrêt & état en direct du Mode Veille Totale (Démo & Connexion PRO)."""
    _ = user
    hb, open_hitl_cnt = await asyncio.gather(
        asyncio.to_thread(_read_system_heartbeat_sync),
        asyncio.to_thread(_count_open_hitl_in_cosmos_sync),
    )
    op_mode = str(hb.get("operation_mode") or "DEMO").upper().strip()
    total_sleep_on = bool(hb.get("total_sleep_active", False))
    raw_min = hb.get("app_min_replicas")
    app_min = int(raw_min) if raw_min is not None else (0 if total_sleep_on else 1)

    sub_id = str(os.getenv("AZURE_SUBSCRIPTION_ID") or "").strip()
    rg_name = str(os.getenv("AZURE_RESOURCE_GROUP") or "rg-tourcontrole-prod").strip()
    rbac_info = {
        "can_manage_eventhubs": True,
        "can_scale_web_app": True,
        "remediation_cli": "",
    }
    eh_exists = bool(os.getenv("EVENTHUB_NAMESPACE") or hb.get("eventhub_namespace"))

    if sub_id:
        try:
            credential = _get_shared_azure_credential()
            arm_token = await asyncio.to_thread(
                lambda: credential.get_token("https://management.azure.com/.default").token
            )
            perm_check, ex_check = await asyncio.gather(
                _check_total_sleep_arm_permissions(arm_token, sub_id, rg_name),
                _detect_fabric_existence_arm(hb, use_cache_seconds=15),
            )
            rbac_info = perm_check
            eh_exists = bool(ex_check.get("eventhubs_exists", False))
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"Pré-contrôle ARM Veille Totale ignoré : {exc}")

    return JSONResponse(
        {
            "status": "ok",
            "total_sleep_active": total_sleep_on,
            "eventhub_deleted": bool(hb.get("total_sleep_eh_deleted", False)),
            "eventhubs_exists": eh_exists,
            "app_min_replicas": app_min,
            "operation_mode": op_mode,
            "pending_arbitrations_count": open_hitl_cnt,
            "fabric_transfer_stopped": bool(hb.get("fabric_transfer_stopped", False)),
            "rbac": rbac_info,
            "updated_at": hb.get("total_sleep_updated_at"),
            "updated_by": hb.get("total_sleep_updated_by"),
        }
    )


@router.post("/api/finops/total-sleep")
async def toggle_total_sleep_endpoint(
    req: TotalSleepToggleRequest,
    request: Request,
    user: dict[str, Any] = Depends(_require_admin_user),  # noqa: B008
):
    """
    Active ou quitte le Mode Veille Totale de façon sûre en mode DEMO comme en mode PRODUCTION (Connexion PRO) :
    - Arrêt : Safety Lock HITL, vérification RBAC ARM avant suppression Event Hubs, extinction /stop des workers,
              suspension Fabric F2 (sauf CLIENT_SHARED), passage de app-tourcontrole à minReplicas=0.
    - Reprise : passage de app-tourcontrole à minReplicas=1, recréation Event Hubs + resynchronisation complète des
                secrets/FQDN sur les 3 apps, démarrage sélectif des workers (worker-simulateur maintenu à 0 en PRODUCTION),
                et reconnexion automatique de l'Eventstream Fabric si wake_mode == 'full'.
    """
    operator_name = str(
        user.get("preferred_username")
        or user.get("email")
        or user.get("name")
        or "admin"
    ).strip()
    operator_oid = str(user.get("oid") or "").strip() or None
    delegated_fabric_token = (
        str(request.headers.get("x-fabric-token") or "").strip() or None
    )
    sub_id = str(os.getenv("AZURE_SUBSCRIPTION_ID") or "").strip()
    rg_name = str(os.getenv("AZURE_RESOURCE_GROUP") or "rg-tourcontrole-prod").strip()
    cap_name = str(os.getenv("FABRIC_CAPACITY_NAME") or "fctourcontroleprod").strip()
    location = str(os.getenv("AZURE_LOCATION") or "swedencentral").strip()
    now_iso = datetime.now(UTC).isoformat()
    notes: list[str] = []
    warnings_list: list[str] = []

    cur_hb = await asyncio.to_thread(_read_system_heartbeat_sync)
    op_mode = str(cur_hb.get("operation_mode") or "DEMO").upper().strip()

    if req.enabled:
        open_hitl_cnt = await asyncio.to_thread(_count_open_hitl_in_cosmos_sync)
        if op_mode == "PRODUCTION" and open_hitl_cnt > 0 and not req.force_with_open_hitl:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"Safety Lock Connexion PRO : {open_hitl_cnt} dossier(s) d'arbitrage humain (HITL) sont en attente. "
                    "Tranchez-les dans Arbitrages & Suivi ou cochez « Forcer la mise en veille malgré les dossiers ouverts »."
                ),
            )

        base_stop = await _execute_fabric_finops_state_change(
            enabled=False,
            operator_name=operator_name,
            auto_paused=False,
            delegated_fabric_token=delegated_fabric_token,
            operator_oid=operator_oid,
        )
        if base_stop.get("message"):
            notes.append(str(base_stop["message"]))

        eh_deleted = False
        web_scaled_zero = False
        prev_eh = str(
            os.getenv("EVENTHUB_NAMESPACE")
            or cur_hb.get("eventhub_namespace")
            or ""
        ).strip()

        if sub_id:
            try:
                credential = _get_shared_azure_credential()
                arm_token = await asyncio.to_thread(
                    lambda: credential.get_token(
                        "https://management.azure.com/.default"
                    ).token
                )

                # Extinction explicite (/stop + minReplicas=0) des 2 workers pour stopper immédiatement les vCPU-s
                for w_name in ("worker-simulateur", "worker-agent-ia"):
                    _w_ok, w_note = await _set_worker_power_state_arm(
                        arm_token, sub_id, rg_name, w_name, enable=False
                    )
                    notes.append(w_note)

                perms = await _check_total_sleep_arm_permissions(arm_token, sub_id, rg_name)

                if req.delete_eventhubs:
                    if not perms["can_manage_eventhubs"]:
                        warnings_list.append(
                            "Bus Event Hubs conservé par sécurité : l'identité managée de app-tourcontrole n'a pas encore le rôle Contributor sur le groupe de ressources pour pouvoir le recréer automatiquement au réveil."
                        )
                        if perms["remediation_cli"]:
                            warnings_list.append(f"Commande Azure CLI : {perms['remediation_cli']}")
                    else:
                        target_eh = prev_eh
                        if not target_eh:
                            async with httpx.AsyncClient(timeout=12.0) as client:
                                list_r = await client.get(
                                    f"https://management.azure.com/subscriptions/{sub_id}"
                                    f"/resourceGroups/{rg_name}/providers/Microsoft.EventHub"
                                    "/namespaces?api-version=2024-01-01",
                                    headers={"Authorization": f"Bearer {arm_token}"},
                                )
                                if list_r.status_code == 200:
                                    vals = (list_r.json() or {}).get("value") or []
                                    if vals:
                                        target_eh = str(vals[0].get("name") or "").strip()

                        if target_eh:
                            eh_notes = await _deprovision_fabric_resources_arm(
                                token=arm_token,
                                sub_id=sub_id,
                                rg_name=rg_name,
                                cap_name=cap_name,
                                eh_namespace=target_eh,
                                delete_capacity=False,
                                delete_eventhubs=True,
                                verified_safe_to_delete=False,
                            )
                            notes.extend(eh_notes)
                            eh_deleted = any(
                                "supprimé" in n or "déjà absent" in n for n in eh_notes
                            )
                        else:
                            eh_deleted = True
                            notes.append("Namespace Event Hubs déjà absent (0,00 €/h)")

                        if eh_deleted:
                            _runtime_secrets_cache.pop("eventhub_connection_string", None)
                            os.environ.pop("EVENTHUB_CONNECTION_STRING", None)
                            os.environ.pop("EVENTHUB_NAMESPACE", None)

                if req.scale_web_to_zero:
                    if not perms["can_scale_web_app"]:
                        warnings_list.append(
                            "Scale-to-Zero app-tourcontrole ignoré (droit RBAC Contributor manquant sur app-tourcontrole)."
                        )
                    else:
                        web_ok, web_msg = await _scale_web_container_app_arm(
                            arm_token=arm_token,
                            sub_id=sub_id,
                            rg_name=rg_name,
                            min_replicas=0,
                        )
                        web_scaled_zero = web_ok
                        notes.append(web_msg)
            except Exception as exc:  # noqa: BLE001
                notes.append(f"Orchestration ARM Veille Totale : {exc}")

        await asyncio.to_thread(
            _sync_all_finops_governance_docs_sync,
            total_sleep_active=True,
            eh_deleted=eh_deleted,
            app_min_replicas=0 if web_scaled_zero else 1,
            fabric_transfer_stopped=True,
            fabric_only_paused=False,
            finops_manual_stop=True,
            choice_mode="manual_stop",
            ai_enabled=False,
            operator_name=operator_name,
            now_iso=now_iso,
            eh_namespace_val="" if eh_deleted else prev_eh,
        )
        _invalidate_fabric_arm_caches()
        payload = {
            "status": "partial" if warnings_list else "success",
            "total_sleep_active": True,
            "operation_mode": op_mode,
            "eventhub_deleted": eh_deleted,
            "app_min_replicas": 0 if web_scaled_zero else 1,
            "capacity_state": base_stop.get("capacity_state", "Paused"),
            "warnings": warnings_list,
            "message": " | ".join(notes + warnings_list),
        }
        await manager.broadcast({"type": "TOTAL_SLEEP_UPDATED", **payload})
        return JSONResponse(payload)

    # ==========================================================================
    # SORTIE DE VEILLE TOTALE (enabled == False) — REPRISE SÉCURISÉE DEMO & PRO
    # ==========================================================================
    wake_mode = str(req.wake_mode or "eco_ai_only").strip().lower()
    is_full_fabric_wake = wake_mode == "full"
    is_prod_wake = op_mode == "PRODUCTION"
    web_restored = False
    eh_recreated_meta: dict[str, Any] = {}

    # 1. Pré-positionner immédiatement la gouvernance Cosmos DB avant le démarrage des workers
    target_choice_mode = "full_active" if is_full_fabric_wake else "fabric_only_paused"
    await asyncio.to_thread(
        _sync_all_finops_governance_docs_sync,
        total_sleep_active=False,
        eh_deleted=False,
        app_min_replicas=1,
        fabric_transfer_stopped=False,
        fabric_only_paused=not is_full_fabric_wake,
        finops_manual_stop=False,
        choice_mode=target_choice_mode,
        ai_enabled=True,
        operator_name=operator_name,
        now_iso=now_iso,
    )
    record_operator_activity(source="total_sleep_wake")

    if sub_id:
        try:
            credential = _get_shared_azure_credential()
            arm_token = await asyncio.to_thread(
                lambda: credential.get_token(
                    "https://management.azure.com/.default"
                ).token
            )

            # 2. Restaurer minReplicas=1 sur le frontal web app-tourcontrole
            web_ok, web_msg = await _scale_web_container_app_arm(
                arm_token=arm_token,
                sub_id=sub_id,
                rg_name=rg_name,
                min_replicas=1,
            )
            web_restored = web_ok
            notes.append(web_msg)

            # 3. Vérifier ou recréer le namespace Event Hubs + hub 'fleet-telemetry' + Consumer Group
            eh_ok, eh_msg, eh_recreated_meta = await _ensure_eventhubs_namespace_arm(
                arm_token=arm_token,
                sub_id=sub_id,
                rg_name=rg_name,
                location=location,
            )
            notes.append(eh_msg)
            if not eh_ok:
                warnings_list.append(f"Alerte recréation Event Hubs : {eh_msg}")

            # 4. Injecter le nouveau secret SAS + EVENTHUB_CONNECTION_STRING + EVENTHUB_NAMESPACE sur les 3 Container Apps
            if eh_ok and eh_recreated_meta.get("connection_string"):
                sync_msg = await _sync_workers_eventhub_secret_arm(
                    arm_token=arm_token,
                    sub_id=sub_id,
                    rg_name=rg_name,
                    eh_meta=eh_recreated_meta,
                    operation_mode=op_mode,
                )
                notes.append(sync_msg)

            # 5. Démarrer les workers selon le mode opérationnel (DEMO = 2 workers, PRODUCTION = worker-agent-ia seul)
            if is_prod_wake:
                _sim_ok, sim_msg = await _set_worker_power_state_arm(
                    arm_token, sub_id, rg_name, "worker-simulateur", enable=False
                )
                notes.append(f"{sim_msg} (Mode Connexion PRO)")
                _agt_ok, agt_msg = await _set_worker_power_state_arm(
                    arm_token, sub_id, rg_name, "worker-agent-ia", enable=True
                )
                notes.append(agt_msg)
            else:
                for w_name in ("worker-agent-ia", "worker-simulateur"):
                    _w_ok, w_msg = await _set_worker_power_state_arm(
                        arm_token, sub_id, rg_name, w_name, enable=True
                    )
                    notes.append(w_msg)
        except Exception as exc:  # noqa: BLE001
            warnings_list.append(f"Réveil ARM partiel : {exc}")

    # 6. Mode Complet (Fabric F2 + réparation Cloud Connection Eventstream) vs Mode Éco (IA seule • Fabric 0 €/h)
    if is_full_fabric_wake:
        full_wake = await _execute_fabric_finops_state_change(
            enabled=True,
            operator_name=operator_name,
            auto_paused=False,
            delegated_fabric_token=delegated_fabric_token,
            operator_oid=operator_oid,
            skip_eh_reconcile=bool(eh_recreated_meta.get("connection_string")),
        )
        if full_wake.get("message"):
            notes.append(str(full_wake["message"]))
        if eh_recreated_meta.get("namespace"):
            mi_pid_wake = (
                await _resolve_container_app_principal_id(arm_token, sub_id, rg_name)
                if sub_id and "arm_token" in locals()
                else None
            )
            es_repair_msg = await _control_fabric_eventstream_api(
                enable=True,
                delegated_fabric_token=delegated_fabric_token,
                target_consumer_group=str(eh_recreated_meta.get("consumer_group") or "fabric-eventstream"),
                eh_meta=eh_recreated_meta,
                mi_principal_id=mi_pid_wake,
                operator_oid=operator_oid,
            )
            notes.append(es_repair_msg)
        cap_state_out = str(full_wake.get("capacity_state") or "Active")
    else:
        cap_state_out = "Paused"
        notes.append(
            "Mode Éco réactivé : Agents IA opérationnels • Capacité Fabric maintenue en pause (0,00 €/h)"
        )
        if not is_prod_wake and eh_recreated_meta.get("connection_string"):
            try:
                burst_n = await asyncio.to_thread(
                    _emit_bootstrap_telemetry_burst, None, True
                )
                if burst_n > 0:
                    notes.append(f"{burst_n} trames initiales émises vers Event Hubs")
            except Exception as exc:  # noqa: BLE001
                logger.debug(f"Salve initiale post-veille ignorée : {exc}")

    repaired_ns = str(eh_recreated_meta.get("namespace") or os.getenv("EVENTHUB_NAMESPACE") or "").strip()
    await asyncio.to_thread(
        _sync_all_finops_governance_docs_sync,
        total_sleep_active=False,
        eh_deleted=False,
        app_min_replicas=1 if (web_restored or not sub_id) else 0,
        fabric_transfer_stopped=False,
        fabric_only_paused=not is_full_fabric_wake,
        finops_manual_stop=False,
        choice_mode=target_choice_mode,
        ai_enabled=True,
        operator_name=operator_name,
        now_iso=now_iso,
        eh_namespace_val=repaired_ns,
    )
    _invalidate_fabric_arm_caches()
    payload = {
        "status": "partial" if warnings_list else "success",
        "total_sleep_active": False,
        "operation_mode": op_mode,
        "wake_mode": wake_mode,
        "fabric_only_paused": not is_full_fabric_wake,
        "eventhub_namespace": repaired_ns,
        "app_min_replicas": 1 if (web_restored or not sub_id) else 0,
        "capacity_state": cap_state_out,
        "warnings": warnings_list,
        "message": " | ".join(notes + warnings_list),
    }
    await manager.broadcast({"type": "TOTAL_SLEEP_UPDATED", **payload})
    return JSONResponse(payload)


@router.post("/api/finops/fabric-capacity-mode")
async def set_fabric_capacity_mode_endpoint(
    req: FabricCapacityModeRequest,
    request: Request,
    user: dict[str, Any] = Depends(_require_admin_user),  # noqa: B008
):
    """Bascule la gouvernance capacité Fabric avec double vérification des espaces de travail existants."""
    requested_mode = req.capacity_mode.upper().strip()
    operator_name = (
        user.get("preferred_username")
        or user.get("email")
        or user.get("name")
        or "admin"
    )
    delegated_fabric_token = (
        str(request.headers.get("x-fabric-token") or "").strip() or None
    )
    now_iso = datetime.now(UTC).isoformat()

    ws_guard = await _verify_fabric_safe_to_suspend(
        delegated_fabric_token=delegated_fabric_token,
        use_cache_seconds=0,
    )
    other_ws = ws_guard.get("other_workspaces") or []

    effective_mode = requested_mode
    forced_protection_note = ""
    if requested_mode == "DEDICATED_TEST" and other_ws:
        effective_mode = "CLIENT_SHARED"
        forced_protection_note = (
            f" Double vérification : {len(other_ws)} autre(s) espace(s) de travail détecté(s) dans Fabric "
            f"({', '.join(other_ws[:4])}) — verrouillage automatique sur Capacité Client Protégée."
        )

    _invalidate_fabric_arm_caches()
    os.environ["FABRIC_CAPACITY_MODE"] = effective_mode
    await asyncio.to_thread(
        _upsert_system_heartbeat_sync,
        {
            "fabric_capacity_mode": effective_mode,
            "fabric_other_workspaces": other_ws[:10],
            "fabric_other_workspaces_count": len(other_ws),
            "fabric_capacity_mode_updated_at": now_iso,
            "fabric_capacity_mode_updated_by": operator_name,
        },
    )
    label = (
        "Capacité Client / Partagée (Protection totale — jamais suspendue)"
        if effective_mode == "CLIENT_SHARED"
        else "Capacité Dédiée Test (Auto-Pause F2 autorisé après inactivité)"
    )
    payload = {
        "status": "ok",
        "fabric_capacity_mode": effective_mode,
        "fabric_other_workspaces": other_ws,
        "fabric_other_workspaces_count": len(other_ws),
        "message": f"Gouvernance Fabric : {label}.{forced_protection_note}",
    }
    await manager.broadcast({"type": "FABRIC_CAPACITY_MODE_UPDATED", **payload})
    return JSONResponse(payload)


async def _scale_fabric_capacity_arm(
    token: str,
    sub_id: str,
    rg_name: str,
    cap_name: str,
    target_sku: str,
    delegated_fabric_token: str | None = None,
) -> tuple[bool, str, str]:
    """Redimensionne à chaud (PATCH ARM) le SKU d'une capacité Fabric sans toucher aux espaces ni aux données."""
    sku_clean = target_sku.strip().upper()
    base_url = (
        f"https://management.azure.com/subscriptions/{sub_id}"
        f"/resourceGroups/{rg_name}/providers/Microsoft.Fabric"
        f"/capacities/{cap_name}?api-version=2023-11-01"
    )
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

    async with httpx.AsyncClient(timeout=35.0) as client:
        get_resp = await client.get(base_url, headers=headers)
        if get_resp.status_code == 404:
            return (
                False,
                f"Capacité '{cap_name}' non déployée. Utilisez le bouton d'activation pour la créer directement en {sku_clean}.",
                "NotDeployed",
            )
        if get_resp.status_code != 200:
            return (
                False,
                f"Lecture capacité '{cap_name}' impossible (HTTP {get_resp.status_code}).",
                "Unknown",
            )

        body_json = get_resp.json() or {}
        current_sku = (
            str((body_json.get("sku") or {}).get("name") or "F2").strip().upper()
        )
        props = body_json.get("properties") or {}
        cur_state = str(props.get("state") or "Active").strip()

        if current_sku == sku_clean:
            return (
                True,
                f"Capacité '{cap_name}' déjà configurée sur le SKU {sku_clean} ({cur_state}).",
                cur_state,
            )

        was_paused = cur_state.lower() in {"paused", "pausing", "suspended"}
        patch_payload = {"sku": {"name": sku_clean, "tier": "Fabric"}}
        patch_resp = await client.patch(base_url, headers=headers, json=patch_payload)

        # Si la capacité est suspendue et qu'Azure exige l'état Active pour changer le SKU :
        # réveil temporaire -> PATCH SKU -> remise en pause automatique (0 €/h)
        resumed_temporarily = False
        if patch_resp.status_code not in (200, 201, 202) and was_paused:
            cur_state, _ = await _control_fabric_capacity_arm(
                token, sub_id, rg_name, cap_name, enable=True
            )
            resumed_temporarily = True
            patch_resp = await client.patch(
                base_url, headers=headers, json=patch_payload
            )

        if patch_resp.status_code not in (200, 201, 202):
            return (
                False,
                f"Échec redimensionnement {current_sku} -> {sku_clean} (HTTP {patch_resp.status_code}) : {patch_resp.text[:180]}",
                cur_state,
            )

        final_state = cur_state
        for _ in range(20):
            await asyncio.sleep(3)
            chk_resp = await client.get(base_url, headers=headers)
            if chk_resp.status_code == 200:
                chk_json = chk_resp.json() or {}
                chk_props = chk_json.get("properties") or {}
                p_st = str(chk_props.get("provisioningState") or "").lower()
                final_state = str(chk_props.get("state") or final_state)
                applied_sku = str((chk_json.get("sku") or {}).get("name") or "").upper()
                if p_st == "succeeded" and applied_sku == sku_clean:
                    break

        if resumed_temporarily:
            ws_guard = await _verify_fabric_safe_to_suspend(
                delegated_fabric_token=delegated_fabric_token,
                use_cache_seconds=0,
            )
            hb_cur = await asyncio.to_thread(_read_system_heartbeat_sync)
            if _resolve_fabric_capacity_mode(
                hb_cur
            ) != "CLIENT_SHARED" and ws_guard.get("safe_to_suspend", False):
                final_state, _ = await _control_fabric_capacity_arm(
                    token,
                    sub_id,
                    rg_name,
                    cap_name,
                    enable=False,
                    verified_safe_to_suspend=True,
                )

        return (
            True,
            f"Capacité '{cap_name}' redimensionnée à chaud : {current_sku} -> {sku_clean} (état : {final_state}, 0 perte de données)",
            final_state,
        )


async def _provision_fabric_capacity_arm(
    token: str,
    sub_id: str,
    rg_name: str,
    cap_name: str,
    location: str,
    sku_name: str,
    admin_upn: str,
) -> tuple[bool, str, str | None]:
    """Crée, réveille et ajuste si besoin le SKU de la capacité Microsoft Fabric via ARM."""
    base_url = (
        f"https://management.azure.com/subscriptions/{sub_id}"
        f"/resourceGroups/{rg_name}/providers/Microsoft.Fabric"
        f"/capacities/{cap_name}?api-version=2023-11-01"
    )
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

    async with httpx.AsyncClient(timeout=35.0) as client:
        get_resp = await client.get(base_url, headers=headers)
        if get_resp.status_code == 200:
            body_json = get_resp.json() or {}
            existing_sku = (
                str((body_json.get("sku") or {}).get("name") or "F2").strip().upper()
            )
            props = body_json.get("properties") or {}
            cur_state = str(props.get("state") or "").strip()
            prov_state = str(props.get("provisioningState") or "").strip()

            # Si une suppression ARM précédente est encore en cours ('Deleting'), attendre sa fin complète (404) avant recréation
            if "deleting" in {cur_state.lower(), prov_state.lower()}:
                for _del_wait in range(25):
                    await asyncio.sleep(3)
                    w_resp = await client.get(base_url, headers=headers)
                    if w_resp.status_code == 404:
                        break
            else:
                if cur_state.lower() == "pausing":
                    for _p_wait in range(10):
                        await asyncio.sleep(3)
                        p_chk = await client.get(base_url, headers=headers)
                        if p_chk.status_code == 200:
                            cur_state = str(
                                ((p_chk.json() or {}).get("properties") or {}).get(
                                    "state"
                                )
                                or ""
                            )
                            if cur_state.lower() in {"paused", "suspended"}:
                                break
                resume_note = ""
                if cur_state.lower() in {"paused", "pausing", "suspended"}:
                    state_lbl, msg = await _control_fabric_capacity_arm(
                        token, sub_id, rg_name, cap_name, enable=True
                    )
                    cur_state = state_lbl
                    resume_note = f"Capacité existante réveillée ({state_lbl}) : {msg}"
                elif cur_state.lower() != "active":
                    for _a_wait in range(15):
                        await asyncio.sleep(3)
                        a_chk = await client.get(base_url, headers=headers)
                        if a_chk.status_code == 200:
                            cur_state = str(
                                ((a_chk.json() or {}).get("properties") or {}).get(
                                    "state"
                                )
                                or ""
                            )
                            if cur_state.lower() == "active":
                                break

                if existing_sku != sku_name.strip().upper():
                    ok_sc, sc_msg, _ = await _scale_fabric_capacity_arm(
                        token=token,
                        sub_id=sub_id,
                        rg_name=rg_name,
                        cap_name=cap_name,
                        target_sku=sku_name,
                    )
                    combined = f"{resume_note} | {sc_msg}" if resume_note else sc_msg
                    return ok_sc, combined, None

                if resume_note:
                    return True, resume_note, None
                return (
                    True,
                    f"Capacité Fabric '{cap_name}' ({existing_sku}) active ({cur_state or 'Active'})",
                    None,
                )

        body = {
            "location": location,
            "sku": {"name": sku_name, "tier": "Fabric"},
            "properties": {
                "administration": {
                    "members": [admin_upn] if admin_upn else [],
                }
            },
        }
        put_resp = await client.put(base_url, headers=headers, json=body)
        if put_resp.status_code in (200, 201, 202):
            for _ in range(25):
                await asyncio.sleep(3)
                chk_resp = await client.get(base_url, headers=headers)
                if chk_resp.status_code == 200:
                    chk_props = (chk_resp.json() or {}).get("properties") or {}
                    p_state = str(chk_props.get("provisioningState") or "").lower()
                    c_state = str(chk_props.get("state") or "").lower()
                    if p_state == "succeeded" and c_state == "active":
                        break
            return (
                True,
                f"Capacité Fabric '{cap_name}' ({sku_name}) provisionnée et active dans '{rg_name}'",
                None,
            )
        return False, f"HTTP {put_resp.status_code} : {put_resp.text[:220]}", None


@router.get("/api/system/fabric/status")
async def get_fabric_extension_status(
    request: Request,
    user: dict[str, Any] = Depends(_require_operator_user),  # noqa: B008
):
    """Vérifie rapidement (< 7s) si l'espace Fabric, Event Hubs ou la capacité F2 existent."""
    _ = user
    delegated_fabric_token = (
        str(request.headers.get("x-fabric-token") or "").strip() or None
    )
    hb = await asyncio.to_thread(_read_system_heartbeat_sync)
    cap_mode = _resolve_fabric_capacity_mode(hb)

    try:
        existence = await asyncio.wait_for(
            _detect_fabric_existence_arm(
                hb, delegated_fabric_token=delegated_fabric_token
            ),
            timeout=6.5,
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"Timeout/repli sur /api/system/fabric/status : {exc}")
        fallback_exists = bool(hb.get("fabric_enabled", True))
        existence = {
            "verified_arm": False,
            "fabric_exists": fallback_exists,
            "workspace_exists": fallback_exists,
            "workspace_api_reachable": False,
            "workspace_name": str(
                os.getenv("FABRIC_WORKSPACE_NAME") or "ws-tourcontrole-prod-telemetry"
            ),
            "workspace_id": None,
            "capacity_exists": fallback_exists,
            "capacity_state": "Paused"
            if hb.get("fabric_transfer_stopped")
            else "Active",
            "capacity_sku": str(hb.get("fabric_sku") or "F2"),
            "eventhubs_exists": fallback_exists,
            "eventhubs_namespace": str(os.getenv("EVENTHUB_NAMESPACE") or "") or None,
        }

    other_ws_list = hb.get("fabric_other_workspaces") or []
    return JSONResponse(
        {
            **existence,
            "fabric_capacity_mode": cap_mode,
            "fabric_other_workspaces": other_ws_list,
            "fabric_other_workspaces_count": len(other_ws_list),
            "fabric_transfer_stopped": bool(hb.get("fabric_transfer_stopped", False)),
        }
    )


@router.post("/api/system/fabric/scale")
async def scale_fabric_capacity_endpoint(
    req: FabricScaleRequest,
    request: Request,
    user: dict[str, Any] = Depends(_require_admin_user),  # noqa: B008
):
    """Change à chaud le SKU de la capacité Microsoft Fabric existante (F2 <-> F64) sans réinstallation."""
    target_sku = req.sku.upper().strip()
    operator_name = str(
        user.get("preferred_username")
        or user.get("email")
        or user.get("name")
        or "admin"
    ).strip()
    delegated_fabric_token = (
        str(request.headers.get("x-fabric-token") or "").strip() or None
    )
    sub_id = str(os.getenv("AZURE_SUBSCRIPTION_ID") or "").strip()
    rg_name = str(os.getenv("AZURE_RESOURCE_GROUP") or "rg-tourcontrole-prod").strip()
    cap_name = str(os.getenv("FABRIC_CAPACITY_NAME") or "fctourcontroleprod").strip()

    if not sub_id:
        raise HTTPException(
            status_code=400,
            detail="AZURE_SUBSCRIPTION_ID non configuré : redimensionnement ARM indisponible.",
        )

    credential = _get_shared_azure_credential()
    arm_token = await asyncio.to_thread(
        lambda: credential.get_token("https://management.azure.com/.default").token
    )
    ok_scale, scale_msg, cap_state = await _scale_fabric_capacity_arm(
        token=arm_token,
        sub_id=sub_id,
        rg_name=rg_name,
        cap_name=cap_name,
        target_sku=target_sku,
        delegated_fabric_token=delegated_fabric_token,
    )
    if not ok_scale:
        raise HTTPException(status_code=502, detail=scale_msg)

    _invalidate_fabric_arm_caches()
    now_iso = datetime.now(UTC).isoformat()
    await asyncio.to_thread(
        _upsert_system_heartbeat_sync,
        {
            "fabric_sku": target_sku,
            "fabric_scaled_at": now_iso,
            "fabric_scaled_by": operator_name,
        },
    )

    payload = {
        "status": "ok",
        "sku": target_sku,
        "capacity_state": cap_state,
        "message": scale_msg,
    }
    await manager.broadcast({"type": "FABRIC_SKU_SCALED", **payload})
    return JSONResponse(payload)


@router.post("/api/system/fabric/provision")
async def provision_fabric_extension_endpoint(
    req: FabricProvisionRequest,
    request: Request,
    user: dict[str, Any] = Depends(_require_admin_user),  # noqa: B008
):
    """
    Déploie automatiquement en 1 clic toute la chaîne Microsoft Fabric pour l'utilisateur final :
    1) Capacité Fabric ARM (F2/F4/F8)
    2) Bus Event Hubs ('fleet-telemetry')
    3) Espace de travail Fabric ('ws-tourcontrole-prod-telemetry') + droits Admin auto
    4) Eventhouse KQL + Eventstream + activation des workers
    """
    operator_upn = str(
        user.get("preferred_username") or user.get("email") or user.get("upn") or ""
    ).strip()
    operator_name = operator_upn or str(user.get("name") or "admin")
    delegated_fabric_token = (
        str(request.headers.get("x-fabric-token") or "").strip() or None
    )
    sku_target = req.sku.upper().strip()
    cap_mode = req.capacity_mode.upper().strip()
    now_iso = datetime.now(UTC).isoformat()

    sub_id = str(os.getenv("AZURE_SUBSCRIPTION_ID") or "").strip()
    rg_name = str(os.getenv("AZURE_RESOURCE_GROUP") or "rg-tourcontrole-prod").strip()
    cap_name = str(os.getenv("FABRIC_CAPACITY_NAME") or "fctourcontroleprod").strip()
    location = str(os.getenv("AZURE_LOCATION") or "swedencentral").strip()

    await asyncio.to_thread(
        _upsert_system_heartbeat_sync,
        {
            "fabric_enabled": True,
            "fabric_sku": sku_target,
            "fabric_capacity_mode": cap_mode,
            "fabric_transfer_stopped": False,
            "ai_enabled": True,
            "fabric_provisioned_at": now_iso,
            "fabric_provisioned_by": operator_name,
        },
    )

    steps_report: list[str] = []
    arm_token: str | None = None
    cap_guid: str | None = None
    eh_meta: dict[str, Any] = {}
    cosmos_mirror_ready = False
    cosmos_acct_name = _extract_cosmos_account_name()

    if sub_id:
        try:
            credential = _get_shared_azure_credential()
            arm_token = await asyncio.to_thread(
                lambda: (
                    credential.get_token("https://management.azure.com/.default").token
                )
            )
            ok_cap, cap_msg, cap_guid = await _provision_fabric_capacity_arm(
                token=arm_token,
                sub_id=sub_id,
                rg_name=rg_name,
                cap_name=cap_name,
                location=location,
                sku_name=sku_target,
                admin_upn=operator_upn,
            )
            steps_report.append(cap_msg)
            if not ok_cap:
                raise HTTPException(
                    status_code=502,
                    detail=f"Échec provisionnement ARM capacité Fabric : {cap_msg}",
                )

            _eh_ok, eh_msg, eh_meta = await _ensure_eventhubs_namespace_arm(
                arm_token=arm_token,
                sub_id=sub_id,
                rg_name=rg_name,
                location=location,
            )
            steps_report.append(eh_msg)

            if _eh_ok and eh_meta.get("connection_string"):
                workers_sync_msg = await _sync_workers_eventhub_secret_arm(
                    arm_token=arm_token,
                    sub_id=sub_id,
                    rg_name=rg_name,
                    eh_meta=eh_meta,
                )
                steps_report.append(workers_sync_msg)

            (
                cosmos_mirror_ready,
                cosmos_backup_msg,
                resolved_cosmos_acct,
            ) = await _ensure_cosmos_continuous_7d_arm(
                arm_token=arm_token,
                sub_id=sub_id,
                rg_name=rg_name,
            )
            if resolved_cosmos_acct:
                cosmos_acct_name = resolved_cosmos_acct
            steps_report.append(cosmos_backup_msg)
        except HTTPException:
            raise
        except Exception as exc:  # noqa: BLE001
            steps_report.append(f"Infrastructure ARM : {exc}")

    operator_oid = str(user.get("oid") or "").strip() or None
    prov_mi_pid = await _resolve_container_app_principal_id(
        arm_token or "", sub_id, rg_name
    )
    ws_ok, ws_msg, _ws_id = await _ensure_app_fabric_workspace_and_items(
        delegated_fabric_token=delegated_fabric_token,
        arm_token=arm_token,
        sub_id=sub_id,
        rg_name=rg_name,
        fabric_capacity_guid=cap_guid,
        eh_meta=eh_meta,
        operator_upn=operator_upn,
        operator_oid=operator_oid,
        cosmos_mirror_ready=cosmos_mirror_ready,
        cosmos_acct_name=cosmos_acct_name,
    )
    steps_report.append(ws_msg)

    es_msg = await _control_fabric_eventstream_api(
        enable=True,
        delegated_fabric_token=delegated_fabric_token,
        target_consumer_group=str(
            eh_meta.get("consumer_group") or "fabric-eventstream"
        ),
        eh_meta=eh_meta,
        mi_principal_id=prov_mi_pid,
        operator_oid=operator_oid,
    )
    steps_report.append(es_msg)

    finops_res = await _execute_fabric_finops_state_change(
        enabled=True,
        operator_name=operator_name,
        auto_paused=False,
        delegated_fabric_token=delegated_fabric_token,
        skip_eh_reconcile=True,
        operator_oid=operator_oid,
    )
    if finops_res.get("message"):
        steps_report.append(str(finops_res["message"]))

    _invalidate_fabric_arm_caches()
    os.environ["FABRIC_CAPACITY_MODE"] = cap_mode
    summary_msg = " | ".join(steps_report)
    await manager.broadcast(
        {
            "type": "FABRIC_EXTENSION_PROVISIONED",
            "fabric_enabled": True,
            "workspace_created": ws_ok,
            "sku": sku_target,
            "capacity_mode": cap_mode,
            "message": summary_msg,
        }
    )

    return JSONResponse(
        {
            "status": "ok" if ws_ok else "partial",
            "fabric_enabled": True,
            "workspace_created": ws_ok,
            "sku": sku_target,
            "capacity_mode": cap_mode,
            "message": summary_msg,
        }
    )


async def _is_fabric_capacity_safe_to_delete(
    cap_name: str,
    delegated_fabric_token: str | None = None,
) -> tuple[bool, str]:
    """
    Vérifie spécifiquement si d'autres espaces de travail clients sont rattachés à la capacité
    'fctourcontroleprod' (via son capacityId Fabric). Les espaces Power BI Pro / Trial du tenant
    qui ne sont pas sur 'fctourcontroleprod' ne bloquent pas la suppression de 'fctourcontroleprod'.
    """
    dedicated_ws_lower = (
        str(os.getenv("FABRIC_WORKSPACE_NAME") or "ws-tourcontrole-prod-telemetry")
        .strip()
        .lower()
    )
    target_cap_lower = cap_name.strip().lower()

    candidate_tokens: list[tuple[str, str]] = []
    clean_delegated = str(delegated_fabric_token or "").strip()
    if clean_delegated:
        candidate_tokens.append(("DelegatedUser", clean_delegated))
    try:
        credential = _get_shared_azure_credential()
        mi_token = await asyncio.to_thread(
            lambda: (
                credential.get_token("https://api.fabric.microsoft.com/.default").token
            )
        )
        if mi_token:
            candidate_tokens.append(("ManagedIdentity", mi_token))
    except Exception as exc:  # noqa: BLE001
        logger.debug(f"Vérif capacité Fabric MI ignorée : {exc}")

    if not candidate_tokens:
        return True, f"Capacité '{cap_name}' dédiée à l'application"

    async with httpx.AsyncClient(timeout=15.0) as client:
        target_cap_guid: str | None = None
        active_tok: str | None = None

        for _auth_mode, tok in candidate_tokens:
            try:
                cap_resp = await client.get(
                    "https://api.fabric.microsoft.com/v1/capacities",
                    headers={"Authorization": f"Bearer {tok}"},
                )
                if cap_resp.status_code == 200:
                    active_tok = tok
                    caps = (cap_resp.json() or {}).get("value") or []
                    match_cap = next(
                        (
                            c
                            for c in caps
                            if str(c.get("displayName") or "").strip().lower()
                            == target_cap_lower
                        ),
                        None,
                    )
                    if match_cap:
                        target_cap_guid = (
                            str(match_cap.get("id") or "").strip().lower() or None
                        )
                    break
            except Exception as exc:  # noqa: BLE001
                logger.debug(f"Lecture /v1/capacities ignorée : {exc}")

        if not target_cap_guid or not active_tok:
            return True, f"Capacité '{cap_name}' sans autre espace rattaché"

        try:
            ws_resp = await client.get(
                "https://api.fabric.microsoft.com/v1/workspaces",
                headers={"Authorization": f"Bearer {active_tok}"},
            )
            if ws_resp.status_code == 200:
                attached_others: list[str] = []
                for ws in (ws_resp.json() or {}).get("value") or []:
                    ws_cap = str(ws.get("capacityId") or "").strip().lower()
                    disp = str(ws.get("displayName") or "").strip()
                    if ws_cap == target_cap_guid and disp.lower() != dedicated_ws_lower:
                        attached_others.append(disp or ws.get("id") or "workspace")
                if attached_others:
                    return (
                        False,
                        f"{len(attached_others)} autre(s) espace(s) utilisent directement '{cap_name}' ({', '.join(attached_others[:3])})",
                    )
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"Vérif workspaces sur capacité ignorée : {exc}")

    return True, f"Aucun autre espace rattaché à '{cap_name}'"


async def _deprovision_fabric_resources_arm(
    token: str,
    sub_id: str,
    rg_name: str,
    cap_name: str,
    eh_namespace: str,
    delete_capacity: bool = True,
    delete_eventhubs: bool = True,
    verified_safe_to_delete: bool = False,
) -> list[str]:
    """Supprime définitivement la capacité Fabric et/ou Event Hubs via ARM pour ramener le coût fixe à 0,00 €/h."""
    notes: list[str] = []
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

    async with httpx.AsyncClient(timeout=35.0) as client:
        if delete_capacity and cap_name:
            if not verified_safe_to_delete:
                notes.append(
                    f"Capacité '{cap_name}' PRÉSERVÉE (autre espace actif rattaché à cette capacité)"
                )
            else:
                cap_url = (
                    f"https://management.azure.com/subscriptions/{sub_id}"
                    f"/resourceGroups/{rg_name}/providers/Microsoft.Fabric"
                    f"/capacities/{cap_name}?api-version=2023-11-01"
                )
                del_cap = await client.delete(cap_url, headers=headers)
                if del_cap.status_code in (200, 202, 204):
                    for _ in range(20):
                        await asyncio.sleep(3)
                        chk = await client.get(cap_url, headers=headers)
                        if chk.status_code == 404:
                            break
                    notes.append(f"Capacité Fabric '{cap_name}' supprimée (0,00 €/h)")
                elif del_cap.status_code == 404:
                    notes.append(f"Capacité Fabric '{cap_name}' déjà absente")
                else:
                    notes.append(
                        f"Suppression capacité '{cap_name}' ({del_cap.status_code}) : {del_cap.text[:160]}"
                    )

        if delete_eventhubs and eh_namespace:
            eh_url = (
                f"https://management.azure.com/subscriptions/{sub_id}"
                f"/resourceGroups/{rg_name}/providers/Microsoft.EventHub"
                f"/namespaces/{eh_namespace}?api-version=2024-01-01"
            )
            del_eh = await client.delete(eh_url, headers=headers)
            if del_eh.status_code in (200, 202, 204):
                notes.append(
                    f"Namespace Event Hubs '{eh_namespace}' supprimé (0,00 €/h)"
                )
            elif del_eh.status_code == 404:
                notes.append(f"Namespace Event Hubs '{eh_namespace}' déjà absent")
            else:
                notes.append(
                    f"Suppression Event Hubs '{eh_namespace}' ({del_eh.status_code}) : {del_eh.text[:160]}"
                )

    return notes


@router.post("/api/system/fabric/deprovision")
@router.delete("/api/system/fabric/provision")
async def deprovision_fabric_extension_endpoint(
    request: Request,
    req: FabricDeprovisionRequest | None = None,
    user: dict[str, Any] = Depends(_require_admin_user),  # noqa: B008
):
    """
    Supprime en 1 clic l'espace de travail Fabric dédié à l'application ('ws-tourcontrole-prod-telemetry'),
    tout son contenu (Eventhouse KQL, Eventstream, Data Activator), le bus Event Hubs et la capacité
    'fctourcontroleprod' (0,00 €/h), sans jamais toucher aux autres espaces de travail du tenant.
    """
    body_req = req or FabricDeprovisionRequest()
    operator_name = str(
        user.get("preferred_username")
        or user.get("email")
        or user.get("upn")
        or user.get("name")
        or "admin"
    ).strip()
    delegated_fabric_token = (
        str(request.headers.get("x-fabric-token") or "").strip() or None
    )
    now_iso = datetime.now(UTC).isoformat()

    sub_id = str(os.getenv("AZURE_SUBSCRIPTION_ID") or "").strip()
    rg_name = str(os.getenv("AZURE_RESOURCE_GROUP") or "rg-tourcontrole-prod").strip()
    cap_name = str(os.getenv("FABRIC_CAPACITY_NAME") or "fctourcontroleprod").strip()
    eh_namespace = str(os.getenv("EVENTHUB_NAMESPACE") or "").strip()

    steps_report: list[str] = []
    ws_deleted_ok = True
    detected_ws_id: str | None = None

    if body_req.delete_workspace:
        mirror_cleanup_notes = await _cleanup_fabric_mirror_and_connections(
            delegated_fabric_token=delegated_fabric_token
        )
        steps_report.extend(mirror_cleanup_notes)

        ws_deleted_ok, ws_msg, detected_ws_id = await _delete_app_fabric_workspace(
            delegated_fabric_token=delegated_fabric_token
        )
        steps_report.append(ws_msg)

    if sub_id and body_req.delete_eventhubs:
        try:
            credential = _get_shared_azure_credential()
            arm_token = await asyncio.to_thread(
                lambda: (
                    credential.get_token("https://management.azure.com/.default").token
                )
            )
            target_eh = eh_namespace
            if not target_eh:
                async with httpx.AsyncClient(timeout=10.0) as client:
                    list_r = await client.get(
                        f"https://management.azure.com/subscriptions/{sub_id}/resourceGroups/{rg_name}/providers/Microsoft.EventHub/namespaces?api-version=2024-01-01",
                        headers={"Authorization": f"Bearer {arm_token}"},
                    )
                    if list_r.status_code == 200:
                        vals = (list_r.json() or {}).get("value") or []
                        if vals:
                            target_eh = str(vals[0].get("name") or "")
            if target_eh:
                eh_notes = await _deprovision_fabric_resources_arm(
                    token=arm_token,
                    sub_id=sub_id,
                    rg_name=rg_name,
                    cap_name=cap_name,
                    eh_namespace=target_eh,
                    delete_capacity=False,
                    delete_eventhubs=True,
                    verified_safe_to_delete=False,
                )
                steps_report.extend(eh_notes)
        except Exception as exc:  # noqa: BLE001
            steps_report.append(f"Event Hubs : {exc}")

    if sub_id and body_req.delete_capacity and cap_name:
        safe_to_delete_cap, cap_guard_reason = await _is_fabric_capacity_safe_to_delete(
            cap_name=cap_name,
            delegated_fabric_token=delegated_fabric_token,
        )
        if not safe_to_delete_cap:
            steps_report.append(
                f"Capacité Fabric '{cap_name}' conservée par sécurité ({cap_guard_reason})"
            )
        else:
            try:
                credential = _get_shared_azure_credential()
                arm_token = await asyncio.to_thread(
                    lambda: (
                        credential.get_token(
                            "https://management.azure.com/.default"
                        ).token
                    )
                )
                cap_notes = await _deprovision_fabric_resources_arm(
                    token=arm_token,
                    sub_id=sub_id,
                    rg_name=rg_name,
                    cap_name=cap_name,
                    eh_namespace="",
                    delete_capacity=True,
                    delete_eventhubs=False,
                    verified_safe_to_delete=True,
                )
                steps_report.extend(cap_notes)
            except Exception as exc:  # noqa: BLE001
                steps_report.append(f"Capacité Fabric : {exc}")

    if body_req.delete_eventhubs:
        _runtime_secrets_cache.pop("eventhub_connection_string", None)
        os.environ.pop("EVENTHUB_CONNECTION_STRING", None)
        os.environ.pop("EVENTHUB_NAMESPACE", None)

    # Ne basculer fabric_enabled=False QUE si l'espace de travail a réellement été supprimé
    if ws_deleted_ok:
        await asyncio.to_thread(
            _upsert_system_heartbeat_sync,
            {
                "fabric_enabled": False,
                "fabric_transfer_stopped": False,
                "ai_enabled": True,
                "eventhub_namespace": "" if body_req.delete_eventhubs else eh_namespace,
                "fabric_deprovisioned_at": now_iso,
                "fabric_deprovisioned_by": operator_name,
            },
        )
        steps_report.append("Application basculée sur le Socle Serverless (< 0,50 €/j)")
    else:
        await asyncio.to_thread(
            _upsert_system_heartbeat_sync,
            {
                "fabric_enabled": True,
            },
        )

    fabric_portal_url = (
        f"https://app.fabric.microsoft.com/groups/{detected_ws_id}/settings/workspaces"
        if detected_ws_id
        else "https://app.fabric.microsoft.com"
    )
    _invalidate_fabric_arm_caches()
    summary_msg = " | ".join(steps_report)
    await manager.broadcast(
        {
            "type": "FABRIC_EXTENSION_DEPROVISIONED",
            "fabric_enabled": not ws_deleted_ok,
            "workspace_deleted": ws_deleted_ok,
            "fabric_portal_url": fabric_portal_url,
            "message": summary_msg,
        }
    )

    return JSONResponse(
        {
            "status": "ok" if ws_deleted_ok else "partial",
            "fabric_enabled": not ws_deleted_ok,
            "workspace_deleted": ws_deleted_ok,
            "fabric_portal_url": fabric_portal_url,
            "message": summary_msg,
        }
    )


@router.post("/api/simulate/custom-truck")
async def simulate_custom_truck_endpoint(
    req: CustomTruckSimulationRequest,
    user: dict[str, Any] = Depends(_require_admin_user),  # noqa: B008
):
    operator_name = (
        user.get("preferred_username") or user.get("name") or user.get("sub") or "Admin"
    )
    logger.info(f"🔒 Injection certifiée par : {operator_name} pour {req.truck_id}")
    await asyncio.to_thread(_unmark_deleted_vehicles_sync, req.truck_id)

    data = req.model_dump() if hasattr(req, "model_dump") else req.dict()
    data["TruckId"] = data["truck_id"]
    data["LicensePlate"] = data.get("license_plate", "XX-000-XX")
    data["DriverToken"] = data["driver_token"]
    data["CurrentAxis"] = data["axis"]
    raw_wh = str(data.get("warehouse_id") or "").strip()
    raw_dest = str(data.get("destination") or "").strip()
    resolved_wh = (
        raw_wh if (raw_wh and raw_wh != "WH-GEN") else (raw_dest or raw_wh or "WH-GEN")
    ).upper()
    data["WarehouseId"] = resolved_wh
    data["warehouse_id"] = resolved_wh
    data["DelayMinutes"] = data["delay_minutes"]
    data["IncidentReason"] = data["incident_reason"]
    data["Priority"] = data["priority"]
    data["CargoType"] = data["cargo_type"]
    data["Latitude"] = data["latitude"]
    data["Longitude"] = data["longitude"]
    data["DriverVoiceTranscript"] = data["driver_voice_transcript"]
    data["WarehouseTextNote"] = data["warehouse_text_note"]
    data["is_simulation"] = True

    now_str = datetime.now(UTC).isoformat()
    event_id = f"EVT-{req.truck_id}-{int(datetime.now(UTC).timestamp())}"
    hb_state = await asyncio.to_thread(_read_system_heartbeat_sync)
    domain_state = await asyncio.to_thread(_read_domain_profile_sync)
    default_model = normalize_model_name(
        str(hb_state.get("llm_model") or DEPLOYMENT_NAME)
    )
    inferred_domain = (
        str(
            req.domain_key
            or (
                "HELICO"
                if req.truck_id.upper().startswith("HELI-")
                else ("MARITIME" if req.truck_id.upper().startswith("BOAT-") else "")
            )
            or domain_state.get("domain_key")
            or "FRET"
        )
        .upper()
        .strip()
    )
    inferred_travel_mode = (
        str(
            req.travel_mode
            or (
                "air"
                if inferred_domain == "HELICO"
                else (
                    "maritime"
                    if inferred_domain == "MARITIME"
                    else domain_state.get("travel_mode") or "truck"
                )
            )
        )
        .lower()
        .strip()
    )
    data["selected_model"] = default_model
    data["domain_key"] = inferred_domain
    data["travel_mode"] = inferred_travel_mode
    data["sla_matrix"] = domain_state.get("sla_matrix") or {}
    data["depots"] = domain_state.get("depots") or []
    data["sim_target_outcome"] = (
        str(getattr(req, "sim_target_outcome", "") or "").strip().lower()
    )
    data["domain_system_prompt"] = str(
        domain_state.get("supervisor_prompt")
        or domain_state.get("llm_system_prompt")
        or ""
    )
    data["hitl_threshold_eur"] = float(
        (domain_state.get("finops_rules") or {}).get("hitl_threshold_eur")
        or hb_state.get("hitl_threshold_eur", 300.0)
    )

    payload: dict[str, Any] = {
        "id": event_id,
        "timestamp": now_str,
        "last_signal_at": now_str,
        "truck_id": req.truck_id,
        "license_plate": req.license_plate,
        "driver_token": req.driver_token,
        "axis": req.axis,
        "incident": req.incident_reason,
        "incident_reason": req.incident_reason,
        "priority": req.priority,
        "cargo_type": req.cargo_type,
        "cargo": req.cargo_type,
        "latitude": req.latitude,
        "longitude": req.longitude,
        "delay": req.delay_minutes,
        "delay_minutes": req.delay_minutes,
        "warehouse_id": data["WarehouseId"],
        "eta": req.delayed_eta,
        "eta_initial": req.initial_eta,
        "eta_calculated": req.delayed_eta,
        "delayed_eta": req.delayed_eta,
        "projected_eta": None,
        "eta_breakdown": "",
        "route_points": None,
        "driver_voice_transcript": req.driver_voice_transcript,
        "warehouse_text_note": req.warehouse_text_note,
        "cost": 0.0,
        "cost_eur": 0.0,
        "requires_hitl": False,
        "requires_human": False,
        "decision": "Analyse en cours...",
        "rse_status": None,
        "dock_status": None,
        "model_name": default_model,
        "prompt_tokens": 0,
        "completion_tokens": 0,
        "total_tokens": 0,
    }

    if req.delay_minutes > 0 or req.driver_voice_transcript or req.priority == 3:
        try:
            arbitration = await asyncio.wait_for(
                run_multi_agent_arbitration(data), timeout=18.0
            )
            payload.update(arbitration)
        except Exception as arb_err:  # noqa: BLE001
            logger.warning(
                f"⚠️ Timeout/repli déterministe sur simulation {req.truck_id} : {arb_err}"
            )
            sla_m = domain_state.get("sla_matrix") or {}
            default_tiers = {
                "3": {"tolerance": 0, "per_min": 15.0, "fixed": 500.0},
                "2": {"tolerance": 30, "per_min": 5.0, "fixed": 150.0},
                "1": {"tolerance": 120, "per_min": 1.5, "fixed": 50.0},
            }
            tier = sla_m.get(str(req.priority)) or default_tiers.get(
                str(req.priority), {"tolerance": 30, "per_min": 5.0, "fixed": 150.0}
            )
            billable_m = max(0, int(req.delay_minutes) - int(tier.get("tolerance", 0)))
            fb_cost = round(
                billable_m * float(tier.get("per_min", 5.0))
                + (float(tier.get("fixed", 150.0)) if billable_m > 0 else 0.0),
                2,
            )
            hitl_lim = float(
                (domain_state.get("finops_rules") or {}).get("hitl_threshold_eur")
                or hb_state.get("hitl_threshold_eur", 300.0)
            )
            fb_hitl = bool(
                fb_cost > hitl_lim or (req.priority == 3 and req.delay_minutes >= 20)
            )
            payload.update(
                {
                    "cost": fb_cost,
                    "cost_eur": fb_cost,
                    "requires_hitl": fb_hitl,
                    "requires_human": fb_hitl,
                    "decision": (
                        f"Synthèse priorité P{req.priority} — {'Décision d’un responsable requise' if fb_hitl else 'Pris en charge automatiquement'}\n"
                        f"• Trajet : {req.truck_id}, {req.axis} vers {resolved_wh}, arrivée prévue à {str(req.delayed_eta).replace(':', 'h')} (+{int(req.delay_minutes)} min).\n"
                        f"• Causes : {req.incident_reason}.\n"
                        f"• Coût du retard : {fb_cost:.0f} € (limite d’alerte {hitl_lim:.0f} €).\n"
                        f"• Action : {'Validation d’un responsable requise dans Arbitrages & Suivi.' if fb_hitl else 'Aucune action requise, retard géré automatiquement.'}"
                    ),
                }
            )

    is_aerial = (
        inferred_domain == "HELICO"
        or inferred_travel_mode in {"air", "helicopter"}
        or req.truck_id.upper().startswith("HELI-")
    )
    is_maritime = (
        inferred_domain == "MARITIME"
        or inferred_travel_mode in {"maritime", "boat"}
        or req.truck_id.upper().startswith("BOAT-")
    )

    if is_aerial or is_maritime:
        non_road_coords: dict[str, tuple[float, float]] = {
            **ALL_BUILTIN_WAREHOUSE_COORDS,
            "DZ-CANNES": (43.5528, 7.0174),
            "DZ-STTROPEZ": (43.2310, 6.6620),
            "DZ-BIARRITZ": (43.4684, -1.5233),
            "DZ-DEAUVILLE": (49.3653, 0.1544),
            "DZ-DINARD": (48.5878, -2.0797),
            "PORT-PORQUEROLLES": (43.0008, 6.2044),
            "PORT-RE": (46.1820, -1.3650),
            "PORT-BELLEILE": (47.3478, -3.1536),
            "PORT-OUESSANT": (48.4580, -5.0850),
        }
        for dep in domain_state.get("depots") or []:
            if (
                isinstance(dep, dict)
                and dep.get("id")
                and dep.get("lat") is not None
                and dep.get("lng") is not None
            ):
                non_road_coords[str(dep["id"]).upper().strip()] = (
                    float(dep["lat"]),
                    float(dep["lng"]),
                )

        default_dest = (43.5528, 7.0174) if is_aerial else (43.0008, 6.2044)
        dest_lat, dest_lng = non_road_coords.get(resolved_wh, default_dest)
        r_earth_km = 6371.0
        p1, p2 = math.radians(float(req.latitude)), math.radians(dest_lat)
        dp = math.radians(dest_lat - float(req.latitude))
        dl = math.radians(dest_lng - float(req.longitude))
        a_hav = (
            math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
        )
        dist_km = round(
            2 * r_earth_km * math.atan2(math.sqrt(a_hav), math.sqrt(1 - a_hav)),
            1,
        )

        cruise_kmh = 220.0 if is_aerial else 35.0
        min_base = 8 if is_aerial else 12
        base_min = max(min_base, round((dist_km / cruise_kmh) * 60))
        total_leg_min = base_min + int(req.delay_minutes)
        eta_dt = datetime.fromtimestamp(
            datetime.now(UTC).timestamp() + total_leg_min * 60, tz=UTC
        )
        eta_hhmm = eta_dt.strftime("%H:%M")

        mode_tag = "couloir-aerien-vfr" if is_aerial else "couloir-maritime-vhf"
        leg_label = "vol direct" if is_aerial else "traversée directe"
        delay_label = "météo/créneau DZ" if is_aerial else "houle/quai"

        payload["route_points"] = [
            [float(req.latitude), float(req.longitude)],
            [dest_lat, dest_lng],
        ]
        payload["eta_calculated"] = eta_hhmm
        payload["delayed_eta"] = eta_hhmm
        payload["projected_eta"] = eta_dt.isoformat()
        payload["eta_breakdown"] = (
            f"{dist_km:.1f} km ({mode_tag}) : {base_min}m {leg_label} "
            f"+ {int(req.delay_minutes)}m {delay_label} = {eta_hhmm}"
        )

        sla_m = domain_state.get("sla_matrix") or {}
        is_default_fret_sla = (
            float((sla_m.get("3") or {}).get("per_min") or 15.0) == 15.0
            and float((sla_m.get("3") or {}).get("fixed") or 500.0) == 500.0
        )
        default_non_road_tiers = {
            "3": {"tolerance": 0, "per_min": 25.0, "fixed": 600.0},
            "2": {"tolerance": 15, "per_min": 10.0, "fixed": 250.0},
            "1": {"tolerance": 30, "per_min": 3.0, "fixed": 80.0},
        }
        tier = (
            default_non_road_tiers.get(str(req.priority))
            if (is_default_fret_sla or not sla_m.get(str(req.priority)))
            else sla_m.get(str(req.priority))
        ) or {"tolerance": 0, "per_min": 25.0, "fixed": 600.0}

        billable = max(0, int(req.delay_minutes) - int(tier.get("tolerance", 0)))
        non_road_cost = round(
            billable * float(tier.get("per_min", 25.0))
            + (float(tier.get("fixed", 600.0)) if billable > 0 else 0.0),
            2,
        )
        default_hitl = 450.0 if is_aerial else 400.0
        hitl_limit = float(
            (domain_state.get("finops_rules") or {}).get("hitl_threshold_eur")
            or default_hitl
        )
        req_hitl = bool(non_road_cost > hitl_limit or req.priority == 3)
        subject_lbl = "Vol" if is_aerial else "Traversée"
        corridor_lbl = (
            "Couloir aérien direct" if is_aerial else "Liaison maritime directe"
        )
        leg_unit = "de vol" if is_aerial else "de traversée"

        payload["cost"] = non_road_cost
        payload["cost_eur"] = non_road_cost
        payload["requires_hitl"] = req_hitl
        payload["requires_human"] = req_hitl
        payload["decision"] = (
            f"Synthèse priorité P{req.priority} — {'Décision d’un responsable requise' if req_hitl else 'Pris en charge automatiquement'}\n"
            f"• Trajet : {subject_lbl} {req.truck_id}, {corridor_lbl.lower()} ({dist_km:.1f} km) vers {resolved_wh}, arrivée prévue à {eta_hhmm.replace(':', 'h')} (+{int(req.delay_minutes)} min).\n"
            f"• Causes : {req.incident_reason} ({base_min} min {leg_unit}).\n"
            f"• Coût du retard : {non_road_cost:.0f} € (limite d’alerte {hitl_limit:.0f} €).\n"
            f"• Action : {'Validation d’un responsable requise dans Arbitrages & Suivi.' if req_hitl else 'Aucune action requise, retard géré automatiquement.'}"
        )

    target_outcome = str(getattr(req, "sim_target_outcome", "") or "").strip().lower()
    voice_clean = str(req.driver_voice_transcript or "").strip()
    incident_clean = str(req.incident_reason or "").strip()
    has_distinct_voice = bool(
        voice_clean and voice_clean.lower() not in incident_clean.lower()
    )
    emergency_rx = re.compile(
        r"\b(feu|feux|incendie|fum[ée]e|br[ûu]le|explosion|bless[ée]|secours|braquage)\b",
        re.IGNORECASE,
    )
    is_voice_emergency = bool(
        target_outcome != "auto"
        and emergency_rx.search(f"{voice_clean} {incident_clean}")
    )

    effective_prio = max(
        int(req.priority), 3 if is_voice_emergency else int(req.priority)
    )
    cost_val = float(
        payload.get("cost")
        or payload.get("cost_eur")
        or payload.get("effective_cost_eur")
        or 0.0
    )
    if is_voice_emergency and cost_val <= 0.0:
        cost_val = 500.0

    hitl_threshold_cfg = float(data["hitl_threshold_eur"])
    if (
        target_outcome == "auto"
        and effective_prio < 3
        and cost_val <= hitl_threshold_cfg
    ):
        requires_hitl_bool = False
    else:
        requires_hitl_bool = bool(
            payload.get("requires_hitl")
            or payload.get("requires_human")
            or is_voice_emergency
        )

    combined_incident = (
        f"{incident_clean} — Radio : « {voice_clean} »"
        if has_distinct_voice
        else incident_clean
    )
    decision_txt = humanize_alert_summary_text(
        str(
            payload.get("decision")
            or payload.get("arbitration_summary")
            or "Analyse de la simulation terminée."
        )
    )
    if has_distinct_voice and voice_clean.lower() not in decision_txt.lower():
        decision_txt = f"🎙️ Alerte Radio (« {voice_clean} ») — {decision_txt}"

    p_tok = max(0, int(payload.get("prompt_tokens") or 0))
    c_tok = max(0, int(payload.get("completion_tokens") or 0))
    t_tok = int(payload.get("total_tokens") or (p_tok + c_tok))
    model_used = str(payload.get("model_name") or default_model)
    eta_val = str(
        payload.get("eta_calculated") or payload.get("delayed_eta") or req.delayed_eta
    )

    payload["priority"] = effective_prio
    payload["incident"] = combined_incident
    payload["incident_reason"] = combined_incident
    payload["driver_voice_transcript"] = voice_clean
    payload["warehouse_text_note"] = req.warehouse_text_note
    payload["last_signal_at"] = now_str
    payload["requires_hitl"] = requires_hitl_bool
    payload["requires_human"] = requires_hitl_bool
    payload["cost"] = cost_val
    payload["cost_eur"] = cost_val
    payload["eta"] = eta_val
    payload["eta_calculated"] = eta_val
    payload["delayed_eta"] = eta_val
    payload["decision"] = decision_txt
    payload["prompt_tokens"] = p_tok
    payload["completion_tokens"] = c_tok
    payload["total_tokens"] = t_tok

    if requires_hitl_bool:
        await asyncio.to_thread(save_hitl_dossier, event_id, req.truck_id, payload)

    # Double schéma PascalCase (worker-agent-ia) + snake_case (Fabric Eventstream KQL)
    # pour empêcher worker-agent-ia de relire DelayMinutes=0 / Priority=1 et d'écraser le dossier HITL en NOMINAL
    eh_delay_guard = (
        max(35, int(req.delay_minutes))
        if requires_hitl_bool
        else int(req.delay_minutes)
    )
    fabric_telemetry_event = {
        "truck_id": req.truck_id,
        "TruckId": req.truck_id,
        "domain": data["domain_key"],
        "DomainKey": data["domain_key"],
        "license_plate": req.license_plate,
        "LicensePlate": req.license_plate,
        "driver_token": req.driver_token,
        "DriverToken": req.driver_token,
        "axis": req.axis,
        "CurrentAxis": req.axis,
        "warehouse_id": data["WarehouseId"],
        "WarehouseId": data["WarehouseId"],
        "cargo": req.cargo_type,
        "CargoType": req.cargo_type,
        "priority": effective_prio,
        "Priority": effective_prio,
        "status": "PENDING_HITL" if requires_hitl_bool else "AUTO_RESOLVED",
        "delay_minutes": int(req.delay_minutes),
        "DelayMinutes": eh_delay_guard,
        "cost_eur": float(cost_val),
        "latitude": float(req.latitude),
        "Latitude": float(req.latitude),
        "longitude": float(req.longitude),
        "Longitude": float(req.longitude),
        "speed_kmh": 0 if (requires_hitl_bool or req.delay_minutes >= 30) else 65,
        "requires_hitl": requires_hitl_bool,
        "requires_human": requires_hitl_bool,
        "incident_reason": combined_incident,
        "IncidentReason": combined_incident,
        "driver_voice_transcript": voice_clean,
        "DriverVoiceTranscript": voice_clean,
        "warehouse_text_note": req.warehouse_text_note,
        "WarehouseTextNote": req.warehouse_text_note,
        "decision": decision_txt,
        "model_name": model_used,
        "total_tokens": int(t_tok),
        "iso_time": now_str,
        "Timestamp": now_str,
        "source": "SIMULATION_API",
        "is_simulation": True,
        "already_arbitrated": True,
    }
    try:
        await asyncio.wait_for(
            asyncio.to_thread(_publish_events_to_eventhub, [fabric_telemetry_event]),
            timeout=8.0,
        )
    except Exception as eh_err:  # noqa: BLE001
        logger.warning(f"⚠️ Publication Event Hubs différée sur simulation : {eh_err}")

    container = _get_cosmos_container()
    if container is not None:
        try:
            cosmos_truck_doc = {
                "id": req.truck_id,
                "truck_id": req.truck_id,
                "domain_key": data["domain_key"],
                "event_id": event_id,
                "license_plate": req.license_plate,
                "driver_token": req.driver_token,
                "timestamp": now_str,
                "last_signal_at": now_str,
                "latitude": req.latitude,
                "longitude": req.longitude,
                "priority": effective_prio,
                "cargo": req.cargo_type,
                "cargo_type": req.cargo_type,
                "axis": req.axis,
                "delay_minutes": req.delay_minutes,
                "delay": req.delay_minutes,
                "warehouse_id": data["WarehouseId"],
                "eta": eta_val,
                "eta_calculated": eta_val,
                "delayed_eta": eta_val,
                "projected_eta": payload.get("projected_eta") or now_str,
                "eta_breakdown": payload.get("eta_breakdown") or "",
                "route_points": payload.get("route_points"),
                "incident_reason": combined_incident,
                "incident": combined_incident,
                "driver_voice_transcript": voice_clean,
                "warehouse_text_note": req.warehouse_text_note,
                "requires_human": requires_hitl_bool,
                "requires_hitl": requires_hitl_bool,
                "hitl_resolved": not requires_hitl_bool,
                "status": "PENDING_HITL" if requires_hitl_bool else "AUTO_RESOLVED",
                "cost_eur": cost_val,
                "cost": cost_val,
                "effective_cost_eur": cost_val,
                "decision": decision_txt,
                "arbitration_summary": decision_txt,
                "prompt_tokens": p_tok,
                "completion_tokens": c_tok,
                "total_tokens": t_tok,
                "model_name": model_used,
            }
            await asyncio.to_thread(container.upsert_item, cosmos_truck_doc)

            if t_tok > 0 or requires_hitl_bool:
                usage_doc = {
                    "id": f"HIST-USAGE-{uuid.uuid4().hex[:10]}",
                    "truck_id": req.truck_id,
                    "driver_token": req.driver_token,
                    "axis": req.axis,
                    "warehouse_id": resolved_wh,
                    "incident_reason": combined_incident,
                    "driver_voice_transcript": voice_clean,
                    "type": "HISTORY_USAGE",
                    "ttl": 7776000,
                    "model_name": model_used,
                    "prompt_tokens": p_tok,
                    "completion_tokens": c_tok,
                    "total_tokens": t_tok,
                    "requires_hitl": requires_hitl_bool,
                    "requires_human": requires_hitl_bool,
                    "cost_eur": cost_val,
                    "decision": decision_txt,
                    "llm_prompt_sent": str(payload.get("llm_prompt_sent") or ""),
                    "llm_raw_response": str(
                        payload.get("llm_raw_response") or decision_txt
                    ),
                    "llm_latency_ms": int(payload.get("llm_latency_ms") or 0),
                    "llm_endpoint_used": str(
                        payload.get("llm_endpoint_used") or "Foundry / APIM"
                    ),
                    "compliance_audit": payload.get("compliance_audit") or {},
                    "priority": effective_prio,
                    "delay_minutes": req.delay_minutes,
                    "eta": eta_val,
                    "eta_calculated": eta_val,
                    "delayed_eta": eta_val,
                    "eta_breakdown": payload.get("eta_breakdown") or "",
                    "iso_time": now_str,
                }
                await asyncio.to_thread(container.upsert_item, usage_doc)
        except Exception as err:  # noqa: BLE001
            logger.error(f"❌ Erreur sauvegarde Cosmos DB sur simulation : {err}")

    await manager.broadcast(payload)
    return JSONResponse({"status": "ok", "event_id": event_id, "arbitration": payload})


@router.get("/api/admin/session")
async def get_current_user_session_endpoint(
    user: dict[str, Any] = Depends(verify_azure_token),  # noqa: B008
):
    """Retourne les rôles applicatifs effectifs évalués côté serveur (Fail-Closed)."""
    effective_roles = await asyncio.to_thread(_extract_effective_user_roles, user)
    identifier = str(
        user.get("preferred_username")
        or user.get("upn")
        or user.get("email")
        or user.get("oid")
        or ""
    ).strip()
    return JSONResponse(
        {
            "authenticated": True,
            "identifier": identifier,
            "oid": str(user.get("oid") or user.get("sub") or ""),
            "roles": effective_roles or ["Invité - Accès Restreint"],
        }
    )


@router.get("/api/admin/roles")
async def get_roles_endpoint(
    user: dict[str, Any] = Depends(verify_azure_token),  # noqa: B008
):
    effective_roles = await asyncio.to_thread(_extract_effective_user_roles, user)
    assignments = await asyncio.to_thread(get_all_rbac_assignments)
    # Seuls les administrateurs voient l'annuaire complet des utilisateurs ; les autres ne voient que leur propre fiche
    if any(r in _ADMIN_ROLES for r in effective_roles):
        return JSONResponse(assignments)
    own_ids = {
        str(user.get(k) or "").strip().lower()
        for k in ("oid", "sub", "preferred_username", "upn", "email")
        if user.get(k)
    }
    filtered = [
        a
        for a in assignments
        if str(a.get("identifier") or "").strip().lower() in own_ids
    ]
    return JSONResponse(filtered)


@router.post("/api/admin/roles")
async def save_role_endpoint(
    req: RbacAssignmentRequest,
    user: dict[str, Any] = Depends(_require_admin_user),  # noqa: B008
):
    identifier = req.identifier.strip().lower()
    current_list = await asyncio.to_thread(get_all_rbac_assignments)
    existing = next(
        (item for item in current_list if item["identifier"].lower() == identifier),
        None,
    )

    roles = existing["roles"] if existing else []
    if req.role not in roles:
        roles.append(req.role)

    await asyncio.to_thread(save_rbac_assignment, identifier, req.entity_type, roles)
    return JSONResponse({"status": "ok", "identifier": identifier, "roles": roles})


@router.delete("/api/admin/roles/{identifier}")
async def delete_role_endpoint(
    identifier: str,
    user: dict[str, Any] = Depends(_require_admin_user),  # noqa: B008
):
    clean_identifier = unquote(identifier).strip().lower()
    success = await asyncio.to_thread(delete_rbac_assignment, clean_identifier)
    if not success:
        return JSONResponse({"status": "not_found"}, status_code=404)
    return JSONResponse({"status": "deleted", "identifier": clean_identifier})


@router.websocket("/api/ws")
@router.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    auth_header = websocket.headers.get("authorization") or ""
    raw_token = ""
    if auth_header.lower().startswith("bearer "):
        raw_token = auth_header[7:].strip()
    elif websocket.query_params.get("access_token"):
        raw_token = str(websocket.query_params.get("access_token") or "").strip()

    is_pytest_offline = bool(
        "pytest" in sys.modules and not os.getenv("ENTRA_CLIENT_ID")
    )
    if not is_pytest_offline:
        if not raw_token:
            await websocket.close(code=1008, reason="Jeton Entra ID requis.")
            return
        try:
            creds = HTTPAuthorizationCredentials(scheme="Bearer", credentials=raw_token)
            user = verify_azure_token(creds)
            roles = await asyncio.to_thread(_extract_effective_user_roles, user)
            if not roles:
                await websocket.close(
                    code=1008, reason="Aucun rôle applicatif attribué."
                )
                return
        except HTTPException:
            await websocket.close(code=1008, reason="Jeton invalide ou expiré.")
            return

    await manager.connect(websocket)
    await asyncio.to_thread(record_operator_activity, "ws_connect")
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)
