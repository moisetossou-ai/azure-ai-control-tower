"""Gouvernance FinOps Zero-Trust des Workers Azure Container Apps (0 réplica / 0,00 €/h).

Ce module autonome gère l'extinction réelle (ARM POST .../stop -> 0 réplica alloué)
et le réveil contrôlé (ARM POST .../start) de `worker-simulateur` et `worker-agent-ia`
via l'Identité Managée système (`SystemAssigned`), sans aucun secret statique :

1. Arrêt FinOps manuel (`/api/finops/fabric-transfer` enabled=False) :
   - Désalloue `worker-simulateur` et `worker-agent-ia` (0,00 €/h).
   - Mémorise `stop_reason = "manual"` dans Cosmos DB.
2. Auto-Pause 15 min (`core.finops_watchdog_job` ou `GET /api/state?passive=1`) :
   - En mode Complet (`full_active`), dès que l'inactivité dépasse 15 min, suspend Fabric F2
     et désalloue `worker-simulateur` et `worker-agent-ia` via Azure ARM (`/stop` -> 0 réplica).
   - En mode `FABRIC 0 €/H • IA ON` (`fabric_only_paused`), Fabric est déjà suspendu à 0,00 €/h :
     l'Auto-Pause 15 min est désactivée sur les workers afin de maintenir le flux et l'IA en continu.
3. Réveil unifié sans conflit de course (fenêtre de grâce de 95 s) :
   - `wake_workers_for_finops_sync` nettoie immédiatement `fabric_transfer_stopped`,
     `finops_auto_paused` et `ai_enabled` dans `SYSTEM_HEARTBEAT` et `SYSTEM_GOVERNANCE`
     dès la seconde 0 et protège les workers pendant le réveil Azure de la capacité F2.
4. Suppression / Création de l'extension Fabric (`deprovision` / `provision`) :
   - Coupe les workers à `0,00 €/h` lors du passage au Socle Éco sans Event Hubs.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import deque
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from fastapi import Depends, FastAPI, HTTPException, Request, Response
from pydantic import BaseModel

try:
    from azure.core.exceptions import AzureError
except ImportError:  # pragma: no cover

    class AzureError(RuntimeError):  # type: ignore[no-redef]
        """Exception de repli lorsque azure-core n'est pas installé."""


logger = logging.getLogger("finops_workers_lifecycle")

ARM_BASE_URL = "https://management.azure.com"
ACA_API_VERSIONS = ("2024-03-01", "2023-05-01")
WAKE_GRACE_PERIOD_SECONDS = 95.0
FINOPS_AUTO_PAUSE_MINUTES = max(1, int(os.getenv("FINOPS_AUTO_PAUSE_MINUTES", "15")))
FINOPS_AUTO_PAUSE_SECONDS = FINOPS_AUTO_PAUSE_MINUTES * 60
AUTO_PAUSE_REASONS = ("auto_pause_15m", "auto_pause_45m")

os.environ.setdefault("FINOPS_AUTO_PAUSE_MINUTES", str(FINOPS_AUTO_PAUSE_MINUTES))
os.environ.setdefault("FINOPS_INACTIVITY_TIMEOUT_SECONDS", str(FINOPS_AUTO_PAUSE_SECONDS))

WORKER_SIMULATOR_NAME = os.getenv("WORKER_SIMULATOR_APP_NAME", "worker-simulateur").strip()
WORKER_AGENT_NAME = os.getenv("WORKER_AGENT_APP_NAME", "worker-agent-ia").strip()
MANAGED_WORKERS = (WORKER_SIMULATOR_NAME, WORKER_AGENT_NAME)

COSMOS_DB_NAME = (
    os.getenv("COSMOS_DATABASE_NAME") or os.getenv("COSMOS_DATABASE") or "TourDeControleDB"
).strip()
COSMOS_CONTAINER_NAME = (
    os.getenv("COSMOS_CONTAINER_NAME") or os.getenv("COSMOS_CONTAINER") or "production_state"
).strip()
FINOPS_WORKERS_DOC_ID = "SYSTEM_WORKERS_FINOPS"
STOPPED_ARM_STATES = {"stopped", "stopping", "suspended", "deallocated"}

_arm_runtime_cache: dict[str, Any] = {
    "access_jwt": None,
    "expires_at": 0.0,
    "discovered_sub_id": "",
    "last_reconcile_ts": 0.0,
    "last_arm_verify_ts": 0.0,
    "wake_grace_until_ts": 0.0,
}
_in_memory_finops_state: dict[str, Any] = {
    "workers_stopped": False,
    "fabric_only_paused": False,
    "finops_choice_acknowledged": False,
    "finops_saved_choice": "", 
    "stop_reason": "",  # "" | "manual" | "auto_pause_15m"
    "manual_stopped": False,
    "operation_mode": "DEMO",  # "DEMO" | "PRODUCTION"
    "capacity_mode": "DEDICATED_TEST",
    "needs_arm_stop_sync": False,
    "wake_grace_until_epoch": 0.0,
    "updated_at": 0.0,
}
_fabric_cap_cache: dict[str, Any] = {
    "id": "",
    "name": "",
    "sku": "F2",
    "state": "",
    "last_check_ts": 0.0,
}
_boot_autowake_state: dict[str, bool] = {"revision_checked": False}
_background_tasks: set[asyncio.Task[Any]] = set()


class WorkersPowerRequest(BaseModel):
    action: str  # "stop" | "wake" | "wake_fabric_only" | "wake_if_auto_paused" | "sync_mode" | "reconcile"
    mode: str | None = None
    reason: str | None = None
    reset_cooldowns: bool = False
    keep_fabric_paused: bool | None = None


class PipelineKickstartRequest(BaseModel):
    mode: str | None = None
    reset_cooldowns: bool = True
    keep_fabric_paused: bool | None = None


class AutoWakeCheckRequest(BaseModel):
    trigger: str = "tab_reactivated"
    source_trigger: str | None = None


class FabricOnlyPowerRequest(BaseModel):
    enabled: bool
    reason: str | None = None


def _spawn_background_task(coro: Any) -> None:
    """Planifie une tâche asynchrone en conservant une référence forte (anti-GC RUF006)."""
    task: asyncio.Task[Any] = asyncio.create_task(coro)
    _background_tasks.add(task)
    task.add_done_callback(_background_tasks.discard)


def _is_in_wake_grace_window(w_doc: dict[str, Any] | None = None) -> bool:
    """Vérifie si une fenêtre de grâce post-réveil protège les workers d'une recoupure."""
    now = time.time()
    mem_until = float(_arm_runtime_cache.get("wake_grace_until_ts", 0.0) or 0.0)
    state_until = float(_in_memory_finops_state.get("wake_grace_until_epoch", 0.0) or 0.0)
    doc_until = float((w_doc or {}).get("wake_grace_until_epoch") or 0.0)
    return now < max(mem_until, state_until, doc_until)


def _validate_http_url(url: str) -> str:
    """Vérifie que le schéma URL est strictement HTTP(S) avant ouverture réseau."""
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme not in ("https", "http"):
        msg = f"Schéma URL non autorisé : {parsed.scheme}"
        raise ValueError(msg)
    return url


def _acquire_arm_bearer_token_sync() -> str:
    """Obtient un jeton ARM via l'Identité Managée Container Apps ou DefaultAzureCredential."""
    now = time.time()
    cached = _arm_runtime_cache.get("access_jwt")
    if cached and now < float(_arm_runtime_cache.get("expires_at", 0.0)) - 90:
        return str(cached)

    identity_endpoint = os.getenv("IDENTITY_ENDPOINT", "").strip()
    identity_header = os.getenv("IDENTITY_HEADER", "").strip()
    client_id = os.getenv("AZURE_CLIENT_ID", "").strip()

    if identity_endpoint and identity_header:
        params: dict[str, str] = {
            "api-version": "2019-08-01",
            "resource": "https://management.azure.com/",
        }
        if client_id:
            params["client_id"] = client_id
        url = _validate_http_url(f"{identity_endpoint}?{urllib.parse.urlencode(params)}")
        req = urllib.request.Request(
            url,
            headers={"X-IDENTITY-HEADER": identity_header, "Accept": "application/json"},
            method="GET",
        )
        try:
            with urllib.request.urlopen(req, timeout=6) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
                tok = str(payload.get("access_token", "")).strip()
                exp = float(payload.get("expires_on") or (now + 1800))
                if tok:
                    _arm_runtime_cache["access_jwt"] = tok
                    _arm_runtime_cache["expires_at"] = exp
                    return tok
        except (OSError, ValueError, KeyError, TypeError, urllib.error.URLError) as exc:
            logger.debug(
                "Repli DefaultAzureCredential après tentative IDENTITY_ENDPOINT : %s",
                exc,
            )

    try:
        from azure.identity import DefaultAzureCredential

        cred = DefaultAzureCredential()
        access_tok = cred.get_token("https://management.azure.com/.default")
        if access_tok and access_tok.token:
            _arm_runtime_cache["access_jwt"] = access_tok.token
            _arm_runtime_cache["expires_at"] = float(access_tok.expires_on)
            return str(access_tok.token)
    except (AzureError, ImportError, OSError, RuntimeError, ValueError, TypeError) as exc:
        logger.warning("Impossible d'acquérir un jeton ARM Managed Identity : %s", exc)

    return ""


def _resolve_subscription_and_rg_sync(arm_token: str) -> tuple[str, str]:
    """Résout AZURE_SUBSCRIPTION_ID et AZURE_RESOURCE_GROUP (auto-découverte ARM si absent)."""
    rg = (
        os.getenv("AZURE_RESOURCE_GROUP")
        or os.getenv("RESOURCE_GROUP")
        or os.getenv("FABRIC_CAPACITY_RESOURCE_GROUP")
        or "rg-tourcontrole-prod"
    ).strip()
    sub = (
        os.getenv("AZURE_SUBSCRIPTION_ID")
        or os.getenv("SUBSCRIPTION_ID")
        or os.getenv("FABRIC_SUBSCRIPTION_ID")
        or str(_arm_runtime_cache.get("discovered_sub_id") or "")
    ).strip()

    if sub or not arm_token:
        return sub, rg

    sub_url = _validate_http_url(f"{ARM_BASE_URL}/subscriptions?api-version=2022-12-01")
    req = urllib.request.Request(
        sub_url,
        headers={"Authorization": f"Bearer {arm_token}", "Accept": "application/json"},
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=8) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            items = data.get("value") or []
            for item in items:
                if str(item.get("state", "")).lower() == "enabled" and item.get("subscriptionId"):
                    found_sub = str(item["subscriptionId"]).strip()
                    _arm_runtime_cache["discovered_sub_id"] = found_sub
                    return found_sub, rg
            if items and items[0].get("subscriptionId"):
                found_sub = str(items[0]["subscriptionId"]).strip()
                _arm_runtime_cache["discovered_sub_id"] = found_sub
                return found_sub, rg
    except (OSError, ValueError, KeyError, TypeError, urllib.error.URLError) as exc:
        logger.warning("Auto-découverte Subscription ID ARM échouée : %s", exc)

    return "", rg


def _default_running_label(action: str) -> str:
    if action == "start":
        return "Running"
    if action == "stop":
        return "Stopped"
    return "Unknown"


def _is_worker_arm_stopped(status_res: dict[str, Any]) -> bool:
    """Indique si la réponse ARM confirme que le Container App est arrêté (0 réplica)."""
    if not status_res.get("ok"):
        return False
    run_st = str(status_res.get("running_status") or "").strip().lower()
    return run_st in STOPPED_ARM_STATES


def _arm_containerapp_action_sync(app_name: str, action: str) -> dict[str, Any]:
    """Exécute GET (status) ou POST (/start | /stop) sur un Container App via Azure ARM."""
    token = _acquire_arm_bearer_token_sync()
    if not token:
        return {"app": app_name, "ok": False, "detail": "managed_identity_unavailable"}

    sub_id, rg_name = _resolve_subscription_and_rg_sync(token)
    if not sub_id:
        return {"app": app_name, "ok": False, "detail": "subscription_id_missing"}

    last_err = ""
    last_code = 0
    for api_ver in ACA_API_VERSIONS:
        base_res = (
            f"{ARM_BASE_URL}/subscriptions/{sub_id}/resourceGroups/{rg_name}"
            f"/providers/Microsoft.App/containerApps/{app_name}"
        )
        if action == "status":
            url = _validate_http_url(f"{base_res}?api-version={api_ver}")
            method = "GET"
            data_bytes = None
        else:
            url = _validate_http_url(f"{base_res}/{action}?api-version={api_ver}")
            method = "POST"
            data_bytes = b""

        req = urllib.request.Request(
            url,
            data=data_bytes,
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
            method=method,
        )
        try:
            with urllib.request.urlopen(req, timeout=12) as resp:
                raw = resp.read().decode("utf-8").strip()
                body = json.loads(raw) if raw else {}
                props = body.get("properties") if isinstance(body, dict) else {}
                running_status = (
                    (props or {}).get("runningStatus")
                    or (props or {}).get("provisioningState")
                    or _default_running_label(action)
                )
                tmpl = (props or {}).get("template") if isinstance(props, dict) else {}
                scale_cfg = (tmpl or {}).get("scale") if isinstance(tmpl, dict) else {}
                raw_min = (scale_cfg or {}).get("minReplicas")
                raw_max = (scale_cfg or {}).get("maxReplicas")
                min_rep = 1 if raw_min is None and action != "status" else int(raw_min or 0)
                max_rep = max(1, int(raw_max or 1))
                return {
                    "app": app_name,
                    "ok": True,
                    "http_status": resp.status,
                    "running_status": str(running_status),
                    "min_replicas": min_rep,
                    "max_replicas": max_rep,
                }
        except urllib.error.HTTPError as http_err:
            last_code = int(http_err.code)
            err_txt = ""
            try:
                err_txt = http_err.read().decode("utf-8", errors="ignore")[:240]
            except (OSError, ValueError) as read_err:
                logger.debug("Lecture détail HTTPError ARM ignorée : %s", read_err)
            last_err = f"HTTP {http_err.code}: {err_txt}"
            if http_err.code in (200, 202, 204):
                return {
                    "app": app_name,
                    "ok": True,
                    "http_status": http_err.code,
                    "running_status": _default_running_label(action),
                }
            if http_err.code == 409:
                return {
                    "app": app_name,
                    "ok": True,
                    "http_status": 409,
                    "running_status": _default_running_label(action),
                    "detail": "already_in_target_state",
                }
            if http_err.code in (400, 404) and api_ver != ACA_API_VERSIONS[-1]:
                continue
            break
        except (OSError, ValueError, KeyError, TypeError, urllib.error.URLError) as exc:
            last_err = str(exc)
            break

    logger.warning("Action ARM '%s' sur %s non appliquée : %s", action, app_name, last_err)
    return {
        "app": app_name,
        "ok": False,
        "http_status": last_code,
        "detail": last_err,
    }


def _is_worker_starved_zero_replicas(status_res: dict[str, Any]) -> bool:
    """Détecte un worker marqué Running mais bloqué à minReplicas=0 (aucun pod alloué)."""
    if not status_res.get("ok") or _is_worker_arm_stopped(status_res):
        return False
    min_rep = status_res.get("min_replicas")
    return min_rep is not None and int(min_rep) < 1


def _set_worker_min_replicas_sync(app_name: str, target_min: int) -> dict[str, Any]:
    """Ajuste minReplicas (0 à l'arrêt FinOps, >= 1 au réveil) sur un worker Container App via ARM PATCH."""
    cur_st = _arm_containerapp_action_sync(app_name, "status")
    if not cur_st.get("ok"):
        return {"app": app_name, "ok": False, "repaired": False, "detail": cur_st.get("detail")}

    cur_min = int(cur_st.get("min_replicas", target_min))
    cur_max = max(1, int(target_min), int(cur_st.get("max_replicas") or 1))
    if (target_min == 0 and cur_min == 0) or (target_min >= 1 and cur_min >= target_min):
        return {"app": app_name, "ok": True, "repaired": False, "min_replicas": cur_min}

    token = _acquire_arm_bearer_token_sync()
    sub_id, rg_name = _resolve_subscription_and_rg_sync(token)
    if not token or not sub_id:
        return {"app": app_name, "ok": False, "repaired": False, "detail": "arm_auth_missing"}

    patch_body = json.dumps(
        {
            "properties": {
                "template": {
                    "scale": {
                        "minReplicas": int(target_min),
                        "maxReplicas": cur_max,
                    }
                }
            }
        }
    ).encode("utf-8")

    for api_ver in ACA_API_VERSIONS:
        url = _validate_http_url(
            f"{ARM_BASE_URL}/subscriptions/{sub_id}/resourceGroups/{rg_name}"
            f"/providers/Microsoft.App/containerApps/{app_name}?api-version={api_ver}"
        )
        req = urllib.request.Request(
            url,
            data=patch_body,
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
            method="PATCH",
        )
        try:
            with urllib.request.urlopen(req, timeout=14) as resp:
                return {
                    "app": app_name,
                    "ok": True,
                    "repaired": True,
                    "http_status": resp.status,
                    "previous_min": cur_min,
                    "min_replicas": int(target_min),
                }
        except urllib.error.HTTPError as http_err:
            if http_err.code in (200, 202, 204):
                return {
                    "app": app_name,
                    "ok": True,
                    "repaired": True,
                    "http_status": http_err.code,
                    "previous_min": cur_min,
                    "min_replicas": int(target_min),
                }
            if http_err.code in (400, 404) and api_ver != ACA_API_VERSIONS[-1]:
                continue
            logger.warning("ARM PATCH minReplicas=%s sur %s HTTP %s", target_min, app_name, http_err.code)
            break
        except (OSError, ValueError, urllib.error.URLError) as exc:
            logger.warning("ARM PATCH minReplicas=%s sur %s échoué : %s", target_min, app_name, exc)
            break

    return {"app": app_name, "ok": False, "repaired": False, "min_replicas": cur_min}


def _ensure_worker_min_replicas_sync(app_name: str, target_min: int = 1) -> dict[str, Any]:
    """Corrige via ARM PATCH un worker dont minReplicas a été abaissé à 0."""
    return _set_worker_min_replicas_sync(app_name, target_min=max(1, int(target_min)))


def _wake_single_worker_guaranteed_sync(app_name: str) -> dict[str, Any]:
    """Garantit minReplicas >= 1 ET runningStatus == Running sur un worker Container App."""
    scale_res = _ensure_worker_min_replicas_sync(app_name, target_min=1)
    start_res = _arm_containerapp_action_sync(app_name, "start")
    start_res["min_replicas"] = int(scale_res.get("min_replicas") or 1)
    start_res["scale_repaired"] = bool(scale_res.get("repaired"))
    return start_res


def _get_cosmos_container_sync() -> Any:
    """Retourne un client Cosmos DB synchrone vers TourDeControleDB/production_state."""
    endpoint = (os.getenv("COSMOS_ENDPOINT") or os.getenv("AZURE_COSMOS_ENDPOINT") or "").strip()
    if not endpoint:
        return None
    try:
        from azure.cosmos import CosmosClient

        key = (os.getenv("COSMOS_KEY") or os.getenv("AZURE_COSMOS_KEY") or "").strip()
        if key:
            client = CosmosClient(endpoint, credential=key)
        else:
            from azure.identity import DefaultAzureCredential

            client = CosmosClient(endpoint, credential=DefaultAzureCredential())
        db_client = client.get_database_client(COSMOS_DB_NAME)
        return db_client.get_container_client(COSMOS_CONTAINER_NAME)
    except (AzureError, ImportError, OSError, ValueError, TypeError, RuntimeError) as exc:
        logger.debug("Client Cosmos DB indisponible dans finops_workers_lifecycle : %s", exc)
        return None


FINOPS_GLOBAL_CHOICE_DOC_ID = "SYSTEM_FINOPS_GLOBAL_CHOICE"


def _sync_host_modules_finops_state(
    *,
    transfer_stopped: bool,
    ai_enabled: bool,
    manual_stop: bool,
    auto_paused: bool,
    fabric_only_paused: bool,
    saved_choice: str,
) -> None:
    """Aligne les dictionnaires/attributs en mémoire de main et api.routes."""
    bool_attr_map = {
        "FABRIC_TRANSFER_STOPPED": transfer_stopped,
        "AI_ENABLED": ai_enabled,
        "FINOPS_MANUAL_STOP": manual_stop,
        "FINOPS_AUTO_PAUSED": auto_paused,
        "FABRIC_ONLY_PAUSED": fabric_only_paused,
    }
    dict_keys_check = {"fabric_transfer_stopped", "ai_enabled", "finops_auto_paused"}
    for mod_name in ("main", "api.routes"):
        mod = sys.modules.get(mod_name)
        if mod is None:
            continue
        for attr_name, b_val in bool_attr_map.items():
            if hasattr(mod, attr_name) and isinstance(getattr(mod, attr_name), bool):
                setattr(mod, attr_name, b_val)
        for attr_name in dir(mod):
            if attr_name.startswith("__"):
                continue
            obj = getattr(mod, attr_name, None)
            if isinstance(obj, dict) and (dict_keys_check & set(obj.keys())):
                obj["fabric_transfer_stopped"] = transfer_stopped
                obj["ai_enabled"] = ai_enabled
                obj["finops_manual_stop"] = manual_stop
                obj["finops_auto_paused"] = auto_paused
                obj["fabric_only_paused"] = fabric_only_paused
                obj["finops_choice_acknowledged"] = True
                if saved_choice:
                    obj["finops_saved_choice"] = saved_choice


def load_global_finops_choice_sync() -> dict[str, Any]:
    """Lit le document dédié SYSTEM_FINOPS_GLOBAL_CHOICE (source de vérité unique pour tous)."""
    container = _get_cosmos_container_sync()
    if container is not None:
        try:
            docs = list(
                container.query_items(
                    query="SELECT * FROM c WHERE c.id = @cid",
                    parameters=[{"name": "@cid", "value": FINOPS_GLOBAL_CHOICE_DOC_ID}],
                    enable_cross_partition_query=True,
                )
            )
            if docs and isinstance(docs[0], dict):
                d = docs[0]
                mode = str(d.get("choice_mode") or "").strip()
                if mode:
                    _in_memory_finops_state["finops_saved_choice"] = mode
                    _in_memory_finops_state["finops_choice_acknowledged"] = True
                    if mode == "fabric_only_paused":
                        _in_memory_finops_state["fabric_only_paused"] = True
                return d
        except (AzureError, OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
            logger.debug("Lecture SYSTEM_FINOPS_GLOBAL_CHOICE ignorée : %s", exc)
    fallback_mode = str(_in_memory_finops_state.get("finops_saved_choice") or "").strip()
    return {
        "id": FINOPS_GLOBAL_CHOICE_DOC_ID,
        "choice_mode": fallback_mode,
        "choice_acknowledged": bool(
            _in_memory_finops_state.get("finops_choice_acknowledged") or fallback_mode
        ),
        "ai_paused_only": False,
    }


def save_global_finops_choice_sync(
    choice_mode: str,
    *,
    ai_paused_only: bool | None = None,
) -> dict[str, Any]:
    """Sauvegarde durablement le choix global de l'administrateur dans Cosmos DB."""
    clean_mode = str(choice_mode or "").strip()
    prev_doc = load_global_finops_choice_sync()
    if clean_mode not in ("fabric_only_paused", "full_active", "manual_stop", "dismissed"):
        clean_mode = str(prev_doc.get("choice_mode") or "acknowledged").strip()
    if clean_mode == "dismissed" and prev_doc.get("choice_mode") in (
        "fabric_only_paused",
        "full_active",
        "manual_stop",
    ):
        clean_mode = str(prev_doc["choice_mode"])

    eff_ai_paused = (
        bool(ai_paused_only)
        if ai_paused_only is not None
        else (
            False
            if clean_mode in ("fabric_only_paused", "full_active")
            else bool(prev_doc.get("ai_paused_only", False))
        )
    )
    now_ep = time.time()
    now_iso = datetime.now(UTC).isoformat()

    _in_memory_finops_state["finops_choice_acknowledged"] = True
    _in_memory_finops_state["finops_saved_choice"] = clean_mode
    if clean_mode == "fabric_only_paused":
        _in_memory_finops_state["fabric_only_paused"] = True
        _in_memory_finops_state["manual_stopped"] = False
    elif clean_mode == "full_active":
        _in_memory_finops_state["fabric_only_paused"] = False
        _in_memory_finops_state["manual_stopped"] = False
    elif clean_mode == "manual_stop":
        _in_memory_finops_state["fabric_only_paused"] = False
        _in_memory_finops_state["manual_stopped"] = True

    doc = {
        "id": FINOPS_GLOBAL_CHOICE_DOC_ID,
        "truck_id": FINOPS_GLOBAL_CHOICE_DOC_ID,
        "partitionKey": FINOPS_GLOBAL_CHOICE_DOC_ID,
        "type": "system_finops_global_choice",
        "choice_mode": clean_mode,
        "choice_acknowledged": True,
        "fabric_only_paused": clean_mode == "fabric_only_paused",
        "manual_stopped": clean_mode == "manual_stop",
        "ai_paused_only": eff_ai_paused,
        "updated_at": now_iso,
        "updated_at_epoch": now_ep,
    }
    container = _get_cosmos_container_sync()
    if container is not None:
        try:
            container.upsert_item(doc)
        except (AzureError, OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
            logger.debug("Upsert SYSTEM_FINOPS_GLOBAL_CHOICE ignoré : %s", exc)
    return doc


def _clear_governance_pause_flags_sync(
    target_mode: str | None = None,
    *,
    keep_fabric_paused: bool = False,
    persist_global_choice: bool = True,
    touch_heartbeat: bool = True,
) -> None:
    """Nettoie immédiatement les drapeaux de pause dans SYSTEM_HEARTBEAT et SYSTEM_GOVERNANCE."""
    chosen_mode = "fabric_only_paused" if keep_fabric_paused else "full_active"
    ai_paused_flag = False
    if persist_global_choice:
        save_global_finops_choice_sync(chosen_mode, ai_paused_only=False)
    else:
        ai_paused_flag = bool(load_global_finops_choice_sync().get("ai_paused_only", False))

    eff_ai_enabled = not ai_paused_flag
    _sync_host_modules_finops_state(
        transfer_stopped=False,
        ai_enabled=eff_ai_enabled,
        manual_stop=False,
        auto_paused=False,
        fabric_only_paused=bool(keep_fabric_paused),
        saved_choice=chosen_mode,
    )

    now_check = time.time()
    if (
        float(_llm_runtime_cache.get("tpm_exhausted_until") or 0.0) <= now_check
        and int(_llm_runtime_cache.get("capacity_k_tpm") or 10) > 0
    ):
        _llm_runtime_cache["local_fallback_active"] = False
        _llm_runtime_cache["local_fallback_reason"] = ""
    container = _get_cosmos_container_sync()
    if container is None:
        return

    now_ep = time.time()
    now_iso = datetime.now(UTC).isoformat()
    sql_q = "SELECT * FROM c WHERE c.id IN ('SYSTEM_HEARTBEAT', 'SYSTEM_GOVERNANCE')"
    try:
        existing_docs = list(
            container.query_items(query=sql_q, enable_cross_partition_query=True)
        )
        docs_to_upsert: list[dict[str, Any]] = [
            dict(d) for d in existing_docs if isinstance(d, dict) and d.get("id")
        ]
        if not any(str(d.get("id")) == "SYSTEM_HEARTBEAT" for d in docs_to_upsert):
            docs_to_upsert.append(
                {
                    "id": "SYSTEM_HEARTBEAT",
                    "truck_id": "SYSTEM_HEARTBEAT",
                    "partitionKey": "SYSTEM_HEARTBEAT",
                }
            )
        for base_doc in docs_to_upsert:
            needs_write = (
                touch_heartbeat
                or persist_global_choice
                or bool(target_mode)
                or base_doc.get("fabric_transfer_stopped") is not False
                or base_doc.get("finops_auto_paused") is not False
                or base_doc.get("finops_manual_stop") is not False
                or bool(base_doc.get("fabric_only_paused")) != bool(keep_fabric_paused)
                or str(base_doc.get("finops_saved_choice") or "") != chosen_mode
                or bool(base_doc.get("ai_enabled", True)) != eff_ai_enabled
            )
            if not needs_write:
                continue
            base_doc["fabric_transfer_stopped"] = False
            base_doc["finops_auto_paused"] = False
            base_doc["finops_manual_stop"] = False
            base_doc["fabric_only_paused"] = bool(keep_fabric_paused)
            base_doc["finops_choice_acknowledged"] = True
            base_doc["finops_saved_choice"] = chosen_mode
            base_doc["ai_enabled"] = eff_ai_enabled
            if float(base_doc.get("llm_tpm_exhausted_until") or 0.0) <= now_ep:
                base_doc["llm_local_fallback_active"] = False
                base_doc["llm_local_fallback_reason"] = ""
            base_doc["auto_pause_minutes"] = FINOPS_AUTO_PAUSE_MINUTES
            if touch_heartbeat:
                base_doc["last_activity_epoch"] = now_ep
                base_doc["last_heartbeat_epoch"] = now_ep
                base_doc["last_operator_activity_epoch"] = now_ep
                base_doc["last_seen_epoch"] = now_ep
                base_doc["last_operator_activity_ts"] = now_iso
                base_doc["updated_at"] = now_iso
                base_doc["updated_at_epoch"] = now_ep
                base_doc["force_ai_refresh_epoch"] = now_ep
            if target_mode:
                base_doc["operation_mode"] = target_mode
            container.upsert_item(base_doc)
    except (AzureError, OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
        logger.debug("Nettoyage Cosmos SYSTEM_HEARTBEAT au réveil ignoré : %s", exc)


def _mark_governance_pause_flags_sync(*, manual: bool) -> None:
    """Enregistre dans Cosmos DB si la mise en pause FinOps est manuelle ou Auto-Pause 15m."""
    prev_global = load_global_finops_choice_sync()
    prev_mode = str(prev_global.get("choice_mode") or "").strip()
    was_fab_only = prev_mode == "fabric_only_paused"
    target_saved_choice = "manual_stop" if manual else (
        "fabric_only_paused" if was_fab_only else prev_mode
    )
    if manual:
        save_global_finops_choice_sync("manual_stop", ai_paused_only=False)

    _sync_host_modules_finops_state(
        transfer_stopped=True,
        ai_enabled=False,
        manual_stop=manual,
        auto_paused=not manual,
        fabric_only_paused=(False if manual else was_fab_only),
        saved_choice=target_saved_choice,
    )

    container = _get_cosmos_container_sync()
    if container is None:
        return

    now_ep = time.time()
    now_iso = datetime.now(UTC).isoformat()
    sql_q = "SELECT * FROM c WHERE c.id IN ('SYSTEM_HEARTBEAT', 'SYSTEM_GOVERNANCE')"
    try:
        existing_docs = list(
            container.query_items(query=sql_q, enable_cross_partition_query=True)
        )
        docs_to_upsert: list[dict[str, Any]] = [
            dict(d) for d in existing_docs if isinstance(d, dict) and d.get("id")
        ]
        if not any(str(d.get("id")) == "SYSTEM_HEARTBEAT" for d in docs_to_upsert):
            docs_to_upsert.append(
                {
                    "id": "SYSTEM_HEARTBEAT",
                    "truck_id": "SYSTEM_HEARTBEAT",
                    "partitionKey": "SYSTEM_HEARTBEAT",
                }
            )
        for base_doc in docs_to_upsert:
            base_doc["fabric_transfer_stopped"] = True
            base_doc["finops_auto_paused"] = not manual
            base_doc["finops_manual_stop"] = manual
            base_doc["fabric_only_paused"] = False if manual else was_fab_only
            if manual:
                base_doc["finops_choice_acknowledged"] = True
                base_doc["finops_saved_choice"] = "manual_stop"
            elif was_fab_only:
                base_doc["finops_choice_acknowledged"] = True
                base_doc["finops_saved_choice"] = "fabric_only_paused"
            base_doc["ai_enabled"] = False
            base_doc["auto_pause_minutes"] = FINOPS_AUTO_PAUSE_MINUTES
            base_doc["updated_at"] = now_iso
            base_doc["updated_at_epoch"] = now_ep
            container.upsert_item(base_doc)
    except (AzureError, OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
        logger.debug("Marquage Cosmos pause FinOps ignoré : %s", exc)


def _touch_governance_heartbeat_sync() -> None:
    """Rafraîchit l'horodatage d'activité opérateur (15 min) sans altérer les autres règles."""
    container = _get_cosmos_container_sync()
    if container is None:
        return

    now_ep = time.time()
    now_iso = datetime.now(UTC).isoformat()
    sql_q = "SELECT * FROM c WHERE c.id = 'SYSTEM_HEARTBEAT'"
    try:
        docs = list(container.query_items(query=sql_q, enable_cross_partition_query=True))
        hb = dict(docs[0]) if docs and isinstance(docs[0], dict) else {}
        hb.setdefault("id", "SYSTEM_HEARTBEAT")
        hb.setdefault("truck_id", "SYSTEM_HEARTBEAT")
        hb.setdefault("partitionKey", "SYSTEM_HEARTBEAT")
        hb["last_activity_epoch"] = now_ep
        hb["last_heartbeat_epoch"] = now_ep
        hb["last_operator_activity_epoch"] = now_ep
        hb["last_seen_epoch"] = now_ep
        hb["last_operator_activity_ts"] = now_iso
        hb["auto_pause_minutes"] = FINOPS_AUTO_PAUSE_MINUTES
        hb["updated_at"] = now_iso
        hb["updated_at_epoch"] = now_ep
        container.upsert_item(hb)
    except (AzureError, OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
        logger.debug("Rafraîchissement heartbeat Cosmos ignoré : %s", exc)


COOLDOWN_DOC_FIELDS = (
    "last_ai_call_epoch",
    "last_llm_call_epoch",
    "last_llm_call_ts",
    "last_arbitration_epoch",
    "last_eval_epoch",
    "cooldown_until_epoch",
    "cooldown_until",
    "ai_cooldown_until",
)


def _clear_vehicles_ai_cooldown_sync() -> dict[str, int]:
    """Purge le cooldown FinOps 15 min des véhicules actifs lors d'une relance manuelle."""
    container = _get_cosmos_container_sync()
    if container is None:
        return {"active_vehicles": 0, "pending_hitl": 0, "cooldowns_cleared": 0}

    sql_q = (
        "SELECT * FROM c WHERE NOT STARTSWITH(c.id, 'SYSTEM') "
        "AND NOT STARTSWITH(c.id, 'RBAC') "
        "AND NOT STARTSWITH(c.id, 'DOMAIN') "
        "AND NOT STARTSWITH(c.id, 'HIST-') "
        "AND NOT STARTSWITH(c.id, 'ROUTE-CACHE')"
    )
    active_count = 0
    pending_hitl = 0
    cleared = 0
    try:
        docs = list(container.query_items(query=sql_q, enable_cross_partition_query=True))
        for doc in docs:
            if not isinstance(doc, dict) or not doc.get("truck_id"):
                continue
            active_count += 1
            if doc.get("requires_human") or doc.get("requires_hitl"):
                pending_hitl += 1
            has_cd = any(k in doc and doc.get(k) for k in COOLDOWN_DOC_FIELDS)
            if has_cd:
                updated = dict(doc)
                for k in COOLDOWN_DOC_FIELDS:
                    updated.pop(k, None)
                container.upsert_item(updated)
                cleared += 1
    except (AzureError, OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
        logger.debug("Purge cooldown véhicules Cosmos ignorée : %s", exc)

    return {
        "active_vehicles": active_count,
        "pending_hitl": pending_hitl,
        "cooldowns_cleared": cleared,
    }


def _merge_governance_docs(
    hb_raw: dict[str, Any],
    gov_raw: dict[str, Any],
) -> dict[str, Any]:
    """Fusionne SYSTEM_HEARTBEAT et SYSTEM_GOVERNANCE en privilégiant le document le plus récent."""
    merged: dict[str, Any] = {}
    merged.update(gov_raw)
    merged.update(hb_raw)
    if "fabric_transfer_stopped" in hb_raw:
        merged["fabric_transfer_stopped"] = bool(hb_raw.get("fabric_transfer_stopped"))
    else:
        merged["fabric_transfer_stopped"] = bool(gov_raw.get("fabric_transfer_stopped"))
    if "finops_auto_paused" in hb_raw:
        merged["finops_auto_paused"] = bool(hb_raw.get("finops_auto_paused"))
    else:
        merged["finops_auto_paused"] = bool(gov_raw.get("finops_auto_paused"))
    if "fabric_only_paused" in hb_raw:
        merged["fabric_only_paused"] = bool(hb_raw.get("fabric_only_paused"))
    else:
        merged["fabric_only_paused"] = bool(gov_raw.get("fabric_only_paused"))
    merged["finops_choice_acknowledged"] = bool(
        hb_raw.get("finops_choice_acknowledged") or gov_raw.get("finops_choice_acknowledged")
    )
    merged["finops_saved_choice"] = str(
        hb_raw.get("finops_saved_choice") or gov_raw.get("finops_saved_choice") or ""
    ).strip()
    return merged


def load_workers_finops_state_sync() -> dict[str, Any]:
    """Lit l'état FinOps consolidé en priorisant SYSTEM_FINOPS_GLOBAL_CHOICE (mémorisé pour tous)."""
    container = _get_cosmos_container_sync()
    if container is not None:
        sql_query = (
            "SELECT * FROM c WHERE c.id IN (@docId, @choiceId, 'SYSTEM_HEARTBEAT', 'SYSTEM_GOVERNANCE')"
        )
        try:
            items = list(
                container.query_items(
                    query=sql_query,
                    parameters=[
                        {"name": "@docId", "value": FINOPS_WORKERS_DOC_ID},
                        {"name": "@choiceId", "value": FINOPS_GLOBAL_CHOICE_DOC_ID},
                    ],
                    enable_cross_partition_query=True,
                )
            )
            by_id = {str(it.get("id")): it for it in items if isinstance(it, dict)}
            w_doc = by_id.get(FINOPS_WORKERS_DOC_ID) or {}
            choice_doc = by_id.get(FINOPS_GLOBAL_CHOICE_DOC_ID) or {}
            hb_doc = _merge_governance_docs(
                by_id.get("SYSTEM_HEARTBEAT") or {},
                by_id.get("SYSTEM_GOVERNANCE") or {},
            )

            op_mode = str(
                hb_doc.get("operation_mode")
                or w_doc.get("operation_mode")
                or _in_memory_finops_state.get("operation_mode")
                or "DEMO"
            ).upper()
            cap_mode = str(
                hb_doc.get("fabric_capacity_mode")
                or os.getenv("FABRIC_CAPACITY_MODE")
                or "DEDICATED_TEST"
            ).upper()

            authoritative_choice = str(
                choice_doc.get("choice_mode")
                or hb_doc.get("finops_saved_choice")
                or w_doc.get("finops_saved_choice")
                or ""
            ).strip()
            is_global_fab_only = authoritative_choice == "fabric_only_paused"
            is_global_manual_stop = authoritative_choice == "manual_stop"

            grace_active = _is_in_wake_grace_window(w_doc)
            doc_grace_ep = float(w_doc.get("wake_grace_until_epoch") or 0.0)
            hb_auto_paused = bool(hb_doc.get("finops_auto_paused"))
            hb_manual_stop = (
                False
                if is_global_fab_only
                else (True if is_global_manual_stop else bool(hb_doc.get("finops_manual_stop")))
            )
            w_doc_stopped = bool(w_doc.get("workers_stopped"))
            saved_reason = str(w_doc.get("stop_reason") or "").strip()
            is_effective_fab_only = is_global_fab_only or (
                authoritative_choice not in ("manual_stop", "full_active")
                and not hb_manual_stop
                and saved_reason not in ("manual", "fabric_deprovision")
                and bool(hb_doc.get("fabric_only_paused") or w_doc.get("fabric_only_paused"))
            )
            hb_stopped = (
                False
                if is_effective_fab_only
                else (bool(hb_doc.get("fabric_transfer_stopped")) or hb_auto_paused or is_global_manual_stop)
            )

            needs_arm_stop_sync = False
            if grace_active:
                workers_stopped = False
                stop_reason = ""
            elif saved_reason == "fabric_deprovision":
                workers_stopped = True
                stop_reason = "fabric_deprovision"
            elif is_effective_fab_only:
                workers_stopped = False
                stop_reason = ""
            elif cap_mode != "CLIENT_SHARED" and hb_stopped:
                workers_stopped = True
                if not w_doc_stopped:
                    needs_arm_stop_sync = True
                if hb_auto_paused or (saved_reason in AUTO_PAUSE_REASONS and not hb_manual_stop):
                    stop_reason = "auto_pause_15m"
                else:
                    stop_reason = "manual"
            elif not hb_stopped and ("SYSTEM_HEARTBEAT" in by_id or "SYSTEM_GOVERNANCE" in by_id):
                workers_stopped = False
                stop_reason = ""
            else:
                workers_stopped = w_doc_stopped
                if not workers_stopped:
                    stop_reason = ""
                elif saved_reason in AUTO_PAUSE_REASONS:
                    stop_reason = "auto_pause_15m"
                else:
                    stop_reason = saved_reason

            hb_choice_ack = bool(
                choice_doc.get("choice_acknowledged")
                or hb_doc.get("finops_choice_acknowledged")
                or w_doc.get("finops_choice_acknowledged")
                or bool(authoritative_choice)
            )
            hb_fabric_only = bool(
                is_global_fab_only
                or (
                    not is_global_manual_stop
                    and not hb_manual_stop
                    and (hb_doc.get("fabric_only_paused") or w_doc.get("fabric_only_paused"))
                )
            )
            _in_memory_finops_state.update(
                {
                    "workers_stopped": workers_stopped,
                    "fabric_only_paused": bool(hb_fabric_only and stop_reason != "manual"),
                    "finops_choice_acknowledged": hb_choice_ack,
                    "finops_saved_choice": authoritative_choice,
                    "ai_paused_only": bool(choice_doc.get("ai_paused_only", False)),
                    "stop_reason": stop_reason,
                    "manual_stopped": bool(workers_stopped and stop_reason == "manual"),
                    "operation_mode": "PRODUCTION" if "PROD" in op_mode else "DEMO",
                    "capacity_mode": cap_mode,
                    "needs_arm_stop_sync": needs_arm_stop_sync,
                    "wake_grace_until_epoch": max(
                        doc_grace_ep,
                        float(_arm_runtime_cache.get("wake_grace_until_ts", 0.0) or 0.0),
                    ),
                }
            )
        except (AzureError, OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
            logger.debug("Lecture Cosmos SYSTEM_WORKERS_FINOPS ignorée : %s", exc)

    return dict(_in_memory_finops_state)


def save_workers_finops_state_sync(
    *,
    workers_stopped: bool,
    stop_reason: str = "",
    operation_mode: str | None = None,
    wake_grace_until_epoch: float | None = None,
    fabric_only_paused: bool | None = None,
) -> dict[str, Any]:
    """Persiste l'état d'arrêt/réveil des workers et la fenêtre de grâce dans Cosmos DB."""
    cur_mode = (
        ("PRODUCTION" if "PROD" in str(operation_mode).upper() else "DEMO")
        if operation_mode
        else str(_in_memory_finops_state.get("operation_mode") or "DEMO")
    )
    prev_saved_choice = str(_in_memory_finops_state.get("finops_saved_choice") or "").strip()
    clean_stop_reason = str(stop_reason if workers_stopped else "")
    if not workers_stopped:
        eff_fabric_only = (
            bool(fabric_only_paused)
            if fabric_only_paused is not None
            else bool(_in_memory_finops_state.get("fabric_only_paused"))
        )
        eff_saved_choice = "fabric_only_paused" if eff_fabric_only else "full_active"
        eff_choice_ack = True
    elif clean_stop_reason == "manual":
        eff_fabric_only = False
        eff_saved_choice = "manual_stop"
        eff_choice_ack = True
    else:
        eff_fabric_only = bool(_in_memory_finops_state.get("fabric_only_paused")) or (
            prev_saved_choice == "fabric_only_paused"
        )
        eff_saved_choice = (
            "fabric_only_paused"
            if eff_fabric_only
            else prev_saved_choice
        )
        eff_choice_ack = bool(
            _in_memory_finops_state.get("finops_choice_acknowledged") or eff_saved_choice
        )

    effective_grace = (
        0.0
        if workers_stopped
        else float(
            wake_grace_until_epoch
            if wake_grace_until_epoch is not None
            else (_in_memory_finops_state.get("wake_grace_until_epoch") or 0.0)
        )
    )
    _in_memory_finops_state.update(
        {
            "workers_stopped": bool(workers_stopped),
            "fabric_only_paused": eff_fabric_only,
            "finops_choice_acknowledged": eff_choice_ack,
            "finops_saved_choice": eff_saved_choice,
            "stop_reason": clean_stop_reason,
            "operation_mode": cur_mode,
            "needs_arm_stop_sync": False,
            "wake_grace_until_epoch": effective_grace,
            "updated_at": time.time(),
        }
    )

    container = _get_cosmos_container_sync()
    if container is not None:
        doc = {
            "id": FINOPS_WORKERS_DOC_ID,
            "truck_id": FINOPS_WORKERS_DOC_ID,
            "partitionKey": FINOPS_WORKERS_DOC_ID,
            "type": "system_finops_workers",
            "workers_stopped": bool(workers_stopped),
            "fabric_only_paused": eff_fabric_only,
            "finops_choice_acknowledged": eff_choice_ack,
            "finops_saved_choice": eff_saved_choice,
            "stop_reason": clean_stop_reason,
            "operation_mode": cur_mode,
            "wake_grace_until_epoch": effective_grace,
            "updated_at_epoch": time.time(),
        }
        try:
            container.upsert_item(doc)
        except (AzureError, OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
            logger.debug("Upsert Cosmos SYSTEM_WORKERS_FINOPS ignoré : %s", exc)

    return dict(_in_memory_finops_state)


def stop_workers_for_finops_sync(reason: str = "manual") -> dict[str, Any]:
    """Éteint worker-simulateur et worker-agent-ia (minReplicas=0 + /stop) et suspend Fabric F2."""
    raw_reason = str(reason).lower().strip()
    if "deprovision" in raw_reason:
        clean_reason = "fabric_deprovision"
    elif "auto" in raw_reason:
        clean_reason = "auto_pause_15m"
    else:
        clean_reason = "manual"

    if clean_reason in AUTO_PAUSE_REASONS and _is_in_wake_grace_window():
        return {
            "status": "wake_grace_protected",
            "arm_all_stopped": False,
            "arm_rbac_ok": True,
            "reason": clean_reason,
            "state": dict(_in_memory_finops_state),
        }

    _arm_runtime_cache["wake_grace_until_ts"] = 0.0
    _in_memory_finops_state["wake_grace_until_epoch"] = 0.0

    cur_state = load_workers_finops_state_sync()
    cur_cap_mode = str(cur_state.get("capacity_mode") or "DEDICATED_TEST").upper()

    if clean_reason in AUTO_PAUSE_REASONS:
        choice_doc = load_global_finops_choice_sync()
        saved_choice = str(
            choice_doc.get("choice_mode") or cur_state.get("finops_saved_choice") or ""
        ).strip()
        if saved_choice == "fabric_only_paused" or bool(cur_state.get("fabric_only_paused")):
            if cur_cap_mode != "CLIENT_SHARED":
                _set_fabric_capacity_arm_power_sync("suspend")
            _clear_governance_pause_flags_sync(
                None,
                keep_fabric_paused=True,
                persist_global_choice=False,
                touch_heartbeat=True,
            )
            return {
                "status": "fabric_only_workers_protected",
                "fabric_only_paused": True,
                "workers_autopause_disabled": True,
                "arm_all_stopped": False,
                "arm_rbac_ok": True,
                "reason": clean_reason,
                "state": dict(_in_memory_finops_state),
            }

    if clean_reason == "manual":
        _mark_governance_pause_flags_sync(manual=True)
    elif clean_reason in AUTO_PAUSE_REASONS:
        _mark_governance_pause_flags_sync(manual=False)

    if cur_cap_mode != "CLIENT_SHARED" and clean_reason in ("manual", *AUTO_PAUSE_REASONS):
        _set_fabric_capacity_arm_power_sync("suspend")

    _set_worker_min_replicas_sync(WORKER_SIMULATOR_NAME, 0)
    _set_worker_min_replicas_sync(WORKER_AGENT_NAME, 0)
    res_sim = _arm_containerapp_action_sync(WORKER_SIMULATOR_NAME, "stop")
    res_agt = _arm_containerapp_action_sync(WORKER_AGENT_NAME, "stop")
    both_ok = bool(res_sim.get("ok") and res_agt.get("ok"))
    if both_ok:
        st = save_workers_finops_state_sync(
            workers_stopped=True,
            stop_reason=clean_reason,
            wake_grace_until_epoch=0.0,
        )
        _arm_runtime_cache["last_arm_verify_ts"] = time.time()
    else:
        st = dict(_in_memory_finops_state)
        st["workers_stopped"] = True
        st["stop_reason"] = clean_reason
    return {
        "status": "stopped" if both_ok else "arm_error",
        "arm_all_stopped": both_ok,
        "arm_rbac_ok": both_ok,
        "reason": clean_reason,
        "simulator": res_sim,
        "agent_ia": res_agt,
        "results": [res_sim, res_agt],
        "state": st,
    }


_telemetry_ingest_timestamps: deque[float] = deque(maxlen=4000)

_TELEMETRY_FIELD_ALIASES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("domain_key", ("domain_key", "DomainKey", "sector", "Sector")),
    ("travel_mode", ("travel_mode", "TravelMode")),
    ("truck_id", ("truck_id", "vehicle_id", "TruckId", "VehicleId", "id")),
    ("delay_minutes", ("delay_minutes", "delay", "DelayMinutes", "Delay")),
    ("axis", ("axis", "current_axis", "CurrentAxis", "Axis", "corridor")),
    ("warehouse_id", ("warehouse_id", "WarehouseId", "destination", "Destination")),
    ("cargo_type", ("cargo_type", "cargo", "CargoType", "Cargo")),
    ("incident_reason", ("incident_reason", "incident", "IncidentReason", "Incident")),
    ("priority", ("priority", "Priority")),
    ("latitude", ("latitude", "lat", "Latitude", "Lat")),
    ("longitude", ("longitude", "lng", "lon", "Longitude", "Lng", "Lon")),
    ("driver_token", ("driver_token", "DriverToken")),
    ("license_plate", ("license_plate", "LicensePlate")),
    ("driver_voice_transcript", ("driver_voice_transcript", "DriverVoiceTranscript")),
    ("warehouse_text_note", ("warehouse_text_note", "WarehouseTextNote")),
)


def record_telemetry_frame_ingested_sync(count: int = 1) -> int:
    """Enregistre l'horodatage réel des trames ingérées et retourne le débit sur 60 s."""
    now = time.time()
    for _ in range(max(0, int(count))):
        _telemetry_ingest_timestamps.append(now)
    cutoff = now - 60.0
    while _telemetry_ingest_timestamps and _telemetry_ingest_timestamps[0] < cutoff:
        _telemetry_ingest_timestamps.popleft()
    return len(_telemetry_ingest_timestamps)


def get_ingested_frames_last_60s_sync() -> int:
    """Retourne le nombre exact de trames reçues sur les 60 dernières secondes."""
    return record_telemetry_frame_ingested_sync(0)


def normalize_telemetry_payload(raw: dict[str, Any]) -> dict[str, Any]:
    """Unifie les schémas Eventstream/Event Hubs (PascalCase) et API HTTPS (snake_case) pour les 13 métiers."""
    if not isinstance(raw, dict):
        return {}
    out = dict(raw)
    for canonical_key, candidates in _TELEMETRY_FIELD_ALIASES:
        if out.get(canonical_key) not in (None, ""):
            continue
        for alias in candidates:
            val = raw.get(alias)
            if val not in (None, ""):
                out[canonical_key] = val
                break

    tid = str(out.get("truck_id") or out.get("vehicle_id") or "").strip()
    if tid:
        out["truck_id"] = tid
        out.setdefault("vehicle_id", tid)
    if out.get("cargo_type") and not out.get("cargo"):
        out["cargo"] = out["cargo_type"]
    if "delay_minutes" in out:
        try:
            out["delay_minutes"] = max(0, int(float(out["delay_minutes"])))
            out.setdefault("delay", out["delay_minutes"])
        except (ValueError, TypeError):
            out["delay_minutes"] = 0
    if "priority" in out:
        try:
            out["priority"] = min(3, max(1, int(float(out["priority"]))))
        except (ValueError, TypeError):
            out["priority"] = 1
    return out


def wait_for_fabric_capacity_active_sync(timeout_sec: float = 65.0) -> dict[str, Any]:
    """Attend que la capacité Microsoft Fabric F2 atteigne réellement l'état ARM 'Active'."""
    deadline = time.time() + max(5.0, float(timeout_sec))
    last_info: dict[str, Any] = {}
    while time.time() < deadline:
        last_info = _get_fabric_capacity_arm_info_sync(force=True)
        if not last_info.get("ok"):
            return last_info
        st_low = str(last_info.get("state") or "").strip().lower()
        if st_low == "active":
            return {"ok": True, "ready": True, **last_info}
        if st_low in ("paused", "suspended"):
            _set_fabric_capacity_arm_power_sync("resume")
        time.sleep(3.0)
    return {"ok": True, "ready": False, **last_info}


def wake_workers_for_finops_sync(
    explicit_mode: str | None = None,
    *,
    reset_cooldowns: bool = False,
    keep_fabric_paused: bool | None = None,
    ensure_capacity_active: bool = False,
) -> dict[str, Any]:
    """Réveille le pipeline en respectant le mode actif (Socle Éco / IA sans Fabric / Full Fabric)."""
    cur = load_workers_finops_state_sync()
    choice_doc = load_global_finops_choice_sync()
    saved_choice = str(
        choice_doc.get("choice_mode") or cur.get("finops_saved_choice") or ""
    ).strip()

    fab_enabled = os.getenv("FABRIC_ENABLED", "true").strip().lower() != "false"
    eh_ns = os.getenv("EVENTHUB_NAMESPACE", "").strip()
    if cur.get("stop_reason") == "fabric_deprovision" or (not fab_enabled and not eh_ns):
        _touch_governance_heartbeat_sync()
        cd_stats = (
            _clear_vehicles_ai_cooldown_sync()
            if reset_cooldowns
            else {"active_vehicles": 0, "pending_hitl": 0, "cooldowns_cleared": 0}
        )
        return {
            "status": "awake_serverless_eco",
            "pipeline_mode": "ECO_SERVERLESS",
            "arm_all_stopped": True,
            "arm_rbac_ok": True,
            "cooldown_stats": cd_stats,
            "operation_mode": str(cur.get("operation_mode") or "DEMO"),
            "state": cur,
        }

    eff_keep_fabric_paused = (
        bool(keep_fabric_paused)
        if keep_fabric_paused is not None
        else (saved_choice == "fabric_only_paused" or bool(cur.get("fabric_only_paused")))
    )

    grace_until = time.time() + WAKE_GRACE_PERIOD_SECONDS
    _arm_runtime_cache["wake_grace_until_ts"] = grace_until
    _in_memory_finops_state["wake_grace_until_epoch"] = grace_until

    target_mode = (
        ("PRODUCTION" if "PROD" in str(explicit_mode).upper() else "DEMO")
        if explicit_mode
        else str(cur.get("operation_mode") or "DEMO")
    )

    cap_res: dict[str, Any] = {}
    if not eff_keep_fabric_paused and ensure_capacity_active:
        cap_res = _set_fabric_capacity_arm_power_sync("resume")
        wait_res = wait_for_fabric_capacity_active_sync(timeout_sec=60.0)
        if wait_res.get("state"):
            cap_res["capacity_state"] = wait_res["state"]

    _clear_governance_pause_flags_sync(
        target_mode,
        keep_fabric_paused=eff_keep_fabric_paused,
    )
    st = save_workers_finops_state_sync(
        workers_stopped=False,
        stop_reason="",
        operation_mode=target_mode,
        wake_grace_until_epoch=grace_until,
        fabric_only_paused=eff_keep_fabric_paused,
    )

    res_agt = _wake_single_worker_guaranteed_sync(WORKER_AGENT_NAME)
    if target_mode == "PRODUCTION":
        _set_worker_min_replicas_sync(WORKER_SIMULATOR_NAME, 0)
        res_sim = _arm_containerapp_action_sync(WORKER_SIMULATOR_NAME, "stop")
    else:
        res_sim = _wake_single_worker_guaranteed_sync(WORKER_SIMULATOR_NAME)

    cd_stats = (
        _clear_vehicles_ai_cooldown_sync()
        if reset_cooldowns
        else {"active_vehicles": 0, "pending_hitl": 0, "cooldowns_cleared": 0}
    )
    repaired = bool(res_agt.get("scale_repaired") or res_sim.get("scale_repaired"))

    return {
        "status": "awake",
        "pipeline_mode": "AI_WITHOUT_FABRIC" if eff_keep_fabric_paused else "FULL_FABRIC",
        "fabric_only_paused": eff_keep_fabric_paused,
        "fabric_capacity": cap_res,
        "arm_all_stopped": False,
        "arm_rbac_ok": bool(res_agt.get("ok") and res_sim.get("ok")),
        "min_replicas_repaired": repaired,
        "cooldown_stats": cd_stats,
        "wake_grace_seconds": int(WAKE_GRACE_PERIOD_SECONDS),
        "operation_mode": target_mode,
        "simulator": res_sim,
        "agent_ia": res_agt,
        "results": [res_agt, res_sim],
        "state": st,
    }


def sync_workers_for_operation_mode_sync(mode: str) -> dict[str, Any]:
    """Aligne les workers lors d'une bascule DEMO <-> PRODUCTION en préservant le choix Fabric seul."""
    target_mode = "PRODUCTION" if "PROD" in str(mode).upper() else "DEMO"
    keep_fab = (
        str(load_global_finops_choice_sync().get("choice_mode") or "").strip()
        == "fabric_only_paused"
    )
    return wake_workers_for_finops_sync(
        explicit_mode=target_mode,
        reset_cooldowns=True,
        keep_fabric_paused=keep_fab,
    )


def get_workers_live_status_sync() -> dict[str, Any]:
    """Retourne l'état ARM en direct des deux workers sans bascule parasite fabric_only_paused."""
    fin_state = load_workers_finops_state_sync()
    saved_choice = str(fin_state.get("finops_saved_choice") or "").strip()
    sim_st = _arm_containerapp_action_sync(WORKER_SIMULATOR_NAME, "status")
    agt_st = _arm_containerapp_action_sync(WORKER_AGENT_NAME, "status")

    is_deprov = fin_state.get("stop_reason") == "fabric_deprovision"
    if (
        not _is_in_wake_grace_window(fin_state)
        and fin_state.get("workers_stopped")
        and (is_deprov or fin_state.get("capacity_mode") != "CLIENT_SHARED")
        and (
            (sim_st.get("ok") and not _is_worker_arm_stopped(sim_st))
            or (agt_st.get("ok") and not _is_worker_arm_stopped(agt_st))
        )
    ):
        stop_res = stop_workers_for_finops_sync(
            reason=str(fin_state.get("stop_reason") or "auto_pause_15m")
        )
        sim_st = stop_res.get("simulator", sim_st)
        agt_st = stop_res.get("agent_ia", agt_st)
    elif not fin_state.get("workers_stopped") and not is_deprov:
        op_mode = str(fin_state.get("operation_mode") or "DEMO").upper()
        if _is_worker_arm_stopped(agt_st) or _is_worker_starved_zero_replicas(agt_st):
            agt_st = _wake_single_worker_guaranteed_sync(WORKER_AGENT_NAME)
        if op_mode != "PRODUCTION" and (
            _is_worker_arm_stopped(sim_st) or _is_worker_starved_zero_replicas(sim_st)
        ):
            sim_st = _wake_single_worker_guaranteed_sync(WORKER_SIMULATOR_NAME)

    cap_info = _get_fabric_capacity_arm_info_sync(force=False)
    cap_st_str = str(cap_info.get("state") or "")
    cap_is_paused = bool(
        cap_info.get("ok")
        and cap_st_str.strip().lower() in ("paused", "suspended", "pausing", "suspending")
    )
    fabric_only_paused = bool(
        not fin_state.get("workers_stopped")
        and saved_choice != "full_active"
        and (fin_state.get("fabric_only_paused") or cap_is_paused)
    )
    arm_rbac_ok = bool(sim_st.get("ok") and agt_st.get("ok"))
    arm_all_stopped = bool(_is_worker_arm_stopped(sim_st) and _is_worker_arm_stopped(agt_st))
    return {
        "workers_stopped": fin_state.get("workers_stopped", False),
        "fabric_only_paused": fabric_only_paused,
        "capacity_state": cap_st_str,
        "capacity_sku": str(cap_info.get("sku") or "F2"),
        "arm_all_stopped": arm_all_stopped,
        "arm_rbac_ok": arm_rbac_ok,
        "stop_reason": fin_state.get("stop_reason", ""),
        "operation_mode": fin_state.get("operation_mode", "DEMO"),
        "wake_grace_active": _is_in_wake_grace_window(fin_state),
        "simulator": sim_st,
        "agent_ia": agt_st,
    }


def reconcile_workers_with_finops_state_sync(*, force_arm_check: bool = False) -> dict[str, Any]:
    """Aligne l'état ARM réel des workers sur SYSTEM_HEARTBEAT (hors fenêtre de grâce réveil)."""
    if _is_in_wake_grace_window():
        return {"action": "wake_grace_active_keep_running"}

    now = time.time()
    st = load_workers_finops_state_sync()
    if _is_in_wake_grace_window(st):
        return {"action": "wake_grace_active_keep_running"}

    cap_mode = str(st.get("capacity_mode") or "DEDICATED_TEST").upper()
    is_deprov = st.get("stop_reason") == "fabric_deprovision"

    if cap_mode == "CLIENT_SHARED" and not is_deprov:
        if st.get("operation_mode") == "PRODUCTION" and force_arm_check:
            sim_res = _arm_containerapp_action_sync(WORKER_SIMULATOR_NAME, "stop")
            return {"action": "production_simulator_stopped", "simulator": sim_res}
        return {"action": "skipped_client_shared"}

    if st.get("workers_stopped"):
        should_verify_arm = (
            force_arm_check
            or bool(st.get("needs_arm_stop_sync"))
            or (now - float(_arm_runtime_cache.get("last_arm_verify_ts", 0.0)) >= 45.0)
        )
        if not should_verify_arm:
            return {"action": "already_verified_stopped"}

        _arm_runtime_cache["last_arm_verify_ts"] = now
        sim_st = _arm_containerapp_action_sync(WORKER_SIMULATOR_NAME, "status")
        agt_st = _arm_containerapp_action_sync(WORKER_AGENT_NAME, "status")
        cap_ok_paused = True
        if cap_mode != "CLIENT_SHARED" and not is_deprov:
            cap_info = _get_fabric_capacity_arm_info_sync(force=force_arm_check)
            if cap_info.get("ok"):
                cap_st_low = str(cap_info.get("state") or "").strip().lower()
                if cap_st_low not in ("paused", "suspended", "pausing", "suspending"):
                    cap_ok_paused = False

        if _is_worker_arm_stopped(sim_st) and _is_worker_arm_stopped(agt_st) and cap_ok_paused:
            if st.get("needs_arm_stop_sync"):
                save_workers_finops_state_sync(
                    workers_stopped=True,
                    stop_reason=str(st.get("stop_reason") or "auto_pause_15m"),
                )
            return {"action": "confirmed_arm_stopped", "arm_all_stopped": True}

        return stop_workers_for_finops_sync(
            reason=str(st.get("stop_reason") or "auto_pause_15m")
        )

    if st.get("fabric_only_paused"):
        _clear_governance_pause_flags_sync(
            None,
            keep_fabric_paused=True,
            persist_global_choice=False,
            touch_heartbeat=False,
        )
        if now - float(_arm_runtime_cache.get("last_arm_verify_ts", 0.0)) >= 45.0:
            _arm_runtime_cache["last_arm_verify_ts"] = now
            op_mode = str(st.get("operation_mode") or "DEMO").upper()
            agt_st = _arm_containerapp_action_sync(WORKER_AGENT_NAME, "status")
            if _is_worker_arm_stopped(agt_st) or _is_worker_starved_zero_replicas(agt_st):
                _wake_single_worker_guaranteed_sync(WORKER_AGENT_NAME)
            if op_mode != "PRODUCTION":
                sim_st = _arm_containerapp_action_sync(WORKER_SIMULATOR_NAME, "status")
                if _is_worker_arm_stopped(sim_st) or _is_worker_starved_zero_replicas(sim_st):
                    _wake_single_worker_guaranteed_sync(WORKER_SIMULATOR_NAME)
        return {"action": "active_fabric_only_keep_running"}

    return {"action": "active_keep_running"}


def _get_fabric_capacity_arm_info_sync(*, force: bool = False) -> dict[str, Any]:
    """Lit l'état ARM réel de la capacité Microsoft Fabric (Active / Paused / Resuming)."""
    now = time.time()
    if (
        not force
        and _fabric_cap_cache.get("id")
        and now - float(_fabric_cap_cache.get("last_check_ts") or 0.0) < 12.0
    ):
        return {
            "ok": True,
            "id": str(_fabric_cap_cache["id"]),
            "name": str(_fabric_cap_cache.get("name") or ""),
            "sku": str(_fabric_cap_cache.get("sku") or "F2"),
            "state": str(_fabric_cap_cache.get("state") or "Active"),
        }

    token = _acquire_arm_bearer_token_sync()
    if not token:
        return {"ok": False, "detail": "arm_token_unavailable"}

    sub_id, rg_name = _resolve_subscription_and_rg_sync(token)
    if not sub_id:
        return {"ok": False, "detail": "subscription_id_missing"}

    pref_name = os.getenv("FABRIC_CAPACITY_NAME", "").strip()
    list_url = _validate_http_url(
        f"{ARM_BASE_URL}/subscriptions/{sub_id}/providers/Microsoft.Fabric"
        "/capacities?api-version=2023-11-01"
    )
    req = urllib.request.Request(
        list_url,
        headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
            items = payload.get("value") or []
    except (OSError, ValueError, KeyError, TypeError, urllib.error.URLError) as exc:
        return {"ok": False, "detail": str(exc)}

    target_cap: dict[str, Any] | None = None
    for item in items:
        if not isinstance(item, dict):
            continue
        c_name = str(item.get("name") or "").strip()
        c_id = str(item.get("id") or "").strip()
        if pref_name and c_name.lower() == pref_name.lower():
            target_cap = item
            break
        if target_cap is None and rg_name.lower() in c_id.lower():
            target_cap = item

    if target_cap is None:
        return {"ok": False, "detail": "fabric_capacity_not_found"}

    cap_id = str(target_cap.get("id") or "").strip()
    cap_name = str(target_cap.get("name") or "").strip()
    props = target_cap.get("properties") or {}
    sku_obj = target_cap.get("sku") or {}
    cur_state = str(props.get("state") or "Active").strip()
    sku_name = str(sku_obj.get("name") or "F2").strip()

    _fabric_cap_cache.update(
        {
            "id": cap_id,
            "name": cap_name,
            "sku": sku_name,
            "state": cur_state,
            "last_check_ts": now,
        }
    )
    return {
        "ok": True,
        "id": cap_id,
        "name": cap_name,
        "sku": sku_name,
        "state": cur_state,
    }


def _set_fabric_capacity_arm_power_sync(action: str) -> dict[str, Any]:
    """Exécute POST .../resume ou .../suspend sur la capacité Microsoft Fabric F2 via ARM."""
    clean_act = action.strip().lower()
    if clean_act not in ("resume", "suspend"):
        return {"ok": False, "detail": f"unsupported_action:{clean_act}"}

    info = _get_fabric_capacity_arm_info_sync(force=True)
    if not info.get("ok") or not info.get("id"):
        return info

    cur_st = str(info.get("state") or "").strip().lower()
    paused_states = ("paused", "suspended", "pausing", "suspending")
    if clean_act == "resume" and cur_st not in paused_states:
        return {
            "ok": True,
            "changed": False,
            "capacity_name": info.get("name"),
            "capacity_state": info.get("state") or "Active",
        }
    if clean_act == "suspend" and cur_st in paused_states:
        return {
            "ok": True,
            "changed": False,
            "capacity_name": info.get("name"),
            "capacity_state": info.get("state") or "Paused",
        }

    token = _acquire_arm_bearer_token_sync()
    if not token:
        return {"ok": False, "detail": "arm_token_unavailable"}

    act_url = _validate_http_url(
        f"{ARM_BASE_URL}{info['id']}/{clean_act}?api-version=2023-11-01"
    )
    req = urllib.request.Request(
        act_url,
        data=b"",
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        },
        method="POST",
    )
    target_lbl = "Resuming" if clean_act == "resume" else "Paused"
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            _fabric_cap_cache["state"] = target_lbl
            _fabric_cap_cache["last_check_ts"] = time.time()
            return {
                "ok": resp.status in (200, 202, 204),
                "changed": True,
                "capacity_name": info.get("name"),
                "capacity_state": target_lbl,
            }
    except urllib.error.HTTPError as http_err:
        if http_err.code in (200, 202, 204, 409):
            _fabric_cap_cache["last_check_ts"] = 0.0
            return {
                "ok": True,
                "changed": True,
                "capacity_name": info.get("name"),
                "capacity_state": "Active" if clean_act == "resume" else "Paused",
            }
        return {"ok": False, "detail": f"HTTP {http_err.code}"}
    except (OSError, ValueError, urllib.error.URLError) as exc:
        return {"ok": False, "detail": str(exc)}


def get_fabric_only_status_sync(*, active_boot: bool = False) -> dict[str, Any]:
    """Retourne pour TOUS les utilisateurs le choix global mémorisé (IA seule / Actif / Stoppé)."""
    choice_doc = load_global_finops_choice_sync()
    fin_state = load_workers_finops_state_sync()
    saved_choice = str(
        choice_doc.get("choice_mode") or fin_state.get("finops_saved_choice") or ""
    ).strip()
    choice_ack = bool(
        choice_doc.get("choice_acknowledged")
        or fin_state.get("finops_choice_acknowledged")
        or bool(saved_choice)
    )
    ai_paused_only = bool(choice_doc.get("ai_paused_only", False))

    cap_info = _get_fabric_capacity_arm_info_sync(force=False)
    cap_ok = bool(cap_info.get("ok"))
    cap_st = str(
        cap_info.get("state")
        or (
            "Paused"
            if (saved_choice == "fabric_only_paused" or fin_state.get("fabric_only_paused"))
            else "Active"
        )
    ).strip()
    cap_is_paused = cap_st.lower() in ("paused", "suspended", "pausing", "suspending")

    woke_workers_on_boot = False
    if saved_choice == "fabric_only_paused":
        was_workers_stopped = bool(fin_state.get("workers_stopped"))
        prev_reason = str(fin_state.get("stop_reason") or "").strip()
        op_mode_boot = str(fin_state.get("operation_mode") or "DEMO").upper()
        arm_asleep_boot = False
        if active_boot and not was_workers_stopped:
            agt_boot_st = _arm_containerapp_action_sync(WORKER_AGENT_NAME, "status")
            arm_asleep_boot = _is_worker_arm_stopped(agt_boot_st) or _is_worker_starved_zero_replicas(
                agt_boot_st
            )
            if not arm_asleep_boot and op_mode_boot != "PRODUCTION":
                sim_boot_st = _arm_containerapp_action_sync(WORKER_SIMULATOR_NAME, "status")
                arm_asleep_boot = _is_worker_arm_stopped(
                    sim_boot_st
                ) or _is_worker_starved_zero_replicas(sim_boot_st)

        if (was_workers_stopped and prev_reason != "fabric_deprovision") or (active_boot and arm_asleep_boot):
            wake_workers_for_finops_sync(
                None,
                reset_cooldowns=active_boot,
                keep_fabric_paused=True,
            )
            woke_workers_on_boot = True
        else:
            _clear_governance_pause_flags_sync(
                None,
                keep_fabric_paused=True,
                persist_global_choice=False,
                touch_heartbeat=active_boot,
            )
        workers_stopped = False
        fabric_only_paused = True
        stop_reason = ""
        manual_stop = False
        auto_paused = False
    elif saved_choice == "manual_stop":
        workers_stopped = True
        fabric_only_paused = False
        stop_reason = "manual"
        manual_stop = True
        auto_paused = False
    else:
        workers_stopped = bool(fin_state.get("workers_stopped"))
        stop_reason = str(fin_state.get("stop_reason") or "") if workers_stopped else ""
        manual_stop = bool(workers_stopped and stop_reason == "manual")
        auto_paused = bool(workers_stopped and stop_reason in AUTO_PAUSE_REASONS)
        fabric_only_paused = bool(
            not workers_stopped
            and saved_choice != "full_active"
            and (fin_state.get("fabric_only_paused") or (cap_ok and cap_is_paused))
        )

    return {
        "finops_saved_choice": saved_choice,
        "finops_choice_acknowledged": choice_ack,
        "fabric_only_paused": fabric_only_paused,
        "workers_autopause_disabled": bool(fabric_only_paused),
        "fabric_transfer_stopped": bool(workers_stopped),
        "finops_manual_stop": manual_stop,
        "finops_auto_paused": auto_paused,
        "ai_enabled": bool(not workers_stopped and not ai_paused_only),
        "ai_paused_only": ai_paused_only,
        "workers_stopped": workers_stopped,
        "woke_workers_on_boot": woke_workers_on_boot,
        "stop_reason": stop_reason,
        "capacity_exists": cap_ok,
        "capacity_name": str(cap_info.get("name") or ""),
        "capacity_sku": str(cap_info.get("sku") or "F2"),
        "capacity_state": (
            "Paused"
            if (fabric_only_paused and not cap_is_paused and not cap_ok)
            else cap_st
        ),
        "capacity_mode": str(fin_state.get("capacity_mode") or "DEDICATED_TEST"),
        "operation_mode": str(fin_state.get("operation_mode") or "DEMO"),
    }


def set_fabric_only_power_sync(*, enabled: bool) -> dict[str, Any]:
    """Arrête ou reprend UNIQUEMENT la capacité Microsoft Fabric F2 sans couper les Workers ni l'IA."""
    container = _get_cosmos_container_sync()
    hb_doc: dict[str, Any] = {}
    if container is not None:
        sql_q = "SELECT * FROM c WHERE c.id IN ('SYSTEM_HEARTBEAT', 'SYSTEM_GOVERNANCE')"
        try:
            docs = list(container.query_items(query=sql_q, enable_cross_partition_query=True))
            by_id = {str(d.get("id")): d for d in docs if isinstance(d, dict)}
            hb_doc = _merge_governance_docs(
                by_id.get("SYSTEM_HEARTBEAT") or {},
                by_id.get("SYSTEM_GOVERNANCE") or {},
            )
        except (AzureError, OSError, ValueError, TypeError) as exc:
            logger.debug("Lecture Cosmos set_fabric_only_power ignorée : %s", exc)

    cap_mode = str(
        hb_doc.get("fabric_capacity_mode")
        or os.getenv("FABRIC_CAPACITY_MODE")
        or "DEDICATED_TEST"
    ).upper()
    other_ws = hb_doc.get("fabric_other_workspaces")
    has_other_ws = isinstance(other_ws, list) and len(other_ws) > 0

    if not enabled and (cap_mode == "CLIENT_SHARED" or has_other_ws):
        raise HTTPException(
            status_code=409,
            detail=(
                "Mode Capacité Client / Protégée actif : sélectionnez d'abord "
                "'Capacité : Test / Dédiée' pour suspendre uniquement Microsoft Fabric."
            ),
        )

    if not enabled:
        cap_res = _set_fabric_capacity_arm_power_sync("suspend")
        wake_res = wake_workers_for_finops_sync(
            None,
            reset_cooldowns=True,
            keep_fabric_paused=True,
        )
        cap_st = str(cap_res.get("capacity_state") or "Paused")
        sku_lbl = str(_fabric_cap_cache.get("sku") or "F2")
        return {
            "status": "fabric_only_paused",
            "fabric_only_paused": True,
            "workers_autopause_disabled": True,
            "workers_stopped": False,
            "capacity_state": cap_st,
            "capacity_sku": sku_lbl,
            "fabric_capacity": cap_res,
            "workers": wake_res,
            "message": (
                f"Capacité Microsoft Fabric {sku_lbl} suspendue seule (0,00 €/h) — "
                "Simulateur, Event Hubs, Cosmos DB et les 4 Agents IA restent actifs en continu (sans Auto-Pause 15 min)."
            ),
        }

    cap_res = _set_fabric_capacity_arm_power_sync("resume")
    wake_res = wake_workers_for_finops_sync(
        None,
        reset_cooldowns=True,
        keep_fabric_paused=False,
    )
    cap_st = str(cap_res.get("capacity_state") or "Resuming")
    sku_lbl = str(_fabric_cap_cache.get("sku") or "F2")
    return {
        "status": "fabric_resumed",
        "fabric_only_paused": False,
        "workers_stopped": False,
        "capacity_state": cap_st,
        "capacity_sku": sku_lbl,
        "fabric_capacity": cap_res,
        "workers": wake_res,
        "message": (
            f"Capacité Microsoft Fabric {sku_lbl} réactivée ({cap_st}) — "
            "reprise du flux Eventstream & Eventhouse KQL."
        ),
    }


SAFETY_LOCK_RESOLVED_STATUSES = frozenset(
    {
        "RESOLVED",
        "RESOLVED_BY_HUMAN",
        "HUMAN_APPROVED",
        "HUMAN_POSTPONED",
        "SUPERSEDED",
    }
)
SAFETY_LOCK_P3_MAX_AGE_SECONDS = float(
    os.getenv("FINOPS_SAFETY_LOCK_P3_MAX_AGE_SECONDS", "7200")
)


def _parse_doc_epoch_safe(raw_ts: Any) -> float:
    if not raw_ts:
        return 0.0
    if isinstance(raw_ts, (int, float)):
        val = float(raw_ts)
        return val / 1000.0 if val > 1e12 else val
    try:
        dt = datetime.fromisoformat(str(raw_ts).strip())
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        return dt.timestamp()
    except (TypeError, ValueError):
        return 0.0


def evaluate_finops_safety_lock_sync(
    container: Any | None = None,
    hb_doc: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Vérifie si une crise active (PENDING_HITL / P3 < 2h) ou un override bloque la mise en veille."""
    now = time.time()
    cosmos_c = container if container is not None else _get_cosmos_container_sync()
    hb = dict(hb_doc or {})

    if not hb and cosmos_c is not None:
        try:
            docs = list(
                cosmos_c.query_items(
                    query="SELECT * FROM c WHERE c.id IN ('SYSTEM_HEARTBEAT', 'SYSTEM_GOVERNANCE')",
                    enable_cross_partition_query=True,
                )
            )
            by_id = {str(d.get("id")): d for d in docs if isinstance(d, dict)}
            hb = _merge_governance_docs(
                by_id.get("SYSTEM_HEARTBEAT") or {},
                by_id.get("SYSTEM_GOVERNANCE") or {},
            )
        except (AzureError, OSError, ValueError, TypeError):
            hb = {}

    override_until = float(hb.get("finops_override_until_epoch") or 0.0)
    if override_until > now:
        rem_min = max(1, round((override_until - now) / 60.0))
        return {
            "locked": True,
            "reason": "operator_override_active",
            "count": 1,
            "vehicles": ["OVERRIDE"],
            "detail": f"Dérogation FinOps active ({rem_min} min restantes)",
        }

    op_mode = str(
        hb.get("operation_mode")
        or _in_memory_finops_state.get("operation_mode")
        or "DEMO"
    ).upper()
    enforce_in_demo = (
        os.getenv("FINOPS_SAFETY_LOCK_IN_DEMO", "false").strip().lower() == "true"
        or bool(hb.get("safety_lock_always_on", False))
    )
    if op_mode != "PRODUCTION" and not enforce_in_demo:
        return {"locked": False, "reason": "demo_mode_exempt", "count": 0, "vehicles": []}

    if cosmos_c is None:
        return {"locked": False, "reason": "cosmos_unavailable", "count": 0, "vehicles": []}

    try:
        del_ids: set[str] = set()
        try:
            del_doc = cosmos_c.read_item(
                item="SYSTEM_DELETED_VEHICLES",
                partition_key="SYSTEM_DELETED_VEHICLES",
            )
            if isinstance(del_doc, dict):
                del_ids = {
                    str(x).upper().strip()
                    for x in (del_doc.get("deleted_ids") or [])
                    if str(x or "").strip()
                }
        except (AzureError, OSError, ValueError, TypeError, KeyError):
            del_ids = set()

        candidates = list(
            cosmos_c.query_items(
                query=(
                    "SELECT c.id, c.truck_id, c.status, c.priority, c.delay_minutes, "
                    "c.incident_reason, c.requires_human, c.requires_hitl, c.hitl_resolved, "
                    "c.last_signal_at, c.timestamp, c.hitl_opened_at, c.type "
                    "FROM c "
                    "WHERE ("
                    "  ((c.requires_human = true OR c.requires_hitl = true) "
                    "   AND (NOT IS_DEFINED(c.hitl_resolved) OR c.hitl_resolved = false)) "
                    "  OR (c.priority >= 3 AND (c.delay_minutes > 0 "
                    "      OR (IS_DEFINED(c.incident_reason) AND c.incident_reason != '' "
                    "          AND c.incident_reason != 'RAS' AND c.incident_reason != 'NOMINAL')))"
                    ") "
                    "AND NOT STARTSWITH(c.id, 'SYSTEM') "
                    "AND NOT STARTSWITH(c.id, 'RBAC') "
                    "AND NOT STARTSWITH(c.id, 'rbac_') "
                    "AND NOT STARTSWITH(c.id, 'HIST-') "
                    "AND NOT STARTSWITH(c.id, 'ROUTE-CACHE') "
                    "AND NOT STARTSWITH(c.id, 'amqp_') "
                    "AND c.id != 'DOMAIN_PROFILE' "
                    "AND c.id != 'FINOPS_GLOBAL_CHOICE'"
                ),
                enable_cross_partition_query=True,
            )
        )
    except (AzureError, OSError, ValueError, TypeError) as exc:
        return {"locked": False, "reason": f"query_error:{exc}", "count": 0, "vehicles": []}

    excluded_types = {
        "HISTORY_HITL",
        "HISTORY_USAGE",
        "ROUTE_CACHE",
        "rbac_assignment",
        "amqp_checkpoint",
        "system_config",
    }
    locked_vehicles: list[str] = []
    for row in candidates:
        if not isinstance(row, dict):
            continue
        if str(row.get("type") or "") in excluded_types:
            continue
        tid = str(row.get("truck_id") or row.get("id") or "").upper().strip()
        if not tid or tid in del_ids or tid in locked_vehicles:
            continue
        st_up = str(row.get("status") or "").upper().strip()
        if st_up in SAFETY_LOCK_RESOLVED_STATUSES or st_up == "MAINTENANCE":
            continue

        is_open_hitl = bool(
            (row.get("requires_human") or row.get("requires_hitl"))
            and not bool(row.get("hitl_resolved", False))
        )
        doc_ep = (
            _parse_doc_epoch_safe(row.get("last_signal_at"))
            or _parse_doc_epoch_safe(row.get("hitl_opened_at"))
            or _parse_doc_epoch_safe(row.get("timestamp"))
        )
        if is_open_hitl:
            if doc_ep <= 0.0 or (now - doc_ep) <= 86400.0:
                locked_vehicles.append(tid)
        elif doc_ep > 0.0 and (now - doc_ep) <= SAFETY_LOCK_P3_MAX_AGE_SECONDS:
            locked_vehicles.append(tid)

    if locked_vehicles:
        preview = ", ".join(locked_vehicles[:4])
        return {
            "locked": True,
            "reason": "active_critical_or_hitl",
            "count": len(locked_vehicles),
            "vehicles": locked_vehicles[:10],
            "detail": f"{len(locked_vehicles)} mission(s) P3 / HITL en cours ({preview})",
        }

    return {"locked": False, "reason": "clear", "count": 0, "vehicles": []}


def trigger_wake_on_critical_sync(
    vehicles: list[str],
    reason: str,
) -> dict[str, Any]:
    """Bris de veille FinOps PRO : réveille worker-agent-ia seul (Fabric F2 maintenu en pause)."""
    now = time.time()
    now_iso = datetime.now(UTC).isoformat()
    grace_until = now + WAKE_GRACE_PERIOD_SECONDS
    _arm_runtime_cache["wake_grace_until_ts"] = grace_until
    _in_memory_finops_state["wake_grace_until_epoch"] = grace_until

    cur = load_workers_finops_state_sync()
    op_mode = str(cur.get("operation_mode") or "PRODUCTION").upper()
    choice_doc = load_global_finops_choice_sync()
    saved_choice = str(choice_doc.get("choice_mode") or "").strip()

    cap_info = _get_fabric_capacity_arm_info_sync(force=False)
    cap_state_low = str(cap_info.get("state") or "Paused").strip().lower()
    keep_fab_paused = saved_choice == "fabric_only_paused" or cap_state_low in (
        "paused",
        "pausing",
        "suspended",
        "suspending",
        "",
    )

    _clear_governance_pause_flags_sync(
        op_mode,
        keep_fabric_paused=keep_fab_paused,
        persist_global_choice=False,
        touch_heartbeat=True,
    )

    container = _get_cosmos_container_sync()
    if container is not None:
        for doc_id in ("SYSTEM_HEARTBEAT", "SYSTEM_GOVERNANCE"):
            try:
                doc = container.read_item(item=doc_id, partition_key=doc_id)
                if isinstance(doc, dict):
                    doc["woke_by_critical_ingest"] = True
                    doc["last_wake_on_critical_at"] = now_iso
                    doc["last_wake_on_critical_vehicles"] = vehicles[:8]
                    doc["last_wake_on_critical_reason"] = reason[:240]
                    doc["last_operator_activity_epoch"] = now
                    container.upsert_item(doc)
            except (AzureError, OSError, ValueError, TypeError, KeyError):
                pass

    st = save_workers_finops_state_sync(
        workers_stopped=False,
        stop_reason="",
        operation_mode=op_mode,
        wake_grace_until_epoch=grace_until,
        fabric_only_paused=keep_fab_paused,
    )
    res_agt = _wake_single_worker_guaranteed_sync(WORKER_AGENT_NAME)
    if op_mode == "PRODUCTION":
        _set_worker_min_replicas_sync(WORKER_SIMULATOR_NAME, 0)
        res_sim = _arm_containerapp_action_sync(WORKER_SIMULATOR_NAME, "stop")
    else:
        res_sim = {"ok": True, "skipped": True}

    logger.warning(
        "🚨 [WAKE-ON-CRITICAL] Réveil ARM de %s déclenché par %s (%s) — Fabric en pause=%s.",
        WORKER_AGENT_NAME,
        ", ".join(vehicles[:4]),
        reason,
        keep_fab_paused,
    )
    return {
        "woke": True,
        "worker_agent_ia": res_agt,
        "worker_simulateur": res_sim,
        "fabric_kept_paused": keep_fab_paused,
        "vehicles": vehicles[:8],
        "reason": reason,
        "timestamp": now_iso,
        "state": st,
    }


def enforce_15m_inactivity_autopause_sync() -> dict[str, Any]:
    """Applique l'Auto-Pause FinOps après 15 min (900 s) d'inactivité (Fabric F2 + Workers)."""
    if _is_in_wake_grace_window():
        return {
            "triggered": False,
            "reason": "wake_grace_active",
            "auto_pause_minutes": FINOPS_AUTO_PAUSE_MINUTES,
            "remaining_seconds": FINOPS_AUTO_PAUSE_SECONDS,
        }

    container = _get_cosmos_container_sync()
    if container is None:
        return {
            "triggered": False,
            "reason": "cosmos_unavailable",
            "auto_pause_minutes": FINOPS_AUTO_PAUSE_MINUTES,
        }

    sql_q = (
        "SELECT * FROM c WHERE c.id IN (@docId, 'SYSTEM_HEARTBEAT', 'SYSTEM_GOVERNANCE')"
    )
    try:
        items = list(
            container.query_items(
                query=sql_q,
                parameters=[{"name": "@docId", "value": FINOPS_WORKERS_DOC_ID}],
                enable_cross_partition_query=True,
            )
        )
    except (AzureError, OSError, ValueError, TypeError) as exc:
        return {"triggered": False, "reason": str(exc)}

    by_id = {str(it.get("id")): it for it in items if isinstance(it, dict)}
    w_doc = by_id.get(FINOPS_WORKERS_DOC_ID) or {}
    if _is_in_wake_grace_window(w_doc):
        return {
            "triggered": False,
            "reason": "doc_wake_grace_active",
            "auto_pause_minutes": FINOPS_AUTO_PAUSE_MINUTES,
        }

    if str(w_doc.get("stop_reason") or "") == "fabric_deprovision":
        return {"triggered": False, "reason": "fabric_deprovision"}

    hb_doc = _merge_governance_docs(
        by_id.get("SYSTEM_HEARTBEAT") or {},
        by_id.get("SYSTEM_GOVERNANCE") or {},
    )
    cap_mode = str(
        hb_doc.get("fabric_capacity_mode")
        or os.getenv("FABRIC_CAPACITY_MODE")
        or "DEDICATED_TEST"
    ).upper()
    other_ws = hb_doc.get("fabric_other_workspaces")
    has_other_ws = isinstance(other_ws, list) and len(other_ws) > 0
    if cap_mode == "CLIENT_SHARED" or has_other_ws:
        return {
            "triggered": False,
            "reason": "client_shared_protected",
            "auto_pause_minutes": FINOPS_AUTO_PAUSE_MINUTES,
            "remaining_seconds": FINOPS_AUTO_PAUSE_SECONDS,
        }

    choice_doc_ap = load_global_finops_choice_sync()
    saved_choice_ap = str(
        choice_doc_ap.get("choice_mode")
        or hb_doc.get("finops_saved_choice")
        or w_doc.get("finops_saved_choice")
        or ""
    ).strip()
    is_global_fab_only_ap = (saved_choice_ap == "fabric_only_paused") or (
        saved_choice_ap not in ("manual_stop", "full_active")
        and not bool(hb_doc.get("woke_by_critical_ingest"))
        and not bool(hb_doc.get("finops_manual_stop"))
        and str(w_doc.get("stop_reason") or "").strip() not in ("manual", "fabric_deprovision")
        and bool(hb_doc.get("fabric_only_paused") or w_doc.get("fabric_only_paused"))
    )

    now = time.time()
    last_ep = max(
        float(hb_doc.get("last_operator_activity_epoch") or 0.0),
        float(hb_doc.get("last_seen_epoch") or 0.0),
        float(hb_doc.get("last_heartbeat_epoch") or 0.0),
        float(hb_doc.get("last_activity_epoch") or 0.0),
        float(hb_doc.get("updated_at_epoch") or 0.0),
    )

    if is_global_fab_only_ap:
        if bool(hb_doc.get("finops_auto_paused")) or bool(hb_doc.get("fabric_transfer_stopped")):
            _clear_governance_pause_flags_sync(
                None,
                keep_fabric_paused=True,
                persist_global_choice=False,
                touch_heartbeat=True,
            )
        elif last_ep <= 0.0 or (now - last_ep) >= 60.0:
            _touch_governance_heartbeat_sync()
        if bool(w_doc.get("workers_stopped")) and str(w_doc.get("stop_reason") or "") in AUTO_PAUSE_REASONS:
            wake_workers_for_finops_sync(
                None,
                reset_cooldowns=False,
                keep_fabric_paused=True,
            )
        return {
            "triggered": False,
            "reason": "fabric_only_paused_workers_protected",
            "fabric_only_paused": True,
            "workers_autopause_disabled": True,
            "auto_pause_enabled": False,
            "auto_pause_minutes": FINOPS_AUTO_PAUSE_MINUTES,
            "remaining_seconds": FINOPS_AUTO_PAUSE_SECONDS,
        }

    hb_stopped = bool(hb_doc.get("fabric_transfer_stopped") or hb_doc.get("finops_auto_paused"))
    if hb_stopped:
        rec_out = reconcile_workers_with_finops_state_sync(force_arm_check=False)
        return {
            "triggered": False,
            "already_stopped": True,
            "auto_pause_minutes": FINOPS_AUTO_PAUSE_MINUTES,
            "remaining_seconds": 0,
            "reconcile": rec_out,
        }

    last_ep = max(
        float(hb_doc.get("last_operator_activity_epoch") or 0.0),
        float(hb_doc.get("last_seen_epoch") or 0.0),
        float(hb_doc.get("last_heartbeat_epoch") or 0.0),
        float(hb_doc.get("last_activity_epoch") or 0.0),
        float(hb_doc.get("updated_at_epoch") or 0.0),
    )
    if last_ep <= 0.0:
        return {
            "triggered": False,
            "reason": "no_heartbeat_epoch_yet",
            "auto_pause_minutes": FINOPS_AUTO_PAUSE_MINUTES,
            "remaining_seconds": FINOPS_AUTO_PAUSE_SECONDS,
        }

    elapsed = now - last_ep
    if elapsed < FINOPS_AUTO_PAUSE_SECONDS:
        return {
            "triggered": False,
            "elapsed_seconds": round(elapsed),
            "auto_pause_minutes": FINOPS_AUTO_PAUSE_MINUTES,
            "remaining_seconds": max(0, round(FINOPS_AUTO_PAUSE_SECONDS - elapsed)),
        }

    safety_lock = evaluate_finops_safety_lock_sync(container=container, hb_doc=hb_doc)
    if safety_lock.get("locked"):
        logger.info(
            "🛡️ [SAFETY LOCK FINOPS] Auto-Pause reporté : %s",
            safety_lock.get("detail"),
        )
        return {
            "triggered": False,
            "reason": "safety_lock_active",
            "safety_lock": safety_lock,
            "elapsed_seconds": round(elapsed),
            "auto_pause_minutes": FINOPS_AUTO_PAUSE_MINUTES,
            "remaining_seconds": 60,
        }

    _mark_governance_pause_flags_sync(manual=False)
    cap_res = _set_fabric_capacity_arm_power_sync("suspend")
    w_res = stop_workers_for_finops_sync(reason="auto_pause_15m")
    return {
        "triggered": True,
        "elapsed_seconds": round(elapsed),
        "auto_pause_minutes": FINOPS_AUTO_PAUSE_MINUTES,
        "remaining_seconds": 0,
        "capacity_state": str(cap_res.get("capacity_state") or "Paused"),
        "fabric_capacity": cap_res,
        "workers": w_res,
    }


PASSIVE_AUTO_WAKE_PROBES = frozenset(
    {
        "passive_poll",
        "healthcheck",
        "cron_watchdog",
        "background_sync",
        "redeployment_boot",
    }
)
FORCE_MANUAL_WAKE_TRIGGERS = frozenset(
    {
        "explicit_user_wake",
        "cli_wake",
        "manual_resume",
    }
)


def auto_wake_if_needed_sync(
    trigger: str = "tab_reactivated",
    source_trigger: str | None = None,
) -> dict[str, Any]:
    """Réveille automatiquement après une Auto-Pause 15m au retour opérateur (jamais sur arrêt manuel)."""
    clean_trig = str(trigger or "tab_reactivated").strip().lower()
    clean_src = str(source_trigger or "").strip().lower()
    is_passive_probe = (clean_trig in PASSIVE_AUTO_WAKE_PROBES) or (
        clean_src in PASSIVE_AUTO_WAKE_PROBES
    )
    is_force_manual_wake = (clean_trig in FORCE_MANUAL_WAKE_TRIGGERS) or (
        clean_src in FORCE_MANUAL_WAKE_TRIGGERS
    )

    fab_enabled = os.getenv("FABRIC_ENABLED", "true").strip().lower() != "false"
    eh_ns = os.getenv("EVENTHUB_NAMESPACE", "").strip()
    cur = load_workers_finops_state_sync()
    stop_reason = str(cur.get("stop_reason") or "").strip().lower()

    if stop_reason == "fabric_deprovision" or (not fab_enabled and not eh_ns):
        _arm_runtime_cache["wake_grace_until_ts"] = 0.0
        return {
            "status": "noop_serverless_eco",
            "needs_ui_wake": False,
            "manual_stopped": False,
            "auto_pause_minutes": FINOPS_AUTO_PAUSE_MINUTES,
        }

    container = _get_cosmos_container_sync()
    hb_doc: dict[str, Any] = {}
    if container is not None:
        sql_q = "SELECT * FROM c WHERE c.id IN ('SYSTEM_HEARTBEAT', 'SYSTEM_GOVERNANCE')"
        try:
            docs = list(container.query_items(query=sql_q, enable_cross_partition_query=True))
            by_id = {str(d.get("id")): d for d in docs if isinstance(d, dict)}
            hb_doc = _merge_governance_docs(
                by_id.get("SYSTEM_HEARTBEAT") or {},
                by_id.get("SYSTEM_GOVERNANCE") or {},
            )
        except (AzureError, OSError, ValueError, TypeError) as exc:
            logger.debug("Lecture Cosmos auto_wake_if_needed ignorée : %s", exc)

    choice_doc_aw = load_global_finops_choice_sync()
    global_choice_aw = str(
        choice_doc_aw.get("choice_mode") or cur.get("finops_saved_choice") or ""
    ).strip()

    hb_auto = bool(hb_doc.get("finops_auto_paused"))
    hb_manual = global_choice_aw == "manual_stop" or (
        bool(hb_doc.get("finops_manual_stop")) and global_choice_aw != "fabric_only_paused"
    )
    hb_stopped = bool(hb_doc.get("fabric_transfer_stopped")) or hb_auto

    is_strictly_manual = (global_choice_aw == "manual_stop") or (
        (stop_reason == "manual" or hb_manual)
        and not hb_auto
        and global_choice_aw != "fabric_only_paused"
    )

    if is_strictly_manual and not is_force_manual_wake:
        if not _is_in_wake_grace_window(cur):
            _arm_runtime_cache["wake_grace_until_ts"] = 0.0
            _in_memory_finops_state["wake_grace_until_epoch"] = 0.0
        return {
            "status": "kept_manual_stop",
            "needs_ui_wake": False,
            "manual_stopped": True,
            "auto_paused": False,
            "finops_saved_choice": "manual_stop",
            "stop_reason": "manual",
            "auto_pause_minutes": FINOPS_AUTO_PAUSE_MINUTES,
        }

    op_mode = str(cur.get("operation_mode") or "DEMO").upper()
    agt_st = _arm_containerapp_action_sync(WORKER_AGENT_NAME, "status")
    agt_asleep = _is_worker_arm_stopped(agt_st) or _is_worker_starved_zero_replicas(agt_st)
    sim_asleep = False
    if op_mode != "PRODUCTION":
        sim_st = _arm_containerapp_action_sync(WORKER_SIMULATOR_NAME, "status")
        sim_asleep = _is_worker_arm_stopped(sim_st) or _is_worker_starved_zero_replicas(sim_st)

    is_eco_fabric_only = (global_choice_aw == "fabric_only_paused") or (
        bool(cur.get("fabric_only_paused") or hb_doc.get("fabric_only_paused"))
        and not is_strictly_manual
        and global_choice_aw != "full_active"
    )

    if is_eco_fabric_only:
        workers_need_wake = bool(
            cur.get("stop_reason") != "fabric_deprovision"
            and (cur.get("workers_stopped") or hb_auto or agt_asleep or sim_asleep)
        )
        _clear_governance_pause_flags_sync(
            None,
            keep_fabric_paused=True,
            persist_global_choice=False,
            touch_heartbeat=True,
        )
        wake_eco_res: dict[str, Any] | None = None
        if workers_need_wake:
            wake_eco_res = wake_workers_for_finops_sync(
                None,
                reset_cooldowns=(not is_passive_probe),
                keep_fabric_paused=True,
            )
        return {
            "status": "already_active_fabric_only",
            "fabric_only_paused": True,
            "workers_autopause_disabled": True,
            "finops_saved_choice": "fabric_only_paused",
            "woke_workers_eco": workers_need_wake,
            "needs_ui_wake": False,
            "manual_stopped": False,
            "auto_paused": False,
            "trigger": trigger,
            "source_trigger": source_trigger or trigger,
            "capacity_state": "Paused",
            "auto_pause_minutes": FINOPS_AUTO_PAUSE_MINUTES,
            "remaining_seconds": FINOPS_AUTO_PAUSE_SECONDS,
            "workers": wake_eco_res,
        }

    cap_info = _get_fabric_capacity_arm_info_sync(force=(not is_passive_probe))
    cap_st_low = str(cap_info.get("state") or "").strip().lower()
    cap_is_paused = bool(
        cap_info.get("ok")
        and cap_st_low in ("paused", "suspended", "pausing", "suspending")
    )

    needs_wake = bool(
        hb_stopped
        or cur.get("workers_stopped")
        or cap_is_paused
        or agt_asleep
        or sim_asleep
    )

    if not needs_wake:
        if not is_passive_probe:
            _touch_governance_heartbeat_sync()
        return {
            "status": "already_active",
            "needs_ui_wake": False,
            "manual_stopped": False,
            "trigger": trigger,
            "source_trigger": source_trigger or trigger,
            "capacity_state": str(cap_info.get("state") or "Active"),
            "auto_pause_minutes": FINOPS_AUTO_PAUSE_MINUTES,
            "remaining_seconds": FINOPS_AUTO_PAUSE_SECONDS,
        }

    if is_passive_probe:
        if not _is_in_wake_grace_window(cur):
            _arm_runtime_cache["wake_grace_until_ts"] = 0.0
            _in_memory_finops_state["wake_grace_until_epoch"] = 0.0
        return {
            "status": "kept_auto_pause",
            "needs_ui_wake": False,
            "manual_stopped": False,
            "auto_paused": True,
            "stop_reason": stop_reason or "auto_pause_15m",
            "capacity_state": str(cap_info.get("state") or "Paused"),
            "auto_pause_minutes": FINOPS_AUTO_PAUSE_MINUTES,
        }

    cap_res = _set_fabric_capacity_arm_power_sync("resume")
    wake_res = wake_workers_for_finops_sync(
        None,
        reset_cooldowns=True,
        keep_fabric_paused=False,
    )
    return {
        "status": "auto_waking",
        "needs_ui_wake": True,
        "manual_stopped": False,
        "auto_paused": False,
        "finops_saved_choice": global_choice_aw or "full_active",
        "trigger": trigger,
        "source_trigger": source_trigger or trigger,
        "capacity_state": str(cap_res.get("capacity_state") or "Resuming"),
        "auto_pause_minutes": FINOPS_AUTO_PAUSE_MINUTES,
        "remaining_seconds": FINOPS_AUTO_PAUSE_SECONDS,
        "fabric_capacity": cap_res,
        "workers": wake_res,
    }


def enforce_watchdog_workers_autostop_sync() -> dict[str, Any]:
    """Exécute l'Auto-Pause 15 min (Fabric F2 + Workers) puis aligne l'état ARM des workers."""
    auto_out = enforce_15m_inactivity_autopause_sync()
    if auto_out.get("triggered"):
        return auto_out
    return reconcile_workers_with_finops_state_sync(force_arm_check=True)


async def _require_strict_bearer_header(request: Request) -> None:
    """Garde-fou Zero-Trust Fail-Closed : rejette tout appel sans Bearer JWT."""
    auth = str(request.headers.get("Authorization") or "").strip()
    if not auth.startswith("Bearer ") or len(auth) < 32:
        raise HTTPException(
            status_code=401,
            detail="En-tête d'autorisation manquant. Connexion Entra ID requise.",
        )


def _discover_existing_auth_dependency(app: FastAPI) -> Callable[..., Any]:
    """Résout la dépendance stricte Entra ID Fail-Closed (_require_operator_user)."""
    _ = app
    try:
        from api import routes as routes_mod
    except ImportError as routes_err:
        logger.debug("Import direct api.routes non disponible : %s", routes_err)
    else:
        op_fn = getattr(routes_mod, "_require_operator_user", None)
        if callable(op_fn):
            return op_fn

    try:
        from core import security as sec_mod
    except ImportError as imp_err:
        logger.debug("Import direct core.security non disponible : %s", imp_err)
    else:
        auth_candidates = (
            "verify_azure_token",
            "require_admin_or_manager",
            "get_current_user",
            "verify_jwt_token",
            "require_authenticated_user",
            "validate_token",
        )
        for fn_name in auth_candidates:
            fn = getattr(sec_mod, fn_name, None)
            if callable(fn):
                return fn

    async def _fail_closed_oidc_unavailable(request: Request) -> dict[str, str]:
        _ = request
        raise HTTPException(
            status_code=500,
            detail="Validation cryptographique JWT Entra ID indisponible.",
        )

    return _fail_closed_oidc_unavailable


def _discover_admin_auth_dependency(app: FastAPI) -> Callable[..., Any]:
    """Résout la dépendance Administrateur RBAC (_require_admin_user)."""
    try:
        from api import routes as routes_mod
    except ImportError as routes_err:
        logger.debug("Import api.routes._require_admin_user ignoré : %s", routes_err)
    else:
        adm_fn = getattr(routes_mod, "_require_admin_user", None)
        if callable(adm_fn):
            return adm_fn

    try:
        from core import security as sec_mod
    except ImportError as imp_err:
        logger.debug("Import core.security.require_admin_or_manager ignoré : %s", imp_err)
    else:
        adm_sec = getattr(sec_mod, "require_admin_or_manager", None)
        if callable(adm_sec):
            return adm_sec

    return _discover_existing_auth_dependency(app)


def _extract_cached_json_body(request: Request) -> dict[str, Any]:
    """Lit le corps JSON déjà mis en cache par FastAPI sans consommer le flux ASGI en amont."""
    raw_cached = getattr(request, "_body", None)
    if not raw_cached or not isinstance(raw_cached, (bytes, bytearray)):
        return {}
    try:
        parsed = json.loads(bytes(raw_cached).decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError) as exc:
        logger.debug("Décodage JSON mis en cache ignoré : %s", exc)
        return {}
    return parsed if isinstance(parsed, dict) else {}


# ============================================================================
# ROUTAGE ROUTIER AZURE MAPS À LA DEMANDE + CACHE COSMOS DB (HISTORIQUE & SECOURS LOCAL)
# ============================================================================
AZURE_MAPS_DIRECTIONS_URL = "https://atlas.microsoft.com/route/directions/json"
_maps_runtime_cache: dict[str, Any] = {
    "atlas_jwt": "",
    "atlas_expires_at": 0.0,
    "maps_client_id": "",
    "discovered_sub_key": "",
    "memory_routes": {},
}


class MapsRouteResolveRequest(BaseModel):
    start_lat: float
    start_lng: float
    end_lat: float
    end_lng: float
    travel_mode: str = "truck"
    truck_id: str | None = None
    event_id: str | None = None
    delay_minutes: int = 0


def _acquire_atlas_bearer_token_sync() -> str:
    """Obtient un jeton OAuth2 Entra ID pour Azure Maps Data-Plane (https://atlas.microsoft.com/)."""
    now = time.time()
    cached = str(_maps_runtime_cache.get("atlas_jwt") or "")
    if cached and now < float(_maps_runtime_cache.get("atlas_expires_at", 0.0)) - 90:
        return cached

    identity_endpoint = os.getenv("IDENTITY_ENDPOINT", "").strip()
    identity_header = os.getenv("IDENTITY_HEADER", "").strip()
    client_id = os.getenv("AZURE_CLIENT_ID", "").strip()

    if identity_endpoint and identity_header:
        params: dict[str, str] = {
            "api-version": "2019-08-01",
            "resource": "https://atlas.microsoft.com/",
        }
        if client_id:
            params["client_id"] = client_id
        url = _validate_http_url(f"{identity_endpoint}?{urllib.parse.urlencode(params)}")
        req = urllib.request.Request(
            url,
            headers={"X-IDENTITY-HEADER": identity_header, "Accept": "application/json"},
            method="GET",
        )
        try:
            with urllib.request.urlopen(req, timeout=6) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
                tok = str(payload.get("access_token", "")).strip()
                exp = float(payload.get("expires_on") or (now + 1800))
                if tok:
                    _maps_runtime_cache["atlas_jwt"] = tok
                    _maps_runtime_cache["atlas_expires_at"] = exp
                    return tok
        except (OSError, ValueError, KeyError, TypeError, urllib.error.URLError) as exc:
            logger.debug("Jeton IDENTITY_ENDPOINT Azure Maps indisponible : %s", exc)

    try:
        from azure.identity import DefaultAzureCredential

        cred = DefaultAzureCredential()
        access_tok = cred.get_token("https://atlas.microsoft.com/.default")
        if access_tok and access_tok.token:
            _maps_runtime_cache["atlas_jwt"] = str(access_tok.token)
            _maps_runtime_cache["atlas_expires_at"] = float(access_tok.expires_on)
            return str(access_tok.token)
    except (AzureError, ImportError, OSError, RuntimeError, ValueError, TypeError) as exc:
        logger.debug("DefaultAzureCredential Azure Maps indisponible : %s", exc)

    return ""


def _discover_azure_maps_credentials_sync() -> tuple[str, str, str]:
    """Résout (subscription_key, maps_client_id, atlas_bearer_token) pour Azure Maps."""
    env_key = (
        os.getenv("AZURE_MAPS_SUBSCRIPTION_KEY")
        or os.getenv("AZURE_MAPS_KEY")
        or str(_maps_runtime_cache.get("discovered_sub_key") or "")
    ).strip()
    if env_key and env_key.lower() != "none":
        return env_key, "", ""

    env_client_id = (
        os.getenv("AZURE_MAPS_CLIENT_ID")
        or str(_maps_runtime_cache.get("maps_client_id") or "")
    ).strip()

    arm_token = _acquire_arm_bearer_token_sync()
    if arm_token:
        sub_id, rg_name = _resolve_subscription_and_rg_sync(arm_token)
        if sub_id and rg_name:
            acct_name = ""
            list_url = _validate_http_url(
                f"{ARM_BASE_URL}/subscriptions/{sub_id}/resourceGroups/{rg_name}"
                "/providers/Microsoft.Maps/accounts?api-version=2023-06-01"
            )
            req = urllib.request.Request(
                list_url,
                headers={"Authorization": f"Bearer {arm_token}", "Accept": "application/json"},
                method="GET",
            )
            try:
                with urllib.request.urlopen(req, timeout=8) as resp:
                    data = json.loads(resp.read().decode("utf-8"))
                    accounts = data.get("value") or []
                    if accounts and isinstance(accounts[0], dict):
                        acct_name = str(accounts[0].get("name") or "").strip()
                        props = accounts[0].get("properties") or {}
                        unique_id = str(props.get("uniqueId") or "").strip()
                        if unique_id and not env_client_id:
                            env_client_id = unique_id
                            _maps_runtime_cache["maps_client_id"] = unique_id
            except (OSError, ValueError, KeyError, TypeError, urllib.error.URLError) as exc:
                logger.debug("Découverte ARM Microsoft.Maps/accounts ignorée : %s", exc)

            # Tentative listKeys si l'identité dispose du droit, sinon bascule RBAC Entra ID
            if acct_name:
                keys_url = _validate_http_url(
                    f"{ARM_BASE_URL}/subscriptions/{sub_id}/resourceGroups/{rg_name}"
                    f"/providers/Microsoft.Maps/accounts/{acct_name}/listKeys?api-version=2023-06-01"
                )
                kreq = urllib.request.Request(
                    keys_url,
                    data=b"",
                    headers={"Authorization": f"Bearer {arm_token}", "Accept": "application/json"},
                    method="POST",
                )
                try:
                    with urllib.request.urlopen(kreq, timeout=6) as kresp:
                        kdata = json.loads(kresp.read().decode("utf-8"))
                        pkey = str(kdata.get("primaryKey") or "").strip()
                        if pkey:
                            _maps_runtime_cache["discovered_sub_key"] = pkey
                            return pkey, env_client_id, ""
                except (OSError, ValueError, KeyError, TypeError, urllib.error.URLError) as exc:
                    logger.debug("Lecture listKeys Maps ignorée (repli RBAC) : %s", exc)

    if env_client_id:
        atlas_tok = _acquire_atlas_bearer_token_sync()
        if atlas_tok:
            return "", env_client_id, atlas_tok

    return "", env_client_id, ""


def _downsample_route_points(
    raw_points: list[list[float]], max_pts: int = 140
) -> list[list[float]]:
    """Conserve une géométrie routière fidèle tout en bornant la taille du document Cosmos DB."""
    total = len(raw_points)
    if total <= max_pts or max_pts < 4:
        return raw_points
    step = (total - 1) / float(max_pts - 1)
    sampled: list[list[float]] = []
    for idx in range(max_pts - 1):
        pt = raw_points[round(idx * step)]
        sampled.append([round(float(pt[0]), 5), round(float(pt[1]), 5)])
    last_pt = raw_points[-1]
    sampled.append([round(float(last_pt[0]), 5), round(float(last_pt[1]), 5)])
    return sampled


def _persist_backfilled_route_in_cosmos_sync(
    container: Any,
    cache_doc_id: str,
    cache_payload: dict[str, Any],
    truck_id: str | None,
    event_id: str | None,
) -> None:
    """Sauvegarde le tracé en cache Cosmos DB et enrichit l'historique / dossier véhicule existant."""
    if container is None:
        return
    try:
        container.upsert_item(cache_payload)
    except (AzureError, OSError, ValueError, TypeError) as exc:
        logger.debug("Upsert cache route Cosmos ignoré (%s) : %s", cache_doc_id, exc)

    route_pts = cache_payload.get("route_points")
    eta_bd = str(cache_payload.get("eta_breakdown") or "")
    if not isinstance(route_pts, list) or len(route_pts) < 3:
        return

    # Enrichir le document d'historique ou d'état véhicule si présent afin d'éviter tout recalcul futur
    target_ids: list[str] = []
    if event_id and str(event_id).strip() and str(event_id).strip() != "sim":
        ev_clean = str(event_id).strip()
        target_ids.append(ev_clean)
        if not ev_clean.startswith("HIST-"):
            target_ids.append(f"HIST-{ev_clean}")
    if truck_id and str(truck_id).strip():
        target_ids.append(str(truck_id).strip())

    if not target_ids:
        return

    placeholders = ", ".join(f"@id{i}" for i in range(len(target_ids)))
    params = [{"name": f"@id{i}", "value": tid} for i, tid in enumerate(target_ids)]
    query = f"SELECT * FROM c WHERE c.id IN ({placeholders})"
    try:
        docs = list(
            container.query_items(
                query=query,
                parameters=params,
                enable_cross_partition_query=True,
            )
        )
        for doc in docs:
            if not isinstance(doc, dict):
                continue
            existing_pts = doc.get("route_points")
            if isinstance(existing_pts, list) and len(existing_pts) >= 12:
                continue
            updated = dict(doc)
            updated["route_points"] = route_pts
            updated["route_source"] = "azure-maps-live"
            if eta_bd and (
                not updated.get("eta_breakdown")
                or "projection" in str(updated.get("eta_breakdown", "")).lower()
            ):
                updated["eta_breakdown"] = eta_bd
            container.upsert_item(updated)
    except (AzureError, OSError, ValueError, TypeError) as exc:
        logger.debug("Enrichissement route_points document Cosmos ignoré : %s", exc)


def resolve_azure_maps_route_sync(req_data: MapsRouteResolveRequest) -> dict[str, Any]:
    """Calcule ou lit en cache Cosmos DB le vrai tracé routier Azure Maps Route Directions."""
    s_lat = round(float(req_data.start_lat), 4)
    s_lng = round(float(req_data.start_lng), 4)
    e_lat = round(float(req_data.end_lat), 4)
    e_lng = round(float(req_data.end_lng), 4)

    raw_mode = str(req_data.travel_mode or "truck").strip().lower()
    tid_up = str(req_data.truck_id or "").strip().upper()
    if (
        raw_mode in ("air", "helicopter", "maritime", "boat", "rail", "train")
        or tid_up.startswith(("HELI-", "BOAT-", "NAV-"))
    ):
        return {
            "status": "non_road_corridor",
            "reason": f"corridor_direct_{raw_mode or 'dedicated'}",
            "route_points": [],
        }
    travel_mode = raw_mode if raw_mode in ("truck", "car", "taxi", "bus", "van") else "car"

    sig_raw = f"{travel_mode}:{s_lat:.3f},{s_lng:.3f}->{e_lat:.3f},{e_lng:.3f}"
    sig_hash = hashlib.sha256(sig_raw.encode("utf-8")).hexdigest()[:16]
    cache_doc_id = f"ROUTE-CACHE-{sig_hash}"

    mem_cache: dict[str, dict[str, Any]] = _maps_runtime_cache["memory_routes"]
    if cache_doc_id in mem_cache:
        cached_hit = dict(mem_cache[cache_doc_id])
        cached_hit["cached"] = True
        return cached_hit

    container = _get_cosmos_container_sync()
    if container is not None:
        try:
            docs = list(
                container.query_items(
                    query="SELECT * FROM c WHERE c.id = @id",
                    parameters=[{"name": "@id", "value": cache_doc_id}],
                    enable_cross_partition_query=True,
                )
            )
            if docs and isinstance(docs[0], dict):
                c_pts = docs[0].get("route_points")
                if isinstance(c_pts, list) and len(c_pts) >= 3:
                    result_cached = {
                        "status": "ok",
                        "cached": True,
                        "route_source": "azure-maps-cached",
                        "distance_km": float(docs[0].get("distance_km") or 0.0),
                        "travel_time_min": int(docs[0].get("travel_time_min") or 0),
                        "traffic_delay_min": int(docs[0].get("traffic_delay_min") or 0),
                        "eta_breakdown": str(docs[0].get("eta_breakdown") or ""),
                        "route_points": c_pts,
                    }
                    mem_cache[cache_doc_id] = result_cached
                    return result_cached
        except (AzureError, OSError, ValueError, TypeError) as exc:
            logger.debug("Lecture cache Cosmos ROUTE-CACHE ignorée : %s", exc)

    sub_key, maps_client_id, atlas_jwt = _discover_azure_maps_credentials_sync()
    if not sub_key and not (maps_client_id and atlas_jwt):
        return {
            "status": "unavailable",
            "reason": "azure_maps_credentials_missing",
            "route_points": [],
        }

    # Appel officiel Azure Maps Route Directions API (avec repli travelMode=car si truck non supporté sur le segment)
    modes_to_try = [travel_mode] if travel_mode == "car" else [travel_mode, "car"]
    last_err = ""

    for mode_candidate in modes_to_try:
        query_params: dict[str, str] = {
            "api-version": "1.0",
            "query": f"{s_lat},{s_lng}:{e_lat},{e_lng}",
            "travelMode": mode_candidate,
            "traffic": "true",
            "routeType": "fastest",
        }
        headers: dict[str, str] = {"Accept": "application/json"}
        if sub_key:
            query_params["subscription-key"] = sub_key
        else:
            headers["Authorization"] = f"Bearer {atlas_jwt}"
            headers["x-ms-client-id"] = maps_client_id

        full_url = _validate_http_url(
            f"{AZURE_MAPS_DIRECTIONS_URL}?{urllib.parse.urlencode(query_params)}"
        )
        http_req = urllib.request.Request(full_url, headers=headers, method="GET")
        try:
            with urllib.request.urlopen(http_req, timeout=10) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
                routes = payload.get("routes") or []
                if not routes:
                    last_err = "no_routes_returned"
                    continue

                route0 = routes[0]
                summary = route0.get("summary") or {}
                length_km = round(float(summary.get("lengthInMeters") or 0.0) / 1000.0, 1)
                travel_min = max(1, round(float(summary.get("travelTimeInSeconds") or 0.0) / 60.0))
                raw_traffic_s = float(summary.get("trafficDelayInSeconds") or 0.0)
                traffic_min = max(0, round(raw_traffic_s / 60.0))

                raw_coords: list[list[float]] = []
                for leg in route0.get("legs") or []:
                    for pt in leg.get("points") or []:
                        lat_v = pt.get("latitude")
                        lng_v = pt.get("longitude")
                        if lat_v is not None and lng_v is not None:
                            raw_coords.append([float(lat_v), float(lng_v)])

                if len(raw_coords) < 3:
                    last_err = "insufficient_geometry_points"
                    continue

                sampled_pts = _downsample_route_points(raw_coords, max_pts=140)
                eff_delay = max(traffic_min, int(req_data.delay_minutes or 0))
                base_no_traffic = max(1, travel_min - traffic_min)
                eta_bd = (
                    f"{length_km} km (azure-maps-live-{mode_candidate}) : "
                    f"{base_no_traffic}m trajet base + {eff_delay}m retard/trafic"
                )

                now_iso = datetime.now(UTC).isoformat()
                cosmos_cache_doc: dict[str, Any] = {
                    "id": cache_doc_id,
                    "truck_id": "ROUTE-CACHE",
                    "type": "ROUTE_CACHE",
                    "route_source": f"azure-maps-live-{mode_candidate}",
                    "travel_mode": mode_candidate,
                    "origin": [s_lat, s_lng],
                    "destination": [e_lat, e_lng],
                    "distance_km": length_km,
                    "travel_time_min": travel_min,
                    "traffic_delay_min": traffic_min,
                    "eta_breakdown": eta_bd,
                    "route_points": sampled_pts,
                    "updated_at": now_iso,
                    "ttl": 2592000,
                }
                _persist_backfilled_route_in_cosmos_sync(
                    container=container,
                    cache_doc_id=cache_doc_id,
                    cache_payload=cosmos_cache_doc,
                    truck_id=req_data.truck_id,
                    event_id=req_data.event_id,
                )

                live_res = {
                    "status": "ok",
                    "cached": False,
                    "route_source": f"azure-maps-live-{mode_candidate}",
                    "distance_km": length_km,
                    "travel_time_min": travel_min,
                    "traffic_delay_min": traffic_min,
                    "eta_breakdown": eta_bd,
                    "route_points": sampled_pts,
                }
                if len(mem_cache) > 400:
                    mem_cache.clear()
                mem_cache[cache_doc_id] = live_res
                return live_res
        except urllib.error.HTTPError as http_err:
            last_err = f"HTTP {http_err.code}"
            continue
        except (OSError, ValueError, KeyError, TypeError, urllib.error.URLError) as exc:
            last_err = str(exc)
            break

    return {
        "status": "unavailable",
        "reason": last_err or "azure_maps_request_failed",
        "route_points": [],
    }


def _backfill_hitl_resolve_route_points_sync(body_json: dict[str, Any]) -> None:
    """Garantit que tout dossier validé/reporté dans /api/hitl/resolve conserve ses route_points dans Cosmos DB."""
    raw_pts = body_json.get("route_points")
    if not isinstance(raw_pts, list) or len(raw_pts) < 3:
        return
    clean_coords: list[list[float]] = [
        [float(pt[0]), float(pt[1])]
        for pt in raw_pts
        if isinstance(pt, (list, tuple)) and len(pt) >= 2
    ]
    if len(clean_coords) < 3:
        return
    route_pts = _downsample_route_points(clean_coords, max_pts=140)
    truck_id = str(body_json.get("truck_id") or "").strip()
    event_id = str(body_json.get("event_id") or "").strip()
    if not truck_id and not event_id:
        return

    container = _get_cosmos_container_sync()
    if container is None:
        return

    try:
        docs = list(
            container.query_items(
                query=(
                    "SELECT TOP 3 * FROM c WHERE STARTSWITH(c.id, 'HIST-') "
                    "AND c.truck_id = @tid ORDER BY c._ts DESC"
                ),
                parameters=[{"name": "@tid", "value": truck_id}],
                enable_cross_partition_query=True,
            )
        )
        for doc in docs:
            if not isinstance(doc, dict):
                continue
            if not doc.get("route_points"):
                updated = dict(doc)
                updated["route_points"] = route_pts
                if body_json.get("eta_breakdown") and not updated.get("eta_breakdown"):
                    updated["eta_breakdown"] = str(body_json["eta_breakdown"])
                if body_json.get("latitude") is not None and updated.get("latitude") is None:
                    updated["latitude"] = float(body_json["latitude"])
                if body_json.get("longitude") is not None and updated.get("longitude") is None:
                    updated["longitude"] = float(body_json["longitude"])
                container.upsert_item(updated)
                break
    except (AzureError, OSError, ValueError, TypeError) as exc:
        logger.debug("Sauvegarde route_points post-hitl/resolve ignorée : %s", exc)


def close_stale_hitl_tickets_in_cosmos_sync(
    truck_id: str,
    *,
    resolution_reason: str = "nominal_return",
) -> int:
    """Clôture dans Cosmos DB tous les sous-tickets HITL (hitl_EVT-* / EVT-*) restés ouverts pour un véhicule revenu au nominal ou résolu."""
    clean_tid = str(truck_id or "").strip()
    if not clean_tid:
        return 0
    container = _get_cosmos_container_sync()
    if container is None:
        return 0

    now_iso = datetime.now(UTC).isoformat()
    sql_q = (
        "SELECT * FROM c WHERE c.truck_id = @tid "
        "AND (c.requires_hitl = true OR c.requires_human = true "
        "OR c.status IN ('PENDING_HITL', 'PENDING'))"
    )
    closed_count = 0
    try:
        docs = list(
            container.query_items(
                query=sql_q,
                parameters=[{"name": "@tid", "value": clean_tid}],
                enable_cross_partition_query=True,
            )
        )
        for doc in docs:
            if not isinstance(doc, dict):
                continue
            doc_id = str(doc.get("id") or "")
            if doc_id.startswith(("HIST-", "ROUTE-CACHE", "SYSTEM", "RBAC")):
                continue
            upd = dict(doc)
            upd["requires_hitl"] = False
            upd["requires_human"] = False
            upd["hitl_resolved"] = True
            upd["status"] = (
                "RESOLVED_BY_HUMAN"
                if resolution_reason == "human_resolve"
                else "AUTO_CLOSED_NOMINAL_RETURN"
            )
            if doc_id.upper() == clean_tid.upper():
                upd["delay_minutes"] = 0
                upd["delay"] = 0
                upd["cost_eur"] = 0.0
                upd["cost"] = 0.0
            upd["resolved_at"] = now_iso
            upd["updated_at"] = now_iso
            container.upsert_item(upd)
            closed_count += 1
    except (AzureError, OSError, ValueError, TypeError) as exc:
        logger.debug("Clôture sous-tickets HITL Cosmos ignorée (%s) : %s", clean_tid, exc)
    return closed_count


# ============================================================================
# AUTO-DÉCOUVERTE & RÉPARATION AZURE AI FOUNDRY / OPENAI + QUOTA TPM & MODE LOCAL
# ============================================================================
OPENAI_API_VERSIONS = ("2024-12-01-preview", "2024-10-21")
_llm_runtime_cache: dict[str, Any] = {
    "cog_jwt": "",
    "cog_expires_at": 0.0,
    "endpoint": "",
    "account_name": "",
    "account_location": "",
    "resource_group": "",
    "subscription_id": "",
    "deployments": [],
    "preferred_deployment": "",
    "underlying_model": "",
    "capacity_k_tpm": 10,
    "limit_tokens": None,
    "remaining_tokens": None,
    "tpm_exhausted_until": 0.0,
    "local_fallback_active": False,
    "local_fallback_reason": "",
    "last_llm_call_ts": 0.0,
    "last_discovery_ts": 0.0,
}

CONTENT_SAFETY_NEUTRALIZERS: tuple[tuple[str, str], ...] = (
    (r"\b(?:le\s+)?feux?\b", "alerte thermique équipement"),
    (r"\bincendie\w*\b", "incident thermique"),
    (r"\bbr[uû]l\w*\b", "surchauffe"),
    (r"\bexplos\w*\b", "avarie mécanique majeure"),
    (r"\bsang\b|\bbless\w*\b|\bmort\w*\b", "assistance sécurité requise"),
    (r"\bagress\w*\b|\braqu\w*\b|\barm[eé]\w*\b|\bbraqu\w*\b", "incident sûreté convoi signalé"),
    (r"\b[ée]lectrocut\w*\b|\barc\s+[ée]lectrique\b", "défaut isolement haute tension"),
    (r"\bcarambolage\b|\bcollision\b|\bchoc\s+frontal\b", "immobilisation voie signalée"),
    (r"\bpris\s+au\s+pi[èe]ge\b|\bpanique\b", "blocage cabine prioritaire"),
)

NON_ROAD_DOMAIN_LABELS: dict[str, str] = {
    "HELICO": "Couloir aérien VFR/IFR",
    "MARITIME": "Liaison maritime VHF",
    "INTERSITE": "Voie dédiée / Rail léger",
}
RSE_APPLICABLE_DOMAINS = frozenset({"FRET", "BTP", "ASSISTANCE"})


def _reconcile_foundry_decision_text(
    raw_text: str,
    *,
    requires_hitl: bool,
    delay_minutes: int,
    cost_eur: float,
    domain_key: str = "FRET",
) -> str:
    """Réconcilie la conclusion du LLM avec le statut HITL et la réglementation du métier actif."""
    txt = str(raw_text or "").strip()
    if not txt:
        return txt
    dom_up = str(domain_key or "FRET").strip().upper()
    rule_lbl = (
        "contrainte SLA / RSE"
        if dom_up in RSE_APPLICABLE_DOMAINS
        else "contrainte opérationnelle & SLA métier"
    )
    if requires_hitl:
        txt = re.sub(
            r"Validation\s+humaine\s*:\s*NON\s+REQUISE[^.\n]*(?:\.|$)",
            (
                f"Validation humaine : REQUISE (PENDING_HITL) — retard +{delay_minutes} min "
                f"et enjeu SLA {cost_eur:.0f} € ({rule_lbl}) soumis au superviseur."
            ),
            txt,
            flags=re.IGNORECASE,
        )
        txt = re.sub(r"\bAUTO_RESOLVED\b", "PENDING_HITL", txt, flags=re.IGNORECASE)
    else:
        txt = re.sub(
            r"Validation\s+humaine\s*:\s*(?:REQUISE|OBLIGATOIRE)[^.\n]*(?:\.|$)",
            "Validation humaine : NON REQUISE — régulation autonome (AUTO_RESOLVED).",
            txt,
            flags=re.IGNORECASE,
        )
        txt = re.sub(r"\bPENDING_HITL\b", "AUTO_RESOLVED", txt, flags=re.IGNORECASE)
    return txt


class LlmFallbackArbitrateRequest(BaseModel):
    truck_id: str
    driver_token: str = "DRV-999"
    axis: str = "A1 - Paris-Lille"
    warehouse_id: str = "STANDARD_WH"
    cargo_type: str = "Fret"
    priority: int = 3
    delay_minutes: int = 60
    cost_eur: float = 0.0
    requires_hitl: bool = True
    eta_calculated: str = ""
    eta_breakdown: str = ""
    incident_reason: str = ""
    driver_voice_transcript: str = ""
    warehouse_text_note: str = ""
    domain_key: str = "FRET"
    supervisor_prompt: str = ""


class LlmValidateActivateRequest(BaseModel):
    model_name: str
    auto_deploy_if_missing: bool = False
    capacity_k_tpm: int = 10


def _acquire_cognitiveservices_token_sync() -> str:
    """Obtient un jeton Entra ID Managed Identity pour Azure OpenAI."""
    now = time.time()
    cached = str(_llm_runtime_cache.get("cog_jwt") or "")
    if cached and now < float(_llm_runtime_cache.get("cog_expires_at", 0.0)) - 90:
        return cached

    identity_endpoint = os.getenv("IDENTITY_ENDPOINT", "").strip()
    identity_header = os.getenv("IDENTITY_HEADER", "").strip()
    client_id = os.getenv("AZURE_CLIENT_ID", "").strip()

    if identity_endpoint and identity_header:
        params: dict[str, str] = {
            "api-version": "2019-08-01",
            "resource": "https://cognitiveservices.azure.com/",
        }
        if client_id:
            params["client_id"] = client_id
        url = _validate_http_url(f"{identity_endpoint}?{urllib.parse.urlencode(params)}")
        req = urllib.request.Request(
            url,
            headers={"X-IDENTITY-HEADER": identity_header, "Accept": "application/json"},
            method="GET",
        )
        try:
            with urllib.request.urlopen(req, timeout=6) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
                tok = str(payload.get("access_token", "")).strip()
                exp = float(payload.get("expires_on") or (now + 1800))
                if tok:
                    _llm_runtime_cache["cog_jwt"] = tok
                    _llm_runtime_cache["cog_expires_at"] = exp
                    return tok
        except (OSError, ValueError, KeyError, TypeError, urllib.error.URLError) as exc:
            logger.debug("IDENTITY_ENDPOINT CognitiveServices indisponible : %s", exc)

    try:
        from azure.identity import DefaultAzureCredential

        cred = DefaultAzureCredential()
        access_tok = cred.get_token("https://cognitiveservices.azure.com/.default")
        if access_tok and access_tok.token:
            _llm_runtime_cache["cog_jwt"] = str(access_tok.token)
            _llm_runtime_cache["cog_expires_at"] = float(access_tok.expires_on)
            return str(access_tok.token)
    except (AzureError, ImportError, OSError, RuntimeError, ValueError, TypeError) as exc:
        logger.debug("DefaultAzureCredential CognitiveServices indisponible : %s", exc)

    return ""


def _sanitize_text_for_content_safety(raw_text: str) -> str:
    """Neutralise les formulations dramatiques déclenchant Azure Content Safety à tort."""
    cleaned = str(raw_text or "").strip()
    if not cleaned:
        return ""
    for pattern, replacement in CONTENT_SAFETY_NEUTRALIZERS:
        cleaned = re.sub(pattern, replacement, cleaned, flags=re.IGNORECASE)
    return cleaned


def _persist_llm_tpm_state_in_cosmos_sync(
    *,
    exhausted_until: float,
    fallback_active: bool,
    reason: str,
    active_model: str = "",
) -> None:
    """Synchronise l'état TPM / Mode Local dans SYSTEM_HEARTBEAT et SYSTEM_GOVERNANCE."""
    container = _get_cosmos_container_sync()
    if container is None:
        return
    now_iso = datetime.now(UTC).isoformat()
    sql_q = "SELECT * FROM c WHERE c.id IN ('SYSTEM_HEARTBEAT', 'SYSTEM_GOVERNANCE')"
    try:
        docs = list(container.query_items(query=sql_q, enable_cross_partition_query=True))
        for doc in docs:
            if not isinstance(doc, dict):
                continue
            upd = dict(doc)
            upd["llm_tpm_exhausted_until"] = float(exhausted_until)
            upd["llm_local_fallback_active"] = bool(fallback_active)
            upd["llm_local_fallback_reason"] = str(reason or "")
            if active_model:
                upd["llm_model"] = active_model
            upd["updated_at"] = now_iso
            container.upsert_item(upd)
    except (AzureError, OSError, ValueError, TypeError) as exc:
        logger.debug("Persistance Cosmos état TPM ignorée : %s", exc)


def _discover_and_repair_openai_deployment_sync(*, force: bool = False) -> dict[str, Any]:
    """Découvre les déploiements Azure AI Foundry via ARM, leur quota TPM et répare l'env."""
    now = time.time()
    if (
        not force
        and _llm_runtime_cache.get("preferred_deployment")
        and now - float(_llm_runtime_cache.get("last_discovery_ts", 0.0)) < 300.0
    ):
        return {
            "endpoint": _llm_runtime_cache.get("endpoint", ""),
            "account_name": _llm_runtime_cache.get("account_name", ""),
            "account_location": _llm_runtime_cache.get("account_location", ""),
            "resource_group": _llm_runtime_cache.get("resource_group", ""),
            "preferred_deployment": _llm_runtime_cache.get("preferred_deployment", ""),
            "underlying_model": _llm_runtime_cache.get("underlying_model", ""),
            "capacity_k_tpm": int(_llm_runtime_cache.get("capacity_k_tpm") or 10),
            "deployments": list(_llm_runtime_cache.get("deployments") or []),
        }

    _llm_runtime_cache["last_discovery_ts"] = now
    endpoint = (
        os.getenv("AZURE_OPENAI_ENDPOINT")
        or os.getenv("OPENAI_API_BASE")
        or str(_llm_runtime_cache.get("endpoint") or "")
    ).strip()
    env_dep = (
        os.getenv("AZURE_OPENAI_DEPLOYMENT_NAME")
        or os.getenv("AZURE_OPENAI_DEPLOYMENT")
        or ""
    ).strip()

    discovered_deps: list[dict[str, Any]] = []
    found_acc_name = str(_llm_runtime_cache.get("account_name") or "")
    found_acc_loc = str(_llm_runtime_cache.get("account_location") or "")
    found_rg = str(_llm_runtime_cache.get("resource_group") or "rg-tourcontrole-prod")

    arm_token = _acquire_arm_bearer_token_sync()
    if arm_token:
        sub_id, rg_name = _resolve_subscription_and_rg_sync(arm_token)
        if sub_id and rg_name:
            found_rg = rg_name
            _llm_runtime_cache["subscription_id"] = sub_id
            _llm_runtime_cache["resource_group"] = rg_name
            list_url = _validate_http_url(
                f"{ARM_BASE_URL}/subscriptions/{sub_id}/resourceGroups/{rg_name}"
                "/providers/Microsoft.CognitiveServices/accounts?api-version=2023-05-01"
            )
            req = urllib.request.Request(
                list_url,
                headers={
                    "Authorization": f"Bearer {arm_token}",
                    "Accept": "application/json",
                },
                method="GET",
            )
            try:
                with urllib.request.urlopen(req, timeout=8) as resp:
                    acc_data = json.loads(resp.read().decode("utf-8"))
                    valid_kinds = ("openai", "aiservices", "cognitiveservices")
                    accounts = [
                        a
                        for a in (acc_data.get("value") or [])
                        if isinstance(a, dict)
                        and str(a.get("kind") or "").lower() in valid_kinds
                    ]
                    for acc in accounts:
                        acc_name = str(acc.get("name") or "").strip()
                        acc_loc = str(acc.get("location") or "").strip()
                        props = acc.get("properties") or {}
                        acc_ep = str(props.get("endpoint") or "").strip()
                        if acc_name and not found_acc_name:
                            found_acc_name = acc_name
                        if acc_loc and not found_acc_loc:
                            found_acc_loc = acc_loc
                        if acc_ep and not endpoint:
                            endpoint = acc_ep
                        if not acc_name:
                            continue
                        dep_url = _validate_http_url(
                            f"{ARM_BASE_URL}/subscriptions/{sub_id}/resourceGroups/{rg_name}"
                            f"/providers/Microsoft.CognitiveServices/accounts/{acc_name}"
                            "/deployments?api-version=2023-05-01"
                        )
                        dreq = urllib.request.Request(
                            dep_url,
                            headers={
                                "Authorization": f"Bearer {arm_token}",
                                "Accept": "application/json",
                            },
                            method="GET",
                        )
                        with urllib.request.urlopen(dreq, timeout=8) as dresp:
                            djson = json.loads(dresp.read().decode("utf-8"))
                            for ditem in djson.get("value") or []:
                                if not isinstance(ditem, dict):
                                    continue
                                dname = str(ditem.get("name") or "").strip()
                                dprops = ditem.get("properties") or {}
                                prov_st = str(dprops.get("provisioningState") or "Succeeded")
                                m_obj = dprops.get("model") or {}
                                m_name = str(m_obj.get("name") or "").strip()
                                m_ver = str(m_obj.get("version") or "").strip()
                                m_fmt = str(m_obj.get("format") or "").lower()
                                sku_obj = ditem.get("sku") or {}
                                sku_name = str(sku_obj.get("name") or "GlobalStandard")
                                raw_cap = sku_obj.get("capacity")
                                cap_k = int(raw_cap) if raw_cap is not None else 10
                                ok_states = ("succeeded", "updating", "creating")
                                is_chat = (
                                    dname
                                    and "embed" not in m_name.lower()
                                    and m_fmt in ("", "openai")
                                    and prov_st.lower() in ok_states
                                )
                                if is_chat:
                                    discovered_deps.append(
                                        {
                                            "deployment": dname,
                                            "model": m_name,
                                            "version": m_ver,
                                            "sku": sku_name,
                                            "capacity_k_tpm": cap_k,
                                        }
                                    )
                        if discovered_deps:
                            found_acc_name = acc_name
                            found_acc_loc = acc_loc or found_acc_loc
                            break
            except (OSError, ValueError, KeyError, TypeError, urllib.error.URLError) as exc:
                logger.debug("Découverte ARM CognitiveServices deployments ignorée : %s", exc)

    if found_acc_name:
        _llm_runtime_cache["account_name"] = found_acc_name
    if found_acc_loc:
        _llm_runtime_cache["account_location"] = found_acc_loc

    preferred_dep = env_dep or "agent-arbitrage-auditor"
    underlying_mod = ""
    preferred_cap_k = int(_llm_runtime_cache.get("capacity_k_tpm") or 10)
    if discovered_deps:
        dep_names = [str(d["deployment"]) for d in discovered_deps]
        if env_dep and env_dep in dep_names:
            preferred_dep = env_dep
        elif "agent-arbitrage-auditor" in dep_names:
            preferred_dep = "agent-arbitrage-auditor"
        else:
            preferred_dep = dep_names[0]
        for d in discovered_deps:
            if d["deployment"] == preferred_dep:
                underlying_mod = str(d.get("model") or "")
                preferred_cap_k = int(d.get("capacity_k_tpm") or 0)
                break

    if endpoint:
        _llm_runtime_cache["endpoint"] = endpoint
        os.environ.setdefault("AZURE_OPENAI_ENDPOINT", endpoint)
    if preferred_dep:
        _llm_runtime_cache["preferred_deployment"] = preferred_dep
        _llm_runtime_cache["underlying_model"] = underlying_mod
        _llm_runtime_cache["capacity_k_tpm"] = preferred_cap_k
        _llm_runtime_cache["deployments"] = discovered_deps
        if discovered_deps and preferred_cap_k <= 0:
            _llm_runtime_cache["local_fallback_active"] = True
            _llm_runtime_cache["local_fallback_reason"] = (
                f"Capacité à 0 TPM sur '{preferred_dep}' — Mode Local (Sans IA) actif"
            )
        elif (
            preferred_cap_k > 0
            and float(_llm_runtime_cache.get("tpm_exhausted_until") or 0.0) <= time.time()
        ):
            _llm_runtime_cache["local_fallback_active"] = False
            _llm_runtime_cache["local_fallback_reason"] = ""
        os.environ["AZURE_OPENAI_DEPLOYMENT"] = preferred_dep
        os.environ["AZURE_OPENAI_DEPLOYMENT_NAME"] = preferred_dep

        main_mod = sys.modules.get("main")
        if main_mod is not None:
            for attr_name in (
                "AZURE_OPENAI_DEPLOYMENT",
                "AZURE_OPENAI_DEPLOYMENT_NAME",
                "DEFAULT_LLM_DEPLOYMENT",
            ):
                if hasattr(main_mod, attr_name):
                    cur_v = str(getattr(main_mod, attr_name) or "").strip()
                    valid_set = {str(d["deployment"]) for d in discovered_deps}
                    if not cur_v or (discovered_deps and cur_v not in valid_set):
                        setattr(main_mod, attr_name, preferred_dep)

        if discovered_deps:
            valid_dep_names = {str(d["deployment"]) for d in discovered_deps}
            container = _get_cosmos_container_sync()
            if container is not None:
                sql_gov = (
                    "SELECT * FROM c WHERE c.id IN ('SYSTEM_GOVERNANCE', 'SYSTEM_HEARTBEAT')"
                )
                try:
                    gdocs = list(
                        container.query_items(
                            query=sql_gov,
                            enable_cross_partition_query=True,
                        )
                    )
                    for gdoc in gdocs:
                        if not isinstance(gdoc, dict):
                            continue
                        saved_mod = str(gdoc.get("llm_model") or "").strip()
                        if saved_mod and saved_mod not in valid_dep_names:
                            upd = dict(gdoc)
                            upd["llm_model"] = preferred_dep
                            container.upsert_item(upd)
                except (AzureError, OSError, ValueError, TypeError) as exc:
                    logger.debug("Réparation Cosmos llm_model ignorée : %s", exc)

    return {
        "endpoint": endpoint,
        "account_name": found_acc_name,
        "account_location": found_acc_loc,
        "resource_group": found_rg,
        "preferred_deployment": preferred_dep,
        "underlying_model": underlying_mod,
        "capacity_k_tpm": preferred_cap_k,
        "deployments": discovered_deps,
    }


def _build_foundry_deploy_cli_command(
    rg_name: str,
    account_name: str,
    dep_name: str,
    model_name: str,
    capacity_k: int = 10,
) -> str:
    """Génère la commande Azure CLI exacte pour déployer un modèle de test dans Foundry."""
    safe_rg = rg_name or "rg-tourcontrole-prod"
    safe_acc = account_name or "<VOTRE_COMPTE_FOUNDRY>"
    is_known = model_name.startswith(("gpt-", "o1", "o3", "o4"))
    clean_mod = model_name if is_known else "gpt-4o-mini"
    default_ver = "2024-07-18" if clean_mod == "gpt-4o-mini" else "2025-04-14"
    return (
        f'az cognitiveservices account deployment create -g "{safe_rg}" -n "{safe_acc}" '
        f'--deployment-name "{dep_name}" --model-name "{clean_mod}" '
        f'--model-version "{default_ver}" --model-format "OpenAI" '
        f'--sku-name "GlobalStandard" --sku-capacity {max(1, capacity_k)}'
    )


def _provision_foundry_deployment_arm_sync(
    dep_name: str,
    model_name: str,
    capacity_k: int = 10,
) -> dict[str, Any]:
    """Tente de déployer à chaud un modèle de test dans Azure AI Foundry via ARM."""
    arm_token = _acquire_arm_bearer_token_sync()
    if not arm_token:
        return {"ok": False, "reason": "Jeton Managed Identity ARM indisponible."}

    disc = _discover_and_repair_openai_deployment_sync(force=False)
    sub_id = str(_llm_runtime_cache.get("subscription_id") or "")
    rg_name = str(disc.get("resource_group") or "rg-tourcontrole-prod")
    if not sub_id:
        sub_id, rg_name = _resolve_subscription_and_rg_sync(arm_token)
    acc_name = str(disc.get("account_name") or "").strip()
    acc_loc = str(disc.get("account_location") or "swedencentral").strip()

    if not sub_id or not acc_name:
        return {"ok": False, "reason": "Compte Azure AI Foundry non détecté via ARM."}

    clean_model = (
        model_name
        if model_name.startswith(("gpt-", "o1", "o3", "o4"))
        else "gpt-4o-mini"
    )
    resolved_ver = ""
    loc_enc = urllib.parse.quote(acc_loc.replace(" ", "").lower(), safe="")
    cat_url = _validate_http_url(
        f"{ARM_BASE_URL}/subscriptions/{sub_id}/providers/Microsoft.CognitiveServices"
        f"/locations/{loc_enc}/models?api-version=2023-05-01"
    )
    cat_req = urllib.request.Request(
        cat_url,
        headers={"Authorization": f"Bearer {arm_token}", "Accept": "application/json"},
        method="GET",
    )
    try:
        with urllib.request.urlopen(cat_req, timeout=8) as cresp:
            cdata = json.loads(cresp.read().decode("utf-8"))
            versions: list[str] = []
            for item in cdata.get("value") or []:
                m_info = (item.get("model") or {}) if isinstance(item, dict) else {}
                if (
                    str(m_info.get("name") or "") == clean_model
                    and str(m_info.get("format") or "").lower() == "openai"
                    and m_info.get("version")
                ):
                    versions.append(str(m_info["version"]))
            if versions:
                resolved_ver = max(versions)
    except (OSError, ValueError, KeyError, TypeError, urllib.error.URLError) as exc:
        logger.debug("Catalogue régional CognitiveServices ignoré : %s", exc)

    if not resolved_ver:
        fallback_versions = {
            "gpt-4o-mini": "2024-07-18",
            "gpt-4o": "2024-11-20",
            "gpt-4.1-mini": "2025-04-14",
            "gpt-4.1": "2025-04-14",
            "gpt-5-mini": "2025-08-07",
        }
        resolved_ver = fallback_versions.get(clean_model, "2024-07-18")

    dep_enc = urllib.parse.quote(dep_name, safe="")
    put_url = _validate_http_url(
        f"{ARM_BASE_URL}/subscriptions/{sub_id}/resourceGroups/{rg_name}"
        f"/providers/Microsoft.CognitiveServices/accounts/{acc_name}"
        f"/deployments/{dep_enc}?api-version=2023-05-01"
    )
    last_err = ""
    for sku_candidate in ("GlobalStandard", "DataZoneStandard", "Standard"):
        for cap_try in (max(1, capacity_k), 1):
            body_bytes = json.dumps(
                {
                    "sku": {"name": sku_candidate, "capacity": cap_try},
                    "properties": {
                        "model": {
                            "format": "OpenAI",
                            "name": clean_model,
                            "version": resolved_ver,
                        }
                    },
                }
            ).encode("utf-8")
            preq = urllib.request.Request(
                put_url,
                data=body_bytes,
                headers={
                    "Authorization": f"Bearer {arm_token}",
                    "Content-Type": "application/json",
                    "Accept": "application/json",
                },
                method="PUT",
            )
            try:
                with urllib.request.urlopen(preq, timeout=22) as presp:
                    if presp.status in (200, 201, 202):
                        return {
                            "ok": True,
                            "deployment": dep_name,
                            "model": clean_model,
                            "version": resolved_ver,
                            "sku": sku_candidate,
                            "capacity_k_tpm": cap_try,
                        }
            except urllib.error.HTTPError as http_err:
                err_txt = ""
                try:
                    err_txt = http_err.read().decode("utf-8", errors="ignore")[:260]
                except (OSError, ValueError):
                    err_txt = ""
                last_err = f"HTTP {http_err.code}: {err_txt[:180]}"
                if http_err.code in (401, 403):
                    return {
                        "ok": False,
                        "rbac_missing": True,
                        "reason": (
                            "Droit RBAC 'Cognitive Services OpenAI Contributor' requis sur "
                            f"'{acc_name}' pour déployer depuis le portail (utilisez le bouton "
                            "Copier commande Azure CLI ci-dessous)."
                        ),
                    }
                if "insufficientquota" in err_txt.lower() or "quota" in err_txt.lower():
                    continue
                break
            except (OSError, ValueError, urllib.error.URLError) as exc:
                last_err = str(exc)
                break

    return {"ok": False, "reason": last_err or "Échec création déploiement ARM."}


def _invoke_azure_openai_chat_sync(
    endpoint: str,
    deployment_name: str,
    system_msg: str,
    user_msg: str,
    *,
    underlying_hint: str = "",
) -> dict[str, Any]:
    """Appelle Azure OpenAI Chat Completions avec suivi temps réel du quota TPM."""
    clean_ep = endpoint.rstrip("/")
    api_key = (os.getenv("AZURE_OPENAI_API_KEY") or os.getenv("OPENAI_API_KEY") or "").strip()
    has_key = bool(api_key and api_key.lower() != "none")
    bearer_tok = "" if has_key else _acquire_cognitiveservices_token_sync()

    if not has_key and not bearer_tok:
        return {"ok": False, "reason": "openai_credentials_missing"}

    model_check = f"{deployment_name} {underlying_hint}".lower()
    is_reasoning = any(k in model_check for k in ("gpt-5", "o1", "o3", "o4"))
    max_comp = 1100 if is_reasoning else 900

    payload_variants: list[dict[str, Any]] = [
        {
            "messages": [
                {"role": "system", "content": system_msg},
                {"role": "user", "content": user_msg},
            ],
            "max_completion_tokens": max_comp,
        },
        {
            "messages": [
                {"role": "system", "content": system_msg},
                {"role": "user", "content": user_msg},
            ],
            "max_tokens": 550,
            "temperature": 0.2,
        },
    ]

    auth_modes: list[dict[str, str]] = []
    if has_key:
        auth_modes.append({"api-key": api_key})
    if bearer_tok or not has_key:
        tok_now = bearer_tok or _acquire_cognitiveservices_token_sync()
        if tok_now:
            auth_modes.append({"Authorization": f"Bearer {tok_now}"})

    last_err = ""
    hit_content_filter = False
    started_t = time.time()

    for auth_hdr in auth_modes:
        for api_ver in OPENAI_API_VERSIONS:
            dep_enc = urllib.parse.quote(deployment_name, safe="")
            url = _validate_http_url(
                f"{clean_ep}/openai/deployments/{dep_enc}/chat/completions"
                f"?api-version={api_ver}"
            )
            for body_dict in payload_variants:
                raw_bytes = json.dumps(body_dict).encode("utf-8")
                hdrs = {
                    "Content-Type": "application/json",
                    "Accept": "application/json",
                    **auth_hdr,
                }
                req = urllib.request.Request(url, data=raw_bytes, headers=hdrs, method="POST")
                try:
                    with urllib.request.urlopen(req, timeout=18) as resp:
                        rem_hdr = resp.headers.get("x-ratelimit-remaining-tokens")
                        lim_hdr = resp.headers.get("x-ratelimit-limit-tokens")
                        if rem_hdr is not None and str(rem_hdr).strip().isdigit():
                            _llm_runtime_cache["remaining_tokens"] = int(str(rem_hdr).strip())
                        if lim_hdr is not None and str(lim_hdr).strip().isdigit():
                            _llm_runtime_cache["limit_tokens"] = int(str(lim_hdr).strip())

                        resp_json = json.loads(resp.read().decode("utf-8"))
                        choices = resp_json.get("choices") or []
                        msg_obj = (choices[0].get("message") or {}) if choices else {}
                        content = str(msg_obj.get("content") or "").strip()
                        finish_reason = (
                            str(choices[0].get("finish_reason") or "") if choices else ""
                        )
                        if finish_reason == "content_filter":
                            hit_content_filter = True
                            last_err = "content_filter"
                            break
                        if not content:
                            last_err = "empty_completion_content"
                            continue

                        was_fallback = bool(_llm_runtime_cache.get("local_fallback_active"))
                        _llm_runtime_cache["tpm_exhausted_until"] = 0.0
                        _llm_runtime_cache["local_fallback_active"] = False
                        _llm_runtime_cache["local_fallback_reason"] = ""
                        _llm_runtime_cache["last_llm_call_ts"] = time.time()
                        if was_fallback:
                            _persist_llm_tpm_state_in_cosmos_sync(
                                exhausted_until=0.0,
                                fallback_active=False,
                                reason="",
                            )

                        usage = resp_json.get("usage") or {}
                        p_tok = int(usage.get("prompt_tokens") or 340)
                        c_tok = int(usage.get("completion_tokens") or 120)
                        t_tok = int(usage.get("total_tokens") or (p_tok + c_tok))
                        latency_ms = max(1, round((time.time() - started_t) * 1000))
                        actual_model = str(
                            resp_json.get("model") or underlying_hint or deployment_name
                        )
                        return {
                            "ok": True,
                            "content": content,
                            "deployment": deployment_name,
                            "model_name": actual_model,
                            "prompt_tokens": p_tok,
                            "completion_tokens": c_tok,
                            "total_tokens": t_tok,
                            "remaining_tokens": _llm_runtime_cache.get("remaining_tokens"),
                            "limit_tokens": _llm_runtime_cache.get("limit_tokens"),
                            "latency_ms": latency_ms,
                            "api_version": api_ver,
                        }
                except urllib.error.HTTPError as http_err:
                    err_body = ""
                    try:
                        err_body = http_err.read().decode("utf-8", errors="ignore")[:420]
                    except (OSError, ValueError):
                        err_body = ""
                    last_err = f"HTTP {http_err.code}: {err_body[:180]}"
                    low_err = err_body.lower()

                    is_tpm_limit = (
                        http_err.code == 429
                        or "ratelimit" in low_err
                        or "rate limit" in low_err
                        or "tokens per minute" in low_err
                        or "insufficientquota" in low_err
                    )
                    if is_tpm_limit:
                        retry_hdr = (
                            http_err.headers.get("Retry-After") if http_err.headers else None
                        )
                        sec_m = re.search(r"(\d+)\s*second", err_body, flags=re.IGNORECASE)
                        if retry_hdr and str(retry_hdr).strip().isdigit():
                            retry_sec = int(str(retry_hdr).strip())
                        elif sec_m:
                            retry_sec = int(sec_m.group(1))
                        else:
                            retry_sec = 45
                        retry_sec = max(5, min(180, retry_sec))
                        exhaust_until = time.time() + retry_sec
                        reason_msg = (
                            f"Quota TPM épuisé sur '{deployment_name}' "
                            f"(HTTP 429 — Mode Local Sans IA pendant ~{retry_sec}s)"
                        )
                        _llm_runtime_cache["tpm_exhausted_until"] = exhaust_until
                        _llm_runtime_cache["remaining_tokens"] = 0
                        _llm_runtime_cache["local_fallback_active"] = True
                        _llm_runtime_cache["local_fallback_reason"] = reason_msg
                        _persist_llm_tpm_state_in_cosmos_sync(
                            exhausted_until=exhaust_until,
                            fallback_active=True,
                            reason=reason_msg,
                        )
                        return {
                            "ok": False,
                            "tpm_exhausted": True,
                            "retry_after_sec": retry_sec,
                            "reason": reason_msg,
                        }

                    if "content_filter" in low_err or "content management policy" in low_err:
                        hit_content_filter = True
                        return {
                            "ok": False,
                            "content_filtered": True,
                            "reason": "content_filter",
                        }
                    if http_err.code == 404 and "deploymentnotfound" in low_err:
                        return {
                            "ok": False,
                            "deployment_not_found": True,
                            "reason": f"DeploymentNotFound:{deployment_name}",
                        }
                    if http_err.code in (401, 403):
                        break
                    if http_err.code == 400 and (
                        "max_tokens" in low_err
                        or "max_completion_tokens" in low_err
                        or "temperature" in low_err
                    ):
                        continue
                    break
                except (OSError, ValueError, KeyError, TypeError, urllib.error.URLError) as exc:
                    last_err = str(exc)
                    break

    return {
        "ok": False,
        "content_filtered": hit_content_filter,
        "reason": last_err or "openai_call_failed",
    }


def get_llm_tpm_status_sync() -> dict[str, Any]:
    """Retourne l'état temps réel du quota TPM, des déploiements Foundry et du Mode Local."""
    if float(_llm_runtime_cache.get("last_discovery_ts", 0.0)) == 0.0:
        _discover_and_repair_openai_deployment_sync(force=False)

    now_t = time.time()
    exhausted_until = float(_llm_runtime_cache.get("tpm_exhausted_until") or 0.0)
    rem_sec = max(0, round(exhausted_until - now_t))

    if rem_sec == 0 and exhausted_until > 0.0:
        _llm_runtime_cache["tpm_exhausted_until"] = 0.0
        _llm_runtime_cache["local_fallback_active"] = False
        _llm_runtime_cache["local_fallback_reason"] = ""
        if _llm_runtime_cache.get("remaining_tokens") == 0:
            _llm_runtime_cache["remaining_tokens"] = None

    cap_k = int(_llm_runtime_cache.get("capacity_k_tpm") or 10)
    limit_tok = _llm_runtime_cache.get("limit_tokens")
    eff_limit = int(limit_tok) if limit_tok is not None else max(0, cap_k * 1000)
    rem_tok = _llm_runtime_cache.get("remaining_tokens")
    is_zero_cap = bool(_llm_runtime_cache.get("deployments")) and cap_k <= 0
    tpm_exhausted = bool(rem_sec > 0 or is_zero_cap)
    local_active = bool(tpm_exhausted or _llm_runtime_cache.get("local_fallback_active"))

    return {
        "deployment": str(_llm_runtime_cache.get("preferred_deployment") or ""),
        "underlying_model": str(_llm_runtime_cache.get("underlying_model") or ""),
        "account_name": str(_llm_runtime_cache.get("account_name") or ""),
        "account_location": str(_llm_runtime_cache.get("account_location") or ""),
        "resource_group": str(
            _llm_runtime_cache.get("resource_group") or "rg-tourcontrole-prod"
        ),
        "capacity_k_tpm": cap_k,
        "limit_tokens": eff_limit,
        "remaining_tokens": 0 if tpm_exhausted else rem_tok,
        "tpm_exhausted": tpm_exhausted,
        "retry_after_sec": rem_sec,
        "local_mode_active": local_active,
        "reason": str(_llm_runtime_cache.get("local_fallback_reason") or ""),
        "deployments": list(_llm_runtime_cache.get("deployments") or []),
    }


def validate_or_activate_foundry_model_sync(req: LlmValidateActivateRequest) -> dict[str, Any]:
    """Valide par Canary Check (ou déploie à la demande) un modèle dans Azure AI Foundry."""
    candidate = str(req.model_name or "").strip()
    if not candidate:
        raise HTTPException(status_code=400, detail="Nom du déploiement Foundry manquant.")

    disc = _discover_and_repair_openai_deployment_sync(force=True)
    endpoint = str(disc.get("endpoint") or os.getenv("AZURE_OPENAI_ENDPOINT") or "").strip()
    deployments = list(disc.get("deployments") or [])
    acc_name = str(disc.get("account_name") or "")
    rg_name = str(disc.get("resource_group") or "rg-tourcontrole-prod")

    if not endpoint:
        raise HTTPException(
            status_code=503,
            detail="Endpoint Azure OpenAI / Foundry non configuré sur ce conteneur.",
        )

    target_dep = candidate
    target_underlying = ""
    target_cap_k = int(disc.get("capacity_k_tpm") or 10)
    resolved_from_alias = False
    found_in_arm = False

    for d in deployments:
        d_name = str(d.get("deployment") or "")
        if d_name.lower() == candidate.lower():
            target_dep = d_name
            target_underlying = str(d.get("model") or "")
            target_cap_k = int(d.get("capacity_k_tpm") or 10)
            found_in_arm = True
            break

    if not found_in_arm:
        for d in deployments:
            m_name = str(d.get("model") or "")
            if m_name and m_name.lower() == candidate.lower():
                target_dep = str(d["deployment"])
                target_underlying = m_name
                target_cap_k = int(d.get("capacity_k_tpm") or 10)
                resolved_from_alias = True
                found_in_arm = True
                break

    provision_note = ""
    if not found_in_arm and req.auto_deploy_if_missing:
        prov = _provision_foundry_deployment_arm_sync(
            dep_name=candidate,
            model_name=candidate,
            capacity_k=req.capacity_k_tpm,
        )
        if prov.get("ok"):
            disc = _discover_and_repair_openai_deployment_sync(force=True)
            deployments = list(disc.get("deployments") or [])
            target_dep = str(prov.get("deployment") or candidate)
            target_underlying = str(prov.get("model") or candidate)
            target_cap_k = int(prov.get("capacity_k_tpm") or req.capacity_k_tpm)
            found_in_arm = True
            provision_note = (
                f"Déploiement '{target_dep}' ({target_underlying} • {target_cap_k}K TPM) "
                "créé automatiquement dans Foundry."
            )
        else:
            cli_cmd = _build_foundry_deploy_cli_command(
                rg_name=rg_name,
                account_name=acc_name,
                dep_name=candidate,
                model_name=candidate,
                capacity_k=req.capacity_k_tpm,
            )
            raise HTTPException(
                status_code=403 if prov.get("rbac_missing") else 400,
                detail={
                    "reason": str(prov.get("reason") or "Création ARM refusée."),
                    "deployment_missing": True,
                    "requested_model": candidate,
                    "account_name": acc_name,
                    "resource_group": rg_name,
                    "available_deployments": deployments,
                    "cli_command": cli_cmd,
                },
            )

    canary = _invoke_azure_openai_chat_sync(
        endpoint=endpoint,
        deployment_name=target_dep,
        system_msg="Tu es une sonde de disponibilité Canary.",
        user_msg="Réponds uniquement OK.",
        underlying_hint=target_underlying,
    )

    if canary.get("tpm_exhausted"):
        raise HTTPException(
            status_code=429,
            detail={
                "reason": str(canary.get("reason") or "Quota TPM épuisé (HTTP 429)."),
                "tpm_exhausted": True,
                "retry_after_sec": int(canary.get("retry_after_sec") or 45),
                "available_deployments": deployments,
            },
        )

    if not canary.get("ok"):
        is_not_found = bool(canary.get("deployment_not_found")) or (
            deployments and not found_in_arm
        )
        avail_txt = (
            ", ".join(
                f"{d['deployment']} ({d.get('model') or 'OpenAI'} • "
                f"{d.get('capacity_k_tpm', 10)}K TPM)"
                for d in deployments
            )
            if deployments
            else "aucun déploiement détecté"
        )
        cli_cmd = _build_foundry_deploy_cli_command(
            rg_name=rg_name,
            account_name=acc_name,
            dep_name=candidate,
            model_name=candidate,
            capacity_k=req.capacity_k_tpm,
        )
        err_msg = (
            f"Le déploiement '{candidate}' n'existe pas dans votre compte Foundry "
            f"'{acc_name or 'Azure OpenAI'}' (404). Déploiement(s) actif(s) : {avail_txt}."
            if is_not_found
            else f"Échec Canary sur '{target_dep}' : {canary.get('reason')}"
        )
        raise HTTPException(
            status_code=404 if is_not_found else 400,
            detail={
                "reason": err_msg,
                "deployment_missing": is_not_found,
                "requested_model": candidate,
                "account_name": acc_name,
                "resource_group": rg_name,
                "available_deployments": deployments,
                "cli_command": cli_cmd,
            },
        )

    _llm_runtime_cache["preferred_deployment"] = target_dep
    _llm_runtime_cache["underlying_model"] = str(
        canary.get("model_name") or target_underlying or target_dep
    )
    _llm_runtime_cache["capacity_k_tpm"] = target_cap_k
    os.environ["AZURE_OPENAI_DEPLOYMENT"] = target_dep
    os.environ["AZURE_OPENAI_DEPLOYMENT_NAME"] = target_dep

    main_mod = sys.modules.get("main")
    if main_mod is not None:
        for attr_name in (
            "AZURE_OPENAI_DEPLOYMENT",
            "AZURE_OPENAI_DEPLOYMENT_NAME",
            "DEFAULT_LLM_DEPLOYMENT",
        ):
            if hasattr(main_mod, attr_name):
                setattr(main_mod, attr_name, target_dep)

    _persist_llm_tpm_state_in_cosmos_sync(
        exhausted_until=0.0,
        fallback_active=False,
        reason="",
        active_model=target_dep,
    )

    return {
        "status": "ok",
        "model": target_dep,
        "requested_model": candidate,
        "resolved_from_alias": resolved_from_alias,
        "underlying_model": _llm_runtime_cache["underlying_model"],
        "capacity_k_tpm": target_cap_k,
        "limit_tokens": canary.get("limit_tokens") or (target_cap_k * 1000),
        "remaining_tokens": canary.get("remaining_tokens"),
        "latency_ms": canary.get("latency_ms"),
        "endpoint_used": "Azure AI Foundry",
        "provision_note": provision_note,
        "available_deployments": deployments,
    }


def arbitrate_incident_with_foundry_sync(req: LlmFallbackArbitrateRequest) -> dict[str, Any]:
    """Exécute la synthèse des 4 agents IA sur Foundry ou signale le Mode Local / Quota TPM."""
    disc = _discover_and_repair_openai_deployment_sync()
    endpoint = str(disc.get("endpoint") or os.getenv("AZURE_OPENAI_ENDPOINT") or "").strip()
    candidates: list[tuple[str, str]] = []
    if disc.get("preferred_deployment"):
        candidates.append(
            (str(disc["preferred_deployment"]), str(disc.get("underlying_model") or ""))
        )
    for d in disc.get("deployments") or []:
        if isinstance(d, dict) and d.get("deployment"):
            pair = (str(d["deployment"]), str(d.get("model") or ""))
            if pair not in candidates:
                candidates.append(pair)
    if not candidates:
        for fallback_dep in (
            "agent-arbitrage-auditor",
            "gpt-5-mini",
            "gpt-4.1-mini",
            "gpt-4o-mini",
        ):
            candidates.append((fallback_dep, ""))

    hitl_txt = (
        "Requise (escalade superviseur 4-yeux)"
        if req.requires_hitl
        else "Non requise (résolution autonome)"
    )
    dom_up = str(req.domain_key or "FRET").strip().upper()
    routing_lbl = NON_ROAD_DOMAIN_LABELS.get(dom_up, "Routage Azure Maps")
    reg_agent_lbl = (
        "Agent Réglementation RSE"
        if dom_up in RSE_APPLICABLE_DOMAINS
        else "Agent Conformité Métier"
    )
    base_sys_prompt = (
        req.supervisor_prompt.strip()
        if req.supervisor_prompt and len(req.supervisor_prompt.strip()) > 20
        else (
            f"Tu es le Superviseur Multi-Agents LangGraph d'une Tour de Contrôle ({dom_up}) "
            f"(Agent {routing_lbl}, {reg_agent_lbl}, Agent Escale/Site et Agent "
            "Financier SLA). Rédige en français une synthèse opérationnelle concise (3 à 4 "
            "phrases maximum, sans Markdown lourd), actionnable et cohérente avec les chiffres "
            "fournis. Ne mentionne jamais de données personnelles, utilise uniquement le "
            "matricule pseudonymisé fourni (DRV/PIL/CAP/TECH/AGT/LIV/DEP/PCC)."
        )
    )

    def _build_user_prompt(inc_txt: str, voice_txt: str, note_txt: str) -> str:
        eta_lbl = req.eta_calculated or "N/A"
        bd_lbl = req.eta_breakdown or "Calcul itinéraire direct"
        sec, tid, drv = req.domain_key, req.truck_id, req.driver_token
        ax, wh, prio = req.axis, req.warehouse_id, req.priority
        cargo, dly, cost = req.cargo_type, req.delay_minutes, req.cost_eur
        lines = [
            f"Secteur: {sec} | Véhicule: {tid} | Conducteur RGPD: {drv}",
            f"Corridor: {ax} | Destination: {wh} | Priorité: P{prio}",
            f"Cargaison: {cargo} | Retard: +{dly} min | ETA recalculée: {eta_lbl}",
            f"Détail routier Azure Maps: {bd_lbl}",
            f"Motif incident: {inc_txt or 'Anomalie signalée'}",
            f"Message radio conducteur: {voice_txt or 'Aucun message vocal'}",
            f"Consigne quai / site: {note_txt or 'Aucune note de quai'}",
            f"Enjeu financier SLA calculé: {cost:.0f} € | Validation humaine: {hitl_txt}",
            "Fournis la recommandation consolidée des 4 agents IA avec l'impact SLA exact.",
        ]
        return "\n".join(lines)

    prompt_used = _build_user_prompt(
        req.incident_reason,
        req.driver_voice_transcript,
        req.warehouse_text_note,
    )
    sanitized_retry_used = False
    llm_out: dict[str, Any] = {"ok": False, "reason": "endpoint_missing"}

    if endpoint:
        for dep_name, mod_hint in candidates:
            llm_out = _invoke_azure_openai_chat_sync(
                endpoint=endpoint,
                deployment_name=dep_name,
                system_msg=base_sys_prompt,
                user_msg=prompt_used,
                underlying_hint=mod_hint,
            )
            if llm_out.get("ok") or llm_out.get("tpm_exhausted"):
                break
            if llm_out.get("content_filtered"):
                sanitized_retry_used = True
                safe_inc = _sanitize_text_for_content_safety(req.incident_reason)
                safe_voice = _sanitize_text_for_content_safety(req.driver_voice_transcript)
                safe_note = _sanitize_text_for_content_safety(req.warehouse_text_note)
                prompt_used = _build_user_prompt(safe_inc, safe_voice, safe_note)
                llm_out = _invoke_azure_openai_chat_sync(
                    endpoint=endpoint,
                    deployment_name=dep_name,
                    system_msg=base_sys_prompt,
                    user_msg=prompt_used,
                    underlying_hint=mod_hint,
                )
                if llm_out.get("ok") or llm_out.get("tpm_exhausted"):
                    break
            if llm_out.get("deployment_not_found"):
                continue

    now_iso = datetime.now(UTC).isoformat()
    container = _get_cosmos_container_sync()

    if llm_out.get("ok"):
        decision_txt = _reconcile_foundry_decision_text(
            str(llm_out["content"]).strip(),
            requires_hitl=bool(req.requires_hitl),
            delay_minutes=int(req.delay_minutes or 0),
            cost_eur=float(req.cost_eur or 0.0),
            domain_key=dom_up,
        )
        if container is not None:
            try:
                docs = list(
                    container.query_items(
                        query="SELECT * FROM c WHERE c.id = @tid OR c.truck_id = @tid",
                        parameters=[{"name": "@tid", "value": req.truck_id}],
                        enable_cross_partition_query=True,
                    )
                )
                skip_prefixes = ("HIST-", "ROUTE-CACHE", "SYSTEM", "RBAC", "DOMAIN")
                for doc in docs:
                    if not isinstance(doc, dict):
                        continue
                    doc_id = str(doc.get("id") or "")
                    if doc_id.startswith(skip_prefixes):
                        continue
                    upd = dict(doc)
                    upd["decision"] = decision_txt
                    upd["arbitration_summary"] = decision_txt
                    upd["model_name"] = str(
                        llm_out.get("model_name") or llm_out.get("deployment")
                    )
                    upd["prompt_tokens"] = int(llm_out.get("prompt_tokens") or 0)
                    upd["completion_tokens"] = int(llm_out.get("completion_tokens") or 0)
                    upd["total_tokens"] = int(llm_out.get("total_tokens") or 0)
                    upd["llm_latency_ms"] = int(llm_out.get("latency_ms") or 0)
                    upd["llm_prompt_sent"] = prompt_used
                    upd["llm_raw_response"] = decision_txt
                    upd["local_mode_active"] = False
                    upd["tpm_exhausted"] = False
                    upd["cost"] = float(req.cost_eur)
                    upd["cost_eur"] = float(req.cost_eur)
                    upd["requires_human"] = bool(req.requires_hitl)
                    upd["requires_hitl"] = bool(req.requires_hitl)
                    upd["updated_at"] = now_iso
                    container.upsert_item(upd)
            except (AzureError, OSError, ValueError, TypeError) as exc:
                logger.debug("Mise à jour Cosmos post-arbitrage LLM ignorée : %s", exc)

        return {
            "status": "ok",
            "decision": decision_txt,
            "deployment_used": llm_out.get("deployment"),
            "model_name": llm_out.get("model_name"),
            "prompt_tokens": llm_out.get("prompt_tokens"),
            "completion_tokens": llm_out.get("completion_tokens"),
            "total_tokens": llm_out.get("total_tokens"),
            "remaining_tokens": llm_out.get("remaining_tokens"),
            "limit_tokens": llm_out.get("limit_tokens"),
            "llm_latency_ms": llm_out.get("latency_ms"),
            "llm_prompt_sent": prompt_used,
            "llm_raw_response": decision_txt,
            "content_safety_adapted": sanitized_retry_used,
            "tpm_exhausted": False,
            "local_mode_active": False,
        }

    now_ep = time.time()
    exhaust_ep = float(_llm_runtime_cache.get("tpm_exhausted_until") or 0.0)
    is_tpm_out = bool(llm_out.get("tpm_exhausted")) or (now_ep < exhaust_ep)
    retry_s = int(
        llm_out.get("retry_after_sec")
        or (max(5, round(exhaust_ep - now_ep)) if now_ep < exhaust_ep else 45)
    )
    fallback_reason = str(llm_out.get("reason") or "Modèle LLM indisponible")
    _llm_runtime_cache["local_fallback_active"] = True
    _llm_runtime_cache["local_fallback_reason"] = fallback_reason

    mode_tag = (
        f"[MODE LOCAL SANS IA — QUOTA TPM ÉPUISÉ (reprise auto ~{retry_s}s)]"
        if is_tpm_out
        else "[MODE LOCAL SANS IA — REPLI DÉTERMINISTE (0 token)]"
    )
    hitl_short = "Requise" if req.requires_hitl else "Non requise"
    coherent_fallback = (
        f"{mode_tag} {routing_lbl} et calcul SLA ({dom_up}) maintenus : "
        f"Incident « {req.incident_reason or 'Aléa critique'} » sur {req.axis} "
        f"(+{req.delay_minutes} min, ETA {req.eta_calculated or 'recalculée'}). "
        f"Enjeu financier SLA évalué à {req.cost_eur:.0f} €. "
        f"Validation humaine superviseur : {hitl_short}."
    )

    if container is not None:
        try:
            docs = list(
                container.query_items(
                    query="SELECT * FROM c WHERE c.id = @tid OR c.truck_id = @tid",
                    parameters=[{"name": "@tid", "value": req.truck_id}],
                    enable_cross_partition_query=True,
                )
            )
            skip_prefixes = ("HIST-", "ROUTE-CACHE", "SYSTEM", "RBAC", "DOMAIN")
            for doc in docs:
                if not isinstance(doc, dict):
                    continue
                doc_id = str(doc.get("id") or "")
                if doc_id.startswith(skip_prefixes):
                    continue
                upd = dict(doc)
                upd["decision"] = coherent_fallback
                upd["arbitration_summary"] = coherent_fallback
                upd["model_name"] = "local-rules-0-token"
                upd["total_tokens"] = 0
                upd["local_mode_active"] = True
                upd["tpm_exhausted"] = is_tpm_out
                upd["updated_at"] = now_iso
                container.upsert_item(upd)
        except (AzureError, OSError, ValueError, TypeError) as exc:
            logger.debug("Mise à jour Cosmos repli local ignorée : %s", exc)

    return {
        "status": "fallback_local_tpm" if is_tpm_out else "fallback_coherent",
        "tpm_exhausted": is_tpm_out,
        "local_mode_active": True,
        "retry_after_sec": retry_s if is_tpm_out else 0,
        "reason": fallback_reason,
        "decision": coherent_fallback,
        "total_tokens": 0,
    }


def _patch_main_module_autopause_constants() -> None:
    """Aligne en mémoire les constantes FinOps 45 min / 2700 s (main & api.routes) sur 15 min."""
    finops_kw = ("PAUSE", "INACTIV", "WATCHDOG", "FINOPS")
    for mod_name in ("main", "api.routes"):
        target_mod = sys.modules.get(mod_name)
        if target_mod is None:
            continue
        for attr in dir(target_mod):
            up_attr = attr.upper()
            if not any(k in up_attr for k in finops_kw) or "RSE" in up_attr:
                continue
            val = getattr(target_mod, attr, None)
            if isinstance(val, (int, float)) and not isinstance(val, bool):
                if val == 45:
                    setattr(target_mod, attr, FINOPS_AUTO_PAUSE_MINUTES)
                elif val == 2700:
                    setattr(target_mod, attr, FINOPS_AUTO_PAUSE_SECONDS)


class FinopsChoiceAckRequest(BaseModel):
    choice_mode: str = "dismissed"
    ai_paused_only: bool | None = None


def acknowledge_finops_choice_sync(
    choice_mode: str = "dismissed",
    ai_paused_only: bool | None = None,
) -> dict[str, Any]:
    """Enregistre durablement dans SYSTEM_FINOPS_GLOBAL_CHOICE le choix validé par l'administrateur."""
    saved_doc = save_global_finops_choice_sync(choice_mode, ai_paused_only=ai_paused_only)
    clean_mode = str(saved_doc.get("choice_mode") or choice_mode).strip()
    eff_ai_paused = bool(saved_doc.get("ai_paused_only", False))

    if clean_mode == "fabric_only_paused":
        _clear_governance_pause_flags_sync(
            None,
            keep_fabric_paused=True,
            persist_global_choice=False,
        )
    elif clean_mode == "full_active":
        _clear_governance_pause_flags_sync(
            None,
            keep_fabric_paused=False,
            persist_global_choice=False,
        )
    elif clean_mode == "manual_stop":
        _mark_governance_pause_flags_sync(manual=True)

    return {
        "status": "acknowledged",
        "finops_choice_acknowledged": True,
        "finops_saved_choice": clean_mode,
        "ai_paused_only": eff_ai_paused,
    }


def _enrich_state_payload_with_saved_choice_sync(payload: dict[str, Any]) -> dict[str, Any]:
    """Garantit que GET /api/state restitue fidèlement SYSTEM_FINOPS_GLOBAL_CHOICE."""
    fo = get_fabric_only_status_sync(active_boot=False)
    choice_ack = bool(fo.get("finops_choice_acknowledged"))
    saved_choice = str(fo.get("finops_saved_choice") or "").strip()
    fab_only = bool(fo.get("fabric_only_paused"))
    workers_stopped = bool(fo.get("workers_stopped"))
    manual_stop = bool(fo.get("finops_manual_stop"))
    auto_paused = bool(fo.get("finops_auto_paused"))
    ai_enabled = bool(fo.get("ai_enabled", True))
    stop_reason = str(fo.get("stop_reason") or "")

    payload["finops_choice_acknowledged"] = choice_ack
    payload["finops_saved_choice"] = saved_choice
    payload["fabric_only_paused"] = fab_only
    if (
        saved_choice in ("fabric_only_paused", "full_active", "manual_stop")
        or workers_stopped
        or auto_paused
        or manual_stop
    ):
        payload["fabric_transfer_stopped"] = workers_stopped
        payload["finops_manual_stop"] = manual_stop
        payload["finops_auto_paused"] = auto_paused
        payload["ai_enabled"] = ai_enabled

    w_dict = dict(payload.get("workers")) if isinstance(payload.get("workers"), dict) else {}
    w_dict.update(
        {
            "workers_stopped": workers_stopped,
            "arm_all_stopped": workers_stopped,
            "fabric_only_paused": fab_only,
            "stop_reason": stop_reason,
            "operation_mode": str(
                fo.get("operation_mode") or w_dict.get("operation_mode") or "DEMO"
            ),
            "finops_choice_acknowledged": choice_ack,
            "finops_saved_choice": saved_choice,
        }
    )
    payload["workers"] = w_dict

    if isinstance(payload.get("governance"), dict):
        gov = payload["governance"]
        gov["finops_choice_acknowledged"] = choice_ack
        gov["finops_saved_choice"] = saved_choice
        gov["fabric_only_paused"] = fab_only
        if (
            saved_choice in ("fabric_only_paused", "full_active", "manual_stop")
            or workers_stopped
            or auto_paused
            or manual_stop
        ):
            gov["fabric_transfer_stopped"] = workers_stopped
            gov["finops_manual_stop"] = manual_stop
            gov["finops_auto_paused"] = auto_paused
            gov["ai_enabled"] = ai_enabled

    is_deprov = stop_reason == "fabric_deprovision" or (
        os.getenv("FABRIC_ENABLED", "true").strip().lower() == "false"
        and not os.getenv("EVENTHUB_NAMESPACE", "").strip()
    )
    payload["pipeline_mode"] = (
        "ECO_SERVERLESS"
        if is_deprov
        else ("AI_WITHOUT_FABRIC" if fab_only else "FULL_FABRIC")
    )
    payload["workers_autopause_disabled"] = fab_only
    if fab_only:
        wd_fab_only = {
            "auto_pause_enabled": False,
            "workers_autopause_disabled": True,
            "fabric_only_paused": True,
            "auto_pause_minutes": FINOPS_AUTO_PAUSE_MINUTES,
            "remaining_seconds": FINOPS_AUTO_PAUSE_SECONDS,
        }
        payload["watchdog"] = wd_fab_only
        if isinstance(payload.get("governance"), dict):
            payload["governance"]["watchdog"] = dict(wd_fab_only)

    payload["stream_metrics"] = {
        "ingested_frames_last_60s": get_ingested_frames_last_60s_sync(),
        "pipeline_mode": payload["pipeline_mode"],
        "capacity_state": str(fo.get("capacity_state") or ""),
    }
    return payload


def _wrap_existing_finops_routes(app: FastAPI) -> None:
    """Enveloppe directement APIRoute /api/state (actif même si enregistré dans lifespan)."""
    for route in getattr(app.router, "routes", []):
        dep = getattr(route, "dependant", None)
        orig_call = getattr(dep, "call", None) if dep is not None else None
        r_path = getattr(route, "path", "")
        r_methods = set(getattr(route, "methods", set()) or set())
        if orig_call is None or getattr(orig_call, "_finops_v5_wrapped", False):
            continue
        if r_path == "/api/state" and "GET" in r_methods and asyncio.iscoroutinefunction(orig_call):
            async def _wrapped_get_state(
                *args: Any,
                __orig: Any = orig_call,
                **kwargs: Any,
            ) -> Any:
                res = await __orig(*args, **kwargs)
                if isinstance(res, dict):
                    return await asyncio.to_thread(
                        _enrich_state_payload_with_saved_choice_sync,
                        res,
                    )
                return res

            _wrapped_get_state.__name__ = getattr(orig_call, "__name__", "get_state")
            _wrapped_get_state._finops_v5_wrapped = True  # type: ignore[attr-defined]
            dep.call = _wrapped_get_state
            route.endpoint = _wrapped_get_state


def register_finops_workers_lifecycle(app: FastAPI) -> None:
    """Branche la gestion d'extinction/réveil 15 min, l'auto-wake et la résilience TPM."""
    if getattr(app.state, "finops_workers_lifecycle_registered", False):
        return
    app.state.finops_workers_lifecycle_registered = True

    _patch_main_module_autopause_constants()
    _wrap_existing_finops_routes(app)
    auth_dep = _discover_existing_auth_dependency(app)
    admin_dep = _discover_admin_auth_dependency(app)
    secured = [Depends(_require_strict_bearer_header), Depends(auth_dep)]
    admin_secured = [Depends(_require_strict_bearer_header), Depends(admin_dep)]

    @app.get(
        "/api/finops/workers-status",
        tags=["FinOps Workers"],
        dependencies=secured,
    )
    async def api_get_workers_status() -> dict[str, Any]:
        return await asyncio.to_thread(get_workers_live_status_sync)

    @app.post(
        "/api/maps/route-directions",
        tags=["Azure Maps Routing"],
        dependencies=secured,
    )
    async def api_resolve_azure_maps_route(
        req: MapsRouteResolveRequest,
    ) -> dict[str, Any]:
        return await asyncio.to_thread(resolve_azure_maps_route_sync, req)

    @app.get(
        "/api/finops/llm-tpm-status",
        tags=["Foundry LLM Resilience"],
        dependencies=secured,
    )
    async def api_get_llm_tpm_status() -> dict[str, Any]:
        return await asyncio.to_thread(get_llm_tpm_status_sync)

    @app.post(
        "/api/finops/llm-validate-activate",
        tags=["Foundry LLM Resilience"],
        dependencies=admin_secured,
    )
    async def api_validate_or_activate_llm(
        req: LlmValidateActivateRequest,
    ) -> dict[str, Any]:
        return await asyncio.to_thread(validate_or_activate_foundry_model_sync, req)

    @app.post(
        "/api/finops/llm-diagnose-repair",
        tags=["Foundry LLM Resilience"],
        dependencies=secured,
    )
    async def api_diagnose_repair_llm() -> dict[str, Any]:
        return await asyncio.to_thread(
            _discover_and_repair_openai_deployment_sync,
            force=True,
        )

    @app.post(
        "/api/finops/llm-arbitrate-fallback",
        tags=["Foundry LLM Resilience"],
        dependencies=secured,
    )
    async def api_arbitrate_incident_with_foundry(
        req: LlmFallbackArbitrateRequest,
    ) -> dict[str, Any]:
        return await asyncio.to_thread(arbitrate_incident_with_foundry_sync, req)

    @app.post(
        "/api/finops/pipeline-kickstart",
        tags=["FinOps Workers"],
        dependencies=secured,
    )
    async def api_kickstart_pipeline(
        req: PipelineKickstartRequest,
    ) -> dict[str, Any]:
        wake_res = await asyncio.to_thread(
            wake_workers_for_finops_sync,
            req.mode,
            reset_cooldowns=req.reset_cooldowns,
            keep_fabric_paused=req.keep_fabric_paused,
        )
        live_st = await asyncio.to_thread(get_workers_live_status_sync)
        wake_res["live_status"] = live_st
        return wake_res

    @app.post(
        "/api/finops/workers-power",
        tags=["FinOps Workers"],
        dependencies=secured,
    )
    async def api_set_workers_power(
        req: WorkersPowerRequest,
    ) -> dict[str, Any]:
        act = req.action.strip().lower()
        if act == "stop":
            return await asyncio.to_thread(
                stop_workers_for_finops_sync,
                req.reason or "manual",
            )
        if act == "wake":
            return await asyncio.to_thread(
                wake_workers_for_finops_sync,
                req.mode,
                reset_cooldowns=req.reset_cooldowns,
                keep_fabric_paused=req.keep_fabric_paused,
            )
        if act == "wake_fabric_only":
            return await asyncio.to_thread(
                wake_workers_for_finops_sync,
                req.mode,
                reset_cooldowns=req.reset_cooldowns,
                keep_fabric_paused=True,
            )
        if act == "wake_if_auto_paused":
            return await asyncio.to_thread(
                auto_wake_if_needed_sync,
                req.reason or "tab_reactivated",
            )
        if act == "sync_mode":
            return await asyncio.to_thread(
                sync_workers_for_operation_mode_sync,
                req.mode or "DEMO",
            )
        if act == "reconcile":
            return await asyncio.to_thread(
                reconcile_workers_with_finops_state_sync,
                force_arm_check=True,
            )
        raise HTTPException(
            status_code=400,
            detail=f"Action FinOps worker inconnue : {req.action}",
        )

    @app.post(
        "/api/finops/auto-wake-check",
        tags=["FinOps Workers"],
        dependencies=secured,
    )
    async def api_auto_wake_check(
        req: AutoWakeCheckRequest | None = None,
    ) -> dict[str, Any]:
        trigger = req.trigger if req is not None else "tab_reactivated"
        source_trigger = req.source_trigger if req is not None else None
        return await asyncio.to_thread(auto_wake_if_needed_sync, trigger, source_trigger)

    @app.post(
        "/api/finops/enforce-autopause",
        tags=["FinOps Workers"],
        dependencies=secured,
    )
    async def api_enforce_autopause_15m() -> dict[str, Any]:
        return await asyncio.to_thread(enforce_15m_inactivity_autopause_sync)

    @app.get(
        "/api/finops/fabric-only-status",
        tags=["FinOps Workers"],
        dependencies=secured,
    )
    async def api_get_fabric_only_status(request: Request) -> dict[str, Any]:
        is_boot = (
            request.query_params.get("boot") == "1"
            and request.query_params.get("passive") != "1"
        )
        return await asyncio.to_thread(get_fabric_only_status_sync, active_boot=is_boot)

    @app.post(
        "/api/finops/fabric-only-power",
        tags=["FinOps Workers"],
        dependencies=admin_secured,
    )
    async def api_set_fabric_only_power(
        req: FabricOnlyPowerRequest,
    ) -> dict[str, Any]:
        return await asyncio.to_thread(
            set_fabric_only_power_sync,
            enabled=bool(req.enabled),
        )

    @app.post(
        "/api/finops/acknowledge-choice",
        tags=["FinOps Workers"],
        dependencies=admin_secured,
    )
    async def api_acknowledge_finops_choice(
        req: FinopsChoiceAckRequest,
    ) -> dict[str, Any]:
        return await asyncio.to_thread(
            acknowledge_finops_choice_sync,
            req.choice_mode,
            req.ai_paused_only,
        )

    class OrchestrateWakeRequest(BaseModel):
        target_mode: str | None = None  # "ECO_SERVERLESS" | "AI_WITHOUT_FABRIC" | "FULL_FABRIC"
        operation_mode: str | None = None
        reset_cooldowns: bool = True

    @app.post(
        "/api/finops/orchestrate-wake",
        tags=["FinOps Workers"],
        dependencies=secured,
    )
    async def api_orchestrate_wake(req: OrchestrateWakeRequest) -> dict[str, Any]:
        mode_req = str(req.target_mode or "").strip().upper()
        if mode_req == "ECO_SERVERLESS":
            return await asyncio.to_thread(
                wake_workers_for_finops_sync,
                req.operation_mode,
                reset_cooldowns=req.reset_cooldowns,
                keep_fabric_paused=True,
            )
        if mode_req == "AI_WITHOUT_FABRIC":
            return await asyncio.to_thread(
                wake_workers_for_finops_sync,
                req.operation_mode,
                reset_cooldowns=req.reset_cooldowns,
                keep_fabric_paused=True,
                ensure_capacity_active=False,
            )
        keep_paused = None if not mode_req else False
        return await asyncio.to_thread(
            wake_workers_for_finops_sync,
            req.operation_mode,
            reset_cooldowns=req.reset_cooldowns,
            keep_fabric_paused=keep_paused,
            ensure_capacity_active=(keep_paused is False),
        )

    @app.post(
        "/api/telemetry/ping-stream",
        tags=["FinOps Workers"],
        dependencies=secured,
    )
    async def api_ping_telemetry_stream() -> dict[str, Any]:
        live = await asyncio.to_thread(get_workers_live_status_sync)
        agt_ok = not _is_worker_arm_stopped(live.get("agent_ia") or {})
        cap_st = str(live.get("capacity_state") or "Unknown")
        fab_paused = bool(live.get("fabric_only_paused"))
        frames_60s = await asyncio.to_thread(record_telemetry_frame_ingested_sync, 1)
        return {
            "status": "ok" if agt_ok else "worker_asleep",
            "agent_ia_running": agt_ok,
            "fabric_only_paused": fab_paused,
            "capacity_state": cap_st,
            "eventstream_active": bool(agt_ok and not fab_paused and cap_st.lower() == "active"),
            "ingested_frames_last_60s": frames_60s,
        }

    @app.middleware("http")
    async def finops_workers_auto_hook_middleware(
        request: Request,
        call_next: Callable[[Request], Any],
    ) -> Any:
        path = request.url.path
        method = request.method.upper()
        is_passive = request.query_params.get("passive") == "1"

        if not _boot_autowake_state["revision_checked"] and not is_passive:
            _boot_autowake_state["revision_checked"] = True
            _patch_main_module_autopause_constants()
            _spawn_background_task(
                asyncio.to_thread(reconcile_workers_with_finops_state_sync, force_arm_check=False)
            )

            async def _fabric_only_continuous_keepalive_loop() -> None:
                while True:
                    await asyncio.sleep(180.0)
                    try:
                        if not _in_memory_finops_state.get("manual_stopped") and (
                            _in_memory_finops_state.get("fabric_only_paused")
                            or _in_memory_finops_state.get("finops_saved_choice") == "fabric_only_paused"
                        ):
                            await asyncio.to_thread(enforce_15m_inactivity_autopause_sync)
                            await asyncio.to_thread(
                                reconcile_workers_with_finops_state_sync,
                                force_arm_check=False,
                            )
                    except (AzureError, OSError, ValueError, RuntimeError) as loop_exc:
                        logger.debug("Keep-alive fabric_only_paused ignoré : %s", loop_exc)

            _spawn_background_task(_fabric_only_continuous_keepalive_loop())

        if method == "GET" and path == "/api/state" and is_passive:
            await asyncio.to_thread(enforce_15m_inactivity_autopause_sync)

        body_json: dict[str, Any] = {}
        if method == "POST" and path.startswith("/api/"):
            ctype_req = str(request.headers.get("content-type") or "").lower()
            if "application/json" in ctype_req:
                raw_req_bytes = await request.body()
                target_bytes = raw_req_bytes
                if raw_req_bytes:
                    try:
                        parsed_req = json.loads(raw_req_bytes.decode("utf-8"))
                        if isinstance(parsed_req, dict):
                            if path in ("/api/telemetry/ingest", "/api/simulate/custom-truck"):
                                parsed_req = normalize_telemetry_payload(parsed_req)
                                target_bytes = json.dumps(parsed_req).encode("utf-8")
                                request._body = target_bytes
                            body_json = parsed_req
                        elif isinstance(parsed_req, list) and path == "/api/telemetry/ingest":
                            norm_list = [
                                normalize_telemetry_payload(it) if isinstance(it, dict) else it
                                for it in parsed_req
                            ]
                            target_bytes = json.dumps(norm_list).encode("utf-8")
                            request._body = target_bytes
                            nominal_batch_ids = [
                                str(it.get("truck_id") or it.get("vehicle_id") or "").strip()
                                for it in norm_list
                                if isinstance(it, dict)
                                and int(it.get("delay_minutes") or 0) == 0
                                and str(it.get("incident_reason") or "").strip().lower()
                                in ("", "ras", "nominal", "trafic nominal", "aucun")
                                and not it.get("requires_hitl")
                                and not it.get("requires_human")
                            ]
                            body_json = {
                                "_batch_count": len(norm_list),
                                "_nominal_truck_ids": [tid for tid in nominal_batch_ids if tid],
                            }
                    except (UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError):
                        body_json = {}
                if target_bytes is not raw_req_bytes and "headers" in request.scope:
                    cl_bytes = str(len(target_bytes)).encode("latin-1")
                    request.scope["headers"] = [
                        (k, cl_bytes if k.lower() == b"content-length" else v)
                        for k, v in request.scope.get("headers", [])
                    ]
                if not hasattr(request, "wrapped_receive"):
                    _replayed = False

                    async def _replay_receive() -> dict[str, Any]:
                        nonlocal _replayed
                        if not _replayed:
                            _replayed = True
                            return {"type": "http.request", "body": target_bytes, "more_body": False}
                        return {"type": "http.disconnect"}

                    request._receive = _replay_receive

        if method == "POST" and path in (
            "/api/finops/fabric-reactivate",
            "/api/system/restart-pipeline",
            "/api/system/fabric/provision",
            "/api/finops/orchestrate-wake",
        ):
            _arm_runtime_cache["wake_grace_until_ts"] = time.time() + WAKE_GRACE_PERIOD_SECONDS

        response = await call_next(request)

        if not (200 <= response.status_code < 300):
            return response

        if method == "GET" and (
            path in ("/", "/index.html")
            or (path.startswith("/js/") and path.endswith(".js"))
        ):
            response.headers["Cache-Control"] = "no-cache, must-revalidate"

        if method == "GET" and path in ("/api/state", "/api/system/fabric/status"):
            now_ts = time.time()
            if float(_llm_runtime_cache.get("last_discovery_ts", 0.0)) == 0.0:
                _spawn_background_task(
                    asyncio.to_thread(_discover_and_repair_openai_deployment_sync)
                )
            if (
                not _is_in_wake_grace_window()
                and now_ts - float(_arm_runtime_cache.get("last_reconcile_ts", 0.0)) >= 12.0
            ):
                _arm_runtime_cache["last_reconcile_ts"] = now_ts
                _spawn_background_task(
                    asyncio.to_thread(reconcile_workers_with_finops_state_sync)
                )
            ctype = str(response.headers.get("content-type") or "").lower()
            if (
                path == "/api/state"
                and "application/json" in ctype
                and hasattr(response, "body_iterator")
            ):
                raw_chunks = [chunk async for chunk in response.body_iterator]
                raw_body = b"".join(raw_chunks)
                try:
                    state_json = json.loads(raw_body.decode("utf-8"))
                    if isinstance(state_json, dict):
                        state_json = await asyncio.to_thread(
                            _enrich_state_payload_with_saved_choice_sync,
                            state_json,
                        )
                        raw_body = json.dumps(state_json).encode("utf-8")
                except (ValueError, TypeError):
                    pass
                out_headers = {
                    k: v
                    for k, v in response.headers.items()
                    if k.lower() != "content-length"
                }
                return Response(
                    content=raw_body,
                    status_code=response.status_code,
                    headers=out_headers,
                    media_type="application/json",
                )
            return response

        if method == "POST":
            if not body_json:
                body_json = _extract_cached_json_body(request)
            if path == "/api/finops/fabric-transfer":
                if "enabled" in body_json:
                    if bool(body_json.get("enabled")):
                        _spawn_background_task(
                            asyncio.to_thread(
                                wake_workers_for_finops_sync,
                                None,
                                reset_cooldowns=True,
                                keep_fabric_paused=False,
                                ensure_capacity_active=True,
                            )
                        )
                    else:
                        _spawn_background_task(
                            asyncio.to_thread(stop_workers_for_finops_sync, "manual")
                        )
                else:
                    _spawn_background_task(
                        asyncio.to_thread(
                            reconcile_workers_with_finops_state_sync,
                            force_arm_check=True,
                        )
                    )
            elif path == "/api/finops/fabric-reactivate":
                _spawn_background_task(
                    asyncio.to_thread(
                        wake_workers_for_finops_sync,
                        None,
                        reset_cooldowns=True,
                        keep_fabric_paused=False,
                        ensure_capacity_active=True,
                    )
                )
            elif path == "/api/system/fabric/provision":
                _spawn_background_task(
                    asyncio.to_thread(
                        wake_workers_for_finops_sync,
                        None,
                        reset_cooldowns=True,
                        keep_fabric_paused=False,
                    )
                )
            elif path == "/api/system/restart-pipeline":
                _spawn_background_task(
                    asyncio.to_thread(
                        wake_workers_for_finops_sync,
                        None,
                        reset_cooldowns=True,
                        keep_fabric_paused=None,
                    )
                )
            elif path == "/api/system/fabric/deprovision" and body_json.get(
                "delete_eventhubs", True
            ):
                _spawn_background_task(
                    asyncio.to_thread(stop_workers_for_finops_sync, "fabric_deprovision")
                )
            elif path == "/api/system/operation-mode":
                target_mode = str(body_json.get("mode") or "DEMO").upper()
                _spawn_background_task(
                    asyncio.to_thread(sync_workers_for_operation_mode_sync, target_mode)
                )
            elif path == "/api/ai-toggle":
                ai_on = bool(body_json.get("enabled", True))
                if ai_on and (
                    float(_llm_runtime_cache.get("tpm_exhausted_until") or 0.0) <= time.time()
                    and int(_llm_runtime_cache.get("capacity_k_tpm") or 10) > 0
                ):
                    _llm_runtime_cache["local_fallback_active"] = False
                    _llm_runtime_cache["local_fallback_reason"] = ""
                if "enabled" in body_json:
                    _spawn_background_task(
                        asyncio.to_thread(
                            save_global_finops_choice_sync,
                            "",
                            ai_paused_only=(not ai_on),
                        )
                    )
            elif path in ("/api/telemetry/ingest", "/api/simulate/custom-truck"):
                batch_n = int(body_json.get("_batch_count") or 1)
                await asyncio.to_thread(record_telemetry_frame_ingested_sync, batch_n)
                cur_fin = await asyncio.to_thread(load_workers_finops_state_sync)
                if cur_fin.get("stop_reason") != "fabric_deprovision" and (
                    path == "/api/simulate/custom-truck"
                    or not bool(cur_fin.get("workers_stopped"))
                ):
                    _spawn_background_task(
                        asyncio.to_thread(_wake_single_worker_guaranteed_sync, WORKER_AGENT_NAME)
                    )
                nominal_ids: list[str] = list(body_json.get("_nominal_truck_ids") or [])
                ing_tid = str(body_json.get("truck_id") or body_json.get("vehicle_id") or "").strip()
                ing_delay = int(body_json.get("delay_minutes") or 0)
                ing_inc = str(body_json.get("incident_reason") or "").strip().lower()
                if (
                    ing_tid
                    and ing_delay == 0
                    and ing_inc in ("", "ras", "nominal", "trafic nominal", "aucun")
                    and not body_json.get("requires_hitl")
                    and not body_json.get("requires_human")
                ):
                    nominal_ids.append(ing_tid)
                for nom_tid in dict.fromkeys(nominal_ids):
                    _spawn_background_task(
                        asyncio.to_thread(
                            close_stale_hitl_tickets_in_cosmos_sync,
                            nom_tid,
                            resolution_reason="nominal_return",
                        )
                    )
            elif path == "/api/hitl/resolve":
                res_tid = str(body_json.get("truck_id") or "").strip()
                if res_tid:
                    _spawn_background_task(
                        asyncio.to_thread(
                            close_stale_hitl_tickets_in_cosmos_sync,
                            res_tid,
                            resolution_reason="human_resolve",
                        )
                    )
                if isinstance(body_json.get("route_points"), list):
                    _spawn_background_task(
                        asyncio.to_thread(_backfill_hitl_resolve_route_points_sync, body_json)
                    )

        return response


if __name__ == "__main__":
    if "--stop-auto-pause" in sys.argv:
        out_payload = stop_workers_for_finops_sync(reason="auto_pause_15m")
    elif "--wake" in sys.argv:
        out_payload = auto_wake_if_needed_sync("cli_wake")
    else:
        out_payload = enforce_watchdog_workers_autostop_sync()
    sys.stdout.write(json.dumps(out_payload, indent=2) + "\n")
