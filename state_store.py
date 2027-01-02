from __future__ import annotations

"""state_store.py

Persistance Enterprise-Grade Cloud Native via Azure Cosmos DB.
Alignée sur la clé de partition '/id' de main.bicep pour assurer la haute disponibilité,
la scalabilité horizontale (ACA) et la conservation des états (AMQP, HITL, RBAC, Flotte).
"""

import os
import re
import time
from datetime import UTC, datetime
from typing import Any

from azure.cosmos import CosmosClient, PartitionKey
from azure.cosmos.exceptions import (
    CosmosHttpResponseError,
    CosmosResourceNotFoundError,
)

COSMOS_ENDPOINT = os.environ.get("COSMOS_ENDPOINT")
COSMOS_KEY = os.environ.get("COSMOS_KEY")
DATABASE_NAME = os.environ.get("COSMOS_DATABASE", "TourDeControleDB")
CONTAINER_NAME = os.environ.get("COSMOS_CONTAINER", "production_state")

_cosmos_client = None

_DEFAULT_FRET_CORRIDORS: tuple[tuple[str, str, float, float, float, float], ...] = (
    (
        "Paris — Lyon (Autoroute A6)",
        "Fret Pharmaceutique Sous Température",
        48.8566,
        2.3522,
        -0.55,
        0.42,
    ),
    (
        "Lyon — Marseille (Autoroute A7)",
        "Composants Industriels Critiques",
        45.7640,
        4.8357,
        -0.48,
        0.09,
    ),
    (
        "Paris — Lille (Autoroute A1)",
        "Distribution Grande Consommation",
        48.9500,
        2.4800,
        0.34,
        0.11,
    ),
    (
        "Bordeaux — Toulouse (Autoroute A62)",
        "Logistique E-Commerce Express",
        44.8378,
        -0.5792,
        -0.24,
        0.41,
    ),
    (
        "Strasbourg — Metz (Autoroute A4)",
        "Équipements Automobiles & Outillage",
        48.5734,
        7.7521,
        0.11,
        -0.31,
    ),
    (
        "Nantes — Rennes (Axe N137)",
        "Agroalimentaire & Produits Frais",
        47.2184,
        -1.5536,
        0.18,
        -0.02,
    ),
)


def _normalize_hitl_event_id(event_id: str | None) -> tuple[str, str]:
    """Normalise un identifiant HITL pour éviter tout double préfixe 'hitl_hitl_'."""
    raw = str(event_id or "").strip()
    if not raw:
        return "", ""
    clean_ev = re.sub(r"^hitl[_-]", "", raw, flags=re.IGNORECASE).strip()
    if not clean_ev:
        return "", ""
    return f"hitl_{clean_ev}", clean_ev


def _extract_truck_id_hint(event_id: str | None) -> str:
    """Extrait l'identifiant du véhicule depuis EVT-TRUCK-27-1766... si disponible."""
    _, clean_ev = _normalize_hitl_event_id(event_id)
    if not clean_ev or clean_ev.lower() == "sim":
        return ""
    stripped = re.sub(r"^EVT-", "", clean_ev, flags=re.IGNORECASE)
    stripped = re.sub(r"-\d{9,}$", "", stripped).strip()
    m_short = re.match(r"^([A-Za-z]+\d+)-\d+$", stripped)
    if m_short:
        stripped = m_short.group(1)
    return stripped if stripped and stripped.lower() != "sim" else ""


def get_container():
    """Fournit le client du conteneur Cosmos DB (Singleton pattern, clé ou Entra ID RBAC)."""
    global _cosmos_client
    endpoint = os.environ.get("COSMOS_ENDPOINT") or COSMOS_ENDPOINT
    key = os.environ.get("COSMOS_KEY") or COSMOS_KEY
    if not endpoint:
        raise RuntimeError("Variable COSMOS_ENDPOINT manquante dans l'environnement.")

    if not _cosmos_client:
        if key:
            _cosmos_client = CosmosClient(endpoint, credential=key)
        else:
            from azure.identity import DefaultAzureCredential

            _cosmos_client = CosmosClient(endpoint, credential=DefaultAzureCredential())

    database = _cosmos_client.get_database_client(DATABASE_NAME)
    return database.get_container_client(CONTAINER_NAME)


def seed_default_fleet_if_empty(target_container: Any = None) -> int:
    """Amorce automatiquement 30 véhicules FRET en mode DEMO uniquement si la flotte est vierge."""
    container = target_container
    if container is None:
        try:
            container = get_container()
        except RuntimeError:
            return 0

    # Ne pas réinjecter de flotte fictive si l'application est en mode PRODUCTION
    try:
        hb = container.read_item(
            item="SYSTEM_HEARTBEAT", partition_key="SYSTEM_HEARTBEAT"
        )
        if (
            isinstance(hb, dict)
            and str(hb.get("operation_mode") or "DEMO").upper() == "PRODUCTION"
        ):
            return 0
    except CosmosResourceNotFoundError:
        pass
    except Exception as exc:  # noqa: BLE001
        print(f"ℹ️ [STATE STORE] Lecture SYSTEM_HEARTBEAT ignorée : {exc}")

    count_query = (
        "SELECT VALUE COUNT(1) FROM c WHERE "
        "IS_DEFINED(c.truck_id) AND c.truck_id != 'undefined' "
        "AND NOT STARTSWITH(c.id, 'RBAC') "
        "AND NOT STARTSWITH(c.id, 'rbac_') "
        "AND NOT STARTSWITH(c.id, 'SYSTEM') "
        "AND NOT STARTSWITH(c.id, 'HIST-') "
        "AND NOT STARTSWITH(c.id, 'hitl_') "
        "AND NOT STARTSWITH(c.id, 'amqp_') "
        "AND NOT STARTSWITH(c.id, 'ROUTE-CACHE') "
        "AND c.id != 'DOMAIN_PROFILE' "
        "AND c.id != 'FINOPS_GLOBAL_CHOICE' "
        "AND (NOT IS_DEFINED(c.type) OR ("
        "NOT STARTSWITH(c.type, 'HISTORY') "
        "AND c.type != 'ROUTE_CACHE' "
        "AND c.type != 'hitl_arbitration' "
        "AND c.type != 'amqp_checkpoint' "
        "AND c.type != 'rbac_assignment' "
        "AND c.type != 'system_config'"
        "))"
    )
    existing_count = list(
        container.query_items(query=count_query, enable_cross_partition_query=True)
    )
    if existing_count and int(existing_count[0]) > 0:
        return 0

    deleted_ids: set[str] = set()
    try:
        reg = container.read_item(
            item="SYSTEM_DELETED_VEHICLES", partition_key="SYSTEM_DELETED_VEHICLES"
        )
        if isinstance(reg, dict):
            deleted_ids = {
                str(x).upper().strip()
                for x in (reg.get("deleted_ids") or [])
                if str(x or "").strip()
            }
    except Exception:  # noqa: BLE001
        deleted_ids = set()

    from domain_fleets import generate_initial_30_vehicles

    active_dom = "FRET"
    active_prof: dict[str, Any] = {}
    try:
        dom_doc = container.read_item(
            item="DOMAIN_PROFILE", partition_key="DOMAIN_PROFILE"
        )
        if isinstance(dom_doc, dict) and dom_doc.get("domain_key"):
            active_dom = str(dom_doc["domain_key"]).upper().strip()
            active_prof = dom_doc
    except CosmosResourceNotFoundError:
        pass
    except Exception as exc:  # noqa: BLE001
        print(f"ℹ️ [STATE STORE] Lecture DOMAIN_PROFILE ignorée : {exc}")

    now_iso = datetime.now(UTC).isoformat()
    seeded_count = 0
    seeded_vehicles = generate_initial_30_vehicles(active_dom, profile=active_prof)

    for idx, v in enumerate(seeded_vehicles, 1):
        truck_id = str(v["vehicle_id"]).strip()
        if truck_id.upper() in deleted_ids:
            continue
        lat = float(v["latitude"])
        lon = float(v["longitude"])
        axis = str(v["axis"])
        cargo = str(v["cargo"])
        priority = int(v["priority"])

        vehicle_doc = {
            "id": truck_id,
            "truck_id": truck_id,
            "domain": active_dom,
            "domain_key": active_dom,
            "metier": active_dom,
            "license_plate": str(v.get("license_plate") or f"FR-{100 + idx}-TR"),
            "driver_token": str(v.get("driver_token") or f"DRV-{900 + idx}"),
            "axis": axis,
            "warehouse_id": str(v.get("warehouse_id") or "WH-LIL"),
            "cargo": cargo,
            "cargo_type": cargo,
            "fret": cargo,
            "priority": priority,
            "status": "NOMINAL",
            "delay_minutes": 0,
            "delay": 0,
            "cost_eur": 0.0,
            "effective_cost_eur": 0.0,
            "cost": 0.0,
            "lat": lat,
            "lon": lon,
            "latitude": lat,
            "longitude": lon,
            "route_points": v["route_points"],
            "speed_kmh": 84,
            "requires_human": False,
            "requires_hitl": False,
            "hitl_resolved": False,
            "incident_reason": "Trafic nominal",
            "decision": "Validation automatique Rules Engine (0 token).",
            "arbitration_summary": "Trafic nominal — Validation automatique Rules Engine (0 token).",
            "model_name": "rules-engine-0-token",
            "prompt_tokens": 0,
            "completion_tokens": 0,
            "total_tokens": 0,
            "last_signal_at": now_iso,
            "iso_time": now_iso,
            "timestamp": now_iso,
        }
        container.upsert_item(vehicle_doc)
        seeded_count += 1

    if seeded_count > 0:
        print(
            f"🚚 [STATE STORE] Flotte initiale 'FRET' amorcée automatiquement ({seeded_count} véhicules)."
        )
    return seeded_count


def init_state_store():
    """Initialise la base Cosmos DB, le conteneur (/id), le RBAC et la flotte initiale FRET."""
    global _cosmos_client
    endpoint = os.environ.get("COSMOS_ENDPOINT") or COSMOS_ENDPOINT
    key = os.environ.get("COSMOS_KEY") or COSMOS_KEY
    if not endpoint:
        print(
            "⚠️ [STATE STORE] Variable COSMOS_ENDPOINT manquante. Vérifiez le pipeline CI/CD."
        )
        return

    try:
        if key:
            _cosmos_client = CosmosClient(endpoint, credential=key)
            database = _cosmos_client.create_database_if_not_exists(id=DATABASE_NAME)
            container = database.create_container_if_not_exists(
                id=CONTAINER_NAME,
                partition_key=PartitionKey(path="/id"),
                default_ttl=-1,
            )
        else:
            from azure.identity import DefaultAzureCredential

            _cosmos_client = CosmosClient(endpoint, credential=DefaultAzureCredential())
            database = _cosmos_client.get_database_client(DATABASE_NAME)
            container = database.get_container_client(CONTAINER_NAME)

        # Seeding initial de sécurité (RBAC)
        query = "SELECT VALUE COUNT(1) FROM c WHERE c.type = 'rbac_assignment'"
        count_result = list(
            container.query_items(query=query, enable_cross_partition_query=True)
        )

        if not count_result or count_result[0] == 0:
            now_iso = datetime.now(UTC).isoformat()
            default_seeds = [
                {
                    "id": "rbac_sg-fleet-globaladmins",
                    "type": "rbac_assignment",
                    "identifier": "sg-fleet-globaladmins",
                    "entity_type": "GROUP",
                    "roles": ["Admin.All"],
                    "updated_at": now_iso,
                }
            ]
            for seed in default_seeds:
                container.upsert_item(seed)

        # Amorçage automatique de la flotte FRET par défaut si la base est vierge (hors PRODUCTION)
        seed_default_fleet_if_empty(container)

        print(
            f"☁️ [STATE STORE] Cosmos DB '{DATABASE_NAME}/{CONTAINER_NAME}' initialisé."
        )
    except CosmosHttpResponseError as err:
        print(f"⚠️ [STATE STORE] Initialisation Cosmos DB partielle : {err}")
    except Exception as err:  # noqa: BLE001
        print(f"⚠️ [STATE STORE] Erreur initialisation Cosmos DB : {err}")


# -----------------------------------------------------------------------------
# Checkpoints AMQP Event Hub
# -----------------------------------------------------------------------------
def get_partition_checkpoint(partition_id: str) -> int | None:
    container = get_container()
    doc_id = f"amqp_{partition_id}"
    try:
        item = container.read_item(item=doc_id, partition_key=doc_id)
        return int(item.get("sequence_number"))
    except CosmosResourceNotFoundError:
        return None


def save_partition_checkpoint(
    partition_id: str, sequence_number: int, offset: str = ""
):
    container = get_container()
    now_iso = datetime.now(UTC).isoformat()
    doc = {
        "id": f"amqp_{partition_id}",
        "type": "amqp_checkpoint",
        "partition_id": str(partition_id),
        "sequence_number": int(sequence_number),
        "offset": str(offset),
        "updated_at": now_iso,
    }
    container.upsert_item(doc)


# -----------------------------------------------------------------------------
# Arbitrage HITL (Human-in-the-Loop)
# -----------------------------------------------------------------------------
def save_hitl_dossier(event_id: str, truck_id: str, payload: dict[str, Any]):
    container = get_container()
    now_iso = datetime.now(UTC).isoformat()
    doc_id, clean_event_id = _normalize_hitl_event_id(event_id)
    if not doc_id:
        clean_event_id = f"EVT-{truck_id}-{int(time.time())}"
        doc_id = f"hitl_{clean_event_id}"

    clean_truck_id = str(truck_id or payload.get("truck_id") or "").strip()

    # Clôture préventive des anciens tickets PENDING du même véhicule pour éviter l'empilement
    if clean_truck_id:
        try:
            stale_pending = list(
                container.query_items(
                    query=(
                        "SELECT * FROM c WHERE c.type = 'hitl_arbitration' "
                        "AND c.status = 'PENDING' AND UPPER(c.truck_id) = @tid"
                    ),
                    parameters=[{"name": "@tid", "value": clean_truck_id.upper()}],
                    enable_cross_partition_query=True,
                )
            )
            for stale in stale_pending:
                if not isinstance(stale, dict) or stale.get("id") == doc_id:
                    continue
                stale["status"] = "SUPERSEDED"
                stale["hitl_resolved"] = True
                stale["requires_human"] = False
                stale["requires_hitl"] = False
                stale["resolved_at"] = now_iso
                stale["ttl"] = 86400
                stale_payload = stale.get("payload")
                if isinstance(stale_payload, dict):
                    stale_payload["requires_human"] = False
                    stale_payload["requires_hitl"] = False
                    stale_payload["hitl_resolved"] = True
                container.upsert_item(stale)
        except Exception as exc:  # noqa: BLE001
            print(
                f"ℹ️ [STATE STORE] Clôture préventive tickets HITL ({clean_truck_id}) ignorée : {exc}"
            )

    enriched_payload = {
        **payload,
        "event_id": clean_event_id,
        "hitl_event_id": doc_id,
        "truck_id": clean_truck_id or payload.get("truck_id"),
        "hitl_resolved": False,
        "last_signal_at": payload.get("last_signal_at") or now_iso,
    }
    doc = {
        "id": doc_id,
        "type": "hitl_arbitration",
        "event_id": clean_event_id,
        "truck_id": clean_truck_id,
        "payload": enriched_payload,
        "status": "PENDING",
        "hitl_resolved": False,
        "operator_choice": None,
        "created_at": now_iso,
        "last_signal_at": now_iso,
        "resolved_at": None,
    }
    container.upsert_item(doc)


def get_pending_hitl_dossiers() -> list[dict[str, Any]]:
    container = get_container()
    query = (
        "SELECT * FROM c WHERE c.type = 'hitl_arbitration' "
        "AND c.status = 'PENDING' "
        "AND (NOT IS_DEFINED(c.hitl_resolved) OR c.hitl_resolved = false)"
    )
    items = list(container.query_items(query=query, enable_cross_partition_query=True))
    deleted_ids = get_deleted_vehicle_ids()

    candidates: list[dict[str, Any]] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        payload = item.get("payload")
        if isinstance(payload, dict):
            t_id = str(payload.get("truck_id") or item.get("truck_id") or "").strip()
            if t_id and t_id.upper() in deleted_ids:
                continue
            signal_ts = (
                payload.get("last_signal_at")
                or item.get("last_signal_at")
                or item.get("created_at")
                or ""
            )
            ev_id = str(
                item.get("event_id")
                or payload.get("event_id")
                or payload.get("id")
                or ""
            ).strip()
            candidates.append(
                {
                    **payload,
                    "truck_id": t_id or payload.get("truck_id"),
                    "event_id": ev_id or item.get("id"),
                    "hitl_event_id": item.get("id"),
                    "last_signal_at": signal_ts,
                }
            )

    candidates.sort(
        key=lambda d: str(d.get("last_signal_at") or d.get("timestamp") or ""),
        reverse=True,
    )

    # Déduplication stricte : au plus 1 dossier PENDING actif par véhicule
    dossiers: list[dict[str, Any]] = []
    seen_trucks: set[str] = set()
    for d in candidates:
        tid_key = str(d.get("truck_id") or d.get("id") or "").strip().upper()
        if tid_key:
            if tid_key in seen_trucks:
                continue
            seen_trucks.add(tid_key)
        dossiers.append(d)

    return dossiers


def _apply_hitl_resolution_fields(
    item: dict[str, Any], choice: str, now_iso: str, now_epoch: float
) -> dict[str, Any] | None:
    """Marque un document hitl_arbitration comme résolu sans effacer ses métriques d'audit."""
    item["status"] = "RESOLVED"
    item["hitl_resolved"] = True
    item["requires_human"] = False
    item["requires_hitl"] = False
    item["hitl_resolved_at_epoch"] = now_epoch
    item["operator_choice"] = choice
    item["resolved_at"] = now_iso
    item["last_signal_at"] = now_iso
    item.setdefault("ttl", 7776000)

    payload = item.get("payload")
    if isinstance(payload, dict):
        payload_copy = dict(payload)
        payload["requires_human"] = False
        payload["requires_hitl"] = False
        payload["hitl_resolved"] = True
        payload["status"] = "RESOLVED"
        payload["operator_choice"] = choice
        payload["resolved_at"] = now_iso
        payload["last_signal_at"] = now_iso
        item["payload"] = payload
        payload_copy["last_signal_at"] = now_iso
        return payload_copy
    return None


def resolve_hitl_dossier(
    event_id: str | None,
    choice: str,
    truck_id: str | None = None,
) -> dict[str, Any] | None:
    container = get_container()
    now_iso = datetime.now(UTC).isoformat()
    now_epoch = time.time()

    raw_ev = str(event_id or "").strip()
    doc_id, clean_ev = _normalize_hitl_event_id(raw_ev)

    matched_item: dict[str, Any] | None = None
    matched_doc_id = ""
    resolved_payload: dict[str, Any] | None = None

    # 1. Lecture directe (1 RU) en tolérant 'EVT-...' comme 'hitl_EVT-...'
    read_candidates: list[str] = []
    if doc_id:
        read_candidates.append(doc_id)
    if raw_ev and raw_ev not in read_candidates:
        read_candidates.append(raw_ev)

    for candidate_id in read_candidates:
        try:
            found = container.read_item(item=candidate_id, partition_key=candidate_id)
            if isinstance(found, dict):
                matched_item = found
                matched_doc_id = str(found.get("id") or candidate_id)
                resolved_payload = _apply_hitl_resolution_fields(
                    matched_item, choice, now_iso, now_epoch
                )
                container.upsert_item(matched_item)
                break
        except CosmosResourceNotFoundError:
            continue

    # 2. Nettoyage de tous les éventuels tickets PENDING résiduels rattachés au même véhicule
    effective_truck_id = str(
        truck_id
        or (matched_item or {}).get("truck_id")
        or (resolved_payload or {}).get("truck_id")
        or _extract_truck_id_hint(raw_ev)
    ).strip()

    if effective_truck_id or (clean_ev and clean_ev.lower() != "sim"):
        try:
            extra_items = list(
                container.query_items(
                    query=(
                        "SELECT * FROM c WHERE c.type = 'hitl_arbitration' "
                        "AND (c.status = 'PENDING' OR NOT IS_DEFINED(c.hitl_resolved) OR c.hitl_resolved = false) "
                        "AND (UPPER(c.truck_id) = @tid OR c.event_id = @ev)"
                    ),
                    parameters=[
                        {
                            "name": "@tid",
                            "value": effective_truck_id.upper() or "__NONE__",
                        },
                        {"name": "@ev", "value": clean_ev or "__NONE__"},
                    ],
                    enable_cross_partition_query=True,
                )
            )
            extra_items.sort(
                key=lambda x: str(x.get("last_signal_at") or x.get("created_at") or ""),
                reverse=True,
            )
            for extra in extra_items:
                if not isinstance(extra, dict):
                    continue
                extra_id = str(extra.get("id") or "").strip()
                if not extra_id or (matched_doc_id and extra_id == matched_doc_id):
                    continue
                extra_payload = _apply_hitl_resolution_fields(
                    extra, choice, now_iso, now_epoch
                )
                container.upsert_item(extra)
                if resolved_payload is None and extra_payload is not None:
                    resolved_payload = extra_payload
        except Exception as exc:  # noqa: BLE001
            print(
                f"ℹ️ [STATE STORE] Nettoyage tickets HITL secondaires ({effective_truck_id}) ignoré : {exc}"
            )

    return resolved_payload


def get_last_100_resolutions() -> list[dict[str, Any]]:
    container = get_container()
    query = "SELECT * FROM c WHERE c.type = 'hitl_arbitration' AND c.status = 'RESOLVED'"
    items = list(container.query_items(query=query, enable_cross_partition_query=True))

    results = []
    for item in items:
        payload = item.get("payload")
        if not isinstance(payload, dict):
            payload = {}
        delay_val = payload.get("delay", payload.get("delay_minutes", 0))
        cost_val = payload.get("cost", payload.get("cost_eur", 0.0))
        decision_val = (
            payload.get("decision")
            or payload.get("decision_summary")
            or "Arbitrage finalisé"
        )
        results.append(
            {
                "id": item.get("event_id") or item.get("id"),
                "truck_id": item.get("truck_id") or payload.get("truck_id"),
                "license_plate": payload.get("license_plate", "XX-000-XX"),
                "driver_token": payload.get(
                    "driver_token", payload.get("driver", "Chauffeur")
                ),
                "delay": delay_val,
                "delay_minutes": delay_val,
                "cost": cost_val,
                "cost_eur": cost_val,
                "choice": item.get("operator_choice"),
                "decision": decision_val,
                "decision_summary": decision_val,
                "resolved_at": item.get("resolved_at"),
                "timestamp": item.get("resolved_at"),
            }
        )

    results.sort(key=lambda r: str(r.get("resolved_at") or ""), reverse=True)
    return results[:100]


def get_token_usage_history() -> list[dict[str, Any]]:
    """Agrège l'historique FinOps complet (HISTORY_USAGE serveur + anciens dossiers HITL résolus sans doublon)."""
    container = get_container()
    default_model = (
        os.environ.get("AZURE_OPENAI_DEPLOYMENT_NAME")
        or os.environ.get("AZURE_OPENAI_DEPLOYMENT")
        or "gpt-4o-mini"
    )
    query = (
        "SELECT * FROM c WHERE c.type = 'HISTORY_USAGE' "
        "OR (c.type = 'hitl_arbitration' AND c.status = 'RESOLVED')"
    )
    items = list(container.query_items(query=query, enable_cross_partition_query=True))

    results: list[dict[str, Any]] = []
    seen_usage_keys: set[tuple[str, int, int, str]] = set()

    for item in items:
        if not isinstance(item, dict) or item.get("type") != "HISTORY_USAGE":
            continue
        ts = str(item.get("iso_time") or item.get("timestamp") or "")
        tid = str(item.get("truck_id") or "").upper().strip()
        try:
            prompt_tok = max(0, int(item.get("prompt_tokens") or 0))
            comp_tok = max(0, int(item.get("completion_tokens") or 0))
        except (TypeError, ValueError):
            prompt_tok, comp_tok = 0, 0

        total_tok = int(item.get("total_tokens") or (prompt_tok + comp_tok))
        seen_usage_keys.add((tid, prompt_tok, comp_tok, ts[:16]))
        results.append(
            {
                "timestamp": ts,
                "iso_time": ts,
                "truck_id": tid,
                "model_name": item.get("model_name") or default_model,
                "prompt_tokens": prompt_tok,
                "completion_tokens": comp_tok,
                "total_tokens": total_tok,
                "requires_hitl": bool(
                    item.get("requires_hitl") or item.get("requires_human")
                ),
            }
        )

    for item in items:
        if not isinstance(item, dict) or item.get("type") != "hitl_arbitration":
            continue
        payload = item.get("payload") if isinstance(item.get("payload"), dict) else {}
        ts = str(item.get("resolved_at") or item.get("created_at") or "")
        tid = str(item.get("truck_id") or payload.get("truck_id") or "").upper().strip()
        try:
            prompt_tok = max(0, int(payload.get("prompt_tokens") or 0))
            comp_tok = max(0, int(payload.get("completion_tokens") or 0))
        except (TypeError, ValueError):
            prompt_tok, comp_tok = 0, 0

        if (prompt_tok + comp_tok) == 0:
            continue
        dedup_key = (tid, prompt_tok, comp_tok, ts[:16])
        if dedup_key in seen_usage_keys:
            continue

        results.append(
            {
                "timestamp": ts,
                "iso_time": ts,
                "truck_id": tid,
                "model_name": payload.get("model_name") or default_model,
                "prompt_tokens": prompt_tok,
                "completion_tokens": comp_tok,
                "total_tokens": prompt_tok + comp_tok,
                "requires_hitl": True,
            }
        )

    results.sort(key=lambda r: str(r.get("timestamp") or ""), reverse=True)
    return results


# -----------------------------------------------------------------------------
# Gouvernance RBAC (Utilisateurs et Groupes Entra ID)
# -----------------------------------------------------------------------------
def get_all_rbac_assignments() -> list[dict[str, Any]]:
    container = get_container()
    query = "SELECT * FROM c WHERE c.type = 'rbac_assignment'"
    items = list(container.query_items(query=query, enable_cross_partition_query=True))

    return [
        {
            "identifier": item.get("identifier"),
            "type": item.get("entity_type"),
            "roles": item.get("roles", []),
        }
        for item in items
    ]


def save_rbac_assignment(identifier: str, entity_type: str, roles: list[str]):
    container = get_container()
    clean_id = identifier.strip().lower()
    doc = {
        "id": f"rbac_{clean_id}",
        "type": "rbac_assignment",
        "identifier": clean_id,
        "entity_type": entity_type.strip().upper(),
        "roles": roles,
        "updated_at": datetime.now(UTC).isoformat(),
    }
    container.upsert_item(doc)


def delete_rbac_assignment(identifier: str) -> bool:
    container = get_container()
    clean_id = identifier.strip().lower()
    doc_id = f"rbac_{clean_id}"
    try:
        container.delete_item(item=doc_id, partition_key=doc_id)
        return True
    except CosmosResourceNotFoundError:
        return False


# -----------------------------------------------------------------------------
# Suppression définitive & Registre d'exclusion Flotte (Anti-résurrection)
# -----------------------------------------------------------------------------
def get_deleted_vehicle_ids() -> set[str]:
    try:
        container = get_container()
        reg = container.read_item(
            item="SYSTEM_DELETED_VEHICLES", partition_key="SYSTEM_DELETED_VEHICLES"
        )
        if isinstance(reg, dict):
            return {
                str(x).upper().strip()
                for x in (reg.get("deleted_ids") or [])
                if str(x or "").strip()
            }
    except (CosmosResourceNotFoundError, RuntimeError):
        return set()
    except Exception as exc:  # noqa: BLE001
        print(f"ℹ️ [STATE STORE] Lecture SYSTEM_DELETED_VEHICLES ignorée : {exc}")
    return set()


def delete_vehicle_permanently(truck_id: str) -> dict[str, Any]:
    container = get_container()
    clean_id = str(truck_id or "").upper().strip()
    if not clean_id:
        return {"deleted": False, "truck_id": ""}

    now_iso = datetime.now(UTC).isoformat()
    deleted_docs = 0

    for candidate_id in {clean_id, str(truck_id).strip()}:
        try:
            container.delete_item(item=candidate_id, partition_key=candidate_id)
            deleted_docs += 1
        except CosmosResourceNotFoundError:
            pass

    active_docs = list(
        container.query_items(
            query=(
                "SELECT c.id FROM c WHERE UPPER(c.truck_id) = @tid "
                "AND NOT STARTSWITH(c.id, 'HIST-') "
                "AND NOT STARTSWITH(c.id, 'SYSTEM') "
                "AND NOT STARTSWITH(c.id, 'RBAC') "
                "AND NOT STARTSWITH(c.id, 'rbac_') "
                "AND c.id != 'DOMAIN_PROFILE'"
            ),
            parameters=[{"name": "@tid", "value": clean_id}],
            enable_cross_partition_query=True,
        )
    )
    for doc in active_docs:
        doc_id = doc.get("id")
        if doc_id:
            try:
                container.delete_item(item=doc_id, partition_key=doc_id)
                deleted_docs += 1
            except CosmosResourceNotFoundError:
                pass

    reg_id = "SYSTEM_DELETED_VEHICLES"
    try:
        reg = container.read_item(item=reg_id, partition_key=reg_id)
    except CosmosResourceNotFoundError:
        reg = {
            "id": reg_id,
            "truck_id": reg_id,
            "type": "system_config",
            "deleted_ids": [],
            "deleted_at": {},
        }

    deleted_set = {str(x).upper().strip() for x in (reg.get("deleted_ids") or []) if x}
    deleted_set.add(clean_id)
    deleted_at = dict(reg.get("deleted_at") or {})
    deleted_at[clean_id] = now_iso

    reg["id"] = reg_id
    reg["truck_id"] = reg_id
    reg["type"] = "system_config"
    reg["deleted_ids"] = sorted(deleted_set)
    reg["deleted_at"] = deleted_at
    reg["updated_at"] = now_iso
    container.upsert_item(reg)

    return {"deleted": True, "truck_id": clean_id, "deleted_count": deleted_docs}


def clear_deleted_vehicles_registry(truck_id: str | None = None) -> None:
    container = get_container()
    reg_id = "SYSTEM_DELETED_VEHICLES"
    try:
        reg = container.read_item(item=reg_id, partition_key=reg_id)
    except CosmosResourceNotFoundError:
        return

    if truck_id is None:
        reg["deleted_ids"] = []
        reg["deleted_at"] = {}
    else:
        clean_id = truck_id.upper().strip()
        reg["deleted_ids"] = [
            x
            for x in (reg.get("deleted_ids") or [])
            if str(x).upper().strip() != clean_id
        ]
        if isinstance(reg.get("deleted_at"), dict):
            reg["deleted_at"].pop(clean_id, None)
    reg["updated_at"] = datetime.now(UTC).isoformat()
    container.upsert_item(reg)
