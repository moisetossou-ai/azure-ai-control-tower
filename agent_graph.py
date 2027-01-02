from __future__ import annotations

"""
agent_graph.py - VERSION CONFORME RGPD, EU AI ACT, SLA PRO & PROFIL MÉTIER DYNAMIQUE
===================================================================================
GRAPHE MULTI-AGENTS PARALLÈLE (FAN-OUT/FAN-IN) : FRET / TAXITOUR / CARVISITE
===================================================================================
"""

import asyncio
import json
import math
import os
import re
import time
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from typing import Any, NotRequired, TypedDict

import httpx
from dotenv import load_dotenv

# Ne jamais écraser les variables injectées par Azure Container Apps
load_dotenv(override=False)

# =============================================================================
# 0. INITIALISATION AUTONOME D'OPENTELEMETRY (MICROSOFT FOUNDRY & APP INSIGHTS)
# =============================================================================
_graph_tracer = None
Status = None
StatusCode = None
APPINSIGHTS_CONN_STR = os.getenv("APPLICATIONINSIGHTS_CONNECTION_STRING")

try:
    from opentelemetry import trace
    from opentelemetry.trace import Status, StatusCode

    if APPINSIGHTS_CONN_STR:
        os.environ.setdefault(
            "OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT", "false"
        )
        os.environ.setdefault("OTEL_SERVICE_NAME", "app-tourcontrole-web")

        if not getattr(trace, "_tourcontrole_otel_configured", False):
            try:
                from azure.monitor.opentelemetry import configure_azure_monitor

                configure_azure_monitor(
                    connection_string=APPINSIGHTS_CONN_STR,
                    logger_name="tourcontrole.langgraph.graph",
                )
            except Exception as e:  # noqa: BLE001
                print(f"ℹ️ [TRACING] Azure Monitor déjà initialisé : {e}")

            try:
                from opentelemetry.instrumentation.openai_v2 import OpenAIInstrumentor

                instrumentor = OpenAIInstrumentor()
                if not getattr(
                    instrumentor, "_is_instrumented_by_opentelemetry", False
                ):
                    instrumentor.instrument()
            except Exception as e:  # noqa: BLE001
                print(f"ℹ️ [TRACING] OpenAIInstrumentor ignoré : {e}")

            trace._tourcontrole_otel_configured = True  # type: ignore[attr-defined]

    _graph_tracer = trace.get_tracer("tourcontrole.langgraph.nodes")
except Exception as e:  # noqa: BLE001
    print(f"⚠️ [TRACING] Tracer LangGraph non actif : {e}")
    _graph_tracer = None

from langchain_openai import AzureChatOpenAI
from langgraph.graph import END, StateGraph

from fabric_kql_service import (
    auditer_decision_agent,
    query_dock_availability_fabric,
    query_driver_rse_fabric,
)


def _node_span(name: str):
    """Crée un sous-span OpenTelemetry par nœud LangGraph si disponible."""
    if _graph_tracer is not None:
        return _graph_tracer.start_as_current_span(name)
    return nullcontext()


def _mark_span_error(span: Any, message: str, exc: Exception | None = None) -> None:
    """Marque explicitement le span OpenTelemetry en erreur (StatusCode.ERROR)."""
    if span is None:
        return
    if exc is not None:
        span.record_exception(exc)
    if Status is not None and StatusCode is not None:
        span.set_status(Status(StatusCode.ERROR, message))


def _mark_span_ok(span: Any) -> None:
    """Marque explicitement le span OpenTelemetry en succès (StatusCode.OK)."""
    if span is not None and Status is not None and StatusCode is not None:
        span.set_status(Status(StatusCode.OK))


DEPLOYMENT_NAME = (
    os.getenv("AZURE_OPENAI_DEPLOYMENT_NAME")
    or os.getenv("AZURE_OPENAI_DEPLOYMENT")
    or "gpt-4o-mini"
)

MODEL_NAME_PATTERN = re.compile(r"^[a-zA-Z0-9._-]{2,64}$")

AZURE_MAPS_KEY = os.getenv("AZURE_MAPS_SUBSCRIPTION_KEY")
AZURE_MAPS_ROUTE_URL = "https://atlas.microsoft.com/route/directions/json"

# Référentiel GPS unifié : Entrepôts Fret + Stations TaxiTour + Escales CarVisite
WAREHOUSE_COORDS: dict[str, tuple[float, float]] = {
    # Fret / Logistique
    "WH-LIL": (50.6292, 3.0573),
    "WH-MRS": (43.2965, 5.3698),
    "WH-BDX": (44.8378, -0.5792),
    "WH-STR": (48.5734, 7.7521),
    "WH-LYO": (45.7640, 4.8357),
    "WH-ROU": (49.4432, 1.0999),
    "WH-CLE": (45.7772, 3.0870),
    "WH-TLS": (43.6047, 1.4442),
    "WH-MET": (49.1193, 6.1757),
    "WH-NTE": (47.2184, -1.5536),
    "WH-MPL": (43.6108, 3.8767),
    "WH-NCE": (43.7102, 7.2620),
    "WH-LMG": (45.8336, 1.2611),
    "WH-LMS": (48.0061, 0.1996),
    "WH-MLH": (47.7508, 7.3359),
    "WH-RNS": (48.1173, -1.6778),
    "WH-CHM": (45.5646, 5.9178),
    "WH-PAU": (43.2951, -0.3708),
    "WH-HAV": (49.4944, 0.1079),
    "JIT_FACTORY": (50.6292, 3.0573),
    "PORT_EXPORT": (49.4944, 0.1079),
    "ECOMMERCE_HUB": (45.7640, 4.8357),
    "STANDARD_WH": (50.6292, 3.0573),
    "CONSTRUCTION": (44.8378, -0.5792),
    "WH-GEN": (50.6292, 3.0573),
    # TaxiTour (Aéroports, Gares & Hubs urbains grandes métropoles)
    "HUB_CDG": (49.0097, 2.5479),
    "HUB_ORLY": (48.7262, 2.3652),
    "GARE_LYON": (48.8443, 2.3744),
    "LA_DEFENSE": (48.8918, 2.2384),
    "HUB_LYON": (45.7256, 5.0811),
    "HUB_MARSEILLE": (43.4393, 5.2214),
    "HUB_BORDEAUX": (44.8283, -0.7156),
    "HUB_LILLE": (50.5633, 3.0869),
    "HUB_NICE": (43.6584, 7.2159),
    "HUB_TOULOUSE": (43.6291, 1.3638),
    "HUB_NANTES": (47.1532, -1.6107),
    # CarVisite (Monuments & Escales touristiques grandes villes de France)
    "ESCALE_EIFFEL": (48.8584, 2.2945),
    "ESCALE_LOUVRE": (48.8606, 2.3376),
    "ESCALE_LYON": (45.7578, 4.8320),
    "ESCALE_MARSEILLE": (43.2951, 5.3744),
    "ESCALE_BORDEAUX": (44.8412, -0.5700),
    "ESCALE_NICE": (43.6952, 7.2653),
    "ESCALE_LILLE": (50.6372, 3.0633),
    # Médical / Santé (MediTrack)
    "HOP-NECKER": (48.8458, 2.3156),
    "HOP-LYON": (45.7435, 4.8830),
    "HOP-TIMONE": (43.2896, 5.4045),
    "CHU-BORDEAUX": (44.8286, -0.6062),
    # Astreinte SAV / Ascenseurs (LiftGuard)
    "TOUR-DEFENSE": (48.8924, 2.2360),
    "TOUR-PARTDIEU": (45.7612, 4.8565),
    "SECTEUR-EST": (48.8400, 2.3830),
    "SECTEUR-SUD": (43.3026, 5.3806),
    # Héliports & Ports (HéliCôte / SeaShuttle)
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

CRITICAL_INCIDENT_KEYWORDS = {
    "accident",
    "panne",
    "crevaison",
    "température",
    "frigo",
    "chaine du froid",
    "chaîne du froid",
    "douane",
    "blessé",
    "incendie",
    "fuite",
    "vol",
    "urgence",
    "critique",
    "vip",
    "aéroport",
    "aeroport",
    "correspondance",
    "monument",
}


def _has_critical_keyword(text: str) -> bool:
    lowered = text.lower()
    return any(kw in lowered for kw in CRITICAL_INCIDENT_KEYWORDS)


def normalize_model_name(candidate: str | None) -> str:
    """Valide et nettoie un nom de déploiement LLM, ou retourne DEPLOYMENT_NAME par défaut."""
    cleaned = str(candidate or "").strip()
    if cleaned and MODEL_NAME_PATTERN.match(cleaned):
        return cleaned
    return DEPLOYMENT_NAME


# =============================================================================
# CACHE GÉOSPATIAL & PROFIL MÉTIER DYNAMIQUE COSMOS DB (HOT-RELOAD)
# =============================================================================
_MAPS_CACHE_CONTAINER = None
ROUTE_CACHE_TTL_SECONDS = int(os.getenv("AZURE_MAPS_CACHE_TTL_SECONDS", "1800"))

_DOMAIN_PROFILE_CACHE: dict[str, Any] = {
    "expires_at": 0.0,
    "data": {
        "domain_key": "FRET",
        "brand_name": "Tour de Contrôle",
        "vehicle_singular": "Camion",
        "vehicle_plural": "Camions",
        "vehicle_prefix": "TRUCK",
        "travel_mode": "truck",
        "cargo_label": "Fret",
        "hub_label": "Entrepôt / Quai",
        "sla_matrix": {},
        "llm_system_prompt": (
            "Tu es le Superviseur d'une Tour de Contrôle Fret. "
            "Résume la situation en français simple et courant en 4 puces courtes "
            "(Trajet, Causes, Coût du retard, Action), sans aucun terme technique "
            "(interdiction d'écrire PENDING, HITL, RSE, SLA, ETA, escalade ou token)."
        ),
    },
}


def _get_maps_cache_container():
    global _MAPS_CACHE_CONTAINER
    if _MAPS_CACHE_CONTAINER is not None:
        return _MAPS_CACHE_CONTAINER
    endpoint = (os.getenv("COSMOS_ENDPOINT") or "").strip()
    key = (os.getenv("COSMOS_KEY") or os.getenv("AZURE_COSMOS_KEY") or "").strip()
    db_name = os.getenv("COSMOS_DATABASE", "TourDeControleDB")
    coll_name = os.getenv("COSMOS_CONTAINER", "production_state")
    if not endpoint:
        return None
    try:
        from azure.cosmos import CosmosClient

        if key:
            client = CosmosClient(endpoint, credential=key)
        else:
            from azure.identity import DefaultAzureCredential

            client = CosmosClient(endpoint, credential=DefaultAzureCredential())
        _MAPS_CACHE_CONTAINER = client.get_database_client(
            db_name
        ).get_container_client(coll_name)
    except Exception as exc:  # noqa: BLE001
        print(f"⚠️ [COSMOS GRAPH CACHE] Connexion ignorée : {exc}")
        return None
    return _MAPS_CACHE_CONTAINER


def _read_domain_profile_cached_sync() -> dict[str, Any]:
    """Lit DOMAIN_PROFILE depuis Cosmos DB avec un cache mémoire de 15 s (bascule à chaud)."""
    now_ts = time.monotonic()
    if now_ts < _DOMAIN_PROFILE_CACHE["expires_at"]:
        return _DOMAIN_PROFILE_CACHE["data"]

    container = _get_maps_cache_container()
    if container is not None:
        try:
            doc = container.read_item(
                item="DOMAIN_PROFILE", partition_key="DOMAIN_PROFILE"
            )
            if isinstance(doc, dict):
                merged = {**_DOMAIN_PROFILE_CACHE["data"], **doc}
                _DOMAIN_PROFILE_CACHE["data"] = merged
                _DOMAIN_PROFILE_CACHE["expires_at"] = now_ts + 15.0
                return merged
        except Exception as err:  # noqa: BLE001
            print(f"ℹ️ [DOMAIN PROFILE] Profil par défaut conservé : {err}")

    _DOMAIN_PROFILE_CACHE["expires_at"] = now_ts + 15.0
    return _DOMAIN_PROFILE_CACHE["data"]


def _resolve_travel_mode(profile: dict[str, Any]) -> str:
    """Détermine le mode de transport (truck, car, bus, air ou sea) selon le profil métier actif."""
    explicit_mode = str(profile.get("travel_mode") or "").lower().strip()
    if explicit_mode == "maritime":
        explicit_mode = "sea"
    if explicit_mode in {"truck", "car", "bus", "air", "sea"}:
        return explicit_mode

    domain_key = str(profile.get("domain_key") or "").upper().strip()
    prefix = str(profile.get("vehicle_prefix") or "").upper().strip()
    singular = str(profile.get("vehicle_singular") or "").lower().strip()
    if (
        domain_key == "HELICO"
        or prefix == "HELI"
        or "hélico" in singular
        or "helico" in singular
    ):
        return "air"
    if (
        domain_key == "MARITIME"
        or prefix == "BOAT"
        or "vedette" in singular
        or "bateau" in singular
    ):
        return "sea"
    if (
        domain_key in {"TAXITOUR", "MEDICAL", "ASCENSEUR"}
        or prefix in {"TAXI", "MED", "TECH"}
        or singular in {"voiture", "taxi"}
    ):
        return "car"
    if (
        domain_key == "CARVISITE"
        or prefix == "BUS"
        or singular in {"car", "bus", "autocar"}
    ):
        return "bus"
    return "truck"


def _build_route_cache_id(
    origin: tuple[float, float], warehouse_id: str, travel_mode: str = "truck"
) -> str:
    clean_wh = str(warehouse_id or "WH-GEN").upper().strip()
    return f"ROUTE-CACHE_{travel_mode.upper()}_{round(origin[0], 2):.2f}_{round(origin[1], 2):.2f}_{clean_wh}"


def _normalize_and_downsample_route_points(
    raw_points: Any, max_points: int = 120
) -> list[list[float]]:
    """
    Valide, arrondit à 5 décimales et échantillonne la polyligne routière Azure Maps
    afin de garantir un stockage léger et fiable dans Cosmos DB sans perdre le tracé réel.
    """
    if not isinstance(raw_points, list):
        return []
    cleaned: list[list[float]] = []
    for pt in raw_points:
        if isinstance(pt, (list, tuple)) and len(pt) >= 2:
            try:
                lat_f = round(float(pt[0]), 5)
                lng_f = round(float(pt[1]), 5)
                if (
                    math.isfinite(lat_f)
                    and math.isfinite(lng_f)
                    and (not cleaned or cleaned[-1] != [lat_f, lng_f])
                ):
                    cleaned.append([lat_f, lng_f])
            except (TypeError, ValueError):
                continue

    total = len(cleaned)
    if total <= max_points or max_points < 4:
        return cleaned

    sampled: list[list[float]] = [cleaned[0]]
    stride = (total - 1) / float(max_points - 1)
    for i in range(1, max_points - 1):
        idx = round(i * stride)
        pt = cleaned[min(idx, total - 2)]
        if sampled[-1] != pt:
            sampled.append(pt)
    if sampled[-1] != cleaned[-1]:
        sampled.append(cleaned[-1])
    return sampled


def _read_cached_route_sync(cache_id: str) -> dict[str, Any] | None:
    container = _get_maps_cache_container()
    if container is None:
        return None
    try:
        doc = container.read_item(item=cache_id, partition_key=cache_id)
        if isinstance(doc, dict):
            pts = _normalize_and_downsample_route_points(
                doc.get("route_points"), max_points=140
            )
            if len(pts) >= 3:
                doc["route_points"] = pts
                return doc
    except Exception:  # noqa: BLE001
        return None
    return None


def _write_cached_route_sync(
    cache_id: str,
    route_data: dict[str, Any],
    ttl_seconds: int = ROUTE_CACHE_TTL_SECONDS,
) -> None:
    container = _get_maps_cache_container()
    if container is None:
        return
    compact_points = _normalize_and_downsample_route_points(
        route_data.get("route_points"), max_points=120
    )
    if len(compact_points) < 3:
        return
    try:
        doc = {
            "id": cache_id,
            "truck_id": cache_id,
            "type": "ROUTE_CACHE",
            "ttl": ttl_seconds,
            "cached_at": datetime.now(UTC).isoformat(),
            "distance_km": route_data["distance_km"],
            "travel_time_minutes": route_data["travel_time_minutes"],
            "traffic_delay_minutes": route_data["traffic_delay_minutes"],
            "no_traffic_minutes": route_data["no_traffic_minutes"],
            "route_points": compact_points,
        }
        container.upsert_item(doc)
    except Exception as exc:  # noqa: BLE001
        print(f"⚠️ [AZURE MAPS CACHE] Écriture cache ignorée ({cache_id}) : {exc}")


def _haversine_fallback(
    origin: tuple[float, float],
    destination: tuple[float, float],
    travel_mode: str = "truck",
) -> dict[str, Any]:
    """Calcul géodésique de secours adapté au type de véhicule si Azure Maps est absent."""
    lat1, lon1 = map(math.radians, origin)
    lat2, lon2 = map(math.radians, destination)
    dlat = lat2 - lat1
    dlon = lon2 - lon1
    a = (
        math.sin(dlat / 2) ** 2
        + math.cos(lat1) * math.cos(lat2) * math.sin(dlon / 2) ** 2
    )
    detour_factor = (
        1.0 if travel_mode == "air" else (1.05 if travel_mode == "sea" else 1.18)
    )
    distance_km = round(6371.0 * 2 * math.asin(math.sqrt(a)) * detour_factor, 1)
    speed_by_mode = {
        "air": 210.0,
        "sea": 38.0,
        "car": 48.0,
        "bus": 55.0,
        "truck": 72.0,
    }
    avg_speed_kmh = speed_by_mode.get(travel_mode, 72.0)
    min_duration = 5 if travel_mode == "air" else 10
    travel_min = max(min_duration, round((distance_km / avg_speed_kmh) * 60))
    source_label = (
        "couloir-aerien-vfr"
        if travel_mode == "air"
        else (
            "liaison-maritime-vhf"
            if travel_mode == "sea"
            else f"fallback-haversine-{travel_mode}"
        )
    )
    return {
        "source": source_label,
        "distance_km": distance_km,
        "travel_time_minutes": travel_min,
        "traffic_delay_minutes": 0,
        "no_traffic_minutes": travel_min,
        "route_points": [
            [origin[0], origin[1]],
            [destination[0], destination[1]],
        ],
    }


async def fetch_azure_maps_truck_route(
    origin_lat: float,
    origin_lng: float,
    warehouse_id: str,
    travel_mode: str = "truck",
) -> dict[str, Any]:
    """
    Interroge d'abord le cache géospatial Cosmos DB (TTL 30 min), puis Azure Maps Route Directions
    avec trafic temps réel adapté au mode de transport actif (truck, car ou bus).
    """
    clean_wh = str(warehouse_id).upper().strip()
    dest_lat, dest_lng = WAREHOUSE_COORDS.get(clean_wh, WAREHOUSE_COORDS["WH-GEN"])
    profile_doc = _read_domain_profile_cached_sync()
    custom_depots = profile_doc.get("depots") if isinstance(profile_doc, dict) else None
    if isinstance(custom_depots, list):
        for dep in custom_depots:
            if not isinstance(dep, dict):
                continue
            if str(dep.get("id") or "").upper().strip() == clean_wh:
                try:
                    c_lat = float(dep["lat"])
                    c_lng = float(dep["lng"])
                    if -90.0 <= c_lat <= 90.0 and -180.0 <= c_lng <= 180.0:
                        dest_lat, dest_lng = c_lat, c_lng
                except (KeyError, TypeError, ValueError):
                    pass
                break
    origin = (float(origin_lat), float(origin_lng))
    destination = (dest_lat, dest_lng)

    if travel_mode in {"air", "sea"}:
        return _haversine_fallback(origin, destination, travel_mode)

    cache_id = _build_route_cache_id(origin, clean_wh, travel_mode)
    cached = await asyncio.to_thread(_read_cached_route_sync, cache_id)
    if cached and len(cached.get("route_points", [])) >= 3:
        cached_pts = list(cached["route_points"])
        start_pt = [round(origin[0], 5), round(origin[1], 5)]
        if (
            abs(cached_pts[0][0] - start_pt[0]) > 0.0005
            or abs(cached_pts[0][1] - start_pt[1]) > 0.0005
        ):
            cached_pts = [start_pt, *cached_pts[1:]]
        return {
            "source": "azure-maps-cached",
            "distance_km": cached["distance_km"],
            "travel_time_minutes": cached["travel_time_minutes"],
            "traffic_delay_minutes": cached.get("traffic_delay_minutes", 0),
            "no_traffic_minutes": cached["no_traffic_minutes"],
            "route_points": cached_pts,
        }

    if not AZURE_MAPS_KEY:
        return _haversine_fallback(origin, destination, travel_mode)

    params = {
        "api-version": "1.0",
        "subscription-key": AZURE_MAPS_KEY,
        "query": f"{origin[0]},{origin[1]}:{destination[0]},{destination[1]}",
        "traffic": "true",
        "travelMode": travel_mode,
        "routeType": "fastest",
        "computeTravelTimeFor": "all",
        "vehicleCommercial": "true" if travel_mode in {"truck", "bus"} else "false",
    }

    try:
        async with httpx.AsyncClient(timeout=6.0) as client:
            resp = await client.get(AZURE_MAPS_ROUTE_URL, params=params)
            resp.raise_for_status()
            payload = resp.json()

        routes = payload.get("routes") or []
        if not routes:
            return _haversine_fallback(origin, destination, travel_mode)

        best_route = routes[0]
        summary = best_route.get("summary", {})

        travel_sec = int(summary.get("travelTimeInSeconds", 0))
        traffic_delay_sec = int(summary.get("trafficDelayInSeconds", 0))
        no_traffic_sec = int(
            summary.get(
                "noTrafficTravelTimeInSeconds", max(0, travel_sec - traffic_delay_sec)
            )
        )
        length_meters = int(summary.get("lengthInMeters", 0))

        route_points: list[list[float]] = []
        for leg in best_route.get("legs", []):
            for pt in leg.get("points", []):
                lat = pt.get("latitude")
                lng = pt.get("longitude")
                if lat is not None and lng is not None:
                    route_points.append([float(lat), float(lng)])

        compact_route_points = _normalize_and_downsample_route_points(
            route_points, max_points=120
        )
        live_result = {
            "source": f"azure-maps-live-{travel_mode}",
            "distance_km": round(length_meters / 1000.0, 1),
            "travel_time_minutes": max(1, round(travel_sec / 60)),
            "traffic_delay_minutes": max(0, round(traffic_delay_sec / 60)),
            "no_traffic_minutes": max(1, round(no_traffic_sec / 60)),
            "route_points": compact_route_points
            if len(compact_route_points) >= 2
            else [[origin[0], origin[1]], [destination[0], destination[1]]],
        }
        if len(compact_route_points) >= 3:
            await asyncio.to_thread(_write_cached_route_sync, cache_id, live_result)
        return live_result
    except Exception as exc:  # noqa: BLE001
        print(f"⚠️ [AZURE MAPS] Erreur API Route Directions ({exc}), bascule Haversine.")
        return _haversine_fallback(origin, destination, travel_mode)


# =============================================================================
# INITIALISATION RÉSILIENTE & VALIDATION CANARY DES MODÈLES (FOUNDRY + APIM)
# =============================================================================
_DYNAMIC_CLIENT_CACHE: dict[str, list[AzureChatOpenAI]] = {}
SUPERVISOR_STANDARD_MAX_TOKENS = int(os.getenv("SUPERVISOR_MAX_TOKENS", "165"))
SUPERVISOR_REASONING_MAX_TOKENS = int(
    os.getenv("SUPERVISOR_REASONING_MAX_TOKENS", "420")
)
_REASONING_MODEL_RE = re.compile(r"(?:^|[-_/])(gpt-5|o1|o3|o4)", re.IGNORECASE)


def _default_max_tokens_for_model(deployment_name: str) -> int:
    """Calibre le plafond FinOps de sortie selon la famille du modèle (standard vs raisonnement)."""
    if _REASONING_MODEL_RE.search(str(deployment_name or "")):
        return SUPERVISOR_REASONING_MAX_TOKENS
    return SUPERVISOR_STANDARD_MAX_TOKENS


def _default_temperature_for_model(deployment_name: str) -> float:
    """Applique 1.0 sur les modèles de raisonnement (contrainte API Azure) et 0.1 sur les modèles standards."""
    if _REASONING_MODEL_RE.search(str(deployment_name or "")):
        return 1.0
    return 0.1


def _has_managed_identity_context() -> bool:
    """Détecte un contexte Managed Identity (ACA/Azure) ou une activation explicite OIDC."""
    return bool(
        os.getenv("USE_DEFAULT_AZURE_CREDENTIAL", "").strip().lower() == "true"
        or os.getenv("IDENTITY_ENDPOINT")
        or os.getenv("MSI_ENDPOINT")
        or os.getenv("AZURE_CLIENT_ID")
    )


def _resolve_endpoint_label(client: Any, idx: int = 0) -> str:
    """Identifie de manière fiable l'endpoint réellement sollicité pour la piste d'audit EU AI Act."""
    apim_ep = (os.getenv("AZURE_APIM_ENDPOINT") or "").strip().rstrip("/").lower()
    raw_client_ep = getattr(client, "azure_endpoint", None)
    client_ep = (
        raw_client_ep.strip().rstrip("/").lower()
        if isinstance(raw_client_ep, str)
        else ""
    )
    if apim_ep and client_ep == apim_ep:
        return "Azure API Management (APIM)"
    if client_ep:
        return "Azure OpenAI Direct"
    return (
        "Azure API Management (APIM)"
        if (idx == 0 and apim_ep)
        else "Azure OpenAI Direct"
    )


def _build_chat_client(
    endpoint: str | None,
    api_key: str | None,
    api_version: str,
    deployment_name: str = DEPLOYMENT_NAME,
    *,
    apim_subscription_key: str | None = None,
    use_managed_identity: bool = False,
    max_retries: int = 2,
    timeout: float = 25.0,
    max_tokens: int | None = None,
) -> AzureChatOpenAI | None:
    clean_ep = (endpoint or "").strip()
    if not clean_ep or (not api_key and not use_managed_identity):
        return None
    kwargs: dict[str, Any] = {
        "azure_endpoint": clean_ep,
        "azure_deployment": deployment_name,
        "api_version": api_version,
        "temperature": _default_temperature_for_model(deployment_name),
        "max_retries": max_retries,
        "timeout": timeout,
    }
    header_sub_key = apim_subscription_key or api_key
    if header_sub_key:
        kwargs["default_headers"] = {"Ocp-Apim-Subscription-Key": header_sub_key}
    if max_tokens is not None:
        kwargs["max_tokens"] = max_tokens

    try:
        if use_managed_identity:
            from azure.identity import DefaultAzureCredential, get_bearer_token_provider

            kwargs["azure_ad_token_provider"] = get_bearer_token_provider(
                DefaultAzureCredential(),
                "https://cognitiveservices.azure.com/.default",
            )
        else:
            kwargs["api_key"] = api_key
        return AzureChatOpenAI(**kwargs)
    except Exception as e:  # noqa: BLE001
        if use_managed_identity and api_key:
            try:
                kwargs.pop("azure_ad_token_provider", None)
                kwargs["api_key"] = api_key
                return AzureChatOpenAI(**kwargs)
            except Exception as fallback_err:  # noqa: BLE001
                print(
                    f"⚠️ [LLM CLIENT INIT] Échec repli clé sur {clean_ep} ({deployment_name}) : {fallback_err}"
                )
                return None
        print(f"⚠️ [LLM CLIENT INIT] Échec sur {clean_ep} ({deployment_name}) : {e}")
        return None


def _init_resilient_llms(
    deployment_name: str = DEPLOYMENT_NAME,
    *,
    max_retries: int = 2,
    timeout: float = 25.0,
    max_tokens: int | None = None,
) -> list[AzureChatOpenAI]:
    """Ordonnancement Enterprise : 1. Passerelle APIM (primaire) -> 2. Foundry Direct (failover)."""
    api_version = os.getenv("AZURE_OPENAI_API_VERSION", "2024-12-01-preview")
    apim_ep = (os.getenv("AZURE_APIM_ENDPOINT") or "").strip()
    direct_ep = (os.getenv("AZURE_OPENAI_ENDPOINT") or "").strip()
    apim_key = (os.getenv("AZURE_APIM_SUBSCRIPTION_KEY") or "").strip() or None
    direct_key = (os.getenv("AZURE_OPENAI_API_KEY") or "").strip() or None

    prefer_mi = (
        os.getenv("USE_DEFAULT_AZURE_CREDENTIAL", "").strip().lower() == "true"
    )
    mi_available = _has_managed_identity_context()

    clients: list[AzureChatOpenAI] = []

    if apim_ep:
        apim_eff_key = apim_key or direct_key
        apim_client = _build_chat_client(
            apim_ep,
            apim_eff_key,
            api_version,
            deployment_name=deployment_name,
            apim_subscription_key=apim_key,
            use_managed_identity=prefer_mi or (mi_available and not apim_eff_key),
            max_retries=max_retries,
            timeout=timeout,
            max_tokens=max_tokens,
        )
        if apim_client is not None:
            clients.append(apim_client)

    if direct_ep and direct_ep.rstrip("/").lower() != apim_ep.rstrip("/").lower():
        direct_eff_key = direct_key or apim_key
        direct_client = _build_chat_client(
            direct_ep,
            direct_eff_key,
            api_version,
            deployment_name=deployment_name,
            use_managed_identity=prefer_mi or (mi_available and not direct_eff_key),
            max_retries=max_retries,
            timeout=timeout,
            max_tokens=max_tokens,
        )
        if direct_client is not None:
            clients.append(direct_client)

    if not clients and deployment_name == DEPLOYMENT_NAME:
        print("ℹ️ [LLM INIT] Aucun client cloud actif. Mode déterministe local activé.")
    return clients


def get_clients_for_deployment(deployment_name: str) -> list[AzureChatOpenAI]:
    """Retourne les clients LLM résilients en cache avec plafond FinOps de tokens."""
    target = normalize_model_name(deployment_name)
    if target not in _DYNAMIC_CLIENT_CACHE:
        _DYNAMIC_CLIENT_CACHE[target] = _init_resilient_llms(
            target,
            max_tokens=_default_max_tokens_for_model(target),
        )
    return _DYNAMIC_CLIENT_CACHE[target]


llm_clients = get_clients_for_deployment(DEPLOYMENT_NAME)
llm = llm_clients[0] if llm_clients else None


async def validate_llm_deployment(candidate_model: str) -> dict[str, Any]:
    """Sas de validation Canary avant bascule de déploiement LLM."""
    model_name = (candidate_model or "").strip()
    if not MODEL_NAME_PATTERN.match(model_name):
        return {
            "valid": False,
            "model": model_name,
            "error": (
                "Nom de déploiement invalide (2 à 64 caractères autorisés : "
                "lettres, chiffres, '.', '_', '-')."
            ),
        }

    canary_clients = _init_resilient_llms(
        deployment_name=model_name,
        max_retries=0,
        timeout=10.0,
        max_tokens=45,
    )
    if not canary_clients:
        return {
            "valid": False,
            "model": model_name,
            "error": "Aucun endpoint Azure OpenAI / Foundry ou APIM configuré sur le serveur.",
        }

    test_prompt = (
        "Réponds uniquement par ce JSON strict sans texte autour : "
        '{"arbitration_summary": "OK_CANARY"}'
    )
    last_error = f"Échec de validation sur le déploiement '{model_name}'."

    for idx, client in enumerate(canary_clients):
        endpoint_label = _resolve_endpoint_label(client, idx)
        try:
            t0 = time.perf_counter()
            response = await client.ainvoke(test_prompt)
            latency_ms = round((time.perf_counter() - t0) * 1000)

            summary, p_tok, c_tok = _extract_summary_and_tokens(response)
            if not summary:
                last_error = f"{endpoint_label} : réponse vide ou JSON non conforme."
                continue

            _DYNAMIC_CLIENT_CACHE[model_name] = _init_resilient_llms(
                model_name,
                max_tokens=_default_max_tokens_for_model(model_name),
            )

            return {
                "valid": True,
                "model": model_name,
                "endpoint_used": endpoint_label,
                "latency_ms": latency_ms,
                "tokens_used": p_tok + c_tok,
            }
        except Exception as exc:  # noqa: BLE001
            err_msg = str(exc)
            if "DeploymentNotFound" in err_msg or "404" in err_msg:
                last_error = f"{endpoint_label} : déploiement '{model_name}' introuvable dans Foundry/APIM (404)."
            elif "401" in err_msg or "403" in err_msg:
                last_error = f"{endpoint_label} : accès refusé (401/403) — vérifiez les droits RBAC ou la clé APIM."
            elif "429" in err_msg:
                last_error = (
                    f"{endpoint_label} : quota TPM dépassé (429) sur '{model_name}'."
                )
            else:
                last_error = f"{endpoint_label} : {err_msg[:200]}"

    return {
        "valid": False,
        "model": model_name,
        "error": last_error,
    }


# =============================================================================
# GARDE-FOU RGPD (ART. 5) : DÉTECTION & MASQUAGE PII AVANT ENVOI AU LLM
# =============================================================================
_EMAIL_RE = re.compile(r"[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+")
_PHONE_RE = re.compile(r"(?:\+33|0)[1-9](?:[\s.-]?\d{2}){4}")
_HONORIFIC_NAME_RE = re.compile(
    r"\b(?:M\.|Mme|Monsieur|Madame|chauffeur|conducteur)\s+([A-ZÉÈÊÀÂÎÔÛÇ][a-zéèêàâîôûç-]+(?:\s+[A-ZÉÈÊÀÂÎÔÛÇ][a-zéèêàâîôûç-]+)?)",
    flags=re.UNICODE,
)


def _sanitize_pii_for_llm(text: str) -> tuple[str, int]:
    """Masque toute donnée nominative résiduelle avant sérialisation vers Azure OpenAI."""
    if not text:
        return "", 0
    redactions = 0

    def _sub_email(m: re.Match) -> str:
        nonlocal redactions
        redactions += 1
        return "[EMAIL_MASQUÉ_RGPD]"

    def _sub_phone(m: re.Match) -> str:
        nonlocal redactions
        redactions += 1
        return "[TÉL_MASQUÉ_RGPD]"

    def _sub_name(m: re.Match) -> str:
        nonlocal redactions
        redactions += 1
        prefix = m.group(0).split()[0]
        return f"{prefix} [IDENTITÉ_PSEUDONYMISÉE_RGPD]"

    cleaned = _EMAIL_RE.sub(_sub_email, text)
    cleaned = _PHONE_RE.sub(_sub_phone, cleaned)
    cleaned = _HONORIFIC_NAME_RE.sub(_sub_name, cleaned)
    return cleaned, redactions


# =============================================================================
# 1. ÉTAT PARTAGÉ DU GRAPHE (CONTRAT DE DONNÉES LOGISTICS_STATE)
# =============================================================================
class LogisticsState(TypedDict):
    truck_id: str
    driver_token: str
    delay_minutes: int
    current_axis: str
    warehouse_id: str
    incident_reason: str
    priority: int
    selected_model: NotRequired[str | None]
    latitude: NotRequired[float | None]
    longitude: NotRequired[float | None]
    cargo_type: str | None
    driver_voice_transcript: str | None
    warehouse_text_note: str | None
    domain_key: NotRequired[str | None]
    travel_mode: NotRequired[str | None]
    sla_matrix: NotRequired[dict[str, Any] | None]
    depots: NotRequired[list[dict[str, Any]] | None]
    domain_system_prompt: NotRequired[str | None]
    hitl_threshold_eur: NotRequired[float | None]
    is_simulation: NotRequired[bool]
    sim_target_outcome: NotRequired[str | None]
    rse_status: dict[str, Any] | None
    dock_status: dict[str, Any] | None
    projected_eta: NotRequired[str | None]
    eta_breakdown: NotRequired[str | None]
    route_points: NotRequired[list[list[float]] | None]
    final_decision: str | None
    requires_hitl: bool
    effective_cost_eur: float
    arbitration_summary: str | None
    model_name: str | None
    prompt_tokens: int
    completion_tokens: int
    total_tokens: int
    llm_prompt_sent: NotRequired[str | None]
    llm_raw_response: NotRequired[str | None]
    llm_latency_ms: NotRequired[int | None]
    llm_endpoint_used: NotRequired[str | None]
    compliance_audit: NotRequired[dict[str, Any] | None]


# =============================================================================
# 2. AGENT 1 : LA VIGIE (MONITOR NODE) - OPTIMISATION FINOPS
# =============================================================================
def monitor_node(state: LogisticsState) -> dict[str, Any]:
    with _node_span("Node_1_Monitor_FinOps") as span:
        delay = int(state.get("delay_minutes") or 0)
        voice = str(state.get("driver_voice_transcript") or "").strip()
        incident = str(state.get("incident_reason") or "RAS").strip()
        priority = int(state.get("priority") or 1)
        truck_id = str(state.get("truck_id") or "INCONNU")
        is_sim = bool(state.get("is_simulation")) or ("SIM" in truck_id.upper())
        has_critical_incident = _has_critical_keyword(f"{incident} {voice}")

        if span is not None:
            span.set_attribute("langgraph.node", "monitor")
            span.set_attribute("logistics.truck_id", truck_id)
            span.set_attribute("logistics.priority", priority)
            span.set_attribute("logistics.delay_minutes", delay)
            span.set_attribute("logistics.has_voice_alert", bool(voice))
            span.set_attribute("logistics.has_critical_incident", has_critical_incident)

        state_sla = state.get("sla_matrix")
        prio_tol = 15
        if isinstance(state_sla, dict):
            tier = state_sla.get(str(priority))
            if isinstance(tier, dict) and tier.get("tolerance") is not None:
                prio_tol = max(15, int(float(tier["tolerance"])))

        wh_clean = str(state.get("warehouse_id") or "").upper().strip()
        state_depots = state.get("depots")
        if not isinstance(state_depots, list):
            prof_cached = _read_domain_profile_cached_sync()
            state_depots = (
                prof_cached.get("depots") if isinstance(prof_cached, dict) else None
            )
        if wh_clean and isinstance(state_depots, list):
            for dep in state_depots:
                if (
                    isinstance(dep, dict)
                    and str(dep.get("id") or "").upper().strip() == wh_clean
                ):
                    if dep.get("tolerance") is not None:
                        prio_tol = max(15, int(float(dep["tolerance"])))
                    break

        if (
            priority < 3
            and delay <= prio_tol
            and not voice
            and not has_critical_incident
            and not is_sim
        ):
            if span is not None:
                span.set_attribute("finops.short_circuit", True)
                span.set_attribute("logistics.decision", "MAINTAIN_ROUTE")
                _mark_span_ok(span)
            return {
                "final_decision": "MAINTAIN_ROUTE",
                "requires_hitl": False,
                "effective_cost_eur": 0.0,
                "arbitration_summary": build_compact_arbitration_bullets(
                    priority=priority,
                    vehicle_label="Véhicule",
                    truck_id=truck_id,
                    hub_id=wh_clean or "SITE",
                    eta_hhmm="--",
                    total_delay=delay,
                    incident=incident if incident and incident.upper() != "RAS" else "Trafic mineur",
                    calculated_cost=0.0,
                    hitl_threshold=300.0,
                    needs_hitl=False,
                    axis=str(state.get("current_axis") or ""),
                    tag="",
                ),
                "model_name": "Filtre local FinOps (0 token)",
                "prompt_tokens": 0,
                "completion_tokens": 0,
                "total_tokens": 0,
            }

        if span is not None:
            span.set_attribute("finops.short_circuit", False)
            _mark_span_ok(span)
        return {}


# =============================================================================
# 3. AGENT 2 : DISPATCHER (CONFORMITÉ RÉGLEMENTAIRE RSE TACHYGRAPHE)
# =============================================================================
async def dispatcher_node(state: LogisticsState) -> dict[str, Any]:
    with _node_span("Node_2_Dispatcher_RSE") as span:
        token = state["driver_token"]
        delay = state["delay_minutes"]
        voice = str(state.get("driver_voice_transcript") or "").lower()
        profile = await asyncio.to_thread(_read_domain_profile_cached_sync)
        dom_key = (
            str(state.get("domain_key") or profile.get("domain_key") or "FRET")
            .upper()
            .strip()
        )
        native_agents = (
            profile.get("native_agents")
            if isinstance(profile.get("native_agents"), dict)
            else {}
        )
        rse_cfg = (
            native_agents.get("rse_compliance")
            if isinstance(native_agents.get("rse_compliance"), dict)
            else {}
        )
        rse_default_enabled = dom_key not in {"HELICO", "MARITIME"}
        if not bool(rse_cfg.get("enabled", rse_default_enabled)):
            rse_skipped = {
                "enabled": False,
                "mandatory_break_minutes": 0,
                "status": f"Non applicable au métier {dom_key}",
            }
            if span is not None:
                span.set_attribute("langgraph.node", "dispatcher")
                span.set_attribute("logistics.rse_break_minutes", 0)
                _mark_span_ok(span)
            return {"rse_status": rse_skipped}
        try:
            rse_info = await query_driver_rse_fabric(token, delay)
            if not isinstance(rse_info, dict):
                rse_info = {"raw": str(rse_info)}

            remaining_min = rse_info.get("remaining_driving_minutes")
            rse_break_min = int(rse_info.get("mandatory_break_minutes") or 0)
            if rse_break_min == 0 and (
                (remaining_min is not None and int(remaining_min) <= 15)
                or "coupure" in voice
                or "temps de conduite" in voice
                or "infraction rse" in voice
            ):
                rse_break_min = 45
            rse_info["mandatory_break_minutes"] = rse_break_min

            if span is not None:
                span.set_attribute("langgraph.node", "dispatcher")
                span.set_attribute("logistics.driver_token", str(token))
                span.set_attribute("logistics.rse_break_minutes", rse_break_min)
                span.set_attribute(
                    "logistics.rse_result", json.dumps(rse_info, default=str)
                )
                _mark_span_ok(span)
            return {"rse_status": rse_info}
        except Exception as err:  # noqa: BLE001
            _mark_span_error(span, f"Repli local RSE (Fabric KQL indisponible) : {err}", err)
            fallback_break = (
                45
                if any(
                    k in voice
                    for k in ("coupure", "temps de conduite", "infraction rse")
                )
                else 0
            )
            return {
                "rse_status": {
                    "mandatory_break_minutes": fallback_break,
                    "status": "FALLBACK_LOCAL_RSE",
                }
            }


# =============================================================================
# 4. AGENT 3 : ROUTER (AZURE MAPS TRAFIC LIVE + CAPACITÉ DES HUBS / QUAIS)
# =============================================================================
async def router_node(state: LogisticsState) -> dict[str, Any]:
    with _node_span("Node_3_Router_Dock_WMS") as span:
        wh_id = str(state.get("warehouse_id") or "WH-GEN")
        lat = float(state.get("latitude") or 48.8566)
        lng = float(state.get("longitude") or 2.3522)
        telemetry_delay = int(state.get("delay_minutes") or 0)

        explicit_mode = str(state.get("travel_mode") or "").lower().strip()
        if explicit_mode == "maritime":
            explicit_mode = "sea"
        if explicit_mode in {"truck", "car", "bus", "air", "sea"}:
            travel_mode = explicit_mode
        else:
            profile = await asyncio.to_thread(_read_domain_profile_cached_sync)
            if state.get("domain_key"):
                profile = {**profile, "domain_key": state["domain_key"]}
            travel_mode = _resolve_travel_mode(profile)

        try:
            route_info = await fetch_azure_maps_truck_route(
                lat, lng, wh_id, travel_mode=travel_mode
            )
            effective_road_delay = max(
                telemetry_delay, int(route_info["traffic_delay_minutes"])
            )
            road_eta_dt = datetime.now(UTC) + timedelta(
                minutes=int(route_info["no_traffic_minutes"]) + effective_road_delay
            )

            try:
                dock_info = await query_dock_availability_fabric(wh_id, road_eta_dt)
                if not isinstance(dock_info, dict):
                    dock_info = {"status": str(dock_info)}
            except Exception as dock_err:  # noqa: BLE001
                print(
                    f"ℹ️ [ROUTER KQL FALLBACK] Quai évalué localement ({wh_id}) : {dock_err}"
                )
                dock_info = {"status": "AVAILABLE_LOCAL_FALLBACK"}

            dock_info.update(
                {
                    "warehouse_id": wh_id,
                    "travel_mode": travel_mode,
                    "route_source": route_info["source"],
                    "distance_km": route_info["distance_km"],
                    "no_traffic_minutes": route_info["no_traffic_minutes"],
                    "traffic_delay_minutes": effective_road_delay,
                    "road_eta_iso": road_eta_dt.isoformat(),
                    "route_points": route_info["route_points"],
                }
            )

            if span is not None:
                span.set_attribute("langgraph.node", "router")
                span.set_attribute("logistics.warehouse_id", wh_id)
                span.set_attribute("logistics.travel_mode", travel_mode)
                span.set_attribute("logistics.route_source", route_info["source"])
                span.set_attribute(
                    "logistics.distance_km", float(route_info["distance_km"])
                )
                span.set_attribute("logistics.projected_eta", road_eta_dt.isoformat())
                span.set_attribute(
                    "logistics.dock_result",
                    json.dumps(
                        {k: v for k, v in dock_info.items() if k != "route_points"},
                        default=str,
                    ),
                )
                _mark_span_ok(span)

            return {
                "dock_status": dock_info,
                "projected_eta": road_eta_dt.isoformat(),
                "route_points": route_info["route_points"],
            }
        except Exception as err:
            _mark_span_error(span, f"Erreur routage Azure Maps / Hubs : {err}", err)
            raise


# =============================================================================
# 5. AGENT 4 : SUPERVISEUR COGNITIF (CONVERGENCE FAN-IN + SLA + SYNTHÈSE LLM)
# =============================================================================
def _extract_summary_and_tokens(response: Any) -> tuple[str, int, int]:
    """Extrait de façon résiliente le résumé JSON (ou texte brut) et l'usage réel des tokens."""
    raw_content = str(getattr(response, "content", "") or "").strip()
    clean_text = raw_content.replace("```json", "").replace("```", "").strip()

    summary_text = ""
    json_match = re.search(r"\{.*\}", clean_text, flags=re.DOTALL)
    if json_match:
        try:
            parsed = json.loads(json_match.group(0))
            summary_text = str(parsed.get("arbitration_summary") or "").strip()
        except Exception:  # noqa: BLE001
            summary_text = ""

    if not summary_text:
        summary_text = clean_text or "Arbitrage validé par le Superviseur IA."

    usage_meta = getattr(response, "usage_metadata", None) or {}
    resp_meta = getattr(response, "response_metadata", {}).get("token_usage", {})

    p_tokens = int(
        usage_meta.get("input_tokens") or resp_meta.get("prompt_tokens") or 0
    )
    c_tokens = int(
        usage_meta.get("output_tokens") or resp_meta.get("completion_tokens") or 0
    )
    return summary_text, p_tokens, c_tokens


_HEARTBEAT_THRESHOLD_CACHE: dict[str, Any] = {
    "expires_at": 0.0,
    "value": None,
}

_HITL_CLAIM_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(
        r"\b(?:escalad[eé]\w*|escalation)\b[^.!?\n]{0,85}\b(?:hitl|humain\w*|opérateur|validation\s+humaine|obligatoire|dispatch|régisseur)\b",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(?:validation|intervention|arbitrage|supervision)\s+humaine?\s*(?:\([^)]*\))?\s*:?\s*(?:obligatoire|requise?|nécessaire|immédiate?|attendue?)\b",
        re.IGNORECASE,
    ),
    re.compile(
        r"\baction\s+(?:immédiate\s+)?requise\s+par\s+un\s+(?:opérateur|superviseur|régisseur|dispatcher)\s+humain\b",
        re.IGNORECASE,
    ),
    re.compile(r"\bescalade\s*:\s*intervention\s+humaine\b", re.IGNORECASE),
    re.compile(r"\bescalade\s+hitl\s*:?\s*(?:obligatoire|requise?)\b", re.IGNORECASE),
    re.compile(
        r"\bescalader\s+(?:immédiatement\s+)?vers\s+(?:un\s+)?opérateur\s+humain\b",
        re.IGNORECASE,
    ),
    re.compile(r"\bpending[_\s-]?hitl\b", re.IGNORECASE),
)

_AUTO_TAIL_REPLACE_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(
        r"(?:•\s*)?Action(?:\s+requise)?\s*:\s*(?:escalad|validation\s+humaine|intervention\s+humaine|arbitrage\s+opérateur)[\s\S]*$",
        re.IGNORECASE,
    ),
    re.compile(
        r"Décision\s+opérationnelle\s*:\s*(?:escalad|validation\s+humaine|intervention\s+humaine|action\s+immédiate\s+requise\s+par\s+un\s+opérateur)[\s\S]*$",
        re.IGNORECASE,
    ),
    re.compile(
        r"Actions?\s+(?:requises?|recommandées?)\s*:\s*(?:escalad|validation\s+humaine|ouverture\s+immédiate\s+d['\u2019]une\s+procédure\s+humaine)[\s\S]*$",
        re.IGNORECASE,
    ),
    re.compile(r"Validation\s+humaine\s*:\s*OBLIGATOIRE[\s\S]*$", re.IGNORECASE),
    re.compile(
        r"Escalade\s*(?:\([^)]*\)|HITL|humaine|Validation\s+humaine)?\s*:?\s*OBLIGATOIRE[\s\S]*$",
        re.IGNORECASE,
    ),
    re.compile(
        r"Escalade\s+vers\s+opérateur\s+humain\s+obligatoire[\s\S]*$",
        re.IGNORECASE,
    ),
    re.compile(
        r"Escalade\s+humaine\s*(?:\([^)]*\))?\s*obligatoire[\s\S]*$",
        re.IGNORECASE,
    ),
)

DOMAIN_TERMINOLOGY_CATALOG: dict[str, tuple[str, str, str]] = {
    "FRET": ("Camion", "Entrepôt / Quai", "tournée"),
    "TAXITOUR": ("Taxi / VTC", "Terminal / Gare", "course"),
    "CARVISITE": ("Autocar", "Escale / Monument", "circuit"),
    "HELICO": ("Hélicoptère", "Héliport / DZ Côtière", "liaison aérienne"),
    "MEDICAL": ("Navette médicale", "Hôpital / Laboratoire", "liaison sanitaire"),
    "ASCENSEUR": ("Technicien SAV", "Immeuble / Site Client", "intervention"),
    "MARITIME": ("Vedette maritime", "Port / Embarcadère", "traversée"),
}


def _read_heartbeat_threshold_cached_sync() -> float | None:
    """Lit SYSTEM_HEARTBEAT.hitl_threshold_eur en cache (15 s) comme repli de gouvernance."""
    now_ts = time.monotonic()
    if now_ts < float(_HEARTBEAT_THRESHOLD_CACHE["expires_at"]):
        val = _HEARTBEAT_THRESHOLD_CACHE["value"]
        return float(val) if val is not None else None

    container = _get_maps_cache_container()
    if container is not None:
        try:
            hb = container.read_item(
                item="SYSTEM_HEARTBEAT", partition_key="SYSTEM_HEARTBEAT"
            )
            if isinstance(hb, dict) and hb.get("hitl_threshold_eur") is not None:
                parsed = float(hb["hitl_threshold_eur"])
                _HEARTBEAT_THRESHOLD_CACHE["value"] = parsed
                _HEARTBEAT_THRESHOLD_CACHE["expires_at"] = now_ts + 15.0
                return parsed
        except Exception as err:  # noqa: BLE001
            print(f"ℹ️ [HEARTBEAT THRESHOLD] Seuil en cache conservé : {err}")

    _HEARTBEAT_THRESHOLD_CACHE["expires_at"] = now_ts + 15.0
    val = _HEARTBEAT_THRESHOLD_CACHE["value"]
    return float(val) if val is not None else None


def resolve_effective_hitl_threshold_eur(
    state: LogisticsState | dict[str, Any],
    profile: dict[str, Any],
    domain_key: str,
) -> float:
    """Résout le seuil financier HITL (€) actif selon l'état, DOMAIN_PROFILE.finops_rules et SYSTEM_HEARTBEAT."""
    raw_state_th = state.get("hitl_threshold_eur")
    if raw_state_th is not None:
        try:
            return float(raw_state_th)
        except (TypeError, ValueError):
            pass

    finops_rules = (
        profile.get("finops_rules")
        if isinstance(profile.get("finops_rules"), dict)
        else {}
    )
    raw_finops_th = finops_rules.get("hitl_threshold_eur")
    if raw_finops_th is not None:
        try:
            return float(raw_finops_th)
        except (TypeError, ValueError):
            pass

    raw_prof_th = profile.get("hitl_threshold_eur")
    if raw_prof_th is not None:
        try:
            return float(raw_prof_th)
        except (TypeError, ValueError):
            pass

    hb_val = _read_heartbeat_threshold_cached_sync()
    if hb_val is not None:
        return hb_val

    default_by_domain = {
        "HELICO": 450.0,
        "MARITIME": 350.0,
    }
    if domain_key in default_by_domain:
        return default_by_domain[domain_key]
    return float(os.getenv("HITL_THRESHOLD_EUR", "300.0"))


def build_compact_arbitration_bullets(
    *,
    priority: int,
    vehicle_label: str,
    truck_id: str,
    hub_id: str,
    eta_hhmm: str,
    total_delay: int,
    incident: str,
    rse_break_min: int = 0,
    traffic_delay_min: int = 0,
    calculated_cost: float = 0.0,
    hitl_threshold: float = 300.0,
    needs_hitl: bool = False,
    axis: str = "",
    distance_km: Any = None,
    tag: str = "",
) -> str:
    """Formate une synthèse opérationnelle homogène en 4 puces courtes en français simple."""
    mode_tag = (
        "Décision d’un responsable requise"
        if needs_hitl
        else "Pris en charge automatiquement"
    )
    prefix_tag = f"[{tag}] " if tag else ""
    dist_part = f" ({distance_km} km)" if distance_km not in (None, "", "--") else ""
    route_part = f"{axis} vers {hub_id}" if axis else f"vers {hub_id}"
    eta_clean = eta_hhmm.replace(":", "h") if eta_hhmm and eta_hhmm != "--" else ""
    eta_part = f", arrivée prévue à {eta_clean}" if eta_clean else ""

    causes_parts: list[str] = [incident or "Aléa sur le parcours"]
    if rse_break_min > 0:
        causes_parts.append(
            f"pause repos obligatoire du conducteur (+{rse_break_min} min)"
        )
    if traffic_delay_min > 0 and "trafic" not in (incident or "").lower():
        causes_parts.append(f"ralentissement trafic (+{traffic_delay_min} min)")

    cost_fmt = (
        f"{round(calculated_cost)}"
        if abs(calculated_cost - round(calculated_cost)) < 0.01
        else f"{calculated_cost:.2f}"
    )
    th_fmt = f"{round(hitl_threshold)}"
    sla_status = (
        f"dépasse la limite d’alerte de {th_fmt} €"
        if calculated_cost > hitl_threshold
        else f"sous la limite d’alerte de {th_fmt} €"
    )
    action_txt = (
        "Validation d’un responsable requise dans « Arbitrages & Suivi » pour maintenir ou décaler l’horaire."
        if needs_hitl
        else "Aucune action requise, retard géré automatiquement."
    )
    return humanize_alert_summary_text(
        f"{prefix_tag}Synthèse priorité P{priority} — {mode_tag}\n"
        f"• Trajet : {vehicle_label} {truck_id}, {route_part}{dist_part}{eta_part} (+{total_delay} min).\n"
        f"• Causes : {', '.join(causes_parts)}.\n"
        f"• Coût du retard : {cost_fmt} € ({sla_status}).\n"
        f"• Action : {action_txt}"
    )


_PLAIN_FRENCH_SUMMARY_REPLACEMENTS: tuple[tuple[re.Pattern[str], str], ...] = (
    (
        re.compile(
            r"(?:,\s*|\s+et\s+|\s*\+\s*)?pause\s+(?:rse|repos(?:\s+chauffeur|\s+conducteur)?)\s*\+?\s*0\s*(?:min|mn|m)\b",
            re.IGNORECASE,
        ),
        "",
    ),
    (
        re.compile(
            r",?\s*décision\s+imposée\s*:?\s*(?:PENDING[_\s-]?HITL|AUTO[_\s-]?RESOLVED)\b",
            re.IGNORECASE,
        ),
        "",
    ),
    (re.compile(r"\(\s*PENDING[_\s-]?HITL\s*\)", re.IGNORECASE), ""),
    (
        re.compile(r"\bPENDING[_\s-]?HITL\b", re.IGNORECASE),
        "validation d’un responsable requise",
    ),
    (
        re.compile(r"\bAUTO[_\s-]?RESOLVED\b", re.IGNORECASE),
        "pris en charge automatiquement",
    ),
    (re.compile(r"\bPENDING\b", re.IGNORECASE), "en attente de validation"),
    (
        re.compile(
            r"Synthèse\s+P([1-3])\s*[—–-]\s*(?:Escalade\s+HITL|Validation\s+humaine)",
            re.IGNORECASE,
        ),
        r"Synthèse priorité P\1 — Décision d’un responsable requise",
    ),
    (
        re.compile(r"Synthèse\s+P([1-3])\s*[—–-]\s*Mode\s+AUTO", re.IGNORECASE),
        r"Synthèse priorité P\1 — Pris en charge automatiquement",
    ),
    (
        re.compile(r"—\s*Escalade\s+HITL\b", re.IGNORECASE),
        "— Décision d’un responsable requise",
    ),
    (
        re.compile(r"—\s*Mode\s+AUTO\b", re.IGNORECASE),
        "— Pris en charge automatiquement",
    ),
    (re.compile(r"\bmode\s+AUTO\b", re.IGNORECASE), "prise en charge automatique"),
    (re.compile(r"•\s*Impact\s+SLA\s*:", re.IGNORECASE), "• Coût du retard :"),
    (re.compile(r"\bEnjeu\s+SLA\b", re.IGNORECASE), "Coût du retard"),
    (
        re.compile(
            r"\bpénalités?\s+dépassent\s+(?:largement\s+)?le\s+seuil\s+(?:HITL|Validation\s+humaine)\s+de\s+",
            re.IGNORECASE,
        ),
        "dépasse la limite d’alerte de ",
    ),
    (
        re.compile(
            r"\bsous\s+(?:le\s+)?seuil\s+(?:HITL|Validation\s+humaine)\s+(?:de\s+)?",
            re.IGNORECASE,
        ),
        "sous la limite d’alerte de ",
    ),
    (
        re.compile(r"\bseuil\s+(?:HITL|Validation\s+humaine)\b", re.IGNORECASE),
        "limite d’alerte",
    ),
    (
        re.compile(
            r"\bopérateur\s+humain\s+(?:HITL|Validation\s+humaine)\b",
            re.IGNORECASE,
        ),
        "un responsable",
    ),
    (
        re.compile(
            r"\bEscalade(?:\s+obligatoire)?\s+vers\s+(?:un\s+)?(?:opérateur\s+humain|responsable)(?:\s+(?:HITL|Validation\s+humaine))?\s*(?:obligatoire)?",
            re.IGNORECASE,
        ),
        "Validation d’un responsable requise",
    ),
    (
        re.compile(
            r",?\s*escalade\s+(?:HITL|Validation\s+humaine)\s+immédiate\s+requise",
            re.IGNORECASE,
        ),
        "",
    ),
    (
        re.compile(r"\bpause\s+RSE\b", re.IGNORECASE),
        "pause repos du conducteur",
    ),
    (
        re.compile(r"\bcoupure\s+(?:obligatoire\s+)?RSE\b", re.IGNORECASE),
        "pause repos obligatoire du conducteur",
    ),
    (
        re.compile(r"\bfin\s+de\s+quota\s+conduite\s+RSE\b", re.IGNORECASE),
        "temps maximal de conduite",
    ),
    (re.compile(r"\bRSE\b"), "repos conducteur"),
    (re.compile(r"\bSLA\b"), "contrat horaire"),
    (re.compile(r"\bHITL\b", re.IGNORECASE), "validation humaine"),
    (
        re.compile(r"\b(?:Arrivée\s+prévue|ETA)\s+(\d{1,2}):(\d{2})\b", re.IGNORECASE),
        r"Arrivée prévue à \1h\2",
    ),
    (re.compile(r"\bETA\b"), "arrivée prévue"),
    (re.compile(r"\b(\d+)\.0\s*km\b"), r"\1 km"),
    (re.compile(r"\b(\d+)\.00\s*€"), r"\1 €"),
)


def humanize_alert_summary_text(raw_text: str) -> str:
    """Transforme tout terme ou sigle technique résiduel en français simple et naturel."""
    s = str(raw_text or "").strip()
    if not s:
        return s
    for rx, rep in _PLAIN_FRENCH_SUMMARY_REPLACEMENTS:
        s = rx.sub(rep, s)
    s = re.sub(r"[ \t]{2,}", " ", s)
    s = re.sub(r"\s+\.", ".", s)
    return s.strip()


def reconcile_llm_arbitration_summary(
    raw_summary: str,
    *,
    calculated_cost: float,
    hitl_threshold: float,
    needs_hitl: bool,
    priority: int = 1,
    mission_label: str = "mission",
) -> str:
    """
    Garantit une cohérence déterministe à 100 % entre le texte généré par le LLM,
    le dépassement réel du seuil financier HITL et le mode opérationnel (PENDING_HITL vs AUTO_RESOLVED).
    """
    s = str(raw_summary or "").strip()
    if not s:
        return s

    th_fmt = f"{round(hitl_threshold)}"
    cost_fmt = (
        f"{round(calculated_cost)}"
        if abs(calculated_cost - round(calculated_cost)) < 0.01
        else f"{calculated_cost:.2f}"
    )

    if calculated_cost > hitl_threshold:
        s = re.sub(
            r"\(\s*(?:dépassement\s+(?:du\s+)?)?seuil\s+critique\s*(?::\s*non|non\s+(?:dépassé|atteint|franchi|constaté))\s*\)",
            f"(dépasse la limite d’alerte de {th_fmt} €)",
            s,
            flags=re.IGNORECASE,
        )
        s = re.sub(
            r"\s*(?:[—\u2013,;]\s*|\s+et\s+)(?:dépassement\s+(?:du\s+)?)?seuil\s+critique\s*(?::\s*non\b|non\s+(?:dépassé|atteint|franchi|constaté))",
            f" (dépasse la limite d’alerte de {th_fmt} €)",
            s,
            flags=re.IGNORECASE,
        )
    elif needs_hitl:
        s = re.sub(
            r"\(\s*(?:dépassement\s+(?:du\s+)?)?seuil\s+critique\s*(?::\s*non|non\s+(?:dépassé|atteint|franchi|constaté))\s*\)",
            f"(sous la limite de {th_fmt} €, urgence prioritaire P{priority})",
            s,
            flags=re.IGNORECASE,
        )
        s = re.sub(
            r"\s*(?:[—\u2013,;]\s*|\s+et\s+)(?:dépassement\s+(?:du\s+)?)?seuil\s+critique\s*(?::\s*non\b|non\s+(?:dépassé|atteint|franchi|constaté))",
            f" (sous la limite de {th_fmt} €, urgence prioritaire P{priority})",
            s,
            flags=re.IGNORECASE,
        )
    else:
        s = re.sub(
            r"\(\s*(?:dépassement\s+(?:du\s+)?)?seuil\s+critique\s*(?::\s*non|non\s+(?:dépassé|atteint|franchi|constaté))\s*\)",
            f"(sous la limite d’alerte de {th_fmt} €)",
            s,
            flags=re.IGNORECASE,
        )

    if not needs_hitl and any(rx.search(s) for rx in _HITL_CLAIM_PATTERNS):
        auto_tail = (
            f"• Action : Aucune action requise, retard géré automatiquement "
            f"({cost_fmt} € sous la limite de {th_fmt} €) pour cette {mission_label}."
        )
        replaced = False
        for tail_rx in _AUTO_TAIL_REPLACE_PATTERNS:
            if tail_rx.search(s):
                s = tail_rx.sub(auto_tail, s, count=1).strip()
                replaced = True
                break
        if not replaced:
            s = re.sub(
                r"[^.!?]*\b(?:escalation|escalade|validation\s+humaine|intervention\s+humaine|opérateur\s+humain)\b[^.!?]*[.!?]?",
                " ",
                s,
                flags=re.IGNORECASE,
            )
            s = re.sub(r"\s{2,}", " ", s).strip()
            s = f"{s} {auto_tail}".strip()

    return humanize_alert_summary_text(s)


def _render_supervisor_directive_template(
    raw_template: str, context_vars: dict[str, str]
) -> str:
    """Remplace sans erreur KeyError les variables Studio {brand_name}, {vehicle_id}, {sla_cost_eur}, etc."""
    rendered = raw_template
    for k, v in context_vars.items():
        rendered = rendered.replace(f"{{{k}}}", v)
    return rendered


async def supervisor_node(state: LogisticsState) -> dict[str, Any]:
    with _node_span("Node_4_Supervisor_Arbitrage") as span:
        priority = int(state.get("priority") or 1)
        telemetry_delay = int(state.get("delay_minutes") or 0)
        raw_incident = str(state.get("incident_reason") or "RAS")
        raw_voice_msg = (
            state.get("driver_voice_transcript") or "Aucun message audio transmis."
        )
        incident, red_inc = _sanitize_pii_for_llm(raw_incident)
        voice_msg, red_voice = _sanitize_pii_for_llm(raw_voice_msg)
        pii_redacted_count = red_inc + red_voice
        target_deployment = normalize_model_name(state.get("selected_model"))
        active_clients = get_clients_for_deployment(target_deployment)

        if not active_clients and target_deployment != DEPLOYMENT_NAME:
            target_deployment = DEPLOYMENT_NAME
            active_clients = llm_clients

        profile = await asyncio.to_thread(_read_domain_profile_cached_sync)
        domain_key = (
            str(state.get("domain_key") or profile.get("domain_key") or "FRET")
            .upper()
            .strip()
        )
        default_veh, default_hub, default_mission = DOMAIN_TERMINOLOGY_CATALOG.get(
            domain_key,
            (
                str(profile.get("vehicle_singular") or "Véhicule"),
                str(profile.get("hub_label") or "Destination"),
                str(profile.get("cargo_label") or "mission").lower(),
            ),
        )
        prof_domain = str(profile.get("domain_key") or "").upper().strip()
        use_profile_labels = not state.get("domain_key") or prof_domain == domain_key
        vehicle_label = (
            str(profile.get("vehicle_singular") or default_veh)
            if use_profile_labels
            else default_veh
        )
        hub_label = (
            str(profile.get("hub_label") or default_hub)
            if use_profile_labels
            else default_hub
        )
        mission_label = (
            str(profile.get("cargo_label") or default_mission).lower()
            if use_profile_labels and domain_key not in DOMAIN_TERMINOLOGY_CATALOG
            else default_mission
        )
        system_directive = str(
            state.get("domain_system_prompt")
            or profile.get("supervisor_prompt")
            or profile.get("llm_system_prompt")
            or ""
        ).strip()

        # 1. FUSION FAN-IN DES RÉSULTATS RSE (NODE 2) + AZURE MAPS / HUBS (NODE 3)
        rse_info = state.get("rse_status") or {}
        dock_info = state.get("dock_status") or {}

        rse_break_min = int(rse_info.get("mandatory_break_minutes") or 0)
        base_road_min = int(dock_info.get("no_traffic_minutes") or 120)
        effective_traffic_delay = max(
            telemetry_delay, int(dock_info.get("traffic_delay_minutes") or 0)
        )
        total_delay = effective_traffic_delay + rse_break_min

        final_eta_dt = datetime.now(UTC) + timedelta(
            minutes=base_road_min + total_delay
        )
        final_eta_iso = final_eta_dt.isoformat()
        final_eta_hhmm = final_eta_dt.strftime("%H:%M")

        distance_km = dock_info.get("distance_km", "--")
        route_source = dock_info.get("route_source", "estimation-locale")
        eta_breakdown = (
            f"{distance_km} km ({route_source}) : {base_road_min}m trajet base "
            f"+ {effective_traffic_delay}m retard/trafic + {rse_break_min}m pause RSE = {final_eta_hhmm}"
        )

        dock_info["projected_eta"] = final_eta_iso
        dock_info["eta_hhmm"] = final_eta_hhmm
        dock_info["eta_breakdown"] = eta_breakdown

        # 2. CALCUL DÉTERMINISTE DES RÈGLES SLA (TOUS MÉTIERS & SURCHARGES SITES)
        default_sla_by_domain: dict[str, dict[int, dict[str, float | int]]] = {
            "FRET": {
                3: {"tol": 0, "min": 15.0, "fix": 500.0},
                2: {"tol": 30, "min": 5.0, "fix": 150.0},
                1: {"tol": 120, "min": 1.5, "fix": 50.0},
            },
            "TAXITOUR": {
                3: {"tol": 0, "min": 12.0, "fix": 250.0},
                2: {"tol": 15, "min": 4.0, "fix": 80.0},
                1: {"tol": 30, "min": 1.0, "fix": 25.0},
            },
            "CARVISITE": {
                3: {"tol": 0, "min": 18.0, "fix": 400.0},
                2: {"tol": 20, "min": 6.0, "fix": 120.0},
                1: {"tol": 45, "min": 2.0, "fix": 40.0},
            },
            "HELICO": {
                3: {"tol": 0, "min": 25.0, "fix": 600.0},
                2: {"tol": 15, "min": 10.0, "fix": 250.0},
                1: {"tol": 30, "min": 3.0, "fix": 80.0},
            },
            "MEDICAL": {
                3: {"tol": 0, "min": 20.0, "fix": 450.0},
                2: {"tol": 15, "min": 8.0, "fix": 160.0},
                1: {"tol": 30, "min": 2.5, "fix": 60.0},
            },
            "ASCENSEUR": {
                3: {"tol": 0, "min": 16.0, "fix": 350.0},
                2: {"tol": 20, "min": 6.0, "fix": 120.0},
                1: {"tol": 60, "min": 2.0, "fix": 50.0},
            },
            "MARITIME": {
                3: {"tol": 0, "min": 18.0, "fix": 450.0},
                2: {"tol": 20, "min": 7.0, "fix": 160.0},
                1: {"tol": 40, "min": 2.0, "fix": 55.0},
            },
        }
        sla_matrix: dict[int, dict[str, Any]] = {
            k: dict(v)
            for k, v in default_sla_by_domain.get(
                domain_key, default_sla_by_domain["FRET"]
            ).items()
        }

        effective_custom_sla = (
            state.get("sla_matrix")
            if isinstance(state.get("sla_matrix"), dict) and state.get("sla_matrix")
            else profile.get("sla_matrix")
        )
        if isinstance(effective_custom_sla, dict):
            for p_str, vals in effective_custom_sla.items():
                if str(p_str).isdigit() and isinstance(vals, dict):
                    p_int = int(p_str)
                    sla_matrix[p_int] = {
                        "tol": int(
                            vals.get(
                                "tolerance", sla_matrix.get(p_int, {}).get("tol", 30)
                            )
                        ),
                        "min": float(
                            vals.get(
                                "per_min", sla_matrix.get(p_int, {}).get("min", 5.0)
                            )
                        ),
                        "fix": float(
                            vals.get(
                                "fixed", sla_matrix.get(p_int, {}).get("fix", 150.0)
                            )
                        ),
                    }

        hitl_threshold = resolve_effective_hitl_threshold_eur(
            state, profile, domain_key
        )
        refusal_by_domain = {
            "TAXITOUR": 60,
            "HELICO": 60,
            "MEDICAL": 60,
            "ASCENSEUR": 60,
            "MARITIME": 90,
            "CARVISITE": 120,
            "FRET": 120,
        }
        extra_fee_by_domain = {
            "TAXITOUR": 60.0,
            "ASCENSEUR": 100.0,
            "CARVISITE": 120.0,
            "MEDICAL": 150.0,
            "MARITIME": 150.0,
            "HELICO": 200.0,
            "FRET": 250.0,
        }
        refusal_threshold = refusal_by_domain.get(domain_key, 120)
        extra_fee = extra_fee_by_domain.get(domain_key, 250.0)

        rules = dict(sla_matrix.get(priority, sla_matrix[1]))

        applied_depot_label = ""
        wh_clean = str(state.get("warehouse_id") or "").upper().strip()
        effective_depots = (
            state.get("depots")
            if isinstance(state.get("depots"), list) and state.get("depots")
            else profile.get("depots")
        )
        if wh_clean and isinstance(effective_depots, list):
            for dep in effective_depots:
                if not isinstance(dep, dict):
                    continue
                if str(dep.get("id") or "").upper().strip() == wh_clean:
                    try:
                        if dep.get("tolerance") is not None:
                            rules["tol"] = int(float(dep["tolerance"]))
                        if dep.get("per_min") is not None:
                            rules["min"] = float(dep["per_min"])
                        applied_depot_label = (
                            f" (Contrat site {wh_clean} : franchise {rules['tol']}m, "
                            f"{rules['min']:.2f} €/m)"
                        )
                    except (TypeError, ValueError):
                        pass
                    break

        calculated_cost = 0.0
        is_refused = False

        billable_delay = total_delay - int(rules["tol"])
        if billable_delay > 0:
            calculated_cost += (billable_delay * float(rules["min"])) + float(
                rules["fix"]
            )

        if total_delay >= refusal_threshold:
            calculated_cost += extra_fee
            is_refused = True
        calculated_cost = round(calculated_cost, 2)

        truck_id_str = str(state.get("truck_id") or "INCONNU")
        target_outcome = str(state.get("sim_target_outcome") or "").strip().lower()
        has_critical_kw = _has_critical_keyword(f"{incident} {voice_msg}")
        cost_exceeds_hitl = calculated_cost > hitl_threshold

        if (
            target_outcome == "auto"
            and priority < 3
            and not cost_exceeds_hitl
            and not is_refused
        ):
            needs_hitl = False
        else:
            needs_hitl = (
                cost_exceeds_hitl
                or is_refused
                or (priority >= 3 and (total_delay >= 20 or has_critical_kw))
            )

        hitl_reasons: list[str] = []
        if cost_exceeds_hitl:
            hitl_reasons.append(
                f"coût de {calculated_cost:.0f} € supérieur à la limite d’alerte de {hitl_threshold:.0f} €"
            )
        if is_refused:
            hitl_reasons.append(
                f"risque de refus du site d’arrivée (+{total_delay} min)"
            )
        if priority >= 3 and (total_delay >= 20 or has_critical_kw):
            crit_detail = (
                "incident critique signalé"
                if has_critical_kw
                else f"retard de +{total_delay} min"
            )
            hitl_reasons.append(f"urgence prioritaire P{priority} ({crit_detail})")
        hitl_reason_str = (
            " ; ".join(hitl_reasons)
            if hitl_reasons
            else f"mission prioritaire P{priority}"
        )

        threshold_exceeded_line = (
            f"OUI — LIMITE DÉPASSÉE ({calculated_cost:.0f} € > {hitl_threshold:.0f} €)"
            if cost_exceeds_hitl
            else f"NON — SOUS LA LIMITE D’ALERTE ({calculated_cost:.0f} € <= {hitl_threshold:.0f} €)"
        )
        decision_mode_line = (
            f"VALIDATION PAR UN RESPONSABLE REQUISE ({hitl_reason_str})"
            if needs_hitl
            else (
                f"PRISE EN CHARGE AUTOMATIQUE SANS INTERVENTION HUMAINE "
                f"(coût {calculated_cost:.0f} € sous la limite de {hitl_threshold:.0f} €)"
            )
        )

        if needs_hitl and cost_exceeds_hitl:
            editorial_guardrail = (
                f"1. Indique simplement que le coût du retard ({calculated_cost:.0f} €) dépasse la limite d’alerte de {hitl_threshold:.0f} €.\n"
                f"2. Demande la validation d’un responsable pour maintenir ou décaler cette {mission_label}."
            )
        elif needs_hitl:
            editorial_guardrail = (
                f"1. Précise que le coût ({calculated_cost:.0f} €) reste sous {hitl_threshold:.0f} €, "
                f"mais qu’un responsable doit valider ce dossier en raison de : {hitl_reason_str}."
            )
        else:
            editorial_guardrail = (
                f"1. N’écris jamais qu’une validation humaine est requise.\n"
                f"2. Indique simplement que le retard est géré automatiquement (coût de {calculated_cost:.0f} € sous la limite de {hitl_threshold:.0f} €)."
            )

        custom_agents_block = ""
        raw_custom_agents = profile.get("custom_agents")
        if isinstance(raw_custom_agents, list) and use_profile_labels:
            active_addons: list[str] = []
            for ag_cfg in raw_custom_agents:
                if not isinstance(ag_cfg, dict) or not ag_cfg.get("enabled", True):
                    continue
                trig = str(ag_cfg.get("trigger") or "ALWAYS").upper().strip()
                ag_prompt = str(ag_cfg.get("prompt") or "").strip()
                ag_name = str(
                    ag_cfg.get("name") or ag_cfg.get("id") or "Agent Métier"
                ).strip()
                if not ag_prompt:
                    continue
                trig_ok = (
                    trig == "ALWAYS"
                    or (
                        trig == "PRIORITY_3_OR_DELAY_15"
                        and (priority >= 3 or total_delay >= 15)
                    )
                    or (trig == "DELAY_OVER_30" and total_delay >= 30)
                    or (trig == "CRITICAL_ONLY" and (has_critical_kw or needs_hitl))
                )
                if trig_ok:
                    active_addons.append(f"- [{ag_name}] : {ag_prompt}")
            if active_addons:
                custom_agents_block = (
                    "\nCONSIGNES DES AGENTS SPÉCIALISTES MÉTIER :\n"
                    + "\n".join(active_addons)
                    + "\n"
                )

        # 3. PROMPT LLM DYNAMIQUE SELON LE DOMAINE ACTIF
        raw_role_intro = system_directive or (
            f"Tu es le Superviseur IA de {profile.get('brand_name', 'Tour de Contrôle')}. "
            "Synthétise l'arbitrage en 4 puces courtes sans phrase d'introduction."
        )
        role_intro = _render_supervisor_directive_template(
            raw_role_intro,
            {
                "brand_name": str(profile.get("brand_name") or "Tour de Contrôle"),
                "vehicle_id": truck_id_str,
                "driver_token": str(state.get("driver_token") or "--"),
                "priority": f"P{priority}",
                "delay_minutes": str(total_delay),
                "incident_reason": incident,
                "sla_cost_eur": f"{calculated_cost:.2f}",
                "hitl_threshold_eur": f"{hitl_threshold:.0f}",
            },
        )

        axis_label = str(state.get("current_axis") or "").strip()
        mode_header = (
            "Décision d’un responsable requise"
            if needs_hitl
            else "Pris en charge automatiquement"
        )
        break_context = (
            f", pause repos obligatoire du conducteur +{rse_break_min} min"
            if rse_break_min > 0
            else " (aucune pause conducteur à prévoir)"
        )
        eta_fr = final_eta_hhmm.replace(":", "h")
        prompt = f"""{role_intro}

SITUATION ({domain_key}) :
- {vehicle_label} : {truck_id_str} | Axe : {axis_label or "--"} | {hub_label} : {state.get("warehouse_id", "--")}
- Priorité : P{priority} | Distance : {distance_km} km | Arrivée prévue : {eta_fr} | Retard total : +{total_delay} min (trafic +{effective_traffic_delay} min{break_context})
- Motif : {incident} | Radio : "{voice_msg}"
{custom_agents_block}
RÈGLES MÉTIER À RESPECTER :
- Coût du retard : {calculated_cost:.0f} €{applied_depot_label} | Limite d’alerte : {hitl_threshold:.0f} € ({threshold_exceeded_line})
- Risque de fermeture du site d’arrivée : {"OUI" if is_refused else "NON"}
- Traitement attendu : {decision_mode_line}
{editorial_guardrail}

LANGAGE SIMPLE OBLIGATOIRE (ZÉRO TERME TECHNIQUE) :
- Écris en français simple et naturel, compréhensible par tout utilisateur non informaticien.
- INTERDICTION ABSOLUE d’écrire les mots ou codes : "PENDING", "PENDING_HITL", "HITL", "AUTO_RESOLVED", "Mode AUTO", "RSE", "SLA", "ETA", "escalade", "nominal", "token" ou "Rules Engine".
- Si aucune pause conducteur n’est prévue (0 min), ne la mentionne pas.

FORMAT STRICT (55 à 75 mots maximum, AUCUNE phrase d’introduction ni conclusion) :
Rédige "arbitration_summary" avec 1 titre court + 4 puces séparées par \n :
Synthèse priorité P{priority} — {mode_header}
• Trajet : <axe vers destination, distance, arrivée prévue à {eta_fr} et retard de +{total_delay} min>.
• Causes : <motif en mots simples, circulation et pause repos conducteur uniquement si > 0 min>.
• Coût du retard : {calculated_cost:.0f} € (<dépasse ou reste sous la limite d’alerte de {hitl_threshold:.0f} €>).
• Action : <décision simple à prendre ou suivi automatique>.

Réponds uniquement en JSON strict :
{{"arbitration_summary": "Synthèse priorité P{priority} — {mode_header}\\n• Trajet : ...\\n• Causes : ...\\n• Coût du retard : ...\\n• Action : ..."}}"""

        used_model = target_deployment
        p_tokens, c_tokens, t_tokens = 0, 0, 0
        summary_text = ""
        raw_llm_output = ""
        llm_latency_ms = 0
        llm_endpoint_used = "Foundry / Azure OpenAI"
        fallback_triggered = False
        error_reason = ""

        capture_otel_content = (
            os.getenv("OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT", "false")
            .strip()
            .lower()
            == "true"
        )

        if active_clients:
            last_err: Exception | None = None
            with _node_span(f"chat {target_deployment}") as llm_span:
                if llm_span is not None:
                    llm_span.set_attribute("gen_ai.system", "az.ai.openai")
                    llm_span.set_attribute("gen_ai.operation.name", "chat")
                    llm_span.set_attribute("gen_ai.request.model", target_deployment)
                    llm_span.set_attribute("logistics.domain", domain_key)
                    if capture_otel_content:
                        llm_span.set_attribute("gen_ai.prompt.0.role", "user")
                        llm_span.set_attribute("gen_ai.prompt.0.content", prompt[:2000])

                for idx, client in enumerate(active_clients):
                    try:
                        t0_llm = time.perf_counter()
                        response = await client.ainvoke(prompt)
                        llm_latency_ms = round((time.perf_counter() - t0_llm) * 1000)
                        raw_llm_output = str(
                            getattr(response, "content", "") or ""
                        ).strip()
                        llm_endpoint_used = _resolve_endpoint_label(client, idx)
                        summary_text, p_tokens, c_tokens = _extract_summary_and_tokens(
                            response
                        )
                        summary_text = reconcile_llm_arbitration_summary(
                            summary_text,
                            calculated_cost=calculated_cost,
                            hitl_threshold=hitl_threshold,
                            needs_hitl=needs_hitl,
                            priority=priority,
                            mission_label=mission_label,
                        )
                        t_tokens = p_tokens + c_tokens
                        last_err = None
                        if llm_span is not None:
                            llm_span.set_attribute("gen_ai.response.model", used_model)
                            llm_span.set_attribute(
                                "gen_ai.usage.input_tokens", p_tokens
                            )
                            llm_span.set_attribute(
                                "gen_ai.usage.output_tokens", c_tokens
                            )
                            if capture_otel_content:
                                llm_span.set_attribute(
                                    "gen_ai.completion.0.role", "assistant"
                                )
                                llm_span.set_attribute(
                                    "gen_ai.completion.0.content", summary_text[:2000]
                                )
                            _mark_span_ok(llm_span)
                        break
                    except Exception as e:  # noqa: BLE001
                        last_err = e
                        print(
                            f"⚠️ [SUPERVISOR LLM #{idx + 1} ({target_deployment})] Échec d'appel ({e}), bascule sur client suivant..."
                        )

                if last_err is not None and not summary_text:
                    _mark_span_error(
                        llm_span, f"Échec inférence LLM : {last_err}", last_err
                    )

            if last_err is not None and not summary_text:
                fallback_triggered = True
                error_reason = str(last_err)
                print(
                    f"❌ [SUPERVISOR FALLBACK] Tous les endpoints LLM ont échoué ({error_reason})."
                )
                summary_text = build_compact_arbitration_bullets(
                    priority=priority,
                    vehicle_label=vehicle_label,
                    truck_id=truck_id_str,
                    hub_id=str(state.get("warehouse_id") or "--"),
                    eta_hhmm=final_eta_hhmm,
                    total_delay=total_delay,
                    incident=incident,
                    rse_break_min=rse_break_min,
                    traffic_delay_min=effective_traffic_delay,
                    calculated_cost=calculated_cost,
                    hitl_threshold=hitl_threshold,
                    needs_hitl=needs_hitl,
                    axis=axis_label,
                    distance_km=distance_km,
                    tag="",
                )
                used_model = "Moteur déterministe (Fallback)"
                p_tokens, c_tokens, t_tokens = 0, 0, 0
                _mark_span_error(
                    span, f"Échec inférence LLM : {error_reason}", last_err
                )
        else:
            fallback_triggered = True
            error_reason = "Aucun client LLM cloud configuré"
            summary_text = build_compact_arbitration_bullets(
                priority=priority,
                vehicle_label=vehicle_label,
                truck_id=truck_id_str,
                hub_id=str(state.get("warehouse_id") or "--"),
                eta_hhmm=final_eta_hhmm,
                total_delay=total_delay,
                incident=incident,
                rse_break_min=rse_break_min,
                traffic_delay_min=effective_traffic_delay,
                calculated_cost=calculated_cost,
                hitl_threshold=hitl_threshold,
                needs_hitl=needs_hitl,
                axis=axis_label,
                distance_km=distance_km,
                tag="",
            )
            used_model = "Moteur Hors-Ligne"
            p_tokens, c_tokens, t_tokens = 0, 0, 0
            _mark_span_error(span, error_reason)

        decision = "ESCALATE_TO_HUMAN" if needs_hitl else "AUTO_RESOLVED"

        if span is not None:
            span.set_attribute("langgraph.node", "supervisor")
            span.set_attribute("logistics.domain", domain_key)
            span.set_attribute("logistics.calculated_cost_eur", calculated_cost)
            span.set_attribute("logistics.projected_eta", final_eta_iso)
            span.set_attribute("logistics.eta_breakdown", eta_breakdown)
            span.set_attribute("logistics.dock_refused", is_refused)
            span.set_attribute("logistics.requires_hitl", needs_hitl)
            span.set_attribute("logistics.final_decision", decision)
            span.set_attribute("logistics.fallback_triggered", fallback_triggered)
            span.set_attribute("gen_ai.system", "az.ai.openai")
            span.set_attribute("gen_ai.operation.name", "chat")
            span.set_attribute("gen_ai.request.model", used_model)
            span.set_attribute("gen_ai.response.model", used_model)
            span.set_attribute("gen_ai.usage.input_tokens", p_tokens)
            span.set_attribute("gen_ai.usage.output_tokens", c_tokens)
            if fallback_triggered:
                span.set_attribute("logistics.error_reason", error_reason)
            else:
                _mark_span_ok(span)

        try:
            await asyncio.to_thread(
                auditer_decision_agent,
                truck_id=state["truck_id"],
                driver_name=state["driver_token"],
                delay_minutes=total_delay,
                incident_reason=f"[{domain_key}|P{priority}] {incident} | {eta_breakdown}",
                prompt_tokens=p_tokens,
                completion_tokens=c_tokens,
                decision_agent=decision,
                justification=summary_text,
            )
        except Exception as audit_err:  # noqa: BLE001
            print(f"ℹ️ [AUDIT KQL DIFFÉRÉ] {state['truck_id']} : {audit_err}")

        if not raw_llm_output:
            raw_llm_output = json.dumps(
                {"arbitration_summary": summary_text, "fallback": fallback_triggered},
                ensure_ascii=False,
            )

        compliance_audit = {
            "rgpd": {
                "article_5_minimization": True,
                "driver_token": str(state.get("driver_token") or "DRV-ANON"),
                "pii_redacted_count": pii_redacted_count,
                "retention_ttl_days": 90,
                "article_22_human_review": True,
                "lawful_basis": "RGPD Art. 6.1.b / 6.1.f (Exécution mission & sécurité)",
            },
            "eu_ai_act": {
                "article_12_auto_logging": True,
                "article_13_transparency_model": used_model,
                "article_14_human_oversight": (
                    "PENDING_HITL — Validation humaine 4-Yeux obligatoire"
                    if needs_hitl
                    else "AUTO_RESOLVED — Supervision continue sous seuil SLA"
                ),
                "article_50_ai_disclosure": "Synthèse générée par IA supervisée (LangGraph)",
                "risk_category": "Risque Limité / Aide à la décision logistique",
                "fallback_triggered": fallback_triggered,
            },
            "inputs_snapshot": {
                "domain_key": domain_key,
                "vehicle_id": str(state.get("truck_id") or "--"),
                "driver_token": str(state.get("driver_token") or "--"),
                "warehouse_id": str(state.get("warehouse_id") or "--"),
                "priority": f"P{priority}",
                "delay_minutes": total_delay,
                "rse_break_minutes": rse_break_min,
                "eta_breakdown": eta_breakdown,
                "sla_cost_eur": calculated_cost,
                "hitl_threshold_eur": hitl_threshold,
            },
        }

        return {
            "final_decision": decision,
            "requires_hitl": needs_hitl,
            "effective_cost_eur": calculated_cost,
            "delay_minutes": total_delay,
            "projected_eta": final_eta_iso,
            "eta_breakdown": eta_breakdown,
            "dock_status": dock_info,
            "route_points": dock_info.get("route_points") or state.get("route_points"),
            "arbitration_summary": summary_text,
            "model_name": used_model,
            "prompt_tokens": p_tokens,
            "completion_tokens": c_tokens,
            "total_tokens": t_tokens,
            "llm_prompt_sent": prompt,
            "llm_raw_response": raw_llm_output,
            "llm_latency_ms": llm_latency_ms,
            "llm_endpoint_used": llm_endpoint_used,
            "compliance_audit": compliance_audit,
        }


# =============================================================================
# 6. ROUTAGE CONDITIONNEL PARALLÈLE (FAN-OUT / FAN-IN) & COMPILATION DU GRAPHE
# =============================================================================
def should_continue(state: LogisticsState) -> str | list[str]:
    if state.get("final_decision") == "MAINTAIN_ROUTE":
        return END
    return ["dispatcher", "router"]


builder = StateGraph(LogisticsState)
builder.add_node("monitor", monitor_node)
builder.add_node("dispatcher", dispatcher_node)
builder.add_node("router", router_node)
builder.add_node("supervisor", supervisor_node)

builder.set_entry_point("monitor")
builder.add_conditional_edges(
    "monitor",
    should_continue,
    {END: END, "dispatcher": "dispatcher", "router": "router"},
)
builder.add_edge(["dispatcher", "router"], "supervisor")
builder.add_edge("supervisor", END)

logistics_agent_graph = builder.compile()
