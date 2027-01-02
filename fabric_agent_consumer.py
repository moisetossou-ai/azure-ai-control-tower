from __future__ import annotations

import asyncio
import datetime as _dt
import json
import os
import time
import uuid
from contextlib import nullcontext
from datetime import datetime, timedelta

UTC = getattr(_dt, "UTC", None) or _dt.timezone(timedelta(0))
from typing import Any

from dotenv import load_dotenv

# Charger .env sans écraser les variables injectées par Azure Container Apps
load_dotenv(override=False)

FOUNDRY_AGENT_ID = "tourcontrole-langgraph-supervisor"
FOUNDRY_AGENT_NAME = "TourDeControle-Supervisor"

# =============================================================================
# 0. INITIALISATION DU TRACING OPENTELEMETRY (MICROSOFT FOUNDRY & APP INSIGHTS)
# =============================================================================
tracer = None
APPINSIGHTS_CONN_STR = os.getenv("APPLICATIONINSIGHTS_CONNECTION_STRING")

try:
    from opentelemetry import trace
    from opentelemetry.sdk.trace import SpanProcessor

    class FoundryAgentSpanProcessor(SpanProcessor):
        """Injecte automatiquement l'identité d'agent Nouveau Foundry sur tous les spans du worker."""

        def on_start(self, span: Any, parent_context: Any = None) -> None:
            span.set_attribute("gen_ai.agent.id", FOUNDRY_AGENT_ID)
            span.set_attribute("gen_ai.agent.name", FOUNDRY_AGENT_NAME)
            span.set_attribute("gen_ai.provider.name", "azure.ai.openai")

        def on_end(self, span: Any) -> None:
            pass

        def shutdown(self) -> None:
            pass

        def force_flush(self, timeout_millis: int = 30000) -> bool:
            return True

    if APPINSIGHTS_CONN_STR:
        os.environ.setdefault(
            "OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT", "false"
        )
        os.environ.setdefault("OTEL_SERVICE_NAME", "worker-agent-ia-langgraph")

        if not getattr(trace, "_tourcontrole_otel_configured", False):
            from azure.monitor.opentelemetry import configure_azure_monitor

            configure_azure_monitor(
                connection_string=APPINSIGHTS_CONN_STR,
                logger_name="tourcontrole.langgraph.agent",
            )
            trace._tourcontrole_otel_configured = True  # type: ignore[attr-defined]
            print(
                "✅ [TRACING] OpenTelemetry connecté à Microsoft Foundry & Application Insights."
            )

        provider = trace.get_tracer_provider()
        if hasattr(provider, "add_span_processor") and not getattr(
            provider, "_foundry_agent_processor_added", False
        ):
            provider.add_span_processor(FoundryAgentSpanProcessor())
            provider._foundry_agent_processor_added = True  # type: ignore[attr-defined]

    tracer = trace.get_tracer("tourcontrole.langgraph.agent")
except Exception as e:  # noqa: BLE001
    print(f"⚠️ [TRACING] OpenTelemetry non actif ({e}). Mode autonome activé.")

from azure.cosmos import CosmosClient, PartitionKey
from azure.eventhub.aio import EventHubConsumerClient

from agent_graph import (
    _build_route_cache_id,
    _read_cached_route_sync,
    build_compact_arbitration_bullets,
    fetch_azure_maps_truck_route,
    humanize_alert_summary_text,
    logistics_agent_graph,
    normalize_model_name,
    reconcile_llm_arbitration_summary,
)

try:
    from fabric_kql_service import auditer_decision_agent, set_fabric_finops_paused
except Exception:  # noqa: BLE001
    auditer_decision_agent = None  # type: ignore[assignment]
    set_fabric_finops_paused = None  # type: ignore[assignment]


def start_span(name: str):
    """Ouvre un span OpenTelemetry si le tracer est actif, sinon un contexte neutre."""
    if tracer is not None:
        return tracer.start_as_current_span(name)
    return nullcontext()


def _apply_foundry_agent_attributes(
    span: Any, operation_name: str = "invoke_agent"
) -> None:
    """Renseigne les attributs sémantiques GenAI exigés par l'onglet Traces du Nouveau Foundry."""
    if span is None:
        return
    span.set_attribute("gen_ai.system", "az.ai.openai")
    span.set_attribute("gen_ai.provider.name", "azure.ai.openai")
    span.set_attribute("gen_ai.operation.name", operation_name)
    span.set_attribute("gen_ai.agent.id", FOUNDRY_AGENT_ID)
    span.set_attribute("gen_ai.agent.name", FOUNDRY_AGENT_NAME)


def _compute_eta_fields(
    raw_eta: Any, now_dt: datetime, delay_minutes: int
) -> tuple[str, str]:
    """
    Formate l'ETA en heure locale lisible (HH:MM) et horodatage ISO 8601.
    Si aucune ETA n'est fournie par le graphe ou la trame, calcule une projection
    déterministe basée sur un temps de trajet résiduel moyen (120 min) + retard.
    """
    if raw_eta:
        eta_str = str(raw_eta).strip()
        try:
            parsed_dt = datetime.fromisoformat(eta_str)
            return parsed_dt.strftime("%H:%M"), parsed_dt.isoformat()
        except Exception:  # noqa: BLE001
            if len(eta_str) >= 5 and ":" in eta_str[:5]:
                return eta_str[:5], now_dt.isoformat()

    projected_dt = now_dt + timedelta(minutes=120 + max(0, delay_minutes))
    return projected_dt.strftime("%H:%M"), projected_dt.isoformat()


# =============================================================================
# CONFIGURATIONS
# =============================================================================
# 1. Zero-Trust APIM & Azure OpenAI
APIM_ENDPOINT = os.getenv("AZURE_APIM_ENDPOINT")
DEPLOYMENT_NAME = (
    os.getenv("AZURE_OPENAI_DEPLOYMENT")
    or os.getenv("AZURE_OPENAI_DEPLOYMENT_NAME")
    or "gpt-4o-mini"
)

# 2. Microsoft Fabric Eventstream / Azure Event Hubs (Entrée avec bascule FinOps Fabric 0 €/h)
FABRIC_CONSUMER_CONN_STR = (
    os.getenv("FABRIC_CONSUMER_CONNECTION_STRING")
    or os.getenv("FABRIC_EVENTSTREAM_CONNECTION_STRING")
    or ""
).strip()
DIRECT_EVENTHUB_CONN_STR = (os.getenv("EVENTHUB_CONNECTION_STRING") or "").strip()
CONNECTION_STR = FABRIC_CONSUMER_CONN_STR or DIRECT_EVENTHUB_CONN_STR

FABRIC_CONSUMER_HUB_NAME = (
    os.getenv("FABRIC_CONSUMER_EVENTHUB_NAME")
    or os.getenv("FABRIC_EVENTSTREAM_NAME")
    or ""
).strip()
DIRECT_EVENTHUB_NAME = (os.getenv("EVENTHUB_NAME") or "fleet-telemetry").strip()
EVENTHUB_NAME = FABRIC_CONSUMER_HUB_NAME or DIRECT_EVENTHUB_NAME
CONSUMER_GROUP = os.getenv("FABRIC_CONSUMER_GROUP", "$Default")
CONSUMER_STARTUP_LOOKBACK_SECONDS = max(
    0, int(os.getenv("CONSUMER_STARTUP_LOOKBACK_SECONDS", "90"))
)

RESOLVED_HITL_STATUSES = {
    "RESOLVED",
    "RESOLVED_BY_HUMAN",
    "HUMAN_APPROVED",
    "HUMAN_POSTPONED",
    "SUPERSEDED",
}

# 3. Azure Cosmos DB (Sortie / État de la carte & Audit)
COSMOS_ENDPOINT = (os.getenv("COSMOS_ENDPOINT") or "").strip()
COSMOS_KEY = (os.getenv("COSMOS_KEY") or os.getenv("AZURE_COSMOS_KEY") or "").strip()
COSMOS_DATABASE = os.getenv("COSMOS_DATABASE", "TourDeControleDB")
COSMOS_CONTAINER = os.getenv("COSMOS_CONTAINER", "production_state")

# Référentiels métiers par défaut (Fret, TaxiTour, CarVisite)
DEFAULT_DOMAIN_CONFIGS: dict[str, dict[str, Any]] = {
    "FRET": {
        "domain_key": "FRET",
        "brand_name": "Tour de Contrôle",
        "vehicle_singular": "Camion",
        "travel_mode": "truck",
        "sla_matrix": {
            "3": {"tolerance": 0.0, "per_min": 15.0, "fixed": 500.0},
            "2": {"tolerance": 30.0, "per_min": 5.0, "fixed": 150.0},
            "1": {"tolerance": 120.0, "per_min": 1.5, "fixed": 50.0},
        },
        "critical_keywords": {
            "accident",
            "panne",
            "crevaison",
            "température",
            "temperature",
            "frigo",
            "chaine du froid",
            "chaîne du froid",
            "douane",
            "blessé",
            "incendie",
            "fuite",
            "vol",
            "urgence",
            "rse",
            "infraction",
        },
        "always_escalate_keywords": (
            "frigo",
            "température",
            "temperature",
            "chaîne du froid",
            "chaine du froid",
            "accident",
            "panne",
            "incendie",
            "blessé",
        ),
    },
    "TAXITOUR": {
        "domain_key": "TAXITOUR",
        "brand_name": "TaxiTour Dispatch",
        "vehicle_singular": "Voiture",
        "travel_mode": "car",
        "sla_matrix": {
            "3": {"tolerance": 0.0, "per_min": 12.0, "fixed": 250.0},
            "2": {"tolerance": 15.0, "per_min": 4.0, "fixed": 80.0},
            "1": {"tolerance": 30.0, "per_min": 1.0, "fixed": 25.0},
        },
        "critical_keywords": {
            "accident",
            "panne",
            "crevaison",
            "vol",
            "avion",
            "aéroport",
            "aeroport",
            "cdg",
            "orly",
            "tgv",
            "embarquement",
            "vip",
            "amplitude",
            "relève",
            "releve",
            "urgence",
        },
        "always_escalate_keywords": (
            "vol",
            "avion",
            "cdg",
            "orly",
            "embarquement",
            "vip",
            "accident",
            "panne",
        ),
    },
    "CARVISITE": {
        "domain_key": "CARVISITE",
        "brand_name": "CarVisite Circuits",
        "vehicle_singular": "Car",
        "travel_mode": "bus",
        "sla_matrix": {
            "3": {"tolerance": 0.0, "per_min": 18.0, "fixed": 400.0},
            "2": {"tolerance": 20.0, "per_min": 6.0, "fixed": 120.0},
            "1": {"tolerance": 45.0, "per_min": 2.0, "fixed": 40.0},
        },
        "critical_keywords": {
            "accident",
            "panne",
            "crevaison",
            "coupe-file",
            "coupe file",
            "louvre",
            "eiffel",
            "croisière",
            "croisiere",
            "groupe",
            "passagers",
            "climatisation",
            "manifestation",
            "rse",
            "urgence",
        },
        "always_escalate_keywords": (
            "coupe-file",
            "coupe file",
            "louvre",
            "eiffel",
            "croisière",
            "croisiere",
            "passagers",
            "accident",
            "panne",
            "crevaison",
        ),
    },
    "HELICO": {
        "domain_key": "HELICO",
        "brand_name": "HéliCôte VIP",
        "vehicle_singular": "Hélicoptère",
        "travel_mode": "air",
        "default_hitl_threshold_eur": 450.0,
        "sla_matrix": {
            "3": {"tolerance": 0.0, "per_min": 25.0, "fixed": 600.0},
            "2": {"tolerance": 15.0, "per_min": 10.0, "fixed": 250.0},
            "1": {"tolerance": 30.0, "per_min": 3.0, "fixed": 80.0},
        },
        "critical_keywords": {
            "vent",
            "rafale",
            "orage",
            "brume",
            "météo",
            "meteo",
            "déroutement",
            "deroutement",
            "dz",
            "jet",
            "yacht",
            "panne",
            "turbine",
            "urgence",
        },
        "always_escalate_keywords": (
            "déroutement",
            "deroutement",
            "orage",
            "turbine",
            "jet",
            "yacht",
            "panne",
            "urgence",
        ),
    },
    "MEDICAL": {
        "domain_key": "MEDICAL",
        "brand_name": "MediTrack Santé",
        "vehicle_singular": "Navette Médicale",
        "travel_mode": "car",
        "default_hitl_threshold_eur": 300.0,
        "sla_matrix": {
            "3": {"tolerance": 0.0, "per_min": 20.0, "fixed": 450.0},
            "2": {"tolerance": 15.0, "per_min": 8.0, "fixed": 160.0},
            "1": {"tolerance": 30.0, "per_min": 2.5, "fixed": 60.0},
        },
        "critical_keywords": {
            "greffon",
            "sang",
            "plasma",
            "température",
            "temperature",
            "frigo",
            "chaîne du froid",
            "chaine du froid",
            "bloc",
            "vital",
            "accident",
            "panne",
            "urgence",
        },
        "always_escalate_keywords": (
            "greffon",
            "sang",
            "plasma",
            "température",
            "temperature",
            "chaîne du froid",
            "chaine du froid",
            "vital",
            "accident",
            "panne",
        ),
    },
    "ASCENSEUR": {
        "domain_key": "ASCENSEUR",
        "brand_name": "LiftGuard SAV",
        "vehicle_singular": "Fourgon SAV",
        "travel_mode": "car",
        "default_hitl_threshold_eur": 300.0,
        "sla_matrix": {
            "3": {"tolerance": 0.0, "per_min": 16.0, "fixed": 350.0},
            "2": {"tolerance": 20.0, "per_min": 6.0, "fixed": 120.0},
            "1": {"tolerance": 60.0, "per_min": 2.0, "fixed": 50.0},
        },
        "critical_keywords": {
            "bloqué",
            "bloque",
            "cabine",
            "personne",
            "incarcéré",
            "hopital",
            "hôpital",
            "ehpad",
            "panne",
            "carte",
            "treuil",
            "accident",
            "urgence",
        },
        "always_escalate_keywords": (
            "bloqué",
            "bloque",
            "cabine",
            "personne",
            "hôpital",
            "hopital",
            "ehpad",
            "accident",
            "urgence",
        ),
    },
    "MARITIME": {
        "domain_key": "MARITIME",
        "brand_name": "SeaShuttle Maritime",
        "vehicle_singular": "Vedette",
        "travel_mode": "sea",
        "default_hitl_threshold_eur": 350.0,
        "sla_matrix": {
            "3": {"tolerance": 0.0, "per_min": 18.0, "fixed": 450.0},
            "2": {"tolerance": 20.0, "per_min": 7.0, "fixed": 160.0},
            "1": {"tolerance": 40.0, "per_min": 2.0, "fixed": 55.0},
        },
        "critical_keywords": {
            "houle",
            "marée",
            "maree",
            "vent",
            "cale",
            "quai",
            "moteur",
            "avarie",
            "passagers",
            "correspondance",
            "panne",
            "urgence",
        },
        "always_escalate_keywords": (
            "avarie",
            "moteur",
            "houle",
            "passagers",
            "panne",
            "urgence",
        ),
    },
    "BTP": {
        "domain_key": "BTP",
        "brand_name": "ChronoBTP — Chantiers & Béton BPE",
        "vehicle_singular": "Toupie / Engin",
        "travel_mode": "truck",
        "default_hitl_threshold_eur": 350.0,
        "sla_matrix": {
            "3": {"tolerance": 0.0, "per_min": 18.0, "fixed": 480.0},
            "2": {"tolerance": 20.0, "per_min": 6.0, "fixed": 160.0},
            "1": {"tolerance": 60.0, "per_min": 2.0, "fixed": 60.0},
        },
        "critical_keywords": {
            "béton", "beton", "prise", "gâchée", "gachee", "toupie", "cuve",
            "pompe", "radier", "grue", "porte-char", "gabarit", "accident", "panne",
        },
        "always_escalate_keywords": (
            "prise béton", "prise beton", "120 min", "radier", "coulage continu", "accident",
        ),
    },
    "ENERGIE": {
        "domain_key": "ENERGIE",
        "brand_name": "GridPulse — Réseaux Eau, Élec HTA & Fibre",
        "vehicle_singular": "Véhicule Réseau",
        "travel_mode": "car",
        "default_hitl_threshold_eur": 350.0,
        "sla_matrix": {
            "3": {"tolerance": 0.0, "per_min": 20.0, "fixed": 450.0},
            "2": {"tolerance": 15.0, "per_min": 7.0, "fixed": 150.0},
            "1": {"tolerance": 45.0, "per_min": 2.0, "fixed": 50.0},
        },
        "critical_keywords": {
            "hta", "20 kv", "poste source", "clinique", "chu", "onduleur",
            "groupe électrogène", "backbone", "144fo", "fibre", "rupture conduite", "fuite", "panne",
        },
        "always_escalate_keywords": (
            "hta", "20 kv", "clinique", "chu", "onduleur", "rupture conduite",
        ),
    },
    "SECURITE": {
        "domain_key": "SECURITE",
        "brand_name": "AegisGuard — Fonds & Sûreté 4-Yeux",
        "vehicle_singular": "Fourgon Blindé",
        "travel_mode": "car",
        "default_hitl_threshold_eur": 350.0,
        "sla_matrix": {
            "3": {"tolerance": 0.0, "per_min": 22.0, "fixed": 500.0},
            "2": {"tolerance": 10.0, "per_min": 8.0, "fixed": 180.0},
            "1": {"tolerance": 25.0, "per_min": 2.5, "fixed": 60.0},
        },
        "critical_keywords": {
            "corridor", "géofencé", "geofence", "sas", "biométrique", "4-yeux",
            "blindé", "fiduciaire", "intrusion", "alarme", "seveso", "braquage", "panne",
        },
        "always_escalate_keywords": (
            "hors corridor", "sas", "4-yeux", "blindé", "intrusion", "alarme",
        ),
    },
    "DERNIERKM": {
        "domain_key": "DERNIERKM",
        "brand_name": "UrbanPulse — Dernier Km & ZFE",
        "vehicle_singular": "VUL / Cargo",
        "travel_mode": "car",
        "default_hitl_threshold_eur": 300.0,
        "sla_matrix": {
            "3": {"tolerance": 0.0, "per_min": 8.0, "fixed": 180.0},
            "2": {"tolerance": 15.0, "per_min": 4.0, "fixed": 80.0},
            "1": {"tolerance": 30.0, "per_min": 1.5, "fixed": 30.0},
        },
        "critical_keywords": {
            "zfe", "batterie", "13 %", "créneau 1h", "frais", "consigne",
            "locker", "panne", "accident", "autonomie",
        },
        "always_escalate_keywords": (
            "batterie", "13 %", "créneau 1h", "frais", "autonomie critique",
        ),
    },
    "ASSISTANCE": {
        "domain_key": "ASSISTANCE",
        "brand_name": "AssistLive — Dépannage BAU & Assurance",
        "vehicle_singular": "Dépanneuse",
        "travel_mode": "truck",
        "default_hitl_threshold_eur": 300.0,
        "sla_matrix": {
            "3": {"tolerance": 0.0, "per_min": 12.0, "fixed": 280.0},
            "2": {"tolerance": 15.0, "per_min": 5.0, "fixed": 110.0},
            "1": {"tolerance": 30.0, "per_min": 2.0, "fixed": 45.0},
        },
        "critical_keywords": {
            "bau", "bande d'arrêt d'urgence", "famille", "autoroute", "sous-sol",
            "1m90", "haute tension", "accident", "sinistre", "remorquage",
        },
        "always_escalate_keywords": (
            "bau", "famille", "autoroute", "accident", "haute tension",
        ),
    },
    "INTERSITE": {
        "domain_key": "INTERSITE",
        "brand_name": "RailConnect — Ferroviaire Léger & Navettes",
        "vehicle_singular": "Rame / Navette",
        "travel_mode": "rail",
        "default_hitl_threshold_eur": 300.0,
        "sla_matrix": {
            "3": {"tolerance": 0.0, "per_min": 15.0, "fixed": 320.0},
            "2": {"tolerance": 10.0, "per_min": 6.0, "fixed": 120.0},
            "1": {"tolerance": 20.0, "per_min": 2.0, "fixed": 40.0},
        },
        "critical_keywords": {
            "porte palière", "aiguillage", "correspondance", "tgv", "3x8",
            "rame bloquée", "voie", "substitution", "panne",
        },
        "always_escalate_keywords": (
            "porte palière", "correspondance", "tgv", "3x8", "rame bloquée",
        ),
    },
}

CRITICAL_KEYWORDS = DEFAULT_DOMAIN_CONFIGS["FRET"]["critical_keywords"]

# Cooldown par véhicule abaissé à 3 min (180 s) pour fluidifier les démonstrations
TRUCK_AI_COOLDOWN_SECONDS = int(os.getenv("TRUCK_AI_COOLDOWN_SECONDS", "180"))
POST_HITL_RESOLVE_COOLDOWN_SECONDS = float(
    os.getenv("POST_HITL_RESOLVE_COOLDOWN_SECONDS", "180.0")
)
_TRUCK_LAST_AI_TS: dict[str, float] = {}
_LAST_FORCE_REFRESH_EPOCH: float = 0.0

# Conservation intégrale de tous les arbitrages HITL (0 = aucune limite ni clôture automatique)
MAX_OPEN_HITL_DEFAULT = max(0, int(os.getenv("ENFORCE_HITL_MAX_OPEN", "0")))
_ENV_HITL_MIN_GAP_RAW = (os.getenv("HITL_MIN_GAP_SECONDS") or "").strip()
_LAST_HITL_PERSISTED_MONO: float = 0.0
_LAST_HITL_PERSISTED_EPOCH: float = 0.0
_HITL_GATE_LOCK: asyncio.Lock | None = None
_HITL_GATE_LOCK_LOOP_ID: int | None = None


def _get_hitl_gate_lock() -> asyncio.Lock:
    """Retourne un verrou asyncio lié à la boucle active (compatible tests unitaires multi-loops)."""
    global _HITL_GATE_LOCK, _HITL_GATE_LOCK_LOOP_ID
    loop = asyncio.get_running_loop()
    loop_id = id(loop)
    if _HITL_GATE_LOCK is None or _HITL_GATE_LOCK_LOOP_ID != loop_id:
        _HITL_GATE_LOCK = asyncio.Lock()
        _HITL_GATE_LOCK_LOOP_ID = loop_id
    return _HITL_GATE_LOCK

# Cache local pour la gouvernance runtime (Pause IA, Seuil HITL €, Modèle LLM validé, Mode opératoire)
_PAUSE_STATE: dict[str, Any] = {
    "last_check": 0.0,
    "ai_enabled": True,
    "hitl_threshold_eur": float(os.getenv("HITL_THRESHOLD_EUR", "300.0")),
    "llm_model": DEPLOYMENT_NAME,
    "operation_mode": str(os.getenv("OPERATION_MODE", "DEMO")).upper().strip(),
    "fabric_only_paused": False,
    "fabric_stopped": False,
    "deleted_ids": set(),
}


def _is_production_operation_mode() -> bool:
    """Indique si la gouvernance système impose le mode PRODUCTION strict (aucune surcharge de simulation)."""
    return (
        str(_PAUSE_STATE.get("operation_mode") or "DEMO").upper().strip()
        == "PRODUCTION"
    )

# Cache local (15 s) pour le profil métier actif DOMAIN_PROFILE dans Cosmos DB
_DOMAIN_STATE: dict[str, Any] = {
    "last_check": 0.0,
    "profile": None,
}

# =============================================================================
# INITIALISATION AUTO-RÉPARATRICE DE COSMOS DB (CLÉ OU IDENTITÉ MANAGÉE)
# =============================================================================
container_client = None
if COSMOS_ENDPOINT:
    try:
        if COSMOS_KEY:
            cosmos_client = CosmosClient(COSMOS_ENDPOINT, credential=COSMOS_KEY)
            db_client = cosmos_client.create_database_if_not_exists(id=COSMOS_DATABASE)
            container_client = db_client.create_container_if_not_exists(
                id=COSMOS_CONTAINER,
                partition_key=PartitionKey(path="/id"),
                default_ttl=-1,
            )
        else:
            from azure.identity import DefaultAzureCredential

            cosmos_client = CosmosClient(
                COSMOS_ENDPOINT, credential=DefaultAzureCredential()
            )
            container_client = cosmos_client.get_database_client(
                COSMOS_DATABASE
            ).get_container_client(COSMOS_CONTAINER)
        print(
            f"✅ Connecté et initialisé sur Cosmos DB : {COSMOS_DATABASE}/{COSMOS_CONTAINER}"
        )
    except Exception as e:  # noqa: BLE001
        try:
            cred: Any = COSMOS_KEY
            if not cred:
                from azure.identity import DefaultAzureCredential

                cred = DefaultAzureCredential()
            cosmos_client = CosmosClient(COSMOS_ENDPOINT, credential=cred)
            db_client = cosmos_client.get_database_client(COSMOS_DATABASE)
            container_client = db_client.get_container_client(COSMOS_CONTAINER)
            print(f"✅ Connecté à Cosmos DB : {COSMOS_DATABASE}/{COSMOS_CONTAINER}")
        except Exception as inner_e:  # noqa: BLE001
            print(f"⚠️ Cosmos DB non initialisé : {e} / {inner_e}")


def get_runtime_governance() -> tuple[bool, float, str]:
    """
    Lit l'état du bouton Pause IA, le seuil HITL (€), le modèle LLM validé
    et purge le cooldown IA en mémoire lors d'une relance opérateur (cache 5 s).
    """
    global _LAST_FORCE_REFRESH_EPOCH
    now = time.time()
    if now - float(_PAUSE_STATE["last_check"]) < 5.0:
        return (
            bool(_PAUSE_STATE["ai_enabled"]),
            float(_PAUSE_STATE["hitl_threshold_eur"]),
            str(_PAUSE_STATE["llm_model"]),
        )

    _PAUSE_STATE["last_check"] = now
    if not container_client:
        return (
            True,
            float(_PAUSE_STATE["hitl_threshold_eur"]),
            str(_PAUSE_STATE["llm_model"]),
        )

    try:
        gov_docs = list(
            container_client.query_items(
                query=(
                    "SELECT * FROM c WHERE c.id IN "
                    "('SYSTEM_HEARTBEAT', 'SYSTEM_GOVERNANCE', 'FINOPS_GLOBAL_CHOICE', 'SYSTEM_DELETED_VEHICLES')"
                ),
                enable_cross_partition_query=True,
            )
        )
        by_id = {
            str(d.get("id")): d
            for d in gov_docs
            if isinstance(d, dict) and d.get("id")
        }
        hb = by_id.get("SYSTEM_HEARTBEAT") or {}
        gov = by_id.get("SYSTEM_GOVERNANCE") or {}
        choice = by_id.get("FINOPS_GLOBAL_CHOICE") or {}
        del_doc = by_id.get("SYSTEM_DELETED_VEHICLES") or {}
        _PAUSE_STATE["deleted_ids"] = {
            str(x).upper().strip()
            for x in (del_doc.get("deleted_ids") or [])
            if str(x or "").strip()
        }

        raw_op_mode = (
            hb.get("operation_mode")
            or gov.get("operation_mode")
            or os.getenv("OPERATION_MODE", "DEMO")
        )
        _PAUSE_STATE["operation_mode"] = str(raw_op_mode).upper().strip()

        saved_choice = str(
            choice.get("choice_mode")
            or hb.get("finops_saved_choice")
            or gov.get("finops_saved_choice")
            or ""
        ).strip()
        fab_only = bool(
            saved_choice == "fabric_only_paused"
            or hb.get("fabric_only_paused")
            or gov.get("fabric_only_paused")
        )
        manual_stop = bool(
            saved_choice == "manual_stop"
            or hb.get("finops_manual_stop")
            or gov.get("finops_manual_stop")
        )
        raw_stopped = bool(
            hb.get("fabric_transfer_stopped", gov.get("fabric_transfer_stopped", False))
        )
        _PAUSE_STATE["fabric_only_paused"] = bool(fab_only and not manual_stop)
        _PAUSE_STATE["fabric_stopped"] = (
            False if _PAUSE_STATE["fabric_only_paused"] else raw_stopped
        )
        if callable(set_fabric_finops_paused):
            set_fabric_finops_paused(
                bool(_PAUSE_STATE["fabric_only_paused"] or _PAUSE_STATE["fabric_stopped"])
            )

        ai_on = bool(hb.get("ai_enabled", gov.get("ai_enabled", True))) and not bool(
            choice.get("ai_paused_only", False)
        )
        _PAUSE_STATE["ai_enabled"] = ai_on

        raw_th = (
            hb.get("hitl_threshold_eur")
            if hb.get("hitl_threshold_eur") is not None
            else gov.get("hitl_threshold_eur")
        )
        if raw_th is not None:
            _PAUSE_STATE["hitl_threshold_eur"] = float(raw_th)

        raw_mod = hb.get("llm_model") or gov.get("llm_model")
        if raw_mod:
            _PAUSE_STATE["llm_model"] = normalize_model_name(str(raw_mod))

        force_ep = max(
            float(hb.get("force_ai_refresh_epoch") or 0.0),
            float(gov.get("force_ai_refresh_epoch") or 0.0),
        )
        if force_ep > _LAST_FORCE_REFRESH_EPOCH:
            if _LAST_FORCE_REFRESH_EPOCH > 0:
                _TRUCK_LAST_AI_TS.clear()
                print(
                    "🔄 [FINOPS] Cooldown IA en mémoire purgé suite à une relance opérateur."
                )
            _LAST_FORCE_REFRESH_EPOCH = force_ep
    except Exception:  # noqa: BLE001
        _PAUSE_STATE["ai_enabled"] = True

    return (
        bool(_PAUSE_STATE["ai_enabled"]),
        float(_PAUSE_STATE["hitl_threshold_eur"]),
        str(_PAUSE_STATE["llm_model"]),
    )


def get_active_domain_profile(ttl_seconds: float = 15.0) -> dict[str, Any]:
    """
    Lit le profil métier actif (DOMAIN_PROFILE) et ses franchises SLA depuis Cosmos DB
    avec cache TTL de 15 secondes et repli vers les barèmes par défaut du métier.
    """
    now = time.time()
    cached = _DOMAIN_STATE.get("profile")
    if cached is not None and (now - float(_DOMAIN_STATE["last_check"])) < ttl_seconds:
        return cached

    _DOMAIN_STATE["last_check"] = now
    doc: dict[str, Any] = {}
    if container_client is not None:
        try:
            raw = container_client.read_item(
                item="DOMAIN_PROFILE", partition_key="DOMAIN_PROFILE"
            )
            if isinstance(raw, dict):
                doc = raw
        except Exception:  # noqa: BLE001
            doc = {}

    domain_key = str(doc.get("domain_key") or "FRET").upper().strip()
    base = DEFAULT_DOMAIN_CONFIGS.get(domain_key, DEFAULT_DOMAIN_CONFIGS["FRET"])

    raw_matrix = (
        doc.get("sla_matrix") if isinstance(doc.get("sla_matrix"), dict) else {}
    )
    merged_matrix: dict[str, dict[str, float]] = {}
    for prio_key in ("1", "2", "3"):
        default_cfg = base["sla_matrix"][prio_key]
        custom_cfg = (
            raw_matrix.get(prio_key)
            if isinstance(raw_matrix.get(prio_key), dict)
            else {}
        )
        merged_matrix[prio_key] = {
            "tolerance": float(custom_cfg.get("tolerance", default_cfg["tolerance"])),
            "per_min": float(custom_cfg.get("per_min", default_cfg["per_min"])),
            "fixed": float(custom_cfg.get("fixed", default_cfg["fixed"])),
        }

    raw_depots = doc.get("depots") if isinstance(doc.get("depots"), list) else []
    clean_depots: list[dict[str, Any]] = []
    for dep in raw_depots:
        if not isinstance(dep, dict) or not dep.get("id"):
            continue
        dep_entry: dict[str, Any] = {
            "id": str(dep.get("id") or "").upper().strip(),
            "name": str(dep.get("name") or "").strip(),
            "priority": int(float(dep.get("priority", 1))),
            "tolerance": float(
                dep.get("tolerance", dep.get("tolerance_min", 30.0))
            ),
            "per_min": float(
                dep.get("per_min", dep.get("penalty_per_min", 5.0))
            ),
        }
        raw_fixed = (
            dep.get("fixed")
            if dep.get("fixed") is not None
            else dep.get("fixed_penalty")
        )
        if raw_fixed is not None:
            try:
                dep_entry["fixed"] = float(raw_fixed)
            except (TypeError, ValueError):
                pass
        try:
            d_lat = float(dep.get("lat"))
            d_lng = float(dep.get("lng"))
            if (
                dep_entry["id"] == "STANDARD_WH"
                and abs(d_lat - 50.6292) < 0.02
                and abs(d_lng - 3.0573) < 0.02
            ):
                d_lat, d_lng = 44.8378, -0.5792
            if -90.0 <= d_lat <= 90.0 and -180.0 <= d_lng <= 180.0:
                dep_entry["lat"] = d_lat
                dep_entry["lng"] = d_lng
        except (TypeError, ValueError):
            pass
        clean_depots.append(dep_entry)

    try:
        from fabric_realtime_simulator import ALL_BUILTIN_WAREHOUSE_COORDS

        seen_dep_ids = {str(d["id"]).upper() for d in clean_depots}
        for wh_code, (w_lat, w_lng) in ALL_BUILTIN_WAREHOUSE_COORDS.items():
            if wh_code not in seen_dep_ids:
                clean_depots.append(
                    {
                        "id": wh_code,
                        "name": wh_code,
                        "lat": w_lat,
                        "lng": w_lng,
                        "priority": 2,
                        "tolerance": float(merged_matrix["2"]["tolerance"]),
                        "per_min": float(merged_matrix["2"]["per_min"]),
                        "fixed": float(merged_matrix["2"]["fixed"]),
                    }
                )
    except Exception as exc:  # noqa: BLE001
        print(f"ℹ️ [AGENT CONSUMER] Enrichissement dépôts intégrés ignoré : {exc}")

    finops_rules = (
        doc.get("finops_rules") if isinstance(doc.get("finops_rules"), dict) else {}
    )
    raw_prof_hitl = (
        finops_rules.get("hitl_threshold_eur")
        if finops_rules.get("hitl_threshold_eur") is not None
        else doc.get("hitl_threshold_eur")
    )
    parsed_prof_hitl: float | None = None
    if raw_prof_hitl is not None:
        try:
            parsed_prof_hitl = float(raw_prof_hitl)
        except (TypeError, ValueError):
            parsed_prof_hitl = None

    raw_hitl_cad = finops_rules.get(
        "sim_hitl_interval_sec", doc.get("sim_hitl_interval_sec")
    )
    parsed_hitl_cad_sec = 120.0
    if raw_hitl_cad is not None:
        try:
            parsed_hitl_cad_sec = max(0.0, float(raw_hitl_cad))
        except (TypeError, ValueError):
            parsed_hitl_cad_sec = 120.0

    raw_max_open = finops_rules.get(
        "sim_max_open_hitl", doc.get("sim_max_open_hitl")
    )
    parsed_max_open_hitl = MAX_OPEN_HITL_DEFAULT
    if raw_max_open is not None:
        try:
            val_max = int(float(raw_max_open))
            parsed_max_open_hitl = 0 if val_max <= 0 or val_max == 5 else val_max
        except (TypeError, ValueError):
            parsed_max_open_hitl = MAX_OPEN_HITL_DEFAULT

    custom_crit_kw = {
        str(k).lower().strip()
        for k in (doc.get("critical_keywords") or [])
        if str(k).strip()
    }
    custom_esc_kw = tuple(
        str(k).lower().strip()
        for k in (doc.get("always_escalate_keywords") or [])
        if str(k).strip()
    )

    profile = {
        "domain_key": domain_key,
        "brand_name": str(doc.get("brand_name") or base["brand_name"]),
        "vehicle_singular": str(
            doc.get("vehicle_singular")
            or base.get("vehicle_singular")
            or "Véhicule"
        ).strip(),
        "hub_label": str(doc.get("hub_label") or "Destination").strip(),
        "travel_mode": str(doc.get("travel_mode") or base["travel_mode"]),
        "cargo_label": str(doc.get("cargo_label") or "mission"),
        "sla_matrix": merged_matrix,
        "depots": clean_depots,
        "finops_rules": dict(finops_rules),
        "sim_hitl_interval_sec": parsed_hitl_cad_sec,
        "sim_max_open_hitl": parsed_max_open_hitl,
        "sim_total_events_paused": bool(
            finops_rules.get(
                "sim_total_events_paused",
                doc.get("sim_total_events_paused", False),
            )
        ),
        "hitl_threshold_eur": parsed_prof_hitl,
        "default_hitl_threshold_eur": float(
            base.get("default_hitl_threshold_eur", 300.0)
        ),
        "critical_keywords": set(base["critical_keywords"]) | custom_crit_kw,
        "always_escalate_keywords": custom_esc_kw or tuple(base["always_escalate_keywords"]),
        "llm_system_prompt": str(
            doc.get("supervisor_prompt") or doc.get("llm_system_prompt") or ""
        ).strip(),
    }
    _DOMAIN_STATE["profile"] = profile
    return profile


def _resolve_hitl_min_gap_seconds(
    domain_profile: dict[str, Any] | None = None,
) -> float:
    """Anti-doublon minimal (6 s) uniquement entre réplicas parallèles du générateur démo."""
    _ = domain_profile
    if _ENV_HITL_MIN_GAP_RAW:
        try:
            return max(0.0, float(_ENV_HITL_MIN_GAP_RAW))
        except ValueError:
            return 6.0
    return 6.0


def _resolve_consumer_max_open_hitl(
    domain_profile: dict[str, Any] | None = None,
) -> int:
    """Honore sim_max_open_hitl configuré via DOMAIN_PROFILE, sinon MAX_OPEN_HITL_DEFAULT (0 = illimité)."""
    prof = domain_profile if isinstance(domain_profile, dict) else {}
    raw_val = prof.get("sim_max_open_hitl")
    if isinstance(raw_val, (int, float)) and int(raw_val) > 0:
        return int(raw_val)
    return MAX_OPEN_HITL_DEFAULT


def _parse_iso_epoch_safe(raw_ts: Any) -> float:
    """Convertit un horodatage ISO-8601 en epoch UTC (conforme Ruff FURB162)."""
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


def _extract_hitl_open_epoch(doc: dict[str, Any]) -> float:
    """Extrait l'horodatage d'ouverture initial d'un dossier HITL pour le tri FIFO."""
    for field in (
        "hitl_opened_at",
        "alert_timestamp",
        "created_at",
        "timestamp",
        "last_signal_at",
    ):
        ep = _parse_iso_epoch_safe(doc.get(field))
        if ep > 0.0:
            return ep
    return 0.0


def _query_open_hitl_docs_sync() -> list[dict[str, Any]]:
    """Retourne tous les documents HITL actuellement ouverts dans Cosmos DB (hors véhicules supprimés)."""
    if container_client is None:
        return []
    deleted_ids = set(_PAUSE_STATE.get("deleted_ids") or set())
    try:
        rows = list(
            container_client.query_items(
                query=(
                    "SELECT * FROM c "
                    "WHERE (((c.requires_human = true OR c.requires_hitl = true) "
                    "AND (NOT IS_DEFINED(c.hitl_resolved) OR c.hitl_resolved = false) "
                    "AND (NOT IS_DEFINED(c.status) OR (c.status != 'RESOLVED' AND c.status != 'RESOLVED_BY_HUMAN' AND c.status != 'HUMAN_APPROVED' AND c.status != 'HUMAN_POSTPONED' AND c.status != 'SUPERSEDED'))) "
                    "OR (c.type = 'hitl_arbitration' AND c.status = 'PENDING')) "
                    "AND NOT STARTSWITH(c.id, 'HIST-') "
                    "AND NOT STARTSWITH(c.id, 'SYSTEM') "
                    "AND NOT STARTSWITH(c.id, 'RBAC') "
                    "AND NOT STARTSWITH(c.id, 'rbac_') "
                    "AND NOT STARTSWITH(c.id, 'ROUTE-CACHE') "
                    "AND c.id != 'DOMAIN_PROFILE'"
                ),
                enable_cross_partition_query=True,
            )
        )
    except Exception as exc:  # noqa: BLE001
        print(f"ℹ️ [CONSUMER] Lecture des dossiers HITL ouverts ignorée : {exc}")
        return []

    excluded_types = {
        "HISTORY_HITL",
        "HISTORY_USAGE",
        "ROUTE_CACHE",
        "rbac_assignment",
        "amqp_checkpoint",
        "system_config",
    }
    valid_docs: list[dict[str, Any]] = []
    for doc in rows:
        if not isinstance(doc, dict):
            continue
        if str(doc.get("type") or "") in excluded_types:
            continue
        tid = str(doc.get("truck_id") or doc.get("id") or "").upper().strip()
        if not tid or tid in deleted_ids:
            continue
        valid_docs.append(doc)
    return valid_docs


async def _try_acquire_hitl_slot_async(
    *,
    truck_id: str,
    is_sim: bool,
    domain_profile: dict[str, Any] | None = None,
    sim_target: str = "",
) -> tuple[bool, float, float]:
    """Conserve tous les arbitrages réels et manuels ; filtre uniquement un doublon <6s de réplica démo."""
    global _LAST_HITL_PERSISTED_MONO, _LAST_HITL_PERSISTED_EPOCH
    min_gap = _resolve_hitl_min_gap_seconds(domain_profile)
    if is_sim or str(sim_target or "").lower().strip() != "hitl" or min_gap <= 0.0:
        return True, 0.0, 0.0

    async with _get_hitl_gate_lock():
        now_mono = time.monotonic()
        now_wall = time.time()

        if _LAST_HITL_PERSISTED_MONO > 0.0:
            elapsed_mono = now_mono - _LAST_HITL_PERSISTED_MONO
            if elapsed_mono < min_gap:
                return False, max(0.0, elapsed_mono), min_gap

        if _LAST_HITL_PERSISTED_EPOCH <= 0.0 and container_client is not None:
            open_docs = await asyncio.to_thread(_query_open_hitl_docs_sync)
            newest_ep = 0.0
            for doc in open_docs:
                doc_tid = str(doc.get("truck_id") or doc.get("id") or "").upper().strip()
                if doc_tid == truck_id.upper().strip():
                    continue
                ep = _extract_hitl_open_epoch(doc)
                newest_ep = max(newest_ep, ep)
            if newest_ep > 0.0:
                _LAST_HITL_PERSISTED_EPOCH = newest_ep
                elapsed_wall = now_wall - newest_ep
                if 0.0 <= elapsed_wall < min_gap:
                    _LAST_HITL_PERSISTED_MONO = now_mono - elapsed_wall
                    return False, elapsed_wall, min_gap

        _LAST_HITL_PERSISTED_MONO = now_mono
        _LAST_HITL_PERSISTED_EPOCH = now_wall
        return True, 0.0, min_gap


def _rotate_fifo_open_hitl_sync(
    keep_truck_id: str,
    max_open: int,
    domain_key: str,
) -> list[str]:
    """Rotation FIFO dans Cosmos DB lorsque les dossiers HITL actifs dépassent max_open."""
    if container_client is None or max_open < 1:
        return []

    open_docs = _query_open_hitl_docs_sync()
    if not open_docs:
        return []

    docs_by_truck: dict[str, list[dict[str, Any]]] = {}
    oldest_ep_by_truck: dict[str, float] = {}
    for doc in open_docs:
        tid_up = str(doc.get("truck_id") or doc.get("id") or "").upper().strip()
        if not tid_up:
            continue
        docs_by_truck.setdefault(tid_up, []).append(doc)
        ep = _extract_hitl_open_epoch(doc)
        prev_ep = oldest_ep_by_truck.get(tid_up)
        if prev_ep is None or (0.0 < ep < prev_ep):
            oldest_ep_by_truck[tid_up] = ep if ep > 0.0 else float("inf")

    total_open = len(docs_by_truck)
    if total_open <= max_open:
        return []

    excess = total_open - max_open
    keep_up = str(keep_truck_id or "").upper().strip()
    candidates = [tid for tid in docs_by_truck if tid != keep_up]
    candidates.sort(
        key=lambda tid: (
            1 if "SIM" in tid else 0,
            oldest_ep_by_truck.get(tid, 0.0),
            tid,
        )
    )

    evicted_ids: list[str] = []
    now_iso = datetime.now(UTC).isoformat()
    now_wall = time.time()

    for old_tid in candidates[:excess]:
        evicted_ids.append(old_tid)
        _TRUCK_LAST_AI_TS[old_tid] = now_wall
        for doc in docs_by_truck.get(old_tid, []):
            doc_id = str(doc.get("id") or "").strip()
            if not doc_id:
                continue
            try:
                if doc.get("type") == "hitl_arbitration":
                    doc["status"] = "RESOLVED"
                    doc["requires_human"] = False
                    doc["requires_hitl"] = False
                    doc["hitl_resolved"] = True
                    doc["operator_choice"] = "postpone"
                    doc["resolved_at"] = now_iso
                    doc["last_signal_at"] = now_iso
                    container_client.upsert_item(doc)
                elif doc_id.upper().startswith(("EVT-", "HITL-", "HITL_")):
                    container_client.delete_item(item=doc_id, partition_key=doc_id)
                else:
                    fifo_msg = (
                        f"Dossier {old_tid} clôturé automatiquement "
                        "— retour au suivi normal du trajet."
                    )
                    doc["requires_human"] = False
                    doc["requires_hitl"] = False
                    doc["hitl_resolved"] = True
                    doc["hitl_event_id"] = ""
                    doc["hitl_opened_at"] = ""
                    doc["status"] = "NOMINAL"
                    doc["delay"] = 0
                    doc["delay_minutes"] = 0
                    doc["cost"] = 0.0
                    doc["cost_eur"] = 0.0
                    doc["effective_cost_eur"] = 0.0
                    doc["incident_reason"] = "RAS"
                    doc["incident"] = "RAS"
                    doc["driver_voice_transcript"] = ""
                    doc["warehouse_text_note"] = ""
                    doc["route_points"] = None
                    doc["eta_breakdown"] = (
                        "Trajet de retour à l'heure — suivi GPS normal."
                    )
                    doc["decision"] = fifo_msg
                    doc["arbitration_summary"] = fifo_msg
                    doc["model_name"] = "rules-engine-0-token"
                    doc["prompt_tokens"] = 0
                    doc["completion_tokens"] = 0
                    doc["total_tokens"] = 0
                    doc["timestamp"] = now_iso
                    doc["last_signal_at"] = now_iso
                    container_client.upsert_item(doc)
            except Exception as rot_err:  # noqa: BLE001
                print(
                    f"⚠️ [FIFO HITL] Échec clôture ancien dossier {old_tid} ({doc_id}) : {rot_err}"
                )

    if evicted_ids:
        print(
            f"🔄 [FIFO HITL] Rotation automatique ({max_open} max) : "
            f"{', '.join(evicted_ids)} archivé(s) pour accueillir {keep_up}."
        )
    return evicted_ids


def _resolve_effective_hitl_threshold(
    heartbeat_threshold: float, domain_profile: dict[str, Any] | None = None
) -> float:
    """Priorise le seuil HITL enregistré dans DOMAIN_PROFILE.finops_rules, puis SYSTEM_HEARTBEAT."""
    prof = domain_profile or {}
    raw_prof_th = prof.get("hitl_threshold_eur")
    if raw_prof_th is not None:
        try:
            return float(raw_prof_th)
        except (TypeError, ValueError):
            pass
    if heartbeat_threshold > 0:
        return float(heartbeat_threshold)
    return float(prof.get("default_hitl_threshold_eur", 300.0))


def _get_priority_sla_tier(
    priority: int,
    domain_profile: dict[str, Any] | None = None,
    warehouse_id: str | None = None,
) -> dict[str, float]:
    """Retourne le palier SLA (tolerance, per_min, fixed) surchargé par le dépôt cible le cas échéant."""
    profile = domain_profile or get_active_domain_profile()
    matrix = profile.get("sla_matrix") or DEFAULT_DOMAIN_CONFIGS["FRET"]["sla_matrix"]
    key = "3" if priority >= 3 else ("2" if priority == 2 else "1")
    tier = matrix.get(key) or DEFAULT_DOMAIN_CONFIGS["FRET"]["sla_matrix"][key]
    resolved = {
        "tolerance": float(tier.get("tolerance", 0.0)),
        "per_min": float(tier.get("per_min", 1.5)),
        "fixed": float(tier.get("fixed", 50.0)),
    }

    clean_wh = str(warehouse_id or "").upper().strip()
    depots = profile.get("depots") if isinstance(profile.get("depots"), list) else []
    if clean_wh and depots:
        for dep in depots:
            if not isinstance(dep, dict):
                continue
            if str(dep.get("id") or "").upper().strip() == clean_wh:
                if dep.get("tolerance") is not None:
                    resolved["tolerance"] = float(dep["tolerance"])
                if dep.get("per_min") is not None:
                    resolved["per_min"] = float(dep["per_min"])
                if dep.get("fixed") is not None:
                    resolved["fixed"] = float(dep["fixed"])
                break

    return resolved


def _estimate_deterministic_sla_cost(
    priority: int,
    delay: int,
    domain_profile: dict[str, Any] | None = None,
    warehouse_id: str | None = None,
) -> float:
    """Calcule le surcoût SLA déterministe selon la matrice métier et le contrat du dépôt cible."""
    tier = _get_priority_sla_tier(priority, domain_profile, warehouse_id=warehouse_id)
    tol = int(tier["tolerance"])
    per_min = tier["per_min"]
    fixed = tier["fixed"]

    if priority >= 3:
        billable = max(0, delay - tol)
        return round(billable * per_min + (fixed if delay > tol else 0.0), 2)

    billable = max(0, delay - tol)
    return round(billable * per_min + (fixed if billable > 0 else 0.0), 2)


def should_trigger_llm(
    event_data: dict[str, Any], domain_profile: dict[str, Any] | None = None
) -> tuple[bool, str, float]:
    """
    Filtre FinOps (Edge Gating) dynamique piloté par DOMAIN_PROFILE (Cosmos DB)
    et compatible avec le cadenceur déterministe (SimTargetOutcome = auto / hitl).
    Retourne : (trigger_ai: bool, reason_or_decision: str, deterministic_cost: float)
    """
    profile = domain_profile or get_active_domain_profile()
    domain_key = profile["domain_key"]
    domain_keywords = profile["critical_keywords"]

    truck_id = (
        str(event_data.get("TruckId") or event_data.get("truck_id") or "")
        .upper()
        .strip()
    )
    sim_target = (
        ""
        if _is_production_operation_mode()
        else (
            str(
                event_data.get("SimTargetOutcome")
                or event_data.get("sim_target_outcome")
                or ""
            )
            .lower()
            .strip()
        )
    )
    is_sim = "SIM" in truck_id or bool(event_data.get("is_simulation"))
    delay = int(event_data.get("DelayMinutes") or event_data.get("delay_minutes") or 0)
    priority = int(event_data.get("Priority") or event_data.get("priority") or 1)
    incident = (
        str(
            event_data.get("IncidentReason")
            or event_data.get("incident_reason")
            or "RAS"
        )
        .lower()
        .strip()
    )
    voice = (
        str(
            event_data.get("DriverVoiceTranscript")
            or event_data.get("driver_voice_transcript")
            or ""
        )
        .lower()
        .strip()
    )
    combined_text = f"{incident} {voice}"

    wh_id = str(
        event_data.get("WarehouseId")
        or event_data.get("warehouse_id")
        or event_data.get("destination")
        or ""
    ).strip()
    tier = _get_priority_sla_tier(priority, profile, warehouse_id=wh_id)
    tol_min = int(tier["tolerance"])
    det_cost = _estimate_deterministic_sla_cost(
        priority, delay, profile, warehouse_id=wh_id
    )

    # 0. Simulations manuelles depuis l'IHM ("Simuler Mon Camion / Taxi / Car")
    if is_sim and (delay >= 15 or incident not in {"ras", "nominal", ""}):
        return (
            True,
            f"[{domain_key}] Simulation opérateur déclenchée sur {truck_id} (+{delay} min)",
            det_cost,
        )

    # 0b. Cooldown anti-spam
    now = time.time()
    last_ai = _TRUCK_LAST_AI_TS.get(truck_id, 0.0)
    effective_cd = 45 if sim_target in {"auto", "hitl"} else TRUCK_AI_COOLDOWN_SECONDS
    if not is_sim and (now - last_ai) < effective_cd:
        return (
            False,
            f"[{domain_key}] Suivi continu post-analyse IA (cooldown actif sur {truck_id}, +{delay} min, 0 token).",
            det_cost,
        )

    # 0c. Actions planifiées par le cadenceur déterministe (60s AUTO / 7m HITL)
    if sim_target == "hitl":
        return (
            True,
            f"[{domain_key}] Crise majeure détectée sur {truck_id} (+{delay} min) — arbitrage superviseur requis",
            det_cost,
        )
    if sim_target == "auto":
        return (
            True,
            f"[{domain_key}] Aléa opérationnel sur {truck_id} (+{delay} min) — régulation automatique IA",
            det_cost,
        )

    # 1. Détection d'avaries critiques majeures propres au métier actif
    for kw in domain_keywords:
        if kw in combined_text:
            p1_grace = min(30, max(15, tol_min))
            if (
                priority == 1
                and delay <= p1_grace
                and kw not in {"incendie", "blessé", "fuite", "vol"}
            ):
                return (
                    False,
                    f"Aléa mineur ({kw}, +{delay} min) sans conséquence sur l'horaire — suivi automatique.",
                    det_cost,
                )
            return True, f"[{domain_key}] Avarie critique détectée ('{kw}')", det_cost

    # 2. Mission P3 (Sensible / VIP)
    p3_trigger_min = max(20, tol_min + 1)
    if priority >= 3 and delay >= p3_trigger_min:
        return (
            True,
            f"[{domain_key}] Mission P3 Sensible hors franchise (+{delay} min, seuil {p3_trigger_min} min)",
            det_cost,
        )

    # 3. Mission P2 (Prioritaire)
    if priority == 2 and delay > tol_min:
        return (
            True,
            f"[{domain_key}] Mission P2 Prioritaire hors franchise SLA (+{delay} min > {tol_min} min)",
            det_cost,
        )

    # 4. Mission P1 (Standard)
    if priority == 1 and delay > tol_min:
        return (
            True,
            f"[{domain_key}] Retard majeur dépassant la franchise P1 (+{delay} min > {tol_min} min)",
            det_cost,
        )

    # --- CHEMIN COURT : RÉSOLUTION DÉTERMINISTE GRATUITE (0 TOKEN) ---
    if delay <= 0:
        return (
            False,
            "Trajet à l'heure, circulation fluide — suivi automatique sans pénalité.",
            0.0,
        )
    if delay <= 15:
        return (
            False,
            f"Léger décalage de +{delay} min sans impact sur l'horaire prévu — suivi automatique sans pénalité.",
            0.0,
        )

    return (
        False,
        f"Retard de +{delay} min compris dans la marge horaire tolérée ({tol_min} min) — suivi automatique sans pénalité.",
        det_cost,
    )


def _should_escalate_to_human(
    *,
    priority: int,
    delay: int,
    cost_eur: float,
    hitl_threshold: float,
    is_sim: bool,
    llm_requested_hitl: bool,
    combined_text: str,
    domain_profile: dict[str, Any] | None = None,
    sim_target: str = "",
) -> bool:
    """
    Garde-fou décisionnel HITL adapté au métier actif et au cadenceur déterministe :
    - 'hitl' -> PENDING_HITL (Arbitrages & Suivi).
    - 'auto' -> AUTO_RESOLVED (Résolus Auto).
    """
    clean_target = str(sim_target or "").lower().strip()
    if clean_target == "hitl":
        return True
    if clean_target == "auto":
        return False

    profile = domain_profile or get_active_domain_profile()
    escalate_kws = profile.get("always_escalate_keywords") or (
        "frigo",
        "température",
        "chaîne du froid",
        "chaine du froid",
        "accident",
        "panne",
    )

    if is_sim and cost_eur > hitl_threshold:
        return True

    if cost_eur > hitl_threshold:
        return True

    severe_p3_alert = priority >= 3 and (
        delay >= 20 or any(k in combined_text for k in escalate_kws)
    )
    if severe_p3_alert:
        return True

    if llm_requested_hitl and cost_eur <= hitl_threshold and priority < 3:
        return False

    return False


# === INTÉGRATION LANGGRAPH (RGPD + AZURE MAPS + KQL + TRACING FOUNDRY) ===


async def evaluate_and_arbitrate_async(
    event_data: dict[str, Any],
    selected_model: str | None = None,
    domain_profile: dict[str, Any] | None = None,
    hitl_threshold_eur: float | None = None,
) -> dict[str, Any]:
    """Exécute le graphe LangGraph complet (avec Azure Maps, KQL, RSE et Tracing Foundry)."""
    profile = domain_profile or get_active_domain_profile()
    truck_id = str(event_data.get("TruckId") or event_data.get("truck_id") or "INCONNU")
    delay_minutes = int(
        event_data.get("DelayMinutes") or event_data.get("delay_minutes") or 0
    )
    priority = int(event_data.get("Priority") or event_data.get("priority") or 1)
    current_axis = str(
        event_data.get("CurrentAxis") or event_data.get("axis") or "Axe standard"
    )
    incident_reason = str(
        event_data.get("IncidentReason") or event_data.get("incident_reason") or "RAS"
    )
    lat_raw = event_data.get("Latitude") or event_data.get("latitude")
    lng_raw = event_data.get("Longitude") or event_data.get("longitude")
    target_model = normalize_model_name(
        selected_model
        or str(event_data.get("selected_model") or "")
        or str(_PAUSE_STATE.get("llm_model") or DEPLOYMENT_NAME)
    )

    initial_state = {
        "truck_id": truck_id,
        "driver_token": event_data.get("DriverToken")
        or event_data.get("driver_token")
        or "--",
        "delay_minutes": delay_minutes,
        "current_axis": current_axis,
        "warehouse_id": event_data.get("WarehouseId")
        or event_data.get("warehouse_id")
        or "WH-GEN",
        "incident_reason": incident_reason,
        "priority": priority,
        "selected_model": target_model,
        "latitude": float(lat_raw) if lat_raw is not None else None,
        "longitude": float(lng_raw) if lng_raw is not None else None,
        "cargo_type": event_data.get("CargoType") or event_data.get("cargo_type"),
        "driver_voice_transcript": event_data.get("DriverVoiceTranscript")
        or event_data.get("driver_voice_transcript"),
        "warehouse_text_note": event_data.get("WarehouseTextNote")
        or event_data.get("warehouse_text_note"),
        "domain_key": profile["domain_key"],
        "travel_mode": profile["travel_mode"],
        "sla_matrix": profile["sla_matrix"],
        "depots": profile.get("depots") or [],
        "domain_system_prompt": profile.get("llm_system_prompt") or None,
        "hitl_threshold_eur": (
            float(hitl_threshold_eur)
            if hitl_threshold_eur is not None
            else _resolve_effective_hitl_threshold(
                float(_PAUSE_STATE.get("hitl_threshold_eur") or 300.0), profile
            )
        ),
        "rse_status": None,
        "dock_status": None,
        "projected_eta": None,
        "eta_breakdown": None,
        "route_points": None,
        "final_decision": None,
        "requires_hitl": False,
        "effective_cost_eur": 0.0,
        "arbitration_summary": None,
        "model_name": target_model,
        "prompt_tokens": 0,
        "completion_tokens": 0,
        "total_tokens": 0,
    }

    with start_span(f"invoke_agent {FOUNDRY_AGENT_NAME}") as span:
        if span is not None:
            _apply_foundry_agent_attributes(span, operation_name="invoke_agent")
            span.set_attribute("gen_ai.conversation.id", truck_id)
            span.set_attribute("gen_ai.request.model", target_model)
            span.set_attribute("logistics.domain_key", profile["domain_key"])
            span.set_attribute("logistics.truck_id", truck_id)
            span.set_attribute("logistics.priority", priority)
            span.set_attribute("logistics.delay_minutes", delay_minutes)
            span.set_attribute("logistics.axis", current_axis)
            span.set_attribute("logistics.incident_reason", incident_reason)

        final_state = await logistics_agent_graph.ainvoke(initial_state)

        requires_human = bool(final_state.get("requires_hitl", False))
        cost_eur = float(final_state.get("effective_cost_eur", 0.0))
        decision_summary = str(
            final_state.get("arbitration_summary")
            or final_state.get("final_decision")
            or "Arbitrage terminé."
        )
        prompt_tokens = int(final_state.get("prompt_tokens", 0))
        completion_tokens = int(final_state.get("completion_tokens", 0))
        model_used = str(final_state.get("model_name") or target_model)
        dock_status = final_state.get("dock_status")
        projected_eta = final_state.get("projected_eta") or (
            dock_status.get("projected_eta") if isinstance(dock_status, dict) else None
        )
        eta_breakdown = final_state.get("eta_breakdown") or (
            dock_status.get("eta_breakdown") if isinstance(dock_status, dict) else None
        )
        route_points = final_state.get("route_points") or (
            dock_status.get("route_points") if isinstance(dock_status, dict) else None
        )

        if span is not None:
            span.set_attribute("logistics.requires_human", requires_human)
            span.set_attribute("logistics.cost_eur", cost_eur)
            span.set_attribute("logistics.decision", decision_summary)
            if eta_breakdown:
                span.set_attribute("logistics.eta_breakdown", str(eta_breakdown))
            span.set_attribute("gen_ai.request.model", model_used)
            span.set_attribute("gen_ai.response.model", model_used)
            span.set_attribute("gen_ai.usage.input_tokens", prompt_tokens)
            span.set_attribute("gen_ai.usage.output_tokens", completion_tokens)

        return {
            "requires_human": requires_human,
            "cost": cost_eur,
            "decision": decision_summary,
            "projected_eta": projected_eta,
            "eta_breakdown": eta_breakdown,
            "route_points": route_points,
            "effective_delay": int(final_state.get("delay_minutes") or delay_minutes),
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "model_name": model_used,
            "llm_prompt_sent": final_state.get("llm_prompt_sent") or "",
            "llm_raw_response": final_state.get("llm_raw_response") or decision_summary,
            "llm_latency_ms": int(final_state.get("llm_latency_ms") or 0),
            "llm_endpoint_used": str(
                final_state.get("llm_endpoint_used") or "Foundry / APIM"
            ),
            "compliance_audit": final_state.get("compliance_audit") or {},
        }


async def on_event(partition_context, event):
    """Callback déclenché à chaque trame GPS reçue de Fabric Eventstream / Event Hubs."""
    raw_body = event.body_as_str(encoding="UTF-8")
    try:
        data = json.loads(raw_body)
    except Exception:  # noqa: BLE001
        data = {"raw": raw_body}

    if isinstance(data, dict):
        ev_status_up = str(data.get("status") or data.get("Status") or "").upper().strip()
        ev_model_up = str(data.get("model_name") or data.get("ModelName") or "").upper().strip()
        ev_source_up = str(data.get("source") or data.get("Source") or "").upper().strip()
        if (
            bool(data.get("already_arbitrated"))
            or ev_model_up == "HITL_OPERATOR"
            or ev_source_up == "HITL_OPERATOR"
            or ev_status_up
            in {
                "HUMAN_APPROVED",
                "HUMAN_POSTPONED",
                "RESOLVED",
                "RESOLVED_BY_HUMAN",
            }
        ):
            await partition_context.update_checkpoint(event)
            return

    truck_id = str(data.get("TruckId") or data.get("truck_id") or "INCONNU")
    if truck_id in {"INCONNU", "undefined"}:
        await partition_context.update_checkpoint(event)
        return

    await asyncio.to_thread(get_runtime_governance)
    if truck_id.upper().strip() in _PAUSE_STATE.get("deleted_ids", set()):
        await partition_context.update_checkpoint(event)
        return

    raw_frame_ts = (
        data.get("Timestamp") or data.get("timestamp") or data.get("iso_time")
    )
    if raw_frame_ts:
        try:
            frame_dt = datetime.fromisoformat(str(raw_frame_ts))
            if frame_dt.tzinfo is None:
                frame_dt = frame_dt.replace(tzinfo=UTC)
            if (datetime.now(UTC) - frame_dt).total_seconds() > 180.0:
                await partition_context.update_checkpoint(event)
                return
        except (TypeError, ValueError) as ts_err:
            print(f"ℹ️ [CONSUMER] Horodatage trame ignoré ({truck_id}) : {ts_err}")

    delay = int(data.get("DelayMinutes") or data.get("delay_minutes") or 0)
    priority = int(data.get("Priority") or data.get("priority") or 1)
    is_sim = "SIM" in truck_id.upper() or bool(data.get("is_simulation"))
    incident_raw = str(
        data.get("IncidentReason") or data.get("incident_reason") or "RAS"
    )
    voice_raw = str(
        data.get("DriverVoiceTranscript") or data.get("driver_voice_transcript") or ""
    )
    combined_lower = f"{incident_raw} {voice_raw}".lower()

    with start_span(f"EventHub_Telemetry_{truck_id}") as root_span:
        if root_span is not None:
            _apply_foundry_agent_attributes(root_span, operation_name="invoke_agent")
            root_span.set_attribute("gen_ai.conversation.id", truck_id)

        ai_active, hb_hitl_threshold, active_llm_model = await asyncio.to_thread(
            get_runtime_governance
        )
        domain_profile = await asyncio.to_thread(get_active_domain_profile)
        if (
            bool(domain_profile.get("sim_total_events_paused"))
            and not is_sim
            and not _is_production_operation_mode()
        ):
            await partition_context.update_checkpoint(event)
            return
        active_domain_key = domain_profile["domain_key"]
        hitl_threshold = _resolve_effective_hitl_threshold(
            hb_hitl_threshold, domain_profile
        )

        # 1. Filtrage FinOps : Vérifier selon DOMAIN_PROFILE si l'événement justifie des tokens IA
        trigger_ai, filter_reason, rule_cost = should_trigger_llm(
            data, domain_profile=domain_profile
        )

        # 1b. Vérification du bouton Pause IA (les simulations manuelles passent toujours)
        if trigger_ai and not is_sim and not ai_active:
            trigger_ai = False
            filter_reason = f"⏸️ [PAUSE OPÉRATEUR] Arbitrage IA mis en pause manuellement ({filter_reason})."
            print(f"⏸️ [PAUSE IA] {truck_id} : Appel IA ignoré (Pause active).")

        sim_target = (
            ""
            if _is_production_operation_mode()
            else (
                str(
                    data.get("SimTargetOutcome")
                    or data.get("sim_target_outcome")
                    or ""
                )
                .lower()
                .strip()
            )
        )

        # 2. Lecture préalable de Cosmos DB : préserver un HITL ouvert ET respecter le cooldown post-arbitrage humain
        existing_doc: dict[str, Any] = {}
        if container_client and not is_sim:
            try:
                existing_doc = await asyncio.to_thread(
                    container_client.read_item,
                    item=truck_id,
                    partition_key=truck_id,
                )
            except Exception:  # noqa: BLE001
                existing_doc = {}

        existing_status_up = str(existing_doc.get("status") or "").upper().strip()
        has_open_hitl_in_cosmos = bool(
            (existing_doc.get("requires_human") or existing_doc.get("requires_hitl"))
            and not existing_doc.get("hitl_resolved", False)
            and existing_status_up not in RESOLVED_HITL_STATUSES
        )

        existing_resolved_ep = float(
            existing_doc.get("hitl_resolved_at_epoch") or 0.0
        ) or _parse_iso_epoch_safe(existing_doc.get("hitl_resolved_at"))
        in_post_hitl_cooldown = bool(
            not is_sim
            and not has_open_hitl_in_cosmos
            and existing_resolved_ep > 0.0
            and (time.time() - existing_resolved_ep)
            < POST_HITL_RESOLVE_COOLDOWN_SECONDS
        )

        if has_open_hitl_in_cosmos and not is_sim:
            trigger_ai = False
        elif in_post_hitl_cooldown:
            trigger_ai = False
            rule_cost = 0.0
            delay = 0
            incident_raw = "RAS"
            voice_raw = ""
            data = {
                **data,
                "WarehouseTextNote": "",
                "warehouse_text_note": "",
            }
            filter_reason = (
                f"[{active_domain_key}] Cooldown post-arbitrage humain actif sur {truck_id} "
                f"({int(time.time() - existing_resolved_ep)}s / {int(POST_HITL_RESOLVE_COOLDOWN_SECONDS)}s — 0 token)."
            )

        ai_res = None
        if trigger_ai:
            _TRUCK_LAST_AI_TS[truck_id] = time.time()
            print(
                f"\n🤖 [AGENT IA • {active_domain_key} • {active_llm_model}] Anomalie détectée sur {truck_id} (P{priority}, +{delay} min) -> {filter_reason}"
            )
            try:
                ai_res = await evaluate_and_arbitrate_async(
                    data,
                    selected_model=active_llm_model,
                    domain_profile=domain_profile,
                    hitl_threshold_eur=hitl_threshold,
                )
                effective_ai_delay = int(ai_res.get("effective_delay") or delay)
                if sim_target == "auto" and float(ai_res["cost"]) > hitl_threshold:
                    ai_res["cost"] = round(max(25.0, hitl_threshold * 0.78), 2)
                elif sim_target == "hitl" and float(ai_res["cost"]) <= hitl_threshold:
                    ai_res["cost"] = round(hitl_threshold + 140.0, 2)

                calibrated_hitl = _should_escalate_to_human(
                    priority=priority,
                    delay=effective_ai_delay,
                    cost_eur=float(ai_res["cost"]),
                    hitl_threshold=hitl_threshold,
                    is_sim=is_sim,
                    llm_requested_hitl=bool(ai_res["requires_human"]),
                    combined_text=combined_lower,
                    domain_profile=domain_profile,
                    sim_target=sim_target,
                )
                if calibrated_hitl and not has_open_hitl_in_cosmos:
                    slot_ok, elapsed_hitl_s, min_gap_s = await _try_acquire_hitl_slot_async(
                        truck_id=truck_id,
                        is_sim=is_sim,
                        domain_profile=domain_profile,
                        sim_target=sim_target,
                    )
                    if not slot_ok:
                        calibrated_hitl = False
                        if float(ai_res["cost"]) > hitl_threshold:
                            ai_res["cost"] = round(max(25.0, hitl_threshold * 0.85), 2)
                        print(
                            f"🛡️ [ANTI-RAFALE HITL] {truck_id} lissé en AUTO_RESOLVED "
                            f"(dernier arbitrage ouvert il y a {elapsed_hitl_s:.0f}s < {min_gap_s:.0f}s)."
                        )

                ai_res["requires_human"] = calibrated_hitl
                reconciled_summary = reconcile_llm_arbitration_summary(
                    str(ai_res.get("decision") or ""),
                    calculated_cost=float(ai_res["cost"]),
                    hitl_threshold=hitl_threshold,
                    needs_hitl=calibrated_hitl,
                    priority=priority,
                    mission_label=str(
                        domain_profile.get("cargo_label") or "mission"
                    ).lower(),
                )
                reconciled_summary = humanize_alert_summary_text(reconciled_summary)
                if not calibrated_hitl:
                    ai_res["decision"] = (
                        reconciled_summary
                        if (
                            "• Coût du retard" in reconciled_summary
                            or "Synthèse" in reconciled_summary
                        )
                        else (
                            f"{reconciled_summary} "
                            f"(coût de {ai_res['cost']:.0f} € sous la limite d’alerte de {hitl_threshold:.0f} €)."
                        )
                    )
                else:
                    ai_res["decision"] = reconciled_summary
                label = "HITL 🔴" if calibrated_hitl else "AUTO 🟢"
                tot_tok = ai_res["prompt_tokens"] + ai_res["completion_tokens"]
                print(
                    f"   => Décision IA : {label} (Coût: {ai_res['cost']}€ | ETA: {ai_res.get('projected_eta')} | Tokens: {tot_tok})"
                )
            except Exception as e:  # noqa: BLE001
                print(
                    f"❌ Erreur lors de l'appel Agentique (Fallback règles activé) : {e}"
                )
                eff_fallback_cost = float(rule_cost)
                if sim_target == "auto" and eff_fallback_cost > hitl_threshold:
                    eff_fallback_cost = round(max(25.0, hitl_threshold * 0.78), 2)
                elif sim_target == "hitl" and eff_fallback_cost <= hitl_threshold:
                    eff_fallback_cost = round(hitl_threshold + 140.0, 2)

                fallback_hitl = _should_escalate_to_human(
                    priority=priority,
                    delay=delay,
                    cost_eur=eff_fallback_cost,
                    hitl_threshold=hitl_threshold,
                    is_sim=is_sim,
                    llm_requested_hitl=False,
                    combined_text=combined_lower,
                    domain_profile=domain_profile,
                    sim_target=sim_target,
                )
                if fallback_hitl and not has_open_hitl_in_cosmos:
                    fb_slot_ok, fb_elapsed_s, fb_gap_s = await _try_acquire_hitl_slot_async(
                        truck_id=truck_id,
                        is_sim=is_sim,
                        domain_profile=domain_profile,
                        sim_target=sim_target,
                    )
                    if not fb_slot_ok:
                        fallback_hitl = False
                        if eff_fallback_cost > hitl_threshold:
                            eff_fallback_cost = round(max(25.0, hitl_threshold * 0.85), 2)
                        print(
                            f"🛡️ [ANTI-RAFALE FALLBACK] {truck_id} lissé en AUTO_RESOLVED "
                            f"({fb_elapsed_s:.0f}s < {fb_gap_s:.0f}s)."
                        )
                fb_wh = str(
                    data.get("WarehouseId")
                    or data.get("warehouse_id")
                    or existing_doc.get("warehouse_id")
                    or "SITE"
                )
                fb_axis = str(
                    data.get("CurrentAxis")
                    or data.get("axis")
                    or existing_doc.get("axis")
                    or ""
                )
                ai_res = {
                    "requires_human": fallback_hitl,
                    "cost": eff_fallback_cost,
                    "decision": build_compact_arbitration_bullets(
                        priority=priority,
                        vehicle_label=str(
                            domain_profile.get("vehicle_singular") or "Véhicule"
                        ),
                        truck_id=truck_id,
                        hub_id=fb_wh,
                        eta_hhmm="--",
                        total_delay=delay,
                        incident=filter_reason,
                        calculated_cost=eff_fallback_cost,
                        hitl_threshold=hitl_threshold,
                        needs_hitl=fallback_hitl,
                        axis=fb_axis,
                        tag="",
                    ),
                    "projected_eta": None,
                    "eta_breakdown": None,
                    "route_points": None,
                    "effective_delay": delay,
                    "prompt_tokens": 0,
                    "completion_tokens": 0,
                    "model_name": active_llm_model,
                }
        else:
            print(
                f"⚡ [FINOPS 0-TOKEN] {truck_id} (P{priority}, +{delay} min) traité sans LLM."
            )

        keep_existing_hitl = bool(has_open_hitl_in_cosmos and ai_res is None)

        requires_human_val = (
            True
            if keep_existing_hitl
            else (ai_res["requires_human"] if ai_res else False)
        )
        cost_val = (
            float(existing_doc.get("cost_eur", rule_cost))
            if keep_existing_hitl
            else (ai_res["cost"] if ai_res else rule_cost)
        )
        decision_val = (
            str(existing_doc.get("decision", filter_reason))
            if keep_existing_hitl
            else (ai_res["decision"] if ai_res else filter_reason)
        )
        prompt_tok_val = (
            int(existing_doc.get("prompt_tokens", 0))
            if keep_existing_hitl
            else (ai_res["prompt_tokens"] if ai_res else 0)
        )
        comp_tok_val = (
            int(existing_doc.get("completion_tokens", 0))
            if keep_existing_hitl
            else (ai_res["completion_tokens"] if ai_res else 0)
        )
        model_val = (
            str(existing_doc.get("model_name", active_llm_model))
            if keep_existing_hitl
            else (ai_res["model_name"] if ai_res else "rules-engine-0-token")
        )

        # 3. Calcul de l'ETA et modélisation de l'état complet du camion
        #    Verrouillage strict de la scène d'incident tant qu'un dossier HITL est en attente :
        #    les trames périodiques suivantes du simulateur ne doivent JAMAIS déplacer le véhicule
        #    (ex. rebouclage fin de parcours Lille -> Paris) ni écraser son motif / sa polyligne GPS.
        now_dt = datetime.now(UTC)
        now_iso = now_dt.isoformat()
        effective_delay = (
            int(existing_doc.get("delay_minutes") or delay)
            if keep_existing_hitl
            else (int(ai_res["effective_delay"]) if ai_res else delay)
        )
        raw_eta = (
            existing_doc.get("projected_eta")
            if keep_existing_hitl and existing_doc.get("projected_eta")
            else (
                (ai_res.get("projected_eta") if ai_res else None)
                or data.get("ProjectedEta")
                or data.get("projected_eta")
                or data.get("Eta")
                or data.get("eta")
                or (existing_doc.get("projected_eta") if keep_existing_hitl else None)
            )
        )
        eta_hhmm, eta_iso = _compute_eta_fields(raw_eta, now_dt, effective_delay)

        if (
            keep_existing_hitl
            and existing_doc.get("latitude") is not None
            and existing_doc.get("longitude") is not None
        ):
            cur_lat = float(existing_doc["latitude"])
            cur_lng = float(existing_doc["longitude"])
        else:
            cur_lat = float(
                data.get("Latitude")
                or data.get("latitude")
                or existing_doc.get("latitude")
                or 46.603354
            )
            cur_lng = float(
                data.get("Longitude")
                or data.get("longitude")
                or existing_doc.get("longitude")
                or 1.888334
            )

        effective_wh = str(
            existing_doc.get("warehouse_id")
            if keep_existing_hitl and existing_doc.get("warehouse_id")
            else (
                data.get("WarehouseId")
                or data.get("warehouse_id")
                or existing_doc.get("warehouse_id")
                or "WH-GEN"
            )
        )
        effective_axis = (
            existing_doc.get("axis")
            if keep_existing_hitl and existing_doc.get("axis")
            else (
                data.get("CurrentAxis")
                or data.get("axis")
                or existing_doc.get("axis")
                or "Axe Principal"
            )
        )
        effective_cargo = (
            existing_doc.get("cargo")
            if keep_existing_hitl and existing_doc.get("cargo")
            else (
                data.get("CargoType")
                or data.get("cargo_type")
                or existing_doc.get("cargo")
                or "Fret"
            )
        )
        effective_prio = (
            int(existing_doc.get("priority") or priority)
            if keep_existing_hitl
            else priority
        )
        is_nominal_recovery = (
            not keep_existing_hitl
            and ai_res is None
            and effective_delay <= 15
            and incident_raw.strip().upper() in {"", "RAS", "NOMINAL"}
        )
        effective_incident = (
            str(existing_doc.get("incident_reason") or incident_raw)
            if keep_existing_hitl
            and existing_doc.get("incident_reason") not in {None, "", "RAS"}
            else (
                "RAS"
                if is_nominal_recovery
                else (
                    incident_raw
                    if incident_raw != "RAS"
                    else (existing_doc.get("incident_reason") or "RAS")
                )
            )
        )
        effective_voice = (
            str(existing_doc.get("driver_voice_transcript") or voice_raw)
            if keep_existing_hitl and existing_doc.get("driver_voice_transcript")
            else (
                voice_raw
                if is_nominal_recovery
                else (
                    voice_raw or str(existing_doc.get("driver_voice_transcript") or "")
                )
            )
        )
        wh_note_raw = str(
            data.get("WarehouseTextNote") or data.get("warehouse_text_note") or ""
        )
        effective_wh_note = (
            str(existing_doc.get("warehouse_text_note") or wh_note_raw)
            if keep_existing_hitl and existing_doc.get("warehouse_text_note")
            else (
                wh_note_raw
                if is_nominal_recovery
                else (wh_note_raw or str(existing_doc.get("warehouse_text_note") or ""))
            )
        )
        effective_ts = (
            existing_doc.get("timestamp")
            if keep_existing_hitl and existing_doc.get("timestamp")
            else (data.get("Timestamp") or data.get("timestamp") or now_iso)
        )

        # Suivi dynamique de la polyligne Azure Maps pendant le cooldown :
        # - Si un dossier HITL est en attente (keep_existing_hitl), on préserve intégralement
        #   l'itinéraire Azure Maps et la justification ETA d'origine.
        # - Si le véhicule est revenu au nominal (0 min / RAS) sans HITL en attente, on purge
        #   l'ancien breakdown de crise (+XXm retard/trafic) pour repartir sur un état propre.
        existing_route = (
            None if is_nominal_recovery else existing_doc.get("route_points")
        )
        existing_breakdown = (
            None if is_nominal_recovery else existing_doc.get("eta_breakdown")
        )
        if (
            ai_res is None
            and not keep_existing_hitl
            and isinstance(existing_route, list)
            and len(existing_route) >= 3
        ):
            valid_pts = [
                [float(pt[0]), float(pt[1])]
                for pt in existing_route
                if isinstance(pt, (list, tuple)) and len(pt) >= 2
            ]
            if len(valid_pts) >= 3:
                closest_idx = min(
                    range(len(valid_pts)),
                    key=lambda idx: (
                        (valid_pts[idx][0] - cur_lat) ** 2
                        + (valid_pts[idx][1] - cur_lng) ** 2
                    ),
                )
                d_lat = abs(valid_pts[closest_idx][0] - cur_lat)
                d_lng = abs(valid_pts[closest_idx][1] - cur_lng)
                if d_lat > 0.35 or d_lng > 0.35:
                    existing_route = None
                    existing_breakdown = None
                else:
                    # Toujours conserver au moins les 3 derniers points pour éviter tout repli en ligne droite
                    slice_idx = min(closest_idx, max(0, len(valid_pts) - 3))
                    remaining_pts = valid_pts[slice_idx:]
                    if len(remaining_pts) >= 2:
                        existing_route = [[cur_lat, cur_lng], *remaining_pts[1:]]

        eta_breakdown = (
            (ai_res.get("eta_breakdown") if ai_res else None)
            or existing_breakdown
            or f"Projection déterministe : {eta_hhmm} (+{effective_delay} min)"
        )
        route_points = (
            ai_res.get("route_points") if ai_res else None
        ) or existing_route

        # Auto-réparation : si un dossier HITL ou un résultat Cache FinOps mentionne azure-maps
        # mais que route_points est absent ou réduit à 2 points, on restaure la polyligne depuis ROUTE-CACHE_*
        # (ou via un appel unique Azure Maps en secours).
        travel_mode_active = (
            str(domain_profile.get("travel_mode") or "truck").lower().strip()
        )
        is_road_mode = travel_mode_active in {"truck", "car", "bus"}
        has_valid_road_polyline = (
            isinstance(route_points, list) and len(route_points) >= 3
        )
        if (
            is_road_mode
            and not has_valid_road_polyline
            and (requires_human_val or "azure-maps" in str(eta_breakdown).lower())
        ):
            cache_id_lookup = _build_route_cache_id(
                (cur_lat, cur_lng), effective_wh, travel_mode_active
            )
            recovered_cache = await asyncio.to_thread(
                _read_cached_route_sync, cache_id_lookup
            )
            if recovered_cache and len(recovered_cache.get("route_points", [])) >= 3:
                route_points = recovered_cache["route_points"]
            elif requires_human_val:
                try:
                    recovered_live = await fetch_azure_maps_truck_route(
                        cur_lat, cur_lng, effective_wh, travel_mode=travel_mode_active
                    )
                    if len(recovered_live.get("route_points", [])) >= 3:
                        route_points = recovered_live["route_points"]
                        if "projection déterministe" in str(eta_breakdown).lower():
                            eta_breakdown = (
                                f"{recovered_live['distance_km']} km ({recovered_live['source']}) : "
                                f"{recovered_live['no_traffic_minutes']}m trajet base + {effective_delay}m retard/trafic = {eta_hhmm}"
                            )
                except Exception as exc:  # noqa: BLE001
                    print(
                        f"ℹ️ [AZURE MAPS FALLBACK] Récupération live ignorée ({truck_id}) : {exc}"
                    )

        hitl_ticket_id = (
            str(existing_doc.get("hitl_event_id"))
            if (keep_existing_hitl and existing_doc.get("hitl_event_id"))
            else (
                f"hitl_EVT-{truck_id}-{int(now_dt.timestamp())}"
                if requires_human_val
                else ""
            )
        )

        effective_hitl_opened_at = (
            str(
                existing_doc.get("hitl_opened_at")
                or existing_doc.get("timestamp")
                or effective_ts
            )
            if keep_existing_hitl
            else (now_iso if requires_human_val else "")
        )
        effective_last_signal_at = (
            str(existing_doc.get("last_signal_at") or effective_ts)
            if keep_existing_hitl
            else now_iso
        )

        document = {
            "id": truck_id,
            "truck_id": truck_id,
            "hitl_event_id": hitl_ticket_id,
            "hitl_opened_at": effective_hitl_opened_at,
            "license_plate": data.get("LicensePlate")
            or data.get("license_plate")
            or existing_doc.get("license_plate")
            or "XX-000-XX",
            "driver_token": data.get("DriverToken")
            or data.get("driver_token")
            or existing_doc.get("driver_token")
            or "--",
            "timestamp": effective_ts,
            "last_signal_at": effective_last_signal_at,
            "latitude": cur_lat,
            "longitude": cur_lng,
            "domain_key": active_domain_key,
            "priority": effective_prio,
            "cargo": effective_cargo,
            "cargo_type": effective_cargo,
            "axis": effective_axis,
            "warehouse_id": effective_wh,
            "delay": effective_delay,
            "delay_minutes": effective_delay,
            "eta": eta_hhmm,
            "projected_eta": eta_iso,
            "eta_calculated": eta_hhmm,
            "delayed_eta": eta_hhmm,
            "eta_breakdown": eta_breakdown,
            "route_points": route_points,
            "incident_reason": effective_incident,
            "incident": effective_incident,
            "driver_voice_transcript": effective_voice,
            "warehouse_text_note": effective_wh_note,
            "requires_human": requires_human_val,
            "requires_hitl": requires_human_val,
            "hitl_resolved": not requires_human_val,
            "hitl_resolved_at": (
                ""
                if requires_human_val
                else str(existing_doc.get("hitl_resolved_at") or "")
            ),
            "hitl_resolved_at_epoch": (
                0.0
                if requires_human_val
                else float(existing_resolved_ep or 0.0)
            ),
            "human_choice": (
                ""
                if requires_human_val
                else str(existing_doc.get("human_choice") or "")
            ),
            "last_resolved_choice": str(
                existing_doc.get("last_resolved_choice") or ""
            ),
            "status": "PENDING_HITL"
            if requires_human_val
            else ("AUTO_RESOLVED" if ai_res else "NOMINAL"),
            "cost_eur": cost_val,
            "effective_cost_eur": cost_val,
            "decision": decision_val,
            "arbitration_summary": decision_val,
            "prompt_tokens": prompt_tok_val,
            "completion_tokens": comp_tok_val,
            "total_tokens": prompt_tok_val + comp_tok_val,
            "model_name": model_val,
            "llm_prompt_sent": str(ai_res.get("llm_prompt_sent") or "")
            if ai_res
            else str(existing_doc.get("llm_prompt_sent") or ""),
            "llm_raw_response": str(ai_res.get("llm_raw_response") or decision_val)
            if ai_res
            else str(existing_doc.get("llm_raw_response") or decision_val),
            "llm_latency_ms": int(ai_res.get("llm_latency_ms") or 0)
            if ai_res
            else int(existing_doc.get("llm_latency_ms") or 0),
            "llm_endpoint_used": str(
                ai_res.get("llm_endpoint_used") or "Foundry / APIM"
            )
            if ai_res
            else str(existing_doc.get("llm_endpoint_used") or "Foundry / APIM"),
            "compliance_audit": (ai_res.get("compliance_audit") or {})
            if ai_res
            else (existing_doc.get("compliance_audit") or {}),
        }

        if root_span is not None:
            root_span.set_attribute("logistics.truck_id", truck_id)
            root_span.set_attribute("logistics.priority", priority)
            root_span.set_attribute("logistics.delay_minutes", effective_delay)
            root_span.set_attribute("logistics.projected_eta", eta_iso)
            root_span.set_attribute(
                "finops.mode", "llm-langgraph" if ai_res else "0-token-rules"
            )
            root_span.set_attribute("gen_ai.request.model", str(document["model_name"]))
            root_span.set_attribute(
                "gen_ai.response.model", str(document["model_name"])
            )
            root_span.set_attribute("gen_ai.usage.input_tokens", prompt_tok_val)
            root_span.set_attribute("gen_ai.usage.output_tokens", comp_tok_val)

        # 4. Persistance dans Cosmos DB (COSMOS RACE-GUARD étendu à toutes les trames hors simulation)
        if container_client:
            try:
                if not is_sim:
                    try:
                        latest_doc = await asyncio.to_thread(
                            container_client.read_item,
                            item=truck_id,
                            partition_key=truck_id,
                        )
                    except Exception:  # noqa: BLE001
                        latest_doc = {}
                    if isinstance(latest_doc, dict) and latest_doc:
                        latest_status_up = (
                            str(latest_doc.get("status") or "").upper().strip()
                        )
                        latest_res_ep = float(
                            latest_doc.get("hitl_resolved_at_epoch") or 0.0
                        ) or _parse_iso_epoch_safe(
                            latest_doc.get("hitl_resolved_at")
                        )
                        operator_resolved_since_read = (
                            latest_res_ep > float(existing_resolved_ep or 0.0)
                        ) or (
                            keep_existing_hitl
                            and (
                                bool(latest_doc.get("hitl_resolved"))
                                or latest_status_up in RESOLVED_HITL_STATUSES
                                or not (
                                    latest_doc.get("requires_human")
                                    or latest_doc.get("requires_hitl")
                                )
                            )
                        )
                        resolved_recently = (
                            requires_human_val
                            and latest_res_ep > 0.0
                            and (time.time() - latest_res_ep)
                            < POST_HITL_RESOLVE_COOLDOWN_SECONDS
                        )
                        if operator_resolved_since_read or resolved_recently:
                            print(
                                f"🛡️ [COSMOS RACE-GUARD] {truck_id} arbitré par un opérateur pendant le cycle — écriture concurrente annulée."
                            )
                            await partition_context.update_checkpoint(event)
                            return

                await asyncio.to_thread(container_client.upsert_item, document)
                print(
                    f"💾 [COSMOS] État mis à jour pour {truck_id} (HITL={requires_human_val}, ETA={eta_hhmm})"
                )
                if requires_human_val and ai_res is not None:
                    max_open_cfg = _resolve_consumer_max_open_hitl(domain_profile)
                    if max_open_cfg > 0:
                        await asyncio.to_thread(
                            _rotate_fifo_open_hitl_sync,
                            truck_id,
                            max_open_cfg,
                            active_domain_key,
                        )

                # Auto-archivage de la consommation de tokens et de l'historique d'arbitrage (TTL 90j)
                if ai_res is not None and (
                    document["prompt_tokens"] > 0
                    or document["completion_tokens"] > 0
                    or requires_human_val
                ):
                    usage_doc = {
                        "id": f"HIST-USAGE-{uuid.uuid4().hex[:10]}",
                        "truck_id": truck_id,
                        "driver_token": document["driver_token"],
                        "axis": document["axis"],
                        "warehouse_id": effective_wh,
                        "incident_reason": document["incident_reason"],
                        "type": "HISTORY_USAGE",
                        "ttl": 7776000,
                        "model_name": document["model_name"],
                        "prompt_tokens": document["prompt_tokens"],
                        "completion_tokens": document["completion_tokens"],
                        "total_tokens": document["total_tokens"],
                        "requires_hitl": requires_human_val,
                        "requires_human": requires_human_val,
                        "cost_eur": cost_val,
                        "decision": decision_val,
                        "llm_prompt_sent": str(ai_res.get("llm_prompt_sent") or ""),
                        "llm_raw_response": str(
                            ai_res.get("llm_raw_response") or decision_val
                        ),
                        "llm_latency_ms": int(ai_res.get("llm_latency_ms") or 0),
                        "llm_endpoint_used": str(
                            ai_res.get("llm_endpoint_used") or "Foundry / APIM"
                        ),
                        "compliance_audit": ai_res.get("compliance_audit") or {},
                        "domain_key": active_domain_key,
                        "priority": effective_prio,
                        "delay_minutes": effective_delay,
                        "eta": eta_hhmm,
                        "projected_eta": eta_iso,
                        "eta_calculated": eta_hhmm,
                        "delayed_eta": eta_hhmm,
                        "eta_breakdown": eta_breakdown,
                        "iso_time": now_iso,
                    }
                    await asyncio.to_thread(container_client.upsert_item, usage_doc)

                    if callable(auditer_decision_agent):
                        auditer_decision_agent(
                            truck_id=truck_id,
                            driver_name=str(document["driver_token"]),
                            delay_minutes=effective_delay,
                            incident_reason=str(document["incident_reason"]),
                            prompt_tokens=int(document["prompt_tokens"]),
                            completion_tokens=int(document["completion_tokens"]),
                            decision_agent=(
                                "PENDING_HITL"
                                if requires_human_val
                                else "AUTO_RESOLVED"
                            ),
                            justification=decision_val,
                            domain_key=active_domain_key,
                            priority=effective_prio,
                            cost_eur=cost_val,
                            requires_human=requires_human_val,
                            model_name=str(document["model_name"]),
                        )

            except Exception as e:  # noqa: BLE001
                print(f"❌ [COSMOS] Échec de l'enregistrement pour {truck_id} : {e}")

    # 5. Validation de la lecture sur l'Event Hub
    await partition_context.update_checkpoint(event)


def _has_direct_eh_consumer_fallback(eh_fqdn: str) -> bool:
    return bool(DIRECT_EVENTHUB_CONN_STR or eh_fqdn)


def _build_checkpoint_store_optional():
    blob_conn = (os.getenv("AZURE_STORAGE_CHECKPOINT_CONN_STR") or "").strip()
    blob_container = (
        os.getenv("AZURE_STORAGE_CHECKPOINT_CONTAINER") or "eventhub-checkpoints"
    ).strip()
    if not blob_conn:
        return None
    try:
        from azure.eventhub.extensions.checkpointstoreblobaio import (
            BlobCheckpointStore,
        )

        return BlobCheckpointStore.from_connection_string(blob_conn, blob_container)
    except Exception as exc:  # noqa: BLE001
        print(f"ℹ️ [CONSUMER] BlobCheckpointStore non activé ({exc}), mode lookback UTC.")
        return None


def _create_consumer_client(
    *, prefer_direct_eh: bool, eh_fqdn: str, checkpoint_store: Any = None
) -> tuple[EventHubConsumerClient, str]:
    extra: dict[str, Any] = {}
    if checkpoint_store is not None:
        extra["checkpoint_store"] = checkpoint_store

    if prefer_direct_eh:
        if DIRECT_EVENTHUB_CONN_STR:
            kwargs_d: dict[str, Any] = {
                "conn_str": DIRECT_EVENTHUB_CONN_STR,
                "consumer_group": CONSUMER_GROUP,
                **extra,
            }
            if "EntityPath=" not in DIRECT_EVENTHUB_CONN_STR and DIRECT_EVENTHUB_NAME:
                kwargs_d["eventhub_name"] = DIRECT_EVENTHUB_NAME
            return (
                EventHubConsumerClient.from_connection_string(**kwargs_d),
                f"Event Hubs direct ({DIRECT_EVENTHUB_NAME})",
            )
        if eh_fqdn:
            from azure.identity.aio import DefaultAzureCredential as AsyncDefaultCred

            return (
                EventHubConsumerClient(
                    fully_qualified_namespace=eh_fqdn,
                    eventhub_name=DIRECT_EVENTHUB_NAME,
                    consumer_group=CONSUMER_GROUP,
                    credential=AsyncDefaultCred(),
                    **extra,
                ),
                f"Event Hubs Managed Identity ({DIRECT_EVENTHUB_NAME})",
            )

    if CONNECTION_STR:
        ckwargs: dict[str, Any] = {
            "conn_str": CONNECTION_STR,
            "consumer_group": CONSUMER_GROUP,
            **extra,
        }
        if "EntityPath=" not in CONNECTION_STR and EVENTHUB_NAME:
            ckwargs["eventhub_name"] = EVENTHUB_NAME
        return (
            EventHubConsumerClient.from_connection_string(**ckwargs),
            f"Fabric Eventstream ({EVENTHUB_NAME})",
        )

    from azure.identity.aio import DefaultAzureCredential as AsyncDefaultCred

    return (
        EventHubConsumerClient(
            fully_qualified_namespace=eh_fqdn,
            eventhub_name=DIRECT_EVENTHUB_NAME,
            consumer_group=CONSUMER_GROUP,
            credential=AsyncDefaultCred(),
            **extra,
        ),
        f"Event Hubs Managed Identity ({DIRECT_EVENTHUB_NAME})",
    )


async def main():
    eh_fqdn = (
        os.getenv("EVENTHUB_FQDN") or os.getenv("EVENTHUB_NAMESPACE") or ""
    ).strip()
    if eh_fqdn and "." not in eh_fqdn:
        eh_fqdn = f"{eh_fqdn}.servicebus.windows.net"

    if not CONNECTION_STR and not eh_fqdn:
        print("❌ ERREUR : Chaîne de connexion Event Hub et EVENTHUB_NAMESPACE manquants.")
        return

    await asyncio.to_thread(get_runtime_governance)
    has_distinct_transports = bool(
        FABRIC_CONSUMER_CONN_STR
        and _has_direct_eh_consumer_fallback(eh_fqdn)
        and FABRIC_CONSUMER_CONN_STR != DIRECT_EVENTHUB_CONN_STR
    )

    while True:
        using_direct_eh = bool(
            _PAUSE_STATE.get("fabric_only_paused")
            and _has_direct_eh_consumer_fallback(eh_fqdn)
        )
        checkpoint_store = _build_checkpoint_store_optional()
        client, transport_label = _create_consumer_client(
            prefer_direct_eh=using_direct_eh,
            eh_fqdn=eh_fqdn,
            checkpoint_store=checkpoint_store,
        )
        start_pos: Any = (
            "-1"
            if checkpoint_store is not None
            else (
                datetime.now(UTC)
                - timedelta(seconds=CONSUMER_STARTUP_LOOKBACK_SECONDS)
                if CONSUMER_STARTUP_LOOKBACK_SECONDS > 0
                else "@latest"
            )
        )
        print(f"🎧 Agent Consommateur connecté sur : {transport_label}")
        print(
            "   En attente des trames télématiques (Cadenceur dynamique Cosmos DB & LangGraph actifs)...\n"
        )

        async with client:
            recv_task = asyncio.create_task(
                client.receive(on_event=on_event, starting_position=start_pos)
            )
            try:
                while not recv_task.done():
                    await asyncio.sleep(10.0)
                    await asyncio.to_thread(get_runtime_governance)
                    if has_distinct_transports:
                        want_direct = bool(
                            _PAUSE_STATE.get("fabric_only_paused")
                            and _has_direct_eh_consumer_fallback(eh_fqdn)
                        )
                        if want_direct != using_direct_eh:
                            print(
                                "🔀 [CONSUMER FINOPS] Changement de mode Fabric 0 €/h détecté — bascule du transport Event Hubs..."
                            )
                            recv_task.cancel()
                            break
                await recv_task
            except asyncio.CancelledError:
                pass
            finally:
                if checkpoint_store is not None and hasattr(checkpoint_store, "close"):
                    await checkpoint_store.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n🛑 Arrêt du Consommateur Agentique.")
