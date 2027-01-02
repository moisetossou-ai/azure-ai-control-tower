from __future__ import annotations

"""fabric_kql_service.py - ARCHITECTURE PRODUCTION ENTERPRISE-GRADE (v1.0.1)

- Authentification : DefaultAzureCredential headless par défaut (Managed Identity / CLI)
- Gouvernance FinOps : Court-circuit 0 ms immédiat lorsque Fabric F2 est en pause volontaire (0 €/h)
- Lecture KQL : Asynchrone non-bloquante avec timeout court & coupe-circuit auto-réarmable
- Écriture KQL : File asynchrone bornée (threads démons) alignée sur le verdict final recalibré
"""

import asyncio
import os
import queue
import sys
import threading
import time
from datetime import UTC, datetime
from typing import Any

import pandas as pd
from azure.core.exceptions import AzureError
from azure.identity import DefaultAzureCredential
from azure.kusto.data import (
    ClientRequestProperties,
    KustoClient,
    KustoConnectionStringBuilder,
)
from azure.kusto.data.data_format import DataFormat
from azure.kusto.data.exceptions import KustoError
from azure.kusto.data.helpers import dataframe_from_result_table
from azure.kusto.ingest import (
    IngestionProperties,
    KustoStreamingIngestClient,
    QueuedIngestClient,
)
from dotenv import load_dotenv

# Ne pas écraser les variables d'environnement injectées par Azure Container Apps
load_dotenv(override=False)

KQL_URI = (os.getenv("FABRIC_KQL_QUERY_URI") or "").strip() or None
KQL_INGEST_URI = (os.getenv("FABRIC_KQL_INGEST_URI") or "").strip() or (
    KQL_URI.replace("https://", "https://ingest-") if KQL_URI else None
)
KQL_DATABASE = (
    os.getenv("FABRIC_KQL_DATABASE")
    or os.getenv("FABRIC_KQL_DATABASE_NAME")
    or os.getenv("FABRIC_EVENTHOUSE_NAME")
    or "eh_tourcontrole_telemetry"
).strip()

KQL_QUERY_TIMEOUT_SEC = float(os.getenv("FABRIC_KQL_TIMEOUT_SECONDS", "4.5"))
KQL_CIRCUIT_BREAKER_COOLDOWN_SEC = float(
    os.getenv("FABRIC_KQL_CIRCUIT_COOLDOWN_SECONDS", "180.0")
)
_kql_circuit_open_until: float = 0.0
_fabric_finops_paused: bool = (
    os.getenv("FABRIC_ONLY_PAUSED", "false").strip().lower() == "true"
)

_AUDIT_QUEUE: queue.Queue[pd.DataFrame] = queue.Queue(maxsize=128)
_audit_workers_lock = threading.Lock()
_audit_workers_started = False


def set_fabric_finops_paused(paused: bool) -> None:
    """Synchronise l'état FinOps 'Fabric 0 €/h' pour éviter tout timeout KQL périodique."""
    global _fabric_finops_paused, _kql_circuit_open_until
    was_paused = _fabric_finops_paused
    _fabric_finops_paused = bool(paused)
    if was_paused and not _fabric_finops_paused:
        _kql_circuit_open_until = 0.0


def _is_kql_circuit_open() -> bool:
    return _fabric_finops_paused or (time.monotonic() < _kql_circuit_open_until)


def _trip_kql_circuit(reason: Any) -> None:
    global _kql_circuit_open_until
    _kql_circuit_open_until = time.monotonic() + KQL_CIRCUIT_BREAKER_COOLDOWN_SEC
    print(
        f"ℹ️ [KQL CIRCUIT-BREAKER] Cluster en veille ou injoignable ({reason}) — "
        f"repli local direct pendant {int(KQL_CIRCUIT_BREAKER_COOLDOWN_SEC)}s."
    )


def _is_cluster_paused_or_unreachable(err: BaseException) -> bool:
    """Détecte une capacité Fabric en pause ou un endpoint Kusto injoignable."""
    if isinstance(err, (TimeoutError, ConnectionError, OSError)):
        return True
    msg = str(err).lower()
    return any(
        marker in msg
        for marker in (
            "paused",
            "suspended",
            "not active",
            "capacity",
            "databasesuspended",
            "unavailable",
            "503",
            "504",
            "timed out",
            "timeout",
            "connection",
        )
    )


def _init_production_kusto_clients():
    """Initialise les clients Kusto sans bloquer un conteneur headless."""
    if not KQL_URI:
        print("⚠️ [KUSTO INIT] FABRIC_KQL_QUERY_URI absent. Mode simulation actif.")
        return None, None, None

    try:
        use_interactive = (
            os.getenv("KUSTO_INTERACTIVE_LOGIN", "false").strip().lower() == "true"
        )
        if not use_interactive:
            credential = DefaultAzureCredential()
            kcsb_engine = KustoConnectionStringBuilder.with_azure_token_credential(
                KQL_URI, credential
            )
            kcsb_dm = (
                KustoConnectionStringBuilder.with_azure_token_credential(
                    KQL_INGEST_URI, credential
                )
                if KQL_INGEST_URI
                else kcsb_engine
            )
            print(
                "🔐 [KUSTO PROD] Authentification Managed Identity / DefaultAzureCredential."
            )
        else:
            kcsb_engine = KustoConnectionStringBuilder.with_interactive_login(KQL_URI)
            kcsb_dm = (
                KustoConnectionStringBuilder.with_interactive_login(KQL_INGEST_URI)
                if KQL_INGEST_URI
                else kcsb_engine
            )
            print("🔐 [KUSTO PROD] Authentification SSO Entra ID interactive.")

        query_cli = KustoClient(kcsb_engine)
        streaming_cli = KustoStreamingIngestClient(kcsb_engine)
        queued_cli = QueuedIngestClient(kcsb_dm)
        return query_cli, streaming_cli, queued_cli
    except Exception as e:  # noqa: BLE001
        print(f"⚠️ [KUSTO INIT FAILED] Repli gracieux en mode hors-ligne : {e}")
        return None, None, None


client, streaming_ingest_client, queued_ingest_client = _init_production_kusto_clients()

AUDIT_INGEST_PROPS = IngestionProperties(
    database=KQL_DATABASE,
    table="AgentDecisionsAudit",
    data_format=DataFormat.CSV,
)


def _default_rse_fallback(driver_token: str) -> dict[str, Any]:
    return {
        "driver_name": driver_token,
        "driver_token": driver_token,
        "current_drive_min": 0,
        "remaining_drive_min": 270,
        "remaining_driving_minutes": 270,
        "is_break_mandatory": False,
        "mandatory_break_minutes": 0,
    }


async def query_driver_rse_fabric(
    driver_name: str, delay_minutes: int
) -> dict[str, Any]:
    """Interroge la fonction KQL CheckDriverRSE via paramètres typés et coupe-circuit FinOps."""
    if client is None or _is_kql_circuit_open():
        return _default_rse_fallback(driver_name)

    query = (
        "declare query_parameters(p_driver:string, p_delay:long); "
        "CheckDriverRSE(p_driver, p_delay)"
    )
    props = ClientRequestProperties()
    props.set_parameter("p_driver", str(driver_name))
    props.set_parameter("p_delay", int(delay_minutes))
    try:
        response = await asyncio.wait_for(
            asyncio.to_thread(client.execute, KQL_DATABASE, query, props),
            timeout=KQL_QUERY_TIMEOUT_SEC,
        )
        df = dataframe_from_result_table(response.primary_results[0])
        if not df.empty:
            row = df.iloc[0]
            rem_min = int(row.get("RemainingDriveBeforeBreak", 270))
            resolved_tok = str(row.get("DriverName", driver_name))
            return {
                "driver_name": resolved_tok,
                "driver_token": resolved_tok,
                "current_drive_min": int(row.get("CurrentDriveMin", 0)),
                "remaining_drive_min": rem_min,
                "remaining_driving_minutes": rem_min,
                "is_break_mandatory": bool(row.get("IsBreakMandatory", False)),
                "mandatory_break_minutes": int(row.get("MandatoryBreakMinutes", 0)),
            }
    except (TimeoutError, KustoError, AzureError) as e:
        if _is_cluster_paused_or_unreachable(e):
            _trip_kql_circuit(e)
        else:
            print(f"⚠️ Erreur requête KQL CheckDriverRSE : {e}")
    except Exception as e:  # noqa: BLE001
        print(f"⚠️ Repli local KQL CheckDriverRSE : {e}")

    return _default_rse_fallback(driver_name)


async def query_dock_availability_fabric(
    warehouse_id: str, projected_eta: datetime
) -> dict[str, Any]:
    """Interroge la fonction KQL CheckWarehouseDock avec timeout court et coupe-circuit FinOps."""
    default_dock = {
        "warehouse_id": warehouse_id,
        "warehouse_name": "Entrepôt",
        "is_after_closing": False,
        "overtime_cost_eur": 0.0,
        "contact_email": "",
    }
    if client is None or _is_kql_circuit_open():
        return default_dock

    eta_utc = (
        projected_eta
        if projected_eta.tzinfo is not None
        else projected_eta.replace(tzinfo=UTC)
    )
    query = (
        "declare query_parameters(p_wh:string, p_eta:datetime); "
        "CheckWarehouseDock(p_wh, p_eta)"
    )
    props = ClientRequestProperties()
    props.set_parameter("p_wh", str(warehouse_id))
    props.set_parameter("p_eta", eta_utc)
    try:
        response = await asyncio.wait_for(
            asyncio.to_thread(client.execute, KQL_DATABASE, query, props),
            timeout=KQL_QUERY_TIMEOUT_SEC,
        )
        df = dataframe_from_result_table(response.primary_results[0])
        if not df.empty:
            row = df.iloc[0]
            return {
                "warehouse_id": row.get("WarehouseId", warehouse_id),
                "warehouse_name": row.get("WarehouseName", "Entrepôt"),
                "is_after_closing": bool(row.get("IsAfterClosing", False)),
                "overtime_cost_eur": float(row.get("HourlyOvertimeFee", 0.0)),
                "contact_email": row.get("ContactEmail", ""),
            }
    except (TimeoutError, KustoError, AzureError) as e:
        if _is_cluster_paused_or_unreachable(e):
            _trip_kql_circuit(e)
        else:
            print(f"⚠️ Erreur requête KQL CheckWarehouseDock : {e}")
    except Exception as e:  # noqa: BLE001
        print(f"⚠️ Repli local KQL CheckWarehouseDock : {e}")

    return default_dock


def _execute_kql_audit_sync(audit_df: pd.DataFrame) -> None:
    """Ingère l'audit via SDK managé uniquement (Streaming puis Queued, moindre privilège RBAC)."""
    if _is_kql_circuit_open():
        return

    if streaming_ingest_client is not None:
        try:
            streaming_ingest_client.ingest_from_dataframe(
                audit_df, ingestion_properties=AUDIT_INGEST_PROPS
            )
            return
        except Exception as stream_err:  # noqa: BLE001
            if _is_cluster_paused_or_unreachable(stream_err):
                _trip_kql_circuit(stream_err)
                return
            print(f"ℹ️ Streaming SDK KQL indisponible, bascule Queued : {stream_err}")

    if queued_ingest_client is not None:
        try:
            queued_ingest_client.ingest_from_dataframe(
                audit_df, ingestion_properties=AUDIT_INGEST_PROPS
            )
            return
        except Exception as q_err:  # noqa: BLE001
            if _is_cluster_paused_or_unreachable(q_err):
                _trip_kql_circuit(q_err)
            else:
                print(f"⚠️ [AUDIT KQL QUEUED] Erreur de données non bloquante : {q_err}")


def _audit_worker_loop() -> None:
    while True:
        df_item = _AUDIT_QUEUE.get()
        try:
            _execute_kql_audit_sync(df_item)
        except Exception as err:  # noqa: BLE001
            print(f"ℹ️ [AUDIT KQL BG] Ingestion ignorée : {err}")
        finally:
            _AUDIT_QUEUE.task_done()


def _ensure_audit_workers_started() -> None:
    global _audit_workers_started
    if _audit_workers_started:
        return
    with _audit_workers_lock:
        if _audit_workers_started:
            return
        for idx in range(2):
            t = threading.Thread(
                target=_audit_worker_loop,
                name=f"kql-audit-worker-{idx}",
                daemon=True,
            )
            t.start()
        _audit_workers_started = True


def auditer_decision_agent(
    truck_id: str,
    driver_name: str,
    delay_minutes: int,
    incident_reason: str,
    prompt_tokens: int,
    completion_tokens: int,
    decision_agent: str,
    justification: str,
    *,
    domain_key: str = "FRET",
    priority: int = 1,
    cost_eur: float | None = None,
    requires_human: bool | None = None,
    model_name: str = "",
) -> None:
    """Journalise la décision finale recalibrée dans Eventhouse KQL sans bloquer si Fabric F2 est en pause."""
    if _is_kql_circuit_open() or (
        streaming_ingest_client is None and queued_ingest_client is None
    ):
        print(
            f"ℹ️ [AUDIT LOCAL] Décision enregistrée côté Cosmos DB pour {truck_id} (KQL en veille)."
        )
        return

    now_utc = datetime.now(UTC)
    meta_parts = [f"Domaine={domain_key}", f"P{int(priority)}", f"Retard=+{int(delay_minutes)}m"]
    if cost_eur is not None:
        meta_parts.append(f"Coût={float(cost_eur):.2f}€")
    if requires_human is not None:
        meta_parts.append("Verdict=PENDING_HITL" if requires_human else "Verdict=AUTO_RESOLVED")
    if model_name:
        meta_parts.append(f"Modèle={model_name}")
    meta_parts.append(str(incident_reason))

    full_justification = f"[{' | '.join(meta_parts)}] {justification}"
    clean_justification = full_justification.replace("\n", " ").replace("\r", " ")

    audit_df = pd.DataFrame(
        [
            {
                "Timestamp": now_utc.isoformat(),
                "TruckId": str(truck_id),
                "DriverName": str(driver_name or "--"),
                "PromptTokens": int(prompt_tokens),
                "CompletionTokens": int(completion_tokens),
                "DecisionAgent": str(decision_agent),
                "JustificationArbitrage": clean_justification,
            }
        ]
    )

    if "pytest" in sys.modules:
        _execute_kql_audit_sync(audit_df)
        return

    _ensure_audit_workers_started()
    try:
        _AUDIT_QUEUE.put_nowait(audit_df)
    except queue.Full:
        print(
            f"ℹ️ [AUDIT LOCAL] File KQL pleine — audit conservé dans Cosmos DB pour {truck_id}."
        )
