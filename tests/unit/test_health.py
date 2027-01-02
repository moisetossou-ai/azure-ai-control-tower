"""Tests unitaires de sante et validation des 5 Quick Wins SSI / FinOps CAC 40."""

from __future__ import annotations

import asyncio
import json
import time
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import azure.cosmos as azure_cosmos
import azure.identity as azure_identity
import pandas as pd
import pytest
from fastapi.testclient import TestClient

import agent_graph
import api.routes as routes_mod
import fabric_agent_consumer as consumer_mod
import fabric_kql_service as kql_mod
import main as main_mod
import state_store

REPO_ROOT = next(
    (p for p in Path(__file__).resolve().parents if (p / "main.py").is_file()),
    Path(__file__).resolve().parents[1],
)


def _sample_supervisor_state() -> agent_graph.LogisticsState:
    """Construit un etat minimal hors-ligne pour tester supervisor_node."""
    return {
        "truck_id": "TRUCK-QW-01",
        "driver_token": "DRV-777",
        "current_axis": "A1 - Paris-Lille",
        "warehouse_id": "WH-LIL",
        "priority": 2,
        "delay_minutes": 40,
        "incident_reason": "Ralentissement travaux A1",
        "cargo_type": "Produits Frais Retail",
        "driver_voice_transcript": "Ralentissement sur 8 km.",
        "warehouse_text_note": "",
        "rse_status": {"mandatory_break_minutes": 0},
        "dock_status": {
            "distance_km": 95.0,
            "no_traffic_minutes": 70,
            "traffic_delay_minutes": 40,
            "route_source": "azure-maps-cached",
            "route_points": [[49.42, 2.78], [50.10, 2.90], [50.6292, 3.0573]],
        },
        "final_decision": None,
        "requires_hitl": False,
        "effective_cost_eur": 0.0,
        "arbitration_summary": None,
        "model_name": None,
        "prompt_tokens": 0,
        "completion_tokens": 0,
        "total_tokens": 0,
    }


def test_repo_root_resolution_points_to_project_root() -> None:
    """Verifie que REPO_ROOT cible la racine du depot quelle que soit la profondeur."""
    assert (REPO_ROOT / "main.py").is_file()
    assert (REPO_ROOT / "agent_graph.py").is_file()
    assert (REPO_ROOT / "index.html").is_file()


# ============================================================================
# QUICK WIN 1 : Zero-Trust Cosmos DB (Managed Identity) & Confidentialite OTel
# ============================================================================
def test_qw1_cosmos_graph_cache_falls_back_to_managed_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verifie le repli DefaultAzureCredential sur Cosmos DB sans cle locale."""
    monkeypatch.setattr(agent_graph, "_MAPS_CACHE_CONTAINER", None)
    monkeypatch.setenv("COSMOS_ENDPOINT", "https://cosmos-cac40.documents.azure.com/")
    monkeypatch.delenv("COSMOS_KEY", raising=False)
    monkeypatch.delenv("AZURE_COSMOS_KEY", raising=False)

    fake_container = MagicMock(name="cosmos_container")
    fake_db = MagicMock()
    fake_db.get_container_client.return_value = fake_container
    fake_client = MagicMock()
    fake_client.get_database_client.return_value = fake_db
    fake_cred = MagicMock(name="managed_identity_cred")

    with (
        patch.object(
            azure_identity, "DefaultAzureCredential", return_value=fake_cred
        ) as m_mi,
        patch.object(azure_cosmos, "CosmosClient", return_value=fake_client) as m_cos,
    ):
        resolved = agent_graph._get_maps_cache_container()

    assert resolved is fake_container
    m_mi.assert_called_once_with()
    m_cos.assert_called_once_with(
        "https://cosmos-cac40.documents.azure.com/",
        credential=fake_cred,
    )


def test_qw1_otel_message_capture_disabled_by_default_and_gated_in_spans(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verifie que les prompts/reponses bruts ne partent pas dans OTel par defaut."""
    for rel_name in ("agent_graph.py", "fabric_agent_consumer.py"):
        src = (REPO_ROOT / rel_name).read_text(encoding="utf-8")
        assert (
            'os.environ.setdefault(\n'
            '            "OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT", "false"'
        ) in src

    recorded_attrs: dict[str, Any] = {}

    @contextmanager
    def _fake_span(_name: str):
        span = MagicMock()
        span.set_attribute.side_effect = lambda k, v: recorded_attrs.__setitem__(k, v)
        yield span

    fake_llm_resp = MagicMock()
    fake_llm_resp.content = json.dumps(
        {"arbitration_summary": "Synthese priorite P2 - Pris en charge automatiquement"}
    )
    fake_llm_resp.usage_metadata = {"input_tokens": 110, "output_tokens": 35}
    fake_llm_resp.response_metadata = {}

    fake_llm = MagicMock()
    fake_llm.azure_endpoint = "https://apim-cac40.azure-api.net/openai"
    fake_llm.ainvoke = AsyncMock(return_value=fake_llm_resp)

    monkeypatch.setattr(agent_graph, "_node_span", _fake_span)
    monkeypatch.setattr(agent_graph, "_MAPS_CACHE_CONTAINER", None)
    monkeypatch.setattr(agent_graph, "auditer_decision_agent", lambda **_kw: None)
    monkeypatch.setattr(
        agent_graph,
        "_DYNAMIC_CLIENT_CACHE",
        {agent_graph.DEPLOYMENT_NAME: [fake_llm]},
    )

    monkeypatch.delenv(
        "OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT", raising=False
    )
    asyncio.run(agent_graph.supervisor_node(_sample_supervisor_state()))
    assert "gen_ai.request.model" in recorded_attrs
    assert "gen_ai.prompt.0.content" not in recorded_attrs
    assert "gen_ai.completion.0.content" not in recorded_attrs

    recorded_attrs.clear()
    monkeypatch.setenv("OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT", "true")
    asyncio.run(agent_graph.supervisor_node(_sample_supervisor_state()))
    assert "gen_ai.prompt.0.content" in recorded_attrs
    assert "gen_ai.completion.0.content" in recorded_attrs


# ============================================================================
# QUICK WIN 2 : Priorite APIM, OIDC & Temperature Adaptative par Modele
# ============================================================================
def test_qw2_apim_primary_failover_order_and_adaptive_temperature(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verifie APIM en passerelle primaire, Foundry en repli et temperature 0.1/1.0."""
    assert agent_graph._default_temperature_for_model("gpt-4o-mini") == pytest.approx(
        0.1
    )
    assert agent_graph._default_temperature_for_model("gpt-4o") == pytest.approx(0.1)
    assert agent_graph._default_temperature_for_model("gpt-5-mini") == pytest.approx(
        1.0
    )
    assert agent_graph._default_temperature_for_model("o3-mini") == pytest.approx(1.0)

    class _FakeAzureChatOpenAI:
        def __init__(self, **kwargs: Any) -> None:
            self.__dict__.update(kwargs)

    monkeypatch.setattr(agent_graph, "AzureChatOpenAI", _FakeAzureChatOpenAI)
    monkeypatch.setenv("USE_DEFAULT_AZURE_CREDENTIAL", "false")
    monkeypatch.setenv("AZURE_APIM_ENDPOINT", "https://apim-cac40.azure-api.net/openai")
    monkeypatch.setenv("AZURE_APIM_SUBSCRIPTION_KEY", "apim-sub-key")
    monkeypatch.setenv(
        "AZURE_OPENAI_ENDPOINT", "https://foundry-direct.openai.azure.com"
    )
    monkeypatch.setenv("AZURE_OPENAI_API_KEY", "direct-api-key")

    clients = agent_graph._init_resilient_llms("gpt-4o-mini")
    assert len(clients) == 2
    assert clients[0].azure_endpoint == "https://apim-cac40.azure-api.net/openai"
    assert clients[0].temperature == 0.1
    assert (
        agent_graph._resolve_endpoint_label(clients[0], 0)
        == "Azure API Management (APIM)"
    )
    assert clients[1].azure_endpoint == "https://foundry-direct.openai.azure.com"
    assert agent_graph._resolve_endpoint_label(clients[1], 1) == "Azure OpenAI Direct"

    reasoning_clients = agent_graph._init_resilient_llms("gpt-5-mini")
    assert reasoning_clients[0].temperature == 1.0


# ============================================================================
# QUICK WIN 3 : Requetes KQL Parametrees & Suppression de .ingest inline
# ============================================================================
def test_qw3_kql_queries_use_typed_parameters_against_injection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verifie l'usage de ClientRequestProperties sans interpolation SQL/KQL brute."""
    monkeypatch.setattr(kql_mod, "_kql_circuit_open_until", 0.0)
    mock_kusto = MagicMock()
    mock_resp = MagicMock()
    mock_resp.primary_results = [MagicMock()]
    mock_kusto.execute.return_value = mock_resp
    monkeypatch.setattr(kql_mod, "client", mock_kusto)
    monkeypatch.setattr(
        kql_mod, "dataframe_from_result_table", lambda _tbl: pd.DataFrame()
    )

    recorded_params: list[tuple[str, Any]] = []
    orig_set_param = kql_mod.ClientRequestProperties.set_parameter

    def _spy_set_param(self_crp: Any, name: str, value: Any) -> Any:
        recorded_params.append((name, value))
        return orig_set_param(self_crp, name, value)

    monkeypatch.setattr(
        kql_mod.ClientRequestProperties, "set_parameter", _spy_set_param
    )

    injected_driver = "DRV-99'); .drop table AgentDecisionsAudit; //"
    injected_wh = "WH-LIL'); .show tables; //"
    eta_dt = datetime(2026, 12, 22, 16, 30, tzinfo=UTC)

    asyncio.run(kql_mod.query_driver_rse_fabric(injected_driver, 35))
    asyncio.run(kql_mod.query_dock_availability_fabric(injected_wh, eta_dt))

    assert mock_kusto.execute.call_count == 2
    _, rse_query, rse_props = mock_kusto.execute.call_args_list[0].args
    _, dock_query, dock_props = mock_kusto.execute.call_args_list[1].args

    assert "declare query_parameters(p_driver:string, p_delay:long)" in rse_query
    assert ".drop" not in rse_query
    assert "DRV-99" not in rse_query
    assert isinstance(rse_props, kql_mod.ClientRequestProperties)

    assert "declare query_parameters(p_wh:string, p_eta:datetime)" in dock_query
    assert ".show" not in dock_query
    assert "WH-LIL" not in dock_query
    assert isinstance(dock_props, kql_mod.ClientRequestProperties)

    assert ("p_driver", injected_driver) in recorded_params
    assert ("p_delay", 35) in recorded_params
    assert ("p_wh", injected_wh) in recorded_params
    assert ("p_eta", eta_dt) in recorded_params


def test_qw3_kql_audit_uses_managed_sdk_without_inline_ingest(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verifie le repli Streaming -> Queued sans appel execute_mgmt(.ingest inline)."""
    kql_src = (REPO_ROOT / "fabric_kql_service.py").read_text(encoding="utf-8")
    assert ".ingest inline" not in kql_src
    assert "execute_mgmt" not in kql_src

    monkeypatch.setattr(kql_mod, "_kql_circuit_open_until", 0.0)
    mock_stream = MagicMock()
    mock_stream.ingest_from_dataframe.side_effect = ValueError("stream schema error")
    mock_queued = MagicMock()
    mock_admin_client = MagicMock()

    monkeypatch.setattr(kql_mod, "streaming_ingest_client", mock_stream)
    monkeypatch.setattr(kql_mod, "queued_ingest_client", mock_queued)
    monkeypatch.setattr(kql_mod, "client", mock_admin_client)

    kql_mod.auditer_decision_agent(
        truck_id="TRUCK-07",
        driver_name="DRV-907",
        delay_minutes=45,
        incident_reason="Panne",
        prompt_tokens=120,
        completion_tokens=40,
        decision_agent="ESCALATE_TO_HUMAN",
        justification="Validation responsable requise",
    )

    mock_stream.ingest_from_dataframe.assert_called_once()
    mock_queued.ingest_from_dataframe.assert_called_once()
    mock_admin_client.execute_mgmt.assert_not_called()


# ============================================================================
# QUICK WIN 4 : /health Passif, /api/admin/kql/ensure, CSP & Mode PRODUCTION
# ============================================================================
def test_qw4_passive_health_and_admin_protected_kql_bootstrap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verifie que /health reste passif et que /api/admin/kql/ensure exige Admin.All."""
    monkeypatch.setenv("ENTRA_CLIENT_ID", "cid-prod-test")
    monkeypatch.setenv("ENTRA_TENANT_ID", "tid-prod-test")
    monkeypatch.setenv(
        "FABRIC_KQL_QUERY_URI", "https://kql-cac40.kusto.fabric.microsoft.com"
    )
    main_mod.app.dependency_overrides.clear()

    ensure_spy = AsyncMock(return_value="Tables et fonctions KQL activés")
    monkeypatch.setattr(main_mod, "_ensure_kql_fleettelemetry_table", ensure_spy)

    client = TestClient(main_mod.app)
    health_resp = client.get("/health?ensure_kql=1")
    assert health_resp.status_code == 200
    health_json = health_resp.json()
    assert health_json["status"] == "ok"
    assert health_json["kql_configured"] is True
    assert "kql_ready" not in health_json
    ensure_spy.assert_not_awaited()

    anon_post = client.post("/api/admin/kql/ensure")
    assert anon_post.status_code == 401
    ensure_spy.assert_not_awaited()

    operator_claims = {
        "tid": "tid-prod-test",
        "oid": "op-oid-1",
        "roles": ["Operations.Manager"],
    }
    with (
        patch.object(routes_mod, "verify_azure_token", return_value=operator_claims),
        patch.object(routes_mod, "get_all_rbac_assignments", return_value=[]),
    ):
        forbidden_resp = client.post(
            "/api/admin/kql/ensure",
            headers={"Authorization": "Bearer operator-tok"},
        )
    assert forbidden_resp.status_code == 403
    ensure_spy.assert_not_awaited()

    admin_claims = {
        "tid": "tid-prod-test",
        "oid": "adm-oid-1",
        "roles": ["Admin.All"],
    }
    with patch.object(routes_mod, "verify_azure_token", return_value=admin_claims):
        admin_resp = client.post(
            "/api/admin/kql/ensure",
            headers={"Authorization": "Bearer admin-tok"},
        )
    assert admin_resp.status_code == 200
    assert admin_resp.json()["kql_ready"] is True
    ensure_spy.assert_awaited_once()


def test_qw4_csp_strips_plaintext_schemes_and_supports_self_hosted_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verifie le retrait de http:/ws: en production et l'option sans CDN externe."""
    monkeypatch.setenv("ENVIRONMENT", "production")
    monkeypatch.setenv("CSP_STRICT_SELF_HOSTED", "false")
    csp_prod = main_mod._build_csp_policy()
    assert "img-src 'self' data: blob: https:;" in csp_prod
    assert " http:" not in csp_prod
    assert " ws: " not in csp_prod
    assert "connect-src 'self' wss: " in csp_prod
    assert "upgrade-insecure-requests;" in csp_prod

    monkeypatch.setenv("CSP_STRICT_SELF_HOSTED", "true")
    csp_strict = main_mod._build_csp_policy()
    assert "script-src 'self';" in csp_strict
    assert "cdn.tailwindcss.com" not in csp_strict
    assert "unpkg.com" not in csp_strict
    assert "jsdelivr.net" not in csp_strict


def test_qw4_consumer_blocks_sim_target_outcome_in_production_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verifie que SimTargetOutcome ne peut alterer ni le filtre ni le cout en PROD."""
    monkeypatch.setattr(consumer_mod, "_TRUCK_LAST_AI_TS", {})
    monkeypatch.setitem(consumer_mod._PAUSE_STATE, "last_check", time.time() + 120.0)
    monkeypatch.setitem(consumer_mod._PAUSE_STATE, "ai_enabled", True)
    monkeypatch.setitem(consumer_mod._PAUSE_STATE, "hitl_threshold_eur", 300.0)
    monkeypatch.setitem(consumer_mod._PAUSE_STATE, "deleted_ids", set())

    fret_profile = {
        **consumer_mod.DEFAULT_DOMAIN_CONFIGS["FRET"],
        "depots": [],
        "hitl_threshold_eur": 300.0,
    }
    spoofed_nominal = {
        "TruckId": "TRUCK-12",
        "Priority": 1,
        "DelayMinutes": 5,
        "IncidentReason": "RAS",
        "SimTargetOutcome": "hitl",
    }

    monkeypatch.setitem(consumer_mod._PAUSE_STATE, "operation_mode", "PRODUCTION")
    assert consumer_mod._is_production_operation_mode() is True
    trig_prod, _, _ = consumer_mod.should_trigger_llm(
        spoofed_nominal, domain_profile=fret_profile
    )
    assert trig_prod is False

    monkeypatch.setitem(consumer_mod._PAUSE_STATE, "operation_mode", "DEMO")
    trig_demo, _, _ = consumer_mod.should_trigger_llm(
        spoofed_nominal, domain_profile=fret_profile
    )
    assert trig_demo is True

    monkeypatch.setitem(consumer_mod._PAUSE_STATE, "operation_mode", "PRODUCTION")
    monkeypatch.setitem(consumer_mod._DOMAIN_STATE, "last_check", time.time() + 120.0)
    monkeypatch.setitem(consumer_mod._DOMAIN_STATE, "profile", fret_profile)

    upserted_docs: list[dict[str, Any]] = []
    fake_cosmos = MagicMock()
    fake_cosmos.read_item.side_effect = KeyError("not_found")
    fake_cosmos.upsert_item.side_effect = lambda doc: upserted_docs.append(dict(doc))
    monkeypatch.setattr(consumer_mod, "container_client", fake_cosmos)

    fake_ai_result = {
        "requires_human": True,
        "cost": 1175.0,
        "decision": "Synthese priorite P3 - Decision d'un responsable requise",
        "projected_eta": "2026-12-22T18:00:00+00:00",
        "eta_breakdown": "90 km : 70m + 45m = 18:00",
        "route_points": [[48.85, 2.35], [49.50, 2.70], [50.62, 3.05]],
        "effective_delay": 45,
        "prompt_tokens": 130,
        "completion_tokens": 45,
        "model_name": "gpt-4o-mini",
    }
    monkeypatch.setattr(
        consumer_mod,
        "evaluate_and_arbitrate_async",
        AsyncMock(return_value=fake_ai_result),
    )

    spoofed_crisis_frame = {
        "TruckId": "TRUCK-25",
        "Priority": 3,
        "DelayMinutes": 45,
        "IncidentReason": "Panne groupe frigo",
        "WarehouseId": "WH-LIL",
        "SimTargetOutcome": "auto",
    }
    part_ctx = MagicMock()
    part_ctx.update_checkpoint = AsyncMock()
    raw_event = MagicMock()
    raw_event.body_as_str.return_value = json.dumps(spoofed_crisis_frame)

    asyncio.run(consumer_mod.on_event(part_ctx, raw_event))

    vehicle_docs = [d for d in upserted_docs if d.get("id") == "TRUCK-25"]
    assert len(vehicle_docs) == 1
    assert vehicle_docs[0]["cost_eur"] == 1175.0
    assert vehicle_docs[0]["requires_human"] is True
    assert vehicle_docs[0]["status"] == "PENDING_HITL"
    part_ctx.update_checkpoint.assert_awaited_once()


# ============================================================================
# QUICK WIN 5 : Historique FinOps Complet (AUTO + HITL) & Alignement Modele
# ============================================================================
def test_qw5_token_usage_history_aggregates_auto_and_hitl_without_duplicates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verifie l'agregation HISTORY_USAGE (AUTO + HITL) et la deduplication HITL."""
    sample_cosmos_items: list[dict[str, Any]] = [
        {
            "id": "HIST-USAGE-auto01",
            "type": "HISTORY_USAGE",
            "truck_id": "TRUCK-04",
            "model_name": "gpt-4o-mini",
            "prompt_tokens": 180,
            "completion_tokens": 45,
            "total_tokens": 225,
            "requires_hitl": False,
            "iso_time": "2026-12-22T14:10:05+00:00",
        },
        {
            "id": "HIST-USAGE-hitl09",
            "type": "HISTORY_USAGE",
            "truck_id": "TRUCK-09",
            "model_name": "gpt-4o-mini",
            "prompt_tokens": 210,
            "completion_tokens": 60,
            "total_tokens": 270,
            "requires_hitl": True,
            "iso_time": "2026-12-22T14:15:12+00:00",
        },
        {
            "id": "hitl_EVT-TRUCK-09-dup",
            "type": "hitl_arbitration",
            "status": "RESOLVED",
            "truck_id": "TRUCK-09",
            "resolved_at": "2026-12-22T14:15:48+00:00",
            "payload": {
                "model_name": "gpt-4o-mini",
                "prompt_tokens": 210,
                "completion_tokens": 60,
            },
        },
        {
            "id": "hitl_EVT-TRUCK-03-legacy",
            "type": "hitl_arbitration",
            "status": "RESOLVED",
            "truck_id": "TRUCK-03",
            "resolved_at": "2026-12-21T09:30:00+00:00",
            "payload": {
                "model_name": "gpt-4o-mini",
                "prompt_tokens": 195,
                "completion_tokens": 55,
            },
        },
    ]
    fake_container = MagicMock()
    fake_container.query_items.return_value = sample_cosmos_items
    monkeypatch.setattr(state_store, "get_container", lambda: fake_container)

    history = state_store.get_token_usage_history()

    assert len(history) == 3
    assert [row["truck_id"] for row in history] == [
        "TRUCK-09",
        "TRUCK-04",
        "TRUCK-03",
    ]
    auto_entry = next(r for r in history if r["truck_id"] == "TRUCK-04")
    assert auto_entry["requires_hitl"] is False
    assert auto_entry["total_tokens"] == 225


def test_qw5_unified_default_model_and_dynamic_cadence_banners() -> None:
    """Verifie le modele par defaut unifie et l'absence des anciens tags statiques."""
    usage_payload = main_mod.UsageLogPayload(truck_id="TRUCK-01")
    assert usage_payload.model_name == main_mod.DEFAULT_LLM_DEPLOYMENT

    main_src = (REPO_ROOT / "main.py").read_text(encoding="utf-8")
    store_src = (REPO_ROOT / "state_store.py").read_text(encoding="utf-8")
    sim_src = (REPO_ROOT / "fabric_realtime_simulator.py").read_text(encoding="utf-8")
    consumer_src = (REPO_ROOT / "fabric_agent_consumer.py").read_text(encoding="utf-8")

    assert 'model_name: str | None = "gpt-5-mini"' not in main_src
    assert 'or "gpt-5-mini"' not in store_src
    assert "[HITL 7m]" not in sim_src
    assert "[AUTO 60s]" not in sim_src
    assert "Cadenceur 60s AUTO / 7m HITL" not in consumer_src
