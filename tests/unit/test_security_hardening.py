"""Tests unitaires de durcissement sécurité (Chantiers 1 à 4 — Homologation Client Final)."""

from __future__ import annotations

import asyncio
import re
import sys
import time
import types
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from pydantic import ValidationError

REPO_ROOT = next(
    (p for p in Path(__file__).resolve().parents if (p / "main.py").is_file()),
    Path(__file__).resolve().parents[1],
)
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


def _install_offline_stubs_if_needed() -> None:
    """Fournit des doublures légères hors-ligne si les modules métier/SDK ne sont pas chargés."""
    stub_modules: dict[str, dict[str, Any]] = {
        "state_store": {
            "init_state_store": lambda: None,
            "delete_rbac_assignment": lambda identifier: True,
            "get_all_rbac_assignments": list,
            "get_last_100_resolutions": list,
            "get_pending_hitl_dossiers": list,
            "get_token_usage_history": list,
            "resolve_hitl_dossier": lambda *a, **k: True,
            "save_hitl_dossier": lambda *a, **k: None,
            "save_rbac_assignment": lambda *a, **k: None,
        },
        "agent_graph": {
            "DEPLOYMENT_NAME": "gpt-5-mini",
            "normalize_model_name": lambda m: str(m or "gpt-5-mini"),
            "validate_llm_deployment": lambda *a, **k: (True, "ok", 12),
        },
        "domain_fleets": {
            "generate_initial_30_vehicles": lambda *a, **k: [],
        },
        "fabric_kql_service": {
            "auditer_decision_agent": lambda *a, **k: {},
        },
        "fabric_realtime_simulator": {
            "build_domain_fleet": lambda *a, **k: [],
        },
        "services": {},
        "services.amqp_listener": {
            "run_multi_agent_arbitration": lambda *a, **k: {},
        },
    }
    for mod_name, attrs in stub_modules.items():
        if mod_name not in sys.modules:
            try:
                __import__(mod_name)
            except ImportError:
                mod = types.ModuleType(mod_name)
                for k, v in attrs.items():
                    setattr(mod, k, v)
                sys.modules[mod_name] = mod


_install_offline_stubs_if_needed()

from fastapi import HTTPException
from fastapi.security import HTTPAuthorizationCredentials
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

import api.routes as routes_mod
import core.finops_watchdog_job as watchdog_job_mod
import core.security as security_mod
import main as main_mod


# ============================================================================
# CHANTIER 1 : Authentification OIDC, Cache JWKS & RBAC Fail-Closed
# ============================================================================
def test_jwks_client_singleton_cached() -> None:
    """Vérifie que PyJWKClient est mis en cache par tenant_id (protection anti-DoS HTTPS)."""
    security_mod._get_cached_jwks_client.cache_clear()
    with patch.object(security_mod, "PyJWKClient") as mock_jwks_cls:
        mock_jwks_cls.side_effect = lambda url, **kwargs: MagicMock(
            url=url, kwargs=kwargs
        )
        c1 = security_mod._get_cached_jwks_client("tenant-alpha")
        c2 = security_mod._get_cached_jwks_client("tenant-alpha")
        c3 = security_mod._get_cached_jwks_client("tenant-beta")

        assert c1 is c2
        assert c1 is not c3
        assert mock_jwks_cls.call_count == 2


def test_verify_azure_token_rejects_missing_or_cross_tenant_and_ignores_mutable_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Refuse l'absence de jeton, rejette un tid étranger et ignore le claim modifiable 'name'."""
    tid = "11111111-2222-3333-4444-555555555555"
    cid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
    monkeypatch.setenv("ENTRA_TENANT_ID", tid)
    monkeypatch.setenv("ENTRA_CLIENT_ID", cid)

    with pytest.raises(HTTPException) as exc_missing:
        security_mod.verify_azure_token(None)
    assert exc_missing.value.status_code == 401

    fake_key = MagicMock()
    fake_key.key = "public-key-stub"
    fake_jwks = MagicMock()
    fake_jwks.get_signing_key_from_jwt.return_value = fake_key

    with (
        patch.object(security_mod, "_get_cached_jwks_client", return_value=fake_jwks),
        patch.object(
            security_mod.jwt,
            "decode",
            return_value={
                "tid": "99999999-9999-9999-9999-999999999999",
                "oid": "user-oid-1",
                "aud": cid,
                "iss": f"https://login.microsoftonline.com/{tid}/v2.0",
                "exp": int(time.time()) + 600,
            },
        ),
        pytest.raises(HTTPException) as exc_tid,
    ):
        security_mod.verify_azure_token(
            HTTPAuthorizationCredentials(
                scheme="Bearer", credentials="cross-tenant-jwt"
            )
        )
    assert exc_tid.value.status_code == 401

    with (
        patch.object(security_mod, "_get_cached_jwks_client", return_value=fake_jwks),
        patch.object(
            security_mod.jwt,
            "decode",
            return_value={
                "tid": tid,
                "name": "admin@corp.com",
                "sub": "immutable-subject-id",
                "aud": cid,
                "iss": f"https://login.microsoftonline.com/{tid}/v2.0",
                "exp": int(time.time()) + 600,
            },
        ),
    ):
        claims = security_mod.verify_azure_token(
            HTTPAuthorizationCredentials(scheme="Bearer", credentials="valid-jwt")
        )
    assert claims["verified_identifier"] == "immutable-subject-id"
    assert "Admin.All" not in (claims.get("roles") or [])


def test_rbac_fail_closed_no_first_user_promotion_and_admin_oid_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Garantit qu'un premier connecté non-admin ne reçoit jamais Admin.All par défaut."""
    monkeypatch.setenv("ENTRA_TENANT_ID", "tenant-prod")
    monkeypatch.delenv("ALLOW_INITIAL_ADMIN_BOOTSTRAP", raising=False)
    monkeypatch.setenv("ADMIN_USER_OBJECT_ID", "oid-installer-legit")

    save_spy = MagicMock()
    with (
        patch.object(routes_mod, "get_all_rbac_assignments", return_value=[]),
        patch.object(routes_mod, "save_rbac_assignment", save_spy),
    ):
        intruder_roles = routes_mod._extract_effective_user_roles(
            {
                "tid": "tenant-prod",
                "oid": "oid-random-employee",
                "preferred_username": "employee@client.fr",
                "name": "oid-installer-legit",
                "roles": [],
            }
        )
        assert intruder_roles == []
        save_spy.assert_not_called()

        installer_roles = routes_mod._extract_effective_user_roles(
            {
                "tid": "tenant-prod",
                "oid": "oid-installer-legit",
                "preferred_username": "installer@client.fr",
                "roles": [],
            }
        )
        assert "Admin.All" in installer_roles


def test_rbac_assignment_request_strict_whitelist() -> None:
    """Valide le typage Literal strict sur RbacAssignmentRequest."""
    valid = routes_mod.RbacAssignmentRequest(
        identifier="ops@client.fr",
        entity_type="USER",
        role="Operations.Manager",
    )
    assert valid.role == "Operations.Manager"

    with pytest.raises(ValidationError):
        routes_mod.RbacAssignmentRequest(
            identifier="ops@client.fr",
            entity_type="USER",
            role="SuperRootEscalation",  # type: ignore[arg-type]
        )

    with pytest.raises(ValidationError):
        routes_mod.RbacAssignmentRequest(
            identifier="ops@client.fr",
            entity_type="SERVICE_PRINCIPAL",  # type: ignore[arg-type]
            role="Admin.All",
        )


# ============================================================================
# CHANTIER 2 : Fermeture des Endpoints Publics, WebSockets & Intégrité EU AI Act
# ============================================================================
def test_protected_endpoints_reject_anonymous_and_roleless_users(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Vérifie le rejet 401 (anonyme) et 403 (authentifié sans rôle) des routes critiques."""
    monkeypatch.setenv("ENTRA_CLIENT_ID", "cid-prod-test")
    monkeypatch.setenv("ENTRA_TENANT_ID", "tid-prod-test")
    monkeypatch.delenv("ADMIN_USER_OBJECT_ID", raising=False)
    monkeypatch.delenv("ADMIN_USER_UPN", raising=False)
    main_mod.app.dependency_overrides.clear()

    client = TestClient(main_mod.app)
    sample_ingest = {"truck_id": "TRUCK-01", "latitude": 48.8, "longitude": 2.3}
    protected_targets: list[tuple[str, str, dict[str, Any] | None]] = [
        ("GET", "/api/fleet", None),
        ("POST", "/api/finops/heartbeat", None),
        ("GET", "/api/system/fabric/status", None),
        ("POST", "/api/telemetry/ingest", sample_ingest),
        ("POST", "/api/usage/log", {"truck_id": "TRUCK-01"}),
        ("POST", "/api/ai-toggle", {"enabled": True}),
    ]

    for method, path, body in protected_targets:
        resp = client.request(method, path, json=body)
        assert resp.status_code == 401, f"{method} {path} sans jeton doit renvoyer 401"

    guest_claims = {
        "tid": "tid-prod-test",
        "oid": "guest-oid-000",
        "preferred_username": "stagiaire@client.fr",
        "roles": [],
    }
    with (
        patch.object(routes_mod, "verify_azure_token", return_value=guest_claims),
        patch.object(routes_mod, "get_all_rbac_assignments", return_value=[]),
    ):
        hdrs = {"Authorization": "Bearer valid-guest-token"}
        for method, path, body in protected_targets:
            resp = client.request(method, path, headers=hdrs, json=body)
            assert resp.status_code == 403, (
                f"{method} {path} sans rôle doit renvoyer 403"
            )


def test_domain_settings_redacts_sensitive_fields_for_anonymous_caller(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Vérifie que GET /api/settings/domain masque les prompts IA, SLA et dépôts hors connexion."""
    monkeypatch.setenv("ENTRA_CLIENT_ID", "cid-prod-test")
    monkeypatch.setenv("ENTRA_TENANT_ID", "tid-prod-test")
    main_mod.app.dependency_overrides.clear()

    full_mock_profile = {
        "domain_key": "FRET",
        "brand_name": "Client Logistique SA",
        "vehicle_prefix": "TRUCK",
        "llm_system_prompt": "SECRET PROMPT INTERNE CLIENT",
        "supervisor_prompt": "SUPERVISOR SECRET",
        "sla_matrix": {"P3": 1500},
        "depots": [{"id": "WH-SECRET", "lat": 48.85, "lng": 2.35}],
        "finops_rules": {"max_budget_eur": 500},
    }
    client = TestClient(main_mod.app)

    with (
        patch.object(
            routes_mod, "_read_domain_profile_sync", return_value=full_mock_profile
        ),
        patch.object(
            routes_mod, "_ensure_active_domain_has_fleet_sync", return_value=0
        ),
    ):
        anon_resp = client.get("/api/settings/domain")
        assert anon_resp.status_code == 200
        anon_json = anon_resp.json()
        assert anon_json["brand_name"] == "Client Logistique SA"
        redacted_keys = (
            "llm_system_prompt",
            "supervisor_prompt",
            "sla_matrix",
            "depots",
            "finops_rules",
        )
        for sensitive_key in redacted_keys:
            assert sensitive_key not in anon_json

        operator_claims = {
            "tid": "tid-prod-test",
            "oid": "op-oid-1",
            "roles": ["Operations.Manager"],
        }
        with patch.object(
            routes_mod, "verify_azure_token", return_value=operator_claims
        ):
            auth_resp = client.get(
                "/api/settings/domain",
                headers={"Authorization": "Bearer valid-operator-token"},
            )
            assert auth_resp.status_code == 200
            auth_json = auth_resp.json()
            assert auth_json["llm_system_prompt"] == "SECRET PROMPT INTERNE CLIENT"
            assert "sla_matrix" in auth_json


def test_websocket_rejects_unauthenticated_and_roleless_connections(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Vérifie la fermeture 1008 sur /api/ws sans jeton ou sans rôle, et l'ouverture avec rôle."""
    ann = routes_mod._track_operator_activity.__annotations__.get("conn")
    assert ann == "HTTPConnection", f"Attendu HTTPConnection, reçu {ann}"
    monkeypatch.setenv("ENTRA_CLIENT_ID", "cid-prod-test")
    monkeypatch.setenv("ENTRA_TENANT_ID", "tid-prod-test")
    client = TestClient(main_mod.app)

    with (
        pytest.raises(WebSocketDisconnect) as ws_anon,
        client.websocket_connect("/api/ws"),
    ):
        pass
    assert ws_anon.value.code == 1008

    with (
        patch.object(
            routes_mod,
            "verify_azure_token",
            return_value={"tid": "tid-prod-test", "oid": "guest-1", "roles": []},
        ),
        patch.object(routes_mod, "get_all_rbac_assignments", return_value=[]),
        pytest.raises(WebSocketDisconnect) as ws_guest,
        client.websocket_connect(
            "/api/ws", headers={"Authorization": "Bearer guest-tok"}
        ),
    ):
        pass
    assert ws_guest.value.code == 1008

    with (
        patch.object(
            routes_mod,
            "verify_azure_token",
            return_value={
                "tid": "tid-prod-test",
                "oid": "op-1",
                "roles": ["Operations.Manager"],
            },
        ),
        client.websocket_connect(
            "/api/ws", headers={"Authorization": "Bearer op-tok"}
        ) as ws,
    ):
        assert ws is not None


def test_eu_ai_act_usage_log_blocked_by_default_and_no_fake_tokens(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Vérifie le blocage client de /api/usage/log par défaut et l'absence des compteurs 320/95."""
    monkeypatch.setenv("ENTRA_CLIENT_ID", "cid-prod-test")
    monkeypatch.setenv("ENTRA_TENANT_ID", "tid-prod-test")
    monkeypatch.delenv("ALLOW_CLIENT_USAGE_LOG", raising=False)

    client = TestClient(main_mod.app)
    admin_claims = {"tid": "tid-prod-test", "oid": "adm-1", "roles": ["Admin.All"]}
    with patch.object(routes_mod, "verify_azure_token", return_value=admin_claims):
        resp = client.post(
            "/api/usage/log",
            headers={"Authorization": "Bearer admin-tok"},
            json={"truck_id": "TRUCK-01", "prompt_tokens": 999},
        )
        assert resp.status_code == 403

    for rel_file in ("main.py", "api/routes.py", "js/main.js"):
        content = (REPO_ROOT / rel_file).read_text(encoding="utf-8")
        assert 'prompt_tokens") or 320' not in content
        assert "? Number(item.prompt_tokens) : 320" not in content


# ============================================================================
# CHANTIER 3 : Éradication XSS & Conformité CSP Stricte (sans 'unsafe-inline')
# ============================================================================
def test_csp_header_forbids_unsafe_inline_scripts_and_sets_owasp_headers() -> None:
    """Vérifie script-src sans 'unsafe-inline' et les en-têtes HSTS / Frame-Options."""
    client = TestClient(main_mod.app)
    resp = client.get("/health", headers={"X-Forwarded-Proto": "https"})
    assert resp.status_code == 200

    csp = resp.headers.get("Content-Security-Policy", "")
    script_src_directive = next(
        (
            part.strip()
            for part in csp.split(";")
            if part.strip().startswith("script-src")
        ),
        "",
    )
    assert script_src_directive != ""
    assert "'unsafe-inline'" not in script_src_directive
    assert resp.headers.get("X-Content-Type-Options") == "nosniff"
    assert resp.headers.get("X-Frame-Options") == "DENY"
    assert "max-age=31536000" in resp.headers.get("Strict-Transport-Security", "")


def test_zero_inline_scripts_or_event_handlers_in_frontend() -> None:
    """Vérifie zéro <script> inline et zéro attribut on*= dans index.html et js/*.js."""
    index_html = (REPO_ROOT / "index.html").read_text(encoding="utf-8")
    inline_scripts = re.findall(
        r"<script(?![^>]*\bsrc=)[^>]*>",
        index_html,
        flags=re.IGNORECASE,
    )
    assert inline_scripts == []
    assert re.findall(r'\bon[a-z]+\s*=\s*["\']', index_html, flags=re.IGNORECASE) == []
    assert "./js/portal-inline.js" in index_html

    portal_js = (REPO_ROOT / "js" / "portal-inline.js").read_text(encoding="utf-8")
    assert "_escHtmlInline(helpSearchInput.value)" in portal_js
    assert "_escHtmlInline(topAxisObj.axis)" in portal_js

    for js_path in sorted((REPO_ROOT / "js").glob("*.js")):
        js_txt = js_path.read_text(encoding="utf-8")
        assert re.findall(r'\bon[a-z]+\s*=\s*["\']', js_txt, flags=re.IGNORECASE) == []


# ============================================================================
# CHANTIER 4 : Souveraineté IaC, Moindre Privilège RBAC & Watchdog FinOps
# ============================================================================
def test_iac_sovereign_defaults_and_least_privilege_rbac() -> None:
    """Vérifie le mode souverain par défaut, le moindre privilège ARM et le Job Cron FinOps."""
    ps1 = (REPO_ROOT / "deploy" / "deploy_full_stack.ps1").read_text(encoding="utf-8")
    bicep = (REPO_ROOT / "deploy" / "main.bicep").read_text(encoding="utf-8")
    portal = (REPO_ROOT / "deploy" / "install-portal.html").read_text(encoding="utf-8")

    assert "[switch]$EnablePublicRelaySync" in ps1
    expected_gate = (
        "if ($EnablePublicRelaySync -and -not "
        "[string]::IsNullOrWhiteSpace($LiveSyncChannel))"
    )
    assert expected_gate in ps1
    assert "--admin-enabled false" in ps1
    assert 'role "AcrPull"' in ps1
    assert "job-tourcontrole-finops" in ps1
    assert "core.finops_watchdog_job" in ps1

    assert "var allowInitialBootstrap = 'false'" in bicep
    assert 'id="chk-live-sync" type="checkbox" checked' not in portal


def test_finops_watchdog_multi_replica_shared_epoch_and_client_shared_guard() -> None:
    """Vérifie la coordination multi-réplicas, la protection CLIENT_SHARED et la suspension auto."""
    now = time.time()
    routes_mod._last_operator_activity_epoch = now - 3600
    snap = routes_mod.get_finops_watchdog_snapshot(shared_epoch=now - 30)
    assert snap["idle_seconds"] < 120
    assert snap["remaining_seconds"] > 0

    suspend_spy = AsyncMock(return_value={"status": "paused"})

    async def _exercise_job() -> None:
        # Cas 1 : Réplica B actif dans Cosmos DB -> aucune suspension
        with (
            patch.object(
                watchdog_job_mod,
                "_read_system_heartbeat_sync",
                return_value={
                    "fabric_transfer_stopped": False,
                    "fabric_capacity_mode": "DEDICATED_TEST",
                    "last_operator_activity_epoch": time.time() - 20,
                },
            ),
            patch.object(
                watchdog_job_mod, "_execute_fabric_finops_state_change", suspend_spy
            ),
        ):
            rc1 = await watchdog_job_mod.run_finops_check_once()
            assert rc1 == 0
            suspend_spy.assert_not_called()

        # Cas 2 : Inactif depuis 2h mais mode CLIENT_SHARED -> protection totale, zéro suspension
        with (
            patch.object(
                watchdog_job_mod,
                "_read_system_heartbeat_sync",
                return_value={
                    "fabric_transfer_stopped": False,
                    "fabric_capacity_mode": "CLIENT_SHARED",
                    "last_operator_activity_epoch": time.time() - 7200,
                },
            ),
            patch.object(
                watchdog_job_mod, "_execute_fabric_finops_state_change", suspend_spy
            ),
        ):
            rc2 = await watchdog_job_mod.run_finops_check_once()
            assert rc2 == 0
            suspend_spy.assert_not_called()

        # Cas 3 : Capacité dédiée test inactive depuis 2h + double vérif OK -> suspension déclenchée
        with (
            patch.object(
                watchdog_job_mod,
                "_read_system_heartbeat_sync",
                return_value={
                    "fabric_transfer_stopped": False,
                    "fabric_capacity_mode": "DEDICATED_TEST",
                    "last_operator_activity_epoch": time.time() - 7200,
                },
            ),
            patch.object(
                watchdog_job_mod,
                "_verify_fabric_safe_to_suspend",
                AsyncMock(return_value={"safe_to_suspend": True}),
            ),
            patch.object(
                watchdog_job_mod,
                "_get_fabric_capacity_live_state_arm",
                AsyncMock(return_value="Active"),
            ),
            patch.object(
                watchdog_job_mod, "_execute_fabric_finops_state_change", suspend_spy
            ),
        ):
            rc3 = await watchdog_job_mod.run_finops_check_once()
            assert rc3 == 0
            suspend_spy.assert_awaited_once()

    asyncio.run(_exercise_job())
