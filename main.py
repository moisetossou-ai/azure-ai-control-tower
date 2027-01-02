from __future__ import annotations

import asyncio
import logging
import math
import os
import platform
import re
import ssl
import stat
import subprocess
import sys
import tempfile
import urllib.request
import uuid
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from azure.cosmos import CosmosClient, PartitionKey, exceptions
from azure.identity import DefaultAzureCredential
from dotenv import load_dotenv
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, HTMLResponse, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, field_validator, model_validator

sys.path.insert(0, os.path.abspath(os.path.dirname(__file__)))

import httpx

from api.routes import (
    _emit_bootstrap_telemetry_burst,
    _ensure_kql_fleettelemetry_table,
    _require_admin_user,
    _require_approver_user,
    _require_operator_user,
    _sanitize_cosmos_doc,
    _upsert_system_heartbeat_sync,
    router,
)


def _resolve_finops_workers_lifecycle_registrar():
    """Charge register_finops_workers_lifecycle depuis core/ ou la racine, sans crasher l'API si absent."""
    import importlib

    for mod_name in ("core.finops_workers_lifecycle", "finops_workers_lifecycle"):
        try:
            mod = importlib.import_module(mod_name)
            fn = getattr(mod, "register_finops_workers_lifecycle", None)
            if callable(fn):
                return fn
        except ModuleNotFoundError as exc:
            if exc.name not in {mod_name, "core"}:
                logging.getLogger("ControlTower-API").warning(
                    "⚠️ Dépendance manquante dans %s : %s", mod_name, exc
                )
        except Exception as exc:  # noqa: BLE001
            logging.getLogger("ControlTower-API").warning(
                "⚠️ Chargement de %s ignoré : %s", mod_name, exc
            )
    return None


register_finops_workers_lifecycle = _resolve_finops_workers_lifecycle_registrar()
from state_store import init_state_store

load_dotenv(override=False)
logger = logging.getLogger("ControlTower-API")

ENTRA_CLIENT_ID = os.getenv("ENTRA_CLIENT_ID")
ENTRA_TENANT_ID = os.getenv("ENTRA_TENANT_ID")
DEFAULT_LLM_DEPLOYMENT = (
    os.getenv("AZURE_OPENAI_DEPLOYMENT_NAME")
    or os.getenv("AZURE_OPENAI_DEPLOYMENT")
    or "gpt-4o-mini"
)

COSMOS_ENDPOINT = os.getenv("COSMOS_ENDPOINT")
COSMOS_KEY = os.getenv("COSMOS_KEY")
DB_NAME = os.getenv("COSMOS_DATABASE", "TourDeControleDB")
CONTAINER_NAME = os.getenv("COSMOS_CONTAINER", "production_state")

cosmos_client = None
container = None


def _init_cosmos_container() -> None:
    """Initialise ou connecte le conteneur Cosmos DB (clé maître ou Entra ID RBAC DefaultAzureCredential)."""
    global cosmos_client, container
    if not COSMOS_ENDPOINT:
        return

    credential: Any = COSMOS_KEY if COSMOS_KEY else DefaultAzureCredential()
    try:
        cosmos_client = CosmosClient(COSMOS_ENDPOINT, credential=credential)
        if COSMOS_KEY:
            db = cosmos_client.create_database_if_not_exists(id=DB_NAME)
            container = db.create_container_if_not_exists(
                id=CONTAINER_NAME,
                partition_key=PartitionKey(path="/id"),
                default_ttl=-1,
            )
            container_props = db.read_container(CONTAINER_NAME)
            if container_props.get("defaultTtl") != -1:
                container_props["defaultTtl"] = -1
                db.replace_container(CONTAINER_NAME, container_props)
                logger.info(
                    "⚙️ [FULL AUTO] TTL activé automatiquement sur Cosmos DB (defaultTtl = -1)."
                )
        else:
            db = cosmos_client.get_database_client(DB_NAME)
            container = db.get_container_client(CONTAINER_NAME)
        logger.info(f"✅ Connecté à Cosmos DB : {DB_NAME}/{CONTAINER_NAME}")
    except exceptions.CosmosHttpResponseError as e:
        logger.error(f"❌ Erreur HTTP Cosmos DB : {e}")
        try:
            if cosmos_client is not None:
                db = cosmos_client.get_database_client(DB_NAME)
                container = db.get_container_client(CONTAINER_NAME)
        except Exception as inner_e:  # noqa: BLE001
            logger.error(f"❌ Repli client Cosmos DB échoué : {inner_e}")
    except Exception as e:  # noqa: BLE001
        logger.error(f"❌ Erreur inattendue Cosmos DB : {e}")


_init_cosmos_container()


def _read_item_safe(item_id: str, partition_key_val: str) -> dict[str, Any] | None:
    """Lit un document Cosmos DB en tolérant une clé de partition sur /id ou /truck_id."""
    if not container:
        return None
    try:
        return container.read_item(item=item_id, partition_key=partition_key_val)
    except exceptions.CosmosResourceNotFoundError:
        query = "SELECT * FROM c WHERE c.id = @id OR c.truck_id = @id"
        items = list(
            container.query_items(
                query=query,
                parameters=[{"name": "@id", "value": item_id}],
                enable_cross_partition_query=True,
            )
        )
        return items[0] if items else None
    except Exception as err:  # noqa: BLE001
        logger.debug(f"Lecture Cosmos ignorée pour {item_id} : {err}")
        return None


class HitlResolvePayload(BaseModel):
    event_id: str | None = None
    truck_id: str | None = None
    choice: str = Field(..., pattern="^(approve|postpone)$")


class AiTogglePayload(BaseModel):
    enabled: bool
    allowed_priorities: list[int] | None = None


class UsageLogPayload(BaseModel):
    truck_id: str
    model_name: str | None = DEFAULT_LLM_DEPLOYMENT
    prompt_tokens: int | None = 0
    completion_tokens: int | None = 0
    total_tokens: int | None = 0
    requires_hitl: bool | None = False
    iso_time: str | None = None


_DEPOT_ID_REGEX = re.compile(r"^[A-Za-z0-9_-]{2,64}$")
_PRIO_CODE_TO_INT: dict[str, int] = {"P1": 1, "P2": 2, "P3": 3}
_DEFAULT_FIXED_PENALTY_BY_PRIO: dict[int, float] = {3: 500.0, 2: 150.0, 1: 50.0}


class DepotBulkItemPayload(BaseModel):
    id_depot: str = Field(..., min_length=2, max_length=64)
    nom_site: str = Field(..., min_length=1, max_length=150)
    latitude: float = Field(..., ge=-90.0, le=90.0)
    longitude: float = Field(..., ge=-180.0, le=180.0)
    priorite_defaut: Literal["P1", "P2", "P3"]
    tolerance_min: int = Field(..., ge=0, le=10080)
    penalite_min_eur: float = Field(..., ge=0.0, le=100000.0)

    @field_validator("id_depot", mode="before")
    @classmethod
    def _validate_id_depot(cls, val: Any) -> str:
        clean = str(val or "").strip().upper()
        if not _DEPOT_ID_REGEX.match(clean):
            raise ValueError(
                f"id_depot invalide ('{clean}' : 2 à 64 caractères alphanumériques, '-' ou '_')."
            )
        return clean

    @field_validator("nom_site", mode="before")
    @classmethod
    def _validate_nom_site(cls, val: Any) -> str:
        clean = str(val or "").strip()
        if not clean:
            raise ValueError("nom_site ne peut pas être vide.")
        return clean

    @field_validator("priorite_defaut", mode="before")
    @classmethod
    def _validate_priorite(cls, val: Any) -> str:
        clean = str(val or "").strip().upper()
        if clean in {"1", "2", "3"}:
            return f"P{clean}"
        return clean


class DepotsBulkUpsertPayload(BaseModel):
    domain_key: str = Field(default="FRET", min_length=2, max_length=32)
    depots: list[DepotBulkItemPayload] = Field(..., min_length=1, max_length=1000)

    @field_validator("domain_key", mode="before")
    @classmethod
    def _validate_domain_key(cls, val: Any) -> str:
        return str(val or "FRET").strip().upper()

    @model_validator(mode="after")
    def _ensure_unique_depot_ids(self) -> DepotsBulkUpsertPayload:
        seen: set[str] = set()
        for item in self.depots:
            if item.id_depot in seen:
                raise ValueError(
                    f"Doublon id_depot détecté dans le lot CSV : '{item.id_depot}'."
                )
            seen.add(item.id_depot)
        return self


@asynccontextmanager
async def lifespan(app: FastAPI):
    _ = app
    await _ensure_zero_cdn_bundle_async()
    init_state_store()
    if container is None:
        _init_cosmos_container()
    if container is not None:
        try:
            fleet_query = (
                "SELECT VALUE COUNT(1) FROM c WHERE "
                "IS_DEFINED(c.truck_id) AND c.truck_id != 'undefined' "
                "AND NOT STARTSWITH(c.id, 'RBAC') "
                "AND NOT STARTSWITH(c.id, 'SYSTEM') "
                "AND NOT STARTSWITH(c.id, 'HIST-') "
                "AND NOT STARTSWITH(c.id, 'ROUTE-CACHE') "
                "AND c.id != 'DOMAIN_PROFILE' "
                "AND IS_DEFINED(c.route_points)"
            )
            valid_fleet = await asyncio.to_thread(
                lambda: list(
                    container.query_items(
                        query=fleet_query, enable_cross_partition_query=True
                    )
                )
            )
            if not valid_fleet or int(valid_fleet[0]) == 0:
                seeded = await asyncio.to_thread(_emit_bootstrap_telemetry_burst)
                logger.info(
                    f"🚚 [BOOTSTRAP] Flotte initiale complète générée ({seeded} véhicules avec route_points)."
                )
        except Exception as err:  # noqa: BLE001
            logger.warning(f"⚠️ Bootstrap flotte initiale ignoré au démarrage : {err}")

    kql_uri_env = str(os.getenv("FABRIC_KQL_QUERY_URI") or "").strip()
    kql_db_env = str(
        os.getenv("FABRIC_KQL_DATABASE") or "eh_tourcontrole_telemetry"
    ).strip()
    if kql_uri_env:
        try:
            async with httpx.AsyncClient(timeout=20.0) as kql_client:
                kql_msg = await _ensure_kql_fleettelemetry_table(
                    client=kql_client,
                    query_service_uri=kql_uri_env,
                    kql_db_name=kql_db_env,
                )
                logger.info(f"✅ [AUTO-KQL STARTUP] {kql_msg}")
                await asyncio.to_thread(
                    _upsert_system_heartbeat_sync,
                    {"kusto_query_uri": kql_uri_env},
                )
        except Exception as kql_err:  # noqa: BLE001
            logger.debug(f"Auto-bootstrap KQL au démarrage ignoré : {kql_err}")
    yield


app = FastAPI(
    title="Tour de Contrôle Logistique - Enterprise Edition", lifespan=lifespan
)

# Politique CORS stricte conforme aux exigences Grands Comptes (jamais allow_origins=['*'] + credentials)
_raw_allowed_origins = str(os.getenv("ALLOWED_ORIGINS") or "").strip()
_allowed_origins = [
    origin.strip().rstrip("/")
    for origin in _raw_allowed_origins.split(",")
    if origin.strip() and origin.strip() != "*"
]

if _allowed_origins:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=_allowed_origins,
        allow_credentials=True,
        allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
        allow_headers=[
            "Authorization",
            "Content-Type",
            "X-Fabric-Token",
            "X-User-Active",
            "X-Passive-Poll",
        ],
    )
else:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["http://localhost:8000", "http://127.0.0.1:8000"],
        allow_credentials=False,
        allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
        allow_headers=[
            "Authorization",
            "Content-Type",
            "X-Fabric-Token",
            "X-User-Active",
            "X-Passive-Poll",
        ],
    )

_BASE_DIR = os.path.abspath(os.path.dirname(__file__))
_ROOT_PATH = Path(_BASE_DIR)

_ZERO_CDN_VENDOR_MANIFEST: tuple[tuple[str, str], ...] = (
    # 1. Leaflet 1.9.4 (CSS, JS & icônes PNG locales)
    ("https://unpkg.com/leaflet@1.9.4/dist/leaflet.css", "vendor/leaflet/leaflet.css"),
    ("https://unpkg.com/leaflet@1.9.4/dist/leaflet.js", "vendor/leaflet/leaflet.js"),
    ("https://unpkg.com/leaflet@1.9.4/dist/images/marker-icon.png", "vendor/leaflet/images/marker-icon.png"),
    ("https://unpkg.com/leaflet@1.9.4/dist/images/marker-icon-2x.png", "vendor/leaflet/images/marker-icon-2x.png"),
    ("https://unpkg.com/leaflet@1.9.4/dist/images/marker-shadow.png", "vendor/leaflet/images/marker-shadow.png"),
    ("https://unpkg.com/leaflet@1.9.4/dist/images/layers.png", "vendor/leaflet/images/layers.png"),
    ("https://unpkg.com/leaflet@1.9.4/dist/images/layers-2x.png", "vendor/leaflet/images/layers-2x.png"),
    # 2. Font Awesome Free 6.5.1 (CSS + Webfonts WOFF2/TTF)
    ("https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.5.1/css/all.min.css", "vendor/fontawesome/css/all.min.css"),
    ("https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.5.1/webfonts/fa-solid-900.woff2", "vendor/fontawesome/webfonts/fa-solid-900.woff2"),
    ("https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.5.1/webfonts/fa-solid-900.ttf", "vendor/fontawesome/webfonts/fa-solid-900.ttf"),
    ("https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.5.1/webfonts/fa-regular-400.woff2", "vendor/fontawesome/webfonts/fa-regular-400.woff2"),
    ("https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.5.1/webfonts/fa-regular-400.ttf", "vendor/fontawesome/webfonts/fa-regular-400.ttf"),
    ("https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.5.1/webfonts/fa-brands-400.woff2", "vendor/fontawesome/webfonts/fa-brands-400.woff2"),
    ("https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.5.1/webfonts/fa-brands-400.ttf", "vendor/fontawesome/webfonts/fa-brands-400.ttf"),
    ("https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.5.1/webfonts/fa-v4compatibility.woff2", "vendor/fontawesome/webfonts/fa-v4compatibility.woff2"),
    ("https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.5.1/webfonts/fa-v4compatibility.ttf", "vendor/fontawesome/webfonts/fa-v4compatibility.ttf"),
    # 3. Microsoft MSAL Browser 2.38.3 (Authentification Entra ID)
    ("https://cdn.jsdelivr.net/npm/@azure/msal-browser@2.38.3/lib/msal-browser.min.js", "vendor/msal/msal-browser.min.js"),
    # 4. html2pdf.js 0.10.1 (Export PDF)
    ("https://cdnjs.cloudflare.com/ajax/libs/html2pdf.js/0.10.1/html2pdf.bundle.min.js", "vendor/html2pdf/html2pdf.bundle.min.js"),
    # 5. Chart.js 4.4.4 (Graphiques Dashboard Direction)
    ("https://cdn.jsdelivr.net/npm/chart.js@4.4.4/dist/chart.umd.min.js", "vendor/chartjs/chart.umd.min.js"),
)

_REQUIRED_ZERO_CDN_FILES: tuple[str, ...] = (
    "css/tailwind.min.css",
    *(rel for _, rel in _ZERO_CDN_VENDOR_MANIFEST),
)

_DEFAULT_TAILWIND_CONFIG_JS = """/** @type {import('tailwindcss').Config} */
module.exports = {
  content: ["./index.html", "./js/**/*.js"],
  theme: {
    extend: {
      spacing: { "0.2": "0.05rem" },
      boxShadow: {
        "2xs": "0 1px 2px 0 rgb(0 0 0 / 0.04)",
        "xs": "0 1px 2px 0 rgb(0 0 0 / 0.05)"
      }
    }
  },
  plugins: []
};
"""

_DEFAULT_TAILWIND_INPUT_CSS = """@tailwind base;
@tailwind components;
@tailwind utilities;

@keyframes tcModalEnter {
  from { opacity: 0; transform: scale(0.97); }
  to { opacity: 1; transform: scale(1); }
}
.animate-in.fade-in.zoom-in {
  animation: tcModalEnter 150ms cubic-bezier(0.16, 1, 0.3, 1) both;
}
.leaflet-container img.leaflet-tile,
.leaflet-container .leaflet-tile-pane img {
  max-width: none !important;
  max-height: none !important;
}
.exec-chart-loader-overlay.hidden,
i[data-tc-svg-icon="1"].hidden {
  display: none !important;
}
"""

_TAILWIND_CLI_VERSION = "v3.4.17"
_ZERO_CDN_ASYNC_LOCK: asyncio.Lock | None = None
_ZERO_CDN_BOOTSTRAPPED_ONCE = False


def _inspect_zero_cdn_bundle() -> tuple[bool, list[str]]:
    """Vérifie la présence sur disque de tous les fichiers locaux Zéro-CDN (/vendor + css/tailwind.min.css)."""
    missing: list[str] = []
    for rel_path in _REQUIRED_ZERO_CDN_FILES:
        target = _ROOT_PATH / rel_path
        if not (target.is_file() and target.stat().st_size > 40):
            missing.append(rel_path)
    return len(missing) == 0, missing


def _resolve_tailwind_cli_binary_name() -> str:
    sys_name = platform.system().lower()
    machine = platform.machine().lower()
    is_arm = machine in {"arm64", "aarch64"}
    if sys_name == "windows":
        return "tailwindcss-windows-x64.exe"
    if sys_name == "darwin":
        return "tailwindcss-macos-arm64" if is_arm else "tailwindcss-macos-x64"
    return "tailwindcss-linux-arm64" if is_arm else "tailwindcss-linux-x64"


def _download_atomic(url: str, dest: Path, timeout_sec: float = 25.0) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp_dest = dest.with_suffix(dest.suffix + f".{os.getpid()}.part")
    req = urllib.request.Request(
        url, headers={"User-Agent": "ControlTower-AutoZeroCDN/1.0"}
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
            payload = resp.read()
        if not payload:
            raise RuntimeError(f"Réponse vide depuis {url}")
        tmp_dest.write_bytes(payload)
        os.replace(tmp_dest, dest)
    finally:
        if tmp_dest.exists():
            try:
                tmp_dest.unlink()
            except OSError:
                pass


def _is_tailwind_css_stale(out_css: Path) -> bool:
    """Détecte si index.html ou js/*.js a été modifié après la dernière compilation de tailwind.min.css."""
    if not out_css.is_file() or out_css.stat().st_size <= 64:
        return True
    css_mtime = out_css.stat().st_mtime
    candidates = [
        _ROOT_PATH / "index.html",
        _ROOT_PATH / "tailwind.config.js",
        _ROOT_PATH / "css" / "tailwind.input.css",
    ]
    js_dir = _ROOT_PATH / "js"
    if js_dir.is_dir():
        candidates.extend(js_dir.rglob("*.js"))
    return any(p.is_file() and p.stat().st_mtime > css_mtime + 1.0 for p in candidates)


def ensure_zero_cdn_bundle_sync(force_recompile_css: bool = False) -> bool:
    """Provisionne automatiquement /vendor et compile css/tailwind.min.css sans aucune action manuelle."""
    ready, _ = _inspect_zero_cdn_bundle()
    out_css = _ROOT_PATH / "css" / "tailwind.min.css"
    tw_name = _resolve_tailwind_cli_binary_name()
    # Cache le compilateur Tailwind hors du dépôt Git (dans %TEMP% / /tmp) pour garder le projet léger (~1,8 Mo)
    tw_cache_bin = Path(tempfile.gettempdir()) / "tc_tailwind_cli_cache" / _TAILWIND_CLI_VERSION / tw_name

    needs_recomp = force_recompile_css or not out_css.is_file() or (
        tw_cache_bin.is_file() and _is_tailwind_css_stale(out_css)
    )
    if ready and not needs_recomp:
        return True

    missing_vendor = [
        (url, _ROOT_PATH / rel)
        for url, rel in _ZERO_CDN_VENDOR_MANIFEST
        if not ((_ROOT_PATH / rel).is_file() and (_ROOT_PATH / rel).stat().st_size > 40)
    ]

    if missing_vendor:
        logger.info(
            "📦 [AUTO ZERO-CDN] Initialisation automatique de %d fichiers locaux dans /vendor...",
            len(missing_vendor),
        )
        errors: list[str] = []
        with ThreadPoolExecutor(max_workers=8) as pool:
            fut_map = {
                pool.submit(_download_atomic, url, dest, 25.0): dest
                for url, dest in missing_vendor
            }
            for fut in as_completed(fut_map):
                dest = fut_map[fut]
                try:
                    fut.result()
                except Exception as exc:  # noqa: BLE001
                    errors.append(f"{dest.name}: {exc}")
        if errors:
            logger.warning(
                "⚠️ [AUTO ZERO-CDN] Téléchargement partiel (%s) — mode transitoire maintenu.",
                "; ".join(errors[:3]),
            )
            return False

    if needs_recomp:
        try:
            cfg_path = _ROOT_PATH / "tailwind.config.js"
            inp_path = _ROOT_PATH / "css" / "tailwind.input.css"
            if not cfg_path.is_file():
                cfg_path.write_text(_DEFAULT_TAILWIND_CONFIG_JS, encoding="utf-8")
            if not inp_path.is_file():
                inp_path.parent.mkdir(parents=True, exist_ok=True)
                inp_path.write_text(_DEFAULT_TAILWIND_INPUT_CSS, encoding="utf-8")

            if not tw_cache_bin.is_file() or tw_cache_bin.stat().st_size < 1_000_000:
                tw_url = (
                    f"https://github.com/tailwindlabs/tailwindcss/releases/download/"
                    f"{_TAILWIND_CLI_VERSION}/{tw_name}"
                )
                logger.info(
                    "🎨 [AUTO ZERO-CDN] Téléchargement unique du compilateur Tailwind %s dans le cache système...",
                    _TAILWIND_CLI_VERSION,
                )
                _download_atomic(tw_url, tw_cache_bin, timeout_sec=60.0)
                if platform.system().lower() != "windows":
                    tw_cache_bin.chmod(
                        tw_cache_bin.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH
                    )

            out_css.parent.mkdir(parents=True, exist_ok=True)
            subprocess.run(
                [
                    str(tw_cache_bin),
                    "-c",
                    str(cfg_path),
                    "-i",
                    str(inp_path),
                    "-o",
                    str(out_css),
                    "--minify",
                ],
                cwd=str(_ROOT_PATH),
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
            )
            logger.info(
                "✅ [AUTO ZERO-CDN] Feuille locale css/tailwind.min.css compilée (%d octets) — CSP stricte 'self' active.",
                out_css.stat().st_size,
            )
        except Exception as tw_err:  # noqa: BLE001
            logger.warning(
                "⚠️ [AUTO ZERO-CDN] Compilation Tailwind automatique ignorée (%s).",
                tw_err,
            )

    final_ready, _ = _inspect_zero_cdn_bundle()
    return final_ready


async def _ensure_zero_cdn_bundle_async() -> bool:
    """Garantit l'auto-installation Zéro-CDN une seule fois au démarrage ou à la 1ère requête HTTP (0 action manuelle)."""
    global _ZERO_CDN_ASYNC_LOCK, _ZERO_CDN_BOOTSTRAPPED_ONCE
    if "pytest" in sys.modules or str(os.getenv("ZERO_CDN_AUTO_BOOTSTRAP", "true")).strip().lower() == "false":
        ready, _ = _inspect_zero_cdn_bundle()
        return ready

    ready, _ = _inspect_zero_cdn_bundle()
    if ready and _ZERO_CDN_BOOTSTRAPPED_ONCE:
        return True

    if _ZERO_CDN_ASYNC_LOCK is None:
        _ZERO_CDN_ASYNC_LOCK = asyncio.Lock()

    async with _ZERO_CDN_ASYNC_LOCK:
        if _ZERO_CDN_BOOTSTRAPPED_ONCE:
            ready_now, _ = _inspect_zero_cdn_bundle()
            if ready_now:
                return True
        ok = await asyncio.to_thread(ensure_zero_cdn_bundle_sync, False)
        _ZERO_CDN_BOOTSTRAPPED_ONCE = True
        return ok


def _is_strict_self_hosted_active() -> bool:
    """Active automatiquement la CSP Zéro-CDN dès que le bundle /vendor est présent ou si CSP_STRICT_SELF_HOSTED=true."""
    raw_flag = str(os.getenv("CSP_STRICT_SELF_HOSTED", "auto")).strip().lower()
    if raw_flag == "true":
        return True
    if raw_flag == "false":
        return False
    ready, _ = _inspect_zero_cdn_bundle()
    return ready


def _build_csp_policy(force_strict: bool | None = None) -> str:
    """Construit la CSP (mode Zéro-CDN strict 'self' : 0 CDN JS/CSS/Font tiers ; repli tuiles images désactivable en air-gap)."""
    is_prod = (
        str(os.getenv("ENVIRONMENT", "production")).strip().lower() == "production"
    )
    strict_self = (
        _is_strict_self_hosted_active() if force_strict is None else bool(force_strict)
    )
    allow_https_img = (
        str(os.getenv("CSP_ALLOW_HTTPS_IMAGES", "false")).strip().lower() == "true"
    )
    airgapped_imgs = (
        str(os.getenv("CSP_STRICT_AIRGAPPED_IMAGES", "false")).strip().lower() == "true"
    )
    tile_fallback_hosts = (
        ""
        if airgapped_imgs
        else " https://server.arcgisonline.com https://data.geopf.fr https://atlas.microsoft.com"
    )
    ws_schemes = "wss:" if is_prod else "wss: ws:"

    if strict_self:
        script_src = "script-src 'self';"
        style_src = "style-src 'self' 'unsafe-inline';"
        font_src = "font-src 'self' data:;"
        img_src = (
            "img-src 'self' data: blob: https:;"
            if allow_https_img
            else f"img-src 'self' data: blob:{tile_fallback_hosts};"
        )
        extra_connect = tile_fallback_hosts
    else:
        script_src = (
            "script-src 'self' https://cdn.tailwindcss.com https://unpkg.com "
            "https://cdn.jsdelivr.net https://cdnjs.cloudflare.com;"
        )
        style_src = (
            "style-src 'self' 'unsafe-inline' https://cdnjs.cloudflare.com "
            "https://unpkg.com https://fonts.googleapis.com;"
        )
        font_src = (
            "font-src 'self' data: https://cdnjs.cloudflare.com "
            "https://fonts.gstatic.com;"
        )
        img_src = "img-src 'self' data: blob: https:;"
        extra_connect = (
            " https://unpkg.com https://cdn.jsdelivr.net https://cdnjs.cloudflare.com"
        )

    directives = [
        "default-src 'self';",
        script_src,
        style_src,
        img_src,
        "media-src 'self' data: blob:;",
        font_src,
        (
            f"connect-src 'self' {ws_schemes} https://login.microsoftonline.com "
            "https://*.microsoftonline.com https://api.fabric.microsoft.com "
            f"https://*.fabric.microsoft.com https://analysis.windows.net{extra_connect};"
        ),
        "frame-src 'self' https://login.microsoftonline.com;",
        "frame-ancestors 'none';",
        "base-uri 'self';",
        "object-src 'none';",
    ]
    if is_prod:
        directives.append("upgrade-insecure-requests;")
    return " ".join(directives)


_CSP_POLICY = _build_csp_policy()


@app.middleware("http")
async def enterprise_security_headers_middleware(request: Request, call_next: Any):
    """Injecte les en-têtes de durcissement HTTP (OWASP / SSI Grands Comptes)."""
    response = await call_next(request)
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Cross-Origin-Opener-Policy"] = "unsafe-none"
    response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
    response.headers["Permissions-Policy"] = (
        "camera=(), geolocation=(), payment=(), usb=(), microphone=(self)"
    )
    response.headers["Content-Security-Policy"] = _build_csp_policy()
    proto = request.headers.get("x-forwarded-proto") or request.url.scheme
    if str(proto).lower() == "https":
        response.headers["Strict-Transport-Security"] = (
            "max-age=31536000; includeSubDomains"
        )
    req_path = request.url.path
    if req_path in {"/", "/index.html"} or req_path.startswith(("/js/", "/css/")):
        response.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
    elif req_path.startswith("/vendor/"):
        response.headers.setdefault("Cache-Control", "public, max-age=86400")
    return response


def _detect_audio_mime(file_path: str) -> str:
    """Détecte le vrai type MIME audio via l'en-tête binaire (MP3 vs WAV)."""
    try:
        with open(file_path, "rb") as fh:
            magic = fh.read(16)
    except OSError:
        return "audio/mpeg"
    if len(magic) >= 12 and magic[:4] == b"RIFF" and magic[8:12] == b"WAVE":
        return "audio/wav"
    if magic[:4] == b"OggS":
        return "audio/ogg"
    if magic[:4] == b"fLaC":
        return "audio/flac"
    return "audio/mpeg"


def _resolve_voice_file(filename: str) -> tuple[str, str] | None:
    """Localise un fichier vocal dans assets/voice (tolère casse et extension)."""
    raw_name = str(filename or "").strip()
    normalized = raw_name.replace("\\", "/")
    safe_name = os.path.basename(normalized)
    if not safe_name or ".." in normalized or safe_name != normalized.split("/")[-1]:
        return None

    stem_lower = os.path.splitext(safe_name)[0].lower()
    stem_lower = stem_lower.removesuffix(".mp3")

    candidates_exact = {
        safe_name.lower(),
        f"{stem_lower}.mp3",
        f"{stem_lower}.wav",
        f"{stem_lower}.mp3.wav",
        f"{stem_lower}.mp3.mp3",
    }
    rel_dirs = (
        os.path.join("assets", "voice"),
        os.path.join("assets", "Voice"),
        os.path.join("Assets", "voice"),
        os.path.join("ASSET", "Voice"),
    )

    matched_path: str | None = None
    for root in (_BASE_DIR, os.getcwd()):
        for rel in rel_dirs:
            folder = os.path.join(root, rel)
            if not os.path.isdir(folder):
                continue
            try:
                entries = os.listdir(folder)
            except OSError:
                continue
            for entry in entries:
                if entry.lower() in candidates_exact:
                    matched_path = os.path.join(folder, entry)
                    break
            if not matched_path and stem_lower.startswith(
                ("aide_", "studio_etape_", "regles_section_")
            ):
                parts = stem_lower.split("_")
                short_pref = (
                    "_".join(parts[:3])
                    if stem_lower.startswith(("studio_etape_", "regles_section_"))
                    else "_".join(parts[:2])
                )
                for entry in entries:
                    el = entry.lower()
                    if el.startswith(short_pref) and el.endswith((".mp3", ".wav")):
                        matched_path = os.path.join(folder, entry)
                        break
            if matched_path:
                break
        if matched_path:
            break

    if not matched_path or not os.path.isfile(matched_path):
        return None
    return matched_path, _detect_audio_mime(matched_path)


@app.get("/api/voice/{filename}")
@app.get("/assets/voice/{filename}")
def serve_help_voice_audio(filename: str):
    """Sert les voix-off enregistrées depuis assets/voice avec le MIME exact."""
    resolved = _resolve_voice_file(filename)
    if not resolved:
        raise HTTPException(status_code=404, detail="Fichier audio introuvable.")
    file_path, media_type = resolved
    return FileResponse(
        file_path,
        media_type=media_type,
        headers={"Cache-Control": "no-cache"},
    )


def _sanitize_local_css_external_imports() -> None:
    """Neutralise les anciens @import Google Fonts dans css/*.css pour éviter toute erreur CSP en mode Zéro-CDN."""
    css_folder = _ROOT_PATH / "css"
    if not css_folder.is_dir():
        return
    ext_import_rx = re.compile(
        r"@import\s+url\(\s*['\"]?https?://fonts\.googleapis\.com[^)]*\)\s*;?",
        flags=re.IGNORECASE,
    )
    for css_file in css_folder.glob("*.css"):
        if css_file.name in {"tailwind.min.css", "tailwind.input.css"}:
            continue
        try:
            raw_css = css_file.read_text(encoding="utf-8")
            if "fonts.googleapis.com" in raw_css and ext_import_rx.search(raw_css):
                cleaned_css = ext_import_rx.sub(
                    "/* [ZERO-CDN] Import Google Fonts externe désactivé (conformité CSP style-src 'self') */",
                    raw_css,
                )
                if cleaned_css != raw_css:
                    css_file.write_text(cleaned_css, encoding="utf-8")
                    logger.info(
                        "🔒 [AUTO ZERO-CDN] @import Google Fonts externe neutralisé dans %s.",
                        css_file.name,
                    )
        except OSError:
            pass


_CSS_DIR_PATH = os.path.join(_BASE_DIR, "css")
_JS_DIR_PATH = os.path.join(_BASE_DIR, "js")
_VENDOR_DIR_PATH = os.path.join(_BASE_DIR, "vendor")
for _req_static_dir in (_CSS_DIR_PATH, _VENDOR_DIR_PATH):
    if not os.path.isdir(_req_static_dir):
        try:
            os.makedirs(_req_static_dir, exist_ok=True)
        except OSError as _mkdir_err:
            logger.debug("Création dossier statique ignorée (FS lecture seule) : %s", _mkdir_err)
if str(os.getenv("ZERO_CDN_AUTO_BOOTSTRAP", "true")).strip().lower() != "false":
    _sanitize_local_css_external_imports()

app.mount("/css", StaticFiles(directory=_CSS_DIR_PATH), name="css")
app.mount("/js", StaticFiles(directory=_JS_DIR_PATH), name="js")
app.mount("/vendor", StaticFiles(directory=_VENDOR_DIR_PATH), name="vendor")
for _assets_dir_name in ("assets", "Assets", "ASSET"):
    _assets_dir_path = (
        _assets_dir_name
        if os.path.isdir(_assets_dir_name)
        else os.path.join(_BASE_DIR, _assets_dir_name)
    )
    if os.path.isdir(_assets_dir_path):
        app.mount("/assets", StaticFiles(directory=_assets_dir_path), name="assets")
        break

app.include_router(router)
try:
    from api.tts_foundry_routes import router as tts_foundry_router

    app.include_router(tts_foundry_router)
except Exception as _tts_import_err:  # noqa: BLE001
    logger.info("ℹ️ [TTS FOUNDRY] Routeur optionnel non chargé : %s", _tts_import_err)
if callable(register_finops_workers_lifecycle):
    register_finops_workers_lifecycle(app)
else:
    logger.warning(
        "⚠️ Module finops_workers_lifecycle introuvable dans l'image Docker (/app/core/finops_workers_lifecycle.py absent) — démarrage FastAPI maintenu en mode dégradé."
    )

# ==============================================================================
# PROXY DE TUILES CARTOGRAPHIQUES SAME-ORIGIN ('self') & AUDIT ZÉRO-CDN
# ==============================================================================
_TRANSPARENT_1X1_PNG = (
    b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
    b"\x08\x06\x00\x00\x00\x1f\x15\xc4\x89\x00\x00\x00\rIDATx\x9cc`\x00\x01"
    b"\x00\x00\x05\x00\x01\r\n-\xb4\x00\x00\x00\x00IEND\xaeB`\x82"
)

_ARCGIS_TILE_TEMPLATES: dict[str, str] = {
    "dark": "https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Base/MapServer/tile/{z}/{y}/{x}",
    "darkLabels": "https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Reference/MapServer/tile/{z}/{y}/{x}",
    "satellite": "https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}",
    "satelliteRoads": "https://server.arcgisonline.com/ArcGIS/rest/services/Reference/World_Transportation/MapServer/tile/{z}/{y}/{x}",
    "satelliteLabels": "https://server.arcgisonline.com/ArcGIS/rest/services/Reference/World_Boundaries_and_Places/MapServer/tile/{z}/{y}/{x}",
    "medium": "https://server.arcgisonline.com/ArcGIS/rest/services/World_Topo_Map/MapServer/tile/{z}/{y}/{x}",
    "light": "https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Light_Gray_Base/MapServer/tile/{z}/{y}/{x}",
    "street": "https://server.arcgisonline.com/ArcGIS/rest/services/World_Street_Map/MapServer/tile/{z}/{y}/{x}",
}

_AZURE_MAPS_TILESETS: dict[str, str] = {
    "dark": "microsoft.base.darkgrey",
    "darkLabels": "microsoft.base.labels.darkgrey",
    "satellite": "microsoft.imagery",
    "satelliteRoads": "microsoft.base.hybrid.road",
    "satelliteLabels": "microsoft.base.labels.road",
    "medium": "microsoft.base.road",
    "light": "microsoft.base.grey",
    "street": "microsoft.base.road",
}

# Flux Open Data État IGN Géoplateforme (orthophotos aériennes France 20 cm/px, gratuit sans clé API)
_IGN_ORTHO_WMTS_TEMPLATE = (
    "https://data.geopf.fr/wmts?SERVICE=WMTS&REQUEST=GetTile&VERSION=1.0.0"
    "&LAYER=ORTHOIMAGERY.ORTHOPHOTOS&STYLE=normal&FORMAT=image/jpeg"
    "&TILEMATRIXSET=PM&TILEMATRIX={z}&TILEROW={y}&TILECOL={x}"
)

# Emprises géographiques couvertes par les orthophotos HD IGN (France métropolitaine, Corse & DOM)
_IGN_FRANCE_BBOXES: tuple[tuple[float, float, float, float], ...] = (
    (42.33, -4.85, 51.10, 8.25),    # France métropolitaine continentale
    (41.33, 8.50, 43.05, 9.60),     # Corse
    (15.80, -61.85, 16.55, -60.95), # Guadeloupe
    (14.35, -61.25, 14.90, -60.78), # Martinique
    (2.10, -54.65, 5.80, -51.60),   # Guyane
    (-21.42, 55.20, -20.85, 55.85), # La Réunion
    (-13.05, 44.98, -12.60, 45.32), # Mayotte
)


def _should_try_ign_orthophoto(z: int, y: int, x: int) -> bool:
    """Détermine si la tuile (z, x, y) cible un territoire français à un niveau de zoom local HD (z >= 11..19)."""
    if str(os.getenv("MAP_SATELLITE_ENABLE_IGN_HD", "true")).strip().lower() == "false":
        return False
    try:
        min_z = int(os.getenv("MAP_SATELLITE_IGN_MIN_ZOOM", "11"))
    except ValueError:
        min_z = 11
    if z < max(7, min_z) or z > 19:
        return False
    n = 1 << z
    lng = ((x + 0.5) / n) * 360.0 - 180.0
    lat_rad = math.atan(math.sinh(math.pi * (1.0 - 2.0 * (y + 0.5) / n)))
    lat = math.degrees(lat_rad)
    return any(
        lat_min <= lat <= lat_max and lng_min <= lng <= lng_max
        for (lat_min, lng_min, lat_max, lng_max) in _IGN_FRANCE_BBOXES
    )


_TILE_MEMORY_CACHE: OrderedDict[tuple[str, int, int, int], tuple[bytes, str]] = OrderedDict()
_TILE_CACHE_MAX_ITEMS = 1280
_SHARED_TILE_HTTP_CLIENT: httpx.AsyncClient | None = None
_SHARED_TILE_IPV4_CLIENT: httpx.AsyncClient | None = None
_WARNED_MISSING_VENDOR_ONCE = False
_WARNED_TILE_PROXY_ONCE = False

_TILE_BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


def _build_resilient_tile_ssl_context() -> ssl.SSLContext:
    """Charge le magasin de certificats natif de l'OS (Windows / Linux / Proxy SSI) + certifi sans crasher si SSL_CERT_FILE est invalide."""
    env_cert = os.environ.get("SSL_CERT_FILE")
    if env_cert and not os.path.isfile(env_cert):
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ctx.check_hostname = True
        ctx.verify_mode = ssl.CERT_REQUIRED
        try:
            ctx.load_default_certs()
        except Exception as exc:  # noqa: BLE001
            logger.debug("Chargement des certificats SSL système ignoré : %s", exc)
    else:
        try:
            ctx = ssl.create_default_context()
        except Exception:  # noqa: BLE001
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            ctx.load_default_certs()
    try:
        import certifi  # type: ignore[import-not-found]

        ca_bundle = certifi.where()
        if ca_bundle and os.path.isfile(ca_bundle):
            ctx.load_verify_locations(cafile=ca_bundle)
    except Exception as exc:  # noqa: BLE001
        logger.debug("Chargement du bundle SSL certifi ignoré : %s", exc)
    return ctx


_TILE_SSL_CTX = _build_resilient_tile_ssl_context()

_TRANSITIONAL_DEV_CDN_BLOCK = """  <!-- Mode transitoire DEV (bundle /vendor non encore généré : exécutez python scripts/setup_zero_cdn.py) -->
  <script src="https://cdn.tailwindcss.com"></script>
  <link rel="stylesheet" href="https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.5.1/css/all.min.css" crossorigin="anonymous" referrerpolicy="no-referrer" />
  <link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css" crossorigin="anonymous" referrerpolicy="no-referrer" />
  <script defer src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js" crossorigin="anonymous" referrerpolicy="no-referrer"></script>
  <script defer src="https://cdn.jsdelivr.net/npm/@azure/msal-browser@2.38.3/lib/msal-browser.min.js" crossorigin="anonymous" referrerpolicy="no-referrer" />
  <script defer src="https://cdnjs.cloudflare.com/ajax/libs/html2pdf.js/0.10.1/html2pdf.bundle.min.js" crossorigin="anonymous" referrerpolicy="no-referrer" />
  <script defer src="https://cdn.jsdelivr.net/npm/chart.js@4.4.4/dist/chart.umd.min.js" crossorigin="anonymous" referrerpolicy="no-referrer"></script>"""


def _get_tile_http_client(force_ipv4: bool = False) -> httpx.AsyncClient:
    global _SHARED_TILE_HTTP_CLIENT, _SHARED_TILE_IPV4_CLIENT
    pool_limits = httpx.Limits(max_keepalive_connections=60, max_connections=150)
    if force_ipv4:
        if _SHARED_TILE_IPV4_CLIENT is None or _SHARED_TILE_IPV4_CLIENT.is_closed:
            transport = httpx.AsyncHTTPTransport(
                local_address="0.0.0.0",
                verify=_TILE_SSL_CTX,
                retries=1,
            )
            _SHARED_TILE_IPV4_CLIENT = httpx.AsyncClient(
                timeout=12.0,
                follow_redirects=True,
                trust_env=True,
                limits=pool_limits,
                transport=transport,
            )
        return _SHARED_TILE_IPV4_CLIENT

    if _SHARED_TILE_HTTP_CLIENT is None or _SHARED_TILE_HTTP_CLIENT.is_closed:
        _SHARED_TILE_HTTP_CLIENT = httpx.AsyncClient(
            timeout=12.0,
            follow_redirects=True,
            verify=_TILE_SSL_CTX,
            trust_env=True,
            limits=pool_limits,
        )
    return _SHARED_TILE_HTTP_CLIENT


def _fetch_tile_urllib_sync(url: str, headers: dict[str, str]) -> tuple[bytes, str] | None:
    """Repli synchrone via urllib + magasin SSL système (identique au moteur d'auto-téléchargement /vendor)."""
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=12.0, context=_TILE_SSL_CTX) as resp:
        payload = resp.read()
        ct = (resp.headers.get("Content-Type") or "image/png").split(";")[0].strip()
        if resp.status == 200 and payload:
            return payload, (ct or "image/png")
    return None


async def _fetch_upstream_tile_resilient(
    url: str, headers: dict[str, str], min_bytes: int = 48
) -> tuple[bytes, str] | None:
    """Tente httpx standard -> httpx IPv4 forcé (anti-blocage IPv6 WSL2/Docker) -> urllib SSL système."""
    last_err: Exception | None = None
    for use_ipv4 in (False, True):
        try:
            client = _get_tile_http_client(force_ipv4=use_ipv4)
            resp = await client.get(url, headers=headers)
            if resp.status_code == 200 and len(resp.content) >= min_bytes:
                ct = (
                    resp.headers.get("content-type", "image/png").split(";")[0].strip()
                    or "image/png"
                )
                return resp.content, ct
            if resp.status_code in {400, 404}:
                return None
        except Exception as exc:  # noqa: BLE001
            last_err = exc

    try:
        res = await asyncio.to_thread(_fetch_tile_urllib_sync, url, headers)
        if res is not None and len(res[0]) >= min_bytes:
            return res
    except Exception as u_err:  # noqa: BLE001
        last_err = u_err

    if last_err is not None:
        global _WARNED_TILE_PROXY_ONCE
        if not _WARNED_TILE_PROXY_ONCE:
            _WARNED_TILE_PROXY_ONCE = True
            logger.warning(
                "⚠️ [TILE PROXY] Échec récupération tuile amont (%s) : %s",
                url.split("?")[0],
                last_err,
            )
    return None


_SHARED_AZURE_MAPS_CREDENTIAL: DefaultAzureCredential | None = None


def _get_azure_maps_credential() -> DefaultAzureCredential:
    global _SHARED_AZURE_MAPS_CREDENTIAL
    if _SHARED_AZURE_MAPS_CREDENTIAL is None:
        _SHARED_AZURE_MAPS_CREDENTIAL = DefaultAzureCredential()
    return _SHARED_AZURE_MAPS_CREDENTIAL


def _resolve_tile_provider_mode() -> str:
    pref = str(os.getenv("MAP_TILES_PROVIDER", "auto")).strip().lower()
    has_az_key = bool(str(os.getenv("AZURE_MAPS_SUBSCRIPTION_KEY", "")).strip())
    has_az_client = bool(str(os.getenv("AZURE_MAPS_CLIENT_ID", "")).strip())
    if pref == "offline":
        return "offline"
    if pref == "azure_maps" and (has_az_key or has_az_client):
        return "azure_maps"
    return "arcgis"


def _parse_tile_coordinates(z_raw: str, y_raw: str, x_raw: str) -> tuple[int, int, int]:
    """Extrait (z, y, x) avec ou sans extension (.png, .jpg, .webp) sans jamais déclencher d'erreur Pydantic 422."""
    ext_rx = re.compile(r"\.(?:png|jpe?g|webp)$", flags=re.IGNORECASE)
    cz = ext_rx.sub("", str(z_raw or "").strip())
    cy = ext_rx.sub("", str(y_raw or "").strip())
    cx = ext_rx.sub("", str(x_raw or "").strip())
    try:
        z = round(float(cz))
        y = round(float(cy))
        x = round(float(cx))
    except (TypeError, ValueError) as exc:
        raise HTTPException(status_code=400, detail="Coordonnées de tuile invalides.") from exc
    return z, y, x


@app.get("/api/maps/tiles/{style}/{z_raw}/{y_raw}/{x_raw}")
async def proxy_map_tile_same_origin(style: str, z_raw: str, y_raw: str, x_raw: str):
    """Proxy de tuiles cartographiques same-origin ('self') avec cache LRU et support Azure Maps V2 / IGN 20cm / ArcGIS."""
    if style not in _ARCGIS_TILE_TEMPLATES:
        raise HTTPException(status_code=400, detail="Style cartographique invalide.")
    z, y, x = _parse_tile_coordinates(z_raw, y_raw, x_raw)
    max_coord = 1 << max(0, min(z, 20))
    if z < 0 or z > 20 or x < 0 or y < 0 or x >= max_coord or y >= max_coord:
        raise HTTPException(status_code=400, detail="Coordonnées de tuile hors limites.")

    provider = _resolve_tile_provider_mode()
    if provider == "offline":
        return Response(
            content=_TRANSPARENT_1X1_PNG,
            media_type="image/png",
            headers={"Cache-Control": "public, max-age=300", "X-Tile-Provider": "offline"},
        )

    cache_key = (f"{provider}:{style}", z, y, x)
    cached = _TILE_MEMORY_CACHE.get(cache_key)
    if cached is not None:
        _TILE_MEMORY_CACHE.move_to_end(cache_key)
        payload, content_type = cached
        return Response(
            content=payload,
            media_type=content_type,
            headers={"Cache-Control": "public, max-age=86400", "X-Tile-Cache": "HIT"},
        )

    upstream_bytes: bytes | None = None
    upstream_ct = "image/png"
    std_img_headers = {
        "User-Agent": _TILE_BROWSER_UA,
        "Accept": "image/avif,image/webp,image/apng,image/svg+xml,image/*,*/*;q=0.8",
    }

    if provider == "azure_maps":
        try:
            tileset_id = _AZURE_MAPS_TILESETS[style]
            az_url = (
                "https://atlas.microsoft.com/map/tile"
                f"?api-version=2.1&tilesetId={tileset_id}&zoom={z}&x={x}&y={y}&tileSize=256"
            )
            az_headers: dict[str, str] = {"User-Agent": _TILE_BROWSER_UA, "Accept": "image/png,image/*"}
            sub_key = str(os.getenv("AZURE_MAPS_SUBSCRIPTION_KEY", "")).strip()
            az_client_id = str(os.getenv("AZURE_MAPS_CLIENT_ID", "")).strip()
            if sub_key:
                az_headers["subscription-key"] = sub_key
            elif az_client_id:
                az_cred = _get_azure_maps_credential()
                tok = await asyncio.to_thread(
                    az_cred.get_token, "https://atlas.microsoft.com/.default"
                )
                az_headers["Authorization"] = f"Bearer {tok.token}"
                az_headers["x-ms-client-id"] = az_client_id
            az_res = await _fetch_upstream_tile_resilient(az_url, az_headers, min_bytes=48)
            if az_res is not None:
                upstream_bytes, upstream_ct = az_res
        except Exception:  # noqa: BLE001
            upstream_bytes = None

    if upstream_bytes is None and style == "satellite" and _should_try_ign_orthophoto(z, y, x):
        ign_url = _IGN_ORTHO_WMTS_TEMPLATE.format(z=z, y=y, x=x)
        ign_res = await _fetch_upstream_tile_resilient(
            ign_url,
            {"User-Agent": _TILE_BROWSER_UA, "Accept": "image/jpeg,image/*"},
            min_bytes=2600,
        )
        if ign_res is not None:
            upstream_bytes, upstream_ct = ign_res

    if upstream_bytes is None:
        arc_url = _ARCGIS_TILE_TEMPLATES[style].format(z=z, y=y, x=x)
        arc_res = await _fetch_upstream_tile_resilient(arc_url, std_img_headers, min_bytes=48)
        if arc_res is not None:
            upstream_bytes, upstream_ct = arc_res

    if upstream_bytes is None:
        # Renvoyer un vrai code HTTP 502 (et non un PNG transparent 200 OK) pour activer le basculement tileerror de Leaflet
        return Response(
            status_code=502,
            headers={"Cache-Control": "no-store", "X-Tile-Fallback": "upstream-error"},
        )

    _TILE_MEMORY_CACHE[cache_key] = (upstream_bytes, upstream_ct)
    if len(_TILE_MEMORY_CACHE) > _TILE_CACHE_MAX_ITEMS:
        _TILE_MEMORY_CACHE.popitem(last=False)

    return Response(
        content=upstream_bytes,
        media_type=upstream_ct,
        headers={"Cache-Control": "public, max-age=86400", "X-Tile-Cache": "MISS"},
    )


@app.get("/api/security/zero-cdn-status")
def get_zero_cdn_security_status():
    """Sonde d'audit SSI / RSSI vérifiant l'état du packaging Zéro-CDN et de la CSP active."""
    bundle_ready, missing_files = _inspect_zero_cdn_bundle()
    strict_active = _is_strict_self_hosted_active()
    return {
        "zero_cdn_bundle_ready": bundle_ready,
        "csp_strict_self_hosted_active": strict_active,
        "csp_env_setting": str(os.getenv("CSP_STRICT_SELF_HOSTED", "auto")).strip(),
        "map_tiles_delivery": "same-origin (/api/maps/tiles/...)",
        "map_tiles_upstream_provider": _resolve_tile_provider_mode(),
        "missing_local_files": missing_files,
        "active_csp_policy": _build_csp_policy(),
    }


def _read_utf8_file_sync(file_path: str) -> str:
    with open(file_path, encoding="utf-8") as fh:
        return fh.read()


@app.get("/")
@app.get("/index.html")
async def get_dashboard():
    global _WARNED_MISSING_VENDOR_ONCE
    index_path = os.path.join(_BASE_DIR, "index.html")
    no_store_headers = {
        "Cache-Control": "no-store, no-cache, must-revalidate, max-age=0"
    }
    bundle_ready, _ = _inspect_zero_cdn_bundle()
    if not bundle_ready and not _ZERO_CDN_BOOTSTRAPPED_ONCE:
        await _ensure_zero_cdn_bundle_async()
    bundle_ready, missing = _inspect_zero_cdn_bundle()
    forced_strict = (
        str(os.getenv("CSP_STRICT_SELF_HOSTED", "")).strip().lower() == "true"
    )

    if bundle_ready or forced_strict:
        return FileResponse(index_path, headers=no_store_headers)

    if not _WARNED_MISSING_VENDOR_ONCE:
        _WARNED_MISSING_VENDOR_ONCE = True
        logger.warning(
            "⚠️ [ZERO-CDN] Fichiers locaux absents (%s). Exécutez 'python scripts/setup_zero_cdn.py' "
            "pour rapatrier /vendor et compiler Tailwind en local (repli CDN transitoire actif).",
            ", ".join(missing),
        )
    raw_html = await asyncio.to_thread(_read_utf8_file_sync, index_path)
    fallback_html = re.sub(
        r"<!-- BEGIN_ZERO_CDN_ASSETS -->.*?<!-- END_ZERO_CDN_ASSETS -->",
        _TRANSITIONAL_DEV_CDN_BLOCK,
        raw_html,
        count=1,
        flags=re.DOTALL,
    )
    return HTMLResponse(content=fallback_html, headers=no_store_headers)


@app.get("/health")
async def health():
    """Sonde liveness/readiness passive en lecture seule (aucun appel DDL externe)."""
    cosmos_status = "connected" if container else "disconnected"
    kql_uri_env = str(os.getenv("FABRIC_KQL_QUERY_URI") or "").strip()
    return {
        "status": "ok",
        "cosmos_db": cosmos_status,
        "kql_configured": bool(kql_uri_env),
    }


@app.post("/api/admin/kql/ensure")
async def ensure_kql_schema_admin(
    user: dict[str, Any] = Depends(_require_admin_user),  # noqa: B008
):
    """Vérification/création explicite du schéma Eventhouse KQL réservée aux administrateurs Entra ID."""
    _ = user
    kql_uri_env = str(os.getenv("FABRIC_KQL_QUERY_URI") or "").strip()
    kql_db_env = str(
        os.getenv("FABRIC_KQL_DATABASE") or "eh_tourcontrole_telemetry"
    ).strip()
    if not kql_uri_env:
        raise HTTPException(
            status_code=400, detail="Variable FABRIC_KQL_QUERY_URI non configurée."
        )
    try:
        async with httpx.AsyncClient(timeout=20.0) as kql_client:
            msg = await _ensure_kql_fleettelemetry_table(
                client=kql_client,
                query_service_uri=kql_uri_env,
                kql_db_name=kql_db_env,
            )
            kql_ready = "activés" in msg or "créés" in msg
        return {"status": "ok", "kql_ready": kql_ready, "detail": msg}
    except Exception as exc:
        logger.error("Échec bootstrap KQL admin : %s", exc)
        raise HTTPException(
            status_code=502,
            detail="Échec d'initialisation de la table KQL Eventhouse.",
        ) from exc


def _get_deleted_vehicle_ids_sync() -> set[str]:
    reg = _read_item_safe("SYSTEM_DELETED_VEHICLES", "SYSTEM_DELETED_VEHICLES")
    if not isinstance(reg, dict):
        return set()
    return {
        str(x).strip().upper()
        for x in (reg.get("deleted_ids") or [])
        if str(x or "").strip()
    }


@app.get("/api/fleet")
def get_fleet_state(
    user: dict[str, Any] = Depends(_require_operator_user),  # noqa: B008
):
    """Lecture seule idempotente de la flotte active réservée aux opérateurs authentifiés."""
    _ = user
    if not container:
        _init_cosmos_container()
    if not container:
        raise HTTPException(
            status_code=503, detail="Service de persistance indisponible."
        )

    try:
        query = (
            "SELECT * FROM c WHERE "
            "c.truck_id != 'undefined' "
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
            "AND c.type != 'system_config'))"
        )
        items = list(
            container.query_items(query=query, enable_cross_partition_query=True)
        )

        deleted_ids = _get_deleted_vehicle_ids_sync()
        if deleted_ids:
            items = [
                doc
                for doc in items
                if str(doc.get("truck_id") or doc.get("id") or "").strip().upper()
                not in deleted_ids
            ]

        is_prod = str(os.getenv("ENVIRONMENT", "production")).lower() == "production"
        if (
            not items
            and not deleted_ids
            and not is_prod
            and _emit_bootstrap_telemetry_burst() > 0
        ):
            items = list(
                container.query_items(query=query, enable_cross_partition_query=True)
            )

        if items and any(
            "(" in str(d.get("axis") or "") and str(d.get("axis") or "").endswith(")")
            for d in items
            if isinstance(d, dict)
        ):
            try:
                from fabric_realtime_simulator import repair_clumped_demo_fleet_sync

                if repair_clumped_demo_fleet_sync(container) > 0:
                    items = list(
                        container.query_items(
                            query=query, enable_cross_partition_query=True
                        )
                    )
                    if deleted_ids:
                        items = [
                            doc
                            for doc in items
                            if str(doc.get("truck_id") or doc.get("id") or "")
                            .strip()
                            .upper()
                            not in deleted_ids
                        ]
            except Exception as rep_err:  # noqa: BLE001
                logger.debug(f"Auto-repair flotte démo ignoré : {rep_err}")

        sanitized = [_sanitize_cosmos_doc(doc) for doc in items]
        return {"status": "success", "count": len(sanitized), "trucks": sanitized}
    except exceptions.CosmosHttpResponseError as e:
        logger.error(f"Erreur lecture /api/fleet Cosmos DB : {e}")
        raise HTTPException(
            status_code=500, detail="Erreur interne lors de la lecture de la flotte."
        ) from e


@app.post("/api/fleet/resolve-cosmos")
def resolve_truck_in_cosmos(
    payload: HitlResolvePayload,
    user: dict[str, Any] = Depends(_require_approver_user),  # noqa: B008
):
    """Endpoint de compatibilité idempotent sécurisé (évite tout doublon si déjà résolu par /api/hitl/resolve)."""
    _ = user
    if not container or not payload.truck_id:
        return {"status": "ignored"}

    now_dt = datetime.now(UTC)
    now_iso = now_dt.isoformat()
    now_epoch = now_dt.timestamp()
    clean_tid = str(payload.truck_id).strip().upper()

    def _close_related_hitl_subdocs(canonical_id: str) -> None:
        sub_docs = list(
            container.query_items(
                query=(
                    "SELECT * FROM c WHERE UPPER(c.truck_id) = @tid "
                    "AND NOT STARTSWITH(c.id, 'HIST-') "
                    "AND NOT STARTSWITH(c.id, 'SYSTEM') "
                    "AND ("
                    "c.type = 'hitl_arbitration' "
                    "OR STARTSWITH(UPPER(c.id), 'HITL_') "
                    "OR STARTSWITH(UPPER(c.id), 'HITL-') "
                    "OR STARTSWITH(UPPER(c.id), 'EVT-') "
                    "OR c.requires_human = true "
                    "OR c.requires_hitl = true"
                    ")"
                ),
                parameters=[{"name": "@tid", "value": clean_tid}],
                enable_cross_partition_query=True,
            )
        )
        for sub in sub_docs:
            sub_id = str(sub.get("id") or "").strip()
            if not sub_id or sub_id == canonical_id:
                continue
            if sub.get("type") == "hitl_arbitration":
                sub["status"] = "RESOLVED"
                sub["requires_human"] = False
                sub["requires_hitl"] = False
                sub["hitl_resolved"] = True
                sub["hitl_resolved_at_epoch"] = now_epoch
                sub["operator_choice"] = payload.choice
                sub["resolved_at"] = now_iso
                sub.setdefault("ttl", 86400)
                container.upsert_item(sub)
            elif sub_id.upper().startswith(("EVT-", "HITL-", "HITL_")):
                try:
                    container.delete_item(item=sub_id, partition_key=sub_id)
                except exceptions.CosmosHttpResponseError:
                    sub["requires_human"] = False
                    sub["requires_hitl"] = False
                    sub["hitl_resolved"] = True
                    sub["status"] = "RESOLVED"
                    sub["ttl"] = 3600
                    container.upsert_item(sub)
            else:
                sub["requires_human"] = False
                sub["requires_hitl"] = False
                sub["hitl_resolved"] = True
                sub["hitl_resolved_at_epoch"] = now_epoch
                sub["status"] = "RESOLVED"
                container.upsert_item(sub)

    try:
        doc = _read_item_safe(payload.truck_id, payload.truck_id) or _read_item_safe(
            clean_tid, clean_tid
        )
        if not doc:
            _close_related_hitl_subdocs("")
            return {"status": "not_found"}

        canonical_id = str(doc.get("id") or payload.truck_id).strip()

        # Idempotence : si /api/hitl/resolve a déjà clôturé le dossier, nettoyer les sous-tickets éventuels sans dupliquer l'audit
        if bool(doc.get("hitl_resolved")) and not bool(
            doc.get("requires_human") or doc.get("requires_hitl")
        ):
            _close_related_hitl_subdocs(canonical_id)
            return {"status": "already_resolved", "truck_id": payload.truck_id}

        original_delay = int(doc.get("delay_minutes") or doc.get("delay") or 0)
        original_cost = float(doc.get("cost_eur") or doc.get("cost") or 0.0)
        original_prio = int(doc.get("priority") or 1)
        default_model = (
            os.getenv("AZURE_OPENAI_DEPLOYMENT_NAME")
            or os.getenv("AZURE_OPENAI_DEPLOYMENT")
            or DEFAULT_LLM_DEPLOYMENT
        )
        model_used = str(doc.get("model_name") or default_model)
        if model_used in {"rules-engine-0-token", "Filtre local (0 token)"}:
            model_used = default_model

        p_tok = max(0, int(doc.get("prompt_tokens") or 0))
        c_tok = max(0, int(doc.get("completion_tokens") or 0))
        t_tok = int(doc.get("total_tokens") or (p_tok + c_tok))

        preserved_summary = str(
            doc.get("decision")
            or doc.get("arbitration_summary")
            or f"Dossier résolu manuellement ({payload.choice})."
        )
        doc["requires_human"] = False
        doc["requires_hitl"] = False
        doc["hitl_resolved"] = True
        doc["hitl_event_id"] = ""
        doc["event_id"] = ""
        doc["hitl_resolved_at"] = now_iso
        doc["hitl_resolved_at_epoch"] = now_epoch
        doc["status"] = "RESOLVED"
        doc["delay_minutes"] = 0
        doc["delay"] = 0
        doc["cost_eur"] = 0.0
        doc["cost"] = 0.0
        doc["effective_cost_eur"] = 0.0
        doc["incident_reason"] = "RAS"
        doc["incident"] = "RAS"
        doc["driver_voice_transcript"] = ""
        doc["warehouse_text_note"] = ""
        doc["decision"] = preserved_summary
        doc["arbitration_summary"] = preserved_summary
        doc["human_choice"] = payload.choice
        doc["last_signal_at"] = now_iso
        doc["timestamp"] = now_iso
        container.upsert_item(doc)

        _close_related_hitl_subdocs(canonical_id)

        hist_id = f"HIST-HITL-{uuid.uuid4().hex[:10]}"
        hist_doc = {
            "id": hist_id,
            "truck_id": payload.truck_id,
            "type": "HISTORY_HITL",
            "choice": payload.choice,
            "decision": preserved_summary,
            "decision_summary": preserved_summary,
            "delay": original_delay,
            "delay_minutes": original_delay,
            "cost": original_cost,
            "cost_eur": original_cost,
            "priority": original_prio,
            "license_plate": doc.get("license_plate", ""),
            "driver_token": doc.get("driver_token", ""),
            "axis": doc.get("axis", ""),
            "model_name": model_used,
            "prompt_tokens": p_tok,
            "completion_tokens": c_tok,
            "total_tokens": t_tok,
            "requires_hitl": True,
            "resolved_at": now_iso,
            "iso_time": now_iso,
            "timestamp": now_iso,
            "ttl": 7776000,
        }
        container.upsert_item(hist_doc)

        return {"status": "resolved", "truck_id": payload.truck_id}
    except exceptions.CosmosHttpResponseError:
        return {"status": "not_found"}


@app.post("/api/usage/log")
def log_usage_cosmos(
    payload: UsageLogPayload,
    user: dict[str, Any] = Depends(_require_admin_user),  # noqa: B008
):
    _ = user
    if str(os.getenv("ALLOW_CLIENT_USAGE_LOG", "false")).lower() != "true":
        raise HTTPException(
            status_code=403,
            detail="Journalisation EU AI Act réservée aux invocations LLM exécutées côté serveur.",
        )
    if not container:
        return {"status": "disconnected"}
    try:
        doc = payload.model_dump()
        p_tok = max(0, int(doc.get("prompt_tokens") or 0))
        c_tok = max(0, int(doc.get("completion_tokens") or 0))
        doc["prompt_tokens"] = p_tok
        doc["completion_tokens"] = c_tok
        doc["total_tokens"] = int(doc.get("total_tokens") or (p_tok + c_tok))
        doc["id"] = f"HIST-USAGE-{uuid.uuid4().hex[:10]}"
        doc["type"] = "HISTORY_USAGE"
        doc["ttl"] = 7776000
        if not doc.get("iso_time"):
            doc["iso_time"] = datetime.now(UTC).isoformat()
        container.upsert_item(doc)
        return {"status": "ok"}
    except Exception as e:  # noqa: BLE001
        logger.error(f"Erreur /api/usage/log : {e}")
        return {"status": "error", "detail": "Échec d'enregistrement de l'usage IA."}


@app.post("/api/ai-toggle")
def toggle_ai_analysis(
    payload: AiTogglePayload,
    user: dict[str, Any] = Depends(_require_admin_user),  # noqa: B008
):
    """Met à jour atomiquement SYSTEM_HEARTBEAT sans jamais écraser les autres paramètres système."""
    operator = str(
        user.get("preferred_username")
        or user.get("email")
        or user.get("oid")
        or "admin"
    )
    existing_doc = _read_item_safe("SYSTEM_HEARTBEAT", "SYSTEM_HEARTBEAT") or {}
    allowed = (
        [p for p in payload.allowed_priorities if p in {1, 2, 3}]
        if payload.allowed_priorities is not None
        else existing_doc.get("allowed_priorities", [1, 2, 3])
    )
    try:
        merged = _upsert_system_heartbeat_sync(
            {
                "last_seen_epoch": datetime.now(UTC).timestamp(),
                "ai_enabled": payload.enabled,
                "allowed_priorities": allowed,
                "ai_toggled_by": operator,
            }
        )
        return {
            "status": "ok",
            "ai_enabled": bool(merged.get("ai_enabled", payload.enabled)),
            "allowed_priorities": merged.get("allowed_priorities", allowed),
        }
    except exceptions.CosmosHttpResponseError as e:
        logger.error(f"Erreur /api/ai-toggle : {e}")
        raise HTTPException(
            status_code=500, detail="Erreur lors de la mise à jour de l'état IA."
        ) from e


def _invalidate_in_memory_domain_caches(updated_doc: dict[str, Any]) -> None:
    """Synchronise ou invalide les éventuels caches mémoire DOMAIN_PROFILE (api.routes / state_store)."""
    routes_mod = sys.modules.get("api.routes")
    if routes_mod is not None:
        for attr_name in (
            "_DOMAIN_STATE",
            "_DOMAIN_CACHE",
            "_DOMAIN_PROFILE_CACHE",
        ):
            cache_obj = getattr(routes_mod, attr_name, None)
            if isinstance(cache_obj, dict):
                if "last_check" in cache_obj:
                    cache_obj["last_check"] = 0.0
                if "ts" in cache_obj:
                    cache_obj["ts"] = 0.0
                if "expires_at" in cache_obj:
                    cache_obj["expires_at"] = 0.0
                if "profile" in cache_obj:
                    cache_obj["profile"] = None

    store_mod = sys.modules.get("state_store")
    if store_mod is not None:
        getter = getattr(store_mod, "get_state_store", None)
        if callable(getter):
            try:
                st = getter()
                if isinstance(getattr(st, "domain_profile", None), dict):
                    st.domain_profile["depots"] = list(updated_doc.get("depots") or [])
            except Exception as exc:  # noqa: BLE001
                logger.debug("Invalidation du cache state_store ignorée : %s", exc)


@app.post("/api/depots/bulk")
def bulk_upsert_depots_sla(
    payload: DepotsBulkUpsertPayload,
    user: dict[str, Any] = Depends(_require_admin_user),  # noqa: B008
):
    """
    Upsert atomique en masse du référentiel des dépôts & contrats SLA dans DOMAIN_PROFILE (Cosmos DB).
    Réservé aux administrateurs authentifiés via Microsoft Entra ID (_require_admin_user).
    """
    if not container:
        _init_cosmos_container()
    if not container:
        raise HTTPException(
            status_code=503, detail="Service de persistance indisponible."
        )

    operator = str(
        user.get("preferred_username")
        or user.get("email")
        or user.get("oid")
        or "admin"
    )

    doc = _read_item_safe("DOMAIN_PROFILE", "DOMAIN_PROFILE") or {}
    if not isinstance(doc, dict):
        doc = {}

    doc["id"] = "DOMAIN_PROFILE"
    doc["truck_id"] = str(doc.get("truck_id") or "DOMAIN_PROFILE")
    active_domain_key = str(doc.get("domain_key") or payload.domain_key).strip().upper()
    doc["domain_key"] = active_domain_key

    sla_matrix = doc.get("sla_matrix") if isinstance(doc.get("sla_matrix"), dict) else {}

    raw_existing = doc.get("depots") if isinstance(doc.get("depots"), list) else []
    merged_by_id: dict[str, dict[str, Any]] = {}
    ordered_ids: list[str] = []

    for dep in raw_existing:
        if not isinstance(dep, dict):
            continue
        dep_id = str(dep.get("id") or dep.get("id_depot") or "").strip().upper()
        if not dep_id:
            continue
        if dep_id not in merged_by_id:
            ordered_ids.append(dep_id)
        merged_by_id[dep_id] = dict(dep)

    created = 0
    updated = 0

    for item in payload.depots:
        prio_num = _PRIO_CODE_TO_INT[item.priorite_defaut]
        prev = merged_by_id.get(item.id_depot)
        if prev is not None:
            updated += 1
        else:
            created += 1
            ordered_ids.append(item.id_depot)

        tier_cfg = sla_matrix.get(str(prio_num))
        tier_fixed = (
            float(tier_cfg["fixed"])
            if isinstance(tier_cfg, dict) and tier_cfg.get("fixed") is not None
            else _DEFAULT_FIXED_PENALTY_BY_PRIO.get(prio_num, 150.0)
        )
        prev_fixed = (prev or {}).get("fixed_penalty")
        fixed_penalty = float(prev_fixed) if prev_fixed is not None else tier_fixed

        merged_by_id[item.id_depot] = {
            "id": item.id_depot,
            "name": item.nom_site,
            "lat": round(float(item.latitude), 6),
            "lng": round(float(item.longitude), 6),
            "priority": prio_num,
            "tolerance": int(item.tolerance_min),
            "per_min": round(float(item.penalite_min_eur), 2),
            "tolerance_min": int(item.tolerance_min),
            "penalty_per_min": round(float(item.penalite_min_eur), 2),
            "fixed_penalty": round(fixed_penalty, 2),
        }

    final_depots = [merged_by_id[k] for k in ordered_ids if k in merged_by_id]
    now_dt = datetime.now(UTC)
    doc["depots"] = final_depots
    doc["updated_at"] = now_dt.isoformat()
    doc["updated_at_epoch"] = int(now_dt.timestamp())
    doc["updated_by"] = operator

    try:
        container.upsert_item(doc)
        _invalidate_in_memory_domain_caches(doc)
    except exceptions.CosmosHttpResponseError as e:
        logger.error(f"Erreur Cosmos DB sur /api/depots/bulk : {e}")
        raise HTTPException(
            status_code=500,
            detail="Erreur lors de l'enregistrement en masse des dépôts dans Cosmos DB.",
        ) from e

    logger.info(
        "📦 [IMPORT CSV DÉPÔTS] Domaine=%s | Opérateur=%s | %d créé(s), %d mis à jour (total=%d).",
        active_domain_key,
        operator,
        created,
        updated,
        len(final_depots),
    )

    return {
        "status": "ok",
        "domain_key": active_domain_key,
        "created": created,
        "updated": updated,
        "total": len(final_depots),
        "depots": final_depots,
    }


@app.get("/api/auth-config")
def get_auth_config():
    from fastapi.responses import JSONResponse

    live_cid = (
        str(os.getenv("ENTRA_CLIENT_ID") or ENTRA_CLIENT_ID or "").strip() or None
    )
    live_tid = (
        str(os.getenv("ENTRA_TENANT_ID") or ENTRA_TENANT_ID or "").strip() or None
    )
    return JSONResponse(
        {
            "clientId": live_cid,
            "authority": f"https://login.microsoftonline.com/{live_tid}"
            if live_tid
            else None,
        },
        headers={"Cache-Control": "no-store, no-cache, must-revalidate"},
    )


_RESERVED_DOC_PREFIXES = (
    "SYSTEM",
    "RBAC",
    "HIST-",
    "ROUTE-CACHE",
    "DOMAIN_PROFILE",
    "FINOPS_GLOBAL_CHOICE",
)


class DeletedVehiclesRestorePayload(BaseModel):
    truck_id: str | None = None
    clear_all: bool = False


class SimCadencePayload(BaseModel):
    sim_hitl_interval_sec: float = Field(default=120.0, ge=0.0, le=7200.0)
    sim_auto_interval_sec: float = Field(default=120.0, ge=0.0, le=3600.0)
    sim_max_open_hitl: int = Field(default=0, ge=0, le=30)
    sim_total_events_paused: bool = Field(default=False)


@app.delete("/api/fleet/{truck_id}")
def delete_fleet_vehicle(
    truck_id: str,
    user: dict[str, Any] = Depends(_require_approver_user),  # noqa: B008
):
    if not container:
        _init_cosmos_container()
    if not container:
        raise HTTPException(
            status_code=503, detail="Service de persistance indisponible."
        )

    raw_id = str(truck_id or "").strip()
    clean_id = raw_id.upper()
    if not clean_id or clean_id.startswith(_RESERVED_DOC_PREFIXES):
        raise HTTPException(
            status_code=400, detail="Identifiant de véhicule invalide ou protégé."
        )

    operator = str(
        user.get("preferred_username")
        or user.get("email")
        or user.get("oid")
        or "operator"
    )
    now_iso = datetime.now(UTC).isoformat()
    deleted_docs = 0

    try:
        for candidate_id in {clean_id, raw_id}:
            try:
                container.delete_item(item=candidate_id, partition_key=candidate_id)
                deleted_docs += 1
            except exceptions.CosmosResourceNotFoundError:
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
            doc_id = str(doc.get("id") or "").strip()
            if doc_id:
                try:
                    container.delete_item(item=doc_id, partition_key=doc_id)
                    deleted_docs += 1
                except exceptions.CosmosResourceNotFoundError:
                    pass

        reg_id = "SYSTEM_DELETED_VEHICLES"
        reg = _read_item_safe(reg_id, reg_id)
        if not isinstance(reg, dict):
            reg = {
                "id": reg_id,
                "truck_id": reg_id,
                "type": "system_config",
                "deleted_ids": [],
                "deleted_at": {},
            }

        deleted_set = {
            str(x).strip().upper()
            for x in (reg.get("deleted_ids") or [])
            if str(x or "").strip()
        }
        deleted_set.add(clean_id)
        deleted_at = (
            dict(reg.get("deleted_at"))
            if isinstance(reg.get("deleted_at"), dict)
            else {}
        )
        deleted_at[clean_id] = now_iso

        reg["id"] = reg_id
        reg["truck_id"] = reg_id
        reg["type"] = "system_config"
        reg["deleted_ids"] = sorted(deleted_set)
        reg["deleted_at"] = deleted_at
        reg["updated_at"] = now_iso
        reg["updated_by"] = operator
        container.upsert_item(reg)

        return {
            "status": "deleted",
            "truck_id": clean_id,
            "deleted_docs": deleted_docs,
        }
    except exceptions.CosmosHttpResponseError as e:
        logger.error(f"Erreur Cosmos DB sur DELETE /api/fleet/{clean_id} : {e}")
        raise HTTPException(
            status_code=500,
            detail="Erreur lors de la suppression du véhicule dans Cosmos DB.",
        ) from e


@app.post("/api/fleet/deleted/restore")
def restore_deleted_fleet_registry(
    payload: DeletedVehiclesRestorePayload,
    user: dict[str, Any] = Depends(_require_approver_user),  # noqa: B008
):
    _ = user
    if not container:
        _init_cosmos_container()
    if not container:
        return {"status": "disconnected"}

    reg_id = "SYSTEM_DELETED_VEHICLES"
    reg = _read_item_safe(reg_id, reg_id)
    if not isinstance(reg, dict):
        return {"status": "ok", "deleted_ids": []}

    if payload.clear_all or not payload.truck_id:
        reg["deleted_ids"] = []
        reg["deleted_at"] = {}
    else:
        clean_id = str(payload.truck_id).strip().upper()
        reg["deleted_ids"] = [
            x
            for x in (reg.get("deleted_ids") or [])
            if str(x).strip().upper() != clean_id
        ]
        if isinstance(reg.get("deleted_at"), dict):
            reg["deleted_at"].pop(clean_id, None)

    reg["updated_at"] = datetime.now(UTC).isoformat()
    container.upsert_item(reg)
    return {"status": "ok", "deleted_ids": reg.get("deleted_ids", [])}


@app.post("/api/settings/sim-cadence")
def update_simulator_cadence_settings(
    payload: SimCadencePayload,
    user: dict[str, Any] = Depends(_require_admin_user),  # noqa: B008
):
    if not container:
        _init_cosmos_container()
    if not container:
        raise HTTPException(
            status_code=503, detail="Service de persistance indisponible."
        )

    operator = str(
        user.get("preferred_username")
        or user.get("email")
        or user.get("oid")
        or "admin"
    )
    now_dt = datetime.now(UTC)

    doc = _read_item_safe("DOMAIN_PROFILE", "DOMAIN_PROFILE") or {}
    if not isinstance(doc, dict):
        doc = {}

    doc["id"] = "DOMAIN_PROFILE"
    doc["truck_id"] = str(doc.get("truck_id") or "DOMAIN_PROFILE")

    fin_rules = (
        dict(doc.get("finops_rules"))
        if isinstance(doc.get("finops_rules"), dict)
        else {}
    )
    fin_rules["sim_hitl_interval_sec"] = float(payload.sim_hitl_interval_sec)
    fin_rules["sim_auto_interval_sec"] = float(payload.sim_auto_interval_sec)
    fin_rules["sim_max_open_hitl"] = int(payload.sim_max_open_hitl)
    fin_rules["sim_total_events_paused"] = bool(payload.sim_total_events_paused)

    doc["finops_rules"] = fin_rules
    doc["sim_hitl_interval_sec"] = float(payload.sim_hitl_interval_sec)
    doc["sim_auto_interval_sec"] = float(payload.sim_auto_interval_sec)
    doc["sim_max_open_hitl"] = int(payload.sim_max_open_hitl)
    doc["sim_total_events_paused"] = bool(payload.sim_total_events_paused)
    doc["updated_at"] = now_dt.isoformat()
    doc["updated_at_epoch"] = int(now_dt.timestamp())
    doc["updated_by"] = operator

    container.upsert_item(doc)
    _invalidate_in_memory_domain_caches(doc)
    return {
        "status": "ok",
        "sim_hitl_interval_sec": doc["sim_hitl_interval_sec"],
        "sim_auto_interval_sec": doc["sim_auto_interval_sec"],
        "sim_max_open_hitl": doc["sim_max_open_hitl"],
        "sim_total_events_paused": doc["sim_total_events_paused"],
    }
