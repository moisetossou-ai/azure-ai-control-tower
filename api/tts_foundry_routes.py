"""
Routeur FastAPI — Synthèse Vocale LLM Dynamique & Auto-Détection Azure AI Foundry
(compatible tts 001, tts-hd 001 et gpt-4o-mini-tts) avec :
- Auto-découverte ARM (0 token / 0 RPM) + sonde vocale active (/api/tts/auto-select)
- Sélection automatique par défaut de la voix la plus dynamique disponible (nova / coral)
- Contrôle de cadence (speed = 1.00x / 1X par défaut) + nettoyage prosodique anti-pauses
- Suppression du double appel HTTP 400 sur les déploiements tts / tts-hd
- Cache FinOps SHA-256 et registre RGPD / EU AI Act (Cosmos DB HISTORY_USAGE).
"""

from __future__ import annotations

import asyncio
import base64
import datetime as _dt
import hashlib
import json
import logging
import math
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import OrderedDict
from datetime import datetime, timedelta
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field

UTC = getattr(_dt, "UTC", None) or _dt.timezone(timedelta(0))
logger = logging.getLogger(__name__)
router = APIRouter(tags=["Foundry LLM TTS & Conformite Vocale"])

DEFAULT_TTS_DEPLOYMENT = (
    os.getenv("AZURE_OPENAI_TTS_DEPLOYMENT")
    or os.getenv("AZURE_OPENAI_TTS_MODEL")
    or "journal-tts-mini"
).strip()
DEFAULT_TTS_MODEL_NAME = "gpt-4o-mini-tts"
DEFAULT_TTS_API_VERSION = (
    os.getenv("AZURE_OPENAI_TTS_API_VERSION") or "2025-03-01-preview"
).strip()
DEFAULT_DYNAMIC_SPEED = float(os.getenv("AZURE_OPENAI_TTS_SPEED", "1.0"))

# Voix supportées par famille de modèle, classées de la plus dynamique à la plus posée
STANDARD_TTS_VOICES_ORDERED: tuple[str, ...] = (
    "nova",
    "shimmer",
    "alloy",
    "echo",
    "fable",
    "onyx",
)
GPT4O_MINI_TTS_VOICES_ORDERED: tuple[str, ...] = (
    "nova",
    "coral",
    "sage",
    "alloy",
    "shimmer",
    "ash",
    "echo",
    "verse",
    "fable",
    "ballad",
    "onyx",
)
STANDARD_TTS_VOICE_SET = set(STANDARD_TTS_VOICES_ORDERED)
ALLOWED_TTS_VOICES = set(GPT4O_MINI_TTS_VOICES_ORDERED)

VOICE_CATALOG_META: dict[str, dict[str, Any]] = {
    "nova": {
        "id": "nova",
        "label": "Nova (Dynamique & Vive)",
        "style": "dynamique",
        "standard_compatible": True,
    },
    "coral": {
        "id": "coral",
        "label": "Coral (Dynamique & Chaleureuse)",
        "style": "dynamique",
        "standard_compatible": False,
    },
    "shimmer": {
        "id": "shimmer",
        "label": "Shimmer (Claire & Énergique)",
        "style": "dynamique",
        "standard_compatible": True,
    },
    "alloy": {
        "id": "alloy",
        "label": "Alloy (Vive & Neutre Exploitation)",
        "style": "neutre_rapide",
        "standard_compatible": True,
    },
    "echo": {
        "id": "echo",
        "label": "Echo (Tonique & Fluide)",
        "style": "fluide",
        "standard_compatible": True,
    },
    "sage": {
        "id": "sage",
        "label": "Sage (Posée & Naturelle)",
        "style": "pose",
        "standard_compatible": False,
    },
    "fable": {
        "id": "fable",
        "label": "Fable (Expressive)",
        "style": "expressif",
        "standard_compatible": True,
    },
    "ash": {
        "id": "ash",
        "label": "Ash (Calme & Précise)",
        "style": "calme",
        "standard_compatible": False,
    },
    "verse": {
        "id": "verse",
        "label": "Verse (Articulée)",
        "style": "articule",
        "standard_compatible": False,
    },
    "ballad": {
        "id": "ballad",
        "label": "Ballad (Douce)",
        "style": "doux",
        "standard_compatible": False,
    },
    "onyx": {
        "id": "onyx",
        "label": "Onyx (Grave & Profond)",
        "style": "grave",
        "standard_compatible": True,
    },
}

# Repli automatique sans erreur HTTP 400 lorsqu'une voix gpt-4o-mini-tts est appelée sur tts / tts-hd (001)
VOICE_COMPAT_FALLBACK_STANDARD: dict[str, str] = {
    "coral": "nova",
    "sage": "nova",
    "ash": "alloy",
    "verse": "echo",
    "ballad": "fable",
}

DEFAULT_TTS_INSTRUCTIONS = (
    "Voix francaise dynamique, vive et professionnelle de regulateur transport et logistique. "
    "Debit fluide, energique, clair et sans temps mort."
)

# Cache LRU FinOps en mémoire (évite toute double facturation sur réécoute d'une alerte)
_TTS_AUDIO_LRU_CACHE: OrderedDict[str, dict[str, Any]] = OrderedDict()
_TTS_CACHE_MAX_ITEMS = 128

# Cache mémoire des capacités détectées par déploiement (évite tout appel HTTP 400 inutile)
_DEPLOYMENT_CAPABILITY_CACHE: dict[str, dict[str, Any]] = {}
_ARM_DISCOVERY_CACHE: dict[str, Any] = {"checked_at": 0.0, "data": None}
_ARM_CACHE_TTL_SECONDS = 300.0

# Filtrage déterministe RGPD Art. 5 & 25 (Minimisation & Pseudonymisation avant appel vocal IA)
_EMAIL_RX = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
_PHONE_RX = re.compile(r"(?:(?:\+|00)33[\s.-]*|0)[1-9](?:[\s.-]*\d{2}){4}\b")
_NAMED_DRIVER_RX = re.compile(
    r"\b(?:chauffeur|conducteur|conductrice|op[ée]rateur|op[ée]ratrice|"
    r"monsieur|madame|m\.|mme|je\s+m['’]appelle)\s+"
    r"([A-ZÉÈÊËÀÂÎÏÔÙÛÇ][a-zéèêëàâîïôùûç-]+(?:\s+[A-ZÉÈÊËÀÂÎÏÔÙÛÇ][A-Za-zÉÈÊËÀÂÎÏÔÙÛÇéèêëàâîïôùûç-]+){0,2})"
)


class JournalTtsRequest(BaseModel):
    text: str = Field(..., min_length=1, max_length=3500)
    truck_id: str = Field(default="JOURNAL-AUDIO", max_length=64)
    driver_token: str = Field(default="DRV-ANON", max_length=64)
    axis: str = Field(default="", max_length=160)
    warehouse_id: str = Field(default="WH-GEN", max_length=64)
    priority: int = Field(default=1, ge=1, le=3)
    delay_minutes: int = Field(default=0, ge=0, le=5000)
    cost_eur: float = Field(default=0.0, ge=0.0)
    incident_reason: str = Field(
        default="Synthese vocale Journal d'Activite", max_length=300
    )
    domain_key: str = Field(default="FRET", max_length=40)
    voice: str = Field(default="nova", max_length=32)
    speed: float = Field(default=DEFAULT_DYNAMIC_SPEED, ge=0.65, le=2.0)
    deployment_name: str = Field(default="", max_length=120)
    force_test: bool = False


class DeployTtsModelRequest(BaseModel):
    deployment_name: str = Field(default="journal-tts-mini", max_length=120)
    capacity_k_tpm: int = Field(default=10, ge=1, le=100)


class AutoSelectTtsVoiceRequest(BaseModel):
    deployment_name: str = Field(default="", max_length=120)
    preferred_speed: float = Field(default=DEFAULT_DYNAMIC_SPEED, ge=0.75, le=1.75)
    synthesize_sample: bool = True
    persist_default: bool = True


def _clamp_tts_speed(raw_speed: Any) -> float:
    try:
        val = float(raw_speed)
    except (TypeError, ValueError):
        val = DEFAULT_DYNAMIC_SPEED
    return round(min(2.0, max(0.65, val)), 2)


def _profile_for_model_name(
    model_name: str,
    deployment_name: str,
    model_version: str = "",
    sku_name: str = "",
    rpm_limit: float | None = None,
) -> dict[str, Any]:
    m_low = str(model_name or "").strip().lower()
    is_gpt4o_tts = "gpt-4o" in m_low and "tts" in m_low
    voices = (
        list(GPT4O_MINI_TTS_VOICES_ORDERED)
        if is_gpt4o_tts
        else list(STANDARD_TTS_VOICES_ORDERED)
    )
    rec_voice = "nova"
    rec_speed = 1.0
    resolved_model = model_name.strip() if model_name.strip() else ("gpt-4o-mini-tts" if is_gpt4o_tts else "tts")
    return {
        "deployment_name": deployment_name,
        "model_name": resolved_model,
        "model_version": model_version,
        "sku_name": sku_name,
        "rpm_limit": rpm_limit,
        "supports_instructions": is_gpt4o_tts,
        "supports_speed": True,
        "supported_voices": voices,
        "recommended_voice": rec_voice,
        "recommended_speed": rec_speed,
        "voice_catalog": [
            {
                **VOICE_CATALOG_META[v],
                "supported": v in voices,
                "recommended": v == rec_voice,
            }
            for v in GPT4O_MINI_TTS_VOICES_ORDERED
        ],
    }


def _resolve_compatible_voice(requested_voice: str, supports_instructions: bool) -> str:
    clean_v = str(requested_voice or "").strip().lower()
    if supports_instructions:
        return clean_v if clean_v in ALLOWED_TTS_VOICES else "nova"
    if clean_v in STANDARD_TTS_VOICE_SET:
        return clean_v
    if clean_v in VOICE_COMPAT_FALLBACK_STANDARD:
        return VOICE_COMPAT_FALLBACK_STANDARD[clean_v]
    return "nova"


def _optimize_prosody_for_dynamic_speech(text: str) -> str:
    """Élimine les symboles visuels qui provoquent de longues pauses robotiques dans le moteur TTS."""
    out = str(text or "").strip()
    out = re.sub(r"\s*[•|]\s*", ", ", out)
    out = re.sub(r"\s*[—–]+\s*", ", ", out)
    out = re.sub(r"\s*->\s*", " vers ", out)
    out = re.sub(r",\s*,+", ", ", out)
    out = re.sub(r"\s{2,}", " ", out)
    return out.strip()


async def _verify_authenticated_request(request: Request) -> dict[str, Any]:
    """Valide le jeton Entra ID via le mécanisme Zero-Trust existant de l'application."""
    auth_header = request.headers.get("Authorization") or ""
    try:
        from core import security as core_sec  # type: ignore[import-not-found]

        for fn_name in ("verify_jwt_token", "decode_and_validate_token"):
            fn = getattr(core_sec, fn_name, None)
            if callable(fn) and auth_header.lower().startswith("bearer "):
                raw_tok = auth_header.split(" ", 1)[1].strip()
                res = fn(raw_tok)
                if asyncio.iscoroutine(res):
                    res = await res
                if isinstance(res, dict):
                    return res
    except Exception as exc:  # noqa: BLE001
        logger.debug("Verification JWT core.security ignoree : %s", exc)

    entra_client_id = (os.getenv("ENTRA_CLIENT_ID") or "").strip()
    if entra_client_id and not auth_header.lower().startswith("bearer "):
        raise HTTPException(
            status_code=401,
            detail="Authentification Microsoft Entra ID requise pour la synthese vocale IA.",
        )
    return {"authenticated": True}


def _get_cosmos_container_safe() -> Any | None:
    main_mod = sys.modules.get("main")
    if main_mod is not None:
        init_fn = getattr(main_mod, "_init_cosmos_container", None)
        if callable(init_fn) and getattr(main_mod, "container", None) is None:
            try:
                init_fn()
            except Exception as exc:  # noqa: BLE001
                logger.debug("Initialisation Cosmos via main ignoree : %s", exc)
        cont = getattr(main_mod, "container", None)
        if cont is not None:
            return cont

    try:
        from api import routes as api_routes  # type: ignore[import-not-found]

        get_c = getattr(api_routes, "_get_cosmos_container", None)
        if callable(get_c):
            return get_c()
    except Exception as exc:  # noqa: BLE001
        logger.debug("Recuperation conteneur via api.routes ignoree : %s", exc)
    return None


def _read_domain_profile_tts_settings_sync() -> dict[str, Any]:
    container = _get_cosmos_container_safe()
    doc: dict[str, Any] = {}
    if container is not None:
        try:
            doc = (
                container.read_item(
                    item="DOMAIN_PROFILE", partition_key="DOMAIN_PROFILE"
                )
                or {}
            )
        except Exception:  # noqa: BLE001
            doc = {}
    fin = doc.get("finops_rules") if isinstance(doc.get("finops_rules"), dict) else {}
    enabled_raw = fin.get("llm_tts_enabled", doc.get("llm_tts_enabled", True))
    enabled = enabled_raw is not False and str(enabled_raw).lower() not in {
        "false",
        "0",
        "off",
    }
    dep = (
        str(
            fin.get("llm_tts_deployment")
            or doc.get("llm_tts_deployment")
            or DEFAULT_TTS_DEPLOYMENT
        ).strip()
        or DEFAULT_TTS_DEPLOYMENT
    )
    raw_saved_voice = str(fin.get("llm_tts_voice") or doc.get("llm_tts_voice") or "").lower().strip()
    voice = raw_saved_voice if raw_saved_voice in ALLOWED_TTS_VOICES else "nova"
    speed = _clamp_tts_speed(fin.get("llm_tts_speed", doc.get("llm_tts_speed", DEFAULT_DYNAMIC_SPEED)))
    user_locked = bool(fin.get("llm_tts_voice_user_locked", False))
    return {
        "llm_tts_enabled": enabled,
        "llm_tts_deployment": dep,
        "llm_tts_voice": voice,
        "raw_saved_voice": raw_saved_voice,
        "llm_tts_speed": speed,
        "llm_tts_voice_user_locked": user_locked,
        "domain_key": str(doc.get("domain_key") or "FRET").upper().strip(),
    }


def _persist_tts_defaults_to_cosmos_sync(
    *,
    deployment_name: str,
    voice: str,
    speed: float,
    model_name: str = "",
) -> bool:
    container = _get_cosmos_container_safe()
    if container is None:
        return False
    try:
        try:
            doc = (
                container.read_item(
                    item="DOMAIN_PROFILE", partition_key="DOMAIN_PROFILE"
                )
                or {}
            )
        except Exception:  # noqa: BLE001
            doc = {"id": "DOMAIN_PROFILE", "domain_key": "FRET"}
        fin = dict(doc.get("finops_rules")) if isinstance(doc.get("finops_rules"), dict) else {}
        fin["llm_tts_deployment"] = deployment_name
        fin["llm_tts_voice"] = voice
        fin["llm_tts_speed"] = _clamp_tts_speed(speed)
        if model_name:
            fin["llm_tts_model_detected"] = model_name
        doc["id"] = "DOMAIN_PROFILE"
        doc["finops_rules"] = fin
        container.upsert_item(doc)
        return True
    except Exception as exc:  # noqa: BLE001
        logger.debug("Persistance defauts TTS Cosmos ignoree : %s", exc)
        return False


def scrub_pii_for_voice_rgpd(
    raw_text: str, driver_token: str = "DRV-ANON"
) -> tuple[str, int]:
    """Minimisation RGPD Art. 5 & 25 avant envoi au modèle vocal."""
    safe_drv = (
        driver_token.strip().upper()
        if driver_token and driver_token.strip() and driver_token.strip() != "--"
        else "DRV-ANON"
    )
    text = str(raw_text or "").strip()
    redacted_count = 0

    text, n_mail = _EMAIL_RX.subn("[EMAIL-MASQUE-RGPD]", text)
    redacted_count += n_mail

    text, n_phone = _PHONE_RX.subn("[TEL-MASQUE-RGPD]", text)
    redacted_count += n_phone

    def _replace_driver_name(match: re.Match[str]) -> str:
        nonlocal redacted_count
        candidate_name = match.group(1).strip()
        if candidate_name.upper().startswith("DRV-"):
            return match.group(0)
        redacted_count += 1
        prefix_word = match.group(0)[: match.start(1) - match.start(0)]
        return f"{prefix_word}{safe_drv}"

    text = _NAMED_DRIVER_RX.sub(_replace_driver_name, text)
    return text, redacted_count


def _estimate_prompt_text_tokens(text: str, instructions: str = "") -> int:
    combined = f"{instructions}\n{text}".strip()
    if not combined:
        return 1
    try:
        import tiktoken  # type: ignore[import-not-found]

        enc = tiktoken.get_encoding("o200k_base")
        return max(1, len(enc.encode(combined)))
    except Exception:  # noqa: BLE001
        return max(1, math.ceil(len(combined.encode()) / 3.8))


def _estimate_mp3_duration_seconds(mp3_bytes: bytes, clean_text: str) -> float:
    if not mp3_bytes:
        return 0.0
    size = len(mp3_bytes)
    offset = 0
    if size >= 10 and mp3_bytes[:3] == b"ID3":
        synchsafe = (
            ((mp3_bytes[6] & 0x7F) << 21)
            | ((mp3_bytes[7] & 0x7F) << 14)
            | ((mp3_bytes[8] & 0x7F) << 7)
            | (mp3_bytes[9] & 0x7F)
        )
        offset = min(size, 10 + synchsafe)

    mpeg1_br = (0, 32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320, 0)
    mpeg2_br = (0, 8, 16, 24, 32, 40, 48, 56, 64, 80, 96, 112, 128, 144, 160, 0)

    scan_limit = min(size - 4, offset + 4096)
    for pos in range(offset, max(offset, scan_limit)):
        b0, b1, b2 = mp3_bytes[pos], mp3_bytes[pos + 1], mp3_bytes[pos + 2]
        if b0 == 0xFF and (b1 & 0xE0) == 0xE0:
            ver_bits = (b1 >> 3) & 0x03
            lay_bits = (b1 >> 1) & 0x03
            br_idx = (b2 >> 4) & 0x0F
            sr_idx = (b2 >> 2) & 0x03
            if ver_bits != 0x01 and lay_bits == 0x01 and 0 < br_idx < 15 and sr_idx < 3:
                kbps = mpeg1_br[br_idx] if ver_bits == 0x03 else mpeg2_br[br_idx]
                if kbps > 0:
                    dur = (max(0, size - pos) * 8.0) / (kbps * 1000.0)
                    if 0.4 <= dur <= 600.0:
                        return round(dur, 2)
                break

    by_bytes = (size * 8.0) / 96000.0
    by_chars = max(1.0, len(clean_text) / 15.5)
    return round(max(0.6, (by_bytes + by_chars) / 2.0), 2)


def _resolve_openai_auth_headers_sync() -> tuple[str, dict[str, str]]:
    endpoint = (
        os.getenv("AZURE_OPENAI_TTS_ENDPOINT")
        or os.getenv("AZURE_OPENAI_ENDPOINT")
        or ""
    ).strip().rstrip("/")
    if not endpoint:
        return "", {}
    api_key = (
        os.getenv("AZURE_OPENAI_TTS_API_KEY")
        or os.getenv("AZURE_OPENAI_API_KEY")
        or ""
    ).strip()
    headers: dict[str, str] = {"Content-Type": "application/json"}
    if api_key and not api_key.startswith("secretref:"):
        headers["api-key"] = api_key
        return endpoint, headers
    try:
        from azure.identity import DefaultAzureCredential

        tok = DefaultAzureCredential().get_token(
            "https://cognitiveservices.azure.com/.default"
        )
        headers["Authorization"] = f"Bearer {tok.token}"
        return endpoint, headers
    except Exception:  # noqa: BLE001
        return endpoint, {}


def _extract_foundry_account_name(endpoint: str) -> str:
    host = (urllib.parse.urlparse(endpoint).hostname or "").strip().lower()
    return host.split(".", 1)[0] if "." in host else ""


def _discover_foundry_tts_deployments_arm_sync(
    preferred_deployment: str = "",
    force_refresh: bool = False,
) -> dict[str, Any] | None:
    """
    Inspecte via Azure ARM (0 token, 0 RPM consommé) les déploiements vocaux réellement actifs
    sur le compte Foundry afin de connaître le modèle exact (tts 001 vs gpt-4o-mini-tts)
    et de sélectionner d'emblée la voix compatible la plus dynamique.
    """
    now = time.monotonic()
    if (
        not force_refresh
        and _ARM_DISCOVERY_CACHE["data"] is not None
        and (now - float(_ARM_DISCOVERY_CACHE["checked_at"])) < _ARM_CACHE_TTL_SECONDS
    ):
        cached = dict(_ARM_DISCOVERY_CACHE["data"])
        if not preferred_deployment or cached.get("deployment_name") == preferred_deployment:
            return cached

    sub_id = (os.getenv("AZURE_SUBSCRIPTION_ID") or "").strip()
    rg_name = (os.getenv("AZURE_RESOURCE_GROUP") or "").strip()
    endpoint = (
        os.getenv("AZURE_OPENAI_TTS_ENDPOINT")
        or os.getenv("AZURE_OPENAI_ENDPOINT")
        or ""
    ).strip()
    acct_name = _extract_foundry_account_name(endpoint)
    if not (sub_id and rg_name and acct_name):
        return None

    try:
        from azure.identity import DefaultAzureCredential

        arm_tok = (
            DefaultAzureCredential()
            .get_token("https://management.azure.com/.default")
            .token
        )
        list_url = (
            f"https://management.azure.com/subscriptions/{sub_id}"
            f"/resourceGroups/{rg_name}/providers/Microsoft.CognitiveServices"
            f"/accounts/{acct_name}/deployments?api-version=2024-10-01"
        )
        req = urllib.request.Request(
            url=list_url,
            headers={
                "Authorization": f"Bearer {arm_tok}",
                "Content-Type": "application/json",
            },
            method="GET",
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            payload = json.loads(resp.read().decode("utf-8", errors="replace"))
    except Exception as exc:  # noqa: BLE001
        logger.debug("Decouverte ARM TTS ignoree : %s", exc)
        return None

    items = payload.get("value") if isinstance(payload, dict) else []
    if not isinstance(items, list):
        return None

    tts_deployments: list[dict[str, Any]] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        dep_n = str(item.get("name") or "").strip()
        props = item.get("properties") if isinstance(item.get("properties"), dict) else {}
        if str(props.get("provisioningState") or "").lower() not in {"succeeded", ""}:
            continue
        mod_obj = props.get("model") if isinstance(props.get("model"), dict) else {}
        mod_name = str(mod_obj.get("name") or "").strip()
        mod_ver = str(mod_obj.get("version") or "").strip()
        caps = props.get("capabilities") if isinstance(props.get("capabilities"), dict) else {}
        is_speech = (
            str(caps.get("audioSpeech") or "").lower() == "true"
            or mod_name.lower() in {"gpt-4o-mini-tts", "gpt-4o-tts", "tts", "tts-hd", "tts-1", "tts-1-hd"}
        )
        if not (dep_n and is_speech):
            continue

        sku_obj = item.get("sku") if isinstance(item.get("sku"), dict) else {}
        sku_name = str(sku_obj.get("name") or "").strip()
        rpm_val: float | None = None
        for rl in props.get("rateLimits") or []:
            if isinstance(rl, dict) and str(rl.get("key") or "") == "request":
                try:
                    rpm_val = float(rl.get("count"))
                except (TypeError, ValueError):
                    pass

        prof = _profile_for_model_name(
            model_name=mod_name,
            deployment_name=dep_n,
            model_version=mod_ver,
            sku_name=sku_name,
            rpm_limit=rpm_val,
        )
        _DEPLOYMENT_CAPABILITY_CACHE[dep_n] = prof
        tts_deployments.append(prof)

    if not tts_deployments:
        _ARM_DISCOVERY_CACHE["checked_at"] = now
        _ARM_DISCOVERY_CACHE["data"] = None
        return None

    chosen: dict[str, Any] | None = None
    pref_clean = str(preferred_deployment or "").strip()
    if pref_clean:
        chosen = next((d for d in tts_deployments if d["deployment_name"] == pref_clean), None)
    if chosen is None:
        chosen = next(
            (d for d in tts_deployments if d["deployment_name"] == DEFAULT_TTS_DEPLOYMENT),
            None,
        )
    if chosen is None:
        chosen = next(
            (d for d in tts_deployments if d["supports_instructions"]),
            tts_deployments[0],
        )

    chosen_with_all = {
        **chosen,
        "all_tts_deployments": [
            {
                "deployment_name": d["deployment_name"],
                "model_name": d["model_name"],
                "model_version": d["model_version"],
                "sku_name": d["sku_name"],
                "rpm_limit": d["rpm_limit"],
            }
            for d in tts_deployments
        ],
    }
    _ARM_DISCOVERY_CACHE["checked_at"] = now
    _ARM_DISCOVERY_CACHE["data"] = chosen_with_all
    return chosen_with_all


def _invoke_foundry_tts_rest_sync(
    *,
    endpoint: str,
    headers: dict[str, str],
    deployment_name: str,
    clean_text: str,
    voice: str,
    speed: float = DEFAULT_DYNAMIC_SPEED,
) -> tuple[bytes, dict[str, str], str, str, str, bool]:
    """
    Appelle /audio/speech en une seule requête directe lorsque le profil du déploiement est connu
    (supprime l'aller-retour HTTP 400 sur tts/tts-hd et adapte automatiquement la voix + la vitesse).
    Retourne : (audio_bytes, resp_headers, used_dep, used_model, used_voice, speed_applied)
    """
    arm_hint = _discover_foundry_tts_deployments_arm_sync(deployment_name)
    candidates: list[str] = []
    for dep in (
        deployment_name,
        (arm_hint or {}).get("deployment_name") or "",
        DEFAULT_TTS_DEPLOYMENT,
        DEFAULT_TTS_MODEL_NAME,
        "tts",
        "tts-hd",
    ):
        clean_dep = str(dep or "").strip()
        if clean_dep and clean_dep not in candidates:
            candidates.append(clean_dep)

    clamped_speed = _clamp_tts_speed(speed)
    prosodic_text = _optimize_prosody_for_dynamic_speech(clean_text) or clean_text

    last_http_code = 0
    last_err_msg = "Deploiement TTS introuvable"

    for dep in candidates:
        known_cap = _DEPLOYMENT_CAPABILITY_CACHE.get(dep)
        encoded_dep = urllib.parse.quote(dep, safe="")
        url = (
            f"{endpoint}/openai/deployments/{encoded_dep}/audio/speech"
            f"?api-version={urllib.parse.quote(DEFAULT_TTS_API_VERSION, safe='')}"
        )

        trial_specs: list[tuple[dict[str, Any], str, str, bool, bool]] = []
        if known_cap is not None:
            sup_inst = bool(known_cap["supports_instructions"])
            mod_name = str(known_cap["model_name"] or ("gpt-4o-mini-tts" if sup_inst else "tts"))
            eff_voice = _resolve_compatible_voice(voice, sup_inst)
            if sup_inst:
                trial_specs.append(
                    (
                        {
                            "model": mod_name,
                            "input": prosodic_text,
                            "voice": eff_voice,
                            "response_format": "mp3",
                            "speed": clamped_speed,
                            "instructions": DEFAULT_TTS_INSTRUCTIONS,
                        },
                        mod_name,
                        eff_voice,
                        True,
                        True,
                    )
                )
            else:
                trial_specs.append(
                    (
                        {
                            "model": mod_name,
                            "input": prosodic_text,
                            "voice": eff_voice,
                            "response_format": "mp3",
                            "speed": clamped_speed,
                        },
                        mod_name,
                        eff_voice,
                        False,
                        True,
                    )
                )
        else:
            # Profil non encore en cache : si la voix demandée est standard (ou remappée),
            # tenter d'abord l'appel universel rapide compatible tts-001 ET gpt-4o-mini-tts !
            std_voice = _resolve_compatible_voice(voice, False)
            if voice in STANDARD_TTS_VOICE_SET:
                trial_specs.append(
                    (
                        {
                            "model": "tts",
                            "input": prosodic_text,
                            "voice": std_voice,
                            "response_format": "mp3",
                            "speed": clamped_speed,
                        },
                        "tts",
                        std_voice,
                        False,
                        True,
                    )
                )
            else:
                gpt_voice = _resolve_compatible_voice(voice, True)
                trial_specs.append(
                    (
                        {
                            "model": DEFAULT_TTS_MODEL_NAME,
                            "input": prosodic_text,
                            "voice": gpt_voice,
                            "response_format": "mp3",
                            "speed": clamped_speed,
                            "instructions": DEFAULT_TTS_INSTRUCTIONS,
                        },
                        DEFAULT_TTS_MODEL_NAME,
                        gpt_voice,
                        True,
                        True,
                    )
                )
                trial_specs.append(
                    (
                        {
                            "model": "tts",
                            "input": prosodic_text,
                            "voice": std_voice,
                            "response_format": "mp3",
                            "speed": clamped_speed,
                        },
                        "tts",
                        std_voice,
                        False,
                        True,
                    )
                )

        for idx, (body_dict, mod_lbl, eff_v, _sup_inst_flag, speed_flag) in enumerate(trial_specs):
            req = urllib.request.Request(
                url=url,
                data=json.dumps(body_dict, ensure_ascii=False).encode(),
                headers=headers,
                method="POST",
            )
            try:
                with urllib.request.urlopen(req, timeout=22) as resp:
                    audio_bytes = resp.read()
                    resp_headers = {k.lower(): v for k, v in resp.headers.items()}
                    if audio_bytes and len(audio_bytes) > 128:
                        if dep not in _DEPLOYMENT_CAPABILITY_CACHE:
                            _DEPLOYMENT_CAPABILITY_CACHE[dep] = _profile_for_model_name(
                                model_name=mod_lbl,
                                deployment_name=dep,
                            )
                        return (
                            audio_bytes,
                            resp_headers,
                            dep,
                            mod_lbl,
                            eff_v,
                            speed_flag,
                        )
            except urllib.error.HTTPError as http_err:
                last_http_code = http_err.code
                err_body = ""
                try:
                    err_body = http_err.read().decode("utf-8", errors="replace")[:400]
                except Exception as exc:  # noqa: BLE001
                    logger.debug("Lecture corps erreur HTTP TTS ignoree : %s", exc)
                last_err_msg = f"HTTP {http_err.code}: {err_body}"
                if http_err.code == 400 and idx + 1 < len(trial_specs):
                    continue
                if http_err.code == 404:
                    break
                raise RuntimeError(last_err_msg) from http_err
            except Exception as exc:
                last_err_msg = str(exc)
                raise RuntimeError(last_err_msg) from exc

    if last_http_code == 404:
        raise FileNotFoundError(last_err_msg)
    raise RuntimeError(last_err_msg)


def _build_tts_cli_command(deployment_name: str, capacity_k_tpm: int = 3) -> str:
    endpoint = (os.getenv("AZURE_OPENAI_ENDPOINT") or "").strip()
    acct = _extract_foundry_account_name(endpoint) or "<votre-compte-foundry>"
    rg = (os.getenv("AZURE_RESOURCE_GROUP") or "").strip() or "<votre-rg>"
    return (
        f'az cognitiveservices account deployment create --name "{acct}" '
        f'--resource-group "{rg}" --deployment-name "{deployment_name}" '
        f'--model-name "tts" --model-version "001" '
        f'--model-format "OpenAI" --sku-name "Standard" --sku-capacity {min(3, max(1, capacity_k_tpm))}'
    )


@router.get("/api/tts/status")
async def get_llm_tts_status(
    probe: int = 0,
    _user: dict[str, Any] = Depends(_verify_authenticated_request),  # noqa: B008
) -> dict[str, Any]:
    """
    Retourne l'état du moteur TTS, détecte automatiquement le déploiement et les voix supportées,
    et corrige d'office une voix incompatible (ex. 'sage' sur un déploiement 'tts' 001) vers 'nova' 1.18x.
    """
    cfg = await asyncio.to_thread(_read_domain_profile_tts_settings_sync)
    endpoint, headers = await asyncio.to_thread(_resolve_openai_auth_headers_sync)
    dep_name = cfg["llm_tts_deployment"]

    detected = await asyncio.to_thread(
        _discover_foundry_tts_deployments_arm_sync,
        dep_name,
        bool(probe),
    )
    if detected is None and dep_name in _DEPLOYMENT_CAPABILITY_CACHE:
        detected = _DEPLOYMENT_CAPABILITY_CACHE[dep_name]

    # Si ARM n'est pas configuré mais que probe=1 est demandé, effectuer une micro-sonde REST unique
    if detected is None and probe == 1 and endpoint and headers:
        try:
            _b, _h, used_dep, used_mod, _v, _sp = await asyncio.to_thread(
                _invoke_foundry_tts_rest_sync,
                endpoint=endpoint,
                headers=headers,
                deployment_name=dep_name,
                clean_text="OK.",
                voice="nova",
                speed=DEFAULT_DYNAMIC_SPEED,
            )
            detected = _DEPLOYMENT_CAPABILITY_CACHE.get(used_dep) or _profile_for_model_name(
                used_mod, used_dep
            )
        except Exception as exc:  # noqa: BLE001
            logger.debug("Micro-sonde REST /api/tts/status ignoree : %s", exc)

    auto_repaired = False
    if detected is not None:
        eff_dep = str(detected["deployment_name"] or dep_name)
        sup_voices = list(detected["supported_voices"])
        rec_voice = str(detected["recommended_voice"])
        rec_speed = float(detected["recommended_speed"])
        cur_voice = cfg["llm_tts_voice"]
        user_locked = bool(cfg.get("llm_tts_voice_user_locked", False))

        # Aligne sur Nova / 1.00x par défaut tant que l'opérateur n'a pas verrouillé un choix manuel
        if (
            cur_voice not in sup_voices
            or not cfg["raw_saved_voice"]
            or (
                not user_locked
                and (cur_voice != "nova" or abs(cfg["llm_tts_speed"] - 1.0) > 0.02)
            )
        ):
            cur_voice = rec_voice
            auto_repaired = True

        eff_speed = rec_speed if auto_repaired else cfg["llm_tts_speed"]

        if auto_repaired or eff_dep != dep_name:
            await asyncio.to_thread(
                _persist_tts_defaults_to_cosmos_sync,
                deployment_name=eff_dep,
                voice=cur_voice,
                speed=eff_speed,
                model_name=str(detected["model_name"]),
            )

        return {
            "status": "ok",
            "deployment_available": True,
            "auto_repaired_default": auto_repaired,
            "llm_tts_enabled": cfg["llm_tts_enabled"],
            "deployment_name": eff_dep,
            "model_name": detected["model_name"],
            "model_version": detected.get("model_version", ""),
            "sku_name": detected.get("sku_name", ""),
            "rpm_limit": detected.get("rpm_limit"),
            "supports_instructions": detected["supports_instructions"],
            "supported_voices": sup_voices,
            "recommended_voice": rec_voice,
            "recommended_speed": rec_speed,
            "voice": cur_voice,
            "speed": eff_speed,
            "voice_catalog": detected["voice_catalog"],
            "all_tts_deployments": detected.get("all_tts_deployments", []),
            "foundry_configured": bool(endpoint and headers),
            "cli_command": _build_tts_cli_command(eff_dep),
        }

    return {
        "status": "ok",
        "deployment_available": False,
        "auto_repaired_default": False,
        "llm_tts_enabled": cfg["llm_tts_enabled"],
        "deployment_name": dep_name,
        "model_name": DEFAULT_TTS_MODEL_NAME,
        "model_version": "",
        "supports_instructions": False,
        "supported_voices": list(STANDARD_TTS_VOICES_ORDERED),
        "recommended_voice": "nova",
        "recommended_speed": DEFAULT_DYNAMIC_SPEED,
        "voice": cfg["llm_tts_voice"],
        "speed": cfg["llm_tts_speed"],
        "voice_catalog": [
            {
                **VOICE_CATALOG_META[v],
                "supported": True,
                "recommended": v == "nova",
            }
            for v in GPT4O_MINI_TTS_VOICES_ORDERED
        ],
        "foundry_configured": bool(endpoint and headers),
        "cli_command": _build_tts_cli_command(dep_name),
    }


@router.post("/api/tts/auto-select")
async def auto_detect_and_select_best_tts_voice(
    payload: AutoSelectTtsVoiceRequest,
    _user: dict[str, Any] = Depends(_verify_authenticated_request),  # noqa: B008
) -> dict[str, Any]:
    """
    Teste réellement le déploiement vocal disponible dans la souscription, sélectionne par défaut
    la voix la plus dynamique compatible ('nova' sur tts/tts-hd, 'coral' sur gpt-4o-mini-tts)
    avec une cadence vive (1.18x), persiste ce réglage par défaut dans Cosmos DB et retourne l'audio de confirmation.
    """
    t_start = time.perf_counter()
    cfg = await asyncio.to_thread(_read_domain_profile_tts_settings_sync)
    endpoint, headers = await asyncio.to_thread(_resolve_openai_auth_headers_sync)
    requested_dep = (payload.deployment_name or cfg["llm_tts_deployment"] or DEFAULT_TTS_DEPLOYMENT).strip()
    target_speed = _clamp_tts_speed(payload.preferred_speed or DEFAULT_DYNAMIC_SPEED)

    if not endpoint or not headers:
        return {
            "status": "fallback",
            "selected": False,
            "deployment_missing": True,
            "reason": "Endpoint Azure OpenAI non configuré — repli voix navigateur actif.",
            "cli_command": _build_tts_cli_command(requested_dep),
        }

    arm_info = await asyncio.to_thread(
        _discover_foundry_tts_deployments_arm_sync,
        requested_dep,
        True,
    )
    if arm_info is not None:
        candidate_dep = str(arm_info["deployment_name"])
        candidate_voices = [str(arm_info["recommended_voice"])] + [
            v for v in arm_info["supported_voices"] if v != arm_info["recommended_voice"]
        ]
    else:
        candidate_dep = requested_dep
        candidate_voices = ["nova", "coral", "alloy", "shimmer"]

    sample_text = (
        f"Voix dynamique sélectionnée par défaut à vitesse {str(target_speed).replace('.', ' virgule ')}. "
        "Tour de Contrôle prête."
    )

    last_err = ""
    for cand_voice in candidate_voices[:3]:
        try:
            audio_bytes, _rh, used_dep, used_mod, eff_voice, speed_ok = await asyncio.to_thread(
                _invoke_foundry_tts_rest_sync,
                endpoint=endpoint,
                headers=headers,
                deployment_name=candidate_dep,
                clean_text=sample_text if payload.synthesize_sample else "OK.",
                voice=cand_voice,
                speed=target_speed,
            )
            latency_ms = max(1, round((time.perf_counter() - t_start) * 1000))
            cap_prof = _DEPLOYMENT_CAPABILITY_CACHE.get(used_dep) or _profile_for_model_name(
                used_mod, used_dep
            )
            if payload.persist_default:
                await asyncio.to_thread(
                    _persist_tts_defaults_to_cosmos_sync,
                    deployment_name=used_dep,
                    voice=eff_voice,
                    speed=target_speed,
                    model_name=str(cap_prof["model_name"]),
                )

            return {
                "status": "ok",
                "selected": True,
                "deployment_missing": False,
                "deployment_used": used_dep,
                "model_name": cap_prof["model_name"],
                "model_version": (arm_info or {}).get("model_version", ""),
                "selected_voice": eff_voice,
                "selected_voice_label": VOICE_CATALOG_META.get(eff_voice, {}).get("label", eff_voice),
                "selected_speed": target_speed,
                "server_speed_applied": speed_ok,
                "supported_voices": cap_prof["supported_voices"],
                "voice_catalog": cap_prof["voice_catalog"],
                "latency_ms": latency_ms,
                "mime_type": "audio/mpeg",
                "audio_base64": base64.b64encode(audio_bytes).decode("ascii") if payload.synthesize_sample else "",
            }
        except FileNotFoundError as nf_err:
            return {
                "status": "fallback",
                "selected": False,
                "deployment_missing": True,
                "reason": f"Aucun déploiement TTS actif trouvé ('{candidate_dep}') — cliquez sur Déployer ou utilisez Azure CLI.",
                "detail": str(nf_err),
                "cli_command": _build_tts_cli_command(candidate_dep),
            }
        except Exception as exc:  # noqa: BLE001
            last_err = str(exc)

    return {
        "status": "fallback",
        "selected": False,
        "deployment_missing": False,
        "reason": f"Échec du test vocal automatique ({last_err or 'quota temporairement saturé'}).",
        "cli_command": _build_tts_cli_command(candidate_dep),
    }


@router.post("/api/tts/deploy")
async def deploy_llm_tts_in_foundry(
    payload: DeployTtsModelRequest,
    _user: dict[str, Any] = Depends(_verify_authenticated_request),  # noqa: B008
) -> dict[str, Any]:
    """
    Déploie automatiquement le meilleur modèle TTS disponible sur la ressource Azure OpenAI :
    1) Réutilise le déploiement s'il existe déjà,
    2) Tente gpt-4o-mini-tts si disponible dans le catalogue régional,
    3) Bascule automatiquement sur tts (001, Standard) ou tts-hd (001, Standard) comme en swedencentral.
    """
    sub_id = (os.getenv("AZURE_SUBSCRIPTION_ID") or "").strip()
    rg_name = (os.getenv("AZURE_RESOURCE_GROUP") or "").strip()
    endpoint = (os.getenv("AZURE_OPENAI_ENDPOINT") or "").strip()
    acct_name = _extract_foundry_account_name(endpoint)
    dep_name = (payload.deployment_name or DEFAULT_TTS_DEPLOYMENT).strip()
    cli_cmd = _build_tts_cli_command(dep_name, payload.capacity_k_tpm)

    existing = await asyncio.to_thread(
        _discover_foundry_tts_deployments_arm_sync,
        dep_name,
        True,
    )
    if existing and existing.get("deployment_name") == dep_name:
        rec_v = str(existing["recommended_voice"])
        rec_sp = float(existing["recommended_speed"])
        await asyncio.to_thread(
            _persist_tts_defaults_to_cosmos_sync,
            deployment_name=dep_name,
            voice=rec_v,
            speed=rec_sp,
            model_name=str(existing["model_name"]),
        )
        return {
            "status": "already_deployed",
            "deployed": True,
            "deployment_name": dep_name,
            "model_name": existing["model_name"],
            "model_version": existing.get("model_version", ""),
            "sku": existing.get("sku_name", "Standard"),
            "recommended_voice": rec_v,
            "recommended_speed": rec_sp,
            "supported_voices": existing["supported_voices"],
            "voice_catalog": existing["voice_catalog"],
            "cli_command": cli_cmd,
        }

    if not (sub_id and rg_name and acct_name):
        return {
            "status": "manual_cli_required",
            "deployed": False,
            "reason": "Variables ARM absentes du conteneur — utilisez la commande Azure CLI.",
            "cli_command": cli_cmd,
        }

    def _deploy_arm_smart_sync() -> dict[str, Any]:
        from azure.identity import DefaultAzureCredential

        arm_tok = (
            DefaultAzureCredential()
            .get_token("https://management.azure.com/.default")
            .token
        )
        arm_headers = {
            "Authorization": f"Bearer {arm_tok}",
            "Content-Type": "application/json",
        }
        deployment_matrix = [
            ("gpt-4o-mini-tts", "2025-12-15", "GlobalStandard", int(payload.capacity_k_tpm)),
            ("gpt-4o-mini-tts", "2025-12-15", "DataZoneStandard", int(payload.capacity_k_tpm)),
            ("gpt-4o-mini-tts", "2025-03-20", "GlobalStandard", int(payload.capacity_k_tpm)),
            ("tts", "001", "Standard", min(3, max(1, int(payload.capacity_k_tpm)))),
            ("tts", "001", "Standard", 1),
            ("tts-hd", "001", "Standard", min(3, max(1, int(payload.capacity_k_tpm)))),
        ]
        last_err = ""
        for mod_name, ver, sku_name, cap_val in deployment_matrix:
            arm_url = (
                f"https://management.azure.com/subscriptions/{sub_id}"
                f"/resourceGroups/{rg_name}/providers/Microsoft.CognitiveServices"
                f"/accounts/{acct_name}/deployments/{urllib.parse.quote(dep_name, safe='')}"
                "?api-version=2024-10-01"
            )
            arm_body = {
                "sku": {"name": sku_name, "capacity": cap_val},
                "properties": {
                    "model": {
                        "format": "OpenAI",
                        "name": mod_name,
                        "version": ver,
                    }
                },
            }
            req = urllib.request.Request(
                url=arm_url,
                data=json.dumps(arm_body).encode(),
                headers=arm_headers,
                method="PUT",
            )
            try:
                with urllib.request.urlopen(req, timeout=30) as resp:
                    if 200 <= resp.status < 300:
                        prof = _profile_for_model_name(
                            model_name=mod_name,
                            deployment_name=dep_name,
                            model_version=ver,
                            sku_name=sku_name,
                        )
                        _DEPLOYMENT_CAPABILITY_CACHE[dep_name] = prof
                        _ARM_DISCOVERY_CACHE["checked_at"] = 0.0
                        _persist_tts_defaults_to_cosmos_sync(
                            deployment_name=dep_name,
                            voice=str(prof["recommended_voice"]),
                            speed=float(prof["recommended_speed"]),
                            model_name=mod_name,
                        )
                        return {
                            "status": "deployed",
                            "deployed": True,
                            "deployment_name": dep_name,
                            "model_name": mod_name,
                            "model_version": ver,
                            "sku": sku_name,
                            "capacity_k_tpm": cap_val,
                            "recommended_voice": prof["recommended_voice"],
                            "recommended_speed": prof["recommended_speed"],
                            "supported_voices": prof["supported_voices"],
                            "voice_catalog": prof["voice_catalog"],
                            "cli_command": cli_cmd,
                        }
            except urllib.error.HTTPError as herr:
                try:
                    last_err = herr.read().decode("utf-8", errors="replace")[:350]
                except Exception:  # noqa: BLE001
                    last_err = f"HTTP {herr.code}"
            except Exception as exc:  # noqa: BLE001
                last_err = str(exc)

        return {
            "status": "manual_cli_required",
            "deployed": False,
            "reason": last_err or "Echec du deploiement ARM automatique.",
            "cli_command": cli_cmd,
        }

    return await asyncio.to_thread(_deploy_arm_smart_sync)


@router.post("/api/tts/journal")
async def synthesize_journal_speech(
    payload: JournalTtsRequest,
    _user: dict[str, Any] = Depends(_verify_authenticated_request),  # noqa: B008
) -> dict[str, Any]:
    t_start = time.perf_counter()
    cfg = await asyncio.to_thread(_read_domain_profile_tts_settings_sync)

    if not cfg["llm_tts_enabled"] and not payload.force_test:
        return {
            "mode": "native_disabled",
            "fallback": True,
            "deployment_missing": False,
            "reason": "Option LLM TTS desactivee dans Regles & Parametres — voix native active (0 token).",
        }

    dep_name = (
        payload.deployment_name or cfg["llm_tts_deployment"] or DEFAULT_TTS_DEPLOYMENT
    ).strip()
    requested_voice = (payload.voice or cfg["llm_tts_voice"] or "nova").lower().strip()
    if requested_voice not in ALLOWED_TTS_VOICES:
        requested_voice = "nova"
    speed = _clamp_tts_speed(payload.speed if payload.speed else cfg["llm_tts_speed"])

    clean_text, pii_redacted = scrub_pii_for_voice_rgpd(
        payload.text, payload.driver_token
    )
    if not clean_text:
        return {
            "mode": "native_fallback",
            "fallback": True,
            "deployment_missing": False,
            "reason": "Texte vide apres nettoyage RGPD.",
        }

    known_cap = _DEPLOYMENT_CAPABILITY_CACHE.get(dep_name)
    preview_voice = (
        _resolve_compatible_voice(requested_voice, bool(known_cap["supports_instructions"]))
        if known_cap is not None
        else requested_voice
    )
    cache_sig = hashlib.sha256(
        f"{dep_name}|{preview_voice}|{speed:.2f}|{clean_text}".encode()
    ).hexdigest()
    cached_hit = _TTS_AUDIO_LRU_CACHE.get(cache_sig)
    if cached_hit is not None:
        _TTS_AUDIO_LRU_CACHE.move_to_end(cache_sig)
        return {
            "mode": "llm_tts_cached",
            "fallback": False,
            "cached": True,
            "mime_type": "audio/mpeg",
            "audio_base64": cached_hit["audio_base64"],
            "audio_duration_sec": cached_hit["audio_duration_sec"],
            "deployment_used": cached_hit["deployment_used"],
            "model_used": cached_hit.get("model_used", "tts"),
            "voice": cached_hit.get("voice", preview_voice),
            "speed": speed,
            "server_speed_applied": True,
            "pii_redacted_count": pii_redacted,
            "tokens": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0},
        }

    endpoint, headers = await asyncio.to_thread(_resolve_openai_auth_headers_sync)
    if not endpoint or not headers:
        return {
            "mode": "native_fallback",
            "fallback": True,
            "deployment_missing": True,
            "reason": "Endpoint Azure OpenAI non configure — repli automatique sur la voix du navigateur.",
            "cli_command": _build_tts_cli_command(dep_name),
        }

    try:
        (
            audio_bytes,
            resp_headers,
            used_dep,
            used_model,
            eff_voice,
            speed_applied,
        ) = await asyncio.to_thread(
            _invoke_foundry_tts_rest_sync,
            endpoint=endpoint,
            headers=headers,
            deployment_name=dep_name,
            clean_text=clean_text,
            voice=requested_voice,
            speed=speed,
        )
    except FileNotFoundError as nf_err:
        return {
            "mode": "native_fallback",
            "fallback": True,
            "deployment_missing": True,
            "reason": f"Deploiement '{dep_name}' absent dans Foundry — repli voix navigateur actif.",
            "detail": str(nf_err),
            "cli_command": _build_tts_cli_command(dep_name),
        }
    except Exception as err:  # noqa: BLE001
        return {
            "mode": "native_fallback",
            "fallback": True,
            "deployment_missing": False,
            "reason": f"Repli automatique sur la voix du navigateur ({err}).",
            "cli_command": _build_tts_cli_command(dep_name),
        }

    latency_ms = max(1, round((time.perf_counter() - t_start) * 1000))
    audio_sha256 = hashlib.sha256(audio_bytes).hexdigest()
    duration_sec = _estimate_mp3_duration_seconds(audio_bytes, clean_text)

    used_cap = _DEPLOYMENT_CAPABILITY_CACHE.get(used_dep)
    supports_inst = bool(used_cap["supports_instructions"]) if used_cap else ("gpt-4o" in used_model.lower())

    hdr_in = resp_headers.get("x-openai-prompt-tokens") or resp_headers.get(
        "x-ms-prompt-tokens"
    )
    hdr_out = resp_headers.get("x-openai-completion-tokens") or resp_headers.get(
        "x-ms-completion-tokens"
    )
    prompt_tokens = (
        int(hdr_in)
        if (hdr_in and str(hdr_in).isdigit())
        else _estimate_prompt_text_tokens(
            clean_text, DEFAULT_TTS_INSTRUCTIONS if supports_inst else ""
        )
    )
    completion_tokens = (
        int(hdr_out)
        if (hdr_out and str(hdr_out).isdigit())
        else max(1, round(duration_sec * 25.0))
    )
    total_tokens = prompt_tokens + completion_tokens
    est_cost_usd = (
        round((prompt_tokens * 0.60 + completion_tokens * 12.00) / 1_000_000.0, 6)
        if supports_inst
        else round((len(clean_text) * 15.00) / 1_000_000.0, 6)
    )

    audio_b64 = base64.b64encode(audio_bytes).decode("ascii")
    final_cache_sig = hashlib.sha256(
        f"{used_dep}|{eff_voice}|{speed:.2f}|{clean_text}".encode()
    ).hexdigest()
    cache_entry = {
        "audio_base64": audio_b64,
        "audio_duration_sec": duration_sec,
        "deployment_used": used_dep,
        "model_used": used_model,
        "voice": eff_voice,
    }
    _TTS_AUDIO_LRU_CACHE[final_cache_sig] = cache_entry
    _TTS_AUDIO_LRU_CACHE[cache_sig] = cache_entry
    while len(_TTS_AUDIO_LRU_CACHE) > _TTS_CACHE_MAX_ITEMS:
        _TTS_AUDIO_LRU_CACHE.popitem(last=False)

    now_iso = datetime.now(UTC).isoformat()
    safe_truck_id = (payload.truck_id or "JOURNAL-AUDIO").upper().strip()
    safe_drv = (
        payload.driver_token.strip().upper()
        if payload.driver_token and payload.driver_token.strip() != "--"
        else "DRV-ANON"
    )
    dom_key = (payload.domain_key or cfg["domain_key"] or "FRET").upper().strip()

    prompt_audit_log = (
        "[COMMANDE VOCALE LLM TTS — ENTREE PSEUDONYMISEE RGPD ART. 5]\n"
        f"- Modele : {used_model} (deploiement : {used_dep} | voix : {eff_voice} | vitesse : {speed:.2f}x)\n"
        f"- Vehicule : {safe_truck_id} | Conducteur pseudonymise : {safe_drv} ({pii_redacted} PII masquee(s))\n"
        f"- Texte transmis pour synthese : « {clean_text} »"
    )
    raw_response_audit = json.dumps(
        {
            "modality": "AUDIO_SPEECH_MP3",
            "invocation_kind": "VOICE_TTS",
            "model": used_model,
            "deployment_used": used_dep,
            "voice_requested": requested_voice,
            "voice_effective": eff_voice,
            "speed": speed,
            "audio_duration_sec": duration_sec,
            "audio_size_bytes": len(audio_bytes),
            "audio_sha256": audio_sha256,
            "prompt_text_tokens": prompt_tokens,
            "output_audio_tokens": completion_tokens,
            "total_tokens": total_tokens,
            "estimated_foundry_cost_usd": est_cost_usd,
            "eu_ai_act_art50_disclosure": "Audio synthetique genere par IA signale a l'operateur",
        },
        ensure_ascii=False,
        indent=2,
    )
    compliance_audit = {
        "rgpd": {
            "article_5_minimization": True,
            "pseudonymized_subject": safe_drv,
            "pii_redacted_count": pii_redacted,
            "biometric_voice_stored": False,
            "retention_ttl_days": 90,
            "article_22_human_review_right": True,
            "lawful_basis": "RGPD Art. 6.1.f (Assistance vocale d'exploitation sans donnee nominative)",
        },
        "eu_ai_act": {
            "article_12_automatic_logging": True,
            "article_13_transparency_model": f"{used_model} ({used_dep})",
            "article_14_human_oversight": "Declenchement humain volontaire & option desactivable dans Regles & Parametres",
            "article_50_ai_disclosure": f"Audio synthetique genere par IA ({used_model}, voix '{eff_voice}', {speed:.2f}x) signale visuellement",
            "risk_category": "Risque Minimal / Synthese vocale d'accessibilite supervisee",
        },
    }

    usage_doc: dict[str, Any] = {
        "id": f"HIST-USAGE-TTS-{uuid.uuid4().hex[:10]}",
        "truck_id": safe_truck_id,
        "driver_token": safe_drv,
        "axis": payload.axis or "Journal d'Activite (Lecture Vocale)",
        "warehouse_id": payload.warehouse_id or "WH-GEN",
        "incident_reason": f"[Synthese Vocale IA] {payload.incident_reason}",
        "type": "HISTORY_USAGE",
        "invocation_kind": "VOICE_TTS",
        "ttl": 7776000,
        "model_name": f"{used_model} ({used_dep})",
        "prompt_tokens": prompt_tokens,
        "completion_tokens": completion_tokens,
        "total_tokens": total_tokens,
        "requires_hitl": False,
        "requires_human": False,
        "cost_eur": float(payload.cost_eur or 0.0),
        "decision": f"[SYNTHESE VOCALE IA • {eff_voice.upper()} {speed:.2f}x • {duration_sec:.1f}s] {clean_text}",
        "llm_prompt_sent": prompt_audit_log,
        "llm_raw_response": raw_response_audit,
        "llm_latency_ms": latency_ms,
        "llm_endpoint_used": f"Azure AI Foundry TTS ({used_dep})",
        "compliance_audit": compliance_audit,
        "domain_key": dom_key,
        "priority": int(payload.priority or 1),
        "delay_minutes": int(payload.delay_minutes or 0),
        "eta_breakdown": f"Audio MP3 {duration_sec:.1f} s ({len(audio_bytes)} octets • {speed:.2f}x) • Cache SHA-256 actif",
        "iso_time": now_iso,
        "timestamp": now_iso,
    }

    container = _get_cosmos_container_safe()
    if container is not None:
        try:
            await asyncio.to_thread(container.upsert_item, usage_doc)
        except Exception as exc:  # noqa: BLE001
            print(f"⚠️ [TTS COSMOS AUDIT] Enregistrement HISTORY_USAGE ignore : {exc}")

    return {
        "mode": "llm_tts",
        "fallback": False,
        "cached": False,
        "mime_type": "audio/mpeg",
        "audio_base64": audio_b64,
        "audio_duration_sec": duration_sec,
        "deployment_used": used_dep,
        "model_used": used_model,
        "voice": eff_voice,
        "voice_auto_adapted": eff_voice != requested_voice,
        "speed": speed,
        "server_speed_applied": speed_applied,
        "latency_ms": latency_ms,
        "pii_redacted_count": pii_redacted,
        "tokens": {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": total_tokens,
        },
        "usage_record": usage_doc,
    }
