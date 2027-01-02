"""Job Cron autonome FinOps (exécuté toutes les 5 min par Azure Container Apps Job)."""

from __future__ import annotations

import asyncio
import logging
import os
import time

from api.routes import (
    FABRIC_AUTO_PAUSE_MINUTES,
    _execute_fabric_finops_state_change,
    _get_fabric_capacity_live_state_arm,
    _read_system_heartbeat_sync,
    _resolve_fabric_capacity_mode,
    _upsert_system_heartbeat_sync,
    _verify_fabric_safe_to_suspend,
)
from core.finops_workers_lifecycle import (
    evaluate_finops_safety_lock_sync,
    load_global_finops_choice_sync,
    reconcile_workers_with_finops_state_sync,
    stop_workers_for_finops_sync,
)

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger("FinOps-Watchdog-Job")

EFFECTIVE_AUTO_PAUSE_MINUTES = int(
    os.getenv(
        "FINOPS_AUTO_PAUSE_MINUTES",
        str(15 if FABRIC_AUTO_PAUSE_MINUTES >= 40 else FABRIC_AUTO_PAUSE_MINUTES),
    )
)


async def run_finops_check_once() -> int:
    if EFFECTIVE_AUTO_PAUSE_MINUTES <= 0:
        logger.info("Auto-pause désactivé (EFFECTIVE_AUTO_PAUSE_MINUTES <= 0).")
        return 0

    hb = await asyncio.to_thread(_read_system_heartbeat_sync)
    if bool(hb.get("fabric_transfer_stopped", False)):
        logger.info("Transfert Fabric déjà en pause FinOps — vérification ARM des workers.")
        await asyncio.to_thread(
            reconcile_workers_with_finops_state_sync, force_arm_check=True
        )
        return 0

    choice_doc = await asyncio.to_thread(load_global_finops_choice_sync)
    saved_choice = str(
        choice_doc.get("choice_mode") or hb.get("finops_saved_choice") or ""
    ).strip()
    if saved_choice == "fabric_only_paused" or (
        bool(hb.get("fabric_only_paused"))
        and not bool(hb.get("woke_by_critical_ingest"))
    ):
        logger.info(
            "Mode hybride 'Fabric 0 €/h • IA ON' actif — workers maintenus en écoute continue."
        )
        return 0

    if _resolve_fabric_capacity_mode(hb) == "CLIENT_SHARED":
        logger.info(
            "Mode CLIENT_SHARED actif : capacité cliente protégée (aucune suspension)."
        )
        return 0

    last_epoch = max(
        float(hb.get("last_operator_activity_epoch") or 0.0),
        float(hb.get("last_seen_epoch") or 0.0),
        float(hb.get("last_heartbeat_epoch") or 0.0),
        float(hb.get("last_activity_epoch") or 0.0),
    )
    if last_epoch <= 0.0:
        logger.info(
            "Aucun horodatage d'activité enregistré : initialisation sans coupure."
        )
        now_ts = time.time()
        await asyncio.to_thread(
            _upsert_system_heartbeat_sync,
            {
                "last_operator_activity_epoch": now_ts,
                "last_heartbeat_epoch": now_ts,
            },
        )
        return 0

    idle_sec = time.time() - last_epoch
    timeout_sec = EFFECTIVE_AUTO_PAUSE_MINUTES * 60
    if idle_sec < timeout_sec:
        logger.info(
            "Activité récente détectée (inactivité=%ds < seuil=%ds).",
            int(idle_sec),
            timeout_sec,
        )
        return 0

    safety_lock = await asyncio.to_thread(
        evaluate_finops_safety_lock_sync, None, hb
    )
    if safety_lock.get("locked"):
        logger.warning(
            "🛡️ [SAFETY LOCK FINOPS] Extinction Cron reportée : %s.",
            safety_lock.get("detail"),
        )
        return 0

    guard_check = await _verify_fabric_safe_to_suspend()
    if not guard_check.get("safe_to_suspend", False):
        logger.warning(
            "Suspension annulée par double vérification Fabric : %s",
            guard_check.get("reason"),
        )
        return 0

    live_cap = await _get_fabric_capacity_live_state_arm()
    if live_cap and live_cap.lower() in {"paused", "pausing", "suspended"}:
        await asyncio.to_thread(
            _upsert_system_heartbeat_sync,
            {
                "fabric_transfer_stopped": True,
                "finops_auto_paused": True,
                "finops_manual_stop": False,
                "woke_by_critical_ingest": False,
                "ai_enabled": False,
            },
        )
        await asyncio.to_thread(stop_workers_for_finops_sync, "auto_pause_15m")
        return 0

    idle_mins = int(idle_sec // 60)
    logger.warning(
        "Inactivité confirmée de %d min (>= %d min) : suspension Fabric F2 + Workers.",
        idle_mins,
        EFFECTIVE_AUTO_PAUSE_MINUTES,
    )
    await _execute_fabric_finops_state_change(
        enabled=False,
        operator_name=f"ContainerAppJob FinOps ({EFFECTIVE_AUTO_PAUSE_MINUTES} min)",
        auto_paused=True,
    )
    await asyncio.to_thread(stop_workers_for_finops_sync, "auto_pause_15m")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(run_finops_check_once()))
