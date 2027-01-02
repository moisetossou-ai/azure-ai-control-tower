from __future__ import annotations

import random
from typing import Any

from fabric_realtime_simulator import ALL_BUILTIN_WAREHOUSE_COORDS, build_domain_fleet


def generate_initial_30_vehicles(
    domain_key: str = "FRET",
    prefix_override: str | None = None,
    profile: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Génère 30 véhicules géolocalisés sur tous les corridors nationaux des 13 métiers."""
    clean_domain = str(domain_key or "FRET").upper().strip()
    prof = dict(profile or {})
    prof.setdefault("domain_key", clean_domain)
    if prefix_override:
        prof["vehicle_prefix"] = str(prefix_override).upper().strip()

    rng_state = random.getstate()
    try:
        random.seed(42)
        raw_fleet = build_domain_fleet(clean_domain, count=30, profile=prof)
    finally:
        random.setstate(rng_state)

    vehicles: list[dict[str, Any]] = []
    for v in raw_fleet:
        lat = float(v["lat"])
        lng = float(v["lng"])
        end_pt = v.get("end") or ALL_BUILTIN_WAREHOUSE_COORDS.get(
            str(v.get("warehouse_id") or "").upper(), (lat, lng)
        )
        vehicles.append(
            {
                "vehicle_id": v["truck_id"],
                "driver_token": v["driver_token"],
                "license_plate": v["license_plate"],
                "axis": v["axis"],
                "warehouse_id": v["warehouse_id"],
                "priority": int(v["priority"]),
                "cargo": v["cargo_type"],
                "latitude": lat,
                "longitude": lng,
                "route_points": [[lat, lng], [float(end_pt[0]), float(end_pt[1])]],
                "progress": float(v.get("progress", 0.45)),
            }
        )
    return vehicles
