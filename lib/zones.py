"""Static Bengaluru geography around the HSR Layout dark store (hub HSR-1).

Coordinates are approximate (hand-placed from public maps, good to ~100-200 m) and
are only used for simulation and display. Polygons/polylines are `[[lon, lat], ...]`.

* HUB          - the dark store
* DROP_AREAS   - named delivery neighbourhoods (id, name, lat, lon)
* HOTSPOTS     - congestion-prone junctions used for jams (id -> label, polygon)
* ARTERIALS    - major roads; points near them get the slower arterial base speed
"""
from __future__ import annotations

import functools
import math
import random
from typing import Optional

from lib.geo import haversine_km, point_in_polygon, polyline_km

HUB_ID = "HSR-1"
HUB_LAT = 12.9116
HUB_LON = 77.6446
HUB = {"id": HUB_ID, "name": "HSR Layout dark store", "lat": HUB_LAT, "lon": HUB_LON}

# ---- delivery neighbourhoods ---------------------------------------------
DROP_AREAS: list[dict] = [
    {"id": "HSR_S1", "name": "HSR Layout Sector 1", "lat": 12.9183, "lon": 77.6493},
    {"id": "HSR_S2", "name": "HSR Layout Sector 2", "lat": 12.9105, "lon": 77.6512},
    {"id": "HSR_S3", "name": "HSR Layout Sector 3", "lat": 12.9122, "lon": 77.6338},
    {"id": "HSR_S4", "name": "HSR Layout Sector 4", "lat": 12.9148, "lon": 77.6398},
    {"id": "HSR_S5", "name": "HSR Layout Sector 5", "lat": 12.9078, "lon": 77.6455},
    {"id": "HSR_S6", "name": "HSR Layout Sector 6", "lat": 12.9030, "lon": 77.6335},
    {"id": "HSR_S7", "name": "HSR Layout Sector 7", "lat": 12.9058, "lon": 77.6392},
    {"id": "PARANGI", "name": "Parangi Palya", "lat": 12.9163, "lon": 77.6372},
    {"id": "VENKATAPURA", "name": "Venkatapura (Teachers Colony)", "lat": 12.9232, "lon": 77.6418},
    {"id": "KOR_1", "name": "Koramangala 1st Block", "lat": 12.9279, "lon": 77.6271},
    {"id": "KOR_3", "name": "Koramangala 3rd Block", "lat": 12.9298, "lon": 77.6212},
    {"id": "KOR_4", "name": "Koramangala 4th Block", "lat": 12.9330, "lon": 77.6290},
    {"id": "KOR_5", "name": "Koramangala 5th Block", "lat": 12.9352, "lon": 77.6245},
    {"id": "KOR_6", "name": "Koramangala 6th Block", "lat": 12.9390, "lon": 77.6228},
    {"id": "KOR_7", "name": "Koramangala 7th Block", "lat": 12.9365, "lon": 77.6140},
    {"id": "KOR_8", "name": "Koramangala 8th Block", "lat": 12.9412, "lon": 77.6172},
    {"id": "JAKKASANDRA", "name": "Jakkasandra", "lat": 12.9228, "lon": 77.6330},
    {"id": "MADIWALA", "name": "Madiwala", "lat": 12.9226, "lon": 77.6174},
    {"id": "BTM_1", "name": "BTM Layout 1st Stage", "lat": 12.9166, "lon": 77.6101},
    {"id": "BTM_2", "name": "BTM Layout 2nd Stage", "lat": 12.9128, "lon": 77.6152},
    {"id": "ROOPENA", "name": "Roopena Agrahara (Silk Board)", "lat": 12.9130, "lon": 77.6262},
    {"id": "EJIPURA", "name": "Ejipura", "lat": 12.9420, "lon": 77.6305},
    {"id": "DOMLUR", "name": "Domlur", "lat": 12.9606, "lon": 77.6387},
    {"id": "INDIRANAGAR", "name": "Indiranagar (100 Ft Rd south)", "lat": 12.9668, "lon": 77.6410},
    {"id": "AGARA", "name": "Agara", "lat": 12.9238, "lon": 77.6528},
    {"id": "IBBALUR", "name": "Ibbalur", "lat": 12.9200, "lon": 77.6640},
    {"id": "BELLANDUR", "name": "Bellandur", "lat": 12.9260, "lon": 77.6762},
    {"id": "SARJAPUR_RD", "name": "Sarjapur Rd (Kaikondrahalli)", "lat": 12.9130, "lon": 77.6720},
    {"id": "HARALUR", "name": "Haralur Road", "lat": 12.9065, "lon": 77.6660},
    {"id": "SOMASUNDARA", "name": "Somasundarapalya", "lat": 12.9020, "lon": 77.6560},
]
_DROP_BY_ID = {a["id"]: a for a in DROP_AREAS}
_DROP_BY_NAME = {a["name"].lower(): a for a in DROP_AREAS}

# ---- congestion hotspots (small junction polygons) -------------------------
HOTSPOTS: dict[str, dict] = {
    "SILK_BOARD": {
        "label": "Silk Board junction",
        # Elongated along Hosur Rd / ORR: Silk Board queues spill ~700 m each way.
        "polygon": [[77.6168, 12.9165], [77.6195, 12.9222], [77.6250, 12.9240],
                    [77.6305, 12.9212], [77.6312, 12.9160], [77.6262, 12.9118],
                    [77.6200, 12.9120], [77.6168, 12.9165]],
    },
    "AGARA": {
        "label": "Agara junction (ORR x Sarjapur Rd)",
        "polygon": [[77.6425, 12.9240], [77.6440, 12.9280], [77.6485, 12.9295],
                    [77.6522, 12.9270], [77.6515, 12.9228], [77.6470, 12.9212],
                    [77.6425, 12.9240]],
    },
    "SONY_WORLD": {
        "label": "Sony World signal, Koramangala",
        "polygon": [[77.6235, 12.9355], [77.6245, 12.9390], [77.6285, 12.9398],
                    [77.6305, 12.9372], [77.6295, 12.9343], [77.6255, 12.9338],
                    [77.6235, 12.9355]],
    },
    "EJIPURA": {
        "label": "Ejipura signal (Inner Ring Rd)",
        "polygon": [[77.6265, 12.9425], [77.6275, 12.9465], [77.6320, 12.9472],
                    [77.6340, 12.9445], [77.6325, 12.9415], [77.6285, 12.9408],
                    [77.6265, 12.9425]],
    },
    "BELLANDUR_ORR": {
        "label": "Bellandur ORR stretch",
        "polygon": [[77.6735, 12.9235], [77.6745, 12.9320], [77.6775, 12.9355],
                    [77.6805, 12.9330], [77.6800, 12.9250], [77.6770, 12.9220],
                    [77.6735, 12.9235]],
    },
    "DOMLUR": {
        "label": "Domlur flyover",
        "polygon": [[77.6350, 12.9595], [77.6358, 12.9632], [77.6395, 12.9642],
                    [77.6425, 12.9622], [77.6418, 12.9588], [77.6380, 12.9578],
                    [77.6350, 12.9595]],
    },
}
for _hid, _h in HOTSPOTS.items():
    _h["id"] = _hid

# ---- arterial roads (approximate centrelines) ------------------------------
ARTERIALS: dict[str, list[list[float]]] = {
    "Outer Ring Rd": [[77.6000, 12.9168], [77.6238, 12.9177], [77.6330, 12.9205],
                      [77.6420, 12.9235], [77.6480, 12.9255], [77.6560, 12.9250],
                      [77.6640, 12.9215], [77.6720, 12.9235], [77.6775, 12.9300],
                      [77.6850, 12.9360], [77.6960, 12.9480], [77.7010, 12.9560]],
    "Hosur Rd": [[77.6100, 12.9430], [77.6150, 12.9330], [77.6180, 12.9240],
                 [77.6238, 12.9177], [77.6280, 12.9080], [77.6330, 12.8990],
                 [77.6400, 12.8880]],
    "Sarjapur Rd": [[77.6270, 12.9368], [77.6340, 12.9300], [77.6420, 12.9265],
                    [77.6480, 12.9255], [77.6560, 12.9235], [77.6640, 12.9200],
                    [77.6720, 12.9130], [77.6800, 12.9080], [77.6900, 12.9040]],
    "Inner Ring Rd": [[77.6268, 12.9368], [77.6300, 12.9440], [77.6340, 12.9520],
                      [77.6385, 12.9610], [77.6410, 12.9700]],
    "100 Ft Rd Indiranagar": [[77.6385, 12.9610], [77.6410, 12.9700], [77.6405, 12.9790]],
}
ARTERIAL_HALF_WIDTH_KM = 0.25  # points within 250 m of a centreline count as arterial

ROAD_ARTERIAL = "arterial"
ROAD_INTERIOR = "interior"


def _cell(lat: float, lon: float) -> tuple[int, int]:
    """~110 m grid cell, used to cache static per-point lookups."""
    return int(round(lat * 1000)), int(round(lon * 1000))


@functools.lru_cache(maxsize=65536)
def _road_class_cell(cell: tuple[int, int]) -> str:
    lat, lon = cell[0] / 1000.0, cell[1] / 1000.0
    for line in ARTERIALS.values():
        if polyline_km(lat, lon, line) <= ARTERIAL_HALF_WIDTH_KM:
            return ROAD_ARTERIAL
    for h in HOTSPOTS.values():  # junction polygons sit on arterials by construction
        if point_in_polygon(lat, lon, h["polygon"]):
            return ROAD_ARTERIAL
    return ROAD_INTERIOR


def road_class(lat: float, lon: float) -> str:
    """'arterial' (ORR, Hosur Rd, Sarjapur Rd, IRR, hotspots) or 'interior'."""
    try:
        return _road_class_cell(_cell(float(lat), float(lon)))
    except (TypeError, ValueError):
        return ROAD_INTERIOR


def is_arterial(lat: float, lon: float) -> bool:
    return road_class(lat, lon) == ROAD_ARTERIAL


def hotspot_at(lat: float, lon: float) -> Optional[str]:
    """Hotspot id whose polygon contains the point, else None."""
    for hid, h in HOTSPOTS.items():
        if point_in_polygon(lat, lon, h["polygon"]):
            return hid
    return None


@functools.lru_cache(maxsize=65536)
def _nearest_area_cell(cell: tuple[int, int]) -> str:
    lat, lon = cell[0] / 1000.0, cell[1] / 1000.0
    best = min(DROP_AREAS, key=lambda a: haversine_km(lat, lon, a["lat"], a["lon"]))
    return best["id"]


def zone_of(lat: float, lon: float) -> str:
    """Zone id for fleet.state: a hotspot id if inside one, else the nearest
    drop area id (e.g. 'HSR_S2'), or 'HUB' within 150 m of the dark store."""
    try:
        lat, lon = float(lat), float(lon)
    except (TypeError, ValueError):
        return "UNKNOWN"
    if math.isnan(lat) or math.isnan(lon):
        return "UNKNOWN"
    if haversine_km(lat, lon, HUB_LAT, HUB_LON) <= 0.15:
        return "HUB"
    return hotspot_at(lat, lon) or _nearest_area_cell(_cell(lat, lon))


def zone_label(zone_id: str) -> str:
    """Human label for any zone id (hotspot, drop area, HUB, CITY)."""
    if zone_id in HOTSPOTS:
        return HOTSPOTS[zone_id]["label"]
    if zone_id in _DROP_BY_ID:
        return _DROP_BY_ID[zone_id]["name"]
    return {"HUB": HUB["name"], "CITY": "City-wide"}.get(zone_id, zone_id)


def drop_area(key: str) -> Optional[dict]:
    """Look up a drop area by id ('KOR_5') or name ('Koramangala 5th Block')."""
    if not key:
        return None
    return _DROP_BY_ID.get(key) or _DROP_BY_NAME.get(str(key).lower())


def hotspot(zone_id: str) -> Optional[dict]:
    return HOTSPOTS.get(zone_id)


def random_drop(rng: random.Random, jitter_km: float = 0.15,
                area: Optional[str] = None) -> dict:
    """Random drop point: a (given or random) area plus up to `jitter_km` offset.
    Returns {"lat", "lon", "area", "areaId"}."""
    a = drop_area(area) if area else None
    a = a or rng.choice(DROP_AREAS)
    ang = rng.uniform(0, 2 * math.pi)
    r = jitter_km * math.sqrt(rng.random())
    dlat = (r * math.cos(ang)) / 111.2
    dlon = (r * math.sin(ang)) / (111.2 * math.cos(math.radians(a["lat"])))
    return {"lat": round(a["lat"] + dlat, 6), "lon": round(a["lon"] + dlon, 6),
            "area": a["name"], "areaId": a["id"]}
