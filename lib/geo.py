"""Small, dependency-free geometry helpers for city-scale distances.

Conventions: functions take `(lat, lon)` arguments; polygons and polylines use
GeoJSON order `[[lon, lat], ...]` (the same as traffic.raw and MapLibre).
At ~15 km scale an equirectangular projection is accurate to well under 1%.
"""
from __future__ import annotations

import math
from typing import Sequence

EARTH_RADIUS_KM = 6371.0088
KM_PER_DEG_LAT = math.pi * EARTH_RADIUS_KM / 180.0  # ~111.2 km


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance in km."""
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = p2 - p1
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_RADIUS_KM * math.asin(min(1.0, math.sqrt(a)))


def manhattan_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """North-south + east-west legs: a rough upper bound for grid-like streets."""
    return haversine_km(lat1, lon1, lat2, lon1) + haversine_km(lat2, lon1, lat2, lon2)


def bearing_deg(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Initial compass bearing 0..360 (0 = north, 90 = east)."""
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dl = math.radians(lon2 - lon1)
    x = math.sin(dl) * math.cos(p2)
    y = math.cos(p1) * math.sin(p2) - math.sin(p1) * math.cos(p2) * math.cos(dl)
    return (math.degrees(math.atan2(x, y)) + 360.0) % 360.0


def interpolate(lat1: float, lon1: float, lat2: float, lon2: float,
                frac: float) -> tuple[float, float]:
    """Point at fraction `frac` (clamped 0..1) along the straight segment."""
    f = 0.0 if frac < 0 else 1.0 if frac > 1 else frac
    return lat1 + (lat2 - lat1) * f, lon1 + (lon2 - lon1) * f


def move_toward(lat: float, lon: float, tlat: float, tlon: float,
                step_km: float) -> tuple[float, float, bool]:
    """Advance up to `step_km` toward the target. Returns (lat, lon, arrived)."""
    d = haversine_km(lat, lon, tlat, tlon)
    if d <= max(step_km, 1e-6):
        return tlat, tlon, True
    nlat, nlon = interpolate(lat, lon, tlat, tlon, step_km / d)
    return nlat, nlon, False


def _xy(lat: float, lon: float, ref_lat: float) -> tuple[float, float]:
    """Local equirectangular projection in km."""
    return (lon * KM_PER_DEG_LAT * math.cos(math.radians(ref_lat)), lat * KM_PER_DEG_LAT)


def point_segment_km(lat: float, lon: float, alat: float, alon: float,
                     blat: float, blon: float) -> float:
    """Distance in km from a point to segment A-B."""
    px, py = _xy(lat, lon, lat)
    ax, ay = _xy(alat, alon, lat)
    bx, by = _xy(blat, blon, lat)
    dx, dy = bx - ax, by - ay
    seg2 = dx * dx + dy * dy
    t = 0.0 if seg2 == 0 else max(0.0, min(1.0, ((px - ax) * dx + (py - ay) * dy) / seg2))
    cx, cy = ax + t * dx, ay + t * dy
    return math.hypot(px - cx, py - cy)


def polyline_km(lat: float, lon: float, line: Sequence[Sequence[float]]) -> float:
    """Distance in km from a point to a polyline `[[lon, lat], ...]` (inf if empty)."""
    if not line:
        return math.inf
    if len(line) == 1:
        return haversine_km(lat, lon, line[0][1], line[0][0])
    best = math.inf
    for (alon, alat), (blon, blat) in zip(line, line[1:]):
        best = min(best, point_segment_km(lat, lon, alat, alon, blat, blon))
    return best


def point_in_polygon(lat: float, lon: float, polygon) -> bool:
    """Ray casting. `polygon` is a ring `[[lon, lat], ...]` (closed or open).
    Malformed polygons return False instead of raising."""
    try:
        n = len(polygon)
        if n < 3:
            return False
        inside = False
        j = n - 1
        for i in range(n):
            xi, yi = float(polygon[i][0]), float(polygon[i][1])
            xj, yj = float(polygon[j][0]), float(polygon[j][1])
            if (yi > lat) != (yj > lat):
                x_cross = (xj - xi) * (lat - yi) / (yj - yi) + xi
                if lon < x_cross:
                    inside = not inside
            j = i
        return inside
    except (TypeError, ValueError, IndexError):
        return False


def polygon_bbox(polygon) -> tuple[float, float, float, float]:
    """(min_lat, min_lon, max_lat, max_lon) for a `[[lon, lat], ...]` ring."""
    lons = [float(p[0]) for p in polygon]
    lats = [float(p[1]) for p in polygon]
    return min(lats), min(lons), max(lats), max(lons)


def polygon_centroid(polygon) -> tuple[float, float]:
    """Vertex-average centre (lat, lon); fine for the small convex-ish zones we use."""
    pts = list(polygon)
    if len(pts) > 1 and list(pts[0]) == list(pts[-1]):
        pts = pts[:-1]
    lat = sum(float(p[1]) for p in pts) / len(pts)
    lon = sum(float(p[0]) for p in pts) / len(pts)
    return lat, lon


def sample_segment(lat1: float, lon1: float, lat2: float, lon2: float,
                   step_km: float = 0.25) -> list[tuple[float, float]]:
    """Evenly spaced points from A to B inclusive, at most `step_km` apart."""
    d = haversine_km(lat1, lon1, lat2, lon2)
    n = max(1, int(math.ceil(d / max(step_km, 1e-3))))
    return [interpolate(lat1, lon1, lat2, lon2, i / n) for i in range(n + 1)]


def segment_touches_polygon(lat1: float, lon1: float, lat2: float, lon2: float,
                            polygon, step_km: float = 0.1) -> bool:
    """True if the straight segment passes through the polygon (sampled)."""
    try:
        bb = polygon_bbox(polygon)
    except (TypeError, ValueError, IndexError):
        return False
    # cheap reject: segment bbox vs polygon bbox
    if (max(lat1, lat2) < bb[0] or min(lat1, lat2) > bb[2]
            or max(lon1, lon2) < bb[1] or min(lon1, lon2) > bb[3]):
        return False
    return any(point_in_polygon(la, lo, polygon)
               for la, lo in sample_segment(lat1, lon1, lat2, lon2, step_km))
