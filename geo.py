"""Small geodesy helpers (stdlib only).

Coordinates are (lat, lon) in degrees. Distances in metres.
"""
import math

EARTH_R = 6_371_000.0


def haversine_m(a, b):
    lat1, lon1 = math.radians(a[0]), math.radians(a[1])
    lat2, lon2 = math.radians(b[0]), math.radians(b[1])
    dlat = lat2 - lat1
    dlon = lon2 - lon1
    h = math.sin(dlat / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon / 2) ** 2
    return 2 * EARTH_R * math.asin(math.sqrt(h))


def point_in_polygon(point, polygon):
    """Ray-casting test. polygon = list of (lat, lon), not closed."""
    lat, lon = point
    inside = False
    n = len(polygon)
    j = n - 1
    for i in range(n):
        yi, xi = polygon[i]
        yj, xj = polygon[j]
        if (yi > lat) != (yj > lat):
            x_at_lat = (xj - xi) * (lat - yi) / (yj - yi) + xi
            if lon < x_at_lat:
                inside = not inside
        j = i
    return inside


def _to_xy(p, ref):
    """Local equirectangular projection around ref (metres)."""
    x = math.radians(p[1] - ref[1]) * EARTH_R * math.cos(math.radians(ref[0]))
    y = math.radians(p[0] - ref[0]) * EARTH_R
    return (x, y)


def point_to_segment_m(p, a, b):
    px, py = _to_xy(p, a)
    bx, by = _to_xy(b, a)
    if bx == 0 and by == 0:
        return math.hypot(px, py)
    t = max(0.0, min(1.0, (px * bx + py * by) / (bx * bx + by * by)))
    dx = px - t * bx
    dy = py - t * by
    return math.hypot(dx, dy)


def point_to_polyline_m(p, polyline):
    if len(polyline) == 1:
        return haversine_m(p, polyline[0])
    return min(point_to_segment_m(p, polyline[i], polyline[i + 1])
               for i in range(len(polyline) - 1))


def interpolate(a, b, frac):
    return (a[0] + (b[0] - a[0]) * frac, a[1] + (b[1] - a[1]) * frac)


def bearing_deg(a, b):
    lat1, lon1 = math.radians(a[0]), math.radians(a[1])
    lat2, lon2 = math.radians(b[0]), math.radians(b[1])
    dlon = lon2 - lon1
    x = math.sin(dlon) * math.cos(lat2)
    y = math.cos(lat1) * math.sin(lat2) - math.sin(lat1) * math.cos(lat2) * math.cos(dlon)
    return (math.degrees(math.atan2(x, y)) + 360) % 360
