"""Funções geográficas simples (sem dependências)."""
import math

EARTH_RADIUS_M = 6_371_000.0


def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Distância em metros entre dois pontos (lat/lon em graus)."""
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = p2 - p1
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_RADIUS_M * math.asin(math.sqrt(a))


def nearest_stops(lat: float, lon: float, stops: list[dict], k: int = 3, max_m: float = 800.0) -> list[dict]:
    """Transforma 'onde a pessoa está' em 'paradas mais próximas'.

    stops: lista de dicts com py (lat) e px (lon), como vem da SPTrans.
    Retorna até k paradas dentro de max_m, com distância e minutos a pé (~80 m/min).
    """
    out = []
    seen = set()
    for s in stops:
        if s["cp"] in seen:
            continue
        d = haversine_m(lat, lon, s["py"], s["px"])
        if d <= max_m:
            seen.add(s["cp"])
            out.append({**s, "distance_m": round(d, 1), "walk_min": round(d / 80.0, 1)})
    out.sort(key=lambda x: x["distance_m"])
    return out[:k]


def in_bbox(lat: float, lon: float, bbox: dict) -> bool:
    return bbox["min_lat"] <= lat <= bbox["max_lat"] and bbox["min_lon"] <= lon <= bbox["max_lon"]
