from datetime import datetime, timezone

from common.events import build_event, make_event_id
from common.geo import haversine_m, in_bbox, nearest_stops


def test_event_id_is_deterministic_and_order_independent():
    a = make_event_id("sptrans", "positions", "1273", {"hr": "10:00", "vs": [{"p": "1", "py": 1}]})
    b = make_event_id("sptrans", "positions", "1273", {"vs": [{"py": 1, "p": "1"}], "hr": "10:00"})
    c = make_event_id("sptrans", "positions", "1273", {"hr": "10:01", "vs": []})
    assert a == b and a != c


def test_build_event_envelope():
    ev = build_event("sptrans", "positions", 1273, {"hr": "x"}, datetime(2026, 12, 4, 13, 0, tzinfo=timezone.utc))
    assert ev["key"] == "1273" and ev["fetched_at"] == "2026-12-04T13:00:00.000Z"
    assert set(ev) == {"event_id", "source", "entity", "key", "fetched_at", "schema_version", "payload"}


def test_haversine_known_distance():
    # ~1 grau de latitude = ~111 km
    assert abs(haversine_m(-23.0, -46.0, -24.0, -46.0) - 111_195) < 200


def test_nearest_stops_orders_and_filters():
    stops = [{"cp": 1, "py": -23.6016, "px": -46.6026}, {"cp": 2, "py": -23.6030, "px": -46.6026},
             {"cp": 3, "py": -23.70, "px": -46.70}, {"cp": 1, "py": -23.6016, "px": -46.6026}]
    out = nearest_stops(-23.6017, -46.6026, stops, k=3, max_m=800)
    assert [s["cp"] for s in out] == [1, 2]
    assert out[0]["distance_m"] < 20 and out[1]["walk_min"] > 1


def test_bbox():
    bbox = {"min_lat": -23.63, "max_lat": -23.565, "min_lon": -46.63, "max_lon": -46.58}
    assert in_bbox(-23.60, -46.60, bbox) and not in_bbox(-23.50, -46.60, bbox)
