import numpy as np
import pandas as pd

from scripts.baseline import dedupe_predictions, historical_mean_model, official_report, rain_effect, to_markdown


def _pva():
    t0 = pd.Timestamp("2026-12-04 21:00", tz="UTC")
    return pd.DataFrame({
        "line_code": [1, 1, 1], "vehicle_id": ["a", "a", "a"], "stop_id": [10, 10, 11],
        "observed_ts": [t0, t0, t0], "arrival_ts": [t0 + pd.Timedelta("8min"), t0 + pd.Timedelta("80min"), t0 + pd.Timedelta("3min")],
        "horizon_s": [480, 4800, 180], "official_error_s": [-120, 999, 60], "in_corridor": [True, True, False]})


def test_dedupe_keeps_first_arrival():
    d = dedupe_predictions(_pva())
    assert len(d) == 2 and 999 not in d["official_error_s"].values


def test_official_report_numbers():
    r = official_report(_pva())
    assert r["geral"]["n"] == 2 and r["geral"]["MAE_min"] == 1.5
    assert set(r["por_horizonte"]) == {"0-5 min", "5-10 min"}


def test_historical_model_beats_global_mean_on_structured_data():
    rng = np.random.default_rng(0)
    n = 400
    seg = pd.DataFrame({"line_code": 1, "from_stop": rng.integers(0, 4, n), "hour_local": 18,
                        "is_raining": rng.random(n) > 0.5, "from_ts": pd.date_range("2026-12-01", periods=n, freq="5min"),
                        "segment_in_corridor": False, "speed_kmh": 20.0})
    seg["to_stop"] = seg["from_stop"] + 1
    seg["travel_s"] = 60 + seg["from_stop"] * 60 + seg["is_raining"] * 45 + rng.normal(0, 5, n)
    r = historical_mean_model(seg)
    assert r["MAE_media_historica_s"] < r["MAE_media_global_s"] / 3
    md = to_markdown(official_report(_pva()), r, rain_effect(seg), now="x")
    assert "v0" in md and "| segment_in_corridor |" in md


def test_historical_model_needs_data():
    assert "poucos dados" in historical_mean_model(pd.DataFrame({"from_ts": [], "travel_s": []}))["status"]
