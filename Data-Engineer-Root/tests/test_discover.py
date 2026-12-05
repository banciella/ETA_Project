from scripts.discover_region import discover

CFG = {"bbox": {"min_lat": -23.63, "max_lat": -23.565, "min_lon": -46.63, "max_lon": -46.58},
       "line_search_terms": ["SACOMA"], "explicit_lines": [], "min_stops_in_region": 2,
       "max_line_codes": 5, "corridor_name_contains": ["TIRADENTES"]}

IN = {"py": -23.60, "px": -46.60}
OUT = {"py": -23.40, "px": -46.40}


class FakeClient:
    def corridors(self):
        return [{"cc": 9, "nc": "Expresso Tiradentes"}, {"cc": 8, "nc": "Campo Limpo"}]

    def stops_by_corridor(self, cc):
        assert cc == 9
        return [{"cp": 100}]

    def search_lines(self, term):
        return [{"cl": 1, "lt": "4113", "tl": 10, "sl": 1, "tp": "A", "ts": "B", "lc": False},
                {"cl": 2, "lt": "9999", "tl": 10, "sl": 1, "tp": "C", "ts": "D", "lc": False}]

    def stops_by_line(self, cl):
        if cl == 1:
            return [{"cp": 100, "np": "S1", **IN}, {"cp": 101, "np": "S2", **IN}, {"cp": 102, "np": "S3", **OUT}]
        return [{"cp": 200, "np": "X", **OUT}]


def test_discover_keeps_only_lines_in_region_and_flags_corridor():
    lines, stops, _ = discover(FakeClient(), CFG)
    assert [l["sign"] for l in lines] == ["4113-10"]
    flags = {s["cp"]: (s["in_corridor"], s["in_region"]) for s in stops}
    assert flags == {100: (True, True), 101: (False, True), 102: (False, False)}
