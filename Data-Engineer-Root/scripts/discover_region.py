"""Passo 0: descobre QUAIS linhas e paradas vamos monitorar.

Roda uma vez (e de novo se quiser mudar a região). Gera em data/reference/:
  lines.json     -> linhas escolhidas (código cl, letreiro, sentido)
  stops.jsonl    -> paradas de cada linha, com flag in_corridor
  corridors.json -> corredores da SPTrans (pra consulta)

Regra de escolha: busca linhas pelos termos do config (ex.: SACOMA, IPIRANGA),
mantém as que têm pelo menos N paradas dentro do retângulo (bbox) da região
e fica com as que mais têm paradas lá, até o limite max_line_codes.
"""
import json
import logging
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common import settings  # noqa: E402
from common.geo import in_bbox  # noqa: E402
from common.sptrans_client import SPTransClient  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("discover")


def load_config(path=None):
    path = path or os.path.join(settings.CONFIG_DIR, "region.json")
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def discover(client, cfg):
    # 1) corredores e paradas de corredor
    corridors = client.corridors() or []
    wanted = [c for c in corridors if any(t.upper() in str(c.get("nc", "")).upper() for t in cfg["corridor_name_contains"])]
    corridor_stops = set()
    for c in wanted:
        for s in client.stops_by_corridor(c["cc"]) or []:
            corridor_stops.add(s["cp"])
    log.info("Corredores alvo: %s | paradas em corredor: %d", [c.get("nc") for c in wanted], len(corridor_stops))

    # 2) linhas candidatas
    candidates = {}
    for term in cfg["line_search_terms"] + cfg.get("explicit_lines", []):
        for ln in client.search_lines(term) or []:
            candidates[ln["cl"]] = ln
    log.info("Linhas candidatas: %d", len(candidates))

    # 3) paradas de cada linha + quantas caem na região
    scored = []
    stops_by_cl = {}
    explicit = {str(x) for x in cfg.get("explicit_lines", [])}
    for cl, ln in candidates.items():
        stops = client.stops_by_line(cl) or []
        n_in = sum(1 for s in stops if in_bbox(s["py"], s["px"], cfg["bbox"]))
        stops_by_cl[cl] = stops
        is_explicit = str(ln.get("lt")) in explicit
        if n_in >= cfg["min_stops_in_region"] or is_explicit:
            scored.append((is_explicit, n_in, ln))
    scored.sort(key=lambda x: (x[0], x[1]), reverse=True)
    chosen = [ln for _, _, ln in scored[: cfg["max_line_codes"]]]

    lines = [{
        "cl": ln["cl"],
        "sign": f"{ln['lt']}-{ln['tl']}",
        "direction": ln["sl"],
        "main_terminal": ln.get("tp"),
        "secondary_terminal": ln.get("ts"),
        "circular": ln.get("lc"),
    } for ln in chosen]

    stops_rows = []
    for ln in chosen:
        for s in stops_by_cl[ln["cl"]]:
            stops_rows.append({
                "cl": ln["cl"], "cp": s["cp"], "np": s.get("np"), "ed": s.get("ed"),
                "py": s["py"], "px": s["px"],
                "in_corridor": s["cp"] in corridor_stops,
                "in_region": in_bbox(s["py"], s["px"], cfg["bbox"]),
            })
    return lines, stops_rows, corridors


def write_outputs(lines, stops_rows, corridors, out_dir):
    os.makedirs(out_dir, exist_ok=True)
    with open(os.path.join(out_dir, "lines.json"), "w", encoding="utf-8") as f:
        json.dump(lines, f, ensure_ascii=False, indent=2)
    with open(os.path.join(out_dir, "stops.jsonl"), "w", encoding="utf-8") as f:
        for r in stops_rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    with open(os.path.join(out_dir, "corridors.json"), "w", encoding="utf-8") as f:
        json.dump(corridors, f, ensure_ascii=False, indent=2)


def main():
    cfg = load_config()
    client = SPTransClient(settings.SPTRANS_TOKEN, settings.SPTRANS_BASE_URL)
    client.authenticate()
    lines, stops_rows, corridors = discover(client, cfg)
    if not lines:
        log.error("Nenhuma linha encontrada. Ajuste line_search_terms/bbox em config/region.json")
        sys.exit(1)
    write_outputs(lines, stops_rows, corridors, settings.REFERENCE_DIR)
    log.info("OK: %d códigos de linha, %d paradas (%d em corredor)",
             len(lines), len(stops_rows), sum(r["in_corridor"] for r in stops_rows))
    for ln in lines:
        log.info("  %s sentido %s  %s <-> %s", ln["sign"], ln["direction"], ln["main_terminal"], ln["secondary_terminal"])


if __name__ == "__main__":
    main()
