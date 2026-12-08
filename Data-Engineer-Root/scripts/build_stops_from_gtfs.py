"""Gera data/reference/stops.jsonl a partir do GTFS (paradas de TODAS as linhas, nao so as de corredor).

Por que: a API Olho Vivo so lista paradas de corredor, mas o GTFS lista as paradas de cada linha.
O stop_id do GTFS e o MESMO codigo (cp) que a API usa. O Spark cruza o GPS de cada onibus
com as paradas da linha dele (por line_code) e descobre quando o onibus passou numa parada.

ESTE SCRIPT GRAVA ARQUIVOS (diferente dos de diagnostico):
  - data/reference/stops.jsonl  (substitui o atual; o antigo vira stops_corridor_only.jsonl)

Uso (dentro do container "tools"):
  python scripts/build_stops_from_gtfs.py            # so as linhas do lines.json (14 codigos)
  python scripts/build_stops_from_gtfs.py --city     # todas as linhas que a API mostra agora

Precisa de data/raw/gtfs/ com stops.txt, stop_times.txt e trips.txt.
"""
import csv
import json
import os
import shutil
import sys
from collections import defaultdict

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def read_csv(path):
    with open(path, encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def load_gtfs(gtfs_dir):
    """Devolve (paradas, paradas_por_rota). paradas: {stop_id: (nome, lat, lon)}."""
    stops = {}
    for r in read_csv(os.path.join(gtfs_dir, "stops.txt")):
        stops[r["stop_id"].strip()] = (r["stop_name"].strip(), float(r["stop_lat"]), float(r["stop_lon"]))
    route_of_trip = {r["trip_id"]: r["route_id"] for r in read_csv(os.path.join(gtfs_dir, "trips.txt"))}
    route_stops = defaultdict(set)
    for r in read_csv(os.path.join(gtfs_dir, "stop_times.txt")):
        route = route_of_trip.get(r["trip_id"])
        if route:
            route_stops[route].add(r["stop_id"].strip())
    return stops, route_stops


def in_bbox(lat, lon, b):
    return b["min_lat"] <= lat <= b["max_lat"] and b["min_lon"] <= lon <= b["max_lon"]


def build_rows(lines, stops, route_stops, corridor_cps, bbox):
    """lines: lista de {cl, sign}. Uma linha por (cl, parada). As duas direcoes da rota
    compartilham a uniao das paradas (o GTFS tem os dois sentidos juntos)."""
    rows, missing = [], []
    for ln in lines:
        ids = route_stops.get(ln["sign"])
        if not ids:
            missing.append(ln["sign"])
            continue
        for sid in sorted(ids):
            if sid not in stops or not sid.isdigit():
                continue
            name, lat, lon = stops[sid]
            rows.append({"cl": int(ln["cl"]), "cp": int(sid), "np": name, "ed": None,
                         "py": lat, "px": lon,
                         "in_corridor": int(sid) in corridor_cps,
                         "in_region": in_bbox(lat, lon, bbox)})
    return rows, sorted(set(missing))


def lines_from_snapshot(snapshot):
    """O /Posicao traz, para cada linha rodando, 'c' (letreiro completo, ex. 5105-10) e 'cl'."""
    out, seen = [], set()
    for ln in (snapshot or {}).get("l") or []:
        c, cl = ln.get("c"), ln.get("cl")
        if c and cl is not None and cl not in seen:
            seen.add(cl)
            out.append({"cl": cl, "sign": c})
    return out


def main():
    from common import settings
    from common.sptrans_client import SPTransClient

    city = "--city" in sys.argv
    gtfs_dir = os.path.join(settings.DATA_DIR, "raw")
    for name in ("stops.txt", "stop_times.txt", "trips.txt"):
        if not os.path.exists(os.path.join(gtfs_dir, name)):
            raise SystemExit(f"Falta {name} em {gtfs_dir}. Copie os arquivos do GTFS para data/raw/gtfs/")

    with open(os.path.join(settings.CONFIG_DIR, "region.json"), encoding="utf-8") as f:
        cfg = json.load(f)
    client = SPTransClient(settings.SPTRANS_TOKEN, settings.SPTRANS_BASE_URL)
    client.authenticate()

    # paradas de corredor (so para marcar in_corridor)
    corridor_cps = set()
    for c in client.corridors() or []:
        for s in client.stops_by_corridor(c["cc"]) or []:
            corridor_cps.add(int(s["cp"]))

    if city:
        lines = lines_from_snapshot(client.positions_all())
        print("linhas na API agora:", len(lines))
    else:
        with open(os.path.join(settings.REFERENCE_DIR, "lines.json"), encoding="utf-8") as f:
            lines = json.load(f)
            lines = [{"cl": x["cl"], "sign": x["sign"]} for x in lines]
        print("linhas do lines.json:", len(lines))

    stops, route_stops = load_gtfs(gtfs_dir)
    rows, missing = build_rows(lines, stops, route_stops, corridor_cps, cfg["bbox"])
    if not rows:
        raise SystemExit("Nenhuma parada gerada. Confira se os letreiros do GTFS batem com os da API.")

    target = os.path.join(settings.REFERENCE_DIR, "stops.jsonl")
    backup = os.path.join(settings.REFERENCE_DIR, "stops_corridor_only.jsonl")
    if os.path.exists(target) and not os.path.exists(backup):
        shutil.copyfile(target, backup)
        print("backup do arquivo antigo:", backup)
    with open(target, "w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")

    print("OK:", len(rows), "linhas de parada |", len({r['cp'] for r in rows}), "paradas distintas |",
          sum(r["in_corridor"] for r in rows), "em corredor |", sum(r["in_region"] for r in rows), "na regiao")
    if missing:
        print("linhas sem paradas no GTFS (", len(missing), "):", ", ".join(missing[:15]))


if __name__ == "__main__":
    main()
