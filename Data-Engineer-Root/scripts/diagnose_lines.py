# Diagnostico: por que o discover_region.py nao achou linhas?
# So le a API e imprime. Nao grava nada.
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common import settings  # noqa: E402
from common.sptrans_client import SPTransClient  # noqa: E402


def inside(py, px, b):
    return b['min_lat'] <= py <= b['max_lat'] and b['min_lon'] <= px <= b['max_lon']


with open(os.path.join(settings.CONFIG_DIR, 'region.json'), encoding='utf-8') as f:
    cfg = json.load(f)
bbox = cfg['bbox']

client = SPTransClient(settings.SPTRANS_TOKEN, settings.SPTRANS_BASE_URL)
client.authenticate()

cstops = {}
for c in client.corridors() or []:
    if any(t.upper() in str(c.get('nc', '')).upper() for t in cfg['corridor_name_contains']):
        for s in client.stops_by_corridor(c['cc']) or []:
            cstops[s['cp']] = s
em_caixa = [s for s in cstops.values() if inside(s['py'], s['px'], bbox)]
print('Paradas do corredor:', len(cstops), '| dentro do bbox:', len(em_caixa))

cands = {}
for term in cfg['line_search_terms']:
    for ln in client.search_lines(term) or []:
        cands[ln['cl']] = ln
print('Linhas candidatas:', len(cands))

rows = []
for cl, ln in cands.items():
    stops = client.stops_by_line(cl) or []
    n_box = sum(1 for s in stops if inside(s['py'], s['px'], bbox))
    n_cor = sum(1 for s in stops if s['cp'] in cstops)
    rows.append((len(stops), n_box, n_cor, str(ln['lt']) + '-' + str(ln['tl']), ln['sl'], cl))

com_paradas = [r for r in rows if r[0] > 0]
print('Linhas com paradas retornadas:', len(com_paradas), 'de', len(rows))
print('(total_paradas, no_bbox, no_corredor, letreiro, sentido, cl)')
for r in sorted(rows, reverse=True)[:15]:
    print(r)
