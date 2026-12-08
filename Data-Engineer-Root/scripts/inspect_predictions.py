# Mostra DE QUAIS PARADAS vieram as previsoes de cada linha e se elas servem para o projeto.
# So le o Kafka e arquivos locais e imprime na tela. Nao grava nada.
# Uso: python scripts/inspect_predictions.py
import json
import os
import sys
import time
import uuid

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

TOPIC = 'sptrans.predictions.raw'


def collect(records):
    # records: lista de eventos. Devolve {cl: {cp: {nome, lat, lon, veiculos}}}
    out = {}
    for ev in records:
        payload = ev.get('payload')
        if not isinstance(payload, dict):
            continue
        for p in payload.get('ps') or []:
            vs = p.get('vs') or []
            if not vs:
                continue
            st = out.setdefault(str(ev.get('key')), {}).setdefault(
                p.get('cp'), {'nome': p.get('np'), 'lat': p.get('py'), 'lon': p.get('px'), 'veiculos': 0})
            st['veiculos'] += len(vs)
    return out


def in_bbox(lat, lon, b):
    try:
        return b['min_lat'] <= lat <= b['max_lat'] and b['min_lon'] <= lon <= b['max_lon']
    except Exception:
        return False


def read_events(bootstrap, idle_s=10):
    from confluent_kafka import Consumer
    c = Consumer({'bootstrap.servers': bootstrap, 'group.id': 'insp-' + uuid.uuid4().hex[:8],
                  'auto.offset.reset': 'earliest', 'enable.auto.commit': False})
    c.subscribe([TOPIC])
    events, last = [], time.time()
    while time.time() - last < idle_s:
        msg = c.poll(1.0)
        if msg is None or msg.error():
            continue
        last = time.time()
        try:
            events.append(json.loads(msg.value()))
        except Exception:
            pass
    c.close()
    return events


def main():
    from common import settings
    with open(os.path.join(settings.CONFIG_DIR, 'region.json'), encoding='utf-8') as f:
        bbox = json.load(f)['bbox']
    names = {}
    with open(os.path.join(settings.REFERENCE_DIR, 'lines.json'), encoding='utf-8') as f:
        for x in json.load(f):
            names[str(x['cl'])] = x['sign'] + ' s' + str(x['direction'])
    ref = set()
    with open(os.path.join(settings.REFERENCE_DIR, 'stops.jsonl'), encoding='utf-8') as f:
        for line in f:
            if line.strip():
                ref.add(json.loads(line)['cp'])

    print('Lendo o Kafka (pode levar ~15 s)...')
    data = collect(read_events(os.getenv('KAFKA_BOOTSTRAP', 'kafka:29092')))
    print('Paradas de referencia (stops.jsonl):', len(ref))
    for cl, stops in sorted(data.items(), key=lambda kv: names.get(kv[0], kv[0])):
        n_ref = sum(1 for cp in stops if cp in ref)
        n_box = sum(1 for s in stops.values() if in_bbox(s['lat'], s['lon'], bbox))
        print('\n' + names.get(cl, cl) + ': paradas com previsao =', len(stops),
              '| em stops.jsonl =', n_ref, '| dentro da regiao =', n_box)
        for cp, s in sorted(stops.items(), key=lambda kv: -kv[1]['veiculos'])[:4]:
            marca = ('REF ' if cp in ref else '') + ('REGIAO' if in_bbox(s['lat'], s['lon'], bbox) else '')
            print('   ', cp, str(s['nome'])[:28].ljust(28), 'veic:', s['veiculos'], marca)


if __name__ == '__main__':
    main()
