# Conta quantos eventos do Kafka vieram COM dados (onibus / previsoes) e quantos vazios.
# So le o Kafka e imprime na tela. Nao grava nada.
# Uso: python scripts/count_events.py 60   (olha os ultimos 60 minutos)
import json
import os
import sys
import time
import uuid
from collections import defaultdict
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

TOPICS = {'positions': 'sptrans.positions.raw', 'predictions': 'sptrans.predictions.raw'}


def count_items(entity, payload):
    # quantos onibus (posicao) ou previsoes (previsao) tem dentro do evento
    if not isinstance(payload, dict):
        return 0
    if entity == 'positions':
        return len(payload.get('vs') or [])
    return sum(len(p.get('vs') or []) for p in (payload.get('ps') or []))


def parse_ts(text):
    return datetime.fromisoformat(text.replace('Z', '+00:00'))


def summarize(records, since):
    out = {}
    for entity, ev in records:
        try:
            if parse_ts(ev['fetched_at']) < since:
                continue
        except Exception:
            continue
        n = count_items(entity, ev.get('payload'))
        st = out.setdefault(entity, {'total': 0, 'com_dados': 0, 'itens': 0,
                                     'linhas': defaultdict(lambda: [0, 0])})
        st['total'] += 1
        st['itens'] += n
        st['linhas'][str(ev.get('key'))][1] += 1
        if n:
            st['com_dados'] += 1
            st['linhas'][str(ev.get('key'))][0] += 1
    return out


def read_topics(bootstrap, idle_s=10):
    from confluent_kafka import Consumer
    c = Consumer({'bootstrap.servers': bootstrap, 'group.id': 'count-' + uuid.uuid4().hex[:8],
                  'auto.offset.reset': 'earliest', 'enable.auto.commit': False})
    c.subscribe(list(TOPICS.values()))
    by_topic = {v: k for k, v in TOPICS.items()}
    records = []
    last = time.time()
    while time.time() - last < idle_s:
        msg = c.poll(1.0)
        if msg is None or msg.error():
            continue
        last = time.time()
        try:
            records.append((by_topic[msg.topic()], json.loads(msg.value())))
        except Exception:
            pass
    c.close()
    return records


def load_names():
    try:
        from common import settings
        with open(os.path.join(settings.REFERENCE_DIR, 'lines.json'), encoding='utf-8') as f:
            return {str(x['cl']): x['sign'] + ' s' + str(x['direction']) for x in json.load(f)}
    except Exception:
        return {}


def main():
    minutes = int(sys.argv[1]) if len(sys.argv) > 1 else 60
    since = datetime.now(timezone.utc) - timedelta(minutes=minutes)
    bootstrap = os.getenv('KAFKA_BOOTSTRAP', 'kafka:29092')
    print('Lendo o Kafka (pode levar ~15 s)... janela: ultimos', minutes, 'min')
    stats = summarize(read_topics(bootstrap), since)
    names = load_names()
    labels = {'positions': ('onibus', 'POSICAO'), 'predictions': ('previsoes', 'PREVISAO')}
    for entity in ('positions', 'predictions'):
        unit, title = labels[entity]
        st = stats.get(entity)
        print('\n=== ' + title + ' ===')
        if not st:
            print('nenhum evento na janela')
            continue
        print('eventos:', st['total'], '| com', unit + ':', st['com_dados'],
              '| vazios:', st['total'] - st['com_dados'], '| total de', unit + ':', st['itens'])
        for key, (ok, tot) in sorted(st['linhas'].items(), key=lambda kv: -kv[1][0]):
            print('  ', names.get(key, key).ljust(14), 'com dados:', ok, 'de', tot)


if __name__ == '__main__':
    main()
