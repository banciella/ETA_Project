"""Envelope (contrato) de todo evento publicado no Kafka.

Todo evento tem o mesmo formato, não importa a fonte:
{
  "event_id":   hash determinístico (mesma resposta da API => mesmo id),
  "source":     "sptrans" | "open-meteo",
  "entity":     "positions" | "predictions" | "weather",
  "key":        código da linha (cl) ou ponto do clima,
  "fetched_at": quando o produtor buscou (UTC, ISO 8601),
  "schema_version": 1,
  "payload":    resposta crua da API, sem mexer
}
"""
import hashlib
import json
from datetime import datetime, timezone

SCHEMA_VERSION = 1


def canonical_json(obj) -> str:
    """JSON com chaves ordenadas: o mesmo conteúdo sempre gera o mesmo texto."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def make_event_id(source: str, entity: str, key: str, payload) -> str:
    """Id determinístico: se a API devolver exatamente a mesma coisa duas vezes,
    o id é igual e o Spark descarta a duplicata."""
    raw = f"{source}|{entity}|{key}|{canonical_json(payload)}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def build_event(source: str, entity: str, key: str, payload, fetched_at: datetime | None = None) -> dict:
    fetched_at = fetched_at or datetime.now(timezone.utc)
    return {
        "event_id": make_event_id(source, entity, key, payload),
        "source": source,
        "entity": entity,
        "key": str(key),
        "fetched_at": fetched_at.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
        "schema_version": SCHEMA_VERSION,
        "payload": payload,
    }
