"""Produtores: perguntam pras APIs de tempos em tempos (polling) e publicam
cada resposta como um EVENTO no Kafka. Daqui pra frente tudo é streaming.

Uso:  python -m producers.run positions | predictions | weather
"""
import json
import logging
import os
import signal
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common import settings  # noqa: E402
from common.events import build_event  # noqa: E402
from common.kafka_io import EventPublisher  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")

_running = True


def _stop(*_):
    global _running
    _running = False


signal.signal(signal.SIGTERM, _stop)
signal.signal(signal.SIGINT, _stop)


def load_lines(path=None):
    path = path or os.path.join(settings.REFERENCE_DIR, "lines.json")
    if not os.path.exists(path):
        raise SystemExit("lines.json não existe. Rode antes: docker compose run --rm tools python scripts/discover_region.py")
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def load_region(path=None):
    path = path or os.path.join(settings.CONFIG_DIR, "region.json")
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def sptrans_cycle(client, publisher, lines, entity, log):
    """Uma rodada: busca todas as linhas e publica 1 evento por linha."""
    fetch = client.positions_by_line if entity == "positions" else client.predictions_by_line
    topic = settings.TOPIC_POSITIONS if entity == "positions" else settings.TOPIC_PREDICTIONS
    ok = 0
    for ln in lines:
        try:
            payload = fetch(ln["cl"])
        except Exception as e:  # uma linha com erro não derruba as outras
            log.error("cl=%s falhou: %s", ln["cl"], e)
            continue
        if payload is None:
            continue
        publisher.publish(topic, build_event("sptrans", entity, str(ln["cl"]), payload))
        ok += 1
    publisher.flush()
    return ok


def weather_cycle(session, publisher, points, log):
    ok = 0
    for pt in points:
        try:
            r = session.get("https://api.open-meteo.com/v1/forecast", params={
                "latitude": pt["lat"], "longitude": pt["lon"],
                "current": "temperature_2m,precipitation,rain,weather_code,cloud_cover,wind_speed_10m",
                "timezone": "America/Sao_Paulo",
            }, timeout=20)
            r.raise_for_status()
            payload = r.json()
        except Exception as e:
            log.error("clima %s falhou: %s", pt["name"], e)
            continue
        payload["point_name"] = pt["name"]
        publisher.publish(settings.TOPIC_WEATHER, build_event("open-meteo", "weather", pt["name"], payload))
        ok += 1
    publisher.flush()
    return ok


def loop(interval_s, cycle, log):
    while _running:
        start = time.time()
        n = cycle()
        log.info("rodada ok: %d eventos em %.1fs", n, time.time() - start)
        while _running and time.time() - start < interval_s:
            time.sleep(0.5)
    log.info("encerrando com segurança")


def main(entity):
    log = logging.getLogger(entity)
    publisher = EventPublisher(settings.KAFKA_BOOTSTRAP)
    if entity in ("positions", "predictions"):
        from common.sptrans_client import SPTransClient
        client = SPTransClient(settings.SPTRANS_TOKEN, settings.SPTRANS_BASE_URL)
        client.authenticate()
        lines = load_lines()
        interval = settings.POSITIONS_INTERVAL_S if entity == "positions" else settings.PREDICTIONS_INTERVAL_S
        log.info("monitorando %d códigos de linha a cada %ss", len(lines), interval)
        loop(interval, lambda: sptrans_cycle(client, publisher, lines, entity, log), log)
    elif entity == "weather":
        import requests
        session = requests.Session()
        points = load_region()["weather_points"]
        loop(settings.WEATHER_INTERVAL_S, lambda: weather_cycle(session, publisher, points, log), log)
    else:
        raise SystemExit("use: positions | predictions | weather")
    publisher.flush()


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "")
