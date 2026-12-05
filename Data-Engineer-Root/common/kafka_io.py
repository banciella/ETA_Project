"""Produtor Kafka com configuração segura (idempotente, acks=all)."""
import json
import logging

log = logging.getLogger(__name__)


class EventPublisher:
    def __init__(self, bootstrap: str, producer=None):
        if producer is None:
            from confluent_kafka import Producer  # import tardio p/ facilitar testes
            producer = Producer({
                "bootstrap.servers": bootstrap,
                "acks": "all",
                "enable.idempotence": True,
                "compression.type": "lz4",
                "linger.ms": 50,
            })
        self._p = producer
        self.failed = 0

    def _on_delivery(self, err, msg):
        if err is not None:
            self.failed += 1
            log.error("Falha ao entregar no Kafka: %s", err)

    def publish(self, topic: str, event: dict):
        self._p.produce(
            topic,
            key=event["key"].encode("utf-8"),
            value=json.dumps(event, ensure_ascii=False).encode("utf-8"),
            on_delivery=self._on_delivery,
        )
        self._p.poll(0)

    def flush(self, timeout: float = 10.0):
        return self._p.flush(timeout)
