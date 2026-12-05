import json
import logging

from common.kafka_io import EventPublisher
from producers import run


class FakeKafka:
    def __init__(self):
        self.msgs = []

    def produce(self, topic, key, value, on_delivery):
        self.msgs.append((topic, key.decode(), json.loads(value)))
        on_delivery(None, None)

    def poll(self, _):
        pass

    def flush(self, _=None):
        return 0


class FakeClient:
    def positions_by_line(self, cl):
        if cl == 2:
            raise RuntimeError("timeout")
        return {"hr": "10:00", "vs": [{"p": "11436", "a": True, "ta": "2026-12-04T13:00:00Z", "py": -23.6, "px": -46.6}]}

    def predictions_by_line(self, cl):
        return {"hr": "10:00", "ps": []}


def test_cycle_publishes_one_event_per_line_and_survives_errors():
    fk = FakeKafka()
    pub = EventPublisher("x", producer=fk)
    n = run.sptrans_cycle(FakeClient(), pub, [{"cl": 1}, {"cl": 2}, {"cl": 3}], "positions", logging.getLogger("t"))
    assert n == 2
    assert [m[0] for m in fk.msgs] == ["sptrans.positions.raw"] * 2
    assert fk.msgs[0][2]["payload"]["vs"][0]["p"] == "11436"
    # mesmo payload em linhas diferentes => event_id diferente (key entra no hash)
    assert fk.msgs[0][2]["event_id"] != fk.msgs[1][2]["event_id"]


def test_predictions_go_to_predictions_topic():
    fk = FakeKafka()
    run.sptrans_cycle(FakeClient(), EventPublisher("x", producer=fk), [{"cl": 1}], "predictions", logging.getLogger("t"))
    assert fk.msgs[0][0] == "sptrans.predictions.raw"
