import json
from datetime import datetime, timezone

from confluent_kafka import Consumer, Producer

CONFIG = {"bootstrap.servers": "127.0.0.1:19092"}


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def writer():
    return Producer({**CONFIG, "enable.idempotence": True, "message.timeout.ms": 15000})


def send(client, topic, row):
    errors = []
    client.produce(topic, key=str(row["vacancy_id"]), value=json.dumps(row, ensure_ascii=False),
                   on_delivery=lambda err, msg: errors.append(err) if err else None)
    if client.flush(20) or errors:
        raise RuntimeError(f"Delivery failed: {errors}")


def consume(topic, group, handle):
    client = Consumer({**CONFIG, "group.id": group, "enable.auto.commit": False,
                       "auto.offset.reset": "earliest", "session.timeout.ms": 10000})
    client.subscribe([topic])
    try:
        while True:
            msg = client.poll(1)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(msg.error())
            row = json.loads(msg.value())
            handle(row)
            client.commit(message=msg, asynchronous=False)
            print(now(), group, msg.offset() + 1, row["vacancy_id"], flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        client.close()
