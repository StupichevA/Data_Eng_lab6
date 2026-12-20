"""Read the retained messages without changing either service's offsets."""
import json
from datetime import datetime

from confluent_kafka import Consumer, TopicPartition
from jsonschema import Draft202012Validator

from broker import CONFIG
from storage import BATCH, HERE, OUTPUT, TABLE, catalog


def check(client, topic, expected):
    schema = json.loads((HERE / f"{topic}.schema.json").read_text())
    Draft202012Validator.check_schema(schema)
    validator = Draft202012Validator(schema)
    partition = TopicPartition(topic, 0, 0)
    bounds = client.get_watermark_offsets(partition, timeout=10)
    if bounds != (0, len(expected)):
        raise ValueError(f"{topic}: unexpected offsets {bounds}")
    client.assign([partition])
    for offset, row in enumerate(expected):
        msg = client.poll(10)
        if msg is None or msg.error() or msg.offset() != offset:
            raise RuntimeError(f"Cannot read {topic} offset {offset}")
        value = json.loads(msg.value())
        validator.validate(value)
        datetime.fromisoformat(value["sent_at" if topic == "vacancies" else "answered_at"])
        if msg.key() != str(row["vacancy_id"]).encode() or value != row:
            raise ValueError(f"{topic}: mismatch at {offset}")
    print(topic, "offsets", bounds, "schema, keys and values OK")


def main():
    batch = json.loads(BATCH.read_text())
    sent = (OUTPUT / "logs/producer.log").read_text().splitlines()
    for row, line in zip(batch, sent, strict=True):
        row["sent_at"] = line.split()[0]
    saved = catalog().load_table(TABLE).scan().to_arrow().to_pylist()
    by_id = {row["vacancy_id"]: row for row in saved}
    client = Consumer({**CONFIG, "group.id": "hw7-audit", "enable.auto.commit": False})
    try:
        check(client, "vacancies", batch)
        check(client, "answers", [by_id[row["vacancy_id"]] for row in batch])
    finally:
        client.close()


if __name__ == "__main__":
    main()
