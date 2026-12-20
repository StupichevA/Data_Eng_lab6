import csv
import subprocess
import sys
from datetime import datetime

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from broker import CONFIG
from storage import FIELDS, HERE, OUTPUT, TABLE, answers

TOPICS = ("vacancies", "answers")


def reset():
    if OUTPUT != HERE / "manual" or TABLE != "gold.regex_answers_manual":
        raise SystemExit("Для сброса используйте ./hw7/demo reset")
    table = answers()
    rows = table.scan().to_arrow().to_pylist()
    archive = OUTPUT / "archive" / datetime.now().strftime("%Y%m%d-%H%M%S-%f")
    archive.mkdir(parents=True)
    with (archive / "iceberg.csv").open("x", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    print(f"Архив ручного прогона: {archive}", flush=True)
    # У этого брокера нет постоянного тома. Новый контейнер начнёт с пустого журнала.
    subprocess.run(["docker", "compose", "-p", "vacancies7manual", "-f",
                    HERE / "manual.yaml", "down"], check=True)
    for name in ("logs", "answers.csv", "batch.json"):
        path = OUTPUT / name
        if path.exists():
            path.rename(archive / name)
    if rows:
        table.delete()
    if table.refresh().scan().count():
        raise RuntimeError("Ручная таблица не пуста")


def init():
    admin = AdminClient(CONFIG)
    existing = admin.list_topics(timeout=10).topics
    for topic in TOPICS:
        if topic not in existing:
            admin.create_topics([NewTopic(topic, 1, 1)])[topic].result()
        print(topic, "OK")


def status(check):
    rows = answers().scan().count()
    print("Iceberg:", rows)
    for topic, group in zip(TOPICS, ("regex-decision", "iceberg-sink")):
        client = Consumer({**CONFIG, "group.id": group, "enable.auto.commit": False})
        try:
            part = TopicPartition(topic, 0)
            low, end = client.get_watermark_offsets(part, timeout=10)
            offset = max(low, client.committed([part], timeout=10)[0].offset)
            print(f"{group}: offset={offset} end={end} lag={end-offset}")
            if check and (end or rows):
                raise SystemExit("Данные уже есть. Повторная отправка отменена.")
        finally:
            client.close()
    log = OUTPUT / "logs/decision.log"
    if log.exists():
        stamps = [datetime.fromisoformat(line.split()[0]) for line in log.read_text().splitlines()]
        if len(stamps) > 1:
            seconds = (stamps[-1] - stamps[0]).total_seconds()
            print(f"Между первым и последним подтверждением с учётом пауз: "
                  f"{60 * (len(stamps)-1) / seconds:.2f} вакансий/мин")


if __name__ == "__main__":
    if sys.argv[1] == "reset":
        reset()
    elif sys.argv[1] == "init":
        init()
    else:
        status(sys.argv[1] == "check")
