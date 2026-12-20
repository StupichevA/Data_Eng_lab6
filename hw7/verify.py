import csv
import json
from collections import Counter
from datetime import datetime

from rules import classify
from storage import BATCH, FIELDS, OUTPUT, TABLE, catalog


def verify():
    batch = json.loads(BATCH.read_text(encoding="utf-8"))
    ids = [row["vacancy_id"] for row in batch]
    if len(set(ids)) != len(batch) or len(set(ids)) < 150:
        raise ValueError("Invalid input batch")
    table = catalog().load_table(TABLE)
    data = table.scan().to_arrow()
    if data.column_names != FIELDS:
        raise ValueError(data.column_names)
    rows = data.to_pylist()
    counts = Counter(row["vacancy_id"] for row in rows)
    missing = set(ids) - counts.keys()
    unexpected = counts.keys() - set(ids)
    duplicates = [key for key, n in counts.items() if n > 1]
    print(f"snapshot={table.current_snapshot().snapshot_id}")
    print(f"input={len(ids)} rows={len(rows)} distinct={len(counts)}")
    print(f"missing={sorted(missing)} unexpected={sorted(unexpected)} duplicates={duplicates}")
    if missing or unexpected or duplicates:
        raise ValueError("Iceberg integrity check failed")

    by_id = {row["vacancy_id"]: row for row in rows}
    ordered = [by_id[key] for key in ids]
    for item, row in zip(batch, ordered):
        expected = classify(item["name"], item["description"])
        if (row["grade"], row["work_format"]) != expected or row["model"] != "regex-v1":
            raise ValueError(row)
        datetime.fromisoformat(row["answered_at"])
    for column in ("grade", "work_format"):
        print(column, dict(Counter(row[column] for row in ordered)))

    for service in ("producer", "decision", "sink"):
        lines = (OUTPUT / "logs" / f"{service}.log").read_text().splitlines()
        progress = [tuple(map(int, line.split()[2:])) for line in lines]
        if progress != list(enumerate(ids, start=1)):
            raise ValueError(f"{service}: unexpected offsets or IDs")
        print(service, len(progress), "OK")

    with (OUTPUT / "answers.csv").open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=FIELDS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(ordered)


if __name__ == "__main__":
    verify()
