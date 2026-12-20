import json

import pyarrow.compute as pc

from storage import BATCH, catalog


def prepare():
    db = catalog()
    silver = db.load_table("silver.vacancies")
    bronze = db.load_table("bronze.vacancies")
    rows = silver.scan(selected_fields=("vacancy_id", "name", "published_at")).to_arrow()
    ids = rows["vacancy_id"].combine_chunks()
    descriptions = {}
    scan = bronze.scan(selected_fields=("vacancy_id", "description"))
    for block in scan.to_arrow_batch_reader():
        for item in block.filter(pc.is_in(block["vacancy_id"], value_set=ids)).to_pylist():
            key, desc = item["vacancy_id"], item["description"]
            if descriptions.setdefault(key, desc) != desc:
                raise ValueError(f"Ambiguous Bronze description for {key}")

    ordered = sorted(rows.to_pylist(), reverse=True,
                     key=lambda r: (r["published_at"], int(r["vacancy_id"])))
    seen = set()
    batch = []
    for n, row in enumerate(ordered, 1):
        desc = descriptions[row["vacancy_id"]]
        if not isinstance(desc, str):
            raise ValueError(row["vacancy_id"])
        if desc in seen:
            continue
        seen.add(desc)
        batch.append(dict(vacancy_id=int(row["vacancy_id"]), name=row["name"], description=desc))
        if len(batch) == 150:
            break
    if len({v["vacancy_id"] for v in batch}) != 150:
        raise ValueError("Expected 150 distinct vacancy IDs")
    BATCH.write_text(json.dumps(batch, ensure_ascii=False), encoding="utf-8")
    print(f"silver={len(rows)} matched={len(descriptions)} scanned={n} selected={len(batch)}")
    print(ordered[0]["published_at"], row["published_at"])
    for table in (silver, bronze):
        print(table.name(), table.current_snapshot().snapshot_id)


if __name__ == "__main__":
    prepare()
