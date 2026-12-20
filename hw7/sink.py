import pyarrow as pa

from broker import consume
from storage import answers


def append(row):
    key = row["vacancy_id"]
    if key not in seen:
        table.append(pa.Table.from_pylist([row], schema=table.schema().as_arrow()))
        seen.add(key)


if __name__ == "__main__":
    table = answers()
    seen = set(table.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist())
    consume("answers", "iceberg-sink", append)
