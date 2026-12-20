import os
from pathlib import Path

from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
OUTPUT = HERE / "manual" if os.environ.get("HW7_MANUAL") else HERE
BATCH = OUTPUT / "batch.json"
TABLE = "gold." + os.environ.get("HW7_TABLE", "regex_answers")
FIELDS = ["vacancy_id", "grade", "work_format", "model", "answered_at"]


def catalog():
    return SqlCatalog("local", uri=f"sqlite:///{ROOT / 'iceberg_catalog.db'}",
                      warehouse=(ROOT / "iceberg_warehouse").as_uri())


def answers():
    schema = Schema(*(NestedField(i, field, LongType() if i == 1 else StringType())
                      for i, field in enumerate(FIELDS, 1)))
    return catalog().create_table_if_not_exists(TABLE, schema)
