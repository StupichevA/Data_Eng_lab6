import argparse
import json
import os
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, Window

PROGRAMMER = "Программист, разработчик"
TITLE_RE = r"python|питон|django|fastapi"
BRONZE = "local.bronze.vacancies"
SILVER = "local.silver.vacancies"
GOLD = "local.gold.skill_stacks"
QUALITY = ["quality_salary", "quality_date", "quality_required", "quality_skills"]
SYNONYMS = json.loads(Path(__file__).with_name("hw3_synonyms.json").read_text(encoding="utf-8"))

def spark_session(catalog_db, warehouse):
    return (SparkSession.builder.master("local[*]").appName("hw3-iceberg-pyspark")
        .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,org.xerial:sqlite-jdbc:3.46.1.0")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
        .config("spark.sql.catalog.local.uri", "jdbc:sqlite:" + os.path.abspath(catalog_db))
        .config("spark.sql.catalog.local.jdbc.user", "")
        .config("spark.sql.catalog.local.jdbc.password", "")
        .config("spark.sql.catalog.local.warehouse", "file:" + os.path.abspath(warehouse))
        .config("spark.sql.shuffle.partitions", "8").getOrCreate())

def create_tables(spark):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.bronze")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.silver")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.gold")
    spark.sql("""CREATE TABLE IF NOT EXISTS local.bronze.vacancies (
      source string, vacancy_id string, status string, snapshot_date string,
      published_at string, area string, employer_id string, employer_inn string,
      employer_ogrn string, employer_name string, name string, role string,
      sphere string, salary_from string, salary_to string, currency string,
      gross string, experience string, schedule string, employment string,
      key_skills string, description string, url string
    ) USING iceberg TBLPROPERTIES ('write.format.default'='parquet')""")
    spark.sql("""CREATE TABLE IF NOT EXISTS local.silver.vacancies (
      vacancy_id string, name string, role string, area string,
      published_at date, salary_net double, currency string, skills array<string>,
      quality_salary boolean, quality_date boolean, quality_required boolean,
      quality_skills boolean, publication_month string
    ) USING iceberg PARTITIONED BY (publication_month)""")
    spark.sql("""CREATE TABLE IF NOT EXISTS local.gold.skill_stacks (
      version string, stack_size int, skill_stack string, vacancy_count long,
      median_salary double, median_eligible boolean, salary_count bigint
    ) USING iceberg""")

    if "salary_count" not in spark.table(GOLD).columns:
        spark.sql(f"ALTER TABLE {GOLD} ADD COLUMN salary_count BIGINT")


def load_bronze(spark, path):
    raw = (spark.read.options(header=True, inferSchema=False, multiLine=True,
                              escape='"', mode="FAILFAST").csv(path))
    raw.writeTo(BRONZE).overwrite(F.lit(True))
    return spark.table(BRONZE)


def normalized_skills(col):
    lookup = F.create_map(*[F.lit(x) for pair in SYNONYMS.items() for x in pair])

    def clean(s):
        s = F.regexp_replace(s, r"[\u200b\u200c\u200d\ufeff]", "")
        s = F.regexp_replace(s, r"[ \t]+", " ")
        s = F.lower(F.regexp_replace(s, r"(?U)^[\s\-+*•.,;]+|[\s\-+*•.,;]+$", ""))
        return F.coalesce(lookup[s], s)

    skills = F.transform(F.split(F.coalesce(col, F.lit("")), ";"), clean)
    tokens = F.flatten(F.transform(skills, lambda x: F.split(x, ", ")))
    tokens = F.transform(tokens, lambda x: F.trim(x))
    return F.array_sort(F.array_distinct(F.filter(tokens, lambda x: x != "")))


def load_silver(spark):
    amount = F.expr("try_cast(replace(trim(salary_from), ',', '.') as double)")
    gross = F.lower(F.trim("gross"))
    net = F.when((F.col("currency") == "RUR") & (amount != 0) & (F.abs(amount) < float("inf")),
                 F.when(gross == "true", amount * 0.87).otherwise(amount))
    s = (spark.table(BRONZE)
         .filter((F.trim("role") == PROGRAMMER) & F.lower("name").rlike(TITLE_RE))
         .withColumn("published_at", F.expr("try_cast(published_at as date)"))
         .withColumn("salary_net", net)
         .withColumn("skills", normalized_skills(F.col("key_skills")))
         # Ищем пропуски и ошибки масштаба. Выход за диапазон только отмечаем для аудита.
         .withColumn("quality_salary", F.coalesce(F.col("salary_net").between(10000, 2000000), F.lit(False)))
         # Невозможные и будущие даты исказили бы месячные партиции.
         .withColumn("quality_date", F.col("published_at").isNotNull() & (F.col("published_at") <= F.current_date()))
         # Без идентификатора нельзя отличить вакансии, без названия нельзя установить сегмент.
         .withColumn("quality_required", (F.trim(F.coalesce("vacancy_id", F.lit(""))) != "") &
                     (F.trim(F.coalesce("name", F.lit(""))) != "") & F.col("published_at").isNotNull())
         # Пустой после нормализации список не должен порождать фиктивный стек.
         .withColumn("quality_skills", F.size("skills") > 0)
         .withColumn("publication_month", F.date_format("published_at", "yyyy-MM"))
         .select("vacancy_id", "name", "role", "area", "published_at", "salary_net",
                 "currency", "skills", *QUALITY, "publication_month"))
    s.writeTo(SILVER).overwrite(F.lit(True))
    return spark.table(SILVER)


def valid_vacancies(silver):
    order = Window.partitionBy("vacancy_id").orderBy(
        F.desc("published_at"), F.desc("salary_net"), "skills")
    return (silver.filter("quality_required AND quality_date AND quality_skills AND salary_net IS NOT NULL")
            .withColumn("rn", F.row_number().over(order)).filter("rn = 1")
            .select("vacancy_id", "skills", "salary_net"))


def aggregate_stacks(valid):
    rows = valid.select("salary_net", "skills")
    parts = []
    names = []
    for k in (1, 2, 3):
        name = f"skill{k}"
        rows = rows.select("salary_net", *names, "skills", F.posexplode("skills").alias("pos", name))
        names.append(name)
        parts.append(rows.select("salary_net", F.lit(k).alias("stack_size"),
                                 F.concat_ws("|", *names).alias("skill_stack")))
        if k < 3:
            rows = rows.select("salary_net", *names, F.expr("slice(skills, pos + 2, size(skills))").alias("skills"))
    return (parts[0].unionByName(parts[1]).unionByName(parts[2])
            .groupBy("stack_size", "skill_stack")
            .agg(F.count("*").alias("vacancy_count"), F.count("salary_net").alias("salary_count"),
                 F.round(F.median("salary_net"), 0).alias("median_salary")))


def write_gold(spark, stacks, threshold):
    version = {30: "hw3", 10: "threshold10"}[threshold]
    gold = (stacks.withColumn("median_eligible", F.col("salary_count") >= threshold)
            .withColumn("median_salary", F.when(F.col("median_eligible"), F.col("median_salary")))
            .withColumn("version", F.lit(version)))
    gold.select(*spark.table(GOLD).columns).writeTo(GOLD).overwrite(F.lit(True))
    snapshot = spark.sql(f"SELECT snapshot_id FROM {GOLD}.refs WHERE name='main'").first()[0]
    if version == "hw3":
        action = "REPLACE" if spark.sql(f"SELECT * FROM {GOLD}.refs WHERE name='hw3'").take(1) else "CREATE"
        spark.sql(f"ALTER TABLE {GOLD} {action} TAG hw3 AS OF VERSION {snapshot}")
    return snapshot


def read_hw3(spark):
    return spark.sql(f"SELECT * FROM {GOLD} VERSION AS OF 'hw3'")


def top10(df):
    rank = Window.partitionBy("stack_size").orderBy(
        F.desc_nulls_last("median_salary"), F.desc("vacancy_count"), "skill_stack")
    return (df.withColumn("rank", F.row_number().over(rank)).filter("rank <= 10")
            .orderBy("stack_size", "rank"))


def compare_versions(spark):
    old = read_hw3(spark).alias("a")
    new = spark.table(GOLD).alias("b")
    diff = old.join(new, ["stack_size", "skill_stack"], "full")
    return diff.select("stack_size", "skill_stack", "b.salary_count",
                       F.col("a.median_salary").alias("hw3_median"),
                       F.col("b.median_salary").alias("new_median"),
                       (~F.col("a.vacancy_count").eqNullSafe(F.col("b.vacancy_count")) |
                        ~F.col("a.salary_count").eqNullSafe(F.col("b.salary_count"))).alias("counts_changed"),
                       (~F.col("a.median_salary").eqNullSafe(F.col("b.median_salary"))).alias("median_changed"))


def reference_hw3(bronze):
    import re
    from collections import defaultdict
    from itertools import combinations
    from statistics import median

    from decimal import Decimal, ROUND_HALF_UP
    from math import isfinite

    salaries = defaultdict(list)
    rows = bronze.select("role", "name", "key_skills", "salary_from", "currency", "gross")
    for row in rows.toLocalIterator():
        if (row.role or "").strip() != PROGRAMMER or not re.search(TITLE_RE, (row.name or "").lower()):
            continue
        if row.currency != "RUR" or not row.salary_from:
            continue
        try:
            salary = float(row.salary_from.replace(",", "."))
        except ValueError:
            continue
        if not isfinite(salary) or salary == 0:
            continue
        if (row.gross or "").strip().lower() == "true":
            salary *= 0.87
        skills = set()
        for skill in (row.key_skills or "").split(";"):
            skill = re.sub(r"[\u200b\u200c\u200d\ufeff]", "", skill)
            skill = re.sub(r"[ \t]+", " ", skill)
            skill = re.sub(r"^[\s\-+*•.,;]+|[\s\-+*•.,;]+$", "", skill).lower().strip()
            skill = SYNONYMS.get(skill, skill)
            if skill:
                skills.update(x.strip() for x in skill.split(", ") if x.strip())
        for k in (1, 2, 3):
            for combo in combinations(sorted(skills), k):
                key = (k, "|".join(combo))
                salaries[key].append(salary)

    result = []
    for (size, stack), values in salaries.items():
        if len(values) >= 20:
            rounded = Decimal(str(median(values))).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
            result.append(dict(stack_size=size, skill_stack=stack, vacancy_count=len(values),
                               median_salary=int(rounded)))
    return result


def compare_hw3(bronze, stacks):
    reference = reference_hw3(bronze)
    control = stacks.filter("salary_count >= 20").select(
        "stack_size", "skill_stack", "vacancy_count", "median_salary")
    def index(rows):
        return {(r["stack_size"], r["skill_stack"]): r for r in rows}

    expected = index(reference)
    actual = index(collect_rows(control))
    differences = [dict(reference=expected.get(key), spark=actual.get(key))
                   for key in sorted(expected.keys() | actual.keys())
                   if expected.get(key) != actual.get(key)]
    return control, differences


def collect_rows(df):
    return [r.asDict() for r in df.collect()]


def run(spark, path):
    create_tables(spark)
    bronze = load_bronze(spark, path)
    silver = load_silver(spark)
    valid = valid_vacancies(silver)
    result = dict(bronze_rows=bronze.count(), silver_rows=silver.count(), valid_rows=valid.count(),
                  quality_failures={c: silver.filter(~F.col(c)).count() for c in QUALITY},
                  invalid_amounts=silver.filter("salary_net IS NOT NULL AND NOT quality_salary").count(),
                  months=collect_rows(silver.groupBy("publication_month").count().orderBy("publication_month")))
    stacks = aggregate_stacks(valid).cache()
    try:
        result["hw3_snapshot_id"] = write_gold(spark, stacks, 30)
        previous = collect_rows(top10(read_hw3(spark)))
        control, differences = compare_hw3(bronze, stacks)
        result["comparison_hw3"] = dict(threshold=20, differences=differences,
                                         top10=collect_rows(top10(control)))
        result["threshold10_snapshot_id"] = write_gold(spark, stacks, 10)
    finally:
        stacks.unpersist()
    result["top10"] = dict(hw3=previous, threshold10=collect_rows(top10(spark.table(GOLD))))
    result["history"] = collect_rows(spark.sql(f"SELECT * FROM {GOLD}.history ORDER BY made_current_at"))
    result["snapshots"] = collect_rows(spark.sql(
        f"SELECT committed_at, snapshot_id, parent_id, operation FROM {GOLD}.snapshots ORDER BY committed_at"))
    result["refs"] = collect_rows(spark.sql(f"SELECT name, type, snapshot_id FROM {GOLD}.refs"))
    diff = compare_versions(spark)
    result["changes"] = collect_rows(diff.groupBy("stack_size", "counts_changed", "median_changed")
                                     .count().orderBy("stack_size", "median_changed"))
    result["examples"] = collect_rows(diff.filter("median_changed").orderBy(F.desc_nulls_last("new_median"), "stack_size", "skill_stack").limit(10))
    return result


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default="it_vacancies_2024.csv")
    ap.add_argument("--warehouse", default="iceberg_warehouse")
    ap.add_argument("--catalog-db", default="iceberg_catalog.db")
    args = ap.parse_args()
    spark = spark_session(args.catalog_db, args.warehouse)
    try:
        result = run(spark, args.input)
        output = json.dumps(result, ensure_ascii=False, indent=2, default=str)
        Path("results").mkdir(exist_ok=True)
        Path("results/run_results.json").write_text(output, encoding="utf-8")
        print(output)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
