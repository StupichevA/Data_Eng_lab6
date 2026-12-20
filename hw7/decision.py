import time

from broker import consume, now, send, writer
from rules import classify


def decide(row):
    time.sleep(1)
    grade, work_format = classify(row["name"], row["description"])
    send(output, "answers", dict(vacancy_id=row["vacancy_id"], grade=grade,
                                 work_format=work_format, model="regex-v1", answered_at=now()))


if __name__ == "__main__":
    output = writer()
    consume("vacancies", "regex-decision", decide)
