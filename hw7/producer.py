import json
from storage import BATCH

from broker import now, send, writer

if __name__ == "__main__":
    output = writer()
    for i, row in enumerate(json.loads(BATCH.read_text()), 1):
        row["sent_at"] = now()
        send(output, "vacancies", row)
        print(row["sent_at"], "vacancies", i, row["vacancy_id"], flush=True)
