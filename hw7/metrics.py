from datetime import datetime
from pathlib import Path

LOGS = Path(__file__).resolve().parent / "logs"


def timestamp(line):
    return datetime.fromisoformat(line.split()[0])


def report():
    events = (LOGS / "run.log").read_text().splitlines()
    start, restart = [timestamp(line) for line in events if " start decision " in line]
    stop, = [timestamp(line) for line in events if " SIGKILL " in line]
    decisions = (LOGS / "decision.log").read_text().splitlines()
    first_sent = timestamp((LOGS / "producer.log").read_text().splitlines()[0])
    last_saved = timestamp((LOGS / "sink.log").read_text().splitlines()[-1])
    end = timestamp(decisions[-1])
    print("before restart:", decisions[74])
    print("after restart:", decisions[75])
    print(f"downtime={(restart - stop).total_seconds():.3f}s")
    for label, interval in [
        ("decision_active", (stop - start) + (end - restart)),
        ("decision_elapsed", end - start),
        ("end_to_end", last_saved - first_sent),
    ]:
        seconds = interval.total_seconds()
        print(f"{label} seconds={seconds:.3f} vacancies_per_minute={60 * len(decisions) / seconds:.2f}")


if __name__ == "__main__":
    report()
