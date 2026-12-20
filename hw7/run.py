import json
import subprocess as sp
import sys
import time

from confluent_kafka.admin import AdminClient, NewTopic

from broker import CONFIG, now
from storage import BATCH, HERE, answers

LOGS = HERE / "logs"


def event(*args):
    print(now(), *args, flush=True)


def start(service, mode="w"):
    with (LOGS / f"{service}.log").open(mode) as log:
        proc = sp.Popen([sys.executable, HERE / f"{service}.py"], stdout=log)
    event("start", service, proc.pid)
    return proc


def wait_for(service, proc, count):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"{service} exited with {proc.returncode}")
        lines = (LOGS / f"{service}.log").read_text().splitlines()
        if lines and int(lines[-1].split()[2]) >= count:
            return
        time.sleep(0.05)
    raise TimeoutError(service)


def measure(size):
    event("sampling")
    sp.run(["docker", "compose", "-f", HERE / "compose.yaml", "exec", "-T", "kafka",
            "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "127.0.0.1:19092",
            "--describe", "--all-groups"], check=True, timeout=25)
    print(flush=True)
    rows = answers().scan().count()
    event("iceberg", rows, "remaining", size - rows)


def main():
    size = len(json.loads(BATCH.read_text()))
    admin = AdminClient(CONFIG)
    topics = ["vacancies", "answers"]
    if set(topics).intersection(admin.list_topics(timeout=10).topics) or answers().scan().count():
        raise RuntimeError("Experiment needs fresh topics and an empty output table")
    for topic, future in admin.create_topics([NewTopic(t, 1, 1) for t in topics]).items():
        future.result()
        event("created", topic, "partitions=1 replication=1")
    LOGS.mkdir(exist_ok=True)
    sink = start("sink")
    decision = None
    try:
        if start("producer").wait(timeout=90):
            raise RuntimeError("Producer failed")
        decision = start("decision")
        for count in (1, 30, 60):
            wait_for("decision", decision, count)
            measure(size)
        wait_for("decision", decision, 75)
        decision.kill()
        event("SIGKILL", decision.pid, "exit", decision.wait())
        restart_at = time.monotonic() + 120
        wait_for("sink", sink, 75)
        measure(size)
        time.sleep(max(0, restart_at - time.monotonic() - 15))
        measure(size)
        time.sleep(max(0, restart_at - time.monotonic()))
        decision = start("decision", "a")
        for count in (76, 105, 135):
            wait_for("decision", decision, count)
            measure(size)
        wait_for("sink", sink, size)
        wait_for("decision", decision, size)
        measure(size)
    finally:
        for proc in (decision, sink):
            if proc and proc.poll() is None:
                proc.terminate()
                proc.wait()


if __name__ == "__main__":
    main()
