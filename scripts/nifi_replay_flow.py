"""NiFi flow of the replay (docs/replay.md, section 2): files of the replay controller -> Kafka topic "replay".

Process group "replay" (NiFi 1.28 REST API):

    ListFile (/opt/app/data/processed/replay/inbox, NNNNNN.jsonl, every second; hidden files skipped)
      -> FetchFile
      -> PublishKafka  topic "replay", one message per line, one transaction per file

The connections are first-in-first-out. The topic has one partition (created by the controller's reset),
so the lines reach Spark in the order the controller wrote them.

    python scripts/nifi_replay_flow.py ensure     # create the group if it is missing, then start it
    python scripts/nifi_replay_flow.py status
    python scripts/nifi_replay_flow.py stop | delete | export

NIFI_API: default http://localhost:8080/nifi-api (host); the Airflow container sets http://nifi:8080/nifi-api.
"""
import argparse
import json
import os
import sys
import time
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
API = os.environ.get("NIFI_API", "http://localhost:8080/nifi-api")
GROUP_NAME = "replay"
EXPORT_FILE = ROOT / "nifi" / "flows" / "replay.json"
INBOX = "/opt/app/data/processed/replay/inbox"
KAFKA_BROKERS = "kafka:9092"
KAFKA_TOPIC = "replay"
FIFO = "org.apache.nifi.prioritizer.FirstInFirstOutPrioritizer"

STD = "org.apache.nifi.processors.standard."
PROCESSORS = {
    "list": {
        "type": STD + "ListFile",
        "name": "List replay files",
        "position": {"x": 0, "y": 0},
        "schedulingPeriod": "1 sec",
        "properties": {
            "Input Directory": INBOX,
            "File Filter": r"\d{6}\.jsonl",
            "Recurse Subdirectories": "false",
            "Ignore Hidden Files": "true",  # the controller writes .NNNNNN.jsonl.tmp, then renames
            "target-system-timestamp-precision": "millis",  # no extra wait for files of the same second
        },
        "autoTerminate": [],
    },
    "fetch": {
        "type": STD + "FetchFile",
        "name": "Fetch replay file",
        "position": {"x": 0, "y": 250},
        "properties": {"Completion Strategy": "None"},  # /opt/app/data is mounted read-only in NiFi
        "autoTerminate": ["not.found", "permission.denied", "failure"],
    },
    "kafka": {
        "type": "org.apache.nifi.processors.kafka.pubsub.PublishKafka_2_6",
        "name": "Publish lines to Kafka replay",
        "position": {"x": 0, "y": 500},
        "properties": {
            "bootstrap.servers": KAFKA_BROKERS,
            "topic": KAFKA_TOPIC,
            "message-demarcator": "\n",
            "use-transactions": "true",  # a file becomes visible to Spark (read_committed) all at once
        },
        "autoTerminate": ["success"],
    },
}
CONNECTIONS = [
    ("list", "fetch", ["success"]),
    ("fetch", "kafka", ["success"]),
    ("kafka", "kafka", ["failure"]),  # retry until Kafka accepts the messages
]


def call(method, path, **kwargs):
    r = requests.request(method, API + path, timeout=60, **kwargs)
    if r.status_code >= 400:
        raise SystemExit(f"{method} {path} -> HTTP {r.status_code}: {r.text[:300]}")
    return r.json() if r.content and "json" in r.headers.get("content-type", "") else r.text


def root_id():
    return call("GET", "/flow/process-groups/root")["processGroupFlow"]["id"]


def find_group():
    groups = call("GET", f"/flow/process-groups/{root_id()}")["processGroupFlow"]["flow"]["processGroups"]
    return next((g for g in groups if g["component"]["name"] == GROUP_NAME), None)


def require_group():
    group = find_group()
    if group is None:
        raise SystemExit(f"process group '{GROUP_NAME}' not found - run 'ensure' first")
    return group


def create():
    group = call("POST", f"/process-groups/{root_id()}/process-groups", json={
        "revision": {"version": 0},
        "component": {"name": GROUP_NAME, "position": {"x": 0, "y": 600},
                      "comments": "Replay controller files -> Kafka topic replay (docs/replay.md)"},
    })
    gid = group["id"]
    ids = {}
    for key, spec in PROCESSORS.items():
        config = {"properties": spec["properties"], "autoTerminatedRelationships": spec["autoTerminate"]}
        if "schedulingPeriod" in spec:
            config["schedulingPeriod"] = spec["schedulingPeriod"]
        proc = call("POST", f"/process-groups/{gid}/processors", json={
            "revision": {"version": 0},
            "component": {"type": spec["type"], "name": spec["name"], "position": spec["position"],
                          "config": config},
        })
        ids[key] = proc["id"]
        errors = proc["component"].get("validationErrors")
        print(f"processor {spec['name']}: {proc['component']['validationStatus']} {errors or ''}")
    for src, dst, rels in CONNECTIONS:
        call("POST", f"/process-groups/{gid}/connections", json={
            "revision": {"version": 0},
            "component": {
                "source": {"id": ids[src], "groupId": gid, "type": "PROCESSOR"},
                "destination": {"id": ids[dst], "groupId": gid, "type": "PROCESSOR"},
                "selectedRelationships": rels,
                "prioritizers": [FIFO],
            },
        })
    print(f"created process group {GROUP_NAME} ({gid})")
    return gid


def set_state(state):
    gid = require_group()["id"]
    call("PUT", f"/flow/process-groups/{gid}", json={"id": gid, "state": state})
    print(f"{GROUP_NAME}: {state}")


def ensure():
    """Create the group if needed and start it (idempotent; used by the controller's reset)."""
    if find_group() is None:
        create()
    set_state("RUNNING")


def clean_and_stop(timeout: float = 60):
    """Before a new run: stop the group, drop queued files and clear ListFile's memory of listed files,
    so nothing of an earlier run reaches the new topic. Nothing to do if the group does not exist."""
    group = find_group()
    if group is None:
        return
    gid = group["id"]
    call("PUT", f"/flow/process-groups/{gid}", json={"id": gid, "state": "STOPPED"})
    deadline = time.time() + timeout
    while True:
        flow = call("GET", f"/flow/process-groups/{gid}")["processGroupFlow"]["flow"]
        busy = [p for p in flow["processors"]
                if p["component"]["state"] != "STOPPED" or p["status"]["aggregateSnapshot"]["activeThreadCount"]]
        if not busy or time.time() > deadline:
            break
        time.sleep(1)
    for c in flow["connections"]:
        call("POST", f"/flowfile-queues/{c['id']}/drop-requests")
    for p in flow["processors"]:
        if p["component"]["type"].endswith(".ListFile"):
            call("POST", f"/processors/{p['id']}/state/clear-requests")
    print(f"{GROUP_NAME}: stopped, queues dropped, listing state cleared")


def status():
    gid = require_group()["id"]
    flow = call("GET", f"/flow/process-groups/{gid}")["processGroupFlow"]["flow"]
    for p in flow["processors"]:
        snap = p["status"]["aggregateSnapshot"]
        print(f"{p['component']['name']:<32} {p['component']['state']:<8} "
              f"in={snap['flowFilesIn']} out={snap['flowFilesOut']} (last 5 min)")
    for c in flow["connections"]:
        snap = c["status"]["aggregateSnapshot"]
        print(f"queue {c['component']['source']['name']} -> {c['component']['destination']['name']}"
              f" [{','.join(c['component']['selectedRelationships'])}]: {snap['queued']}")
    for b in call("GET", f"/flow/bulletin-board?groupId={gid}&limit=10")["bulletinBoard"]["bulletins"]:
        print("BULLETIN:", b.get("bulletin", {}).get("message", "")[:200])


def export():
    gid = require_group()["id"]
    flow = call("GET", f"/process-groups/{gid}/download")
    EXPORT_FILE.parent.mkdir(parents=True, exist_ok=True)
    data = flow if isinstance(flow, dict) else json.loads(flow)
    EXPORT_FILE.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"exported to {EXPORT_FILE.relative_to(ROOT)}")


def delete():
    group = require_group()
    gid = group["id"]
    call("PUT", f"/flow/process-groups/{gid}", json={"id": gid, "state": "STOPPED"})
    for c in call("GET", f"/flow/process-groups/{gid}")["processGroupFlow"]["flow"]["connections"]:
        call("POST", f"/flowfile-queues/{c['id']}/drop-requests")
    time.sleep(2)  # drop requests run asynchronously; NiFi refuses to delete non-empty queues
    version = call("GET", f"/process-groups/{gid}")["revision"]["version"]
    call("DELETE", f"/process-groups/{gid}?version={version}")
    print(f"deleted {GROUP_NAME}")


def main():
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    commands = {"ensure": ensure, "stop": lambda: set_state("STOPPED"), "clean": clean_and_stop,
                "status": status, "export": export, "delete": delete}
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=commands)
    commands[ap.parse_args().command]()


if __name__ == "__main__":
    main()
