"""Command line of the replay controller (docs/replay.md). Every task of the Airflow DAG
(airflow/dags/seismic_replay.py) is one command; they run in the Airflow container.

    python scripts/replay_controller.py reset --start 2025-12-05 --days 8 [--speed 360] [--step-min 5]
    python scripts/replay_controller.py start-stream     # stream job in the background, waits until it runs
    python scripts/replay_controller.py preload          # the 26 hours before the start, at once
    python scripts/replay_controller.py advance --until 2025-12-06
    python scripts/replay_controller.py finish           # last line; waits until the stream job has ended
    python scripts/replay_controller.py status

reset stops a stream job of an earlier run, deletes data/processed/replay/{inbox,input,out,registry},
recreates the Kafka topic "replay" (1 partition) and empties and starts the NiFi group "replay"
(--no-kafka / --no-nifi skip these two, e.g. on the host).
"""
import argparse
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))

from seismic_attention.replay.controller import (DEFAULT_SPEED, DEFAULT_STEP_MIN, STOP,  # noqa: E402
                                                 Controller, iso, parse_time, read_json, read_status,
                                                 reset_files, utc_now, write_json)

REPLAY = ROOT / "data" / "processed" / "replay"
TOPIC = "replay"
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
STREAM_JOB = ["spark-submit", "--conf", "spark.cores.max=1", "--conf", "spark.executor.memory=1g",
              "--conf", "spark.driver.memory=1g", str(ROOT / "scripts" / "spark_replay_stream.py")]


def alive(pid) -> bool:
    try:
        os.kill(int(pid), 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def stream_running() -> bool:
    status = read_status(REPLAY)
    return bool(status.get("pid")) and status.get("status") in ("starting", "running") and alive(status["pid"])


def stop_stream(timeout: float = 120) -> str:
    """Ask a running stream job to stop (stop file), kill its process group if it does not."""
    if not stream_running():
        return "no stream job running"
    pid = int(read_status(REPLAY)["pid"])
    (REPLAY / "out" / STOP).touch()
    deadline = time.time() + timeout
    while time.time() < deadline and alive(pid) and read_status(REPLAY).get("status") != "finished":
        time.sleep(2)
    if alive(pid) and read_status(REPLAY).get("status") != "finished":
        os.killpg(os.getpgid(pid), signal.SIGTERM)
        return f"stream job {pid} killed"
    return f"stream job {pid} stopped"


def reset_topic(timeout: float = 90) -> str:
    """Delete and create the Kafka topic "replay" with one partition (the order of the lines is kept)."""
    from confluent_kafka.admin import AdminClient, NewTopic  # only in the Airflow image

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    if TOPIC in admin.list_topics(timeout=15).topics:
        admin.delete_topics([TOPIC], operation_timeout=30)[TOPIC].result()
    deadline = time.time() + timeout
    while True:
        try:
            admin.create_topics([NewTopic(TOPIC, num_partitions=1, replication_factor=1)])[TOPIC].result()
            return f"topic {TOPIC} recreated (1 partition)"
        except Exception:  # the deletion may still be running
            if time.time() > deadline:
                raise
            time.sleep(2)


def cmd_reset(args) -> None:
    print(stop_stream())
    if not args.no_nifi:
        import nifi_replay_flow
        nifi_replay_flow.clean_and_stop()
    reset_files(REPLAY)
    if not args.no_kafka:
        print(reset_topic())
    controller = Controller.create(REPLAY, parse_time(args.start), args.days, args.speed, args.step_min)
    if not args.no_nifi:
        nifi_replay_flow.ensure()
    print(json.dumps(controller.state, indent=2))


def cmd_start_stream(args) -> None:
    if stream_running():
        print("stream job already running:", read_status(REPLAY).get("pid"))
        return
    out = REPLAY / "out"
    out.mkdir(parents=True, exist_ok=True)
    (out / STOP).unlink(missing_ok=True)
    log = open(out / "stream.log", "ab")
    proc = subprocess.Popen(STREAM_JOB, stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                            start_new_session=True, cwd=str(ROOT))  # survives the end of the Airflow task
    write_json(out / "stream_launch.json", {"pid": proc.pid, "command": STREAM_JOB, "started": iso(utc_now())})
    deadline = time.time() + args.timeout
    while time.time() < deadline:
        if proc.poll() is not None:
            raise SystemExit(f"stream job ended with code {proc.returncode}, see {out / 'stream.log'}")
        if read_status(REPLAY).get("status") == "running":
            print(f"stream job running (spark-submit pid {proc.pid}), log: {out / 'stream.log'}")
            return
        time.sleep(2)
    raise SystemExit(f"stream job not running after {args.timeout} s, see {out / 'stream.log'}")


def cmd_preload(args) -> None:
    path = Controller(REPLAY).preload()
    print(f"wrote {path.name}:", json.dumps(read_json(REPLAY / "state.json")["released"]))


def cmd_advance(args) -> None:
    controller = Controller(REPLAY)
    started = time.time()
    written = controller.advance(parse_time(args.until))
    state = controller.state
    print(f"{written} files in {time.time() - started:.0f} s; clock {state['clock']};"
          f" released so far {json.dumps(state['released'])}")
    status = read_status(REPLAY)
    if status.get("status") == "failed":
        raise SystemExit("the stream job has failed, see data/processed/replay/out/stream.log")


def cmd_finish(args) -> None:
    Controller(REPLAY).finish()
    deadline = time.time() + args.timeout
    while time.time() < deadline:
        status = read_status(REPLAY)
        if status.get("status") == "finished":
            print(json.dumps(status.get("summary"), indent=2))
            return
        if status.get("status") == "failed" or not stream_running():
            raise SystemExit(f"the stream job is not running ({status.get('status')}), see out/stream.log")
        time.sleep(5)
    raise SystemExit(f"the stream job did not finish within {args.timeout} s")


def cmd_status(args) -> None:
    print(json.dumps({"state": read_json(REPLAY / "state.json"), "stream": read_status(REPLAY)}, indent=2))


def main():
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="command", required=True)
    reset = sub.add_parser("reset")
    reset.add_argument("--start", required=True, help="first simulated day, YYYY-MM-DD (UTC midnight)")
    reset.add_argument("--days", type=int, required=True)
    reset.add_argument("--speed", type=float, default=DEFAULT_SPEED,
                       help="simulated seconds per real second (360: 1 hour = 10 s; 0: no waiting)")
    reset.add_argument("--step-min", type=int, default=DEFAULT_STEP_MIN, help="simulated minutes per file")
    reset.add_argument("--no-kafka", action="store_true")
    reset.add_argument("--no-nifi", action="store_true")
    start = sub.add_parser("start-stream")
    start.add_argument("--timeout", type=float, default=300)
    sub.add_parser("preload")
    advance = sub.add_parser("advance")
    advance.add_argument("--until", required=True, help="simulated time, e.g. 2025-12-06")
    finish = sub.add_parser("finish")
    finish.add_argument("--timeout", type=float, default=1800)
    sub.add_parser("status")
    args = ap.parse_args()
    {"reset": cmd_reset, "start-stream": cmd_start_stream, "preload": cmd_preload, "advance": cmd_advance,
     "finish": cmd_finish, "status": cmd_status}[args.command](args)


if __name__ == "__main__":
    main()
