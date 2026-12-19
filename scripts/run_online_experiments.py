"""Run online experiments on the existing local model table in spark-tests.

From the repo root, on Apple Silicon:
    DOCKER_DEFAULT_PLATFORM=linux/amd64 python scripts/run_online_experiments.py --configs F0 F1 F2
No HDFS or running cluster is needed. This script uses the existing Airflow
image and only makes the experiment output directory writable.
"""
import shlex
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "data" / "processed" / "eval" / "online_experiments"
PYTHONPATH = "/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/opt/app/src"


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    args = shlex.join(sys.argv[1:])
    inner = (
        f"cd /opt/app && PYTHONPATH={PYTHONPATH} "
        f"python3 scripts/experiment_online_models.py {args}"
    )
    command = [
        "docker", "compose", "run", "--rm", "--no-deps", "--build",
        "-v", f"{OUT}:/opt/app/data/processed/eval/online_experiments",
        "--entrypoint", "sh", "spark-tests", "-c", inner,
    ]
    return subprocess.call(command, cwd=ROOT)


if __name__ == "__main__":
    sys.exit(main())
