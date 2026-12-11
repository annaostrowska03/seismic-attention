"""Run the test suite inside the cluster image (Java + Spark + Python 3.8, no local Java needed).

Usage (from the repo root, Docker running):
    python scripts/run_spark_tests.py              # all tests
    python scripts/run_spark_tests.py -k minute    # extra arguments go to pytest

Starts a one-off container of the spark-tests service (docker-compose.yml, profile "tests": the Airflow
image, which is the Spark image plus the libraries the replay runs with) and runs pytest with Spark's
bundled PySpark on the path. The service has its own name, so it can run next to a replay or any other
Spark job: it never answers to the name "spark-master". The first run builds the image (a few minutes);
later runs rebuild it only when docker/airflow changes. pytest is installed on each run (the image
does not ship it).
"""
import shlex
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PYTHONPATH = "/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/opt/app/src"


def main() -> int:
    pytest_args = shlex.join(sys.argv[1:])   # keeps e.g. -k "minute or summary" as one argument
    inner = (
        "pip install -q --disable-pip-version-check --root-user-action=ignore pytest requests >/dev/null && "
        f"cd /opt/app && PYTHONPATH={PYTHONPATH} "
        f"python3 -m pytest -p no:cacheprovider -q tests {pytest_args}"
    )
    cmd = [
        "docker", "compose", "run", "--rm", "--no-deps", "--build",
        "--entrypoint", "sh", "spark-tests", "-c", inner,
    ]
    return subprocess.call(cmd, cwd=ROOT)


if __name__ == "__main__":
    sys.exit(main())
