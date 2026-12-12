"""Evaluate the media-coverage models on 2024-2025: one command (docs/model_evaluation.md).

Usage (from the repo root, Docker running):
    python scripts/run_model_eval.py                  # all models and scenarios, batch retrained every month
    python scripts/run_model_eval.py --folds 4        # batch retrained every 3 months (4 trainings, not 12)
    python scripts/run_model_eval.py --models batch --scenarios usgs_t0_t15     # only your model, main case
    python scripts/run_model_eval.py --quakes all     # all labelled earthquakes, aftershocks too (models_all/)
    python scripts/run_model_eval.py export           # once, with the stack running: the model table from HDFS

It runs scripts/spark_eval_models.py in a one-off container of the spark-tests service (the Airflow image:
Python 3.8, Spark, River, LightGBM, as the cluster runs the models) with local Spark, and takes the models from
src/seismic_attention/model/batch_model.py and online_model.py through the contract, as the replay does.
Input:  data/processed/eval/model_table (written by `export`, or a copy of that folder from Michal).
Output: data/processed/eval/models/results.md (tables), results.csv, comparisons.csv, results.json,
        predictions.csv.gz (with --quakes all: data/processed/eval/models_all/). By default the models learn
        from and are scored on the independent earthquakes (no aftershocks), as in MS2.
        Figures for the report: python scripts/model_eval_figures.py
"""
import shlex
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EVAL_DIR = ROOT / "data" / "processed" / "eval"
PYTHONPATH = "/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/opt/app/src"


def main() -> int:
    args = sys.argv[1:]
    command = ["export"] if args[:1] == ["export"] else ["run"] + args
    EVAL_DIR.mkdir(parents=True, exist_ok=True)
    inner = (f"cd /opt/app && PYTHONPATH={PYTHONPATH} "
             f"python3 scripts/spark_eval_models.py {shlex.join(command)}")
    cmd = [
        "docker", "compose", "run", "--rm", "--no-deps", "--build",
        # ./data is read-only in the spark-tests service; only the evaluation folder is writable
        "-v", f"{EVAL_DIR}:/opt/app/data/processed/eval",
        "--entrypoint", "sh", "spark-tests", "-c", inner,
    ]
    return subprocess.call(cmd, cwd=ROOT)


if __name__ == "__main__":
    sys.exit(main())
