"""Coverage of the earthquakes of the study period by group: the USGS and GDELT part of the MS3 analysis.

Run (stack running, seismic.coverage_labels built by scripts/spark_coverage_labels.py):
    docker compose exec spark-master /opt/spark/bin/spark-submit /opt/app/scripts/spark_coverage_eda.py
Figures for the report afterwards (host): python scripts/coverage_eda_figures.py

Reads   seismic.coverage_labels (one row per earthquake of 2024-2025, label rule: src/seismic_attention/labels.py)
Writes  data/processed/eda_coverage/<table>.csv and report.md (local, not in Git)
Each table gives, per group, the earthquakes, those without a label and the covered share (%) of all labelled
earthquakes, of the independent ones (no aftershocks: the set of the models) and of the aftershocks
(src/seismic_attention/coverage_eda.py). Unlike scripts/eda_history.py (MS2, recomputes the labels from the
raw GDELT files up to 2026-11) it uses the label table of the models, so its numbers match the evaluation.
"""
import csv
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, "/opt/app/src")
from seismic_attention.coverage_eda import coverage_by, with_groups
from seismic_attention.features import SPARK_SCHEMA, usgs_features

OUT_DIR = "/opt/app/data/processed/eda_coverage"
TOP_REGIONS = 20

spark = (
    SparkSession.builder.appName("coverage-eda")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.executorEnv.PYTHONPATH", "/opt/app/src")
    .enableHiveSupport()
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
os.makedirs(OUT_DIR, exist_ok=True)
report_lines = []


def report(name, df, title):
    """Saves df to <name>.csv and adds it to report.md as a markdown table."""
    rows = df.collect()
    with open(f"{OUT_DIR}/{name}.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(df.columns)
        writer.writerows(rows)
    cells = [["-" if v is None else str(v) for v in row] for row in rows]
    lines = [f"## {title}", "", "| " + " | ".join(df.columns) + " |",
             "|" + "|".join("---" for _ in df.columns) + "|"]
    lines += ["| " + " | ".join(r) + " |" for r in cells]
    lines.append("")
    print("\n".join(lines))
    report_lines.extend(lines)


# place_distance_km and place_region from the USGS place text (pure Python, as in scripts/eda_history.py)
features = F.udf(usgs_features, SPARK_SCHEMA)
quakes = with_groups(
    spark.table("seismic.coverage_labels")
    .withColumn("f", features("mag", "depth_km", "latitude", "longitude", F.unix_millis("time"), "place"))
    .select("id", "time", "mag", "depth_km", "aftershock", "covered",
            "f.place_distance_km", "f.place_region")
).cache()

report("coverage_total", coverage_by(quakes), "All earthquakes of the study period")
report("coverage_by_year", coverage_by(quakes, "year"), "By year")
report("coverage_by_mag", coverage_by(quakes, "mag_bin"), "By magnitude (lower edge of the bin)")
report("coverage_by_place_distance", coverage_by(quakes, "place_dist_bin_km"),
       "By distance to the place named by USGS (lower edge, km; -1 = region only, no named place)")
report("coverage_by_depth", coverage_by(quakes, "depth_bin_km"), "By depth (lower edge of the bin, km)")
report("coverage_by_month", coverage_by(quakes, "month"), "By month")
report("coverage_by_region",
       coverage_by(quakes, "place_region").orderBy(F.desc("quakes"), "place_region").limit(TOP_REGIONS),
       f"By region of the USGS place text (the {TOP_REGIONS} with the most earthquakes)")

with open(f"{OUT_DIR}/report.md", "w", encoding="utf-8") as f:
    f.write("# Coverage of the earthquakes 2024-2025 (seismic.coverage_labels)\n\n"
            "pct_* = covered share (%) of the labelled earthquakes; independent = not an aftershock.\n\n"
            + "\n".join(report_lines))
print(f"saved to {OUT_DIR}")

spark.stop()
