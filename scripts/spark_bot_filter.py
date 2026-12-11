"""Spark batch job: curated Bluesky posts -> author table of the bot filter (docs/bot_filter.md).

Run inside the Spark container (paths below are container paths):

    docker compose exec spark-master /opt/spark/bin/spark-submit \
        /opt/app/scripts/spark_bot_filter.py

    # the table as it was known at a given time, e.g. before the replay week:
    ... spark_bot_filter.py --until 2025-12-05

Output: one row per author with the counts the rules use, the rule_* flags, is_bot and bot_rules.
Without --until it goes to hdfs:///curated/bsky/authors; with --until to
hdfs:///curated/bsky/authors_until/until=<time>, so several cut-offs can exist side by side.
Control numbers are printed as one "SUMMARY {...}" line and written to --summary-file.
"""
import argparse
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))  # /opt/app/src in the container

from pyspark.sql import SparkSession  # noqa: E402

from seismic_attention.bot_filter import rules  # noqa: E402

CURATED = "hdfs://namenode:9000/curated/bsky"


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input", default=f"{CURATED}/posts")
    ap.add_argument("--output", help="default: see above")
    ap.add_argument("--until", help="use only posts before this UTC time, e.g. 2025-12-05 or 2025-12-05T14:00")
    ap.add_argument("--summary-file", help="default: data/processed/bot_filter_summary[_until_<time>].json")
    args = ap.parse_args()
    until = rules.parse_until(args.until) if args.until else None   # a wrong date stops here, before Spark
    tag = rules.until_tag(until) if until else None
    output = args.output or (f"{CURATED}/authors_until/until={tag}" if tag else f"{CURATED}/authors")
    summary_file = Path(args.summary_file or ROOT / "data" / "processed" / (
        f"bot_filter_summary_until_{tag}.json" if tag else "bot_filter_summary.json"))

    spark = (SparkSession.builder.appName("bsky-bot-filter")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    started = time.time()

    authors = rules.author_table(spark.read.parquet(args.input), until).cache()
    authors.coalesce(1).write.mode("overwrite").parquet(output)

    summary = rules.summarize(authors)
    summary.update({"input": args.input, "output": output, "until": until,
                    "seconds": round(time.time() - started)})
    print("SUMMARY " + json.dumps(summary, sort_keys=True))
    summary_file.parent.mkdir(parents=True, exist_ok=True)
    summary_file.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    spark.stop()


if __name__ == "__main__":
    main()
