"""Export causal daily bot snapshots for the replay add-on (no official table changes)."""
import argparse
import json
from pathlib import Path
from pyspark.sql import SparkSession
import spark_burst_data as data

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "data/processed/eval/burst_detection/replay_verdicts"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--posts", default=data.POSTS)
    parser.add_argument("--output", type=Path, default=OUT)
    args = parser.parse_args()
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    spark = (SparkSession.builder.appName("causal-burst-verdicts")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        posts = data.prepare_posts(spark.read.parquet(args.posts), "2024-01-01", "2026-01-01")
        bots = data.causal_verdict_history(posts).where("is_bot").select("day", "did").cache()
        n = bots.count()
        data.write_csv(bots, out / "bots")
        (out / "manifest.json").write_text(json.dumps(
            dict(start="2024-01-01", end="2026-01-01", bot_author_days=n,
                 source=args.posts, causal_event_day_verdict=True), indent=2)+"\n")
        print("Causal bot author-days:", n)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
