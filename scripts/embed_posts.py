"""Embeddings and topic-filter scores for all Bluesky posts of the study period (docs/topic_filter.md).

Runs on the host (CPU), not in Spark. Needs the optional packages:
    uv pip install -r requirements-embeddings.txt

    python scripts/embed_posts.py                       # all posts, resumable
    python scripts/embed_posts.py --limit 2000 --out <dir>   # speed test

Unique cleaned texts are embedded once, in chunks; every finished chunk is saved, so a stopped run
continues where it ended. Outputs under --out (data/processed is not in Git):
    texts.parquet          text_id, text (unique cleaned texts)
    emb/chunk_NNNNN.npy    float16 embeddings of a chunk (rows = text_id order)
    scores/chunk_NNNNN.parquet   text_id + the six scores
    post_scores.parquet    uri, has_text + the six scores (empty for posts without text)
    run_info.json          model, prefix, counts, run time
"""
import argparse
import json
import sys
import time
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from seismic_attention.topic_filter import scoring  # noqa: E402

MODEL = "intfloat/multilingual-e5-small"


def unique_texts(posts_dir: Path, limit=None):
    """Posts (uri, cleaned text) of the period and the sorted list of unique non-empty texts."""
    import pyarrow.dataset as ds

    table = ds.dataset(posts_dir, format="parquet", partitioning="hive").to_table(
        columns=["uri", "text"], filter=ds.field("in_period"))
    uris = table.column("uri").to_pylist()
    cleaned = [scoring.clean_text(t) for t in table.column("text").to_pylist()]
    texts = sorted({t for t in cleaned if t})
    if limit:
        texts = texts[:limit]
    return uris, cleaned, texts


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--posts", default=str(ROOT / "data" / "processed" / "curated" / "posts"))
    ap.add_argument("--out", default=str(ROOT / "data" / "processed" / "topic"))
    ap.add_argument("--chunk", type=int, default=50000, help="texts per saved chunk")
    ap.add_argument("--batch-size", type=int, default=64)
    ap.add_argument("--threads", type=int, default=6, help="CPU threads for torch (leave some for Docker)")
    ap.add_argument("--max-tokens", type=int, default=128, help="longer texts are cut")
    ap.add_argument("--limit", type=int, help="only the first N unique texts (speed test)")
    args = ap.parse_args()

    import numpy as np
    import pyarrow as pa
    import pyarrow.parquet as pq
    import torch
    from sentence_transformers import SentenceTransformer

    started = time.time()
    out = Path(args.out)
    (out / "emb").mkdir(parents=True, exist_ok=True)
    (out / "scores").mkdir(parents=True, exist_ok=True)
    torch.set_num_threads(args.threads)

    uris, cleaned, texts = unique_texts(Path(args.posts), args.limit)
    print(f"posts: {len(uris):,}; unique texts to embed: {len(texts):,}", flush=True)
    pq.write_table(pa.table({"text_id": list(range(len(texts))), "text": texts}), out / "texts.parquet")

    prefix, positive, negative = scoring.load_prototypes()
    model = SentenceTransformer(MODEL, device="cpu")
    model.max_seq_length = args.max_tokens

    def embed(items):
        return model.encode([prefix + t for t in items], batch_size=args.batch_size,
                            normalize_embeddings=True, convert_to_numpy=True, show_progress_bar=False)

    pos_emb, neg_emb = embed(positive), embed(negative)
    n_chunks = (len(texts) + args.chunk - 1) // args.chunk
    done_texts, done_seconds = 0, 0.0
    for i in range(n_chunks):
        emb_file, score_file = out / "emb" / f"chunk_{i:05d}.npy", out / "scores" / f"chunk_{i:05d}.parquet"
        lo, hi = i * args.chunk, min((i + 1) * args.chunk, len(texts))
        if emb_file.exists() and score_file.exists():
            continue
        t = time.time()
        emb = embed(texts[lo:hi])
        np.save(emb_file, emb.astype(np.float16))
        s = scoring.scores(emb, pos_emb, neg_emb)
        pq.write_table(pa.table({"text_id": list(range(lo, hi)), **s}), score_file)
        done_texts += hi - lo
        done_seconds += time.time() - t
        rate = done_texts / done_seconds
        left = (len(texts) - hi) / rate
        print(f"{datetime.now():%H:%M:%S} chunk {i + 1}/{n_chunks}: {rate:.0f} texts/s, "
              f"about {left / 60:.0f} min left", flush=True)

    # back to posts: text -> scores (posts without text get empty scores)
    score_table = pa.concat_tables(pq.read_table(out / "scores" / f"chunk_{i:05d}.parquet") for i in range(n_chunks))
    by_id = {name: score_table.column(name).to_numpy() for name in scoring.SCORE_COLUMNS}
    index = {text: k for k, text in enumerate(texts)}
    rows = [index.get(c) for c in cleaned]
    columns = {"uri": uris, "has_text": [bool(c) for c in cleaned]}
    for name in scoring.SCORE_COLUMNS:
        values = by_id[name]
        columns[name] = pa.array([None if r is None else float(values[r]) for r in rows], type=pa.float32())
    pq.write_table(pa.table(columns), out / "post_scores.parquet")
    info = {"model": MODEL, "prefix": prefix, "posts": len(uris), "unique_texts": len(texts),
            "positive_prototypes": len(positive), "negative_prototypes": len(negative),
            "max_tokens": args.max_tokens, "threads": args.threads, "limit": args.limit,
            "seconds": round(time.time() - started), "finished": datetime.now().isoformat(timespec="seconds")}
    (out / "run_info.json").write_text(json.dumps(info, indent=2) + "\n", encoding="utf-8")
    print("DONE " + json.dumps(info), flush=True)


if __name__ == "__main__":
    main()
