"""Stratified random sample of Bluesky posts for manual labelling.

The labels evaluate the bot filter (column author) and the topic filters (column topic: the exclusion
terms now, the planned embedding filter later). The labelling guide is LABELLING_GUIDE.md next to the
output files.

Population: unique posts of the study period (curated posts with in_period = true).
Cells = account activity x keyword group; PER_CELL posts are drawn at random in every cell:
  activity       posts of the author in the study period: <10, 10-99, 100-999, 1000+
  keyword group  quake_tsunami = the text matches "quake" or "tsunami" but not "earthquake" (most other
                 meanings of the keywords are there); rest = all other posts
The cells follow from the post and its author, never from a filter verdict, and the file to label shows
neither the cell nor the account activity (blind labelling). Each drawn post has a weight = posts in its
cell / posts drawn from the cell, so results can be scaled to all posts. Every cell is split at random
into two halves, A and B: a threshold is chosen on one half and checked on the other.

Outputs (data/processed/labels/, not in Git):
  bsky_label_sample.csv  the file to label (";" separated, UTF-8 with BOM, opens directly in Excel);
                         fill in the columns author, topic and note
  bsky_label_key.csv     the sample design per sample_id (uri, cell, weight, half); not for the labeller

Top-up (docs/topic_filter.md, section 2): if fewer than 40 posts are labelled topic = other, 100 more
posts are labelled before the topic filter's threshold is chosen: 50 from each of the cells
"<10 | quake_tsunami" and "10-99 | quake_tsunami" (keyword group quake/tsunami without earthquake,
accounts with fewer than 100 posts), none of them drawn before, split into halves A and B in the same
way. They go to separate files (bsky_label_sample_topup.csv, bsky_label_key_topup.csv, sample_id from
401); the first sample is not changed. scripts/eval_topic_filter.py reads both.

Usage (repository root, host Python with pyarrow):
    python scripts/make_label_sample.py            # refuses to overwrite existing files
    python scripts/make_label_sample.py --force    # overwrites them (filled labels are lost)
    python scripts/make_label_sample.py --top-up   # the 100 extra posts for the topic filter
"""
import argparse
import csv
import random
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
POSTS_DIR = ROOT / "data" / "processed" / "curated" / "posts"
OUT_DIR = ROOT / "data" / "processed" / "labels"
SAMPLE_FILE = "bsky_label_sample.csv"
KEY_FILE = "bsky_label_key.csv"
TOPUP_SAMPLE_FILE = "bsky_label_sample_topup.csv"
TOPUP_KEY_FILE = "bsky_label_key_topup.csv"
TOPUP_CELLS = ("<10 | quake_tsunami", "10-99 | quake_tsunami")
TOPUP_PER_CELL = 50

PER_CELL = 50
SEED = 20261210
CONTEXT_POSTS = 2  # other posts of the same author shown next to the post
CONTEXT_CHARS = 200
# (exclusive upper bound, name) of the activity classes; 1000 posts and more: "1000+"
ACTIVITY_CLASSES = ((10, "<10"), (100, "10-99"), (1000, "100-999"))

SAMPLE_COLUMNS = ["sample_id", "date_utc", "langs", "text", "author_post_1", "author_post_2", "link",
                  "author", "topic", "note"]
KEY_COLUMNS = ["sample_id", "uri", "did", "activity", "keyword_group", "cell", "cell_posts", "cell_n",
               "weight", "half"]


def activity_class(n_posts):
    """Activity class of an author with n_posts posts in the study period."""
    for upper, name in ACTIVITY_CLASSES:
        if n_posts < upper:
            return name
    return "1000+"


def keyword_group(matched_keywords):
    """quake_tsunami if the post matches "quake" or "tsunami" but not "earthquake", otherwise rest."""
    found = set(matched_keywords) if matched_keywords is not None else set()
    if "earthquake" not in found and ("quake" in found or "tsunami" in found):
        return "quake_tsunami"
    return "rest"


def draw_sample(cells, per_cell, seed):
    """Draws per_cell uris at random from every cell (a smaller cell is taken whole).

    cells: {cell name: uris of the posts in the cell}. Returns one dict per drawn post with the cell,
    the cell size, the number drawn, the weight (cell size / number drawn) and the half (A or B).
    """
    rng = random.Random(seed)
    rows = []
    for cell in sorted(cells):
        population = sorted(cells[cell])
        n = min(per_cell, len(population))
        for i, uri in enumerate(rng.sample(population, n)):  # random order, so the first half is random
            rows.append({
                "uri": uri,
                "cell": cell,
                "cell_posts": len(population),
                "cell_n": n,
                "weight": len(population) / n,
                "half": "A" if i < n / 2 else "B",
            })
    return rows


def draw_top_up(cells, drawn_before, top_up_cells, per_cell, seed):
    """Draws per_cell more uris at random from each of top_up_cells, none of them drawn before.

    cells: {cell name: uris of the posts in the cell}; drawn_before: {cell name: uris of the first sample}.
    Returns rows as draw_sample, with cell_n = all posts drawn from the cell (before and now) and the weight
    of the cell after the top-up (cell size / cell_n); the halves split the new posts at random.
    """
    rng = random.Random(seed)
    rows = []
    for cell in top_up_cells:
        before = set(drawn_before.get(cell, ()))
        population = sorted(set(cells.get(cell, ())) - before)
        n = min(per_cell, len(population))
        total = len(before) + n
        for i, uri in enumerate(rng.sample(population, n)):
            rows.append({
                "uri": uri,
                "cell": cell,
                "cell_posts": len(cells[cell]),
                "cell_n": total,
                "weight": len(cells[cell]) / total,
                "half": "A" if i < n / 2 else "B",
            })
    return rows


def pick_context(sample, posts_by_author, k, seed):
    """Up to k other posts of the author of every drawn post, chosen at random.

    sample: (uri, did) pairs; posts_by_author: {did: uris}. Returns {uri: [uris of other posts]}.
    """
    rng = random.Random(seed)
    context = {}
    for uri, did in sample:
        others = sorted(u for u in posts_by_author.get(did, ()) if u != uri)
        context[uri] = rng.sample(others, min(k, len(others)))
    return context


def one_line(text, limit=None):
    """Text in one line for a spreadsheet cell (line breaks shown as " ⏎ "), optionally shortened."""
    text = re.sub(r"\s*[\r\n]+\s*", " ⏎ ", (text or "").strip())
    text = re.sub(r"[ \t]+", " ", text)
    if limit is not None and len(text) > limit:
        text = text[: limit - 1].rstrip() + "…"
    return text


def excel_safe(text):
    """Excel reads a cell that starts with =, +, - or @ as a formula; a leading space keeps it text."""
    return " " + text if text[:1] in ("=", "+", "-", "@") else text


def post_link(uri):
    """at://<did>/app.bsky.feed.post/<rkey> -> https://bsky.app/profile/<did>/post/<rkey>"""
    match = re.match(r"^at://([^/]+)/app\.bsky\.feed\.post/([^/]+)$", uri or "")
    return f"https://bsky.app/profile/{match.group(1)}/post/{match.group(2)}" if match else ""


def read_posts(posts_dir, columns, uris=None):
    """Curated posts of the study period (only the given uris if set) as a pyarrow Table."""
    import pyarrow.dataset as ds  # imported here, so the tests of the functions above need no pyarrow

    condition = ds.field("in_period")
    if uris is not None:
        condition = condition & ds.field("uri").isin(sorted(uris))
    return ds.dataset(posts_dir, format="parquet", partitioning="hive").to_table(columns=columns,
                                                                                  filter=condition)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Stratified sample of Bluesky posts for labelling.")
    parser.add_argument("--posts", type=Path, default=POSTS_DIR, help="curated posts (Parquet)")
    parser.add_argument("--out", type=Path, default=OUT_DIR)
    parser.add_argument("--per-cell", type=int, default=PER_CELL)
    parser.add_argument("--seed", type=int, default=SEED)
    parser.add_argument("--force", action="store_true", help="overwrite existing files (labels are lost)")
    parser.add_argument("--top-up", action="store_true",
                        help="draw the 100 extra posts for the topic filter into separate files "
                             "(docs/topic_filter.md, section 2); the first sample is only read")
    args = parser.parse_args(argv)

    if args.top_up:
        sample_path, key_path = args.out / TOPUP_SAMPLE_FILE, args.out / TOPUP_KEY_FILE
        if not (args.out / KEY_FILE).exists():
            print(f"{args.out / KEY_FILE} not found: the top-up adds to the first sample", file=sys.stderr)
            return 1
    else:
        sample_path, key_path = args.out / SAMPLE_FILE, args.out / KEY_FILE
    if not args.force and (sample_path.exists() or key_path.exists()):
        print(f"{sample_path} or {key_path} already exists; use --force to overwrite it "
              "(labels in it are lost)", file=sys.stderr)
        return 1

    table = read_posts(args.posts, ["uri", "did", "matched_keywords"])
    uris = table.column("uri").to_pylist()
    dids = table.column("did").to_pylist()
    keywords = table.column("matched_keywords").to_pylist()
    if len(set(uris)) != len(uris):
        print("duplicate uris in the curated posts", file=sys.stderr)
        return 1

    posts_by_author = defaultdict(list)
    for uri, did in zip(uris, dids):
        posts_by_author[did].append(uri)
    cells = defaultdict(list)
    activity_of, group_of = {}, {}
    for uri, did, matched in zip(uris, dids, keywords):
        activity, group = activity_class(len(posts_by_author[did])), keyword_group(matched)
        cells[f"{activity} | {group}"].append(uri)
        activity_of[uri], group_of[uri] = activity, group

    if args.top_up:
        with open(args.out / KEY_FILE, encoding="utf-8-sig", newline="") as f:
            first = list(csv.DictReader(f))
        drawn_before = defaultdict(set)
        for k in first:
            drawn_before[k["cell"]].add(k["uri"])
        rows = draw_top_up(cells, drawn_before, TOPUP_CELLS, TOPUP_PER_CELL, args.seed + 3)
        first_id, shuffle_seed = max(int(k["sample_id"]) for k in first) + 1, args.seed + 4
    else:
        rows = draw_sample(cells, args.per_cell, args.seed)
        first_id, shuffle_seed = 1, args.seed + 2
    author_of = {uri: did for uri, did in zip(uris, dids)}
    sample = [(row["uri"], author_of[row["uri"]]) for row in rows]
    context = pick_context(sample, posts_by_author, CONTEXT_POSTS, args.seed + 1)

    needed = {uri for uri, _ in sample} | {u for others in context.values() for u in others}
    details = read_posts(args.posts, ["uri", "text", "t_event", "langs"], needed).to_pylist()
    details = {post["uri"]: post for post in details}

    random.Random(shuffle_seed).shuffle(rows)  # the file shows no blocks of one cell
    args.out.mkdir(parents=True, exist_ok=True)
    with open(sample_path, "w", encoding="utf-8-sig", newline="") as sample_file, \
            open(key_path, "w", encoding="utf-8", newline="") as key_file:
        sample_writer = csv.writer(sample_file, delimiter=";")
        key_writer = csv.writer(key_file)
        sample_writer.writerow(SAMPLE_COLUMNS)
        key_writer.writerow(KEY_COLUMNS)
        for sample_id, row in enumerate(rows, start=first_id):
            uri, post = row["uri"], details[row["uri"]]
            others = [excel_safe(one_line(details[u]["text"], CONTEXT_CHARS)) for u in context[uri]]
            others += [""] * (CONTEXT_POSTS - len(others))
            sample_writer.writerow([
                sample_id,
                post["t_event"].strftime("%Y-%m-%d %H:%M"),
                ",".join(post["langs"] or []),
                excel_safe(one_line(post["text"])),
                *others,
                post_link(uri),
                "", "", "",
            ])
            key_writer.writerow([sample_id, uri, author_of[uri], activity_of[uri], group_of[uri], row["cell"],
                                 row["cell_posts"], row["cell_n"], round(row["weight"], 3), row["half"]])

    drawn_authors = defaultdict(set)
    for uri, did in sample:
        drawn_authors[f"{activity_of[uri]} | {group_of[uri]}"].add(did)
    drawn = Counter(row["cell"] for row in rows)
    print(f"population: {len(uris):,} posts of {len(posts_by_author):,} authors")
    print(f"{'cell':<26}{'posts':>10}{'drawn':>7}{'authors':>9}{'weight':>9}")
    for cell in sorted(drawn):
        weight = len(cells[cell]) / next(r["cell_n"] for r in rows if r["cell"] == cell)
        print(f"{cell:<26}{len(cells[cell]):>10,}{drawn[cell]:>7}{len(drawn_authors[cell]):>9}{weight:>9,.0f}")
    print(f"empty post text: {sum(1 for uri, _ in sample if not (details[uri]['text'] or '').strip())}, "
          f"posts without another post of the author: {sum(1 for c in context.values() if not c)}")
    print(f"written: {sample_path}\n         {key_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
