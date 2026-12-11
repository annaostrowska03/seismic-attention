"""Text cleaning and scores of the topic filter (docs/topic_filter.md).

Only numpy is needed here; the embedding model is loaded by scripts/embed_posts.py. Embeddings must be
normalised (length 1), so a dot product is the cosine similarity.
"""
import json
import re
from pathlib import Path
from typing import Dict, List, Tuple

import numpy as np

PROTOTYPES_FILE = Path(__file__).with_name("prototypes.json")
LINK = re.compile(r"(?:https?://|www\.)\S+|\S+\.[a-z]{2,}/\S*", re.IGNORECASE)
MENTION = re.compile(r"@\S+")
SPACE = re.compile(r"\s+")
SCORE_COLUMNS = ["sim_pos_max", "sim_pos_mean", "sim_neg_max", "sim_neg_mean", "score_max", "score_mean"]


def load_prototypes(path: Path = PROTOTYPES_FILE) -> Tuple[str, List[str], List[str]]:
    """(prefix, positive sentences, negative sentences)."""
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    return (data["prefix"], [p["text"] for p in data["positive"]], [n["text"] for n in data["negative"]])


def clean_text(text) -> str:
    """Links and @mentions removed, whitespace collapsed; '' for a missing or empty text."""
    if not text:
        return ""
    return SPACE.sub(" ", MENTION.sub(" ", LINK.sub(" ", text))).strip()


def model_input(text: str, prefix: str) -> str:
    """What the model sees: the prefix ("query: ") and the cleaned text."""
    return prefix + clean_text(text)


def scores(posts: np.ndarray, positive: np.ndarray, negative: np.ndarray) -> Dict[str, np.ndarray]:
    """Similarity of each post (row) to the prototypes; all inputs are normalised embeddings."""
    pos = posts @ positive.T
    neg = posts @ negative.T
    out = {
        "sim_pos_max": pos.max(axis=1), "sim_pos_mean": pos.mean(axis=1),
        "sim_neg_max": neg.max(axis=1), "sim_neg_mean": neg.mean(axis=1),
    }
    out["score_max"] = out["sim_pos_max"] - out["sim_neg_max"]
    out["score_mean"] = out["sim_pos_mean"] - out["sim_neg_mean"]
    return {k: v.astype(np.float32) for k, v in out.items()}
