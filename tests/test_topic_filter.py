"""Tests of the topic filter helpers (docs/topic_filter.md). No embedding model is loaded here.

numpy is not installed in the Spark container, so there this module is skipped; CI runs it.
"""
import pytest

np = pytest.importorskip("numpy")

from seismic_attention.topic_filter import scoring  # noqa: E402


def test_clean_text_removes_links_and_mentions():
    text = "Felt it! @alice.bsky.social https://x.com/a?b=1 see nhk.or.jp/news/123   #地震\n"
    assert scoring.clean_text(text) == "Felt it! see #地震"
    assert scoring.clean_text(None) == ""
    assert scoring.clean_text("  https://example.com/only-a-link ") == ""


def test_model_input_has_the_e5_prefix():
    assert scoring.model_input("  地震だ ", "query: ") == "query: 地震だ"


def test_prototypes_file():
    prefix, positive, negative = scoring.load_prototypes()
    assert prefix == "query: "
    assert (len(positive), len(negative)) == (56, 36)
    texts = positive + negative
    assert all(t.strip() for t in texts) and len(set(texts)) == len(texts)


def test_scores_max_and_mean():
    posts = np.array([[1.0, 0.0], [0.0, 1.0]])
    positive = np.array([[1.0, 0.0], [0.6, 0.8]])
    negative = np.array([[0.0, 1.0]])
    s = scoring.scores(posts, positive, negative)
    assert set(s) == set(scoring.SCORE_COLUMNS)
    np.testing.assert_allclose(s["sim_pos_max"], [1.0, 0.8])
    np.testing.assert_allclose(s["sim_pos_mean"], [0.8, 0.4])
    np.testing.assert_allclose(s["sim_neg_max"], [0.0, 1.0])
    np.testing.assert_allclose(s["score_max"], [1.0, -0.2], atol=1e-6)
    np.testing.assert_allclose(s["score_mean"], [0.8, -0.6], atol=1e-6)
    assert s["score_max"].dtype == np.float32
