from collections import Counter

from make_label_sample import (TOPUP_CELLS, TOPUP_PER_CELL, activity_class, draw_sample, draw_top_up, excel_safe,
                               keyword_group, one_line, pick_context, post_link)


def test_activity_class_edges():
    counts = [1, 9, 10, 99, 100, 999, 1000, 54993]
    assert [activity_class(n) for n in counts] == ["<10", "<10", "10-99", "10-99", "100-999", "100-999",
                                                   "1000+", "1000+"]


def test_keyword_group_marks_quake_and_tsunami_without_earthquake():
    assert keyword_group(["quake"]) == "quake_tsunami"
    assert keyword_group(["tsunami", "津波"]) == "quake_tsunami"
    assert keyword_group(["earthquake", "quake"]) == "rest"  # "earthquake" always matches "quake" too
    assert keyword_group(["earthquake", "tsunami"]) == "rest"
    assert keyword_group(["地震"]) == "rest"
    assert keyword_group([]) == "rest"
    assert keyword_group(None) == "rest"


def test_draw_sample_takes_per_cell_posts_with_weights_and_halves():
    cells = {"a": [f"a{i}" for i in range(1000)], "b": [f"b{i}" for i in range(30)], "c": ["c0", "c1", "c2"]}
    rows = draw_sample(cells, per_cell=10, seed=1)

    assert Counter(r["cell"] for r in rows) == {"a": 10, "b": 10, "c": 3}  # a small cell is taken whole
    assert len({r["uri"] for r in rows}) == len(rows)
    assert all(r["uri"] in cells[r["cell"]] for r in rows)
    assert {r["cell"]: r["weight"] for r in rows} == {"a": 100.0, "b": 3.0, "c": 1.0}
    # the weights of a cell add up to the cell size
    assert sum(r["weight"] for r in rows if r["cell"] == "a") == 1000
    assert Counter(r["half"] for r in rows if r["cell"] == "a") == {"A": 5, "B": 5}
    assert draw_sample(cells, per_cell=10, seed=1) == rows  # reproducible
    assert draw_sample(cells, per_cell=10, seed=2) != rows


def test_top_up_draws_new_posts_and_halves_the_weight():
    """docs/topic_filter.md, section 2: 100 more posts from two cells when fewer than 40 are labelled other."""
    assert TOPUP_CELLS == ("<10 | quake_tsunami", "10-99 | quake_tsunami") and TOPUP_PER_CELL == 50
    cells = {"a": [f"a{i}" for i in range(1000)], "b": [f"b{i}" for i in range(15)], "c": ["c0", "c1"]}
    first = draw_sample(cells, per_cell=10, seed=1)
    before = {cell: {r["uri"] for r in first if r["cell"] == cell} for cell in cells}
    rows = draw_top_up(cells, before, ("a", "b"), per_cell=10, seed=4)

    assert Counter(r["cell"] for r in rows) == {"a": 10, "b": 5}  # b has only 5 posts left
    assert not {r["uri"] for r in rows} & {r["uri"] for r in first}  # nothing drawn twice
    assert {r["cell"]: (r["cell_n"], r["weight"]) for r in rows} == {"a": (20, 50.0), "b": (15, 1.0)}
    # the posts of the cell (first sample + top-up) with the new weight still add up to the cell size
    assert 50.0 * (10 + 10) == len(cells["a"])
    assert Counter(r["half"] for r in rows if r["cell"] == "a") == {"A": 5, "B": 5}
    assert draw_top_up(cells, before, ("a", "b"), per_cell=10, seed=4) == rows  # reproducible


def test_pick_context_shows_other_posts_of_the_same_author():
    posts_by_author = {"d1": ["u1", "u2", "u3", "u4"], "d2": ["u5"]}
    context = pick_context([("u1", "d1"), ("u5", "d2")], posts_by_author, k=2, seed=1)

    assert len(context["u1"]) == 2
    assert set(context["u1"]) <= {"u2", "u3", "u4"}  # never the post itself
    assert context["u5"] == []  # the only post of its author


def test_one_line_and_excel_safe():
    assert one_line(" a\nb\r\n\n  c ") == "a ⏎ b ⏎ c"
    assert one_line("a  \t b") == "a b"
    assert one_line(None) == ""
    short = one_line("x" * 300, limit=200)
    assert len(short) == 200 and short.endswith("…")
    assert [excel_safe(t) for t in ["@user hi", "=1+1", "+48", "- item", "quake"]] == [
        " @user hi", " =1+1", " +48", " - item", "quake"]


def test_post_link():
    assert (post_link("at://did:plc:abc/app.bsky.feed.post/3kx2")
            == "https://bsky.app/profile/did:plc:abc/post/3kx2")
    assert post_link("not a uri") == ""
    assert post_link(None) == ""
