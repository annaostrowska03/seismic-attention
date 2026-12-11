"""Contract of the media-coverage models, part 1 (no Spark): the online model (online_model.py, Norbert),
the input columns of both models and Python 3.8 syntax. The batch model: test_model_contract_spark.py.

The replay can run a model only if these tests pass. CI runs them on Python 3.11 and on Python 3.8 with
the libraries of the cluster (docker/airflow/requirements.txt). Locally, as the cluster runs them:
    python scripts/run_spark_tests.py -k contract
Each failure message says what to change. What the models get and return: src/seismic_attention/model/contract.py.
"""
import ast
import math
import pickle
import time
from pathlib import Path

import pytest

from seismic_attention.model import batch_model, contract, online_model
from seismic_attention.replay.models import auc, learn_online, predict_online, prequential

MODEL_DIR = Path(contract.__file__).resolve().parent
SOURCES = sorted(MODEL_DIR.glob("*.py")) + sorted((MODEL_DIR.parent / "replay").glob("*.py"))
NEW_GENERICS = {"list", "dict", "tuple", "set", "frozenset", "type"}  # list[int] etc. need Python 3.9


def python38_problems(path: Path):
    """Python 3.9+ constructs that fail on the cluster's Python 3.8 (also at import time)."""
    source = path.read_text(encoding="utf-8")
    try:
        tree = ast.parse(source, filename=str(path), feature_version=(3, 8))
    except SyntaxError as error:
        return [f"{path.name}:{error.lineno}: not Python 3.8 syntax ({error.msg})"]
    problems = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Subscript) and isinstance(node.value, ast.Name) and node.value.id in NEW_GENERICS:
            problems.append(f"{path.name}:{node.lineno}: {node.value.id}[...] needs Python 3.9; use typing."
                            f"{node.value.id.capitalize()}[...]")
        annotations = []
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            annotations = [a.annotation for a in node.args.args + node.args.kwonlyargs] + [node.returns]
        elif isinstance(node, ast.AnnAssign):
            annotations = [node.annotation]
        for annotation in annotations:
            if annotation is not None and any(isinstance(n, ast.BinOp) and isinstance(n.op, ast.BitOr)
                                              for n in ast.walk(annotation)):
                problems.append(f"{path.name}:{annotation.lineno}: 'X | Y' in a type needs Python 3.10; "
                                "use typing.Optional / typing.Union")
    return problems


def test_model_code_runs_on_python38():
    problems = [p for path in SOURCES for p in python38_problems(path)]
    assert not problems, "the cluster runs Python 3.8:\n" + "\n".join(problems)


def test_batch_inputs_are_known_at_t15():
    assert batch_model.FORMAT in ("spark_ml", "lightgbm"), "batch_model.FORMAT must be 'spark_ml' or 'lightgbm'"
    assert batch_model.INPUT_COLUMNS, "batch_model.INPUT_COLUMNS is empty"
    contract.check_columns(batch_model.INPUT_COLUMNS)  # ValueError names the column that is not allowed


def online_inputs(rows):
    try:
        return [online_model.features(row) for row in rows]
    except KeyError as error:
        pytest.fail(f"online_model.features() reads {error}, which the replay does not give: only the columns "
                    f"of contract.INPUT_COLUMNS (no eda_t60_*, no label)")


def test_online_inputs_are_known_at_t15():
    rows = contract.synthetic_rows(300, seed=2)
    xs = online_inputs(contract.without(rows))  # the replay gives only contract.INPUT_COLUMNS
    assert xs == online_inputs(contract.scrambled(rows)), \
        "online_model.features() changes with eda_t60_* or covered: they are not known at T0 + 15 min"
    for x in xs:
        assert isinstance(x, dict) and x, "features() must return a non-empty dict"
        for key, value in x.items():
            assert isinstance(key, str), f"feature name {key!r} must be a string"
            assert isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value), \
                f"feature {key} = {value!r}: River needs finite numbers (map None and strings yourself)"


def test_online_model_gives_probabilities_and_learns():
    rows = contract.without(contract.synthetic_rows(4000, seed=3), label=False)
    xs = online_inputs(rows)
    ys = [bool(r[contract.LABEL]) for r in rows]
    model = online_model.create_model()
    first = predict_online(model, xs[0])
    assert 0.0 <= first <= 1.0, "an untrained model must still give a probability"
    ps = []
    for x, y in zip(xs, ys):
        p = predict_online(model, x)
        assert 0.0 <= p <= 1.0 and math.isfinite(p), f"predict_proba_one gave P(covered) = {p}"
        ps.append(p)
        learn_online(model, x, y)
    later = auc(ps[2000:], [int(y) for y in ys[2000:]])
    assert later > 0.6, f"after 2,000 labels the model should beat chance on made-up data (AUC {later:.3f})"


def test_online_model_survives_pickle():
    rows = contract.without(contract.synthetic_rows(500, seed=5), label=False)
    model = online_model.create_model()
    for row in rows[:400]:
        learn_online(model, online_model.features(row), row[contract.LABEL])
    again = pickle.loads(pickle.dumps(model, protocol=4))  # the registry saves it like this once a day
    for row in rows[400:]:
        x = online_model.features(row)
        assert predict_online(again, x) == pytest.approx(predict_online(model, x))


def test_online_model_is_fast_enough():
    """The warm start predicts and learns the whole history one by one; the speed layer predicts on the driver."""
    rows = contract.without(contract.synthetic_rows(15000, seed=6), label=False)
    quakes = [(r["id"], i, online_model.features(r), int(r[contract.LABEL]), i + 100) for i, r in enumerate(rows)]
    model = online_model.create_model()
    started = time.time()
    predictions, _, learned = prequential(quakes, model)
    seconds = time.time() - started
    assert len(predictions) == 15000 and learned == 15000
    assert seconds <= contract.ONLINE_SECONDS_MAX, \
        f"test-then-train of 15,000 earthquakes took {seconds:.0f} s (limit {contract.ONLINE_SECONDS_MAX} s)"
    started = time.time()
    for _, _, x, _, _ in quakes[:2000]:
        predict_online(model, x)
    per_prediction_ms = (time.time() - started) / 2000 * 1000
    assert per_prediction_ms <= contract.PREDICT_MS_MAX, \
        f"one prediction takes {per_prediction_ms:.1f} ms (limit {contract.PREDICT_MS_MAX} ms)"


def test_python38_check_finds_new_syntax(tmp_path):
    """The syntax check itself: it must catch what breaks on the cluster."""
    bad = tmp_path / "bad.py"
    bad.write_text("def f(x: list[int]) -> int | None:\n    return None\n", encoding="utf-8")
    assert len(python38_problems(bad)) == 2
    bad.write_text("match x:\n    case 1:\n        pass\n", encoding="utf-8")
    assert "not Python 3.8 syntax" in python38_problems(bad)[0]
