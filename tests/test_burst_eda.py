"""Numerical EDA tests; no Spark, matplotlib or network needed."""
import numpy as np
import pandas as pd
import pytest

import burst_eda as eda


def test_window_counts_and_moments():
    x = np.array([0, 0, 2, 2, 4])
    np.testing.assert_array_equal(eda.window_sums(x, 2), [0, 2, 4, 6])
    np.testing.assert_array_equal(eda.window_sums(x, 2, False), [0, 4])
    d = eda.describe(x)
    assert d["mean"] == pytest.approx(1.6)
    assert d["variance"] == pytest.approx(2.24)
    assert d["fano"] == pytest.approx(1.4)
    assert d["zero_fraction"] == pytest.approx(0.4)
    assert np.isnan(eda.describe([0, 0])["fano"])
    assert eda.window_sums(x, 10).size == 0


def test_fft_acf_matches_linear_direct_calculation():
    x = np.array([1., 0., 4., 2., 0., 3., 1.])
    xc = x - x.mean()
    expected = [np.dot(xc[:len(x) - k], xc[k:]) / np.dot(xc, xc)
                for k in range(len(x))]
    np.testing.assert_allclose(eda.autocorrelation(x, 100), expected, atol=1e-12)
    assert np.isnan(eda.autocorrelation([2, 2, 2])).all()


def frame():
    minute = pd.date_range("2024-01-01", periods=1440, freq="min", tz="UTC")
    x = np.arange(1440) % 4
    return pd.DataFrame(dict(minute=minute, all=x, no_bots=np.maximum(x - 1, 0),
                             human=np.maximum(x - 2, 0)))


def test_validate_dense_grid_and_counts():
    f = frame()

    def check(v):
        return eda.validate_counts(v, "2024-01-01", "2024-01-02")

    assert len(check(f.sample(frac=1, random_state=1))) == 1440
    for invalid in (f.iloc[1:], pd.concat([f, f.iloc[:1]]),
                    f.assign(human=f["all"] + 1), f.assign(no_bots=-1),
                    f.assign(human=0.1), f.assign(human=np.nan)):
        with pytest.raises(ValueError):
            check(invalid)


def test_window_summary_and_hourly_statistics():
    counts = eda.validate_counts(frame(), "2024-01-01", "2024-01-02")
    tables = eda.statistics(counts)
    s = tables["window_summary"]
    assert len(s) == 21
    a = s.query("series == 'all' and window_min == 15 and window_type == 'rolling'").iloc[0]
    b = s.query("series == 'all' and window_min == 15 and window_type == 'disjoint'").iloc[0]
    assert a.n == 1440 - 15 + 1 and b.n == 96
    assert len(tables["hourly_utc"]) == 3 * 24
    assert tables["daily_activity"].query("series == 'all'").iloc[0].total_posts == counts["all"].sum()
    assert len(tables["daily_disjoint_windows"]) == 12
