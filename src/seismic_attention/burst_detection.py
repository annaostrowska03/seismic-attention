"""Causal minute-count detectors, independent of Spark/replay.

All timestamps in this interface are integer UTC epoch minutes at the END
of a complete minute. Quake times in attribution are epoch seconds.
"""
from collections import deque
from dataclasses import dataclass, replace
from math import expm1, log, log10, sqrt, isfinite
from numbers import Integral
from typing import Optional, Tuple

from scipy.special import gammainc, betainc

METHODS = ("sta_lta", "poisson", "nb", "ewma")
SERIES = ("all", "no_bots", "human")


@dataclass(frozen=True)
class Config:
    method: str
    window: int
    threshold: float
    long_minutes: int = 240
    half_life: int = 120
    confirm: int = 2
    quiet: int = 3

    def __post_init__(self):
        if (self.method not in METHODS or self.window not in (5, 10)
                or self.long_minutes < 2 * self.window
                or self.long_minutes % self.window or self.half_life <= 0
                or self.confirm < 1 or self.quiet < 1
                or not isfinite(self.threshold) or self.threshold <= 0):
            raise ValueError("Invalid detector configuration")

    @property
    def exit_threshold(self):
        return max(1.3, self.threshold / 2) if self.method == "sta_lta" else self.threshold / 2


@dataclass(frozen=True)
class Scores:
    eligible: bool
    sta_lta: float
    poisson: float
    nb: float
    ewma: float


def _tail_score(p):
    return -log10(max(1e-300, min(1.0, float(p))))


class _History:
    """One phase of disjoint historical w-minute blocks, exact rolling moments."""
    def __init__(self, blocks, alpha):
        self.items = deque()
        self.blocks = blocks
        self.alpha = alpha
        self.total = self.squares = 0
        self.ewma_mean = None
        self.ewma_var = 1.0

    def add(self, value):
        if len(self.items) == self.blocks:
            old = self.items.popleft()
            self.total -= old
            self.squares -= old * old
        self.items.append(value)
        self.total += value
        self.squares += value * value
        if self.ewma_mean is None:
            self.ewma_mean = float(value)
        else:
            bound = 3 * max(1.0, sqrt(self.ewma_var))
            residual = min(bound, max(-bound, value - self.ewma_mean))
            self.ewma_mean += self.alpha * residual
            self.ewma_var = (1 - self.alpha) * (self.ewma_var + self.alpha * residual ** 2)


class ScoreEngine:
    """Scores share an LTA excluding the entire current short window.

    Historical blocks are aligned to the current endpoint phase, hence
    disjoint within each baseline. EWMA advances on those same past blocks.
    Baseline updates are independent of thresholds/decisions.
    """
    def __init__(self, window, long_minutes=240, half_life=120):
        Config("poisson", window, 1, long_minutes, half_life)
        self.window = window
        self.blocks = long_minutes // window
        alpha = -expm1(log(0.5) * window / half_life)
        self.histories = [_History(self.blocks, alpha) for _ in range(window)]
        self.counts = deque()
        self.delayed = deque()
        self.total = 0
        self.last = None

    def step(self, minute, count):
        if not isinstance(minute, Integral) or (self.last is not None and minute != self.last + 1):
            raise ValueError("Expected sequential complete UTC minutes")
        if not isinstance(count, Integral) or count < 0:
            raise ValueError("Counts must be nonnegative integers")
        minute, count = int(minute), int(count)
        self.last = minute
        if len(self.counts) == self.window:
            self.total -= self.counts.popleft()
        self.counts.append(count)
        self.total += count
        if len(self.counts) < self.window:
            return None
        h = self.histories[minute % self.window]
        if len(self.delayed) == self.window:
            h.add(self.delayed.popleft())  # endpoint exactly w minutes before current
        self.delayed.append(self.total)
        if len(h.items) < self.blocks:
            return None
        s, w = self.total, self.window
        raw_mean = h.total / self.blocks
        mu = max(0.1 * w, raw_mean)
        variance = max(0.0, h.squares / self.blocks - raw_mean * raw_mean)
        # Shared low-count/excess gate; does not depend on method.
        eligible = s >= (5 if w == 5 else 8) and s - raw_mean >= 3
        sta = (s / w + 0.2) / (raw_mean / w + 0.2)
        if not eligible:
            poisson = nb = 0.0  # these scores cannot trigger or sustain a burst
        else:
            poisson = _tail_score(gammainc(s, mu))
            # Method-of-moments over disjoint blocks; Poisson fallback.
            # Shrink an unstable tiny positive dispersion towards Poisson.
            if variance <= mu * 1.05:
                nb = poisson
            else:
                r = mu * mu / (variance - mu)
                nb = _tail_score(betainc(s, r, mu / (r + mu)))
        ewma = (s - h.ewma_mean) / max(1.0, sqrt(h.ewma_var))
        return Scores(eligible, sta, poisson, nb, ewma)


@dataclass(frozen=True)
class Burst:
    start: int
    detected_at: int
    end: Optional[int]
    observed_until: int
    peak_minute: int
    peak_count: int
    posts: int


@dataclass(frozen=True)
class Update:
    started: Optional[Burst] = None
    ended: Optional[Burst] = None


class BurstMachine:
    """Hysteresis: confirm consecutive high scores; close after quiet streak."""
    def __init__(self, config):
        self.c = config
        self.pending = []
        self.active = None
        self.quiet_counts = []
        self.last_nonquiet = None
        self.last = None

    def step(self, minute, count, score, eligible):
        if self.last is not None and minute != self.last + 1:
            raise ValueError("Non-contiguous burst state")
        self.last = minute
        high = eligible and score >= self.c.threshold
        if self.active is None:
            if not high:
                self.pending.clear()
                return Update()
            self.pending.append((minute, count))
            if len(self.pending) < self.c.confirm:
                return Update()
            peak = max(self.pending, key=lambda x: x[1])
            self.active = Burst(self.pending[0][0], minute, None, minute, peak[0],
                                peak[1], sum(n for _, n in self.pending))
            self.pending.clear()
            self.last_nonquiet = minute
            self._last_peak = (self.active.peak_minute, self.active.peak_count)
            return Update(started=self.active)
        b = self.active
        # The low-count gate also makes a window with no genuine excess quiet.
        quiet = not eligible or score < self.c.exit_threshold
        if quiet:
            self.quiet_counts.append(count)
        else:
            self.quiet_counts.clear()
            self.last_nonquiet = minute
        self.active = replace(b, observed_until=minute, posts=b.posts + count,
                              peak_minute=minute if count > b.peak_count else b.peak_minute,
                              peak_count=max(b.peak_count, count))
        if len(self.quiet_counts) == self.c.quiet:
            # Exclude final quiet minutes from totals/peak, even if a large
            # individual count happens in a low-score minute.
            ended = replace(b, end=self.last_nonquiet, observed_until=minute,
                            posts=b.posts - sum(self.quiet_counts[:-1]))
            # Save peak at last nonquiet minute (includes bridged quiet gaps).
            ended = replace(ended, peak_minute=self._last_peak[0], peak_count=self._last_peak[1])
            self.active = None
            self.quiet_counts.clear()
            return Update(ended=ended)
        if not quiet:
            self._last_peak = (self.active.peak_minute, self.active.peak_count)
        return Update()

    def open_burst(self):
        """At a dataset cutoff an active burst remains right-censored."""
        return self.active


class BurstDetector:
    """Single production detector. step() returns confirmed start/end events."""
    def __init__(self, config):
        self.config = config
        self.scorer = ScoreEngine(config.window, config.long_minutes, config.half_life)
        self.machine = BurstMachine(config)

    def step(self, minute, count):
        scores = self.scorer.step(minute, count)
        return self.machine.step(minute, count, getattr(scores, self.config.method, 0.0),
                                 scores is not None and scores.eligible)

    def open_burst(self):
        return self.machine.open_burst()


@dataclass(frozen=True)
class Quake:
    id: str
    t0: float
    mag: float = float("nan")


@dataclass(frozen=True)
class Attribution:
    status: str
    earthquake_id: Optional[str]
    candidates: Tuple[str, ...]
    delay_minutes: Optional[float]


def attribute(burst, quakes, evidence=None, horizon=60):
    """Call at confirmation with known quakes and distinct author counts.

    Evidence mapping quake id -> number of matching distinct authors seen
    after that quake and before confirmation, in the burst support window.
    No future peak/end information is used; ties remain ambiguous.
    """
    detect, onset = 60 * burst.detected_at, 60 * burst.start
    candidates = sorted((q for q in quakes if detect - horizon * 60 <= q.t0 < onset),
                        key=lambda q: (q.t0, q.id))
    ids = tuple(q.id for q in candidates)
    if not candidates:
        return Attribution("unmatched", None, ids, None)
    if len(candidates) == 1:
        chosen, status = candidates[0], "temporal"
    else:
        evidence = evidence or {}
        ranked = sorted(candidates, key=lambda q: (-evidence.get(q.id, 0), q.id))
        if evidence.get(ranked[0].id, 0) < 2 or (
                evidence.get(ranked[0].id, 0) - evidence.get(ranked[1].id, 0) < 2):
            return Attribution("ambiguous", None, ids, None)
        chosen, status = ranked[0], "place_supported"
    return Attribution(status, chosen.id, ids, (detect - chosen.t0) / 60)
