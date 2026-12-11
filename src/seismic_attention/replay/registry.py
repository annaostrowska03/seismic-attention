"""Model registry: how a model goes from the batch layer to the speed layer (docs/replay.md, section 4).

A folder with one subfolder per model name ("batch", "online"):
    <root>/<name>/v0001.json    the model (``to_dict()``) and its record
    <root>/<name>/index.json    all records: version, valid_from, created, info (training data, scores)
The batch layer registers a new version after every daily training; ``valid_from`` is the simulated
time from which the version may be used (the midnight whose labels it was trained on). The speed layer
asks for ``latest(name, at=<simulated time of the prediction>)``, so a version is never used for an
earthquake before its ``valid_from``, even when the stream lags behind the clock.
Files are written atomically: the speed layer reads them while the batch layer writes. Pure Python.
"""
from pathlib import Path
from typing import Dict, List, Mapping, Optional

from seismic_attention.replay.controller import iso, read_json, utc_now, write_json


class Registry:
    def __init__(self, root: Path):
        self.root = Path(root)

    def versions(self, name: str) -> List[Dict]:
        return read_json(self.root / name / "index.json", []) or []

    def register(self, name: str, model: Mapping, valid_from: str, info: Optional[Mapping] = None) -> int:
        """Save a new version of ``name``; returns its number (1, 2, ...)."""
        index = self.versions(name)
        version = len(index) + 1
        record = {"name": name, "version": version, "valid_from": valid_from, "created": iso(utc_now()),
                  "info": dict(info or {})}
        write_json(self.root / name / f"v{version:04d}.json", dict(record, model=dict(model)))
        write_json(self.root / name / "index.json", index + [record])
        return version

    def latest(self, name: str, at: Optional[str] = None) -> Optional[Dict]:
        """The newest record with valid_from <= at (ISO UTC strings compare in time order); None if none."""
        usable = [r for r in self.versions(name) if at is None or r["valid_from"] <= at]
        return max(usable, key=lambda r: (r["valid_from"], r["version"])) if usable else None

    def load(self, name: str, version: int) -> Dict:
        """The saved version: its record plus "model"."""
        data = read_json(self.root / name / f"v{version:04d}.json")
        if data is None:
            raise FileNotFoundError(f"{name} v{version} is not in {self.root}")
        return data
