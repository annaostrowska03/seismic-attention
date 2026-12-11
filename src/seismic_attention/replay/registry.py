"""Model registry on HDFS: how a model goes from the batch layer to the speed layer (docs/replay.md, section 4).

    hdfs:///models/coverage/batch/v0001.json    record: version, valid_from, created, format, path, info
    hdfs:///models/coverage/batch/v0001/        the model: Spark ML PipelineModel (format "spark_ml"),
                                                or v0001.txt: a LightGBM model as text (format "lightgbm")
    hdfs:///models/coverage/online/v0001.json   record
    hdfs:///models/coverage/online/v0001.pkl    the model: River model, pickled (format "pickle")

The batch layer registers a new batch version after every daily training; ``valid_from`` is the simulated
time from which it may be used (the midnight whose labels it was trained on). The speed layer saves its
online model once a simulated day. It asks for ``latest(name, at=<simulated time of the prediction>)``, so a
version is never used for an earthquake before its ``valid_from``, even when the stream lags behind the clock.

A version exists only once its record exists, and the record is written last (under a temporary name, then
renamed): a reader never sees half a model. Records never change, so readers cache them.
Files go through the Hadoop file system of a Spark session (HadoopFiles: hdfs://, file://) or, without
Spark, through plain Python (LocalFiles: tests, host).
"""
import json
import pickle
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional

RECORD = re.compile(r"^v(\d{4})\.json$")
EXTENSIONS = {"pickle": ".pkl", "lightgbm": ".txt"}  # "spark_ml": a folder of PipelineModel.save


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class LocalFiles:
    """Small files on the local disk (plain Python)."""

    def list(self, folder: str) -> List[str]:
        path = Path(folder)
        return sorted(p.name for p in path.iterdir()) if path.is_dir() else []

    def read(self, path: str) -> bytes:
        return Path(path).read_bytes()

    def write(self, path: str, data: bytes) -> None:
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_name(f".{target.name}.tmp")
        tmp.write_bytes(data)
        tmp.replace(target)

    def delete(self, path: str) -> bool:
        import shutil

        target = Path(path)
        if target.is_dir():
            shutil.rmtree(target)
            return True
        if target.exists():
            target.unlink()
            return True
        return False


class HadoopFiles:
    """Small files on a Hadoop file system (HDFS, or file:// in tests) through the JVM of a Spark session."""

    def __init__(self, spark):
        self._jvm = spark._jvm
        self._conf = spark._jsc.hadoopConfiguration()

    def _fs(self, path: str):
        jpath = self._jvm.org.apache.hadoop.fs.Path(path)
        return jpath.getFileSystem(self._conf), jpath

    def list(self, folder: str) -> List[str]:
        fs, jpath = self._fs(folder)
        if not fs.exists(jpath):
            return []
        return sorted(status.getPath().getName() for status in fs.listStatus(jpath))

    def read(self, path: str) -> bytes:
        fs, jpath = self._fs(path)
        stream = fs.open(jpath)
        try:
            return bytes(self._jvm.org.apache.commons.io.IOUtils.toByteArray(stream))
        finally:
            stream.close()

    def write(self, path: str, data: bytes) -> None:
        fs, jpath = self._fs(path)
        tmp = self._jvm.org.apache.hadoop.fs.Path(jpath.getParent(), f".{jpath.getName()}.tmp")
        out = fs.create(tmp, True)
        try:
            out.write(bytearray(data))
        finally:
            out.close()
        if fs.exists(jpath):
            fs.delete(jpath, False)
        if not fs.rename(tmp, jpath):
            raise IOError(f"could not rename {tmp} to {jpath}")

    def delete(self, path: str) -> bool:
        fs, jpath = self._fs(path)
        return bool(fs.delete(jpath, True)) if fs.exists(jpath) else False


class Registry:
    def __init__(self, root: str, files=None):
        self.root = str(root).rstrip("/")
        self.files = files or LocalFiles()
        self._records: Dict[str, Dict] = {}  # path -> record (records never change)

    def _folder(self, name: str) -> str:
        return f"{self.root}/{name}"

    def versions(self, name: str) -> List[Dict]:
        """All records of ``name``, by version."""
        folder = self._folder(name)
        records = []
        for file in self.files.list(folder):
            if RECORD.match(file):
                path = f"{folder}/{file}"
                if path not in self._records:
                    self._records[path] = json.loads(self.files.read(path).decode("utf-8"))
                records.append(self._records[path])
        return sorted(records, key=lambda r: r["version"])

    def register(self, name: str, model, fmt: str, valid_from: str, info: Optional[Dict] = None) -> int:
        """Save a new version of ``name``: the model first, then its record. Returns the version (1, 2, ...).

        fmt "spark_ml": ``model`` is a fitted pyspark.ml PipelineModel; "pickle": any picklable object (River);
        "lightgbm": a lightgbm.Booster.
        """
        version = max([r["version"] for r in self.versions(name)], default=0) + 1
        base = f"{self._folder(name)}/v{version:04d}"
        if fmt == "spark_ml":
            path = base
            model.write().overwrite().save(path)
        elif fmt == "pickle":
            path = base + EXTENSIONS[fmt]
            self.files.write(path, pickle.dumps(model, protocol=4))
        elif fmt == "lightgbm":
            path = base + EXTENSIONS[fmt]
            self.files.write(path, model.model_to_string().encode("utf-8"))
        else:
            raise ValueError(f"unknown model format {fmt!r}")
        record = {"name": name, "version": version, "valid_from": valid_from, "created": _now(), "format": fmt,
                  "path": path, "info": dict(info or {})}
        self.files.write(base + ".json", json.dumps(record, sort_keys=True, default=str).encode("utf-8"))
        return version

    def latest(self, name: str, at: Optional[str] = None, records: Optional[List[Dict]] = None) -> Optional[Dict]:
        """The newest record with valid_from <= at (ISO UTC strings compare in time order); None if none."""
        records = self.versions(name) if records is None else records
        usable = [r for r in records if at is None or r["valid_from"] <= at]
        return max(usable, key=lambda r: (r["valid_from"], r["version"])) if usable else None

    def load(self, record: Dict):
        """The model of a record (Spark ML needs the active Spark session)."""
        fmt = record["format"]
        if fmt == "spark_ml":
            from pyspark.ml import PipelineModel

            return PipelineModel.load(record["path"])
        data = self.files.read(record["path"])
        if fmt == "pickle":
            return pickle.loads(data)
        if fmt == "lightgbm":
            import lightgbm

            return lightgbm.Booster(model_str=data.decode("utf-8"))
        raise ValueError(f"unknown model format {fmt!r}")

    def clear(self) -> bool:
        """Delete the whole registry (a new replay starts without models)."""
        self._records.clear()
        return self.files.delete(self.root)
