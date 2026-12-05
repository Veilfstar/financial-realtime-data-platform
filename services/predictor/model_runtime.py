"""Load and run one pinned model artifact independently of its serving adapter."""

import json
from pathlib import Path

import numpy as np
import xgboost as xgb


class ModelArtifact:
    def __init__(self, directory):
        directory = Path(directory)
        self.booster = xgb.Booster()
        self.booster.load_model(directory / "model.json")
        with (directory / "metadata.json").open(encoding="utf-8") as metadata:
            version = json.load(metadata)
        self.version = str(version["version"])
        self.thresholds = {name: float(version[name]) for name in ("t_low", "t_high") if name in version}

    def predict(self, instances):
        names = self.booster.feature_names
        values = np.array([[np.nan if row.get(name) is None else float(row[name]) for name in names]
                           for row in instances], dtype="float64")
        return {"predictions": self.booster.inplace_predict(values, missing=np.nan).tolist(),
                "model_version": self.version, **self.thresholds}
