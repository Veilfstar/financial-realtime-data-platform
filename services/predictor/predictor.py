"""KServe custom predictor: the production XGBoost booster baked into the image (model-inside-image).

V1 protocol: POST /v1/models/card-fraud:predict {"instances": [{feature: value, ...}]}
          -> {"predictions": [fraud probability], "model_version": "<registry version>", "t_low": ..., "t_high": ...}
t_low / t_high are this version's own decision thresholds (MLflow version tags, set on validation, copied into
metadata.json by fetch_model.py), so a caller decides each model's scores with that model's cut-offs.
Instances are dicts so the caller never depends on column order: they are reordered by the booster's own
feature names, and a missing or null feature is NaN (XGBoost's missing value), as in training.

Usage (in the image): python predictor.py --model_name card-fraud
"""
import argparse
import os

from kserve import Model, ModelServer, model_server
from model_runtime import ModelArtifact

MODEL_DIR = os.environ.get("MODEL_DIR", "/models")


class FraudModel(Model):
    """Loads model.json + metadata.json once; scores batches of instances."""

    def __init__(self, name: str):
        """Register under `name` (the InferenceService name)."""
        super().__init__(name)
        self.booster, self.version, self.thresholds, self.ready = None, "unknown", {}, False

    def load(self) -> bool:
        """Read the booster and its registry metadata (version, thresholds) from MODEL_DIR."""
        self.artifact = ModelArtifact(MODEL_DIR)
        self.booster, self.version, self.thresholds = self.artifact.booster, self.artifact.version, self.artifact.thresholds
        self.ready = True
        return self.ready

    def predict(self, payload: dict, headers: dict | None = None) -> dict:
        """Score every instance; unknown keys are ignored, missing ones are NaN."""
        return self.artifact.predict(payload["instances"])


if __name__ == "__main__":
    args, _ = argparse.ArgumentParser(parents=[model_server.parser]).parse_known_args()
    m = FraudModel(args.model_name)
    m.load()
    ModelServer().start([m])
