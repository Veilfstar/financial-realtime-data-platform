"""Release step: download the model behind an MLflow alias into ./model for the image build: model.json, metadata.json
and reference_profile.json (the drift API's reference for the same model).

Usage: MLFLOW_TRACKING_URI=http://127.0.0.1:5000 python services/predictor/fetch_model.py --alias production
"""
import argparse
import json
from pathlib import Path

import mlflow
from mlflow import MlflowClient

NAME = "card_fraud_xgb"

if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    selection = ap.add_mutually_exclusive_group()
    selection.add_argument("--alias")
    selection.add_argument("--version", type=int)
    ap.add_argument("--out", type=Path, default=Path(__file__).parent / "model")
    a = ap.parse_args()
    client = MlflowClient()
    selected_alias = a.alias or ("production" if a.version is None else None)
    mv = (client.get_model_version_by_alias(NAME, selected_alias) if selected_alias
          else client.get_model_version(NAME, str(a.version)))
    a.out.mkdir(parents=True, exist_ok=True)
    booster = mlflow.xgboost.load_model(f"models:/{NAME}/{mv.version}")
    booster.save_model(str(a.out / "model.json"))
    meta = {"name": NAME, "version": mv.version, "alias": selected_alias, "run_id": mv.run_id, **mv.tags}
    (a.out / "metadata.json").write_text(json.dumps(meta, indent=2), newline="\n")
    # the drift API's reference (same model, its validation period): compose mounts it into the drift API
    mlflow.artifacts.download_artifacts(run_id=mv.run_id, artifact_path="reference_profile.json", dst_path=str(a.out))
    # the drift API reads positional instances in the profile's input order: it must be the booster's feature order
    ref = json.loads((a.out / "reference_profile.json").read_text())
    if [n for n in ref["inputs"] if n != "score"] != booster.feature_names:
        raise SystemExit(f"reference_profile.json inputs {list(ref['inputs'])} != model features {booster.feature_names}")
    print(f"{NAME} v{mv.version} ({selected_alias or 'pinned version'}) -> {a.out}")
