"""Run the existing seven ML steps on the standalone development environment."""

import argparse
import json

from fraud_ml import steps


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--label-as-of", default="2026-10-15")
    parser.add_argument("--negative-rate", type=float, default=0.1)
    parser.add_argument("--feature-service", default="fraud_model_v1")
    args = parser.parse_args()
    if not 0 < args.negative_rate <= 1:
        parser.error("negative rate must be greater than 0 and at most 1")
    day, service = args.label_as_of, args.feature_service
    run = steps.load_labels(day, args.negative_rate, service, tags={"runner": "standalone_compose", "synthetic": "true"})
    print(json.dumps({"mlflow_run_id": run}), flush=True)
    data = steps.get_training_data(run, day, service)
    steps.validate_data(run, data, service)
    paths = steps.time_split(run, data, day, service)
    model = steps.train(run, paths["train"], paths["val"], service, num_workers=1, executors=0)
    passed = steps.evaluate(run, model, paths["val"], paths["test"], service, min_pr_auc_gain=0.005)
    version = steps.register(run, model, paths["test"], passed, day, service)
    print(json.dumps({"mlflow_run_id": run, "registered_version": version, "promotion_gate_passed": passed}))


if __name__ == "__main__":
    main()
