"""Serve the same model artifact over KServe V1 HTTP for local, optional verification."""

import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from xgboost.core import XGBoostError

from model_runtime import ModelArtifact


MODEL_PATH = "/v1/models/card-fraud"


class Predictor(BaseHTTPRequestHandler):
    def reply(self, status, message):
        body = json.dumps(message, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == MODEL_PATH:
            self.reply(200, {"name": "card-fraud", "ready": True})
        else:
            self.reply(404, {"error": "Model endpoint does not exist"})

    def do_POST(self):
        if self.path != MODEL_PATH + ":predict":
            return self.reply(404, {"error": "Model endpoint does not exist"})
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 1024 ** 2:
                raise ValueError
            instances = json.loads(self.rfile.read(size))["instances"]
            if not isinstance(instances, list) or not 1 <= len(instances) <= 256 or (
                not all(isinstance(row, dict) for row in instances)
            ):
                raise ValueError
            result = self.server.model.predict(instances)
        except (ValueError, TypeError, KeyError, XGBoostError):
            return self.reply(422, {"error": "Invalid model instances"})
        self.reply(200, result)


if __name__ == "__main__":
    model = ModelArtifact(os.getenv("MODEL_DIR", "/models"))
    with ThreadingHTTPServer(("0.0.0.0", 8080), Predictor) as server:
        server.model = model
        server.serve_forever()
