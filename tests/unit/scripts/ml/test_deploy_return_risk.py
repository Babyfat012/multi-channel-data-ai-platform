"""Deploy check of return-risk: the predictor must run the model version it was deployed with."""

import io
import json

import pytest

from scripts.ml import deploy_return_risk as deploy

URI = "s3://platform/mlflow/1/models/m-5/artifacts/"


def pod(uri, terminating=False):
    """A predictor pod as `kubectl get pods -o json` lists it."""
    meta = {"deletionTimestamp": "2026-12-03T00:00:00Z"} if terminating else {}
    env = [{"name": "STORAGE_URI", "value": uri}, {"name": "MODEL_VERSION", "value": "x"}]
    return {"metadata": meta, "spec": {"containers": [{"env": env}]}}


@pytest.mark.parametrize(
    ("pods", "answered", "ok"),
    [
        ([pod(URI), pod("s3://old/", terminating=True)], "5", True),  # old pod on its way out
        ([pod(URI), pod("s3://old/")], "5", False),  # an old pod still serves
        ([pod(URI)], "3", False),  # the answer comes from another model
    ],
)
def test_serves_checks_every_live_pod_and_the_answer(monkeypatch, pods, answered, ok):
    """STORAGE_URI on every live pod AND /predict answering with the deployed version."""
    monkeypatch.setattr(deploy, "run", lambda cmd, capture: json.dumps({"items": pods}))
    sent = []

    def urlopen(request, timeout):
        sent.append(json.loads(request.data))
        return io.StringIO(json.dumps({"predictions": [{"model_version": answered}]}))

    monkeypatch.setattr(deploy.urllib.request, "urlopen", urlopen)
    assert deploy.serves([], "5", URI, "http://x/predict") is ok
    if sent:  # a request only goes out once the pods are right; it must be a valid order line
        assert sent[0]["instances"][0]["seller_sku"] == "sku-00001"
