"""Deploy the model holding the `production` alias in MLflow to KServe (InferenceService return-risk).

Flow (model-inside-image): MLflow alias → download model.lgb through the MLflow server → bake it into the image → push
→ apply. After Ready the deploy is checked: every predictor pod runs that image and one /predict answers with that model
version (otherwise exit 1). Needs the MLflow client:

    uv run --no-project --with mlflow-skinny==3.17.0 python -m scripts.ml.deploy_return_risk

Env: MODEL_VERSION (deploy this version, bypassing the production gate: infra smoke tests only),
PLATFORM_STORAGE=minio (kind, default) | s3 (EKS: KCTX, REGISTRY=ECR, LAKEHOUSE_BUCKET, AWS_REGION),
TRAIN_IMAGE (base image; default: build infra/docker/Dockerfile.train here as platform-train:<TAG>), TAG, MLFLOW_TRACKING_URI / MLFLOW_PORT, CHECK_SKU (APP-00001). Values exported in the shell win over .env.
"""

import hashlib
import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.request

from scripts.common import ROOT, apply, env, kubectl, load_env, run

NS = "ml-serving"
CODE_FILES = [
    "feature_store/feature_store.yaml",
    "feature_store/.feastignore",
    "infra/docker/Dockerfile.serve",
]


def code_digest() -> str:
    """Hash of the code baked into the image: same code ⇒ same tag, changed code ⇒ new tag."""
    files = [
        *sorted((ROOT / "ml").glob("*.py")),
        *sorted((ROOT / "feature_store").glob("*.py")),
        *(ROOT / f for f in CODE_FILES),
    ]
    hasher = hashlib.sha256()
    for path in files:
        hasher.update(path.read_bytes())
    return hasher.hexdigest()[:8]


def mlflow_uri() -> str:
    """MLflow server: MLFLOW_TRACKING_URI, else the loopback port Compose publishes."""
    return (
        os.environ.get("MLFLOW_TRACKING_URI")
        or f"http://localhost:{os.environ.get('MLFLOW_PORT', '5050')}"
    )


def resolve_model() -> tuple[str, str]:
    """(version, download URL of model.lgb) of the model to deploy.

    The URL goes through the MLflow server's artifact proxy (it runs with --artifacts-destination, docker-compose*.yml),
    so this machine needs no S3/MinIO credentials and no presigned URL to `minio:9000`, a name only Docker resolves.
    """
    from mlflow import MlflowClient  # imported here: only this step needs MLflow

    uri = mlflow_uri()
    client = MlflowClient(uri)
    pinned = os.environ.get("MODEL_VERSION")
    if pinned:
        print(
            f"WARNING: deploying v{pinned} via MODEL_VERSION, bypassing the production gate",
            file=sys.stderr,
        )
        version = client.get_model_version("return-risk", pinned)
    else:
        version = client.get_model_version_by_alias("return-risk", "production")
    experiment = client.get_run(version.run_id).info.experiment_id
    model_id = version.source.removeprefix("models:/")
    path = f"{experiment}/models/{model_id}/artifacts/model.lgb"
    return version.version, f"{uri}/api/2.0/mlflow-artifacts/artifacts/{path}"


def cluster_objects(storage: str, region: str) -> list[dict]:
    """Namespace + ServiceAccount (+ MinIO Secret on kind, read by Feast) the InferenceService needs.

    The ServiceAccount is owned here, not by return-risk.yaml: on EKS Pod Identity binds by SA name; no Secret there.
    """
    namespace = {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": NS}}
    sa = {
        "apiVersion": "v1",
        "kind": "ServiceAccount",
        "metadata": {"name": "return-risk", "namespace": NS},
    }
    if storage == "s3":
        return [namespace, sa]
    secret = {
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {"name": "platform-minio", "namespace": NS},
        "stringData": {
            "AWS_ACCESS_KEY_ID": env("MINIO_ROOT_USER"),
            "AWS_SECRET_ACCESS_KEY": env("MINIO_ROOT_PASSWORD"),
            "FEAST_S3_ENDPOINT_URL": "http://minio:9000",
            "AWS_ENDPOINT_URL_S3": "http://minio:9000",
        },
    }
    return [namespace, secret, sa]


def check_order(sku: str) -> dict:
    """One valid order line for the deploy check; an unknown SKU still gets an answer (an abstention)."""
    return {
        "seller_sku": sku,
        "channel": "amazon",
        "country": "US",
        "ordered_basis_qty": 1,
        "ordered_product_net_minor": 1000,
    }


def serves(kc: list[str], version: str, image: str, url: str) -> bool:
    """Every live predictor pod runs `image` and /predict answers with model `version`."""
    pods = json.loads(
        run(
            [
                *kc,
                "-n",
                NS,
                "get",
                "pods",
                "-l",
                "serving.kserve.io/inferenceservice=return-risk",
                "-o",
                "json",
            ],
            capture=True,
        )
    )["items"]
    images = {
        c["image"]
        for p in pods
        if not p["metadata"].get("deletionTimestamp")
        for c in p["spec"]["containers"]
        if c["name"] == "kserve-container"
    }
    if images != {image}:
        print(f"predictor images {sorted(images)}, want {image}", file=sys.stderr)
        return False
    body = json.dumps({"instances": [check_order(os.environ.get("CHECK_SKU") or "APP-00001")]})
    request = urllib.request.Request(url, body.encode(), {"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            got = json.load(response)["predictions"][0].get("model_version")
    except (OSError, ValueError, KeyError, IndexError) as exc:
        print(f"/predict: {exc}", file=sys.stderr)
        return False
    print(f"/predict answered by model v{got}, want v{version}", file=sys.stderr)
    return got == version


def verify(kc: list[str], version: str, image: str) -> None:
    """Retry `serves` for up to 2 minutes (old pods may still be terminating), through a port-forward."""
    forward = subprocess.Popen(
        [*kc, "-n", NS, "port-forward", "svc/return-risk-predictor", "18085:80"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        for _ in range(24):
            time.sleep(5)
            if serves(kc, version, image, "http://localhost:18085/v1/models/return-risk:predict"):
                return
        sys.exit(f"return-risk v{version} is not what the predictor serves")
    finally:
        forward.terminate()


def main() -> None:
    """Resolve the model in MLflow, bake it into the image, push, then apply the InferenceService."""
    os.chdir(ROOT)
    load_env(override=False)
    storage = os.environ.get("PLATFORM_STORAGE") or "minio"
    registry = os.environ.get("REGISTRY") or "localhost:5001"
    if storage == "s3":
        bucket, region = env("LAKEHOUSE_BUCKET"), env("AWS_REGION")
        if ".amazonaws.com/" not in registry:
            sys.exit("s3: REGISTRY must be ECR")
    elif storage == "minio":
        bucket, region = env("MINIO_BUCKET"), "us-east-1"
    else:
        sys.exit(f"Unsupported PLATFORM_STORAGE: {storage}")
    template = (ROOT / "infra/k8s/ml/return-risk.yaml").read_text()
    if "kind: ServiceAccount" in template:
        sys.exit("return-risk.yaml: drop the ServiceAccount (this script owns it)")

    version, model_url = resolve_model()
    # Tag = model version + commit + code hash (reusing a tag makes kubelet keep the old image).
    code_tag = os.environ.get("TAG") or run(["git", "rev-parse", "HEAD"], capture=True)
    if code_tag == "latest":
        sys.exit("Do not use TAG=latest")
    source_image = f"platform-return-risk:v{version}-{code_tag}-{code_digest()}"
    image = f"{registry}/{source_image}"
    # Base = the training image (LightGBM + Feast). Built here unless TRAIN_IMAGE names one: nothing else produces a
    # fixed tag on a fresh Jenkins host (training pushes platform-train:<sha> to the registry, not to this Docker).
    base = os.environ.get("TRAIN_IMAGE")
    if not base:
        base = f"platform-train:{code_tag}"
        run(
            ["docker", "build", "-q", "-f", "infra/docker/Dockerfile.train", "-t", base, "."],
            capture=True,
        )
    with tempfile.TemporaryDirectory() as model_dir:
        urllib.request.urlretrieve(model_url, f"{model_dir}/model.lgb")
        run(
            [
                "docker",
                "build",
                "-q",
                "-f",
                "infra/docker/Dockerfile.serve",
                "--build-context",
                f"model={model_dir}",
                "--build-arg",
                f"MODEL_VERSION={version}",
                "--build-arg",
                f"BASE_IMAGE={base}",
                "-t",
                source_image,
                ".",
            ],
            capture=True,
        )
    run(["docker", "tag", source_image, image])
    run(["docker", "push", image])

    kc = kubectl()
    apply(kc, {"apiVersion": "v1", "kind": "List", "items": cluster_objects(storage, region)})
    manifest = template
    for key, value in {
        "IMAGE": image,
        "VERSION": str(version),
        "FEAST_ROOT": f"s3://{bucket}/feature-store",
        "AWS_REGION": region,
    }.items():
        manifest = manifest.replace(f"@@{key}@@", value)
    if "@@" in manifest:
        sys.exit("return-risk.yaml has a placeholder this script does not fill")
    apply(kc, manifest)
    run(
        [
            *kc,
            "-n",
            NS,
            "wait",
            "--for=condition=Ready",
            "inferenceservice/return-risk",
            "--timeout=300s",
        ]
    )
    verify(kc, str(version), image)
    print(f"deployed return-risk v{version} ({image})")


if __name__ == "__main__":
    main()
