"""Deploy the observability stack (ns observability): Prometheus (metrics), Loki + Fluent Bit (logs), Jaeger (traces),
Grafana (views all three, with the PLATFORM dashboard), and KEDA (ns keda), which scales the agents, serving-api and
return-risk on Prometheus metrics. Safe to rerun.

    python3 -m scripts.shared.deploy_observability          (KCTX, default kind-platform)

EKS also needs PLATFORM_PRIVATE_IP (EC2 private IP): terraform -chdir=infra/aws/terraform output -raw data_private_ip
"""

import os
import secrets

from scripts.common import ROOT, apply, env, kubectl, run, succeeds

VALUES = "infra/k8s/observability"
REPOS = {
    "prometheus-community": "https://prometheus-community.github.io/helm-charts",
    "grafana": "https://grafana.github.io/helm-charts",
    "fluent": "https://fluent.github.io/helm-charts",
    "jaegertracing": "https://jaegertracing.github.io/helm-charts",
    "kedacore": "https://kedacore.github.io/charts",
}


def values(kctx: str, chart: str) -> tuple[list[str], str | None]:
    """Helm `-f` args and the stdin for them. EKS adds `<chart>-values-aws.yaml` (EC2 scrape + alert rules, EC2
    Postgres datasource) on stdin, with the EC2 IP filled in; kind has no EC2."""
    args = ["-f", f"{VALUES}/{chart}-values.yaml"]
    if kctx.startswith("kind-"):
        return args, None
    aws = (ROOT / VALUES / f"{chart}-values-aws.yaml").read_text()
    return [*args, "-f", "-"], aws.replace("__PLATFORM_PRIVATE_IP__", env("PLATFORM_PRIVATE_IP"))


def main() -> None:
    """Install or upgrade every chart, pinned to a version."""
    os.chdir(ROOT)
    kctx = os.environ.get("KCTX", "kind-platform")
    kc = kubectl(kctx)
    ns = [*kc, "-n", "observability"]
    # Before anything changes: on EKS this stops when PLATFORM_PRIVATE_IP is missing.
    prom_args, prom_values = values(kctx, "prometheus")
    graf_args, graf_values = values(kctx, "grafana")
    for name, url in REPOS.items():
        run(["helm", "repo", "add", name, url], capture=True)
    run(["helm", "repo", "update"], capture=True)
    apply(kc, {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "observability"}})
    # Grafana admin password: generated once (read it: kubectl -n observability get secret grafana-admin).
    if not succeeds([*ns, "get", "secret", "grafana-admin"]):
        apply(
            kc,
            {
                "apiVersion": "v1",
                "kind": "Secret",
                "metadata": {"name": "grafana-admin", "namespace": "observability"},
                "stringData": {"admin-user": "admin", "admin-password": secrets.token_hex(12)},
            },
        )
    # Read-only Postgres password for the Live orders dashboard (EKS only); same value the EC2 role was created with.
    if not kctx.startswith("kind-") and os.environ.get("GRAFANA_RO_PASSWORD"):
        apply(
            kc,
            {
                "apiVersion": "v1",
                "kind": "Secret",
                "metadata": {"name": "grafana-postgres-ro", "namespace": "observability"},
                "stringData": {"password": os.environ["GRAFANA_RO_PASSWORD"]},
            },
        )
    dashboards = run(
        [
            *ns,
            "create",
            "configmap",
            "grafana-dashboards-platform",
            f"--from-file={VALUES}/dashboards",
            "--dry-run=client",
            "-o",
            "yaml",
        ],
        capture=True,
    )
    apply(ns, dashboards)

    helm = ["helm", "--kube-context", kctx, "-n", "observability", "upgrade", "--install"]
    run(
        [
            *helm,
            "prometheus",
            "prometheus-community/prometheus",
            "--version",
            "29.36.2",
            *prom_args,
            "--wait",
        ],
        stdin=prom_values,
    )
    run(
        [
            *helm,
            "loki",
            "grafana/loki",
            "--version",
            "7.3.0",
            "-f",
            f"{VALUES}/loki-values.yaml",
            "--wait",
            "--timeout",
            "10m",
        ]
    )
    run(
        [
            *helm,
            "fluent-bit",
            "fluent/fluent-bit",
            "--version",
            "0.58.3",
            "-f",
            f"{VALUES}/fluent-bit-values.yaml",
            "--wait",
        ]
    )
    run(
        [
            *helm,
            "jaeger",
            "jaegertracing/jaeger",
            "--version",
            "4.16.1",
            "-f",
            f"{VALUES}/jaeger-values.yaml",
            "--wait",
        ]
    )
    run(
        [
            *helm,
            "grafana",
            "grafana/grafana",
            "--version",
            "10.5.15",
            *graf_args,
            "--wait",
        ],
        stdin=graf_values,
    )
    # KEDA: the ScaledObjects in *-keda.yaml, the serving-api chart and return-risk.yaml need its CRDs.
    run(
        [
            "helm",
            "--kube-context",
            kctx,
            "-n",
            "keda",
            "upgrade",
            "--install",
            "keda",
            "kedacore/keda",
            "--version",
            "2.20.2",
            "--create-namespace",
            "--wait",
        ]
    )
    run([*ns, "get", "pods"])


if __name__ == "__main__":
    main()
