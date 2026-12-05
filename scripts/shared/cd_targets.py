"""Which deploy jobs a green `ci` build starts (diagram D4): files changed since the last green commit → jobs.

    python3 -m scripts.shared.cd_targets <last green commit> <HEAD>   # prints one job name per line

An entry ending in `/` matches everything under it; any other entry matches that one file. Files no entry
names start nothing: docs/, tests/, and shared code such as scripts/common.py (every job imports it; starting all
six deploys on one executor for each such change is too slow). return-risk is absent: MLflow starts it (D10), so
ml/serve.py, Dockerfile.serve and infra/k8s/ml/return-risk.yaml only reach EKS with the next approved model.
Also absent: Dockerfile.flink (Data Platform Flink on EC2, started by Ansible) and Dockerfile.feast (one-off tools image).
No last green commit (first build) or one git no longer has (force push) ⇒ nothing starts; deploy by hand.
"""

import subprocess
import sys

TARGETS: dict[str, tuple[str, ...]] = {
    # Feast definitions: the registry (feature-repo), the Flink ML image, the Serving API image.
    # Airflow also mounts feature_store/ (nightly ml_feature_materialize), so rag-pipeline releases it.
    "feature_store/": ("feature-repo", "stream-features", "feature-api-agents", "rag-pipeline"),
    "dags/ml_feature_materialize.py": (
        "feature-repo",
    ),  # feature-repo runs feast plan/apply through its run_feast()
    "infra/jenkins/feature-repo.Jenkinsfile": ("feature-repo",),
    "flink_jobs/ml/": ("stream-features",),
    "infra/docker/Dockerfile.flink-ml": ("stream-features",),
    "scripts/ml/run_stream_feature_jobs.py": ("stream-features",),
    "infra/jenkins/stream-features.Jenkinsfile": ("stream-features",),
    # rag-pipeline deploys Airflow from a copy of the commit (P3-02): every directory Airflow mounts goes through it.
    # The Serving API image also copies some rag/ modules (Dockerfile.serving).
    "rag/": ("rag-pipeline",),
    "dags/": ("rag-pipeline",),
    "spark_jobs/": ("rag-pipeline",),
    "contracts/": ("rag-pipeline",),
    "data_generator/": ("rag-pipeline",),
    "rag/__init__.py": ("rag-pipeline", "feature-api-agents"),
    "rag/chunking.py": ("rag-pipeline", "feature-api-agents"),
    "rag/pipeline.py": ("rag-pipeline", "feature-api-agents"),
    "rag/feature_store/": ("rag-pipeline", "feature-api-agents"),
    "infra/docker/Dockerfile.airflow": ("rag-pipeline",),
    "infra/jenkins/rag-pipeline.Jenkinsfile": ("rag-pipeline",),
    "serving/": ("feature-api-agents",),
    "infra/helm/serving-api/": ("feature-api-agents",),
    "infra/docker/Dockerfile.serving": ("feature-api-agents",),
    "infra/k8s/agents/data-agent.yaml": ("feature-api-agents",),
    "infra/k8s/agents/model-agent.yaml": ("feature-api-agents",),
    "infra/k8s/agents/data-agent-keda.yaml": ("feature-api-agents",),
    "infra/k8s/agents/model-agent-keda.yaml": ("feature-api-agents",),
    "infra/k8s/agents/registry/feature-tools.yaml": ("feature-api-agents",),
    "infra/k8s/agents/registry/data-agent.yaml": ("feature-api-agents",),
    "infra/k8s/agents/registry/model-agent.yaml": ("feature-api-agents",),
    "scripts/ml/deploy_serving_api.py": ("feature-api-agents",),
    "scripts/llm/check_gateway_allowlist.py": ("feature-api-agents",),
    "infra/jenkins/feature-api-agents.Jenkinsfile": ("feature-api-agents",),
    # Used by both agent jobs.
    "scripts/llm/eval_agent_ci.py": ("feature-api-agents", "coordinator"),
    "scripts/llm/publish_agentregistry.py": ("feature-api-agents", "coordinator"),
    "scripts/llm/sync_agent_prompts.py": ("feature-api-agents", "coordinator"),
    "infra/k8s/agents/coordinator.yaml": ("coordinator",),
    "infra/k8s/agents/coordinator-keda.yaml": ("coordinator",),
    "infra/k8s/agents/registry/coordinator.yaml": ("coordinator",),
    "infra/jenkins/coordinator.Jenkinsfile": ("coordinator",),
    "infra/k8s/agents/llm.yaml": ("llm-serving",),
    "infra/k8s/agents/ab-llm-small.yaml": ("llm-serving",),
    "infra/k8s/agents/agentgateway.yaml": ("llm-serving",),
    "scripts/llm/ab_gate.py": ("llm-serving",),
    "scripts/llm/smoke_llm_serving.py": ("llm-serving",),
    "infra/jenkins/llm-serving.Jenkinsfile": ("llm-serving",),
}


def jobs_for(paths: list[str]) -> list[str]:
    """Deploy jobs to start for these changed paths, sorted and without duplicates."""
    return sorted(
        {
            job
            for path in paths
            for entry, jobs in TARGETS.items()
            if path == entry or (entry.endswith("/") and path.startswith(entry))
            for job in jobs
        }
    )


def changed_paths(base: str, head: str) -> list[str] | None:
    """Files changed between two commits (both sides of a rename); None when base is unknown to git."""
    if not base or subprocess.run(["git", "cat-file", "-e", f"{base}^{{commit}}"]).returncode:
        return None
    out = subprocess.run(
        ["git", "diff", "--name-only", "--no-renames", base, head],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return out.split()


def main() -> None:
    """Print the jobs to start; a missing base only warns, so ci stays green."""
    base, head = sys.argv[1], sys.argv[2]
    paths = changed_paths(base, head)
    if paths is None:
        print(f"No last green commit ({base or 'first build'}): no deploy started", file=sys.stderr)
        return
    print("\n".join(jobs_for(paths)))


if __name__ == "__main__":
    main()
