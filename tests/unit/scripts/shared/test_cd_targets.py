"""D4: changed files → deploy jobs that a green ci starts."""

import subprocess
import sys
from pathlib import Path

import pytest

from scripts.shared.cd_targets import TARGETS, jobs_for

ROOT = Path(__file__).resolve().parents[4]
DEPLOY_JOBS = {
    p.stem
    for p in (ROOT / "infra/jenkins").glob("*.Jenkinsfile")
    if p.stem not in ("ci", "return-risk", "release-watch")  # MLflow/Langfuse, not git
}


@pytest.mark.parametrize(
    ("paths", "jobs"),
    [
        (["serving/app.py"], ["feature-api-agents"]),
        (
            ["feature_store/features.py"],
            ["feature-api-agents", "feature-repo", "rag-pipeline", "stream-features"],
        ),
        # Everything Airflow mounts reaches it only through rag-pipeline's code release (P3-02).
        (["dags/dp_silver.py", "spark_jobs/x.py", "contracts/x.yaml"], ["rag-pipeline"]),
        (["dags/ml_feature_materialize.py"], ["feature-repo", "rag-pipeline"]),
        (["infra/k8s/agents/coordinator-keda.yaml"], ["coordinator"]),
        (["rag/chunking.py"], ["feature-api-agents", "rag-pipeline"]),
        (["rag/corpus/returns.md", "rag/tests/test_chunking.py"], ["rag-pipeline"]),
        (["infra/k8s/agents/coordinator.yaml"], ["coordinator"]),
        (
            ["infra/k8s/agents/llm.yaml", "scripts/llm/eval_agent_ci.py"],
            ["coordinator", "feature-api-agents", "llm-serving"],
        ),
        (["infra/jenkins/stream-features.Jenkinsfile"], ["stream-features"]),
        # Nothing to deploy: docs, tests, shared code, ml/ (training), return-risk (MLflow starts it), ci itself.
        (["docs/x.md", "tests/unit/test_x.py", "scripts/common.py", "ml/train_lib.py"], []),
        (
            ["infra/jenkins/return-risk.Jenkinsfile", "infra/jenkins/ci.Jenkinsfile", "README.md"],
            [],
        ),
        # A prefix entry matches only under the directory, not a sibling with the same start.
        (["serving_old.py", "rag_notes.md", "feature_store.yaml"], []),
    ],
)
def test_jobs_for(paths, jobs):
    assert jobs_for(paths) == jobs


def test_table_names_real_files_and_reaches_every_deploy_job():
    """A typo or a moved file would silently stop deploys: every entry exists, every deploy job is reachable."""
    for entry in TARGETS:
        assert (ROOT / entry).is_dir() if entry.endswith("/") else (ROOT / entry).is_file(), entry
    assert {job for jobs in TARGETS.values() for job in jobs} == DEPLOY_JOBS
    for job in DEPLOY_JOBS:
        assert job in TARGETS[f"infra/jenkins/{job}.Jenkinsfile"]


def git(repo, *args):
    return subprocess.run(
        ["git", "-C", repo, *args], check=True, capture_output=True, text=True
    ).stdout.strip()


def test_cli_diffs_last_green_to_head_and_skips_unknown_base(tmp_path):
    """Both sides of a rename count; no base (first build) or a base git lacks ⇒ nothing, ci stays green."""
    repo = str(tmp_path)
    git(repo, "init", "-q")
    git(
        repo,
        "-c",
        "user.name=t",
        "-c",
        "user.email=t@t",
        "commit",
        "-q",
        "--allow-empty",
        "-m",
        "a",
    )
    (tmp_path / "serving").mkdir()
    (tmp_path / "serving/app.py").write_text("x = 1\n")
    git(repo, "add", ".")
    git(repo, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", "b")
    base = git(repo, "rev-parse", "HEAD")
    (tmp_path / "rag").mkdir()
    git(repo, "mv", "serving/app.py", "rag/chunking.py")
    git(repo, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", "c")

    def cli(*args):
        env = {"PYTHONPATH": str(ROOT), "PATH": "/usr/bin:/bin"}
        return subprocess.run(
            [sys.executable, "-m", "scripts.shared.cd_targets", *args],
            cwd=repo,
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )

    assert cli(base, "HEAD").stdout.split() == ["feature-api-agents", "rag-pipeline"]
    for missing in ("", "0" * 40):
        result = cli(missing, "HEAD")
        assert result.stdout.strip() == "" and "no deploy started" in result.stderr
