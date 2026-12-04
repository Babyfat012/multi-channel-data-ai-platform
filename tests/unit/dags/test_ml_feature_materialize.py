"""ml_feature_materialize: the publisher call and the Feast plan/apply helper."""

from __future__ import annotations

import ast
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import pytest

ROOT = Path(__file__).resolve().parents[3]
DAG = (ROOT / "dags/ml_feature_materialize.py").read_text()


def test_run_feast_signature_takes_context_only_as_kwargs():
    """`def run_feast(*args, params=None)` ⇒ Airflow 2.10 raises 'params ... reserved' with 4 op_args."""
    assert "def run_feast(*args, **context):" in DAG


def _run_feast_with_fake_runtime():
    """Run the whole DAG function with fake process/credentials, without installing Airflow or Feast."""
    fn = next(
        n for n in ast.parse(DAG).body if isinstance(n, ast.FunctionDef) and n.name == "run_feast"
    )
    run = Mock(return_value=SimpleNamespace(stdout="", stderr="", check_returncode=Mock()))
    directory = MagicMock()
    directory.return_value.__enter__.return_value = "/tmp/guard-test"
    variables = {"platform_feast_root": "s3://test/features", "platform_feast_redis": "redis:6379"}
    scope = {
        "os": SimpleNamespace(environ={"PLATFORM_STORAGE": "s3"}),
        "Variable": SimpleNamespace(get=variables.__getitem__),
        "subprocess": SimpleNamespace(run=run),
        "tempfile": SimpleNamespace(TemporaryDirectory=directory),
        "shutil": SimpleNamespace(copytree=Mock(return_value="/tmp/guard-test/repo")),
        "REPO": "/opt/feature_store",
        "FEAST": "feast",
        "FEAST_PYTHON": "feast-python",
        "ENSURE_24H": "ensure_24h",
        "log": Mock(),
    }
    exec(compile(ast.Module(body=[fn], type_ignores=[]), "run_feast", "exec"), scope)
    return scope["run_feast"], run


def test_feast_apply_excludes_publisher_scripts():
    """Feast apply imports only feature definitions, not the publisher scripts."""
    ignored = (ROOT / "feature_store/.feastignore").read_text().splitlines()
    assert {"publish_batch.py", "publication.py"} <= set(ignored)


def test_publication_operator_invokes_isolated_publisher():
    """The DAG calls the publisher once with the right root."""
    run_feast, run = _run_feast_with_fake_runtime()
    run_feast("publish-batch", "--end", "E", params={})
    command = ["feast-python", "-m", "publish_batch", "--end", "E"]
    run.assert_called_once()
    assert run.call_args.args[0] == command
    assert (
        run.call_args.kwargs["env"]["FEAST_PUBLICATION_ROOT"] == "s3://test/features/publications"
    )
    assert run.call_args.kwargs["check"] is True


def test_feature_registration_lives_in_jenkins_feature_repo():
    """Definitions change with code, not with data: `feast apply` lives in the Jenkins feature-repo job."""
    assert "feast_apply" not in DAG
    jenkinsfile = (ROOT / "infra/jenkins/feature-repo.Jenkinsfile").read_text()
    # The job copies its own definitions into the container and points run_feast's REPO at the copy.
    assert "m.REPO = '\\$repo'; m.run_feast(${args})" in jenkinsfile
    assert "FEAST_SH('feature_store', \"'plan'\")" in jenkinsfile
    assert "FEAST_SH('feature_store', \"'apply'\")" in jenkinsfile
    assert "'feature-repo'" in (ROOT / "infra/jenkins/jenkins.yaml").read_text()


@pytest.mark.parametrize("command", ["plan", "apply"])
def test_plan_and_apply_create_the_24h_offline_file_first(command):
    """The 24h stream view needs its Parquet path to exist before Feast reads the definitions."""
    run_feast, run = _run_feast_with_fake_runtime()
    run_feast(command)
    assert run.call_args_list[0].args[0] == ["feast-python", "-c", "ensure_24h"]
    assert run.call_args_list[1].args[0] == ["feast", command]
