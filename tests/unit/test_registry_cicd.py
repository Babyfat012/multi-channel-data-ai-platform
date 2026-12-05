"""Check the image release contract and CI gates, fully offline."""

import ast
import importlib
import json
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]


def read(path):
    """Read a config file from the repo."""
    return (ROOT / path).read_text()


def run_module(module, *args, env=None, **kwargs):
    """Run `python -m scripts.<module>` from the repo root, like Jenkins and the docs do."""
    return subprocess.run(
        [sys.executable, "-m", f"scripts.{module}", *args], cwd=ROOT, env=env, **kwargs
    )


def test_no_direct_kind_image_loading():
    """Scripts/CI must release images, not load them directly into nodes."""
    for folder in ("scripts", "infra/jenkins"):
        for path in (ROOT / folder).rglob("*"):
            if path.suffix not in (".sh", ".py", ".Jenkinsfile"):
                continue
            for line in path.read_text().splitlines():
                if not line.lstrip().startswith(("#", "//")):
                    assert not re.search(r"\bkind[\"',\s]+load\b", line), path


def test_build_pipelines_publish_before_deploy():
    """Every build pipeline must Push before the first deploy."""
    for path in (ROOT / "infra/jenkins").glob("*.Jenkinsfile"):
        text = path.read_text()
        stages = re.findall(r"stage\('([^']+)'\)", text)
        if "Build" in stages:
            deploy = next(i for i, name in enumerate(stages) if name.startswith("Deploy"))
            assert stages.index("Build") < stages.index("Push") < deploy, path
            assert "python3 -m scripts.shared.push_images" in text
    for name, deploy in (("feature-api-agents", "Deploy Agent"), ("coordinator", "Deploy")):
        text = read(f"infra/jenkins/{name}.Jenkinsfile")
        stages = re.findall(r"stage\('([^']+)'\)", text)
        assert stages.index("Eval agent") > stages.index(deploy)
        assert "python3 -m scripts.llm.eval_agent_ci" in text
        assert "archiveArtifacts" in text and "out/agent-eval*.json*" in text


def test_registry_and_pull_configuration():
    """The registry binds loopback only, has a volume, and nodes pull via the canonical address."""
    compose = yaml.safe_load(read("docker-compose.yml"))
    registry = compose["services"]["registry"]
    assert registry["image"] == "registry:2.8.3"
    assert registry["ports"] == ["127.0.0.1:5001:5000"]
    assert "registry-data:/var/lib/registry" in registry["volumes"]
    assert compose["networks"]["kind"]["external"] is True
    values = yaml.safe_load(read("infra/helm/serving-api/values.yaml"))
    assert values["image"]["repository"] == "localhost:5001/platform-serving-api"
    assert values["image"]["pullPolicy"] == "IfNotPresent"
    assert "localhost:5001" in read("ml/training_pipeline.py")
    assert 'set_image_pull_policy(task, "IfNotPresent")' in read("ml/training_pipeline.py")
    assert "imagePullPolicy: IfNotPresent" in read("infra/k8s/ml/return-risk.yaml")
    setup = read("scripts/shared/setup_kind_registry.py")
    assert "/etc/containerd/certs.d/localhost:5001/hosts.toml" in setup
    assert 'server = "http://registry:5000"' in setup
    assert "namespace: kube-public" in setup
    assert "kind create" not in setup and "kind delete" not in setup


@pytest.mark.parametrize(
    "script",
    # The bash scripts that remain (eval'd helpers, one-liners, historical evidence).
    sorted(str(path.relative_to(ROOT)) for path in (ROOT / "scripts").rglob("*.sh")),
)
def test_shell_syntax(script):
    """Parse bash without running infrastructure or network."""
    subprocess.run(["bash", "-n", str(ROOT / script)], check=True)


@pytest.mark.parametrize(
    "module",
    sorted(
        # Scripts converted from bash all build on scripts/common.py; older scripts import heavy deps
        # (airflow, psycopg, …) and are covered by their own tests.
        f"scripts.{path.parent.name}.{path.stem}"
        for path in (ROOT / "scripts").glob("*/*.py")
        if "from scripts.common import" in path.read_text()
    ),
)
def test_script_modules_import(module):
    """Importing a script must not run it: all work happens in main()."""
    assert callable(importlib.import_module(module).main)


def test_letsencrypt_disabled_without_domain():
    """The default branch still runs with no infrastructure tools in PATH."""
    env = {**os.environ, "DUCKDNS_DOMAIN": "", "PATH": "/nonexistent"}
    result = run_module("shared.setup_letsencrypt", env=env, text=True, capture_output=True)
    assert result.returncode == 0
    assert "Keeping the internal CA." in result.stdout
    assert not result.stderr


def test_push_retags_to_immutable_release(tmp_path):
    """Fake Docker records commands: inspect → tag release SHA → push to the same address."""
    docker = tmp_path / "docker"
    docker.write_text('#!/bin/bash\nprintf "%s\\n" "$*" >> "$DOCKER_LOG"\n')
    docker.chmod(0o755)
    log = tmp_path / "docker.log"
    env = {
        **os.environ,
        "PATH": f"{tmp_path}:{os.environ['PATH']}",
        "DOCKER_LOG": str(log),
        "TAG": "abc123",
        "REGISTRY": "localhost:5001",
    }
    run_module(
        "shared.push_images",
        "platform-feast:0.66.0",
        env=env,
        check=True,
    )
    assert log.read_text().splitlines() == [
        "image inspect platform-feast:0.66.0",
        "tag platform-feast:0.66.0 localhost:5001/platform-feast:abc123",
        "push localhost:5001/platform-feast:abc123",
    ]
    log.unlink()
    env["TAG"] = "latest"
    result = run_module(
        "shared.push_images",
        "platform-feast:0.66.0",
        env=env,
        capture_output=True,
    )
    assert result.returncode != 0
    assert not log.exists()


def test_compose_release_matches_published_tag():
    """Services sharing an image get the same pushed address, taskmanager included."""
    result = run_module(
        "shared.compose_release_images",
        "flink-jobmanager=platform-flink",
        "flink-taskmanager=platform-flink",
        env={**os.environ, "REGISTRY": "localhost:5001", "TAG": "abc123"},
        text=True,
        capture_output=True,
        check=True,
    )
    services = yaml.safe_load(result.stdout)["services"]
    assert {v["image"] for v in services.values()} == {"localhost:5001/platform-flink:abc123"}


def test_eval_gate_propagates_failure_and_archives_summary_contract():
    """pipefail keeps the harness exit 1 through tee; the CI threshold is stated explicitly."""
    from scripts.llm import eval_agent_ci

    text = read("scripts/llm/eval_agent_ci.py")
    flat = " ".join(text.split())
    assert eval_agent_ci.MIN_ACCURACY == "0.95" and '"--min-accuracy", MIN_ACCURACY' in flat
    # tee() exits non-zero when ml.agent_eval fails; the summary keeps stdout only (valid JSON).
    assert 'out/agent-eval-{tag}-summary.json"' in text and "merge_stderr=False" in text
    assert "flushall" not in text


def test_registry_setup_repeated_on_existing_nodes(tmp_path):
    """Two setup passes write the same hosts/ConfigMap on both nodes without recreating the cluster."""
    import json
    import sys

    fake = tmp_path / "fake.py"
    fake.write_text(
        f"#!{sys.executable}\n"
        "import json, os, pathlib, sys\n"
        "tool = pathlib.Path(sys.argv[0]).name\n"
        "args = sys.argv[1:]\n"
        'body = ""\n'
        'if tool == "kind":\n'
        '    assert args == ["get", "nodes", "--name", "platform"]\n'
        '    print("platform-control-plane\\nplatform-worker")\n'
        'elif "containerd" in args:\n'
        '    print("config_path = \\"/etc/containerd/certs.d\\"")\n'
        'elif tool == "kubectl" or "cp" in args:\n'
        "    body = sys.stdin.read()\n"
        'with open(os.environ["CALL_LOG"], "a") as f:\n'
        '    f.write(json.dumps([tool, args, body]) + "\\n")\n'
    )
    fake.chmod(0o755)
    for tool in ("docker", "kind", "kubectl"):
        (tmp_path / tool).symlink_to(fake)
    log = tmp_path / "calls.jsonl"
    env = {
        **os.environ,
        "PATH": f"{tmp_path}:{os.environ['PATH']}",
        "CALL_LOG": str(log),
        "KIND_CLUSTER": "platform",
    }
    for _ in range(2):
        run_module(
            "shared.setup_kind_registry",
            env=env,
            check=True,
            capture_output=True,
        )
    calls = [json.loads(line) for line in log.read_text().splitlines()]
    hosts = [call for call in calls if call[0] == "docker" and "cp" in call[1]]
    assert len(hosts) == 4
    assert len({call[2] for call in hosts}) == 1
    assert {call[1][2] for call in hosts} == {"platform-control-plane", "platform-worker"}
    assert 'server = "http://registry:5000"' in hosts[0][2]
    configs = [yaml.safe_load(call[2]) for call in calls if call[0] == "kubectl"]
    assert configs[0] == configs[1]
    assert configs[0]["metadata"] == {"name": "local-registry-hosting", "namespace": "kube-public"}


def test_push_logs_into_ecr_only_for_ecr_registries(tmp_path):
    """ECR registry ⇒ aws ecr get-login-password for the right region, then docker login; local registry ⇒ no aws calls."""
    for tool in ("docker", "aws"):
        fake = tmp_path / tool
        fake.write_text(
            f'#!/bin/bash\nprintf "{tool} %s\\n" "$*" >> "$TOOL_LOG"\ncat >/dev/null || true\n'
        )
        fake.chmod(0o755)
    log = tmp_path / "tools.log"
    env = {
        **os.environ,
        "PATH": f"{tmp_path}:{os.environ['PATH']}",
        "TOOL_LOG": str(log),
        "TAG": "abc123",
        "REGISTRY": "123456789012.dkr.ecr.ap-southeast-2.amazonaws.com/platform",
    }
    run_module(
        "shared.push_images",
        "platform-feast:0.66.0",
        env=env,
        check=True,
        stdin=subprocess.DEVNULL,
    )
    calls = log.read_text().splitlines()
    assert calls[:2] == [
        "aws ecr get-login-password --region ap-southeast-2",
        "docker login --username AWS --password-stdin 123456789012.dkr.ecr.ap-southeast-2.amazonaws.com",
    ]
    assert (
        calls[-1]
        == "docker push 123456789012.dkr.ecr.ap-southeast-2.amazonaws.com/platform/platform-feast:abc123"
    )
    log.unlink()
    env["REGISTRY"] = "localhost:5001"
    run_module(
        "shared.push_images",
        "platform-feast:0.66.0",
        env=env,
        check=True,
        stdin=subprocess.DEVNULL,
    )
    assert not any(line.startswith("aws ") for line in log.read_text().splitlines())


def test_jenkins_on_ec2_is_loopback_with_eks_kubeconfig_and_github_source():
    """Jenkins AWS: loopback only, jobs clone the public GitHub main (no hand-copied bundle, no credential),
    EKS kubeconfig on s3, kubectl matches EKS 1.37, aws CLI present."""
    import yaml as _yaml

    from tests.unit.infra.aws.test_aws_provision import ComposeLoader

    jenkins = _yaml.load((ROOT / "docker-compose.aws.yml").read_text(), Loader=ComposeLoader)[
        "services"
    ]["jenkins"]
    assert "--httpListenAddress=127.0.0.1" in jenkins["environment"]["JENKINS_OPTS"]
    assert (
        jenkins["environment"]["CI_GIT_REMOTE"]
        == "https://github.com/Babyfat012/multi-channel-data-ai-platform.git"
    )
    assert "platform.bundle" not in (ROOT / "docs/shared/aws_deploy.md").read_text()
    assert (
        "url('${CI_GIT_REMOTE:-file:///repo}')" in (ROOT / "infra/jenkins/jenkins.yaml").read_text()
    )
    casc = (ROOT / "infra/jenkins/jenkins.yaml").read_text()
    assert "scriptPath('infra/jenkins/' + name + '.Jenkinsfile')" in casc and "${name}" not in casc
    assert (
        "-Dhudson.plugins.git.GitSCM.ALLOW_LOCAL_CHECKOUT=true"
        in (ROOT / "infra/docker/Dockerfile.jenkins").read_text()
    )
    import inspect

    from scripts.shared import setup_jenkins

    eks = inspect.getsource(setup_jenkins.kubeconfig_eks)
    assert '"update-kubeconfig"' in eks and '"kind"' not in eks
    dockerfile = (ROOT / "infra/docker/Dockerfile.jenkins").read_text()
    assert "/release/v1.37.2/" in dockerfile and "awscli-exe-linux-x86_64-2.31.0.zip" in dockerfile


def _compose_args(tmp_path, env):
    """Run ci_compose.sh with fake docker and return the arguments it passes to docker."""
    fake = tmp_path / "docker"
    fake.write_text('#!/bin/bash\nprintf "%s\\n" "$*" > "$DOCKER_LOG"\n')
    fake.chmod(0o755)
    log = tmp_path / "docker.log"
    subprocess.run(
        ["bash", str(ROOT / "scripts/shared/ci_compose.sh"), "ps"],
        cwd=tmp_path,
        check=True,
        env={
            **os.environ,
            "PATH": f"{tmp_path}:{os.environ['PATH']}",
            "DOCKER_LOG": str(log),
            **env,
        },
    )
    return log.read_text().split()


def test_ci_compose_adds_aws_overlays_only_on_s3(tmp_path):
    """Jenkins on EC2 must carry the AWS overlay (otherwise it recreates Airflow/Flink with the local config)."""
    assert _compose_args(tmp_path, {}) == ["compose", "-f", "docker-compose.yml", "ps"]
    assert _compose_args(tmp_path, {"DATA_STORAGE": "s3"}) == [
        "compose",
        "-f",
        "docker-compose.yml",
        "-f",
        "docker-compose.aws.yml",
        "ps",
    ]
    (tmp_path / "out").mkdir()
    (tmp_path / "out/ci-compose-images.yaml").write_text("services: {}\n")
    assert _compose_args(tmp_path, {"DATA_STORAGE": "s3", "CI_STREAM": "1"}) == [
        "compose",
        "-f",
        "docker-compose.yml",
        "-f",
        "docker-compose.aws.yml",
        "-f",
        "docker-compose.aws-stream.yml",
        "-f",
        "out/ci-compose-images.yaml",
        "ps",
    ]


def test_compose_pipelines_use_machine_env_and_pipeline_a_flink_on_aws():
    """s3 branch: EC2's real .env, no MinIO keys, no setup_airflow, 2 PyFlink jobs; no more bare compose."""
    rag = (ROOT / "infra/jenkins/rag-pipeline.Jenkinsfile").read_text()
    stream = (ROOT / "infra/jenkins/stream-features.Jenkinsfile").read_text()
    for text in (rag, stream):
        assert (
            "choice(name: 'DATA_STORAGE', choices: AWS ? ['s3', 'minio'] : ['minio', 's3']" in text
        )
        assert "install -m 600 /repo/.env .env" in text
        assert "-f docker-compose.yml -f out/ci-compose-images.yaml" not in text
    # .env always removed, but after the rollback (rag-pipeline writes it inside its release dir).
    assert "cleanup { sh 'rm -f .env' }" in stream
    assert "cleanup { sh 'rm -f \"$RELEASES\"/*/.env' }" in rag
    assert 'if [ "$DATA_STORAGE" != s3 ]; then python3 -m scripts.data.setup_airflow' in rag
    # Local and AWS: the same two PyFlink jobs on the Flink ML cluster, verify exactly 2 jobs RUNNING.
    assert 'COMPOSE="$COMPOSE" python3 -m scripts.ml.run_stream_feature_jobs' in stream
    assert 'want="ml-sku-return-24h-online ml-sku-return-24h-offline"' in stream
    # Only a non-s3 run fetches MinIO keys from Vault; AWS goes through the IAM role.
    assert (
        'if [ "$DATA_STORAGE" != s3 ]; then set +x; eval "$(scripts/shared/vault_env.sh minio)"'
        in stream
    )
    assert "sku_return_feature_a" not in stream and "feast-pusher" not in stream


def test_agent_pipelines_pass_eval_skus_for_pipeline_a():
    """AWS SKUs (APP-…) differ from local ⇒ both agent pipelines get EVAL_SKUS; the script uses the local set when empty."""
    for name in ("feature-api-agents", "coordinator"):
        text = (ROOT / f"infra/jenkins/{name}.Jenkinsfile").read_text()
        assert "string(name: 'EVAL_SKUS'" in text and 'EVAL_SKUS = "${params.EVAL_SKUS}"' in text
    from scripts.llm.eval_agent_ci import DEFAULT_SKUS

    assert DEFAULT_SKUS.startswith("APP-00001,") and DEFAULT_SKUS.endswith(",APP-00012")


def test_only_the_approval_pipeline_sets_production():
    """Training only nominates a challenger; production moves after a human input, before the deploy,
    and the wait holds no executor (jenkins.yaml has one)."""
    pipeline = read("ml/training_pipeline.py")
    assert '"challenger", version' in pipeline and '"production", version' not in pipeline
    text = read("infra/jenkins/return-risk.Jenkinsfile")
    stages = re.findall(r"stage\('([^']+)'\)", text)
    assert stages == ["Show challenger", "Approve", "Promote", "Deploy model"]
    approve = text.split("stage('Approve')")[1].split("stage('Promote')")[0]
    assert "input(" in approve and "agent any" not in approve
    assert re.search(r"pipeline \{\s*(//[^\n]*\n\s*)*agent none", text)
    assert '--version "$CHALLENGER"' in text and "disableConcurrentBuilds()" in text
    assert "'return-risk'" in read("infra/jenkins/jenkins.yaml")


def test_monitor_trains_only_on_drift_and_schedules_do_not_pile_up():
    """Diagram M5: drift daily → train on drift; training weekly. Training steps sit only under the drift
    condition; schedules never overlap or replay missed days; the drift image keeps pandas 2 for Evidently."""
    pipeline = read("ml/training_pipeline.py")
    monitor = pipeline.split("def return_risk_monitor(")[1]
    condition = 'with dsl.If(drift.outputs["Output"] == "train"'
    assert condition in monitor
    assert monitor.index(condition) < monitor.index("train_and_register(")
    assert "check_drift(" in monitor and "@dsl.component(base_image=DRIFT_IMAGE)" in pipeline
    submit = read("scripts/ml/run_training_pipeline.py")
    assert '"return-risk-monitor-daily", return_risk_monitor, "0 0 2 * * *"' in submit
    assert '"return-risk-training-weekly", return_risk_training, "0 0 3 * * 0"' in submit
    assert "max_concurrency=1" in submit and "no_catchup=True" in submit
    assert "delete_recurring_run" in submit
    assert '"pandas==2.3.3"' in read("infra/docker/Dockerfile.drift")


@pytest.mark.parametrize(
    ("name", "checks"),
    [("rag-pipeline", ["DAG import", "Run DAG"]), ("stream-features", ["Verify"])],
)
def test_compose_deploys_roll_back_to_the_last_good_release(name, checks):
    """Diagram "Deploy to EC2 · rolls back if a check fails": only a release that passed every check becomes
    last-good; a failure after Deploy started redeploys it with the SAME deploy + check scripts; .env survives
    until the rollback is done (post `always` would run before `failure`)."""
    text = read(f"infra/jenkins/{name}.Jenkinsfile")
    stages = re.findall(r"stage\('([^']+)'\)", text)
    assert stages[-1] == "Keep as last good"
    assert stages.index("Deploy") < min(stages.index(c) for c in checks)
    deploy = text.split("stage('Deploy')")[1].split("stage(")[0]
    assert deploy.index("env.DEPLOY_STARTED = 'true'") < deploy.index("sh DEPLOY_SH")
    check = "CHECK_SH" if name == "rag-pipeline" else "VERIFY_SH"
    failure = text.split("failure {")[1].split("cleanup {")[0]
    assert "env.DEPLOY_STARTED != 'true'" in failure
    assert "always {" not in text
    if name == "rag-pipeline":
        # Image AND code: the rollback deploys and checks from the last good release dir.
        assert 'fileExists("${env.RELEASES}/good")' in failure
        assert failure.index("sh GOOD + DEPLOY_SH") < failure.index("sh GOOD + CHECK_SH")
        for script in ("DEPLOY_SH = '''\n  cd \"$RELEASE\"", "CHECK_SH = '''cd \"$RELEASE\" && "):
            assert script in text
        return
    assert "fileExists('out/ci-compose-images.good.yaml')" in failure
    assert "cp out/ci-compose-images.good.yaml out/ci-compose-images.yaml" in failure
    assert failure.index(f"sh {check}") > failure.index("sh DEPLOY_SH")
    assert "cleanup { sh 'rm -f .env' }" in text


def test_rag_pipeline_releases_tested_code_and_keeps_three(tmp_path):
    """P3-02: Airflow mounts a copy of the tested commit, not the workspace; `good` names the last good release and
    only the 3 newest release dirs stay."""
    text = read("infra/jenkins/rag-pipeline.Jenkinsfile")
    release = text.split("stage('Release config')")[1].split("stage(")[0]
    assert release.index('git archive HEAD | tar -x -C "$RELEASE"') < release.index(
        '> "$RELEASE/out/ci-compose-images.yaml"'
    )
    keep = re.search(r"stage\('Keep as last good'\).*?sh \'\'\'(.*?)\'\'\'", text, re.S).group(1)
    releases = tmp_path / "releases"
    for i in range(5):
        (releases / f"r{i}").mkdir(parents=True)
        os.utime(releases / f"r{i}", (i, i))
    env = {**os.environ, "RELEASES": str(releases), "RELEASE": str(releases / "r4")}
    subprocess.run(["bash", "-euc", keep], env=env, check=True)
    assert (releases / "good").read_text().strip() == str(releases / "r4")
    assert sorted(d.name for d in releases.iterdir() if d.is_dir()) == ["r2", "r3", "r4"]


def run_verify(tmp_path, storage, jobs, flink_up=True):
    """Run the stream VERIFY_SH exactly as written in the Jenkinsfile, with fake curl/sleep on PATH."""
    script = re.search(
        r"VERIFY_SH = '''(.*?)'''", read("infra/jenkins/stream-features.Jenkinsfile"), re.S
    ).group(1)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    overview = json.dumps({"jobs": [{"name": n, "state": "RUNNING"} for n in jobs]})
    fakes = {
        "curl": f"echo '{overview}'" if flink_up else "exit 7",
        "sleep": "exit 0",
    }
    for tool, body in fakes.items():
        (bin_dir / tool).write_text(f"#!/bin/sh\n{body}\n")
        (bin_dir / tool).chmod(0o755)
    env = {
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "DATA_STORAGE": storage,
        "COMPOSE": "compose",
    }
    return subprocess.run(["bash", "-c", script], env=env, capture_output=True, text=True)


@pytest.mark.parametrize("storage", ["s3", "minio"])
@pytest.mark.parametrize(
    ("jobs", "flink_up", "ok"),
    [
        (["ml-sku-return-24h-online", "ml-sku-return-24h-offline"], True, True),
        (["ml-sku-return-24h-online"] * 2 + ["ml-sku-return-24h-offline"], True, False),
        (["ml-sku-return-24h-online"], True, False),
        ([], False, False),  # Flink UI down
    ],
)
def test_stream_verify_script(tmp_path, storage, jobs, flink_up, ok):
    """Each of the 2 PyFlink jobs RUNNING exactly once, the same check locally and on AWS."""
    result = run_verify(tmp_path, storage, jobs, flink_up)
    assert (result.returncode == 0) is ok, result.stdout + result.stderr


def jenkins_commands(name):
    """Every sh '...' command of a Jenkinsfile, in order."""
    return re.findall(r"sh '([^']+)'", read(f"infra/jenkins/{name}.Jenkinsfile"))


def test_ci_lints_checks_contracts_tests_then_mutates_serving():
    """Jenkins `ci` is the only CI runner: lint, contracts, pytest, then mutation on every serving/ module."""
    assert not (ROOT / ".github/workflows").exists()
    tests = [c for c in jenkins_commands("ci") if c not in CONTRACT_PUBLISH]
    assert tests[:5] == [
        "uv sync --frozen --python 3.12.13",
        "uv run ruff format --check .",
        "uv run ruff check .",
        "uv run python -m spark_jobs.lib.data_contracts check-registry --contracts-dir contracts",
        "uv run pytest -q",
    ]
    assert "run_changed_mutation --all" in tests[5] and len(tests) == 6


CONTRACT_PUBLISH = {
    "uv run --with acryl-datahub==1.7.0.14 python -m scripts.data.publish_datahub_contracts"
}


def test_ci_publishes_contracts_only_on_contract_changes_and_never_turns_red():
    """The Jenkins-only DataHub step: after every check, just before Trigger CD, gated on contracts/**, and a DataHub
    outage only marks it UNSTABLE (so it never blocks deploys)."""
    text = read("infra/jenkins/ci.Jenkinsfile")
    stages = re.findall(r"stage\('([^']+)'\)", text)
    assert stages[-2:] == ["Publish contracts to DataHub", "Trigger CD"]
    publish = text[text.index("stage('Publish contracts to DataHub')") :]
    assert "when { changeset 'contracts/**' }" in publish
    assert "catchError(buildResult: 'SUCCESS', stageResult: 'UNSTABLE')" in publish
    assert set(jenkins_commands("ci")) & CONTRACT_PUBLISH == CONTRACT_PUBLISH


def test_only_ci_polls_and_deploys_only_through_its_last_stage():
    """Diagram D1 → D2 → D4: a commit runs the tests; ci itself never deploys, its last stage starts deploy jobs."""
    config = read("infra/jenkins/jenkins.yaml")
    jobs = yaml.safe_load(config)["jobs"][0]["script"]
    names = ast.literal_eval(re.search(r"(\[[^\]]+\])\.each", jobs).group(1))
    assert names[0] == "ci" and set(names) == {
        p.name.removesuffix(".Jenkinsfile") for p in (ROOT / "infra/jenkins").glob("*.Jenkinsfile")
    }
    assert jobs.count("pollSCM") == 1
    assert re.search(
        r"if \(name == 'ci'\) \{\s+properties \{ pipelineTriggers \{ triggers \{ pollSCM \{ "
        r"scmpoll_spec\('H/5 \* \* \* \*'\)",
        jobs,
    )
    commands = " ".join(jenkins_commands("ci"))
    for deploy in ("docker", "compose", "kubectl", "helm", "push_images", "deploy"):
        assert deploy not in commands, deploy
    ci = read("infra/jenkins/ci.Jenkinsfile")
    trigger = ci.split("stage('Trigger CD')", 1)[1]
    assert "stage(" not in trigger  # last stage: only a fully green ci starts deploys
    assert (
        'python3 -m scripts.shared.cd_targets "$GIT_PREVIOUS_SUCCESSFUL_COMMIT" "$GIT_COMMIT"'
        in trigger
    )
    # P3-09: the deploy job checks out the commit ci tested, not whatever main is when it runs.
    assert (
        "build job: job, wait: false, parameters: [string(name: 'COMMIT', value: env.GIT_COMMIT)]"
        in trigger
    )
    for job in (
        "feature-repo",
        "stream-features",
        "feature-api-agents",
        "coordinator",
        "rag-pipeline",
        "llm-serving",
    ):
        text = read(f"infra/jenkins/{job}.Jenkinsfile")
        assert "string(name: 'COMMIT'" in text, job
        assert re.findall(r"stage\('([^']+)'\)", text)[0] == "Checkout tested commit", job
        assert """steps { sh 'git checkout -q --detach "$COMMIT"' }""" in text, job
    assert ci.count("build job:") == 1


def test_platform_target_sets_every_deploy_default():
    """PLATFORM_TARGET (Compose → JCasC global env) picks each deploy job's defaults: a build without parameters
    (started by ci, a webhook or a watcher) deploys to the machine Jenkins runs on; any other value fails the build."""
    from tests.unit.infra.aws.test_aws_provision import ComposeLoader

    def jenkins_env(path):
        return yaml.load(read(path), Loader=ComposeLoader)["services"]["jenkins"]["environment"]

    assert jenkins_env("docker-compose.yml")["PLATFORM_TARGET"] == "local"
    aws = jenkins_env("docker-compose.aws.yml")
    assert aws["PLATFORM_TARGET"] == "aws"
    assert aws["PLATFORM_IMAGE_REGISTRY"] == "${IMAGE_REGISTRY:?IMAGE_REGISTRY_required}"
    assert "IMAGE_REGISTRY={{ image_registry | quote }}" in read(
        "infra/aws/ansible/roles/app/templates/env.j2"
    )
    casc_env = yaml.safe_load(read("infra/jenkins/jenkins.yaml"))["jenkins"][
        "globalNodeProperties"
    ][0]
    keys = {item["key"] for item in casc_env["envVars"]["env"]}
    assert {k for k in aws if k.startswith("PLATFORM_")} == keys
    guard = "if (!(env.PLATFORM_TARGET in ['local', 'aws'])) error"
    for path in (ROOT / "infra/jenkins").glob("*.Jenkinsfile"):
        text = path.read_text()
        if path.stem == "ci":
            assert "PLATFORM_TARGET" not in text  # tests only, same on both targets
            continue
        assert guard in text and "def AWS = env.PLATFORM_TARGET == 'aws'" in text, path.stem
        # No deploy target hardcoded as a plain default: each one goes through the AWS ? … : … switch.
        for local in ("'localhost:5001'", "'kind-platform'", "choices: ['minio', 's3']"):
            for line in text.splitlines():
                if local in line:
                    assert "AWS ?" in line, (path.stem, line)


def test_release_watch_polls_mlflow_and_langfuse_and_starts_each_release_once():
    """D10 + D14: cron every 15 min, MLflow challenger → return-risk, Langfuse prompt → agent jobs; anti-repeat:
    return-risk tags its challenger, a failed agent job withdraws the prompt it deployed."""
    jobs = yaml.safe_load(read("infra/jenkins/jenkins.yaml"))["jobs"][0]["script"]
    assert re.search(
        r"if \(name == 'release-watch'\) \{.*\n\s+properties \{ pipelineTriggers \{ triggers \{ cron \{ "
        r"spec\('H/15 \* \* \* \*'\)",
        jobs,
    )
    watch = read("infra/jenkins/release-watch.Jenkinsfile")
    assert "agent none" in watch and "scripts.shared.release_watch > out/release-watch.txt" in watch
    assert "build job: job, wait: job != 'return-risk', propagate: false" in watch
    assert 'promote_return_risk show --mark-build "$BUILD_NUMBER"' in read(
        "infra/jenkins/return-risk.Jenkinsfile"
    )
    for job, agents in (
        ("coordinator", "coordinator"),
        ("feature-api-agents", "data-agent model-agent"),
    ):
        text = read(f"infra/jenkins/{job}.Jenkinsfile")
        assert (
            f"sync_agent_prompts.py --save out/agent-prompts-$BUILD_NUMBER.json {agents}'" in text
        ), job
        failure = text.split("failure {", 1)[1]
        assert (
            f"sync_agent_prompts.py --revert out/agent-prompts-$BUILD_NUMBER.json {agents} ||"
            in failure
        ), job


def stage_names(text):
    """Stage names of a Jenkinsfile, in order."""
    return re.findall(r"stage\('([^']+)'\)", text)


@pytest.mark.parametrize(
    ("job", "deploy", "smoke"),
    [
        ("feature-api-agents", "Deploy serving API", "Smoke"),
        ("coordinator", "Sync prompts from Langfuse", "Smoke A2A"),
    ],
)
def test_agent_jobs_restore_the_release_that_ran_before(job, deploy, smoke):
    """Rollback: keep the running release before the first change, put it back on failure. The prompt revert runs
    first (it compares the ConfigMap with the saved prompts); `stable` moves only after every check, so the allowlist
    of `stable` is the one to go back to."""
    text = read(f"infra/jenkins/{job}.Jenkinsfile")
    stages = stage_names(text)
    assert stages.index("Keep running release") + 1 == stages.index(deploy)
    assert stages[-1] == "Promote to stable" and stages.index(smoke) < stages.index(
        "Promote to stable"
    )
    stage = text.split(f"stage('{deploy}')")[1].split("stage(")[0]
    assert "env.DEPLOY_STARTED = 'true'" in stage
    failure = text.split("failure {", 1)[1]
    order = [
        "--revert",
        "env.DEPLOY_STARTED != 'true'",
        "agent_release.sh restore out/release-\\$BUILD_NUMBER ${RELEASE}",
    ]
    if job == "feature-api-agents":
        order.append("check_gateway_allowlist --tag stable --apply")
        assert "if (env.ALLOWLIST_APPLIED == 'true')" in failure
        assert "helm/feature-api helm/policy-api helm/mcp-server configmap/agent-prompts" in text
    else:
        assert "RELEASE = 'configmap/agent-prompts agent/coordinator'" in text
    assert [failure.index(step) for step in order] == sorted(failure.index(step) for step in order)
    assert "agent_release.sh save out/release-\\$BUILD_NUMBER ${RELEASE}" in text
    cleanup = (
        "cleanup { sh 'rm -rf out/release-$BUILD_NUMBER out/agent-prompts-$BUILD_NUMBER.json' }"
    )
    assert text.index("failure {") < text.index(cleanup)  # after the rollback, never before it


def fake_tools(tmp_path, tools):
    """Executables on a PATH dir; each logs its argv to calls.log and runs its body."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for tool, body in tools.items():
        (bin_dir / tool).write_text(
            f'#!/bin/sh\necho "{tool} $*" >> {tmp_path}/calls.log\n{body}\n'
        )
        (bin_dir / tool).chmod(0o755)
    return {"PATH": f"{bin_dir}:{os.environ['PATH']}", "KCTX": "kind-test"}


def test_agent_release_script_puts_back_only_what_changed(tmp_path):
    """Helm: rollback only when the revision moved. kagent objects: the last-applied config goes back and an agent
    must be Ready again. Something that did not exist before the run is left alone."""
    (tmp_path / "rev").write_text("4")
    env = fake_tools(
        tmp_path,
        {
            "helm": f'case "$*" in *"status feature-api"*) echo "{{\\"version\\": $(cat {tmp_path}/rev)}}";; '
            "*status*) exit 1;; esac",
            "kubectl": 'case "$*" in *view-last-applied*agent/new*) exit 1;; '
            '*view-last-applied*) echo "kind: Thing";; esac',
        },
    )
    script = ["bash", "scripts/llm/agent_release.sh"]
    resources = [
        "helm/feature-api",
        "helm/mcp-server",
        "agent/data-agent",
        "agent/new",
        "configmap/agent-prompts",
    ]
    out = tmp_path / "saved"
    subprocess.run([*script, "save", out, *resources], cwd=ROOT, env=env, check=True)
    assert sorted(p.name for p in out.iterdir()) == [
        "agent-data-agent",
        "configmap-agent-prompts",
        "helm-feature-api",
    ]
    (tmp_path / "calls.log").unlink()
    first = subprocess.run(
        [*script, "restore", out, *resources], cwd=ROOT, env=env, capture_output=True, text=True
    )
    assert first.returncode == 0 and "helm/feature-api: still at revision 4" in first.stdout
    assert "agent/new: did not exist before this run, left as is" in first.stdout
    calls = (tmp_path / "calls.log").read_text()
    assert "rollback" not in calls
    assert f"kubectl --context kind-test -n kagent apply -f {out}/agent-data-agent" in calls
    assert "wait agent/data-agent --for=condition=Ready" in calls and "wait configmap" not in calls
    (tmp_path / "rev").write_text("6")  # the run upgraded feature-api
    subprocess.run([*script, "restore", out, "helm/feature-api"], cwd=ROOT, env=env, check=True)
    assert (
        "helm --kube-context kind-test -n serving-api rollback feature-api 4 --wait"
        in (tmp_path / "calls.log").read_text()
    )


def test_return_risk_deploy_failure_puts_the_previous_model_back():
    """Rollback: the deploy checks what the predictor serves; if it fails, production goes back to the version it
    replaced and the SAME DEPLOY_SH deploys it; .env lives until the rollback is done."""
    text = read("infra/jenkins/return-risk.Jenkinsfile")
    stage = text.split("stage('Deploy model')")[1]
    assert "sh DEPLOY_SH" in stage.split("post {")[0]
    failure = stage.split("failure {")[1].split("cleanup {")[0]
    assert (
        failure.index('rollback --version "$CHALLENGER"')
        < failure.index("if (restored)")
        < failure.index("sh DEPLOY_SH")
    )
    assert "cleanup { sh 'rm -f .env' }" in stage and "always { sh 'rm -f .env' }" not in text
    assert "verify(kc, str(version), image)" in read("scripts/ml/deploy_return_risk.py")


def test_feature_repo_checks_and_applies_the_last_good_definitions_on_failure():
    """After apply, one SKU is read with the Feature API views AND its reader (published batch, not DB0); a failure after
    apply started applies the definitions of the last commit that passed (shared registry) and checks them again."""
    from feature_store.check_online import BATCH, STREAM

    text = read("infra/jenkins/feature-repo.Jenkinsfile")
    assert stage_names(text)[-3:] == ["feast apply", "Check", "Keep as last good"]
    views = serving_views()
    assert [f"{view}:{name}" for view, names in views.items() for name in names] == BATCH + STREAM
    assert "CHECK_ARGS = \"'check-online', '${CHECK_SKU}'\"" in text
    assert "get-online-features" not in text  # the CLI reads DB0 only: null batch values, exit 0
    assert (
        "env.APPLY_STARTED = 'true'"
        in text.split("stage('feast apply')")[1].split("sh FEAST_SH")[0]
    )
    failure = text.split("failure {")[1].split("cleanup {")[0]
    steps = [
        "env.APPLY_STARTED != 'true'",
        "fileExists('out/feature-repo.good')",
        'git archive "$(cat out/feature-repo.good)" feature_store',
        "sh FEAST_SH('out/feature-repo-good/feature_store', \"'apply'\")",
        "sh FEAST_SH('out/feature-repo-good/feature_store', CHECK_ARGS)",
    ]
    assert [failure.index(s) for s in steps] == sorted(failure.index(s) for s in steps)
    assert "cleanup { sh 'rm -f .env' }" in text
    # The checked SKU must exist on the target: AWS reads the SKUs of the five-Channel data.
    assert "env.PLATFORM_EVAL_SKUS.split(',')[0].trim() : 'APP-00001'" in text


def serving_views():
    """The VIEWS literal of serving/features.py."""
    tree = ast.parse(read("serving/features.py"))
    node = next(n for n in tree.body if isinstance(n, ast.Assign) and n.targets[0].id == "VIEWS")
    return ast.literal_eval(node.value)


def test_llm_serving_rolls_back_qwen_and_epp_only_for_deploy_or_smoke():
    """Rollback: revisions kept before Deploy; Deploy/Smoke failing undoes qwen + epp; the A/B gate handles B."""
    text = read("infra/jenkins/llm-serving.Jenkinsfile")
    deploy = text.split("stage('Deploy llama.cpp + llm-d EPP')")[1].split("stage(")[0]
    assert (
        deploy.index("sh KEEP_SH")
        < deploy.index("env.DEPLOY_STARTED = 'true'")
        < deploy.index("kubectl")
    )
    assert "env.AB_STARTED = 'true'" in text.split("stage('A/B gate')")[1]
    failure = text.split("failure {")[1]
    assert (
        "env.DEPLOY_STARTED == 'true' && env.AB_STARTED != 'true'" in failure
        and "sh UNDO_SH" in failure
    )
    assert "rollout undo deploy/\\$d --to-revision=" in text and "for d in qwen epp" in text
    assert text.index("sh UNDO_SH") < text.index(
        "cleanup { sh 'rm -f out/llm-$BUILD_NUMBER-*.rev' }"
    )


def test_serving_deploys_never_blank_the_publication_root():
    """There is no legacy reader any more: a blank FEAST_PUBLICATION_ROOT would only break the Feature API."""
    for path in (ROOT / "infra/jenkins").glob("*.Jenkinsfile"):
        assert "FEAST_PUBLICATION_ROOT=" not in path.read_text(), path.name


def test_every_agent_scaledobject_is_deployed():
    """P3-07: each agents/*-keda.yaml is applied by the job that deploys its Agent; KEDA itself is installed."""
    jobs = "".join(
        read(f"infra/jenkins/{j}.Jenkinsfile") for j in ("feature-api-agents", "coordinator")
    )
    for f in sorted((ROOT / "infra/k8s/agents").glob("*-keda.yaml")):
        assert f"-f infra/k8s/agents/{f.name}" in jobs, f.name
    assert '"kedacore/keda"' in read("scripts/shared/deploy_observability.py")


def test_ci_reads_the_gateway_key_only_from_vault():
    """One source for CI: no Jenkinsfile reads the k8s Secret agentgateway-keys directly."""
    for f in (ROOT / "infra/jenkins").glob("*.Jenkinsfile"):
        assert "agentgateway-keys" not in f.read_text(), f.name
