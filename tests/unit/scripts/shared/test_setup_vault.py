"""Vault: the agentgateway key is copied from the EKS Secret even when running on EC2 (host has no kubeconfig)."""

from scripts.shared.setup_vault import agentgateway_kubectl


def test_agentgateway_key_is_read_through_jenkins_kubeconfig_on_ec2(monkeypatch):
    """Without the s3 branch ⇒ host kubectl points at kind, the error is swallowed ⇒ Vault has no key, CI eval 404s."""
    monkeypatch.setenv("PLATFORM_STORAGE", "s3")
    assert agentgateway_kubectl()[:8] == [
        "docker",
        "compose",
        "exec",
        "-T",
        "jenkins",
        "kubectl",
        "--kubeconfig",
        "/run/secrets/kubeconfig",
    ]
    monkeypatch.setenv("PLATFORM_STORAGE", "minio")
    monkeypatch.delenv("KCTX", raising=False)
    assert agentgateway_kubectl() == ["kubectl", "--context", "kind-platform"]


def test_ci_policy_covers_exactly_the_secrets_jenkins_jobs_read():
    """The CI token reads what the Jenkinsfiles ask vault_env.sh for, and nothing else (no Jenkins admin password)."""
    import re
    from pathlib import Path

    from scripts.shared.setup_vault import CI_SECRETS, ci_policy

    root = Path(__file__).resolve().parents[4]
    used = {
        name
        for f in (root / "infra/jenkins").glob("*.Jenkinsfile")
        for name in re.findall(r"vault_env\.sh (\w+)", f.read_text())
    } | {"agentgateway"}  # scripts.llm.eval_agent_ci reads it with vault_secret
    assert set(CI_SECRETS) == used
    assert "platform/*" not in ci_policy() and "jenkins" not in ci_policy()


def test_expired_ci_token_is_not_kept(monkeypatch):
    """Vault answers 403/400 for an expired or revoked token: setup_vault must create a new one, not keep the dead file."""
    import io
    import urllib.error

    import scripts.shared.setup_vault as sv

    def expired(*args, **kwargs):
        raise urllib.error.HTTPError("u", 403, "permission denied", {}, io.BytesIO())

    monkeypatch.setattr(sv, "vault", expired)
    assert sv.renewed("old", "root") is False
    monkeypatch.setattr(sv, "vault", lambda *a, **k: {"auth": {"client_token": "old"}})
    assert sv.renewed("old", "root") is True
