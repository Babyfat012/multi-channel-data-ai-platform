"""release-watch (diagram D10 + D14): releases made outside git, checked every 15 minutes by the Jenkins job.

- MLflow: a `challenger` no return-risk build has started on (tag cd_build) ⇒ return-risk.
- Langfuse: an agent's `production` prompt text differs from the ConfigMap kagent/agent-prompts ⇒ that agent's job.
  Texts, not version numbers: a failed job publishes the previous text again (sync_agent_prompts --revert), which
  then matches what runs, so the failed prompt does not start the job again.

Prints one job per line. A source it cannot read is reported on stderr and exits 1 after printing the other's jobs.

    KCTX=kind-platform uv run --no-project --with mlflow-skinny==3.17.0 python -m scripts.shared.release_watch
"""

import sys

from scripts.common import load_env
from scripts.llm.sync_agent_prompts import AGENTS, deployed, langfuse, production
from scripts.ml.deploy_return_risk import mlflow_uri
from scripts.ml.promote_return_risk import unhandled_challenger

PROMPT_JOBS = {
    "data-agent": "feature-api-agents",
    "model-agent": "feature-api-agents",
    "coordinator": "coordinator",
}


def prompt_jobs(live: dict[str, str], running: dict[str, str]) -> set[str]:
    """Jobs whose agent prompt on Langfuse is not the one deployed."""
    return {PROMPT_JOBS[agent] for agent, text in live.items() if text != running.get(agent)}


def live_prompts() -> dict[str, str]:
    """{agent: production text} from Langfuse; any agent it cannot fetch is an error."""
    live = {}
    with langfuse() as auth:
        for agent in AGENTS:
            status, data = production(agent, auth)
            if status != 200 or not data:
                raise RuntimeError(f"platform-{agent}: HTTP {status}")
            live[agent] = data["prompt"]
    return live


def main() -> None:
    """Check both sources independently; print the jobs to start."""
    jobs, failed = set(), []
    try:
        from mlflow import MlflowClient

        load_env(required=False, override=False)
        version = unhandled_challenger(MlflowClient(mlflow_uri()))
        if version:
            print(f"MLflow: challenger v{version} not reviewed yet", file=sys.stderr)
            jobs.add("return-risk")
    except Exception as exc:  # noqa: BLE001 — one unreachable source must not hide the other
        failed.append(f"MLflow: {exc}")
    try:
        changed = prompt_jobs(live_prompts(), deployed())
        if changed:
            print(f"Langfuse: production prompt changed for {sorted(changed)}", file=sys.stderr)
        jobs |= changed
    except Exception as exc:  # noqa: BLE001
        failed.append(f"Langfuse: {exc}")
    print("\n".join(sorted(jobs)))
    for message in failed:
        print(f"cannot read {message}", file=sys.stderr)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
