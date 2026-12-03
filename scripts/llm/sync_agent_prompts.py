"""Sync Agent system prompts from Langfuse (label `production`) to the ConfigMap `kagent/agent-prompts`.

Agents read prompts via `systemMessageFrom` ⇒ changing a prompt = edit it on Langfuse, then run this script (the Jenkins job calls it too).
`--seed`: create prompt `platform-<agent>` from infra/k8s/agents/prompts/<agent>.txt if Langfuse does not have it yet (first time).
API keys are read from the Secret `kagent/langfuse-api`; Langfuse is called through a temporary port-forward.

AGENT...: sync only these agents' prompts; the others keep the text deployed now. A Jenkins job names the agents it
evaluates, so it never puts live a prompt of another agent that no eval checked (release-watch still sees that one as
new and starts its own job). Without agents, or for an agent not in the ConfigMap yet, the prompt comes from Langfuse.
`--push AGENT`: create a NEW version from the .txt file (label production) when its content differs from the current production version; then sync.
`--save FILE`: before writing, keep the deployed prompts in FILE (the Jenkins job's input to `--revert`).
`--revert FILE AGENT...`: a Jenkins job failed after this run deployed a new prompt ⇒ publish the saved prompt again as a new
`production` version. Langfuse 2.x cannot move a label back to an old version through its API, so the old text comes
back as a new version; release-watch compares texts, so it sees nothing new and does not start the job again.

python scripts/llm/sync_agent_prompts.py [--seed] [--push coordinator] [--save FILE] [AGENT...]
python scripts/llm/sync_agent_prompts.py --revert FILE data-agent model-agent
"""

import argparse
import base64
import contextlib
import json
import os
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path

AGENTS = ("data-agent", "model-agent", "coordinator")
SEEDS = Path(__file__).resolve().parents[2] / "infra/k8s/agents/prompts"
KC = ["kubectl", "--context", os.environ.get("KCTX", "kind-platform")]
URL = "http://localhost:13000"


def secret(name, key, namespace="kagent"):
    """Read one key from a k8s Secret."""
    out = subprocess.run(
        [*KC, "-n", namespace, "get", "secret", name, "-o", f"jsonpath={{.data.{key}}}"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    return base64.b64decode(out).decode()


def call(method, path, auth, body=None):
    """Call the Langfuse public API (basic auth public:secret); return (status, json|None)."""
    request = urllib.request.Request(
        URL + path,
        method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Authorization": f"Basic {auth}", "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as exc:
        return exc.code, None


@contextlib.contextmanager
def langfuse():
    """Port-forward Langfuse for the duration of the block; yield the API auth."""
    auth = base64.b64encode(
        f"{secret('langfuse-api', 'LANGFUSE_PUBLIC_KEY')}:{secret('langfuse-api', 'LANGFUSE_SECRET_KEY')}".encode()
    ).decode()
    forward = subprocess.Popen(
        [*KC, "-n", "observability", "port-forward", "svc/langfuse", "13000:3000"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        for _ in range(30):
            try:
                urllib.request.urlopen(URL + "/api/public/health", timeout=2)
                break
            except OSError:
                time.sleep(1)
        yield auth
    finally:
        forward.terminate()


def production(agent, auth):
    """(status, prompt json) of the agent's `production` version."""
    return call("GET", f"/api/public/v2/prompts/platform-{agent}?label=production", auth)


def publish(agent, text, auth):
    """Create a new version of the agent's prompt with label production."""
    body = {"name": f"platform-{agent}", "type": "text", "prompt": text, "labels": ["production"]}
    return call("POST", "/api/public/v2/prompts", auth, body)


def configmap():
    """The ConfigMap kagent/agent-prompts as JSON; {} before the first sync."""
    out = subprocess.run(
        [*KC, "-n", "kagent", "get", "configmap", "agent-prompts", "-o", "json"],
        capture_output=True,
        text=True,
    )
    return json.loads(out.stdout) if out.returncode == 0 else {}


def deployed():
    """{agent: prompt text} in the ConfigMap now; {} before the first sync."""
    return configmap().get("data", {})


def kept(current, agents):
    """{agent: (text, version)} deployed now for the agents this run does not sync."""
    data = current.get("data", {})
    notes = current.get("metadata", {}).get("annotations", {})
    return {
        a: (data[a], notes.get(f"langfuse.platform/{a}-version", ""))
        for a in AGENTS
        if a not in agents and a in data
    }


def to_revert(saved, now, live, agents):
    """Agents whose prompt this run changed (ConfigMap now != saved) and that Langfuse still serves."""
    return [
        a
        for a in agents
        if a in saved and a in now and now[a] != saved[a] and live.get(a) == now[a]
    ]


def revert(path, agents):
    """Publish each changed prompt's saved text again; no saved file ⇒ the job failed before syncing."""
    if not Path(path).exists():
        print(f"{path} missing: prompts were not synced in this run, nothing to revert")
        return
    saved, now = json.loads(Path(path).read_text()), deployed()
    with langfuse() as auth:
        live = {a: (production(a, auth)[1] or {}).get("prompt") for a in agents}
        for agent in to_revert(saved, now, live, agents):
            status, data = publish(agent, saved[agent], auth)
            print(
                f"platform-{agent}: failed prompt withdrawn, previous text is production again as "
                f"version {(data or {}).get('version')} (HTTP {status})"
            )


def main():
    """Port-forward Langfuse, seed (optional), fetch the production version, write the ConfigMap."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--seed",
        action="store_true",
        help="create prompts from .txt files if Langfuse does not have them",
    )
    parser.add_argument(
        "--push", choices=AGENTS, help="push this agent's .txt file as a new version"
    )
    parser.add_argument("--save", help="keep the deployed prompts in this file before writing")
    parser.add_argument("--revert", help="saved file of a failed run; agents follow")
    parser.add_argument(
        "agents", nargs="*", help=f"only these agents (default all): {', '.join(AGENTS)}"
    )
    args = parser.parse_args()
    if set(args.agents) - set(AGENTS):
        parser.error(f"unknown agents {sorted(set(args.agents) - set(AGENTS))}")
    if args.revert:
        revert(args.revert, args.agents or AGENTS)
        return
    prompts, versions = {}, {}
    keep = kept(configmap(), args.agents or AGENTS)
    for agent, (text, version) in keep.items():
        prompts[agent], versions[agent] = text, version
        print(
            f"platform-{agent}: kept as deployed (version {version or '?'}), not synced by this run"
        )
    with langfuse() as auth:
        for agent in (a for a in AGENTS if a not in keep):
            name = f"platform-{agent}"
            status, data = production(agent, auth)
            if status == 404 and args.seed:
                status, data = publish(agent, (SEEDS / f"{agent}.txt").read_text(), auth)
                print(f"seeded {name}: HTTP {status}")
            if args.push == agent and data:
                text = (SEEDS / f"{agent}.txt").read_text()
                if text != data["prompt"]:
                    status, data = publish(agent, text, auth)
                    print(f"pushed {name}: HTTP {status}")
            if not data:
                raise SystemExit(f"could not fetch prompt {name} (HTTP {status})")
            prompts[agent], versions[agent] = data["prompt"], str(data["version"])
            print(f"{name}: version {data['version']}, labels {data.get('labels')}")
    if args.save:
        Path(args.save).parent.mkdir(parents=True, exist_ok=True)
        Path(args.save).write_text(json.dumps(deployed()))
    manifest = subprocess.run(
        [
            *KC,
            "-n",
            "kagent",
            "create",
            "configmap",
            "agent-prompts",
            "--dry-run=client",
            "-o",
            "json",
            *[f"--from-literal={a}={p}" for a, p in prompts.items()],
        ],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    doc = json.loads(manifest)
    doc["metadata"]["annotations"] = {
        f"langfuse.platform/{a}-version": v for a, v in versions.items()
    }
    subprocess.run([*KC, "apply", "-f", "-"], input=json.dumps(doc), text=True, check=True)


if __name__ == "__main__":
    main()
