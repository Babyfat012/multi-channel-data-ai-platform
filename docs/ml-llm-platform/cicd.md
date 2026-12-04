# CI/CD on AWS

CI/CD (automated test, build and deploy) for the RAG pipeline, MCP server/Agents, the Coordinator and stream features.

Code / config: [RAG Jenkinsfile](../../infra/jenkins/rag-pipeline.Jenkinsfile), [Agent Jenkinsfile](../../infra/jenkins/feature-api-agents.Jenkinsfile).

The results below come from runs on AWS; the docs do not claim the services are still up.

## On AWS

**Conclusion:** the Jenkins pipelines have run on AWS and gone through all deploy steps. The builds that failed all stopped at the eval step (Agent scoring),
not at build or deploy: `feature-api-agents` #13 (policy part 3/5), `coordinator` #2 (red) and #4 (ran too long). Build `coordinator` #9 passed 12/12.

Runtime environment:

- Jenkins runs on EC2 `i-0d657089ba4a4ea7e` (private IP `10.42.0.151`). The web UI only listens on `127.0.0.1:8090` and is not exposed.
- Jenkins gets the code from a git bundle (a packaged repo file), builds images and pushes them to ECR
  `<account-id>.dkr.ecr.ap-southeast-2.amazonaws.com/platform`.
- The Kubernetes deploy steps use context `platform-apps` (two `r6i.xlarge` nodes). RAG and stream features are deployed with Docker Compose on EC2.

Each row in the table is one build. The "Stages" column lists the steps in the order they ran.

| Pipeline / code | Stages | Result |
|---|---|---|
| [feature-api-agents](../../infra/jenkins/feature-api-agents.Jenkinsfile) #8 | Test, Build, Push ECR, Deploy MCP server, Sync prompts from Langfuse, Deploy Agent, Eval agent, Smoke | Green. The eval gate reached **12/12 = 1.00 ≥ 0.95**. See the [JSONL and PII limitation](agent_evaluation.md#on-aws). |
| [rag-pipeline](../../infra/jenkins/rag-pipeline.Jenkinsfile) #2 | Test, Build, Push, Release config, Deploy, DAG import, Run DAG | Green. The DataHub lineage screenshot on AWS is in [RAG Pipeline](rag_pipeline.md). |
| [feature-api-agents](../../infra/jenkins/feature-api-agents.Jenkinsfile) #13 | Ran after splitting MCP into its own pod: Test, Build, Push, Deploy MCP server (2 releases and the gateway), Sync prompts, Deploy Agent, Eval agent | Steps up to Deploy Agent green. **Eval agent red**: Data 12/12, predict 12/12, policy 3/5 ([details](agent_evaluation.md)). |
| [stream-features](../../infra/jenkins/stream-features.Jenkinsfile) #7 | 2 PyFlink jobs version: Test, Build (image includes the `tests/flink` directory), Push, Release config, Deploy, Verify | Green. The Verify step checks that exactly 2 jobs are RUNNING ([screenshot](../evidence/aws/jenkins-stream-features-7-20261109.png)). |
| [stream-features](../../infra/jenkins/stream-features.Jenkinsfile) #2 (Flink SQL version) | Test, Build, Push, Release config, Deploy, Verify | Green. |
| [coordinator](../../infra/jenkins/coordinator.Jenkinsfile) | Validate, Sync, Deploy, Eval agent | #2: first three steps green, **Eval agent red** after 15 minutes 6 seconds. #4: first three steps green, **Eval agent ran more than 20 minutes without finishing**, so it did not pass the gate. #9: Eval agent passed 12/12, but the gate only scores routing. Details and LLM numbers: [Agent Evaluation](agent_evaluation.md#coordinator-on-aws-2026-11-04). |

![Jenkins EC2 feature-api-agents #8: green stages, including Push, Sync prompts and Eval agent](../evidence/aws/jenkins-feature-api-agents-20261031.png)

![Jenkins EC2 rag-pipeline #2: Test, Build, Push, Release config, Deploy, DAG import and Run DAG green](../evidence/aws/jenkins-rag-pipeline-20261031.png)

![Jenkins EC2 coordinator: build #4 passed Validate, Sync prompts, Deploy, then Eval agent ran 20 minutes 9 seconds without finishing; build #2 (Oct 31) Eval agent red after 15 minutes 6 seconds](../evidence/aws/jenkins-coordinator-eval-20min.png)

![Jenkins EC2 stream-features #2: Test, Build, Push, Release config, Deploy and Verify green](../evidence/aws/jenkins-stream-features-20261031.png)

Problems hit on the first runs and how they were handled:

- The EC2 IAM role lacked the `eks:DescribeCluster` permission, so Jenkins could not create a kubeconfig. The permission was added.
- Checking out from a bundle on the machine requires enabling `ALLOW_LOCAL_CHECKOUT`; the bundle's remote is declared as a plain directory path.
  JCasC (Jenkins configuration as code) substitutes variables in `scriptPath` itself, so the Jenkinsfile path has to be built by string concatenation instead of using a variable.
- The agentgateway key is copied into Vault through the Jenkins container. The key value is not written in the docs.
- Redis loses its data when the nodes scale to 0. So before the eval, `ml_feature_materialize` must be run again to reload the features (at the time this needed `full_reload`; every run now rebuilds the full batch).

The Jenkins Stage View screenshot only shows whether each step is green or red. Per-question scoring results are in the JSONL file of the Agent eval harness.
When the eval fails, the build stays red and the job puts back the Helm releases, agents and prompts that ran before, then re-applies the gateway allowlist of the `stable` versions (`scripts/llm/agent_release.sh`).

<details>
<summary>Reference: design, development guide and earlier runs on kind / Docker Compose</summary>

Runs in this section were recorded on a kind cluster and Docker Compose before or alongside the AWS deployment; each keeps its date and data scope. AWS results are in the section above.

<!-- Purpose: dev-setup Jenkins CI/CD for the ML Platform / LLM Platform: setup, configuration, jobs, secrets. -->
## CI/CD — Jenkins

CI/CD (test, build and automated deploy) for the RAG pipeline, the MCP server with agents,
the coordinator and the stream feature jobs. Secrets must live in Jenkins or a similar tool, not in code.

Current agent pipelines (runs recorded above used the earlier stage list): `feature-api-agents` = Test → Build → Push →
Deploy serving API → **Register candidate** → **Gateway allowlist** → Sync prompts → Deploy Agent → Eval agent →
**Promote to stable** → Smoke; `coordinator` = Validate → Sync prompts → **Register candidate** → Deploy → Eval agent →
**Promote to stable** → Smoke A2A. The agentregistry stages version agents and the MCP server per commit and gate the
gateway config: [Agent Registry](agent_registry.md#versioning-in-ci-and-the-gateway-gate).

## Setup

| Component | File |
|---|---|
| Jenkins 2.580.1 LTS image + pinned plugins + docker/compose/kubectl/helm/kind/uv | [`infra/docker/Dockerfile.jenkins`](../../infra/docker/Dockerfile.jenkins) |
| Configuration as code (JCasC): users, credentials, 4 jobs | [`infra/jenkins/jenkins.yaml`](../../infra/jenkins/jenkins.yaml) |
| Startup (fetches secrets from Vault) | [`scripts/shared/setup_jenkins.py`](../../scripts/shared/setup_jenkins.py), service `jenkins` (profile `ci`) |
| Pipelines | [`infra/jenkins/`](../../infra/jenkins/stream-features.Jenkinsfile): `ci` (polls `main` every 5 minutes, tests, then starts the deploy jobs whose files changed), `release-watch` (every 15 minutes: MLflow challenger, Langfuse prompts), `stream-features`, `feature-api-agents`, `coordinator`, `rag-pipeline`, `return-risk`, `llm-serving` |

```bash
python3 -m scripts.shared.setup_vault      # first: Vault + read-only token
python3 -m scripts.shared.setup_jenkins    # UI http://localhost:8090, user admin, password in Vault secret/platform/jenkins
```

## Decisions

- **Secrets**: Jenkins only holds 2 credentials — `vault-ci-token` (read-only Vault token) and
  `kind-kubeconfig`. DB/MinIO passwords are fetched from Vault at build time (`scripts/shared/vault_env.sh`).
  The Jenkins admin password is randomly generated, stored in Vault, and loaded through an environment variable at every startup.
- **Jobs take code from git `main`** (`file:///repo`): CI runs exactly the committed code, not the version being edited in the
  working tree. So the `infra/jenkins/*` files must be committed before the first build.
- **Use `network_mode: host` and put JENKINS_HOME at the same path as on the host**: builds call `docker compose` through
  the host's Docker socket, so every relative bind mount in the workspace must exist on the host at that exact path.
- **`PLATFORM_TARGET` picks every job's parameter defaults**: `local` (`docker-compose.yml`: MinIO, `localhost:5001`,
  `kind-platform`) or `aws` (`docker-compose.aws.yml`: S3, the ECR prefix `IMAGE_REGISTRY` from `.env`, the EKS context).
  JCasC turns it into a Jenkins global env var, so a build started without parameters deploys to the machine Jenkins runs on;
  any other value fails the build before a stage starts.
- Builds run directly on the controller (1 executor). That is enough for the dev setup; on GKE, split them out to a separate agent.

## Evidence

- The Jenkins container is `Up`, and the `/login` page returns 200. The Jenkins API lists all the jobs `coordinator`,
  `feature-api-agents`, `rag-pipeline`, `stream-features` and the two credentials `vault-ci-token`, `kind-kubeconfig`; all are created by JCasC.
- Changing the admin password: delete `secret/platform/jenkins` and rerun `scripts.shared.setup_jenkins` (done once, login
  with the new password OK).
- **Not built yet** (dev setup record): the Jenkinsfiles had not been committed to `main`. This state has been superseded by the AWS results in the section below.

## Publishing images through the local registry

```text
Jenkins (network host)
  Test → Build image:<SHA> → Push localhost:5001/image:<SHA>
                                      │ host port 5001
                                registry:2.8.3 + volume registry-data
                                      │ Docker network kind, registry:5000
  Deploy Helm / KServe / KFP ───→ kubelet/containerd pull image:<SHA>
  Deploy Agent → Eval agent (accuracy ≥ 0.95) → artifacts JSONL/JSON
```

The Docker registry here (where images are stored) is different from the MLflow model registry and the agent registry. The registry only listens on `127.0.0.1:5001`,
and the HTTP registry is not exposed. Configured following [kind local registry](https://kind.sigs.k8s.io/docs/user/local-registry/):
each node's containerd maps `localhost:5001` in an image to `http://registry:5000`.
The script checks that `config_path` is enabled, and writes `hosts.toml` and the ConfigMap `kube-public/local-registry-hosting`.
It does not recreate the cluster or restart nodes. When `config_path` is missing, the script stops and reports that the node needs registry configuration.

```bash
## Existing platform cluster; setup does not delete data. scripts.shared.up_ml_base also calls this step.
python3 -m scripts.shared.setup_kind_registry
curl -fsS http://localhost:5001/v2/_catalog

## Serving API (feature-api, policy-api, mcp-server): build → tag/push → helm upgrade --atomic, IfNotPresent.
REGISTRY=localhost:5001 python3 -m scripts.ml.deploy_serving_api "$(git rev-parse HEAD)"
## KFP: the script builds/pushes the train image with the same TAG before compile/submit.
REGISTRY=localhost:5001 python3 -m scripts.ml.run_training_pipeline
## KServe: downloads the production model from MLflow, bakes it into the image (model version + git SHA + code hash), pushes, then applies.
REGISTRY=localhost:5001 uv run --no-project --with mlflow-skinny==3.17.0 python -m scripts.ml.deploy_return_risk
```

`REGISTRY` defaults to `localhost:5001`; switch to ECR/Artifact Registry with this variable, and log in to
Docker along with the target cluster's pull credential configuration. The shared script `python3 -m scripts.shared.push_images`
takes a list of images with source tags; if `TAG` is set, it retags them to that SHA. `latest` is never published.
The old name `push_images_gke.sh` is only a compatibility wrapper for `REGISTRY_URL`, and also needs the image list.

Every Jenkinsfile that builds images has a **Push** stage before the deploy step, so the deploy uses exactly the image just pushed:

- The serving API deploys with `SKIP_BUILD_PUSH=1`, so it does not rebuild the image after the Push step.
- RAG and stream publish images tagged with the git SHA, and generate the Compose override file `out/ci-compose-images.yaml`.
  The deploy step runs `--no-build --pull always` with that same SHA, including the Flink taskmanager. The later check stages also use this same override file.

SHA tags are only correct when the working tree is clean. If you run by hand with uncommitted code, set a separate `TAG` and do not reuse it.

The **Eval agent** stage has been wired into the Feature API and coordinator pipelines, see the [eval gate](agent_evaluation.md#use-in-ci).

### No staging environment (decision)

No separate test environment with an approval step before release: too costly for the EC2 machine and node group, so the
system diagram draws Docker build → Deploy to EC2 (D6) / Deploy to EKS directly. Starting a deploy job by hand is the
approval; see [the diagram notes](../diagrams/README.md).

### Commit → tests (job `ci`)

Diagram D1 → D2: a push to `main` runs the tests in Jenkins. Job `ci` ([`ci.Jenkinsfile`](../../infra/jenkins/ci.Jenkinsfile))
polls the repo every 5 minutes (`pollSCM H/5`, `jenkins.yaml`) and runs uv sync, ruff, `check-registry`, pytest and a
mutation test on every `serving/` module (killed > 80%; `scripts/evidence/run_changed_mutation.py --all`). It never builds or
deploys itself. Once green, its last stage `Trigger CD` (D4) lists the files changed since the last green `ci`
(`GIT_PREVIOUS_SUCCESSFUL_COMMIT`), maps them to deploy jobs with
[`scripts/shared/cd_targets.py`](../../scripts/shared/cd_targets.py) and starts those jobs without parameters (defaults from
`PLATFORM_TARGET`). `docs/`, `tests/`, shared code such as `scripts/common.py` and `ml/` start nothing; `return-risk` is
not in the table (release-watch starts it). The first green build has nothing to compare against and starts nothing. On EC2, every job clones the public GitHub
repo (`CI_GIT_REMOTE`), replacing the hand-copied `out/platform.bundle`; in the Compose dev setup the mounted repo stays the remote.
Polling, not a webhook: Jenkins listens on loopback behind SSM, GitHub cannot reach it. Jenkins is the only CI runner.

### Releases outside git (job `release-watch`)

Diagram D10 and D14. Job `release-watch` ([`release-watch.Jenkinsfile`](../../infra/jenkins/release-watch.Jenkinsfile),
cron `H/15` in `jenkins.yaml`) runs [`scripts/shared/release_watch.py`](../../scripts/shared/release_watch.py) every 15 minutes:

- MLflow: a `challenger` no `return-risk` build has started on ⇒ starts `return-risk` without waiting for it.
  `return-risk` tags the version `cd_build=<build>` as it starts, so each challenger is started once, whatever the outcome
  (approved, rejected, timed out, failed). To retry, run the job by hand or train a new version.
- Langfuse: an agent's `production` prompt text differs from the ConfigMap `kagent/agent-prompts` ⇒ starts
  `feature-api-agents` (data-agent, model-agent) or `coordinator` and waits for it, so the next run does not queue it again.
  When that job fails after deploying the new prompt, it publishes the previous text again as a new `production` version
  (`sync_agent_prompts.py --revert`). Langfuse 2.95 has no API to move a label back to an old version (checked: `PATCH
  .../versions/N` answers 404). The texts then match, so the failed prompt does not start the job again.

Polling, not webhooks: MLflow 3.17 sends `model_version_alias.created` for every alias (including the `production` that
`return-risk` itself sets), blocks private IPs by default, and Jenkins needs a login on loopback; Langfuse 2.x sends no
webhooks. If MLflow or Langfuse cannot be read, the other is still checked and the build is UNSTABLE.

### Compose deploys roll back (rag-pipeline, stream-features)

Diagram "Deploy to EC2 · Docker Compose · rolls back if a check fails". The deploy commands and their checks are defined
once at the top of each Jenkinsfile (`DEPLOY_SH`, `CHECK_SH` / `VERIFY_SH`) and run by the stages and by the rollback.

- A release that passes every check is copied to `out/ci-compose-images.good.yaml` (stage **Keep as last good**, last).
- A failure **after Deploy started** copies that file back, redeploys it (images by immutable git-SHA tag) and re-runs the
  check; the build stays red. A failure before Deploy changes nothing. With no good release yet (first deploy), the job says
  so and the failed release keeps running.
- `.env` is removed in `post { cleanup }`, which runs after `failure`; in `always` it would be gone before the rollback.
- Limits: the last-good file lives in the Jenkins workspace (lost if the workspace is wiped). In rag-pipeline the DAG code
  is bind-mounted from the workspace (gap D2), so a rollback restores the Airflow image, not `dags/`; a failed `ml_rag_ingest`
  run's partial writes are not undone. Checked: Groovy parse of every Jenkinsfile, `VERIFY_SH` run with fake
  curl/compose (`tests/unit/test_registry_cicd.py`); not run on Jenkins yet.

### return-risk model approval

[`return-risk.Jenkinsfile`](../../infra/jenkins/return-risk.Jenkinsfile) is the diagram's D12 → D11 → D9: Show challenger → Approve (D12) →
Promote (D11) → Deploy model (D9), with [`scripts/ml/promote_return_risk.py`](../../scripts/ml/promote_return_risk.py).

- **Show challenger** prints the challenger's metrics next to the champion's (same test set): PR-AUC of both, the bootstrap lower
  bound of the gain (`gain_lower_champion`) and `beats_champion` (1.0/0.0). The gate stays `beats_baseline`: a challenger that does
  not beat production can still be approved, the approver decides. It warns when the champion it was scored against is no longer `production`.
- **Approve** is a Jenkins `input`, up to 24 h. It runs with no agent so it does not hold the only executor; the approver's id is recorded.
- **Promote** re-checks that the shown version is still the challenger (a training run during the wait must not slip through),
  then tags `approved_by` / `approved_at` / `previous_production` and moves alias `production`.
- **Deploy model** runs `deploy_return_risk`, which reads the alias. This job is the only writer of `production` and
  `disableConcurrentBuilds` keeps it single, so the alias read here is the version just approved.

Rollback: the deploy checks that every predictor pod runs the new image (model baked in) and that one `/predict` answers with that
version; if not, `promote_return_risk rollback` moves `production` back to `previous_production` and that model is deployed again.
Limits: any logged-in Jenkins user may approve (`loggedInUsersCanDoAnything`). Not run on Jenkins yet: structure checked by `tests/unit/test_registry_cicd.py`.
If the score is below the threshold or there is no data to score, the build is red and the previous agents and prompts are put back.
Dev setup record: **no evidence yet of a real Jenkins run** for the new registry/eval gate changes.
This state has been superseded by the AWS results below.

</details>

[Section index](README.md) · [Main index](../README.md)
