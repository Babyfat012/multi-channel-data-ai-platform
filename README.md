# Multi-channel Data & AI Platform

A data and AI platform for a Seller selling on Amazon, TikTok Shop, Shopify, Walmart and Shopee. The system normalizes multi-Channel data, predicts the Return or Refund risk of each Order Line, and provides an agent that answers questions with data. All data is synthetic.

## Contents

- [What does the platform provide?](#what-does-the-platform-provide)
- [Business problem](#business-problem)
- [Data scale](#data-scale)
- [Architecture](#architecture)
- [Getting started](#getting-started)
- [Documentation](#documentation)
- [Repository layout](#repository-layout)
- [Development and contributing](#development-and-contributing)
- [Validation results and limitations](#validation-results-and-limitations)
- [Known limitations](#known-limitations)
- [License](#license)

## What does the platform provide?

| Part | Function | Main technologies | Guide |
|---|---|---|---|
| **Data Platform** | Sources → Bronze / Silver / Gold → warehouse; batch, streaming, orchestration and governance | Spark, Kafka, Flink, Debezium, Iceberg, Lakekeeper, PostgreSQL, Trino, Airflow, DataHub | [Data Platform](docs/data-platform/README.md) |
| **ML Platform** | Feature store, training, model registry, serving and drift monitoring | Feast, Redis, LightGBM, Kubeflow Pipelines, MLflow, KServe, Evidently | [ML Platform](docs/ml-llm-platform/README.md) |
| **LLM Platform** | LLM inference, RAG, agents, gateway and answer evaluation | llama.cpp + llm-d EPP, pgvector, agentgateway, kagent, Langfuse, KEDA | [LLM Platform](docs/ml-llm-platform/README.md) |

On AWS: the Data Platform runs on one EC2 instance (Docker Compose) with data in S3; the ML Platform and LLM Platform run on EKS. Infrastructure is built with Terraform, and EC2 is configured with Ansible.

## Business problem

A Seller sells on seven Storefronts: Amazon US/UK/DE, TikTok Shop US, Shopify, Walmart US and Shopee VN. Each Channel exports data in its own schema; the system consolidates it into a Bronze / Silver / Gold lakehouse and then builds features for the problem:

> Will this Order Line be Returned or Refunded within 30 days of delivery?

The agent retrieves features, calls the prediction model and looks up the return policy through MCP. Details: [business domain](docs/shared/domain.md) and [terminology](docs/shared/terminology.md).

## Data scale

One generator run on AWS feeds every stage below; numbers come from the AWS run of 2026-10-27 to 2026-10-29.

| Stage | Data processed | Source |
|---|---|---|
| Raw sources (S3 + PostgreSQL) | **141.8 GB** raw on S3, five Channels, 180 days. The "100 GB" mark is Amazon + Walmart + SKU = 100,012,790,412 bytes | [AWS receipt](docs/evidence/aws/data-platform-aws-20261027.json) |
| Bronze (DP1) | Amazon 108,248,563 Orders, Walmart 10,949,058 Orders | [Orchestration](docs/data-platform/pipeline_orchestration.md#on-aws) |
| Silver / Gold (DP2) | **227,200,303 Order Lines**: Amazon 153,849,901 · TikTok Shop 33,338,110 · Shopify 17,782,786 · Walmart 15,562,675 · Shopee 6,666,831 | [Orchestration](docs/data-platform/pipeline_orchestration.md#on-aws) |
| Features / labels (DP3) | 227,200,303 feature rows; 179,436,428 labeled Order Lines | [Governance](docs/data-platform/data_governance.md#on-aws) |
| Model training (Kubeflow) | 2‰ sample of labeled lines = **359,457 rows** (1% ran out of memory) | [Training](docs/ml-llm-platform/training_pipeline.md#on-aws) |
| Warehouse (DP4) | Last 30 days, five Channels: 37,045,741 rows, 5,513 MB | [Storage](docs/data-platform/data_storage.md#on-aws) |

## Architecture

Three diagrams cover Data + ML (sources through training and prediction), ML + LLM (chat, agents, tools and their feature, policy and model inputs), and CI/CD jobs with their steps.
Each diagram includes the components needed to follow its flows independently. Shared components appear in both platform diagrams; EC2, AWS managed services and EKS frames show where they run.
Click a picture for the full-size PNG. All marketplace source data is simulated.

**Data + ML** (EC2 + S3 + EKS)

[![Data + ML architecture](docs/diagrams/architecture-data.png?v=2026-12-01)](docs/diagrams/architecture-data.png)

**ML + LLM** (EC2 + S3 + EKS)

[![ML + LLM architecture](docs/diagrams/architecture-ml-llm.png)](docs/diagrams/architecture-ml-llm.png)

**CI/CD** (Jenkins + Vault on EC2)

[![CI/CD architecture](docs/diagrams/architecture-cicd.png)](docs/diagrams/architecture-cicd.png)

[Blocks mapped to configuration and docs](docs/diagrams/README.md)

How to read it: each arrow shows the way the data moves, its colour is the business flow, and its number gives the order inside that flow —
(B) batch, (S) CDC + streaming, (M) features + training, (R) return-policy RAG, (A) prediction API call, (C) AI chat, (K) control, (O) observability, (D) CI/CD.
A red "security" tag marks a security control. Grey dashed strips are pipelines and their steps.

The diagram shows the target operating model: pipelines run on schedules and a newly trained model is registered as a challenger that an ML engineer approves.
In the current code `dp_nightly` runs the chain at 01:00 once unpaused (it starts paused), and training sets only the `challenger` alias; a person approves `production` in the Jenkins `return-risk` job.
Deployment evidence is in [AWS validation](docs/shared/aws_validation.md).

The diagrams below zoom in on the three main flows of the system diagram.

### Data flow: sources → lakehouse → warehouse

Batch (B), CDC (S) and streaming on the EC2 data platform. Airflow runs DP1–DP4; Lakekeeper is the Iceberg catalog over S3.

```mermaid
flowchart LR
    GEN["Source generator<br/>Amazon · TikTok · Shopify · Shopee"] -->|JSONL| RAW[("S3 raw files")]
    GEN --> WDB[("Walmart order DB<br/>PostgreSQL")]
    GEN -->|live events| KAFKA[["Kafka"]]
    WDB -->|WAL| DBZ["Debezium"] --> KAFKA

    subgraph LH["S3 lakehouse · Iceberg"]
        BRONZE[("Bronze")] --> SILVER[("Silver<br/>dedup · SCD2")] --> GOLD[("Gold<br/>labels · features")]
    end

    RAW -->|"DP1 · Spark"| BRONZE
    KAFKA --> FLINK["Flink · always on<br/>dedup · CDC · late arrival · windows"]
    FLINK -->|"status events + Walmart CDC"| BRONZE
    GOLD -->|"DP4"| WH[("PostgreSQL warehouse<br/>dim / fact")]
    TRINO["Trino"] -.->|federated SQL| GOLD
    TRINO -.-> WH
    DATAHUB["DataHub"] -.->|lineage · assertions| LH
```

### ML flow: features → training → serving

Features (M) and prediction (A). A trained model becomes a challenger; the Jenkins `return-risk` pipeline promotes it to `production`.

```mermaid
flowchart LR
    GOLD[("Gold tables")] -->|"Airflow · Feast materialize"| OFF[("Offline store<br/>S3")]
    GOLD --> ON[("Online store<br/>Redis")]
    KAFKA[["Kafka returns"]] -->|"PyFlink · 24h counts"| ON
    KAFKA --> OFF

    subgraph KFP["Kubeflow · return-risk-training"]
        direction LR
        L["Load features<br/>PIT join"] --> S["Split by date"] --> T["Train LightGBM"] --> E["Evaluate<br/>vs baseline"]
    end

    OFF --> L
    E -->|register challenger| MLF[("MLflow registry")]
    MLF -->|"approve → production"| KS["KServe return-risk"]
    ON -->|read features| KS
    CLIENT(["Seller / API client"]) -->|"/predict"| KS
    MON["Evidently drift · daily"] -.->|drift → retrain| KFP
```

### AI chat: one question through the agents

AI chat (C), RAG (R) and the tool calls behind it. The agents never touch data stores directly: every tool goes through the MCP server and the APIs.

```mermaid
sequenceDiagram
    actor U as Seller
    participant UI as Chat UI (NGINX, basic auth)
    participant GW as agentgateway
    participant CO as Coordinator agent
    participant AG as Data / Model agent
    participant LLM as llama.cpp Qwen via llm-d EPP (A/B)
    participant MCP as MCP server
    participant API as Feature API · Policy API · KServe

    U->>UI: question
    UI->>GW: forward (API key, PII mask)
    GW->>CO: route to coordinator
    CO->>LLM: plan (via gateway)
    CO->>AG: sub-task (A2A via gateway)
    AG->>LLM: pick a tool (via gateway)
    AG->>MCP: tool call (via gateway)
    MCP->>API: features / policy chunks (pgvector) / predict
    API-->>MCP: data
    MCP-->>AG: tool result
    AG-->>CO: answer to sub-task
    CO->>LLM: write final answer
    CO-->>U: answer
```

### Component diagrams: inside each service

The system diagram draws one box per service. Each diagram below opens one service and shows its parts, where every input comes from and where every output goes. Arrows follow the same codes and colours.

| Service | What the diagram shows |
|---|---|
| [Airflow](docs/diagrams/components/airflow.png) | Scheduler, LocalExecutor, Spark driver and feast-venv in one container; what each job reads and writes |
| [Spark jobs](docs/diagrams/components/spark.png) | Standalone cluster; bronze → silver → gold → warehouse, Feast Parquet export, Iceberg maintenance |
| [Kafka + Debezium + Flink](docs/diagrams/components/streaming.png) | Topics, WAL CDC, the two Flink clusters, return-event replay from Gold |
| [Lakehouse](docs/diagrams/components/lakehouse.png) | S3 buckets and prefixes, Lakekeeper catalog, Trino; who writes each prefix |
| [DataHub](docs/diagrams/components/datahub.png) | Push-only metadata: Airflow logs → evidence manifest → publish scripts → GMS |
| [Feature store (Feast)](docs/diagrams/components/feast.png) | `platform` (Redis, A/B batch slots) and `platform_rag` (pgvector) projects |
| [Serving](docs/diagrams/components/serving.png) | NGINX, feature-api, policy-api, mcp-server, KServe and where it loads the model; KEDA |
| [Training + drift](docs/diagrams/components/training.png) | Kubeflow training and drift pipelines, MLflow aliases, Jenkins approval and deploy |
| [Agents](docs/diagrams/components/agents.png) | kagent agents, agentgateway guardrails, LLM and agent A/B, prompts from Langfuse |
| [Agent Substrate](docs/diagrams/components/substrate.png) | SandboxAgents in gVisor, snapshot and restore |
| [Ingress + TLS](docs/diagrams/components/ingress.png) | NLB, NGINX, cert-manager, basic auth from Vault |
| [Observability](docs/diagrams/components/observability.png) | Prometheus, Fluent Bit + Loki, Jaeger, Grafana, KEDA |
| [CI/CD](docs/diagrams/components/cicd.png) | Jenkins pipeline, Vault, ECR, Terraform, Ansible |

## Getting started

Requirements: Python 3.12+, `uv`, Docker Engine and Docker Compose v2. Run commands from the repository root.
Kubernetes is used for ML/LLM; the AWS deployment uses EKS `platform-apps`.

Start deploying from [Cloud setup](docs/shared/cloud_setup.md), then follow the [AWS runbook](docs/shared/aws_deploy.md) and [IaC](docs/ml-llm-platform/iac.md). Results so far and open items are in the [AWS validation status](docs/shared/aws_validation.md).

<details>
<summary>Set up local data sources for development</summary>

The development environment uses Docker Compose, and kind for Kubernetes.

```bash
cp .env.example .env          # set passwords and ports for your environment
uv sync --frozen
docker compose up -d --build
docker compose wait generator-load
```

This step builds the synthetic data sources with MinIO and PostgreSQL. Processing, ML and Agent services are enabled
per profile and have their own guides; see [Docker Compose](docs/data-platform/docker.md).

</details>

### Choose what to deploy

| Goal | Guide |
|---|---|
| Batch/stream processing, lakehouse and warehouse | [Data Platform](docs/data-platform/README.md) |
| Feature store, training and model serving | [ML Platform](docs/ml-llm-platform/README.md) |
| LLM inference, RAG and Agents | [LLM Platform](docs/ml-llm-platform/README.md) |
| AWS infrastructure and service configuration | [Cloud setup](docs/shared/cloud_setup.md), [AWS runbook](docs/shared/aws_deploy.md), [IaC](docs/ml-llm-platform/iac.md) |

## Documentation

The documentation follows the AWS deployments; each page has code/config, results and screenshot evidence.

| Part | Content | Docs |
|---|---|---|
| Data Platform | Generator, Spark/Flink, storage, orchestration, governance, schema, Trino federation and WAL CDC | [Data Platform](docs/data-platform/README.md) |
| ML/LLM Platform | LLM/Agent, RAG, Feature Store, training/serving, CI/CD, IaC and observability | [ML / LLM Platform](docs/ml-llm-platform/README.md) |
| Shared | Domain, AWS setup/runbook, architecture decisions and code conventions | [Shared](docs/shared/README.md) |
| Validation | AWS evidence and open gaps | [AWS validation status](docs/shared/aws_validation.md) |

**Novel ideas** (tools and techniques beyond the course):

| Platform | Novel idea 1 | Novel idea 2 |
|---|---|---|
| Data Platform | [Trino federation](docs/data-platform/trino_federation_and_cdc.md): one SQL over Iceberg on S3 and PostgreSQL | [WAL CDC with Debezium](docs/data-platform/trino_federation_and_cdc.md): every create/update/delete through Kafka |
| ML/LLM Platform | [Agent eval harness](docs/ml-llm-platform/agent_evaluation.md): scores agent answers and gates the agent CI/CD | [Drift monitoring](docs/ml-llm-platform/drift_monitoring.md): per-Channel drift with Evidently |

[Full documentation index](docs/README.md).

## Repository layout

Top-level folders grouped by platform. Python packages keep their names (they are imported by that name), so the grouping lives in this table and in a one-line `README.md` inside each folder.

| Group | Folder | What it holds |
|---|---|---|
| **Data Platform** | `data_generator/` | Synthetic data for five Channels (skew, schema evolution, duplicates, late arrival) |
| | `configs/` | Generator data profiles (small → 100 GB), Iceberg maintenance config |
| | `contracts/` | Data contracts and per-Channel schemas |
| | `spark_jobs/` | Spark batch: Bronze, Silver, Gold, CDC, Iceberg maintenance |
| | `flink_jobs/` | Flink streaming: late arrival, dedup, windows, 24h features |
| | `trino/` | Trino catalogs (local, AWS) and the SQL queries run through Trino (`trino/queries/`) |
| | `dags/` | Airflow pipelines DP1–DP4, feature materialization, RAG |
| **ML Platform** | `feature_store/` | Feast: feature views, TTL, stream push to offline/online stores |
| | `ml/` | Training (Kubeflow), evaluation, drift (Evidently), KServe predictor |
| | `serving/` | Serving layer: Feature API, Policy API (FastAPI) and the MCP server agents call; the model predictor itself is `ml/serve.py` on KServe |
| **LLM Platform** | `rag/` | Document chunking, embedding and retrieval |
| **Infrastructure** | `infra/docker/` | All Dockerfiles (the generator image is `infra/docker/Dockerfile`) |
| | `infra/aws/` | Terraform (EC2, S3, ECR, EKS) and Ansible roles for EC2 |
| | `infra/k8s/`, `infra/helm/` | Kubernetes manifests and the serving-api Helm chart (Feature API, Policy API, MCP server) |
| | `infra/jenkins/` | Jenkinsfiles and Jenkins configuration (JCasC) |
| | `docker-compose*.yml` | Compose stacks; kept at the root so `docker compose` finds them |
| **Scripts** | `scripts/data/` | Set up and run the Data Platform (Airflow, Lakekeeper, Debezium) |
| | `scripts/ml/` | Deploy and run the ML Platform (KServe, serving API, Redis, training, stream features) |
| | `scripts/llm/` | Deploy the LLM Platform (agents, agentgateway, Langfuse, agentregistry, Substrate) |
| | `scripts/shared/` | Shared: kind registry, images, ingress, TLS, Vault, Jenkins, observability, EKS access |
| | `scripts/evidence/` | Collect evidence from real runs |
| **Quality & docs** | `tests/` | Unit, Spark, Flink tests and test harnesses |
| | `notebooks/` | Analysis notebooks (executed, with output) |
| | `docs/` | Documentation: `data-platform/`, `ml-llm-platform/`, `shared/`, `diagrams/`, `evidence/` |

Script file names say what they do: `setup_*` installs once, `deploy_*` deploys or updates, `run_*` runs a job.

## Development and contributing

Read the [code conventions](docs/shared/code_style.md), the [glossary](GLOSSARY.md) and the docs for the component you are changing.
When submitting a change, describe the problem, the behavior after the fix and how you verified it; update related docs if usage changes.

```bash
uv sync --frozen
uv run pytest -q
uv run ruff format --check .
uv run ruff check .
```

These commands check the Python code and the default test suite. Instructions for testing Spark, the Web API and each service
are in the component docs.

## Validation results and limitations

The project uses synthetic data; measurements are tied to the environment, configuration and data scope of each run.
Run IDs and artifacts are kept in the validation docs to distinguish local results from AWS results.

- [Data Platform — evidence and limitations](docs/data-platform/evidence.md).
- [ML/LLM Platform — evidence and links to AWS results](docs/shared/aws_validation.md).
- [Validation status](docs/shared/aws_validation.md), including open items and weaknesses of the evidence.

## Known limitations

- [Agent eval](docs/ml-llm-platform/agent_evaluation.md): on EKS (Jenkins `feature-api-agents` #13) the Data Agent scores 12/12 and Model Agent predict 12/12, but **Model Agent policy (RAG) scores 3/5, below the 0.95 threshold, so the build is red**: Qwen 1.5B sometimes writes the tool call as text instead of actually calling the tool; calling the tool directly through MCP still returns chunks. The 12-SKU set has `labeled_count_90d` below 7 digits; the `phoneNumber` response mask hides 7-digit counts, which limits the top-seller turn to 9/12. The fix is to remove `phoneNumber` from the response mask; it is pending approval because it removes one guardrail layer.
- [Sandbox Agent](docs/shared/aws_validation.md): calls the tool correctly, but the 1.5B model reads `830847` as `83,084`; the tool-call path is proven, but answer quality from a small CPU model is not guaranteed.
- [Coordinator CI](docs/ml-llm-platform/agent_evaluation.md): the eval gate passes 12/12 on AWS (Jenkins #9) but **only scores routing** (whether `data_agent`/`model_agent` is called and a final answer is given), not numbers, because the 1.5B model often drops digits when copying them. One CPU-based LLM serves every Agent, so it is slow under overlapping load ([measurements](docs/ml-llm-platform/agent_evaluation.md#coordinator-on-aws-2026-11-04)).
- [Detailed screenshots](docs/shared/aws_validation.md): Spark UI Union/Window dedup, Flink RUNNING and late arrival, DBeaver ERD, Helm rollback, and KEDA for Model Agent/Coordinator have screenshots or logs on AWS; Feature API, MCP and KServe scale 2→3→2, measured with short requests inside the cluster, not production load. MCP shares code and image with the Feature API but runs in a separate pod so it can scale and roll back independently.
- [MLflow](docs/ml-llm-platform/training_pipeline.md): has Tags/Artifacts screenshots and a SHA-256 check of train/test against the tags on AWS; the link between an MLflow run and a KFP run is based on timestamps, because the KFP run ID is not recorded in MLflow.
- [Stream features](docs/ml-llm-platform/stream_features.md): two PyFlink jobs (online → Redis, offline → Parquet on S3); `approved_returns_24h` on AWS is replayed from Gold labels: 401,129 events in, 76/76 checkpoints succeeded, and all 1,004,354 Redis rows match an independent count. The two jobs run independently, so the two stores can temporarily diverge; delivery is at-least-once, and recovery may rewrite a batch. Event time must be in the Kafka record timestamp: if the producer does not set the timestamp, the windows are wrong. The `return-risk` model on AWS was trained before the feature had history, so it does not use this feature yet.
- [Restarting EKS from 0 nodes](docs/shared/aws_deploy.md#restarting-eks-from-0-nodes): the Substrate valkey cluster keeps old pod IPs and must be re-joined with `cluster meet`; node IPs change, so Ansible must be re-run with `feast_redis` and `rag_pg`; `qwen`, scaled to 0 while idle, must be scaled back up before eval. Not automated yet. Redis and pgvector are reached through a single node IP, which changes when the node is replaced.
- [Shopee partitioning](docs/data-platform/data_storage.md): monthly partitioning is applied by a maintenance rewrite; DP1 `createOrReplace` would rewrite daily partitions, so this is not yet pipeline behavior.

## License

The project is released under the [Apache License 2.0](LICENSE).
