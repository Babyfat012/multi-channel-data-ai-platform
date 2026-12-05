# Multi-channel E-commerce Data & AI Platform

A data and AI platform for a Seller on seven Storefronts across five Channels (Amazon US/UK/DE, TikTok Shop, Shopify,
Walmart, Shopee). It brings every Channel's orders into one Bronze / Silver / Gold lakehouse, predicts whether an Order
Line will be Returned or Refunded within 30 days of delivery, and gives the Seller an AI chat whose agents answer from
the same data. The data is synthetic, generated with the problems real marketplace exports have, at measured rates:
duplicates, skewed SKUs, a schema change mid-period and late events. [Business domain](docs/shared/domain.md) ·
[Architecture](docs/diagrams/README.md).

| Stage | Data processed on AWS |
|---|---|
| Raw sources (S3 + PostgreSQL) | **141.8 GB**, five Channels, 180 days ([receipt](docs/evidence/aws/data-platform-aws-20261027.json)) |
| Bronze | Amazon **108,248,563** Orders, Walmart **10,949,058** Orders ([orchestration](docs/data-platform/pipeline_orchestration.md#on-aws)) |
| Silver / Gold | **227,200,303** Order Lines across five Channels ([orchestration](docs/data-platform/pipeline_orchestration.md#on-aws)) |
| Features / labels | **227,200,303** feature rows, **179,436,428** labeled Order Lines ([governance](docs/data-platform/data_governance.md#on-aws)) |
| Model training | **359,457** labeled lines, a 2‰ sample ([training](docs/ml-llm-platform/training_pipeline.md#on-aws)) |
| Warehouse | Last 30 days: **37,045,741** rows, 5,513 MB ([storage](docs/data-platform/data_storage.md#on-aws)) |

**Where to start:** [Architecture](docs/diagrams/README.md) → [Orchestration](docs/data-platform/pipeline_orchestration.md) →
[Training](docs/ml-llm-platform/training_pipeline.md) → [Agents](docs/ml-llm-platform/agents.md) → [CI/CD](docs/ml-llm-platform/cicd.md).

## Contents

- [Data platform](#data-platform)
- [ML platform](#ml-platform)
- [LLM and agent platform](#llm-and-agent-platform)
- [Deployment and CI/CD](#deployment-and-cicd)
- [Repository layout](#repository-layout)
- [Documentation map](#documentation-map)
- [Getting started](#getting-started)

## Data platform

- **Sources:** four Channels export JSONL files to S3, Walmart keeps its orders in its own PostgreSQL, and order
  events stream through Kafka. **1.98%** of Amazon rows are duplicates, the top 1% of SKUs carry **25.58%** of Order
  Lines, and about **5%** of stream messages arrive more than an hour late. [Data generator](docs/data-platform/data_generator.md).
- **Batch lakehouse:** every night Airflow runs Spark from the sources to Bronze, Bronze to Silver (dedup, SCD2 order
  status) and Silver to Gold on Iceberg in S3, and each stage starts only after the previous one is validated. Silver
  removes **3,098,355** duplicate Amazon lines. [Orchestration](docs/data-platform/pipeline_orchestration.md) ·
  [Spark and Flink jobs](docs/data-platform/processing_jobs.md).
- **Storage:** Iceberg compaction turns **180** data files into **6** and a 30-day filter drops from **7.9 s to
  0.97 s**; the last 30 days go to a PostgreSQL warehouse through write-audit-publish.
  [Storage](docs/data-platform/data_storage.md) · [Schema](docs/data-platform/schema_design.md).
- **Streaming:** Flink runs all the time and writes order events to Bronze exactly once; TikTok's webhook retries are
  dropped (**93,554** messages in, **92,157** unique orders out). [Spark and Flink jobs](docs/data-platform/processing_jobs.md).
- **WAL CDC with Debezium (novel idea):** the pipeline never reads Walmart's database. Debezium reads its write-ahead
  log, so every create, update and delete reaches Kafka **0.3–0.7 s** after commit, and Flink lands it in Bronze.
  [CDC](docs/data-platform/trino_federation_and_cdc.md).
- **Trino federation (novel idea):** one SQL query reads Iceberg on S3 and the PostgreSQL warehouse; both return the
  same **4,517** rows and total, scanning **7.18M** rows in **15.5 s**. [Trino](docs/data-platform/trino_federation_and_cdc.md).
- **Governance:** DataHub holds lineage and each run's checks: **22** datasets, **30** jobs and **16** assertions, all
  passing. [Governance](docs/data-platform/data_governance.md).

[![Data + ML architecture: synthetic sources on the left; the EC2 Data Platform in the middle with Kafka, Debezium, Flink, Airflow + Spark, Feast loads, Trino and MLflow; the S3 lakehouse in its own column; on EKS at the right the ingress, Feature API, Kubeflow, Redis, KServe and observability; arrows numbered by flow B, S, M, A, K, O](docs/diagrams/architecture-data.png?v=2026-12-01)](docs/diagrams/architecture-data.png)

## ML platform

- **Feature store:** Feast serves two SKU features from Redis. The daily 90-day return rate is loaded into a spare
  slot and published only after every SKU reconciles; the count of approved Returns in the last 24 hours comes from
  PyFlink, where **401,129** events produced **1,004,354** Redis rows that all match an independent count.
  [Feature store](docs/ml-llm-platform/feature_store.md) · [Stream features](docs/ml-llm-platform/stream_features.md).
- **Training:** Kubeflow trains LightGBM on **359,457** labeled lines with a point-in-time feature join. A model
  becomes `challenger` only if a 1,000-resample bootstrap shows it beats the SKU-history baseline, and a person
  approves `production` in Jenkins. [Training](docs/ml-llm-platform/training_pipeline.md).
- **Serving:** KServe runs the predictor with the model built into its image and reads features from Feast; the
  Feature API answered **3,004** requests with **0** errors (`/features` takes **1.8 ms** on the server) and KEDA
  scaled it 2 → 3 → 2 pods. [Model serving](docs/ml-llm-platform/ml_inference_service.md) ·
  [Web API and MCP](docs/ml-llm-platform/web_api_mcp.md).
- **Drift monitoring (novel idea):** every day Evidently compares new labeled lines with the production model's
  training data, per Channel; a shifted batch crossed the threshold (**0.2028 > 0.2** on `seller_sku`) and a stable
  one did not (**0.0664**). Drift starts retraining. [Drift](docs/ml-llm-platform/drift_monitoring.md).

## LLM and agent platform

- **Agents:** a Coordinator splits each question between a Data Agent and a Model Agent (kagent, A2A). Their tools go
  through an MCP server to the Feature API, the Policy API and KServe, so agents never touch a data store.
  [Agents](docs/ml-llm-platform/agents.md) · [Coordinator](docs/ml-llm-platform/coordinator.md).
- **Gateway:** agentgateway checks every caller's key, allows only registered agents and tools, limits the rate,
  masks personal data and splits A/B traffic; prompts are versioned in Langfuse.
  [Gateway](docs/ml-llm-platform/agent_gateways.md) · [Registry](docs/ml-llm-platform/agent_registry.md) ·
  [A/B testing](docs/ml-llm-platform/ab_testing.md).
- **Model serving:** Qwen runs on two llama.cpp replicas behind the llm-d Endpoint Picker, which routes by prefix
  cache. [LLM inference](docs/ml-llm-platform/llm_inference_platform.md).
- **RAG:** Airflow chunks the return-policy documents, embeds them and loads them into pgvector through Feast; chunks
  no longer in the corpus are removed. [RAG pipeline](docs/ml-llm-platform/rag_pipeline.md).
- **Agent eval harness (novel idea):** every agent release answers a fixed set of questions with known answers through
  the gateway and is promoted only at **≥ 95%**; the Data Agent release passed **12/12** on EKS.
  [Agent evaluation](docs/ml-llm-platform/agent_evaluation.md).

![kagent chat on EKS: the Seller asks for the return risk of APP-00042; the Model Agent calls predict-return-risk and the Coordinator answers with the 90-day return rate and the predicted risk](docs/evidence/aws/kagent-ui-coordinator-answer-20261030.png)

A Seller's question split across the Data Agent and the Model Agent, answered from Feast and KServe on EKS.

[![ML + LLM architecture: the EC2 Data Platform and S3 on the left; on EKS, NGINX and the chat UI at the top, agentgateway in the centre in front of the Coordinator, the Data and Model agents and llama.cpp Qwen behind the llm-d Endpoint Picker; the MCP server, Feature and Policy APIs, pgvector, Redis and KServe below; arrows numbered C, R, A, K, O](docs/diagrams/architecture-ml-llm.png)](docs/diagrams/architecture-ml-llm.png)

## Deployment and CI/CD

- **Platform:** the Data Platform runs on one EC2 instance (Docker Compose) with data in S3; ML and LLM run on EKS.
  Terraform builds the infrastructure and Ansible configures EC2. Optimized images are **70.9%** smaller (2.4 GB →
  698 MB). [IaC](docs/ml-llm-platform/iac.md) · [Docker](docs/data-platform/docker.md).
- **Delivery:** every commit runs Ruff, the contract registry, pytest and a mutation gate. A green build starts only
  the **9** Jenkins jobs whose files changed, each pinned to the tested commit; each job deploys, checks the running
  service and restores the last good release on failure. [CI/CD](docs/ml-llm-platform/cicd.md).
- **Security:** secrets live in Vault and Jenkins reads them with a read-only token; every public entry point is HTTPS with a
  rate limit, and the UIs require a login. [Security](docs/ml-llm-platform/security.md) ·
  [Routing](docs/ml-llm-platform/routing_gateway.md).
- **Quality and operations:** the serving code has **96%** test coverage and **138 of 162** mutants killed;
  Prometheus, Loki, Jaeger and Grafana cover metrics, logs and traces.
  [Testing](docs/ml-llm-platform/validation_verification.md) · [Observability](docs/ml-llm-platform/observability.md).

[![CI/CD: the ci pipeline across the top; Vault, Ansible, ECR and Terraform under it; then the Jenkins jobs deploying to EC2 on the left and to EKS on the right, each ending in a check that keeps the release or rolls it back; steps numbered D1 to D14](docs/diagrams/architecture-cicd.png)](docs/diagrams/architecture-cicd.png)

## Repository layout

| Path | Contents |
|---|---|
| `data_generator/`, `configs/`, `contracts/` | Synthetic sources for five Channels, data profiles, data contracts |
| `spark_jobs/`, `flink_jobs/`, `trino/` | Spark batch, Flink streaming, Trino catalogs and queries |
| `dags/` | Airflow pipelines: lakehouse, warehouse, feature refresh, RAG |
| `feature_store/`, `ml/` | Feast definitions and publishing; training, drift, KServe predictor |
| `serving/`, `rag/` | Feature API, Policy API, MCP server; RAG chunking and loading |
| `infra/` | Dockerfiles, Terraform + Ansible, Kubernetes manifests, Helm chart, Jenkins |
| `scripts/` | Setup, deploy and run scripts per platform, evidence collection |
| `tests/`, `notebooks/` | Unit, Spark and Flink tests; analysis notebooks |
| `docs/` | Documentation, diagrams and evidence |

## Documentation map

| Section | Pages |
|---|---|
| Overview | [Architecture](docs/diagrams/README.md) · [Domain](docs/shared/domain.md) · [Terminology](docs/shared/terminology.md) · [Glossary](GLOSSARY.md) · [Decisions](docs/shared/architecture_decisions.md) |
| Data platform | [Generator](docs/data-platform/data_generator.md) · [Jobs](docs/data-platform/processing_jobs.md) · [Storage](docs/data-platform/data_storage.md) · [Schema](docs/data-platform/schema_design.md) · [Orchestration](docs/data-platform/pipeline_orchestration.md) · [Governance](docs/data-platform/data_governance.md) · [Trino and CDC](docs/data-platform/trino_federation_and_cdc.md) · [Docker](docs/data-platform/docker.md) |
| ML platform | [Feature store](docs/ml-llm-platform/feature_store.md) · [Stream features](docs/ml-llm-platform/stream_features.md) · [Training](docs/ml-llm-platform/training_pipeline.md) · [Serving](docs/ml-llm-platform/ml_inference_service.md) · [Drift](docs/ml-llm-platform/drift_monitoring.md) |
| LLM platform | [LLM inference](docs/ml-llm-platform/llm_inference_platform.md) · [RAG](docs/ml-llm-platform/rag_pipeline.md) · [Agents](docs/ml-llm-platform/agents.md) · [Gateway](docs/ml-llm-platform/agent_gateways.md) · [A/B testing](docs/ml-llm-platform/ab_testing.md) · [Agent evaluation](docs/ml-llm-platform/agent_evaluation.md) |
| Operations | [CI/CD](docs/ml-llm-platform/cicd.md) · [IaC](docs/ml-llm-platform/iac.md) · [Security](docs/ml-llm-platform/security.md) · [Observability](docs/ml-llm-platform/observability.md) · [Cloud setup](docs/shared/cloud_setup.md) · [AWS runbook](docs/shared/aws_deploy.md) |
| Evidence | [AWS validation](docs/shared/aws_validation.md) · [Data Platform evidence](docs/data-platform/evidence.md) · [Testing](docs/ml-llm-platform/validation_verification.md) |

## Getting started

Needs Python 3.12+, `uv`, Docker Engine and Docker Compose v2. Locally this builds the synthetic sources on MinIO and
PostgreSQL; each platform then starts its own Compose profile ([Docker Compose](docs/data-platform/docker.md)).

```bash
cp .env.example .env          # passwords and ports for your machine
uv sync --frozen
docker compose up -d --build
docker compose wait generator-load
```

Check the code with `uv run pytest -q`, `uv run ruff format --check .` and `uv run ruff check .`. To deploy on AWS,
start from [Cloud setup](docs/shared/cloud_setup.md), then the [AWS runbook](docs/shared/aws_deploy.md).

Released under the [Apache License 2.0](LICENSE).
