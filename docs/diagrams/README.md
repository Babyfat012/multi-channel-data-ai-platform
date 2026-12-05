# System architecture

[Data + ML](architecture-data.png) · [ML + LLM](architecture-ml-llm.png) · [CI/CD](architecture-cicd.png) (each has an editable `.excalidraw` next to it)

The Data + ML view follows sources through the lakehouse, features, training, model registry and prediction. The ML + LLM view follows chat through agents, LLMs and tools, including the pipelines and stores supplying features, policy text and models. Shared components appear in both views so their flows can be read independently. CI/CD has its own view. Frames retain the EC2, AWS managed services and EKS boundaries. Service internals are left to separate per-service diagrams in `components/` (listed in the [root README](../../README.md#component-diagrams-inside-each-service)). Sources are simulated.

Each box is one service (Compose container, Deployment / Pod, Job or managed service); dashed coloured frames are Kubernetes namespaces or the S3 bucket, grey dashed strips are pipelines and their steps. Each arrow shows the way the data moves (a request and its answer are two arrows); its colour is the business flow and its number, e.g. (B1), gives the order inside that flow. Dotted arrows start or control something without moving data; dashed arrows are CI/CD.

The diagram shows the target operating model: pipelines run on schedules and a new model is registered as a challenger that an ML engineer approves. In the current code the schedules exist (nightly `dp_nightly`, which first runs `dp1_walmart_cdc` beside the chain: it checks the Walmart change events are complete and applies them to `bronze.walmart_orders`, and if it fails Silver uses the last complete version; Flink streams Kafka into Bronze continuously; ML refresh on the `GOLD_LABELS` Dataset) but `dp_nightly` is paused on creation, because each run still processes the fixed window set by Variables, not a new day; the challenger → production approval is the `return-risk` Jenkins pipeline. Deployment status and evidence are in the [AWS validation status](../shared/aws_validation.md).

## Data Platform

| Group in the diagram | Function | Configuration / docs |
|---|---|---|
| Batch ingestion | Offline generator; skew, evolution, duplicates; source storage | `data_generator/`, [generator](../data-platform/data_generator.md) |
| Spark | Baseline, skew, schema evolution, dedup; pipeline integration | `spark_jobs/`, [Spark](../data-platform/processing_jobs.md) |
| Kafka / Flink | Stream to Bronze (dedup status events, Walmart CDC); live new-order counts per 5 min → PostgreSQL `ops.order_counts_window` → Grafana | `flink_jobs/lakehouse/`, `flink_jobs/ops/`, [Flink](../data-platform/processing_jobs.md) |
| Lakekeeper / S3 / Iceberg | Catalog, zones, SCD2, labels, features, compaction / partitioning | [Storage](../data-platform/data_storage.md), [Schema](../data-platform/schema_design.md) |
| PostgreSQL | Warehouse dim–fact / indexing | [Warehouse](../data-platform/data_storage.md) |
| Airflow DP1–DP4 | Ingest, validate, task dependencies, publish | `dags/`, [Airflow](../data-platform/pipeline_orchestration.md) |
| DataHub | Dataset / DataJob lineage, check results of every validate run, Bronze Data Contracts (from CI) | [DataHub](../data-platform/data_governance.md) |
| Trino | Trino federation | [Trino](../data-platform/trino_federation_and_cdc.md) |
| Debezium | WAL CDC → Kafka: Walmart's only path into Bronze (full snapshot, then every change) | [CDC](../data-platform/reference/cdc.md) |
| Infrastructure | Docker / Compose, Dockerfile optimization, Terraform / Ansible | `docker-compose.yml`, `docker-compose.aws.yml`, `infra/aws/` |

## ML + LLM Platform

| Namespace / runtime | Workload / resources | Function |
|---|---|---|
| EC2 · Airflow / stream | `ml_feature_materialize`, `ml_rag_ingest`, Kafka / Flink, 2 PyFlink stream-feature jobs (Flink ML 2.2) | Batch materialization, streaming push to online + offline, RAG pipeline / governance |
| S3 | Offline features, training_lines, registry, RAG raw / chunk / embedding, `mlflow/` model files | Offline feature store, dataset / model versioning; KServe loads the production model from `mlflow/` |
| `feature-store` | Redis | Online features (Feast online store) |
| `serving-api` | `feature-api`, `policy-api`, `mcp-server`: one image, three Helm releases, each 2–3 pods with KEDA and its own Pod Identity | Async FastAPI / Pydantic, health, one API per data owner, MCP as a client of the APIs, rolling update, autoscaling |
| `kubeflow` | KFP `return-risk-training` (weekly), `return-risk-monitor` (daily) | PIT join → split → train → evaluate → register challenger; drift vs the production model's train set → train if drift |
| EC2 · MLflow / CLI + ECR | `return-risk` registry, `scripts/ml/deploy_return_risk.py`, predictor image with the model inside | Tracking / versioning / production gate; deploy bakes the `production` model into the predictor image |
| `ml-serving` / `kserve` | `return-risk` InferenceService 2–3 pods with KEDA / KServe controller | ML inference behind public `/predict`; model baked into the image (model-inside-image), predictor validates order lines, reads Feast online, autoscaling |
| `rag` | pgvector, PVC `pgdata` | Feast vector search / top-k policy chunks |
| `llm` | `qwen` (llama.cpp × 2), `epp` (llm-d Endpoint Picker), `qwen-small` (llama.cpp, branch B) | Approximate prefix-cache-aware routing of model A, benchmark, LLM A/B — [LLM inference](../ml-llm-platform/llm_inference_platform.md) |
| `kagent` | UI, coordinator, data-agent, model-agent, ModelConfig / RemoteMCPServer | Agent tools, A2A orchestration, global model config; KEDA for data-agent / model-agent / coordinator |
| `agentgateway` | agentgateway | LLM / MCP / A2A gateway, API key / PII / A/B routing; CI applies it only when every agent/tool is registered |
| `ingress` / `cert-manager` | NGINX controller / certificate controller | NLB / HTTPS / basic auth / rate limit, API / UI / ops routes |
| `observability` / `keda` | Prometheus, Grafana, Fluent Bit / Loki, Jaeger, Langfuse / KEDA controller | Metrics / logs / traces, LLM / agent telemetry, prompt versions / production sync, autoscaling |
| `agentregistry` | Agent registry | Agent + MCP versions (tag = commit, `stable` after eval); the source of what the gateway may expose |
| `ate-system` / `kagent` | Substrate controllers / SandboxAgent + WorkerPool | Sandbox / gVisor / shared warm worker / golden snapshot |
| EC2 · Jenkins / Vault + IaC | CI pipelines, secret KV, Terraform / Ansible | Test / build / deploy / eval; coverage / EP-BVA / mutation / property-based / Locust; security |

Configuration sources: `infra/k8s/`, `infra/helm/serving-api/`, `infra/jenkins/`, `scripts/`, `ml/`, `serving/`, `rag/`, `feature_store/`.

**No staging environment (decision).** CI/CD has no separate test environment with an approval step before release: a second
Compose stack and set of EKS namespaces on an EC2 machine and node group that are already short of RAM and disk would cost out
of proportion to this project, so the diagram no longer draws one. What stands in for it: job `ci` tests every commit (D2); a green
`ci` starts the deploy jobs whose files changed (D4, `scripts/shared/cd_targets.py`); each deploy checks itself and, when a check
fails, puts back what ran before and stays red: Compose jobs redeploy the last good release; the agent jobs restore the Helm
releases, agents and prompts (and the gateway allowlist of `stable`); `return-risk` moves `production` back to
`previous_production` and deploys it; `feature-repo` applies the last good commit's definitions; `llm-serving` undoes the
llama.cpp + EPP rollout when Deploy or Smoke fails. The model has its own approval (D12 approve → D11 promote, Jenkins `return-risk`).

Current limitations: the Model Agent's RAG eval is below threshold (3/5); the Coordinator gate only scores routing; stream features use replayed data; drift sees labeled lines only, so it lags the calendar by ~30 days, and the monitor has not run on EKS yet. A/B, sandbox and DataHub are enabled by phase. See the validation status page for per-item evidence.

Open and edit `.excalidraw` files with excalidraw.com (File → Open) or the Excalidraw extension in VS Code; re-export the PNG (Export image, without the title and legend) when the diagram changes.

The diagrams below zoom in on the three main flows of the architecture diagrams.

## Data flow: sources → lakehouse → warehouse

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

## ML flow: features → training → serving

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

## AI chat: one question through the agents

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

## Component diagrams: inside each service

The system diagram draws one box per service. Each diagram below opens one service and shows its parts, where every input comes from and where every output goes. Arrows follow the same codes and colours.

| Service | What the diagram shows |
|---|---|
| [Airflow](components/airflow.png) | Scheduler, LocalExecutor, Spark driver and feast-venv in one container; what each job reads and writes |
| [Spark jobs](components/spark.png) | Standalone cluster; bronze → silver → gold → warehouse, Feast Parquet export, Iceberg maintenance |
| [Kafka + Debezium + Flink](components/streaming.png) | Topics, WAL CDC, the two Flink clusters, return-event replay from Gold |
| [Lakehouse](components/lakehouse.png) | S3 buckets and prefixes, Lakekeeper catalog, Trino; who writes each prefix |
| [DataHub](components/datahub.png) | Push-only metadata: Airflow logs → evidence manifest → publish scripts → GMS |
| [Feature store (Feast)](components/feast.png) | `platform` (Redis, A/B batch slots) and `platform_rag` (pgvector) projects |
| [Serving](components/serving.png) | NGINX, feature-api, policy-api, mcp-server, KServe and where it loads the model; KEDA |
| [Training + drift](components/training.png) | Kubeflow training and drift pipelines, MLflow aliases, Jenkins approval and deploy |
| [Agents](components/agents.png) | kagent agents, agentgateway guardrails, LLM and agent A/B, prompts from Langfuse |
| [Agent Substrate](components/substrate.png) | SandboxAgents in gVisor, snapshot and restore |
| [Ingress + TLS](components/ingress.png) | NLB, NGINX, cert-manager, basic auth from Vault |
| [Observability](components/observability.png) | Prometheus, Fluent Bit + Loki, Jaeger, Grafana, KEDA |
| [CI/CD](components/cicd.png) | Jenkins pipeline, Vault, ECR, Terraform, Ansible |
