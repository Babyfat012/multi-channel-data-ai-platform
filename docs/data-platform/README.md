# Data Platform on AWS

This section describes the Data Platform component by component, based only on real deployments on AWS.

Infrastructure:
- The Data Platform runs with Docker Compose on a single EC2 instance; data is stored in S3.
- The ML Platform and LLM Platform run on the EKS cluster `platform-apps`; MLflow, Jenkins and Vault run on EC2.

Each result states which environment it ran in and what limitations remain. A result only proves that the run happened; it does not mean the service is still running.

![AWS deployment architecture](../diagrams/architecture-data.png)

## Data scale

One generator run on AWS feeds every stage below; numbers come from the AWS run of 2026-10-27 to 2026-10-29.

| Stage | Data processed | Source |
|---|---|---|
| Raw sources (S3 + PostgreSQL) | **141.8 GB** raw on S3, five Channels, 180 days. The "100 GB" mark is Amazon + Walmart + SKU = 100,012,790,412 bytes | [AWS receipt](../evidence/aws/data-platform-aws-20261027.json) |
| Bronze (DP1) | Amazon 108,248,563 Orders, Walmart 10,949,058 Orders | [Orchestration](../data-platform/pipeline_orchestration.md#on-aws) |
| Silver / Gold (DP2) | **227,200,303 Order Lines**: Amazon 153,849,901 · TikTok Shop 33,338,110 · Shopify 17,782,786 · Walmart 15,562,675 · Shopee 6,666,831 | [Orchestration](../data-platform/pipeline_orchestration.md#on-aws) |
| Features / labels (DP3) | 227,200,303 feature rows; 179,436,428 labeled Order Lines | [Governance](../data-platform/data_governance.md#on-aws) |
| Model training (Kubeflow) | 2‰ sample of labeled lines = **359,457 rows** (1% ran out of memory) | [Training](../ml-llm-platform/training_pipeline.md#on-aws) |
| Warehouse (DP4) | Last 30 days, five Channels: 37,045,741 rows, 5,513 MB | [Storage](../data-platform/data_storage.md#on-aws) |

## Page index

| Docs / evidence | Results and limitations |
|---|---|
| [Docker / Compose](docker.md) | Image measured on EC2: reduced from 2.4 GB to 698 MB, still with all 27 packages. |
| [Data Generator](data_generator.md) | Size measurements, batch data generation profiles, and the manifest (a file recording the configuration and counts) of the Stream on AWS. |
| [Processing Jobs](processing_jobs.md) | A Stream with real late-arriving messages. Four Flink jobs running continuously in the RUNNING state. The Spark UI on AWS shows the Union step (merging two schemas) and the Window dedup step (removing duplicates) of the Silver layer. |
| [Data Storage](data_storage.md) | Measurements from rewriting partitions and EXPLAIN output. Limitation: rerunning DP1 brings the table back to daily partitioning. |
| [Pipeline Orchestration](pipeline_orchestration.md) | Screenshots of the DAG graph, logs of the ingest/validate steps, and run IDs on AWS. |
| [Data Governance](data_governance.md) | Lineage (data flow between tables) and assertions (data-checking rules) on AWS; lineage is published from pipeline metadata. |
| [Schema Design](schema_design.md) | Zones, DESCRIBE output, and an ERD (relationship diagram) between dim and fact tables: one drawn with dbdiagram and one DBeaver screenshot with connecting lines, captured on Trino on AWS. |
| [Novel ideas: Trino federation and WAL CDC](trino_federation_and_cdc.md) | A federation query (one SQL statement reading several sources) and a CDC test covering all three change types create/update/delete (c/u/d). CDC under load has not been measured yet. |

Each page has code/config, results and screenshots with explanations. The status of each capability and the parts still missing AWS evidence are in [AWS validation status](../shared/aws_validation.md).

## Deployment and verification

[Cloud setup](../shared/cloud_setup.md) · [AWS runbook](../shared/aws_deploy.md) · [IaC](../ml-llm-platform/iac.md).

[AWS evidence matrix](evidence.md).

[Technical reference](reference/README.md) · [Main index](../README.md).
