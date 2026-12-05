# Data Pipeline Orchestration on AWS

This page covers how Airflow orchestrates the ingest and validate steps of the lakehouse DAGs:
- **DP1**: sources to Bronze.
- **DP2**: Bronze to Silver, then Gold and SCD2.
- **DP4**: Gold to the PostgreSQL warehouse.
- **DP3**: Gold to offline features, and Gold to the return label set.

Code / configuration: [DP1](../../dags/dp1_bronze.py), [DP2](../../dags/dp2_silver.py), [DP3 features](../../dags/dp3_features.py), [DP4](../../dags/dp4_warehouse.py), [DP3 labels](../../dags/dp3_return_labels.py).

The results below come from runs on AWS. They prove that those runs happened; they do not mean the services are still running.

## Schedules (diagram)

| Diagram | DAG | Trigger |
|---|---|---|
| Build the order lakehouse · every night (first step "Check contracts": dp1 validate tasks, [sim-native-v1](reference/data_contracts.md#bronze-contracts-dp1--dp2-sim-native-v1)) | [`dp_nightly`](../../dags/dp_nightly.py) → `dp1_bronze` → `dp2_silver` → `dp3_features` → `dp4_warehouse` → `dp3_return_labels` | 01:00 Vietnam time (18:00 UTC), **paused on creation** |
| Walmart CDC · nightly, beside the build | [`dp1_walmart_cdc`](../../dags/dp1_walmart_cdc.py): check every change is in Bronze → apply to `bronze.walmart_orders` ([CDC](reference/cdc.md)) | triggered first by `dp_nightly`, with no edge to its chain |
| Stream to Bronze · always on | not an Airflow DAG: Flink job `lakehouse-bronze-streams` ([`bronze_streams.sql`](../../flink_jobs/lakehouse/bronze_streams.sql)) writes Amazon/TikTok status events and every Walmart change event into Bronze; `dp1_walmart_cdc` checks the events are complete and applies them to `bronze.walmart_orders` ([CDC](reference/cdc.md)) | continuous, checkpoint every minute |
| Refresh ML features · after each new Gold | [`ml_feature_materialize`](../../dags/ml_feature_materialize.py) | Dataset `GOLD_LABELS` ([`platform_datasets.py`](../../dags/platform_datasets.py)), emitted by every successful `dp3_return_labels` run, nightly or by hand |
| Index the return policy · when the policy changes | [`ml_rag_ingest`](../../dags/ml_rag_ingest.py) | Jenkins `rag-pipeline` after a commit |

- `dp_nightly` triggers each child and waits for it (`TriggerDagRunOperator`, synchronous: LocalExecutor, no triggerer);
  a failed child stops the chain.
- `dp1_walmart_cdc` is triggered first but has no edge to the chain. If it fails, `bronze.walmart_orders` keeps its
  last complete version (an Iceberg write is atomic), Silver builds from it, and the run is still marked failed so
  someone looks: one late source does not stop the other four Channels. `max_active_tasks=1` and a higher
  `priority_weight` keep it first and alone, so two Spark drivers never share the Airflow container's RAM. The children keep `schedule=None`, so each still runs by hand on its own.
- `dp3_return_labels` is last: the ML refresh it starts would otherwise run next to `dp3_features` / `dp4`, and every
  Spark driver shares the Airflow container's RAM. `dp3_features` and `dp4` read only the Gold fact.
- Why paused: each run still reads the fixed window from Variables (`platform_dp1_amazon_window_*`, `platform_ml_cutoff`),
  so a nightly run reprocesses the same data. Making each run a new simulated day (`data_interval`) is not built.
- `is_paused_upon_creation` only applies to a DAG Airflow has never seen. `ml_feature_materialize` already
  exists unpaused, so its new trigger starts as soon as the code is deployed; pause it in the UI to keep it manual.
- The hourly `dp1_cdc` DAG is gone: CDC is pushed continuously, so a scheduler only added up to an hour of delay and
  re-read the whole topic each run. Airflow keeps the completeness check and the apply step, right before Silver
  needs Walmart's rows.
- Limits: with `catchup=False`, nights when EC2 is stopped are skipped.
- Checked with Airflow 2.10.5 `DagBag`: no import errors, chain order, 18:00 UTC, Dataset wiring. Not run on AWS yet.

## On AWS

Airflow and Spark run with Docker Compose on a single EC2 instance in the Sydney region. Source data is read from S3 (raw files) and from PostgreSQL on EC2.
Run_ids and measurements are stored in two files: the [AWS receipt](../evidence/aws/data-platform-aws-20261027.json) and the
[validation manifest](../evidence/aws/datahub-validation-aws-20261029.json).

### Connections and Variables on AWS

Airflow has two places that hold configuration:
- A **Connection** holds the connection details for a service (host, port, user, password).
- A **Variable** holds a pipeline parameter, so the source, date range or target table can change without editing DAG code.

The table below describes the configuration in the repo and how the DAGs use it. It is not a screenshot of the configuration
of the AWS runs below (the real screenshots are in the "Evidence on AWS" part).

| Configuration | Role in DP1–DP3 |
|---|---|
| Connection `spark_default` | Spark-submitting tasks use `conn_id="spark_default"`; the [setup script](../../scripts/data/setup_airflow.py) sets master `spark://spark-master:7077`, deploy mode `client` |
| Connection `platform_postgres` | No nightly task reads Walmart's database any more (Walmart arrives through CDC); the Connection stays for the configuration check. The [operator](../../dags/platform_spark_operator.py) reads Connections at execution time and passes them to the job as environment variables |
| Variable `platform_spark_packages` | Selects the Spark packages to load; Compose AWS provides the value through `AIRFLOW_VAR_PLATFORM_SPARK_PACKAGES` |
| Variables `platform_dp1_amazon_source`, `platform_dp1_extra_source_root` | Point to the exports on S3; [Compose AWS](../../docker-compose.aws.yml) sets `s3a://${RAW_BUCKET}/order_snapshots/source-exports/channel=amazon/dataset=orders` and `s3a://${RAW_BUCKET}/order_snapshots/source-exports` respectively |
| Variables `platform_dp1_amazon_window_days`, `platform_dp1_amazon_window_start` | Control Amazon's date window; Compose AWS sets `window_days=0` to read the full range, instead of the 10-day trial window of the default setup script |
| Table-name Variables `platform_dp1_*_table`, `platform_dp2_*_table`, `platform_gold_fact_table`, `platform_dp3_feature_table` | Define the Bronze, Silver, Gold fact, SCD2 and feature tables; DP2 writes the Gold fact, DP3 and DP4 read it |
| Variables `platform_warehouse_name`, `platform_lakekeeper_catalog_uri` | Read by the operator at execution time and passed as `WAREHOUSE_NAME` and `LAKEKEEPER_CATALOG_URI` so Spark can reach the Iceberg catalog |

On AWS `PLATFORM_STORAGE=s3` is set, so the operator ignores the Connection `platform_minio` and the Variable
`platform_minio_internal_endpoint` (these two are only used for MinIO in the Compose dev stack).
Spark and Iceberg get temporary credentials from the EC2 IAM role through IMDSv2 (the EC2 metadata service),
per [Compose AWS](../../docker-compose.aws.yml). So no MinIO access key is needed for this S3 path.
The Connection `platform_kafka` is used by the Kafka/CDC task group, not as a source for the batch DAGs DP1–DP3 described here.

**Precedence when Airflow reads a Variable.** Airflow reads the environment variable `AIRFLOW_VAR_<UPPERCASE_NAME>` first,
and only then the value of the same name stored in the metadata DB. Consequences:
- `AIRFLOW_VAR_PLATFORM_DP1_AMAZON_WINDOW_DAYS=0` of the AWS container can override the value `10` stored by the setup script.
- Variables provided through environment variables do not show in the Admin → Variables list.
- Editing the value in the UI does not replace the value from the environment variable, because the environment variable takes precedence.

So when checking the actual configuration, look at both the Compose file and the value Airflow actually resolves.

**Evidence on AWS (Airflow on EC2, opened through the tunnel `127.0.0.1:8081`).**

Admin → Connections has two main connections, and the list does not show passwords:
- `spark_default`: type `spark`, `spark://spark-master`, port 7077.
- `platform_postgres`: type `postgres`, host `postgres`, port 5432.

![Airflow AWS Admin → Connections: spark_default, platform_postgres and other connections](../evidence/aws/airflow-admin-connections.png)

Admin → Variables has the DP1–DP3 variables (`platform_dp1_*_table`, `platform_dp2_*_table`, `platform_dp3_*`, `platform_spark_packages_aws`, `platform_warehouse_name = platform-aws`, `platform_ml_cutoff`...).

![Airflow AWS Admin → Variables (part 1): platform_dp1_*, platform_dp2_*](../evidence/aws/airflow-admin-variables-1.png)

![Airflow AWS Admin → Variables (part 2): platform_dp3_*, platform_feast_*, platform_ml_cutoff, platform_warehouse_name](../evidence/aws/airflow-admin-variables-2.png)

A real example showing that the environment variable takes precedence over the value stored in the DB:
- The UI shows `platform_feast_redis = platform-control-plane:30379`. This is an old value stored by the setup script.
- The container, however, gets `AIRFLOW_VAR_PLATFORM_FEAST_REDIS=10.42.0.208:30379` (the EKS node IP after restarting) from `.env`/Compose.
- `airflow variables get` returns this second value, i.e. the value from the environment variable:

![EC2 terminal: airflow variables get platform_feast_redis = 10.42.0.208:30379, Airflow/Spark containers Healthy](../evidence/aws/airflow-variable-feast-redis-resolved.png)

The Connection/Variable lookup check in the reference section below was run on 2026-10-15.

### DP1: sources → Bronze

**Result:** run `manual__2026-10-27T14:58:12+00:00` succeeded with all 10/10 tasks. For Amazon, the row counts at the source and in Bronze are both 108,248,563, with no invalid rows.

This run used the earlier design, where `ingest_walmart` copied Walmart over JDBC. Walmart now reaches Bronze only
through CDC ([`dp1_walmart_cdc`](../../dags/dp1_walmart_cdc.py)), and `dp1_bronze` has the other eight tasks.

Tasks of the [dp1_bronze DAG](../../dags/dp1_bronze.py) in that run:
- `ingest_amazon` reads JSONL files on S3.
- `ingest_walmart` reads from PostgreSQL over JDBC.
- `ingest_tiktok_shop`, `ingest_shopify`, `ingest_shopee` read each Channel's export files on S3.
- Each `validate_<channel>` runs right after that Channel's ingest task. It compares row counts between the source and Bronze, then checks the payload and the provenance (data origin) columns.

The Spark tasks run one after another, not in parallel, to limit how much RAM is used at once.

![Airflow DP1: list of 10 green tasks and the ingest-to-validate edges in Graph](../evidence/aws/dp1-bronze-graph-20261027.png)

![DP1 Gantt: ingest and validate pairs for the five Channels run one after another, in green](../evidence/aws/dp1-bronze-gantt-20261027.png)

![validate_amazon log: source and Bronze both 108,248,563, errors 0, DP1 Validate passed](../evidence/aws/dp1-validate-amazon-log-20261027.png)

### DP2: Bronze → Silver → Gold and SCD2

**Result:** run `manual__2026-10-27T16:05:58+00:00` succeeded with all 14/14 tasks, after rerunning the Walmart validator once.
Gold has exactly as many Order Lines as Silver, and the checks found no errors.

The [dp2_silver DAG](../../dags/dp2_silver.py) has the following components:

| Component | Role |
|---|---|
| `ingest_amazon_silver` | [Parses the old/new Amazon schema, explodes Order Lines and keeps the latest revision](../../spark_jobs/silver/build_amazon_order_snapshots.py) |
| `ingest_walmart_silver` | [Normalizes the rows of `bronze.walmart_orders` (rebuilt from CDC; a JDBC copy at the time of this run), dedups on the source key](../../spark_jobs/silver/build_walmart_order_snapshots.py) |
| `ingest_tiktok_shop_silver`, `ingest_shopify_silver`, `ingest_shopee_silver` | [Normalize and dedup each Channel's export](../../spark_jobs/silver/build_file_order_snapshots.py) |
| `validate_amazon_silver`, `validate_walmart_silver` | [Check every distinct Bronze Order reaches Silver, required columns, keys and run_id](../../spark_jobs/silver/validate_order_snapshots.py) |
| `validate_tiktok_shop_silver`, `validate_shopify_silver`, `validate_shopee_silver` | [Check Silver for each small Channel](../../spark_jobs/silver/validate_file_order_snapshots.py) |
| `build_gold_order_lines` | [Merges the five Silver tables into a shared fact](../../spark_jobs/gold/build_order_snapshot_lines.py) |
| `build_amazon_order_dim` | [Builds SCD2 versions from the Amazon Bronze snapshots](../../spark_jobs/gold/build_amazon_order_status_scd2.py) |
| `validate_amazon_order_dim` | [Checks that each Order has only one current version, valid validity intervals, and that keys from the fact point correctly to the dim](../../spark_jobs/gold/validate_amazon_order_status_scd2.py) |
| `validate_gold_order_lines` | [Compares Gold with Silver per Channel, checks errors and duplicate keys](../../spark_jobs/gold/validate_order_snapshot_lines.py) |

Numbers from the run:
- Gold and Silver both have 227,200,303 Order Lines. No invalid rows, no duplicate keys.
- Amazon SCD2 has 106,109,637 current versions and 1,062,966 historical versions. All checks found no errors.

The Gantt still shows one red bar for `validate_walmart_silver`. According to the receipt, the machine's root disk was full at that time;
after cleaning up the disk, the task was Cleared and rerun, and it PASSED.
`01:58:43` is the duration shown on the Summary page. Do not use this number as the end-to-end run time
(from the creation of the run_id until the last validate finished), because there were Clears along the way.

![DP2 Summary: Total success 1, Total Tasks 14 and the list of green Silver, Gold and SCD2 tasks](../evidence/aws/dp2-silver-summary-20261028.png)

![DP2 Gantt: validate_walmart_silver has a red attempt before the green one; Gold and SCD2 tasks completed](../evidence/aws/dp2-silver-gantt-20261028.png)

![Session Manager EC2: DP2 log showing Silver validate PASS, Gold matching per Channel and Amazon SCD2 with no errors](../evidence/aws/dp2-validate-logs-20261028.png)

### DP3: Gold → offline features

**Result:** run `manual__2026-10-28T00:05:21.167441+00:00` succeeded with all 2/2 tasks. The feature table has exactly 227,200,303 rows, the same as Gold, and every error counter is 0.

The two tasks in the [dp3_features DAG](../../dags/dp3_features.py):
- `build_return_features` calls the [build job](../../spark_jobs/gold/build_order_snapshot_return_features.py). The job only takes attributes known at the time the Order was placed.
- `validate_return_features` calls the [validator](../../spark_jobs/gold/validate_order_snapshot_return_features.py). The validator compares the key set with Gold, checks for missing or extra rows and duplicate keys, and checks `event_timestamp = created_at`.

The Gantt shows the validate step took 01:03:55, longer than the build step, because it compares row by row.
This check is not yet a full proof of the PIT join (point-in-time join: joining features exactly as of a timestamp).

![DP3 Summary: build_return_features and validate_return_features in green, Total success 1](../evidence/aws/dp3-features-summary-20261028.png)

![DP3 Gantt: validate_return_features ran for 01:03:55, longer than build_return_features](../evidence/aws/dp3-features-gantt-20261028.png)

![Session Manager EC2: fact_rows and feature_rows both 227,200,303, missing, extra and wrong_event_time all 0](../evidence/aws/dp3-validate-log-20261028.png)

<details>
<summary>Reference: design and development guide</summary>

## Verifying Connections/Variables and the Spark runtime

The DAG `platform_runtime_config_check`, run on 2026-10-15, completed **2/2
tasks success** from 14:41:51 to 14:42:02 UTC after reloading the configuration with
`python3 -m scripts.data.setup_airflow`. `airflow dags list-import-errors --output json`
returned `[]`. The [runtime manifest](../evidence/airflow-runtime-20261015.json) stores the state,
the timing of each task and two confirming log lines; it contains no credentials.

| Task | Verification result |
|---|---|
| `verify_connections_and_variables` | Looks up three Connections `platform_minio`, `platform_postgres`, `platform_kafka` and four Variables; resolves all 12 environment variables. The MinIO/PostgreSQL passwords are encrypted in the metadata DB; the Kafka demo has no password. |
| `verify_spark_runtime` | `PlatformSparkSubmitOperator` gets the configuration at runtime and submits to `spark://spark-master:7077`; Spark executes `range(3)` and returns a sum of 3. `table_writes=0`. |

![Graph checking configuration and Spark submit, two tasks success](../images/airflow/platform_runtime_config_check-graph-20261015.png)

![Runtime Grid, the 2026-10-15 run succeeded](../images/airflow/platform_runtime_config_check-grid-20261015.png)

This check confirms the lookup path and the new operator's execution; it does not rerun
DP1/DP2/DP3 or check real data connections to MinIO/Kafka. Spark uses one
worker, with no Python UDF and no table reads/writes.

To reproduce, start exactly PostgreSQL/Airflow/Spark master and one worker, load the
configuration, then trigger the DAG; neither the generator nor DataHub is needed:

```bash
env -u POSTGRES_PASSWORD docker compose --profile airflow up -d postgres airflow
env -u POSTGRES_PASSWORD docker compose --profile spark up -d spark-master spark-worker-1
env -u POSTGRES_PASSWORD python3 -m scripts.data.setup_airflow
env -u POSTGRES_PASSWORD docker compose --profile airflow exec -T airflow airflow dags list-import-errors --output json
env -u POSTGRES_PASSWORD docker compose --profile airflow exec -T airflow airflow dags trigger platform_runtime_config_check
```

`scripts/evidence/capture_airflow_runtime_evidence.py` exports the proof of the fixed
2026-10-15 run; the script stops if the run has not succeeded on both tasks.

## Purpose

DP1 consists of **Ingest** and **Validate**. The DAG
`dags/dp1_bronze.py` loads the four file Channels in eight tasks, run sequentially so two Spark drivers do not pile
onto the laptop at once:

```text
ingest_amazon → validate_amazon → ingest_tiktok_shop → validate_tiktok_shop
→ ingest_shopify → validate_shopify → ingest_shopee → validate_shopee
```

Walmart is not in this DAG: its rows come from CDC through `dp1_walmart_cdc`, which checks the change events and
applies them to `bronze.walmart_orders` ([CDC](reference/cdc.md)). `dp1_bronze` gets only Iceberg credentials.

The Ingest tasks call the Bronze job with `SparkSubmitOperator`. Spark standalone
does not support `cluster` deploy mode for Python applications, so the driver runs in the
Airflow container (`client` mode) and the executors run on two Spark workers. Airflow
uses PySpark **3.5.3**, the same version as the Spark cluster, and Java **17** for the Iceberg jar.
Airflow 2.10.5 and Spark provider 5.0.1 are pinned in `infra/docker/Dockerfile.airflow`.
This is a dev configuration on Compose; the ML Platform / LLM Platform only moved to Kubernetes later.

## What Validate checks

`spark_jobs/bronze/validate_order_snapshots.py` checks each source separately. The Walmart column describes the
earlier JDBC copy; the CDC path checks Walmart in `apply_walmart_changes` without querying PostgreSQL
([CDC](reference/cdc.md#nightly-check-then-apply)).

| Condition | Amazon | Walmart (JDBC copy) |
|---|---|---|
| Bronze table and columns exist | `payload`, `source_file`, `export_date`, `ingested_at`, `run_id` | `purchase_order_id`, `raw_payload`, `source_table`, `fetched_at`, `ingested_at`, `run_id` |
| Row count | equals the JSONL of exactly the loaded date window | equals `walmart.orders` in PostgreSQL |
| Payload | JSON has `AmazonOrderId` **or** `orderId` | JSON has `purchaseOrderId` matching the source column |
| Provenance | valid file, date, load time and `run_id` | valid source table, fetch/load time and `run_id` |

TikTok Shop, Shopify and Shopee use `spark_jobs/bronze/validate_file_order_snapshots.py` to
compare the number of JSONL responses of exactly that Channel with Bronze, and check source IDs, files, dates and
`run_id`. The small run has **1,810**, **910** and **354** responses respectively; all three
Validates succeeded.

Any failed condition makes the Validate task fail. Bronze **keeps** duplicates and both
Amazon schema forms; those two characteristics are not treated as errors. `run_id` links Bronze rows
to the Airflow run. The Amazon job rereads the source files during Validate to compare row counts; for
all 180 days, that is an extra read of about 80 GiB, so the cost needs to be measured when
moving from trial tables to real tables.

## Startup and running

Only start the services you need; `docker compose --profile airflow up -d` without service names
also pulls in the Batch generator in Compose and may regenerate the 100 GB of data.

```bash
env -u POSTGRES_PASSWORD docker compose up -d minio minio-init postgres
env -u POSTGRES_PASSWORD docker compose --profile spark up -d spark-master spark-worker-1 spark-worker-2
env -u POSTGRES_PASSWORD docker compose --profile airflow build airflow
env -u POSTGRES_PASSWORD docker compose --profile airflow up -d airflow
env -u POSTGRES_PASSWORD python3 -m scripts.data.setup_airflow
env -u POSTGRES_PASSWORD python3 -m scripts.data.setup_airflow --stage dp1-files
env -u POSTGRES_PASSWORD docker compose --profile airflow exec airflow airflow dags list-import-errors
env -u POSTGRES_PASSWORD docker compose --profile airflow exec airflow airflow dags trigger dp1_bronze
```

`POSTGRES_PASSWORD` may already be declared in the shell (for example from another working
environment); `env -u` ensures Compose takes consistent credentials from the Data & AI Platform `.env` file.

Airflow UI: `http://localhost:8081` (port configured with `AIRFLOW_WEB_PORT`).
`airflow standalone` writes the initial admin password to
`/opt/airflow/standalone_admin_password.txt` in the `airflow-data` volume; view it with:

```bash
docker compose --profile airflow exec airflow \
  sh -c 'cat /opt/airflow/standalone_admin_password.txt'
```

Do not put passwords in screenshots or docs. Capture the DAG's Graph/Grid when all eight tasks
are green, together with the logs of the Validate tasks showing source rows = Bronze rows and invalid rows = 0.
Put the screenshots in `docs/images/airflow/` and explain the measurements right below each screenshot.

## Trial tables and next steps

`python3 -m scripts.data.setup_airflow` creates the Connection `spark_default`, the shared Connections
`platform_postgres`/`platform_minio`/`platform_kafka`, and the `platform_*` Variables.
`PlatformSparkSubmitOperator` reads the needed groups from the metadata DB at runtime;
credentials are not rendered into template fields or passed in application args.
MinIO credentials go through the AWS environment variables of the driver/worker, not through
SparkConf; the Compose workers get the same key pair from `.env` so the executors can access S3.
By default Amazon loads 10 consecutive days from 2026-04-05 into `raw_amazon_orders_dp1`, so the DAG does not
replace the Bronze table used as evidence. Walmart's Bronze table is `walmart_orders`, rebuilt from CDC by
`dp1_walmart_cdc` (stage `dp1-cdc` of the setup script).
Rerunning setup resets the Connections and these Variables to trial values.
After a successful trial, change the Variables in Airflow to run the real range. Change
`platform_dp1_amazon_window_days` to `0` to select all 180 days; only switch the target table names
to the real names when the project owner decides to replace those tables.

The three new Channels read small sources from `out/channels-small/source-exports`, mounted into
Airflow and the Spark containers. Create the sources with the command in
`docs/data-platform/reference/silver_five_channels.md`, then recreate the four containers after adding the mount:

```bash
env -u POSTGRES_PASSWORD docker compose --profile spark --profile airflow up -d --no-deps airflow spark-master spark-worker-1 spark-worker-2
```

This source set is used to prove the data path;
Amazon keeps using the old large source; Walmart is whatever `walmart.orders` holds. DP2 is only complete once Gold exists; DP3
needs the offline feature table.

## The Silver stage of DP2

`dags/dp2_silver.py` uses `raw_amazon_orders_dp1` and `walmart_orders` (rebuilt from CDC) as sources and runs
sequentially:

```text
ingest_amazon_silver → validate_amazon_silver → ingest_walmart_silver → validate_walmart_silver
```

The two Ingest jobs parse Orders into Order Lines, normalize schema and status, then dedup. The job
`spark_jobs/silver/validate_order_snapshots.py` checks tables/columns, that the distinct Orders in Silver equal the distinct Orders in
Bronze (Bronze keeps duplicates, so its row count is not the Order count), that keys are not duplicated, that essential columns are not null, and that `run_id` matches the run.
The two target tables are `lakehouse.silver.stg_amazon_order_lines_dp2` and
`lakehouse.silver.stg_walmart_order_lines_dp2`.

After DP1 succeeds, load the separate Variables and run the DAG:

```bash
env -u POSTGRES_PASSWORD python3 -m scripts.data.setup_airflow --stage dp2-silver
env -u POSTGRES_PASSWORD docker compose --profile airflow exec airflow airflow dags trigger dp2_silver
```

Historical note: the run below is the **Silver stage** of the run;
DP2 now has Gold, SCD2 and Validate in the run recorded in a later section.
The condition `Order Line ≥ Order` only holds for the current generator data,
where each Order has at least one product line; it does not prove each row's transformation is correct.

The 2026-10-13 run had all four tasks `success`:

| Channel | Bronze Orders | Silver Order Lines | Invalid rows | Duplicate keys |
|---|---:|---:|---:|---:|
| Amazon | 5,827,514 | 8,314,312 | 0 | 0 |
| Walmart | 1,293,525 | 1,875,607 | 0 | 0 |

The numbers come from the logs of the two Validate tasks. This run is on the 10-day Amazon window
and the existing Walmart table, not yet the full 180 days of Amazon.

![Airflow Graph of the DP2 Silver stage, four tasks success](../images/airflow/dp2_silver-graph.png)

Graph of the 2026-10-13 run: two Silver jobs write in
order, each followed immediately by Validate. Amazon produces 8,314,312 Order Lines from 5,827,514
Orders; Walmart produces 1,875,607 from 1,293,525. Both Validates record **0 invalid rows**
and **no duplicate keys**.

![Airflow Grid of the DP2 Silver stage, one successful run](../images/airflow/dp2_silver-grid.png)

The Grid confirms the four tasks of the same run are all green; Duration about 5 minutes 35 seconds.

The screenshots were captured from the running UI with `python scripts/evidence/capture_airflow_evidence.py`.
The script uses headless Chrome and the standalone account in the Airflow volume; the password
does not appear in the command or screenshots.

</details>

## History

Earlier runs (2026-10-13 to 2026-10-15) and designs that were since replaced. Each entry keeps its date and data scope.

<details>
<summary>Earlier runs and replaced designs</summary>

The runs below are dated 2026-10-13 to 2026-10-15 and use a smaller data scope than [On AWS](#on-aws): Amazon 10-day window (5,827,514 Orders), Walmart 1,293,525 Orders, TikTok Shop / Shopify / Shopee 1,810 / 910 / 354 responses, 10,194,358 Order Lines in Gold. Screenshots and numbers are kept as recorded; the full-scale figures (108,248,563 Amazon Orders, 227,200,303 Order Lines) are in [On AWS](#on-aws).

## DP1 evidence (2026-10-13 · Amazon 10 days, Walmart JDBC)

![Airflow Graph of DP1, four tasks success](../images/airflow/dp1_bronze-graph.png)

Graph of the 2026-10-13 run (earlier design, Walmart over JDBC): Spark loads Amazon into Bronze,
Validates Amazon, loads Walmart into Bronze, then Validates Walmart. All four tasks are
`success`. The Validate logs record source row counts equal to target row counts: Amazon **5,827,514 = 5,827,514**,
Walmart **1,293,525 = 1,293,525**, and **0 errors** for every Channel.

![Airflow Grid of DP1, one successful run](../images/airflow/dp1_bronze-grid.png)

The Grid shows the same run with all four tasks green; Duration about 2 minutes 45 seconds.

## Run with all five Channels (2026-10-13 · three small Channel sources)

DP1 run of 2026-10-13 completed **10/10 tasks** at 15:35:57
UTC, duration 5 minutes 47 seconds. The three new sources have response counts equal to the Bronze row counts:

| Channel | Source JSONL | Bronze | Validate |
|---|---:|---:|---|
| TikTok Shop | 1,810 | 1,810 | PASS |
| Shopify | 910 | 910 | PASS |
| Shopee | 354 | 354 | PASS |

![Airflow Graph of DP1 for five Channels, all ten tasks succeeded](../images/airflow/dp1_bronze-graph-five-channels.png)

![Airflow Grid of DP1 for five Channels](../images/airflow/dp1_bronze-grid-five-channels.png)

DP2 run of 2026-10-13 completed **10/10 tasks** at 15:45:32
UTC, duration 9 minutes 10 seconds. Amazon/Walmart keep their earlier Order Line counts of
8,314,312 and 1,875,607. New logs for the other three Channels:

| Channel | Unique Orders | Lines before dedup | Lines after dedup | Duplicates dropped | Invalid rows / duplicate keys |
|---|---:|---:|---:|---:|---:|
| TikTok Shop | 1,780 | 2,654 | 2,609 | 45 | 0 / 0 |
| Shopify | 891 | 1,350 | 1,316 | 34 | 0 / 0 |
| Shopee | 347 | 524 | 514 | 10 | 0 / 0 |

Each Validate reconciles distinct Order counts between Bronze and Silver and checks amounts,
required fields, `run_id` and the Order Line key. All three record `Silver validate: PASS`.

![Airflow Graph of DP2 Silver for five Channels, all ten tasks succeeded](../images/airflow/dp2_silver-graph-five-channels.png)

![Airflow Grid of DP2 Silver for five Channels](../images/airflow/dp2_silver-grid-five-channels.png)

The new screenshots were captured with
`.venv/bin/python scripts/evidence/capture_airflow_evidence.py --suffix=-five-channels`;
the screenshots of the earlier four-task run are kept separately to compare progress. DP2 then only
proved the Silver stage; the Gold part of the later run is recorded below.

## DP2 complete through Gold (2026-10-14 · 10,194,358 Order Lines)

The 2026-10-14 run completed **12/12 tasks** at 04:10:23
UTC. The ten Silver/Validate tasks of the five Channels were all `success`, followed by
`build_gold_order_lines` and `validate_gold_order_lines`, also `success`. Gold has
**10,194,358** Order Lines, exactly the total of the five Silver tables; Validate records **0
invalid rows and 0 duplicate keys**. For row counts per Channel and the schema see
[`gold.md`](reference/gold.md).

The first time, Walmart failed with `Java heap space` because the default executor only had 1 GiB.
The worker had 2 GiB but does not raise the executor heap on its own. The Walmart task was
rerun **within the same run** with a 1,536 MiB heap, 1 core and a 64 MiB adaptive partition
size. The log confirms the executor got 1,536 MiB and Walmart finished writing 1,875,607
Order Lines in 86.6 seconds. The two Amazon tasks that had already succeeded were kept as they were.

![Airflow Graph of DP2 with all 12 Silver and Gold tasks](../images/airflow/dp2_silver-graph-gold-five-channels.png)

![Airflow Grid of DP2 with all 12 tasks](../images/airflow/dp2_silver-grid-gold-five-channels.png)

## DP2 after adding Amazon SCD2 (2026-10-14)

The same 2026-10-14 run was continued after adding
`build_amazon_order_dim → validate_amazon_order_dim` between Gold Build and Gold
Validate. The final result is **14/14 tasks success** at 04:50:03 UTC. The dimension
holds 5,779,561 versions; Validate records `invalid=0`, `duplicate=0`,
`multiple_current=0`, `bad_fact=0`, `missing_version=0`. The Amazon fact has the corresponding
version keys; Gold Validate is still `invalid=0`, duplicate keys `0`.

The first SCD2 attempt stopped when it found the same Amazon status with different source text
between schema v0 and 2026. The job now compares the normalized status when checking for conflicts and keeps
the source text of the latest export. The SCD2 task was rerun within the same run; the
Silver tasks that had already succeeded were not reloaded.

![Airflow Graph of DP2 with 14 tasks including SCD2](../images/airflow/dp2_silver-graph-scd2-five-channels.png)

![Airflow Grid of DP2 with 14 tasks including SCD2](../images/airflow/dp2_silver-grid-scd2-five-channels.png)

## DP3 offline features (2026-10-14 · 10,194,358 rows)

The 2026-10-14 run completed **2/2 tasks** at 04:13:31
UTC. `build_return_features` produces 10,194,358 rows from Gold;
`validate_return_features` confirms the count equals Gold, 0 invalid rows,
0 duplicate keys and `PASS`. The features only use information known when the Order was placed, with
`event_timestamp` being the time the Order was created.

![Airflow Graph of DP3 features](../images/airflow/dp3_features-graph-five-channels.png)

![Airflow Grid of DP3 features](../images/airflow/dp3_features-grid-five-channels.png)

After Gold got the Amazon version keys, the same run was rerun and completed
**2/2 tasks** at 05:02:40 UTC. The second Validate still records `feature invalid=0`,
`duplicate_order_line_key=0`; version keys and status do not enter the
features at Order time.

![Airflow Graph of DP3 after SCD2](../images/airflow/dp3_features-graph-scd2-five-channels.png)

![Airflow Grid of DP3 after SCD2](../images/airflow/dp3_features-grid-scd2-five-channels.png)

## DP3 Walmart label bridge (2026-10-14)

The 2026-10-14 run of `dp3_walmart_labels` completed
the Build/Validate task at 04:24:21 UTC. The separate label table has **1,319,345** rows,
**0 duplicate keys and 0 invalid rows**. The first time the task failed because a Python UDF ran
between a 3.11 driver and a 3.10 worker; after preparing the keys with host Python as
Parquet, the task was rerun within the same run and reached `success`. For the key rules and
coverage see [`gold.md`](reference/gold.md).

![Airflow Graph of the Walmart label bridge](../images/airflow/dp3_walmart_labels-graph-five-channels.png)

![Airflow Grid of the Walmart label bridge](../images/airflow/dp3_walmart_labels-grid-five-channels.png)

## Additional CDC source for DP1

Walmart now reaches Bronze only through CDC: Flink streams the change events and `dp1_walmart_cdc` applies them
(see [Schedules](#schedules-diagram) and [CDC](reference/cdc.md)). The run below is the earlier side branch, when
CDC fed no table. `dp1_cdc` was a separate DAG that loaded the changes of the Walmart source table. The task
`ingest_walmart_cdc` read Kafka by offset and wrote into an Iceberg Bronze table, then
`validate_walmart_cdc` checked it. That DAG did not replace the JDBC copy of Walmart.
Two successful runs put six events into `lakehouse.bronze.raw_walmart_cdc`. The Validate log records
**Kafka 6 = Bronze 6, unique offsets 6, missing 0, errors 0**: all six events in Kafka are present in Bronze,
each with its own offset, none missing and no errors. The Graph/Grid screenshots and the
stage measurements from commit at the source to arrival in Bronze are in [`cdc.md`](reference/cdc.md).

</details>

[Section index](README.md) · [Main index](../README.md)
