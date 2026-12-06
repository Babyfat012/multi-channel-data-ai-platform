# Feature Store on AWS

This page covers loading batch features from the offline store to the online store. "Materialize" means copying feature values
from the offline store (Parquet files on S3, used for training) to the online store (Redis, used when serving requests).
Each run materializes **incrementally** into the spare Redis DB: it copies the active copy, loads only the new time window
(active cutoff, `end`], checks every SKU, then switches readers to it (publication A/B below). If the check fails, it reloads
the full history once before giving up.
The first AWS runs used an earlier incremental flow; their evidence is kept and marked as such.

Code / configuration: [DAG](../../dags/ml_feature_materialize.py), [Feast](../../feature_store/feature_store.yaml).

The results below come from AWS runs; they do not confirm that the service is currently running.

### On AWS

The `ml_feature_materialize` DAG on Airflow EC2 once failed at the `feast_apply` task. Cause:
- The `feast apply` command imports every `.py` file in `feature_store/`, including the helper script `replay_return_events.py`.
- That script uses `datetime.UTC`, which only exists from Python 3.11.
- Airflow's Feast venv runs Python 3.10, so the import failed.

![feast_apply error: ImportError cannot import name 'UTC' from 'datetime'](../evidence/aws/airflow-feast-apply-utc-error-20261030.png)

Fix: add [`feature_store/.feastignore`](../../feature_store/.feastignore) so Feast skips the scripts that are not
feature definitions (the file lists them); covered by test `test_feast_apply_skips_helper_scripts`. On rerun all four tasks are green and Redis has
`DBSIZE` 2000 (2,000 keys, one key per SKU).

![ml_feature_materialize: export_sku_daily, export_training_lines, feast_apply, materialize_incremental all success](../evidence/aws/airflow-ml-feature-materialize-success-20261030.png)

## On AWS

Where the components live:
- Airflow and Spark run with Docker Compose on EC2.
- The offline store (Parquet) and the Feast registry (where Feast stores feature definitions) are on S3.
- The online store is Redis on EKS, reached through NodePort 30379.

Run `manual__2026-10-29T00:30:43+00:00` of the [ml_feature_materialize DAG](../../dags/ml_feature_materialize.py)
completed 4/4 tasks, per the [receipt](../evidence/aws/data-platform-aws-20261027.json) (entry `airflow_ml_feature_materialize`).
The four tasks do the following:

1. `export_sku_daily` calls [export SKU features](../../spark_jobs/gold/export_sku_daily_features.py).
2. `export_training_lines` calls [export training set](../../spark_jobs/gold/export_training_lines.py), keeping only labels available before the 2026-06-30 Cutoff.
3. `feast_apply` registers the [feature repo](../../feature_store/feature_store.yaml). This task's log shows credentials are taken from the EC2 IAM role. (Task of the DAG at the time of this run; registering definitions has since moved to the Jenkins [`feature-repo`](../../infra/jenkins/feature-repo.Jenkinsfile) job, `feast plan` → `feast apply`, run when `feature_store/` changes, because new data does not change the definitions.)
4. `materialize_incremental` loads the new time range of `sku_return_daily` into Redis. (Task name at the time of this run; the DAG now runs `publish_batch` instead, see [Data path](#data-path).)

![Airflow ml_feature_materialize: export_sku_daily, export_training_lines, feast_apply, materialize_incremental all success](../evidence/aws/ml-feature-materialize-graph-20261029.png)

![Gantt ml_feature_materialize: export_training_lines and feast_apply have red attempts before the final green state](../evidence/aws/ml-feature-materialize-gantt-20261029.png)

![feast_apply log: deploys sku_return_daily and sku_return_24h, takes credentials from IAM Role platform-data-platform-vm, Done](../evidence/aws/ml-feature-materialize-feast-apply-log-20261029.png)

The receipt records two errors fixed in this run: a duplicated `run_id` column when exporting training lines, and a missing
`feature_store` mount when running `feast_apply`. That is why the Gantt chart still shows failed attempts while the Graph shows the final state as success.

Note: at this point the offline store of `sku_return_24h` is still empty. A successful `feast_apply` only proves that the feature definitions
were registered; it does not prove that the stream pusher wrote data. The stream run has its own evidence: [Streaming Feature](stream_features.md).

<details>
<summary>Reference: design and development guide</summary>

### A/B batch publication (design implemented in code, not yet run on AWS)

This section describes code and tests that exist in the repo; there has been no AWS run yet, so it is not cloud evidence.

Idea: keep two batch feature copies, A and B (two feature sets for the same SKUs). One copy is being served ("active"),
the other is loaded fresh elsewhere. Readers are switched to the new copy only once it has finished loading and passed checks. This way readers
never see a half-loaded copy.

How Redis is split (one standalone Redis, several numbered DBs):
- DB0 is for stream features.
- DB1 and DB2 alternate holding batches: if this run loads into DB1, the next run loads into DB2.
- The DBs share RAM, CPU and the AOF file. This is **not** two Redis instances with independent fault tolerance.
- The manifest sets `maxmemory-policy noeviction`, so loading does not automatically evict old data from RAM when it is full.
- RAM for both copies must be measured before enabling this on the cloud; the current limit is still 256 MB.

**Write side.** The `publish_batch` task at the end of the DAG calls `feature_store/publish_batch.py`, which follows these steps:

1. Hold the writer lock (only one writing process at a time) in Redis DB0, then read the "active" pointer on S3
   (the pointer says which copy is being served).
2. Pick the non-active DB as the "candidate", and block readers belonging to that DB's old generation. If there are still
   active reads on that DB, stop with an error before deleting or loading anything. A reader using an old cached pointer
   is rejected by Redis and must refresh its pointer, so it can never read the new slot believing it is the old copy.
3. Copy the source Parquet to a dedicated prefix `publications/releases/<release_id>/sku_daily` (checked by ETag), with its own registry
   under the same prefix. This way the next export does not overwrite this copy's source data.
4. Clear the candidate DB only after fencing the old readers, copy every key of the active DB into it (Redis `COPY`,
   the active DB is only read), then apply and materialize **only the new window** from the active release's `cutoff` to `end`.
   The first run, or an `end` earlier than the active cutoff, loads the full history instead. Then reconcile each SKU (count, rate and data lineage) against the snapshot, and check the total key count. On error, clean up the candidate.
5. Write an immutable `validation=passed` record to S3, then swap `publications/active.json` with a conditional
   write (only if the ETag is still the old ETag). If loading or reconciliation fails, the pointer does not change and the old copy keeps being served.

The watermark is the active manifest's `cutoff`, not Feast's `materialize-incremental` state: each release starts a new,
empty registry (`publications/releases/<id>/registry.db`), so Feast has no watermark of its own to continue from.
The manifest records `load` (`incremental` or `full`) and `materialized_from`. If the incremental candidate does not reconcile
(for example the active copy lost data, or past snapshots changed), the publisher clears it and loads the full history, so an active copy that lost its data
(for example Redis restarted without its PVC) is replaced by the next run; no manual recovery flag is needed.
DB1/DB2 hold only batches; DB0 must never be flushed.

**Read side.** The Feature API and KServe share the reader `feature_store/publication.py`:

- The S3 pointer is cached for 5 seconds. Each batch read pins one manifest/registry/DB set, which does not change midway.
- The reader holds a lease (a time-limited read right) in Redis, at most 30 seconds. Results are returned only if the lease is still
  valid when the read finishes. A Lua script uses the Redis clock and also checks the generation so it never reads a slot that has been reused.
- A request reading A keeps reading A when B is published. Slot A is reused only once every reader on it has expired
  or finished. If a lease has expired, the result is discarded. A request that only needs stream features does not need the batch pointer.
- If the pointer cache expires and S3 fails, the batch part reports unavailable rather than keeping the old pointer forever; the stream part can still run.
- The API additionally returns `batch_status`, `stream_status`, `batch_release`, `batch_cutoff`. How to interpret the statuses:
  - SKU is in the record but cannot be read: unavailable.
  - SKU is outside the snapshot: not_available (it does not conclude by itself that it is a new SKU).
  - Count = 0 has been confirmed: no_history.
  - Only feature groups with valid data are used.
- If the predictor lacks the count, or cannot select/read a batch copy, it does not score and returns `score=null`,
  `abstain=true`, `reason=feature_data_unavailable`. On a successful read the result includes the copy and Cutoff used.

The writer lock **does not expire by itself**. If the writing process dies, the operator must verify that the run and the Feast child process
have stopped before releasing the lock. The lock is not removed automatically, since that could let two writers overlap.
Once both are confirmed stopped (no running `ml_feature_materialize` task in Airflow, no `feast` process left in the
container), release it in Redis DB0: `redis-cli -n 0 DEL platform:batch-publication:writer`. Records and offline data
of old releases are kept on S3 for traceability; the S3 cleanup policy and the threshold for data considered too old are not decided yet.


<!-- Purpose: how to build and run the feature store (Feast) for the ML Platform, -->
## Feature store (Feast) — ML Platform step 2

The Airflow pipeline builds OFFLINE features, loads a separate ONLINE batch copy, reconciles it, then publishes it.
The [History](#history) section records the earlier flow, which predates the A/B publication mechanism (the A/B mechanism exists in code but has not run on AWS).

## Data path

```
Iceberg Gold (fact_order_lines_dp2 + labels_order_line_return_dp3)
   │ ① Spark: export_sku_daily_features.py — snapshot of each SKU at 00:00 UTC every day
   ▼
Parquet  s3://platform/feature-store/sku_daily/          ← OFFLINE store (MinIO in Compose; AWS: S3)
   │ ② feast apply — writes definitions to the registry s3://platform/feature-store/registry.db
   │ ③ publish_batch <end> — snapshot sku_daily into publications/releases/<id>/, copy the active Redis DB into the
   │   inactive one (1/2), materialize only (active cutoff, end], reconcile every SKU, then flip the pointer
   ▼
Redis in the kind platform cluster, NodePort 30379     ← ONLINE store
```

The DAG [`dags/ml_feature_materialize.py`](../../dags/ml_feature_materialize.py) runs in order: step ①, then exports the training
set (`export_training_lines.py`, the KFP input), then step ②, and finally step ③.

| Component | File |
|---|---|
| Feature definitions (entity `sku`, view `sku_return_daily`) | [`feature_store/features.py`](../../feature_store/features.py) |
| Feast configuration (reads environment variables) | [`feature_store/feature_store.yaml`](../../feature_store/feature_store.yaml) |
| Function computing the daily snapshot | `sku_daily_features` in [`spark_jobs/lib/order_snapshot_ml.py`](../../spark_jobs/lib/order_snapshot_ml.py) |
| Spark job exporting Parquet | [`spark_jobs/gold/export_sku_daily_features.py`](../../spark_jobs/gold/export_sku_daily_features.py) |
| kind cluster + Redis | [`infra/k8s/kind-config.yaml`](../../infra/k8s/kind-config.yaml), [`infra/k8s/feature-store/redis.yaml`](../../infra/k8s/feature-store/redis.yaml) |
| Checks | [`tests/spark/check_order_snapshot_ml.py`](../../tests/spark/check_order_snapshot_ml.py) |

## Why daily snapshots, keyed by SKU

A return rate computed **per Order Line** at order time cannot be served: when a new order arrives there is no precomputed row
for it yet. So the rate is computed **per SKU, once a day**: `sku_daily_features` counts the labels that became known in the
90 days up to each day's 00:00 (a window over days), and one definition serves both purposes:

- Training: Feast PIT join (point-in-time join) takes the latest snapshot **before** the order time.
- Serving: Redis holds the latest snapshot.

The test proves two things:
1. The numbers in the snapshot match a count written in plain Python.
2. A line placed at exactly 00:00 gets exactly that day's snapshot numbers, i.e. training and serving use the same definition.

Features lag by at most 1 day. Labels already take 30 days to mature, so this lag is negligible.

## Redis keeps data when the Pod is replaced

Redis keeps data in RAM, so it must write to disk to avoid losing data when the Pod is replaced:
- The Redis manifest uses a PVC (Kubernetes persistent volume) named `redis-data`, 2 GiB, mounted at `/data`.
- Redis writes the AOF (append-only file: a log of every write command) into that same directory, with `appendonly yes`, `appendfsync everysec`.
- The PVC uses the cluster's default StorageClass (AWS currently uses gp3).
- The replacement Pod reattaches the old PVC and reads the AOF to rebuild the data in RAM.

### Verification on EKS

Initial problem: Redis on EKS was running the old manifest (`--save "" --appendonly no`, no PVC, RAM only).
When the EKS node group was scaled to 0 and back up, the Redis pod lost all its data (`dbsize = 0`). The gateway smoke test reported
`FAIL` on exactly one row: `get_sku_features APP-00042` returned all `null`. Resolution:

1. Apply the current manifest (PVC `redis-data` 2 GiB gp3, AOF `appendonly yes`, `Recreate`): PVC `Bound`, pod `Running`, `appendonly yes`.

   ![kubectl apply redis.yaml: PVC redis-data Bound 2Gi gp3, pod Running, appendonly yes](../evidence/aws/redis-persistence-apply.png)

2. Reload the batch with the `ml_feature_materialize` DAG using `full_reload=true`, a parameter that no longer exists (after changing `PLATFORM_FEAST_REDIS` to the current EKS node IP): all four tasks green, Redis has **2,000 keys** (the number of SKUs), AOF writing normally.

   ![Airflow AWS ml_feature_materialize full_reload while running: export_sku_daily log, Spark finishing tasks of stage 5 (124/184)](../evidence/aws/airflow-ml-feature-materialize-export-log-running.png)

   ![Airflow AWS ml_feature_materialize full_reload: export_sku_daily, export_training_lines, feast_apply, materialize_incremental all success](../evidence/aws/airflow-ml-feature-materialize-reload-success.png)

3. Replace the Redis pod (`kubectl delete pod -l app=redis`): new pod `Ready`, `dbsize` **2000 before and 2000 after**, `loading 0`, `aof_enabled 1`, `aof_last_write_status ok`, PVC `redis-data` still `Bound`.

   ![Delete Redis pod: dbsize 2000 before and after, aof_enabled 1, PVC redis-data Bound](../evidence/aws/redis-persistence-pod-replace.png)

**Extra test: shut down all nodes and bring them back (19:53).** The EKS node group was scaled to 0 at 17:43, then 2 new nodes were brought up at
19:49 (node IPs entirely different from before). Result after the cluster restarted ([output](../evidence/aws/redis-after-node-restart.txt)):
- The Redis pod was recreated on a new node and reattached **the same PVC** `redis-data` (`pvc-7069083e…`, `Bound`).
- `dbsize` is still **2000**; `aof_enabled 1`, `loading 0`, `aof_last_write_status ok`.
- No reload from Airflow was needed, unlike the first time.

Limitations:
- The test proves that data survives pod replacement and a full node shutdown (the PVC is preserved). If the PVC is deleted the data is lost;
  PVC and AOF do not replace backups.
- The reload from Airflow only restores batch features. Stream features (e.g. `approved_returns_24h`) need the
  online PyFlink job to run again before they have values.

The Deployment uses the `Recreate` strategy: stop the old Pod before creating the new one, accepting a short interruption during updates
and recovery. Deleting the PVC or the whole kind cluster can still lose data; PVC/AOF do not replace backups. With the
every-second sync policy, a sudden machine crash can lose roughly the last second of changes; see [Redis persistence](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/).

How to verify after each deployment:
1. Record the value of a known feature and `DBSIZE`.
2. Replace the Pod (keep the PVC).
3. Look up the same feature again and check that the AOF was loaded.

If Redis was already empty, a new PVC does not get the old data back by itself: rerun
the DAG: the incremental copy no longer reconciles, so it loads the full batch into the other slot and publishes it; stream features need their own recovery path.

### First deployment on AWS

The operator runs every step on the cloud. Before enabling the pipeline, set the Airflow Variable `platform_feast_redis` to the
Redis address on EKS; the DAG stops at once when it is empty.

1. Deploy the DAG code and `feature_store` to EC2. Run the DAG to create the first publication (`publications/active.json`),
   then check the record and data.
2. Only after step 1 succeeded: build and push the Feature API and predictor images, then deploy them (deployed earlier,
   they start but report the batch as unavailable). The deploy scripts pass
   `FEAST_PUBLICATION_ROOT=s3://<bucket>/feature-store/publications` to both readers; it is required, and a reader without it
   fails at startup. There is no fallback to DB0.
3. Check the following cases:
   - The response shows the correct release and Cutoff.
   - If loading B fails, A is still read; switch to B only after B passes.
   - While reads of A are still running, DB A is not reused.
   - When there is no pointer yet, the reader reports the batch as unavailable.
4. DB0 may still hold batch keys written by the earlier incremental flow (see Evidence below). Nothing reads them any more;
   do not flush DB0, because the stream features live there.

Checked on kind: unit tests for publication and the API, integration tests with Redis 7.4 + Feast 0.66, and mutation tests.
These checks do not yet replace verification of S3/IAM, rollout and recovery on AWS.

## Running on kind (dev)

RAM: enable only what you need. Do not run alongside DataHub.

```bash
## 1. Needs Gold (fact_order_lines_dp2 + labels_order_line_return_dp3) in the catalog. If missing, run dp1 → dp2 → dp3_return_labels
##    (docs/data-platform/pipeline_orchestration.md).

## 2. kind cluster + Redis, attached to the Compose network
python3 -m scripts.ml.setup_kind_feature_store

## 3. Bring the stack back up, load Variables (including platform_feast_root / platform_feast_redis)
docker compose --profile airflow --profile spark up -d minio-init
docker compose --profile airflow --profile spark up -d --wait airflow spark-master spark-worker-1 spark-worker-2
python3 -m scripts.data.setup_airflow

## 4. Run the DAG (or UI http://localhost:8081 → Trigger w/ config); a second run publishes into the other DB
docker compose --profile airflow exec airflow airflow dags trigger ml_feature_materialize \
  --conf '{"end": "2026-06-01T00:00:00Z"}'

## 5. The pointer names the live DB, and that DB has one key per SKU
docker compose run --rm --entrypoint sh minio-init -c \
  'mc alias set local http://minio:9000 $MINIO_ROOT_USER $MINIO_ROOT_PASSWORD && mc cat local/platform/feature-store/publications/active.json'
kubectl --context kind-platform -n feature-store exec deploy/redis -- redis-cli -n <database from active.json> dbsize
```

`end` is **simulated** time: the publisher takes the latest snapshot per SKU up to `end`.

## Shutdown

```bash
kind delete cluster --name platform        # Redis does not keep data; rerun the DAG to publish again
docker compose --profile spark --profile airflow down
```

</details>

## History

<details>
<summary>Earlier runs on kind / Docker Compose</summary>

Runs in this section were recorded on a kind cluster and Docker Compose before or alongside the AWS deployment; each keeps its date and data scope. AWS results are in the section above.

Run on kind with the earlier incremental flow (fixture of 15 orders / 2 SKUs, Cutoff 2026-06-01):

| Run | `end` | `materialize_incremental` log | Result |
|---|---|---|---|
| mat_4 | 2026-05-01 | `sku_return_daily from 2025-10-22 … to 2026-05-01` | success |
| mat_5 | 2026-06-01 | `sku_return_daily from 2026-05-01 … to 2026-06-01` | success |

- `export_sku_daily`: `wrote 304 rows` (2 SKUs × 152 days).
- Redis `dbsize` = 2; `get_online_features` returns exactly the 2026-06-01 snapshot from Parquet.
- Features = 0 in this fixture is correct, because within the 90 days before the Cutoff no line yet has a label matured for 30 days.
  Only large-scale data (at the training step) produces numbers > 0.

</details>

[Section index](README.md) · [Main index](../README.md)
