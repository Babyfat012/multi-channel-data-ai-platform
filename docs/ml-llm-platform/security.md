# Security and Vault on AWS

Centralized secret management with Vault.

Code and configuration: [Vault setup](../../scripts/shared/setup_vault.py); secrets are used by CI and the ingress.

The results below come from runs on AWS. They do not mean the service is up while you read this.

## On AWS

Shared secrets (passwords, keys) live in the KV v2 store `secret/platform/*` in Vault. Code and the repo contain no secret values.
Secrets a single service generates for itself stay in a k8s Secret next to it and are not in Vault: Langfuse keys
(`observability/langfuse-env`), the Grafana admin password (`observability/grafana-admin`) and the pgvector credentials of
the Serving API (Helm release values). The agentgateway key is generated as the k8s Secret `agentgateway` (the gateway and
kagent read it there); `setup_vault` copies it into Vault, and CI reads only that copy.

How Vault runs on AWS:

- Vault 2.1.1 runs on EC2 with Docker Compose.
- Data is stored on the EBS volume at `/mnt/platform-data/vault`.
- Vault only listens on loopback (port 8200, reachable only from the machine itself); operators reach the machine through SSM.
- Vault was re-initialized after an incident that required replacing the EC2 instance ([`scripts.shared.setup_vault`](../../scripts/shared/setup_vault.py)).

| Secret | Who reads it |
|---|---|
| `agent-ui`, `ops-ui` | [`scripts.shared.setup_ingress`](../../scripts/shared/setup_ingress.py) generates them once, then reads them to create the htpasswd files for NGINX basic auth |
| `postgres` | [`vault_env.sh`](../../scripts/shared/vault_env.sh), used by jobs and CI (Flink, Jenkins); never written to the repo |
| `minio` | only used in the Compose dev setup (AWS uses an IAM role, there is no MinIO) |
| `agentgateway` | copied from the k8s Secret by `setup_vault`; read by every Jenkins job that calls the gateway (eval, smoke, A/B gate) |
| `jenkins` | [`scripts.shared.setup_jenkins`](../../scripts/shared/setup_jenkins.py) generates the admin password and loads it at every Jenkins start |
| `duckdns` | [`scripts.shared.setup_letsencrypt`](../../scripts/shared/setup_letsencrypt.py) (optional Let's Encrypt via DuckDNS); run with the root token, the CI token cannot read it |

The screenshot below only prints the status, secret names and version information, **not the secret values**. It shows:

- `Sealed false`: Vault is unsealed and ready.
- There are 4 keys under `secret/platform`.
- `agent-ui` is at version 1, created exactly when `scripts.shared.setup_ingress` first ran after Vault was re-initialized.

![Vault on EC2: status unsealed 2.1.1, kv list secret/platform (agent-ui, minio, ops-ui, postgres), metadata agent-ui version 1](../evidence/aws/vault-status-kv-20261031.png)

<details>
<summary>Reference: design, development guide and earlier runs on kind / Docker Compose</summary>

Runs in this section were recorded on a kind cluster and Docker Compose before or alongside the AWS deployment; each keeps its date and data scope. AWS results are in the section above.

<!-- Purpose: centralized secret management with HashiCorp Vault -->
## Centralized secrets — HashiCorp Vault

Shared secrets live in **one place** (Vault) instead of being scattered through the code; service-generated ones stay in k8s Secrets (see above).

## Design

Secret flow: `scripts.shared.setup_vault` loads secrets from `.env` and the agentgateway k8s Secret into Vault. Jenkins only holds a read-only token, and scripts read secrets through `vault_env.sh`.

```
.env + k8s Secret agentgateway ──scripts.shared.setup_vault──► Vault KV v2  secret/platform/{minio,postgres,agentgateway}
                                      (scripts.shared.setup_jenkins / scripts.shared.setup_ingress add jenkins, agent-ui)
                                                    │  policy platform-read (read-only)
                                                    ▼
                               read-only CI token ──► Jenkins (only credential: vault-ci-token)
                                                    ▼
                         scripts/shared/vault_env.sh ──► local Flink ML deploy (MinIO keys), …
```

| Component | File |
|---|---|
| Vault 2.1.1 service, server mode, file storage in volume `vault-data` | `vault` in [`docker-compose.yml`](../../docker-compose.yml) (profile `security`) |
| One-time init + unseal + enable KV v2 + load secrets + policy + CI token | [`scripts/shared/setup_vault.py`](../../scripts/shared/setup_vault.py) |
| Read secrets into environment variables | [`scripts/shared/vault_env.sh`](../../scripts/shared/vault_env.sh) |
| Where secrets are used: stream Jenkinsfile (local deploy reads the MinIO keys) | [`stream-features.Jenkinsfile`](../../infra/jenkins/stream-features.Jenkinsfile) |

## Decisions

- **Server mode, not dev mode.** Dev mode keeps secrets in RAM and loses them on restart. Server mode writes them to a file.
  In exchange, after every restart Vault is **sealed** (locked), and `scripts.shared.setup_vault` must unseal it again.
- **The unseal keys and root token** live in `out/vault/init.json` (gitignored, file mode 600). This is only acceptable
  in the dev setup. In production: auto-unseal with AWS KMS, and revoke the root token after setup.
- **Least privilege:** CI uses a token with the `platform-read` policy, which can only read the three paths CI needs:
  `secret/data/platform/{minio,postgres,agentgateway}` (not the Jenkins admin password, the UI passwords or `duckdns`).
- **Token renewal:** the CI token is periodic (768 hours) and reading secrets does not extend it. `vault_env.sh` renews it
  (`renew-self`) every time a job uses it, and every `setup_vault` run renews it too. If it has already expired or was
  revoked, `setup_vault` creates a new one in `out/vault/ci-token`; then rerun `setup_jenkins` so Jenkins loads it.
- **pgvector without TLS (accepted risk):** the RAG pgvector on EKS runs with `sslmode: disable`
  ([`feature_store.yaml`](../../rag/feature_store/feature_store.yaml)). Its NodePort 30432 is open only to the EC2 security
  group, inside the VPC (`infra/aws/kubernetes/cluster.tf`), so traffic never leaves the private network. Enable TLS if it
  is ever reached from outside the VPC.
- Order in which scripts look for credentials: environment variables first, then Vault (if `VAULT_TOKEN` is set), and finally the `.env` file.

## After a machine restart

`python3 -m scripts.shared.up_ml_base` rebuilds the shared base with one command: MinIO + PostgreSQL + Lakekeeper,
Vault unseal and Jenkins; when Redis is empty it says so, and you trigger the Airflow DAG `ml_feature_materialize` to
republish the batch features. Reason: Redis in kind does not persist to disk; on EKS, Redis has a PVC and AOF, see [Feature Store](feature_store.md#verification-on-eks).
This script does not start the LLM or the agents.

When stopping Compose services, **always name the service explicitly**. `docker compose --profile X stop` without a
name also stops MinIO/PostgreSQL, which Feast, MLflow and Vault depend on.

## Evidence

```text
eval "$(scripts/shared/vault_env.sh postgres)"  → POSTGRES_USER=platform POSTGRES_DB=sources (password 18 characters)
POST secret/data/platform/postgres with the CI token → HTTP 403 (read-only)
vault_env.sh agentgateway                        → AGW_AGENT_KEY 36 characters, matches the k8s Secret
restart vault container                          → sealed=true; scripts.shared.setup_vault → sealed=false
```

Reading the results:

1. `vault_env.sh` reads the postgres secret into environment variables (the password is 18 characters long and is not printed).
2. A write to Vault with the CI token is rejected with `403`, as expected for a read-only token.
3. The gateway key read from Vault matches the Secret in k8s.
4. After the container restarts, Vault is sealed (`sealed=true`); running `scripts.shared.setup_vault` unseals it (`sealed=false`).

</details>

[Section index](README.md) · [Main index](../README.md)
