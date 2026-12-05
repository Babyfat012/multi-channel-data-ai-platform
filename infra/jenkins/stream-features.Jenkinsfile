// CI/CD for the stream feature jobs: test → build → deploy → verify.
// TWO PyFlink jobs `ml-sku-return-24h-online` / `-offline` on the Flink ML 2.2 cluster (Compose), locally (minio) and on AWS (s3).
// Secrets live in Vault (secret/platform/*); Jenkins only holds the READ-ONLY token `vault-ci-token` (policy platform-read,
// created by scripts/shared/setup_vault.py). The agent needs Docker, docker compose, uv; runs on a machine with the stack.
// Feature views are registered by the feature-repo job, not here.
// Rollback (diagram "Deploy to EC2 · rolls back if a check fails"): a release that passes Verify is kept as
// out/ci-compose-images.good.yaml; a failure after Deploy started redeploys that release (images by immutable git SHA
// tag; the PyFlink job code is inside the image) and re-runs Verify.

// Deploy and Verify, used as-is by the stages AND by the rollback, so the two paths cannot drift apart.
// AWS: the REAL EC2 .env, S3 via IAM. Local: MinIO keys from Vault.
DEPLOY_SH = '''
  [ "$DATA_STORAGE" != s3 ] || install -m 600 /repo/.env .env
  if [ "$DATA_STORAGE" != s3 ]; then set +x; eval "$(scripts/shared/vault_env.sh minio)"; set -x; fi
  # Online → Redis (EKS or kind), offline → Parquet (S3 or MinIO).
  $COMPOSE up --no-build --pull always -d --wait kafka flink-ml-jobmanager flink-ml-taskmanager
  # Cancels a RUNNING job of the same name before resubmitting ⇒ never two jobs in parallel.
  COMPOSE="$COMPOSE" python3 -m scripts.ml.run_stream_feature_jobs
'''
// Exactly the 2 PyFlink jobs RUNNING on Flink ML.
VERIFY_SH = '''
  want="ml-sku-return-24h-online ml-sku-return-24h-offline"
  ok=
  for i in $(seq 1 30); do
    if curl -fsS localhost:${FLINK_ML_UI_PORT:-8086}/jobs/overview | WANT="$want" python3 -c "import json,os,sys
running=sorted(j['name'] for j in json.load(sys.stdin)['jobs'] if j['state']=='RUNNING')
sys.exit(0 if all(running.count(w) == 1 for w in os.environ['WANT'].split()) else 1)"; then ok=1; break; fi
    sleep 5
  done
  [ -n "$ok" ] || { echo "Flink jobs not RUNNING exactly once: $want"; exit 1; }
'''

// PLATFORM_TARGET (Jenkins global env, jenkins.yaml): local = Compose + kind; aws = docker-compose.aws.yml (S3, ECR, EKS).
// Parameter defaults follow it, so a build started without parameters deploys to the machine Jenkins runs on.
if (!(env.PLATFORM_TARGET in ['local', 'aws'])) error "PLATFORM_TARGET must be local or aws, got '${env.PLATFORM_TARGET}'"
def AWS = env.PLATFORM_TARGET == 'aws'

pipeline {
  agent any
  options { timestamps(); disableConcurrentBuilds(); timeout(time: 30, unit: 'MINUTES') }
  parameters {
    string(name: 'COMMIT', defaultValue: '', description: 'Commit to deploy; ci passes the one it tested. Empty = main HEAD')
    string(name: 'IMAGE_REGISTRY', defaultValue: AWS ? env.PLATFORM_IMAGE_REGISTRY : 'localhost:5001', description: 'Registry namespace prefix; use ECR for cloud')
    choice(name: 'DATA_STORAGE', choices: AWS ? ['s3', 'minio'] : ['minio', 's3'], description: 's3 = Jenkins on EC2: .env + AWS/stream overlay, 2 PyFlink stream-feature jobs')
  }
  environment {
    DATA_STORAGE = "${params.DATA_STORAGE}"
    CI_STREAM = '1'
    REGISTRY = "${params.IMAGE_REGISTRY}"
    TAG = "${params.COMMIT ?: env.GIT_COMMIT ?: env.BUILD_NUMBER}"
    POSTGRES_DB = 'sources'
    COMPOSE = 'scripts/shared/ci_compose.sh --profile stream --profile flink-ml'
  }
  stages {
    // P3-09: deploy exactly the commit ci tested (ci passes COMMIT); the Jenkinsfile itself is read from main HEAD.
    stage('Checkout tested commit') {
      when { expression { params.COMMIT } }
      steps { sh 'git checkout -q --detach "$COMMIT"' }
    }
    stage('Test') {
      steps {
        sh 'uv sync --frozen'
        sh 'uv run ruff format --check feature_store ml flink_jobs tests/flink && uv run ruff check feature_store ml flink_jobs tests/flink'
        // Docstring check here; the Spark check of the daily ML snapshot runs in the Airflow image (no network, read-only).
        sh 'uv run pytest -q tests/unit/test_docstrings.py'
        sh '''docker run --rm --network none --read-only --tmpfs /tmp:rw,exec,size=1g \
              --mount type=bind,src=$PWD,dst=/workspace,readonly --entrypoint python \
              platform-airflow:2.10.5-spark3.5.3 /workspace/tests/spark/check_order_snapshot_ml.py'''
      }
    }
    stage('Build') {
      steps {
        sh 'docker compose --profile flink-ml build flink-ml-jobmanager'
        // The PyFlink job runs for real on a mini cluster inside the image (Java + PyFlink + Feast): windows match an independent count.
        sh 'docker run --rm --network none --hostname localhost --tmpfs /tmp:exec -e HOME=/tmp -v "$PWD":/w:ro -w /w -e PYTHONDONTWRITEBYTECODE=1 platform-flink-ml:2.2.1 python -m pytest -q -p no:cacheprovider tests/flink'
      }
    }
    stage('Push') {
      steps { sh 'python3 -m scripts.shared.push_images platform-flink-ml:2.2.1' }
    }
    stage('Release config') {
      steps {
        sh 'mkdir -p out'
        sh 'python3 -m scripts.shared.compose_release_images flink-ml-jobmanager=platform-flink-ml flink-ml-taskmanager=platform-flink-ml > out/ci-compose-images.yaml'
      }
    }
    stage('Deploy') {
      steps {
        script { env.DEPLOY_STARTED = 'true' }  // from here on a failure has touched the running services
        withCredentials([string(credentialsId: 'vault-ci-token', variable: 'VAULT_TOKEN')]) {
          withEnv(['VAULT_ADDR=http://localhost:8200']) { sh DEPLOY_SH }
        }
      }
    }
    stage('Verify') {
      steps { sh VERIFY_SH }
    }
    stage('Keep as last good') {
      steps { sh 'cp out/ci-compose-images.yaml out/ci-compose-images.good.yaml' }
    }
  }
  post {
    failure {
      sh '$COMPOSE logs --tail 50 flink-ml-jobmanager flink-ml-taskmanager || true'
      script {
        if (env.DEPLOY_STARTED != 'true') {
          echo 'Failed before Deploy: nothing was changed, no rollback needed.'
        } else if (!fileExists('out/ci-compose-images.good.yaml')) {
          echo 'ROLLBACK NOT POSSIBLE: no release has passed Verify yet (first deploy). The failed release keeps running.'
        } else {
          sh 'cp out/ci-compose-images.good.yaml out/ci-compose-images.yaml && echo "Rolling back to:" && cat out/ci-compose-images.yaml'
          withCredentials([string(credentialsId: 'vault-ci-token', variable: 'VAULT_TOKEN')]) {
            withEnv(['VAULT_ADDR=http://localhost:8200']) { sh DEPLOY_SH }
          }
          sh VERIFY_SH
          echo 'Rolled back to the last good release; the build stays failed.'
        }
      }
    }
    // cleanup runs after failure (always would run first and delete the .env the rollback needs).
    cleanup { sh 'rm -f .env' }
  }
}
