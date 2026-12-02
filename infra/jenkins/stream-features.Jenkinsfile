// CI/CD for the stream feature job: test → build → deploy → verify.
// AWS (s3): TWO PyFlink jobs `ml-sku-return-24h-online` / `-offline` on the Flink ML 2.2 cluster (Compose).
// Local (minio): variant A Flink SQL `ml-sku-return-24h` (flink_jobs/ml/sku_return_feature_a.sql) + feast-pusher. Secrets live in Vault (secret/platform/*); Jenkins
// only holds the READ-ONLY token `vault-ci-token` (policy platform-read, created by scripts/shared/setup_vault.py).
// The agent needs Docker, docker compose, uv; runs on a machine with the stack (local or a GCE VM).
// Rollback (diagram "Deploy to EC2 · rolls back if a check fails"): a release that passes Verify is kept as
// out/ci-compose-images.good.yaml; a failure after Deploy started redeploys that release (images by immutable git SHA
// tag; on AWS the PyFlink job code is inside the image) and re-runs Verify.

// Deploy and Verify, used as-is by the stages AND by the rollback, so the two paths cannot drift apart.
// AWS: the REAL EC2 .env; the shared Feast registry is managed by the Jenkins feature-repo job ⇒ no apply here; S3 via IAM.
DEPLOY_SH = '''
  [ "$DATA_STORAGE" != s3 ] || install -m 600 /repo/.env .env
  if [ "$DATA_STORAGE" = s3 ]; then
    # AWS: Flink ML 2.2 cluster, two PyFlink jobs (online → EKS Redis, offline → S3 Parquet); no pusher.
    $COMPOSE up --no-build --pull always -d --wait kafka flink-ml-jobmanager flink-ml-taskmanager
    COMPOSE="$COMPOSE" python3 -m scripts.ml.run_stream_feature_jobs
  else
    $COMPOSE up --no-build --pull always -d --wait kafka flink-jobmanager flink-taskmanager
    set +x; eval "$(scripts/shared/vault_env.sh minio)"
    # Local: register new views (if features.py changed) before the pusher reads the registry.
    $COMPOSE run --rm --no-deps feast-pusher feast apply
    $COMPOSE up --no-build --pull always -d --force-recreate feast-pusher
    # Cancel any job with the same name then resubmit ⇒ never two jobs running in parallel.
    python3 -m scripts.ml.run_sku_return_feature
  fi
'''
// AWS: exactly 2 PyFlink jobs RUNNING on Flink ML; local: 1 SQL job + pusher running.
VERIFY_SH = '''
  if [ "$DATA_STORAGE" = s3 ]; then port=${FLINK_ML_UI_PORT:-8086}; want="ml-sku-return-24h-online ml-sku-return-24h-offline"
  else port=${FLINK_UI_PORT:-8082}; want="ml-sku-return-24h"; fi
  ok=
  for i in $(seq 1 30); do
    if curl -fsS localhost:$port/jobs/overview | WANT="$want" python3 -c "import json,os,sys
running=sorted(j['name'] for j in json.load(sys.stdin)['jobs'] if j['state']=='RUNNING')
sys.exit(0 if all(running.count(w) == 1 for w in os.environ['WANT'].split()) else 1)"; then ok=1; break; fi
    sleep 5
  done
  [ -n "$ok" ] || { echo "Flink jobs not RUNNING exactly once: $want"; exit 1; }
  [ "$DATA_STORAGE" = s3 ] || $COMPOSE ps feast-pusher --format "{{.State}}" | grep -qx running
'''

// PLATFORM_TARGET (Jenkins global env, jenkins.yaml): local = Compose + kind; aws = docker-compose.aws.yml (S3, ECR, EKS).
// Parameter defaults follow it, so a build started without parameters deploys to the machine Jenkins runs on.
if (!(env.PLATFORM_TARGET in ['local', 'aws'])) error "PLATFORM_TARGET must be local or aws, got '${env.PLATFORM_TARGET}'"
def AWS = env.PLATFORM_TARGET == 'aws'

pipeline {
  agent any
  options { timestamps(); disableConcurrentBuilds(); timeout(time: 30, unit: 'MINUTES') }
  parameters {
    string(name: 'IMAGE_REGISTRY', defaultValue: AWS ? env.PLATFORM_IMAGE_REGISTRY : 'localhost:5001', description: 'Registry namespace prefix; use ECR for cloud')
    choice(name: 'DATA_STORAGE', choices: AWS ? ['s3', 'minio'] : ['minio', 's3'], description: 's3 = Jenkins on EC2: .env + AWS/stream overlay, Flink variant from pipeline A')
  }
  environment {
    DATA_STORAGE = "${params.DATA_STORAGE}"
    CI_STREAM = '1'
    REGISTRY = "${params.IMAGE_REGISTRY}"
    TAG = "${env.GIT_COMMIT ?: env.BUILD_NUMBER}"
    POSTGRES_DB = 'sources'
    COMPOSE = 'scripts/shared/ci_compose.sh --profile stream --profile flink --profile ml-stream --profile flink-ml'
  }
  stages {
    stage('Test') {
      steps {
        sh 'uv sync --frozen'
        sh 'uv run ruff format --check feature_store ml flink_jobs tests/flink && uv run ruff check feature_store ml flink_jobs tests/flink'
        // Feast logic + view definitions; Spark tests for daily features run in the Airflow image.
        sh 'uv run pytest -q tests/unit/test_docstrings.py'
        sh '''docker run --rm --network none --read-only --tmpfs /tmp:rw,exec,size=1g \
              --mount type=bind,src=$PWD,dst=/workspace,readonly --entrypoint python \
              platform-airflow:2.10.5-spark3.5.3 /workspace/tests/spark/check_order_snapshot_ml.py'''
      }
    }
    stage('Build') {
      steps {
        sh 'docker compose --profile stream --profile flink --profile ml-stream --profile flink-ml build flink-jobmanager feast-pusher flink-ml-jobmanager'
        // The PyFlink job runs for real on a mini cluster inside the image (Java + PyFlink + Feast): windows match an independent count.
        sh 'docker run --rm --network none --hostname localhost --tmpfs /tmp:exec -e HOME=/tmp -v "$PWD":/w:ro -w /w -e PYTHONDONTWRITEBYTECODE=1 platform-flink-ml:2.2.1 python -m pytest -q -p no:cacheprovider tests/flink'
      }
    }
    stage('Push') {
      steps { sh 'python3 -m scripts.shared.push_images platform-flink:1.20.3-kafka3.4.0 platform-feast:0.66.0 platform-flink-ml:2.2.1' }
    }
    stage('Release config') {
      steps {
        sh 'mkdir -p out'
        sh 'python3 -m scripts.shared.compose_release_images flink-jobmanager=platform-flink flink-taskmanager=platform-flink feast-pusher=platform-feast flink-ml-jobmanager=platform-flink-ml flink-ml-taskmanager=platform-flink-ml > out/ci-compose-images.yaml'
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
      sh '$COMPOSE logs --tail 50 feast-pusher flink-jobmanager flink-ml-jobmanager flink-ml-taskmanager || true'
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
