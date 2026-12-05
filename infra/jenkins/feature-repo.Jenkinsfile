// CI/CD for the Feast feature definitions (feature_store/): test → feast plan → feast apply → check.
// Registering features is a code change, not a data change: this job runs when features.py / feature_store.yaml change,
// started by a green ci when they change (D4, scripts/shared/cd_targets.py). The nightly DAG ml_feature_materialize only loads data.
// plan/apply run INSIDE the running Airflow container through the DAG's own run_feast(), so they use exactly the
// registry, offline paths, Redis address and credentials of the data pipeline (Airflow Variables / Connections, EC2 IAM role).
// The definitions are copied into the container first: Airflow's own /opt/feature_store is whatever was mounted when
// it started, not necessarily this commit.
// Rollback: after apply, one SKU is read back with the views and the reader the Feature API uses. A commit that passes is
// kept in out/feature-repo.good; a failure after apply started applies that commit's definitions again (the registry is
// shared with stream-features, so a bad apply must not stay). The build stays failed.

// Copy DIR into the Airflow container, run `feast <args>` there on it, remove the copy.
// Local: compose needs no secrets for `exec`; AWS: the REAL EC2 .env so compose resolves the AWS overlay.
FEAST_SH = { String dir, String args -> """
  [ "\$DATA_STORAGE" != s3 ] || install -m 600 /repo/.env .env
  c="scripts/shared/ci_compose.sh --profile airflow"
  repo=/tmp/feature-repo-\$BUILD_NUMBER
  \$c exec -T -u 0 airflow rm -rf \$repo
  \$c cp ${dir} airflow:\$repo
  rc=0
  \$c exec -T airflow python -c \\
    "import sys; sys.path.insert(0, '/opt/airflow/dags'); import ml_feature_materialize as m; m.REPO = '\$repo'; m.run_feast(${args})" || rc=\$?
  \$c exec -T -u 0 airflow rm -rf \$repo
  exit \$rc
""" }
// The Feature API's views for one SKU, through the Feature API's own reader (feature_store/check_online.py): batch from
// the active publication (DB1/DB2), 24h stream from DB0 with the registry just applied. Fails on a missing batch value.
// The SKU exists on the target: AWS = the first of PLATFORM_EVAL_SKUS, local = APP-00001 (exists in every generator config).
CHECK_SKU = env.PLATFORM_TARGET == 'aws' && env.PLATFORM_EVAL_SKUS ? env.PLATFORM_EVAL_SKUS.split(',')[0].trim() : 'APP-00001'
CHECK_ARGS = "'check-online', '${CHECK_SKU}'"

// PLATFORM_TARGET (Jenkins global env, jenkins.yaml): local = Compose + kind; aws = docker-compose.aws.yml (S3, ECR, EKS).
// Parameter defaults follow it, so a build started without parameters deploys to the machine Jenkins runs on.
if (!(env.PLATFORM_TARGET in ['local', 'aws'])) error "PLATFORM_TARGET must be local or aws, got '${env.PLATFORM_TARGET}'"
def AWS = env.PLATFORM_TARGET == 'aws'

pipeline {
  agent any
  options { timestamps(); disableConcurrentBuilds(); timeout(time: 20, unit: 'MINUTES') }
  parameters {
    string(name: 'COMMIT', defaultValue: '', description: 'Commit to deploy; ci passes the one it tested. Empty = main HEAD')
    choice(name: 'DATA_STORAGE', choices: AWS ? ['s3', 'minio'] : ['minio', 's3'], description: 's3 = Jenkins on EC2: uses the machine .env + AWS overlay')
  }
  environment {
    DATA_STORAGE = "${params.DATA_STORAGE}"
  }
  stages {
    // P3-09: deploy exactly the commit ci tested (ci passes COMMIT); the Jenkinsfile itself is read from main HEAD.
    stage('Checkout tested commit') {
      when { expression { params.COMMIT } }
      steps { sh 'git checkout -q --detach "$COMMIT"' }
    }
    stage('Test') {
      steps {
        sh '''uv run --python 3.12 pytest -q tests/unit/dags/test_ml_feature_materialize.py tests/unit/test_feature_names.py \
              tests/unit/test_feature_publication.py tests/unit/test_replay_return_events.py'''
      }
    }
    // Shows which entities / views / sources would be added, changed or deleted; nothing is written.
    stage('feast plan') {
      steps { sh FEAST_SH('feature_store', "'plan'") }
    }
    stage('feast apply') {
      steps {
        script { env.APPLY_STARTED = 'true' }  // from here on a failure has touched the shared registry
        sh FEAST_SH('feature_store', "'apply'")
      }
    }
    stage('Check') {
      steps { sh FEAST_SH('feature_store', CHECK_ARGS) }
    }
    stage('Keep as last good') {
      steps { sh 'mkdir -p out && git rev-parse HEAD > out/feature-repo.good' }
    }
  }
  post {
    failure {
      script {
        if (env.APPLY_STARTED != 'true') {
          echo 'Failed before feast apply: nothing was changed, no rollback needed.'
        } else if (!fileExists('out/feature-repo.good')) {
          echo 'ROLLBACK NOT POSSIBLE: no commit has passed Check yet (first apply). The failed definitions stay registered.'
        } else {
          sh 'rm -rf out/feature-repo-good && mkdir -p out/feature-repo-good && git archive "$(cat out/feature-repo.good)" feature_store | tar -x -C out/feature-repo-good'
          sh FEAST_SH('out/feature-repo-good/feature_store', "'apply'")
          sh FEAST_SH('out/feature-repo-good/feature_store', CHECK_ARGS)
          echo "Rolled back to the definitions of ${readFile('out/feature-repo.good').trim()}; the build stays failed."
        }
      }
    }
    // cleanup runs after failure (always would run first and delete the .env the rollback needs).
    cleanup { sh 'rm -f .env' }
  }
}
