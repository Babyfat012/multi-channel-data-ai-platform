// CD return-risk model (diagram D11 → D13): show challenger vs champion → ML Engineer approves → move MLflow alias
// `production` → deploy KServe (scripts/ml/deploy_return_risk.py reads that alias). Training (KFP) only sets
// `challenger`; this pipeline is the ONLY writer of `production`, and disableConcurrentBuilds keeps it single.
// Rollback (decision 9): the deploy checks that the predictor serves the new version (STORAGE_URI + one /predict). If the
// deploy fails, `production` goes back to the version it replaced (tag previous_production) and that one is deployed
// again with the same DEPLOY_SH; the build stays failed.

// deploy_return_risk loads .env (bucket, region, MinIO keys): AWS = the REAL EC2 .env; local = example + Vault.
DEPLOY_SH = '''
  set +x
  if [ "$PLATFORM_STORAGE" = s3 ]; then
    install -m 600 /repo/.env .env
  else
    { cat .env.example; scripts/shared/vault_env.sh minio | sed 's/^export //'; } > .env
  fi
  $MLFLOW -m scripts.ml.deploy_return_risk
'''
// PLATFORM_TARGET (Jenkins global env, jenkins.yaml): local = Compose + kind; aws = docker-compose.aws.yml (S3, ECR, EKS).
// Parameter defaults follow it, so a build started without parameters deploys to the machine Jenkins runs on.
if (!(env.PLATFORM_TARGET in ['local', 'aws'])) error "PLATFORM_TARGET must be local or aws, got '${env.PLATFORM_TARGET}'"
def AWS = env.PLATFORM_TARGET == 'aws'

pipeline {
  // No agent at the top: the Approve stage waits up to a day and must not hold the only executor (jenkins.yaml).
  agent none
  options { timestamps(); disableConcurrentBuilds() }
  parameters {
    choice(name: 'DATA_STORAGE', choices: AWS ? ['s3', 'minio'] : ['minio', 's3'], description: 's3 = Jenkins on EC2: the machine .env, S3 + Pod Identity on EKS')
    string(name: 'IMAGE_REGISTRY', defaultValue: AWS ? env.PLATFORM_IMAGE_REGISTRY : 'localhost:5001', description: 'Registry namespace prefix; use ECR for cloud')
    string(name: 'TARGET_CONTEXT', defaultValue: AWS ? env.PLATFORM_KUBE_CONTEXT : 'kind-platform', description: 'Kubecontext from the deployment kubeconfig')
    string(name: 'KUBE_CREDENTIAL', defaultValue: 'kind-kubeconfig', description: 'Jenkins file credential containing the target kubeconfig')
  }
  environment {
    PLATFORM_STORAGE = "${params.DATA_STORAGE}"
    REGISTRY = "${params.IMAGE_REGISTRY}"
    KCTX = "${params.TARGET_CONTEXT}"
    VAULT_ADDR = 'http://localhost:8200'
    TAG = "${env.GIT_COMMIT ?: env.BUILD_NUMBER}"
    MLFLOW = 'uv run --no-project --with mlflow-skinny==3.17.0 python'
  }
  stages {
    stage('Show challenger') {
      agent any
      steps {
        script {
          // stderr = the comparison for the reviewer (build log); stdout = the version under review.
          // cd_build tag = this version was tried: release-watch does not start this job for it again.
          env.CHALLENGER = sh(returnStdout: true, script: '$MLFLOW -m scripts.ml.promote_return_risk show --mark-build "$BUILD_NUMBER"').trim()
        }
      }
    }
    stage('Approve') {
      steps {
        timeout(time: 24, unit: 'HOURS') {
          script {
            env.APPROVER = input(message: "Promote return-risk v${env.CHALLENGER} to production? Read the comparison above.",
                                 ok: 'Approve', submitterParameter: 'APPROVER')
          }
        }
      }
    }
    stage('Promote') {
      agent any
      steps {
        // Re-checks that CHALLENGER is still the challenger: a training run during the wait must not slip through.
        sh '$MLFLOW -m scripts.ml.promote_return_risk promote --version "$CHALLENGER" --approved-by "$APPROVER"'
      }
    }
    stage('Deploy model') {
      agent any
      steps {
        withCredentials([string(credentialsId: 'vault-ci-token', variable: 'VAULT_TOKEN'),
                         file(credentialsId: params.KUBE_CREDENTIAL, variable: 'KUBECONFIG')]) {
          sh DEPLOY_SH
        }
      }
      post {
        failure {
          script {
            def restored = sh(returnStdout: true, script: '$MLFLOW -m scripts.ml.promote_return_risk rollback --version "$CHALLENGER"').trim()
            if (restored) {
              withCredentials([string(credentialsId: 'vault-ci-token', variable: 'VAULT_TOKEN'),
                               file(credentialsId: params.KUBE_CREDENTIAL, variable: 'KUBECONFIG')]) { sh DEPLOY_SH }
              echo "Rolled back to return-risk v${restored}; the build stays failed."
            }
          }
        }
        // cleanup runs after failure (always would run first and delete the .env the rollback needs).
        cleanup { sh 'rm -f .env' }
      }
    }
  }
}
