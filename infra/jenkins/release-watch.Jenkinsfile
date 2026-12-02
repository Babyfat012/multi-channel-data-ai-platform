// release-watch (diagram D10 + D14): every 15 minutes (cron in jenkins.yaml), releases made outside git start their
// deploy job: a new MLflow `challenger` ⇒ return-risk; a changed Langfuse `production` prompt ⇒ feature-api-agents
// (data-agent, model-agent) or coordinator. Polling, not webhooks: Jenkins listens on loopback and needs a login,
// MLflow's webhooks fire on every alias and block private IPs, and Langfuse 2.x has none.
// Each release is started once: return-risk tags the challenger it reviews (cd_build); a failed agent job publishes
// the previous prompt text again, so the texts match. See scripts/shared/release_watch.py.

// PLATFORM_TARGET (Jenkins global env, jenkins.yaml): local = Compose + kind; aws = docker-compose.aws.yml (S3, ECR, EKS).
// Parameter defaults follow it, so a build started without parameters deploys to the machine Jenkins runs on.
if (!(env.PLATFORM_TARGET in ['local', 'aws'])) error "PLATFORM_TARGET must be local or aws, got '${env.PLATFORM_TARGET}'"
def AWS = env.PLATFORM_TARGET == 'aws'

pipeline {
  // No agent at the top: waiting for an agent job must not hold the only executor that job needs.
  agent none
  options { timestamps(); disableConcurrentBuilds() }
  parameters {
    string(name: 'TARGET_CONTEXT', defaultValue: AWS ? env.PLATFORM_KUBE_CONTEXT : 'kind-platform', description: 'Kubecontext from the deployment kubeconfig')
    string(name: 'KUBE_CREDENTIAL', defaultValue: 'kind-kubeconfig', description: 'Jenkins file credential containing the target kubeconfig')
  }
  environment {
    KCTX = "${params.TARGET_CONTEXT}"
    MLFLOW = 'uv run --no-project --with mlflow-skinny==3.17.0 python'
  }
  stages {
    stage('Check MLflow + Langfuse') {
      agent any
      steps {
        withCredentials([file(credentialsId: params.KUBE_CREDENTIAL, variable: 'KUBECONFIG')]) {
          script {
            // Exit 1 = one source unreadable; the other source's jobs are still in the file.
            env.WATCH_STATUS = sh(returnStatus: true, script: 'mkdir -p out && $MLFLOW -m scripts.shared.release_watch > out/release-watch.txt')
            env.WATCH_JOBS = readFile('out/release-watch.txt').trim()
          }
        }
      }
    }
    stage('Start deploys') {
      steps {
        script {
          for (job in (env.WATCH_JOBS ? env.WATCH_JOBS.split('\n') : [])) {
            echo "Starting ${job}"
            // Agent jobs: wait, so the next run cannot queue the same prompt again while this one still deploys it.
            // return-risk: do not wait, it waits up to a day for a human (it tags the challenger as it starts).
            build job: job, wait: job != 'return-risk', propagate: false
          }
          if (env.WATCH_STATUS != '0') { unstable('MLflow or Langfuse could not be read: see the Check stage log') }
        }
      }
    }
  }
}
