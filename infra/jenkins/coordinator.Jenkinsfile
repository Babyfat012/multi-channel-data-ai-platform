// CI/CD Coordinator Agent: check manifest → prompt from Langfuse → register candidate → deploy → eval → promote to stable
// in agentregistry → agent card via the A2A gateway.
// Gateway API key taken from Vault (secret/platform/agentgateway) via the read-only token `vault-ci-token`.
// Rollback: the running Coordinator and the prompts ConfigMap are kept before the prompts sync; a failure
// after that puts both back (the ConfigMap is shared by the 3 agents, so all of it). The build stays failed.
RELEASE = 'configmap/agent-prompts agent/coordinator'

// PLATFORM_TARGET (Jenkins global env, jenkins.yaml): local = Compose + kind; aws = docker-compose.aws.yml (S3, ECR, EKS).
// Parameter defaults follow it, so a build started without parameters deploys to the machine Jenkins runs on.
if (!(env.PLATFORM_TARGET in ['local', 'aws'])) error "PLATFORM_TARGET must be local or aws, got '${env.PLATFORM_TARGET}'"
def AWS = env.PLATFORM_TARGET == 'aws'

pipeline {
  agent any
  options { timestamps(); disableConcurrentBuilds() }
  parameters {
    string(name: 'COMMIT', defaultValue: '', description: 'Commit to deploy; ci passes the one it tested. Empty = main HEAD')
    string(name: 'TARGET_CONTEXT', defaultValue: AWS ? env.PLATFORM_KUBE_CONTEXT : 'kind-platform', description: 'Kubecontext from the deployment kubeconfig')
    string(name: 'KUBE_CREDENTIAL', defaultValue: 'kind-kubeconfig', description: 'Jenkins file credential containing the target kubeconfig')
    string(name: 'EVAL_TIMEOUT', defaultValue: '600', description: 'Seconds to wait per eval question; the Coordinator calls the CPU LLM over many rounds. A short timeout abandons running sessions and piles load on the LLM (06/11: 180 s ⇒ 9/12)')
    string(name: 'EVAL_SKUS', defaultValue: AWS ? env.PLATFORM_EVAL_SKUS : '', description: 'SKUs to evaluate agents on; empty = APP-00001..APP-00012, AWS fills its own set')
  }
  environment {
    EVAL_SKUS = "${params.EVAL_SKUS}"
    EVAL_TIMEOUT = "${params.EVAL_TIMEOUT}"
    KCTX = "${params.TARGET_CONTEXT}"
    TAG = "${params.COMMIT ?: env.GIT_COMMIT ?: env.BUILD_NUMBER}"
    VAULT_ADDR = 'http://localhost:8200'
  }
  stages {
    // P3-09: deploy exactly the commit ci tested (ci passes COMMIT); the Jenkinsfile itself is read from main HEAD.
    stage('Checkout tested commit') {
      when { expression { params.COMMIT } }
      steps { sh 'git checkout -q --detach "$COMMIT"' }
    }
    stage('Validate') {
      steps {
        withCredentials([file(credentialsId: params.KUBE_CREDENTIAL, variable: 'KUBECONFIG')]) {
          sh 'kubectl --context $KCTX apply --dry-run=server -f infra/k8s/agents/coordinator.yaml -f infra/k8s/agents/coordinator-keda.yaml'
        }
      }
    }
    stage('Keep running release') {
      steps {
        withCredentials([file(credentialsId: params.KUBE_CREDENTIAL, variable: 'KUBECONFIG')]) {
          sh "scripts/llm/agent_release.sh save out/release-\$BUILD_NUMBER ${RELEASE}"
        }
      }
    }
    stage('Sync prompts from Langfuse') {
      steps {
        script { env.DEPLOY_STARTED = 'true' }  // from here on a failure has touched the running release
        withCredentials([file(credentialsId: params.KUBE_CREDENTIAL, variable: 'KUBECONFIG')]) {
          // System prompt: take the `production` version from Langfuse → ConfigMap agent-prompts (Agents read it via systemMessageFrom).
          // Keeps the prompts deployed before this run: a later failure publishes them again (post failure).
          // Only the prompts this job evaluates; another agent's new prompt waits for its own job.
          sh 'python3 scripts/llm/sync_agent_prompts.py --save out/agent-prompts-$BUILD_NUMBER.json coordinator'
        }
      }
    }
    stage('Register candidate') {
      steps {
        withCredentials([file(credentialsId: params.KUBE_CREDENTIAL, variable: 'KUBECONFIG')]) {
          sh 'python3 -m scripts.llm.publish_agentregistry --tag "$TAG" coordinator'
        }
      }
    }
    stage('Deploy') {
      steps {
        withCredentials([file(credentialsId: params.KUBE_CREDENTIAL, variable: 'KUBECONFIG')]) {
          sh '''
            kubectl --context $KCTX apply -f infra/k8s/agents/coordinator.yaml -f infra/k8s/agents/coordinator-keda.yaml
            kubectl --context $KCTX -n kagent wait agent/coordinator --for=condition=Ready --timeout=180s
          '''
        }
      }
    }
    stage('Eval agent') {
      steps {
        withCredentials([string(credentialsId: 'vault-ci-token', variable: 'VAULT_TOKEN'),
                         file(credentialsId: params.KUBE_CREDENTIAL, variable: 'KUBECONFIG')]) {
          sh 'EVAL_AGENT=coordinator python3 -m scripts.llm.eval_agent_ci'
        }
      }
    }
    stage('Smoke A2A') {
      steps {
        withCredentials([string(credentialsId: 'vault-ci-token', variable: 'VAULT_TOKEN'),
                         file(credentialsId: params.KUBE_CREDENTIAL, variable: 'KUBECONFIG')]) {
          // Through a port-forward from this agent, not a smoke pod: a key passed to `kubectl run --env` lands in the pod spec.
          sh '''
            set +x
            eval "$(scripts/shared/vault_env.sh agentgateway)"
            kubectl --context $KCTX -n agentgateway port-forward svc/agentgateway 18301:3000 >/dev/null & pf=$!
            trap "kill $pf" EXIT
            for i in $(seq 1 20); do curl -s -o /dev/null localhost:18301 && break; sleep 1; done
            curl -sf -H "Authorization: Bearer $AGW_AGENT_KEY" http://localhost:18301/a2a/coordinator/.well-known/agent-card.json \
              | grep -q '"name":"coordinator"'
          '''
        }
      }
    }
    stage('Promote to stable') {
      steps {
        withCredentials([file(credentialsId: params.KUBE_CREDENTIAL, variable: 'KUBECONFIG')]) {
          // Only reached when every check passed.
          sh 'python3 -m scripts.llm.publish_agentregistry --tag stable coordinator'
        }
      }
    }
  }
  post {
    always { archiveArtifacts artifacts: 'out/agent-eval*.json*', allowEmptyArchive: true }
    // Anti-repeat (D14): a prompt this run deployed and that failed goes back to its previous text on Langfuse,
    // so release-watch does not start the job again for it. No-op when the run failed before syncing prompts.
    // Then the rollback; the ConfigMap goes back AFTER --revert, which compares it with the saved prompts.
    failure {
      withCredentials([file(credentialsId: params.KUBE_CREDENTIAL, variable: 'KUBECONFIG')]) {
        sh 'python3 scripts/llm/sync_agent_prompts.py --revert out/agent-prompts-$BUILD_NUMBER.json coordinator || echo "prompt revert FAILED"'
        script {
          if (env.DEPLOY_STARTED != 'true') {
            echo 'Failed before the prompts sync: nothing was changed, no rollback needed.'
          } else {
            sh "scripts/llm/agent_release.sh restore out/release-\$BUILD_NUMBER ${RELEASE}"
            echo 'Rolled back to the Coordinator and prompts that ran before this build; the build stays failed.'
          }
        }
      }
    }
    // This build's saved release and prompts; cleanup runs after failure, so the rollback has used them.
    cleanup { sh 'rm -rf out/release-$BUILD_NUMBER out/agent-prompts-$BUILD_NUMBER.json' }
  }
}
