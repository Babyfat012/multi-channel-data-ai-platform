// LLM serving (diagram: "llm-serving"): model A = llama.cpp × 2 behind the llm-d EPP, branch B = llama.cpp 0.5B, both behind
// agentgateway (infra/k8s/agents/llm.yaml, ab-llm-small.yaml, agentgateway.yaml). Started by a green ci (D4).
// Deploy → Smoke (EPP sees every replica, one chat through gateway → EPP) → A/B gate (keep B only if it wins: scale B up,
// eval A and B on the same SKUs, record keep/drop in agentregistry, B in or out of the gateway split, scale B down if it lost).
// Rollback: the revisions of deploy/qwen and deploy/epp are kept before Deploy; a failure in Deploy or Smoke
// rolls each one that changed back to its kept revision. A losing branch B is handled by the A/B gate itself (scaled to 0),
// so a failure there rolls nothing back. The build stays failed.

// Revision of each Deployment, kept in out/ before Deploy and compared with the live one when rolling back.
REVISION = 'kubectl --context $KCTX -n llm get deploy/$d -o jsonpath="{.metadata.annotations.deployment\\.kubernetes\\.io/revision}"'
KEEP_SH = """
  mkdir -p out
  for d in qwen epp; do ${REVISION} > out/llm-\$BUILD_NUMBER-\$d.rev 2>/dev/null || rm -f out/llm-\$BUILD_NUMBER-\$d.rev; done
"""
UNDO_SH = """
  for d in qwen epp; do
    f=out/llm-\$BUILD_NUMBER-\$d.rev
    if [ ! -s \$f ]; then echo "\$d: did not exist before this run, left as is"; continue; fi
    if [ "\$(${REVISION})" = "\$(cat \$f)" ]; then echo "\$d: still at revision \$(cat \$f)"; continue; fi
    kubectl --context \$KCTX -n llm rollout undo deploy/\$d --to-revision=\$(cat \$f)
    kubectl --context \$KCTX -n llm rollout status deploy/\$d --timeout=15m
  done
"""
// PLATFORM_TARGET (Jenkins global env, jenkins.yaml): local = Compose + kind; aws = docker-compose.aws.yml (S3, ECR, EKS).
// Parameter defaults follow it, so a build started without parameters deploys to the machine Jenkins runs on.
if (!(env.PLATFORM_TARGET in ['local', 'aws'])) error "PLATFORM_TARGET must be local or aws, got '${env.PLATFORM_TARGET}'"
def AWS = env.PLATFORM_TARGET == 'aws'

pipeline {
  agent any
  options { timestamps(); disableConcurrentBuilds(); timeout(time: 90, unit: 'MINUTES') }
  parameters {
    string(name: 'COMMIT', defaultValue: '', description: 'Commit to deploy; ci passes the one it tested. Empty = main HEAD')
    string(name: 'TARGET_CONTEXT', defaultValue: AWS ? env.PLATFORM_KUBE_CONTEXT : 'kind-platform', description: 'Kubecontext from the deployment kubeconfig')
    string(name: 'KUBE_CREDENTIAL', defaultValue: 'kind-kubeconfig', description: 'Jenkins file credential containing the target kubeconfig')
    string(name: 'EVAL_SKUS', defaultValue: AWS ? env.PLATFORM_EVAL_SKUS : '', description: 'SKUs to evaluate both branches on; empty = APP-00001..APP-00012, AWS fills its own set')
  }
  environment {
    KCTX = "${params.TARGET_CONTEXT}"
    EVAL_SKUS = "${params.EVAL_SKUS}"
    VAULT_ADDR = 'http://localhost:8200'
  }
  stages {
    // P3-09: deploy exactly the commit ci tested (ci passes COMMIT); the Jenkinsfile itself is read from main HEAD.
    stage('Checkout tested commit') {
      when { expression { params.COMMIT } }
      steps { sh 'git checkout -q --detach "$COMMIT"' }
    }
    stage('Deploy llama.cpp + llm-d EPP') {
      steps {
        withCredentials([file(credentialsId: params.KUBE_CREDENTIAL, variable: 'KUBECONFIG')]) {
          sh KEEP_SH
          script { env.DEPLOY_STARTED = 'true' }  // from here until the A/B gate, a failure rolls qwen + epp back
          // First start downloads the model into each replica (~1 GB): up to 10 minutes.
          // The gateway goes through the allowlist gate, never `kubectl apply` of the git file: that file keeps branch B
          // in the 50/50 split, and only the gate drops B when its A/B decision is not `keep` (B may have 0 pods).
          sh '''
            kubectl --context $KCTX apply -f infra/k8s/agents/llm.yaml
            kubectl --context $KCTX -n llm rollout status deploy/epp --timeout=5m
            kubectl --context $KCTX -n llm rollout status deploy/qwen --timeout=15m
            python3 -m scripts.llm.check_gateway_allowlist --tag stable --apply
          '''
        }
      }
    }
    stage('Smoke') {
      steps {
        // Gateway key from Vault, like every other CI job (one source for CI; setup_vault copies it from the k8s Secret).
        withCredentials([string(credentialsId: 'vault-ci-token', variable: 'VAULT_TOKEN'),
                         file(credentialsId: params.KUBE_CREDENTIAL, variable: 'KUBECONFIG')]) {
          sh '''
            set +x
            eval "$(scripts/shared/vault_env.sh agentgateway)"
            kubectl --context $KCTX -n agentgateway port-forward svc/agentgateway 18300:3000 >/dev/null & pf=$!
            trap "kill $pf" EXIT
            sleep 3
            python3 -m scripts.llm.smoke_llm_serving
          '''
        }
      }
    }
    stage('A/B gate') {
      steps {
        script { env.AB_STARTED = 'true' }
        withCredentials([string(credentialsId: 'vault-ci-token', variable: 'VAULT_TOKEN'),
                         file(credentialsId: params.KUBE_CREDENTIAL, variable: 'KUBECONFIG')]) {
          sh 'python3 -m scripts.llm.ab_gate'
        }
      }
    }
  }
  post {
    always { archiveArtifacts artifacts: 'out/agent-eval-data-agent*-features*.json*', allowEmptyArchive: true }
    failure {
      script {
        if (env.DEPLOY_STARTED == 'true' && env.AB_STARTED != 'true') {
          withCredentials([file(credentialsId: params.KUBE_CREDENTIAL, variable: 'KUBECONFIG')]) { sh UNDO_SH }
          echo 'Rolled qwen + epp back to the revisions that ran before this build; the build stays failed.'
        }
      }
    }
    // This build's kept revisions; cleanup runs after failure, so the rollback has used them.
    cleanup { sh 'rm -f out/llm-$BUILD_NUMBER-*.rev' }
  }
}
