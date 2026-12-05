// CI/CD MCP server + Agent: test → build image Feature API (MCP tool) → helm --atomic
// → sync system prompts from Langfuse → deploy Agents that use those MCP tools → smoke test via agentgateway. Secrets in Vault (secret/platform/*); Jenkins only holds
// the read-only token `vault-ci-token` and `kind-kubeconfig`.
// Rollback: the running release is kept before Deploy (3 Helm revisions, the two agents, the prompts
// ConfigMap). A failure after Deploy started puts it back and re-applies the gateway allowlist of the `stable` versions;
// the build stays failed. `stable` moves only after every check passed, so it always names the release to go back to.
RELEASE = 'helm/feature-api helm/policy-api helm/mcp-server configmap/agent-prompts agent/data-agent agent/model-agent'

// PLATFORM_TARGET (Jenkins global env, jenkins.yaml): local = Compose + kind; aws = docker-compose.aws.yml (S3, ECR, EKS).
// Parameter defaults follow it, so a build started without parameters deploys to the machine Jenkins runs on.
if (!(env.PLATFORM_TARGET in ['local', 'aws'])) error "PLATFORM_TARGET must be local or aws, got '${env.PLATFORM_TARGET}'"
def AWS = env.PLATFORM_TARGET == 'aws'

pipeline {
  agent any
  options { timestamps(); disableConcurrentBuilds() }
  parameters {
    string(name: 'COMMIT', defaultValue: '', description: 'Commit to deploy; ci passes the one it tested. Empty = main HEAD')
    choice(name: 'DATA_STORAGE', choices: AWS ? ['s3', 'minio'] : ['minio', 's3'], description: 'Use s3 and Pod Identity on EKS')
    string(name: 'CLOUD_REGION', defaultValue: AWS ? env.PLATFORM_AWS_REGION : 'ap-southeast-1', description: 'AWS region for S3')
    string(name: 'CLOUD_LAKEHOUSE_BUCKET', defaultValue: AWS ? env.PLATFORM_LAKEHOUSE_BUCKET : '', description: 'Required when DATA_STORAGE=s3')
    string(name: 'IMAGE_REGISTRY', defaultValue: AWS ? env.PLATFORM_IMAGE_REGISTRY : 'localhost:5001', description: 'Registry namespace prefix; use ECR for cloud')
    string(name: 'TARGET_CONTEXT', defaultValue: AWS ? env.PLATFORM_KUBE_CONTEXT : 'kind-platform', description: 'Kubecontext from the deployment kubeconfig')
    string(name: 'KUBE_CREDENTIAL', defaultValue: 'kind-kubeconfig', description: 'Jenkins file credential containing the target kubeconfig')
    string(name: 'EVAL_SKUS', defaultValue: AWS ? env.PLATFORM_EVAL_SKUS : '', description: 'SKUs to evaluate agents on; empty = APP-00001..APP-00012, AWS fills its own set')
  }
  environment {
    EVAL_SKUS = "${params.EVAL_SKUS}"
    PLATFORM_STORAGE = "${params.DATA_STORAGE}"
    AWS_REGION = "${params.CLOUD_REGION}"
    LAKEHOUSE_BUCKET = "${params.CLOUD_LAKEHOUSE_BUCKET}"
    REGISTRY = "${params.IMAGE_REGISTRY}"
    KCTX = "${params.TARGET_CONTEXT}"
    VAULT_ADDR = 'http://localhost:8200'
    TAG = "${params.COMMIT ?: env.GIT_COMMIT ?: env.BUILD_NUMBER}"
  }
  stages {
    // P3-09: deploy exactly the commit ci tested (ci passes COMMIT); the Jenkinsfile itself is read from main HEAD.
    stage('Checkout tested commit') {
      when { expression { params.COMMIT } }
      steps { sh 'git checkout -q --detach "$COMMIT"' }
    }
    stage('Test') {
      steps {
        sh 'uv run --no-project --python 3.12 --with-requirements serving/requirements-dev.txt pytest serving/tests -q -o pythonpath=. --cov=serving --cov-fail-under=90'
      }
    }
    stage('Build') {
      steps { sh 'docker build -f infra/docker/Dockerfile.serving -t platform-serving-api:$TAG .' }
    }
    stage('Push') {
      steps { sh 'python3 -m scripts.shared.push_images platform-serving-api:$TAG' }
    }
    stage('Keep running release') {
      steps {
        withCredentials([file(credentialsId: params.KUBE_CREDENTIAL, variable: 'KUBECONFIG')]) {
          sh "scripts/llm/agent_release.sh save out/release-\$BUILD_NUMBER ${RELEASE}"
        }
      }
    }
    stage('Deploy serving API') {
      steps {
        script { env.DEPLOY_STARTED = 'true' }  // from here on a failure has touched the running release
        withCredentials([string(credentialsId: 'vault-ci-token', variable: 'VAULT_TOKEN'),
                         file(credentialsId: params.KUBE_CREDENTIAL, variable: 'KUBECONFIG')]) {
          // helm upgrade --atomic: if the new pod is not Ready in time ⇒ automatic rollback to the previous revision.
          sh '''
            set +x
            if [ "$PLATFORM_STORAGE" = minio ]; then eval "$(scripts/shared/vault_env.sh minio)"; fi
            eval "$(scripts/shared/vault_env.sh postgres)"
            if [ "$PLATFORM_STORAGE" = s3 ]; then
              # Enable RAG (registry already on S3); without it policy-api never gets Ready and the release rolls back.
              export FEAST_RAG_REGISTRY="s3://$LAKEHOUSE_BUCKET/feature-store/rag-registry.db"
            fi
            SKIP_BUILD_PUSH=1 REPLICAS=2 python3 -m scripts.ml.deploy_serving_api "$TAG"
          '''
        }
      }
    }
    stage('Register candidate') {
      steps {
        withCredentials([file(credentialsId: params.KUBE_CREDENTIAL, variable: 'KUBECONFIG')]) {
          // agentregistry: this commit's agents + MCP server under tag $TAG (history: arctl get agent <name> --all-tags).
          sh 'python3 -m scripts.llm.publish_agentregistry --tag "$TAG"'
        }
      }
    }
    stage('Gateway allowlist') {
      steps {
        withCredentials([file(credentialsId: params.KUBE_CREDENTIAL, variable: 'KUBECONFIG')]) {
          // The gateway may only expose agents/tools registered under $TAG; then apply it (MCP backend = mcp-server).
          script { env.ALLOWLIST_APPLIED = 'true' }
          sh 'python3 -m scripts.llm.check_gateway_allowlist --tag "$TAG" --apply'
        }
      }
    }
    stage('Sync prompts from Langfuse') {
      steps {
        withCredentials([file(credentialsId: params.KUBE_CREDENTIAL, variable: 'KUBECONFIG')]) {
          // System prompt: take the `production` version from Langfuse → ConfigMap agent-prompts (Agents read it via systemMessageFrom).
          // Keeps the prompts deployed before this run: a later failure publishes them again (post failure).
          // Only the prompts this job evaluates; another agent's new prompt waits for its own job.
          sh 'python3 scripts/llm/sync_agent_prompts.py --save out/agent-prompts-$BUILD_NUMBER.json data-agent model-agent'
        }
      }
    }
    stage('Deploy Agent') {
      steps {
        withCredentials([file(credentialsId: params.KUBE_CREDENTIAL, variable: 'KUBECONFIG')]) {
          sh '''
            kubectl --context $KCTX apply -f infra/k8s/agents/data-agent.yaml -f infra/k8s/agents/model-agent.yaml \
              -f infra/k8s/agents/data-agent-keda.yaml -f infra/k8s/agents/model-agent-keda.yaml
            kubectl --context $KCTX -n kagent wait agent/data-agent agent/model-agent --for=condition=Ready --timeout=180s
          '''
        }
      }
    }
    stage('Eval agent') {
      steps {
        withCredentials([string(credentialsId: 'vault-ci-token', variable: 'VAULT_TOKEN'),
                         file(credentialsId: params.KUBE_CREDENTIAL, variable: 'KUBECONFIG')]) {
          // Agent 1 is evaluated on features; Agent 2 on two tools: prediction (vs KServe) and RAG (vs rag/corpus).
          sh '''
            python3 -m scripts.llm.eval_agent_ci
            EVAL_AGENT=model-agent EVAL_TASK=predict python3 -m scripts.llm.eval_agent_ci
            EVAL_AGENT=model-agent EVAL_TASK=policy python3 -m scripts.llm.eval_agent_ci
          '''
        }
      }
    }
    stage('Smoke') {
      steps {
        withCredentials([file(credentialsId: params.KUBE_CREDENTIAL, variable: 'KUBECONFIG')]) {
          // kagent lists tools through the gateway itself; a missing tool = MCP server or gateway broken.
          sh '''
            tools=$(kubectl --context $KCTX -n kagent get remotemcpserver feature-tools -o jsonpath='{.status.discoveredTools[*].name}')
            echo "tools: $tools"
            for t in get_sku_features get_policy_chunks search_policy_chunks predict_return_risk; do
              echo "$tools" | grep -qw "$t" || { echo "missing tool $t"; exit 1; }
            done
          '''
        }
      }
    }
    stage('Promote to stable') {
      steps {
        withCredentials([file(credentialsId: params.KUBE_CREDENTIAL, variable: 'KUBECONFIG')]) {
          // Only reached when every check passed: these versions become `stable` in agentregistry.
          sh 'python3 -m scripts.llm.publish_agentregistry --tag stable feature-tools data-agent model-agent'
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
        sh 'python3 scripts/llm/sync_agent_prompts.py --revert out/agent-prompts-$BUILD_NUMBER.json data-agent model-agent || echo "prompt revert FAILED"'
        script {
          if (env.DEPLOY_STARTED != 'true') {
            echo 'Failed before Deploy: nothing was changed, no rollback needed.'
          } else {
            sh "scripts/llm/agent_release.sh restore out/release-\$BUILD_NUMBER ${RELEASE}"
            // The allowlist of this run is applied before the eval; go back to the one of the last release that passed.
            if (env.ALLOWLIST_APPLIED == 'true') sh 'python3 -m scripts.llm.check_gateway_allowlist --tag stable --apply'
            echo 'Rolled back to the release that ran before this build; the build stays failed.'
          }
        }
      }
    }
    // This build's saved release and prompts; cleanup runs after failure, so the rollback has used them.
    cleanup { sh 'rm -rf out/release-$BUILD_NUMBER out/agent-prompts-$BUILD_NUMBER.json' }
  }
}
