// CI on every commit to main (diagram D1 → D2: Developer pushes to GitHub, Jenkins runs the tests). Polled every
// 5 minutes (jenkins.yaml); tests only, no build and no deploy. The only CI runner: there is no GitHub Actions.
pipeline {
  agent any
  options { timestamps(); disableConcurrentBuilds(); timeout(time: 40, unit: 'MINUTES') }
  stages {
    stage('Install') {
      steps { sh 'uv sync --frozen --python 3.12.13' }
    }
    stage('Ruff') {
      steps {
        sh 'uv run ruff format --check .'
        sh 'uv run ruff check .'
      }
    }
    stage('Contract registry') {
      steps { sh 'uv run python -m spark_jobs.lib.data_contracts check-registry --contracts-dir contracts' }
    }
    stage('Pytest') {
      steps { sh 'uv run pytest -q' }
    }
    // Every configured serving/ module (pyproject [tool.mutmut]); red when killed / all mutants <= 80%.
    stage('Mutation test serving/') {
      steps {
        sh 'uv run --no-project --python 3.12.13 --with-requirements serving/requirements-dev.txt python -m scripts.evidence.run_changed_mutation --all --output out/mutation-$BUILD_NUMBER'
      }
      post { always { archiveArtifacts artifacts: 'out/mutation-*/*', allowEmptyArchive: true } }
    }
    // Diagram "Publish contracts → DataHub": Jenkins only (GitHub Actions cannot reach the private DataHub), and only
    // when contracts/** changed. DataHub is not always on, so a failed publish marks this stage UNSTABLE and never turns
    // the build red: the contract and test stages above decide green. Re-run by hand once DataHub is up.
    stage('Publish contracts to DataHub') {
      when { changeset 'contracts/**' }
      steps {
        catchError(buildResult: 'SUCCESS', stageResult: 'UNSTABLE') {
          sh 'uv run --with acryl-datahub==1.7.0.14 python -m scripts.data.publish_datahub_contracts'
        }
      }
    }
  }
}
