#!/usr/bin/env bash
# Rollback for the agent jobs (feature-api-agents, coordinator): keep what runs before the job changes it, put it back
# when the job fails. The build stays failed.
#
#   scripts/llm/agent_release.sh save    DIR RESOURCE...
#   scripts/llm/agent_release.sh restore DIR RESOURCE...
#
# RESOURCE is helm/<release> (namespace serving-api) or <kind>/<name> (namespace kagent), e.g. agent/data-agent,
# configmap/agent-prompts. A Helm release is kept as its revision number and restored with `helm rollback`. A kagent
# object is kept as the config it was last `kubectl apply`-ed with (no status, no resourceVersion), so it applies back
# cleanly; a restored agent must become Ready again. Something that did not exist yet is not saved and is left as is.
# KCTX = kube context.
set -euo pipefail
command=$1 dir=$2
shift 2
kc=(kubectl --context "$KCTX" -n kagent)
helm=(helm --kube-context "$KCTX" -n serving-api)
revision() { "${helm[@]}" status "$1" -o json | python3 -c 'import json, sys; print(json.load(sys.stdin)["version"])'; }
mkdir -p "$dir"
failed=0
for resource in "$@"; do
  file="$dir/${resource/\//-}"
  name=${resource#*/}
  case "$command:$resource" in
    save:helm/*) revision "$name" > "$file" 2>/dev/null || rm -f "$file" ;;
    save:*) "${kc[@]}" apply view-last-applied "$resource" -o yaml > "$file" 2>/dev/null || rm -f "$file" ;;
    restore:*)
      if [[ ! -f $file ]]; then
        echo "$resource: did not exist before this run, left as is"
      elif [[ $resource == helm/* ]]; then
        if [[ $(revision "$name") == "$(cat "$file")" ]]; then
          echo "$resource: still at revision $(cat "$file")"
        else
          "${helm[@]}" rollback "$name" "$(cat "$file")" --wait --timeout 4m || failed=1
        fi
      else
        "${kc[@]}" apply -f "$file" || failed=1
        if [[ $resource == agent/* ]]; then
          "${kc[@]}" wait "$resource" --for=condition=Ready --timeout=180s || failed=1
        fi
      fi
      ;;
    *) echo "usage: $0 save|restore DIR RESOURCE..." >&2; exit 2 ;;
  esac
done
exit "$failed"
