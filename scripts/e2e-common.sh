#!/usr/bin/env bash
# Shared by the throwaway Docker and kind tests. A Docker volume is an
# atomic, daemon-wide claim even when two clients pick the same name.
e2e_id() { od -An -N12 -tx1 /dev/urandom | tr -d ' \n'; }

e2e_claim() {
  e2e_owner=$(e2e_id)
  e2e_lock="igloo-test-lock-$1"
  docker volume create --label "igloo.test=$e2e_owner" "$e2e_lock" >/dev/null || return 1
  e2e_owns_claim || { echo "Another test owns $1" >&2; return 1; }
}

e2e_owns_claim() {
  local owner
  owner=$(docker volume inspect --format '{{index .Labels "igloo.test"}}' "$e2e_lock") || return 1
  [[ -n "$owner" && "$owner" == "$e2e_owner" ]]
}

e2e_release() {
  if e2e_owns_claim; then docker volume rm "$e2e_lock" >/dev/null; fi
}

# Check labels as well as names: even an unlabelled volume left by an
# older installation must never be adopted. Fail closed on Docker errors.
e2e_check_project() {
  local listing
  : "${project:?}"
  listing=$(
    docker ps -a --format '{{.Names}} {{.Label "com.docker.compose.project"}}:{{.Label "igloo.test"}}' &&
    docker network ls --format '{{.Name}} {{.Label "com.docker.compose.project"}}:{{.Label "igloo.test"}}' &&
    docker volume ls --format '{{.Name}} {{.Label "com.docker.compose.project"}}:{{.Label "igloo.test"}}'
  ) || return 1
  awk -v p="$project" -v owner="$e2e_owner" '
    { split($2, labels, ":") }
    (labels[1] == p || index($1,p "_") == 1 || index($1,p "-") == 1) && labels[2] != owner {
      print "Refusing to touch existing resource " $1; exit 1
    }' <<<"$listing" >&2
}

e2e_start_project() {
  e2e_claim "compose-$project" || return 1
  if ! e2e_check_project; then e2e_release; return 1; fi
}

e2e_compose() {
  : "${work:?}" "${root:?}" "${env_file:?}"
  local variant=$1 overlay="$work/$1-labels.yml" section names name
  shift
  local -a base=(docker compose -p "$project" --project-directory "$root/deploy/single-vm"
    --env-file "$env_file" -f "$root/deploy/single-vm/docker-compose.yml")
  case "$variant" in
    pools) base+=(-f "$root/deploy/single-vm/compute-pool.yml") ;;
    sso) base+=(-f "$work/sso.yml") ;;
  esac
  # Label every component, including volumes and resources created before
  # an interrupted 'up'. Keep the ordinary installation free of test labels.
  if [[ ! -f "$overlay" ]]; then
    for section in services networks volumes; do
      names=$("${base[@]}" --profile '*' config "--$section") || return 1
      echo "$section:"
      for name in $names; do
        printf '  %s:\n    labels:\n      igloo.test: "%s"\n' "$name" "$e2e_owner"
      done
    done >"$overlay.tmp"
    mv "$overlay.tmp" "$overlay"
  fi
  "${base[@]}" -f "$overlay" "$@"
}

e2e_ports() {
  # Port zero asks Docker to allocate the binding at container startup.
  export IGLOO_PORT="${E2E_SQL_PORT:-0}" IGLOO_HTTP_PORT="${E2E_HTTP_PORT:-0}"
  export IGLOO_CONSOLE_PORT="${E2E_CONSOLE_PORT:-0}" IGLOO_FLIGHT_PORT="${E2E_FLIGHT_PORT:-0}"
  export IGLOO_ICEBERG_PORT="${E2E_ICEBERG_PORT:-0}" IGLOO_SHARING_PORT="${E2E_SHARING_PORT:-0}"
}
