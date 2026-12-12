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

# Compose labels identify the project exactly. Standalone containers and
# volumes are addressed by name, even if another project created them.
e2e_check_project() {
  local listing
  : "${project:?}"
  listing=$(
    docker ps -a --format '{{.Names}} {{.Label "com.docker.compose.project"}}:{{.Label "igloo.test"}}' &&
    docker network ls --format '{{.Name}} {{.Label "com.docker.compose.project"}}:{{.Label "igloo.test"}}' &&
    docker volume ls --format '{{.Name}} {{.Label "com.docker.compose.project"}}:{{.Label "igloo.test"}}'
  ) || return 1
  awk -v p="$project" -v owner="$e2e_owner" -v names="$e2e_names" -v aux="$e2e_aux" -v workers="${workers:-1}" '
    BEGIN {
      split(names, list)
      for (i in list) compose[list[i]] = 1
      for (i = 2; i <= workers; i++) compose[p "-worker-" i] = 1
      split(aux, list)
      for (i in list) standalone[p "-" list[i]] = 1
    }
    { split($2, labels, ":") }
    (labels[1] == p || (labels[1] == "" && $1 in compose) || $1 in standalone) && labels[2] != owner {
      print "Refusing to touch existing resource " $1; exit 1
    }' <<<"$listing" >&2
}

# The first argument selects the Compose files. The rest are the exact
# suffixes of resources created separately by this harness.
e2e_start_project() {
  # Only the names are needed before the run's own env file exists.
  local env_file="${root:?}/deploy/single-vm/.env.example"
  e2e_aux="${*:2}"
  e2e_claim "compose-$project" || return 1
  if ! e2e_names=$(e2e_label_overlay "${1:-base}") || ! e2e_check_project; then
    e2e_release
    return 1
  fi
  # Compose gives the shell environment priority over --env-file.
  export IGLOO_IMAGE="${E2E_IMAGE:-igloo-e2e:${e2e_owner:?}}"
  e2e_build_image=
}

e2e_init_env() {
  "$root/deploy/single-vm/init-env.sh" "$env_file" >/dev/null
  sed -i.bak -e "s|^IGLOO_IMAGE=.*|IGLOO_IMAGE=$IGLOO_IMAGE|" "$env_file"
}

e2e_up() {
  local build=--no-build existing
  if [[ -z "${E2E_IMAGE:-}" ]]; then
    existing=$(docker image ls -q "$IGLOO_IMAGE") || return 1
    [[ -z "$existing" ]] || { echo "Refusing to overwrite $IGLOO_IMAGE" >&2; return 1; }
    e2e_build_image=$IGLOO_IMAGE
    build=--build
  fi
  compose up -d "$build" --wait --wait-timeout 300 "$@" >/dev/null
}

e2e_down() {
  "$@" down -v --remove-orphans >/dev/null 2>&1 || true
  if [[ -n "$e2e_build_image" ]]; then
    docker image rm "$e2e_build_image" >/dev/null 2>&1 || true
  fi
}

e2e_compose_base() {
  : "${work:?}" "${root:?}" "${env_file:?}"
  local variant=$1
  shift
  local -a base=(docker compose -p "$project" --project-directory "$root/deploy/single-vm"
    --env-file "$env_file" -f "$root/deploy/single-vm/docker-compose.yml")
  case "$variant" in
    pools) base+=(-f "$root/deploy/single-vm/compute-pool.yml") ;;
    sso) base+=(-f "$work/sso.yml") ;;
  esac
  "${base[@]}" "$@"
}

# Label every component, including volumes created before an interrupted
# 'up'. The same inventory identifies unlabelled resources from older runs.
e2e_label_overlay() {
  local variant=$1 overlay="$work/$1-labels.yml" section names name resources=
  for section in services networks volumes; do
    names=$(e2e_compose_base "$variant" --profile '*' config "--$section") || return 1
    echo "$section:"
    for name in $names; do
      printf '  %s:\n    labels:\n      igloo.test: "%s"\n' "$name" "$e2e_owner"
      if [[ "$section" == services ]]; then
        resources+=" $project-$name-1"
      else
        resources+=" ${project}_$name"
      fi
    done
  done >"$overlay.tmp" || return 1
  mv "$overlay.tmp" "$overlay" || return 1
  printf '%s' "$resources"
}

e2e_compose() {
  local variant=$1 overlay="$work/$1-labels.yml"
  shift
  [[ -f "$overlay" ]] || e2e_label_overlay "$variant" >/dev/null || return 1
  e2e_compose_base "$variant" -f "$overlay" "$@"
}

e2e_ports() {
  # Port zero asks Docker to allocate the binding at container startup.
  export IGLOO_PORT="${E2E_SQL_PORT:-0}" IGLOO_HTTP_PORT="${E2E_HTTP_PORT:-0}"
  export IGLOO_CONSOLE_PORT="${E2E_CONSOLE_PORT:-0}" IGLOO_FLIGHT_PORT="${E2E_FLIGHT_PORT:-0}"
  export IGLOO_ICEBERG_PORT="${E2E_ICEBERG_PORT:-0}" IGLOO_SHARING_PORT="${E2E_SHARING_PORT:-0}"
}
