#!/usr/bin/env bash
# Renders the chart with compute pools and checks the objects it makes,
# and that it refuses pools that cannot work, and admin passwords Igloo
# would refuse, without printing them. Needs only helm; without it,
# run it through a container:
#
#   HELM="docker run --rm -v $PWD/deploy/helm:/w -w /w alpine/helm:4.3.0" deploy/helm/template-test.sh
set -euo pipefail

cd "$(dirname "$0")"
# HELM may be a command with arguments, so it is split into words.
# shellcheck disable=SC2206
helm=(${HELM:-helm})
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

failures=0
pass() { printf '  ok    %s\n' "$1"; }
fail() { printf '  FAIL  %s\n' "$1"; failures=$((failures + 1)); }

render() { "${helm[@]}" template igloo igloo "$@"; }

# doc KIND NAME prints the rendered object of that kind and name.
doc() {
  awk -v kind="kind: $1" -v name="  name: $2" '
    /^---/ { if (k && n) printf "%s", buf; buf = ""; k = 0; n = 0; next }
    { buf = buf $0 "\n" }
    $0 == kind { k = 1 }
    $0 == name { n = 1 }
    END { if (k && n) printf "%s", buf }' "$work/pools.yaml"
}

# env KIND NAME VAR prints the value of an environment variable.
env_of() { doc "$1" "$2" | grep -A1 -E "^ +- name: $3\$" | sed -n 's/^ *value: //p'; }

# check NAME WANT GOT
check() { if [ "$3" = "$2" ]; then pass "$1"; else fail "$1: got [$3], want [$2]"; fi; }

echo "compute pools"
render -f test-values/pools.yaml >"$work/pools.yaml"
check "a pool's Deployment knows its pool" '"acme"' "$(env_of Deployment igloo-pool-acme IGLOO_POOL)"
check "and its price" '"2.72"' "$(env_of Deployment igloo-pool-acme IGLOO_PRICE_PER_HOUR)"
check "a pool leaves maintenance to the default pool" '"false"' "$(env_of Deployment igloo-pool-acme IGLOO_MAINTENANCE)"
check "DuckDB's memory follows the pool's limit" '"48059MiB"' "$(env_of Deployment igloo-pool-acme IGLOO_DUCKDB_MEMORY_LIMIT)"
check "a pool adds its extraEnv to the release's" 'analytics|2h' \
  "$(env_of Deployment igloo-pool-acme IGLOO_CATALOG_SCHEMA)|$(env_of Deployment igloo-pool-acme IGLOO_STATEMENT_TIMEOUT)"
check "a pool that scales to zero leaves its replicas to its gateway" "" "$(doc Deployment igloo-pool-acme | grep -E '^  replicas:' || true)"
check "a pool's pods are its own" "app.kubernetes.io/component: pool-acme" \
  "$(doc Deployment igloo-pool-acme | sed -n '/^  selector:/,/^  template:/p' | grep -o 'app.kubernetes.io/component: .*')"
check "a pool's scheduling" "node-pool: igloo-large" "$(doc Deployment igloo-pool-acme | grep -o 'node-pool: .*')"
check "another pool's replicas" "  replicas: 2" "$(doc Deployment igloo-pool-reporting | grep -E '^  replicas:')"
check "a pool without a price takes the release's" '"0.68"' "$(env_of Deployment igloo-pool-reporting IGLOO_PRICE_PER_HOUR)"
check "the release's own Deployment is the default pool" "|\"true\"" \
  "$(env_of Deployment igloo IGLOO_POOL)|$(env_of Deployment igloo IGLOO_MAINTENANCE)"
check "a pool's gateway scales the pool's Deployment" '"igloo-pool-acme"|"igloo-pool-acme-server:5432"' \
  "$(env_of Deployment igloo-pool-acme-gateway IGLOO_GATEWAY_K8S_DEPLOYMENT)|$(env_of Deployment igloo-pool-acme-gateway IGLOO_GATEWAY_BACKEND)"
# The names the gateway may scale, whether the list is written inline or one per line.
check "and only it, and its workers" '"igloo-pool-acme" "igloo-pool-acme-workers"' \
  "$(doc Role igloo-pool-acme-gateway | sed -n '/resourceNames:/,/verbs:/p' | grep -v 'verbs:' | grep -o '"[^"]*"' | tr '\n' ' ' | sed 's/ $//')"
check "a pool's Service leads to its gateway" "app.kubernetes.io/component: pool-acme-gateway" \
  "$(doc Service igloo-pool-acme | sed -n '/^  selector:/,/^  ports:/p' | grep -o 'app.kubernetes.io/component: .*')"
check "a pool's Service has its own type" "  type: LoadBalancer" "$(doc Service igloo-pool-reporting | grep -E '^  type:')"
check "the catalog accepts every pool's pods" "server pool-acme pool-reporting" \
  "$(doc NetworkPolicy igloo-catalog | grep -o 'component: .*' | sed 's/component: //' | grep -v catalog | tr '\n' ' ' | sed 's/ $//')"
check "a pool's SQL port accepts only its gateway" "pool-acme-gateway" \
  "$(doc NetworkPolicy igloo-pool-acme | sed -n '/from:/,$p' | grep -o 'component: .*' | head -1 | sed 's/component: //')"
check "pools share the release's Secret" "1" "$(grep -c '^kind: Secret' "$work/pools.yaml")"

echo "without pools"
render --set postgresql.enabled=true --set objectStorage.enabled=true >"$work/plain.yaml"
if grep -q 'pool-' "$work/plain.yaml"; then fail "no pool objects without pools"; else pass "no pool objects without pools"; fi

echo "pools that cannot work"
bundled=(--set postgresql.enabled=true --set objectStorage.enabled=true)
for invalid in "pools[0].name=default" "pools[0].name=Acme" "pools[0].name=a,pools[1].name=a" \
  "pools[0].name=a,pools[0].replicaCount=0,pools[0].scaleToZero.enabled=true" "pools[0].name=a,pools[0].colour=blue"; do
  if out=$(render "${bundled[@]}" --set "$invalid" 2>&1); then
    fail "refuses $invalid"
  elif grep -qi 'pool' <<<"$out"; then
    pass "refuses $invalid"
  else
    fail "refuses $invalid with a message about pools: $out"
  fi
done

for suffix in workers worker workers-large worker-large gateway metrics headless server gateway-metrics workers-metrics; do
  if out=$(render "${bundled[@]}" --set "pools[0].name=a,pools[0].scaleToZero.enabled=true,pools[0].workers.large.enabled=true,pools[1].name=a-$suffix" 2>&1) ||
     ! grep -q 'duplicate name' <<<"$out"; then
    fail "pool a-$suffix must not collide with pool a"
  else
    pass "rejects pool a-$suffix"
  fi
done
# A 63-character fullname ending in the pool suffix truncates back to itself.
long="$(printf '%056d' 0)-pool-a"
if render "${bundled[@]}" --set "fullnameOverride=$long,pools[0].name=a" >"$work/long" 2>&1 ||
   ! grep -q 'duplicate name' "$work/long"; then
  fail "truncated pool name collides with release"
else
  pass "rejects truncated pool name collision"
fi

# The pool suffix truncates the trailing "-pool" from the release name.
for shared in catalog postgresql object-storage; do
  long="$(printf '%*s' "$((57 - ${#shared}))" '' | tr ' ' a)-pool"
  if out=$(render "${bundled[@]}" --set "fullnameOverride=$long,pools[0].name=$shared" 2>&1) ||
     ! grep -Fq "duplicate name \"$long-$shared\"" <<<"$out"; then
    fail "pool must not reuse the shared $shared name"
  else
    pass "rejects a pool that collides with $shared"
  fi
done

for account in igloo igloo-catalog igloo-gateway; do
  if out=$(render "${bundled[@]}" --set scaleToZero.enabled=true \
      --set "workers.serviceAccount.create=true,workers.serviceAccount.name=$account" 2>&1) ||
     ! grep -Fq "conflicting pool ServiceAccount \"$account\"" <<<"$out"; then
    fail "worker account must not reuse $account without pools"
  else
    pass "reserves $account without pools"
  fi
done

accounts=(--set 'pools[0].name=bi,pools[1].name=etl')
for i in 0 1; do
  accounts+=(--set "pools[$i].workers.serviceAccount.create=true,pools[$i].workers.serviceAccount.name=bi-files")
done
render "${bundled[@]}" "${accounts[@]}" >"$work/accounts"
check "one shared worker account" 1 "$(grep -c '^  name: bi-files$' "$work/accounts")"
check "both pool workers use it" 2 "$(grep -c 'serviceAccountName: bi-files$' "$work/accounts")"
if render "${bundled[@]}" "${accounts[@]}" --set 'pools[0].workers.serviceAccount.annotations.role=other' >"$work/conflict" 2>&1 ||
   ! grep -q 'conflicting pool ServiceAccount' "$work/conflict"; then
  fail "conflicting worker account annotations"
else
  pass "rejects conflicting worker account annotations"
fi

# Exercise the flags users copy from the release notes, against the local chart.
snippet=$(sed -n 's/^ *helm install igloo .* --version [^ ]* //p' ../../.github/workflows/release.yml)
read -ra flags <<<"$snippet"
render "${flags[@]}" >"$work/release"
check "release notes enable PostgreSQL and storage" 2 "$(grep -E '^  name: igloo-(postgresql|object-storage)$' "$work/release" | sort -u | grep -c .)"

echo "exchanges between workers"
# docf FILE KIND NAME prints the rendered object of that kind and name in FILE.
docf() {
  awk -v kind="kind: $2" -v name="  name: $3" '
    /^---/ { if (k && n) printf "%s", buf; buf = ""; k = 0; n = 0; next }
    { buf = buf $0 "\n" }
    $0 == kind { k = 1 }
    $0 == name { n = 1 }
    END { if (k && n) printf "%s", buf }' "$1"
}
# admitted FILE prints the components the workers' NetworkPolicy admits to their task port.
admitted() {
  docf "$1" NetworkPolicy igloo-workers | sed -n '/ingress:/,/port: http/p' | grep -o 'component: .*' | sed 's/component: //' |
    tr '\n' ' ' | sed 's/ $//'
}
render "${bundled[@]}" --set workers.enabled=true --set workers.exchanges=object >"$work/object.yaml"
render "${bundled[@]}" --set workers.enabled=true --set workers.exchanges=local >"$work/local.yaml"
render "${bundled[@]}" >"$work/auto.yaml"
render "${bundled[@]}" --set workers.duckdb.spillVolume.medium=Memory >"$work/memory.yaml"
exchanges_env() { docf "$1" Deployment igloo | grep -A1 -E '^ +- name: IGLOO_EXCHANGES$' | sed -n 's/^ *value: //p'; }
check "exchanges on workers' disks where they have room, by default" '"auto"' "$(exchanges_env "$work/auto.yaml")"
check "through object storage on a volume in memory" '"object"' "$(exchanges_env "$work/memory.yaml")"
check "workers.exchanges object sets IGLOO_EXCHANGES" '"object"' "$(exchanges_env "$work/object.yaml")"
check "workers take tasks from igloo pods only" "server" "$(admitted "$work/object.yaml")"
writes_env() { docf "$1" Deployment igloo | grep -A1 -E '^ +- name: IGLOO_WORKER_WRITES$' | sed -n 's/^ *value: //p'; }
sa_of() { docf "$1" Deployment igloo-workers | sed -n 's/^ *serviceAccountName: //p'; }
check "workers with the igloo pods' identity write no table's files" '"off"|igloo' "$(writes_env "$work/object.yaml")|$(sa_of "$work/object.yaml")"
s3=(--set postgresql.enabled=true --set objectStorage.enabled=false --set storage.warehouseLocation=s3://b/warehouse --set catalog.systemCredentials=aws --set workers.enabled=true)
render "${s3[@]}" --set workers.serviceAccount.create=true \
  --set 'workers.serviceAccount.annotations.eks\.amazonaws\.com/role-arn=arn:aws:iam::123456789012:role/w' >"$work/own-sa.yaml"
check "workers with an identity of their own write them" '"on"|igloo-worker' "$(writes_env "$work/own-sa.yaml")|$(sa_of "$work/own-sa.yaml")"
check "their service account carries its annotations" 'eks.amazonaws.com/role-arn: arn:aws:iam::123456789012:role/w' \
  "$(docf "$work/own-sa.yaml" ServiceAccount igloo-worker | grep -o 'eks.amazonaws.com/role-arn: .*')"
# writes_of VALUES... prints what the chart turns worker writes to with them.
writes_of() { render "$@" >"$work/writes-of.yaml"; writes_env "$work/writes-of.yaml"; }
check "not with the bundled store's keys, whatever their account" '"off"' \
  "$(writes_of "${bundled[@]}" --set workers.enabled=true --set workers.serviceAccount.create=true)"
check "not with the igloo pods' Secret, whatever their account" '"off"' \
  "$(writes_of "${s3[@]}" --set storage.s3.existingSecret=igloo-s3 --set workers.serviceAccount.create=true)"
check "not with the same Secret named again" '"off"' \
  "$(writes_of "${s3[@]}" --set storage.s3.existingSecret=igloo-s3 --set workers.storage.s3.existingSecret=igloo-s3 --set workers.serviceAccount.create=true)"
check "not with the igloo pods' account by name" '"off"' \
  "$(writes_of "${s3[@]}" --set workers.serviceAccount.name=igloo)"
check "not with keys of their own on an account with the igloo pods' cloud identity" '"off"' \
  "$(writes_of "${s3[@]}" --set workers.storage.s3.existingSecret=workers-s3 --set 'serviceAccount.annotations.eks\.amazonaws\.com/role-arn=arn:aws:iam::123456789012:role/i')"
check "with a Secret of their own and an account of their own" '"on"' \
  "$(writes_of "${s3[@]}" --set storage.s3.existingSecret=igloo-s3 --set workers.storage.s3.existingSecret=workers-s3 --set workers.serviceAccount.create=true)"
check "with a Secret of their own on an account with no cloud identity" '"on"' \
  "$(writes_of "${s3[@]}" --set storage.s3.existingSecret=igloo-s3 --set workers.storage.s3.existingSecret=workers-s3)"
render "${bundled[@]}" --set workers.enabled=true --set workers.writes=true >"$work/writes-on.yaml"
check "workers.writes true turns them on" '"on"' "$(writes_env "$work/writes-on.yaml")"
render "${bundled[@]}" --set workers.enabled=true --set workers.serviceAccount.create=true --set workers.writes=false >"$work/writes-off.yaml"
check "workers.writes false turns them off" '"off"' "$(writes_env "$work/writes-off.yaml")"
check "workers.exchanges local sets IGLOO_EXCHANGES" '"local"' \
  "$(docf "$work/local.yaml" Deployment igloo | grep -A1 -E '^ +- name: IGLOO_EXCHANGES$' | sed -n 's/^ *value: //p')"
check "and lets workers reach each other's task port" "server worker" "$(admitted "$work/local.yaml")"
check "as by default" "server worker" "$(admitted "$work/auto.yaml")"
spill_env() { docf "$1" Deployment igloo-workers | grep -A1 -E "^ +- name: $2\$" | sed -n 's/^ *value: //p'; }
check "workers spill to 90% of their volume" '"92160MiB"|' \
  "$(spill_env "$work/object.yaml" IGLOO_DUCKDB_MAX_TEMP_SIZE)|$(spill_env "$work/object.yaml" IGLOO_EXCHANGE_MAX_SIZE)"
check "with local exchanges, 60% spill and 30% exchanges" '"61440MiB"|"30720MiB"' \
  "$(spill_env "$work/local.yaml" IGLOO_DUCKDB_MAX_TEMP_SIZE)|$(spill_env "$work/local.yaml" IGLOO_EXCHANGE_MAX_SIZE)"
check "as by default" '"61440MiB"|"30720MiB"' \
  "$(spill_env "$work/auto.yaml" IGLOO_DUCKDB_MAX_TEMP_SIZE)|$(spill_env "$work/auto.yaml" IGLOO_EXCHANGE_MAX_SIZE)"
if render "${bundled[@]}" --set workers.enabled=true --set workers.exchanges=nvme >/dev/null 2>&1; then
  fail "refuses workers.exchanges=nvme"
else
  pass "refuses workers.exchanges=nvme"
fi

echo "the large worker"
render -f test-values/large-worker.yaml >"$work/large.yaml"
envf() { docf "$1" "$2" "$3" | grep -A1 -E "^ +- name: $4\$" | sed -n 's/^ *value: //p'; }
lw() { envf "$work/large.yaml" Deployment igloo "$1"; }
check "igloo pods find the large worker" '"igloo-workers-large:7433"|kubernetes|"igloo-workers-large"' \
  "$(lw IGLOO_LARGE_WORKER)|$(lw IGLOO_LARGE_WORKER_COMPUTE)|$(lw IGLOO_LARGE_WORKER_K8S_DEPLOYMENT)"
check "and know its size and price" '"60"|"336418MiB"|"4.35"' \
  "$(lw IGLOO_LARGE_WORKER_CORES)|$(lw IGLOO_LARGE_WORKER_MEMORY)|$(lw IGLOO_LARGE_WORKER_PRICE_PER_HOUR)"
check "and the workers' price" '"0.31"' "$(lw IGLOO_WORKER_PRICE_PER_HOUR)"
check "and the machines, for list prices" '"m7gd.4xlarge"|"true"|"us-east-2"|"r7gd.16xlarge"|' \
  "$(lw IGLOO_WORKER_INSTANCE_TYPE)|$(lw IGLOO_WORKER_SPOT)|$(lw IGLOO_CLOUD_REGION)|$(lw IGLOO_LARGE_WORKER_INSTANCE_TYPE)|$(lw IGLOO_LARGE_WORKER_SPOT)"
check "a pool on demand says so" '' "$(envf "$work/large.yaml" Deployment igloo-pool-reporting IGLOO_WORKER_SPOT)"
check "its DuckDB limit is the one igloo pods estimate with" "$(lw IGLOO_LARGE_WORKER_MEMORY)" \
  "$(envf "$work/large.yaml" Deployment igloo-workers-large IGLOO_DUCKDB_MEMORY_LIMIT)"
check "it starts with no pods and runs igloo worker" '  replicas: 0|args: ["worker"]' \
  "$(docf "$work/large.yaml" Deployment igloo-workers-large | grep -E '^  replicas:')|$(docf "$work/large.yaml" Deployment igloo-workers-large | grep -o 'args: .*')"
check "with the workers' secret" "$(docf "$work/large.yaml" Deployment igloo-workers | grep -A3 'name: IGLOO_WORKER_SECRET' | tr -d ' \n')" \
  "$(docf "$work/large.yaml" Deployment igloo-workers-large | grep -A3 'name: IGLOO_WORKER_SECRET' | tr -d ' \n')"
check "its own resources, volumes and scheduling" 'cpu: "60"|sizeLimit: 2000Gi|sizeLimit: 800Gi|igloo.dev/node: large-worker|key: igloo.dev/large-worker' \
  "$(docf "$work/large.yaml" Deployment igloo-workers-large | grep -o 'cpu: .*')|$(docf "$work/large.yaml" Deployment igloo-workers-large | grep -o 'sizeLimit: [0-9]*Gi' | tr '\n' '|')$(docf "$work/large.yaml" Deployment igloo-workers-large | grep -o 'igloo.dev/node: .*')|$(docf "$work/large.yaml" Deployment igloo-workers-large | grep -o 'key: igloo.dev/.*')"
check "the workers keep theirs" 'igloo.dev/node: workers' "$(docf "$work/large.yaml" Deployment igloo-workers | grep -o 'igloo.dev/node: .*')"
check "a headless Service of its own" "  clusterIP: None|app.kubernetes.io/component: worker-large" \
  "$(docf "$work/large.yaml" Service igloo-workers-large | grep -E '^  clusterIP:')|$(docf "$work/large.yaml" Service igloo-workers-large | sed -n '/^  selector:/,/^  ports:/p' | grep -o 'app.kubernetes.io/component: .*')"
check "igloo pods may scale it, and only it" 'resourceNames: ["igloo-workers-large"]' \
  "$(docf "$work/large.yaml" Role igloo-workers-large | grep -o 'resourceNames: .*')"
check "it takes tasks from igloo pods and exchanges with the workers" "server worker worker-large" \
  "$(docf "$work/large.yaml" NetworkPolicy igloo-workers-large | sed -n '/ingress:/,/port: http/p' | grep -o 'component: .*' | sed 's/component: //' | tr '\n' ' ' | sed 's/ $//')"
check "and the workers exchange with it" "server worker worker-large" \
  "$(docf "$work/large.yaml" NetworkPolicy igloo-workers | sed -n '/ingress:/,/port: http/p' | grep -o 'component: .*' | sed 's/component: //' | tr '\n' ' ' | sed 's/ $//')"
pl() { envf "$work/large.yaml" Deployment igloo-pool-acme "$1"; }
check "a pool has a large worker of its own" '"igloo-pool-acme-workers-large:7433"|"31"|"300GiB"|"3.1"' \
  "$(pl IGLOO_LARGE_WORKER)|$(pl IGLOO_LARGE_WORKER_CORES)|$(pl IGLOO_LARGE_WORKER_MEMORY)|$(pl IGLOO_LARGE_WORKER_PRICE_PER_HOUR)"
check "which the pool's gateway stops with the pool" '"igloo-pool-acme-workers-large"' \
  "$(envf "$work/large.yaml" Deployment igloo-pool-acme-gateway IGLOO_GATEWAY_K8S_LARGE_WORKER_DEPLOYMENT)"
check "and may scale" '"igloo-pool-acme" "igloo-pool-acme-workers" "igloo-pool-acme-workers-large"' \
  "$(docf "$work/large.yaml" Role igloo-pool-acme-gateway | sed -n '/resourceNames:/,/verbs:/p' | grep -v 'verbs:' | grep -o '"[^"]*"' | tr '\n' ' ' | sed 's/ $//')"
check "a pool can turn it off" "0|" \
  "$(grep -c 'name: igloo-pool-reporting-workers-large' "$work/large.yaml")|$(envf "$work/large.yaml" Deployment igloo-pool-reporting IGLOO_LARGE_WORKER)"
check "bundled object storage NetworkPolicy admits servers, workers and large workers" \
  "server pool-acme pool-reporting worker worker-large pool-acme-worker pool-acme-worker-large pool-reporting-worker catalog" \
  "$(docf "$work/large.yaml" NetworkPolicy igloo-object-storage | sed -n '/ingress:/,$p' | grep -o 'component: .*' | sed 's/component: //' | tr '\n' ' ' | sed 's/ $//')"
render "${bundled[@]}" --set workers.enabled=false >"$work/no-workers.yaml"
check "bundled object storage NetworkPolicy omits workers when workers.enabled=false" \
  "server catalog" \
  "$(docf "$work/no-workers.yaml" NetworkPolicy igloo-object-storage | sed -n '/ingress:/,$p' | grep -o 'component: .*' | sed 's/component: //' | tr '\n' ' ' | sed 's/ $//')"
render "${bundled[@]}" --set workers.enabled=true --set workers.large.enabled=true \
  --set-string 'workers.podLabels.azure\.workload\.identity/use=true' \
  --set-string 'workers.podAnnotations.example\.com/base=keep' \
  --set-string 'workers.large.podAnnotations.example\.com/extra=yes' >"$work/large-labels.yaml"
check "large worker inherits workers.podLabels when workers.large.podLabels is empty" \
  'azure.workload.identity/use: "true"' \
  "$(docf "$work/large-labels.yaml" Deployment igloo-workers-large | grep -o 'azure.workload.identity/use: .*')"
check "large worker merges podAnnotations over workers.podAnnotations" \
  'example.com/base: keep|example.com/extra: "yes"' \
  "$(docf "$work/large-labels.yaml" Deployment igloo-workers-large | grep -o 'example.com/base: .*')|$(docf "$work/large-labels.yaml" Deployment igloo-workers-large | grep -o 'example.com/extra: .*')"
if grep -q 'workers-large\|IGLOO_LARGE_WORKER\|IGLOO_WORKER_PRICE' "$work/object.yaml"; then
  fail "no large worker or worker price by default"
else
  pass "no large worker or worker price by default"
fi
if out=$(render "${bundled[@]}" --set workers.enabled=false --set workers.large.enabled=true 2>&1); then
  fail "refuses workers.large without workers"
elif grep -q 'workers.large.enabled needs workers.enabled' <<<"$out"; then
  pass "refuses workers.large without workers"
else
  fail "refuses workers.large without workers with a message about it: $out"
fi

echo "the read cache"
cv() { envf "$1" Deployment igloo "$2"; }
volume() { docf "$1" Deployment igloo | sed -n '/^      volumes:/,$p' | sed -n "/- name: $2\$/,/- name: /p"; }
check "igloo pods cache on a 50Gi emptyDir, 90% of it for the cache, which shares the disk" 'sizeLimit: 50Gi|"true"|"46080MiB"|"false"' \
  "$(volume "$work/plain.yaml" cache | grep -o 'sizeLimit: .*')|$(cv "$work/plain.yaml" IGLOO_CACHE_EPHEMERAL)|$(cv "$work/plain.yaml" IGLOO_CACHE_SIZE)|$(cv "$work/plain.yaml" IGLOO_CACHE_DEDICATED)"
check "mounted at the image's cache directory, with a writable /tmp" "mountPath: /var/lib/igloo/cache|mountPath: /tmp" \
  "$(docf "$work/plain.yaml" Deployment igloo | grep -o 'mountPath: /var/lib/igloo/cache')|$(docf "$work/plain.yaml" Deployment igloo | grep -o 'mountPath: /tmp$')"
render "${bundled[@]}" --set cacheVolume.sizeLimit=20Gi >"$work/cache-sized.yaml"
check "a smaller emptyDir" 'sizeLimit: 20Gi|"18432MiB"' \
  "$(volume "$work/cache-sized.yaml" cache | grep -o 'sizeLimit: .*')|$(cv "$work/cache-sized.yaml" IGLOO_CACHE_SIZE)"
render "${bundled[@]}" --set cacheVolume.sizeLimit= >"$work/cache-unsized.yaml"
check "an emptyDir without a limit, the cache sized from its disk" 'emptyDir:|' \
  "$(volume "$work/cache-unsized.yaml" cache | grep -o 'emptyDir:.*')|$(cv "$work/cache-unsized.yaml" IGLOO_CACHE_SIZE)"
render "${bundled[@]}" --set cacheVolume.type=ephemeral --set cacheVolume.sizeLimit=100Gi --set cacheVolume.storageClass=gp3 >"$work/cache-ephemeral.yaml"
check "an ephemeral volume of the pod's own, which the cache has to itself" 'storageClassName: gp3|storage: 100Gi|"92160MiB"|"true"|"true"' \
  "$(volume "$work/cache-ephemeral.yaml" cache | grep -o 'storageClassName: .*')|$(volume "$work/cache-ephemeral.yaml" cache | grep -o 'storage: .*')|$(cv "$work/cache-ephemeral.yaml" IGLOO_CACHE_SIZE)|$(cv "$work/cache-ephemeral.yaml" IGLOO_CACHE_EPHEMERAL)|$(cv "$work/cache-ephemeral.yaml" IGLOO_CACHE_DEDICATED)"
claim=(--set cacheVolume.type=persistentVolumeClaim --set cacheVolume.existingClaim=igloo-cache --set replicaCount=1 --set strategy.type=Recreate)
render "${bundled[@]}" "${claim[@]}" >"$work/cache-claim.yaml"
check "a claim, which outlives the pod, for one pod at a time" 'claimName: igloo-cache|"false"|"true"|type: Recreate|' \
  "$(volume "$work/cache-claim.yaml" cache | grep -o 'claimName: .*')|$(cv "$work/cache-claim.yaml" IGLOO_CACHE_EPHEMERAL)|$(cv "$work/cache-claim.yaml" IGLOO_CACHE_DEDICATED)|$(docf "$work/cache-claim.yaml" Deployment igloo | sed -n '/^  strategy:/,/^  selector:/p' | grep -o 'type: .*')|$(docf "$work/cache-claim.yaml" Deployment igloo | grep -o 'rollingUpdate' || true)"
if render "${bundled[@]}" "${claim[@]}" --set 'pools[0].name=a' --set 'pools[0].replicaCount=1' --set 'pools[0].cacheVolume.existingClaim=a-cache' >/dev/null 2>&1; then
  pass "a pool with a claim of its own"
else
  fail "a pool with a claim of its own"
fi
for invalid in "cacheVolume.type=ephemeral,cacheVolume.sizeLimit=" "cacheVolume.type=persistentVolumeClaim,replicaCount=1,strategy.type=Recreate" \
  "cacheVolume.type=persistentVolumeClaim,cacheVolume.existingClaim=c,strategy.type=Recreate" \
  "cacheVolume.type=persistentVolumeClaim,cacheVolume.existingClaim=c,replicaCount=1" \
  "cacheVolume.type=persistentVolumeClaim,cacheVolume.existingClaim=c,replicaCount=1,strategy.type=Recreate,autoscaling.enabled=true" \
  "cacheVolume.type=persistentVolumeClaim,cacheVolume.existingClaim=c,replicaCount=1,strategy.type=Recreate,pools[0].name=a,pools[0].replicaCount=1" \
  "cacheVolume.type=nfs"; do
  if out=$(render "${bundled[@]}" --set "$invalid" 2>&1); then
    fail "refuses $invalid"
  elif grep -q 'cacheVolume' <<<"$out"; then
    pass "refuses $invalid"
  else
    fail "refuses $invalid with a message about the cache volume: $out"
  fi
done

echo "the admin password"
# A generated password is long enough for Igloo to create the account with.
generated=$(render "${bundled[@]}" | sed -n 's/^  admin-password: //p' | base64 -d | wc -c | tr -d ' ')
check "the chart generates 32 characters" "32" "$generated"
if render "${bundled[@]}" --set admin.password=Kq7vT2mXz9LpR4wN >/dev/null 2>&1; then
  pass "accepts 16 characters"
else
  fail "accepts 16 characters"
fi
# 15 characters fail the schema, the rest the chart's own check; neither
# error may print the password.
for invalid in Kq7vT2mXz9LpR4w change-me please-change-me-0123456789 Change_Me_Now_0123456789 \
  qqqqqqqqqqqqqqqqqqqq "admin.user=warehouse_administrator,admin.password=warehouse_administrator"; do
  case "$invalid" in
    *=*) set_args=(--set "$invalid") password=${invalid##*=} ;;
    *) set_args=(--set "admin.password=$invalid") password=$invalid ;;
  esac
  if out=$(render "${bundled[@]}" "${set_args[@]}" 2>&1); then
    fail "refuses admin password $invalid"
  elif grep -qF -- "$password" <<<"$out"; then
    fail "refuses admin password $invalid without printing it: $out"
  elif grep -q 'admin' <<<"$out"; then
    pass "refuses admin password $invalid"
  else
    fail "refuses admin password $invalid with a message about it: $out"
  fi
done

echo "pod disruption budget and bundled object storage init"
check "PDB is created for replicaCount=2" "1" "$(grep -c '^kind: PodDisruptionBudget' "$work/plain.yaml")"
render "${bundled[@]}" --set replicaCount=1 >"$work/one-replica.yaml"
check "PDB is omitted for replicaCount=1" "0" "$(grep -c '^kind: PodDisruptionBudget' "$work/one-replica.yaml")"
render "${bundled[@]}" --set replicaCount=2 --set autoscaling.enabled=true --set autoscaling.minReplicas=1 >"$work/hpa-one.yaml"
check "PDB is omitted when autoscaling.minReplicas=1" "0" "$(grep -c '^kind: PodDisruptionBudget' "$work/hpa-one.yaml")"
render "${bundled[@]}" --set replicaCount=2 --set scaleToZero.enabled=true --set scaleToZero.replicas=1 >"$work/s2z-one.yaml"
check "PDB is omitted when scaleToZero.replicas=1" "0" "$(grep -c '^kind: PodDisruptionBudget' "$work/s2z-one.yaml")"
plain_deploy="$(docf "$work/plain.yaml" Deployment igloo)"
if grep -q -- '--user ' <<<"$plain_deploy"; then
  fail "create-bucket does not pass RustFS keys in curl argv"
else
  pass "create-bucket does not pass RustFS keys in curl argv"
fi
if grep -q 'AbortIncompleteMultipartUpload' <<<"$plain_deploy" &&
   grep -q 'warehouse/_igloo_shuffle/' <<<"$plain_deploy"; then
  pass "create-bucket configures multipart abort and shuffle expiration lifecycle rules"
else
  fail "create-bucket configures multipart abort and shuffle expiration lifecycle rules"
fi

# Dependabot moves only the Compose file's images. Every other place that
# names one of them, in the chart and the end-to-end tests, must follow.
echo "image versions"
while IFS= read -r image; do
  name="${image%:*}" tag="${image##*:}"
  others="$(grep -rnoE "(^|[^[:alnum:]_./-])$name:v?[0-9][[:alnum:]._-]*" igloo e2e.sh ../../scripts |
    grep -vE ":(${tag//./\\.}|5432)\$" || true)"
  # The chart keeps the catalog's repository and tag apart.
  split="$(grep -A1 "repository: $name\$" igloo/values.yaml | sed -n 's/^ *tag: //p' || true)"
  if [ -n "$split" ] && [ "$split" != "$tag" ]; then others="$others igloo/values.yaml: $name $split"; fi
  if row="$(grep -F "\`$name\` / " igloo/README.md)" && ! grep -qF "\`$tag\`" <<<"$row"; then
    others="$others igloo/README.md: $row"
  fi
  if [ -z "$others" ]; then
    pass "$image is the version everywhere"
  else
    fail "Compose runs $image; change these to match: $others"
  fi
done < <(sed -nE 's/^ +image: ([^ $]+:[^ ]+)$/\1/p' ../single-vm/docker-compose.yml | sort -u)

if [ "$failures" -ne 0 ]; then
  echo "$failures check(s) failed"
  exit 1
fi
echo "all checks passed"
