#!/usr/bin/env bash
# Prints which of CI's slow jobs a pull request needs, from the files it
# changes, one path a line on standard input. ci.yml's plan job runs it. A
# path that no rule names runs the Go tests and builds the image.
#
# The other jobs, about a minute each, run on every pull request. On main,
# before a release and by hand, everything runs.
set -euo pipefail

go=false e2e=false distributed=false helm=false race=false

while IFS= read -r file; do
  case $file in
    # The jobs themselves.
    .github/workflows/ci.yml | Makefile | scripts/ci-plan.sh)
      go=true e2e=true distributed=true helm=true race=true ;;

    # The single-machine stack, and the scripts that test it.
    deploy/single-vm/* | scripts/*) e2e=true distributed=true ;;
    deploy/helm/*) helm=true ;;
    internal/distributed/*) go=true distributed=true ;;

    # What neither Igloo's binary nor a Go test reads. Go tests do read
    # bench/queries, so bench/ is not here.
    deploy/* | docs/* | site/* | migrate/* | .github/*) ;;
    CHANGELOG.md | CONTRIBUTING.md | README.md | SECURITY.md | LICENSE) ;;

    *) go=true ;;
  esac
done

image=false
if [[ $go == true || $e2e == true || $distributed == true || $helm == true ]]; then
  image=true
fi

printf '%s\n' "go=$go" "image=$image" "e2e=$e2e" "distributed=$distributed" "helm=$helm" "race=$race"
