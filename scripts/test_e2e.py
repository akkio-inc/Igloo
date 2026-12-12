"""Local regression checks for the stack harness. Needs Docker, no image pulls."""
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class E2E(unittest.TestCase):
    def shell(self, script):
        with tempfile.TemporaryDirectory() as work:
            return subprocess.check_output(["bash", "-euo", "pipefail", "-c", """
                root=$PWD
                env_file=deploy/single-vm/.env.example
                source scripts/e2e-common.sh
                project=igloo-guard-test-$(e2e_id)
                """ + script], cwd=ROOT, env=dict(os.environ, work=work), text=True)

    def test_existing_stack_and_concurrent_claim(self):
        self.shell("""
            volume="${project}_catalog-db"
            docker volume create "$volume" >/dev/null
            trap 'docker volume rm "$volume" >/dev/null' EXIT
            if e2e_start_project; then exit 1; fi
            docker volume inspect "$volume" >/dev/null
            docker volume rm "$volume" >/dev/null
            trap - EXIT
            e2e_start_project
            trap e2e_release EXIT
            if (e2e_start_project); then exit 1; fi
            e2e_owns_claim
            # Simulate interruption after creating only the first volume.
            docker volume create --label "igloo.test=$e2e_owner" "$volume" >/dev/null
            trap 'docker volume rm "$volume" >/dev/null; e2e_release' EXIT
            e2e_check_project
            docker volume rm "$volume" >/dev/null
            docker volume create --label igloo.test=other "$volume" >/dev/null
            if e2e_check_project; then exit 1; fi
        """)

    def test_overlapping_projects_and_exact_auxiliary_names(self):
        self.shell("""
            e2e_start_project base crm jars
            sibling="$project-b-igloo-1"
            other="${project}_extra"
            trap 'docker volume rm "$sibling" "$other" >/dev/null 2>&1 || true; e2e_release' EXIT
            docker volume create --label "com.docker.compose.project=$project-b" \
                --label igloo.test=other "$sibling" >/dev/null
            docker volume create "$other" >/dev/null
            e2e_check_project
            for name in "$project-crm" "$project-jars" "$project-igloo-1"; do
              docker volume create "$name" >/dev/null
              if e2e_check_project; then docker volume rm "$name"; exit 1; fi
              docker volume rm "$name" >/dev/null
            done
            docker volume rm "$other" >/dev/null
            docker volume create --label "com.docker.compose.project=$project" "$other" >/dev/null
            if e2e_check_project; then exit 1; fi
        """)

    def test_private_image_removed_without_deleting_project_image(self):
        self.shell("""
            unset E2E_IMAGE
            export IGLOO_IMAGE="$project:dev"
            tar -cf - -T /dev/null | docker image import - "$project:dev" >/dev/null
            trap 'docker image rm "$project:dev" >/dev/null' EXIT
            e2e_start_project
            trap 'docker image rm "$project:dev" >/dev/null; e2e_release' EXIT
            [[ "$IGLOO_IMAGE" == *"$e2e_owner"* && "$IGLOO_IMAGE" != "$project:dev" ]]
            env_file="$work/test.env"
            e2e_init_env
            grep -Fxq "IGLOO_IMAGE=$IGLOO_IMAGE" "$env_file"
            e2e_compose base --profile '*' config --images | grep -Fx "$IGLOO_IMAGE"
            compose() {
              if [[ "$1" == up ]]; then
                docker image tag "$project:dev" "$IGLOO_IMAGE"
              else
                docker image inspect "$IGLOO_IMAGE" >/dev/null && touch "$work/down"
              fi
            }
            e2e_up
            e2e_down compose
            test -f "$work/down"
            docker image inspect "$project:dev" >/dev/null
            test -z "$(docker image ls -q "$IGLOO_IMAGE")"
        """)

    def stack_events(self, script, *, image="", keep=0, fail_cert=0):
        # Exercise each script's EXIT trap without building or pulling.
        return self.shell(f"""
            export E2E_PROJECT="$project" BI_E2E_PROJECT="$project" TMPDIR="$work" trace="$work/events"
            export E2E_IMAGE="{image}" KEEP_E2E={keep} KEEP_BI_E2E={keep} FAIL_CERT={fail_cert}
            docker() {{
              case "$*" in
                "volume inspect "*) echo "$e2e_owner" ;;
                "volume rm igloo-test-lock-compose-$project") echo release >>"$trace" ;;
                "run "*) if [[ "$FAIL_CERT" == 1 ]]; then return 1; fi ;;
                "compose "*" up "*)
                  echo "up $IGLOO_IMAGE $e2e_owner $*" >>"$trace"
                  return 1 ;;
                "compose "*" down "*) echo down >>"$trace" ;;
                "image rm "*|"rmi "*) echo "$*" >>"$trace" ;;
              esac
            }}
            export -f docker
            if bash scripts/{script}.sh >"$work/log" 2>&1; then exit 1; fi
            cat "$trace" || {{ cat "$work/log" >&2; exit 1; }}
        """).splitlines()

    def test_all_stacks_remove_only_private_tags_after_teardown(self):
        for script in ("e2e", "e2e-distributed", "e2e-sso", "sharing-e2e", "bi-e2e", "engines-e2e"):
            with self.subTest(script=script):
                up, *events = self.stack_events(script)
                _, image, owner, command = up.split(maxsplit=3)
                self.assertIn(owner, image)
                self.assertIn("--build", command)
                self.assertEqual(events, ["down", f"image rm {image}", "release"])

    def test_caller_image_retained_stack_and_failure_before_build(self):
        up, *events = self.stack_events("sharing-e2e", image="registry.example/igloo:dev")
        self.assertIn("registry.example/igloo:dev", up)
        self.assertIn("--no-build", up)
        self.assertEqual(events, ["down", "release"])
        for script in ("engines-e2e", "bi-e2e"):
            up, *events = self.stack_events(script, keep=1)
            self.assertIn("--build", up)
            self.assertEqual(events, ["release"])
        self.assertEqual(self.stack_events("e2e-sso", fail_cert=1), ["down", "release"])

    def test_existing_kind_cluster(self):
        self.shell("""
            docker() {
              if [[ "$1" == ps ]]; then echo existing-node; else command docker "$@"; fi
            }
            kind() { echo "$*" >>"$work/kind"; }
            export -f docker kind
            if CLUSTER="$project" IGLOO_E2E_IN_TOOLBOX=1 bash deploy/helm/e2e.sh >"$work/log" 2>&1; then exit 1; fi
            grep 'refusing to reuse existing cluster' "$work/log"
            test ! -e "$work/kind"
        """)

    def test_kind_cleanup_rejects_replacement_nodes(self):
        self.shell("""
            docker() {
              case "$1" in
                ps) if [[ -f "$work/node" ]]; then cat "$work/node"; fi ;;
                network) return 0 ;;
                *) command docker "$@" ;;
              esac
            }
            kind() {
              case "$1" in
                create) echo owned >"$work/node" ;;
                get) echo replacement >"$work/node"; return 1 ;;
                delete) touch "$work/deleted" ;;
              esac
            }
            kubectl() { return 0; }
            export -f docker kind kubectl
            if CLUSTER="$project" IGLOO_E2E_IN_TOOLBOX=1 bash deploy/helm/e2e.sh >"$work/log" 2>&1; then exit 1; fi
            grep 'ownership changed' "$work/log"
            test ! -e "$work/deleted"
        """)

    def test_ports_and_ownership(self):
        for variant in ("base", "pools"):
            config = json.loads(self.shell(f"""
                e2e_owner=test
                e2e_ports
                e2e_compose {variant} --profile '*' config --format json
            """))
            for section in ("services", "networks", "volumes"):
                for resource in config[section].values():
                    self.assertEqual(resource["labels"]["igloo.test"], "test")
            ports = config["services"]["igloo"]["ports"]
            self.assertEqual([str(p["published"]) for p in ports], ["0"] * 6)

    def test_bucket_creation(self):
        config = json.loads(self.shell("docker compose --env-file \"$env_file\" "
                                       "-f deploy/single-vm/docker-compose.yml --profile local-storage config --format json"))
        script = config["services"]["create-bucket"]["command"][0].replace("$$", "$")
        # Each character is the exit status of the next request.
        for codes, expected in (("00", 0), ("100", 0), ("1100", 0), ("111", 1), ("777", 1)):
            with self.subTest(codes=codes), tempfile.TemporaryDirectory() as tmp:
                status = Path(tmp) / "codes"
                status.write_text(codes)
                curl = Path(tmp) / "curl"
                curl.write_text('#!/bin/sh\ncode=$(head -c1 codes)\ntail -c+2 codes >next; mv next codes\nexit "$code"\n')
                curl.chmod(0o700)
                result = subprocess.run(["sh", "-c", script], cwd=tmp, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                        env=dict(os.environ, PATH=tmp + ":" + os.environ["PATH"], S3_BUCKET="test",
                                                 S3_ACCESS_KEY_ID="test", S3_SECRET_ACCESS_KEY="test", S3_REGION="test"))
                self.assertEqual(result.returncode, expected, result.stderr)
                self.assertEqual(status.read_text(), "")
