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
