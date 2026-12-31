"""Which jobs each kind of change runs in CI (scripts/ci-plan.sh)."""

import pathlib
import subprocess
import unittest

ROOT = pathlib.Path(__file__).resolve().parent.parent
EVERYTHING = {"go", "image", "e2e", "distributed", "helm", "race"}


def plan(*files):
    out = subprocess.run(
        [ROOT / "scripts/ci-plan.sh"],
        input="".join(f"{f}\n" for f in files),
        stdout=subprocess.PIPE,
        check=True,
        text=True,
    ).stdout
    jobs = dict(line.split("=") for line in out.splitlines())
    assert set(jobs) == EVERYTHING, jobs
    return {job for job, runs in jobs.items() if runs == "true"}


class PlanTest(unittest.TestCase):
    def test_changes(self):
        for files, want in {
            ("internal/engine/engine.go",): {"go", "image"},
            ("go.mod", "go.sum"): {"go", "image"},
            ("Dockerfile",): {"go", "image"},
            ("internal/distributed/fleet.go",): {"go", "image", "distributed"},
            ("bench/queries/tpch/q01.sql",): {"go", "image"},
            ("deploy/single-vm/docker-compose.yml",): {"image", "e2e", "distributed"},
            ("scripts/clients/dbt_test.py",): {"image", "e2e", "distributed"},
            ("deploy/helm/igloo/values.yaml",): {"image", "helm"},
            ("site/package.json", "docs/sql.md", "CHANGELOG.md"): set(),
            ("deploy/aws/main.tf", ".github/dependabot.yml"): set(),
            ("migrate/report.py",): set(),
            ("docs/sql.md", "internal/engine/engine.go"): {"go", "image"},
            # No rule names these.
            ("new-folder/file",): {"go", "image"},
            ('"internal/a\\tb.go"',): {"go", "image"},
            (".github/workflows/ci.yml",): EVERYTHING,
            ("Makefile",): EVERYTHING,
            ("scripts/ci-plan.sh",): EVERYTHING,
        }.items():
            with self.subTest(files=files):
                self.assertEqual(plan(*files), want)

    def test_go_reads_no_folder_the_plan_skips(self):
        """If this fails, have ci-plan.sh run the Go tests for that folder."""
        for top in ("cmd", "internal", "extensions"):
            for source in (ROOT / top).rglob("*.go"):
                text = source.read_text()
                for folder in ("deploy", "docs", "site", "migrate", "scripts", ".github"):
                    for path in (f'"..", "{folder}"', f"../{folder}/"):
                        self.assertNotIn(path, text, source.relative_to(ROOT))


if __name__ == "__main__":
    unittest.main()
