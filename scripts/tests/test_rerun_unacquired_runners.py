import importlib.util
import pathlib
import sys
import unittest


ROOT = pathlib.Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "ci" / "rerun_unacquired_runners.py"
WORKFLOW = ROOT / ".github" / "workflows" / "rerun-unacquired-runners.yml"
CI_WORKFLOW = ROOT / ".github" / "workflows" / "ci.yml"
NIGHTLY_WORKFLOW = ROOT / ".github" / "workflows" / "nightly.yml"

SPEC = importlib.util.spec_from_file_location("rerun_unacquired_runners", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
MOD = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = MOD
SPEC.loader.exec_module(MOD)


def make_run(
    *,
    run_id: int = 1000,
    run_number: int = 50,
    conclusion: str = "failure",
    attempt: int = 1,
    event: str = "schedule",
    head_branch: str = "main",
    head_repo: str = "baaaaaaaka/codex-helper",
) -> dict:
    return {
        "id": run_id,
        "run_number": run_number,
        "name": "Nightly",
        "workflow_id": 123,
        "conclusion": conclusion,
        "run_attempt": attempt,
        "event": event,
        "head_branch": head_branch,
        "head_repository": {"full_name": head_repo},
    }


def unacquired_annotation() -> list[dict]:
    return [
        {
            "message": "The job was not acquired by Runner of type hosted even after multiple attempts"
        },
        {
            "message": "Due to capacity constraints, jobs targeting macOS arm64 runners may experience longer queue times."
        },
    ]


class RerunUnacquiredRunnersTests(unittest.TestCase):
    REPO = "baaaaaaaka/codex-helper"

    def test_approves_single_unacquired_macos_job(self):
        run = make_run()
        jobs = [
            {
                "id": 11,
                "name": "macOS native proxy validation (macos-latest)",
                "conclusion": "cancelled",
                "steps": [],
            }
        ]
        decision = MOD.decide_rerun(
            repo=self.REPO,
            run=run,
            jobs=jobs,
            annotations_by_job_id={11: unacquired_annotation()},
            peer_runs=[run],
        )
        self.assertTrue(decision.should_rerun, decision)
        self.assertEqual([j["id"] for j in decision.unacquired_jobs], [11])

    def test_approves_nightly_with_aggregator_failure_and_unacquired_macos(self):
        run = make_run()
        jobs = [
            {"id": 1, "name": "Race test (ubuntu-latest / partition 0)", "conclusion": "success", "steps": [{}]},
            {"id": 2, "name": "macOS contracts, proxy lab, scripts, and voice assets", "conclusion": "cancelled", "steps": []},
            {"id": 3, "name": "Nightly", "conclusion": "failure", "steps": [{}, {}]},
        ]
        decision = MOD.decide_rerun(
            repo=self.REPO,
            run=run,
            jobs=jobs,
            annotations_by_job_id={2: unacquired_annotation()},
            peer_runs=[run],
        )
        self.assertTrue(decision.should_rerun, decision)
        self.assertEqual([j["id"] for j in decision.unacquired_jobs], [2])

    def test_approves_release_reusable_workflow_aggregators_and_skipped_downstream(self):
        run = make_run(event="push", head_branch="v0.1.26-rc.9")
        jobs = [
            {"id": 1, "name": "ci / Unit tests (macos-latest / partition 0)", "conclusion": "cancelled", "steps": []},
            {"id": 2, "name": "ci / Test", "conclusion": "failure", "steps": [{}]},
            {"id": 3, "name": "nightly / macOS contracts, proxy lab, scripts, and voice assets", "conclusion": "cancelled", "steps": []},
            {"id": 4, "name": "nightly / Nightly", "conclusion": "failure", "steps": [{}]},
            {"id": 5, "name": "goreleaser", "conclusion": "skipped", "steps": []},
        ]
        decision = MOD.decide_rerun(
            repo=self.REPO,
            run=run,
            jobs=jobs,
            annotations_by_job_id={
                1: unacquired_annotation(),
                3: unacquired_annotation(),
            },
            peer_runs=[run],
        )
        self.assertTrue(decision.should_rerun, decision)
        self.assertEqual([j["id"] for j in decision.unacquired_jobs], [1, 3])

    def test_rejects_when_any_real_job_also_failed(self):
        run = make_run()
        jobs = [
            {"id": 1, "name": "Race test (ubuntu-latest / partition 1)", "conclusion": "failure", "steps": [{}]},
            {"id": 2, "name": "Platform integration (macos-latest / platform-integration)", "conclusion": "cancelled", "steps": []},
            {"id": 3, "name": "Nightly", "conclusion": "failure", "steps": [{}]},
        ]
        decision = MOD.decide_rerun(
            repo=self.REPO,
            run=run,
            jobs=jobs,
            annotations_by_job_id={2: unacquired_annotation()},
            peer_runs=[run],
        )
        self.assertFalse(decision.should_rerun)
        self.assertEqual(decision.reason, "real_job_failure")
        self.assertIn("Race test (ubuntu-latest / partition 1) (failure)", decision.blocking_jobs)

    def test_rejects_aggregator_failure_without_unacquired_jobs(self):
        run = make_run()
        jobs = [
            {"id": 1, "name": "Unit tests (ubuntu-latest)", "conclusion": "success", "steps": [{}]},
            {"id": 2, "name": "Test", "conclusion": "failure", "steps": [{}]},
        ]
        decision = MOD.decide_rerun(
            repo=self.REPO,
            run=run,
            jobs=jobs,
            annotations_by_job_id={},
            peer_runs=[run],
        )
        self.assertFalse(decision.should_rerun)
        self.assertEqual(decision.reason, "no_unacquired_jobs")

    def test_rejects_cancel_in_progress_or_manual_cancellation(self):
        run = make_run(conclusion="cancelled", event="push")
        # Case 1: cancelled after starting steps
        jobs_with_steps = [
            {"id": 1, "name": "Unit tests (macos-latest / partition 0)", "conclusion": "cancelled", "steps": [{"name": "Checkout"}]},
        ]
        d1 = MOD.decide_rerun(
            repo=self.REPO,
            run=run,
            jobs=jobs_with_steps,
            annotations_by_job_id={1: unacquired_annotation()},
            peer_runs=[run],
        )
        self.assertFalse(d1.should_rerun)
        self.assertEqual(d1.reason, "non_unacquired_cancellation")

        # Case 2: cancelled at 0 steps without unacquired annotation
        jobs_wrong_ann = [
            {"id": 2, "name": "Unit tests (macos-latest / partition 0)", "conclusion": "cancelled", "steps": []},
        ]
        d2 = MOD.decide_rerun(
            repo=self.REPO,
            run=run,
            jobs=jobs_wrong_ann,
            annotations_by_job_id={2: [{"message": "The operation was canceled."}]},
            peer_runs=[run],
        )
        self.assertFalse(d2.should_rerun)
        self.assertEqual(d2.reason, "non_unacquired_cancellation")

    def test_rejects_when_attempt_limit_reached(self):
        run = make_run(attempt=3)
        jobs = [{"id": 1, "name": "macOS job", "conclusion": "cancelled", "steps": []}]
        decision = MOD.decide_rerun(
            repo=self.REPO,
            run=run,
            jobs=jobs,
            annotations_by_job_id={1: unacquired_annotation()},
            peer_runs=[run],
            max_attempts=3,
        )
        self.assertFalse(decision.should_rerun)
        self.assertTrue(decision.reason.startswith("attempt_limit_reached"))

    def test_rejects_external_fork_run(self):
        run = make_run(event="pull_request", head_repo="someone-else/codex-helper")
        jobs = [{"id": 1, "name": "macOS job", "conclusion": "cancelled", "steps": []}]
        decision = MOD.decide_rerun(
            repo=self.REPO,
            run=run,
            jobs=jobs,
            annotations_by_job_id={1: unacquired_annotation()},
            peer_runs=[run],
        )
        self.assertFalse(decision.should_rerun)
        self.assertTrue(decision.reason.startswith("external_head_repository"))

    def test_rejects_superseded_run(self):
        older = make_run(run_id=1000, run_number=50, event="push", head_branch="main")
        newer = make_run(run_id=1001, run_number=51, event="push", head_branch="main")
        jobs = [{"id": 1, "name": "macOS job", "conclusion": "cancelled", "steps": []}]
        decision = MOD.decide_rerun(
            repo=self.REPO,
            run=older,
            jobs=jobs,
            annotations_by_job_id={1: unacquired_annotation()},
            peer_runs=[newer, older],
        )
        self.assertFalse(decision.should_rerun)
        self.assertEqual(decision.reason, "superseded_by_newer_run")

    def test_workflow_guardrails_and_aggregator_cancellation_conditions(self):
        wf = WORKFLOW.read_text(encoding="utf-8")
        self.assertIn("ref: ${{ github.event.repository.default_branch }}", wf)
        self.assertIn("github.event.workflow_run.run_attempt < 3", wf)
        self.assertIn("github.event.workflow_run.head_repository.full_name == github.repository", wf)
        self.assertIn("GITHUB_TOKEN: ${{ github.token }}", wf)
        self.assertNotIn("secrets.", wf)
        workflow_names = set()
        for path in (ROOT / ".github" / "workflows").glob("*.yml"):
            for line in path.read_text(encoding="utf-8").splitlines():
                if line.startswith("name:"):
                    workflow_names.add(line.split(":", 1)[1].strip().strip('"').strip("'"))
                    break
        expected_watched = (
            "CI",
            "Nightly",
            "Release",
            "Proxy native platform validation",
            "Codex Release Monitor",
        )
        for watched in expected_watched:
            self.assertIn(f'- "{watched}"', wf)
            self.assertIn(watched, workflow_names, f"watched workflow name {watched!r} does not match any workflow file")

        ci_text = CI_WORKFLOW.read_text(encoding="utf-8")
        self.assertGreaterEqual(ci_text.count("if: ${{ !cancelled() && always() }}"), 2)
        nightly_text = NIGHTLY_WORKFLOW.read_text(encoding="utf-8")
        self.assertIn("if: ${{ !cancelled() && always() }}", nightly_text)


if __name__ == "__main__":
    unittest.main()
