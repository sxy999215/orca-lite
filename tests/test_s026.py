"""0.2.6 regressions (S01-S05). Each fails on 0.2.5 and passes on 0.2.6."""
import os
import subprocess
import sys
import threading
import time

import pytest

from orca_lite.coordinator import Config, Coordinator, Job, Outcome, resume
from orca_lite.runtime import Git, Threads
from orca_lite.store import Store
from test_r024 import FBrain, FEx, FWS
from test_recovery import Inline, QUIET, git, make_repo, one_task_run


# S01: a resumed coordinator must not inherit the dead instance's phase deadline
def test_s01_resume_clears_old_phase_deadline():
    store = Store()
    rid = store.create_run("g")
    store.add_tasks(rid, [{"id": f"{rid}.a", "title": "a", "spec": "s", "deps": [], "agent": "a"}], status="running")
    store.set_run(rid, phase="merging", phase_deadline=500.0, instance="dead")  # dead instance, deadline long past
    c = resume(store, rid, Config(agents=("a",), default_agent="a"), FEx(), FWS(), FBrain(), runner=Inline(),
               clock=lambda: 10_000.0, **QUIET)
    assert store.run(rid)["phase_deadline"] is None
    c.tick()
    kinds = [e["kind"] for e in store.events(rid, 50)]
    assert "phase_timeout" not in kinds


# S02: once the run is terminal, nothing new is dispatched (dispatch must re-check, not trust the tick's snapshot)
def test_s02_no_dispatch_after_terminal():
    class Brain2(FBrain):
        def plan(self, goal, agent, fb=""):
            return [{"id": "a", "title": "a", "spec": "s", "deps": []}, {"id": "b", "title": "b", "spec": "s", "deps": ["a"]}]
    store, clock = Store(), [0.0]
    ex = FEx(hang=True)
    c = Coordinator.start(store, "g", Config(agents=("x",), default_agent="x"), ex, FWS(), Brain2(),
                          runner=Inline(), clock=lambda: clock[0], **QUIET)
    for _ in range(3):
        clock[0] += 1
        c.tick()                                   # planned, task a dispatched
    store.finish_run(c.rid, "failed", "BLOCKED: waited too long for resources")  # e.g. ended inside settle
    store.db.execute("UPDATE tasks SET status='ready', current_dispatch=NULL WHERE id=?", (f"{c.rid}.b",))
    before = len(ex.jobs)
    run_snapshot = store.run(c.rid)
    c.dispatch(run_snapshot)
    assert len(ex.jobs) == before, "dispatched a task after the run was already terminal"
    assert c.tick() is True


# S03: a cancelled job stops at the next step: no commit, no verify, no new process
def test_s03_cancelled_worker_never_commits_or_verifies(tmp_path):
    repo = make_repo(tmp_path)
    store, rid = one_task_run(repo)
    marker = tmp_path / "verify-ran"
    g = Git(repo, verify=f"touch {marker}")
    g.init(rid)
    job = Job(store.start_dispatch(f"{rid}.a"), f"{rid}.a", "x", "p")
    g.prepare(job)
    ex = Threads({"x": {"cmd": ["sh", "-c", "sleep 1; echo done > out.txt"]}}, g, 30)
    threading.Timer(0.3, lambda: setattr(job, "cancelled", True)).start()  # deadline hits while the agent runs
    o = ex._work(job)
    assert not o.ok and not marker.exists(), "verify started after the job was cancelled"
    assert git("rev-parse", job.branch, cwd=repo) == g.tip(), "cancelled job still committed"


def test_s03_task_deadline_marks_job_cancelled():
    store, clock = Store(), [0.0]
    ex = FEx(hang=True)
    c = Coordinator.start(store, "g", Config(agents=("a",), default_agent="a", task_deadline=50, max_attempts=1),
                          ex, FWS(), FBrain(), runner=Inline(), clock=lambda: clock[0], **QUIET)
    for _ in range(20):
        clock[0] += 10
        if c.tick():
            break
    assert ex.jobs and all(getattr(j, "cancelled", False) for j in ex.jobs)


# S04: structured data (git output, planner JSON) is never silently truncated
def test_s04_git_output_is_complete(tmp_path):
    repo = make_repo(tmp_path)
    big = "x" * (3 * 1024 * 1024)
    (tmp_path / "repo" / "big.txt").write_text(big)
    git("add", ".", cwd=repo)
    git("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "big", cwd=repo)
    g = Git(repo)
    assert g.g("show", "HEAD:big.txt") == big


def test_s04_planner_json_survives_large_output(tmp_path):
    from orca_lite.runtime import Brain
    repo = make_repo(tmp_path)
    g = Git(repo)
    g.init("r")
    plan = '{"tasks": [{"id": "a", "title": "a", "spec": "s", "deps": []}]}'
    script = f"echo '{plan}'; head -c 3000000 /dev/zero | tr '\\0' '.'"  # JSON first, then lots of chatter
    b = Brain({"x": {"cmd": ["sh", "-c", script]}}, "x", g, 30)
    assert b.plan("g", "x")[0]["id"] == "a"


# S05: the mutation harness must not count broken mutants or broken baselines as "caught"
def _harness():
    sys.path.insert(0, os.path.dirname(__file__))
    import mutations
    return mutations


def test_s05_syntax_error_mutant_is_invalid_not_caught():
    m = _harness()
    res = m.run_one(("BAD", "mutant that does not even import", "orca_lite/plan.py",
                     "class PlanError(ValueError):", "class PlanError(ValueError:", "tests/test_props.py"))
    assert res[1] == "INVALID", res


def test_s05_failing_baseline_is_reported_not_caught(tmp_path):
    m = _harness()
    t = tmp_path / "test_always_red.py"
    t.write_text("def test_red():\n    assert False\n")
    res = m.run_one(("RED", "selection already fails without mutation", "orca_lite/plan.py",
                     "class PlanError(ValueError):", "class PlanError(ValueError):  # no-op", str(t)))
    assert res[1] == "BASELINE-FAIL", res


def test_r04b_isolated_cancel_during_verify_never_publishes(tmp_path, monkeypatch):
    """Cancelled WHILE verify runs (after the pre-verify check): the branch must still never move."""
    from test_r024 import two_files_job
    repo = make_repo(tmp_path)
    store, rid = one_task_run(repo)
    g = Git(repo, verify="true")
    g.init(rid)
    job = two_files_job(store, rid, g, "ok\n")
    tip = g.tip()
    real = g.verify_commit

    def verify_then_deadline(*a):
        r = real(*a)
        job.cancelled = True  # the deadline fired while verify was running
        return r
    monkeypatch.setattr(g, "verify_commit", verify_then_deadline)
    ok, err, sha = g.merge(job)
    assert not ok and g.tip() == tip and g.merged_dispatches() == set()


def test_n02_isolated_loop_ends_in_the_very_tick_the_run_fails():
    """BLOCKED inside dispatch: that same tick must report the end (no extra tick, no extra work)."""
    from test_n025 import FBrain as _B
    store, clock = Store(), [0.0]
    cfg = Config(agents=("a",), default_agent="a", resource_wait_max=25)
    c = Coordinator.start(store, "g", cfg, FEx(), FWS(), _B(), runner=Inline(), clock=lambda: clock[0],
                          admit=lambda t="": (t == "planning", "no memory"), **QUIET)
    for _ in range(20):
        clock[0] += 10
        done = c.tick()
        if store.run(c.rid)["status"] == "failed":
            assert done is True, "the run failed in this tick but the loop was told to continue"
            return
    pytest.fail("never reached BLOCKED")


def test_t02_run_ending_during_admission_blocks_the_dispatch():
    """The run becomes terminal WHILE dispatch is waiting on admission: start_dispatch itself must refuse."""
    class Brain2(FBrain):
        def plan(self, goal, agent, fb=""):
            return [{"id": "a", "title": "a", "spec": "s", "deps": []}]
    store, ex = Store(), FEx(hang=True)
    flip = {"on": False}

    def admit(token=""):
        if flip["on"] and token.startswith("task:"):
            store.finish_run(c.rid, "failed", "ended concurrently")  # e.g. a person / watchdog, at this instant
        return True, ""
    c = Coordinator.start(store, "g", Config(agents=("x",), default_agent="x"), ex, FWS(), Brain2(),
                          runner=Inline(), admit=admit, **QUIET)
    c.tick()
    c.tick()  # planned; task a ready
    flip["on"] = True
    c.tick()
    assert ex.jobs == [], "a task was dispatched into a run that had already ended"
    assert all(t["status"] != "running" for t in store.tasks(c.rid))


# T01: cancellation and process start must be atomic (no window between "not cancelled?" and spawn)
def test_t01_deadline_between_check_and_spawn_never_runs_the_agent(tmp_path, monkeypatch):
    import orca_lite.runtime as rt
    repo = make_repo(tmp_path)
    store, rid = one_task_run(repo)
    g = Git(repo)
    g.init(rid)
    job = Job(store.start_dispatch(f"{rid}.a"), f"{rid}.a", "x", "p")
    g.prepare(job)
    marker = tmp_path / "agent-ran"
    real = rt.run_agent

    def deadline_fires_now(*a, **kw):  # the coordinator's deadline lands right after the worker's last check
        if hasattr(job, "cancel"):
            job.cancel(rt.kill_group)
        else:  # 0.2.6: flag + pidfile kill (nothing to kill yet)
            job.cancelled = True
            g.kill_phase(job.dispatch_id)
        return real(*a, **kw)
    monkeypatch.setattr(rt, "run_agent", deadline_fires_now)
    o = Threads({"x": {"cmd": ["sh", "-c", f"touch {marker}; echo hi > f.txt"]}}, g, 30)._work(job)
    assert not marker.exists(), "the agent was started after the job had been cancelled"
    assert not o.ok


def test_t01_cancel_kills_a_process_that_already_started(tmp_path):
    from orca_lite.coordinator import CancelToken
    from orca_lite.runtime import kill_group, sh
    tok, res = CancelToken(), {}
    t = threading.Thread(target=lambda: res.update(r=sh(["sleep", "30"], str(tmp_path), token=tok)))
    t.start()
    time.sleep(0.3)
    t0 = time.monotonic()
    tok.cancel(kill_group)
    t.join(10)
    assert not t.is_alive() and res["r"][0] != 0 and time.monotonic() - t0 < 5


def test_t01_phase_expiry_cancels_the_brain_attempt(tmp_path):
    """Planner attempt abandoned at its deadline: its token is cancelled, so a late spawn is impossible."""
    from orca_lite.coordinator import CancelToken
    seen = []

    class SlowBrain:
        def plan(self, goal, agent, fb="", token=None):
            seen.append(token)
            time.sleep(0.2)
            return [{"id": "a", "title": "a", "spec": "s", "deps": []}]
    from test_r024 import HangRunner
    store, clock = Store(), [0.0]
    c = Coordinator.start(store, "g", Config(agents=("a",), default_agent="a", brain_deadline=50), FEx(), FWS(),
                          SlowBrain(), runner=HangRunner({"<lambda>"}), clock=lambda: clock[0], **QUIET)
    for _ in range(4):
        clock[0] += 30
        c.tick()
    tokens = [x for x in seen if x is not None]
    assert c.phase_job is None or c.phase_job[0] == "planning"
    assert getattr(c, "_last_cancelled_token", None) is not None and c._last_cancelled_token.cancelled


@pytest.mark.parametrize("stage", ["merge", "final"])
def test_t01_cancel_stops_merge_and_final_verify_processes(tmp_path, stage):
    from orca_lite.coordinator import CancelToken
    from orca_lite.runtime import kill_group
    from test_r024 import two_files_job
    repo = make_repo(tmp_path)
    store, rid = one_task_run(repo)
    g = Git(repo, verify="sleep 30")
    g.init(rid)
    job = two_files_job(store, rid, g, "ok\n")
    tok = job if stage == "merge" else CancelToken()
    tip, res = g.tip(), {}
    call = (lambda: g.merge(job)) if stage == "merge" else (lambda: g.final_verify(token=tok))
    t = threading.Thread(target=lambda: res.update(r=call()))
    t.start()
    for _ in range(100):  # wait until verify's process is registered on the token
        if tok.pgids:
            break
        time.sleep(0.05)
    assert tok.pgids, "verify never registered its process with the token"
    t0 = time.monotonic()
    tok.cancel(kill_group)
    t.join(10)
    assert not t.is_alive() and time.monotonic() - t0 < 6 and not res["r"][0]
    assert g.tip() == tip and not tok.pgids


def test_t01_resource_released_only_after_processes_are_gone():
    """Phase expiry: the attempt's processes are killed BEFORE its memory hold is returned."""
    from test_r024 import HangRunner
    import orca_lite.coordinator as co
    order = []

    class Adm:
        def __call__(self, token=""):
            return True, ""

        def release(self, token=""):
            order.append(("release", token))
    real_cancel = co.CancelToken.cancel

    def cancel(self, kill):
        order.append(("cancel", None))
        return real_cancel(self, kill)
    co.CancelToken.cancel = cancel
    try:
        store, clock = Store(), [0.0]
        c = Coordinator.start(store, "g", Config(agents=("a",), default_agent="a", brain_deadline=50), FEx(), FWS(),
                              FBrain(), runner=HangRunner({"<lambda>"}), clock=lambda: clock[0], admit=Adm(), **QUIET)
        for _ in range(4):
            clock[0] += 30
            c.tick()
    finally:
        co.CancelToken.cancel = real_cancel
    first_release = order.index(("release", "planning"))
    assert ("cancel", None) in order[:first_release], order
