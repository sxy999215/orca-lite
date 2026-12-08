"""0.2.5 regressions for the 0.2.4 review (N01-N07). Each test fails on 0.2.4 and passes on 0.2.5."""
import json
import os
import subprocess
import threading
import time

import pytest

from orca_lite.coordinator import Config, Coordinator
from orca_lite.store import Store
from test_r024 import FBrain, FEx, FWS, HangRunner
from test_recovery import Inline, QUIET, git, make_repo


def _drive(cfg, admit=None, runner=None, ticks=40, ws=None, stop_when=None):
    store, clock = Store(), [1000.0]
    c = Coordinator.start(store, "g", cfg, FEx(), ws or FWS(), FBrain(), runner=runner or Inline(),
                          clock=lambda: clock[0], admit=admit, **QUIET)
    for i in range(ticks):
        clock[0] += 10
        done = c.tick()
        if stop_when and stop_when(store, c):
            return store, c, i, done
        if done:
            return store, c, i, done
    return store, c, ticks, False


# N01: a finished phase leaves no deadline behind (the watchdog would kill a healthy coordinator)
def test_n01_no_stale_phase_deadline_after_planning():
    store, c, _, _ = _drive(Config(agents=("a",), default_agent="a"),
                            stop_when=lambda s, c: s.run(c.rid)["phase"] == "executing")
    run = store.run(c.rid)
    assert run["phase"] == "executing" and run["phase_deadline"] is None, dict(run)


def test_n01_watchdog_leaves_healthy_executing_coordinator_alone(tmp_path):
    from orca_lite.cli import watchdog
    from test_recovery import holder
    from orca_lite.runtime import _start_time
    repo = make_repo(tmp_path)
    store = Store(os.path.join(repo, ".orca-lite", "state.db"))
    c = Coordinator.start(store, "g", Config(agents=("a",), default_agent="a"), FEx(), FWS(), FBrain(),
                          runner=Inline(), clock=lambda: 1000.0, **QUIET)
    for _ in range(3):
        c.tick()  # plans: phase -> executing
    h = holder(os.path.join(repo, ".orca-lite", c.rid, "lock"))
    store.set_run(c.rid, owner=f"{h.pid} {_start_time(h.pid)}", heartbeat=99_999)  # beating fine
    killed = []
    try:
        cfg = {"run": {"max_resumes": 5, "stale_after": 120, "claim_ttl": 300, "notify_attempts": 3, "on_finish": ""}}
        watchdog(cfg, store, repo, [], spawn=lambda *a: None, kill=killed.append, now=lambda: 100_000, settle_s=0.2)
        assert not killed, "watchdog killed a healthy coordinator over a stale planning deadline"
    finally:
        h.kill()


# N02: BLOCKED while waiting for memory ends the loop at once, with one notification
def test_n02_resource_timeout_stops_the_loop():
    cfg = Config(agents=("a",), default_agent="a", resource_wait_max=25)
    calls = [0]

    def admit(token=""):
        calls[0] += 1
        return (token == "planning", "no memory")  # planning gets through, workers never do
    store, c, i, done = _drive(cfg, admit=admit, ticks=20)
    run = store.run(c.rid)
    assert run["status"] == "failed" and "BLOCKED" in run["reason"]
    assert done, "run failed (BLOCKED) but the coordinator loop kept going"
    n = store.db.execute("SELECT COUNT(*) FROM notifications WHERE run_id=?", (c.rid,)).fetchone()[0]
    assert n == 1


# N03: completed/failed are final at the database level
def test_n03_terminal_state_is_final():
    store = Store()
    rid = store.create_run("g")
    store.finish_run(rid, "completed")
    store.stop_run(rid, "late stop")
    store.finish_run(rid, "failed", "late failure")
    assert store.run(rid)["status"] == "completed"
    assert store.db.execute("SELECT COUNT(*) FROM notifications WHERE run_id=?", (rid,)).fetchone()[0] == 1
    with pytest.raises(Exception):  # even a raw write cannot overwrite a terminal state
        store.set_run(rid, status="running")
    assert store.run(rid)["status"] == "completed"


# N04: unknown memory -> one heavy job until it really ends (no warmup expiry)
def test_n04_unknown_memory_exclusive_until_release(tmp_path):
    from orca_lite.runtime import Admission, _start_time
    clock = [0.0]
    adm = Admission(str(tmp_path / "ledger"), 0, 500, spacing_s=0, warmup_s=120, mem=lambda: None,
                    clock=lambda: clock[0], owner=f"{os.getpid()} {_start_time(os.getpid())}")
    assert adm("a")[0]
    clock[0] += 121
    assert not adm("b")[0], "second heavy job admitted while memory is unknown and the first never released"
    adm.release("a")
    assert adm("b")[0]


# N05: an abandoned attempt must not be able to destroy the next attempt's workspace
def test_n05_attempts_have_isolated_scratch_dirs(tmp_path):
    from orca_lite.runtime import Brain, BrainError, Git
    repo = make_repo(tmp_path)
    g = Git(repo)
    g.init("r")
    plan = '{"tasks": [{"id": "a", "title": "a", "spec": "s", "deps": []}]}'
    slow = {"cmd": ["sh", "-c", "sleep 1.5; echo '{}'"]}                                 # old attempt, abandoned
    next_ = {"cmd": ["sh", "-c", f"sleep 3; test -f README && echo '{plan}'"]}           # needs its checkout intact
    b = Brain({"slow": slow, "next": next_}, "next", g, 10)
    errs = []
    t = threading.Thread(target=lambda: errs.append(pytest.raises(BrainError, b.plan, "g", "slow")))
    t.start()
    time.sleep(0.5)
    assert b.plan("g", "next")[0]["id"] == "a"  # the old attempt's cleanup ran meanwhile: must not hit us
    t.join()


# N06: a memory limit on a PARENT cgroup counts
def test_n06_parent_cgroup_limit_counts(tmp_path):
    from orca_lite.runtime import _cgroup_free_mb
    root = tmp_path / "cg"
    (root / "parent" / "leaf").mkdir(parents=True)
    (root / "parent" / "memory.max").write_text(str(1024 * 1024 * 1024))
    (root / "parent" / "memory.current").write_text(str(900 * 1024 * 1024))
    (root / "parent" / "leaf" / "memory.max").write_text("max")
    (root / "parent" / "leaf" / "memory.current").write_text("0")
    (tmp_path / "self").write_text("0::/parent/leaf\n")
    assert _cgroup_free_mb(str(root), str(tmp_path / "self")) == 124


# N07: the coordinator never buffers unbounded child output
def test_n07_output_buffer_is_bounded(tmp_path):
    from orca_lite.runtime import sh
    rc, out = sh(["sh", "-c", "head -c 30000000 /dev/zero | tr '\\0' 'x'; echo TAIL"], str(tmp_path), timeout=60)
    assert rc == 0 and out.rstrip().endswith("TAIL")
    assert len(out) < 2 * 1024 * 1024, f"kept {len(out)} bytes of output in memory"


# isolated tests for defences that previously masked each other (found by the 0.2.5 mutation run)
def test_n01a_failed_attempt_clears_deadline_while_waiting_to_retry():
    class Down:
        def plan(self, goal, agent, fb=""):
            from orca_lite.runtime import BrainError
            raise BrainError("network", "down")
    store, clock = Store(), [1000.0]
    allow = [True]
    c = Coordinator.start(store, "g", Config(agents=("a",), default_agent="a"), FEx(), FWS(), Down(),
                          runner=Inline(), clock=lambda: clock[0], admit=lambda t="": (allow[0], "no memory"), **QUIET)
    c.tick()            # attempt 1 starts (deadline set) and fails immediately (Inline)
    allow[0] = False    # the retry has to wait for memory
    c.tick()            # failure processed; retry blocked
    run = store.run(c.rid)
    assert run["plan_attempts"] == 1 and run["phase_deadline"] is None, dict(run)


def test_n01b_add_tasks_phase_change_clears_old_deadline():
    store = Store()
    rid = store.create_run("g")
    store.set_run(rid, phase="reviewing", phase_deadline=123.0)
    store.add_tasks(rid, [{"id": f"{rid}.a", "title": "a", "spec": "s", "deps": [], "agent": "x"}], phase="executing")
    assert store.run(rid)["phase_deadline"] is None


def test_r03b_isolated_claim_cannot_revive_a_stopped_run():
    store = Store()
    rid = store.create_run("g")
    store.set_run(rid, status="running", instance="old")
    _, claim = store.claim_recovery(rid, 5, 300, time.time())
    store.set_run(rid, status="stopped")  # stopped by any path that left the claim in place
    assert store.take_over(rid, "auto", None, claim) is not None and store.run(rid)["status"] == "stopped"


def test_inv4_unverified_tip_gets_a_final_verify_before_completion():
    calls = []

    class WS(FWS):
        def merge(self, job):
            self.merged.append(job.dispatch_id)
            return True, "", None  # merged but not verified on this exact tip

        def final_verify(self):
            calls.append(self.tip())
            return True, "", self.tip()
    store, c, _, done = _drive(Config(agents=("a",), default_agent="a"), ws=WS())
    assert done and store.run(c.rid)["status"] == "completed"
    assert calls and store.run(c.rid)["verified_sha"] == calls[-1]
