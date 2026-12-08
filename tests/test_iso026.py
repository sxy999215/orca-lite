"""Isolated coverage for defences that newer ones made redundant (found by the 0.2.6 rev4 mutation review)."""
from orca_lite.coordinator import Config, Coordinator
from orca_lite.store import Store
from test_r024 import FBrain, FEx, FWS
from test_recovery import QUIET, Inline


def test_s02_isolated_terminal_run_never_reaches_admission_or_start_dispatch():
    """S02 must stop dispatch BEFORE asking for memory or touching start_dispatch -- independent of T02's
    store-level guard (which only catches it one step later and after an admission round-trip)."""
    calls = []

    class B(FBrain):
        def plan(self, goal, agent, fb=""):
            return [{"id": "a", "title": "a", "spec": "s", "deps": []}, {"id": "b", "title": "b", "spec": "s",
                                                                          "deps": ["a"]}]
    store, ex = Store(), FEx(hang=True)
    c = Coordinator.start(store, "g", Config(agents=("x",), default_agent="x"), ex, FWS(), B(), runner=Inline(),
                          admit=lambda t="": (calls.append(("admit", t)) or (True, "")), **QUIET)
    c.tick()
    c.tick()
    store.finish_run(c.rid, "failed", "ended")
    store.db.execute("UPDATE tasks SET status='ready', current_dispatch=NULL WHERE id=?", (f"{c.rid}.b",))
    calls.clear()
    real = store.start_dispatch
    store.start_dispatch = lambda tid: calls.append(("start", tid)) or real(tid)
    c.dispatch(store.run(c.rid))
    assert calls == [], calls


def test_s03_isolated_cancelled_job_is_reported_as_a_timeout(tmp_path):
    """With T01 no process can start after cancel; S03's own job is the DIAGNOSIS: the attempt is reported as a
    deadline timeout ("cancelled ..."), not as a mysterious rc=125 agent failure."""
    import os
    from orca_lite.coordinator import Job
    from orca_lite.runtime import Git, Threads, kill_group
    from test_recovery import make_repo, one_task_run
    repo = make_repo(tmp_path)
    store, rid = one_task_run(repo)
    g = Git(repo)
    g.init(rid)
    job = Job(store.start_dispatch(f"{rid}.a"), f"{rid}.a", "x", "p")
    g.prepare(job)
    job.cancel(kill_group)
    o = Threads({"x": {"cmd": ["sh", "-c", f"touch {tmp_path}/ran"]}}, g, 30)._work(job)
    assert not o.ok and o.kind == "timeout" and "cancelled" in o.error, (o.kind, o.error)
    assert not os.path.exists(f"{tmp_path}/ran")
