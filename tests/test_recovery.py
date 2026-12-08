"""Real-git / real-process regressions: crash recovery, read-only work, locks, watchdog claims, notifications,
config validation, stop/supersede semantics."""
import os
import subprocess
import sys
import threading
import time

import pytest

from orca_lite.cli import ConfigError, deliver, main, validate_config, watchdog
from orca_lite.coordinator import Config, Coordinator, Job, Outcome, Stopped, Superseded, resume
from orca_lite.runtime import Brain, Git, RunLock, Threads, reap_orphans, sh
from orca_lite.store import Store

QUIET = dict(log=lambda *_: None)


class Inline:
    """Runner that executes phase jobs immediately."""

    class F:
        def __init__(self, fn, args):
            try:
                self.v, self.e = fn(*args), None
            except Exception as e:  # noqa: BLE001
                self.v, self.e = None, e

        def done(self):
            return True

        def result(self):
            if self.e:
                raise self.e
            return self.v

    def submit(self, fn, *args):
        return Inline.F(fn, args)


def git(*a, cwd):
    return subprocess.run(["git", *a], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


def make_repo(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    git("init", "-q", "-b", "main", cwd=repo)
    (repo / "README").write_text("hi\n")
    git("add", ".", cwd=repo)
    git("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "init", cwd=repo)
    return str(repo)


def one_task_run(repo, readonly=False):
    store = Store(os.path.join(repo, ".orca-lite-test.db"))
    rid = store.create_run("g")
    store.add_tasks(rid, [{"id": f"{rid}.a", "title": "a", "spec": "s", "deps": [], "agent": "x",
                           "readonly": readonly}], status="running")
    store.move_task(f"{rid}.a", "pending", "ready")
    return store, rid


def job_with_file(store, rid, g, name="a.txt", content="a\n"):
    did = store.start_dispatch(f"{rid}.a")
    job = Job(did, f"{rid}.a", "x", "p")
    g.prepare(job)
    open(os.path.join(job.path, name), "w").write(content)
    g.commit(job, "a")
    return job


# ---------------- crash recovery (T04, T12) ----------------

def test_crash_after_merge_is_reconciled_not_redone(tmp_path):
    repo = make_repo(tmp_path)
    store, rid = one_task_run(repo)
    g = Git(repo)
    g.init(rid)
    job = job_with_file(store, rid, g)
    ok, err, _ = g.merge(job)
    assert ok and not err
    # crash here: git has the merge, the DB still says running
    resume(store, rid, Config(agents=("x",)), None, Git(repo), None, **QUIET)
    t = store.task(f"{rid}.a")
    assert t["status"] == "completed" and t["attempts"] == 1


def test_crash_mid_merge_leaves_clean_integration(tmp_path):
    repo = make_repo(tmp_path)
    store, rid = one_task_run(repo)
    g = Git(repo)
    g.init(rid)
    job = job_with_file(store, rid, g)
    sh(["git", "merge", "--no-ff", "--no-commit", job.branch], g.integ)  # died during verify
    tip = git("rev-parse", g.integ_branch, cwd=repo)
    resume(store, rid, Config(agents=("x",)), None, Git(repo), None, **QUIET)
    assert git("status", "--porcelain", cwd=g.integ) == ""
    assert git("rev-parse", g.integ_branch, cwd=repo) == tip
    t = store.task(f"{rid}.a")
    assert t["status"] == "ready" and t["attempts"] == 0  # not merged -> redo, without burning an attempt


def test_verify_failure_never_reaches_branch(tmp_path):
    repo = make_repo(tmp_path)
    store, rid = one_task_run(repo)
    g = Git(repo, verify="! test -f bad.txt")
    g.init(rid)
    job = job_with_file(store, rid, g, "bad.txt")
    tip = git("rev-parse", g.integ_branch, cwd=repo)
    ok, err, sha = g.merge(job)
    assert not ok and "verify" in err and sha is None
    assert git("rev-parse", g.integ_branch, cwd=repo) == tip and git("status", "--porcelain", cwd=g.integ) == ""
    assert g.merged_dispatches() == set()


def test_brain_cannot_modify_integration_branch(tmp_path):
    repo = make_repo(tmp_path)
    g = Git(repo)
    g.init("r1")
    tip = git("rev-parse", g.integ_branch, cwd=repo)
    with g.scratch("reviewer") as cwd:
        open(os.path.join(cwd, "evil.txt"), "w").write("x")
        git("add", ".", cwd=cwd)
        git("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "evil", cwd=cwd)
        git("update-ref", f"refs/heads/{g.integ_branch}", "HEAD", cwd=cwd)  # even rewriting the ref directly
    assert git("rev-parse", g.integ_branch, cwd=repo) == tip
    assert not os.path.exists(os.path.join(g.integ, "evil.txt"))


def test_worker_moving_integration_ref_is_rolled_back(tmp_path):
    repo = make_repo(tmp_path)
    store = Store()
    rid = store.create_run("g")
    store.add_tasks(rid, [{"id": f"{rid}.{k}", "title": k, "spec": "s", "deps": [], "agent": "x"} for k in "ab"],
                    status="running")
    g = Git(repo)
    g.init(rid)
    jobs = []
    for k in "ab":
        store.move_task(f"{rid}.{k}", "pending", "ready")
        did = store.start_dispatch(f"{rid}.{k}")
        j = Job(did, f"{rid}.{k}", "x", "p")
        g.prepare(j)
        open(os.path.join(j.path, f"{k}.txt"), "w").write(k)
        g.commit(j, k)
        jobs.append(j)
    git("update-ref", f"refs/heads/{g.integ_branch}", jobs[0].branch, cwd=jobs[0].path)  # rogue AI
    ok, moved, _ = g.merge(jobs[1])
    assert ok and "restored" in moved
    tree = git("ls-tree", "--name-only", g.integ_branch, cwd=repo).split()
    assert "b.txt" in tree and "a.txt" not in tree  # a.txt only via a verified merge, never via the rogue ref


# ---------------- read-only tasks (T09) ----------------

@pytest.mark.parametrize("script,ok", [
    ("echo analysis done", True),
    ("echo x > new.txt", False),                                                   # writes a file
    ("echo x >> README", False),                                                   # edits a tracked file
    ("git -c user.name=t -c user.email=t@t commit -q --allow-empty -m sneaky", False),  # commits by itself
])
def test_readonly_task_cannot_change_anything(tmp_path, script, ok):
    repo = make_repo(tmp_path)
    store, rid = one_task_run(repo, readonly=True)
    g = Git(repo)
    g.init(rid)
    did = store.start_dispatch(f"{rid}.a")
    job = Job(did, f"{rid}.a", "x", "p", readonly=True)
    g.prepare(job)
    tip = g.tip()
    ex = Threads({"x": {"cmd": ["sh", "-c", script]}}, g, 30)
    o = ex._work(job)
    assert o.ok == ok, o.error
    if not ok:
        assert o.kind == "readonly_violation"
    assert g.tip() == tip and g.merged_dispatches() == set()  # never committed into or merged


# ---------------- locks, watchdog, claims (T03, T05, T06, T13) ----------------

def test_single_instance_lock(tmp_path):
    a, b = RunLock(str(tmp_path / "lock")), RunLock(str(tmp_path / "lock"))
    assert a.try_acquire() and not b.try_acquire()
    a.release()
    assert b.try_acquire()


def holder(path):
    """A separate process holding a flock: stands in for a live coordinator / another watchdog."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    p = subprocess.Popen([sys.executable, "-c", f"""
import fcntl, time
f = open({path!r}, "a"); fcntl.flock(f, fcntl.LOCK_EX); print("locked", flush=True); time.sleep(60)"""],
                         stdout=subprocess.PIPE, text=True)
    assert p.stdout.readline().strip() == "locked"
    return p


def wd_cfg(tmp_path, **kw):
    return {"run": {"max_resumes": 2, "stale_after": 120, "claim_ttl": 300, "notify_attempts": 8,
                    "on_finish": f"echo {{notify_id}} >> {tmp_path}/notes", **kw}}


def live_run(store, status="running"):
    rid = store.create_run("g")
    store.set_run(rid, status=status, instance="old", heartbeat=time.time())
    return rid


def test_watchdog_claims_once_and_respects_pending_claims_and_budget(tmp_path):
    repo = make_repo(tmp_path)
    store = Store(os.path.join(repo, ".orca-lite", "state.db"))
    dead, live, stopped = live_run(store), live_run(store), live_run(store, "stopped")
    h = holder(os.path.join(repo, ".orca-lite", live, "lock"))
    spawned, clock = [], [time.time()]
    cfg = wd_cfg(tmp_path)
    run = lambda: dict(watchdog(cfg, store, repo, [], spawn=lambda r, c, log: spawned.append((r, c)),  # noqa: E731
                                now=lambda: clock[0]))
    try:
        assert run() == {dead: "resumed"}
        claim1 = store.run(dead)["recovery_id"]
        assert spawned == [(dead, claim1)] and store.run(dead)["resumes"] == 1
        assert run() == {}                    # claim pending: no second spawn, no second charge
        assert store.run(dead)["resumes"] == 1
        clock[0] += 301                       # spawned process never took over: claim expires
        assert run() == {dead: "resumed"} and store.run(dead)["resumes"] == 2
        clock[0] += 301
        assert run() == {dead: "gave-up"}     # budget exhausted: terminal + notification, no infinite loop
        assert store.run(dead)["status"] == "failed"
        assert run() == {}
        assert open(f"{tmp_path}/notes").read().split() == [f"{dead}-failed-1"]
        assert store.run(stopped)["status"] == "stopped" and store.run(live)["resumes"] == 0
    finally:
        h.kill()


def test_two_watchdogs_never_run_together(tmp_path):
    repo = make_repo(tmp_path)
    store = Store(os.path.join(repo, ".orca-lite", "state.db"))
    live_run(store)
    h = holder(os.path.join(repo, ".orca-lite", "watchdog.lock"))
    try:
        assert watchdog(wd_cfg(tmp_path), store, repo, [], spawn=lambda *a: pytest.fail("spawned")) == \
            [("*", "another watchdog is running")]
    finally:
        h.kill()


def test_claim_handoff_and_manual_resume_race(tmp_path):
    repo = make_repo(tmp_path)
    store = Store(os.path.join(repo, ".orca-lite", "state.db"))
    rid = live_run(store)
    assert store.claim_recovery(rid, 5, 300, time.time())[0] == "claimed"
    claim = store.run(rid)["recovery_id"]
    assert store.take_over(rid, "i-wrong", None, "not-the-claim")      # wrong claim refused
    assert store.take_over(rid, "i-late", None, claim, now=time.time() + 999)  # expired claim refused
    assert store.take_over(rid, "i-manual", None) is None                # a person resumes (holds the flock)
    assert store.take_over(rid, "i-watchdog", None, claim) is not None   # ...the old claim is now void
    assert store.run(rid)["instance"] == "i-manual" and store.run(rid)["resumes"] == 1


def test_hung_coordinator_killed_only_when_stale(tmp_path):
    repo = make_repo(tmp_path)
    store = Store(os.path.join(repo, ".orca-lite", "state.db"))
    rid = live_run(store)
    h = holder(os.path.join(repo, ".orca-lite", rid, "lock"))
    from orca_lite.runtime import _start_time
    store.set_run(rid, owner=f"{h.pid} {_start_time(h.pid)}")
    killed, now = [], [time.time()]
    cfg = wd_cfg(tmp_path)

    def kill(pid):
        killed.append(pid)
        h.kill()
        h.wait()
    try:
        assert dict(watchdog(cfg, store, repo, [], spawn=lambda *a: None, kill=kill, now=lambda: now[0])) == {}
        assert not killed  # heartbeat fresh
        now[0] += 121
        acted = dict(watchdog(cfg, store, repo, [], spawn=lambda *a: None, kill=kill, now=lambda: now[0]))
        assert killed == [h.pid] and acted == {rid: "resumed"}
    finally:
        h.kill()


def test_superseded_and_stopped_coordinators_halt():
    store = Store()
    rid = store.create_run("g")
    c1 = Coordinator(store, rid, Config(), None, None, None, **QUIET)
    store.take_over(rid, c1.instance, None)
    c1.beat()
    c2 = Coordinator(store, rid, Config(), None, None, None, **QUIET)
    store.take_over(rid, c2.instance, None)
    with pytest.raises(Superseded):
        c1.beat()
    store.set_run(rid, status="stopped", reason="stopped by user")
    with pytest.raises(Stopped):
        c2.beat()


def test_reap_orphans_spares_live_runs(tmp_path):
    state = tmp_path / ".orca-lite"
    res = {}

    def agent(rid):
        res[rid] = sh(["sleep", "30"], str(tmp_path), pidfile=str(state / rid / "pids" / "d"))
    threads = [threading.Thread(target=agent, args=(r,)) for r in ("dead", "live")]
    for t in threads:
        t.start()
    end = time.time() + 5
    while time.time() < end and not all((state / r / "pids" / "d").exists() for r in ("dead", "live")):
        time.sleep(0.02)
    h = holder(str(state / "live" / "lock"))
    try:
        reap_orphans(str(state))
        threads[0].join(10)
        assert res["dead"][0] in (-9, -15) and threads[1].is_alive()
    finally:
        h.kill()
        reap_orphans(str(state))
        threads[1].join(10)


# ---------------- planner failures (F04, P0-05) ----------------

def test_plan_crash_then_resume_replans_and_completes():
    class WS:
        def init(self, rid): pass
        def prepare(self, job): job.path = "/x"
        def merge(self, job): return True, "", "sha1"
        def tip(self): return "sha1"
        def final_verify(self): return True, "", "sha1"
        def merged_dispatches(self): return set()
        def cleanup(self, job, salvage=None): pass
        def summary(self): return ""

    class B:
        calls = 0
        def plan(self, goal, agent, fb=""):
            B.calls += 1
            if B.calls == 1:
                raise KeyboardInterrupt("process died mid-plan")
            return [{"id": "a", "title": "a", "spec": "s", "deps": []}]
        def review(self, goal, tasks, summary, agent, fb=""): return ("done", None)

    class Ex:
        jobs = []
        def submit(self, job): Ex.jobs.append(job)
        def poll(self):
            out = [Outcome(j.dispatch_id, True, "", "ok", j) for j in Ex.jobs]
            Ex.jobs = []
            return out

    class Dying(Inline):
        def submit(self, fn, *args):
            try:
                return Inline.F(fn, args)
            except KeyboardInterrupt:
                raise
    store, cfg = Store(), Config(agents=("claude",))
    c = Coordinator.start(store, "g", cfg, Ex(), WS(), B(), runner=Dying(), **QUIET)
    with pytest.raises(KeyboardInterrupt):
        c.tick()
    assert store.run(c.rid)["status"] == "planning" and not store.tasks(c.rid)
    c = resume(store, c.rid, cfg, Ex(), WS(), B(), runner=Inline(), **QUIET)
    assert c.run(sleep=lambda _: None, max_ticks=20) == "completed"
    assert [t["status"] for t in store.tasks(c.rid)] == ["completed"]
    assert store.run(c.rid)["plan_attempts"] == 2  # the interrupted attempt stays charged


def test_missing_agent_binary_fails_run_cleanly(tmp_path):
    repo = make_repo(tmp_path)
    agents = {"ghost": {"cmd": ["definitely-not-installed-agent", "-p", "{prompt}"]}}
    g = Git(repo)
    store = Store()
    c = Coordinator.start(store, "g", Config(agents=("ghost",), default_agent="ghost"), None, g,
                          Brain(agents, "ghost", g, 5), runner=Inline(), **QUIET)
    assert c.run(sleep=lambda _: None, max_ticks=20) == "failed"
    assert "spawn_failed" in store.run(c.rid)["reason"]


def test_planner_falls_back_to_second_ai(tmp_path):
    repo = make_repo(tmp_path)
    plan = '{"tasks": [{"id": "a", "title": "a", "spec": "s", "deps": []}]}'
    agents = {"down": {"cmd": ["sh", "-c", "echo 'Error: rate limit exceeded' >&2; exit 1"], "fallback": "up"},
              "up": {"cmd": ["sh", "-c", f"echo '{plan}'"]}}
    g = Git(repo)
    g.init("x")
    store = Store()
    cfg = Config(agents=("down", "up"), default_agent="up", fallbacks={"down": "up"}, planner="down")
    c = Coordinator.start(store, "g", cfg, None, g, Brain(agents, "up", g, 5), runner=Inline(), **QUIET)
    for _ in range(6):
        if store.run(c.rid)["status"] != "planning":
            break
        c.tick()
    run = store.run(c.rid)
    assert run["status"] == "running" and run["plan_attempts"] == 2
    kinds = [e["kind"] for e in reversed(store.events(c.rid, 50))]
    assert "planning_failed" in kinds
    fail = [e for e in store.events(c.rid, 50) if e["kind"] == "planning_failed"][0]
    assert "quota_auth" in fail["detail"] and fail["agent"] == "down"


# ---------------- notifications (F08, T11) ----------------

def test_notification_outbox_backoff_and_idempotent_id(tmp_path):
    repo = make_repo(tmp_path)
    store = Store(os.path.join(repo, ".orca-lite", "state.db"))
    rid = store.create_run("g")
    store.finish_run(rid, "completed")
    flag = tmp_path / "up"
    cfg = {"run": {"notify_attempts": 3,
                   "on_finish": f"test -f {flag} && echo {{notify_id}} >> {tmp_path}/notes"}}
    now = time.time()
    deliver(cfg, store, repo, now)                       # receiver down
    n = store.delivery(rid)
    assert n["state"] == "pending" and n["attempts"] == 1 and n["next_at"] >= now + 120
    deliver(cfg, store, repo, now + 10)                  # before backoff: not retried
    assert store.delivery(rid)["attempts"] == 1
    flag.write_text("1")
    deliver(cfg, store, repo, now + 130)
    assert store.delivery(rid)["state"] == "sent"
    deliver(cfg, store, repo, now + 10_000)              # already sent: nothing more
    assert open(f"{tmp_path}/notes").read().split() == [f"{rid}-completed-1"]
    assert store.run(rid)["notified"] == 1


def test_unconfigured_notification_is_not_reported_as_sent(tmp_path):
    repo = make_repo(tmp_path)
    store = Store(os.path.join(repo, ".orca-lite", "state.db"))
    rid = store.create_run("g")
    store.finish_run(rid, "failed", "x")
    deliver({"run": {"on_finish": "", "notify_attempts": 3}}, store, repo)
    deliver({"run": {"on_finish": "", "notify_attempts": 3}}, store, repo)  # no repeated noise
    n = store.delivery(rid)
    assert n["state"] == "unconfigured" and n["attempts"] == 0 and store.run(rid)["notified"] == 0


def test_notification_gives_up_after_budget(tmp_path):
    repo = make_repo(tmp_path)
    store = Store(os.path.join(repo, ".orca-lite", "state.db"))
    rid = store.create_run("g")
    store.finish_run(rid, "failed", "x")
    t = time.time()
    for i in range(10):
        deliver({"run": {"on_finish": "exit 1", "notify_attempts": 3}}, store, repo, t + i * 10_000)
    n = store.delivery(rid)
    assert n["state"] == "failed" and n["attempts"] == 3


# ---------------- config (F01, T01) ----------------

GOOD = {"run": {"verify": "true"}, "roles": {"planner": "c", "worker": "c", "reviewer": "c"},
        "agents": {"c": {"cmd": ["claude", "-p", "--dangerously-skip-permissions"]}}}


def with_(path, value):
    import copy
    cfg = copy.deepcopy(GOOD)
    d = cfg
    for k in path[:-1]:
        d = d.setdefault(k, {})
    if value is KeyError:
        d.pop(path[-1])
    else:
        d[path[-1]] = value
    return cfg


def test_good_and_example_configs_pass():
    validate_config(GOOD)  # claude's -p is a switch: must NOT be rejected (0.2.2 regression)
    # R09 (0.2.4): mutual fallback is allowed, and the resulting chain is finite
    from orca_lite.coordinator import chain
    validate_config(GOOD | {"agents": {"c": {"cmd": ["c"], "fallback": "d"}, "d": {"cmd": ["d"], "fallback": "c"}}})
    assert chain("c", {"c": "d", "d": "c"}) == ["c", "d"] and chain("d", {"c": "d", "d": "c"}) == ["d", "c"]
    from orca_lite.cli import load_config
    load_config(os.path.join(os.path.dirname(__file__), "..", "orca-lite.example.toml"))


@pytest.mark.parametrize("cfg,field", [
    (with_(["run", "max_concurrent"], 0), "run.max_concurrent"),
    (with_(["run", "max_concurrent"], True), "run.max_concurrent"),
    (with_(["run", "max_attempts"], "3"), "run.max_attempts"),
    (with_(["run", "agent_timeout"], 0), "run.agent_timeout"),
    (with_(["run", "stale_after"], -5), "run.stale_after"),
    (with_(["run", "min_free_mb"], -1), "run.min_free_mb"),
    (with_(["run", "verify"], ""), "run.verify"),
    (with_(["run", "typo_field"], 1), "run.typo_field"),
    (with_(["roles", "reviewer"], KeyError), "roles.reviewer"),
    (with_(["roles", "worker"], "nobody"), "roles.worker"),
    (with_(["agents", "c", "cmd"], []), "agents.c.cmd"),
    (with_(["agents", "c", "cmd"], ["x", "{prompt}", "{prompt}"]), "agents.c.cmd"),
    (with_(["agents", "c", "fallback"], "ghost"), "agents.c.fallback"),
    (with_(["agents", "c", "fallback"], "c"), "agents.c.fallback"),
    (with_(["agents"], {}), "agents"),
])
def test_bad_configs_rejected_with_field(cfg, field):
    with pytest.raises(ConfigError, match=field.replace(".", r"\.")):
        validate_config(cfg)


def test_bad_config_never_creates_a_run(tmp_path):
    repo = make_repo(tmp_path)
    (tmp_path / "repo" / "orca-lite.toml").write_text('[run]\nmax_concurrent = 0\nverify = "true"\n')
    with pytest.raises(SystemExit):
        main(["--repo", repo, "run", "goal"])
    db = os.path.join(repo, ".orca-lite", "state.db")
    assert not os.path.exists(db) or Store(db).db.execute("SELECT COUNT(*) FROM runs").fetchone()[0] == 0


def test_stop_command_marks_stopped_and_watchdog_leaves_it(tmp_path):
    repo = make_repo(tmp_path)
    (tmp_path / "repo" / "orca-lite.toml").write_text(
        '[run]\nverify = "true"\n[roles]\nplanner="c"\nworker="c"\nreviewer="c"\n[agents.c]\ncmd=["true"]\n')
    store = Store(os.path.join(repo, ".orca-lite", "state.db"))
    rid = live_run(store)
    main(["--repo", repo, "stop", rid])
    assert store.run(rid)["status"] == "stopped"
    assert watchdog(wd_cfg(tmp_path), store, repo, [], spawn=lambda *a: pytest.fail("revived")) == []


def test_main_loop_keeps_beating_during_a_long_phase():
    """F02/T02: a planner call that takes 'forever' must not stop the heartbeat (the loop never blocks on it)."""
    import threading as th
    release = th.Event()

    class SlowBrain:
        def plan(self, goal, agent, fb=""):
            release.wait(30)
            return [{"id": "a", "title": "a", "spec": "s", "deps": []}]

    class WS:
        def init(self, rid): pass

    store, clock = Store(), [100.0]
    c = Coordinator.start(store, "g", Config(agents=("claude",)), None, WS(), SlowBrain(),
                          clock=lambda: clock[0], **QUIET)
    try:
        beats = []
        for _ in range(5):
            clock[0] += 50
            t0 = time.monotonic()
            c.tick()
            assert time.monotonic() - t0 < 1, "tick blocked on the planner"
            beats.append(store.run(c.rid)["heartbeat"])
        assert beats == [150.0, 200.0, 250.0, 300.0, 350.0]
        assert store.run(c.rid)["phase"] == "planning"
    finally:
        release.set()
