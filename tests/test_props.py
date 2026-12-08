"""Property tests: scheduler invariants under random DAGs, failures, conflicts, stale results and crashes."""
import json
import random

import pytest
import os

from hypothesis import given, settings, strategies as st

settings.register_profile("default", max_examples=300)
settings.register_profile("stress", max_examples=4000)  # HYPOTHESIS_PROFILE=stress pytest tests/
settings.load_profile(os.environ.get("HYPOTHESIS_PROFILE", "default"))

from orca_lite.coordinator import Config, Coordinator, Outcome, Superseded, resume
from orca_lite.plan import PlanError, extract_json, topo_order, validate
from orca_lite.store import TASK_EDGES, Conflict, Store


@st.composite
def dags(draw, max_n=8):
    n = draw(st.integers(1, max_n))
    tasks = []
    for i in range(n):
        deps = draw(st.sets(st.integers(0, i - 1), max_size=3)) if i else set()
        tasks.append({"id": f"t{i}", "title": f"T{i}", "spec": f"do {i}", "deps": [f"t{d}" for d in sorted(deps)]})
    order = draw(st.permutations(range(n)))  # planner output need not be topological
    return [tasks[i] for i in order]


class Crash(BaseException):
    """Simulated coordinator process death (BaseException: not swallowed as an ordinary failed attempt)."""


class Fut:
    def __init__(self, fn, args):
        self.fn, self.args, self._done, self.value, self.exc = fn, args, False, None, None

    def run(self):
        try:
            self.value = self.fn(*self.args)
        except BaseException as e:  # noqa: BLE001
            self.exc = e
        self._done = True

    def done(self):
        return self._done

    def result(self):
        if self.exc:
            raise self.exc
        return self.value


class FakeRunner:
    """Phase jobs (plan/review/merge/final verify) finish after a random number of ticks: the loop must keep beating."""

    def __init__(self, rng):
        self.rng, self.pending = rng, []

    def submit(self, fn, *args):
        f = Fut(fn, args)
        self.pending.append(f)
        return f

    def step(self):
        for f in list(self.pending):
            if self.rng.random() < 0.5:
                self.pending.remove(f)
                f.run()


class FakeWS:
    """Git stand-in. The merge log plays the role of the integration branch's dispatch trailers."""

    def __init__(self, store, rng, p_conflict, p_crash, p_final_fail):
        self.s, self.rng, self.p, self.p_crash, self.p_final_fail = store, rng, p_conflict, p_crash, p_final_fail
        self.log = []  # (task_id, dispatch_id)
        self.cleaned = []  # (dispatch_id, salvage reason) -- 0.3.0
        self.final_failed = False

    def init(self, rid):
        self.rid = rid

    def prepare(self, job):
        job.path = f"/wt/{job.dispatch_id}"

    def tip(self):
        return f"sha{len(self.log)}"

    def merge(self, job):
        t = self.s.task(job.task_id)
        assert t["status"] == "running" and t["current_dispatch"] == job.dispatch_id, "stale work merged"
        if self.rng.random() < self.p:
            return False, "conflict", None
        self.log.append((job.task_id, job.dispatch_id))
        if self.rng.random() < self.p_crash:
            raise Crash("died after git merge, before the DB update")
        return True, "", self.tip()

    def final_verify(self):
        if self.rng.random() < self.p_final_fail:
            self.final_failed = True
            return False, "tests fail on integrated tip", self.tip()
        return True, "", self.tip()

    def merged_dispatches(self):
        return {d for _, d in self.log}

    def cleanup(self, job, salvage=None):
        self.cleaned.append((job.dispatch_id, salvage))

    def summary(self):
        return ""


class FakeEx:
    def __init__(self, store, cfg, rng, p_fail, mem, inherited=()):
        self.s, self.cfg, self.rng, self.p, self.mem = store, cfg, rng, p_fail, mem
        self.inflight, self.history = list(inherited), []

    def submit(self, job):
        t = self.s.task(job.task_id)
        for d in json.loads(t["deps"]):
            assert self.s.task(d)["status"] == "completed", "dispatched before deps completed"
        assert self.s.running_dispatches(t["run_id"]) <= self.cfg.max_concurrent
        assert not self.mem["low"], "started an agent while memory was short"
        if t["attempts"] == self.cfg.max_attempts:
            assert t["agent"] == "b", "last attempt not handed to the fallback AI"
        self.inflight.append(job)

    def poll(self):
        out = []
        self.rng.shuffle(self.inflight)
        k = self.rng.randint(0, len(self.inflight))
        for job in self.inflight[:k]:
            ok = self.rng.random() >= self.p
            kind = "" if ok else self.rng.choice(["nonzero", "network", "verify", "no_change", "quota_auth"])
            o = Outcome(job.dispatch_id, ok, "" if ok else "boom", "ok", job, kind)
            out.append(o)
            self.history.append(o)
        self.inflight = self.inflight[k:]
        if self.history and self.rng.random() < 0.2:
            out.append(self.rng.choice(self.history))  # duplicate / late delivery
        return out


class BrainError(Exception):
    def __init__(self, category):
        super().__init__(category)
        self.category = category


class FakeBrain:
    def __init__(self, plan, rng, p_brain_error, p_plan_crash):
        self._plan, self.rng, self.p_err, self.p_plan_crash = plan, rng, p_brain_error, p_plan_crash
        self.last = None  # (verdict, frozenset of task ids reviewed)
        self.n = 0
        self.verdicts = set()
        self.calls = []  # (phase, agent, failure category or None)

    def _maybe_fail(self, phase, agent):
        if self.rng.random() < self.p_err:
            cat = self.rng.choice(["bad_output", "network", "timeout", "quota_auth"])
            self.calls.append((phase, agent, cat))
            raise BrainError(cat)
        self.calls.append((phase, agent, None))

    def plan(self, goal, agent, feedback=""):
        if self.rng.random() < self.p_plan_crash:
            self.calls.append(("plan", agent, "crash"))
            raise Crash("died while planning")
        self._maybe_fail("plan", agent)
        return [dict(t) for t in self._plan]

    def review(self, goal, tasks, summary, agent, feedback=""):
        assert all(t["status"] == "completed" for t in tasks), "reviewed an unfinished/failed run"
        self._maybe_fail("review", agent)
        self.n += 1
        if self.rng.random() < 0.5:
            done = [t["id"].split(".", 1)[1] for t in tasks]
            v = ("fix", [{"id": f"fix{self.n}", "title": "fix", "spec": "fix it", "deps": done[:1]},
                         {"id": f"fixb{self.n}", "title": "fix2", "spec": "more", "deps": [f"fix{self.n}"]}])
        else:
            v = ("done", None)
        self.last = (v[0], frozenset(t["id"] for t in tasks))
        self.verdicts.add(v[0])
        return v


def check(store, rid, cfg, terminal_seen):
    ts = store.tasks(rid)
    status = {t["id"]: t["status"] for t in ts}
    running = [t for t in ts if t["status"] == "running"]
    assert len(running) <= cfg.max_concurrent
    for t in ts:
        assert t["attempts"] <= cfg.max_attempts
        assert t["agent"] in cfg.agents
        if t["status"] in ("running", "completed", "ready"):
            assert all(status[d] == "completed" for d in json.loads(t["deps"]))
        if t["id"] in terminal_seen:
            assert t["status"] == terminal_seen[t["id"]], "terminal state changed"
        if t["status"] in ("completed", "failed"):
            terminal_seen[t["id"]] = t["status"]


@given(plan=dags(), seed=st.integers(0, 2**32), p_fail=st.sampled_from([0, 0.2, 0.5, 0.9]),
       p_conflict=st.sampled_from([0, 0.2]), conc=st.integers(1, 4), rounds=st.integers(0, 2),
       p_brain_error=st.sampled_from([0, 0.3, 0.7]), p_crash=st.sampled_from([0, 0.1]),
       p_plan_crash=st.sampled_from([0, 0.5]), crash_at=st.one_of(st.none(), st.integers(1, 15)),
       low_mem=st.sets(st.integers(0, 80), max_size=40), p_final_fail=st.sampled_from([0, 0.2]))
def test_scheduler_invariants(plan, seed, p_fail, p_conflict, conc, rounds, p_brain_error, p_crash,
                              p_plan_crash, crash_at, low_mem, p_final_fail):
    rng = random.Random(seed)
    store = Store()
    cfg = Config(max_concurrent=conc, max_attempts=3, max_review_rounds=rounds, default_agent="a",
                 agents=("a", "b"), fallbacks={"a": "b"}, brain_attempts=3, resource_wait_max=25)
    clock = [1000.0]
    mem = {"low": False}
    longest_low = [0, 0]  # current streak, max streak
    runner = FakeRunner(rng)
    kw = dict(log=lambda *_: None, admit=lambda *a: (not mem["low"], "low memory"), clock=lambda: clock[0],
              runner=runner)
    ws = FakeWS(store, rng, p_conflict, p_crash, p_final_fail)
    ex = FakeEx(store, cfg, rng, p_fail, mem)
    brain = FakeBrain(plan, rng, p_brain_error, p_plan_crash)
    c = Coordinator.start(store, "goal", cfg, ex, ws, brain, **kw)
    seen, ghosts = {}, []
    for tick in range(4000):
        clock[0] += 1
        mem["low"] = tick in low_mem
        longest_low[0] = longest_low[0] + 1 if mem["low"] else 0
        longest_low[1] = max(longest_low)
        try:
            if crash_at == tick:
                raise Crash("killed")
            runner.step()
            done = c.tick()
        except Crash:
            # process died: in-flight results become late deliveries to the new process and must be fenced out;
            # phase jobs of the dead process are gone
            ghosts.append(c)
            if runner.pending and store.run(c.rid)["phase"] in ("planning", "reviewing"):
                r = store.run(c.rid)
                brain.calls.append(("plan" if r["phase"] == "planning" else "review", r["brain_agent"], "crash"))
            runner.pending.clear()
            ex = FakeEx(store, cfg, rng, p_fail, mem, inherited=ex.inflight)
            c = resume(store, c.rid, cfg, ex, ws, brain, **kw)
            done = False
        for g in ghosts:  # a zombie of an old instance can never act again (instance-fenced heartbeat)
            with pytest.raises(Superseded):
                g.tick()
        check(store, c.rid, cfg, seen)
        if done:
            break
    else:
        pytest.fail("did not converge")

    run = store.run(c.rid)
    ts = store.tasks(c.rid)
    status = {t["id"]: t["status"] for t in ts}
    assert set(status.values()) <= {"completed", "failed"}
    for t in ts:
        if any(status[d] == "failed" for d in json.loads(t["deps"])):
            assert t["status"] == "failed"
    merged = [tid for tid, _ in ws.log]
    assert len(merged) == len(set(merged)), "a task was merged twice (crash between merge and DB update)"
    # 0.3.0: the first time an attempt's worktree is dropped, its work is salvaged exactly when it was NOT merged
    # (failed, refused, or a stale/late result) -- merged work is never duplicated into a salvage ref.
    first = {}
    for d, why in ws.cleaned:
        first.setdefault(d, why)
    for d, why in first.items():
        assert (why is None) == (d in ws.merged_dispatches()), ("salvage", d, why)
    assert sorted(merged) == sorted(t["id"] for t in ts if t["status"] == "completed")
    # F04: persisted brain budget survives crashes; fallback after an agent-level failure
    plan_calls = [x for x in brain.calls if x[0] == "plan"]
    assert len(plan_calls) <= cfg.brain_attempts
    for (ph1, ag1, cat1), (ph2, ag2, _) in zip(brain.calls, brain.calls[1:]):
        if ph1 == ph2 and cat1 in ("network", "timeout", "quota_auth") and ag1 == "a":
            assert ag2 == "b", "planner/reviewer did not switch to the fallback AI"
    # F08: exactly one notification for the terminal state
    notes = store.db.execute("SELECT * FROM notifications WHERE run_id=?", (c.rid,)).fetchall()
    assert len(notes) == 1 and notes[0]["status"] == run["status"]
    if run["status"] == "completed":
        # success only via an explicit "done" verdict on exactly the final, fully completed task set,
        # and the delivered commit is the verified one (invariant 4)
        assert ts and brain.last == ("done", frozenset(status)) and all(v == "completed" for v in status.values())
        assert run["verified_sha"] == ws.tip()
    else:
        # every failure must be explained by a fault this test injected (P0-05: a plan crash is NOT such a fault)
        assert run["status"] == "failed" and run["reason"]
        reason = run["reason"]
        if reason.startswith("tasks failed"):
            assert p_fail or p_conflict, reason
        elif reason.startswith("final review unusable"):
            assert any(x[0] == "review" and x[2] for x in brain.calls), reason
        elif reason.startswith("planning failed"):
            # every charged attempt failed: an agent error or the coordinator dying mid-plan (both injected)
            assert sum(1 for x in plan_calls if x[2]) == cfg.brain_attempts, reason
            assert "None" not in reason, "planning failure reason lost"
        elif reason.startswith("not accepted after"):
            assert "fix" in brain.verdicts, reason
        elif reason.startswith("final verify failed"):
            assert ws.final_failed, reason
        elif reason.startswith("BLOCKED"):
            assert longest_low[1] > cfg.resource_wait_max, reason
        else:
            raise AssertionError(f"failure with no injected cause: {reason}")


@settings(deadline=None)
@given(ops=st.lists(st.tuples(st.sampled_from(list(TASK_EDGES)), st.sampled_from(list(TASK_EDGES))), max_size=30))
def test_store_rejects_illegal_transitions(ops):
    s = Store()
    rid = s.create_run("g")
    s.add_tasks(rid, [{"id": "x", "title": "x", "spec": "s", "deps": [], "agent": "a"}])
    for frm, to in ops:
        cur = s.task("x")["status"]
        try:
            s.move_task("x", frm, to)
            assert frm == cur and to in TASK_EDGES[cur]
        except Conflict:
            assert frm != cur or to not in TASK_EDGES[cur]
            assert s.task("x")["status"] == cur


@settings(deadline=None)
@given(fails=st.lists(st.booleans(), min_size=1, max_size=6))
def test_fence_and_attempt_budget(fails):
    s = Store()
    rid = s.create_run("g")
    s.add_tasks(rid, [{"id": "x", "title": "x", "spec": "s", "deps": [], "agent": "a"}])
    s.move_task("x", "pending", "ready")
    old = []
    for ok in fails:
        if s.task("x")["status"] != "ready":
            break
        did = s.start_dispatch("x")
        for o in old:  # every earlier dispatch is fenced out
            with pytest.raises(Conflict):
                s.finish_dispatch(o, True)
        s.finish_dispatch(did, not ok, "e")
        with pytest.raises(Conflict):  # settling twice is rejected
            s.finish_dispatch(did, True)
        old.append(did)
    t = s.task("x")
    assert t["attempts"] <= 3
    if t["status"] == "failed":
        assert t["attempts"] == 3


@settings(deadline=None)
@given(plan=dags(), data=st.data())
def test_plan_validation(plan, data):
    out = validate(plan, ("a",), "a")
    pos = {i: k for k, i in enumerate(topo_order(out))}
    for t in out:
        assert all(pos[d] < pos[t["id"]] for d in t["deps"])
    # any back edge closing a path makes a cycle
    with_deps = [t for t in plan if t["deps"]]
    if with_deps:
        t = data.draw(st.sampled_from(with_deps))
        d = t["deps"][0]
        bad = [dict(x, deps=x["deps"] + [t["id"]]) if x["id"] == d else x for x in plan]
        with pytest.raises(PlanError):
            validate(bad, ("a",), "a")


@given(st.dictionaries(st.text(min_size=1, max_size=5), st.integers(), max_size=4), st.text(max_size=40))
def test_extract_json_roundtrip(obj, noise):
    noise = noise.replace("{", "").replace("}", "")
    assert extract_json(f"{noise}\n```json\n{json.dumps(obj)}\n```\n{noise}") == obj
