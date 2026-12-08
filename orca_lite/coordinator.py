"""The loop: plan -> settle results -> propagate DAG -> dispatch ready -> converge (final verify + review decide).

The main loop never blocks on long work (F02): planning, review, merge-verify and final verify run as supervised
phase jobs; every tick beats a heartbeat fenced by this coordinator's instance id."""
import json
import time
import uuid
import threading
from concurrent.futures import Future
from dataclasses import dataclass, field

from .plan import PlanError, validate
from .store import Conflict

AGENT_DOWN = {"quota_auth", "permission", "network", "timeout", "spawn_failed", "nonzero", "no_change",
              "readonly_violation", "crash"}  # failures where another AI may do better


@dataclass
class Config:
    max_concurrent: int = 3
    max_attempts: int = 3
    max_review_rounds: int = 2      # fix-up rounds; the final acceptance review always runs on top
    default_agent: str = "claude"
    agents: tuple = ("claude",)
    fallbacks: dict = field(default_factory=dict)  # agent -> agent to try after an agent-level failure
    planner: str = ""               # defaults to default_agent
    reviewer: str = ""
    brain_attempts: int = 3         # per planning phase and per review round; persisted across restarts
    resource_wait_max: float = 3600  # give up (BLOCKED) after waiting this long for memory
    verified: bool = True           # False when verify = "none": a completed run is marked UNTESTED
    brain_deadline: float = 3600    # phase deadlines (observability + watchdog)
    verify_deadline: float = 3600
    task_deadline: float = 7200     # R04: a dispatch whose worker never reports is abandoned after this
    verify_cmd: str = ""            # told to every worker, so it can make the check pass before finishing


class CancelToken:
    """T01: one lock orders 'cancel' against 'start a process'. sh() checks the flag and registers the new process
    group under this lock; cancel() sets the flag and kills every registered group under/after it. So a process is
    either started before the cancel (and killed by it) or never started at all."""

    def __init__(self):
        self.lock = threading.Lock()
        self.cancelled = False
        self.pgids = set()

    def cancel(self, kill):
        """Kill (TERM, bounded wait, KILL) every process of this job; returns once they are gone."""
        with self.lock:
            self.cancelled = True
            groups = list(self.pgids)
        for pg in groups:
            kill(pg)


@dataclass
class Job(CancelToken):
    dispatch_id: str
    task_id: str
    agent: str
    prompt: str
    readonly: bool = False
    path: str = ""
    branch: str = ""

    def __post_init__(self):
        CancelToken.__init__(self)


@dataclass
class Outcome:
    dispatch_id: str
    ok: bool
    error: str = ""
    summary: str = ""
    job: Job = field(default=None, repr=False)
    kind: str = ""  # failure category (see runtime.classify) | verify | setup


class Superseded(Exception):
    """Another coordinator instance owns this run now."""


class Stopped(Exception):
    """The run was stopped by a person."""


WORKER_PROMPT = """You are one worker in an automated multi-AI build. Work ONLY in the current directory (a git worktree).
Do not run git commit/push; the system commits for you. Do not ask questions; make reasonable decisions.

OVERALL GOAL:
{goal}

YOUR TASK ({title}):
{spec}
{deps}{retry}
When finished, print a 1-3 sentence summary of what you changed as your final output."""


class ThreadRunner:
    """One daemon thread per phase job: a job abandoned at its deadline can never starve the next one (R04)."""

    def submit(self, fn, *args):
        fut = Future()

        def go():
            try:
                fut.set_result(fn(*args))
            except BaseException as e:  # noqa: BLE001
                fut.set_exception(e)
        threading.Thread(target=go, daemon=True).start()
        return fut


class PhaseTimeout(Exception):
    category = "timeout"


class _Expired:
    """Stands in for a phase job abandoned at its deadline."""

    def __init__(self, phase):
        self.e = PhaseTimeout(f"[timeout] {phase} exceeded its deadline; its processes were killed")

    def done(self):
        return True

    def result(self):
        raise self.e


COOLDOWN = {"quota_auth": 600, "spawn_failed": 600, "network": 120}  # R09: how long an AI is skipped


def _kill(pg):
    from .runtime import kill_group  # lazy: runtime imports this module
    kill_group(pg)


def _takes_token(fn):
    import inspect
    try:
        return "token" in inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return False


def chain(agent, fallbacks):
    """agent, its fallback, that one's fallback ... without repeats."""
    out = [agent]
    while fallbacks.get(out[-1]) and fallbacks[out[-1]] not in out:
        out.append(fallbacks[out[-1]])
    return out


class Coordinator:
    def __init__(self, store, rid, cfg, executor, workspace, brain, log=print, admit=None, runner=None,
                 instance=None, clock=time.time):
        self.s, self.rid, self.cfg = store, rid, cfg
        self.ex, self.ws, self.brain, self.log = executor, workspace, brain, log
        self.admit = admit or (lambda token="": (True, ""))
        self.release = getattr(admit, "release", lambda token="": None)  # R05: give in-flight reservations back
        self.runner = runner or ThreadRunner()
        self.started = {}  # R04: dispatch id -> (start time, job)
        self.down = {}  # R09: agent -> skip-until (circuit breaker after quota/auth/spawn/network failures)
        self.instance = instance or uuid.uuid4().hex[:12]
        self.clock = clock
        self.phase_job = None   # (phase, future)
        self.phase_token = None  # T01: CancelToken of the running phase attempt
        self._last_cancelled_token = None
        self.merge_job = None   # (outcome, future)
        self.queue = []         # worker outcomes waiting to be settled (merges are serialized)

    @classmethod
    def start(cls, store, goal, cfg, executor, workspace, brain, log=print, **kw):
        rid = store.create_run(goal)
        workspace.init(rid)
        c = cls(store, rid, cfg, executor, workspace, brain, log, **kw)
        store.take_over(rid, c.instance, owner=None)
        return c

    # --- helpers ---
    def _validated(self, raw, prefix):
        known = {t["id"].split(".", 1)[1] for t in self.s.tasks(self.rid)}
        tasks = validate(raw, self.cfg.agents, self.cfg.default_agent, known)
        new = {t["id"] for t in tasks}
        for t in tasks:
            t["id"] = f"{self.rid}.{prefix}{t['id']}"
            t["deps"] = [f"{self.rid}.{prefix}{d}" if d in new else f"{self.rid}.{d}" for d in t["deps"]]
        return tasks

    def _end(self, status, reason=""):
        if status == "completed" and not self.cfg.verified:
            reason = "UNTESTED: verify = none, nothing was tested"
            self.s.set_run(self.rid, untested=1)
        self.s.finish_run(self.rid, status, reason or None)
        self.log(f"[run {self.rid}] {status}" + (f": {reason}" if reason else ""))
        return True

    def _phase(self, name, deadline_s):
        now = self.clock()
        self.s.set_run(self.rid, phase=name, phase_started=now, phase_deadline=now + deadline_s)

    def _phase_done(self):
        """N01: a finished phase job leaves no deadline behind for the watchdog to act on. The phase NAME stays
        until the next phase sets its own (recovery uses it to say what the coordinator was doing)."""
        self.s.set_run(self.rid, phase_deadline=None)

    def _ended(self):
        return self.s.run(self.rid)["status"] in ("completed", "failed")

    def _ev(self, kind, detail=None, **kw):
        self.s.event(self.rid, kind, detail, phase=self.s.run(self.rid)["phase"], **kw)

    def _trip(self, agent, cat):
        if cat in COOLDOWN:
            self.down[agent] = self.clock() + COOLDOWN[cat]
            self._ev("agent_down", f"{agent} [{cat}] skipped for {COOLDOWN[cat]}s", agent=agent)

    def _healthy(self, agent):
        """First AI in agent's fallback chain that is not cooling down (agent itself if none is)."""
        for a in chain(agent, self.cfg.fallbacks):
            if self.down.get(a, 0) <= self.clock():
                return a
        return agent

    def _deadlines(self, run):
        """R04: a phase job / dispatch past its deadline is abandoned: processes killed, failed as a timeout,
        late results rejected (fence / cancelled flag)."""
        for did, (t0, job) in list(self.started.items()):
            if self.clock() - t0 > self.cfg.task_deadline:
                del self.started[did]
                t = self.s.task(job.task_id)
                job.cancel(_kill)  # T01: no new process may start; started ones are gone before we go on
                if t and t["status"] == "running" and t["current_dispatch"] == did:
                    getattr(self.ws, "kill_phase", lambda _n: None)(did)
                    self._ev("task_timeout", f"no result after {self.cfg.task_deadline:.0f}s", task_id=t["id"],
                             dispatch_id=did)
                    self._finish(Outcome(did, False, "", "", job, "timeout"), False,
                                 f"[timeout] no result after {self.cfg.task_deadline:.0f}s; processes killed", "timeout",
                                 cleanup=False)
        if not run["phase_deadline"] or self.clock() <= run["phase_deadline"]:
            return
        if self.phase_job and not self.phase_job[1].done():
            name = self.phase_job[0]
            if self.phase_token:
                self.phase_token.cancel(_kill)  # T01: before the attempt's memory hold is released
                self._last_cancelled_token = self.phase_token
            getattr(self.ws, "kill_phase", lambda _n: None)(name)
            self.phase_job = (name, _Expired(name))
            self._ev("phase_timeout", name)
        elif self.merge_job and not self.merge_job[1].done():
            o = self.merge_job[0]
            o.job.cancel(_kill)  # T01 + R04: no late process, and a late-finishing merge never moves the branch
            getattr(self.ws, "kill_phase", lambda _n: None)("merging")
            self.merge_job = (o, _Expired("merging"))
            self._ev("phase_timeout", "merging", task_id=o.job.task_id, dispatch_id=o.dispatch_id)

    def beat(self):
        """Heartbeat fenced by instance; also the point where a person's `stop` is noticed."""
        run = self.s.beat(self.rid, self.instance, self.clock())
        if run is None:
            raise Superseded(f"run {self.rid} was taken over by another coordinator")
        if run["status"] == "stopped":
            raise Stopped(run["reason"] or "stopped")
        return run

    # --- loop ---
    def run(self, poll=1.0, sleep=time.sleep, max_ticks=None):
        ticks = 0
        while not self.tick():
            ticks += 1
            if max_ticks is not None and ticks >= max_ticks:
                raise RuntimeError("tick budget exhausted")
            sleep(poll)
        return self.s.run(self.rid)["status"]

    def tick(self):
        run = self.beat()
        self._deadlines(run)
        if run["status"] == "planning":
            return self.plan(run)
        self.queue += self.ex.poll()
        self.settle()
        if self._ended():
            return True  # S02: the run ended while settling (e.g. BLOCKED waiting for merge memory)
        self.propagate()
        self.dispatch(run)
        if self._ended():
            return True  # N02: e.g. BLOCKED while waiting for memory: stop now, never keep looping
        return self.converge()

    # --- planner / reviewer (F04): persisted budget, fallback chain, never blocking the loop ---
    def _brain_step(self, phase, attempts_col, role_agent, start_call):
        """Shared driver. Returns ('wait', None) | ('result', value) | ('exhausted', last_error)."""
        run = self.s.run(self.rid)
        if self.phase_job is None:
            if run[attempts_col] >= self.cfg.brain_attempts:
                return "exhausted", run["brain_feedback"]
            ok, why = self.admit(phase)
            if not ok:
                return self._wait_resource(why)
            self._resource_ok()
            agent = self._healthy(run["brain_agent"] or role_agent)
            self.s.set_run(self.rid, **{attempts_col: run[attempts_col] + 1}, brain_agent=agent)
            self._phase(phase, self.cfg.brain_deadline)
            self._ev(f"{phase}_start", agent=agent, attempt=run[attempts_col] + 1)
            self.phase_token = CancelToken()
            self.phase_job = (phase, self.runner.submit(start_call, agent, run["brain_feedback"] or "",
                                                        self.phase_token))
            return "wait", None
        name, fut = self.phase_job
        if not fut.done():
            return "wait", None
        self.phase_job = None
        self.release(name)
        self._phase_done()
        agent = run["brain_agent"]
        try:
            value = fut.result()
        except Exception as e:  # noqa: BLE001 - BrainError or crash inside the call: a failed attempt
            cat = getattr(e, "category", "crash")
            self._trip(agent, cat)
            nxt = agent
            if cat in AGENT_DOWN:
                c = chain(role_agent, self.cfg.fallbacks)
                nxt = c[min(c.index(agent) + 1, len(c) - 1)] if agent in c else agent
            self.s.set_run(self.rid, brain_feedback=str(e)[:1000], brain_agent=nxt)
            self._ev(f"{phase}_failed", str(e), agent=agent)
            self.log(f"[{phase}] {agent} failed: {str(e)[:160]}" + (f"; next try {nxt}" if nxt != agent else ""))
            return "wait", None
        return "result", value

    def _brain_reset(self):
        self.s.set_run(self.rid, brain_agent=None, brain_feedback=None)

    def plan(self, run):
        tok = _takes_token(self.brain.plan)
        state, value = self._brain_step("planning", "plan_attempts", self.cfg.planner or self.cfg.default_agent,
                                        lambda agent, fb, t: self.brain.plan(run["goal"], agent, fb, **({"token": t} if tok else {})))
        if state == "wait":
            return self._ended()
        if state == "exhausted":
            return self._end("failed", f"planning failed after {self.cfg.brain_attempts} attempts: {value}")
        try:
            tasks = self._validated(value, "")
        except PlanError as e:
            self.s.set_run(self.rid, brain_feedback=str(e))
            return False
        self._brain_reset()
        self.s.add_tasks(self.rid, tasks, status="running", phase="executing")  # atomic: tasks + phase change
        self._ev("planned", f"{len(tasks)} tasks")
        self.log(f"[run {self.rid}] planned {len(tasks)} tasks")
        return False

    # --- worker results ---
    def settle(self):
        if self.merge_job:
            o, fut = self.merge_job
            if not fut.done():
                return
            self.merge_job = None
            self.release("merge")
            kind = "verify"
            try:
                ok, err, sha = fut.result()
            except Exception as e:  # noqa: BLE001 - git failure / timeout during merge: a failed attempt
                ok, err, sha, kind = False, f"merge error: {e}", None, getattr(e, "category", "verify")
            if ok and sha:
                self.s.set_run(self.rid, verified_sha=sha)
            if ok and err:
                self._ev("integ_restored", err)
            self._finish(o, ok, "" if ok else err, "" if ok else kind)
            self.s.set_run(self.rid, phase="executing", phase_deadline=None)
        while self.queue and not self.merge_job:
            o = self.queue.pop(0)
            self.started.pop(o.dispatch_id, None)
            t = self.s.task(o.job.task_id)
            if t is not None and t["status"] == "running" and t["current_dispatch"] == o.dispatch_id:
                self.release(f"task:{t['id']}")  # the worker is done: give its memory back BEFORE asking for the
                # merge's (holding both at once deadlocks when only one heavy job fits)
            if t is None or t["status"] != "running" or t["current_dispatch"] != o.dispatch_id:
                self.log(f"  drop stale result {o.dispatch_id}")  # fence: never merge stale work
                self._ev("stale_result", task_id=o.job.task_id, dispatch_id=o.dispatch_id)
                self.ws.cleanup(o.job, salvage="stale result (attempt superseded or timed out)")
                continue
            if not o.ok or o.job.readonly:
                self._finish(o, o.ok, o.error, o.kind)
                continue
            ok, why = self.admit("merge")  # R05: merge-verify runs the test suite: a heavy process too
            if not ok:
                self.queue.insert(0, o)
                self._wait_resource(why)
                return
            self._resource_ok()
            self._phase("merging", self.cfg.verify_deadline)
            self.merge_job = (o, self.runner.submit(self.ws.merge, o.job))

    def _finish(self, o, ok, err, kind, cleanup=True):
        t = self.s.task(o.job.task_id)
        self.release(f"task:{t['id']}")
        if cleanup:  # a timed-out job's worktree is removed when its (stale) result finally arrives
            self.ws.cleanup(o.job, salvage=None if ok else f"[{kind}] {(err or '').strip()[:300]}")
        if not ok:
            self._trip(t["agent"], kind)
        # switch AI on an agent-level failure, or before the last attempt whatever went wrong
        last_try_next = t["attempts"] == self.cfg.max_attempts - 1
        nxt = self.cfg.fallbacks.get(t["agent"]) if not ok and (kind in AGENT_DOWN or last_try_next) else None
        to = self.s.finish_dispatch(o.dispatch_id, ok, err[-2000:] if err else None, o.summary[-2000:],
                                    self.cfg.max_attempts, nxt)
        self._ev("task_" + to, None if ok else f"[{kind}] {(err or '')[:500]}", task_id=t["id"],
                 dispatch_id=o.dispatch_id, agent=t["agent"], attempt=t["attempts"])
        if nxt and to == "ready":
            self._ev("fallback", f"{t['agent']} -> {nxt}", task_id=t["id"])
        self.log(f"  {t['id']} -> {to}" + ("" if ok else f" ([{kind}] {(err or '').strip()[:120]})")
                 + (f", switching to {nxt}" if nxt and to == "ready" else ""))

    def propagate(self):
        changed = True
        while changed:
            changed = False
            status = {t["id"]: t["status"] for t in self.s.tasks(self.rid)}
            for t in self.s.tasks(self.rid, "pending"):
                deps = json.loads(t["deps"])
                bad = [d for d in deps if status[d] == "failed"]
                if bad:
                    self.s.move_task(t["id"], "pending", "failed", last_error=f"dependency {bad[0]} failed")
                    self._ev("task_failed", f"dependency {bad[0]} failed", task_id=t["id"])
                    changed = True
                elif all(status[d] == "completed" for d in deps):
                    self.s.move_task(t["id"], "pending", "ready")
                    changed = True

    # --- resources (F06) ---
    def _wait_resource(self, why):
        run = self.s.run(self.rid)
        since = run["resource_wait_since"]
        if since is None:
            self.s.set_run(self.rid, resource_wait_since=self.clock())
            self._ev("wait_resource", why)
            self.log(f"  WAIT_RESOURCE: {why}")
        elif self.clock() - since > self.cfg.resource_wait_max:
            self._end("failed", f"BLOCKED: waited {self.clock() - since:.0f}s for resources ({why})")
        return "wait", None

    def _resource_ok(self):
        if self.s.run(self.rid)["resource_wait_since"] is not None:
            self.s.set_run(self.rid, resource_wait_since=None)
            self._ev("resource_ok")

    def dispatch(self, run):
        if self._ended():
            return  # S02: never trust the tick's snapshot: a terminal run dispatches nothing
        slots = self.cfg.max_concurrent - self.s.running_dispatches(self.rid)
        for t in self.s.tasks(self.rid, "ready")[:max(slots, 0)]:
            ok, why = self.admit(f"task:{t['id']}")  # re-checked before EVERY start; never forced when short
            if not ok:
                self._wait_resource(why)
                return
            self._resource_ok()
            agent = self._healthy(t["agent"])
            if agent != t["agent"]:  # R09: don't burn an attempt on an AI known to be down
                self.s.db.execute("UPDATE tasks SET agent=? WHERE id=? AND status='ready'", (agent, t["id"]))
                self._ev("routed", f"{t['agent']} is down -> {agent}", task_id=t["id"])
                t = self.s.task(t["id"])
            try:
                did = self.s.start_dispatch(t["id"])
            except Conflict:
                self.release(f"task:{t['id']}")
                return  # the run ended meanwhile (another process / a person): dispatch nothing more
            done = [self.s.task(d) for d in json.loads(t["deps"])]
            deps = "".join(f"\nDone before you ({d['title']}): {d['result'] or ''}" for d in done)
            retry = f"\n\nPREVIOUS ATTEMPT FAILED, fix this:\n{t['last_error']}" if t["last_error"] else ""
            prompt = WORKER_PROMPT.format(goal=run["goal"], title=t["title"], spec=t["spec"],
                                          deps=deps and "\n" + deps, retry=retry)
            if self.cfg.verify_cmd:
                prompt += (f"\nYour work is accepted only if `{self.cfg.verify_cmd}` passes in this directory "
                           "(and again after merging with the other tasks). Run it before you finish.")
            job = Job(did, t["id"], t["agent"], prompt, bool(t["readonly"]))
            try:
                self.ws.prepare(job)
            except Exception as e:  # noqa: BLE001 - workspace failure is a dispatch failure
                self._finish(Outcome(did, False, f"workspace: {e}", "", job, "crash"), False, f"workspace: {e}", "crash")
                continue
            self.started[did] = (self.clock(), job)
            self._ev("dispatch", task_id=t["id"], dispatch_id=did, agent=t["agent"], attempt=t["attempts"] + 1)
            self.log(f"  dispatch {t['id']} -> {t['agent']} (attempt {t['attempts'] + 1})")
            self.ex.submit(job)

    # --- acceptance ---
    def converge(self):
        if self.queue or self.merge_job:
            return False
        ts = self.s.tasks(self.rid)
        if not ts:
            return self._end("failed", "no tasks")
        if any(t["status"] in ("pending", "ready", "running") for t in ts):
            return False
        failed = [t["id"] for t in ts if t["status"] == "failed"]
        if failed:
            return self._end("failed", f"tasks failed: {', '.join(failed)}")
        run = self.s.run(self.rid)
        # invariant 4: the delivered commit itself must have passed verify
        if self.cfg.verified and run["verified_sha"] != self.ws.tip():
            return self._final_verify()
        state, value = self._brain_step(
            "reviewing", "review_attempts", self.cfg.reviewer or self.cfg.default_agent,
            lambda agent, fb, t: self.brain.review(run["goal"], ts, self.ws.summary(), agent, fb,
                                                   **({"token": t} if _takes_token(self.brain.review) else {})))
        if state == "wait":
            return self.s.run(self.rid)["status"] in ("completed", "failed")
        if state == "exhausted":
            return self._end("failed", f"final review unusable after {self.cfg.brain_attempts} attempts: {value}")
        verdict, more = value
        self._ev("review_verdict", verdict)
        if verdict == "done":
            return self._end("completed")
        if run["review_round"] >= self.cfg.max_review_rounds:
            return self._end("failed", f"not accepted after {run['review_round']} fix rounds")
        rnd = run["review_round"] + 1
        try:
            tasks = self._validated(more, f"r{rnd}-")
        except PlanError as e:
            return self._end("failed", f"review produced invalid tasks: {e}")
        self._brain_reset()
        self.s.add_tasks(self.rid, tasks, review_round=rnd, review_attempts=0, phase="executing")
        self._ev("fix_round", f"round {rnd}: {len(tasks)} tasks")
        self.log(f"[review {rnd}] {len(tasks)} follow-up tasks")
        return False

    def _final_verify(self):
        if self.phase_job is None:
            ok, why = self.admit("final-verify")  # R05
            if not ok:
                self._wait_resource(why)
                return self.s.run(self.rid)["status"] == "failed"
            self._resource_ok()
            self._phase("final-verify", self.cfg.verify_deadline)
            self.phase_token = CancelToken()
            fv = self.ws.final_verify
            self.phase_job = ("final-verify", self.runner.submit(
                (lambda: fv(token=self.phase_token)) if _takes_token(fv) else fv))
            return False
        name, fut = self.phase_job
        if name != "final-verify" or not fut.done():
            return False
        self.phase_job = None
        self.release("final-verify")
        self._phase_done()
        try:
            ok, err, sha = fut.result()
        except Exception as e:  # noqa: BLE001
            ok, err, sha = False, f"final verify error: {e}", None
        if not ok:
            return self._end("failed", f"final verify failed on delivered commit: {err[:500]}")
        self.s.set_run(self.rid, verified_sha=sha)
        return False


def resume(store, rid, cfg, executor, workspace, brain, log=print, recovery_id=None, owner=None, **kw):
    """Take over a run (caller holds its flock). Returns the coordinator, or raises ValueError for a stale claim."""
    c = Coordinator(store, rid, cfg, executor, workspace, brain, log, **kw)
    err = store.take_over(rid, c.instance, owner, recovery_id)
    if err:
        raise ValueError(err)
    prev = store.run(rid)
    if prev["phase"] in ("planning", "reviewing", "final-verify", "merging"):
        # the attempt that was running is charged (restarts never reset budgets) and its cause is kept
        note = f"coordinator died during {prev['phase']}"
        if prev["phase"] in ("planning", "reviewing"):
            store.set_run(rid, brain_feedback=note)
        store.event(rid, "phase_interrupted", note)
    workspace.init(rid)  # also kills processes orphaned by the previous instance
    store.abandon_running(rid, workspace.merged_dispatches())
    status = "running" if store.tasks(rid) else "planning"  # tasks are stored atomically with leaving planning
    # R03: never write the status back unconditionally: a stop that landed during init must stick
    cur = store.db.execute("UPDATE runs SET status=?, reason=NULL, phase=?, phase_deadline=NULL, "
                           "resource_wait_since=NULL "
                           "WHERE id=? AND instance=? AND status IN ('planning','running')",
                           (status, "executing" if status == "running" else "planning", rid, c.instance))
    store.event(rid, "resumed" if cur.rowcount else "resume_ignored", f"as {status}")
    return c
