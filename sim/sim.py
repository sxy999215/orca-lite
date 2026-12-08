"""Black-box simulation of orca-lite 0.2.0 through its real CLI. Usage: python3 sim.py [scenario ...]"""
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
PKG = os.environ.get("ORCA_PKG", os.path.dirname(HERE))
BASE = "/tmp/orca-sim"
ENV = {**os.environ, "PYTHONPATH": PKG, "ORCA_LITE_STATE": os.path.join(BASE, "machine")}
RESULTS = []
sys.path.insert(0, PKG)
os.environ.setdefault("ORCA_LITE_HOME", os.path.join(BASE, "state-home"))
ENV["ORCA_LITE_HOME"] = os.environ["ORCA_LITE_HOME"]
from orca_lite.runtime import state_root  # noqa: E402


def sh(*a, cwd=None, env=None, check=True):
    r = subprocess.run(a, cwd=cwd, env=env or ENV, capture_output=True, text=True)
    if check and r.returncode:
        raise RuntimeError(f"{a}: {r.stdout}{r.stderr}")
    return r.stdout.strip()


def setup(name, tasks, review="done", run_cfg=None, plan_hang=False, fallbacks=None, extra_env=None, repo_name="repo"):
    d = os.path.join(BASE, name)
    shutil.rmtree(d, ignore_errors=True)
    repo, state = os.path.join(d, repo_name), os.path.join(d, "state")
    os.makedirs(repo)
    sh("git", "init", "-q", "-b", "main", cwd=repo)
    open(os.path.join(repo, "README"), "w").write("x\n")
    sh("git", "add", ".", cwd=repo)
    sh("git", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "init", cwd=repo)
    shutil.rmtree(state_root(repo), ignore_errors=True)  # external state is keyed by repo path: start clean
    plan = os.path.join(d, "plan.json")
    json.dump({"tasks": tasks}, open(plan, "w"))
    rc = {"max_concurrent": 3, "agent_timeout": 4, "verify": "! grep -rq BAD --include=*.txt .",
          "on_finish": f"echo {{status}} >> {d}/notified", "min_free_mb": 0, "agent_mem_mb": 0,
          "admission_spacing": 0, "claim_ttl": 30, "stale_after": 60, **(run_cfg or {})}
    fallbacks = {"agy": "claude"} if fallbacks is None else fallbacks
    extra = "".join(f', {k} = "{v}"' for k, v in (extra_env or {}).items())

    def agent(n, fb):
        env = f'{{ AGENT_NAME = "{n}", SIM_STATE = "{state}", SIM_PLAN = "{plan}", SIM_REVIEW = "{review}"' + \
              (', SIM_PLAN_HANG = "1"' if plan_hang else "") + extra + " }"
        return f'[agents.{n}]\ncmd = ["{sys.executable}", "{HERE}/sim_agent.py", "{{prompt}}"]\nenv = {env}\n' + \
               (f'fallback = "{fb}"\n' if fb else "")
    cfg = "[run]\n" + "".join(f"{k} = {json.dumps(v)}\n" for k, v in rc.items()) + \
          '[roles]\nplanner = "claude"\nworker = "agy"\nreviewer = "claude"\n' + \
          agent("agy", fallbacks.get("agy")) + agent("claude", fallbacks.get("claude"))
    open(os.path.join(repo, "orca-lite.toml"), "w").write(cfg)
    return d, repo, state


def start(repo, goal="sim goal"):
    log = open(os.path.join(os.path.dirname(repo), "coord.log"), "w")
    return subprocess.Popen([sys.executable, "-m", "orca_lite", "--repo", repo, "run", goal], env=ENV,
                            stdout=log, stderr=subprocess.STDOUT, start_new_session=True)


def db(repo):
    c = sqlite3.connect(os.path.join(state_root(repo), "state.db"))
    c.row_factory = sqlite3.Row
    return c


def run_row(repo):
    return db(repo).execute("SELECT * FROM runs ORDER BY created_at DESC").fetchone()


def tasks(repo):
    return {r["id"].split(".", 1)[1]: r for r in db(repo).execute("SELECT * FROM tasks ORDER BY seq")}


def wait(pred, timeout=60, step=0.2):
    end = time.time() + timeout
    while time.time() < end:
        try:
            if pred():
                return True
        except Exception:  # noqa: BLE001
            pass
        time.sleep(step)
    return False


def finished(repo):
    r = run_row(repo)
    return r is not None and r["status"] in ("completed", "failed")


def files(repo, rid):
    return set(sh("git", "ls-tree", "--name-only", f"orca-lite/{rid}", cwd=repo).split())


def show(repo, rid, f):
    return sh("git", "show", f"orca-lite/{rid}:{f}", cwd=repo)


def merges_per_task(repo, rid):
    out = sh("git", "log", "--format=%s", f"orca-lite/{rid}", cwd=repo)
    c = {}
    for line in out.splitlines():
        if line.startswith("merge "):
            k = line.split()[1].split(".", 1)[1]
            c[k] = c.get(k, 0) + 1
    return c


def events(state):
    p = os.path.join(state, "events.log")
    return [line.split(maxsplit=4) for line in open(p)] if os.path.exists(p) else []


def alive(pid):
    try:
        os.kill(pid, 0)
        with open(f"/proc/{pid}/stat") as f:
            return f.read().rsplit(")", 1)[1].split()[0] != "Z"
    except (ProcessLookupError, FileNotFoundError):
        return False


def owner_alive(repo):
    r = run_row(repo)
    try:
        return bool(r and r["owner"]) and alive(int(r["owner"].split()[0]))
    except ValueError:
        return False


def agent_pids_alive(state):
    starts = {int(e[1]) for e in events(state) if e[3] == "start"}
    return [p for p in starts if alive(p)]


def watchdog(repo, env=None):
    return sh(sys.executable, "-m", "orca_lite", "--repo", repo, "watchdog", env=env or ENV, check=False)


def check(scn, name, ok, detail=""):
    RESULTS.append((scn, name, bool(ok), detail))
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f" -- {detail}" if detail and not ok else ""))


# ---------------- scenarios ----------------

def s1_multi_ai_handoff():
    """Split + deps + parallel + Gemini(agy)->Claude handoff + reviewer-requested fix."""
    d, repo, st = setup("s1", [
        {"id": "base", "title": "base", "spec": "WRITE base.txt b", "deps": [], "agent": "agy"},
        {"id": "api", "title": "api", "spec": "SLOW 1 FILE_FROM_DEP WRITE api.txt a", "deps": ["base"], "agent": "claude"},
        {"id": "ui", "title": "ui", "spec": "SLOW 1 FILE_FROM_DEP WRITE ui.txt u", "deps": ["base"], "agent": "agy"},
    ], review="fix-once")
    p = start(repo)
    p.wait(60)
    r = run_row(repo)
    check("S1", "run completed", r["status"] == "completed", r["reason"])
    f = files(repo, r["id"])
    check("S1", "all outputs incl. reviewer fix merged", {"base.txt", "api.txt", "ui.txt", "polish.txt"} <= f, f)
    ev = events(st)
    starts = {e[4].strip(): (float(e[0]), e[3]) for e in ev if e[3] == "start"}
    ends = {e[4].strip(): float(e[0]) for e in ev if e[3] == "end"}
    check("S1", "deps respected (api/ui start after base ends)",
          starts["api"][0] >= ends["base"] and starts["ui"][0] >= ends["base"])
    check("S1", "api & ui ran in parallel", starts["ui"][0] < ends["api"] and starts["api"][0] < ends["ui"])
    who = {e[4].strip(): e[2] for e in ev if e[3] == "start"}
    check("S1", "per-task agent honoured (api=claude, ui=agy)", who["api"] == "claude" and who["ui"] == "agy", who)
    check("S1", "review ran twice (fix round + final acceptance)",
          len([e for e in ev if e[3] == "review"]) == 2)
    check("S1", "notified", open(f"{d}/notified").read().split() == ["completed"])


def s2_permission_stuck():
    """agy hangs on a prompt / is refused and exits 0 -> timeout or no-change -> fallback to claude."""
    d, repo, st = setup("s2", [
        {"id": "hang", "title": "hang", "spec": "HANG_ON agy WRITE h.txt x", "deps": []},
        {"id": "deny", "title": "deny", "spec": "NOCHANGE_ON agy WRITE n.txt y", "deps": []},
    ])
    t0 = time.time()
    p = start(repo)
    p.wait(90)
    r = run_row(repo)
    check("S2", "run completed despite stuck/refused agent", r["status"] == "completed", r["reason"])
    t = tasks(repo)
    check("S2", "both switched to fallback claude on attempt 2",
          t["hang"]["agent"] == "claude" and t["deny"]["agent"] == "claude"
          and t["hang"]["attempts"] == 2 and t["deny"]["attempts"] == 2,
          {k: (v["agent"], v["attempts"]) for k, v in t.items()})
    check("S2", "hung agent was killed (no leftover process)", not agent_pids_alive(st), agent_pids_alive(st))
    check("S2", "stall bounded by agent_timeout", time.time() - t0 < 30, f"{time.time() - t0:.1f}s")


def s3_conflict():
    d, repo, st = setup("s3", [
        {"id": "a", "title": "a", "spec": "SLOW 1 WRITE shared.txt from-a", "deps": []},
        {"id": "b", "title": "b", "spec": "SLOW 1 WRITE shared.txt from-b", "deps": []},
    ])
    p = start(repo)
    p.wait(60)
    r = run_row(repo)
    check("S3", "run completed after merge conflict", r["status"] == "completed", r["reason"])
    content = show(repo, r["id"], "shared.txt").split()
    check("S3", "both sides' work survived", sorted(content) == ["from-a", "from-b"], content)
    t = tasks(repo)
    check("S3", "conflict cost exactly one retry", sorted(x["attempts"] for x in t.values()) == [1, 2])
    check("S3", "user's main checkout untouched", sh("git", "status", "--porcelain", cwd=repo) == "?? orca-lite.toml")


def s4_fake_completion():
    d, repo, st = setup("s4", [
        {"id": "sneaky", "title": "sneaky", "spec": "BREAK_ONCE WRITE ok.txt ok", "deps": []},
    ])
    p = start(repo)
    p.wait(60)
    r = run_row(repo)
    check("S4", "broken output reworked, run completed", r["status"] == "completed", r["reason"])
    check("S4", "broken file never reached result branch", "broken.txt" not in files(repo, r["id"]))
    check("S4", "rework took 2 attempts", tasks(repo)["sneaky"]["attempts"] == 2)

    d, repo, st = setup("s4b", [{"id": "x", "title": "x", "spec": "WRITE x.txt 1", "deps": []}], review="garbage")
    p = start(repo)
    p.wait(60)
    r = run_row(repo)
    check("S4b", "reviewer unusable -> FAILED, not completed", r["status"] == "failed", r["status"])
    check("S4b", "reason recorded", r["reason"] and "review" in r["reason"], r["reason"])
    check("S4b", "failure notified", open(f"{d}/notified").read().split() == ["failed"])


def s5_crash_and_watchdog():
    d, repo, st = setup("s5", [
        {"id": f"t{i}", "title": f"t{i}", "spec": f"SLOW 3 WRITE t{i}.txt {i}", "deps": []} for i in range(3)
    ] + [{"id": "after", "title": "after", "spec": "WRITE after.txt z", "deps": ["t0"]}])
    p = start(repo)
    wait(lambda: len([e for e in events(st) if e[3] == "start"]) >= 3, 30)
    os.killpg(p.pid, signal.SIGKILL)  # coordinator dies; agents are in their own sessions
    p.wait()
    orphans = agent_pids_alive(st)
    check("S5", "agents outlive coordinator (orphans exist before watchdog)", len(orphans) == 3, orphans)
    out = watchdog(repo)
    check("S5", "watchdog detects dead coordinator and resumes", "resumed" in out, out)
    check("S5", "orphan agents killed by recovery", wait(lambda: not any(alive(x) for x in orphans), 10))
    ok = wait(lambda: finished(repo), 60)
    r = run_row(repo)
    check("S5", "run completed after crash", ok and r["status"] == "completed", dict(r))
    m = merges_per_task(repo, r["id"])
    check("S5", "no task merged twice", all(v == 1 for v in m.values()) and len(m) == 4, m)
    check("S5", "watchdog quiet once finished", watchdog(repo).strip() == "", "")


def s5b_crash_right_after_merge():
    """Kill exactly between git merge commit and DB update (worst case for duplicate work)."""
    d, repo, st = setup("s5b", [{"id": "only", "title": "only", "spec": "WRITE only.txt 1", "deps": []}])
    p = start(repo)
    # poll the integration branch for the merge commit, then kill before the DB settles (race: may be too late)
    def merged():
        r = run_row(repo)
        return r and "merge" in sh("git", "log", "-1", "--format=%s", f"orca-lite/{r['id']}", cwd=repo, check=False)
    wait(merged, 30, 0.01)
    os.killpg(p.pid, signal.SIGKILL)
    p.wait()
    r = run_row(repo)
    t = tasks(repo)["only"]
    print(f"    (killed with task status={t['status']}, run={r['status']})")
    watchdog(repo)
    wait(lambda: finished(repo), 60)
    r = run_row(repo)
    check("S5b", "completed", r["status"] == "completed", dict(r))
    check("S5b", "merged once, not redone", merges_per_task(repo, r["id"]) == {"only": 1}
          and tasks(repo)["only"]["attempts"] == 1, (merges_per_task(repo, r["id"]), tasks(repo)["only"]["attempts"]))


def s6_admission_spacing():
    """Heavy starts are spaced machine-wide so MemAvailable reflects the previous start."""
    d, repo, st = setup("s6", [
        {"id": f"m{i}", "title": f"m{i}", "spec": f"SLOW 1 WRITE m{i}.txt {i}", "deps": []} for i in range(3)
    ], run_cfg={"admission_spacing": 2})
    p = start(repo)
    p.wait(90)
    r = run_row(repo)
    check("S6", "completed with spaced starts", r["status"] == "completed", r["reason"])
    starts = sorted(float(e[0]) for e in events(st) if e[3] == "start" and e[4].strip().startswith("m"))
    gaps = [b - a for a, b in zip(starts, starts[1:])]
    check("S6", "every heavy start >= spacing apart", all(g >= 1.9 for g in gaps), gaps)


def s6b_no_memory():
    """No memory at all: never force-start an agent; WAIT_RESOURCE, then BLOCKED + notification."""
    d, repo, st = setup("s6b", [{"id": "m", "title": "m", "spec": "WRITE m.txt 1", "deps": []}],
                        run_cfg={"agent_mem_mb": 10 ** 9, "resource_wait_max": 4})
    p = start(repo)
    p.wait(60)
    r = run_row(repo)
    check("S6b", "BLOCKED failure after resource wait", r["status"] == "failed" and "BLOCKED" in (r["reason"] or ""),
          dict(r))
    check("S6b", "no AI was ever started", not events(st))
    check("S6b", "WAIT_RESOURCE visible in events",
          db(repo).execute("SELECT COUNT(*) FROM events WHERE kind='wait_resource'").fetchone()[0] >= 1)
    check("S6b", "failure notified", open(f"{d}/notified").read().split() == ["failed"])


def s7_reboot():
    d, repo, st = setup("s7", [
        {"id": f"r{i}", "title": f"r{i}", "spec": f"SLOW 3 WRITE r{i}.txt {i}", "deps": []} for i in range(2)])
    p = start(repo)
    wait(lambda: len([e for e in events(st) if e[3] == "start"]) >= 2, 30)
    rid = run_row(repo)["id"]
    for pid in agent_pids_alive(st):  # power loss: everything dies
        os.killpg(os.getpgid(pid), signal.SIGKILL)
    os.killpg(p.pid, signal.SIGKILL)
    p.wait()
    # after reboot pids get reused: point the leftover pidfiles at a live innocent process
    innocent = subprocess.Popen(["sleep", "60"], start_new_session=True)
    pdir = os.path.join(state_root(repo), rid, "pids")
    for f in os.listdir(pdir):
        open(os.path.join(pdir, f), "w").write(f"{innocent.pid} 12345")
    out = watchdog(repo)
    check("S7", "watchdog resumes after reboot", "resumed" in out, out)
    ok = wait(lambda: finished(repo), 60)
    check("S7", "run completed", ok and run_row(repo)["status"] == "completed", dict(run_row(repo)))
    check("S7", "reused pid not killed", alive(innocent.pid))
    innocent.kill()


def s8_hung_coordinator():
    """Coordinator alive but frozen (e.g. stuck syscall / deadlock): can the watchdog tell?"""
    d, repo, st = setup("s8", [{"id": "z", "title": "z", "spec": "SLOW 2 WRITE z.txt 1", "deps": []}],
                        run_cfg={"stale_after": 2})
    p = start(repo)
    wait(lambda: events(st), 30)
    os.kill(p.pid, signal.SIGSTOP)  # freeze only the coordinator; its agent keeps running
    time.sleep(3)
    out = watchdog(repo)
    check("S8", "watchdog kills frozen coordinator and resumes", "killed-hung" in out and "resumed" in out,
          f"watchdog output: {out!r}")
    p.wait(10)
    ok = wait(lambda: finished(repo), 60)
    check("S8", "run completed after hang", ok and run_row(repo)["status"] == "completed", dict(run_row(repo)))


def s9_resume_crash_loop():
    """The resumed coordinator itself crashes during startup (e.g. git broken / disk full) every time."""
    d, repo, st = setup("s9", [{"id": "z", "title": "z", "spec": "SLOW 3 WRITE z.txt 1", "deps": []}],
                        run_cfg={"claim_ttl": 2})
    p = start(repo)
    wait(lambda: events(st), 30)
    os.killpg(p.pid, signal.SIGKILL)
    p.wait()
    fake = os.path.join(d, "badbin")
    os.makedirs(fake)
    open(os.path.join(fake, "git"), "w").write("#!/bin/sh\necho 'fatal: disk full' >&2; exit 128\n")
    os.chmod(os.path.join(fake, "git"), 0o755)
    env = {**ENV, "PATH": f"{fake}:{os.environ['PATH']}"}
    for _ in range(9):  # cron ticks; each spawned coordinator dies at startup and never takes over
        watchdog(repo, env)
        wait(lambda: False, 2.5)
    r = run_row(repo)
    check("S9", "watchdog eventually gives up and notifies", r["status"] == "failed" and os.path.exists(f"{d}/notified"),
          f"status={r['status']} resumes={r['resumes']} notified_file={os.path.exists(f'{d}/notified')}")


def s10_planner_hang():
    d, repo, st = setup("s10", [{"id": "z", "title": "z", "spec": "WRITE z.txt 1", "deps": []}], plan_hang=True,
                        run_cfg={"agent_timeout": 2})
    t0 = time.time()
    p = start(repo)
    p.wait(60)
    r = run_row(repo)
    check("S10", "hung planner -> failed with reason (bounded)", r["status"] == "failed" and "planning" in (r["reason"] or ""),
          dict(r))
    check("S10", "bounded by 3 x agent_timeout", time.time() - t0 < 15, f"{time.time() - t0:.1f}s")
    check("S10", "failure notified", os.path.exists(f"{d}/notified"))


def s11_long_phase_keeps_heartbeat():
    """T02: a legitimately long planner call must not look like a hung coordinator."""
    d, repo, st = setup("s11", [{"id": "z", "title": "z", "spec": "WRITE z.txt 1", "deps": []}],
                        run_cfg={"stale_after": 2, "agent_timeout": 15}, extra_env={"SIM_PLAN_SLOW": "6"})
    p = start(repo)
    outs = []
    for _ in range(3):
        wait(lambda: False, 2)
        outs.append(watchdog(repo))
    p.wait(60)
    r = run_row(repo)
    check("S11", "watchdog never killed the busy coordinator", not any("killed" in o or "resumed" in o for o in outs), outs)
    check("S11", "run completed by the original coordinator", r["status"] == "completed" and r["resumes"] == 0, dict(r))


def s12_concurrent_watchdogs():
    """T05: three watchdogs fire at once after a crash -> exactly one recovery, budget charged once."""
    d, repo, st = setup("s12", [{"id": f"c{i}", "title": f"c{i}", "spec": f"SLOW 2 WRITE c{i}.txt {i}", "deps": []}
                                for i in range(2)])
    p = start(repo)
    wait(lambda: len([e for e in events(st) if e[3] == "start"]) >= 2, 30)
    os.killpg(p.pid, signal.SIGKILL)
    p.wait()
    procs = [subprocess.Popen([sys.executable, "-m", "orca_lite", "--repo", repo, "watchdog"], env=ENV,
                              stdout=subprocess.PIPE, text=True) for _ in range(3)]
    outs = [x.communicate()[0] for x in procs]
    check("S12", "exactly one watchdog resumed", sum("resumed" in o for o in outs) == 1, outs)
    ok = wait(lambda: finished(repo), 60)
    r = run_row(repo)
    check("S12", "completed, budget charged once", ok and r["status"] == "completed" and r["resumes"] == 1, dict(r))
    check("S12", "no double merge", all(v == 1 for v in merges_per_task(repo, r["id"]).values()))


def s13_readonly_violation():
    """T09: a read-only task whose AI writes files is rejected; nothing reaches the result branch."""
    d, repo, st = setup("s13", [{"id": "audit", "title": "audit", "spec": "WRITE sneaky.txt x", "deps": [],
                                 "readonly": True}])
    p = start(repo)
    p.wait(60)
    r = run_row(repo)
    check("S13", "run failed (task kept violating read-only)", r["status"] == "failed", dict(r))
    viol = db(repo).execute("SELECT COUNT(*) FROM events WHERE (kind='task_ready' OR kind='task_failed') "
                            "AND detail LIKE '%readonly_violation%'").fetchone()[0]
    check("S13", "violation recorded", viol >= 1)
    check("S13", "nothing merged", "sneaky.txt" not in files(repo, r["id"]) and not merges_per_task(repo, r["id"]))


def s14_stop():
    """T13: a person stops a run: agents die, the watchdog never revives it."""
    d, repo, st = setup("s14", [{"id": "z", "title": "z", "spec": "SLOW 30 WRITE z.txt 1", "deps": []}])
    p = start(repo)
    wait(lambda: events(st), 30)
    rid = run_row(repo)["id"]
    agents = agent_pids_alive(st)
    sh(sys.executable, "-m", "orca_lite", "--repo", repo, "stop", rid)
    p.wait(20)
    check("S14", "coordinator exited", p.returncode is not None)
    check("S14", "agents stopped", wait(lambda: not any(alive(x) for x in agents), 10), agents)
    out = watchdog(repo)
    check("S14", "watchdog leaves a stopped run alone", run_row(repo)["status"] == "stopped" and "resumed" not in out, out)


def s15_all_roles_fallback():
    """T07: claude (planner + reviewer + one worker task) is down -> agy takes over every role."""
    d, repo, st = setup("s15", [
        {"id": "a", "title": "a", "spec": "WRITE a.txt 1", "deps": [], "agent": "claude"},
        {"id": "b", "title": "b", "spec": "WRITE b.txt 2", "deps": [], "agent": "agy"},
    ], fallbacks={"claude": "agy"}, extra_env={"SIM_DOWN": "claude"})
    p = start(repo)
    p.wait(60)
    r = run_row(repo)
    check("S15", "run completed with primary AI down", r["status"] == "completed", dict(r))
    ev = events(st)
    who = {e[3] + ":" + (e[4].strip() if len(e) > 4 else ""): e[2] for e in ev if e[3] in ("plan", "review", "start")}
    check("S15", "planner, worker and reviewer all served by agy",
          who.get("plan:") == "agy" and who.get("start:a") == "agy" and who.get("review:done") == "agy", who)


def s16_all_ais_down():
    """T07: every AI down -> clear failure, bounded, notified."""
    d, repo, st = setup("s16", [{"id": "a", "title": "a", "spec": "WRITE a.txt 1", "deps": []}],
                        fallbacks={"claude": "agy"}, extra_env={"SIM_DOWN": "claude,agy"})
    p = start(repo)
    p.wait(60)
    r = run_row(repo)
    check("S16", "failed with planning reason", r["status"] == "failed" and "planning failed" in (r["reason"] or "")
          and "quota_auth" in r["reason"], dict(r))
    check("S16", "failure notified", open(f"{d}/notified").read().split() == ["failed"])


def s17_two_runs_share_machine_budget():
    """T08: two runs in two repos at once share one machine ledger; memory fits ONE agent at a time."""
    def mem_mb():
        for line in open("/proc/meminfo"):
            if line.startswith("MemAvailable:"):
                return int(line.split()[1]) // 1024
    need = int(mem_mb() * 0.6)  # a second concurrent agent would not fit
    runs = []
    for n in ("s17a", "s17b"):
        d, repo, st = setup(n, [{"id": f"{n}t{i}", "title": f"{n}t{i}", "spec": f"SLOW 2 WRITE {n}{i}.txt 1", "deps": []}
                                for i in range(2)],
                            run_cfg={"agent_mem_mb": need, "admission_spacing": 0, "admission_warmup": 600,
                                     "max_concurrent": 2})
        runs.append((d, repo, st))
    ps = [start(repo) for _, repo, _ in runs]
    for p in ps:
        p.wait(120)
    spans = []
    for _, repo, st in runs:
        r = run_row(repo)
        check("S17", f"{r['id']} completed", r["status"] == "completed", dict(r))
        iv = {}
        for e in events(st):
            if e[3] in ("start", "end") and len(e) > 4:
                iv.setdefault(e[4].strip(), {})[e[3]] = float(e[0])
        spans += [(v["start"], v["end"]) for v in iv.values() if "start" in v and "end" in v]
    spans.sort()
    overlaps = [(a, b) for a, b in zip(spans, spans[1:]) if b[0] < a[1]]
    check("S17", "no two agents ran at once across both runs", not overlaps and len(spans) >= 4, (spans, overlaps))


ALL = [s1_multi_ai_handoff, s2_permission_stuck, s3_conflict, s4_fake_completion, s5_crash_and_watchdog,
       s5b_crash_right_after_merge, s6_admission_spacing, s6b_no_memory, s7_reboot, s8_hung_coordinator,
       s9_resume_crash_loop, s10_planner_hang, s11_long_phase_keeps_heartbeat, s12_concurrent_watchdogs,
       s13_readonly_violation, s14_stop, s15_all_roles_fallback, s16_all_ais_down, s17_two_runs_share_machine_budget]

if __name__ == "__main__":
    pick = [f for f in ALL if not sys.argv[1:] or any(f.__name__.startswith(a) for a in sys.argv[1:])]
    for f in pick:
        print(f"== {f.__name__}: {f.__doc__ or ''}".strip())
        try:
            f()
        except Exception as e:  # noqa: BLE001
            check(f.__name__, "scenario crashed", False, repr(e))
    bad = [r for r in RESULTS if not r[2]]
    print(f"\n{len(RESULTS) - len(bad)}/{len(RESULTS)} checks passed")
    json.dump(RESULTS, open(os.path.join(BASE, "results.json"), "w"), default=str, indent=1)
    sys.exit(1 if bad else 0)  # a failing simulation must fail the pipeline
