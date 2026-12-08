"""Quick simulation (rev7): (1) end-to-end run with fake AIs, (2) crash -> watchdog resume, with the watchdog started
in a DIFFERENT environment, (3) state location across repo layouts: plain, git worktree, submodule, legacy in-repo.
Usage: python3 quick_sim.py [1|2|3 ...]   Exit 1 on any failure."""
import os
import shutil
import signal
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import sim as S  # noqa: E402
from sim import ENV, RESULTS, check, db, events, files, finished, run_row, setup, sh, show, start, wait, watchdog  # noqa: E402
from orca_lite.runtime import state_root  # noqa: E402


def e2e():
    """1. A small goal runs to completion: planning -> 2 dependent tasks -> final review asks for a fix -> fix -> done."""
    d, repo, st = setup("q1-e2e", [
        {"id": "a", "title": "a", "spec": "WRITE a.txt A", "deps": []},
        {"id": "b", "title": "b", "spec": "WRITE b.txt B", "deps": ["a"]},
    ], review="fix-once")
    p = start(repo, "build a and b")
    ok = wait(lambda: finished(repo), 90)
    r = run_row(repo)
    check("E2E", "run completes", ok and r["status"] == "completed", dict(r) if r else None)
    f = files(repo, r["id"]) if r else set()
    check("E2E", "all tasks + review fix-up present in result", {"a.txt", "b.txt", "polish.txt"} <= f, f)
    order = [e[4].strip() for e in events(st) if e[3] == "start"]
    check("E2E", "dependency order held (a starts before b)", "a" in order and "b" in order and
          order.index("a") < order.index("b"), order)
    m = S.merges_per_task(repo, r["id"]) if r else {}
    check("E2E", "each task merged exactly once", all(v == 1 for v in m.values()) and len(m) == 3, m)
    check("E2E", "notification sent once", open(os.path.join(d, "notified")).read().split() == ["completed"]
          if os.path.exists(os.path.join(d, "notified")) else False, "")
    check("E2E", "report written in the external state dir", r and os.path.exists(
        os.path.join(state_root(repo), r["id"], "report.md")), "")
    check("E2E", "project untouched: only the config is untracked",
          subprocess.run(["git", "status", "--porcelain"], cwd=repo, capture_output=True, text=True).stdout.strip()
          == "?? orca-lite.toml", "")
    p.wait(30)


def crash_resume():
    """2. Coordinator is SIGKILLed mid-run; the watchdog runs in a different environment (other HOME and
    ORCA_LITE_HOME, as cron would) and must find the same state, resume, and finish without double merges."""
    d, repo, st = setup("q2-crash", [
        {"id": f"t{i}", "title": f"t{i}", "spec": f"SLOW 3 WRITE t{i}.txt {i}", "deps": []} for i in range(3)
    ] + [{"id": "after", "title": "after", "spec": "WRITE after.txt z", "deps": ["t0"]}])
    p = start(repo, "crash test")
    wait(lambda: len([e for e in events(st) if e[3] == "start"]) >= 2, 60)
    os.killpg(p.pid, signal.SIGKILL)
    p.wait()
    rid = run_row(repo)["id"]
    cron_env = {**ENV, "HOME": os.path.join(d, "cron-home"), "ORCA_LITE_HOME": os.path.join(d, "elsewhere"),
                "XDG_STATE_HOME": os.path.join(d, "xdg-other")}
    out = watchdog(repo, env=cron_env)
    check("CRASH", "watchdog in another env finds the same run and resumes it", "resumed" in out, out)
    check("CRASH", "watchdog did NOT create a second state dir",
          not os.path.exists(os.path.join(d, "elsewhere")) and not os.path.exists(os.path.join(d, "cron-home")), "")
    ok = wait(lambda: finished(repo), 120)
    r = run_row(repo)
    check("CRASH", "run completes after resume", ok and r["status"] == "completed", dict(r))
    m = S.merges_per_task(repo, rid)
    check("CRASH", "no task merged twice", all(v == 1 for v in m.values()) and len(m) == 4, m)
    check("CRASH", "watchdog quiet once finished", watchdog(repo, env=cron_env).strip() == "", "")


def layouts():
    """3. Where state goes for each repo layout, and that a second process agrees."""
    # plain repo: state outside, pinned in .git
    d, repo, st = setup("q3-plain", [{"id": "x", "title": "x", "spec": "WRITE x.txt 1", "deps": []}])
    p = start(repo)
    check("LAYOUT", "plain: run completes", wait(lambda: finished(repo), 60) and run_row(repo)["status"] == "completed")
    p.wait(30)
    pin = os.path.join(repo, ".git", "orca-lite-state")
    check("LAYOUT", "plain: state outside project, pinned in .git",
          os.path.isfile(pin) and open(pin).read().strip() == state_root(repo) and
          not os.path.exists(os.path.join(repo, ".orca-lite")), "")

    # git worktree: .git is a FILE; pin must land in the real git dir
    d, main, _ = setup("q3-wt-main", [{"id": "x", "title": "x", "spec": "WRITE x.txt 1", "deps": []}])
    wt = os.path.join(d, "wt")
    subprocess.run(["git", "worktree", "add", "-q", wt], cwd=main, check=True)
    shutil.copy(os.path.join(main, "orca-lite.toml"), wt)
    p = start(wt)
    check("LAYOUT", "worktree: run completes", wait(lambda: finished(wt), 60) and run_row(wt)["status"] == "completed")
    p.wait(30)
    gd = subprocess.run(["git", "rev-parse", "--absolute-git-dir"], cwd=wt, capture_output=True, text=True).stdout.strip()
    check("LAYOUT", "worktree: .git is a file and the pin is in the real git dir",
          os.path.isfile(os.path.join(wt, ".git")) and os.path.isfile(os.path.join(gd, "orca-lite-state")), gd)
    wt_env = {**ENV, "HOME": os.path.join(d, "h2"), "ORCA_LITE_HOME": os.path.join(d, "other")}
    check("LAYOUT", "worktree: a process with another env finds the same state",
          state_root(wt) == open(os.path.join(gd, "orca-lite-state")).read().strip() and
          subprocess.run([sys.executable, "-c", "from orca_lite.runtime import state_root;import sys;print(state_root(sys.argv[1]))",
                          wt], env=wt_env, cwd=S.PKG, capture_output=True, text=True).stdout.strip() == state_root(wt), "")

    # submodule: superproject + sub, run inside the sub
    d = os.path.join(S.BASE, "q3-sub")
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    lib, sup = os.path.join(d, "lib"), os.path.join(d, "super")
    for path in (lib, sup):
        os.makedirs(path)
        subprocess.run(["git", "init", "-q", "-b", "main", path], check=True)
    open(os.path.join(lib, "L"), "w").write("l\n")
    git = ["git", "-c", "user.name=t", "-c", "user.email=t@t"]
    subprocess.run([*git, "add", "."], cwd=lib, check=True)
    subprocess.run([*git, "commit", "-qm", "lib"], cwd=lib, check=True)
    open(os.path.join(sup, "S"), "w").write("s\n")
    subprocess.run([*git, "add", "."], cwd=sup, check=True)
    subprocess.run([*git, "commit", "-qm", "sup"], cwd=sup, check=True)
    subprocess.run(["git", "-c", "protocol.file.allow=always", "submodule", "add", "-q", lib, "sub"], cwd=sup, check=True,
                   capture_output=True)
    sub = os.path.join(sup, "sub")
    shutil.copy(os.path.join(S.BASE, "q3-plain", "repo", "orca-lite.toml"), sub)
    subprocess.run([*git, "add", "-A"], cwd=sub, check=True)  # not committed: config stays untracked in sub
    p = start(sub)
    check("LAYOUT", "submodule: run completes", wait(lambda: finished(sub), 60) and run_row(sub)["status"] == "completed")
    p.wait(30)
    gd = subprocess.run(["git", "rev-parse", "--absolute-git-dir"], cwd=sub, capture_output=True, text=True).stdout.strip()
    check("LAYOUT", "submodule: pin in the sub's real git dir",
          os.path.isfile(os.path.join(gd, "orca-lite-state")), gd)

    # legacy: an older orca-lite already made <repo>/.orca-lite -> keep using it, no external copy created
    d, repo, _ = setup("q3-legacy", [{"id": "x", "title": "x", "spec": "WRITE x.txt 1", "deps": []}])
    # An rev5 project never wrote a pin. setup() already pinned it (it called state_root first), so undo that to
    # model the old project, then lay down the old layout.
    ext = state_root(repo)  # resolve the external dir while the pin still exists
    shutil.rmtree(ext, ignore_errors=True)
    os.remove(os.path.join(repo, ".git", "orca-lite-state"))
    subprocess.run([sys.executable, "-c", "import sys;from orca_lite.store import Store;Store(sys.argv[1])",
                    os.path.join(repo, ".orca-lite", "state.db")], env=ENV, cwd=S.PKG, check=True)  # old layout
    shutil.copy(os.path.join(S.BASE, "q3-plain", "repo", "orca-lite.toml"), repo)
    p = start(repo)
    check("LAYOUT", "legacy: run completes", wait(lambda: finished(repo), 60) and run_row(repo)["status"] == "completed")
    p.wait(30)
    check("LAYOUT", "legacy: state stays in <repo>/.orca-lite", state_root(repo) == os.path.realpath(os.path.join(repo, ".orca-lite")),
          state_root(repo))



# ---------------------------------------------------------------- shared helpers for the variants
def _wait_done(repo, rid=None, timeout=120):
    def ok():
        r = db(repo).execute("SELECT status FROM runs WHERE id=?", (rid,)).fetchone() if rid else run_row(repo)
        return r is not None and r["status"] in ("completed", "failed", "stopped")
    return wait(ok, timeout)


def _starts(st):
    return [e for e in events(st) if e[3] == "start"]


def _max_overlap(st):
    iv = {}
    for e in events(st):
        if e[3] in ("start", "end") and len(e) > 4:
            iv.setdefault((e[1], e[4].strip()), {})[e[3]] = float(e[0])
    pts = sorted([(v["start"], 1) for v in iv.values() if "start" in v] +
                 [(v["end"], -1) for v in iv.values() if "end" in v])
    cur = best = 0
    for _, dlt in pts:
        cur += dlt
        best = max(best, cur)
    return best


def _clean_tree(repo):
    return subprocess.run(["git", "status", "--porcelain"], cwd=repo, capture_output=True, text=True).stdout.strip()


def _other_env(d, tag):
    return {**ENV, "HOME": os.path.join(d, f"home-{tag}"), "ORCA_LITE_HOME": os.path.join(d, f"olh-{tag}"),
            "XDG_STATE_HOME": os.path.join(d, f"xdg-{tag}")}


def _no_split(d, tags):
    return not any(os.path.exists(os.path.join(d, f"{k}-{t}")) for t in tags for k in ("home", "olh", "xdg"))


def _kill_owner(repo):
    pid = int(run_row(repo)["owner"].split()[0])
    os.kill(pid, signal.SIGKILL)
    wait(lambda: not S.alive(pid), 10)
    return pid


# ---------------------------------------------------------------- group 1 variants
def e2e_diamond():
    """1b. Diamond DAG base -> (left, right) -> top; every dependent sees its deps' files."""
    d, repo, st = setup("q1b-diamond", [
        {"id": "base", "title": "base", "spec": "WRITE base.txt b", "deps": []},
        {"id": "left", "title": "left", "spec": "SLOW 1 FILE_FROM_DEP WRITE left.txt l", "deps": ["base"]},
        {"id": "right", "title": "right", "spec": "SLOW 1 FILE_FROM_DEP WRITE right.txt r", "deps": ["base"]},
        {"id": "top", "title": "top", "spec": "FILE_FROM_DEP WRITE top.txt t", "deps": ["left", "right"]},
    ])
    p = start(repo)
    ok = _wait_done(repo)
    r = run_row(repo)
    check("E2E-diamond", "completed", ok and r["status"] == "completed", dict(r))
    ev = events(st)
    t = {e[4].strip(): float(e[0]) for e in ev if e[3] == "start"}
    en = {e[4].strip(): float(e[0]) for e in ev if e[3] == "end"}
    check("E2E-diamond", "top starts only after BOTH left and right end",
          t.get("top", 0) >= max(en.get("left", 9e18), en.get("right", 9e18)), (t, en))
    check("E2E-diamond", "left and right ran in parallel",
          "left" in t and "right" in t and t["right"] < en["left"] and t["left"] < en["right"], (t, en))
    check("E2E-diamond", "all 4 files merged", {"base.txt", "left.txt", "right.txt", "top.txt"} <= files(repo, r["id"]))
    p.wait(30)


def e2e_mixed_failures():
    """1c. One run hits everything at once: fake completion, refusal (exit 0), hang, and a reviewer fix round."""
    d, repo, st = setup("q1c-mixed", [
        {"id": "sneaky", "title": "sneaky", "spec": "BREAK_ONCE WRITE ok.txt ok", "deps": []},
        {"id": "deny", "title": "deny", "spec": "NOCHANGE_ON agy WRITE n.txt y", "deps": []},
        {"id": "hang", "title": "hang", "spec": "HANG_ON agy WRITE h.txt x", "deps": []},
        {"id": "fin", "title": "fin", "spec": "WRITE fin.txt z", "deps": ["sneaky", "deny", "hang"]},
    ], review="fix-once")
    p = start(repo)
    ok = _wait_done(repo, timeout=150)
    r = run_row(repo)
    check("E2E-mixed", "completed despite 3 kinds of failure", ok and r["status"] == "completed", dict(r))
    f = files(repo, r["id"])
    check("E2E-mixed", "every output incl. reviewer fix merged",
          {"ok.txt", "n.txt", "h.txt", "fin.txt", "polish.txt"} <= f, f)
    check("E2E-mixed", "secretly broken file never merged", "broken.txt" not in f, f)
    check("E2E-mixed", "no agent left running", not S.agent_pids_alive(st), S.agent_pids_alive(st))
    check("E2E-mixed", "notified exactly once", open(os.path.join(d, "notified")).read().split() == ["completed"])
    p.wait(30)


def e2e_concurrency_cap():
    """1d. 6 independent tasks with max_concurrent=2: never more than 2 agents at once, but really parallel."""
    d, repo, st = setup("q1d-cap", [{"id": f"p{i}", "title": f"p{i}", "spec": f"SLOW 2 WRITE p{i}.txt {i}", "deps": []}
                                    for i in range(6)], run_cfg={"max_concurrent": 2})
    p = start(repo)
    ok = _wait_done(repo, timeout=150)
    r = run_row(repo)
    check("E2E-cap", "completed", ok and r["status"] == "completed", dict(r))
    mo = _max_overlap(st)
    check("E2E-cap", "peak concurrency is exactly 2", mo == 2, mo)
    check("E2E-cap", "6 tasks merged once each", S.merges_per_task(repo, r["id"]) == {f"p{i}": 1 for i in range(6)},
          S.merges_per_task(repo, r["id"]))
    p.wait(30)


def e2e_hostile_goal():
    """1e. Goal text with shell metacharacters, quotes and Chinese: never executed, kept verbatim in the report."""
    marker = os.path.join(S.BASE, "PWNED")
    goal = f'做个计算器 "; touch {marker}; echo " $(touch {marker}2) `touch {marker}3` \' {{status}}'
    d, repo, st = setup("q1e-goal", [{"id": "x", "title": "x", "spec": "WRITE x.txt 1", "deps": []}],
                        run_cfg={"on_finish": f"echo {{status}} {{rid}} >> {os.path.join(S.BASE, 'q1e-goal')}/notified"})
    p = start(repo, goal)
    ok = _wait_done(repo)
    r = run_row(repo)
    check("E2E-goal", "completed", ok and r["status"] == "completed", dict(r))
    check("E2E-goal", "nothing in the goal was executed", not any(os.path.exists(marker + x) for x in ("", "2", "3")))
    check("E2E-goal", "goal stored verbatim", r["goal"] == goal, r["goal"])
    rep = open(os.path.join(state_root(repo), r["id"], "report.md")).read()
    check("E2E-goal", "goal appears verbatim in report.md", goal in rep, rep[:200])
    check("E2E-goal", "hook got status and rid", open(os.path.join(d, "notified")).read().split() == ["completed", r["id"]])
    p.wait(30)


def e2e_two_runs_same_repo():
    """1f. Two runs one after the other in the same repo share one state dir and never mix."""
    d, repo, st = setup("q1f-two", [{"id": "x", "title": "x", "spec": "WRITE x.txt 1", "deps": []}])
    p1 = start(repo, "first")
    ok1 = _wait_done(repo)
    rid1 = run_row(repo)["id"]
    p1.wait(30)
    p2 = start(repo, "second")
    wait(lambda: db(repo).execute("SELECT COUNT(*) FROM runs").fetchone()[0] == 2, 30)
    rid2 = db(repo).execute("SELECT id FROM runs WHERE id != ?", (rid1,)).fetchone()[0]
    ok2 = _wait_done(repo, rid2)
    rows = {x["id"]: x["status"] for x in db(repo).execute("SELECT id, status FROM runs")}
    check("E2E-two", "both runs completed", ok1 and ok2 and rows == {rid1: "completed", rid2: "completed"}, rows)
    check("E2E-two", "separate result branches", files(repo, rid1) >= {"x.txt"} and files(repo, rid2) >= {"x.txt"}
          and rid1 != rid2)
    check("E2E-two", "one state dir, two run dirs", all(os.path.isdir(os.path.join(state_root(repo), x)) for x in rows))
    check("E2E-two", "two notifications", open(os.path.join(d, "notified")).read().split() == ["completed", "completed"])
    p2.wait(30)


# ---------------------------------------------------------------- group 2 variants
def crash_in_planning():
    """2b. Coordinator killed while the planner is thinking -> resumed elsewhere -> plans again -> completes."""
    d, repo, st = setup("q2b-plan", [{"id": "x", "title": "x", "spec": "WRITE x.txt 1", "deps": []}],
                        run_cfg={"agent_timeout": 15}, extra_env={"SIM_PLAN_SLOW": "4"})
    p = start(repo)
    wait(lambda: any(e[3] == "plan" for e in events(st)), 30)
    os.killpg(p.pid, signal.SIGKILL)
    p.wait()
    out = watchdog(repo, env=_other_env(d, "a"))
    check("CRASH-plan", "resumed by a watchdog in another env", "resumed" in out, out)
    ok = _wait_done(repo, timeout=90)
    r = run_row(repo)
    check("CRASH-plan", "completed", ok and r["status"] == "completed", dict(r))
    check("CRASH-plan", "no state split", _no_split(d, ["a"]))
    check("CRASH-plan", "orphaned planner was killed (no live agent)", not S.agent_pids_alive(st))


def crash_in_review():
    """2c. Coordinator killed during the final review -> resumed -> reviews again -> exactly one notification."""
    d, repo, st = setup("q2c-review", [{"id": "x", "title": "x", "spec": "WRITE x.txt 1", "deps": []}],
                        run_cfg={"agent_timeout": 15}, extra_env={"SIM_REVIEW_SLOW": "4"})
    p = start(repo)
    wait(lambda: any(e[3] == "review" for e in events(st)), 60)
    os.killpg(p.pid, signal.SIGKILL)
    p.wait()
    out = watchdog(repo, env=_other_env(d, "a"))
    check("CRASH-review", "resumed", "resumed" in out, out)
    ok = _wait_done(repo, timeout=90)
    r = run_row(repo)
    check("CRASH-review", "completed", ok and r["status"] == "completed", dict(r))
    check("CRASH-review", "review ran again after the crash", len([e for e in events(st) if e[3] == "review"]) >= 2)
    wait(lambda: os.path.exists(os.path.join(d, "notified")), 15)
    check("CRASH-review", "exactly one notification", open(os.path.join(d, "notified")).read().split() == ["completed"])
    check("CRASH-review", "task merged once", S.merges_per_task(repo, r["id"]) == {"x": 1})


def crash_then_project_wiped():
    """2d. Coordinator dies, then someone runs `git clean -fdx` + `rm -rf .orca-lite` in the project (which also
    deletes the untracked config). The watchdog must refuse cleanly, then resume once the config is back."""
    d, repo, st = setup("q2d-wipe", [{"id": f"t{i}", "title": f"t{i}", "spec": f"SLOW 2 WRITE t{i}.txt {i}", "deps": []}
                                     for i in range(3)])
    cfg = open(os.path.join(repo, "orca-lite.toml")).read()
    p = start(repo)
    wait(lambda: len(_starts(st)) >= 2, 60)
    os.killpg(p.pid, signal.SIGKILL)
    p.wait()
    subprocess.run(["git", "clean", "-fdxq"], cwd=repo, check=True)
    shutil.rmtree(os.path.join(repo, ".orca-lite"), ignore_errors=True)
    out1 = watchdog(repo, env=_other_env(d, "a"))
    check("CRASH-wipe", "config gone -> watchdog refuses, resumes nothing", "resumed" not in out1, out1)
    check("CRASH-wipe", "run state survived the wipe", run_row(repo)["status"] not in (None, "failed"), dict(run_row(repo)))
    open(os.path.join(repo, "orca-lite.toml"), "w").write(cfg)
    out2 = watchdog(repo, env=_other_env(d, "b"))
    check("CRASH-wipe", "config restored -> resumed", "resumed" in out2, out2)
    ok = _wait_done(repo, timeout=120)
    r = run_row(repo)
    check("CRASH-wipe", "completed with all work", ok and r["status"] == "completed" and
          {"t0.txt", "t1.txt", "t2.txt"} <= files(repo, r["id"]), dict(r))
    check("CRASH-wipe", "no double merge", all(v == 1 for v in S.merges_per_task(repo, r["id"]).values()))
    check("CRASH-wipe", "no state split", _no_split(d, ["a", "b"]))


def crash_twice():
    """2e. The coordinator crashes, the resumed one crashes again mid-task; a third one finishes. Budget = 2."""
    d, repo, st = setup("q2e-twice", [{"id": f"t{i}", "title": f"t{i}", "spec": f"SLOW 3 WRITE t{i}.txt {i}", "deps": []}
                                      for i in range(3)] +
                        [{"id": "after", "title": "after", "spec": "SLOW 2 WRITE after.txt z", "deps": ["t0"]}],
                        run_cfg={"max_concurrent": 2})
    p = start(repo)
    wait(lambda: len(_starts(st)) >= 2, 60)
    os.killpg(p.pid, signal.SIGKILL)
    p.wait()
    n0 = len(_starts(st))
    out1 = watchdog(repo, env=_other_env(d, "a"))
    wait(lambda: run_row(repo)["resumes"] == 1 and S.owner_alive(repo) and len(_starts(st)) > n0, 60)
    _kill_owner(repo)
    out2 = watchdog(repo, env=_other_env(d, "b"))
    check("CRASH-twice", "both crashes resumed", "resumed" in out1 and "resumed" in out2, (out1, out2))
    ok = _wait_done(repo, timeout=150)
    r = run_row(repo)
    check("CRASH-twice", "completed, resumes == 2", ok and r["status"] == "completed" and r["resumes"] == 2, dict(r))
    m = S.merges_per_task(repo, r["id"])
    check("CRASH-twice", "each task merged exactly once", m == {"t0": 1, "t1": 1, "t2": 1, "after": 1}, m)
    check("CRASH-twice", "no state split", _no_split(d, ["a", "b"]))


def crash_three_watchdogs_three_envs():
    """2f. Three watchdogs fire at once, each with a different environment -> exactly one recovery."""
    d, repo, st = setup("q2f-3wd", [{"id": f"c{i}", "title": f"c{i}", "spec": f"SLOW 2 WRITE c{i}.txt {i}", "deps": []}
                                    for i in range(2)])
    p = start(repo)
    wait(lambda: len(_starts(st)) >= 2, 60)
    os.killpg(p.pid, signal.SIGKILL)
    p.wait()
    procs = [subprocess.Popen([sys.executable, "-m", "orca_lite", "--repo", repo, "watchdog"], env=_other_env(d, t),
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True) for t in "abc"]
    outs = [x.communicate()[0] for x in procs]
    check("CRASH-3wd", "exactly one resumed", sum("resumed" in o for o in outs) == 1, outs)
    ok = _wait_done(repo)
    r = run_row(repo)
    check("CRASH-3wd", "completed, budget charged once", ok and r["status"] == "completed" and r["resumes"] == 1, dict(r))
    check("CRASH-3wd", "no state split", _no_split(d, list("abc")))


def crash_then_stop():
    """2g. Coordinator dies; the user stops the run from another shell (other env); the watchdog must not revive it."""
    d, repo, st = setup("q2g-stop", [{"id": "z", "title": "z", "spec": "SLOW 30 WRITE z.txt 1", "deps": []}])
    p = start(repo)
    wait(lambda: _starts(st), 60)
    agents = S.agent_pids_alive(st)
    os.killpg(p.pid, signal.SIGKILL)
    p.wait()
    rid = run_row(repo)["id"]
    out = sh(sys.executable, "-m", "orca_lite", "--repo", repo, "stop", rid, env=_other_env(d, "a"), check=False)
    check("CRASH-stop", "stop works on a dead coordinator", run_row(repo)["status"] == "stopped", (out, dict(run_row(repo))))
    check("CRASH-stop", "orphan agents killed by stop", wait(lambda: not any(S.alive(x) for x in agents), 10), agents)
    wo = watchdog(repo, env=_other_env(d, "b"))
    check("CRASH-stop", "watchdog leaves it stopped", "resumed" not in wo and run_row(repo)["status"] == "stopped", wo)
    check("CRASH-stop", "no state split", _no_split(d, ["a", "b"]))


# ---------------------------------------------------------------- group 3 variants
def layout_odd_path():
    """3b. Repo dir name with spaces, Chinese, parentheses and a quote."""
    name = "我的 项目 (v2) it's"
    d, repo, st = setup("q3b-odd", [{"id": "x", "title": "x", "spec": "WRITE x.txt 1", "deps": []}], repo_name=name)
    p = start(repo)
    ok = _wait_done(repo)
    r = run_row(repo)
    check("LAYOUT-odd", "completed", ok and r["status"] == "completed", dict(r) if r else None)
    root = state_root(repo)
    check("LAYOUT-odd", "state dir named after the project, outside it",
          os.path.basename(root).startswith(name + "-") and not root.startswith(os.path.realpath(repo)), root)
    check("LAYOUT-odd", "project untouched", _clean_tree(repo) == "?? orca-lite.toml", _clean_tree(repo))
    p.wait(30)


def layout_symlink():
    """3c. Started through a symlink, crashed, resumed through the real path in another env: one state."""
    d, repo, st = setup("q3c-link", [{"id": f"t{i}", "title": f"t{i}", "spec": f"SLOW 2 WRITE t{i}.txt {i}", "deps": []}
                                     for i in range(2)])
    link = os.path.join(d, "link")
    os.symlink(repo, link)
    check("LAYOUT-link", "symlink and real path map to one state dir", state_root(link) == state_root(repo))
    p = start(link)
    wait(lambda: len(_starts(st)) >= 2, 60)
    os.killpg(p.pid, signal.SIGKILL)
    p.wait()
    out = watchdog(repo, env=_other_env(d, "a"))
    check("LAYOUT-link", "resumed via the real path", "resumed" in out, out)
    ok = _wait_done(repo)
    r = run_row(repo)
    check("LAYOUT-link", "completed", ok and r["status"] == "completed", dict(r))
    check("LAYOUT-link", "no state split", _no_split(d, ["a"]))


def layout_same_name_concurrent():
    """3d. Two different projects both called `app`, running at the same time."""
    runs = []
    for tag in ("x", "y"):
        d, repo, st = setup(f"q3d-{tag}", [{"id": f"{tag}{i}", "title": f"{tag}{i}", "spec": f"SLOW 1 WRITE {tag}{i}.txt 1",
                                            "deps": []} for i in range(2)], repo_name="app")
        runs.append((repo, start(repo)))
    oks = [_wait_done(repo) for repo, _ in runs]
    a, b = runs[0][0], runs[1][0]
    check("LAYOUT-same", "both completed", all(oks) and all(run_row(r)["status"] == "completed" for r, _ in runs))
    check("LAYOUT-same", "distinct state dirs, both named app-*", state_root(a) != state_root(b) and
          all(os.path.basename(state_root(r)).startswith("app-") for r in (a, b)))
    check("LAYOUT-same", "each state.db holds only its own run",
          all(db(r).execute("SELECT COUNT(*) FROM runs").fetchone()[0] == 1 for r in (a, b)))
    for _, p in runs:
        p.wait(30)


def layout_worktrees_concurrent():
    """3e. Main checkout and two worktrees of ONE repository, all running at the same time."""
    d, main, st = setup("q3e-wts", [{"id": f"w{i}", "title": f"w{i}", "spec": f"SLOW 1 WRITE w{i}.txt 1", "deps": []}
                                    for i in range(2)])
    repos = [main]
    for n in ("wt1", "wt2"):
        wt = os.path.join(d, n)
        subprocess.run(["git", "worktree", "add", "-q", "--detach", wt], cwd=main, check=True)
        shutil.copy(os.path.join(main, "orca-lite.toml"), wt)
        repos.append(wt)
    ps = [start(r, f"goal {i}") for i, r in enumerate(repos)]
    oks = [_wait_done(r, timeout=150) for r in repos]
    st_ = [run_row(r)["status"] for r in repos]
    check("LAYOUT-wts", "all three completed", all(oks) and st_ == ["completed"] * 3, st_)
    roots = {state_root(r) for r in repos}
    check("LAYOUT-wts", "three distinct state dirs", len(roots) == 3, roots)
    rids = [run_row(r)["id"] for r in repos]
    check("LAYOUT-wts", "three result branches, each complete",
          len(set(rids)) == 3 and all({"w0.txt", "w1.txt"} <= files(main, x) for x in rids))
    check("LAYOUT-wts", "no checkout touched", all(_clean_tree(r) == "?? orca-lite.toml" for r in repos),
          [_clean_tree(r) for r in repos])
    for p in ps:
        p.wait(30)


def layout_bad_pin():
    """3f. Pin file damaged: empty, or pointing to a deleted dir. A run must still work."""
    d, repo, st = setup("q3f-pin", [{"id": "x", "title": "x", "spec": "WRITE x.txt 1", "deps": []}])
    pin = os.path.join(repo, ".git", "orca-lite-state")
    open(pin, "w").close()
    p = start(repo)
    ok = _wait_done(repo)
    check("LAYOUT-pin", "empty pin: run completes", ok and run_row(repo)["status"] == "completed")
    check("LAYOUT-pin", "empty pin: rewritten", open(pin).read().strip() == state_root(repo) != "")
    p.wait(30)
    gone = os.path.join(d, "gone", "state")
    open(pin, "w").write(gone + "\n")
    p = start(repo, "after the dir vanished")
    ok = _wait_done(repo)
    check("LAYOUT-pin", "pin to a deleted dir: recreated, run completes",
          ok and os.path.isfile(os.path.join(gone, "state.db")) and run_row(repo)["status"] == "completed")
    p.wait(30)


def layout_worktree_crash():
    """3g. Crash inside a git worktree (.git is a file); watchdog with another env resumes it."""
    d, main, st = setup("q3g-wtcrash", [{"id": f"t{i}", "title": f"t{i}", "spec": f"SLOW 2 WRITE t{i}.txt {i}", "deps": []}
                                        for i in range(2)])
    wt = os.path.join(d, "wt")
    subprocess.run(["git", "worktree", "add", "-q", "--detach", wt], cwd=main, check=True)
    shutil.copy(os.path.join(main, "orca-lite.toml"), wt)
    p = start(wt)
    wait(lambda: len(_starts(st)) >= 2, 60)
    os.killpg(p.pid, signal.SIGKILL)
    p.wait()
    out = watchdog(wt, env=_other_env(d, "a"))
    check("LAYOUT-wtcrash", "resumed", "resumed" in out, out)
    ok = _wait_done(wt)
    r = run_row(wt)
    check("LAYOUT-wtcrash", "completed", ok and r["status"] == "completed", dict(r))
    check("LAYOUT-wtcrash", "no state split", _no_split(d, ["a"]))


def e2e_failed_run_keeps_work():
    """1g. 0.3.0: every attempt writes real code and then fails -> the run fails, but every attempt's work is kept."""
    d, repo, st = setup("q1g-salvage", [
        {"id": "ok", "title": "ok", "spec": "WRITE ok.txt fine", "deps": []},
        {"id": "ext", "title": "ext", "spec": "WRITE Extract.kt skip-XObject FAIL_AFTER_WRITE", "deps": []},
    ], fallbacks={})
    p = start(repo)
    done = _wait_done(repo, timeout=120)
    r = run_row(repo)
    check("SALVAGE", "run failed (task never succeeded)", done and r["status"] == "failed", dict(r))
    refs = subprocess.run(["git", "for-each-ref", "--format=%(refname)", f"refs/orca-lite/failed/{r['id']}/"], cwd=repo,
                          capture_output=True, text=True).stdout.split()
    att = S.tasks(repo)["ext"]["attempts"]
    check("SALVAGE", "one saved ref per failed attempt, none for the good task",
          len(refs) == att >= 2 and all("/ext-" in x for x in refs), (refs, att))
    check("SALVAGE", "saved work readable", all(sh("git", "show", f"{x}:Extract.kt", cwd=repo) == "skip-XObject"
                                                 for x in refs), refs)
    rep = open(os.path.join(state_root(repo), r["id"], "report.md")).read()
    check("SALVAGE", "report lists every saved ref", all(x in rep for x in refs), rep[-400:])
    check("SALVAGE", "refs are not branches (git branch stays clean)",
          "orca-lite-task" not in sh("git", "branch", "--list", cwd=repo))
    rescue = sh("git", "checkout", "-q", "-b", "rescue", refs[0], cwd=repo, check=False)
    check("SALVAGE", "recoverable with git checkout -b", os.path.isfile(os.path.join(repo, "Extract.kt")), rescue)
    p.wait(30)


GROUPS = {"1": [e2e, e2e_diamond, e2e_mixed_failures, e2e_concurrency_cap, e2e_hostile_goal, e2e_two_runs_same_repo,
                e2e_failed_run_keeps_work],
          "2": [crash_resume, crash_in_planning, crash_in_review, crash_then_project_wiped, crash_twice,
                crash_three_watchdogs_three_envs, crash_then_stop],
          "3": [layouts, layout_odd_path, layout_symlink, layout_same_name_concurrent, layout_worktrees_concurrent,
                layout_bad_pin, layout_worktree_crash]}


if __name__ == "__main__":
    pick = sys.argv[1:] or list(GROUPS)
    for k in pick:
        for f in GROUPS[k]:
            print(f"== [{k}] {f.__name__}: {f.__doc__.splitlines()[0]}", flush=True)
            try:
                f()
            except Exception as e:  # noqa: BLE001
                check(f.__name__, "scenario crashed", False, repr(e))
    bad = [r for r in RESULTS if not r[2]]
    print(f"\n{len(RESULTS) - len(bad)}/{len(RESULTS)} checks passed")
    sys.exit(1 if bad else 0)
